"""Hermetic tests for the OTLP export safety gates (Phase 10, OTEL-06).

Bounded drop-oldest queue, lazy dropped counter, send classification, backoff and recovery.
Network is loopback fake collector or mocks only.
"""

import http.client
import json
import os
import ssl
import sys
import threading
import time
import unittest
from unittest import mock
from unittest.mock import MagicMock

sys.path.insert(0, os.path.dirname(__file__))
from fakes_otlp_collector import FakeOtlpCollector, wait_until  # noqa: E402

from postoffice.metrics import MetricsManager  # noqa: E402
from postoffice.otel import MetricsExporter, pipeline  # noqa: E402
from postoffice.otel.config import OtelConfig  # noqa: E402


def _find_metric(payload, name):
    for rm in payload["resourceMetrics"]:
        for sm in rm["scopeMetrics"]:
            for m in sm["metrics"]:
                if m["name"] == name:
                    return m
    return None


class QueueTests(unittest.TestCase):
    def test_count_cap_keeps_newest_in_order(self):
        drops = []
        q = pipeline.BoundedExportQueue("metrics", maxlen=5, on_drop=lambda s, n: drops.append((s, n)))
        for i in range(9):
            q.offer(f"p{i}".encode())
        self.assertEqual(len(q), 5)
        seen = []
        while True:
            head = q.peek()
            if head is None:
                break
            seen.append(head[1])
            self.assertTrue(q.discard(head[0]))
        self.assertEqual(seen, [f"p{i}".encode() for i in range(4, 9)])
        self.assertTrue(all(s == "metrics" for s, _ in drops))
        self.assertEqual(sum(n for _, n in drops), 4)

    def test_byte_cap_evicts_oldest_and_tracks_total(self):
        drops = []
        q = pipeline.BoundedExportQueue("metrics", maxlen=100, max_bytes=100, on_drop=lambda s, n: drops.append(n))
        for _ in range(3):
            q.offer(b"x" * 40)
        self.assertLessEqual(q.total_bytes, 100)
        self.assertEqual(q.total_bytes, 80)
        self.assertEqual(len(q), 2)
        self.assertEqual(sum(drops), 1)
        # oldest evicted: head seq is 1
        self.assertEqual(q.peek()[0], 1)

    def test_oversize_payload_dropped_without_touching_queue(self):
        drops = []
        q = pipeline.BoundedExportQueue("metrics", maxlen=10, max_bytes=100, on_drop=lambda s, n: drops.append(n))
        q.offer(b"a" * 30)
        q.offer(b"b" * 500)
        self.assertEqual(len(q), 1)
        self.assertEqual(q.total_bytes, 30)
        self.assertEqual(drops, [1])
        self.assertEqual(q.peek()[1], b"a" * 30)

    def test_discard_only_matches_current_head(self):
        q = pipeline.BoundedExportQueue("metrics", maxlen=2)
        q.offer(b"a")
        q.offer(b"b")
        seq, _ = q.peek()
        q.offer(b"c")  # evicts "a" while it is "in flight"
        self.assertFalse(q.discard(seq))
        self.assertEqual(q.peek()[1], b"b")
        self.assertEqual(len(q), 2)

    def test_offer_never_raises(self):
        def boom(signal, n):
            raise RuntimeError("callback failed")

        q = pipeline.BoundedExportQueue("metrics", maxlen=1, on_drop=boom)
        q.offer(b"a")
        q.offer(b"b")  # eviction -> raising callback is swallowed
        q.offer("not-bytes")  # type: ignore[arg-type]
        self.assertEqual(q.peek()[1], b"b")

    def test_invalid_limits_raise(self):
        with self.assertRaises(ValueError):
            pipeline.BoundedExportQueue("metrics", maxlen=0)
        with self.assertRaises(ValueError):
            pipeline.BoundedExportQueue("metrics", max_bytes=0)
        with self.assertRaises(ValueError):
            pipeline.BoundedExportQueue("metrics", maxlen=-1)

    def test_default_byte_cap_is_16_mib(self):
        self.assertEqual(pipeline.DEFAULT_QUEUE_MAX_BYTES, 16 * 1024 * 1024)
        q = pipeline.BoundedExportQueue("metrics")
        self.assertEqual(q.max_bytes, pipeline.DEFAULT_QUEUE_MAX_BYTES)

    def test_concurrent_producers_and_consumer_accounting(self):
        dropped = []
        dlock = threading.Lock()

        def on_drop(signal, n):
            with dlock:
                dropped.append(n)

        q = pipeline.BoundedExportQueue("metrics", maxlen=50, max_bytes=10_000, on_drop=on_drop)
        delivered = []
        stop = threading.Event()

        def consumer():
            while not stop.is_set():
                head = q.peek()
                if head is None:
                    continue
                if q.discard(head[0]):
                    delivered.append(head[0])

        def producer(tag):
            for i in range(500):
                q.offer(f"{tag}-{i}".encode() * 3)

        c = threading.Thread(target=consumer)
        c.start()
        producers = [threading.Thread(target=producer, args=(t,)) for t in range(4)]
        for p in producers:
            p.start()
        for p in producers:
            p.join()
        stop.set()
        c.join()
        self.assertLessEqual(len(q), 50)
        remaining = []
        while (head := q.peek()) is not None:
            remaining.append(head[1])
            q.discard(head[0])
        self.assertEqual(2000, len(delivered) + sum(dropped) + len(remaining))


class DroppedCounterTests(unittest.TestCase):
    def test_not_registered_until_requested(self):
        mm = MetricsManager()
        self.assertNotIn("postoffice_otel_dropped", mm.get_metrics_text())

    def test_same_object_and_signal_label(self):
        mm = MetricsManager()
        c = mm.otel_dropped_counter()
        self.assertIs(c, mm.otel_dropped_counter())
        c.labels(signal="metrics").inc(2)
        text = mm.get_metrics_text()
        self.assertIn('postoffice_otel_dropped_total{signal="metrics"} 2.0', text)

    def test_concurrent_get_or_create_returns_one_object(self):
        mm = MetricsManager()
        results = []
        barrier = threading.Barrier(8)

        def go():
            barrier.wait()
            results.append(mm.otel_dropped_counter())

        threads = [threading.Thread(target=go) for _ in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(len({id(r) for r in results}), 1)

    def test_independent_per_manager(self):
        a, b = MetricsManager(), MetricsManager()
        a.otel_dropped_counter().labels(signal="metrics").inc()
        self.assertIsNot(a.otel_dropped_counter(), b.otel_dropped_counter())
        self.assertNotIn('signal="metrics"', b.get_metrics_text())

    def test_repeated_calls_after_restart_never_raise(self):
        mm = MetricsManager()
        for _ in range(3):
            mm.otel_dropped_counter().labels(signal="metrics")


class ExporterDropWiringTests(unittest.TestCase):
    def setUp(self):
        self.collector = FakeOtlpCollector().start()
        self.addCleanup(self.collector.stop)

    def _exporter(self, mm, **kw):
        cfg = OtelConfig(endpoint=self.collector.url + "/v1/metrics", interval_ms=20, timeout_s=1.0)
        exporter = MetricsExporter(cfg, mm, backoff_initial=0.02, backoff_max=0.05, **kw)
        self.addCleanup(exporter.stop)
        return exporter

    def test_start_precreates_zero_series(self):
        mm = MetricsManager()
        exporter = self._exporter(mm)
        exporter.start()
        self.assertIn('postoffice_otel_dropped_total{signal="metrics"} 0.0', mm.get_metrics_text())

    def test_no_exporter_no_family(self):
        mm = MetricsManager()
        self.assertNotIn("otel_dropped", mm.get_metrics_text())

    def test_drops_counted_and_exported_after_recovery(self):
        mm = MetricsManager()
        mm.record_routed("a", "b")
        self.collector.set_mode("down")
        exporter = self._exporter(mm, queue_maxlen=3)
        exporter.start()

        def dropped_value():
            return mm.otel_dropped_counter().labels(signal="metrics")._value.get()

        self.assertTrue(wait_until(lambda: dropped_value() > 0, timeout=5))
        self.collector.set_mode("ok")
        self.collector.clear()

        def has_positive_dropped():
            for req in list(self.collector.requests):
                m = _find_metric(req.json or {"resourceMetrics": []}, "postoffice_otel_dropped_total")
                if m is None:
                    continue
                for dp in m["sum"]["dataPoints"]:
                    if float(dp.get("asInt", dp.get("asDouble", 0))) > 0:
                        return True
            return False

        self.assertTrue(wait_until(has_positive_dropped, timeout=5))


class SenderClassificationTests(unittest.TestCase):
    def setUp(self):
        self.collector = FakeOtlpCollector().start()
        self.addCleanup(self.collector.stop)

    def sender(self, timeout_s=2.0, headers=None, path="/v1/metrics"):
        return pipeline.OtlpHttpSender(self.collector.url + path, headers or {}, timeout_s)

    def test_200_empty_body_is_ok_single_request(self):
        res = self.sender().post(b"{}")
        self.assertEqual(res.outcome, "ok")
        self.assertEqual(len(self.collector.requests), 1)

    def test_200_partial_success_logged_not_retried(self):
        evil = "bad\x1b[31mstuff\n" + ("x" * 500)
        body = json.dumps(
            {"partialSuccess": {"rejectedDataPoints": "2", "errorMessage": evil}}
        ).encode()
        self.collector.set_response(200, body=body)
        with self.assertLogs("postoffice.otel", level="WARNING") as cm:
            res = self.sender().post(b"{}")
        self.assertEqual(res.outcome, "ok")
        self.assertEqual(len(self.collector.requests), 1)
        text = "\n".join(cm.output)
        self.assertIn("2", text)
        self.assertNotIn("\x1b", text)
        self.assertNotIn("x" * 201, text)
        self.assertEqual(len(cm.records), 1)
        self.assertNotIn("\n", cm.records[0].getMessage())

    def test_other_2xx_ok(self):
        for status in (202, 204):
            self.collector.set_response(status, body=b"")
            self.assertEqual(self.sender().post(b"{}").outcome, "ok", status)

    def test_retryable_statuses(self):
        for status in (429, 502, 503, 504):
            self.collector.set_response(status)
            res = self.sender().post(b"{}")
            self.assertEqual(res.outcome, "retry", status)

    def test_retry_after_parsing(self):
        cases = {
            "2": 2.0,
            "Wed, 21 Oct 2026 07:28:00 GMT": None,
            "-3": None,
            "soon": None,
            "1.5": None,
        }
        for value, expected in cases.items():
            self.collector.set_response(503, headers={"Retry-After": value})
            res = self.sender().post(b"{}")
            self.assertEqual(res.outcome, "retry")
            self.assertEqual(res.retry_after, expected, value)

    def test_non_retryable_statuses_drop(self):
        for status in (400, 401, 404, 500):
            self.collector.set_response(status)
            res = self.sender().post(b"{}")
            self.assertEqual(res.outcome, "drop", status)
            self.assertEqual(res.detail, f"HTTP {status}")

    def test_redirect_not_followed(self):
        other = FakeOtlpCollector().start()
        self.addCleanup(other.stop)
        self.collector.set_response(302, headers={"Location": other.url + "/x"})
        res = self.sender().post(b"{}")
        self.assertEqual(res.outcome, "drop")
        self.assertEqual(len(self.collector.requests), 1)
        self.assertEqual(len(other.requests), 0)

    def test_connection_refused_retries(self):
        self.collector.set_mode("down")
        res = self.sender().post(b"{}")
        self.assertEqual(res.outcome, "retry")
        self.assertEqual(res.detail, "ConnectionRefusedError")

    def test_read_timeout_retries(self):
        self.collector.set_mode("slow")
        self.collector.set_delay(0.6)
        start = time.monotonic()
        res = self.sender(timeout_s=0.1).post(b"{}")
        self.assertEqual(res.outcome, "retry")
        self.assertLess(time.monotonic() - start, 0.55)
        self.assertEqual(res.detail, "TimeoutError")

    def test_request_shape(self):
        sender = self.sender(
            headers={"X-Api-Key": "secret-k", "content-type": "text/evil", "Connection": "keep-alive"},
            path="/v1/metrics?a=b",
        )
        self.assertEqual(sender.post(b'{"a":1}').outcome, "ok")
        req = self.collector.requests[0]
        self.assertEqual(req.method, "POST")
        self.assertEqual(req.path, "/v1/metrics?a=b")
        self.assertEqual(req.headers["content-type"], "application/json")
        self.assertEqual(req.headers["connection"], "close")
        self.assertTrue(req.headers["user-agent"].startswith("postoffice-otel"))
        self.assertEqual(req.headers["x-api-key"], "secret-k")

    def test_default_path_is_slash(self):
        s = pipeline.OtlpHttpSender(self.collector.url, {}, 2.0)
        self.assertEqual(s.post(b"{}").outcome, "ok")
        self.assertEqual(self.collector.requests[0].path, "/")

    def test_large_response_body_is_bounded(self):
        self.collector.set_response(200, body=b"z" * (1024 * 1024))
        start = time.monotonic()
        res = self.sender().post(b"{}")
        self.assertEqual(res.outcome, "ok")
        self.assertLess(time.monotonic() - start, 2.0)


class SenderMockTests(unittest.TestCase):
    def _conn(self, status=200, body=b"{}", headers=None):
        conn = MagicMock()
        resp = MagicMock()
        resp.status = status
        resp.read.return_value = body
        resp.getheader.side_effect = lambda name, default=None: (headers or {}).get(name, default)
        conn.getresponse.return_value = resp
        return conn, resp

    def test_https_uses_verifying_context(self):
        conn, _ = self._conn()
        with mock.patch("http.client.HTTPSConnection", return_value=conn) as https, \
                mock.patch("http.client.HTTPConnection") as http_cls:
            res = pipeline.OtlpHttpSender("https://collector.example:4318/v1/metrics", {}, 1.0).post(b"{}")
        self.assertEqual(res.outcome, "ok")
        http_cls.assert_not_called()
        ctx = https.call_args.kwargs["context"]
        self.assertIsInstance(ctx, ssl.SSLContext)
        self.assertTrue(ctx.check_hostname)
        self.assertEqual(ctx.verify_mode, ssl.CERT_REQUIRED)
        conn.close.assert_called()

    def test_http_never_uses_https_connection(self):
        conn, _ = self._conn()
        with mock.patch("http.client.HTTPConnection", return_value=conn), \
                mock.patch("http.client.HTTPSConnection") as https:
            pipeline.OtlpHttpSender("http://collector.example:4318/v1/metrics", {}, 1.0).post(b"{}")
        https.assert_not_called()

    def test_response_read_is_capped(self):
        conn, resp = self._conn()
        with mock.patch("http.client.HTTPConnection", return_value=conn):
            pipeline.OtlpHttpSender("http://h:1/", {}, 1.0).post(b"{}")
        self.assertTrue(resp.read.called)
        for call in resp.read.call_args_list:
            self.assertTrue(call.args)
            self.assertLessEqual(call.args[0], 65536)

    def test_ssl_error_retries_with_class_name(self):
        conn, _ = self._conn()
        conn.request.side_effect = ssl.SSLError("secret-detail-should-not-leak")
        with mock.patch("http.client.HTTPSConnection", return_value=conn):
            res = pipeline.OtlpHttpSender("https://u:pw@h:4318/", {}, 1.0).post(b"{}")
        self.assertEqual(res.outcome, "retry")
        self.assertEqual(res.detail, "SSLError")
        conn.close.assert_called()

    def test_http_exception_retries(self):
        conn, _ = self._conn()
        conn.getresponse.side_effect = http.client.BadStatusLine("x")
        with mock.patch("http.client.HTTPConnection", return_value=conn):
            res = pipeline.OtlpHttpSender("http://h:1/", {}, 1.0).post(b"{}")
        self.assertEqual(res.outcome, "retry")
        self.assertEqual(res.detail, "BadStatusLine")

    def test_invalid_header_value_drops_without_raising(self):
        conn, _ = self._conn()
        conn.request.side_effect = ValueError("Invalid header value")
        with mock.patch("http.client.HTTPConnection", return_value=conn):
            res = pipeline.OtlpHttpSender("http://h:1/", {"x": "a\nb"}, 1.0).post(b"{}")
        self.assertEqual(res.outcome, "drop")
        conn.close.assert_called()

    def test_unexpected_exception_never_escapes(self):
        conn, _ = self._conn()
        conn.request.side_effect = RuntimeError("boom")
        with mock.patch("http.client.HTTPConnection", return_value=conn):
            res = pipeline.OtlpHttpSender("http://h:1/", {}, 1.0).post(b"{}")
        self.assertEqual(res.outcome, "retry")

    def test_logs_never_contain_headers_or_userinfo(self):
        conn, _ = self._conn(status=400)
        with mock.patch("http.client.HTTPSConnection", return_value=conn), \
                self.assertLogs("postoffice.otel", level="DEBUG") as cm:
            sender = pipeline.OtlpHttpSender(
                "https://user:pw@h:4318/v1/metrics", {"Authorization": "Bearer tok"}, 1.0
            )
            res = sender.post(b"{}")
            pipeline.logger.debug("sentinel")
        self.assertEqual(res.outcome, "drop")
        joined = "\n".join(cm.output) + res.detail
        for leak in ("user", "pw", "Bearer", "tok"):
            self.assertNotIn(leak, joined.replace("sentinel", ""))


class _Rng:
    def __init__(self, upper):
        self.upper = upper

    def uniform(self, a, b):
        return b if self.upper else a


class BackoffTests(unittest.TestCase):
    def test_exponential_bases_and_cap(self):
        for failures, base in ((1, 1.0), (2, 2.0), (3, 4.0), (8, 60.0)):
            hi = pipeline.compute_backoff(failures, 1.0, 60.0, _Rng(True))
            lo = pipeline.compute_backoff(failures, 1.0, 60.0, _Rng(False))
            self.assertAlmostEqual(hi, base)
            self.assertAlmostEqual(lo, base / 2)

    def test_real_rng_stays_in_equal_jitter_range(self):
        import random

        rng = random.Random(7)
        for _ in range(200):
            d = pipeline.compute_backoff(3, 1.0, 60.0, rng)
            self.assertGreaterEqual(d, 2.0)
            self.assertLessEqual(d, 4.0)

    def test_huge_failure_count_does_not_overflow(self):
        self.assertAlmostEqual(pipeline.compute_backoff(1000, 1.0, 60.0, _Rng(True)), 60.0)

    def test_retry_after_honored_and_clamped(self):
        self.assertEqual(pipeline.compute_backoff(5, 1.0, 60.0, _Rng(True), retry_after=3), 3.0)
        self.assertEqual(pipeline.compute_backoff(5, 1.0, 60.0, _Rng(True), retry_after=500), 60.0)
        self.assertEqual(pipeline.compute_backoff(5, 1.0, 60.0, _Rng(True), retry_after=0), 0.0)
        self.assertEqual(pipeline.compute_backoff(5, 1.0, 60.0, _Rng(True), retry_after=-4), 0.0)


class _ScriptedSender:
    """Stub sender returning scripted SendResults (then ``ok``) or raising scripted exceptions."""

    def __init__(self, script=()):
        self.script = list(script)
        self.calls = 0
        self.payloads = []

    def post(self, payload):
        self.calls += 1
        self.payloads.append(payload)
        if self.script:
            item = self.script.pop(0)
            if isinstance(item, Exception):
                raise item
            return item
        return pipeline.SendResult("ok")


class _BlockingSender:
    def __init__(self):
        self.entered = threading.Event()
        self.release = threading.Event()

    def post(self, payload):
        self.entered.set()
        self.release.wait(10)
        return pipeline.SendResult("ok")


class WorkerOutageTests(unittest.TestCase):
    def setUp(self):
        self.collector = FakeOtlpCollector().start()
        self.addCleanup(self.collector.stop)
        self.drops = []
        self._dlock = threading.Lock()

    def on_drop(self, signal, n):
        with self._dlock:
            self.drops.append(n)

    def dropped(self):
        with self._dlock:
            return sum(self.drops)

    def make(self, *, maxlen=5, timeout_s=1.0, produce=None, interval_s=0.02, sender=None,
             backoff_initial=0.02, backoff_max=0.05):
        queue = pipeline.BoundedExportQueue("metrics", maxlen=maxlen, on_drop=self.on_drop)
        sender = sender or pipeline.OtlpHttpSender(self.collector.url + "/v1/metrics", {}, timeout_s)
        worker = pipeline.ExportWorker(
            "metrics", queue, sender, produce=produce, interval_s=interval_s,
            backoff_initial=backoff_initial, backoff_max=backoff_max,
        )
        self.addCleanup(worker.stop)
        return queue, worker

    @staticmethod
    def tagged():
        counter = iter(range(1, 10_000_000))
        return lambda: json.dumps({"tag": next(counter)}).encode()

    def test_bounded_under_outage_keeps_newest(self):
        self.collector.set_mode("down")
        queue, worker = self.make(produce=self.tagged())
        worker.start()
        self.assertTrue(wait_until(lambda: self.dropped() > 0, timeout=5))
        time.sleep(0.2)
        self.assertLessEqual(len(queue), 5)
        self.assertGreater(self.dropped(), 0)
        self.assertGreater(queue.peek()[0], 1)
        self.assertGreaterEqual(worker.consecutive_failures, 1)

    def test_recovery_without_restart_is_fifo(self):
        self.collector.set_mode("down")
        queue, worker = self.make(produce=self.tagged())
        worker.start()
        thread, ident = worker._thread, worker._thread.ident
        self.assertTrue(wait_until(lambda: self.dropped() > 0, timeout=5))
        self.collector.set_mode("ok")
        self.assertTrue(self.collector.wait_for_requests(3, timeout=3))
        tags = [r.json["tag"] for r in list(self.collector.requests)]
        self.assertEqual(tags, sorted(tags))
        self.assertGreater(tags[0], 1)
        self.assertTrue(wait_until(lambda: worker.consecutive_failures == 0, timeout=3))
        self.assertIs(worker._thread, thread)
        self.assertEqual(worker._thread.ident, ident)
        self.assertTrue(worker.is_alive)

    def test_non_retryable_does_not_wedge(self):
        self.collector.set_response(400)
        queue, worker = self.make(maxlen=50, produce=self.tagged())
        worker.start()
        self.assertTrue(self.collector.wait_for_requests(3, timeout=3))
        self.assertTrue(wait_until(lambda: self.dropped() >= 2, timeout=3))
        self.assertLessEqual(len(queue), 3)
        self.assertEqual(worker.consecutive_failures, 0)
        self.collector.set_response(200)
        self.collector.clear()
        self.assertTrue(self.collector.wait_for_requests(2, timeout=3))

    def test_retry_after_honored(self):
        self.collector.set_response(503, headers={"Retry-After": "1"})
        queue, worker = self.make(maxlen=50, produce=self.tagged(), backoff_max=60.0)
        times = []
        orig = worker._sender.post

        def timed(payload):
            times.append(time.monotonic())
            return orig(payload)

        worker._sender.post = timed
        worker.start()
        self.assertTrue(wait_until(lambda: len(times) >= 2, timeout=4))
        self.assertGreaterEqual(times[1] - times[0], 0.9)

    def test_slow_collector_records_failures_and_offer_stays_fast(self):
        self.collector.set_mode("slow")
        self.collector.set_delay(0.6)
        queue, worker = self.make(timeout_s=0.1, produce=self.tagged())
        worker.start()
        self.assertTrue(wait_until(lambda: worker.consecutive_failures >= 1, timeout=3))
        start = time.monotonic()
        for _ in range(100):
            queue.offer(b"x")
        self.assertLess(time.monotonic() - start, 0.5)

    def test_stuck_send_never_blocks_producers_and_stop_is_bounded(self):
        blocker = _BlockingSender()
        queue, worker = self.make(maxlen=2048, sender=blocker)
        queue.offer(b"first")
        worker.start()
        self.assertTrue(blocker.entered.wait(3))
        start = time.monotonic()
        for i in range(1000):
            queue.offer(b"p%d" % i)
        self.assertLess(time.monotonic() - start, 0.5)
        start = time.monotonic()
        with self.assertLogs("postoffice.otel", level="WARNING"):
            worker.stop(join_timeout=0.2)
        self.assertLess(time.monotonic() - start, 1.0)
        self.assertTrue(worker.is_alive)
        blocker.release.set()
        self.assertTrue(wait_until(lambda: not worker.is_alive, timeout=3))

    def test_idle_stop_is_prompt_and_idempotent(self):
        queue, worker = self.make()
        worker.start()
        time.sleep(0.05)
        start = time.monotonic()
        worker.stop()
        self.assertLess(time.monotonic() - start, 0.5)
        self.assertFalse(worker.is_alive)
        worker.stop()
        self.collector.clear()
        queue.offer(b"{}")
        time.sleep(0.2)
        self.assertEqual(len(self.collector.requests), 0)

    def test_thread_is_named_daemon(self):
        queue, worker = self.make()
        worker.start()
        self.assertTrue(worker._thread.daemon)
        self.assertEqual(worker._thread.name, "postoffice-otel-metrics")


class WorkerResilienceTests(unittest.TestCase):
    def make(self, sender, *, produce=None, interval_s=0.01):
        queue = pipeline.BoundedExportQueue("metrics", maxlen=10)
        worker = pipeline.ExportWorker(
            "metrics", queue, sender, produce=produce, interval_s=interval_s,
            backoff_initial=0.01, backoff_max=0.02,
        )
        self.addCleanup(worker.stop)
        return queue, worker

    def test_produce_exception_does_not_kill_thread(self):
        calls = []

        def produce():
            calls.append(1)
            if len(calls) < 3:
                raise RuntimeError("snapshot boom")
            return b"{}"

        sender = _ScriptedSender()
        queue, worker = self.make(sender, produce=produce)
        worker.start()
        self.assertTrue(wait_until(lambda: sender.calls >= 1, timeout=3))
        self.assertGreaterEqual(len(calls), 3)
        self.assertTrue(worker.is_alive)

    def test_sender_exception_is_retry(self):
        sender = _ScriptedSender([RuntimeError("post boom")])
        queue, worker = self.make(sender)
        queue.offer(b"{}")
        worker.start()
        self.assertTrue(wait_until(lambda: len(queue) == 0, timeout=3))
        self.assertGreaterEqual(sender.calls, 2)
        self.assertTrue(worker.is_alive)

    def test_log_policy_warning_then_debug_then_info(self):
        retry = pipeline.SendResult("retry", detail="ConnectionRefusedError")
        sender = _ScriptedSender([retry, retry, retry])
        queue, worker = self.make(sender)
        queue.offer(b"{}")
        with self.assertLogs("postoffice.otel", level="DEBUG") as cm:
            worker.start()
            self.assertTrue(wait_until(lambda: len(queue) == 0, timeout=3))
            worker.stop()
        levels = [r.levelname for r in cm.records if "send" in r.getMessage().lower()
                  or "recover" in r.getMessage().lower() or "resum" in r.getMessage().lower()]
        self.assertEqual(levels.count("WARNING"), 1)
        self.assertEqual(levels[0], "WARNING")
        self.assertGreaterEqual(levels.count("DEBUG"), 2)
        self.assertEqual(levels.count("INFO"), 1)
        self.assertEqual(levels[-1], "INFO")

    def test_failures_reset_after_collector_answers(self):
        retry = pipeline.SendResult("retry", detail="x")
        sender = _ScriptedSender([retry, retry, pipeline.SendResult("drop", detail="HTTP 400")])
        queue, worker = self.make(sender)
        queue.offer(b"{}")
        worker.start()
        self.assertTrue(wait_until(lambda: len(queue) == 0, timeout=3))
        self.assertEqual(worker.consecutive_failures, 0)


if __name__ == "__main__":
    unittest.main()
