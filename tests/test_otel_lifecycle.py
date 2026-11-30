"""Hermetic loopback tests for the OTLP metrics exporter slice (Phase 10, OTEL-01 / OTEL-06).

Tracer end-to-end, fake-collector self-tests and PostOffice lifecycle guarantees.
"""

import http.client
import logging
import os
import re
import sys
import threading
import time
import unittest
from unittest import mock
from unittest.mock import MagicMock, patch

sys.path.insert(0, os.path.dirname(__file__))
from fakes_otlp_collector import FakeOtlpCollector, wait_until  # noqa: E402

from postoffice.app import PostOffice  # noqa: E402


def env_with(**extra):
    """Copy of os.environ minus every OTEL_* key, plus ``extra``.

    When ``extra`` sets an OTLP endpoint without mentioning the traces endpoint or
    ``OTEL_TRACES_EXPORTER``, ``OTEL_TRACES_EXPORTER=none`` is added so metrics-focused suites stay
    metrics-only (a base endpoint also enables traces since Phase 12). Trace tests opt in explicitly.
    """
    env = {k: v for k, v in os.environ.items() if not k.startswith("OTEL_")}
    env.update(extra)
    if (
        ("OTEL_EXPORTER_OTLP_ENDPOINT" in extra or "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT" in extra)
        and "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT" not in extra
        and "OTEL_TRACES_EXPORTER" not in extra
    ):
        # Phase 12 (planning D-08): a base endpoint also enables traces; metrics-only suites opt out.
        env["OTEL_TRACES_EXPORTER"] = "none"
    return env


def otel_threads():
    return [t.name for t in threading.enumerate() if t.name.startswith("postoffice-otel")]


def _post(url_port, path="/v1/metrics", body=b"{}"):
    conn = http.client.HTTPConnection("127.0.0.1", url_port, timeout=3)
    try:
        conn.request("POST", path, body=body, headers={"Content-Type": "application/json", "X-Test": "1"})
        resp = conn.getresponse()
        resp.read()
        return resp.status
    finally:
        conn.close()


def _find_metric(payload, name):
    for rm in payload["resourceMetrics"]:
        for sm in rm["scopeMetrics"]:
            for m in sm["metrics"]:
                if m["name"] == name:
                    return m
    return None


def _attrs(kvs):
    return {kv["key"]: kv["value"]["stringValue"] for kv in kvs}


class _FactoryMixin:
    def patch_clients(self):
        patcher = patch("postoffice.registry.ClientRegistry.create_client")
        mock_create = patcher.start()
        self.addCleanup(patcher.stop)
        self.clients = []

        def factory(protocol, name, router, **kwargs):
            m = MagicMock()
            m.name = name
            self.clients.append(m)
            return m

        mock_create.side_effect = factory


class FakeCollectorSelfTests(unittest.TestCase):
    def test_ok_mode_records_request(self):
        with FakeOtlpCollector() as c:
            self.assertEqual(_post(c.port, body=b'{"a":1}'), 200)
            self.assertTrue(c.wait_for_requests(1))
            r = c.requests[0]
            self.assertEqual(r.path, "/v1/metrics")
            self.assertEqual(r.method, "POST")
            self.assertEqual(r.headers["x-test"], "1")
            self.assertEqual(r.body, b'{"a":1}')
            self.assertEqual(r.json, {"a": 1})

    def test_set_response_status(self):
        with FakeOtlpCollector() as c:
            c.set_response(503)
            self.assertEqual(_post(c.port), 503)

    def test_down_mode_refuses_and_recovers_on_same_port(self):
        with FakeOtlpCollector() as c:
            port = c.port
            c.set_mode("down")
            with self.assertRaises(ConnectionRefusedError):
                _post(port)
            c.set_mode("ok")
            self.assertEqual(c.port, port)
            self.assertEqual(_post(port), 200)

    def test_slow_mode_delays_and_stop_releases(self):
        import time

        c = FakeOtlpCollector().start()
        try:
            c.set_mode("slow")
            c.set_delay(0.3)
            t0 = time.monotonic()
            self.assertEqual(_post(c.port), 200)
            self.assertGreaterEqual(time.monotonic() - t0, 0.25)
            c.set_delay(30.0)
            result = []
            t = threading.Thread(target=lambda: result.append(_safe_post(c.port)), daemon=True)
            t.start()
            self.assertTrue(c.wait_for_requests(2))
        finally:
            t0 = time.monotonic()
            c.stop()
            self.assertLess(time.monotonic() - t0, 3.0)
        t.join(timeout=3.0)
        self.assertFalse(t.is_alive())


def _safe_post(port):
    try:
        return _post(port)
    except Exception as exc:
        return exc


class TracerEndToEndTests(_FactoryMixin, unittest.TestCase):
    def setUp(self):
        self.patch_clients()
        self.collector = FakeOtlpCollector().start()
        self.addCleanup(self.collector.stop)

    def test_counter_reaches_collector_as_otlp_json(self):
        env = env_with(
            OTEL_EXPORTER_OTLP_ENDPOINT=self.collector.url,
            OTEL_METRIC_EXPORT_INTERVAL="50",
        )
        with mock.patch.dict(os.environ, env, clear=True):
            po = PostOffice()
            self.addCleanup(po.stop)
            po.metrics_manager.record_routed("src", "dst")
            po.start()
        self.assertTrue(self.collector.wait_for_requests(1))
        req = self.collector.requests[0]
        self.assertEqual(req.path, "/v1/metrics")
        self.assertEqual(req.headers["content-type"], "application/json")
        payload = req.json
        res_attrs = _attrs(payload["resourceMetrics"][0]["resource"]["attributes"])
        self.assertEqual(res_attrs["service.name"], "postoffice")
        metric = _find_metric(payload, "postoffice_messages_routed_total")
        self.assertIsNotNone(metric)
        self.assertTrue(metric["sum"]["isMonotonic"])
        self.assertEqual(metric["sum"]["aggregationTemporality"], 2)
        dp = metric["sum"]["dataPoints"][0]
        self.assertEqual(
            _attrs(dp["attributes"]),
            {"source_broker": "src", "target_broker": "dst", "status": "success"},
        )
        self.assertEqual(dp["asDouble"], 1.0)
        self.assertRegex(dp["timeUnixNano"], r"^\d+$")
        self.assertRegex(dp["startTimeUnixNano"], r"^\d+$")

    def test_stop_ends_thread_and_traffic(self):
        env = env_with(
            OTEL_EXPORTER_OTLP_ENDPOINT=self.collector.url,
            OTEL_METRIC_EXPORT_INTERVAL="50",
        )
        with mock.patch.dict(os.environ, env, clear=True):
            po = PostOffice()
            po.metrics_manager.record_routed("a", "b")
            po.start()
        self.assertTrue(self.collector.wait_for_requests(1))
        self.assertIn("postoffice-otel-metrics", otel_threads())
        po.stop()
        self.assertEqual(otel_threads(), [])
        n = len(self.collector.requests)
        import time

        time.sleep(0.25)
        self.assertEqual(len(self.collector.requests), n)

    def test_config_fields_are_wired_through_exporter(self):
        from postoffice.otel import MetricsExporter
        from postoffice.otel.config import OtelConfig

        po = PostOffice()
        po.metrics_manager.record_routed("a", "b")
        cfg = OtelConfig(
            endpoint=self.collector.url + "/v1/metrics",
            headers={"x-api-key": "k1"},
            resource_attributes={"service.name": "svc-a", "deployment.environment": "test"},
            interval_ms=50,
            timeout_s=2.0,
        )
        exporter = MetricsExporter(cfg, po.metrics_manager)
        self.addCleanup(exporter.stop)
        exporter.start()
        self.assertTrue(self.collector.wait_for_requests(1))
        req = self.collector.requests[0]
        self.assertEqual(req.headers["x-api-key"], "k1")
        res_attrs = _attrs(req.json["resourceMetrics"][0]["resource"]["attributes"])
        self.assertEqual(res_attrs["service.name"], "svc-a")
        self.assertEqual(res_attrs["deployment.environment"], "test")

    def test_bridge_returns_none_for_empty_registry(self):
        from prometheus_client import CollectorRegistry

        from postoffice.otel.metrics_bridge import registry_to_otlp_json

        self.assertIsNone(registry_to_otlp_json(CollectorRegistry(), {"service.name": "x"}, 10, 5))

    def test_redact_endpoint_strips_userinfo_path_query(self):
        from postoffice.otel.config import redact_endpoint

        self.assertEqual(
            redact_endpoint("https://user:pw@host.example:4318/v1/metrics?k=v"),
            "https://host.example:4318",
        )


class LifecycleTests(_FactoryMixin, unittest.TestCase):
    def setUp(self):
        self.patch_clients()
        self.collector = FakeOtlpCollector().start()
        self.addCleanup(self.collector.stop)

    def _env(self, **extra):
        env = dict(OTEL_EXPORTER_OTLP_ENDPOINT=self.collector.url, OTEL_METRIC_EXPORT_INTERVAL="50")
        env.update(extra)
        return env_with(**env)

    def test_no_config_starts_nothing_and_metrics_unchanged(self):
        with mock.patch.dict(os.environ, env_with(), clear=True), \
                mock.patch("http.client.HTTPConnection") as hc, \
                mock.patch("http.client.HTTPSConnection") as hsc:
            po = PostOffice()
            self.addCleanup(po.stop)
            po.metrics_manager.record_routed("a", "b")
            before = po.metrics_manager.get_metrics_text()
            po.add_broker("b1", "mqtt")
            po.start()
            self.assertEqual(otel_threads(), [])
            po.stop()
            after = po.metrics_manager.get_metrics_text()
            hc.assert_not_called()
            hsc.assert_not_called()
        self.assertEqual(before, after)
        self.assertNotIn("postoffice_otel_dropped", after if isinstance(after, str) else after.decode())

    def test_sdk_disabled_starts_nothing(self):
        with mock.patch.dict(os.environ, self._env(OTEL_SDK_DISABLED="true"), clear=True):
            po = PostOffice()
            self.addCleanup(po.stop)
            po.start()
            self.assertEqual(otel_threads(), [])
            self.assertIsNone(po._otel_exporter)
        import time

        time.sleep(0.2)
        self.assertEqual(len(self.collector.requests), 0)

    def test_constructor_is_side_effect_free(self):
        with mock.patch.dict(os.environ, self._env(), clear=True):
            po = PostOffice()
            self.addCleanup(po.stop)
            self.assertEqual(otel_threads(), [])
            self.assertIsNone(po._otel_exporter)
            import time

            time.sleep(0.2)
            self.assertEqual(len(self.collector.requests), 0)
            po.metrics_manager.record_routed("a", "b")
            po.start()
            self.assertEqual(otel_threads(), ["postoffice-otel-metrics"])

    def test_native_engine_skips_python_exporter(self):
        with mock.patch.dict(os.environ, self._env(), clear=True):
            po = PostOffice()
            self.addCleanup(po.stop)
            po.native_engine = MagicMock()
            po.start()
            self.assertIsNone(po._otel_exporter)
            self.assertEqual(otel_threads(), [])

    def test_start_twice_one_thread_stop_twice_clean(self):
        with mock.patch.dict(os.environ, self._env(), clear=True):
            po = PostOffice()
            self.addCleanup(po.stop)
            po.metrics_manager.record_routed("a", "b")
            po.start()
            first = po._otel_exporter
            po.start()
            self.assertIs(po._otel_exporter, first)
            self.assertEqual(otel_threads(), ["postoffice-otel-metrics"])
            po.stop()
            po.stop()
            self.assertEqual(otel_threads(), [])
            self.assertIsNone(po._otel_exporter)

    def test_restart_builds_fresh_exporter_and_exports_again(self):
        with mock.patch.dict(os.environ, self._env(), clear=True):
            po = PostOffice()
            self.addCleanup(po.stop)
            po.metrics_manager.record_routed("a", "b")
            po.start()
            first = po._otel_exporter
            self.assertTrue(self.collector.wait_for_requests(1))
            po.stop()
            self.collector.clear()
            po.start()
            self.assertIsNotNone(po._otel_exporter)
            self.assertIsNot(po._otel_exporter, first)
            self.assertTrue(self.collector.wait_for_requests(1))

    def test_reset_ends_exporter_thread(self):
        with mock.patch.dict(os.environ, self._env(), clear=True):
            po = PostOffice()
            self.addCleanup(po.stop)
            po.metrics_manager.record_routed("a", "b")
            po.start()
            self.assertEqual(otel_threads(), ["postoffice-otel-metrics"])
            po.reset()
            self.assertEqual(otel_threads(), [])

    def test_exporter_start_failure_does_not_abort_start(self):
        with mock.patch.dict(os.environ, self._env(), clear=True):
            po = PostOffice()
            self.addCleanup(po.stop)
            po.add_broker("b1", "mqtt")
            with mock.patch("postoffice.otel.MetricsExporter.start", side_effect=RuntimeError("boom")):
                with self.assertLogs("postoffice.app", level=logging.WARNING) as logs:
                    po.start()
            self.assertIsNone(po._otel_exporter)
            self.assertTrue(po.is_running)
            self.clients[0].connect.assert_called_once()
            self.assertTrue(any("RuntimeError" in m for m in logs.output))

    def test_from_env_failure_does_not_abort_start(self):
        with mock.patch.dict(os.environ, self._env(), clear=True):
            po = PostOffice()
            self.addCleanup(po.stop)
            po.add_broker("b1", "mqtt")
            with mock.patch("postoffice.otel.MetricsExporter.from_env", side_effect=RuntimeError("boom")):
                with self.assertLogs("postoffice.app", level=logging.WARNING):
                    po.start()
            self.assertIsNone(po._otel_exporter)
            self.clients[0].connect.assert_called_once()

    def test_stop_leaves_no_live_thread_with_healthy_collector(self):
        with mock.patch.dict(os.environ, self._env(), clear=True):
            po = PostOffice()
            po.metrics_manager.record_routed("a", "b")
            po.start()
            self.assertTrue(self.collector.wait_for_requests(1))
            po.stop()
        self.assertFalse(wait_until(lambda: bool(otel_threads()), timeout=0.2))

    def test_traces_opt_out_keeps_the_thread_list_metrics_only(self):
        with mock.patch.dict(os.environ, self._env(OTEL_TRACES_EXPORTER="none"), clear=True):
            po = PostOffice()
            self.addCleanup(po.stop)
            po.start()
            self.assertEqual(otel_threads(), ["postoffice-otel-metrics"])

    def test_base_endpoint_without_opt_out_also_starts_the_traces_thread(self):
        # Pins the Phase 12 default (planning D-08): the base endpoint enables metrics and traces.
        env = {k: v for k, v in self._env().items() if k != "OTEL_TRACES_EXPORTER"}
        with mock.patch.dict(os.environ, env, clear=True):
            po = PostOffice()
            self.addCleanup(po.stop)
            po.start()
            self.assertEqual(sorted(otel_threads()), ["postoffice-otel-metrics", "postoffice-otel-traces"])


class OutageSafetyTests(unittest.TestCase):
    """Facade-level OTEL-06 gate: a failing collector never slows, blocks or loses routing and acks."""

    def setUp(self):
        from postoffice.otel import pipeline

        self.pipeline = pipeline
        self.collector = FakeOtlpCollector().start()
        self.addCleanup(self.collector.stop)
        for name, value in (("DEFAULT_BACKOFF_INITIAL", 0.02), ("DEFAULT_BACKOFF_MAX", 0.1)):
            p = mock.patch.object(pipeline, name, value)
            p.start()
            self.addCleanup(p.stop)
        env = env_with(OTEL_EXPORTER_OTLP_ENDPOINT=self.collector.url, OTEL_METRIC_EXPORT_INTERVAL="20")
        p = mock.patch.dict(os.environ, env, clear=True)
        p.start()
        self.addCleanup(p.stop)
        patcher = patch("postoffice.registry.ClientRegistry.create_client")
        mock_create = patcher.start()
        self.addCleanup(patcher.stop)

        def factory(protocol, name, router, **kwargs):
            m = MagicMock()
            m.name = name

            def fake_publish(topic, msg, on_confirm=None, on_error=None, **kw):
                if on_confirm:
                    on_confirm()

            m.publish.side_effect = fake_publish
            return m

        mock_create.side_effect = factory

    def _make_po(self, **kwargs):
        po = PostOffice(**kwargs)
        self.addCleanup(po.stop)
        po.add_broker("src", "mqtt")
        po.add_broker("dst", "mqtt")
        po.add_route("src", "in/#", "dst", "out/x")
        return po

    @staticmethod
    def _route_n(po, n):
        acks = []

        def ack():
            acks.append(1)

        route = po.router.route
        for _ in range(n):
            route("src", "in/a", b"x", ack_fn=ack)
        return len(acks)

    def _best_rate(self, po, n=3000, reps=3):
        best = 0.0
        for _ in range(reps):
            t0 = time.perf_counter()
            self.assertEqual(self._route_n(po, n), n)
            best = max(best, n / (time.perf_counter() - t0))
        return best

    def _dropped(self, po):
        m = re.search(
            r'postoffice_otel_dropped_total\{signal="metrics"\} ([0-9.e+]+)',
            po.router.metrics.get_metrics_text(),
        )
        return float(m.group(1)) if m else None

    def test_stuck_sender_does_not_block_routing_or_acks(self):
        entered, release = threading.Event(), threading.Event()

        def stuck(_self, payload):
            entered.set()
            release.wait(30)
            return self.pipeline.SendResult("retry", detail="stuck")

        with mock.patch.object(self.pipeline.OtlpHttpSender, "post", stuck):
            po = self._make_po()
            self.addCleanup(release.set)
            po.start()
            self.assertTrue(entered.wait(5), "worker never entered post")
            self.assertEqual(self._route_n(po, 2000), 2000)
            release.set()

    def test_throughput_ratio_under_collector_conditions(self):
        with mock.patch.dict(os.environ, env_with(), clear=True):
            baseline_po = self._make_po()
            baseline_po.start()
            self.assertEqual(otel_threads(), [])
            baseline = self._best_rate(baseline_po)
            baseline_po.stop()
        conditions = {
            "down": lambda c: c.set_mode("down"),
            "503": lambda c: c.set_response(503),
            "500": lambda c: c.set_response(500),
            "slow": lambda c: (c.set_mode("slow"), c.set_delay(1.0)),
        }
        for label, setup in conditions.items():
            with self.subTest(condition=label):
                collector = FakeOtlpCollector().start()
                self.addCleanup(collector.stop)
                setup(collector)
                env = env_with(OTEL_EXPORTER_OTLP_ENDPOINT=collector.url, OTEL_METRIC_EXPORT_INTERVAL="20")
                with mock.patch.dict(os.environ, env, clear=True):
                    cpo = self._make_po()
                    cpo.start()
                exporter = cpo._otel_exporter
                self.assertIsNotNone(exporter)
                if label == "down":
                    self.assertTrue(wait_until(lambda: exporter.consecutive_failures >= 1, 5))
                else:
                    self.assertTrue(collector.wait_for_requests(1, 5))
                rate = self._best_rate(cpo)
                self.assertGreaterEqual(rate, 0.5 * baseline, f"{label}: {rate:.0f}/s vs baseline {baseline:.0f}/s")
                cpo.stop()
                collector.stop()

    def test_scrape_keeps_working_while_collector_down(self):
        self.collector.set_mode("down")
        po = self._make_po(metrics_port=0)
        po.start()
        self.assertTrue(wait_until(lambda: po._otel_exporter.consecutive_failures >= 1, 5))
        self.assertEqual(self._route_n(po, 50), 50)
        port = po.router.metrics.bound_port
        self.assertIsNotNone(port)
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=3)
        try:
            conn.request("GET", "/metrics")
            resp = conn.getresponse()
            body = resp.read().decode()
        finally:
            conn.close()
        self.assertEqual(resp.status, 200)
        self.assertIn("postoffice_messages_routed_total", body)
        t0 = time.monotonic()
        text = po.router.metrics.get_metrics_text()
        self.assertLess(time.monotonic() - t0, 1.0)
        self.assertIn("postoffice_messages_routed_total", text)

    def test_queue_bounded_and_drops_counted_when_collector_down(self):
        self.collector.set_mode("down")
        with mock.patch.object(self.pipeline, "DEFAULT_QUEUE_MAXLEN", 4):
            po = self._make_po()
            po.start()
        exporter = po._otel_exporter
        deadline = time.monotonic() + 0.6
        peak = 0
        while time.monotonic() < deadline:
            peak = max(peak, exporter.queue_depth)
            time.sleep(0.005)
        self.assertLessEqual(peak, 4)
        self.assertGreater(peak, 0)
        self.assertTrue(wait_until(lambda: (self._dropped(po) or 0) > 0, 5))
        self.assertLessEqual(exporter.queue_depth, 4)

    def test_http_500_acks_fire_queue_drains_and_drops_counted(self):
        self.collector.set_response(500)
        po = self._make_po()
        po.start()
        self.assertTrue(self.collector.wait_for_requests(3, 5))
        self.assertEqual(self._route_n(po, 200), 200)
        self.assertTrue(wait_until(lambda: (self._dropped(po) or 0) > 0, 5))
        self.assertTrue(wait_until(lambda: po._otel_exporter.queue_depth <= 1, 5))

    def test_http_503_acks_fire_and_queue_stays_bounded(self):
        self.collector.set_response(503)
        with mock.patch.object(self.pipeline, "DEFAULT_QUEUE_MAXLEN", 5):
            po = self._make_po()
            po.start()
        self.assertTrue(self.collector.wait_for_requests(2, 5))
        self.assertEqual(self._route_n(po, 200), 200)
        deadline = time.monotonic() + 0.5
        while time.monotonic() < deadline:
            self.assertLessEqual(po._otel_exporter.queue_depth, 5)
            time.sleep(0.01)
        self.assertGreaterEqual(po._otel_exporter.consecutive_failures, 1)

    def test_recovery_without_restart_delivers_cumulative_count(self):
        self.collector.set_mode("down")
        po = self._make_po()
        po.start()
        exporter = po._otel_exporter
        thread_before = [t for t in threading.enumerate() if t.name == "postoffice-otel-metrics"]
        self.assertEqual(len(thread_before), 1)
        self.assertTrue(wait_until(lambda: exporter.consecutive_failures >= 1, 5))
        self.assertEqual(self._route_n(po, 50), 50)
        self.collector.set_mode("ok")

        def delivered():
            vals = []
            for req in list(self.collector.requests):
                if req.json is None:
                    continue
                m = _find_metric(req.json, "postoffice_messages_routed_total")
                if m is not None:
                    vals.append(sum(float(dp["asDouble"]) for dp in m["sum"]["dataPoints"]))
            return vals

        self.assertTrue(wait_until(lambda: bool(delivered()) and delivered()[-1] == 50.0, 5))
        vals = delivered()
        self.assertEqual(vals, sorted(vals), "cumulative counter decreased across delivered payloads")
        self.assertIs(po._otel_exporter, exporter)
        thread_after = [t for t in threading.enumerate() if t.name == "postoffice-otel-metrics"]
        self.assertEqual([t.ident for t in thread_after], [t.ident for t in thread_before])
        self.assertTrue(wait_until(lambda: exporter.consecutive_failures == 0, 5))

    def test_stop_is_prompt_and_leaves_no_thread_with_collector_down(self):
        self.collector.set_mode("down")
        po = self._make_po()
        po.start()
        self.assertTrue(wait_until(lambda: po._otel_exporter.consecutive_failures >= 1, 5))
        t0 = time.monotonic()
        po.stop()
        self.assertLess(time.monotonic() - t0, 3.0)
        self.assertEqual(otel_threads(), [])

    def test_queue_depth_read_only_and_zero_after_stop(self):
        from postoffice.otel import MetricsExporter

        self.assertIsNone(MetricsExporter.queue_depth.fset)
        self.collector.set_mode("down")
        po = self._make_po()
        po.start()
        exporter = po._otel_exporter
        self.assertTrue(wait_until(lambda: exporter.queue_depth >= 1, 5))
        po.stop()
        self.assertEqual(exporter.queue_depth, 0)
        never = MetricsExporter(exporter.config, po.metrics_manager)
        self.assertEqual(never.queue_depth, 0)


if __name__ == "__main__":
    unittest.main()
