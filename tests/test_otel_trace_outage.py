"""Collector-outage safety for the Python and native tracers (Phase 12, plan 07, OTEL-06, 12-CONTRACT.md C9).

A down, slow or erroring collector must never block, drop or slow routing and acks in either engine; the
Python span ring and the native queues stay bounded (drop-oldest) with every drop counted as
``postoffice_otel_dropped_total{signal="traces"}``; export resumes after recovery without a restart.
Hermetic: loopback ``FakeOtlpCollector``, mocked clients, no real timers beyond the exporter flush interval.
The native half needs a freshly built ``libpostoffice.so``.
"""

import os
import re
import sys
import threading
import time
import unittest
from unittest import mock
from unittest.mock import MagicMock

sys.path.insert(0, os.path.dirname(__file__))
from fakes_otlp_collector import FakeOtlpCollector, flatten_spans, wait_until  # noqa: E402
from native_otlp_helpers import env_with, native_trace_threads, routed_engine  # noqa: E402

from postoffice.app import PostOffice  # noqa: E402
from postoffice.metrics import MetricsManager  # noqa: E402
from postoffice.native import NativeEngine  # noqa: E402
from postoffice.otel import pipeline  # noqa: E402
from postoffice.otel.config import OtelConfig  # noqa: E402
from postoffice.otel.trace_export import DEFAULT_RING_CAP, TraceExporter  # noqa: E402

TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736"
PARENT_ID = "00f067aa0ba902b7"
TP_SAMPLED = f"00-{TRACE_ID}-{PARENT_ID}-01"
FRESH_TRACE = "0af7651916cd43dd8448eb211c80319c"
DROPPED_RE = re.compile(r'postoffice_otel_dropped_total\{signal="traces"\} ([0-9.e+]+)')
PY_THREAD = "postoffice-otel-traces"


def _dropped(text):
    match = DROPPED_RE.search(text)
    return float(match.group(1)) if match else None


def _traces_env(collector, **extra):
    env = {k: v for k, v in os.environ.items() if not k.startswith("OTEL_")}
    env["OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"] = collector.url + "/v1/traces"
    env["OTEL_BSP_SCHEDULE_DELAY"] = "20"
    env.update(extra)
    return env


def _spans(collector):
    return flatten_spans(list(collector.requests))


def _py_threads():
    return [t for t in threading.enumerate() if t.name == PY_THREAD]


class PythonTracerOutageTests(unittest.TestCase):
    def setUp(self):
        self.collector = FakeOtlpCollector().start()
        self.addCleanup(self.collector.stop)
        for name, value in (("DEFAULT_BACKOFF_INITIAL", 0.02), ("DEFAULT_BACKOFF_MAX", 0.1)):
            patcher = mock.patch.object(pipeline, name, value)
            patcher.start()
            self.addCleanup(patcher.stop)
        patcher = mock.patch("postoffice.registry.ClientRegistry.create_client")
        factory = patcher.start()
        self.addCleanup(patcher.stop)

        def make(protocol, name, router, **kwargs):
            client = MagicMock()
            client.name = name

            def publish(topic, msg, on_confirm=None, on_error=None, **kw):
                if on_confirm:
                    on_confirm()

            client.publish.side_effect = publish
            return client

        factory.side_effect = make

    def _po(self, **env_extra):
        with mock.patch.dict(os.environ, _traces_env(self.collector, **env_extra), clear=True):
            po = PostOffice()
            self.addCleanup(po.stop)
            po.add_broker("src", "mqtt")
            po.add_broker("dst", "mqtt")
            po.add_route("src", "in/#", "dst", "out/x")
            po.start()
        return po

    @staticmethod
    def _route_n(po, n, carrier=None):
        acks = []
        worst = 0.0
        kwargs = {} if carrier is None else {"trace_headers": carrier}
        for _ in range(n):
            t0 = time.perf_counter()
            po.router.route("src", "in/a", b"x", ack_fn=lambda: acks.append(1), **dict(kwargs))
            worst = max(worst, time.perf_counter() - t0)
        return len(acks), worst

    def _assert_routing_unaffected(self, po, n=1000, reached=True):
        acks, worst = self._route_n(po, n)
        self.assertEqual(acks, n)
        self.assertLess(worst, 1.0, f"a route call took {worst:.3f}s")
        self.assertIsNotNone(po.router.tracer)  # the tracer keeps accepting spans
        if reached:  # guards against a vacuous pass: the exporter really talked to the misbehaving collector
            self.assertTrue(self.collector.wait_for_requests(1, 5.0), "the exporter never reached the collector")

    def test_collector_down_never_blocks_drops_or_slows_routing(self):
        self.collector.set_mode("down")
        po = self._po()
        self._assert_routing_unaffected(po, reached=False)

    def test_slow_collector_with_a_short_timeout_never_blocks_routing(self):
        self.collector.set_mode("slow")
        self.collector.set_delay(1.0)
        po = self._po(OTEL_EXPORTER_OTLP_TRACES_TIMEOUT="200")
        self._assert_routing_unaffected(po)

    def test_429_response_never_blocks_routing(self):
        self.collector.set_response(429, {"Retry-After": "1"})
        po = self._po()
        self._assert_routing_unaffected(po)

    def test_500_response_never_blocks_routing(self):
        self.collector.set_response(500)
        po = self._po()
        self._assert_routing_unaffected(po)

    def test_503_response_never_blocks_routing(self):
        self.collector.set_response(503)
        po = self._po()
        self._assert_routing_unaffected(po)

    def test_exactly_one_traces_thread_runs_and_it_ends_on_stop(self):
        before = len(_py_threads())
        po = self._po()
        self.assertEqual(len(_py_threads()) - before, 1)
        po.stop()
        self.assertTrue(wait_until(lambda: len(_py_threads()) == before, timeout=3.0))

    def test_export_resumes_after_recovery_without_a_restart(self):
        self.collector.set_mode("down")
        po = self._po()
        exporter = po._trace_exporter
        thread_before = [t.ident for t in _py_threads()]
        acks, _worst = self._route_n(po, 50)
        self.assertEqual(acks, 50)
        self.assertTrue(wait_until(lambda: exporter.consecutive_failures >= 1, timeout=5.0))
        self.collector.set_mode("ok")
        self._route_n(po, 1, carrier={"traceparent": f"00-{FRESH_TRACE}-{PARENT_ID}-01"})
        self.assertTrue(
            wait_until(lambda: any(s["traceId"] == FRESH_TRACE for s in _spans(self.collector)), timeout=10.0),
            "no span arrived after the collector returned",
        )
        self.assertIs(po._trace_exporter, exporter)
        self.assertEqual([t.ident for t in _py_threads()], thread_before)

    def test_stop_returns_promptly_while_the_exporter_is_backing_off(self):
        self.collector.set_mode("down")
        with mock.patch.object(pipeline, "DEFAULT_BACKOFF_INITIAL", 1.0), mock.patch.object(
            pipeline, "DEFAULT_BACKOFF_MAX", 30.0
        ):
            po = self._po()
            self._route_n(po, 20)
            self.assertTrue(wait_until(lambda: po._trace_exporter.consecutive_failures >= 1, timeout=5.0))
        t0 = time.monotonic()
        po.stop()
        elapsed = time.monotonic() - t0
        self.assertLess(elapsed, 2.5, f"stop blocked {elapsed:.2f}s")
        self.assertTrue(wait_until(lambda: not _py_threads(), timeout=3.0))

    def test_span_ring_stays_at_its_cap_and_every_eviction_is_counted(self):
        metrics = MetricsManager()
        config = OtelConfig(endpoint=self.collector.url + "/v1/traces")
        exporter = TraceExporter(config, metrics)  # never started: nothing drains the ring
        sink_total = 0
        messages = 1500  # two finished spans per message
        for _ in range(messages):
            scope = exporter.tracer.start_ingress("src", "mqtt", "in/a", 1, None)
            scope.begin_route()
            scope.finish()
            sink_total += 2
        ring = exporter._ring
        self.assertEqual(ring.cap, DEFAULT_RING_CAP)
        self.assertEqual(len(ring), 2048)
        self.assertEqual(_dropped(metrics.get_metrics_text()), float(sink_total - 2048))
        # drop-oldest: the retained spans are the newest ones
        retained = ring.drain(2048)
        self.assertEqual(len(retained), 2048)
        self.assertEqual(retained[-1].name, "ingress")

    def test_dropped_counter_never_decreases_under_batch_pressure(self):
        self.collector.set_mode("down")
        metrics = MetricsManager()
        config = OtelConfig(endpoint=self.collector.url + "/v1/traces")
        exporter = TraceExporter(
            config, metrics, flush_interval_s=0.02, queue_maxlen=2, backoff_initial=0.02, backoff_max=0.05
        )
        exporter.start()
        self.addCleanup(exporter.stop)
        samples = []
        for _ in range(12):
            for _ in range(300):  # 600 spans: more than one 512-span payload per burst
                scope = exporter.tracer.start_ingress("src", "mqtt", "in/a", 1, None)
                scope.begin_route()
                scope.finish()
            time.sleep(0.04)
            samples.append(_dropped(metrics.get_metrics_text()) or 0.0)
            self.assertLessEqual(exporter.queue_depth, 2)
        self.assertEqual(samples, sorted(samples))
        self.assertTrue(all(s >= 0.0 for s in samples))
        self.assertGreater(samples[-1], 0.0)
        self.assertLessEqual(len(exporter._ring), DEFAULT_RING_CAP)


class NativeTracerOutageTests(unittest.TestCase):
    def setUp(self):
        NativeEngine().metrics_text()  # load the library before patching the environment
        self.base_threads = native_trace_threads()
        self.collector = FakeOtlpCollector().start()
        self.addCleanup(self.collector.stop)

    def _engine(self, collector=None, **extra):
        collector = collector or self.collector
        env = env_with(
            OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=collector.url + "/v1/traces",
            OTEL_BSP_SCHEDULE_DELAY="20",
            **extra,
        )
        with mock.patch.dict(os.environ, env, clear=True):
            engine = routed_engine(messages=0)
            self.addCleanup(engine.stop_otlp_export)
            engine.start_otlp_export()
        return engine

    @staticmethod
    def _drive(engine, n, tp=TP_SAMPLED, end=True):
        worst = 0.0
        acked = 0
        for _ in range(n):
            t0 = time.perf_counter()
            out = engine.route(
                "src", "in/a", b"x", source_kwargs={"trace_headers": {"traceparent": tp}}, now_sec=10.0
            )
            if end:
                engine.end_egress(out["published"][0]["trace"]["span"], True)
            worst = max(worst, time.perf_counter() - t0)
            acked += 1 if out["acked"] else 0
        return acked, worst

    def _assert_prompt(self, engine, n=1000, reached=False):
        acked, worst = self._drive(engine, n)
        self.assertEqual(acked, n)
        self.assertLess(worst, 1.0, f"a routed call blocked {worst:.3f}s")
        if reached:  # guards against a vacuous pass: the exporter really talked to the collector
            self.assertTrue(self.collector.wait_for_requests(1, 5.0), "the exporter never reached the collector")

    def test_collector_down_never_blocks_routing_and_the_drop_counter_never_decreases(self):
        self.collector.set_mode("down")
        engine = self._engine()
        samples = []
        for _ in range(5):
            self._assert_prompt(engine, 400)
            samples.append(_dropped(engine.metrics_text()))
        self.assertIsNotNone(samples[0])
        self.assertEqual(samples, sorted(samples))
        self.assertTrue(all(s >= 0.0 for s in samples))

    def test_slow_collector_does_not_block_routing(self):
        self.collector.set_mode("slow")
        self.collector.set_delay(5.0)
        engine = self._engine()
        self._assert_prompt(engine, reached=True)

    def test_429_response_does_not_block_routing(self):
        self.collector.set_response(429, {"Retry-After": "1"})
        self._assert_prompt(self._engine(), reached=True)

    def test_500_response_does_not_block_routing(self):
        self.collector.set_response(500)
        self._assert_prompt(self._engine(), reached=True)

    def test_503_response_does_not_block_routing(self):
        self.collector.set_response(503)
        self._assert_prompt(self._engine(), reached=True)

    def test_exactly_one_traces_thread_regardless_of_outage_and_it_ends_on_stop(self):
        self.collector.set_mode("down")
        engine = self._engine()
        self._assert_prompt(engine, 300)
        self.assertEqual(native_trace_threads() - self.base_threads, 1)
        engine.stop_otlp_export()
        self.assertTrue(wait_until(lambda: native_trace_threads() == self.base_threads, timeout=5.0))

    def test_open_egress_overflow_is_bounded_and_counted_as_traces_drops(self):
        engine = self._engine()
        acked, worst = self._drive(engine, 5000, end=False)  # nothing ever completes an egress
        self.assertEqual(acked, 5000)
        self.assertLess(worst, 1.0)
        dropped = _dropped(engine.metrics_text())
        self.assertIsNotNone(dropped)
        self.assertGreaterEqual(dropped, 5000 - 4096)  # table cap 4096, drop-oldest, one drop each

    def test_export_resumes_after_recovery_without_a_restart(self):
        self.collector.set_mode("down")
        engine = self._engine()
        self._assert_prompt(engine, 200)
        self.collector.set_mode("ok")
        self._drive(engine, 1, tp=f"00-{FRESH_TRACE}-{PARENT_ID}-01")
        self.assertTrue(
            wait_until(lambda: any(s["traceId"] == FRESH_TRACE for s in _spans(self.collector)), timeout=20.0),
            "the exporter did not deliver a new span after the collector returned",
        )
        self.assertEqual(native_trace_threads() - self.base_threads, 1)

    def test_stop_is_bounded_while_the_collector_is_down(self):
        self.collector.set_mode("down")
        engine = self._engine()
        self._drive(engine, 100)
        time.sleep(0.1)  # let the worker fail at least once and start backing off
        t0 = time.monotonic()
        engine.stop_otlp_export()
        elapsed = time.monotonic() - t0
        self.assertLess(elapsed, 2.5, f"stop blocked {elapsed:.2f}s")

    def test_stop_is_bounded_while_the_collector_is_slow(self):
        self.collector.set_mode("slow")
        self.collector.set_delay(30.0)
        engine = self._engine()
        self._drive(engine, 50)
        self.assertTrue(self.collector.wait_for_requests(1, 5.0))
        t0 = time.monotonic()
        engine.stop_otlp_export()
        elapsed = time.monotonic() - t0
        self.assertLess(elapsed, 3.5, f"stop blocked {elapsed:.2f}s")
        self.collector.stop()  # releases the sleeping handler
        self.assertTrue(wait_until(lambda: native_trace_threads() == self.base_threads, timeout=10.0))


if __name__ == "__main__":
    unittest.main()
