"""FFI end-to-end, off-by-default, outage and facade tests for native tracing (Phase 12, plan 06).

Covers ``po_engine_trace_end`` through ``NativeEngine.end_egress`` against a loopback collector
(OTEL-03), the inert-when-off guarantees and collector-outage safety (OTEL-06) and the
``PostOffice(use_native_engine=True)`` start/stop wiring. Requires a freshly built
``libpostoffice.so`` (``cargo build --release --manifest-path native/libpostoffice/Cargo.toml``).
"""

import base64
import ctypes
import json
import os
import re
import sys
import time
import unittest
from unittest import mock
from unittest.mock import MagicMock

sys.path.insert(0, os.path.dirname(__file__))
from fakes_otlp_collector import (  # noqa: E402
    FakeOtlpCollector,
    find_span,
    flatten_spans,
    span_attr_map,
    wait_until,
)
from native_otlp_helpers import (  # noqa: E402
    env_with,
    native_otlp_threads,
    native_trace_threads,
    routed_engine,
)

from postoffice.app import PostOffice  # noqa: E402
from postoffice.native import NativeEngine, get_libpostoffice  # noqa: E402

HEADER = os.path.join(os.path.dirname(__file__), "..", "include", "postoffice.h")
TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736"
PARENT_ID = "00f067aa0ba902b7"
TP_SAMPLED = f"00-{TRACE_ID}-{PARENT_ID}-01"
TP_UNSAMPLED = f"00-{TRACE_ID}-{PARENT_ID}-00"
PAYLOAD = b"SECRET-PAYLOAD-7c1d"
TRACES_DROPPED_RE = re.compile(r'postoffice_otel_dropped_total\{signal="traces"\} ([0-9.e+]+)')


def _trace_kwargs(traceparent=TP_SAMPLED, **extra):
    carrier = {"traceparent": traceparent}
    carrier.update(extra)
    return {"trace_headers": carrier}


def _spans(collector):
    return flatten_spans(list(collector.requests))


def _traced_env(collector, **extra):
    """Traces-only environment: explicit traces endpoint and a short batch delay."""
    return env_with(
        OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=collector.url + "/v1/traces",
        OTEL_BSP_SCHEDULE_DELAY="50",
        **extra,
    )


class FfiTraceTests(unittest.TestCase):
    def setUp(self):
        self.collector = FakeOtlpCollector().start()
        self.addCleanup(self.collector.stop)
        NativeEngine().metrics_text()  # load the library before patching the environment
        self.base_threads = native_trace_threads()
        self.base_metric_threads = native_otlp_threads()

    def _engine(self, env=None):
        env = _traced_env(self.collector) if env is None else env
        with mock.patch.dict(os.environ, env, clear=True):
            engine = routed_engine(messages=0)
            self.addCleanup(engine.stop_otlp_export)
            engine.start_otlp_export()
        return engine

    def _route(self, engine, tp=TP_SAMPLED, payload=PAYLOAD):
        outcome = engine.route(
            "src", "in/a", payload, source_kwargs=_trace_kwargs(tp), now_sec=10.0
        )
        return outcome, outcome["published"][0]["trace"]

    def test_route_and_end_egress_export_one_connected_trace(self):
        engine = self._engine()
        _outcome, trace = self._route(engine)
        tp = trace["traceparent"]
        self.assertTrue(tp.startswith(f"00-{TRACE_ID}-"), tp)
        self.assertTrue(tp.endswith("-01"), tp)
        self.assertIsInstance(trace["span"], int)
        self.assertGreaterEqual(trace["span"], 1)
        engine.end_egress(trace["span"], True)
        self.assertTrue(wait_until(lambda: len(_spans(self.collector)) >= 3, timeout=5.0))
        spans = _spans(self.collector)
        self.assertEqual(sorted(s["name"] for s in spans), ["egress", "ingress", "route"])
        ingress, route, egress = (find_span(spans, n) for n in ("ingress", "route", "egress"))
        for s in spans:
            self.assertEqual(s["traceId"], TRACE_ID)
        self.assertEqual(ingress["parentSpanId"], PARENT_ID)
        self.assertEqual(route["parentSpanId"], ingress["spanId"])
        self.assertEqual(egress["parentSpanId"], route["spanId"])
        self.assertEqual(egress["spanId"], tp.split("-")[2])
        self.assertEqual((ingress["kind"], route["kind"], egress["kind"]), (5, 1, 4))
        for s in spans:
            self.assertEqual(s["status"]["code"], 1)
        self.assertEqual(
            span_attr_map(ingress),
            {
                "postoffice.source_broker": "src",
                "messaging.system": "mqtt",
                "messaging.destination.name": "in/a",
                "messaging.message.body.size": str(len(PAYLOAD)),
            },
        )
        self.assertEqual(
            span_attr_map(route),
            {
                "postoffice.source_broker": "src",
                "messaging.destination.name": "in/a",
                "messaging.message.body.size": str(len(PAYLOAD)),
            },
        )
        self.assertEqual(
            span_attr_map(egress),
            {
                "postoffice.route_id": "src:in/a->dst:out/x",
                "postoffice.source_broker": "src",
                "postoffice.target_broker": "dst",
                "messaging.system": "mqtt",
                "messaging.destination.name": "out/x",
                "messaging.message.body.size": str(len(PAYLOAD)),
            },
        )

    def test_no_payload_content_reaches_the_collector(self):
        engine = self._engine()
        _outcome, trace = self._route(engine)
        engine.end_egress(trace["span"], True)
        self.assertTrue(wait_until(lambda: len(_spans(self.collector)) >= 3, timeout=5.0))
        body = b"".join(r.body for r in self.collector.requests)
        self.assertNotIn(PAYLOAD, body)
        self.assertNotIn(base64.b64encode(PAYLOAD), body)
        self.assertNotIn(PAYLOAD.hex().encode(), body)
        self.assertNotIn(b"SECRET", body)

    def test_end_egress_false_exports_error_with_publish_failure_reason(self):
        engine = self._engine()
        _outcome, trace = self._route(engine)
        engine.end_egress(trace["span"], False)
        self.assertTrue(wait_until(lambda: len(_spans(self.collector)) >= 3, timeout=5.0))
        egress = find_span(_spans(self.collector), "egress")
        self.assertEqual(egress["status"]["code"], 2)
        self.assertEqual(span_attr_map(egress)["postoffice.reason"], "publish_failure")

    def test_repeated_unknown_and_zero_handles_are_harmless_and_add_no_span(self):
        engine = self._engine()
        _outcome, trace = self._route(engine)
        engine.end_egress(trace["span"], True)
        self.assertTrue(wait_until(lambda: len(_spans(self.collector)) >= 3, timeout=5.0))
        engine.end_egress(trace["span"], True)  # already ended
        engine.end_egress(trace["span"], False)
        engine.end_egress(0, True)
        engine.end_egress(2**53 - 1, True)  # unknown
        engine.end_egress(2**64 - 1, False)  # unknown, maximal
        time.sleep(0.4)  # several flush intervals
        self.assertEqual(len(_spans(self.collector)), 3)

    def test_traces_thread_lives_while_exporter_runs_and_ends_on_stop(self):
        engine = self._engine()
        self.assertTrue(wait_until(lambda: native_trace_threads() - self.base_threads == 1))
        self.assertEqual(native_otlp_threads(), self.base_metric_threads)  # traces only
        engine.stop_otlp_export()
        self.assertTrue(wait_until(lambda: native_trace_threads() - self.base_threads == 0))

    def test_unsampled_parent_returns_zero_handle_and_exports_nothing(self):
        engine = self._engine()
        _outcome, trace = self._route(engine, tp=TP_UNSAMPLED)
        self.assertEqual(trace["span"], 0)
        self.assertTrue(trace["traceparent"].startswith(f"00-{TRACE_ID}-"))
        self.assertTrue(trace["traceparent"].endswith("-00"))
        engine.end_egress(trace["span"], True)
        time.sleep(0.4)
        self.assertEqual(_spans(self.collector), [])

    def test_tracestate_is_passed_through_and_never_invented(self):
        engine = self._engine()
        out = engine.route(
            "src", "in/a", b"x", source_kwargs=_trace_kwargs(tracestate="vendor=abc"), now_sec=10.0
        )
        self.assertEqual(out["published"][0]["trace"]["tracestate"], "vendor=abc")
        out = engine.route("src", "in/a", b"x", source_kwargs=_trace_kwargs(), now_sec=10.0)
        self.assertNotIn("tracestate", out["published"][0]["trace"])

    def test_traces_dropped_sample_is_present_and_non_negative(self):
        engine = self._engine()
        match = TRACES_DROPPED_RE.search(engine.metrics_text())
        self.assertIsNotNone(match)
        self.assertGreaterEqual(float(match.group(1)), 0.0)


class OffByDefaultTests(unittest.TestCase):
    def setUp(self):
        NativeEngine().metrics_text()
        self.base_threads = native_trace_threads()

    def _route_once(self, engine, kwargs=None):
        return engine.route("src", "in/a", b"hello", source_kwargs=kwargs, now_sec=10.0)

    def test_no_trace_key_identical_outcomes_no_thread_and_noop_end(self):
        with mock.patch.dict(os.environ, env_with(), clear=True):
            first, second = routed_engine(messages=0), routed_engine(messages=0)
            first.start_otlp_export()
            second.start_otlp_export()
            a = self._route_once(first)
            b = self._route_once(second)
        self.assertNotIn("trace", a["published"][0])
        self.assertEqual(json.dumps(a, sort_keys=True), json.dumps(b, sort_keys=True))
        time.sleep(0.2)
        self.assertEqual(native_trace_threads() - self.base_threads, 0)
        for handle in (0, 1, 12345, 2**64 - 1):
            first.end_egress(handle, True)
            first.end_egress(handle, False)

    def test_trace_headers_have_no_effect_when_tracing_is_off(self):
        with mock.patch.dict(os.environ, env_with(), clear=True):
            engine = routed_engine(messages=0)
            engine.start_otlp_export()
            plain = self._route_once(engine)
            carried = self._route_once(engine, _trace_kwargs())
        self.assertNotIn("trace", carried["published"][0])
        self.assertEqual(json.dumps(plain, sort_keys=True), json.dumps(carried, sort_keys=True))

    def test_traces_exporter_none_with_endpoint_stays_off(self):
        collector = FakeOtlpCollector().start()
        self.addCleanup(collector.stop)
        env = env_with(
            OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=collector.url + "/v1/traces",
            OTEL_TRACES_EXPORTER="none",
        )
        with mock.patch.dict(os.environ, env, clear=True):
            engine = routed_engine(messages=0)
            self.addCleanup(engine.stop_otlp_export)
            engine.start_otlp_export()
            out = self._route_once(engine, _trace_kwargs())
        self.assertNotIn("trace", out["published"][0])
        self.assertEqual(native_trace_threads() - self.base_threads, 0)
        self.assertEqual(len(collector.requests), 0)


class OutageTests(unittest.TestCase):
    def setUp(self):
        NativeEngine().metrics_text()
        self.collector = FakeOtlpCollector().start()
        self.addCleanup(self.collector.stop)

    def _engine(self):
        with mock.patch.dict(os.environ, _traced_env(self.collector), clear=True):
            engine = routed_engine(messages=0)
            self.addCleanup(engine.stop_otlp_export)
            engine.start_otlp_export()
        return engine

    def _drive(self, engine, n, tp=TP_SAMPLED):
        worst = 0.0
        for _ in range(n):
            t0 = time.perf_counter()
            out = engine.route("src", "in/a", b"x", source_kwargs=_trace_kwargs(tp), now_sec=10.0)
            engine.end_egress(out["published"][0]["trace"]["span"], True)
            worst = max(worst, time.perf_counter() - t0)
        return worst

    def test_collector_down_never_blocks_routing_and_recovery_needs_no_restart(self):
        self.collector.set_mode("down")
        engine = self._engine()
        worst = self._drive(engine, 2000)
        self.assertLess(worst, 1.0, f"a routed call blocked {worst:.3f}s")
        match = TRACES_DROPPED_RE.search(engine.metrics_text())
        self.assertIsNotNone(match)
        self.assertGreaterEqual(float(match.group(1)), 0.0)
        # Memory stays bounded: a later message still routes and acks immediately.
        self.assertTrue(engine.route("src", "in/a", b"x", now_sec=10.0)["acked"])
        self.collector.set_mode("ok")
        fresh = "0af7651916cd43dd8448eb211c80319c"
        self._drive(engine, 1, tp=f"00-{fresh}-{PARENT_ID}-01")
        self.assertTrue(
            wait_until(
                lambda: any(s["traceId"] == fresh for s in _spans(self.collector)),
                timeout=20.0,
            ),
            "the exporter did not deliver a new span after the collector returned",
        )

    def test_slow_collector_does_not_block_routing(self):
        self.collector.set_mode("slow")
        self.collector.set_delay(5.0)
        engine = self._engine()
        worst = self._drive(engine, 500)
        self.assertLess(worst, 1.0, f"a routed call blocked {worst:.3f}s")


class EndEgressBindingTests(unittest.TestCase):
    def test_ctypes_signature_and_null_engine(self):
        lib = get_libpostoffice()
        self.assertEqual(
            list(lib.po_engine_trace_end.argtypes),
            [ctypes.c_void_p, ctypes.c_uint64, ctypes.c_int32],
        )
        self.assertIs(lib.po_engine_trace_end.restype, ctypes.c_int)
        self.assertEqual(lib.po_engine_trace_end(None, 1, 1), -1)

    def test_header_declares_the_function_and_abi_version_is_unchanged(self):
        with open(HEADER, "r", encoding="utf-8") as fh:
            text = fh.read()
        self.assertIn("po_status_t po_engine_trace_end(", text)
        self.assertIn("define PO_ABI_VERSION 1U", text)

    def test_end_egress_rejects_out_of_range_and_non_int_handles(self):
        with mock.patch.dict(os.environ, env_with(), clear=True):
            engine = NativeEngine()
        for bad in (-1, 2**64, 1.5, "1", None, True):
            with self.subTest(bad=bad):
                with self.assertRaises(ValueError):
                    engine.end_egress(bad)
        for good in (0, 1, 2**64 - 1):
            engine.end_egress(good)
            engine.end_egress(good, ok=False)

    def test_non_ok_status_raises_runtime_error_naming_the_function(self):
        with mock.patch.dict(os.environ, env_with(), clear=True):
            engine = NativeEngine()
        fake = MagicMock()
        fake.po_engine_trace_end.return_value = -9
        engine._lib = fake
        with self.assertRaises(RuntimeError) as ctx:
            engine.end_egress(1)
        self.assertIn("po_engine_trace_end", str(ctx.exception))


class FacadeTraceTests(unittest.TestCase):
    def setUp(self):
        self.collector = FakeOtlpCollector().start()
        self.addCleanup(self.collector.stop)
        NativeEngine().metrics_text()
        self.base_threads = native_trace_threads()
        patcher = mock.patch("postoffice.registry.ClientRegistry.create_client")
        self.mock_create = patcher.start()
        self.addCleanup(patcher.stop)

        def factory(protocol, name, router, **kwargs):
            m = MagicMock()
            m.name = name
            return m

        self.mock_create.side_effect = factory

    def _delta(self):
        return native_trace_threads() - self.base_threads

    def _make(self, metrics_port=None) -> PostOffice:
        po = PostOffice(metrics_port=metrics_port, use_native_engine=True)
        self.addCleanup(po.stop)
        po.add_broker("src", "mqtt")
        po.add_broker("dst", "mqtt")
        po.add_route("src", "in/#", "dst", "out/x")
        return po

    def _lifecycle(self, metrics_port):
        with mock.patch.dict(os.environ, _traced_env(self.collector), clear=True):
            po = self._make(metrics_port=metrics_port)
            self.assertEqual(self._delta(), 0)  # constructor is side-effect free
            po.start()
            self.assertTrue(wait_until(lambda: self._delta() == 1))
            time.sleep(0.15)
            self.assertEqual(self._delta(), 1)  # exactly one traces thread
            out = po.route_native(
                "src", "in/a", b"hello", source_kwargs=_trace_kwargs(), now_sec=10.0
            )
            trace = out["published"][0]["trace"]
            self.assertGreaterEqual(trace["span"], 1)
            po.end_native_egress(trace["span"], ok=True)
            self.assertTrue(wait_until(lambda: len(_spans(self.collector)) >= 3, timeout=5.0))
            egress = find_span(_spans(self.collector), "egress")
            self.assertEqual(egress["status"]["code"], 1)
            po.stop()
            self.assertTrue(wait_until(lambda: self._delta() == 0))

    def test_start_stop_without_metrics_port_runs_one_traces_thread(self):
        self._lifecycle(metrics_port=None)

    def test_start_stop_with_metrics_port_runs_one_traces_thread(self):
        self._lifecycle(metrics_port=0)

    def test_end_native_egress_without_native_engine_raises(self):
        with mock.patch.dict(os.environ, env_with(), clear=True):
            po = PostOffice()
        with self.assertRaises(RuntimeError):
            po.end_native_egress(1)

    def test_tracing_off_facade_is_inert(self):
        with mock.patch.dict(os.environ, env_with(), clear=True):
            po = self._make()
            po.start()
            out = po.route_native("src", "in/a", b"hello", now_sec=10.0)
            self.assertNotIn("trace", out["published"][0])
            po.end_native_egress(1)  # harmless no-op
            time.sleep(0.15)
            self.assertEqual(self._delta(), 0)
            po.stop()


if __name__ == "__main__":
    unittest.main()
