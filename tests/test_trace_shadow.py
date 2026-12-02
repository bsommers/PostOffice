"""ShadowHarness is tracing-aware (Phase 12, plan 07, D-03 / T-12-32).

With tracing active on both sides the Python publish kwargs carry ``trace_headers`` and the native
``published`` entries carry ``trace``. The egress comparison ignores exactly those two keys and still
reports every other divergence. Hermetic: loopback ``FakeOtlpCollector``, mock-free capture clients.
"""

import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(__file__))
from fakes_otlp_collector import FakeOtlpCollector  # noqa: E402
from native_otlp_helpers import env_with  # noqa: E402

from postoffice.otel.tracing import Tracer  # noqa: E402
from postoffice.shadow import ShadowHarness  # noqa: E402

TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736"
PARENT_ID = "00f067aa0ba902b7"
SAMPLED = f"00-{TRACE_ID}-{PARENT_ID}-01"
UNSAMPLED = f"00-{TRACE_ID}-{PARENT_ID}-00"


def _topology(harness, **route_kwargs):
    harness.apply_action({"action": "add_broker", "name": "src", "protocol": "mqtt"})
    harness.apply_action({"action": "add_broker", "name": "dst", "protocol": "mqtt"})
    harness.apply_action(
        {
            "action": "add_route",
            "source_broker": "src",
            "source_topic": "in/#",
            "target_broker": "dst",
            "target_topic": "out/x",
            "kwargs": route_kwargs,
        }
    )


class TracedShadowTests(unittest.TestCase):
    def setUp(self):
        self.collector = FakeOtlpCollector().start()
        self.addCleanup(self.collector.stop)

    def _harness(self, traced=True):
        env = env_with()
        if traced:
            env = env_with(
                OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=self.collector.url + "/v1/traces",
                OTEL_BSP_SCHEDULE_DELAY="50",
            )
        with mock.patch.dict(os.environ, env, clear=True):
            harness = ShadowHarness()
            harness.native.start_otlp_export()
        self.addCleanup(harness.native.stop_otlp_export)
        if traced:
            harness.py_router.tracer = Tracer(lambda span: None)
        return harness

    def test_traced_message_reports_no_egress_diff(self):
        harness = self._harness()
        _topology(harness)
        for carrier in (
            {"traceparent": SAMPLED},
            {"traceparent": SAMPLED, "tracestate": "vendor=abc"},
            {"traceparent": UNSAMPLED},
            {"traceparent": "garbage"},
            None,
        ):
            with self.subTest(carrier=carrier):
                kwargs = {"qos": 1}
                if carrier is not None:
                    kwargs["trace_headers"] = carrier
                self.assertEqual(harness.step("src", "in/a", b"hello", kwargs=kwargs), [])

    def test_both_sides_really_carry_the_trace_keys(self):
        """Guards the fixture: without the keys present the normalization would be proven nothing."""
        harness = self._harness()
        _topology(harness)
        harness.step("src", "in/a", b"hello", kwargs={"trace_headers": {"traceparent": SAMPLED}})
        py_pub = harness._py_brokers["dst"].published
        self.assertIn("trace_headers", py_pub[0]["kwargs"])
        nat = harness.native.route(
            "src", "in/a", b"hello", source_kwargs={"trace_headers": {"traceparent": SAMPLED}}, now_sec=50.0
        )
        self.assertIn("trace", nat["published"][0])

    def test_soak_with_tracing_is_clean(self):
        harness = self._harness()
        _topology(harness)
        messages = [
            {
                "source_broker": "src",
                "topic": f"in/{i}",
                "payload": b'{"n":%d}' % i,
                "kwargs": {"trace_headers": {"traceparent": SAMPLED}} if i % 2 else {},
            }
            for i in range(6)
        ]
        report = harness.run_soak(messages)
        self.assertEqual([d for d in report.diffs if not d.field.startswith("metrics:")], [])

    def test_tracing_off_comparison_is_unchanged(self):
        harness = self._harness(traced=False)
        _topology(harness)
        self.assertEqual(harness.step("src", "in/a", b"hello", kwargs={"qos": 1}), [])
        nat = harness.native.route("src", "in/a", b"hello", now_sec=50.0)
        self.assertNotIn("trace", nat["published"][0])

    def test_non_trace_divergence_in_the_target_is_still_reported(self):
        harness = self._harness()
        _topology(harness)
        harness.native.register_broker("extra", "mqtt", {})
        harness.native.add_route("src", "in/#", "extra", "shadow/extra", {})
        diffs = harness.step(
            "src", "in/a", b"hello", kwargs={"trace_headers": {"traceparent": SAMPLED}}
        )
        self.assertEqual([d.field for d in diffs], ["egress"])

    def test_non_trace_kwarg_divergence_is_still_reported(self):
        harness = self._harness()
        harness.apply_action({"action": "add_broker", "name": "src", "protocol": "mqtt"})
        harness.apply_action({"action": "add_broker", "name": "dst", "protocol": "mqtt"})
        # Same route on both engines except one extra kwarg on the Python side only.
        harness.py_router.add_route("src", "in/#", "dst", "out/x", note="py-only")
        harness.native.add_route("src", "in/#", "dst", "out/x", {})
        diffs = harness.step(
            "src", "in/a", b"hello", kwargs={"trace_headers": {"traceparent": SAMPLED}}
        )
        self.assertEqual([d.field for d in diffs], ["egress"])
        # The reported values no longer carry the trace carrier noise.
        py_value, nat_value = diffs[0].python_value, diffs[0].native_value
        self.assertNotIn("trace_headers", py_value[0]["kwargs"])
        self.assertNotIn("trace", nat_value[0])
        self.assertEqual(py_value[0]["kwargs"].get("note"), "py-only")

    def test_similarly_named_keys_are_not_hidden(self):
        """Only exactly ``trace_headers`` (Python kwargs) and ``trace`` (native entry) are normalized."""
        harness = self._harness()
        harness.apply_action({"action": "add_broker", "name": "src", "protocol": "mqtt"})
        harness.apply_action({"action": "add_broker", "name": "dst", "protocol": "mqtt"})
        harness.py_router.add_route("src", "in/#", "dst", "out/x", trace_note="x")
        harness.native.add_route("src", "in/#", "dst", "out/x", {})
        diffs = harness.step("src", "in/a", b"hello")
        self.assertEqual([d.field for d in diffs], ["egress"])

    def test_extra_python_target_is_still_reported_with_tracing_active(self):
        harness = self._harness()
        _topology(harness)
        harness.apply_action({"action": "add_broker", "name": "other", "protocol": "mqtt"})
        harness.py_router.add_route("src", "in/#", "other", "out/other")
        diffs = harness.step(
            "src", "in/a", b"hello", kwargs={"trace_headers": {"traceparent": SAMPLED}}
        )
        self.assertEqual(diffs[0].field, "egress")


if __name__ == "__main__":
    unittest.main()
