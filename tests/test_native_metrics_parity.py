"""Python-vs-native Prometheus exposition shape parity (phase 09, NMET-04)."""

import re
import unittest
from unittest import mock

from postoffice.metrics import MetricsManager
from postoffice.metrics_parity import (
    FamilyShape,
    ShapeDiff,
    diff_metric_shapes,
    metric_shape,
)
from postoffice.native import NativeEngine
from postoffice.shadow import ShadowHarness

NINE_FAMILIES = {
    "postoffice_messages_routed",
    "postoffice_routing_errors",
    "postoffice_routing_duration_seconds",
    "postoffice_dlq_messages",
    "postoffice_ingress",
    "postoffice_sender_events",
    "postoffice_inflight_messages",
    "postoffice_control_events",
    "postoffice_dlq_refused",
}

BASE = (
    "# HELP postoffice_sender_events_total Events\n"
    "# TYPE postoffice_sender_events_total counter\n"
    'postoffice_sender_events_total{source_broker="a",category="x"} 1.0\n'
    "# HELP postoffice_inflight_messages Inflight\n"
    "# TYPE postoffice_inflight_messages gauge\n"
    'postoffice_inflight_messages{source_broker="a"} 0.0\n'
    "# HELP postoffice_routing_duration_seconds Duration\n"
    "# TYPE postoffice_routing_duration_seconds histogram\n"
    'postoffice_routing_duration_seconds_bucket{source_broker="a",le="0.5"} 1.0\n'
    'postoffice_routing_duration_seconds_bucket{source_broker="a",le="+Inf"} 1.0\n'
    'postoffice_routing_duration_seconds_count{source_broker="a"} 1.0\n'
    'postoffice_routing_duration_seconds_sum{source_broker="a"} 0.1\n'
)

CREATED = (
    "# HELP postoffice_sender_events_created Events\n"
    "# TYPE postoffice_sender_events_created gauge\n"
    'postoffice_sender_events_created{source_broker="a",category="x"} 1.7e9\n'
)


def _kinds(diffs):
    return sorted(d.kind for d in diffs)


class MetricShapeHelperTests(unittest.TestCase):
    def test_identical_text_has_no_diffs(self):
        self.assertEqual(diff_metric_shapes(BASE, BASE), [])

    def test_created_gauges_are_ignored(self):
        self.assertEqual(diff_metric_shapes(BASE + CREATED, BASE), [])
        self.assertNotIn("postoffice_sender_events_created", metric_shape(BASE + CREATED))

    def test_missing_in_native(self):
        native = BASE.replace("postoffice_inflight_messages", "zz_other")
        kinds = _kinds(diff_metric_shapes(BASE, native))
        self.assertIn("missing_in_native", kinds)

    def test_missing_in_python(self):
        py = "\n".join(
            ln for ln in BASE.splitlines() if "postoffice_inflight_messages" not in ln
        ) + "\n"
        diffs = diff_metric_shapes(py, BASE)
        self.assertEqual(_kinds(diffs), ["missing_in_python"])
        self.assertEqual(diffs[0].family, "postoffice_inflight_messages")

    def test_renamed_family_yields_both_sides(self):
        native = BASE.replace("postoffice_routing_duration_seconds", "postoffice_route_secs")
        diffs = diff_metric_shapes(BASE, native)
        self.assertEqual(_kinds(diffs), ["missing_in_native", "missing_in_python"])

    def test_type_mismatch(self):
        native = BASE.replace(
            "# TYPE postoffice_inflight_messages gauge",
            "# TYPE postoffice_inflight_messages counter",
        )
        diffs = diff_metric_shapes(BASE, native)
        self.assertEqual(_kinds(diffs), ["type_mismatch"])
        self.assertEqual(diffs[0].family, "postoffice_inflight_messages")

    def test_dropped_label_is_label_names_mismatch(self):
        native = BASE.replace('postoffice_sender_events_total{source_broker="a",category="x"}',
                              'postoffice_sender_events_total{source_broker="a"}')
        diffs = diff_metric_shapes(BASE, native)
        self.assertEqual(_kinds(diffs), ["label_names_mismatch"])
        self.assertEqual(diffs[0].family, "postoffice_sender_events")

    def test_le_never_counts_as_label_name(self):
        native = BASE.replace('le="0.5"', 'le="0.25"')
        self.assertEqual(diff_metric_shapes(BASE, native), [])
        shape = metric_shape(BASE)["postoffice_routing_duration_seconds"]
        self.assertEqual(shape.label_sets, frozenset({frozenset({"source_broker"})}))

    def test_missing_sum_is_sample_names_mismatch(self):
        native = "\n".join(
            ln for ln in BASE.splitlines() if "_duration_seconds_sum" not in ln
        ) + "\n"
        diffs = diff_metric_shapes(BASE, native)
        self.assertEqual(_kinds(diffs), ["sample_names_mismatch"])

    def test_one_sided_population_is_quiet_by_default(self):
        native = BASE.replace(
            'postoffice_inflight_messages{source_broker="a"} 0.0\n', ""
        )
        self.assertEqual(diff_metric_shapes(BASE, native), [])

    def test_one_sided_population_flagged_when_required(self):
        native = BASE.replace(
            'postoffice_inflight_messages{source_broker="a"} 0.0\n', ""
        )
        diffs = diff_metric_shapes(
            BASE, native, require_populated=["postoffice_inflight_messages"]
        )
        self.assertEqual(_kinds(diffs), ["unobserved"])

    def test_unparseable_native_text(self):
        diffs = diff_metric_shapes(BASE, "this is {{ not exposition\n@@@ 1 2 3 x\n")
        self.assertEqual(_kinds(diffs), ["unparseable"])
        self.assertIn("native", str(diffs[0]))

    def test_unparseable_python_text(self):
        diffs = diff_metric_shapes("@@@ 1 2 3 x\n", BASE)
        self.assertEqual(_kinds(diffs), ["unparseable"])
        self.assertIn("python", str(diffs[0]))

    def test_diff_order_is_deterministic_and_printable(self):
        native = BASE.replace("postoffice_routing_duration_seconds", "zz").replace(
            "postoffice_inflight_messages", "aa"
        )
        a = diff_metric_shapes(BASE, native)
        b = diff_metric_shapes(BASE, native)
        self.assertEqual(a, b)
        self.assertEqual(a, sorted(a, key=lambda d: (d.family, d.kind)))
        self.assertTrue(all(isinstance(d, ShapeDiff) and str(d) for d in a))

    def test_family_shape_populated_property(self):
        shapes = metric_shape(BASE)
        self.assertIsInstance(shapes["postoffice_inflight_messages"], FamilyShape)
        self.assertTrue(shapes["postoffice_inflight_messages"].populated)

    def test_real_engines_without_traffic_agree(self):
        py_text = MetricsManager().get_metrics_text()
        native_text = NativeEngine().metrics_text()
        self.assertEqual(diff_metric_shapes(py_text, native_text), [])
        self.assertEqual(set(metric_shape(py_text)), NINE_FAMILIES)
        self.assertEqual(set(metric_shape(native_text)), NINE_FAMILIES)


TRAFFIC_FAMILIES = [
    "postoffice_messages_routed",
    "postoffice_routing_errors",
    "postoffice_routing_duration_seconds",
    "postoffice_dlq_messages",
    "postoffice_ingress",
    "postoffice_sender_events",
    "postoffice_inflight_messages",
]


def _drop_category(text: str) -> str:
    """Removes the category label from every native sample (label order is sorted)."""
    return re.sub(r'category="[^"]*",?', "", text).replace(",}", "}")


def _scenario_harness() -> ShadowHarness:
    harness = ShadowHarness(unroutable_policy="dlq")
    harness.apply_action(
        {"action": "set_dlq", "target_broker": "dlq_brk", "topic": "system/dlq"}
    )
    harness.apply_action(
        {
            "action": "set_ingress",
            "rules": [
                {"type": "max_payload_bytes", "max_bytes": 64, "action": "drop"}
            ],
        }
    )
    harness.apply_action(
        {
            "action": "add_route",
            "source_broker": "mqtt_edge",
            "source_topic": "sensors/+/temp",
            "target_broker": "kafka_core",
            "target_topic": "telemetry",
            "kwargs": {},
        }
    )
    harness.py_router.set_inflight_limit("mqtt_edge", 1000)
    return harness


def _scenario_messages():
    return [
        {
            "source_broker": "mqtt_edge",
            "topic": "sensors/s1/temp",
            "payload": b"ok",
            "now_ns": 1_000_000_000,
        },
        {
            "source_broker": "mqtt_edge",
            "topic": "sensors/s1/temp",
            "payload": b"x" * 200,
            "now_ns": 2_000_000_000,
        },
        {
            "source_broker": "mqtt_edge",
            "topic": "nowhere/unrouted",
            "payload": b"lost",
            "now_ns": 3_000_000_000,
        },
        {
            "source_broker": "mqtt_edge",
            "topic": "sensors/s2/temp",
            "payload": b"fails",
            "now_ns": 4_000_000_000,
            "egress_failures": ["kafka_core"],
        },
    ]


class TrafficParityTests(unittest.TestCase):
    def setUp(self):
        self.harness = _scenario_harness()
        self.step_diffs = []
        for msg in _scenario_messages():
            self.step_diffs.extend(
                self.harness.step(
                    source_broker=msg["source_broker"],
                    topic=msg["topic"],
                    payload=msg["payload"],
                    now_ns=msg["now_ns"],
                    egress_failures=msg.get("egress_failures"),
                )
            )
        self.py_text = self.harness.py_router.metrics.get_metrics_text()
        self.native_text = self.harness.native.metrics_text()

    def test_steps_have_no_diffs(self):
        self.assertEqual(self.step_diffs, [])

    def test_shapes_identical_with_all_traffic_families_populated(self):
        diffs = diff_metric_shapes(
            self.py_text, self.native_text, require_populated=TRAFFIC_FAMILIES
        )
        self.assertEqual(diffs, [], [str(d) for d in diffs])

    def test_same_nine_families_and_sender_event_labels(self):
        py = metric_shape(self.py_text)
        nat = metric_shape(self.native_text)
        self.assertEqual(set(py), NINE_FAMILIES)
        self.assertEqual(set(nat), NINE_FAMILIES)
        want = frozenset({frozenset({"source_broker", "category"})})
        self.assertEqual(py["postoffice_sender_events"].label_sets, want)
        self.assertEqual(nat["postoffice_sender_events"].label_sets, want)

    def test_dropping_category_label_is_flagged(self):
        mutated = _drop_category(self.native_text)
        self.assertNotEqual(mutated, self.native_text)
        diffs = diff_metric_shapes(self.py_text, mutated)
        self.assertIn(
            ("postoffice_sender_events", "label_names_mismatch"),
            [(d.family, d.kind) for d in diffs],
        )

    def test_renaming_duration_family_is_flagged(self):
        mutated = self.native_text.replace(
            "postoffice_routing_duration_seconds", "postoffice_route_secs"
        )
        diffs = diff_metric_shapes(self.py_text, mutated)
        kinds = {(d.family, d.kind) for d in diffs}
        self.assertIn(("postoffice_routing_duration_seconds", "missing_in_native"), kinds)
        self.assertIn(("postoffice_route_secs", "missing_in_python"), kinds)

    def test_harness_metrics_diffs_matches_direct_diff(self):
        self.assertEqual(
            self.harness.metrics_diffs(require_populated=TRAFFIC_FAMILIES), []
        )

    def test_run_soak_clean_on_shipped_build(self):
        harness = _scenario_harness()
        report = harness.run_soak(_scenario_messages())
        self.assertTrue(report.is_clean, report.diffs)

    def test_run_soak_flags_patched_native_divergence(self):
        harness = _scenario_harness()
        real = harness.native.metrics_text
        with mock.patch.object(
            harness.native,
            "metrics_text",
            side_effect=lambda: _drop_category(real()),
        ):
            report = harness.run_soak(_scenario_messages())
        self.assertFalse(report.is_clean)
        self.assertTrue(
            any(d.field.startswith("metrics") for d in report.diffs), report.diffs
        )


if __name__ == "__main__":
    unittest.main()
