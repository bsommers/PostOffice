"""Python-vs-native OTLP metrics payload parity (Phase 11, OTEL-02, D-06).

``OtlpShapeDifferTests`` unit-tests the differ on synthetic payloads. Later classes
drive the real Python ``MetricsExporter`` and the native exporter against loopback
fake collectors (see ``ParityTests`` and ``ConfigParityTests``).
"""

import copy
import unittest

from postoffice.metrics_parity import (
    OtlpFamilyShape,
    ShapeDiff,
    diff_otlp_shapes,
    otlp_metric_shape,
)

BOUNDS = [0.005, 0.01, 0.025, 0.05, 0.1]


def _point(keys=(), **extra):
    point = {
        "attributes": [{"key": k, "value": {"stringValue": "v"}} for k in keys],
        "timeUnixNano": "1",
        "asDouble": 1.0,
    }
    point.update(extra)
    return point


def sum_metric(name, keys_per_point, monotonic=True, temporality=2):
    return {
        "name": name,
        "sum": {
            "aggregationTemporality": temporality,
            "isMonotonic": monotonic,
            "dataPoints": [_point(keys) for keys in keys_per_point],
        },
    }


def gauge_metric(name, keys_per_point):
    return {
        "name": name,
        "gauge": {"dataPoints": [_point(keys) for keys in keys_per_point]},
    }


def hist_metric(name, keys_per_point, bounds=BOUNDS, temporality=2):
    return {
        "name": name,
        "histogram": {
            "aggregationTemporality": temporality,
            "dataPoints": [
                _point(keys, explicitBounds=list(bounds), count="1", sum=0.5)
                for keys in keys_per_point
            ],
        },
    }


def payload(*metrics, resource=None, scope="postoffice"):
    return {
        "resourceMetrics": [
            {
                "resource": {
                    "attributes": [
                        {"key": k, "value": {"stringValue": v}}
                        for k, v in (resource or {"service.name": "postoffice"}).items()
                    ]
                },
                "scopeMetrics": [{"scope": {"name": scope}, "metrics": list(metrics)}],
            }
        ]
    }


def base_payload():
    return payload(
        sum_metric("postoffice_messages_routed_total", [("source_broker", "status")]),
        gauge_metric("postoffice_inflight_messages", [("source_broker",)]),
        hist_metric("postoffice_routing_duration_seconds", [("source_broker",)]),
    )


def kinds(diffs):
    return [(d.family, d.kind) for d in diffs]


class OtlpShapeDifferTests(unittest.TestCase):
    def test_equal_payloads_have_no_diff(self):
        self.assertEqual(diff_otlp_shapes(base_payload(), base_payload()), [])

    def test_shape_fields(self):
        shapes = otlp_metric_shape(base_payload())
        counter = shapes["postoffice_messages_routed_total"]
        self.assertIsInstance(counter, OtlpFamilyShape)
        self.assertEqual(counter.kind, "sum")
        self.assertTrue(counter.is_monotonic)
        self.assertEqual(counter.temporality, 2)
        self.assertEqual(
            counter.attribute_sets,
            frozenset({frozenset({"source_broker", "status"})}),
        )
        self.assertEqual(counter.bounds, ())
        self.assertTrue(counter.populated)
        gauge = shapes["postoffice_inflight_messages"]
        self.assertEqual(gauge.kind, "gauge")
        hist = shapes["postoffice_routing_duration_seconds"]
        self.assertEqual(hist.kind, "histogram")
        self.assertEqual(hist.bounds, tuple(BOUNDS))

    def test_values_timestamps_resource_and_scope_are_ignored(self):
        other = base_payload()
        other["resourceMetrics"][0]["resource"]["attributes"] = [
            {"key": "telemetry.sdk.language", "value": {"stringValue": "rust"}}
        ]
        other["resourceMetrics"][0]["scopeMetrics"][0]["scope"]["name"] = "other"
        for sm in other["resourceMetrics"][0]["scopeMetrics"]:
            for m in sm["metrics"]:
                body = m.get("sum") or m.get("gauge") or m.get("histogram")
                for p in body["dataPoints"]:
                    p["timeUnixNano"] = "999"
                    p["startTimeUnixNano"] = "5"
                    p["asDouble"] = 42.0
        self.assertEqual(diff_otlp_shapes(base_payload(), other), [])

    def test_order_independent(self):
        a = payload(
            sum_metric("m_total", [("a",), ("a", "b")]),
            gauge_metric("g", [("x",)]),
        )
        b = payload(
            gauge_metric("g", [("x",)]),
            sum_metric("m_total", [("a", "b"), ("a",)]),
        )
        self.assertEqual(diff_otlp_shapes(a, b), [])

    def test_empty_metric_is_absent(self):
        with_empty = base_payload()
        with_empty["resourceMetrics"][0]["scopeMetrics"][0]["metrics"].append(
            sum_metric("postoffice_ingress_total", [])
        )
        self.assertNotIn("postoffice_ingress_total", otlp_metric_shape(with_empty))
        self.assertEqual(diff_otlp_shapes(base_payload(), with_empty), [])

    def test_missing_in_native_and_python(self):
        native = payload(
            sum_metric("postoffice_messages_routed_total", [("source_broker", "status")]),
            gauge_metric("postoffice_inflight_messages", [("source_broker",)]),
        )
        diffs = diff_otlp_shapes(base_payload(), native)
        self.assertEqual(
            kinds(diffs), [("postoffice_routing_duration_seconds", "missing_in_native")]
        )
        diffs = diff_otlp_shapes(native, base_payload())
        self.assertEqual(
            kinds(diffs), [("postoffice_routing_duration_seconds", "missing_in_python")]
        )

    def test_rename_reports_both_sides(self):
        native = copy.deepcopy(base_payload())
        native["resourceMetrics"][0]["scopeMetrics"][0]["metrics"][2][
            "name"
        ] = "postoffice_route_secs"
        self.assertEqual(
            kinds(diff_otlp_shapes(base_payload(), native)),
            [
                ("postoffice_route_secs", "missing_in_python"),
                ("postoffice_routing_duration_seconds", "missing_in_native"),
            ],
        )

    def test_kind_monotonicity_and_temporality_mismatch(self):
        def with_counter(**kw):
            return payload(sum_metric("c_total", [("a",)], **kw))

        for label, native in (
            ("monotonic", with_counter(monotonic=False)),
            ("temporality", with_counter(temporality=1)),
            ("kind", payload(gauge_metric("c_total", [("a",)]))),
        ):
            with self.subTest(change=label):
                self.assertEqual(
                    kinds(diff_otlp_shapes(with_counter(), native)),
                    [("c_total", "kind_mismatch")],
                )

    def test_histogram_temporality_mismatch(self):
        py = payload(hist_metric("h", [("a",)]))
        native = payload(hist_metric("h", [("a",)], temporality=1))
        self.assertEqual(kinds(diff_otlp_shapes(py, native)), [("h", "kind_mismatch")])

    def test_dropped_label_key_is_flagged(self):
        native = payload(
            sum_metric("postoffice_messages_routed_total", [("source_broker",)]),
            gauge_metric("postoffice_inflight_messages", [("source_broker",)]),
            hist_metric("postoffice_routing_duration_seconds", [("source_broker",)]),
        )
        self.assertEqual(
            kinds(diff_otlp_shapes(base_payload(), native)),
            [("postoffice_messages_routed_total", "label_names_mismatch")],
        )

    def test_bounds_mismatch_count_and_value(self):
        for label, bounds in (
            ("value", BOUNDS[:-1] + [0.2]),
            ("count", BOUNDS[:-1]),
        ):
            with self.subTest(change=label):
                native = payload(
                    sum_metric(
                        "postoffice_messages_routed_total", [("source_broker", "status")]
                    ),
                    gauge_metric("postoffice_inflight_messages", [("source_broker",)]),
                    hist_metric(
                        "postoffice_routing_duration_seconds",
                        [("source_broker",)],
                        bounds=bounds,
                    ),
                )
                self.assertEqual(
                    kinds(diff_otlp_shapes(base_payload(), native)),
                    [("postoffice_routing_duration_seconds", "bounds_mismatch")],
                )

    def test_require_populated(self):
        native = payload(
            sum_metric("postoffice_messages_routed_total", [("source_broker", "status")]),
        )
        py = payload(
            sum_metric("postoffice_messages_routed_total", [("source_broker", "status")]),
            sum_metric("postoffice_ingress_total", [()]),
        )
        diffs = diff_otlp_shapes(
            py, native, require_populated=["postoffice_ingress_total"]
        )
        self.assertIn(("postoffice_ingress_total", "unobserved"), kinds(diffs))
        unobserved = [d for d in diffs if d.kind == "unobserved"][0]
        self.assertEqual((unobserved.python, unobserved.native), (True, False))
        self.assertEqual(
            diff_otlp_shapes(
                base_payload(),
                base_payload(),
                require_populated=["postoffice_inflight_messages"],
            ),
            [],
        )

    def test_unparseable_payloads_do_not_raise(self):
        bad_payloads = [
            None,
            [],
            "text",
            {},
            {"resourceMetrics": {}},
        ]
        for bad in bad_payloads:
            with self.subTest(bad=bad):
                with self.assertRaises(ValueError):
                    otlp_metric_shape(bad)
                diffs = diff_otlp_shapes(bad, base_payload())
                self.assertEqual([d.kind for d in diffs], ["unparseable"])
                self.assertIn("python", str(diffs[0]))
                diffs = diff_otlp_shapes(base_payload(), bad)
                self.assertEqual([d.kind for d in diffs], ["unparseable"])
                self.assertIn("native", str(diffs[0]))

    def test_malformed_metrics_raise_value_error(self):
        def one(metric):
            return payload(metric)

        cases = {
            "no kind": {"name": "x"},
            "two kinds": {
                "name": "x",
                "sum": {"dataPoints": [_point()]},
                "gauge": {"dataPoints": [_point()]},
            },
            "non-string name": {"name": 5, "gauge": {"dataPoints": [_point()]}},
            "metric not a dict": "x",
            "attributes not a list": {
                "name": "x",
                "gauge": {"dataPoints": [{"attributes": "oops"}]},
            },
            "attribute without key": {
                "name": "x",
                "gauge": {"dataPoints": [{"attributes": [{"value": 1}]}]},
            },
            "dataPoints not a list": {"name": "x", "gauge": {"dataPoints": {}}},
            "data point not a dict": {"name": "x", "gauge": {"dataPoints": ["a"]}},
            "bounds not a list": {
                "name": "x",
                "histogram": {"dataPoints": [{"explicitBounds": "x"}]},
            },
        }
        for label, metric in cases.items():
            with self.subTest(case=label):
                with self.assertRaises(ValueError):
                    otlp_metric_shape(one(metric))
                diffs = diff_otlp_shapes(one(metric), base_payload())
                self.assertEqual([d.kind for d in diffs], ["unparseable"])

    def test_malformed_structure_raises_value_error(self):
        for label, doc in (
            ("resourceMetrics entry", {"resourceMetrics": ["x"]}),
            ("scopeMetrics", {"resourceMetrics": [{"scopeMetrics": 3}]}),
            ("metrics", {"resourceMetrics": [{"scopeMetrics": [{"metrics": 3}]}]}),
        ):
            with self.subTest(case=label):
                with self.assertRaises(ValueError):
                    otlp_metric_shape(doc)

    def test_empty_resource_metrics_is_valid_and_empty(self):
        self.assertEqual(otlp_metric_shape({"resourceMetrics": []}), {})
        self.assertEqual(diff_otlp_shapes({"resourceMetrics": []}, {"resourceMetrics": []}), [])

    def test_diff_is_sorted_and_printable(self):
        native = payload(gauge_metric("zz", [("a",)]), gauge_metric("aa", [("a",)]))
        diffs = diff_otlp_shapes(base_payload(), native)
        self.assertEqual(diffs, sorted(diffs, key=lambda d: (d.family, d.kind)))
        self.assertTrue(all(isinstance(d, ShapeDiff) and str(d) for d in diffs))


if __name__ == "__main__":
    unittest.main()
