"""Python-vs-native OTLP metrics payload parity (Phase 11, OTEL-02, D-06).

``OtlpShapeDifferTests`` unit-tests the differ on synthetic payloads. Later classes
drive the real Python ``MetricsExporter`` and the native exporter against loopback
fake collectors (see ``ParityTests`` and ``ConfigParityTests``).
"""

import copy
import logging
import os
import sys
import time
import unittest
import urllib.parse
from unittest import mock

sys.path.insert(0, os.path.dirname(__file__))
from fakes_otlp_collector import FakeOtlpCollector, wait_until  # noqa: E402
from native_otlp_helpers import (  # noqa: E402
    attrs,
    env_with,
    find_metric,
    native_otlp_threads,
    routed_engine,
)
from test_native_metrics_parity import (  # noqa: E402  (functions only, never TestCases)
    _scenario_harness,
    _scenario_messages,
)

from postoffice.metrics_parity import (  # noqa: E402
    OtlpFamilyShape,
    ShapeDiff,
    diff_otlp_shapes,
    otlp_metric_shape,
)
from postoffice.otel import MetricsExporter, OtelConfig  # noqa: E402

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


OTLP_TRAFFIC_NAMES = [
    "postoffice_messages_routed_total",
    "postoffice_routing_errors_total",
    "postoffice_routing_duration_seconds",
    "postoffice_dlq_messages_total",
    "postoffice_ingress_total",
    "postoffice_sender_events_total",
    "postoffice_inflight_messages",
]
DURATION = "postoffice_routing_duration_seconds"
SENDER_EVENTS = "postoffice_sender_events_total"
DROPPED = "postoffice_otel_dropped_total"


def _replace_metric(payload, name, fn):
    """Applies ``fn(metric)`` to the metric called ``name`` in ``payload`` (in place)."""
    metric = find_metric(payload, name)
    assert metric is not None, name
    fn(metric)
    return payload


def _data_points(metric):
    body = metric.get("sum") or metric.get("gauge") or metric.get("histogram")
    return body["dataPoints"]


def _hist_count(payload):
    return sum(int(p["count"]) for p in _data_points(find_metric(payload, DURATION)))


class ParityTests(unittest.TestCase):
    """Same ShadowHarness traffic through both engines, one fake collector each."""

    def setUp(self):
        self.harness = _scenario_harness()
        step_diffs = []
        for msg in _scenario_messages():
            step_diffs.extend(
                self.harness.step(
                    source_broker=msg["source_broker"],
                    topic=msg["topic"],
                    payload=msg["payload"],
                    now_ns=msg["now_ns"],
                    egress_failures=msg.get("egress_failures"),
                )
            )
        self.assertEqual(step_diffs, [])

        self.py_collector = FakeOtlpCollector().start()
        self.addCleanup(self.py_collector.stop)
        self.native_collector = FakeOtlpCollector().start()
        self.addCleanup(self.native_collector.stop)

        config = OtelConfig(
            endpoint=self.py_collector.url + "/v1/metrics",
            headers={},
            resource_attributes={
                "service.name": "postoffice",
                "telemetry.sdk.language": "python",
            },
            interval_ms=50,
            timeout_s=2.0,
        )
        exporter = MetricsExporter(config, self.harness.py_router.metrics)
        self.addCleanup(exporter.stop)
        exporter.start()

        env = env_with(
            OTEL_EXPORTER_OTLP_ENDPOINT=self.native_collector.url,
            OTEL_METRIC_EXPORT_INTERVAL="50",
        )
        with mock.patch.dict(os.environ, env, clear=True):
            self.addCleanup(self.harness.native.stop_metrics_server)
            self.harness.native.start_metrics_server("127.0.0.1", 0)

        self.assertTrue(self.py_collector.wait_for_requests(1, timeout=5.0))
        self.assertTrue(self.native_collector.wait_for_requests(1, timeout=5.0))
        self.py_payload = self.py_collector.requests[-1].json
        self.native_payload = self.native_collector.requests[-1].json

    def test_shapes_identical_with_all_traffic_families_populated(self):
        diffs = diff_otlp_shapes(
            self.py_payload,
            self.native_payload,
            require_populated=OTLP_TRAFFIC_NAMES,
        )
        self.assertEqual(diffs, [], [str(d) for d in diffs])

    def test_both_payloads_carry_the_dropped_counter_for_metrics(self):
        for label, doc in (("python", self.py_payload), ("native", self.native_payload)):
            with self.subTest(engine=label):
                metric = find_metric(doc, DROPPED)
                self.assertIsNotNone(metric)
                points = metric["sum"]["dataPoints"]
                self.assertEqual(
                    [attrs(p["attributes"]) for p in points], [{"signal": "metrics"}]
                )

    def test_dropping_category_attribute_is_flagged(self):
        mutated = copy.deepcopy(self.native_payload)

        def drop_category(metric):
            for point in _data_points(metric):
                point["attributes"] = [
                    kv for kv in point["attributes"] if kv["key"] != "category"
                ]

        _replace_metric(mutated, SENDER_EVENTS, drop_category)
        diffs = diff_otlp_shapes(self.py_payload, mutated)
        self.assertIn((SENDER_EVENTS, "label_names_mismatch"), kinds(diffs))

    def test_renaming_the_duration_histogram_is_flagged(self):
        mutated = copy.deepcopy(self.native_payload)
        _replace_metric(
            mutated, DURATION, lambda m: m.__setitem__("name", "postoffice_route_secs")
        )
        found = kinds(diff_otlp_shapes(self.py_payload, mutated))
        self.assertIn((DURATION, "missing_in_native"), found)
        self.assertIn(("postoffice_route_secs", "missing_in_python"), found)

    def test_changing_one_histogram_bound_is_flagged(self):
        mutated = copy.deepcopy(self.native_payload)

        def bump(metric):
            for point in _data_points(metric):
                point["explicitBounds"][3] = point["explicitBounds"][3] * 1.5

        _replace_metric(mutated, DURATION, bump)
        self.assertIn(
            (DURATION, "bounds_mismatch"),
            kinds(diff_otlp_shapes(self.py_payload, mutated)),
        )

    def test_native_duration_histogram_layout(self):
        points = _data_points(find_metric(self.native_payload, DURATION))
        self.assertGreater(len(points), 0)
        for point in points:
            self.assertEqual(len(point["explicitBounds"]), 14)
            self.assertEqual(len(point["bucketCounts"]), 15)
            self.assertTrue(all(isinstance(c, str) for c in point["bucketCounts"]))
            self.assertEqual(
                sum(int(c) for c in point["bucketCounts"]), int(point["count"])
            )
        self.assertGreater(_hist_count(self.native_payload), 0)
        self.assertEqual(
            _hist_count(self.native_payload), _hist_count(self.py_payload)
        )


def _oracle(env):
    """Python OtelConfig for ``env`` (None means export is off); logging silenced."""
    logging.disable(logging.CRITICAL)
    try:
        return OtelConfig.from_env(env)
    finally:
        logging.disable(logging.NOTSET)


GENERIC = "OTEL_EXPORTER_OTLP_ENDPOINT"
METRICS = "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT"

# (label, environment with a {url} placeholder for the collector base URL)
ENABLED_CASES = [
    (
        "generic endpoint, service name, header and resource attribute",
        {
            GENERIC: "{url}",
            "OTEL_SERVICE_NAME": "parity-svc",
            "OTEL_EXPORTER_OTLP_HEADERS": "x-api-key=k3y",
            "OTEL_RESOURCE_ATTRIBUTES": "deployment.environment=ci",
        },
    ),
    (
        "generic endpoint with trailing slash",
        {GENERIC: "{url}/"},
    ),
    (
        "metrics endpoint used exactly with custom path and query",
        {METRICS: "{url}/custom/path?tenant=a&x=1"},
    ),
    (
        "metrics headers override generic per key, case-insensitively",
        {
            GENERIC: "{url}",
            "OTEL_EXPORTER_OTLP_HEADERS": "X-Tenant=generic,keep=1",
            "OTEL_EXPORTER_OTLP_METRICS_HEADERS": "x-tenant=specific",
        },
    ),
    (
        "percent-decoded header value",
        {GENERIC: "{url}", "OTEL_EXPORTER_OTLP_HEADERS": "x-note=a%20b%2Cc"},
    ),
    (
        "reserved Host header in the list is not delivered",
        {GENERIC: "{url}", "OTEL_EXPORTER_OTLP_HEADERS": "Host=evil.example,ok=1"},
    ),
    (
        "http/protobuf protocol still sends JSON",
        {GENERIC: "{url}", "OTEL_EXPORTER_OTLP_PROTOCOL": "http/protobuf"},
    ),
    (
        "invalid timeout keeps export enabled",
        {GENERIC: "{url}", "OTEL_EXPORTER_OTLP_TIMEOUT": "abc"},
    ),
    (
        "resource attributes percent-decoded with service.name override",
        {
            GENERIC: "{url}",
            "OTEL_RESOURCE_ATTRIBUTES": "service.name=from-attrs,team=a%20b",
        },
    ),
]

DISABLED_CASES = [
    ("OTEL_SDK_DISABLED=true", {GENERIC: "{url}", "OTEL_SDK_DISABLED": "true"}),
    ("invalid interval", {GENERIC: "{url}", "OTEL_METRIC_EXPORT_INTERVAL": "abc"}),
    ("zero interval", {GENERIC: "{url}", "OTEL_METRIC_EXPORT_INTERVAL": "0"}),
    ("grpc protocol", {GENERIC: "{url}", "OTEL_EXPORTER_OTLP_PROTOCOL": "grpc"}),
    (
        "credentials in the endpoint URL",
        {METRICS: "http://user:pw@{host}/v1/metrics"},
    ),
    ("non-http scheme", {METRICS: "ftp://{host}/v1/metrics"}),
]


class ConfigParityTests(unittest.TestCase):
    """The same OTEL_* settings behave the same on both engines (D-04, D-02)."""

    def setUp(self):
        from postoffice.native import NativeEngine

        NativeEngine().metrics_text()  # load the library before patching the environment
        self.base_threads = native_otlp_threads()

    def _start_native(self, template, collector):
        base = collector.url
        host = base.split("//", 1)[1]
        raw = {"OTEL_METRIC_EXPORT_INTERVAL": "50"}
        raw.update(
            {
                k: v.replace("{url}", base).replace("{host}", host)
                for k, v in template.items()
            }
        )
        env = env_with(**raw)
        oracle = _oracle({k: v for k, v in env.items() if k.startswith("OTEL_")})
        with mock.patch.dict(os.environ, env, clear=True):
            engine = routed_engine()
            self.addCleanup(engine.stop_metrics_server)
            engine.start_metrics_server("127.0.0.1", 0)
        return engine, oracle

    def test_enabled_cases_match_the_python_oracle(self):
        for label, template in ENABLED_CASES:
            with self.subTest(case=label):
                collector = FakeOtlpCollector().start()
                self.addCleanup(collector.stop)
                engine, oracle = self._start_native(template, collector)
                self.assertIsNotNone(oracle, "oracle must enable this case")
                self.assertTrue(
                    collector.wait_for_requests(1, timeout=1.5),
                    "native exporter sent nothing",
                )
                req = collector.requests[0]
                parts = urllib.parse.urlsplit(oracle.endpoint)
                want_path = parts.path + ("?" + parts.query if parts.query else "")
                self.assertEqual(req.method, "POST")
                self.assertEqual(req.path, want_path)
                self.assertEqual(req.headers["content-type"], "application/json")
                for key, value in oracle.headers.items():
                    self.assertEqual(
                        req.headers.get(key.lower()), value, f"header {key}"
                    )
                self.assertNotEqual(req.headers.get("host"), "evil.example")
                self.assertNotIn("evil.example", str(req.headers))
                got = attrs(req.json["resourceMetrics"][0]["resource"]["attributes"])
                want = dict(oracle.resource_attributes)
                want["telemetry.sdk.language"] = "rust"
                self.assertEqual(got, want)
                self.assertEqual(native_otlp_threads() - self.base_threads, 1)
                engine.stop_metrics_server()
                self.assertTrue(
                    wait_until(
                        lambda: native_otlp_threads() == self.base_threads, timeout=5.0
                    )
                )

    def test_disabled_cases_send_nothing_on_either_engine(self):
        for label, template in DISABLED_CASES:
            with self.subTest(case=label):
                collector = FakeOtlpCollector().start()
                self.addCleanup(collector.stop)
                engine, oracle = self._start_native(template, collector)
                self.assertIsNone(oracle, "oracle must disable this case")
                time.sleep(0.4)
                self.assertEqual(collector.requests, [])
                self.assertEqual(native_otlp_threads(), self.base_threads)
                self.assertTrue(engine.route("src", "in/a", b"x", now_sec=11.0)["acked"])

    def test_https_endpoint_is_disabled_on_native_only(self):
        collector = FakeOtlpCollector().start()
        self.addCleanup(collector.stop)
        template = {GENERIC: "https://127.0.0.1:%d" % collector.port}
        engine, oracle = self._start_native(template, collector)
        # Python would export over https; native refuses it by design (D-04).
        self.assertIsNotNone(oracle)
        self.assertTrue(oracle.endpoint.startswith("https://"))
        time.sleep(0.4)
        self.assertEqual(collector.requests, [])
        self.assertEqual(native_otlp_threads(), self.base_threads)
        outcome = engine.route("src", "in/a", b"x", now_sec=11.0)
        self.assertTrue(outcome["acked"])
        self.assertIn("postoffice_messages_routed_total", engine.metrics_text())


if __name__ == "__main__":
    unittest.main()
