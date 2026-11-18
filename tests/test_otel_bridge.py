"""Hermetic tests for the Prometheus -> OTLP JSON bridge (Phase 10, OTEL-01 SC2, D-01/D-02)."""

import json
import logging
import os
import sys
import threading
import unittest

from prometheus_client import CollectorRegistry, Counter, Gauge
from prometheus_client.core import CounterMetricFamily, GaugeMetricFamily, HistogramMetricFamily, SummaryMetricFamily
from prometheus_client.parser import text_string_to_metric_families

from postoffice.metrics import MetricsManager
from postoffice.otel.metrics_bridge import registry_to_otlp_json

DEFAULT_BOUNDS = [0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1.0, 2.5, 5.0, 7.5, 10.0]
NOW_NS = 2_000_000_000_000_000_000
FALLBACK_NS = 1_700_000_000_000_000_000


class _Collector:
    """Registers hand-built metric families on a fresh registry."""

    def __init__(self, *families, error=None):
        self._families = families
        self._error = error

    def collect(self):
        if self._error:
            raise self._error
        for family in self._families:
            yield family


def custom_registry(*families, error=None):
    registry = CollectorRegistry(auto_describe=False)
    registry.register(_Collector(*families, error=error))
    return registry


def snapshot(registry, now_ns=NOW_NS, fallback=FALLBACK_NS, resource=None):
    raw = registry_to_otlp_json(registry, resource or {"service.name": "svc"}, now_ns, fallback)
    return None if raw is None else json.loads(raw)


def metrics_of(doc):
    return {m["name"]: m for m in doc["resourceMetrics"][0]["scopeMetrics"][0]["metrics"]}


def attrs_of(point):
    return {kv["key"]: kv["value"]["stringValue"] for kv in point["attributes"]}


class BridgeConversionTests(unittest.TestCase):
    def setUp(self):
        self.mm = MetricsManager()

    def test_counter_sum_semantics_and_start_time(self):
        self.mm.record_routed("a", "b")
        metric = metrics_of(snapshot(self.mm.registry))["postoffice_messages_routed_total"]
        self.assertTrue(metric["sum"]["isMonotonic"])
        self.assertEqual(metric["sum"]["aggregationTemporality"], 2)
        point = metric["sum"]["dataPoints"][0]
        self.assertEqual(attrs_of(point), {"source_broker": "a", "target_broker": "b", "status": "success"})
        self.assertEqual(point["asDouble"], 1.0)
        self.assertIsInstance(point["startTimeUnixNano"], str)
        self.assertIsInstance(point["timeUnixNano"], str)
        self.assertLessEqual(int(point["startTimeUnixNano"]), NOW_NS)
        self.assertNotEqual(point["startTimeUnixNano"], str(FALLBACK_NS))

    def test_counter_without_created_uses_fallback(self):
        family = CounterMetricFamily("custom_events", "d", labels=["k"])
        family.add_metric(["x"], 4.0)
        metric = metrics_of(snapshot(custom_registry(family)))["custom_events_total"]
        point = metric["sum"]["dataPoints"][0]
        self.assertEqual(point["startTimeUnixNano"], str(FALLBACK_NS))
        self.assertEqual(point["asDouble"], 4.0)

    def test_counter_created_converted_to_ns_and_future_clamped(self):
        family = CounterMetricFamily("custom_events", "d", labels=["k"])
        family.add_metric(["past"], 1.0, created=1_700_000_100.5)
        family.add_metric(["future"], 1.0, created=4_000_000_000.0)
        points = metrics_of(snapshot(custom_registry(family)))["custom_events_total"]["sum"]["dataPoints"]
        by_label = {attrs_of(p)["k"]: p for p in points}
        self.assertEqual(by_label["past"]["startTimeUnixNano"], "1700000100500000000")
        self.assertEqual(by_label["future"]["startTimeUnixNano"], str(NOW_NS))

    def test_gauge_has_no_start_time(self):
        self.mm.set_inflight_source("a", lambda: 3.0)
        metric = metrics_of(snapshot(self.mm.registry))["postoffice_inflight_messages"]
        self.assertNotIn("sum", metric)
        point = metric["gauge"]["dataPoints"][0]
        self.assertEqual(attrs_of(point), {"source_broker": "a"})
        self.assertEqual(point["asDouble"], 3.0)
        self.assertEqual(point["timeUnixNano"], str(NOW_NS))
        self.assertNotIn("startTimeUnixNano", point)

    def test_histogram_single_observation(self):
        self.mm.record_duration("a", 0.02)
        metric = metrics_of(snapshot(self.mm.registry))["postoffice_routing_duration_seconds"]
        hist = metric["histogram"]
        self.assertEqual(hist["aggregationTemporality"], 2)
        point = hist["dataPoints"][0]
        self.assertEqual(point["explicitBounds"], DEFAULT_BOUNDS)
        self.assertEqual(len(point["bucketCounts"]), 15)
        expected = ["0"] * 15
        expected[DEFAULT_BOUNDS.index(0.025)] = "1"
        self.assertEqual(point["bucketCounts"], expected)
        self.assertEqual(point["count"], "1")
        self.assertEqual(point["sum"], 0.02)
        self.assertEqual(attrs_of(point), {"source_broker": "a"})
        self.assertIsInstance(point["startTimeUnixNano"], str)
        self.assertNotEqual(point["startTimeUnixNano"], str(FALLBACK_NS))

    def test_histogram_cumulative_differencing(self):
        for value in (0.001, 0.02, 20.0):
            self.mm.record_duration("a", value)
        point = metrics_of(snapshot(self.mm.registry))["postoffice_routing_duration_seconds"]["histogram"]["dataPoints"][0]
        counts = [int(c) for c in point["bucketCounts"]]
        self.assertEqual(counts[0], 1)
        self.assertEqual(counts[DEFAULT_BOUNDS.index(0.025)], 1)
        self.assertEqual(counts[-1], 1)
        self.assertEqual(sum(counts), 3)
        self.assertEqual(point["count"], "3")

    def test_histogram_unsorted_le_is_sorted(self):
        family = HistogramMetricFamily("custom_hist", "d", labels=["k"])
        family.add_metric(["x"], buckets=[("+Inf", 5), ("1.0", 3), ("0.5", 1)], sum_value=4.0)
        point = metrics_of(snapshot(custom_registry(family)))["custom_hist"]["histogram"]["dataPoints"][0]
        self.assertEqual(point["explicitBounds"], [0.5, 1.0])
        self.assertEqual(point["bucketCounts"], ["1", "2", "2"])
        self.assertEqual(point["count"], "5")
        self.assertEqual(point["startTimeUnixNano"], str(FALLBACK_NS))
        self.assertNotIn("le", attrs_of(point))

    def test_histogram_without_inf_bucket_is_skipped(self):
        family = HistogramMetricFamily("custom_hist", "d", labels=["k"])
        family.add_metric(["bad"], buckets=[("0.5", 1), ("1.0", 3)], sum_value=2.0)
        family.add_metric(["ok"], buckets=[("0.5", 1), ("+Inf", 3)], sum_value=2.0)
        points = metrics_of(snapshot(custom_registry(family)))["custom_hist"]["histogram"]["dataPoints"]
        self.assertEqual([attrs_of(p)["k"] for p in points], ["ok"])

    def test_int64_fields_are_strings(self):
        self.mm.record_routed("a", "b")
        self.mm.record_duration("a", 0.3)
        self.mm.set_inflight_source("a", lambda: 1.0)
        doc = snapshot(self.mm.registry)
        for metric in doc["resourceMetrics"][0]["scopeMetrics"][0]["metrics"]:
            kind = next(k for k in ("sum", "gauge", "histogram") if k in metric)
            for point in metric[kind]["dataPoints"]:
                self.assertIsInstance(point["timeUnixNano"], str)
                if "startTimeUnixNano" in point:
                    self.assertIsInstance(point["startTimeUnixNano"], str)
                if kind == "histogram":
                    self.assertIsInstance(point["count"], str)
                    self.assertTrue(all(isinstance(c, str) for c in point["bucketCounts"]))
                    self.assertIsInstance(point["sum"], float)
                else:
                    self.assertIsInstance(point["asDouble"], float)

    def test_deterministic_ordering_and_sorted_attributes(self):
        self.mm.record_routed("zeta", "t")
        self.mm.record_routed("alpha", "t")
        points = metrics_of(snapshot(self.mm.registry))["postoffice_messages_routed_total"]["sum"]["dataPoints"]
        self.assertEqual([attrs_of(p)["source_broker"] for p in points], ["alpha", "zeta"])
        for point in points:
            keys = [kv["key"] for kv in point["attributes"]]
            self.assertEqual(keys, sorted(keys))

    def test_resource_and_scope(self):
        self.mm.record_routed("a", "b")
        doc = snapshot(self.mm.registry, resource={"service.name": "s", "a.key": "v"})
        resource = doc["resourceMetrics"][0]["resource"]["attributes"]
        self.assertEqual([kv["key"] for kv in resource], ["a.key", "service.name"])
        self.assertEqual(resource[0]["value"], {"stringValue": "v"})
        self.assertEqual(doc["resourceMetrics"][0]["scopeMetrics"][0]["scope"]["name"], "postoffice")

    def test_non_finite_points_dropped_and_json_valid(self):
        gauge = GaugeMetricFamily("custom_g", "d", labels=["k"])
        gauge.add_metric(["nan"], float("nan"))
        gauge.add_metric(["inf"], float("inf"))
        gauge.add_metric(["ok"], 2.0)
        counter = CounterMetricFamily("custom_c", "d", labels=["k"])
        counter.add_metric(["nan"], float("nan"))
        counter.add_metric(["ok"], 1.0)
        hist = HistogramMetricFamily("custom_h", "d", labels=["k"])
        hist.add_metric(["badsum"], buckets=[("1.0", 1), ("+Inf", 1)], sum_value=float("nan"))
        hist.add_metric(["badbucket"], buckets=[("1.0", float("nan")), ("+Inf", 1)], sum_value=1.0)
        hist.add_metric(["ok"], buckets=[("1.0", 1), ("+Inf", 1)], sum_value=0.5)
        raw = registry_to_otlp_json(custom_registry(gauge, counter, hist), {}, NOW_NS, FALLBACK_NS)
        text = raw.decode("utf-8")
        self.assertNotIn("NaN", text)
        self.assertNotIn("Infinity", text)
        metrics = metrics_of(json.loads(text))
        self.assertEqual([attrs_of(p)["k"] for p in metrics["custom_g"]["gauge"]["dataPoints"]], ["ok"])
        self.assertEqual([attrs_of(p)["k"] for p in metrics["custom_c_total"]["sum"]["dataPoints"]], ["ok"])
        self.assertEqual([attrs_of(p)["k"] for p in metrics["custom_h"]["histogram"]["dataPoints"]], ["ok"])

    def test_all_points_non_finite_returns_none(self):
        gauge = GaugeMetricFamily("custom_g", "d", labels=["k"])
        gauge.add_metric(["nan"], float("nan"))
        self.assertIsNone(registry_to_otlp_json(custom_registry(gauge), {}, NOW_NS, FALLBACK_NS))

    def test_empty_and_unsupported_families(self):
        self.assertIsNone(registry_to_otlp_json(custom_registry(), {}, NOW_NS, FALLBACK_NS))
        self.assertIsNone(registry_to_otlp_json(MetricsManager().registry, {}, NOW_NS, FALLBACK_NS))
        summary = SummaryMetricFamily("custom_s", "d", count_value=1, sum_value=1.0)
        gauge = GaugeMetricFamily("custom_g", "d")
        gauge.add_metric([], 7.0)
        metrics = metrics_of(snapshot(custom_registry(summary, gauge)))
        self.assertEqual(list(metrics), ["custom_g"])

    def test_created_samples_never_emitted_as_metrics(self):
        self.mm.record_routed("a", "b")
        self.mm.record_duration("a", 0.1)
        for name in metrics_of(snapshot(self.mm.registry)):
            self.assertFalse(name.endswith("_created"), name)

    def test_collect_failure_returns_none_and_warns_once(self):
        registry = custom_registry(error=RuntimeError("boom"))
        with self.assertLogs("postoffice.otel.metrics_bridge", level=logging.WARNING) as logs:
            self.assertIsNone(registry_to_otlp_json(registry, {}, NOW_NS, FALLBACK_NS))
        self.assertEqual(len(logs.records), 1)

    def test_gauge_callback_failure_returns_none(self):
        def boom():
            raise RuntimeError("callback")

        self.mm.set_inflight_source("a", boom)
        with self.assertLogs("postoffice.otel.metrics_bridge", level=logging.WARNING):
            self.assertIsNone(registry_to_otlp_json(self.mm.registry, {}, NOW_NS, FALLBACK_NS))


def _exercise_all(mm):
    mm.record_routed("src", "dst")
    mm.record_error("src", "timeout")
    mm.record_duration("src", 0.04)
    mm.record_duration("src", 3.0)
    mm.record_dlq("src", "dlqb", "dlq/topic")
    mm.record_ingress("src", "rule1", "drop")
    mm.record_sender_event("src", "malformed")
    mm.set_inflight_source("src", lambda: 5.0)
    mm.record_control_event("applied")
    mm.record_dlq_refused("src", "budget")


class BridgeParityTests(unittest.TestCase):
    def setUp(self):
        self.mm = MetricsManager()
        _exercise_all(self.mm)

    def _prometheus(self):
        """name -> (type, {label-key frozenset}, {labels tuple -> value}) from the text exposition."""
        out = {}
        for family in text_string_to_metric_families(self.mm.get_metrics_text()):
            if family.name.endswith("_created"):
                continue
            name = family.name + "_total" if family.type == "counter" else family.name
            keys, values, extra = set(), {}, {}
            for sample in family.samples:
                if sample.name.endswith("_created"):
                    continue
                labels = {k: v for k, v in sample.labels.items() if k != "le"}
                if family.type == "histogram":
                    if sample.name.endswith("_bucket"):
                        keys.add(frozenset(labels))
                    elif sample.name.endswith("_count"):
                        extra[("count", tuple(sorted(labels.items())))] = sample.value
                    elif sample.name.endswith("_sum"):
                        extra[("sum", tuple(sorted(labels.items())))] = sample.value
                else:
                    keys.add(frozenset(labels))
                    values[tuple(sorted(labels.items()))] = sample.value
            out[name] = (family.type, keys, values, extra)
        return out

    def test_names_label_keys_and_values_match_prometheus(self):
        expected = self._prometheus()
        self.assertGreaterEqual(len(expected), 9)
        metrics = metrics_of(snapshot(self.mm.registry))
        self.assertEqual(set(metrics), set(expected))
        for name, (ptype, keys, values, extra) in expected.items():
            metric = metrics[name]
            kind = {"counter": "sum", "gauge": "gauge", "histogram": "histogram"}[ptype]
            points = metric[kind]["dataPoints"]
            self.assertEqual({frozenset(attrs_of(p)) for p in points}, keys, name)
            for point in points:
                label_tuple = tuple(sorted(attrs_of(point).items()))
                if ptype == "histogram":
                    self.assertEqual(float(int(point["count"])), extra[("count", label_tuple)], name)
                    self.assertAlmostEqual(point["sum"], extra[("sum", label_tuple)], places=9)
                else:
                    self.assertEqual(point["asDouble"], values[label_tuple], name)

    def test_registry_driven_new_families_flow_through(self):
        Counter("late_counter", "d", ["k"], registry=self.mm.registry).labels(k="v").inc(2)
        Gauge("late_gauge", "d", registry=self.mm.registry).set(9)
        metrics = metrics_of(snapshot(self.mm.registry))
        self.assertEqual(metrics["late_counter_total"]["sum"]["dataPoints"][0]["asDouble"], 2.0)
        self.assertEqual(metrics["late_gauge"]["gauge"]["dataPoints"][0]["asDouble"], 9.0)

    def test_overflow_label_values_export_as_ordinary_attributes(self):
        mm = MetricsManager(max_label_values=2)
        for i in range(6):
            mm.record_routed(f"src{i}", "dst")
        points = metrics_of(snapshot(mm.registry))["postoffice_messages_routed_total"]["sum"]["dataPoints"]
        values = {attrs_of(p)["source_broker"] for p in points}
        self.assertIn("other", values)
        self.assertLessEqual(len(values), 3)

    def test_snapshots_are_byte_identical_for_unchanged_registry(self):
        first = registry_to_otlp_json(self.mm.registry, {"service.name": "s"}, NOW_NS, FALLBACK_NS)
        second = registry_to_otlp_json(self.mm.registry, {"service.name": "s"}, NOW_NS, FALLBACK_NS)
        self.assertEqual(first, second)

    def test_snapshot_size_sanity(self):
        raw = registry_to_otlp_json(self.mm.registry, {"service.name": "s"}, NOW_NS, FALLBACK_NS)
        raw.decode("utf-8")
        self.assertLess(len(raw), 64 * 1024)

    def test_concurrent_recording_keeps_histograms_consistent(self):
        stop = threading.Event()

        def worker(seed):
            i = 0
            while not stop.is_set():
                self.mm.record_duration("src", ((i * 7 + seed) % 120) / 10.0)
                i += 1

        threads = [threading.Thread(target=worker, args=(n,), daemon=True) for n in range(4)]
        for t in threads:
            t.start()
        self.addCleanup(lambda: [t.join(timeout=5) for t in threads])
        self.addCleanup(stop.set)
        for _ in range(250):
            hist = metrics_of(snapshot(self.mm.registry))["postoffice_routing_duration_seconds"]["histogram"]
            for point in hist["dataPoints"]:
                self.assertEqual(sum(int(c) for c in point["bucketCounts"]), int(point["count"]))
                self.assertEqual(len(point["bucketCounts"]), len(point["explicitBounds"]) + 1)


if __name__ == "__main__":
    unittest.main()
