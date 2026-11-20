"""Hermetic loopback tests for the native OTLP metrics exporter (Phase 11, OTEL-02).

The exporter lives inside ``libpostoffice`` and is started by
``NativeEngine.start_metrics_server``. Requires a freshly built
``libpostoffice.so`` (``cargo build --release --manifest-path
native/libpostoffice/Cargo.toml``).
"""

import os
import re
import sys
import time
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(__file__))
from fakes_otlp_collector import FakeOtlpCollector, wait_until  # noqa: E402

from postoffice.native import NativeEngine  # noqa: E402


def env_with(**extra):
    """Copy of os.environ minus every OTEL_* key, plus ``extra``."""
    env = {k: v for k, v in os.environ.items() if not k.startswith("OTEL_")}
    env.update(extra)
    return env


def find_metric(payload, name):
    for rm in payload["resourceMetrics"]:
        for sm in rm["scopeMetrics"]:
            for m in sm["metrics"]:
                if m["name"] == name:
                    return m
    return None


def attrs(kvs):
    return {kv["key"]: kv["value"]["stringValue"] for kv in kvs}


def routed_engine(messages=1):
    engine = NativeEngine()
    engine.register_broker("src", "mqtt", {})
    engine.register_broker("dst", "mqtt", {})
    engine.add_route("src", "in/#", "dst", "out/x")
    for _ in range(messages):
        engine.route("src", "in/a", b"hello", now_sec=10.0)
    return engine


class TracerEndToEndTests(unittest.TestCase):
    def setUp(self):
        self.collector = FakeOtlpCollector().start()
        self.addCleanup(self.collector.stop)
        # Load the library before patching the environment.
        NativeEngine().metrics_text()

    def test_counter_reaches_collector_as_otlp_json_sum(self):
        env = env_with(
            OTEL_EXPORTER_OTLP_ENDPOINT=self.collector.url,
            OTEL_METRIC_EXPORT_INTERVAL="50",
        )
        with mock.patch.dict(os.environ, env, clear=True):
            engine = routed_engine()
            self.addCleanup(engine.stop_metrics_server)
            engine.start_metrics_server("127.0.0.1", 0)
            self.assertTrue(self.collector.wait_for_requests(1, timeout=5.0))

        req = self.collector.requests[0]
        self.assertEqual(req.method, "POST")
        self.assertEqual(req.path, "/v1/metrics")
        self.assertEqual(req.headers["content-type"], "application/json")
        payload = req.json
        self.assertIsNotNone(payload)

        resource_attrs = attrs(payload["resourceMetrics"][0]["resource"]["attributes"])
        self.assertEqual(resource_attrs["service.name"], "postoffice")
        self.assertEqual(resource_attrs["telemetry.sdk.language"], "rust")

        metric = find_metric(payload, "postoffice_messages_routed_total")
        self.assertIsNotNone(metric)
        self.assertTrue(metric["sum"]["isMonotonic"])
        self.assertEqual(metric["sum"]["aggregationTemporality"], 2)
        point = metric["sum"]["dataPoints"][0]
        self.assertEqual(
            attrs(point["attributes"]),
            {"source_broker": "src", "status": "success", "target_broker": "dst"},
        )
        self.assertEqual(point["asDouble"], 1.0)
        self.assertRegex(point["startTimeUnixNano"], r"^\d+$")
        self.assertRegex(point["timeUnixNano"], r"^\d+$")
        self.assertLessEqual(
            int(point["startTimeUnixNano"]), int(point["timeUnixNano"])
        )

    def test_no_request_after_stop(self):
        env = env_with(
            OTEL_EXPORTER_OTLP_ENDPOINT=self.collector.url,
            OTEL_METRIC_EXPORT_INTERVAL="50",
        )
        with mock.patch.dict(os.environ, env, clear=True):
            engine = routed_engine()
            self.addCleanup(engine.stop_metrics_server)
            engine.start_metrics_server("127.0.0.1", 0)
            self.assertTrue(self.collector.wait_for_requests(1, timeout=5.0))
            engine.stop_metrics_server()
        time.sleep(0.2)
        seen = len(self.collector.requests)
        time.sleep(0.4)
        self.assertEqual(len(self.collector.requests), seen)

    def test_nothing_sent_without_otel_env(self):
        with mock.patch.dict(os.environ, env_with(), clear=True):
            engine = routed_engine()
            self.addCleanup(engine.stop_metrics_server)
            engine.start_metrics_server("127.0.0.1", 0)
        time.sleep(0.4)
        self.assertEqual(self.collector.requests, [])


if __name__ == "__main__":
    unittest.main()
