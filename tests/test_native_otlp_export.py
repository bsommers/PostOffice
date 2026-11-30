"""Hermetic loopback tests for the native OTLP metrics exporter (Phase 11, OTEL-02).

The exporter lives inside ``libpostoffice`` and is started by
``NativeEngine.start_metrics_server``. Requires a freshly built
``libpostoffice.so`` (``cargo build --release --manifest-path
native/libpostoffice/Cargo.toml``).
"""

import os
import sys
import time
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(__file__))
from fakes_otlp_collector import FakeOtlpCollector, wait_until  # noqa: E402
from native_otlp_helpers import (  # noqa: E402
    NINE_FAMILIES,
    attrs,
    env_with,
    find_metric,
    native_otlp_threads,
    routed_engine,
)

from prometheus_client.parser import text_string_to_metric_families  # noqa: E402

from postoffice.native import NativeEngine  # noqa: E402

DROPPED_SAMPLE = 'postoffice_otel_dropped_total{signal="metrics"} 0.0'
TRACES_DROPPED_SAMPLE = 'postoffice_otel_dropped_total{signal="traces"} 0.0'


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


class LifecycleTests(unittest.TestCase):
    def setUp(self):
        self.collector = FakeOtlpCollector().start()
        self.addCleanup(self.collector.stop)
        NativeEngine().metrics_text()  # load the library before patching env
        self.base_threads = native_otlp_threads()

    def _enabled_env(self, interval="50"):
        return env_with(
            OTEL_EXPORTER_OTLP_ENDPOINT=self.collector.url,
            OTEL_METRIC_EXPORT_INTERVAL=interval,
        )

    def _threads(self):
        return native_otlp_threads() - self.base_threads

    def test_off_by_default_has_no_thread_no_request_and_nine_families(self):
        with mock.patch.dict(os.environ, env_with(), clear=True):
            engine = routed_engine()
            self.addCleanup(engine.stop_metrics_server)
            engine.start_metrics_server("127.0.0.1", 0)
        time.sleep(0.3)
        self.assertEqual(self._threads(), 0)
        self.assertEqual(self.collector.requests, [])
        text = engine.metrics_text()
        self.assertNotIn("postoffice_otel_dropped", text)
        families = {f.name for f in text_string_to_metric_families(text)}
        self.assertEqual(families, NINE_FAMILIES)

    def test_dropped_counter_is_lazy_and_persists_after_stop(self):
        with mock.patch.dict(os.environ, self._enabled_env(), clear=True):
            engine = routed_engine()
            self.addCleanup(engine.stop_metrics_server)
            self.assertNotIn("postoffice_otel_dropped", engine.metrics_text())
            engine.start_metrics_server("127.0.0.1", 0)
        text = engine.metrics_text()
        self.assertIn(DROPPED_SAMPLE, text)
        self.assertIn(
            "# HELP postoffice_otel_dropped_total "
            "Telemetry export items (batches or spans) dropped before delivery, by signal",
            text,
        )
        self.assertNotIn('postoffice_otel_dropped_total{signal="traces"}', text)
        self.assertIn("# TYPE postoffice_otel_dropped_total counter", text)
        self.assertLess(
            text.index("postoffice_control_events_total"),
            text.index("postoffice_otel_dropped_total"),
        )
        engine.stop_metrics_server()
        self.assertIn(DROPPED_SAMPLE, engine.metrics_text())

    def test_traces_dropped_sample_appears_once_the_traces_exporter_starts(self):
        env = env_with(
            OTEL_EXPORTER_OTLP_ENDPOINT=self.collector.url,
            OTEL_METRIC_EXPORT_INTERVAL="50",
            OTEL_TRACES_EXPORTER="otlp",
        )
        with mock.patch.dict(os.environ, env, clear=True):
            engine = routed_engine()
            self.addCleanup(engine.stop_metrics_server)
            self.assertNotIn("postoffice_otel_dropped", engine.metrics_text())
            engine.start_metrics_server("127.0.0.1", 0)
        text = engine.metrics_text()
        self.assertEqual(text.count("# HELP postoffice_otel_dropped_total"), 1)
        self.assertEqual(text.count("# TYPE postoffice_otel_dropped_total"), 1)
        self.assertIn(DROPPED_SAMPLE, text)
        self.assertIn(TRACES_DROPPED_SAMPLE, text)
        self.assertLess(text.index(DROPPED_SAMPLE), text.index(TRACES_DROPPED_SAMPLE))
        engine.stop_metrics_server()
        self.assertIn(TRACES_DROPPED_SAMPLE, engine.metrics_text())

    def test_traces_only_configuration_renders_only_the_traces_sample(self):
        env = env_with(
            OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=self.collector.url + "/v1/traces",
        )
        with mock.patch.dict(os.environ, env, clear=True):
            engine = routed_engine()
            self.addCleanup(engine.stop_metrics_server)
            engine.start_metrics_server("127.0.0.1", 0)
        text = engine.metrics_text()
        self.assertIn(TRACES_DROPPED_SAMPLE, text)
        self.assertNotIn('signal="metrics"', text)
        self.assertEqual(text.count("# HELP postoffice_otel_dropped_total"), 1)

    def test_traces_dropped_sample_absent_when_traces_opted_out(self):
        env = env_with(
            OTEL_EXPORTER_OTLP_ENDPOINT=self.collector.url,
            OTEL_METRIC_EXPORT_INTERVAL="50",
            OTEL_TRACES_EXPORTER="none",
        )
        with mock.patch.dict(os.environ, env, clear=True):
            engine = routed_engine()
            self.addCleanup(engine.stop_metrics_server)
            engine.start_metrics_server("127.0.0.1", 0)
        text = engine.metrics_text()
        self.assertIn(DROPPED_SAMPLE, text)
        self.assertNotIn('signal="traces"', text)

    def test_start_twice_leaves_one_thread(self):
        with mock.patch.dict(os.environ, self._enabled_env(), clear=True):
            engine = routed_engine()
            self.addCleanup(engine.stop_metrics_server)
            engine.start_metrics_server("127.0.0.1", 0)
            engine.start_metrics_server("127.0.0.1", 0)
        self.assertTrue(wait_until(lambda: self._threads() == 1, timeout=3.0))
        time.sleep(0.2)
        self.assertEqual(self._threads(), 1)

    def test_stop_twice_is_safe_and_leaves_no_thread(self):
        with mock.patch.dict(os.environ, self._enabled_env(), clear=True):
            engine = routed_engine()
            self.addCleanup(engine.stop_metrics_server)
            engine.start_metrics_server("127.0.0.1", 0)
            self.assertTrue(wait_until(lambda: self._threads() == 1, timeout=3.0))
        engine.stop_metrics_server()
        engine.stop_metrics_server()
        self.assertTrue(wait_until(lambda: self._threads() == 0, timeout=3.0))

    def test_stop_then_start_exports_again(self):
        with mock.patch.dict(os.environ, self._enabled_env(), clear=True):
            engine = routed_engine()
            self.addCleanup(engine.stop_metrics_server)
            engine.start_metrics_server("127.0.0.1", 0)
            self.assertTrue(self.collector.wait_for_requests(1, timeout=5.0))
            engine.stop_metrics_server()
            self.collector.clear()
            engine.start_metrics_server("127.0.0.1", 0)
            self.assertTrue(self.collector.wait_for_requests(1, timeout=5.0))

    def test_stop_is_prompt_while_collector_holds_a_request(self):
        self.collector.set_mode("slow")
        self.collector.set_delay(10.0)
        with mock.patch.dict(os.environ, self._enabled_env(), clear=True):
            engine = routed_engine()
            self.addCleanup(engine.stop_metrics_server)
            engine.start_metrics_server("127.0.0.1", 0)
            self.assertTrue(self.collector.wait_for_requests(1, timeout=5.0))
        started = time.monotonic()
        engine.stop_metrics_server()
        self.assertLess(time.monotonic() - started, 3.5)

    def test_dropping_the_engine_ends_the_thread(self):
        with mock.patch.dict(os.environ, self._enabled_env(), clear=True):
            engine = routed_engine()
            engine.start_metrics_server("127.0.0.1", 0)
            self.assertTrue(wait_until(lambda: self._threads() == 1, timeout=3.0))
        del engine
        self.assertTrue(wait_until(lambda: self._threads() == 0, timeout=3.0))


if __name__ == "__main__":
    unittest.main()
