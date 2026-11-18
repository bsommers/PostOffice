"""Hermetic loopback tests for the OTLP metrics exporter slice (Phase 10, OTEL-01 / OTEL-06).

Tracer end-to-end, fake-collector self-tests and PostOffice lifecycle guarantees.
"""

import http.client
import logging
import os
import re
import sys
import threading
import unittest
from unittest import mock
from unittest.mock import MagicMock, patch

sys.path.insert(0, os.path.dirname(__file__))
from fakes_otlp_collector import FakeOtlpCollector, wait_until  # noqa: E402

from postoffice.app import PostOffice  # noqa: E402


def env_with(**extra):
    """Copy of os.environ minus every OTEL_* key, plus ``extra``."""
    env = {k: v for k, v in os.environ.items() if not k.startswith("OTEL_")}
    env.update(extra)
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


if __name__ == "__main__":
    unittest.main()
