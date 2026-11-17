"""Hermetic tests for native Prometheus metric parity (Phase 9, NMET-01/NMET-02).

Scrapes the native engine's rendered families through ctypes and through the
HTTP server brought up by ``PostOffice.start()``. Requires a freshly built
``libpostoffice.so`` (``cargo build --release --manifest-path
native/libpostoffice/Cargo.toml``).
"""

import socket
import unittest
import urllib.request
from unittest.mock import MagicMock, patch

from prometheus_client.parser import text_string_to_metric_families

from postoffice.app import PostOffice
from postoffice.metrics import MetricsManager
from postoffice.native import NativeEngine


def _make_client(protocol, name, router, **kwargs):
    m = MagicMock()
    m.name = name
    m.publish.side_effect = lambda topic, message, on_confirm=None, on_error=None, **kw: (
        on_confirm() if on_confirm else None
    )
    return m


def _scrape(port: int) -> str:
    with urllib.request.urlopen(
        f"http://127.0.0.1:{port}/metrics", timeout=2.0
    ) as resp:
        return resp.read().decode("utf-8")


class TestTracerSenderEventsOverHttp(unittest.TestCase):
    @patch("postoffice.registry.ClientRegistry.create_client")
    def test_sender_events_scraped_after_start(self, mock_create_client):
        mock_create_client.side_effect = _make_client

        po = PostOffice(metrics_port=0, use_native_engine=True)
        self.addCleanup(po.stop)
        # Constructor is side-effect free (D-03).
        self.assertIsNone(po.native_metrics_port)

        po.add_broker("mqtt_in", "mqtt")
        po.add_broker("kafka_out", "kafka")
        po.add_route("mqtt_in", "factory/+/telemetry", "kafka_out", "factory.events")
        po.configure_ingress(
            {
                "rules": [
                    {"type": "max_payload_bytes", "max_bytes": 16, "action": "drop"}
                ]
            }
        )
        dropped = po.route_native(
            "mqtt_in", "factory/line1/telemetry", b"x" * 64, now_sec=10.0
        )
        self.assertEqual(dropped["firewall_verdict"], "drop")

        po.start()
        port = po.native_metrics_port
        self.assertIsNotNone(port)
        self.assertGreater(port, 0)

        text = _scrape(port)
        self.assertIn("# TYPE postoffice_sender_events_total counter", text)
        self.assertIn(
            'postoffice_sender_events_total{category="oversize",source_broker="mqtt_in"} 1.0',
            text,
        )

        po.stop()
        self.assertIsNone(po.native_metrics_port)
        with self.assertRaises(OSError):
            with socket.create_connection(("127.0.0.1", port), timeout=1.0):
                pass


D01_BOUNDS = [
    "0.005", "0.01", "0.025", "0.05", "0.075", "0.1", "0.25", "0.5", "0.75",
    "1.0", "2.5", "5.0", "7.5", "10.0",
]


def _family(text: str, name: str):
    for fam in text_string_to_metric_families(text):
        if fam.name == name:
            return fam
    return None


def _routed_engine(max_label_values: int = 100, source: str = "src"):
    engine = NativeEngine(max_label_values=max_label_values)
    engine.register_broker(source, "mqtt", {})
    engine.register_broker("dst", "mqtt", {})
    engine.add_route(source, "t", "dst", "out", {})
    return engine


class TestNativeDurationAndInflight(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        text = NativeEngine().metrics_text()
        if "postoffice_routing_duration_seconds" not in text:
            raise AssertionError(
                "libpostoffice.so is stale; run: cargo build --release "
                "--manifest-path native/libpostoffice/Cargo.toml"
            )

    def test_histogram_bounds_and_inf_equals_count(self):
        engine = _routed_engine()
        out = engine.route("src", "t", b"1")
        self.assertTrue(out["acked"])
        text = engine.metrics_text()
        self.assertIn("# TYPE postoffice_routing_duration_seconds histogram", text)
        fam = _family(text, "postoffice_routing_duration_seconds")
        self.assertIsNotNone(fam)
        les = [
            s.labels["le"]
            for s in fam.samples
            if s.name.endswith("_bucket") and s.labels["le"] != "+Inf"
        ]
        self.assertEqual(les, D01_BOUNDS)
        by_name = {}
        for s in fam.samples:
            key = (s.name, s.labels.get("le"))
            by_name[key] = s.value
        count = by_name[("postoffice_routing_duration_seconds_count", None)]
        self.assertEqual(count, 1.0)
        self.assertEqual(
            by_name[("postoffice_routing_duration_seconds_bucket", "+Inf")], count
        )
        self.assertGreaterEqual(
            by_name[("postoffice_routing_duration_seconds_sum", None)], 0.0
        )

    def test_bounds_identical_to_python_histogram(self):
        mm = MetricsManager()
        mm.record_duration("src", 0.001)
        pyfam = _family(mm.get_metrics_text(), "postoffice_routing_duration_seconds")
        py_les = [
            s.labels["le"]
            for s in pyfam.samples
            if s.name.endswith("_bucket") and s.labels["le"] != "+Inf"
        ]
        engine = _routed_engine()
        engine.route("src", "t", b"1")
        natfam = _family(engine.metrics_text(), "postoffice_routing_duration_seconds")
        nat_les = [
            s.labels["le"]
            for s in natfam.samples
            if s.name.endswith("_bucket") and s.labels["le"] != "+Inf"
        ]
        self.assertEqual([float(x) for x in nat_les], [float(x) for x in py_les])
        self.assertEqual(nat_les, D01_BOUNDS)

    def test_inflight_gauge_idle_is_zero(self):
        engine = _routed_engine()
        engine.route("src", "t", b"1")
        text = engine.metrics_text()
        self.assertIn("# TYPE postoffice_inflight_messages gauge", text)
        self.assertIn('postoffice_inflight_messages{source_broker="src"} 0.0', text)

    @patch("postoffice.registry.ClientRegistry.create_client")
    def test_families_scraped_over_http_through_postoffice(self, mock_create_client):
        mock_create_client.side_effect = _make_client
        po = PostOffice(metrics_port=0, use_native_engine=True)
        self.addCleanup(po.stop)
        po.add_broker("mqtt_in", "mqtt")
        po.add_broker("kafka_out", "kafka")
        po.add_route("mqtt_in", "factory/+/telemetry", "kafka_out", "factory.events")
        out = po.route_native(
            "mqtt_in", "factory/line1/telemetry", b'{"ok":true}', now_sec=5.0
        )
        self.assertTrue(out["acked"])
        po.start()
        text = _scrape(po.native_metrics_port)
        self.assertIn("# TYPE postoffice_routing_duration_seconds histogram", text)
        self.assertIn(
            'postoffice_routing_duration_seconds_count{source_broker="mqtt_in"} 1.0',
            text,
        )
        self.assertIn("# TYPE postoffice_inflight_messages gauge", text)
        self.assertIn(
            'postoffice_inflight_messages{source_broker="mqtt_in"} 0.0', text
        )

    def test_hostile_broker_name_round_trips(self):
        hostile = 'bad"name\nline'
        engine = _routed_engine(source=hostile)
        engine.route(hostile, "t", b"1")
        text = engine.metrics_text()
        for name in (
            "postoffice_routing_duration_seconds",
            "postoffice_inflight_messages",
        ):
            fam = _family(text, name)
            self.assertIsNotNone(fam, name)
            self.assertIn(hostile, {s.labels["source_broker"] for s in fam.samples})

    def test_cardinality_cap_collapses_to_other(self):
        engine = NativeEngine(max_label_values=2)
        for name in ("b1", "b2", "b3"):
            engine.register_broker(name, "mqtt", {})
        engine.register_broker("dst", "mqtt", {})
        for name in ("b1", "b2", "b3"):
            engine.add_route(name, "t", "dst", "out", {})
        for name in ("b1", "b2", "b3"):
            engine.route(name, "t", b"1")
        text = engine.metrics_text()
        for name in (
            "postoffice_routing_duration_seconds",
            "postoffice_inflight_messages",
        ):
            fam = _family(text, name)
            sources = {s.labels["source_broker"] for s in fam.samples}
            self.assertIn("other", sources, name)
            self.assertNotIn("b3", sources, name)


if __name__ == "__main__":
    unittest.main()
