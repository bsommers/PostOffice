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

from postoffice.app import PostOffice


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


if __name__ == "__main__":
    unittest.main()
