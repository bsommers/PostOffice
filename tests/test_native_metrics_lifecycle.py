"""Hermetic loopback lifecycle tests for the native metrics server (Phase 9, NMET-03).

Covers start()/stop()/reset() and bind-failure behaviour of
``PostOffice(use_native_engine=True)``. The constructor is side-effect free
(D-03): the server comes up in ``start()``.
"""

import json
import socket
import unittest
import urllib.request
from unittest.mock import MagicMock, patch

from postoffice.app import PostOffice


def _free_port() -> int:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def _get(port: int, path: str):
    with urllib.request.urlopen(
        f"http://127.0.0.1:{port}{path}", timeout=2.0
    ) as resp:
        return resp.status, resp.read().decode("utf-8")


def _refuses(port: int) -> bool:
    try:
        socket.create_connection(("127.0.0.1", port), timeout=1).close()
    except ConnectionRefusedError:
        return True
    return False


class _LifecycleBase(unittest.TestCase):
    def setUp(self):
        patcher = patch("postoffice.registry.ClientRegistry.create_client")
        self.mock_create = patcher.start()
        self.addCleanup(patcher.stop)
        self.clients = []

        def factory(protocol, name, router, **kwargs):
            m = MagicMock()
            m.name = name
            self.clients.append(m)
            return m

        self.mock_create.side_effect = factory

    def occupy_port(self) -> int:
        holder = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        holder.bind(("127.0.0.1", 0))
        holder.listen(1)
        self.addCleanup(holder.close)
        return holder.getsockname()[1]

    def make(self, metrics_port, native=True) -> PostOffice:
        po = PostOffice(metrics_port=metrics_port, use_native_engine=native)
        self.addCleanup(po.stop)
        return po


class TestNativeMetricsStartStop(_LifecycleBase):
    def test_constructor_starts_no_listener(self):
        port = _free_port()
        po = self.make(port)
        self.assertIsNone(po.native_metrics_port)
        self.assertTrue(_refuses(port))

    def test_start_serves_metrics_health_ready(self):
        po = self.make(0)
        po.add_broker("mqtt_in", "mqtt")
        po.start()
        port = po.native_metrics_port
        self.assertIsNotNone(port)
        status, body = _get(port, "/metrics")
        self.assertEqual(status, 200)
        self.assertIn("# TYPE postoffice_messages_routed_total counter", body)
        _, health = _get(port, "/healthz")
        self.assertEqual(json.loads(health)["status"], "ok")
        _, ready = _get(port, "/readyz")
        self.assertIs(json.loads(ready)["ready"], True)

    def test_start_uses_requested_port_and_not_python_server(self):
        port = _free_port()
        po = self.make(port)
        po.start()
        self.assertEqual(po.native_metrics_port, port)
        self.assertIsNone(po.router.metrics.bound_port)
        status, _ = _get(port, "/metrics")
        self.assertEqual(status, 200)

    def test_metrics_port_none_starts_no_server(self):
        po = self.make(None)
        po.start()
        self.assertIsNone(po.native_metrics_port)
        self.assertIsNone(po.router.metrics.bound_port)

    def test_stop_tears_down_and_is_idempotent(self):
        po = self.make(0)
        po.start()
        port = po.native_metrics_port
        po.stop()
        self.assertIsNone(po.native_metrics_port)
        self.assertTrue(_refuses(port))
        po.stop()  # second stop must not raise
        self.assertTrue(_refuses(port))

    def test_start_after_stop_serves_again(self):
        port = _free_port()
        po = self.make(port)
        po.start()
        po.stop()
        po.start()
        self.assertEqual(po.native_metrics_port, port)
        status, _ = _get(port, "/metrics")
        self.assertEqual(status, 200)

    def test_reset_tears_down_server(self):
        po = self.make(0)
        po.start()
        port = po.native_metrics_port
        po.reset()
        self.assertIsNone(po.native_metrics_port)
        self.assertTrue(_refuses(port))

    def test_bind_failure_raises_and_leaves_clean_state(self):
        busy = self.occupy_port()
        po = self.make(busy)
        po.add_broker("mqtt_in", "mqtt")
        with self.assertRaises(RuntimeError) as ctx:
            po.start()
        msg = str(ctx.exception)
        self.assertIn("127.0.0.1", msg)
        self.assertIn(str(busy), msg)
        self.assertFalse(po.is_running)
        self.assertIsNone(po.native_metrics_port)
        for client in self.clients:
            client.connect.assert_not_called()

    def test_default_bind_address_is_loopback(self):
        po = self.make(0)
        self.assertEqual(po.metrics_addr, "127.0.0.1")

    def test_python_engine_path_unchanged(self):
        po = self.make(0, native=False)
        po.start()
        self.assertIsNotNone(po.router.metrics.bound_port)
        self.assertIsNone(po.native_metrics_port)
        po.stop()
        self.assertIsNone(po.router.metrics.bound_port)


class TestNativeSetMetricsPort(_LifecycleBase):
    def test_move_to_new_port(self):
        a, b = _free_port(), _free_port()
        po = self.make(a)
        po.start()
        po.set_metrics_port(b)
        self.assertEqual(po.metrics_port, b)
        self.assertEqual(po.native_metrics_port, b)
        self.assertEqual(_get(b, "/metrics")[0], 200)
        self.assertTrue(_refuses(a))

    def test_move_to_ephemeral_port(self):
        a = _free_port()
        po = self.make(a)
        po.start()
        po.set_metrics_port(0)
        new = po.native_metrics_port
        self.assertIsNotNone(new)
        self.assertNotEqual(new, 0)
        self.assertEqual(_get(new, "/metrics")[0], 200)
        self.assertTrue(_refuses(a))

    def test_move_without_addr_keeps_loopback(self):
        po = self.make(0)
        po.start()
        po.set_metrics_port(_free_port())
        self.assertEqual(po.metrics_addr, "127.0.0.1")
        po.set_metrics_port(_free_port(), addr="127.0.0.1")
        self.assertEqual(po.metrics_addr, "127.0.0.1")
        self.assertEqual(_get(po.native_metrics_port, "/metrics")[0], 200)

    def test_none_stops_server_and_later_port_restores(self):
        a, b = _free_port(), _free_port()
        po = self.make(a)
        po.start()
        po.set_metrics_port(None)
        self.assertIsNone(po.native_metrics_port)
        self.assertTrue(_refuses(a))
        po.set_metrics_port(b)
        self.assertEqual(po.native_metrics_port, b)
        self.assertEqual(_get(b, "/metrics")[0], 200)

    def test_before_start_only_stores(self):
        p = _free_port()
        po = self.make(None)
        po.set_metrics_port(p)
        self.assertIsNone(po.native_metrics_port)
        self.assertTrue(_refuses(p))
        po.start()
        self.assertEqual(po.native_metrics_port, p)
        self.assertEqual(_get(p, "/metrics")[0], 200)

    def test_after_stop_only_stores(self):
        po = self.make(0)
        po.start()
        po.stop()
        p = _free_port()
        po.set_metrics_port(p)
        self.assertEqual(po.metrics_port, p)
        self.assertIsNone(po.native_metrics_port)
        self.assertTrue(_refuses(p))

    def test_failed_move_raises_and_restores_previous_server(self):
        a = _free_port()
        busy = self.occupy_port()
        po = self.make(a)
        po.start()
        with self.assertRaises(RuntimeError):
            po.set_metrics_port(busy)
        self.assertEqual(po.metrics_port, a)
        self.assertEqual(po.metrics_addr, "127.0.0.1")
        self.assertEqual(po.native_metrics_port, a)
        self.assertEqual(_get(a, "/metrics")[0], 200)

    def test_python_engine_set_metrics_port_only_stores(self):
        po = self.make(None, native=False)
        po.start()
        p = _free_port()
        po.set_metrics_port(p, addr="127.0.0.1")
        self.assertEqual(po.metrics_port, p)
        self.assertIsNone(po.native_metrics_port)
        self.assertTrue(_refuses(p))


if __name__ == "__main__":
    unittest.main()
