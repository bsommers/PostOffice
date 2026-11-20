"""Hermetic loopback tests for native OTLP export lifecycle reachability (Phase 11, OTEL-02, D-01).

Covers the two argument-less C ABI functions ``po_engine_start_otlp_export`` /
``po_engine_stop_otlp_export`` (``AbiExportTests``) and the
``PostOffice(use_native_engine=True)`` wiring that calls them (``FacadeTests``).
Requires a freshly built ``libpostoffice.so`` (``cargo build --release
--manifest-path native/libpostoffice/Cargo.toml``).
"""

import logging
import os
import socket
import sys
import time
import threading
import unittest
from unittest import mock
from unittest.mock import MagicMock

sys.path.insert(0, os.path.dirname(__file__))
from fakes_otlp_collector import FakeOtlpCollector, wait_until  # noqa: E402
from native_otlp_helpers import (  # noqa: E402
    env_with,
    find_metric,
    native_otlp_threads,
    routed_engine,
)

from postoffice.app import PostOffice  # noqa: E402
from postoffice.native import NativeEngine, get_libpostoffice  # noqa: E402

HEADER = os.path.join(os.path.dirname(__file__), "..", "include", "postoffice.h")
ROUTED = "postoffice_messages_routed_total"


def _any_metric(collector, name):
    return any(find_metric(r.json, name) is not None for r in collector.requests if r.json)


def _free_port() -> int:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


class AbiExportTests(unittest.TestCase):
    def setUp(self):
        self.collector = FakeOtlpCollector().start()
        self.addCleanup(self.collector.stop)
        # Load the library before patching the environment.
        NativeEngine().metrics_text()
        self.base_threads = native_otlp_threads()

    def _env(self, **extra):
        return env_with(
            OTEL_EXPORTER_OTLP_ENDPOINT=self.collector.url,
            OTEL_METRIC_EXPORT_INTERVAL="50",
            **extra,
        )

    def _delta(self):
        return native_otlp_threads() - self.base_threads

    def test_header_declares_both_functions_and_abi_version_is_one(self):
        with open(HEADER, "r", encoding="utf-8") as fh:
            text = fh.read()
        self.assertIn("po_status_t po_engine_start_otlp_export(po_engine_t *engine);", text)
        self.assertIn("po_status_t po_engine_stop_otlp_export(po_engine_t *engine);", text)
        self.assertIn("define PO_ABI_VERSION 1U", text)

    def test_null_engine_is_rejected_without_crashing(self):
        lib = get_libpostoffice()
        self.assertEqual(lib.po_engine_start_otlp_export(None), -1)
        self.assertEqual(lib.po_engine_stop_otlp_export(None), -1)

    def test_start_exports_without_a_metrics_server(self):
        with mock.patch.dict(os.environ, self._env(), clear=True):
            engine = routed_engine()
            self.addCleanup(engine.stop_otlp_export)
            self.addCleanup(engine.stop_metrics_server)
            engine.start_otlp_export()
            self.assertTrue(self.collector.wait_for_requests(1, timeout=5.0))
            self.assertEqual(self._delta(), 1)
        self.assertTrue(_any_metric(self.collector, ROUTED))

    def test_start_twice_one_thread_stop_twice_clean_then_restart_exports(self):
        with mock.patch.dict(os.environ, self._env(), clear=True):
            engine = routed_engine()
            self.addCleanup(engine.stop_otlp_export)
            engine.start_otlp_export()
            engine.start_otlp_export()
            self.assertTrue(wait_until(lambda: self._delta() == 1))
            time.sleep(0.1)
            self.assertEqual(self._delta(), 1)
            engine.stop_otlp_export()
            engine.stop_otlp_export()
            self.assertTrue(wait_until(lambda: self._delta() == 0))
            self.collector.clear()
            engine.start_otlp_export()
            self.assertTrue(self.collector.wait_for_requests(1, timeout=5.0))
            self.assertEqual(self._delta(), 1)

    def test_no_otel_variable_means_no_thread_and_no_request(self):
        with mock.patch.dict(os.environ, env_with(), clear=True):
            engine = routed_engine()
            self.addCleanup(engine.stop_otlp_export)
            engine.start_otlp_export()
            time.sleep(0.2)
            self.assertEqual(self._delta(), 0)
        self.assertEqual(len(self.collector.requests), 0)

    def test_metrics_server_after_start_keeps_one_thread_and_its_stop_ends_exporter(self):
        with mock.patch.dict(os.environ, self._env(), clear=True):
            engine = routed_engine()
            self.addCleanup(engine.stop_otlp_export)
            self.addCleanup(engine.stop_metrics_server)
            engine.start_otlp_export()
            engine.start_metrics_server("127.0.0.1", 0)
            self.assertTrue(wait_until(lambda: self._delta() == 1))
            time.sleep(0.1)
            self.assertEqual(self._delta(), 1)
            engine.stop_metrics_server()
            self.assertTrue(wait_until(lambda: self._delta() == 0))
            engine.stop_otlp_export()  # harmless no-op after the server stop
            self.assertEqual(self._delta(), 0)


def _python_otel_threads():
    return [t.name for t in threading.enumerate() if t.name.startswith("postoffice-otel")]


class FacadeTests(unittest.TestCase):
    def setUp(self):
        self.collector = FakeOtlpCollector().start()
        self.addCleanup(self.collector.stop)
        NativeEngine().metrics_text()  # load the library before patching the environment
        self.base_threads = native_otlp_threads()

        patcher = mock.patch("postoffice.registry.ClientRegistry.create_client")
        self.mock_create = patcher.start()
        self.addCleanup(patcher.stop)
        self.clients = []

        def factory(protocol, name, router, **kwargs):
            m = MagicMock()
            m.name = name
            self.clients.append(m)
            return m

        self.mock_create.side_effect = factory

    def _env(self, **extra):
        return env_with(
            OTEL_EXPORTER_OTLP_ENDPOINT=self.collector.url,
            OTEL_METRIC_EXPORT_INTERVAL="50",
            **extra,
        )

    def _delta(self):
        return native_otlp_threads() - self.base_threads

    def _make(self, metrics_port=None) -> PostOffice:
        po = PostOffice(metrics_port=metrics_port, use_native_engine=True)
        self.addCleanup(po.stop)
        po.add_broker("src", "mqtt")
        po.add_broker("dst", "mqtt")
        po.add_route("src", "in/#", "dst", "out/x")
        return po

    def test_no_metrics_port_exports_natively_and_python_exporter_stays_off(self):
        with mock.patch.dict(os.environ, self._env(), clear=True):
            po = self._make()
            self.assertEqual(self._delta(), 0)  # constructor is side-effect free
            time.sleep(0.15)
            self.assertEqual(len(self.collector.requests), 0)
            po.start()
            self.assertTrue(wait_until(lambda: self._delta() == 1))
            po.route_native("src", "in/a", b"hello", now_sec=10.0)
            self.assertTrue(
                wait_until(lambda: _any_metric(self.collector, ROUTED), timeout=5.0)
            )
            self.assertIsNone(po._otel_exporter)
            self.assertEqual(_python_otel_threads(), [])
            po.stop()
            self.assertTrue(wait_until(lambda: self._delta() == 0))

    def test_metrics_server_and_exporter_are_one_native_thread(self):
        with mock.patch.dict(os.environ, self._env(), clear=True):
            po = self._make(metrics_port=0)
            po.start()
            self.assertIsNotNone(po.native_metrics_port)
            self.assertTrue(wait_until(lambda: self._delta() == 1))
            time.sleep(0.15)
            self.assertEqual(self._delta(), 1)
            self.assertIsNone(po._otel_exporter)
            self.assertEqual(_python_otel_threads(), [])
            po.stop()
            self.assertTrue(wait_until(lambda: self._delta() == 0))

    def test_set_metrics_port_none_leaves_exporter_running(self):
        with mock.patch.dict(os.environ, self._env(), clear=True):
            po = self._make(metrics_port=0)
            po.start()
            po.route_native("src", "in/a", b"hello", now_sec=10.0)
            self.assertTrue(self.collector.wait_for_requests(1, timeout=5.0))
            po.set_metrics_port(None)
            self.assertIsNone(po.native_metrics_port)
            self.collector.clear()
            self.assertTrue(self.collector.wait_for_requests(1, timeout=5.0))
            self.assertEqual(self._delta(), 1)

    def test_set_metrics_port_move_keeps_exporting_with_one_thread(self):
        with mock.patch.dict(os.environ, self._env(), clear=True):
            po = self._make(metrics_port=0)
            po.start()
            po.route_native("src", "in/a", b"hello", now_sec=10.0)
            self.assertTrue(self.collector.wait_for_requests(1, timeout=5.0))
            new_port = _free_port()
            po.set_metrics_port(new_port)
            self.assertEqual(po.native_metrics_port, new_port)
            self.collector.clear()
            self.assertTrue(self.collector.wait_for_requests(1, timeout=5.0))
            self.assertEqual(self._delta(), 1)

    def test_set_metrics_port_failure_still_leaves_exporter_running(self):
        holder = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        holder.bind(("127.0.0.1", 0))
        holder.listen(1)
        self.addCleanup(holder.close)
        with mock.patch.dict(os.environ, self._env(), clear=True):
            po = self._make(metrics_port=0)
            po.start()
            po.route_native("src", "in/a", b"hello", now_sec=10.0)
            with self.assertRaises(RuntimeError):
                po.set_metrics_port(holder.getsockname()[1])
            self.collector.clear()
            self.assertTrue(self.collector.wait_for_requests(1, timeout=5.0))
            self.assertEqual(self._delta(), 1)

    def test_start_twice_one_thread_restart_and_reset(self):
        with mock.patch.dict(os.environ, self._env(), clear=True):
            po = self._make()
            po.start()
            po.start()
            po.route_native("src", "in/a", b"hello", now_sec=10.0)
            self.assertTrue(wait_until(lambda: self._delta() == 1))
            time.sleep(0.1)
            self.assertEqual(self._delta(), 1)
            po.stop()
            self.assertTrue(wait_until(lambda: self._delta() == 0))
            self.collector.clear()
            po.start()
            self.assertTrue(self.collector.wait_for_requests(1, timeout=5.0))
            self.assertEqual(self._delta(), 1)
            po.reset()
            self.assertTrue(wait_until(lambda: self._delta() == 0))

    def test_no_otel_variable_creates_no_thread_or_request(self):
        with mock.patch.dict(os.environ, env_with(), clear=True):
            po = self._make()
            po.start()
            time.sleep(0.2)
            self.assertEqual(self._delta(), 0)
            self.assertEqual(_python_otel_threads(), [])
        self.assertEqual(len(self.collector.requests), 0)

    def test_start_failure_is_logged_and_does_not_abort_start(self):
        with mock.patch.dict(os.environ, self._env(), clear=True):
            po = self._make()
            with mock.patch.object(
                NativeEngine, "start_otlp_export",
                side_effect=RuntimeError("secret-detail"),
            ):
                with self.assertLogs("postoffice.app", logging.WARNING) as logs:
                    po.start()
            self.assertTrue(po.is_running)
            for client in self.clients:
                client.connect.assert_called()
            joined = "\n".join(logs.output)
            self.assertIn("RuntimeError", joined)
            self.assertNotIn("secret-detail", joined)

    def test_stop_failure_is_logged_and_does_not_abort_stop(self):
        with mock.patch.dict(os.environ, self._env(), clear=True):
            po = self._make()
            po.start()
            with mock.patch.object(
                NativeEngine, "stop_otlp_export",
                side_effect=RuntimeError("secret-detail"),
            ):
                with self.assertLogs("postoffice.app", logging.WARNING) as logs:
                    po.stop()
            for client in self.clients:
                client.disconnect.assert_called()
            joined = "\n".join(logs.output)
            self.assertIn("RuntimeError", joined)
            self.assertNotIn("secret-detail", joined)
            po.native_engine.stop_otlp_export()  # real stop for cleanup


if __name__ == "__main__":
    unittest.main()
