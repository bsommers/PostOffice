"""Collector-outage safety gate for the native OTLP exporter (Phase 11, D-05, D-06, OTEL-02).

A down, failing, slow or stuck collector must never slow, block or lose native routing and
acks; the queue stays bounded (drop-oldest, counted), retryable failures back off, and the
exporter recovers by itself. The exporter has no test knobs, so everything is observed through
the fake collector, the Prometheus text and route outcomes. Requires a freshly built
``libpostoffice.so`` (``cargo build --release --manifest-path native/libpostoffice/Cargo.toml``).
"""

import http.client
import os
import re
import sys
import time
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(__file__))
from fakes_otlp_collector import FakeOtlpCollector, wait_until  # noqa: E402
from native_otlp_helpers import (  # noqa: E402
    env_with,
    find_metric,
    native_otlp_threads,
    routed_engine,
)

from postoffice.native import NativeEngine  # noqa: E402

DROPPED_RE = re.compile(r'postoffice_otel_dropped_total\{signal="metrics"\} ([0-9.e+]+)')
ROUTED = "postoffice_messages_routed_total"


class OutageSafetyTests(unittest.TestCase):
    def setUp(self):
        NativeEngine().metrics_text()  # load the library before patching the environment
        self.base_threads = native_otlp_threads()
        self.collector = FakeOtlpCollector().start()
        # Registered first so it runs last: engines stop before the collector goes away.
        self.addCleanup(self.collector.stop)

    # -- helpers ---------------------------------------------------------
    def _engine(self, collector=None, interval="20", **extra):
        """Routed engine with the exporter running against ``collector`` (None: no OTEL)."""
        if collector is None:
            env = env_with()
        else:
            env = env_with(
                OTEL_EXPORTER_OTLP_ENDPOINT=collector.url,
                OTEL_METRIC_EXPORT_INTERVAL=interval,
                **extra,
            )
        with mock.patch.dict(os.environ, env, clear=True):
            engine = routed_engine()
            self.addCleanup(engine.stop_metrics_server)
            engine.metrics_port = engine.start_metrics_server("127.0.0.1", 0)
        return engine

    def _own_collector(self):
        """A collector the test fully controls; released before it is stopped."""
        collector = FakeOtlpCollector().start()
        self.addCleanup(collector.stop)
        return collector

    @staticmethod
    def _route_n(engine, n):
        acked = 0
        for _ in range(n):
            if engine.route("src", "in/a", b"x")["acked"] is True:
                acked += 1
        return acked

    def _best_rate(self, engine, n=3000, reps=3):
        best = 0.0
        for _ in range(reps):
            t0 = time.perf_counter()
            self.assertEqual(self._route_n(engine, n), n)
            best = max(best, n / (time.perf_counter() - t0))
        return best

    @staticmethod
    def _dropped(engine):
        match = DROPPED_RE.search(engine.metrics_text())
        return float(match.group(1)) if match else None

    @staticmethod
    def _routed_values(collector):
        """postoffice_messages_routed_total across received payloads, in arrival order."""
        values = []
        for req in list(collector.requests):
            if req.json is None:
                continue
            metric = find_metric(req.json, ROUTED)
            if metric is not None:
                values.append(
                    sum(p["asDouble"] for p in metric["sum"]["dataPoints"])
                )
        return values

    # -- throughput ------------------------------------------------------
    def test_throughput_ratio_under_collector_conditions(self):
        baseline = self._best_rate(self._engine(None))
        self.assertGreater(baseline, 0)
        conditions = {
            "down": lambda c: c.set_mode("down"),
            "500": lambda c: c.set_response(500),
            "503": lambda c: c.set_response(503),
            "slow": lambda c: (c.set_mode("slow"), c.set_delay(3.0)),
        }
        for label, setup in conditions.items():
            with self.subTest(condition=label):
                collector = self._own_collector()
                setup(collector)
                engine = self._engine(collector)
                if label != "down":
                    self.assertTrue(
                        collector.wait_for_requests(1, 5.0),
                        f"{label}: exporter never reached the collector",
                    )
                rate = self._best_rate(engine)
                ratio = rate / baseline
                print(f"[native outage] {label}: {rate:.0f}/s vs baseline {baseline:.0f}/s = {ratio:.2f}x")
                self.assertGreaterEqual(
                    rate, 0.5 * baseline, f"{label}: {rate:.0f}/s vs baseline {baseline:.0f}/s"
                )
                engine.stop_metrics_server()
                collector.stop()

    def test_stuck_collector_does_not_block_routing_or_acks(self):
        self.collector.set_mode("slow")
        self.collector.set_delay(10.0)
        engine = self._engine(self.collector)
        self.assertTrue(self.collector.wait_for_requests(1, 5.0))
        self.assertEqual(self._route_n(engine, 2000), 2000)

    def test_prometheus_scrape_keeps_working_while_collector_down(self):
        self.collector.set_mode("down")
        engine = self._engine(self.collector)
        self.assertEqual(self._route_n(engine, 50), 50)
        conn = http.client.HTTPConnection("127.0.0.1", engine.metrics_port, timeout=3)
        try:
            t0 = time.monotonic()
            conn.request("GET", "/metrics")
            resp = conn.getresponse()
            body = resp.read().decode()
            elapsed = time.monotonic() - t0
        finally:
            conn.close()
        self.assertEqual(resp.status, 200)
        self.assertLess(elapsed, 1.0)
        self.assertIn("postoffice_messages_routed_total", body)
        self.assertIn('postoffice_otel_dropped_total{signal="metrics"}', body)

    # -- bounded buffer and counted drops --------------------------------
    def test_dropped_counter_rises_when_collector_stays_down(self):
        self.collector.set_mode("down")
        engine = self._engine(self.collector, interval="1")
        self.assertEqual(self._dropped(engine), 0.0)
        self.assertTrue(
            wait_until(lambda: (self._dropped(engine) or 0.0) > 0.0, timeout=20.0, interval=0.05),
            "drop-oldest eviction never counted",
        )
        first = self._dropped(engine)
        self.assertEqual(self._route_n(engine, 200), 200)
        time.sleep(0.2)
        self.assertGreaterEqual(self._dropped(engine), first)

    def test_4xx_batches_are_dropped_and_counted_without_stalling(self):
        self.collector.set_response(400)
        engine = self._engine(self.collector)
        self.assertTrue(
            wait_until(lambda: (self._dropped(engine) or 0.0) >= 3.0, timeout=10.0, interval=0.05),
            "4xx drops never counted",
        )
        seen = len(self.collector.requests)
        self.assertTrue(
            self.collector.wait_for_requests(seen + 3, 5.0),
            "exporter stopped sending after a 4xx (poisoned batch)",
        )

    # -- backoff ---------------------------------------------------------
    def test_503_backs_off_instead_of_hot_looping(self):
        self.collector.set_response(503)
        self._engine(self.collector)
        self.assertTrue(self.collector.wait_for_requests(1, 5.0))
        t_first = time.monotonic()
        self.assertTrue(
            wait_until(lambda: len(self.collector.requests) >= 2, timeout=5.0, interval=0.01)
        )
        gap = time.monotonic() - t_first
        # Equal jitter on the 1 s initial backoff is at least 0.5 s; ticks fire every 20 ms.
        self.assertGreaterEqual(gap, 0.4, f"second request after only {gap:.3f}s")

    # -- recovery --------------------------------------------------------
    def test_recovers_after_collector_returns_and_replays_in_order(self):
        self.collector.set_mode("down")
        engine = self._engine(self.collector)
        self.assertEqual(self._route_n(engine, 50), 50)
        time.sleep(0.3)
        self.assertEqual(self._route_n(engine, 50), 50)
        self.collector.set_mode("ok")
        self.assertTrue(
            self.collector.wait_for_requests(3, timeout=10.0),
            "exporter did not resume after the collector returned",
        )
        self.assertEqual(self._route_n(engine, 50), 50)
        self.assertTrue(self.collector.wait_for_requests(5, timeout=10.0))
        values = self._routed_values(self.collector)
        self.assertGreaterEqual(len(values), 3)
        self.assertEqual(values, sorted(values), f"replay out of order: {values}")
        self.assertIsNotNone(self._dropped(engine))

    # -- prompt stop -----------------------------------------------------
    def test_stop_is_prompt_while_collector_is_slow(self):
        self.collector.set_mode("slow")
        self.collector.set_delay(30.0)
        engine = self._engine(self.collector)
        self.assertTrue(self.collector.wait_for_requests(1, 5.0))
        self.assertEqual(native_otlp_threads() - self.base_threads, 1)
        t0 = time.monotonic()
        engine.stop_metrics_server()
        elapsed = time.monotonic() - t0
        self.assertLess(elapsed, 3.5, f"stop blocked {elapsed:.2f}s")
        self.collector.stop()  # releases the sleeping handler
        self.assertTrue(
            wait_until(lambda: native_otlp_threads() == self.base_threads, timeout=10.0),
            "native exporter thread did not exit after the collector was released",
        )


if __name__ == "__main__":
    unittest.main()
