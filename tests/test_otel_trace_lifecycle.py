"""Environment matrix, lifecycle and off-by-default guarantees for the Python tracer (Phase 12, OTEL-06).

Covers ``OtelConfig.from_env(signal="traces")``, ``TraceExporter.from_env`` and the ``PostOffice``
tracing lifecycle. Spec: 12-CONTRACT.md C5 and C6.
"""

import logging
import os
import sys
import threading
import unittest
from unittest import mock
from unittest.mock import MagicMock

sys.path.insert(0, os.path.dirname(__file__))
from fakes_otlp_collector import FakeOtlpCollector, find_span, flatten_spans, span_attr_map, wait_until  # noqa: E402

from postoffice.app import PostOffice  # noqa: E402
from postoffice.metrics import MetricsManager  # noqa: E402
from postoffice.otel.config import DEFAULT_TIMEOUT_S, OtelConfig  # noqa: E402
from postoffice.otel.trace_export import TraceExporter  # noqa: E402
from postoffice.otel.tracing import Tracer  # noqa: E402

BASE = "OTEL_EXPORTER_OTLP_ENDPOINT"
TRACES = "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"


def env_with(**extra):
    """Copy of os.environ minus every OTEL_* key, plus ``extra`` (no traces opt-out: tests opt in/out)."""
    env = {k: v for k, v in os.environ.items() if not k.startswith("OTEL_")}
    env.update(extra)
    return env


def trace_threads():
    return [t.name for t in threading.enumerate() if t.name == "postoffice-otel-traces"]


def all_otel_threads():
    return sorted(t.name for t in threading.enumerate() if t.name.startswith("postoffice-otel"))


class _Capture(logging.Handler):
    def __init__(self):
        super().__init__(level=logging.DEBUG)
        self.records = []

    def emit(self, record):
        self.records.append(record)

    def warnings(self):
        return [r for r in self.records if r.levelno >= logging.WARNING]

    def text(self):
        return "\n".join(r.getMessage() for r in self.records)


class _LogMixin:
    def capture(self, *names):
        handler = _Capture()
        for name in names or ("postoffice.otel",):
            log = logging.getLogger(name)
            old_level = log.level
            log.addHandler(handler)
            log.setLevel(logging.DEBUG)
            self.addCleanup(log.setLevel, old_level)
            self.addCleanup(log.removeHandler, handler)
        return handler


class TraceConfigTests(_LogMixin, unittest.TestCase):
    def cfg(self, **env):
        return OtelConfig.from_env(env_with(**env), signal="traces")

    def test_no_env_means_off(self):
        self.assertIsNone(self.cfg())
        self.assertIsNone(TraceExporter.from_env(MetricsManager(), environ=env_with()))

    def test_traces_endpoint_used_as_given_and_wins_over_base(self):
        cfg = self.cfg(**{TRACES: "http://h:4318/custom", BASE: "http://other:4318"})
        self.assertEqual(cfg.endpoint, "http://h:4318/custom")

    def test_base_endpoint_gets_one_slash_and_v1_traces(self):
        self.assertEqual(self.cfg(**{BASE: "http://h:4318/"}).endpoint, "http://h:4318/v1/traces")
        self.assertEqual(self.cfg(**{BASE: "http://h:4318"}).endpoint, "http://h:4318/v1/traces")

    def test_base_endpoint_alone_enables_and_exporter_none_opts_out(self):
        self.assertIsNotNone(self.cfg(**{BASE: "http://h:4318"}))
        for raw in ("none", "NONE", "  None  "):
            env = {BASE: "http://h:4318", "OTEL_TRACES_EXPORTER": raw}
            self.assertIsNone(self.cfg(**env), raw)
            # metrics are unaffected by the traces opt-out
            self.assertIsNotNone(OtelConfig.from_env(env_with(**env)))
        self.assertIsNotNone(self.cfg(**{BASE: "http://h:4318", "OTEL_TRACES_EXPORTER": "otlp"}))

    def test_sdk_disabled_and_blank_values(self):
        self.assertIsNone(self.cfg(**{BASE: "http://h:4318", "OTEL_SDK_DISABLED": " TRUE "}))
        cfg = self.cfg(**{TRACES: "   ", BASE: "http://h:4318"})
        self.assertEqual(cfg.endpoint, "http://h:4318/v1/traces")
        self.assertIsNone(self.cfg(**{BASE: "  "}))

    def test_headers_traces_override_generic_case_insensitively(self):
        cfg = self.cfg(**{
            BASE: "http://h:4318",
            "OTEL_EXPORTER_OTLP_HEADERS": "Authorization=generic,X-Keep=1",
            "OTEL_EXPORTER_OTLP_TRACES_HEADERS": "authorization=specific",
        })
        self.assertEqual({k.lower(): v for k, v in cfg.headers.items()},
                         {"authorization": "specific", "x-keep": "1"})
        self.assertEqual(len(cfg.headers), 2)

    def test_timeout_precedence_and_invalid_value(self):
        cfg = self.cfg(**{BASE: "http://h:4318", "OTEL_EXPORTER_OTLP_TIMEOUT": "9000",
                          "OTEL_EXPORTER_OTLP_TRACES_TIMEOUT": "1500"})
        self.assertEqual(cfg.timeout_s, 1.5)
        handler = self.capture()
        cfg = self.cfg(**{BASE: "http://h:4318", "OTEL_EXPORTER_OTLP_TRACES_TIMEOUT": "abc"})
        self.assertEqual(cfg.timeout_s, DEFAULT_TIMEOUT_S)
        self.assertEqual(len(handler.warnings()), 1)

    def test_protocol_grpc_disables_and_unknown_warns_but_exports(self):
        handler = self.capture()
        self.assertIsNone(self.cfg(**{BASE: "http://h:4318", "OTEL_EXPORTER_OTLP_TRACES_PROTOCOL": "grpc"}))
        self.assertEqual(len(handler.warnings()), 1)
        handler = self.capture()
        cfg = self.cfg(**{BASE: "http://h:4318", "OTEL_EXPORTER_OTLP_PROTOCOL": "carrier-pigeon"})
        self.assertIsNotNone(cfg)
        self.assertEqual(len(handler.warnings()), 1)

    def test_sampler_matrix(self):
        cases = [
            ({}, 1.0),
            ({"OTEL_TRACES_SAMPLER": "parentbased_traceidratio", "OTEL_TRACES_SAMPLER_ARG": "0.25"}, 0.25),
            ({"OTEL_TRACES_SAMPLER": "traceidratio", "OTEL_TRACES_SAMPLER_ARG": "0.25"}, 0.25),
            ({"OTEL_TRACES_SAMPLER": "always_on"}, 1.0),
            ({"OTEL_TRACES_SAMPLER": "parentbased_always_on"}, 1.0),
            ({"OTEL_TRACES_SAMPLER": "always_off"}, 0.0),
            ({"OTEL_TRACES_SAMPLER": "parentbased_always_off"}, 0.0),
            ({"OTEL_TRACES_SAMPLER": "always_off", "OTEL_TRACES_SAMPLER_ARG": "0.9"}, 0.0),
            ({"OTEL_TRACES_SAMPLER": "always_on", "OTEL_TRACES_SAMPLER_ARG": "abc"}, 1.0),
        ]
        for extra, expected in cases:
            with self.subTest(extra=extra):
                handler = self.capture()
                cfg = self.cfg(**{BASE: "http://h:4318"}, **extra)
                self.assertIsNotNone(cfg)
                self.assertEqual(cfg.sampler_ratio, expected)
                self.assertEqual(handler.warnings(), [])

    def test_unknown_sampler_name_warns_once_and_disables(self):
        handler = self.capture()
        cfg = self.cfg(**{BASE: "http://h:4318", "OTEL_TRACES_SAMPLER": "jaeger_remote"})
        self.assertIsNone(cfg)
        self.assertEqual(len(handler.warnings()), 1)
        self.assertNotIn("jaeger_remote", handler.text())

    def test_invalid_sampler_arg_warns_once_and_uses_one(self):
        for bad in ("abc", "2", "-1", "nan", "inf"):
            with self.subTest(arg=bad):
                handler = self.capture()
                cfg = self.cfg(**{BASE: "http://h:4318", "OTEL_TRACES_SAMPLER": "traceidratio",
                                  "OTEL_TRACES_SAMPLER_ARG": bad})
                self.assertEqual(cfg.sampler_ratio, 1.0)
                self.assertEqual(len(handler.warnings()), 1)

    def test_bsp_schedule_delay(self):
        self.assertEqual(self.cfg(**{BASE: "http://h:4318"}).flush_interval_ms, 5000)
        self.assertEqual(self.cfg(**{BASE: "http://h:4318", "OTEL_BSP_SCHEDULE_DELAY": "50"}).flush_interval_ms, 50)
        for bad in ("0", "abc", "-5"):
            with self.subTest(value=bad):
                handler = self.capture()
                cfg = self.cfg(**{BASE: "http://h:4318", "OTEL_BSP_SCHEDULE_DELAY": bad})
                self.assertEqual(cfg.flush_interval_ms, 5000)
                self.assertEqual(len(handler.warnings()), 1)

    def test_invalid_metrics_only_values_never_touch_traces(self):
        handler = self.capture()
        cfg = self.cfg(**{BASE: "http://h:4318", "OTEL_METRIC_EXPORT_INTERVAL": "abc",
                          "OTEL_EXPORTER_OTLP_METRICS_TIMEOUT": "abc",
                          "OTEL_EXPORTER_OTLP_METRICS_PROTOCOL": "grpc",
                          "OTEL_EXPORTER_OTLP_METRICS_HEADERS": "bad header"})
        self.assertIsNotNone(cfg)
        self.assertEqual(cfg.timeout_s, DEFAULT_TIMEOUT_S)
        self.assertEqual(handler.warnings(), [])

    def test_metrics_signal_result_is_unchanged(self):
        cfg = OtelConfig.from_env(env_with(**{BASE: "http://h:4318"}))
        self.assertEqual(cfg.endpoint, "http://h:4318/v1/metrics")
        self.assertEqual(cfg.sampler_ratio, 1.0)
        self.assertEqual(cfg.flush_interval_ms, 5000)

    def test_resource_attributes_use_python_sdk_language(self):
        cfg = self.cfg(**{BASE: "http://h:4318", "OTEL_SERVICE_NAME": "svc",
                          "OTEL_RESOURCE_ATTRIBUTES": "service.name=ignored,k=v"})
        self.assertEqual(cfg.resource_attributes["service.name"], "svc")
        self.assertEqual(cfg.resource_attributes["telemetry.sdk.language"], "python")
        self.assertEqual(cfg.resource_attributes["k"], "v")

    def test_no_log_carries_userinfo_header_or_attribute_values(self):
        handler = self.capture("postoffice.otel", "postoffice.app")
        secrets = ("s3cr3t-pass", "hdr-secret-77", "attr-secret-88")
        bad_endpoint = self.cfg(**{BASE: "http://user:s3cr3t-pass@h:4318"})
        self.assertIsNone(bad_endpoint)
        self.cfg(**{
            BASE: "http://h:4318",
            "OTEL_EXPORTER_OTLP_HEADERS": "authorization=hdr-secret-77,bad header=hdr-secret-77",
            "OTEL_RESOURCE_ATTRIBUTES": "tenant=attr-secret-88,=attr-secret-88",
            "OTEL_TRACES_SAMPLER": "nope",
        })
        for secret in secrets:
            self.assertNotIn(secret, handler.text())


class TraceExporterFromEnvTests(unittest.TestCase):
    def test_flush_interval_defaults_from_config_and_override_wins(self):
        env = env_with(**{BASE: "http://h:4318", "OTEL_BSP_SCHEDULE_DELAY": "250"})
        exporter = TraceExporter.from_env(MetricsManager(), environ=env)
        self.assertIsInstance(exporter, TraceExporter)
        self.assertEqual(exporter._flush_interval_s, 0.25)
        exporter = TraceExporter.from_env(MetricsManager(), environ=env, flush_interval_s=0.01)
        self.assertEqual(exporter._flush_interval_s, 0.01)

    def test_tracer_uses_config_ratio(self):
        env = env_with(**{BASE: "http://h:4318", "OTEL_TRACES_SAMPLER": "always_off"})
        exporter = TraceExporter.from_env(MetricsManager(), environ=env)
        self.assertEqual(exporter.tracer.sampler_ratio, 0.0)


class TracingLifecycleTests(unittest.TestCase):
    def setUp(self):
        self.collector = FakeOtlpCollector().start()
        self.addCleanup(self.collector.stop)

    def _env(self, **extra):
        env = {BASE: self.collector.url, "OTEL_BSP_SCHEDULE_DELAY": "50", "OTEL_METRIC_EXPORT_INTERVAL": "50"}
        env.update(extra)
        return env_with(**env)

    def test_no_env_creates_no_tracer_thread_or_connection(self):
        with mock.patch.dict(os.environ, env_with(), clear=True), \
                mock.patch("http.client.HTTPConnection") as hc, \
                mock.patch("http.client.HTTPSConnection") as hsc:
            po = PostOffice()
            self.addCleanup(po.stop)
            self.assertIsNone(po._trace_exporter)
            po.start()
            self.assertIsNone(po.router.tracer)
            self.assertIsNone(po._trace_exporter)
            self.assertEqual(trace_threads(), [])
            text = po.metrics_manager.get_metrics_text()
            text = text if isinstance(text, str) else text.decode()
            self.assertNotIn('signal="traces"', text)
            hc.assert_not_called()
            hsc.assert_not_called()

    def test_constructor_is_side_effect_free(self):
        with mock.patch.dict(os.environ, self._env(), clear=True):
            po = PostOffice()
            self.addCleanup(po.stop)
            self.assertIsNone(po.router.tracer)
            self.assertEqual(all_otel_threads(), [])
            self.assertEqual(len(self.collector.requests), 0)

    def test_start_sets_tracer_one_thread_and_is_idempotent(self):
        with mock.patch.dict(os.environ, self._env(), clear=True):
            po = PostOffice()
            self.addCleanup(po.stop)
            po.start()
            self.assertIsInstance(po.router.tracer, Tracer)
            self.assertEqual(trace_threads(), ["postoffice-otel-traces"])
            first = po._trace_exporter
            po.start()
            self.assertIs(po._trace_exporter, first)
            self.assertEqual(trace_threads(), ["postoffice-otel-traces"])
            text = po.metrics_manager.get_metrics_text()
            text = text if isinstance(text, str) else text.decode()
            self.assertIn('postoffice_otel_dropped_total{signal="traces"}', text)

    def test_stop_clears_tracer_first_removes_thread_and_is_repeatable(self):
        with mock.patch.dict(os.environ, self._env(), clear=True):
            po = PostOffice()
            self.addCleanup(po.stop)
            po.start()
            router = po.router
            exporter = po._trace_exporter
            seen = []
            real_stop = exporter.stop

            def spying_stop():
                seen.append(router.tracer)
                real_stop()

            exporter.stop = spying_stop
            po.stop()
            self.assertEqual(seen, [None])
            self.assertIsNone(router.tracer)
            self.assertEqual(trace_threads(), [])
            self.assertIsNone(po._trace_exporter)
            po.stop()
            self.assertEqual(trace_threads(), [])

    def test_reset_leaves_new_router_without_tracer(self):
        with mock.patch.dict(os.environ, self._env(), clear=True):
            po = PostOffice()
            self.addCleanup(po.stop)
            po.start()
            old_router = po.router
            po.reset()
            self.assertIsNot(po.router, old_router)
            self.assertIsNone(po.router.tracer)
            self.assertIsNone(old_router.tracer)
            self.assertEqual(trace_threads(), [])

    def test_traces_opt_out_keeps_metrics_only(self):
        with mock.patch.dict(os.environ, self._env(OTEL_TRACES_EXPORTER="none"), clear=True):
            po = PostOffice()
            self.addCleanup(po.stop)
            po.start()
            self.assertIsNone(po.router.tracer)
            self.assertEqual(all_otel_threads(), ["postoffice-otel-metrics"])

    def test_base_endpoint_alone_starts_metrics_and_traces(self):
        with mock.patch.dict(os.environ, self._env(), clear=True):
            po = PostOffice()
            self.addCleanup(po.stop)
            po.start()
            self.assertEqual(all_otel_threads(), ["postoffice-otel-metrics", "postoffice-otel-traces"])

    def test_python_tracer_starts_under_native_engine_but_python_metrics_do_not(self):
        with mock.patch.dict(os.environ, self._env(), clear=True):
            po = PostOffice()
            self.addCleanup(po.stop)
            po.native_engine = MagicMock()
            po.start()
            self.assertIsInstance(po.router.tracer, Tracer)
            self.assertIsNone(po._otel_exporter)
            self.assertEqual(all_otel_threads(), ["postoffice-otel-traces"])

    def test_tracing_start_failure_never_aborts_start_and_logs_no_value(self):
        env = self._env()
        with mock.patch.dict(os.environ, env, clear=True):
            po = PostOffice()
            self.addCleanup(po.stop)
            with mock.patch("postoffice.otel.trace_export.TraceExporter.start",
                            side_effect=RuntimeError("boom-secret")):
                with self.assertLogs("postoffice.app", level=logging.WARNING) as logs:
                    po.start()
            self.assertTrue(po.is_running)
            self.assertIsNone(po.router.tracer)
            self.assertIsNone(po._trace_exporter)
            text = "\n".join(logs.output)
            self.assertIn("RuntimeError", text)
            self.assertNotIn("boom-secret", text)

    def test_exported_spans_reach_the_collector_end_to_end(self):
        with mock.patch.dict(os.environ, self._env(OTEL_TRACES_EXPORTER="otlp"), clear=True):
            po = PostOffice()
            self.addCleanup(po.stop)
            po.start()
            scope = po.router.tracer.start_ingress("src", "kafka", "t", 3, None)
            scope.begin_route()
            scope.finish()
            self.assertTrue(wait_until(lambda: len(flatten_spans(self.collector.requests)) >= 2))
            spans = flatten_spans(self.collector.requests)
            ingress = find_span(spans, "ingress")
            self.assertEqual(span_attr_map(ingress)["postoffice.source_broker"], "src")
            traces = [r for r in self.collector.requests if r.path == "/v1/traces"]
            self.assertTrue(traces)


if __name__ == "__main__":
    unittest.main()
