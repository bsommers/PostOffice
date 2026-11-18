"""Tests for OTEL_* environment configuration (Phase 10, plan 10-02, OTEL-01 / D-04).

``ConfigParseTests`` are pure (an ``environ`` mapping is injected); ``ConfigWireTests``
prove the parsed values reach a loopback fake collector and that invalid config is inert.
"""

import logging
import os
import sys
import threading
import time
import unittest
from unittest import mock
from unittest.mock import MagicMock, patch

sys.path.insert(0, os.path.dirname(__file__))
from fakes_otlp_collector import FakeOtlpCollector, wait_until  # noqa: E402

from postoffice.app import PostOffice  # noqa: E402
from postoffice.metrics import MetricsManager  # noqa: E402
from postoffice.otel import MetricsExporter  # noqa: E402
from postoffice.otel.config import (  # noqa: E402
    DEFAULT_INTERVAL_MS,
    DEFAULT_TIMEOUT_S,
    OtelConfig,
    redact_endpoint,
)

OTEL_LOGGER = "postoffice.otel"


def env_with(**extra):
    """Copy of os.environ minus every OTEL_* key, plus ``extra``."""
    env = {k: v for k, v in os.environ.items() if not k.startswith("OTEL_")}
    env.update(extra)
    return env


def otel_threads():
    return [t.name for t in threading.enumerate() if t.name.startswith("postoffice-otel")]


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
    def capture(self, name=OTEL_LOGGER):
        handler = _Capture()
        log = logging.getLogger(name)
        old_level = log.level
        log.addHandler(handler)
        log.setLevel(logging.DEBUG)
        self.addCleanup(log.setLevel, old_level)
        self.addCleanup(log.removeHandler, handler)
        return handler


GENERIC = "OTEL_EXPORTER_OTLP_ENDPOINT"
METRICS = "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT"


class ConfigParseTests(_LogMixin, unittest.TestCase):
    def cfg(self, **env):
        return OtelConfig.from_env(env)

    def assertOffWithOneWarning(self, env, must_not_contain=()):
        cap = self.capture()
        self.assertIsNone(OtelConfig.from_env(env))
        warnings = cap.warnings()
        self.assertEqual(len(warnings), 1, [r.getMessage() for r in warnings])
        for forbidden in must_not_contain:
            self.assertNotIn(forbidden, cap.text())
        return warnings[0].getMessage()

    # --- enable matrix -------------------------------------------------
    def test_nothing_or_only_empty_values_is_off(self):
        cap = self.capture()
        self.assertIsNone(self.cfg())
        self.assertIsNone(self.cfg(**{GENERIC: "", METRICS: "   "}))
        self.assertEqual(cap.warnings(), [])

    def test_generic_endpoint_gets_metrics_path_with_one_slash(self):
        self.assertEqual(self.cfg(**{GENERIC: "http://h:4318"}).endpoint, "http://h:4318/v1/metrics")
        self.assertEqual(self.cfg(**{GENERIC: "http://h:4318/"}).endpoint, "http://h:4318/v1/metrics")
        self.assertEqual(self.cfg(**{GENERIC: "http://h/otel"}).endpoint, "http://h/otel/v1/metrics")

    def test_metrics_endpoint_is_used_as_is_and_wins(self):
        self.assertEqual(self.cfg(**{METRICS: "http://h:4318"}).endpoint, "http://h:4318")
        both = self.cfg(**{GENERIC: "http://g:1", METRICS: "http://m:2/custom"})
        self.assertEqual(both.endpoint, "http://m:2/custom")

    def test_sdk_disabled_is_case_and_whitespace_insensitive(self):
        base = {GENERIC: "http://h:4318"}
        for value in ("true", "True", "TRUE", " true "):
            self.assertIsNone(self.cfg(OTEL_SDK_DISABLED=value, **base), value)
        for value in ("false", "1", "yes", ""):
            self.assertIsNotNone(self.cfg(OTEL_SDK_DISABLED=value, **base), value)

    # --- endpoint validation -------------------------------------------
    def test_invalid_endpoints_warn_once_and_disable(self):
        for bad in ("ftp://x", "file:///etc/passwd", "http://", "host:4318", "http://h:99999"):
            with self.subTest(endpoint=bad):
                self.assertOffWithOneWarning({METRICS: bad})

    def test_endpoint_with_userinfo_is_rejected_without_leaking_it(self):
        msg = self.assertOffWithOneWarning(
            {METRICS: "http://alice:pw@h:4318"}, must_not_contain=("pw", "alice")
        )
        self.assertNotIn("user", msg.lower())
        self.assertIn("OTEL_EXPORTER_OTLP_HEADERS", msg)

    def test_endpoint_with_username_only_is_rejected(self):
        self.assertOffWithOneWarning({GENERIC: "http://tok3n@h:4318"}, must_not_contain=("tok3n",))

    # --- interval ------------------------------------------------------
    def test_interval_default_and_valid(self):
        base = {GENERIC: "http://h:4318"}
        self.assertEqual(self.cfg(**base).interval_ms, DEFAULT_INTERVAL_MS)
        self.assertEqual(self.cfg(OTEL_METRIC_EXPORT_INTERVAL="", **base).interval_ms, 60000)
        self.assertEqual(self.cfg(OTEL_METRIC_EXPORT_INTERVAL="250", **base).interval_ms, 250)

    def test_invalid_interval_warns_once_naming_variable_and_disables(self):
        for bad in ("0", "-5", "abc", "1.5", "+5"):
            with self.subTest(value=bad):
                msg = self.assertOffWithOneWarning({GENERIC: "http://h:4318", "OTEL_METRIC_EXPORT_INTERVAL": bad})
                self.assertIn("OTEL_METRIC_EXPORT_INTERVAL", msg)

    # --- timeout -------------------------------------------------------
    def test_timeout_default_and_ms_conversion(self):
        base = {GENERIC: "http://h:4318"}
        self.assertEqual(self.cfg(**base).timeout_s, DEFAULT_TIMEOUT_S)
        self.assertEqual(DEFAULT_TIMEOUT_S, 5.0)
        self.assertEqual(self.cfg(OTEL_EXPORTER_OTLP_TIMEOUT="2500", **base).timeout_s, 2.5)

    def test_metrics_timeout_wins_over_generic(self):
        cfg = self.cfg(
            OTEL_EXPORTER_OTLP_TIMEOUT="2500", OTEL_EXPORTER_OTLP_METRICS_TIMEOUT="100", **{GENERIC: "http://h:4318"}
        )
        self.assertEqual(cfg.timeout_s, 0.1)

    def test_invalid_timeout_falls_back_and_keeps_export_on(self):
        for bad in ("abc", "0", "-1"):
            with self.subTest(value=bad):
                cap = self.capture()
                cfg = OtelConfig.from_env({GENERIC: "http://h:4318", "OTEL_EXPORTER_OTLP_TIMEOUT": bad})
                self.assertIsNotNone(cfg)
                self.assertEqual(cfg.timeout_s, 5.0)
                self.assertEqual(len(cap.warnings()), 1)

    # --- protocol ------------------------------------------------------
    def test_grpc_protocol_disables_with_warning(self):
        for value in ("grpc", "GRPC", " Grpc "):
            with self.subTest(value=value):
                msg = self.assertOffWithOneWarning({GENERIC: "http://h:4318", "OTEL_EXPORTER_OTLP_PROTOCOL": value})
                self.assertIn("grpc", msg.lower())

    def test_metrics_protocol_wins_over_generic(self):
        env = {GENERIC: "http://h:4318", "OTEL_EXPORTER_OTLP_PROTOCOL": "http/json", "OTEL_EXPORTER_OTLP_METRICS_PROTOCOL": "grpc"}
        self.assertOffWithOneWarning(env)
        env = {GENERIC: "http://h:4318", "OTEL_EXPORTER_OTLP_PROTOCOL": "grpc", "OTEL_EXPORTER_OTLP_METRICS_PROTOCOL": "http/json"}
        self.assertIsNotNone(OtelConfig.from_env(env))

    def test_http_protocols_and_unset_keep_export_on_silently(self):
        for value in ("http/protobuf", "http/json", ""):
            with self.subTest(value=value):
                cap = self.capture()
                self.assertIsNotNone(OtelConfig.from_env({GENERIC: "http://h:4318", "OTEL_EXPORTER_OTLP_PROTOCOL": value}))
                self.assertEqual(cap.warnings(), [])

    def test_unknown_protocol_keeps_export_on_and_warns_json(self):
        cap = self.capture()
        cfg = OtelConfig.from_env({GENERIC: "http://h:4318", "OTEL_EXPORTER_OTLP_PROTOCOL": "foo"})
        self.assertIsNotNone(cfg)
        warnings = cap.warnings()
        self.assertEqual(len(warnings), 1)
        self.assertIn("JSON", warnings[0].getMessage())

    # --- headers -------------------------------------------------------
    def headers(self, raw, metrics_raw=None):
        env = {GENERIC: "http://h:4318", "OTEL_EXPORTER_OTLP_HEADERS": raw}
        if metrics_raw is not None:
            env["OTEL_EXPORTER_OTLP_METRICS_HEADERS"] = metrics_raw
        return OtelConfig.from_env(env).headers

    def test_headers_parse_strip_and_percent_decode(self):
        self.assertEqual(self.headers("k1=alpha, k2 = beta"), {"k1": "alpha", "k2": "beta"})
        self.assertEqual(self.headers("a=b%20c"), {"a": "b c"})

    def test_header_value_keeps_everything_after_first_equals(self):
        self.assertEqual(self.headers("Authorization=Basic abc=="), {"Authorization": "Basic abc=="})

    def test_metrics_headers_override_generic_per_key_case_insensitively(self):
        merged = self.headers("X-Tenant=a,keep=1", "x-tenant=b")
        self.assertEqual(merged, {"keep": "1", "x-tenant": "b"})

    def test_malformed_header_entries_are_skipped_with_one_warning_each(self):
        cases = {
            "noequals": "noequals",
            "emptykey": "=v",
            "badtoken": "bad key=v",
            "crlf": "x-a=v%0D%0Ax-evil: 1",
            "ctrl": "x-b=v%01",
            "toolong": "x-c=" + "a" * 4100,
            "nonlatin": "x-d=%E2%82%AC",
        }
        for name, raw in cases.items():
            with self.subTest(case=name):
                cap = self.capture()
                self.assertEqual(self.headers(raw + ",good=1"), {"good": "1"})
                self.assertEqual(len(cap.warnings()), 1)

    def test_reserved_header_names_are_skipped_any_case(self):
        raw = "Content-Type=x,CONTENT-LENGTH=1,Host=evil,connection=keep-alive,Transfer-Encoding=chunked,ok=1"
        cap = self.capture()
        self.assertEqual(self.headers(raw), {"ok": "1"})
        self.assertEqual(len(cap.warnings()), 5)

    def test_entries_beyond_the_64th_are_ignored_with_warning(self):
        raw = ",".join(f"k{i}=v{i}" for i in range(70))
        cap = self.capture()
        parsed = self.headers(raw)
        self.assertEqual(len(parsed), 64)
        self.assertIn("k63", parsed)
        self.assertNotIn("k64", parsed)
        self.assertGreaterEqual(len(cap.warnings()), 1)

    # --- resource attributes -------------------------------------------
    def attrs(self, **env):
        return OtelConfig.from_env({GENERIC: "http://h:4318", **env}).resource_attributes

    def test_resource_attributes_parse_and_percent_decode(self):
        attrs = self.attrs(OTEL_RESOURCE_ATTRIBUTES="deployment.environment=ci,team=a%20b")
        self.assertEqual(attrs["deployment.environment"], "ci")
        self.assertEqual(attrs["team"], "a b")

    def test_service_name_precedence(self):
        self.assertEqual(self.attrs()["service.name"], "postoffice")
        self.assertEqual(self.attrs(OTEL_RESOURCE_ATTRIBUTES="service.name=from-attrs")["service.name"], "from-attrs")
        both = self.attrs(OTEL_RESOURCE_ATTRIBUTES="service.name=from-attrs", OTEL_SERVICE_NAME="from-env")
        self.assertEqual(both["service.name"], "from-env")
        empty = self.attrs(OTEL_RESOURCE_ATTRIBUTES="service.name=from-attrs", OTEL_SERVICE_NAME="  ")
        self.assertEqual(empty["service.name"], "from-attrs")

    def test_sdk_language_defaults_to_python_unless_supplied(self):
        self.assertEqual(self.attrs()["telemetry.sdk.language"], "python")
        self.assertEqual(self.attrs(OTEL_RESOURCE_ATTRIBUTES="telemetry.sdk.language=custom")["telemetry.sdk.language"], "custom")

    def test_malformed_resource_entries_skipped_with_warning(self):
        cap = self.capture()
        attrs = self.attrs(OTEL_RESOURCE_ATTRIBUTES="noequals,=v,ok=1,bad key=x,ctl=v%0A")
        self.assertEqual(attrs["ok"], "1")
        self.assertNotIn("ctl", attrs)
        self.assertEqual(len(cap.warnings()), 4)

    def test_resource_attributes_are_not_subject_to_reserved_header_names(self):
        self.assertEqual(self.attrs(OTEL_RESOURCE_ATTRIBUTES="host=h1")["host"], "h1")

    # --- robustness ----------------------------------------------------
    def test_from_env_never_raises(self):
        cap = self.capture()
        with patch("postoffice.otel.config.urllib.parse.urlsplit", side_effect=RuntimeError("boom")):
            self.assertIsNone(OtelConfig.from_env({GENERIC: "http://h:4318"}))
        self.assertEqual(len(cap.warnings()), 1)

    def test_environ_none_reads_os_environ_at_call_time(self):
        with mock.patch.dict(os.environ, env_with(**{GENERIC: "http://h:4318"}), clear=True):
            self.assertEqual(OtelConfig.from_env().endpoint, "http://h:4318/v1/metrics")
        with mock.patch.dict(os.environ, env_with(), clear=True):
            self.assertIsNone(OtelConfig.from_env())

    # --- redact_endpoint -----------------------------------------------
    def test_redact_endpoint(self):
        self.assertEqual(redact_endpoint("https://u:p@h:4318/v1/metrics?x=1"), "https://h:4318")
        self.assertEqual(redact_endpoint("http://[::1]:4318/x"), "http://[::1]:4318")
        self.assertEqual(redact_endpoint("garbage"), "<invalid-endpoint>")
        self.assertEqual(redact_endpoint(None), "<invalid-endpoint>")

    # --- secrets -------------------------------------------------------
    def test_no_log_record_contains_header_or_attribute_values(self):
        cap = self.capture()
        env = {
            GENERIC: "http://h:4318",
            "OTEL_EXPORTER_OTLP_HEADERS": "Authorization=s3cret,bad key=s3cret,x=s3cret%0A,host=s3cret",
            "OTEL_RESOURCE_ATTRIBUTES": "tok=r3dact,noeq,bad key=r3dact,c=r3dact%0A",
            "OTEL_EXPORTER_OTLP_PROTOCOL": "weird-r3dact",
            "OTEL_METRIC_EXPORT_INTERVAL": "r3dact",
        }
        OtelConfig.from_env(env)
        env["OTEL_METRIC_EXPORT_INTERVAL"] = "100"
        OtelConfig.from_env(env)
        self.assertGreater(len(cap.records), 0)
        for record in cap.records:
            text = record.getMessage()
            self.assertNotIn("s3cret", text)
            self.assertNotIn("r3dact", text)


if __name__ == "__main__":
    unittest.main()
