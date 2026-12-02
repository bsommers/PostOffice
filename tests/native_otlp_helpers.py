"""Shared helpers for the native OTLP metrics export tests (Phase 11).

The native exporter is a Rust thread, so ``threading.enumerate()`` cannot see it;
``native_otlp_threads`` counts it through ``/proc/self/task/*/comm`` instead.
"""

import glob
import os
import unittest

from postoffice.native import NativeEngine

NATIVE_THREAD_NAME = "po-otlp-metrics"
NATIVE_TRACES_THREAD_NAME = "po-otlp-traces"

# The nine Phase 9 families (counter names without the ``_total`` suffix), exactly
# the set /metrics must keep before the exporter starts.
NINE_FAMILIES = {
    "postoffice_messages_routed",
    "postoffice_routing_errors",
    "postoffice_routing_duration_seconds",
    "postoffice_dlq_messages",
    "postoffice_ingress",
    "postoffice_sender_events",
    "postoffice_inflight_messages",
    "postoffice_control_events",
    "postoffice_dlq_refused",
}


def env_with(**extra):
    """Copy of os.environ minus every OTEL_* key, plus ``extra``.

    When ``extra`` sets an OTLP endpoint without mentioning the traces endpoint or
    ``OTEL_TRACES_EXPORTER``, ``OTEL_TRACES_EXPORTER=none`` is added so metrics-focused suites stay
    metrics-only (a base endpoint also enables traces since Phase 12). Trace tests opt in explicitly.
    """
    env = {k: v for k, v in os.environ.items() if not k.startswith("OTEL_")}
    env.update(extra)
    if (
        ("OTEL_EXPORTER_OTLP_ENDPOINT" in extra or "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT" in extra)
        and "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT" not in extra
        and "OTEL_TRACES_EXPORTER" not in extra
    ):
        # Phase 12 (planning D-08): a base endpoint also enables traces; metrics-only suites opt out.
        env["OTEL_TRACES_EXPORTER"] = "none"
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
    """NativeEngine with brokers src/dst and route in/# -> out/x, routing ``messages``."""
    engine = NativeEngine()
    engine.register_broker("src", "mqtt", {})
    engine.register_broker("dst", "mqtt", {})
    engine.add_route("src", "in/#", "dst", "out/x")
    for _ in range(messages):
        engine.route("src", "in/a", b"hello", now_sec=10.0)
    return engine


def native_thread_count(name):
    """Number of live native threads in this process whose kernel thread name is ``name``."""
    task_dirs = glob.glob("/proc/self/task/*/comm")
    if not os.path.isdir("/proc/self/task"):
        raise unittest.SkipTest("/proc/self/task is not available")
    count = 0
    for path in task_dirs:
        try:
            with open(path, "r", encoding="utf-8", errors="replace") as fh:
                if fh.read().strip() == name:
                    count += 1
        except OSError:
            continue  # thread exited between glob and open
    return count


def native_otlp_threads():
    """Number of live native metrics exporter threads in this process."""
    return native_thread_count(NATIVE_THREAD_NAME)


def native_trace_threads():
    """Number of live native traces exporter threads in this process."""
    return native_thread_count(NATIVE_TRACES_THREAD_NAME)
