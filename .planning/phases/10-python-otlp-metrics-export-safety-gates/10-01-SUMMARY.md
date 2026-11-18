---
phase: 10-python-otlp-metrics-export-safety-gates
plan: 01
subsystem: observability
tags: [otlp, opentelemetry, metrics, prometheus-bridge, stdlib-http]
requires: []
provides:
  - "postoffice.otel package: OtelConfig, registry_to_otlp_json (counter path), BoundedExportQueue/OtlpHttpSender/ExportWorker, MetricsExporter"
  - "PostOffice._start_otel/_stop_otel lifecycle hooks"
  - "tests/fakes_otlp_collector.py loopback fake collector"
affects: [10-02, 10-03, 10-04, 10-05]
tech-stack:
  added: []
  patterns: ["signal-agnostic export pipeline", "lazy local import for opt-in subsystem", "http.client looked up at call time for patchability"]
key-files:
  created:
    - src/postoffice/otel/__init__.py
    - src/postoffice/otel/config.py
    - src/postoffice/otel/metrics_bridge.py
    - src/postoffice/otel/pipeline.py
    - tests/fakes_otlp_collector.py
    - tests/test_otel_lifecycle.py
  modified:
    - src/postoffice/app.py
key-decisions:
  - "Counter-only bridge in this plan; gauge/histogram added in 10-03 behind the same signature"
  - "OtelConfig.from_env implements the tracer path only (endpoint, SDK_DISABLED, interval, service name); full matrix in 10-02"
  - "Python exporter is skipped when native_engine is set (no double export)"
requirements-completed: [OTEL-01, OTEL-06]
duration: ~25min
completed: 2026-11-18
status: complete
commits: 2
plan_head_before: 674a5470680482c25d310daea92f4c169f194c7a
plan_head_after: a5dbe9895dc2b45ffae1d09f758f739327ecf6d7
actuals:
  tokens: 28000
  tasks: 2
  commits: 2
---

# Phase 10 Plan 01: OTLP metrics export tracer and off-by-default lifecycle Summary

Stdlib-only OTLP/HTTP JSON export of the Prometheus registry (counters) from a daemon thread started in `PostOffice.start()`, with the config/bridge/pipeline contracts fixed for plans 10-02..10-04 and a strict off-by-default lifecycle.

## Tasks

| Task | Name | Commit |
| ---- | ---- | ------ |
| 1 (tracer) | End-to-end counter export from OTEL env to fake collector | 507dd26 |
| 2 | Off-by-default guards and lifecycle hardening | a5dbe98 |

## What was built

- `config.py`: `OtelConfig`, constants, `redact_endpoint`, tracer-path `from_env` (never raises).
- `metrics_bridge.py`: `registry_to_otlp_json` converting counter families to monotonic cumulative sums (temporality 2), `_created` samples feeding start time, int64 values as strings, NaN-safe serialization.
- `pipeline.py`: `BoundedExportQueue` (drop-oldest, seq-based head discard), `OtlpHttpSender` (`http.client`, `Connection: close`, 64 KiB response cap, all non-200 -> retry for now), `ExportWorker` (single daemon thread, Event-driven, monotonic deadlines, constant backoff for now).
- `MetricsExporter` wiring every `OtelConfig` field (endpoint, headers, resource attributes, interval, timeout).
- `PostOffice`: `_otel_exporter`, `_start_otel` (native-engine guard, idempotent, try/except warning), `_stop_otel`; `postoffice.otel` is imported lazily so apps without OTEL config pay nothing.
- Fake collector with ok/down/slow modes, settable response, same-port recovery; 19 tests in `tests/test_otel_lifecycle.py`.

## Deviations from Plan

None - plan executed as written. (The test file was committed in two stages: Task 1 with the tracer and fake-collector tests, Task 2 adding `LifecycleTests`.)

## Verification

Full suite: 684 tests OK (baseline 665 + 19 new). `requirements.txt` unchanged (8 lines).

## Known Stubs

None. The sender's retry-everything-non-200 and constant backoff are interim behavior explicitly owned by plan 10-04; env parsing for headers/resource attributes/timeout is owned by 10-02; gauge/histogram by 10-03.

## Threat Flags

None. T-10-01 (log redaction via `redact_endpoint`), T-10-02 (start never raises, daemon worker) and T-10-03 (native engine guard) are mitigated and tested.

## Self-Check: PASSED
