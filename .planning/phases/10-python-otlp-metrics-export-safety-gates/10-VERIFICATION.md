---
phase: 10-python-otlp-metrics-export-safety-gates
verified: 2026-11-18T00:00:00Z
status: passed
score: 4/4 must-haves verified
covered_files:
  - ".planning/phases/10-python-otlp-metrics-export-safety-gates/10-01-PLAN.md"
  - ".planning/phases/10-python-otlp-metrics-export-safety-gates/10-01-SUMMARY.md"
  - ".planning/phases/10-python-otlp-metrics-export-safety-gates/10-02-PLAN.md"
  - ".planning/phases/10-python-otlp-metrics-export-safety-gates/10-02-SUMMARY.md"
  - ".planning/phases/10-python-otlp-metrics-export-safety-gates/10-03-PLAN.md"
  - ".planning/phases/10-python-otlp-metrics-export-safety-gates/10-03-SUMMARY.md"
  - ".planning/phases/10-python-otlp-metrics-export-safety-gates/10-04-PLAN.md"
  - ".planning/phases/10-python-otlp-metrics-export-safety-gates/10-04-SUMMARY.md"
  - ".planning/phases/10-python-otlp-metrics-export-safety-gates/10-05-PLAN.md"
  - ".planning/phases/10-python-otlp-metrics-export-safety-gates/10-05-SUMMARY.md"
  - "src/postoffice/app.py"
  - "src/postoffice/metrics.py"
  - "src/postoffice/otel/__init__.py"
  - "src/postoffice/otel/config.py"
  - "src/postoffice/otel/metrics_bridge.py"
  - "src/postoffice/otel/pipeline.py"
  - "tests/fakes_otlp_collector.py"
  - "tests/test_otel_bridge.py"
  - "tests/test_otel_config.py"
  - "tests/test_otel_lifecycle.py"
  - "tests/test_otel_pipeline.py"
covered_digest: "v3:sha256:58252f2578fd0c66d5dccfc8d6407c6087f28e78ded27672a3b9144b1b332c30"
behavior_unverified: 0
overrides_applied: 0
---

# Phase 10: Python OTLP Metrics Export & Safety Gates Verification Report

**Phase Goal:** Operators can opt in to OTLP/HTTP metrics export from the Python engine using standard `OTEL_*` settings, with a guarantee that the exporter can never stall or drop routing traffic; the bounded drop-oldest pipeline is the shared safety gate for later signals.
**Status:** passed
**Re-verification:** No, initial verification

## Observable Truths (ROADMAP success criteria)

| # | Truth | Status | Evidence |
|---|-------|--------|----------|
| 1 | No `OTEL_*` config: nothing exported, no exporter thread/connection, Prometheus unchanged | VERIFIED | `OtelConfig.from_env` returns `None` without endpoint or when `OTEL_SDK_DISABLED=true`; `PostOffice._start_otel` creates nothing then. Ad-hoc run with no env: threads `['MainThread']`, `_otel_exporter is None`, no `*otel*` metric family in registry (drop counter is lazy, `metrics.py:178`). Tests `LifecycleTests.test_no_config_starts_nothing_and_metrics_unchanged`, `test_sdk_disabled_starts_nothing`, `test_constructor_is_side_effect_free`. |
| 2 | Standard `OTEL_*` env makes existing metrics arrive at OTLP/HTTP collector with same names/labels | VERIFIED | `config.py` handles endpoint (generic + metrics-specific, `/v1/metrics` suffix), service name, resource attrs, interval, timeout, headers, protocol. `metrics_bridge.registry_to_otlp_json` converts counters (cumulative monotonic sums, sample names incl. `_total`), gauges, histograms from the live Prometheus registry. Tests `BridgeParityTests.test_names_label_keys_and_values_match_prometheus`, `TracerEndToEndTests.test_counter_reaches_collector_as_otlp_json`, `test_config_fields_are_wired_through_exporter`. |
| 3 | Collector down/slow/erroring: routing + acks unaffected; buffer bounded, drop-oldest | VERIFIED | All I/O only on daemon `ExportWorker` thread; `BoundedExportQueue.offer` is non-blocking, O(1) under lock, evicts oldest by count (2048) and bytes (16 MiB), increments `postoffice_otel_dropped_total`. Facade-level `OutageSafetyTests` (9): stuck sender, 0.5x throughput ratio for down/503/500/slow, scrape works in outage, queue cap with drops counted. |
| 4 | Collector returns: export resumes without worker restart | VERIFIED | Capped jittered backoff + Retry-After in `pipeline.py` (`compute_backoff`); worker resets failure count on success. `OutageSafetyTests.test_recovery_without_restart_delivers_cumulative_count` (same exporter object/thread ident, cumulative value never decreasing). |

**Score:** 4/4 truths verified; 0 behavior-unverified.

## Key Links

| From | To | Status |
|------|----|--------|
| `PostOffice.start()` -> `_start_otel()` -> `MetricsExporter.from_env/start` | `ExportWorker` thread | WIRED (`app.py:317-359`) |
| `PostOffice.stop()/reset()` -> `_stop_otel()` | worker stop/join, queue released | WIRED (`app.py:335-375`; `test_reset_ends_exporter_thread`) |
| `MetricsExporter` -> `BoundedExportQueue.on_drop` -> `metrics_manager.otel_dropped_counter()` | Prometheus `postoffice_otel_dropped_total{signal}` | WIRED |
| exporter `produce` -> `registry_to_otlp_json(metrics_manager.registry, ...)` | OTLP payload from real registry (data flows) | WIRED / FLOWING |

## Behavioral Checks

| Check | Result |
|-------|--------|
| `PYTHONPATH=src .venv/bin/python -m unittest discover tests/` | Ran 806 tests, OK |
| Default-off ad-hoc run (no OTEL env) | no extra threads, no exporter, no otel metric family |
| Stub/debt scan (`TBD|FIXME|XXX`) in `src/postoffice/otel`, otel tests | none |

## Requirements Coverage

| Requirement | Status | Evidence |
|-------------|--------|----------|
| OTEL-01 (Python OTLP/HTTP metrics via `OTEL_*`) | SATISFIED | SC1, SC2; config, bridge, lifecycle tests |
| OTEL-06 (opt-in, bounded drop-oldest, outage never blocks routing) | SATISFIED | SC1, SC3, SC4; pipeline + OutageSafetyTests |

No orphaned requirements (REQUIREMENTS.md maps only OTEL-01, OTEL-06 to Phase 10).

## Anti-Patterns / Notes (non-blocking)

- Info: `http/protobuf` is accepted as a protocol value but the body is always OTLP/HTTP JSON (documented in docs and `config.py`); standard collectors accept JSON at `/v1/metrics`. No protobuf/gRPC support by design (stdlib only).
- Info: native-engine deployments skip the Python exporter (`_start_otel`); native export is Phase 11 scope.
- Bookkeeping: ROADMAP.md plan checkboxes for Phase 10 and REQUIREMENTS.md rows for OTEL-01/OTEL-06 still show Pending/unchecked; update on phase completion (not a code gap).

## Human Verification Required

None. Real-collector interop (e.g. an actual OpenTelemetry Collector) is exercised only against an in-process fake collector; optional smoke test, not a blocker.

## Gaps Summary

None. Phase goal achieved.

---

_Verified: 2026-11-18_
_Verifier: Claude (gsd-verifier)_
