---
phase: 10-python-otlp-metrics-export-safety-gates
plan: 03
subsystem: observability
tags: [otlp, opentelemetry, metrics, prometheus-bridge, histogram]
requires: [10-01]
provides:
  - "registry_to_otlp_json: counters, gauges and histograms with OTLP metrics.proto semantics"
  - "tests/test_otel_bridge.py: conversion, Prometheus parity, registry-driven and concurrent-snapshot tests"
affects: [10-05]
tech-stack:
  added: []
  patterns: ["one private converter per metric type plus shared helpers (mirrorable by Phase 11)"]
key-files:
  created:
    - tests/test_otel_bridge.py
  modified:
    - src/postoffice/otel/metrics_bridge.py
key-decisions:
  - "Histogram count is derived from the +Inf cumulative bucket (sum of per-bucket counts), never the separate _count sample, so snapshots stay consistent under concurrent recording"
  - "Counter start-time lookup keyed by label set within the family (not by sample name) so it is independent of prometheus_client naming"
requirements-completed: [OTEL-01]
duration: ~15min
completed: 2026-11-18
status: complete
commits: 1
plan_head_before: 7ad76507fa53596b9457e7d3fa7ad4a6a552f3dd
plan_head_after: ead9c7434853f7a286a8a0432331f41f7781a35e
actuals:
  tokens: 9000
  tasks: 2
  commits: 1
---

# Phase 10 Plan 03: Gauge/histogram bridge and Prometheus parity Summary

`registry_to_otlp_json` now converts counters (monotonic cumulative sums), gauges (no start time) and histograms (cumulative, per-bucket counts, `+Inf` dropped from `explicitBounds`, all int64 as decimal strings), with a parity test proving OTLP names, label keys and values match `get_metrics_text()` for all nine families.

## Tasks

| Task | Name | Commit |
| ---- | ---- | ------ |
| 1 + 2 | Gauge/histogram conversion; parity, registry-driven, concurrency tests | ead9c74 |

Both tasks touch the same two files and were committed together (23 tests; the Task 2 production-code path needed no further fixes).

## Deviations from Plan

None in behavior. Single commit instead of one per task because both tasks edit the same test file and the Task 2 cases passed against the Task 1 implementation unchanged.

## Verification

Full suite: 707 tests OK (baseline 684 + 23 new). Plan 10-01 lifecycle tests, `test_metrics.py` and `test_native_metrics_parity.py` still pass. Public signature unchanged; `config.py`, `pipeline.py` and `app.py` untouched.

## Known Stubs

None.

## Threat Flags

None. T-10-08 (non-finite/inconsistent values), T-10-09 (raising collect/gauge callback returns None with one warning) and T-10-11 (64 KiB size sanity test) are mitigated and tested.

## Self-Check: PASSED
