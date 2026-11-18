---
phase: 10-python-otlp-metrics-export-safety-gates
plan: 04
subsystem: observability
tags: [otlp, backpressure, retry, backoff, bounded-queue, tls]
requires: [10-01]
provides:
  - "BoundedExportQueue bounded by batch count (2048) and bytes (16 MiB), drop-oldest"
  - "OtlpHttpSender with OTLP-spec status classification, verified TLS, 64 KiB response cap"
  - "compute_backoff and a resilient ExportWorker with automatic recovery"
  - "MetricsManager.otel_dropped_counter() lazy postoffice_otel_dropped_total"
affects: [10-05, 11, 12, 13]
tech-stack:
  added: []
  patterns: ["lock held only for O(1) deque ops", "lazy get-or-create metric family", "equal-jitter capped exponential backoff"]
key-files:
  created:
    - tests/test_otel_pipeline.py
  modified:
    - src/postoffice/otel/pipeline.py
    - src/postoffice/otel/__init__.py
    - src/postoffice/metrics.py
key-decisions:
  - "Byte cap (16 MiB) added to the queue as a D-03 refinement; oversize single payloads are dropped without evicting the queue"
  - "postoffice_otel_dropped_total is created lazily on exporter start so /metrics and the nine-family parity are unchanged without OTEL config"
  - "Only 429/502/503/504 and connection-level errors retry; every other status drops the batch so a poison batch cannot wedge the queue"
  - "Retry-After accepted as integer seconds only, clamped to the backoff maximum"
requirements-completed: [OTEL-06]
duration: ~30min
completed: 2026-11-18
status: complete
commits: 3
plan_head_before: 7ad76507fa53596b9457e7d3fa7ad4a6a552f3dd
plan_head_after: a6c3e455a2c39c9566882ab69510beb9d9b04345
actuals:
  tokens: 26000
  tasks: 3
  commits: 3
---

# Phase 10 Plan 04: Export safety gates Summary

Bounded drop-oldest queue (count and bytes), spec-correct OTLP send classification with verified TLS, capped jittered backoff with automatic recovery on the same worker thread, and a lazily created `postoffice_otel_dropped_total` counter.

## Tasks

| Task | Name | Commit |
| ---- | ---- | ------ |
| 1 | Two-way bounded queue, drop accounting, lazy dropped counter | 310c3e5 |
| 2 | Spec-correct send classification, TLS verification, bounded response | 7505580 |
| 3 | Backoff, outage handling, recovery, prompt stop in ExportWorker | a6c3e45 |

## What was built

- `BoundedExportQueue(signal, maxlen, max_bytes, on_drop)`: deque storage, running byte total (`total_bytes`), oversize payload rejected itself, `discard(seq)` only removes a matching head, `offer` never raises, `on_drop` runs after the lock is released. Non-positive limits raise `ValueError`.
- `MetricsManager.otel_dropped_counter()`: double-checked lazy get-or-create under a lock; no family registered in `__init__`. `MetricsExporter._on_drop` increments it and `start()` pre-creates `signal="metrics"` at zero; drops therefore also flow out through the OTLP bridge.
- `OtlpHttpSender`: `http.client` only, fixed headers not overridable, `ssl.create_default_context()` for https, 2xx ok (partialSuccess warned once with sanitized, truncated text), 429/502/503/504 retry (Retry-After integer seconds only), other statuses drop, `ValueError` drops, `OSError`/`HTTPException` retry with class name only, connection always closed, never raises.
- `compute_backoff` and `ExportWorker`: equal jitter, 60 s cap, no overflow, Retry-After clamped; failures reset on any collector answer; sender exceptions treated as retry; stop checked after each send; log policy WARNING/DEBUG/INFO.

## Deviations from Plan

None - plan executed as written. `tests/fakes_otlp_collector.py` needed no changes.

## Verification

Full suite: 736 tests OK in this worktree (684 baseline plus 52 new in `tests/test_otel_pipeline.py`). `test_otel_pipeline.py` run 5 times with no flakes. `tests/test_otel_config.py` and `tests/test_otel_bridge.py` are produced by sibling plans 10-02/10-03 (parallel worktrees) and were not present here, so they were not run; the merged tree should be re-verified by the orchestrator/10-05.

## Known Stubs

None.

## Threat Flags

None. T-10-12..T-10-19 mitigations are implemented and covered by tests.

## Self-Check: PASSED

Commits 310c3e5, 7505580, a6c3e45 present; `tests/test_otel_pipeline.py` exists (700 lines, 52 tests).
