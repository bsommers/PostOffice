---
phase: 10-python-otlp-metrics-export-safety-gates
plan: 05
subsystem: observability
tags: [otlp, outage-safety, docs, changelog, nyquist]
requires: [10-02, 10-03, 10-04]
provides:
  - "OutageSafetyTests: facade-level proof that a failing collector cannot slow, block or lose routing and acks"
  - "MetricsExporter.queue_depth read-only property"
  - "Operator documentation for OTLP export and the postoffice_otel_dropped_total row"
  - "CHANGELOG Unreleased entry for OTEL-01 / OTEL-06; Nyquist sign-off for phase 10"
affects: []
tech-stack:
  added: []
  patterns: ["structural stuck-sender test plus loose 0.5x same-process throughput ratio"]
key-files:
  created: []
  modified:
    - tests/test_otel_lifecycle.py
    - src/postoffice/otel/__init__.py
    - docs/user-guide/observability-and-dlq.md
    - CHANGELOG.md
    - .planning/phases/10-python-otlp-metrics-export-safety-gates/10-VALIDATION.md
key-decisions:
  - "MetricsExporter.stop() also drops its queue reference so queue_depth reads 0 after stop"
  - "Docs state the actual cadence: the worker exports immediately at start, then once per interval (the plan text said first export after one interval)"
  - "Docs state http/protobuf is accepted but the body is always JSON, matching config.py"
requirements-completed: [OTEL-01, OTEL-06]
duration: ~25min
completed: 2026-11-18
status: complete
commits: 3
plan_head_before: 8e49123963c9221e499cde576ac14cea2f7d103a
plan_head_after: f0ec8a215d08c42c651f594cc0a372d6ce8ade4c
actuals:
  tokens: 16000
  tasks: 3
  commits: 3
---

# Phase 10 Plan 05: Facade-level outage safety, docs and phase gate Summary

Nine `OutageSafetyTests` through the real `PostOffice` facade prove a down, 503, 500, slow or stuck collector cannot stall or lose routing and acks, the queue stays bounded with drops counted, and export recovers on the same worker; the feature is documented for operators and the phase is signed off.

## Tasks

| Task | Name | Commit |
| ---- | ---- | ------ |
| 1 | Facade-level outage safety tests + `MetricsExporter.queue_depth` | f42f2f6 |
| 2 | OTLP operator docs and CHANGELOG (OTEL-01 / OTEL-06) | 17f61ef |
| 3 | Phase gate and Nyquist sign-off in 10-VALIDATION.md | f0ec8a2 |

## What was built

- `OutageSafetyTests` (9 tests): stuck sender (2000 routes/acks while the worker is inside `post`), best-of-three 0.5x throughput ratio vs a no-exporter baseline for down/503/500/slow(1.0 s), Prometheus scrape and `get_metrics_text()` during an outage, queue cap 4 with drops counted, 500 and 503 handling, recovery without restart (same exporter object and thread ident, 50 routed == last delivered cumulative value, never decreasing), prompt `stop()` with no thread left, `queue_depth` read-only and 0 after stop.
- `MetricsExporter.queue_depth` (RED confirmed first: 4 tests errored on the missing attribute).
- Docs: TOC, `postoffice_otel_dropped_total` row, and the "OpenTelemetry (OTLP) Metrics Export" section (enabling, all twelve variables, mapping, safety guarantees, operational notes, troubleshooting/security). Every `OTEL_*` name in the docs exists in `config.py` and vice versa (checked by script).

## Deviations from Plan

**1. [Doc accuracy] Cadence documented as export-at-start then every interval.** The plan said the first export happens one interval after start; per 10-02 `ExportWorker` exports at t=0. Docs describe the real behavior.

**2. [Doc accuracy] Protocol handling.** `http/protobuf` is accepted without a warning but the body is always JSON; documented as such.

**3. [Doc accuracy] Timeout scope.** `http.client` timeout is per socket operation, documented as "applied to connect, send and read" per request.

No source defects were found in 10-01..10-04; no changes beyond `queue_depth` (and clearing the queue reference in `stop()`).

## Verification

- Quick run (bridge, pipeline, config, lifecycle): 141 tests OK. `tests/test_otel_lifecycle.py` run 3 times: 28 tests, no flakes.
- Full suite: 806 tests OK (baseline 797 + 9). `requirements.txt` still 8 lines; importing `postoffice.app` and `postoffice.otel` loads no `opentelemetry` module.
- No Rust, header or protobuf files changed, so cargo build, Rust tests and the edge profile gate were not re-run.

## Known Stubs

None.

## Threat Flags

None. T-10-20 (docs use https and header-based credentials), T-10-21 (OutageSafetyTests as a gate) and T-10-22 (drops counted and documented) are mitigated.

## Self-Check: PASSED

Commits f42f2f6, 17f61ef, f0ec8a2 present; `tests/test_otel_lifecycle.py` contains `class OutageSafetyTests`; `queue_depth` present in `src/postoffice/otel/__init__.py`.
