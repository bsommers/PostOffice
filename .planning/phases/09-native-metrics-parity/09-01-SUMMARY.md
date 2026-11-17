---
phase: 09-native-metrics-parity
plan: 01
subsystem: native-metrics
tags: [prometheus, rust, native-engine, histogram, gauge]
requires: []
provides:
  - native postoffice_sender_events_total render
  - native postoffice_routing_duration_seconds histogram (D-01 buckets)
  - native postoffice_inflight_messages gauge (route-scoped)
  - PostOffice.native_metrics_port and native server start/stop
affects: [09-02, 09-03, 09-04, phase-10, phase-11]
tech-stack:
  added: []
  patterns: [Instant-timed route() wrapper over route_inner, constant le label strings]
key-files:
  created: [tests/test_native_metrics_render.py]
  modified: [native/libpostoffice/src/engine.rs, src/postoffice/app.py]
key-decisions:
  - "Duration measured by monotonic Instant in route() wrapper, never from now_sec"
  - "Inflight is route-scoped: +1 at route() entry, -1 at every exit; series emitted at 0.0 after drain"
  - "le labels rendered from constant strings, _sum uses debug float formatting to keep decimal point"
requirements-completed: [NMET-01, NMET-02]
status: complete
actuals:
  tokens: 14000
  tasks: 3
  commits: 5
plan_head_before: e576dbc6bfde40bd52ba7cedd0ab721797e8569c
plan_head_after: 0f8482212442a8bfa28022a0271ec55609993073
commits: 5
---

# Phase 9 Plan 01: Native Metrics Render Summary

Native engine now renders sender_events, the routing-duration histogram (14 Prometheus default buckets + +Inf, `_count`, `_sum`, per `source_broker`) and a route-scoped inflight gauge; `PostOffice(use_native_engine=True).start()` serves the native scrape on `native_metrics_port`.

## Tasks

| Task | Name | Commits |
| ---- | ---- | ------- |
| 1 | Tracer: sender_events over HTTP from PostOffice.start() | 9eb5126 (RED), 4a030e9 (GREEN) |
| 2 | Duration histogram, inflight gauge, Instant-timed route wrapper | 2d17d17 (RED), 621ffea (GREEN) |
| 3 | Python scrape tests for histogram and gauge | 0f84822 |

`commits: 5` counts the task commits; the SUMMARY commit follows.

## Verification

- `cargo test --release --lib`: 16 passed (13 new engine tests).
- Python full suite: 623 tests OK (baseline 616 + 7 new in `tests/test_native_metrics_render.py`).
- `src/postoffice/metrics.py`, `native/libpostoffice/src/lib.rs`, `Cargo.toml`, `Cargo.lock` unchanged.
- Hostile broker name (quote + newline) round-trips through `prometheus_client` parser; cardinality cap collapses third source to `other` in both new families.

## Deviations from Plan

None in code. Environment note: the phase planning files (`.planning/phases/09-*`) are untracked in the main checkout and absent from this worktree, so they were read from the main checkout path; this SUMMARY is created in the worktree.

## Known Stubs

None.

## Threat Flags

None. T-09-01 (cardinality) and T-09-02 (escaping) mitigated and tested; T-09-03 throughput gate is owned by plan 09-04.

## Self-Check: PASSED
