---
phase: 09-native-metrics-parity
plan: 02
subsystem: native-metrics
tags: [lifecycle, native-engine, metrics-server, facade]
requires: [09-01]
provides:
  - PostOffice._start_native_metrics / _stop_native_metrics
  - start() binds native metrics server before is_running / broker connect
  - set_metrics_port moves the running native server with restore-on-failure
affects: [09-04]
tech-stack:
  added: []
  patterns: [bind-before-state-flip, restore-previous-on-failed-move]
key-files:
  created: [tests/test_native_metrics_lifecycle.py]
  modified: [src/postoffice/app.py]
key-decisions:
  - "D-03: constructor side-effect free; native server starts in start() (overrides ROADMAP SC3 'Constructing' wording)"
  - "Bind failure raises RuntimeError naming addr:port (chained) before is_running=True and broker connects"
  - "Failed move restores metrics_port/metrics_addr and re-binds the previously bound port; logs if even restore fails"
requirements-completed: [NMET-03]
status: complete
actuals:
  tokens: 9000
  tasks: 2
  commits: 4
plan_head_before: a66828e37a806ee944531e49fce12e06f34eb3e1
plan_head_after: 7ac813d932e2488828453571545cc469ba67e0c3
commits: 4
---

# Phase 9 Plan 02: Native Metrics Lifecycle Summary

`PostOffice(use_native_engine=True)` now serves `/metrics`, `/healthz`, `/readyz` from `start()`, tears down on `stop()`/`reset()`, raises a clear error on bind failure, and `set_metrics_port` moves the live server (restoring the old one if the new bind fails). No Rust change.

## Tasks

| Task | Name | Commits |
| ---- | ---- | ------- |
| 1 | start/stop/reset lifecycle + bind failure | 79e866b (RED), 58a1a5e (GREEN) |
| 2 | set_metrics_port move + restore | d47b729 (RED), 7ac813d (GREEN) |

## Verification

- `tests/test_native_metrics_lifecycle.py`: 18 tests (10 start/stop, 8 move).
- Full Python suite: 641 tests OK (baseline 623 + 18).
- Existing callers (`test_postoffice`, `test_security_hardening`, `test_p0_hardening`, `test_phase5_consolidation`) pass; Python-engine path covered by regression tests.

## Deviations from Plan

None. `_started` flag is set after the metrics server startup succeeds (both engines) and cleared in `stop()`. `stop()` still does not reset `is_running`.

## Known Stubs

None.

## Threat Flags

None. T-09-04 (loopback default preserved, tested), T-09-05 (raise + restore, tested), T-09-06 (connection refused after stop/reset, idempotent stop, tested) mitigated.

## Self-Check: PASSED
