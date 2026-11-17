---
phase: 09-native-metrics-parity
plan: 03
subsystem: metrics-parity
tags: [prometheus, shadow-mode, parity, exposition-shape]
requires: [09-01]
provides:
  - metrics_parity.metric_shape / diff_metric_shapes / FamilyShape / ShapeDiff
  - ShadowHarness.metrics_diffs and end-of-run metrics divergence in run_soak
affects: [09-04]
tech-stack:
  added: []
  patterns: [parser-based exposition shape diff, end-of-run shadow assertion]
key-files:
  created: [src/postoffice/metrics_parity.py, tests/test_native_metrics_parity.py]
  modified: [src/postoffice/shadow.py]
key-decisions:
  - "Family keys are prometheus_client parser names (counters without _total); sample names compared separately"
  - "Label/sample names compared only when both sides populated; one-sided population reported only via require_populated"
  - "run_soak diffs metrics once at end (index -1, field metrics:<family>:<kind>), never passes require_populated"
requirements-completed: [NMET-04]
status: complete
actuals:
  tokens: 12000
  tasks: 2
  commits: 4
plan_head_before: a66828e37a806ee944531e49fce12e06f34eb3e1
plan_head_after: 844a4787ba9e8491e2e6f4ed19e1c5a7b6d9e683
commits: 4
---

# Phase 9 Plan 03: Metrics Parity Check Summary

Reusable Python-vs-native exposition shape comparison (names, types, sample names, label-name sets) with a standalone traffic scenario test and a `ShadowHarness.run_soak` end-of-run assertion that flips `ShadowReport.is_clean` on divergence.

## Tasks

| Task | Name | Commits |
| ---- | ---- | ------- |
| 1 | metric_shape / diff_metric_shapes helper | b818fb3 (RED), ca83c85 (GREEN) |
| 2 | Traffic parity scenario + ShadowHarness.metrics_diffs | abf65eb (RED), 844a478 (GREEN) |

`commits: 4` counts task commits; the SUMMARY commit follows.

## Verification

- `tests/test_native_metrics_parity.py`: 24 tests (16 helper, 8 traffic/shadow) OK.
- Shadow, route-filtering, live-soak, conformance and native render suites: 50 tests OK.
- Full Python suite: 647 tests OK (baseline 623 + 24).
- Scenario traffic (success, oversize ingress drop, unroutable to DLQ, egress failure, inflight limit set) populates all seven traffic families identically on both engines; both expose the same nine families; `postoffice_sender_events` labels are exactly `source_broker`, `category`.
- Negative cases fail as required: dropped label, renamed family, type change, missing `_sum`, unparseable text, and a patched divergent native text makes `run_soak` report `is_clean False`.
- `requirements.txt`, `tests/test_conformance.py`, `conformance/` unchanged. `app.py` untouched.

## Deviations from Plan

None. Test-only notes: native label order is alphabetical (`category` first), so the label-drop mutation helper strips `category="...",`; the shadow negative test mutates lazily via `side_effect` so the mutation applies after traffic.

## Known Stubs

None.

## Threat Flags

None. T-09-07 (silent pass) mitigated by negative tests; T-09-08 mitigated by `unparseable` diffs instead of exceptions.

## Self-Check: PASSED
