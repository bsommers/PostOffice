---
phase: 11-native-otlp-metrics-export
plan: 04
subsystem: native-engine
tags: [rust, otlp, metrics, encoder, histogram, std-only]
requires:
  - phase: 11-native-otlp-metrics-export
    provides: plan 11-01 tracer encoder, MetricsSnapshot/encode_otlp_json signatures, created_unix_ns
provides:
  - Complete native OTLP JSON encoder: nine Phase 9 families plus postoffice_otel_dropped_total
  - DurationHistogram read-only accessors bucket_counts, sum, count
affects: [11-05, 11-06, 11-07, 11-08]
tech-stack:
  added: []
  patterns:
    - capture clones plain maps only; all formatting in encode, off-lock
    - every string through json::write_escaped_str; int64 as quoted decimal; non-finite skipped
key-files:
  created: []
  modified:
    - native/libpostoffice/src/otlp/encode.rs
    - native/libpostoffice/src/engine.rs
key-decisions:
  - "Metric order follows render_prometheus (routed, errors, duration, dlq, dlq_refused, ingress, sender_events, inflight, control_events) with dropped last"
  - "Histogram overflow bucket = count.saturating_sub(sum of 14 finite buckets); a point with a non-finite sum is skipped"
requirements-completed: [OTEL-02]
duration: ~25min
completed: 2026-11-20
status: complete
actuals:
  tokens: 30000
  tasks: 2
  commits: 4
plan_head_before: 1905647876603f150f58c1105f71124ca9a7e3ee
plan_head_after: 3201d34a945061dbe7842a7a3e289bb555654e62
---

# Phase 11 Plan 04: Native OTLP Encoder Completion Summary

**The native encoder now emits all nine Phase 9 families plus the dropped counter with the Python bridge's names, kinds, sorted attribute keys, cumulative temporality and a 14-bound / 15-string-bucket histogram, as always-valid compact JSON.**

## Accomplishments
- Task 1: `MetricsSnapshot` clones all nine maps (plain clones, no formatting); `encode_otlp_json` emits Sums (monotonic, temporality 2, asDouble float), the inflight Gauge (no start time, negative clamped to 0.0), and `postoffice_otel_dropped_total{signal=metrics}` whenever `dropped` is `Some` (so the first payload is never empty). Helpers `push_string_value`, `push_attributes`, `push_f64`, `push_u64_string`. Start time clamps to `min(start, now)`.
- Task 2: `histogram_metric` per source_broker: count and bucketCounts as decimal strings, 15 buckets (overflow = count minus finite buckets), `explicitBounds` from `DURATION_BUCKET_BOUNDS`, finite sum. `DurationHistogram` gained `bucket_counts`, `sum`, `count` (15 added lines, 0 deleted; Prometheus render untouched).
- Tests (15 in `otlp::encode`): golden ten-row family table, kinds and attribute keys, sorted attrs, float counters / string int64, clock skew, dropped Some/None, empty registry, hostile-label round trip, byte-identical repeat encode, histogram layout, 200-iteration deterministic LCG hostile-label test.

## Verification
- `cargo test --release --lib` (target `/datanapps/cargo-target/po11-04`): 44 passed, 0 failed (15 in `otlp::encode`).
- `cargo build --release` OK; `tests/test_native_otlp_export.py`, `test_native_metrics_render.py`, `test_native_metrics_parity.py`: 41 tests OK.
- Full `unittest discover tests/`: 841 tests OK.
- `Cargo.toml` / `Cargo.lock` unchanged.

## Task Commits
1. RED encoder tests: `dfde42b` (test)
2. Task 1 GREEN: `d4a2765` (feat)
3. Task 2 RED tests: `f4fbcaf` (test)
4. Task 2 GREEN: `3201d34` (feat)

## Deviations from Plan
**1. [Rule 3 - Blocking] Worktree fast-forwarded to main** (`git merge --ff-only main`) per the dispatch instruction so plans 11-01/11-02 were present. The main checkout's `.venv` was used for Python.

Otherwise none; plan executed as written.

## Known Stubs
None.

## Threat Flags
None. T-11-11 mitigated (all label text via `write_escaped_str`, randomized hostile-label test), T-11-12 mitigated (capture clones only; encoder takes the snapshot by reference with no lock access).

## Self-Check: PASSED
- encode.rs, engine.rs modified; commits dfde42b, d4a2765, f4fbcaf, 3201d34 are ancestors of HEAD; `commits: 4` measured from `1905647..HEAD`.
