---
phase: 11-native-otlp-metrics-export
plan: 07
subsystem: testing
tags: [otlp, parity, outage-safety, native-engine, python, unittest]
requires:
  - phase: 11-native-otlp-metrics-export
    provides: "native exporter, encoder, transport/pipeline, C ABI and config matrix (plans 11-01, 11-03, 11-04, 11-05, 11-06)"
provides:
  - "diff_otlp_shapes / otlp_metric_shape / OtlpFamilyShape in postoffice.metrics_parity"
  - "Cross-engine OTLP payload parity test on identical shadow traffic with mutation guards"
  - "OTEL_* configuration-behavior matrix with OtelConfig.from_env as oracle"
  - "Native collector-outage safety gate (OutageSafetyTests)"
affects: [11-08]
tech-stack:
  added: []
  patterns:
    - "OTLP shape differ mirrors the Prometheus differ: shape dataclass, ShapeDiff reuse, sorted output, ValueError internally and unparseable externally"
    - "Config matrix as data with a {url} placeholder; Python OtelConfig.from_env is the oracle"
key-files:
  created:
    - tests/test_native_otlp_parity.py
    - tests/test_native_otlp_outage.py
  modified:
    - src/postoffice/metrics_parity.py
key-decisions:
  - "Metrics with zero data points are absent from an OTLP shape (both bridges omit them), so require_populated reduces to presence"
  - "A metric that appears twice with conflicting kind/monotonicity/temporality/bounds, or a histogram whose points disagree on bounds, is malformed (unparseable), not silently merged"
  - "Config matrix expects telemetry.sdk.language to be the only resource attribute that differs (rust on native); no by-design difference beyond https was needed"
requirements-completed: [OTEL-02]
duration: ~40min
completed: 2026-11-20
status: complete
actuals:
  tokens: 11000
  tasks: 3
  commits: 3
plan_head_before: c5a97f653ed2208553f5bd2964ce7d4ce747fc6e
plan_head_after: eb01087f08131bdc6284326bb7c9b824d3872c76
---

# Phase 11 Plan 07: Native OTLP Parity and Outage Safety Summary

**An OTLP payload shape differ, a Python-vs-native parity and configuration matrix, and a seven-condition native collector-outage gate prove OTEL-02 SC1 and SC3 with no divergence found in the native exporter.**

## Accomplishments
- Task 1: `postoffice.metrics_parity` gains `OtlpFamilyShape`, `otlp_metric_shape` and `diff_otlp_shapes` (reusing `ShapeDiff`). Compares metric name, kind, `isMonotonic`, `aggregationTemporality`, attribute-key sets across data points and histogram `explicitBounds`; ignores values, timestamps, scope and resource attributes. Emits `missing_in_native`, `missing_in_python`, `kind_mismatch`, `label_names_mismatch`, `bounds_mismatch`, `unobserved`, `unparseable`. Module docstring has an OTLP section. No existing function changed. 17 synthetic unit tests including a mutation case per diff kind, order independence and malformed payloads.
- Task 2: `ParityTests` run the shadow scenario (all seven traffic families populated), point a Python `MetricsExporter` and the native exporter at separate fake collectors and diff the latest payloads: empty diff, both carry `postoffice_otel_dropped_total{signal=metrics}`, three mutation guards (dropped `category`, renamed duration histogram, changed bound) are caught, and the native duration histogram has 14 bounds, 15 string bucket counts summing to `count`, with a count equal to Python's (4). `ConfigParityTests` run 9 enabled cases (generic/metrics endpoint, custom path and query, case-insensitive header override, percent-decoding, reserved Host not delivered, http/protobuf still JSON, invalid timeout, resource attributes with service.name override), 6 disabled cases (SDK disabled, bad and zero interval, grpc, userinfo URL, ftp scheme) and the native-only https case (no request, no thread, engine still routes). Python `OtelConfig.from_env` is the oracle for enablement, path, headers and resource attributes.
- Task 3: `OutageSafetyTests` (8 tests) against the loopback fake collector: throughput ratio under down/500/503/slow, stuck collector (10 s delay), counted drop-oldest eviction under a long outage (1 ms interval), 4xx drop counting without stalling, 503 backoff gap, recovery with in-order replay, prompt stop with thread exit, and Prometheus scrape during an outage. Every route outcome is checked for `acked`.

## Measured results
Native route throughput relative to the no-exporter baseline (best of 3 x 3000 routes, 20 ms export interval), two representative runs:

| Condition | Run A | Run B |
|-----------|-------|-------|
| collector down | 0.98x | 0.99x |
| HTTP 500 | 0.97x | 0.94x |
| HTTP 503 | 1.00x | 1.00x |
| slow (3 s delay) | 1.00x | 1.00x |

Baseline was about 107k routes/s. All routes acked in every condition (gate is 0.5x).

## Verification
- `cargo build --release --manifest-path native/libpostoffice/Cargo.toml` (default target dir in the worktree; no Rust changes in this plan).
- `PYTHONPATH=src python -m unittest tests/test_native_otlp_parity.py tests/test_native_otlp_outage.py tests/test_native_otlp_export.py tests/test_native_otlp_facade.py tests/test_native_metrics_parity.py tests/test_otel_lifecycle.py`: 111 tests OK, stable across two consecutive runs (about 25 s each).
- `tests/test_otel_bridge.py` still passes (73 tests OK together with the parity files).
- Full `unittest discover tests/`: 890 tests, 2 failures, both `test_edge_packaging` edge size gate (`test_edge_profile_verification_via_cli_subprocess`, `test_edge_profile_verification_via_module_call`). These are the known pre-existing lib size gate failure (+160 KiB vs 128 KiB) which the dispatch said to leave alone.
- Acceptance greps: parity file 26 tests (`diff_otlp_shapes` 23 occurrences, `OtelConfig.from_env` 1), outage file 8 `def test_` and 4 `acked`.

## Task Commits
1. Task 1 (OTLP shape differ + differ tests): `a009df2`
2. Task 2 (ParityTests + ConfigParityTests): `174b70b`
3. Task 3 (OutageSafetyTests): `eb01087`

## Deviations from Plan
None. RED/GREEN note: Task 1 followed RED (ImportError) then GREEN. For Tasks 2 and 3 the tests were written first and passed on the first run against the existing native code, so no native fix and no by-design difference record was needed; the tests were checked for non-vacuity (payload shapes printed, 8 families including the dropped counter, histogram count 4 on both engines).

Judgement calls within the plan:
- The 503 backoff test polls `len(collector.requests)` at 10 ms and asserts a gap of at least 0.4 s measured from first observation; stop-prompt test releases the sleeping handler via `collector.stop()` after `stop_metrics_server` returns.
- The fake collector keeps headers in a dict (last duplicate wins), so a native bug that sent a duplicated header would only be detected if the last copy were wrong. Not changed (helper is from Phase 10, outside files_modified).

## Known Stubs
None.

## Threat Flags
None. Threat register items T-11-24 (outage throughput and acks), T-11-25 (shape divergence, mutation-tested), T-11-26 (https and userinfo produce no request or thread; no test logs header or attribute values) and T-11-27 (cleanups release handlers before stopping the collector, thread counts compared as deltas) are covered by the tests above.

## Self-Check: PASSED
- Files exist: `src/postoffice/metrics_parity.py`, `tests/test_native_otlp_parity.py`, `tests/test_native_otlp_outage.py`.
- Commits `a009df2`, `174b70b`, `eb01087` are ancestors of HEAD.
