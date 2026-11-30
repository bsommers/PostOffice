---
phase: 12-distributed-tracing-context-propagation
plan: 02
subsystem: native-otlp-tracing
tags: [rust, otlp, tracing, w3c-trace-context, sampler, edge-size]
status: complete
requires:
  - phase: 11-native-otlp-metrics-export
    provides: shared worker loop, BoundedQueue, http_post, backoff, StopFlag, config parsers
provides:
  - native std-only tracing core (otlp/trace.rs): W3C helpers, sampler, IdGen, SpanData, TraceRecorder, MessageTrace, open-egress handle table, encode_trace_batch
  - traces configuration (OtlpConfig::parse_traces, C5 matrix) on the shared parsers
  - one parameterized worker (po-otlp-traces) draining the recorder with no engine-state lock
  - EngineState.tracer and Engine traces lifecycle (start_traces_exporter_with, traces_running)
  - tests/data/w3c_trace_vectors.json shared vector table (Python parser in plan 12-03 consumes it)
  - 12-SIZE.md edge size measurement
affects: [12-03, 12-05, 12-06, 12-07, 12-08]
tech-stack:
  added: []
  patterns:
    - "signal-parameterized Worker (Source::{Metrics,Traces}) instead of a second send loop"
    - "recorder owns its own poison-tolerant mutex; MessageTrace accumulates locally and pushes once at finish"
key-files:
  created:
    - tests/data/w3c_trace_vectors.json
    - native/libpostoffice/src/otlp/trace.rs
    - native/libpostoffice/src/otlp/trace/tests.rs
    - .planning/phases/12-distributed-tracing-context-propagation/12-SIZE.md
  modified:
    - native/libpostoffice/src/otlp/mod.rs
    - native/libpostoffice/src/otlp/config.rs
    - native/libpostoffice/src/otlp/transport.rs
    - native/libpostoffice/src/engine.rs
key-decisions:
  - "Fail closed on an unknown OTEL_TRACES_SAMPLER (warn once, tracing off) per C5"
  - "Traces tick drains the whole ring in chunks of at most 512 spans, not one 512-span payload per tick"
  - "IdGen is a lock-free splitmix64 over one atomic, seeded from JitterRng, so MessageTrace needs no lock for IDs"
  - "Open-egress table is a handle-ordered VecDeque with binary search; handles never wrap (0 past 2^53)"
metrics:
  duration: "about 40 minutes"
  completed: 2026-11-30
estimate: {tokens: 100000, tasks: 3}
actuals:
  tokens: 32000
  tasks: 3
  commits: 4
plan_head_before: 4992e3a03c1599713ecbbf05c2c1a9a1d1bdfd40
plan_head_after: 7a9b9cc545f6b84ceca8bd902ef7d85419cd17c7
---

# Phase 12 Plan 02: Native tracing core, exporter and edge size gate Summary

The native engine can now record spans in a bounded recorder and ship them as OTLP JSON to `/v1/traces` through the Phase 11 sender, backoff and stop flag, and the edge size rule was measured and met before any engine wiring.

## What was built

- **`otlp/trace.rs`** (std only): `parse_traceparent`, `format_traceparent`, `valid_tracestate`, `sampler_threshold` / `sampled_by_ratio`, `messaging_system`, `IdGen`, the closed `AttrKey` set, `SpanData`, `TraceRecorder` (ring 2048, open-egress table 4096, both drop-oldest with one shared counted `Arc<AtomicU64>`), `MessageTrace` (`block_at_ingress`, `begin_route`, `mark`, `start_egress`, `fail_egress`, `finish`, plus finish on drop), `TraceRecorder::end_egress` / `drain`, `TraceSettings`, and `encode_trace_batch` in the C8 shape. Names follow C7.
- **`otlp/config.rs`**: `OtlpConfig::parse_traces` and `traces_from_env` over the same injectable lookup. The tail of the metrics parser (protocol, timeout, headers, resource attributes) became `parse_signal_tail`, shared by both signals; `parse_endpoint` takes the signal name and the metrics warning text is byte-identical. New `parse_sampler`, `OTEL_BSP_SCHEDULE_DELAY` (carried in `interval_ms`), `OTEL_TRACES_EXPORTER=none` and `OTEL_SDK_DISABLED` opt-outs.
- **`otlp/mod.rs`**: `Worker` now takes a `Source` (metrics snapshot from the engine state, or span drain from a recorder) and a signal name; thread `po-otlp-traces`; `send_due`, backoff, jitter and the stop flag are unchanged and shared (`grep -c "fn send_due"` is 1).
- **`engine.rs`**: `EngineState.tracer: Option<Arc<TraceRecorder>>`, `Engine.traces` handle, `start_otlp_exporters_with_lookup` (hermetic env-matrix seam), `start_traces_exporter_with`, `traces_running`, and `stop_otlp_exporter` stopping both and clearing the recorder. `route_inner`, the C ABI and the Prometheus renderers are untouched.
- **`tests/data/w3c_trace_vectors.json`**: 20 traceparent, 15 tracestate and 9 sampler rows, consumed by the Rust tests via `include_str!` and ready for plan 12-03.
- **`12-SIZE.md`**: measured `lib_delta_bytes` +64,448 B against the 118,784 B rule; every gate passed; no trims needed.

## Verification

- `cargo test --release --lib` (CARGO_TARGET_DIR under /datanapps): N0 = 118 before, **180 passed** after (+62; 31 in `otlp::trace`, config traces matrix, worker and engine tests). Four consecutive runs identical.
- No compiler warnings in the lib or test build.
- `PYTHONPATH=src python -m unittest discover tests/`: 894 tests OK. One earlier full run showed a single failure in the pure-Python `test_otel_lifecycle.OutageSafetyTests.test_throughput_ratio_under_collector_conditions` (a timing ratio under suite load); it passed in 3 isolated runs and in the next full run. Not caused by this plan (no Python changed).
- Native Python suites (`test_native_otlp_export`, `test_native_metrics_lifecycle`, `test_native_otlp_facade`) pass against the rebuilt default-target library.
- `git diff` shows no change to `Cargo.toml`, `Cargo.lock`, `docs/benchmarks/edge_size_baseline.json`, `docs/benchmarks/edge_profile_report.json` or `scripts/verify_edge_profile.py`.

## Deviations from Plan

### Auto-fixed / judgment calls

**1. [Rule 2 - Missing critical functionality] Traces tick drains the whole ring in chunks**
- **Issue:** the plan says a tick drains at most 512 spans and encodes one payload. With the 5 s default delay that caps throughput near 100 spans/s and guarantees counted loss under ordinary load.
- **Fix:** a tick loops (bounded to `RING_CAP / 512 + 1` iterations) and offers one payload per chunk of at most 512 spans; the encoder still enforces the 512 cap. Covered by `more_than_one_batch_is_drained_in_chunks_of_at_most_512`.
- **Files:** `otlp/mod.rs`. **Commit:** 81e9ce6

**2. [Design] IdGen is splitmix64 over one atomic, not a xorshift behind a lock**
- **Reason:** `MessageTrace` generates IDs outside the recorder lock; a lock-free generator keeps the "one lock acquisition at finish" rule. It is still seeded from `JitterRng` plus a per-instance counter. `JitterRng::next_u64` was added (and `next_f64` now uses it with identical output).
- **Commit:** eb3daff

**3. [Design] Test module lives in `otlp/trace/tests.rs`**
- The plan said inline `mod tests`; a sibling file (`#[cfg(test)] mod tests;`) keeps `trace.rs` readable. The vector file path in `include_str!` is `../../../../../tests/data/w3c_trace_vectors.json`.

**4. [Design] Tracestate and C7 details**
- `trace_state` is set on every span of a message that received a valid tracestate (ingress, route, egress), matching "traceState appears when a valid tracestate was received".
- `start_egress` returns `(handle, traceparent, Option<String>)`; `begin_message` is a method on `Arc<TraceRecorder>`; `TraceRecorder::new(ratio, dropped)` and `with_caps` build the recorder.
- A tracestate key with `@` requires a non-empty system part (W3C); the contract only states the 14-character cap. Not covered by the shared vectors; plan 12-03 should match it.
- The recorder's dropped counter is its own `Arc<AtomicU64>` for now; plan 12-05 wires it into the `signal="traces"` Prometheus family.

**5. [Design] `start_otlp_exporter` return value**
- Returns true when either exporter runs (metrics-only before). `otlp_running()` keeps its metrics-only meaning; `traces_running()` is new. `lib.rs` ignores the value.

None of the above changed a locked decision.

## Behavior to note for later plans

- With planning D-08, `OTEL_EXPORTER_OTLP_ENDPOINT` alone now also starts the traces exporter thread in the native engine. Until plan 12-05 instruments `route_inner` no spans exist, so no `/v1/traces` request is sent and all Phase 10/11 native suites still pass. Metrics-focused fixtures should still add `OTEL_TRACES_EXPORTER=none` (C10).
- Spans still in the ring or open table at `stop_otlp_exporter` are discarded (stop stays bounded; no final flush).

## Risks

- **Toolchain-dependent edge size (needs a decision before the phase gate).** The rule `lib_delta_bytes <= 118784` passes here (+64,448 B) but this machine builds with rustc 1.100.1 while the tracked baseline and report were recorded with rustc 1.89.0. On the same toolchain this plan costs +23,160 B (base +41,288 B, after +64,448 B). The tracked report at the base commit shows +98,304 B under 1.89.0, so under that compiler the plan would land around +121 KB (an estimate, not a measurement): inside the 131,072 B hard limit, outside the plan's 118,784 B rule. Nothing was relaxed or re-baselined. Plan 12-08 (or whoever regenerates the report) should measure on the pinned toolchain. Details and trim targets are in `12-SIZE.md`.

## Known Stubs

None. (`encode_trace_batch` and all recorder paths are fully implemented; nothing is wired to hardcoded empty data.)

## Threat Flags

None beyond the plan's threat model. All T-12-06 to T-12-11 mitigations are implemented and tested: length pre-checks and hostile-input tests (T-12-06), closed `AttrKey` set and lengths-only API (T-12-07), ring/open-table/queue bounds with counted drops (T-12-08), separate poison-tolerant recorder mutex and a traces worker that never locks engine state (T-12-09, tested by holding the state lock during export), value-free warnings (T-12-10, table test with secret-looking values), size measured before wiring (T-12-11).

## Commits

- d25e7f4 test(12-02): add failing native tracing core tests and shared W3C vectors (RED)
- eb3daff feat(12-02): native W3C helpers, sampler, IdGen and bounded span recorder (GREEN, 31 tests)
- 81e9ce6 feat(12-02): native OTLP trace encoder, traces config, shared worker and engine lifecycle
- 7a9b9cc docs(12-02): record edge size measurement for native tracing

## Self-Check: PASSED

- Files exist: `tests/data/w3c_trace_vectors.json`, `native/libpostoffice/src/otlp/trace.rs`, `native/libpostoffice/src/otlp/trace/tests.rs`, `12-SIZE.md`.
- Commits d25e7f4, eb3daff, 81e9ce6, 7a9b9cc are ancestors of HEAD.
- Acceptance greps: `pub fn parse_traceparent` 1, `"valid"` rows 35 (>= 30), `po-otlp-traces` in mod.rs >= 1, `OTEL_TRACES_SAMPLER` in config.rs >= 1, `fn send_due` 1, `lib_delta_bytes` in 12-SIZE.md >= 1.
