---
phase: 12-distributed-tracing-context-propagation
plan: 05
subsystem: native-engine-tracing
tags: [rust, otlp, tracing, route-instrumentation, prometheus, edge-size]
status: complete
requires:
  - phase: 12-02
    provides: TraceRecorder, MessageTrace, open-egress handles, traces exporter lifecycle, EngineState.tracer
provides:
  - route_inner tracing wrapper plus route_core with guarded hooks for every C2 branch
  - published[i].trace ({traceparent, tracestate?, span}) per fan-out target, only when a tracer is installed
  - trace_headers stripping (filters, translate_semantics and publish kwargs never see it)
  - shared postoffice_otel_dropped_total{signal="traces"} counter in Prometheus text and the OTLP metrics payload
  - HELP text "Telemetry export items (batches or spans) dropped before delivery, by signal" in the native engine
affects: [12-06, 12-07, 12-08]
tech-stack:
  added: []
  patterns:
    - "route_inner is a thin Option-check wrapper; route_core carries &mut Option<MessageTrace> and guarded hooks"
    - "golden outcome strings captured from the unmodified engine pin the tracing-off path byte for byte"
    - "traces drop counter is one Arc<AtomicU64> shared by registry, recorder and worker"
key-files:
  created:
    - native/libpostoffice/src/engine/route_trace_tests.rs
  modified:
    - native/libpostoffice/src/engine.rs
    - native/libpostoffice/src/otlp/encode.rs
    - native/libpostoffice/src/otlp/mod.rs
    - tests/test_native_otlp_export.py
key-decisions:
  - "trace_headers is removed from the kwargs the routing logic sees whenever the key is present, with or without a tracer (copy allocated only in that case)"
  - "The traces drop point is added through MetricsSnapshot.dropped_traces, read inside the existing capture under the state lock, so otlp/mod.rs needed only tests"
  - "DLQ-refused path (route_to_dlq Err) uses reason dlq_recursion, the only error type the engine records on that path"
metrics:
  duration: "about 55 minutes"
  completed: 2026-11-30
requirements: [OTEL-03, OTEL-04]
estimate: {tokens: 85000, tasks: 2}
actuals:
  tokens: 14400
  tasks: 2
  commits: 3
plan_head_before: 9af8b31e7848f81cbc5ead96f81a1aebc8881a96
plan_head_after: 11301075aefe216992b611f2ff0dc296f4cc9ade
---

# Phase 12 Plan 05: Native route instrumentation and traces dropped family Summary

The native engine now emits the C2 span set from every `route()` branch, returns a per-target outgoing trace context in `published[i].trace`, and reports traces drops in both exposition formats, while its tracing-off outcome is byte-identical to before.

## What was built

- **`engine.rs` route wrapper.** `route_inner` is now a thin wrapper: it strips `trace_headers` from the kwargs (copy only when the key is present), clones `self.tracer` once, and when a recorder exists builds a `MessageTrace` through `begin_message` from the carrier strings (object only, string fields only, each at most 512 bytes; anything else is a new root). It calls `route_core`, then `finish()`. With no tracer it does one `is_some` check and passes `None`.
- **`route_core` hooks** (the old body, `mt: &mut Option<MessageTrace>` added; every `record_*` call, ordering and return value untouched): `block_at_ingress(action)` in the firewall branch, `begin_route()` after the firewall passes, `mark(...)` in the unroutable and filtered branches, `start_egress(...)` just before `published.push` (adds the sibling `"trace"` key), and `fail_egress(...)` in the schema, unregistered and `fail_publish` branches. Route ids are built without `format!`; protocols come from `BrokerRegistration.protocol` through the existing `messaging_system` (unregistered gives `unknown`).
- **Outcome shape.** `published[i].trace` is `{"traceparent", "tracestate" (only when a valid one came in), "span"}` where `span` is the open-egress handle (a JSON number below 2^53) or `0` for an unsampled egress. Flag `00` parents record nothing but still return a flag `00` traceparent.
- **Traces dropped family.** `MetricsRegistry.otel_dropped_traces` plus `ensure_otel_dropped_traces`; `start_traces_exporter_with` hands that Arc to the recorder (and therefore the worker). `render_prometheus` emits one HELP/TYPE header (new "items (batches or spans)" text) followed by the metrics sample then the traces sample, each only when its counter exists. `MetricsSnapshot` gained `dropped_traces`, and `encode_otlp_json` emits a `signal="traces"` data point in the same family only when the counter exists.
- **Python test file.** `tests/test_native_otlp_export.py` has the new HELP literal and three new tests: traces opted in (both samples, one header, metrics before traces, kept after stop), traces only (only the traces sample), traces opted out (no traces sample).

## Verification

- `cargo test --release --lib engine`: 15 passing before this task, **47 passing after Task 1 (+32)**; 52 after Task 2 (five render and counter tests). Full `cargo test --release --lib`: N0 = 180 before, 212 after Task 1, **221 passed** after Task 2 (three consecutive identical runs, no compiler warnings).
- `PYTHONPATH=src python -m unittest discover tests/`: **932 tests OK**. The native suites named in the plan (`test_native_otlp_export`, `_parity`, `test_native_metrics_parity/_render/_lifecycle`, `test_native_otlp_facade`) pass against the rebuilt default-target library (103 tests).
- `git diff` shows no change to `Cargo.toml` or `Cargo.lock`; the tracked `docs/benchmarks/edge_profile_report.json` was not touched.
- Greps: `begin_message` in engine.rs 1, `fn route_core` 1, `signal=\"traces\"` in engine.rs 4 (render plus tests), `items (batches or spans)` 1 each in engine.rs, the Python test file and `src/postoffice/metrics.py`.

## Edge size (measured, not enforced by this plan)

`scripts/verify_edge_profile.py --output /datanapps/claude-tmp/po-tmp/po12-05-edge-report.json` with `CARGO_TARGET_DIR=/datanapps/cargo-target/po12-05-edge`: every gate passed, OTLP exporter exercised.

| Quantity | After 12-02 | After 12-05 |
|----------|-------------|-------------|
| `libpostoffice.so` stripped | 1,002,968 B | 1,027,672 B |
| `lib_delta_bytes` | +64,448 B | **+89,152 B** |
| worker stripped | 581,096 B | 581,720 B |
| plan rule `lib_delta_bytes <= 118,784` | met | met (29,632 B slack) |
| hard limit 131,072 B | 66,624 B headroom | 41,920 B headroom |

This plan cost +24,704 B, more than the 12,288 B reserve the 12-02 gate assumed for both 12-05 and 12-06. The rule still holds, so nothing was trimmed, but plan 12-06 (C ABI `po_engine_trace_end` and bindings) has about 29.6 KB of slack under the rule. If it grows further, the trim candidates are the `route_core` hook closures (route-id and trace-json construction are small functions that may be inlined many times), `push_u64` shared with `encode.rs`, and the duplicated `kv` closure listed in 12-SIZE.md. The toolchain caveat from 12-02 still applies: this machine builds with rustc 1.100.1, the baseline with 1.89.0, so the pinned-toolchain number must be re-measured by plan 12-08 before the phase gate.

## Deviations from Plan

### Auto-fixed / judgment calls

**1. [Design] New tests live in `native/libpostoffice/src/engine/route_trace_tests.rs`**
- The plan said `engine.rs`'s `mod tests`; a sibling file (`#[cfg(test)] mod route_trace_tests;` at the end of engine.rs) keeps the 750-line corpus and goldens out of the already large file, the same choice 12-02 made for `trace/tests.rs`. Test paths still match the `engine` filter.

**2. [Design] `trace_headers` is stripped whenever the key is present, also with no tracer**
- The plan text says filters see a copy without the key "when the key is present". Doing it regardless of tracer keeps the C1 rule (the key never reaches filters, `translate_semantics` or publish kwargs) true in both modes. Goldens carry no `trace_headers`, so the tracing-off byte identity is unaffected; the copy is allocated only when the key exists.

**3. [Design] `otlp/mod.rs` needed no production change**
- The plan expected the worker tick to read the traces counter. `MetricsSnapshot::capture` already runs under the state lock the tick holds, so the counter is read there (`dropped_traces`) and no new lock appears. `mod.rs` only gained tests (shared-Arc identity, ring-eviction accounting, metrics-only start never creates the counter).

**4. [Judgment] DLQ-refused path reason**
- `route_to_dlq` returns `Err` only after recording `dlq_recursion`, so the route span carries `postoffice.reason = dlq_recursion` (ERROR). Plan 12-07 decides whether that scenario belongs to the cross-engine parity set. The dlq-handled path uses `unroutable`; a dlq write that falls through uses `unroutable_dropped` or `unroutable_nacked`.

**5. [Judgment] No separate RED commit for Task 2**
- Task 2's RED state is a compile failure (the new API does not exist yet); committing it would have broken the build, which CLAUDE.md forbids. The RED failure was observed (9 errors), and tests and implementation went into one commit. Task 1 has a proper RED commit (tests compile, 15 fail, goldens pass).

None of the above changed a locked decision.

## Behavior to note for later plans

- `published[i].trace` appears whenever a tracer is installed, even for unsampled messages (`span` 0, flag `00`). Plan 12-06 must tolerate and surface it in the Python binding, and `po_engine_trace_end` completes only handles >= 1.
- Egress spans for published targets stay in the open-egress table until completed; spans for failed targets (schema, unregistered, `fail_publish`) end at once and reach the ring at `finish()`.
- A traces-enabled native engine now includes the `trace` key in every `po_engine_route` outcome; Python native callers that compare outcome JSON exactly must run with `OTEL_TRACES_EXPORTER=none` or ignore the key.

## Known Stubs

None.

## Threat Flags

None beyond the plan's threat model. T-12-21 (no payload or foreign header values in spans or outcomes: tested with marker bytes raw and hex and a foreign `authorization` value), T-12-22 (twelve hostile `trace_headers` shapes including a 1 MiB string and a 256 KiB tracestate: new root or dropped tracestate, no panic), T-12-23 (golden outcomes for 12 branches captured before the change, one `Option` check on the off path), T-12-24 (spans accumulate in the `MessageTrace` and are pushed once at `finish`; the recorder lock is never held across another lock) and T-12-25 (the traces sample only appears after the traces exporter starts; Phase 9 and 11 parity suites pass) are all implemented and tested.

## Commits

- 5fa2fb0 test(12-05): add failing route instrumentation tests and golden tracing-off outcomes (RED)
- 736e825 feat(12-05): instrument route_inner for every C2 branch and return per-target trace context
- 1130107 feat(12-05): traces dropped family in Prometheus text and OTLP metrics payload

## Self-Check: PASSED

- Files exist: `native/libpostoffice/src/engine/route_trace_tests.rs`, this SUMMARY.
- Commits 5fa2fb0, 736e825, 1130107 are ancestors of HEAD.
- `Cargo.toml`, `Cargo.lock`, STATE.md, ROADMAP.md and `docs/benchmarks/edge_profile_report.json` are unmodified.
