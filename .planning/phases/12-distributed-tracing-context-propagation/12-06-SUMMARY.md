---
phase: 12-distributed-tracing-context-propagation
plan: 06
subsystem: native-abi-tracing
tags: [rust, c-abi, ctypes, otlp, tracing, edge-size]
status: complete
requires:
  - phase: 12-05
    provides: published[i].trace with open-egress handles, EngineState.tracer, traces dropped family
provides:
  - po_engine_trace_end(engine, span_handle, status) additive C ABI function (PO_ABI_VERSION unchanged)
  - NativeEngine.end_egress and PostOffice.end_native_egress
  - tests/test_native_trace.py (21 tests: FFI end to end, off by default, outage, ctypes binding, facade)
  - native_thread_count / native_trace_threads helpers in tests/native_otlp_helpers.py
  - 12-SIZE.md "After plan 12-06" measurement
affects: [12-07, 12-08]
tech-stack:
  added: []
  patterns:
    - "ABI function clones the recorder Arc out of the engine state under a poison-tolerant lock, then calls the recorder under its own lock"
    - "trace tests opt in with a traces endpoint plus OTEL_BSP_SCHEDULE_DELAY=50; off tests use env_with() with no OTEL"
key-files:
  created:
    - tests/test_native_trace.py
  modified:
    - native/libpostoffice/src/lib.rs
    - include/postoffice.h
    - src/postoffice/native.py
    - src/postoffice/app.py
    - tests/native_otlp_helpers.py
    - tests/test_phase1_idl_contracts.py
    - .planning/phases/12-distributed-tracing-context-propagation/12-SIZE.md
key-decisions:
  - "Statuses other than 1 complete the span as ERROR with reason publish_failure (C1); NativeEngine.end_egress maps ok to 1 or 2 and rejects bool, negative, oversize and non-int handles with ValueError"
  - "The lib.rs panic path is covered by the catch_unwind structure; locks are poison-tolerant, so a poisoned engine or recorder lock is tested to return Ok rather than ErrInternal"
metrics:
  duration: "about 45 minutes"
  completed: 2026-12-01
requirements: [OTEL-03, OTEL-04]
estimate: {tokens: 70000, tasks: 3}
actuals:
  tokens: 9500
  tasks: 3
  commits: 3
plan_head_before: d5d1a85eb8844183355aa460648e0c1f299e7cb2
plan_head_after: 497f37ce355373ec8e6dc0e08e300548aee83f8c
---

# Phase 12 Plan 06: po_engine_trace_end, Python bindings, FFI trace tests and edge re-gate Summary

Hosts can now complete native egress spans through an additive, panic-safe C function, and the FFI path exports a connected, payload-free ingress, route and egress trace; the edge size gate passes with +91,768 B of library delta.

## What was built

- **`po_engine_trace_end`** (`native/libpostoffice/src/lib.rs`): `catch_unwind` wrapper; null engine gives `ErrInvalidArgument`; the `tracer` Arc is cloned under a short poison-tolerant lock (no `.unwrap()` on the lock) and released before `TraceRecorder::end_egress(handle, status == 1)` takes the recorder's own lock. No tracer, unknown, zero, evicted or repeated handle is a no-op returning Ok. Six direct Rust tests: null engine, no tracer, OK/ERROR with statuses 1, 2, 0, -1, 99 (reason `publish_failure`), unknown/zero/repeated/evicted handles (open table capped at 2), four threads on 64 distinct handles, and poisoned engine and recorder locks.
- **Header** (`include/postoffice.h`): declaration plus contract comment (handle from `published[i].trace.span`, 1 OK, 2 ERROR, others ERROR, no-op cases, null engine, additive, `PO_ABI_VERSION` stays 1). The two OTLP start/stop comments now say they cover the traces exporter too. `tests/test_phase1_idl_contracts.py` lists the symbol and takes a typed function pointer so the C99 and C++17 `-Wall -Wextra -Werror -pedantic` compile checks the signature.
- **Python:** ctypes signature `[c_void_p, c_uint64, c_int32] -> c_int`, `NativeEngine.end_egress(span_handle, ok=True)` (ValueError outside `[0, 2**64)` or for bool and non-int, RuntimeError naming `po_engine_trace_end` on a non-OK status) and `PostOffice.end_native_egress`, which raises the same RuntimeError as `route_native` without the native engine.
- **Facade start and stop:** no change needed. `_start_otel` already calls `start_otlp_export` (metrics server absent) or the metrics server start (which starts both exporters), and `_stop_otel` calls `stop_otlp_export`; the new tests prove one `po-otlp-traces` thread appears on `start()` and is gone after `stop()` with and without a metrics port.
- **`tests/test_native_trace.py`** (21 tests, three consecutive identical runs): connected trace with the incoming trace id, ingress parented to `00f067aa0ba902b7`, route to ingress, egress to route, egress span id equal to the injected traceparent parent-id, kinds 5/1/4, status OK, the exact C2 attribute sets; no payload raw, base64 or hex in any request body; `end_egress(False)` gives status 2 and `publish_failure`; repeated, unknown, zero and 2^64-1 handles raise nothing and add no span; thread lives and dies with the exporter; unsampled parent gives span 0, `-00` and nothing exported; tracestate passthrough; traces dropped sample present; off by default (no `trace` key, identical outcome JSON from two engines, no thread, `trace_headers` ignored, `OTEL_TRACES_EXPORTER=none` with an endpoint stays off); collector down (2,000 route plus end calls, none over 1 s, drop counter non-negative, a fresh span delivered after the collector returns without an engine restart); slow collector; ctypes signature, header and ABI version, ValueError and RuntimeError paths; facade lifecycle with and without metrics port, `RuntimeError` without the native engine, tracing-off facade inert.
- **Helpers:** `native_thread_count(name)`, `native_trace_threads()`, `NATIVE_TRACES_THREAD_NAME`; `native_otlp_threads()` is kept as the metrics wrapper.

## Verification

- `cargo test --release --lib`: **227 passed** (221 before this plan, +6), 1 ignored, no warnings.
- Default-target `cargo build --release` then `tests/test_native_trace.py tests/test_native_otlp_facade.py tests/test_native_otlp_export.py tests/test_native_otlp_outage.py tests/test_native_metrics_lifecycle.py tests/test_phase1_idl_contracts.py tests/test_phase2_c_abi.py`: OK.
- Full `python -m unittest discover tests/`: 1,171 tests, all pass except the two `test_edge_packaging` cases when run against the stale shared edge library (see Issues). With `CARGO_TARGET_DIR=/datanapps/cargo-target/po12-06-edge` (the library this plan built) `tests/test_edge_packaging.py` passes (4 tests), so the whole suite is green against a current library.
- Invariants: `git diff d5d1a85 -- native/libpostoffice/Cargo.toml native/libpostoffice/Cargo.lock docs/benchmarks/edge_size_baseline.json docs/benchmarks/edge_profile_report.json scripts/verify_edge_profile.py` is empty. `grep -c 'define PO_ABI_VERSION 1U'` is 1.

## Edge size (planning D-09 re-gate)

`scripts/verify_edge_profile.py --output /datanapps/claude-tmp/po-tmp/po12-06-edge-report.json` with `CARGO_TARGET_DIR=/datanapps/cargo-target/po12-06-edge`: `all_gates_passed: true`, OTLP exporter exercised.

| Quantity | After 12-05 | After 12-06 |
|----------|-------------|-------------|
| `libpostoffice.so` stripped | 1,027,672 B | 1,030,288 B |
| `lib_delta_bytes` | +89,152 B | **+91,768 B** (this plan: +2,616 B) |
| worker stripped | 581,720 B | 581,800 B (limit 1,048,576 B) |
| plan rule `<= 118,784` | met | met, 27,016 B slack |
| hard limit 131,072 B | 41,920 B headroom | 39,304 B headroom |

Idle RSS 13.8 MB, loaded RSS 37.36 MB, throughput 7,375 msg/s, all gates passed. Nothing needed trimming; no limit, baseline, script, report, Cargo file or feature was changed. Caveat carried from 12-02 and 12-05: local rustc is 1.100.1 and the baseline was recorded with 1.89.0, so plan 12-08 must re-measure on the pinned toolchain before the phase gate. Details are in `12-SIZE.md` ("After plan 12-06").

## Deviations from Plan

**1. [Process] No separate RED commit.** The Rust RED state is a compile failure (the function did not exist) and the Python facade test needed the method to import, so tests and implementation were committed together per task (as 12-05 did). The Rust RED failure (8 compile errors) was observed before the implementation. For Task 2 the facade method was added in the same edit batch as the test file, so a standalone failing run of the test file was not recorded.

**2. [Judgment] No Rust change in Task 2.** The plan expected none and none was needed; the plans 12-02 and 12-05 wiring held up against every FFI test on the first run.

**3. [Judgment] Panic containment.** There is no seam that makes the new function panic, so the `ErrInternal` path is covered structurally (the same `catch_unwind(...).unwrap_or(ErrInternal)` shape as the neighbouring exports). Because both locks are poison-tolerant, the test asserts that poisoned engine and recorder locks still return Ok.

## Issues Encountered

- **Stale shared edge library breaks `tests/test_edge_packaging.py` until rebuilt.** The two edge-profile tests run `verify_edge_profile.py --skip-build`, which loads `/datanapps/cargo-target/po-target-edge/release/libpostoffice.so` (built Nov 20, before this symbol existed). `_bind_signatures` now requires `po_engine_trace_end`, so `AttributeError: undefined symbol` fails the loaded-workload child. This is an environment artifact, not a code defect: with `CARGO_TARGET_DIR` pointing at a library built from this branch both tests pass. I did not rebuild the shared directory (it is outside this worktree and other agents use it). The orchestrator should rebuild it once after merging (for example `CARGO_TARGET_DIR=/datanapps/cargo-target/po-target-edge .venv/bin/python scripts/verify_edge_profile.py --output <scratch>` without `--skip-build`, which also repopulates the cache), or the phase gate in 12-08 will hit the same failure.
- The worktree had no `.venv`, so the main checkout's interpreter was used with `PYTHONPATH=src`.

## Known Stubs

None.

## Threat Flags

None beyond the plan's threat model. T-12-26 (null engine, bogus, repeated and concurrent handles, poisoned locks all tested in Rust; panic wrapper in place), T-12-27 (header compiled under C99 and C++17 with a typed function pointer, ctypes argtypes asserted, `PO_ABI_VERSION` unchanged), T-12-28 (handles are the recorder's process counter, asserted below 2^53 by 12-02 tests, never an address) and T-12-29 (re-gate passed, nothing relaxed) are implemented and verified.

## Commits

- f29f7ed feat(12-06): add po_engine_trace_end C ABI function, header and ctypes binding
- a3965dd feat(12-06): PostOffice.end_native_egress and native trace FFI, off-by-default, outage and facade tests
- 497f37c docs(12-06): record edge size re-gate after engine wiring and the ABI function

## Self-Check: PASSED

- Files exist: `tests/test_native_trace.py`, `.planning/phases/12-distributed-tracing-context-propagation/12-SIZE.md` (contains "After plan 12-06"), this SUMMARY.
- Commits f29f7ed, a3965dd, 497f37c are ancestors of HEAD.
- `Cargo.toml`, `Cargo.lock`, the baseline JSON, the tracked profile report, `scripts/verify_edge_profile.py`, STATE.md and ROADMAP.md are unmodified.
