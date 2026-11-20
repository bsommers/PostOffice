---
phase: 11-native-otlp-metrics-export
plan: 01
subsystem: native-engine
tags: [rust, otlp, metrics, std-only, exporter-lifecycle]
requires:
  - phase: 09-native-metrics-parity
    provides: native MetricsRegistry and Prometheus rendering (nine families)
  - phase: 10-python-otlp-metrics-export-safety-gates
    provides: fakes_otlp_collector, OTLP JSON shape reference (metrics_bridge.py)
provides:
  - native/libpostoffice otlp module (config, encode, transport, worker) with fixed contracts for plans 11-03..11-06
  - Engine::start_otlp_exporter / stop_otlp_exporter / otlp_running wired into the native metrics server lifecycle
  - MetricsRegistry created_unix_ns and lazily created postoffice_otel_dropped_total
  - tests/native_otlp_helpers.py shared helpers and tests/test_native_otlp_export.py
affects: [11-03, 11-04, 11-05, 11-06, 11-07, 11-08]
tech-stack:
  added: []
  patterns:
    - exporter thread owns its queue; snapshot cloned under a poison-tolerant lock, encoded off-lock
    - bounded stop via mpsc disconnect plus is_finished polling, then detach
    - catch_unwind around each worker iteration
key-files:
  created:
    - native/libpostoffice/src/otlp/mod.rs
    - native/libpostoffice/src/otlp/config.rs
    - native/libpostoffice/src/otlp/encode.rs
    - native/libpostoffice/src/otlp/transport.rs
    - tests/native_otlp_helpers.py
    - tests/test_native_otlp_export.py
  modified:
    - native/libpostoffice/src/engine.rs
    - native/libpostoffice/src/lib.rs
key-decisions:
  - "Test-only panic injection is a cfg(test) field on Worker plus ExporterHandle::start_with_injected_panics, so the public start() contract is unchanged"
  - "Single batch larger than the queue byte cap is dropped itself (counted as 1), mirroring Python BoundedExportQueue"
  - "Endpoints with userinfo are refused with a warning that names no part of the URL"
patterns-established:
  - "Native exporter env parsing via injectable lookup closure; never set_var in cargo tests"
requirements-completed: [OTEL-02]
duration: ~35min
completed: 2026-11-20
status: complete
actuals:
  tokens: 95000
  tasks: 2
  commits: 4
plan_head_before: 5843652acd14d5e296bbad2007689956174aad30
plan_head_after: 816745ebbbee7ba3f61cf3703184bd15569aa83c
---

# Phase 11 Plan 01: Native OTLP Metrics Export (tracer + lifecycle) Summary

**Std-only Rust OTLP/HTTP JSON exporter thread inside libpostoffice, started and stopped with the native metrics server, delivering the routed-messages Sum to a loopback collector and silent when no OTEL endpoint is configured.**

## Accomplishments
- Task 1 (tracer): `otlp/{config,encode,transport,mod}.rs`. With `OTEL_EXPORTER_OTLP_ENDPOINT` set, `NativeEngine.start_metrics_server()` starts a `po-otlp-metrics` thread whose snapshot arrives as `POST /v1/metrics` (`application/json`): `postoffice_messages_routed_total` as a monotonic cumulative Sum (temporality 2), label keys `source_broker/status/target_broker`, int64 times as decimal strings, resource `service.name=postoffice`, `telemetry.sdk.language=rust`.
- Task 2 (lifecycle): idempotent start/stop, restart exports again, stop returns promptly against a collector holding a request open (bounded `is_finished` poll, then detach), dropping the engine ends the thread, `postoffice_otel_dropped_total{signal="metrics"}` absent until the exporter starts then `0.0` (rendered after control_events, persists after stop), `catch_unwind` per iteration, poison-tolerant locking.
- Off by default: no OTEL variable means no thread, no socket, no request, and `/metrics` keeps exactly the nine Phase 9 families.
- `Cargo.toml` and `Cargo.lock` unchanged (verified: `git status` shows no diff); edge feature build compiles with the exporter present.

## Verification
- `cargo test --release --lib` (target `/datanapps/cargo-target/po11-01`): 30 passed, including 14 `otlp::` tests (config, encode, queue eviction, poison, tick panic, idempotence, lazy dropped counter, bounded stop).
- `cargo build --release --no-default-features --features edge` (target `/datanapps/cargo-target/po11-01-edge`): OK.
- Python: `tests/test_native_otlp_export.py` 10 tests pass (3 stable repeat runs); phase 9/10 suites (`test_native_metrics_parity`, `_lifecycle`, `_render`, `test_otel_lifecycle`) pass; full `unittest discover tests/`: 816 tests OK.

## Task Commits
1. RED tracer test: `6f8f577` (test)
2. Task 1 GREEN: `1d38661` (feat)
3. Task 2 RED tests and helpers: `cfa6f56` (test)
4. Task 2 GREEN: `816745e` (feat)

## Files Created/Modified
- `native/libpostoffice/src/otlp/mod.rs` - OtlpOptions, ExporterHandle, worker loop, cfg(test) std fake collector and tests
- `native/libpostoffice/src/otlp/config.rs` - OtlpConfig/Endpoint/ConfigOutcome, tracer subset of the env matrix, redact_endpoint
- `native/libpostoffice/src/otlp/encode.rs` - MetricsSnapshot, encode_otlp_json (counter path)
- `native/libpostoffice/src/otlp/transport.rs` - BoundedQueue (count + byte cap), SendOutcome, http_post
- `native/libpostoffice/src/engine.rs` - Engine exporter lifecycle, created_unix_ns, otel_dropped
- `native/libpostoffice/src/lib.rs` - `pub mod otlp;`
- `tests/native_otlp_helpers.py`, `tests/test_native_otlp_export.py` - helpers and tests

## Deviations from Plan
**1. [Rule 3 - Blocking] Executor worktree forked from an old base.** Fast-forwarded the worktree branch to main (`git merge --ff-only main`) as the plan's executor note instructs, so Phase 9-11 planning files and the Phase 10 Python exporter were present.

**2. [Rule 3 - Blocking] No `.venv` in the worktree.** Tests were run with the main checkout's `.venv/bin/python` and `PYTHONPATH=src` (worktree source). The `.so` was built into the worktree's default `native/libpostoffice/target` (gitignored).

**3. Minor:** the https unit test uses an https URL without userinfo, since userinfo is rejected first with a (redacted) credentials warning; both paths are asserted not to leak URL parts. `dropped` is passed as `None` in the Task 1 commit and `Some(current)` from Task 2, as planned (encoder ignores it until plan 11-04).

No architectural changes, no auth gates.

## Known Stubs
None. `encode_otlp_json` emits only the routed counter and ignores `dropped` by design (plan 11-04 completes it); `config::parse` covers the tracer subset (plan 11-03); `http_post` classifies only 2xx vs retry with constant backoff (plan 11-05). These are planned expansion seams, not data stubs.

## Threat Flags
None beyond the plan's threat model (T-11-01..T-11-04 mitigated: off-lock snapshot with poison tolerance and catch_unwind; redacted warnings; bounded stop with connect/read/write timeouts; https refused with no socket opened).

## Self-Check: PASSED
- Files exist: otlp/{mod,config,encode,transport}.rs, tests/native_otlp_helpers.py, tests/test_native_otlp_export.py.
- Commits 6f8f577, 1d38661, cfa6f56, 816745e are ancestors of HEAD; `commits: 4` measured from `5843652..HEAD`.
