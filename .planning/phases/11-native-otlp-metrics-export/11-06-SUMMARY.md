---
phase: 11-native-otlp-metrics-export
plan: 06
subsystem: native-engine
tags: [rust, c-abi, otlp, facade, ctypes]
requires:
  - phase: 11-native-otlp-metrics-export
    provides: "Engine::start_otlp_exporter / stop_otlp_exporter (plan 11-01)"
provides:
  - po_engine_start_otlp_export / po_engine_stop_otlp_export C ABI functions (argument-less, idempotent, panic-safe)
  - NativeEngine.start_otlp_export / stop_otlp_export ctypes bindings
  - PostOffice(use_native_engine=True) exports natively with or without a native metrics server
key-files:
  created:
    - tests/test_native_otlp_facade.py
  modified:
    - native/libpostoffice/src/lib.rs
    - include/postoffice.h
    - src/postoffice/native.py
    - src/postoffice/app.py
key-decisions:
  - "Planning decision 1: two additive ABI functions, PO_ABI_VERSION stays 1; ABI start is skipped by the facade when the native metrics server (which already starts the exporter) is running"
  - "set_metrics_port calls _start_otel on every exit path after a server stop/restart, because stopping the server also stops the exporter (D-01 coupling)"
patterns-established:
  - "Facade native branches wrap ABI calls in try/except Exception and log only the exception type name"
requirements-completed: [OTEL-02]
duration: ~25min
completed: 2026-11-20
status: complete
actuals:
  tokens: 14000
  tasks: 2
  commits: 3
plan_head_before: 1905647876603f150f58c1105f71124ca9a7e3ee
plan_head_after: 134be4b45c61d65b151e34d0bfb1fa5f71c9705d
---

# Phase 11 Plan 06: Native OTLP export reachable without a metrics server Summary

**Two argument-less C ABI lifecycle functions plus PostOffice wiring so a native PostOffice honors OTEL_* whether or not it serves /metrics, with the Python exporter kept off and exactly one native exporter thread.**

## Accomplishments
- Task 1: `po_engine_start_otlp_export` / `po_engine_stop_otlp_export` appended after the metrics-server functions in `lib.rs` (null check -> `PO_ERR_INVALID_ARGUMENT`, `catch_unwind`, `ErrInternal` fallback), documented in `include/postoffice.h` (ABI version unchanged at 1U, header still compiles under C99/C++17), bound in `native.py` with `NativeEngine.start_otlp_export/stop_otlp_export`.
- Task 2: `_start_otel` native branch calls the ABI only when `_native_metrics_port is None`; `_stop_otel` native branch calls the ABI stop; `set_metrics_port` restarts the exporter after the server is stopped, moved, or fails to move. Failures only log a warning naming the exception type.

## Verification
- `tests/test_native_otlp_facade.py`: 15 tests (6 ABI, 9 facade), stable over 3 repeat runs.
- Also green: `test_otel_lifecycle`, `test_native_metrics_lifecycle`, `test_native_metrics_render`, `test_postoffice`, `test_phase1_idl_contracts`, `test_phase2_c_abi`, `test_native_otlp_export`.
- Full `unittest discover tests/`: 856 tests OK.
- `Cargo.toml` / `Cargo.lock` unchanged.

## Task Commits
1. RED tests: `cfdff30`
2. Task 1 GREEN (ABI, header, bindings): `f6eb1d1`
3. Task 2 GREEN (facade wiring, test fixes): `134be4b`

## Deviations from Plan
**1. [Rule 3 - Blocking] Worktree base and venv.** Fast-forwarded to main as instructed; used the main checkout's `.venv` python with `PYTHONPATH=src`.

**2. Test design note.** Both Task 1 and Task 2 RED tests were committed together in one test commit (`cfdff30`) since the file is shared; the exporter emits nothing until a metric exists, so two facade tests route one message before waiting for a request (test fix, no production impact).

No architectural changes, no auth gates.

## Known Stubs
None.

## Threat Flags
None beyond the plan's threat model (T-11-20, T-11-21, T-11-23 mitigated and tested; T-11-22 accepted).

## Self-Check: PASSED
- Files exist: tests/test_native_otlp_facade.py and the four modified files.
- Commits cfdff30, f6eb1d1, 134be4b are ancestors of HEAD; `commits: 3` measured from `1905647..HEAD`.
