---
phase: 11-native-otlp-metrics-export
plan: 08
subsystem: docs-and-edge-verification
tags: [otlp, docs, changelog, edge-profile, size-gate, native-engine]
requires:
  - phase: 11-native-otlp-metrics-export
    provides: "native exporter, size gate and baseline, C ABI lifecycle, parity and outage tests (plans 11-01..11-07)"
provides:
  - "Native Engine Export documentation and OTEL-02 changelog entries"
  - "Exporter-exercising loaded edge child and otlp_exercised_gate in scripts/verify_edge_profile.py"
affects: []
tech-stack:
  added: []
  patterns:
    - "Edge verification child points the exporter at a refused loopback port (127.0.0.1:1) with a 100 ms interval and gates on the postoffice_otel_dropped_total family being present"
key-files:
  created: []
  modified:
    - docs/user-guide/observability-and-dlq.md
    - CHANGELOG.md
    - scripts/verify_edge_profile.py
    - tests/test_edge_packaging.py
    - tests/test_edge_size_gate.py
key-decisions:
  - "otlp_exercised_gate fails closed: a child result without the otlp_exporter_active key counts as not exercised"
  - "The regenerated docs/benchmarks/edge_profile_report.json was NOT committed because the size gate fails (user decision required, see Open Blocker)"
requirements-completed: []
status: complete
actuals:
  tokens: 14000
  tasks: 1.5
  commits: 3
plan_head_before: a321dc697dd884e653579a67db4c6e0fbe593887
plan_head_after: 9bd8e11c95137ed3a64d9de92252425f5ff6fb09
---

# Phase 11 Plan 08: Docs, Edge Exporter Gate and Phase Gate Summary

**Native OTLP export is documented and recorded in the changelog, and the edge verification now measures RSS and throughput with the exporter running, but the phase gate is NOT green: the stripped `libpostoffice.so` exceeds the 128 KiB growth cap (+163840 B), so the edge report was not regenerated and OTEL-02 SC2 is open.**

## Open Blocker: edge size gate fails (user decision required)

Fresh edge build (`CARGO_TARGET_DIR=/datanapps/cargo-target/po11-08-edge`, `--no-default-features --features edge`), measured against `docs/benchmarks/edge_size_baseline.json` (base commit `7bb482b`):

| Artifact (stripped) | Baseline | Measured | Delta | Limit | Result |
|---|---|---|---|---|---|
| `postoffice-worker` | 615064 B | 627352 B | +12288 B | under 1048576 B absolute, +131072 B delta | PASS |
| `libpostoffice.so` | 938520 B | 1102360 B | +163840 B | +131072 B delta | FAIL (32768 B over) |

Other gates, measured with the exporter running: idle RSS 14.15 MB (< 64), loaded RSS 35.23 MB (< 128), throughput 10861.8 msg/s (>= 1000), `otlp_exercised_gate` True. `all_gates_passed` is False only because of `size_gate`. `native/libpostoffice/Cargo.toml` and `Cargo.lock` are byte-identical to HEAD and to the baseline commit (no new dependency).

Per the plan's size policy no limit was raised, the baseline was not shrunk and the gate was not skipped. The options (a planning decision, not an executor choice): shrink the exporter or other Rust code by at least 32768 B in the lib, or raise the per-artifact delta limit (for example to 192 KiB), or re-record the baseline. The measured report is at `/datanapps/claude-tmp/po-tmp/edge_report.json` (not committed).

Consequences of the blocker, all expected:
- `docs/benchmarks/edge_profile_report.json` is unchanged at HEAD (stale: lacks `size_budget`, `size_gate`, `otlp_exercised_gate`).
- Full `unittest discover tests/`: 894 tests, 2 failures + 1 error, all in `tests/test_edge_packaging.py`: `test_edge_profile_verification_via_cli_subprocess` and `test_edge_profile_verification_via_module_call` (live verification, size gate false) and `test_persisted_benchmark_report_satisfies_edge_slos` (KeyError `size_gate`: the persisted report predates the new keys). Every other test passes. Once the size gate is resolved, regenerating the report with `CARGO_TARGET_DIR=/datanapps/cargo-target/po11-08-edge PYTHONPATH=src python scripts/verify_edge_profile.py` and committing it turns all three green.

## Accomplishments
- Task 1 (complete): `docs/user-guide/observability-and-dlq.md` gains `### Native Engine Export` (enabling, lifecycle through `po_engine_start_otlp_export` / `po_engine_stop_otlp_export` and `set_metrics_port` restart, differences table: plain HTTP only with https refused and a sidecar recommended, `telemetry.sdk.language` rust, no `partialSuccess` parsing, thread `po-otlp-metrics`, stderr `postoffice:` diagnostics; safety guarantees; edge budget and baseline file; rebuild reminder). The dropped-counter row no longer restricts the family to the Python engine, the intro covers both exporters, Operational Notes and Troubleshooting are extended with native warning forms. `CHANGELOG.md` `[Unreleased]` gets the `Native OTLP Metrics Export (Phase 11)` entry (OTEL-02, safety gate, two additive ABI functions, edge size gate) and a Changed bullet. No released section touched. Verified against the Rust log strings in `native/libpostoffice/src/otlp/`.
- Task 2 (partial): RED tests (`otlp_exercised_gate` false makes `all_gates_passed` false; missing key fails closed; CLI summary line; persisted-report bounds) committed first and failed; GREEN in `scripts/verify_edge_profile.py`: the loaded child sets `OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:1` and `OTEL_METRIC_EXPORT_INTERVAL=100` before creating the engine, starts `start_metrics_server("127.0.0.1", 0)` after route/ingress setup, computes `otlp_exporter_active` from `engine.metrics_text()`, and stops the server in a `finally`. `run_verification` adds `gates.otlp_exercised_gate` (in the `all_gates_passed` conjunction) and `main()` prints an `OTLP Exporter Exercised` line. `tests/test_edge_size_gate.py` 29 tests pass. Not done: regenerating and committing the edge report.

## Verification
- `cargo test --release` (`CARGO_TARGET_DIR=/datanapps/cargo-target/po11-08`): all suites ok (118 + 5 passed).
- `cargo build --release` default target: ok.
- Edge verification: size gate FAIL as above, all other gates PASS.
- Python full suite: see blocker section (3 size-gate-attributable failures, rest green, including `tests/test_native_otlp_outage.py` throughput ratios 1.01x to 1.02x).
- Dependency invariant: `git diff --exit-code` on `Cargo.toml` / `Cargo.lock` exits 0.

## Task Commits
1. Task 1 docs and changelog: `801b7cc`
2. Task 2 RED tests: `a246a1f`
3. Task 2 GREEN script: `9bd8e11`

(`commits: 3` is measured from `plan_head_before` to `plan_head_after`; the SUMMARY commit follows.)

## Deviations from Plan
**1. Edge report not regenerated or committed.** Plan Task 2 requires committing the regenerated report; it fails the size gate, and the dispatch and plan size policy forbid committing a report with failing gates or changing limits. Not an auto-fixable issue (Rule 4-style planning decision).

No other deviations. The uncommitted-hunk caution in the plan did not apply: `_DEFAULT_EDGE_TARGET` is already committed on main.

## Known Stubs
None.

## Threat Flags
None. T-11-28 (docs state plain HTTP only, https refused, sidecar for TLS), T-11-30 (refused loopback endpoint, metrics server stopped in `finally`) and T-11-31 (Cargo files unchanged) are mitigated; T-11-29 (budget regression) is exactly what the failing size gate caught.

## Self-Check: PASSED
- Files exist: modified docs, changelog, script and tests; this SUMMARY.
- Commits `801b7cc`, `a246a1f`, `9bd8e11` are ancestors of HEAD.
- Note: the plan itself is NOT complete (open blocker above); the self-check covers only claims made here.
