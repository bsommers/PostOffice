---
phase: 12-distributed-tracing-context-propagation
plan: 08
subsystem: observability
tags: [otel, tracing, docs, changelog, phase-gate, edge-size]
requires:
  - phase: 12-distributed-tracing-context-propagation
    provides: plans 12-01..12-07 (tracers, carriers, native engine, C ABI, parity tests)
provides:
  - Distributed Tracing (OTLP Traces) section in the user guide and corrected metrics-era statements
  - Phase 12 CHANGELOG entry (Added and Changed, including the base-endpoint upgrade behavior change)
  - Phase gate results on three toolchains in 12-SIZE.md, 12-VALIDATION.md mapped to passing tests
affects: [verify-work, ship]
tech-stack:
  added: []
  patterns:
    - "Docs restate the 12-CONTRACT tables (C2, C4, C5, C9) and are grep-gated"
key-files:
  created: []
  modified:
    - docs/user-guide/observability-and-dlq.md
    - CHANGELOG.md
    - .planning/phases/12-distributed-tracing-context-propagation/12-SIZE.md
    - .planning/phases/12-distributed-tracing-context-propagation/12-VALIDATION.md
key-decisions:
  - "The tracked docs/benchmarks/edge_profile_report.json is NOT regenerated: the report does not record its toolchain and a rustc 1.100.1 report (+91,768 B) would read as smaller than the Phase 11 report (+98,304 B under 1.89.0) despite adding tracing, while the same code is over the hard limit on 1.88.0 and 1.90.0"
  - "nyquist_compliant stays false in 12-VALIDATION.md until the size decision is made; wave_0_complete is true"
requirements-completed: [OTEL-03, OTEL-04]
duration: 75min
completed: 2026-12-02
status: blocked-on-size-gate
actuals:
  tokens: 11000
  tasks: 2
  commits: 2
plan_head_before: 7bc552982f497063e5f2d63b871deaabe31b0f2c
plan_head_after: 1da1e3bde14e0e3cf06129491c44f6312574b742
commits: 2
---

# Phase 12 Plan 08: Documentation, changelog and phase gate Summary

Tracing is documented accurately with the upgrade and privacy consequences stated, every suite passes, but the edge library size gate fails on the two installed toolchains that bracket the recorded 1.89.0 baseline (+147,456 B on 1.88.0, +150,000 B on 1.90.0 against a 131,072 B limit), so this plan stops at the planning D-09 escalation instead of regenerating the tracked report or touching any limit.

## Tasks

| Task | Name | Commit |
|------|------|--------|
| 1 | User guide section, corrected statements and CHANGELOG | d4aaea2 |
| 2 | Phase gate: full suites, edge profile on three toolchains, invariants (blocked on size) | 1da1e3b |

## What was built

- **`docs/user-guide/observability-and-dlq.md`:** new `## Distributed Tracing (OTLP Traces)` section (eight subsections, in the TOC): enabling with the upgrade consequence of the base endpoint and the `OTEL_TRACES_EXPORTER=none` opt-out, the traces environment table (C5), the span model with kinds, parents, lifetimes, the attribute whitelist and the status/reason table (C2, including the native `dlq_recursion` row), a carrier table for MQTT 5 (opt-in `mqtt_version=5`), AMQP, Kafka, HTTP/webhook and WebSocket envelope fields plus the new-trace fallbacks, sampling and tracestate, native engine tracing (`published[i].trace`, `po_engine_trace_end`, `NativeEngine.end_egress`, `PostOffice.end_native_egress`, the Python tracer under `use_native_engine=True`, thread names), safety guarantees and limits (rings, no final flush, unconfirmed egress never exported, forged sampled flag, edge size budget), troubleshooting and privacy (topics are exported).
- **Corrected statements:** the "Only metrics are exported" bullet, the base-endpoint rows (dropped-counter table row, env table, Enabling text with an upgrade note), the native-takes-over sentence and bullet (now limited to the metrics exporter, pointing to the tracing section), and the `postoffice_otel_dropped_total` row (items; `signal` is `metrics` or `traces`).
- **`CHANGELOG.md`:** Phase 12 entry first under Added (OTEL-03, OTEL-04, OTEL-06 re-verified for traces, `po_engine_trace_end` and `published[i].trace`, `mqtt_version`, the new variables, `ShadowHarness` normalization, no new dependency) and four Changed bullets (base endpoint behavior change, HELP text, native-takes-over wording, Python tracer under native).
- **`12-SIZE.md`:** a new section with the three-toolchain table, base-versus-final comparison and the decision options. **`12-VALIDATION.md`:** per-requirement rows name passing tests, `wave_0_complete: true`, boxes ticked; `nyquist_compliant` left false.

## Gate results

| Check | Result |
|-------|--------|
| `cargo test --release` (rustc 1.100.1, `CARGO_TARGET_DIR=/datanapps/cargo-target/po12-08`) | 227 lib tests passed (1 ignored), 5 fuzz tests passed, 0 failed, no warnings |
| default-target `cargo build --release` | OK; the library sits in the gitignored `native/libpostoffice/target/release/` |
| Python `unittest discover tests/` (private `CARGO_TARGET_DIR` for the edge build) | 1,243 tests, 1 skipped (the DLQ-refused parity scenario, reason recorded in 12-07); see the note on four perf errors below |
| `verify_edge_profile.py`, rustc 1.100.1 | `all_gates_passed: true`; lib +91,768 B |
| `verify_edge_profile.py`, rustc 1.90.0 | `all_gates_passed: false`; lib **+150,000 B** |
| `verify_edge_profile.py`, rustc 1.88.0 | `all_gates_passed: false`; lib **+147,456 B** |
| `git diff --exit-code` on `Cargo.toml`, `Cargo.lock`, `requirements.txt`, `edge_size_baseline.json`, `scripts/verify_edge_profile.py` | clean |

Edge numbers per toolchain (limit 131,072 B, plan rule 118,784 B):

| Toolchain | Phase 11 close `4992e3a` | Phase 12 final | Phase 12 cost | Rule | Hard limit |
|-----------|--------------------------|----------------|---------------|------|------------|
| rustc 1.88.0 | +90,112 B | +147,456 B | +57,344 B | fails (28,672 B over) | fails (16,384 B over) |
| rustc 1.90.0 | +96,408 B | +150,000 B | +53,592 B | fails (31,216 B over) | fails (18,928 B over) |
| rustc 1.100.1 | +41,288 B | +91,768 B | +50,480 B | holds (27,016 B slack) | holds (39,304 B headroom) |

Other gates on every toolchain: worker stripped 610,968 / 629,688 / 581,800 B (limit 1,048,576), idle RSS 13.84 / 14.03 / 13.79 MB (64), loaded RSS 37.41 / 37.47 / 37.41 MB (128), throughput 10,715 / 10,653 / 11,434 msg/s (1,000), OTLP exercised true. Only the library delta fails, and only on the older compilers. The recorded baseline used rustc 1.89.0, which is not installed and was not downloaded; 1.88.0 and 1.90.0 bracket it and the 1.89.0 Phase 11 report (+98,304 B) agrees with their Phase 11 numbers (+90,112 / +96,408 B). Phase 12 costs about 50 to 57 KB on every compiler; the older compilers are roughly 57 KB larger for the same code.

## Checkpoint (architectural decision, planning D-09)

Per the plan, the limit, baseline, script, `Cargo.toml`, `Cargo.lock` and cargo features were not touched and tracing was not dropped from the edge build. The user must decide one of: (1) re-record the baseline and pin the toolchain on a current compiler (a baseline change), (2) trim about 19 KB on 1.90.0 (about 16 KB on 1.88.0) from the library in a follow-up plan (named candidates in 12-SIZE.md: `route_core` hook closures, `push_u64` shared with `encode.rs`, the duplicated `kv` closure, `parse_endpoint` `format!` sites), or (3) move tracing behind a cargo feature for the edge profile. After the decision, regenerate the tracked report with `CARGO_TARGET_DIR=<private dir> PYTHONPATH=src .venv/bin/python scripts/verify_edge_profile.py`; a scratch report from rustc 1.100.1 is at `/datanapps/claude-tmp/po-tmp/po12-08-edge-report-1.100.1.json`.

## Deviations from Plan

**1. [Escalation] Tracked `edge_profile_report.json` not regenerated and its acceptance criterion not met as written.** The plan regenerates it when the gate passes; the gate fails on the pinned-style toolchains the orchestrator asked to measure, the script's default build (rustc 1.100.1) passes, and the report does not record its toolchain. Committing it would hide the failure behind a smaller number than Phase 11's. It was regenerated once, copied to scratch, then restored with `git checkout -- <file>`.

**2. [Process] Private target directory instead of the shared `po-target-edge`.** At the orchestrator's instruction the shared directory was not touched; the edge build for `tests/test_edge_packaging.py` and `tests/test_edge_size_gate.py` used `CARGO_TARGET_DIR=/datanapps/cargo-target/po12-08-edge`, which passed (the stale-shared-library caveat from 12-06 and 12-07 therefore does not apply to this run).

**3. [Test environment, not a code defect] Four perf tests errored in the first full run.** `test_perf_bakeoff` (1) and `test_perf_loadgen` (3) failed with `FileNotFoundError` because the exported `CARGO_TARGET_DIR` redirected their `perf/*/target` builds. Rerun without the variable: 4 tests OK. Together with the 1,239 other passes the suite is green.

**4. [Observation] One unreproduced transient failure.** The first run of the five new trace test modules (157 tests) reported `failures=1` with the output not captured; 22 further runs (four sequential and 18 under three-way concurrency) all passed. Plans 12-04 and 12-07 recorded the same kind of intermittent timing flake (`test_record_without_headers_starts_a_new_root_trace`, exporter flush wait); it is probably the same one but this is not confirmed.

No production code was edited in this plan, so no regression test was added.

## Known Stubs

None.

## Threat Flags

None. T-12-33 is mitigated: the guide states plainly that topics are exported and that the base endpoint now also enables traces, and the CHANGELOG lists the behavior change under Changed (grep-gated). T-12-34 is mitigated: the gate ran the full edge verification and `git diff --exit-code` on the manifests, baseline and script, and the failure escalated instead of drifting. T-12-SC: no installs.

## Self-Check: PASSED

- Files present: the four modified files and this SUMMARY.
- Commits d4aaea2 and 1da1e3b are ancestors of HEAD; `git rev-list --count 7bc5529..HEAD` was 2 before this SUMMARY (matches `commits: 2`).
- Acceptance greps: `Only metrics are exported` 0, `the Python exporter does not start; the native exporter takes over` 0, `## Distributed Tracing (OTLP Traces)` 1; the Task 1 verify command passes.
- Not satisfied: the plan's acceptance that the regenerated tracked report has `all_gates_passed` true and `lib_delta_bytes <= 131072` (see Deviation 1); the committed report is the unchanged Phase 11 one, which still satisfies that expression.
