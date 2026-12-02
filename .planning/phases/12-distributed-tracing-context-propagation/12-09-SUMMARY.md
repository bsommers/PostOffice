---
phase: 12-distributed-tracing-context-propagation
plan: 09
subsystem: native-edge-size
tags: [edge-size, rust, size-trim, gap-closure, otel, probe]
requires:
  - phase: 12-distributed-tracing-context-propagation
    provides: plan 12-08 gate measurements and the user decision of 2026-12-02 (trim, change no limit)
provides:
  - scripts/edge_size_probe.py (per-toolchain stripped size, delta and nm attribution) with 26 hermetic tests
  - Behavior-neutral library trims that bring the edge library under the 118,784 B rule on rustc 1.88.0 and 1.90.0
  - Byte-exact pin tests for the Prometheus text and the OTLP metrics JSON
  - Regenerated docs/benchmarks/edge_profile_report.json that records its toolchain
affects: [verify-work, ship]
tech-stack:
  added: []
  patterns:
    - "Size trims fold duplicated code behind non-inlined helpers and avoid std generic instantiations (stable sort, BTreeMap clone and entry per key type)"
    - "Golden files under src/engine/golden pin payload bytes before any payload builder is rewritten"
key-files:
  created:
    - scripts/edge_size_probe.py
    - tests/test_edge_size_probe.py
    - native/libpostoffice/src/engine/payload_pin_tests.rs
    - native/libpostoffice/src/engine/golden/
  modified:
    - native/libpostoffice/src/engine.rs
    - native/libpostoffice/src/otlp/encode.rs
    - native/libpostoffice/src/otlp/trace.rs
    - native/libpostoffice/src/firewall.rs
    - .planning/phases/12-distributed-tracing-context-propagation/12-SIZE.md
    - .planning/phases/12-distributed-tracing-context-propagation/12-VALIDATION.md
    - docs/benchmarks/edge_profile_report.json
    - docs/user-guide/observability-and-dlq.md
key-decisions:
  - "Trim code only: limit, baseline, verify_edge_profile.py, Cargo.toml, Cargo.lock, features and requirements.txt are byte-identical to 7c595bd; tracing stays in the edge build with no feature flag"
  - "The tracked edge report is regenerated on rustc 1.90.0 (larger delta of the two bracketing toolchains) and a top-level toolchain key is added by a one-line post-process because the frozen script does not record it"
  - "Unify all counter families on one BTreeMap key type (3 strings, shorter keys padded with empty strings) so the map code is instantiated once; sorted order is unchanged"
requirements-completed: [OTEL-03, OTEL-04]
duration: 150min
completed: 2026-12-02
status: complete
actuals:
  tokens: 60000
  tasks: 3
  commits: 12
plan_head_before: 41d5685eae339194bafbf66d19d5c90a39754322
plan_head_after: fd63897b9dec49a5b6947255ce30c5029395a575
commits: 12
---

# Phase 12 Plan 09: Edge library size trim (gap closure) Summary

The stripped edge `libpostoffice.so` now grows +110,592 B on rustc 1.88.0 and +117,976 B on rustc 1.90.0 over the unchanged baseline (both under the 118,784 B rule; they were +147,456 B and +150,000 B), +59,152 B on rustc 1.100.1, with every output byte unchanged and no limit, baseline, script, Cargo file or feature touched.

## Tasks

| Task | Name | Commits |
|------|------|---------|
| 1 | Size probe, calibration and attribution | `edbef6c` (probe plus 26 tests), `802b44a` (12-SIZE.md attribution) |
| 2 | Behavior-neutral trims | `f7329bf` (pin tests), `4eae706`, `a0a0a66`, `1f69c05`, `a9150d3` (pin), `7a030fc`, `ed27cc1`, `6be2438`, `dd854c7` |
| 3 | Final gate, report, validation, docs | `fd63897` |

## What was built

- **`scripts/edge_size_probe.py`:** `measure` builds the edge profile per toolchain (`cargo +<toolchain>`, argument lists only, toolchain validated as digits and dots, target `<root>/po12-09-<tag>-<toolchain>`, never `/tmp`, no fallback library), strips with the gate's own `measure_file_sizes`, reads the baseline with the gate's own `load_size_baseline`, and writes JSON and optional `nm` symbol dumps; `diff` ranks symbol changes. It reproduced 12-08 exactly (+147,456 B and +150,000 B) before any trim.
- **Pin tests:** `engine/payload_pin_tests.rs` with eight golden files (Prometheus with and without each dropped signal, hostile labels, every family; OTLP metrics JSON full, clamped start, dropped only), a `sender_report` ordering test, and a test that the new merge order equals std `sort_by` for every length below 70 with many ties.
- **Trims (one commit each; both deltas in the commit message and in 12-SIZE.md):**
  1. `render_prometheus` through `prom_header` and `prom_int`/`prom_head` (-12.3 KB on 1.88.0, -8.1 KB on 1.90.0).
  2. `encode_otlp_json` point builders per key arity (-8.2 KB, -4.3 KB).
  3. Metrics written straight into one buffer with `fmt::Write` numbers (no `Vec<String>` plus `join`; -4.8 KB on 1.90.0).
  4. `sender_report` merge sort in place of std `sort_by` (-8.2 KB, -5.0 KB).
  5. `MetricsSnapshot` series as flat vectors with one `points` builder (-4.1 KB, -2.5 KB).
  6. Trace `push_u64` through `fmt` (-1.0 KB on 1.90.0).
  7. One `CounterKey` type for all counter families (-4.1 KB, -6.3 KB).
- **Docs and evidence:** 12-SIZE.md trim log and three-toolchain gate table, 12-VALIDATION.md (`status: executed`, `nyquist_compliant: true`), user guide "Edge size budget" bullet rewritten with the new deltas, `edge_profile_report.json` regenerated on 1.90.0 with `"toolchain": "rustc 1.90.0 (1159e78c4 2025-09-14)"`.

## Final gate (real `scripts/verify_edge_profile.py`, private target directories)

| Toolchain | lib stripped | `lib_delta_bytes` | Slack to rule | all gates |
|-----------|--------------|-------------------|---------------|-----------|
| 1.88.0 | 1,049,112 B | +110,592 B | 8,192 B | passed |
| 1.90.0 | 1,056,496 B | +117,976 B | 808 B | passed |
| 1.100.1 | 997,672 B | +59,152 B | 59,632 B | passed |

Worker stripped 606,872 B, 624,440 B and 577,112 B (limit 1,048,576 B); idle RSS about 14 MB, loaded RSS about 37.5 MB, throughput 10.8 to 11.2k msg/s, `otlp_exercised_gate` true on all three. Report stripped sizes equal the probe's for the same toolchain (no fallback build).

## Verification

- `cargo test --release` (rustc 1.100.1): 236 lib tests passed (227 plus 7 payload pins, 1 sender_report order test and 1 merge-sort equivalence test; 1 ignored as before), 5 fuzz tests passed, no warnings; the same 236 with `--no-default-features --features edge --lib`.
- Python `unittest discover tests/` with `CARGO_TARGET_DIR` set to the private edge directory: 1,269 tests (1,243 plus 26 probe tests), 1 skipped (the DLQ-refused parity scenario). Four perf tests (`test_perf_bakeoff`, `test_perf_loadgen`) error under that variable exactly as in 12-08 deviation 3 and pass (4 tests, OK) with it unset.
- Parity and native suites listed in the plan (trace parity, native trace, OTLP export/parity/facade/outage, metrics parity/render/lifecycle, IDL contracts, C ABI): OK after every trim.
- `git diff --exit-code 7c595bd -- native/libpostoffice/Cargo.toml native/libpostoffice/Cargo.lock docs/benchmarks/edge_size_baseline.json scripts/verify_edge_profile.py requirements.txt`: clean.

## Deviations from Plan

### Auto-fixed Issues

**1. [Rule 3 - Blocking] Edit to `firewall.rs`, a file outside the plan's `files_modified` list**
- **Found during:** Task 2 sweep (candidate 4)
- **Issue:** `nm` attribution showed the std stable sort (`quicksort` plus `drift::sort`, about 28 KB) was still large after the payload refactors; its only non-test caller outside std's backtrace code is `SenderLedger::sender_report`.
- **Fix:** index merge sort `order_desc` (same stable descending order); pin test committed first (`a9150d3`), equivalence test against std `sort_by` added with the change. Cost-free in behavior, worth -8.2 KB on 1.88.0 and -5.0 KB on 1.90.0.
- **Files modified:** `native/libpostoffice/src/firewall.rs`
- **Commit:** `7a030fc`

**2. [Rule 3 - Blocking] Registry counter maps unified on one key type (engine.rs and encode.rs)**
- **Found during:** Task 2 sweep, after the stable sort was gone 1.90.0 was still 6.5 KB over the rule.
- **Issue:** the plan's catalogue did not name it; the `BTreeMap` entry, iteration, drop and clone code is instantiated once per key type (3-tuple, 2-tuple, string).
- **Fix:** all seven counter fields now use `BTreeMap<CounterKey, u64>` with padded keys (same sort order); `MetricsSnapshot` fields became `Vec<Series>` (one test that built a snapshot by hand now pushes a series; its assertions are unchanged). Output pinned by the golden tests.
- **Commits:** `ed27cc1`, `dd854c7`

### Other notes

- Trim 6 (`6be2438`) was measured only on 1.90.0 (-1,040 B); on 1.88.0 it lies inside a 4,096 B step, so its commit message repeats the previous 1.88.0 delta.
- Candidate 3 (route_core trace-hook helpers) and the other sweep items were not needed once the rule was met; they remain listed in 12-SIZE.md as available.
- `MetricsRegistry::label` marked `#[inline(never)]` measured 0 B and was reverted without a commit.
- The 1.90.0 slack to the 118,784 B rule is only 808 B (13,096 B of headroom to the 131,072 B script limit), so later edge-library growth should re-run the probe on both toolchains.

## Known Stubs

None.

## Threat Flags

None. The probe runs `cargo`, `nm`, `size` and `strip` with argument lists only (T-12-38); no install ran (T-12-SC).

## Self-Check: PASSED

- Files created exist: `scripts/edge_size_probe.py`, `tests/test_edge_size_probe.py`, `native/libpostoffice/src/engine/payload_pin_tests.rs`, `native/libpostoffice/src/engine/golden/` (8 files).
- Commits exist: `edbef6c`, `802b44a`, `f7329bf`, `4eae706`, `a0a0a66`, `1f69c05`, `a9150d3`, `7a030fc`, `ed27cc1`, `6be2438`, `dd854c7`, `fd63897`.
