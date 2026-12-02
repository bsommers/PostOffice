# Phase 12 Edge Size Measurement (plan 12-02, Task 3)

**Measured:** 2026-11-30, after the native tracing core, encoder, traces config and shared worker
were reachable from `Engine::start_otlp_exporter` and before any `route_inner`, C ABI or
Prometheus change (plans 12-05 and 12-06).

**Method:** `scripts/verify_edge_profile.py --output <scratch>` with
`CARGO_TARGET_DIR=/datanapps/cargo-target/po12-02-edge` (report written to
`/datanapps/claude-tmp/po-tmp/po12-02-edge-report.json`; the tracked
`docs/benchmarks/edge_profile_report.json` was not touched). The comparison build of the plan base
commit `4992e3a` used the same script, the same toolchain and
`CARGO_TARGET_DIR=/datanapps/cargo-target/po12-02-edge-base`.

**Toolchain note:** this machine builds with `rustc 1.100.1`; `docs/benchmarks/edge_size_baseline.json`
was recorded with `rustc 1.89.0`. The baseline was deliberately not re-recorded (planning D-09), so the
absolute deltas below are against the 1.89.0 baseline bytes. The base-commit run on the same
toolchain isolates what this plan itself costs.

## Result

| Quantity | Value |
|----------|-------|
| `libpostoffice.so` stripped | 1,002,968 B |
| worker binary stripped | 581,096 B (limit 1,048,576 B) |
| `lib_delta_bytes` | **+64,448 B** (size_budget.lib_delta_bytes) |
| `worker_delta_bytes` | -33,968 B |
| `delta_limit_bytes` | 131,072 B |
| headroom to the limit | 66,624 B |
| plan rule | `lib_delta_bytes <= 118,784` (reserve of at least 12,288 B for plans 12-05 and 12-06) |
| rule met | yes (54,336 B of slack under the rule, 66,624 B of real headroom) |
| every verify_edge_profile gate | passed (`all_gates_passed: true`, OTLP exporter exercised: true) |

Same-toolchain comparison:

| Build | `lib_delta_bytes` | `libpostoffice.so` stripped |
|-------|-------------------|-----------------------------|
| plan base `4992e3a` (Phase 11 closed) | +41,288 B | 979,808 B |
| after plan 12-02 | +64,448 B | 1,002,968 B |
| cost of this plan | **+23,160 B** | |

The tracked report at the base commit records `lib_delta_bytes` 98,304 under rustc 1.89.0, so on the
recorded toolchain the same plan cost would put the library near 121,464 B, still under the 131,072 B
limit but over the 118,784 B plan rule. The toolchain on this machine is what makes the rule pass; the
gate that matters for the artifact (verify_edge_profile with its own build) passes here. Plan 12-08
regenerates the tracked report; if CI pins rustc 1.89.0 the numbers must be re-checked there before the
phase gate (recorded as a risk, not relaxed).

## Reclaim steps

None were needed: the rule held on first measurement, so no Phase 11 "Not done" item
(`BTreeMap::clone`, `format!` in `encode.rs` and `transport.rs`, large inlined `encode_otlp_json`) was
touched and no limit, baseline, script, `Cargo.toml`, `Cargo.lock` or feature was changed. The new code
avoids `format!`, `to_lowercase`, `sort_by`, `mpsc` and `BTreeMap::clone`; hex and decimal are hand-rolled.

## Largest new or grown symbols (unstripped edge build, `nm -S -C`, new minus base)

Total symbol delta +18,283 B (the rest of the +23,160 B is section and alignment growth).

| Delta B | Symbol |
|---------|--------|
| +5,890 | `otlp::config::parse_signal_tail::{closure#1}` (shared kv list parse, was inside `parse`) |
| +3,945 | `OtlpConfig::parse_traces` |
| +3,530 | `otlp::trace::encode_trace_batch` |
| +3,195 | `otlp::config::parse_signal_tail` |
| +2,304 | `otlp::config::parse_endpoint` (now takes the signal name) |
| +2,095 | `ExporterHandle::spawn_worker` (parameterized worker, inlines start) |
| +1,762 | `Engine::start_otlp_exporter` (both exporters from one lookup) |
| +1,531 | `TraceRecorder::drain` |
| +1,484 | `otlp::trace::push_u64` |
| -5,890 / -5,713 | `OtlpConfig::parse` and its closure (moved into `parse_signal_tail`) |
| -2,675 | `ExporterHandle::start` |

Future trim targets if plans 12-05 and 12-06 push toward the limit: `push_u64` (use a shared decimal
helper with `encode.rs`), the duplicated `kv` closure instantiation, and `parse_endpoint`'s two
`format!` sites.

## Decision

Rule met; plans 12-05 and 12-06 may proceed. No escalation required.

---

# After plan 12-05 (recorded in 12-05-SUMMARY.md)

`lib_delta_bytes` +89,152 B (`libpostoffice.so` stripped 1,027,672 B); the plan 12-05 route hooks cost +24,704 B.

# After plan 12-06 (C ABI `po_engine_trace_end`, ctypes binding and facade; engine wiring all reachable)

**Measured:** 2026-12-01, with everything native reachable: engine hooks, the `trace` key, the traces
dropped family and the new ABI function.

**Method:** `scripts/verify_edge_profile.py --output /datanapps/claude-tmp/po-tmp/po12-06-edge-report.json`
with `CARGO_TARGET_DIR=/datanapps/cargo-target/po12-06-edge` (the tracked
`docs/benchmarks/edge_profile_report.json`, the baseline JSON, the script, `Cargo.toml` and `Cargo.lock`
were not touched). Same toolchain caveat as above: this machine builds with `rustc 1.100.1`, the baseline
was recorded with `rustc 1.89.0`; plan 12-08 must re-measure on the pinned toolchain before the phase gate.

| Quantity | After 12-02 | After 12-05 | After 12-06 |
|----------|-------------|-------------|-------------|
| `libpostoffice.so` stripped | 1,002,968 B | 1,027,672 B | 1,030,288 B |
| `lib_delta_bytes` | +64,448 B | +89,152 B | **+91,768 B** |
| worker stripped | 581,096 B | 581,720 B | 581,800 B |
| `worker_delta_bytes` | -33,968 B | n/a | -33,264 B |
| plan rule `lib_delta_bytes <= 118,784` | met | met | met (27,016 B of slack) |
| hard limit 131,072 B | 66,624 B headroom | 41,920 B headroom | 39,304 B headroom |

This plan cost +2,616 B (the function, `catch_unwind` wrapper and a poison-tolerant lock).

| Gate | Result |
|------|--------|
| `size_gate` (`lib_delta_bytes` <= 131,072; worker <= 1,048,576) | passed |
| `idle_rss_gate` | passed (13.8 MB, limit 64 MB) |
| `loaded_rss_gate` | passed (37.36 MB, limit 128 MB) |
| `throughput_gate` | passed (7,375.4 msg/s, target >= 1,000) |
| `otlp_exercised_gate` | passed |
| `all_gates_passed` | true |

No reclaim step was needed, so nothing was trimmed and no limit, baseline, script, report, Cargo file,
feature or profile was changed. Remaining trim candidates, if a later plan needs bytes (the two sibling
plans left in the phase are 12-07 tests and 12-08 docs, so none are expected): the `route_core` hook
closures, `push_u64` shared with `encode.rs`, the duplicated `kv` closure.

## Decision

Rule met; no escalation required. Plan 12-08 re-measures on the pinned toolchain and regenerates the
tracked report.

---

# Phase gate re-measurement on installed pinned-style toolchains (plan 12-08)

**Measured:** 2026-12-02 on the final phase code (HEAD `7bc5529` plus the 12-08 docs). The recorded
baseline `docs/benchmarks/edge_size_baseline.json` used `rustc 1.89.0`; that toolchain is not installed
on this machine and was not downloaded. 1.88.0 and 1.90.0 bracket it, so both were measured, plus the
default stable toolchain, and the Phase 11 closing commit `4992e3a` was measured on the same toolchains
(`git archive` copy built in a scratch directory) to isolate what Phase 12 costs on each.

**Method:** `RUSTUP_TOOLCHAIN=<v> CARGO_TARGET_DIR=/datanapps/cargo-target/po12-08-edge[-base]-<v>
scripts/verify_edge_profile.py --output /datanapps/claude-tmp/po-tmp/po12-08-edge[-base]-report-<v>.json`
(private target directories; the shared `/datanapps/cargo-target/po-target-edge` was not touched; the tracked
`docs/benchmarks/edge_profile_report.json` was not regenerated, see Decision).

| Toolchain | Phase 11 close `4992e3a` lib delta | Phase 12 final lib delta | Phase 12 cost | Rule `<= 118,784` | Hard limit `<= 131,072` | verify_edge_profile |
|-----------|-----------------------------------|--------------------------|---------------|-------------------|-------------------------|---------------------|
| rustc 1.88.0 | +90,112 B | **+147,456 B** | +57,344 B | FAIL (+28,672 B over) | FAIL (+16,384 B over) | `all_gates_passed: false` |
| rustc 1.90.0 | +96,408 B | **+150,000 B** | +53,592 B | FAIL (+31,216 B over) | FAIL (+18,928 B over) | `all_gates_passed: false` |
| rustc 1.100.1 (stable, default) | +41,288 B | **+91,768 B** | +50,480 B | met (27,016 B slack) | met (39,304 B headroom) | `all_gates_passed: true` |

(`libpostoffice.so` stripped: 1,085,976 B on 1.88.0, 1,088,520 B on 1.90.0, 1,030,288 B on 1.100.1.
Baseline 938,520 B. The tracked report committed with Phase 11 recorded +98,304 B under rustc 1.89.0 for the
Phase 11 code, which agrees with the 1.88.0 and 1.90.0 base numbers.)

Every other gate passed on every toolchain: worker stripped 610,968 B (1.88.0), 629,688 B (1.90.0) and
581,800 B (1.100.1), all under 1,048,576 B; idle RSS 13.84, 14.03 and 13.79 MB (limit 64 MB); loaded RSS
37.41, 37.47 and 37.41 MB (limit 128 MB); throughput 10,715, 10,653 and 11,434 msg/s (target 1,000);
`otlp_exercised_gate` true. The only failing gate is the library size gate, and only on the older toolchains.

## Conclusion

Phase 12 adds roughly 50 to 57 KB to the stripped library on every toolchain. The old toolchains are about
57 KB larger than 1.100.1 for the same code, which is why the earlier plan gates (all on 1.100.1) passed with
27 KB of slack to the rule while the same code is 16 to 19 KB over the hard limit on 1.88.0 and 1.90.0. The
rule, the limit, the baseline, the script, `Cargo.toml`, `Cargo.lock` and every cargo feature are unchanged.

## Decision (blocker, escalated per planning D-09)

Plan 12-08 does not relax or work around the gate. It returns this as an architectural decision for the user:

1. Re-record the baseline (and decide the pinned toolchain) on a toolchain such as 1.100.1; the delta limit
   then keeps meaning "growth on the same compiler". This is a baseline change and needs approval.
2. Keep the 1.89.0-era baseline and trim roughly 19 KB on 1.90.0 (about 16 KB on 1.88.0) from the library, for
   example the candidates already named above (`route_core` hook closures, `push_u64` shared with `encode.rs`,
   the duplicated `kv` closure, `parse_endpoint`'s `format!` sites). This needs a follow-up plan.
3. Take tracing out of the edge profile behind a cargo feature (changes the "no cargo feature" decision).

Not done by this plan: regenerating the tracked `docs/benchmarks/edge_profile_report.json` (it does not record
its toolchain, and a 1.100.1 report would show a smaller delta than Phase 11 recorded, which would mislead).
The scratch report from the default toolchain is `/datanapps/claude-tmp/po-tmp/po12-08-edge-report-1.100.1.json`;
regenerate with `CARGO_TARGET_DIR=<private dir> PYTHONPATH=src .venv/bin/python scripts/verify_edge_profile.py`
once the toolchain decision is made.

---

# Plan 12-09 baseline and attribution (gap closure for the 12-08 decision, option 2)

**Decision being executed:** on 2026-12-02 the user chose option 2 of the 12-08 decision: trim the library, change no
limit, baseline, script, `Cargo.toml`, `Cargo.lock` or cargo feature, and keep tracing in the edge build.

**Tool:** `scripts/edge_size_probe.py` (new, hermetic tests in `tests/test_edge_size_probe.py`). It builds the edge profile with
`cargo +<toolchain>`, strips with the gate's own `measure_file_sizes`, reads the baseline with the gate's own
`load_size_baseline` and reports `lib_delta_bytes`, the distance to the 118,784 B rule and the 131,072 B limit, and `.text`.
It never gates, never falls back to another library and builds into `/datanapps/cargo-target/po12-09-<tag>-<toolchain>`.

```
export TMPDIR=/datanapps/claude-tmp/po-tmp
PYTHONPATH=src .venv/bin/python scripts/edge_size_probe.py measure --toolchains 1.88.0 1.90.0 \
    --label base --tag work --json-out $TMPDIR/po12-09-base.json --symbols-dir $TMPDIR/po12-09-symbols
git archive 4992e3a native/libpostoffice | tar -x -C $TMPDIR/po12-09-p11src
PYTHONPATH=src .venv/bin/python scripts/edge_size_probe.py measure --toolchains 1.90.0 --label p11 --tag base \
    --manifest-path $TMPDIR/po12-09-p11src/native/libpostoffice/Cargo.toml --symbols-dir $TMPDIR/po12-09-symbols
PYTHONPATH=src .venv/bin/python scripts/edge_size_probe.py diff $TMPDIR/po12-09-symbols/p11-1.90.0.tsv \
    $TMPDIR/po12-09-symbols/base-1.90.0.tsv --top 30
```

## Calibration against plan 12-08 (tree not yet trimmed, HEAD `41d5685`)

| Toolchain | stripped | `lib_delta_bytes` | over rule (118,784) | over limit (131,072) | `.text` |
|-----------|----------|-------------------|---------------------|----------------------|---------|
| rustc 1.88.0 | 1,085,976 B | +147,456 B | 28,672 B | 16,384 B | 816,063 B |
| rustc 1.90.0 | 1,088,520 B | +150,000 B | 31,216 B | 18,928 B | 821,521 B |

This reproduces the 12-08 numbers exactly. The Phase 11 close `4992e3a` on 1.90.0 measures +96,408 B (`.text` 778,513 B),
also as in 12-08. Quantization: on 1.88.0 the stripped size moves in 4,096 B steps (always 536 mod 4,096, like the
baseline), so the rule is 29 steps; sub-step progress is only visible in `.text`. 1.90.0 is not quantized.

## Attribution: largest symbols today (1.90.0, unstripped `nm -S -C`)

`encode_otlp_json` 20,055; std `quicksort` 17,140; `route_core` 16,886; std gimli `Cache::with_global` 16,314 and
`OnceCell::try_init` 15,605 and `Context::new` 12,882 and `drift::sort` 10,756 (std backtrace and sort code, not removable
without `panic=abort` or build-std, both Cargo or profile changes); `RawTable::reserve_rehash` 10,672;
`apply_validated_action` 10,644; `BTreeMap Entry::or_insert` 10,167; `Firewall::from_json_str` 9,991;
`render_prometheus` 9,590; `sender_report` 7,799; `converge_from_redis` 7,560; `http_post` 6,774;
`CodecRegistry::serialize` 6,614; `deserialize` 6,464; `Rule::check` 6,367; `BudgetedDlq::admit` 6,227;
`parse_signal_tail` closure 5,940; `observe_duration` 5,912.

## Attribution: growth since Phase 11 (1.90.0, `diff` of the two dumps; total symbol delta +42,993 B)

`route_core` +16,886 (it replaces `route_inner` -13,387, so the net hook cost is about 3.5 KB), `parse_signal_tail` closure
+5,940 (replaces `OtlpConfig::parse` closure -5,940), `parse_traces` +4,443, `encode_trace_batch` +3,601,
`parse_signal_tail` +3,165, `parse_endpoint` +3,068, `start_otlp_exporter` +2,291, `spawn_worker` +2,230,
`route` +2,157, `begin_message` +1,881, `drain` +1,541, `push_u64` +1,501, `MessageTrace::finish` +1,440,
`__rust_begin_short_backtrace` +1,439, `start_egress` +1,386, `end_egress` +1,173, `valid_tracestate` +976,
`decode_hex` +975, `route_id` +803, `Mutex<Inner>` drop +785, `RawVec::grow_one` +752, VecDeque drain glue about +2,600
across five symbols, `Worker::with_source` +619, `with_caps` +577, `split_member` +529, `fail_egress` +527.
Section view on 1.90.0 (12-08 measurement): `.text` +43,008 of +53,592 B total growth, `.eh_frame` +4,932,
`.rela.dyn` +1,584, `.gcc_except_table` +1,332, `.rodata` +1,256.

## Candidate ranking (by bytes of code a candidate rewrites, then planner prior)

1. `render_prometheus` (9,590 B, 14 inline `format!` sites): fold behind two non-inlined helpers.
2. `encode_otlp_json` (20,055 B, nine inlined iterate-map-collect chains): point builders per key arity.
3. `route_core` trace hook sites (about 3.5 KB of net hook code): outline into helpers.
4. Sweep: `apply_validated_action`, `sender_report`, `http_post`, `observe_duration` and `record_*` entry code, `route_to_dlq`,
   `MetricsSnapshot::capture`, exporter worker body for both signals, `VecDeque<SpanData>` drain glue.

## Planner scratch results (carried from the plan, to compare with this execution's own numbers)

Incremental, stripped delta 1.90.0 / 1.88.0: start 150,000 / 147,456; `inline(never)` on the four `encode.rs` builders
149,840 / 147,456; two helpers for the four `route_core` hook sites 149,632 / 147,456; `render_prometheus` through two
helpers 142,880 / 135,168; `encode_otlp_json` through two point builders 139,232 / 131,072. Tried, neutral or worse:
`.concat()` for config warnings (+280 B), `push_u64` via `from_utf8` plus outlined `push_hex` (+80 B), folding the three
first-failure DLQ blocks (0 B).

## Plan 12-09 trim log

Every row is one commit; deltas are `lib_delta_bytes` from `scripts/edge_size_probe.py measure` (stripped, same definition as the
gate). Rule is 118,784 B. 1.88.0 moves in 4,096 B steps, so `.text` shows progress inside a step. The planner's scratch estimates are
in the section above; the measured effects are close for the first two trims and better after the sweep found two more std
instantiations (the stable sort and the `BTreeMap` clone and entry code).

| # | Commit | Change | `.text` 1.88.0 / 1.90.0 | Delta 1.88.0 | Delta 1.90.0 |
|---|--------|--------|-------------------------|--------------|--------------|
| 0 | `edbef6c`, `f7329bf` | probe and pin tests (no library change) | 816,063 / 821,521 | +147,456 | +150,000 |
| 1 | `4eae706` | `render_prometheus` through non-inlined `prom_header` and `prom_int`/`prom_head` helpers (14 `format!` sites gone, labels escaped by `write_escaped_str`) | 811,439 / 816,881 | +135,168 | +141,920 |
| 2 | `a0a0a66` | `encode_otlp_json` point builders per key arity | 806,623 / 812,417 | +126,976 | +137,600 |
| 3 | `1f69c05` | metrics written straight into one buffer (no `Vec<String>` plus `join`), numbers through `fmt::Write` | 802,895 / 808,177 | +126,976 | +132,800 |
| 4 | `a9150d3`, `7a030fc` | `sender_report`: index merge sort replaces std `sort_by` (the only non-test user of the std stable sort outside std's own backtrace code) | 797,359 / 803,105 | +118,784 | +127,776 |
| 5 | `ed27cc1` | `MetricsSnapshot` series as flat vectors (no `BTreeMap::clone`), one `points` builder | 793,743 / 799,697 | +114,688 | +125,280 |
| 6 | `6be2438` | trace `push_u64` through `fmt` (1.88.0 not measured alone, inside a 4,096 B step) | n/a / 798,705 | +114,688 | +124,240 |
| 7 | `dd854c7` | one `CounterKey` type for every counter family (shorter keys padded with empty strings, same order): the `BTreeMap` entry, iteration and drop code exists once | 787,775 / 793,665 | **+110,592** | **+117,976** |

Tried and not needed: `#[inline(never)]` on `MetricsRegistry::label` (0 B, it was already out of line, reverted without a commit).
Not attempted, still available if a later change needs bytes: the three `fail_egress` sites and the `start_egress` site of
`route_core` (planner estimate 0.2 KB), `parse_endpoint` and `parse_traces` `format!` sites, exporter worker body per signal,
`apply_validated_action`, `http_post`. Deviation note: trim 4 edits `firewall.rs`, which the plan's file list did not name; it
is the Task 2 sweep (item 4) applied to the largest std instantiation the attribution found, behavior pinned first.

The remaining std overhead on 1.90.0 (about 10 KB more than on 1.88.0) is `OnceCell::try_init`, the thread-info
`set_current_info` and BTreeMap removal code inside std and cannot be reached from this crate; the stable sort that remains in the
dump belongs to std's backtrace symbolization.

## Plan 12-09 final gate (real `scripts/verify_edge_profile.py`, private target directories, HEAD after trim 7)

| Toolchain | `libpostoffice.so` stripped | `lib_delta_bytes` | Slack to rule (118,784) | Headroom to limit (131,072) | worker stripped / delta | idle RSS | loaded RSS | throughput | `otlp_exercised_gate` | `all_gates_passed` |
|-----------|-----------------------------|-------------------|-------------------------|-----------------------------|-------------------------|----------|-----------|------------|-----------------------|--------------------|
| rustc 1.88.0 | 1,049,112 B | +110,592 B | 8,192 B | 20,480 B | 606,872 B / -8,192 B | 14.05 MB | 37.58 MB | 10,823 msg/s | true | true |
| rustc 1.90.0 | 1,056,496 B | +117,976 B | 808 B | 13,096 B | 624,440 B / +9,376 B | 14.05 MB | 37.53 MB | 11,158 msg/s | true | true |
| rustc 1.100.1 (stable) | 997,672 B | +59,152 B | 59,632 B | 71,920 B | 577,112 B / -37,952 B | 13.26 MB | 37.47 MB | 10,761 msg/s | true | true |

The report `libpostoffice_so_stripped_bytes` of each run equals the probe's stripped size for the same toolchain (1,049,112 and
1,056,496), so no run fell back to another library. The limit, the baseline, `scripts/verify_edge_profile.py`, `Cargo.toml`,
`Cargo.lock`, every cargo feature and `requirements.txt` are unchanged (`git diff 7c595bd` is empty for them), and tracing is
still compiled into the edge build with no feature flag.

The tracked `docs/benchmarks/edge_profile_report.json` was regenerated with
`RUSTUP_TOOLCHAIN=1.90.0 scripts/verify_edge_profile.py --output docs/benchmarks/edge_profile_report.json` (the toolchain with the larger
delta). The frozen script does not record its toolchain, so a one-line JSON post-process added the top-level `toolchain` key
(`rustc 1.90.0 (1159e78c4 2025-09-14)`).

## Decision (resolved)

The 12-08 decision is resolved by option 2 (trim, no limit or baseline change, tracing stays in the edge build). Both bracketing
toolchains and the default toolchain pass every gate. The 1.90.0 slack to the 118,784 B plan rule is only 808 B: a later Phase
12 follow-up that adds code to the edge library should re-run `scripts/edge_size_probe.py` on 1.88.0 and 1.90.0 before merging.

---

# Review fixes WR-01, WR-02 and WR-04 (after the 12-REVIEW.md follow-up)

**Measured:** 2026-12-02 with `scripts/edge_size_probe.py measure --toolchains 1.88.0 1.90.0` (private target directories under
`/datanapps/cargo-target/po12-fix-probe`, not the shared `po-target-edge`) and with the real gate,
`RUSTUP_TOOLCHAIN=<v> CARGO_TARGET_DIR=/datanapps/cargo-target/po12-fix-edge-<v> scripts/verify_edge_profile.py --output
/datanapps/claude-tmp/po-tmp/po12-fix-edge-report-<v>.json`. Verification ran in the isolated worktree checkout; the numbers are
reproducible by running the same commands in any checkout of this commit. 1.100.1 was not re-measured (not needed for the rule).

| Step | `lib_delta_bytes` 1.88.0 | `lib_delta_bytes` 1.90.0 |
|------|--------------------------|--------------------------|
| After 12-09 (HEAD `7eb1901`) | +110,592 | +117,976 |
| WR-01 + WR-04 + WR-02 as first written (own code only) | +110,600 | +119,256 (472 B over the 118,784 rule) |
| WR-02 with the open-span close path shared by `end_egress`, reap and eviction (`close_open`) | n/a | +118,760 (24 B slack) |
| plus one `format!` for the https and unsupported-scheme warnings in `parse_endpoint` (text unchanged) | **+110,600** | **+118,416** |

Final: rule `<= 118,784` met on both (8,184 B of slack on 1.88.0 which moves in 4,096 B steps, 368 B on 1.90.0); hard limit 131,072 B met
(20,472 B and 12,656 B of headroom). Stripped library 1,049,120 B (1.88.0) and 1,056,936 B (1.90.0); worker stripped 606,872 B and 624,424 B.
`verify_edge_profile.py` `all_gates_passed: true` on both: idle RSS 14.05 / 14.14 MB, loaded RSS 37.57 / 37.65 MB, throughput 10,518 /
11,032 msg/s, `otlp_exercised_gate` true. The tracked `docs/benchmarks/edge_profile_report.json` was regenerated for 1.90.0 (its lib size
changed) and keeps the `toolchain` key.

Trim made for this follow-up: the https and unsupported-scheme warnings of `parse_endpoint` now share one `format!` (-344 B on 1.90.0).
Slack on 1.90.0 is only 368 B: any further library growth must re-run `scripts/edge_size_probe.py` on 1.88.0 and 1.90.0. Trim candidates
still unused: `fail_egress` and `start_egress` sites in `route_core`, the `parse_traces` and `parse_signal_tail` warning `format!` sites,
exporter worker body per signal, `apply_validated_action`, `http_post`.

