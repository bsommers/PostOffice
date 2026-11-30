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
