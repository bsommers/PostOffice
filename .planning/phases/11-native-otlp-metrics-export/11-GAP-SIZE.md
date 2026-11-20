# Phase 11 Gap Closure: Edge libpostoffice.so size gate

**Status:** complete. The edge size gate passes without raising limits.

## Problem

After plan 11-08, the stripped edge `libpostoffice.so` was 1102360 B against the baseline of
938520 B (`docs/benchmarks/edge_size_baseline.json`). That is +163840 B, which is over the
+131072 B per-artifact limit. The worker was fine at +12288 B.

## Method

I rebuilt the baseline commit (`7bb482b`) and the current tree with
`--no-default-features --features edge`, stripped both, and diffed per-symbol sizes from `nm -S`.
The baseline rebuild reproduced 938520 B exactly. Of the roughly +163 KiB growth, the OTLP
module accounted for about 59 KiB directly. The rest was std and core code it pulled in.

| Source of growth | Approx. bytes |
|---|---|
| `core::slice::sort::stable` instantiations (3 new `sort_by` calls on attribute lists) | ~16 KiB |
| `std::sync::mpsc` / `mpmc` channel flavors (the stop channel) | ~10 KiB |
| `str::to_lowercase` plus the Unicode case tables | ~5 KiB |

## Changes (no dependency, limit, baseline, gate or behavior changes)

- **`otlp/mod.rs`:** the `mpsc` stop channel is now a `Mutex<bool>` + `Condvar` stop flag.
  - `StopFlag` has `is_stopped`, `signal`, and a timed `wait_stopped`.
  - `StopToken` signals on drop.
  - Semantics are the same: dropping the handle token or calling `stop()` wakes the worker's
    wait at once, including a long backoff, and the stop check between sends still works.
- **`otlp/mod.rs`, `encode.rs`, `config.rs`:** `sort_by` on short attribute lists now uses a
  small stable insertion sort, `sort_stable_by`. The ordering is identical, including for equal
  keys, so the emitted JSON is unchanged.
- **`otlp/config.rs`:** the protocol value uses `to_ascii_lowercase` instead of Unicode
  `to_lowercase`. The recognised values (`grpc`, `http/protobuf`, `http/json`) are ASCII.
- **`Cargo.toml` and `Cargo.lock`:** unchanged. There are no profile changes and `panic = "unwind"`
  is kept.

## Measured result

Stripped edge artifacts, from `scripts/verify_edge_profile.py`:

| Artifact | Baseline | Before | After | Delta before | Delta after | Limit |
|---|---|---|---|---|---|---|
| `libpostoffice.so` | 938520 | 1102360 | 1036824 | +163840 | **+98304** | +131072 |
| `postoffice-worker` | 615064 | 627352 | 619160 | +12288 | +4096 | +131072 and absolute < 1048576 |

The `libpostoffice.so` delta is 65 KiB smaller. It now has 32 KiB of headroom under the limit and
is below the 120 KiB target.

All gates pass:

- Idle RSS 14.0 MB, limit 64 MB.
- Loaded RSS 34.5 MB, limit 128 MB.
- Throughput above 11k msg/s, minimum 1000.
- Size budget passes.
- `otlp_exercised_gate` passes.

`docs/benchmarks/edge_profile_report.json` is regenerated.

## Verification

- `cargo test --release --lib`: 118 passed. Same result with `--no-default-features --features edge`.
- Full Python suite (`PYTHONPATH=src`, main venv, release `.so` built): 894 tests, OK.
  - `tests/test_edge_packaging.py` runs `verify_edge_profile` against its default target dir
    (`/datanapps/cargo-target/po-target-edge`).
  - A first run failed those two tests because that directory still held the pre-fix edge build.
    Rebuilding it through the verify script fixed them.

## Not done (remaining headroom)

- `BTreeMap::clone` instantiations in `MetricsSnapshot::capture` (~4 KiB).
- `format!`/`to_string` use in `encode.rs` and `transport.rs`.
- A large inlined `encode_otlp_json` (~19 KiB).
