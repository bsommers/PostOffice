---
phase: "09"
slug: native-metrics-parity
status: complete
nyquist_compliant: true
wave_0_complete: true
created: "2026-11-11"
---

# Phase 09 — Validation Strategy

> Source: `## Validation Architecture` in 09-RESEARCH.md. Per-task map filled by the planner; plan 09-04 Task 2 flips statuses and the frontmatter after the final gate.

## Test Infrastructure

| Property | Value |
|----------|-------|
| **Framework** | Python `unittest` (hermetic, mocked; loopback HTTP to the in-process native server) + Rust `cargo test` (std only) |
| **Quick run command** | `cargo test --release --lib --manifest-path native/libpostoffice/Cargo.toml` |
| **Full suite command** | `cargo build --release --manifest-path native/libpostoffice/Cargo.toml && PYTHONPATH=src .venv/bin/python -m unittest discover tests/` |
| **Baseline** | 616 Python tests passing before this phase; plans 09-01..09-03 add at least 38 (7 + 15 + 16) |
| **Stale-library rule** | Every task that edits Rust, and every Python task that scrapes native output, runs `cargo build --release --manifest-path native/libpostoffice/Cargo.toml` first (`get_libpostoffice()` loads a prebuilt `.so` and only builds when it is missing) |

## Sampling Rate

- **After every task commit:** quick run command (rebuild `.so` after any Rust edit) plus the task's own `<automated>` command
- **After every plan wave:** full suite command
- **Before verify-work:** full suite green + `scripts/verify_edge_profile.py` (plan 09-04 Task 2)

## Per-Task Verification Map

| Task ID | Plan | Wave | Requirement | Test Type | Automated Command | Status |
|---------|------|------|-------------|-----------|-------------------|--------|
| 09-01-01 | 01 | 1 | NMET-01 (+ NMET-03 start/stop path) | tracer: Rust unit + Python HTTP scrape | `cargo build --release --manifest-path native/libpostoffice/Cargo.toml && cargo test --release --lib --manifest-path native/libpostoffice/Cargo.toml sender_events && PYTHONPATH=src .venv/bin/python -m unittest tests/test_native_metrics_render.py -v` | passed (exit 0) |
| 09-01-02 | 01 | 1 | NMET-02 | Rust unit (histogram, gauge, wrapper, cap, escaping) | `cargo build --release --manifest-path native/libpostoffice/Cargo.toml && cargo test --release --lib --manifest-path native/libpostoffice/Cargo.toml` | passed (exit 0) |
| 09-01-03 | 01 | 1 | NMET-02 | Python ctypes + HTTP scrape, bucket identity with Python | `cargo build --release --manifest-path native/libpostoffice/Cargo.toml && PYTHONPATH=src .venv/bin/python -m unittest tests/test_native_metrics_render.py tests/test_phase3_native_worker_core.py tests/test_phase4_operational_parity.py tests/test_metrics.py -v` | passed (exit 0) |
| 09-02-01 | 02 | 2 | NMET-03 | Python loopback lifecycle (start/stop/reset/bind failure) | `cargo build --release --manifest-path native/libpostoffice/Cargo.toml && PYTHONPATH=src .venv/bin/python -m unittest tests/test_native_metrics_lifecycle.py tests/test_postoffice.py tests/test_security_hardening.py tests/test_p0_hardening.py tests/test_phase5_consolidation.py -v` | passed (exit 0) |
| 09-02-02 | 02 | 2 | NMET-03 | Python loopback (set_metrics_port move, restore on failure) | `cargo build --release --manifest-path native/libpostoffice/Cargo.toml && PYTHONPATH=src .venv/bin/python -m unittest tests/test_native_metrics_lifecycle.py tests/test_postoffice.py tests/test_security_hardening.py tests/test_p0_hardening.py -v` | passed (exit 0) |
| 09-03-01 | 03 | 2 | NMET-04 | Python unit (shape helper, negative cases, traffic-free real engines) | `cargo build --release --manifest-path native/libpostoffice/Cargo.toml && PYTHONPATH=src .venv/bin/python -m unittest tests/test_native_metrics_parity.py -v` | passed (exit 0) |
| 09-03-02 | 03 | 2 | NMET-04 (+ NMET-01 label parity) | Python scenario parity + ShadowHarness divergence | `cargo build --release --manifest-path native/libpostoffice/Cargo.toml && PYTHONPATH=src .venv/bin/python -m unittest tests/test_native_metrics_parity.py tests/test_phase3_shadow_mode.py tests/test_route_filtering.py tests/test_live_soak_harness.py tests/test_conformance.py -v` | passed (exit 0) |
| 09-04-01 | 04 | 3 | NMET-01..04 (docs) | grep gates with baseline 0 | `for p in 'native_metrics_port' 'diff_metric_shapes' 'metrics_diffs' 'route_native' 'use_native_engine=True' 'cargo build --release'; do grep -q -- "$p" docs/user-guide/observability-and-dlq.md \|\| exit 1; done` (plus CHANGELOG checks in the plan) | passed (exit 0) |
| 09-04-02 | 04 | 3 | NMET-01..04 (phase gate) | full suite + cargo test + edge profile | see plan 09-04 Task 2 `<automated>` | passed (exit 0) |

## Success Criteria Coverage

| Roadmap SC | Covered by |
|------------|-----------|
| SC1 sender_events label parity after native traffic | 09-01-01 (HTTP scrape), 09-03-02 (label-name sets equal to Python) |
| SC2 duration histogram + inflight gauge | 09-01-02 (Rust: rise to 1.0 and return to 0.0, buckets, +Inf = count), 09-01-03 (ctypes/HTTP, bucket identity with Python) |
| SC3 server lifecycle and `set_metrics_port` (D-03: start(), not constructor) | 09-02-01, 09-02-02 |
| SC4 parity check fails on divergence, passes on shipped build | 09-03-01, 09-03-02 |

## Wave 0 Requirements

- [x] Parity helper that drops Python `*_created` families and compares name/type (and label-name sets where both sides have samples) — created RED-first in 09-03-01 (`src/postoffice/metrics_parity.py`, `tests/test_native_metrics_parity.py`)
- [x] Every new test file is created RED-first inside its own task (TDD), so no separate scaffold plan is needed: `tests/test_native_metrics_render.py` (09-01-01), `tests/test_native_metrics_lifecycle.py` (09-02-01), `tests/test_native_metrics_parity.py` (09-03-01); Rust unit tests live in `engine.rs` `mod tests` (09-01-01, 09-01-02)

## Manual-Only Verifications

None. All behavior is verified by hermetic automated tests (loopback sockets only, no external brokers).
