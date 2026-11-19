---
phase: "11"
slug: "native-otlp-metrics-export"
status: draft
nyquist_compliant: false
wave_0_complete: false
created: "2026-11-19"
---

# Phase 11 — Validation Strategy

> Per-phase validation contract for feedback sampling during execution. Source: `11-RESEARCH.md` § Validation Architecture.

---

## Test Infrastructure

| Property | Value |
|----------|-------|
| **Framework** | Python `unittest` + Rust built-in `#[test]` (inline `mod tests`) |
| **Config file** | none (`native/libpostoffice/Cargo.toml` for Rust) |
| **Quick run command** | `cargo test --release --manifest-path native/libpostoffice/Cargo.toml --lib otlp` and `PYTHONPATH=src .venv/bin/python -m unittest tests/test_native_otlp_export.py` |
| **Full suite command** | `cargo build --release --manifest-path native/libpostoffice/Cargo.toml && cargo test --release --manifest-path native/libpostoffice/Cargo.toml && PYTHONPATH=src .venv/bin/python -m unittest discover tests/` plus `python scripts/verify_edge_profile.py` |
| **Estimated runtime** | ~120 seconds |

Note: use `CARGO_TARGET_DIR=/datanapps/cargo-target/<name>` and a writable `TMPDIR` (never `/tmp`).

---

## Sampling Rate

- **After every task commit:** quick run command
- **After every plan wave:** full suite command
- **Before `/gsd-verify-work`:** full suite green + `verify_edge_profile.py` pass
- **Max feedback latency:** 120 seconds

---

## Per-Task Verification Map

| Behavior | Requirement | Test Type | Automated Command | File Exists | Status |
|----------|-------------|-----------|-------------------|-------------|--------|
| Config parsing parity | OTEL-02 | Rust unit | `cargo test --release --lib otlp::tests::config` | ❌ W0 | ⬜ pending |
| Encoder shape (names, kinds, temporality 2, bounds, int64 strings) | OTEL-02 | Rust unit | `cargo test --release --lib otlp::tests::encode` | ❌ W0 | ⬜ pending |
| Native vs Python payload shape parity | OTEL-02 | Python integ | `unittest tests.test_native_otlp_export.ParityTests` | ❌ W0 | ⬜ pending |
| Off by default, disabled, https refused | OTEL-02 | Python integ | `unittest tests.test_native_otlp_export.OffByDefaultTests` | ❌ W0 | ⬜ pending |
| Collector down/500/503/slow: routing + acks unaffected | OTEL-02 | Python integ | `unittest tests.test_native_otlp_export.OutageSafetyTests` | ❌ W0 | ⬜ pending |
| Bounded drop-oldest queue (count + 16 MiB), retry classes, recovery | OTEL-02 | Rust unit | `cargo test --release --lib otlp::tests::pipeline` | ❌ W0 | ⬜ pending |
| Prompt stop, restart, start/stop C ABI without metrics server | OTEL-02 | Python + Rust | `unittest tests.test_native_otlp_export.LifecycleTests` | ❌ W0 | ⬜ pending |
| Hostile config/responses never panic | OTEL-02 | Rust unit | `cargo test --release --lib otlp::tests::hostile` | ❌ W0 | ⬜ pending |
| No new deps; stripped-size + RSS budgets | OTEL-02 | script | `git diff --exit-code native/libpostoffice/Cargo.toml native/libpostoffice/Cargo.lock`; `python scripts/verify_edge_profile.py` | partial (size gate W0) | ⬜ pending |

*Status: ⬜ pending · ✅ green · ❌ red · ⚠️ flaky*

---

## Wave 0 Requirements

- [ ] `native/libpostoffice/src/otlp.rs` with inline test module (config, encode, pipeline, hostile)
- [ ] `tests/test_native_otlp_export.py` (parity, off-by-default, outage, lifecycle)
- [ ] OTLP shape differ in `src/postoffice/metrics_parity.py` (+ unit tests)
- [ ] Stripped-size gate in `scripts/verify_edge_profile.py`, baseline recorded before first Rust change

---

## Manual-Only Verifications

All phase behaviors have automated verification.

---

## Validation Sign-Off

- [ ] All tasks have `<automated>` verify or Wave 0 dependencies
- [ ] Sampling continuity: no 3 consecutive tasks without automated verify
- [ ] Wave 0 covers all MISSING references
- [ ] No watch-mode flags
- [ ] Feedback latency < 120s
- [ ] `nyquist_compliant: true` set in frontmatter

**Approval:** pending
