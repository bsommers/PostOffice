---
phase: "11"
slug: "native-otlp-metrics-export"
status: draft
nyquist_compliant: true
wave_0_complete: false
created: "2026-11-19"
---

# Phase 11 — Validation Strategy

> Per-phase validation contract for feedback sampling during execution. Source: `11-RESEARCH.md` § Validation Architecture, mapped to plans 11-01..11-08.

---

## Test Infrastructure

| Property | Value |
|----------|-------|
| **Framework** | Python `unittest` + Rust built-in `#[test]` (inline `mod tests`) |
| **Config file** | none (`native/libpostoffice/Cargo.toml` for Rust) |
| **Quick run command** | `CARGO_TARGET_DIR=/datanapps/cargo-target/po11-<plan> cargo test --release --manifest-path native/libpostoffice/Cargo.toml --lib otlp` and `cargo build --release --manifest-path native/libpostoffice/Cargo.toml && PYTHONPATH=src .venv/bin/python -m unittest tests/test_native_otlp_export.py` |
| **Full suite command** | `cargo test --release --manifest-path native/libpostoffice/Cargo.toml && cargo build --release --manifest-path native/libpostoffice/Cargo.toml && PYTHONPATH=src .venv/bin/python scripts/verify_edge_profile.py && PYTHONPATH=src .venv/bin/python -m unittest discover tests/` |
| **Estimated runtime** | ~120 seconds |

Note: export a writable `TMPDIR` (for example `/datanapps/claude-tmp/po-tmp`) and use `CARGO_TARGET_DIR=/datanapps/cargo-target/<name>` for cargo tests and edge builds, never `/tmp`. Python loads `native/libpostoffice/target/release/libpostoffice.so`, so the default-target `cargo build --release` must follow every Rust edit before Python tests run.

---

## Sampling Rate

- **After every task commit:** quick run command
- **After every plan wave:** full suite command
- **Before `/gsd-verify-work`:** full suite green + `verify_edge_profile.py` pass
- **Max feedback latency:** 120 seconds

---

## Per-Task Verification Map

| Behavior | Requirement | Plan / Task | Test Type | Automated Command | File Exists | Status |
|----------|-------------|-------------|-----------|-------------------|-------------|--------|
| Tracer: native counter reaches loopback collector | OTEL-02 | 11-01 T1 | Python integ | `unittest tests/test_native_otlp_export.py` (`TracerEndToEndTests`) | ❌ W1 | ⬜ pending |
| Off by default, idempotent start/stop, prompt stop, dropped family lazy | OTEL-02 | 11-01 T2 | Python + Rust | `unittest tests/test_native_otlp_export.py` (`LifecycleTests`), `cargo test --lib otlp::tests` | ❌ W1 | ⬜ pending |
| Stripped-size gate and pre-change baseline | OTEL-02 | 11-02 T1-T2 | Python unit + script | `unittest tests/test_edge_size_gate.py tests/test_edge_packaging.py` | ❌ W1 | ⬜ pending |
| Config matrix parity (endpoint, https refused, kv lists, redaction, hostile) | OTEL-02 | 11-03 T1-T2 | Rust unit | `cargo test --lib otlp::config` | ❌ W2 | ⬜ pending |
| Encoder shape (names, kinds, temporality 2, bounds, int64 strings, valid JSON) | OTEL-02 | 11-04 T1-T2 | Rust unit | `cargo test --lib otlp::encode` | ❌ W2 | ⬜ pending |
| Bounded queue (count + 16 MiB), backoff, Retry-After, HTTP client, retry/drop classes, recovery | OTEL-02 | 11-05 T1-T3 | Rust unit | `cargo test --lib otlp::transport`, `cargo test --lib otlp::tests` | ❌ W2 | ⬜ pending |
| C ABI start/stop without metrics server; PostOffice native wiring | OTEL-02 | 11-06 T1-T2 | Python integ | `unittest tests/test_native_otlp_facade.py tests/test_otel_lifecycle.py` | ❌ W2 | ⬜ pending |
| OTLP shape differ; Python-vs-native payload parity; cross-engine config matrix | OTEL-02 | 11-07 T1-T2 | Python integ | `unittest tests/test_native_otlp_parity.py` | ❌ W3 | ⬜ pending |
| Collector down/500/503/slow/stuck: routing + acks unaffected, drops counted, recovery | OTEL-02 | 11-07 T3 | Python integ | `unittest tests/test_native_otlp_outage.py` | ❌ W3 | ⬜ pending |
| Docs, changelog, exporter-exercising edge child, regenerated report, no new deps | OTEL-02 | 11-08 T1-T2 | script + git | `python scripts/verify_edge_profile.py`; `git diff --exit-code native/libpostoffice/Cargo.toml native/libpostoffice/Cargo.lock` | ❌ W4 | ⬜ pending |

*Status: ⬜ pending · ✅ green · ❌ red · ⚠️ flaky*

---

## Wave 0 Requirements

Each test file is created red-first inside its owning task (TDD), so no separate Wave 0 plan exists:

- [ ] `native/libpostoffice/src/otlp/` module with inline test modules (11-01, 11-03, 11-04, 11-05)
- [ ] `tests/test_native_otlp_export.py`, `tests/native_otlp_helpers.py` (11-01)
- [ ] `tests/test_native_otlp_facade.py` (11-06)
- [ ] OTLP shape differ in `src/postoffice/metrics_parity.py` + `tests/test_native_otlp_parity.py` (11-07)
- [ ] `tests/test_native_otlp_outage.py` (11-07)
- [ ] Stripped-size gate in `scripts/verify_edge_profile.py` + `docs/benchmarks/edge_size_baseline.json` recorded from commit 7bb482b (11-02)

---

## Manual-Only Verifications

All phase behaviors have automated verification.

---

## Validation Sign-Off

- [x] All tasks have `<automated>` verify
- [x] Sampling continuity: no 3 consecutive tasks without automated verify
- [x] Wave 0 covered by red-first test creation inside each owning task
- [x] No watch-mode flags
- [ ] Feedback latency < 120s (the full phase gate in 11-08 is the exception)
- [x] `nyquist_compliant: true` set in frontmatter

**Approval:** pending
