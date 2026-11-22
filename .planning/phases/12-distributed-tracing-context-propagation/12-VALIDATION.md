---
phase: "12"
slug: distributed-tracing-context-propagation
status: draft
nyquist_compliant: false
wave_0_complete: false
created: "2026-11-21"
---

# Phase 12 — Validation Strategy

## Test Infrastructure

| Property | Value |
|----------|-------|
| **Framework** | Python `unittest` + Rust `#[test]` |
| **Config file** | none (`native/libpostoffice/Cargo.toml`) |
| **Quick run command** | `PYTHONPATH=src .venv/bin/python -m unittest tests.test_otel_tracing tests.test_trace_propagation_plugins` and `CARGO_TARGET_DIR=/datanapps/cargo-target/po12-q cargo test --release --manifest-path native/libpostoffice/Cargo.toml --lib trace` |
| **Full suite command** | `cargo test --release --manifest-path native/libpostoffice/Cargo.toml && cargo build --release --manifest-path native/libpostoffice/Cargo.toml && PYTHONPATH=src .venv/bin/python scripts/verify_edge_profile.py && PYTHONPATH=src .venv/bin/python -m unittest discover tests/` |
| **Estimated runtime** | ~120 seconds |

## Sampling Rate

- **After every task commit:** quick run command for the touched engine
- **After every plan wave:** full suite command
- **Before `/gsd-verify-work`:** full suite green and `verify_edge_profile.py` passing
- **Max feedback latency:** 120 seconds

## Per-Task Verification Map

| Requirement | Behavior | Test Type | Automated Command | File Exists |
|-------------|----------|-----------|-------------------|-------------|
| OTEL-03 | Router ingress/route/egress spans, attrs, no payload | integration | `python -m unittest tests.test_otel_tracing` | ❌ W0 |
| OTEL-03 | Native emits same span set via route_native + trace_end | integration | `python -m unittest tests.test_native_trace` | ❌ W0 |
| OTEL-03 | Python/native span parity | parity | `python -m unittest tests.test_trace_parity` | ❌ W0 |
| OTEL-04 | Per-adapter extract/inject (MQTT5, AMQP, Kafka, HTTP, WS) | unit | `python -m unittest tests.test_trace_propagation_plugins` | ❌ W0 |
| OTEL-04 | W3C vector table in both parsers | unit | unittest + `cargo test --lib trace` | ❌ W0 |
| OTEL-04 | Multi-hop MQTT→Kafka→AMQP one trace ID | integration | `python -m unittest tests.test_trace_multihop` | ❌ W0 |
| SC4/SC5 | Absent/malformed traceparent routes+acks; off by default; outage never blocks | unit | `python -m unittest tests.test_otel_tracing tests.test_native_trace` | ❌ W0 |
| Size gate | Edge size/RSS/throughput | script | `PYTHONPATH=src .venv/bin/python scripts/verify_edge_profile.py` | ✅ |

## Wave 0 Requirements

- [ ] `tests/test_otel_tracing.py`, `tests/test_trace_propagation_plugins.py`, `tests/test_native_trace.py`, `tests/test_trace_parity.py`, `tests/test_trace_multihop.py`
- [ ] Extend `tests/fakes_otlp_collector.py` with span helpers; `tests/native_otlp_helpers.py`
- [ ] Rust `trace.rs` unit tests; edge size stub measurement
- [ ] Update `tests/test_phase1_idl_contracts.py` symbol list and `include/postoffice.h` for `po_engine_trace_end`; parity for `signal="traces"`

## Manual-Only Verifications

All phase behaviors have automated verification.

## Validation Sign-Off

- [ ] All tasks have automated verify or Wave 0 dependencies
- [ ] No 3 consecutive tasks without automated verify
- [ ] Wave 0 covers all MISSING references
- [ ] No watch-mode flags
- [ ] `nyquist_compliant: true` set in frontmatter

**Approval:** pending
