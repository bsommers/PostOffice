---
phase: "12"
slug: distributed-tracing-context-propagation
status: executed
nyquist_compliant: true
wave_0_complete: true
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
| OTEL-03 | Router ingress/route/egress spans, attrs, no payload | integration | `python -m unittest tests.test_otel_tracing tests.test_trace_router tests.test_trace_tracer` | ✅ passing (12-08 gate) |
| OTEL-03 | Native emits same span set via route_native + trace_end | integration | `python -m unittest tests.test_native_trace` | ✅ passing (21 tests; cargo `engine::route_trace_tests`) |
| OTEL-03 | Python/native span parity | parity | `python -m unittest tests.test_trace_parity` | ✅ passing (18 scenarios, 1 skipped with reason) |
| OTEL-04 | Per-adapter extract/inject (MQTT5, AMQP, Kafka, HTTP, WS) | unit | `python -m unittest tests.test_trace_propagation_plugins tests.test_trace_propagation_http_ws` | ✅ passing |
| OTEL-04 | W3C vector table in both parsers | unit | unittest + `cargo test --lib trace` | ✅ passing (cargo: 236 lib tests after the plan 12-09 pin tests) |
| OTEL-04 | Multi-hop MQTT→Kafka→AMQP one trace ID | integration | `python -m unittest tests.test_trace_multihop` | ✅ passing |
| SC4/SC5 | Absent/malformed traceparent routes+acks; off by default; outage never blocks | unit | `python -m unittest tests.test_otel_tracing tests.test_native_trace tests.test_otel_trace_outage tests.test_trace_config_matrix` | ✅ passing |
| Size gate | Edge size/RSS/throughput | script | `PYTHONPATH=src .venv/bin/python scripts/verify_edge_profile.py` | ✅ passing on rustc 1.88.0 (+110,592 B), 1.90.0 (+117,976 B) and 1.100.1 (+59,152 B), all under the 118,784 B rule and the unchanged 131,072 B limit (plan 12-09 trims, see 12-SIZE.md) |

## Wave 0 Requirements

- [x] `tests/test_otel_tracing.py`, `tests/test_trace_propagation_plugins.py`, `tests/test_native_trace.py`, `tests/test_trace_parity.py`, `tests/test_trace_multihop.py`
- [x] Extend `tests/fakes_otlp_collector.py` with span helpers; `tests/native_otlp_helpers.py`
- [x] Rust `trace.rs` unit tests; edge size stub measurement
- [x] Update `tests/test_phase1_idl_contracts.py` symbol list and `include/postoffice.h` for `po_engine_trace_end`; parity for `signal="traces"`

## Manual-Only Verifications

All phase behaviors have automated verification.

## Validation Sign-Off

- [x] All tasks have automated verify or Wave 0 dependencies
- [x] No 3 consecutive tasks without automated verify
- [x] Wave 0 covers all MISSING references
- [x] No watch-mode flags
- [x] `nyquist_compliant: true` set in frontmatter (every row passes, including the size gate on 1.88.0, 1.90.0 and 1.100.1 after plan 12-09)

**Approval:** approved after plan 12-09 (size gate trimmed to +110,592 B on 1.88.0, +117,976 B on 1.90.0 and +59,152 B on 1.100.1 with limits, baseline, script and Cargo files unchanged; Rust 236 lib + 5 fuzz tests pass; see 12-SIZE.md)
