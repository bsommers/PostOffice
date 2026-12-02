---
phase: 12-distributed-tracing-context-propagation
verified: 2026-12-02T00:00:00Z
status: passed
score: 5/5 must-haves verified
behavior_unverified: 0
overrides_applied: 0
---

# Phase 12: Distributed Tracing & Context Propagation Verification Report

**Phase Goal:** A single message's journey through the mesh, across engines and protocol hops, appears as one connected trace with no payload content leaked.
**Verified:** 2026-12-02 (HEAD 33c31d6)
**Status:** passed
**Re-verification:** No, initial verification

## Method

Goal-backward check of the code and a fresh test run, not the SUMMARY claims.

- Ran 9 trace test modules in this session: `test_trace_parity`, `test_trace_multihop`, `test_otel_trace_outage`, `test_native_trace`, `test_trace_config_matrix`, `test_trace_propagation_plugins`, `test_trace_propagation_http_ws`, `test_trace_router`, `test_otel_trace_lifecycle`. Result: **253 tests, OK (skipped=1)**.
- Re-measured edge size with `scripts/edge_size_probe.py measure` on rustc 1.88.0 and 1.90.0. Target dir was `/datanapps/cargo-target/po12-verify`, which is private and not shared.
- Read the Router/tracer/carrier/config/FFI code paths.

## Observable Truths

| # | Success criterion | Status | Evidence |
|---|-------------------|--------|----------|
| 1 | Ingress, route and egress spans in both engines, with route and broker attributes and no payload content | VERIFIED | Python: `src/postoffice/otel/tracing.py` has a fixed `_ATTR_WHITELIST` per span name. `set_attribute` silently drops any key outside it. Only payload size is recorded (`_BODY_SIZE`), never content. `Router` has a `tracer` hook (`router.py:159`, `:595-660`, `:785`) that creates at most one egress span per target. Native: `engine/route_trace_tests.rs`, `otlp/trace.rs` and `po_engine_trace_end` (`lib.rs:1382`). `test_trace_parity` (18 scenarios, 1 skipped) compares the Python and native span sets. `test_trace_parity.py:240-250` asserts that payload secrets do not appear in the exported body. `test_native_trace` also passes. |
| 2 | traceparent extracted from MQTT5 user properties, AMQP headers, Kafka headers, HTTP/WS headers, and injected on egress into the equivalent carrier | VERIFIED | Carrier code exists in `plugins/mqtt_client.py:138,203`, `amqp_client.py:204`, `kafka_client.py:191`, `http_client.py:236` and `websocket_client.py:97,132,153`. `test_trace_propagation_plugins` and `test_trace_propagation_http_ws` pass. Egress sets `publish_kwargs["trace_headers"]` (`router.py:637`). `test_trace_multihop` test A asserts the ingress parent equals the upstream span ID at every hop. |
| 3 | Multi-hop MQTT to Kafka to AMQP gives one trace ID with correct parent/child links | VERIFIED | `test_trace_multihop` A asserts route parent = ingress and egress parent = route within each hop. It also asserts mqtt_in's ingress parent = the original PARENT_ID, kafka_in's ingress parent = mqtt_in's egress, and amqp_in's ingress parent = kafka_in's egress. Test B covers a native middle hop in the same trace. Test D covers an unsampled chain, which exports nothing and keeps flag 00. All pass. |
| 4 | Absent, malformed, or carrier-less ingress starts a new trace and the message is still routed and acked | VERIFIED | Test C in `test_trace_multihop` covers a carrier-less first hop that starts a root, with later hops continuing it. The W3C vector table is shared by the Python and Rust parsers (`test_otel_tracing`, `cargo test --lib trace`). MQTT 3.1.1 has no properties, so it logs at debug level and is not injected (`mqtt_client.py:203`). `test_trace_router` and `test_trace_parity` cover the error-branch spans and the outcome. All pass. |
| 5 | Tracing off by default; a collector outage never blocks or drops routing | VERIFIED | `test_trace_config_matrix` covers the config grid, and `OTEL_TRACES_EXPORTER=none` and a bad sampler fail closed (`otel/config.py:137-200`). Only PostOffice sets `router.tracer`, and only when the traces exporter runs (`router.py:158`). `test_otel_trace_outage` passes for Python and native: collector down, slow, 429/500/503, recovery without restart, prompt `stop()`, a bounded span ring with counted drops, and a non-decreasing dropped counter. |

**Score:** 5/5 truths verified, 0 behavior-unverified.

## Edge Size Budget (OTEL-03 and OTEL-04 gate from the plan rule)

| Toolchain | stripped lib | lib_delta_bytes | vs 118,784 B rule | vs 131,072 B limit |
|-----------|--------------|-----------------|-------------------|--------------------|
| rustc 1.88.0 | 1,049,112 | +110,592 | under | under |
| rustc 1.90.0 | 1,056,496 | +117,976 | under | under |

Both numbers were measured independently in this verification and match the 12-09 and `docs/benchmarks/edge_profile_report.json` figures. The tracked report has `all_gates_passed: true`, `size_budget.passed: true`, and records the rustc 1.90.0 toolchain. 12-SIZE.md records the trim log, and the limit, baseline, script and Cargo files are unchanged by plan 12-09.

## Requirements Coverage

| Requirement | Status | Evidence |
|-------------|--------|----------|
| OTEL-03 (per-message ingress/route/egress spans in both engines, route and broker attributes, no payload) | SATISFIED | Truth 1, plus parity and no-leak tests |
| OTEL-04 (W3C traceparent through MQTT5 user properties, AMQP, Kafka, HTTP/WS) | SATISFIED | Truths 2 to 4 |

No orphaned requirements. REQUIREMENTS.md still shows both as Pending, because the checkbox update is a bookkeeping step outside this verification.

## Anti-Patterns

No TBD/FIXME/XXX debt markers were found in the phase source through the targeted review. The working tree has only the pre-existing uncommitted files (`docs/CHECKPOINT.md`, `.planning/milestone.lock`, `.planning/state.json`).

## Human Verification

None required. The validation file's manual-only list is empty. All criteria have automated evidence that was re-executed. A live-broker collector run is not required by any success criterion.

## Notes (non-blocking)

- One parity scenario is skipped, with a documented reason.
- `12-VALIDATION.md` sign-off and the independent size probe agree.
- ROADMAP.md and REQUIREMENTS.md checkboxes for Phase 12 and OTEL-03/04 are not yet ticked. The orchestrator should update them.

---

_Verified: 2026-12-02_
_Verifier: Claude (gsd-verifier)_
