---
phase: 12-distributed-tracing-context-propagation
plan: 07
subsystem: tracing-cross-engine-verification
tags: [otel, tracing, parity, multihop, outage, config-matrix, shadow-harness]
status: complete
requires:
  - phase: 12-03
    provides: Python tracer hardening and exporter lifecycle
  - phase: 12-04
    provides: trace_headers carriers in the MQTT 5, Kafka, AMQP, HTTP and WebSocket adapters
  - phase: 12-06
    provides: native trace_end ABI, NativeEngine.end_egress, native traces exporter
provides:
  - tests/test_trace_parity.py (18 scenarios, Python Router versus native engine normalized span parity)
  - tests/test_trace_multihop.py (MQTT 5 to Kafka to AMQP to HTTP single-trace relay, native middle hop, carrier-less root, unsampled chain)
  - tests/test_otel_trace_outage.py (20 tests, down, slow, 429, 500, 503, bounded rings, counted drops, recovery, bounded stop in both engines)
  - tests/test_trace_config_matrix.py (33 generated rows plus 2 shape tests, same OTEL_* outcome and collector path on both engines)
  - tests/test_trace_shadow.py (8 tests) and the trace-key normalization in ShadowHarness
affects: [12-08]
tech-stack:
  added: []
  patterns:
    - "Parity rig: one Router (list-sink Tracer) and one NativeEngine (traces exporter to a loopback collector) configured by the same calls; spans normalized to (name, kind, status, reason, attribute items, parent name, trace state, continued) and compared"
    - "Config matrix rows become one generated test method each, evaluated on both engines against a written expectation"
    - "Native exporter thread is counted after traffic, never right after start (the kernel thread name is set a moment after spawn)"
key-files:
  created:
    - tests/test_trace_parity.py
    - tests/test_trace_shadow.py
    - tests/test_trace_multihop.py
    - tests/test_otel_trace_outage.py
    - tests/test_trace_config_matrix.py
  modified:
    - src/postoffice/shadow.py
key-decisions:
  - "ShadowHarness strips exactly trace_headers from each Python egress entry's kwargs (copy) and trace from each native published entry, only for the egress comparison; reported diff values are the stripped ones"
  - "The parity rig drives Router and NativeEngine directly (as ShadowHarness does) instead of PostOffice with mocked ClientRegistry, so each broker keeps a real protocol name on both sides"
  - "always_off / parentbased_always_off / traceidratio arg 0.0 are asserted as 'no new roots, sampled incoming parent still recorded' (C5: every sampler variant stays parent-based), not 'nothing exported'"
metrics:
  duration: "about 70 minutes"
  completed: 2026-12-02
requirements: [OTEL-03, OTEL-04]
estimate: {tokens: 65000, tasks: 3}
actuals:
  tokens: 19500
  tasks: 3
  commits: 4
plan_head_before: 52ee67c7718dc3d135b18035cfc78e4e45d1c494
plan_head_after: 60238862caa807461634256c1cc19960163acda7
---

# Phase 12 Plan 07: Cross-engine parity, multi-hop relay, outage safety and config matrix Summary

Python and native engines produce identical normalized span sets for 18 scenarios, a relayed message is one connected trace across MQTT 5, Kafka, AMQP and HTTP (and across a native middle hop), both tracers are inert on the routing path when the collector is down, slow or erroring, and the traces environment matrix gives the same outcome on both engines. No production defect was found; the only production change is the two-key normalization in `src/postoffice/shadow.py`.

## What was built

- **`tests/test_trace_parity.py`** (4 tests, 18 scenarios in one table, 1 skipped with a reason): a `Rig` holds a Python `Router` (tracer sink = list) and a `NativeEngine` (traces exporter to a `FakeOtlpCollector`, `OTEL_BSP_SCHEDULE_DELAY=50`) configured by identical calls. Each scenario routes one message through both, completes every Python egress through the mock's `on_confirm`/`on_error` and every native handle through `end_egress`, then compares normalized spans (IDs and timestamps dropped), span-set trace-id cardinality, the (acked, nacked) pair, and a normalized shape of every outgoing trace context (version, flags, tracestate, whether the parent id is that engine's egress span id, whether the trace id is the continued one). Every scenario also asserts no payload bytes (raw, base64, hex), no foreign header value (`Bearer TOK-XYZ-...`) in the Python-encoded batch or any native request body.
- **Scenarios (18, count recorded for the acceptance criterion):** single route success; fan-out to kafka and amqp; wildcard source route; unroutable with nack, drop and dlq; ingress firewall drop and reject; every route filtered (two content filters); schema transform failure (Avro, with DLQ); simulated publish failure; unregistered target broker; sampled parent with valid tracestate; unsampled parent flag 00; absent traceparent; malformed traceparent; uppercase traceparent; invalid tracestate. Side tests guard against a vacuous comparison (sampled scenarios must really produce spans) and pin the unsampled case (no spans, native `span` handle 0, every outgoing traceparent ends `-00` on both).
- **Skipped with a recorded reason:** the DLQ-refused unroutable path. Observed with a DLQ budget that refuses the write: Python nacks with route reason `unroutable_nacked`, native acks with `unroutable` (and the native refused path records `dlq_recursion`, plan 12-05 deviation 4). The engines already diverge in delivery behavior there, so the spans cannot match without changing routing.
- **`ShadowHarness` (`src/postoffice/shadow.py`):** two small helpers strip `trace_headers` from a copy of each Python egress entry's `kwargs` and `trace` from a copy of each native `published` entry immediately before `py_egress != nat_egress`. Nothing else in the harness changed. `grep -c trace_headers src/postoffice/shadow.py` is 5 (baseline 0).
- **`tests/test_trace_shadow.py`** (8 tests): traced messages (sampled, tracestate, unsampled, malformed, carrier-less) report no egress diff; a fixture guard proves both sides really carry the two keys; a 6-message soak is clean; tracing-off behavior is unchanged (no `trace` key); an extra native target, a Python-only route kwarg, a similarly named kwarg (`trace_note`) and an extra Python target are all still reported. RED was observed first (7 of 8 failed before the change, with `trace_headers` and `trace` in the reported diff).
- **`tests/test_trace_multihop.py`** (4 tests): each hop is its own Router with its own `TraceExporter` to one collector; real `MqttClient` (MQTT 5 with a real paho `Properties`), `KafkaClient`, `AmqpClient`, `HttpClient` with mocked libraries. A: one trace id for all nine spans, ingress 1 parented to `00f067aa0ba902b7`, route child of ingress, egress child of route, each later ingress `parentSpanId` equal to the previous egress `spanId`, each captured carrier (Kafka bytes, AMQP str, HTTP `Traceparent` header) equal to `00-<trace id>-<previous egress spanId>-01`, tracestate `a=1` verbatim on every carrier and as `traceState` on every span, no payload, foreign header (`hunter2-foreign-header`) or full traceparent in any body. B: the middle hop is `NativeEngine` fed `source_kwargs["trace_headers"]` built from the Kafka headers; `published[0].trace.traceparent` is what goes into the AMQP headers; same links. C: MQTT 3.1.1 first hop gives a root (no `parentSpanId`), later hops continue it, no `traceState`. D: flag `00` on the first hop exports no span from any hop and every injected traceparent ends `-00` with the same trace id and three distinct parent ids. `grep -c parentSpanId` is 13.
- **`tests/test_otel_trace_outage.py`** (20 tests, three consecutive identical runs): Python through `PostOffice.start()`: collector down, slow (1 s delay, 200 ms configured timeout), 429, 500, 503 each route 1,000 messages with every ack called and no `route` call over 1 s, plus a check the exporter really reached the misbehaving collector; one `postoffice-otel-traces` thread that ends on stop; recovery without restart (same exporter object and thread ident, a fresh trace id arrives); stop returns in under 2.5 s while backing off with a 1 s initial backoff; the 2048 ring after 3,000 finished spans holds exactly 2048 with a `signal="traces"` drop count of exactly 952 and keeps the newest span; the drop counter is non-decreasing and non-negative with the queue capped at 2 while the collector is down. Native through `NativeEngine`: the same 1,000-message loops with `end_egress` for down, slow (5 s), 429, 500, 503; a `signal="traces"` counter that never decreases across five samples; exactly one `po-otlp-traces` thread that ends on stop; 5,000 routes with no egress completion overflow the 4,096 open-egress table with at least 904 counted drops and no stall; recovery without restart; stop bounded (under 2.5 s down, under 3.5 s slow).
- **`tests/test_trace_config_matrix.py`** (35 tests: 33 generated rows, 2 shape tests): each row sets an environment, then both engines observe (thread enabled, new root exported, sampled parent exported, request paths) through the collector and the thread list only. Rows cover: traces endpoint only (exact path and query), base endpoint (`/v1/traces` appended, trailing slash trimmed), both endpoints (traces wins), neither, blank values as unset, `OTEL_TRACES_EXPORTER` none in mixed case and padded and otlp (ignored), `OTEL_SDK_DISABLED` true, padded TRUE, false, every sampler name including an unknown name and a case-insensitive name, `OTEL_TRACES_SAMPLER_ARG` 0.0, 1.0, invalid and out of range, an invalid or zero `OTEL_METRIC_EXPORT_INTERVAL` (does not disable traces), grpc (generic and traces-specific), an unknown protocol (still JSON) and credentials in the endpoint. `https://` is excluded and a shape test asserts none appears.

## Verification

- `tests/test_trace_parity.py tests/test_trace_shadow.py tests/test_phase3_shadow_mode.py tests/test_phase4_canary_rollout.py tests/test_conformance.py`: 24 tests OK (1 skipped, the DLQ-refused reason above).
- `tests/test_trace_multihop.py tests/test_trace_propagation_plugins.py tests/test_trace_propagation_http_ws.py tests/test_native_trace.py`: 109 tests OK, three consecutive identical runs.
- `tests/test_otel_trace_outage.py tests/test_trace_config_matrix.py tests/test_otel_pipeline.py tests/test_native_otlp_outage.py tests/test_otel_lifecycle.py`: OK.
- All five new modules together, six consecutive runs after the fix described below: 72 tests, OK (1 skipped), about 33 s wall time each.
- Full `python -m unittest discover tests/` (with `TMPDIR=/datanapps/claude-tmp/po-tmp`): **1,243 tests, OK (skipped=1)**, 182 s.
- `git diff 52ee67c -- requirements.txt native/libpostoffice/Cargo.toml native/libpostoffice/Cargo.lock docs/benchmarks/edge_profile_report.json` is empty.

## Deviations from Plan

**1. [Rule 1 - Test defect, fixed] Racy native thread observation.** In the config matrix the native engine's exporter thread was counted immediately after `start_otlp_export()`. The kernel thread name is set a moment after the thread spawns, so roughly one run in three failed a row with `(False, True, True, ...)` against `(True, True, True, ...)` although spans arrived. Fix (commit 6023886): count the thread after the traffic and observation, when spans at the collector prove the thread is up. Six consecutive full runs of the new set passed afterwards.

**2. [Design] Rig drives Router and NativeEngine, not PostOffice.** The plan text says `PostOffice(use_native_engine=True)`. With `PostOffice` the broker clients come from `ClientRegistry.create_client` (mocked to `MagicMock`, giving protocol `unknown` on the Python side but `mqtt` on the native side). Driving the two engines directly, like `ShadowHarness`, keeps real protocol names on both sides and removes the facade from a comparison that is about the engines. The facade lifecycle is already covered by `tests/test_native_trace.py` (plan 12-06).

**3. [Interpretation] Sampler rows.** The plan text says `always_off` and `parentbased_always_off` "export nothing". 12-CONTRACT.md C5 says every sampler variant stays parent-based and the arg 0.0 row explicitly keeps a sampled incoming parent. The matrix therefore asserts: no new-root spans, sampled-parent spans still recorded, identically on both engines. A root-only reading is a strict subset of that.

**4. [Process] No separate RED commits.** RED was observed for the shadow tests (7 of 8 failed before the change). The parity, multi-hop, outage and matrix tests passed on their first run because the earlier plans' behavior already met the contract; each was made non-vacuous by guard tests (spans really exist, requests really reached the misbehaving collector, the fixture really carries the two keys). No production gap was exposed, so no earlier plan was modified.

**5. [Process] Local library placement.** The worktree had no built native library and no `.venv`. The library was built with `CARGO_TARGET_DIR=/datanapps/cargo-target/po12-07 cargo build --release` and copied into the gitignored `native/libpostoffice/target/release/` so `get_libpostoffice()` finds it; the main checkout's interpreter ran the tests with `PYTHONPATH=src`.

## Issues Encountered

- `tests/test_edge_packaging.py` is the only suite that loads the shared edge library `/datanapps/cargo-target/po-target-edge/release/libpostoffice.so`; see the plan 12-06 SUMMARY "Issues Encountered" for the stale-library caveat. It is unchanged by this plan.
- Flaky-under-load tests named in the brief (the `test_otel_lifecycle` throughput ratio and `test_record_without_headers_starts_a_new_root_trace`) did not fail in any of the runs recorded here.

## Known Stubs

None.

## Threat Flags

None beyond the plan's threat model. T-12-30 (every parity scenario, both multi-hop engines and the outage bodies assert no payload bytes, base64, hex, foreign header value or full carrier value reaches an exported body), T-12-31 (outage tests for both engines assert acks, per-call latency, ring and queue bounds, counted `signal="traces"` drops, recovery without restart and bounded stop) and T-12-32 (the shadow normalization strips exactly two keys and four tests prove a non-trace divergence, a similarly named kwarg and an extra target are still reported) are implemented and verified. T-12-SC: no installs.

## Commits

- 8686b8b feat(12-07): Python-versus-native span parity tests and tracing-aware shadow harness
- 24262f0 test(12-07): one trace across MQTT 5, Kafka, AMQP and HTTP hops and a native middle hop
- 29f775e test(12-07): collector outage safety for both tracers and the cross-engine traces env matrix
- 6023886 test(12-07): count the native traces thread after the traffic, not at spawn

## Self-Check: PASSED

- Files exist: the five new test modules, the modified `src/postoffice/shadow.py`, this SUMMARY.
- Commits 8686b8b, 24262f0, 29f775e, 6023886 are ancestors of HEAD; `git rev-list --count 52ee67c..HEAD` is 4 (matches `commits: 4`).
- `requirements.txt`, `native/libpostoffice/Cargo.toml`, `native/libpostoffice/Cargo.lock` and the tracked `docs/benchmarks/edge_profile_report.json` are unmodified; STATE.md and ROADMAP.md are untouched (orchestrator-owned).
