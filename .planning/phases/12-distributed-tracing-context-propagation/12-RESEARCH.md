# Phase 12: Distributed Tracing & Context Propagation - Research

**Researched:** 2026-11-21
**Domain:** OTLP/HTTP JSON trace export + W3C Trace Context propagation across a Python router, a Rust FFI engine and five protocol adapters (hand-rolled, no new dependencies)
**Confidence:** HIGH on codebase facts and wire formats; MEDIUM on the native size budget (32 KiB headroom, unmeasured for traces) and on three CONTEXT ambiguities listed under Open Questions.

<user_constraints>
## User Constraints (from CONTEXT.md)

### Locked Decisions
- **D-01:** Inbound carrier headers are extracted by the adapter and passed in the existing `source_kwargs` JSON blob to `po_engine_route`; no ABI change. Native creates the spans, and returns per-target outgoing trace context (traceparent/tracestate) in the route outcome JSON; adapters inject it on publish. The standalone Rust worker's own adapters (`adapters.rs`) implement the same extract/inject. — **Reversibility:** costly — defines the Python/native contract and outcome JSON shape.
- **D-02:** With `use_native_engine=True`, native emits all spans and the Python tracer does not start (same no-double-export rule as Phase 11 D-01). Because Python adapters perform the publish under a Python-hosted native engine, egress completion is reported back into the engine (an end-span call keyed by span handle) so native exports the finished egress span.
- **D-03:** Per message: `ingress` (SpanKind CONSUMER, child of the incoming traceparent if valid) → `route` (INTERNAL, child of ingress) → one `egress` (PRODUCER) per fan-out target, each a child of `route`. Each egress span's own span ID is what gets injected as the outgoing `traceparent`, so the next hop's ingress parents to it. — **Reversibility:** costly — span names/shape become part of dashboards and conformance.
- **D-04:** An egress span ends on broker publish confirm (success) or error (status ERROR) via the existing `on_confirm`/`on_error` callbacks, not on enqueue. Spans for DLQ'd/unroutable/filtered messages carry a status plus a reason code.
- **D-05:** Attributes: `postoffice.route_id`, `postoffice.source_broker` / `postoffice.target_broker`, `messaging.system`, `messaging.destination.name` (topic), payload size in bytes, status/DLQ reason code. Never payload content, and no header values other than trace IDs.
- **D-06:** Spans are exported with the hand-rolled OTLP/HTTP JSON pipeline (`POST /v1/traces`), reusing Phase 10's `BoundedExportQueue` (Python) and Phase 11's Rust exporter: drop-oldest buffer, 5 s timeout, capped backoff, automatic resume. No new dependencies in either engine (Rust: no new `[dependencies]`; `scripts/verify_edge_profile.py` budgets must still pass). Honors `OTEL_EXPORTER_OTLP_ENDPOINT` / `_TRACES_ENDPOINT`, headers, timeout, `OTEL_SDK_DISABLED`, `OTEL_SERVICE_NAME`. Drops reported via `postoffice_otel_dropped_total{signal="traces"}`. Env-only (runtime config is Phase 14).
- **D-07:** Tracing is off unless a traces endpoint is configured. Sampler is `parentbased_traceidratio` with default ratio 1.0 (`OTEL_TRACES_SAMPLER_ARG`): honor the incoming sampled flag, apply the ratio to new roots. Unsampled messages still propagate a traceparent with flag `00` but record and export nothing. Disabled path adds no allocation or lock to the routing hot path.
- **D-08:** `tracestate` is passed through verbatim when valid (<= 512 bytes, <= 32 members) and dropped when invalid; PostOffice adds no vendor entry.
- **D-09:** MQTT 5 is opt-in via a protocol option on the MQTT and NanoMQ adapters; the default stays MQTT 3.1.1 (unchanged behavior). On MQTT 5 the carrier is user properties; on 3.1.1 ingress starts a new root trace and egress cannot inject. — **Reversibility:** costly — adapter config surface and paho v5 callback path.
- **D-10:** Carrier keys are lowercase `traceparent` and `tracestate` everywhere (MQTT 5 user properties, AMQP headers as str, Kafka headers as UTF-8 bytes, HTTP/WebSocket headers). Inbound lookup is case-insensitive; outbound is always lowercase.
- **D-11:** Absent or malformed `traceparent` (bad version/length, all-zero IDs) and carrier-less ingress start a new root trace; the message is routed and acked normally. No DLQ, no nack, no new metric (debug log only). Egress still injects the new context wherever the target protocol has a carrier.

### Claude's Discretion
Module layout (e.g. `otel/tracing.py`, `otlp/trace.rs`), ID generation approach, exact OTLP trace JSON mapping, span-handle representation across the FFI, thread/lock mechanics, and test seams (extend the loopback fake collector and the Python-vs-native parity approach to traces).

### Deferred Ideas (OUT OF SCOPE)
- Optional `opentelemetry-sdk` Python extra — rejected for this milestone (single hand-rolled wire path).
- A `postoffice_trace_context_invalid_total` metric — not added; revisit only if operators need it.
- Switching the MQTT default to MQTT 5 — not now; would change shipped behavior.
- (Phase boundary) Logs/DLQ export (Phase 13) and runtime ControlPlane config (Phase 14) are out of scope.
</user_constraints>

<phase_requirements>
## Phase Requirements

| ID | Description | Research Support |
|----|-------------|------------------|
| OTEL-03 | Each routed message produces a trace span (ingress, route, egress) in both engines, with route and broker attributes and no payload content | Span model D-03/D-05; Python insertion points in `Router.route/_route`; native insertion in `EngineState::route/route_inner`; OTLP trace JSON shape; attribute whitelist; size-budget plan |
| OTEL-04 | W3C `traceparent` propagated through MQTT 5 user properties, AMQP headers, Kafka headers, HTTP/WebSocket headers | Per-adapter extract/inject table (verified against installed paho 2.1.0, pika 1.4.4, confluent-kafka 2.15.1); W3C parse rules; reserved `trace_headers` kwarg contract |
</phase_requirements>

## Summary

Phase 12 adds a tracer to two independent routing engines that already share a wire-format and safety model from Phases 10-11: a Python `Router` (live adapter traffic) and a Rust `EngineState::route` (reached only through the C ABI / `PostOffice.route_native`). Both must emit `ingress` -> `route` -> `egress` spans over hand-rolled OTLP/HTTP JSON (`/v1/traces`) with zero new dependencies, parse/format W3C `traceparent`, and keep the disabled path allocation- and lock-free. The Python side is a moderate change (new `otel/tracing.py`, a few hooks in `router.py`, header read/write in five plugins). The native side is a larger change because (a) `route()` is a pure decision function that returns a `published` list and never publishes, so egress spans must be completed by a new additive ABI call, and (b) the edge size gate leaves only about 32 KiB of headroom.

Three facts in the codebase differ from what CONTEXT.md assumes and the planner must plan around them. First, `native/libpostoffice/src/adapters.rs` contains only state machines (offset tracker, AMQP/MQTT bookkeeping) and `src/bin/postoffice-worker.rs` only converges Redis state and exits; there are no native network adapters, so "the standalone Rust worker's own adapters implement extract/inject" reduces to shared pure helpers (parse/format `traceparent`). Second, under `use_native_engine=True` live adapter messages still enter the Python `Router`; the native engine is only driven by explicit `route_native()` / shadow harness calls, so D-02 (Python tracer does not start under native) means live adapter traffic is untraced in that mode unless the user decides otherwise (Open Question 5). Third, D-01 says "no ABI change" but D-02 needs an end-span call: that is an additive C function (`po_engine_trace_end`), matching the Phase 11 precedent where adding `po_engine_start_otlp_export` left `PO_ABI_VERSION` unchanged.

**Primary recommendation:** Build a std-only tracing core twice with identical semantics (Python `otel/tracing.py`, Rust `otlp/trace.rs`), reserve one kwarg `trace_headers` (`{"traceparent": str, "tracestate": str}`) as the single inbound/outbound carrier contract in both engines, share the existing Rust sender/backoff code rather than duplicating it (size), and make a Wave-0 size measurement the gate before any native feature work.

## Architectural Responsibility Map

| Capability | Primary Tier | Secondary Tier | Rationale |
|------------|-------------|----------------|-----------|
| Carrier extract (inbound headers -> `trace_headers`) | Protocol adapter (plugins/*.py) | — | Only the adapter sees native headers (MQTT props, AMQP/Kafka/HTTP headers); engines see only the normalized kwarg |
| Carrier inject (outbound `trace_headers` -> headers) | Protocol adapter `publish()` | — | Only the adapter builds the wire message |
| Traceparent parse/validate/format, tracestate validation | Engine core (Python `otel/tracing.py`; Rust `otlp/trace.rs`) | — | Must be identical in both engines for parity |
| Span creation: ingress, route, egress start | Router (`_route`) / Rust `route_inner` | — | Only the router knows fan-out, filters, DLQ branches |
| Egress span end (confirm/error) | Router callback wrapper (Python); `po_engine_trace_end` called by the publishing host (native) | Adapter (fires `on_confirm`/`on_error`) | D-04: end on broker confirm; native cannot see confirms |
| Sampling decision | Engine core | — | Deterministic on trace ID so parent-based + ratio agree across hops |
| Span buffering, OTLP encode, HTTP POST, backoff | Export pipeline (Python `pipeline.py`; Rust `otlp/`) on a daemon thread | — | Safety gate: routing path never does I/O (OTEL-06) |
| Dropped-span accounting | Metrics registries (both) | — | `postoffice_otel_dropped_total{signal="traces"}` |

## Standard Stack

No new packages. D-06 forbids them in both engines; everything below already exists in the repo or the language standard library.

### Core
| Library | Version | Purpose | Why Standard |
|---------|---------|---------|--------------|
| Python stdlib (`http.client`, `json`, `threading`, `collections.deque`, `random`) | Python 3.13 in `.venv` (3.12+ required) | Span model, OTLP JSON, export worker | Reuses Phase 10 `otel/pipeline.py` (`BoundedExportQueue`, `OtlpHttpSender`, `ExportWorker`) [VERIFIED: src/postoffice/otel/pipeline.py read this session] |
| Rust `std` only | rustc/cargo 1.89 | Native tracer + exporter | `Cargo.toml` has no `[dependencies]` section [VERIFIED: native/libpostoffice/Cargo.toml read this session] |
| paho-mqtt | 2.1.0 | MQTT 5 user properties | Already pinned; `protocol=mqtt.MQTTv5`, `Properties(PacketTypes.PUBLISH).UserProperty` [VERIFIED: runtime probe in `.venv` this session] |
| pika | 1.4.4 | AMQP headers | `pika.BasicProperties(headers={...})` [VERIFIED: runtime probe] |
| confluent-kafka | 2.15.1 | Kafka headers | `produce(headers=[(k, bytes)])` accepted; int value raises `TypeError` [VERIFIED: runtime probe] |

### Supporting
| Library | Version | Purpose | When to Use |
|---------|---------|---------|-------------|
| `tests/fakes_otlp_collector.py` `FakeOtlpCollector` | in-repo | Loopback collector (path-agnostic; records `path`, parsed JSON) | All trace export tests [VERIFIED: file read this session] |
| Rust `otlp::test_support::{FakeCollector, ScriptedCollector}` | in-repo | Rust-side loopback collectors | Rust unit tests for the trace exporter [VERIFIED: otlp/mod.rs:379-690 list] |

### Alternatives Considered
| Instead of | Could Use | Tradeoff |
|------------|-----------|----------|
| Hand-rolled tracer | `opentelemetry-sdk` | Rejected (Deferred Ideas); Rust has no equivalent without new crates |

**Installation:** none. **Version verification:** versions above are the pinned/installed ones in `.venv` and `requirements.txt` (unpinned there); `rustc --version` = 1.89.0 [VERIFIED: `cargo --version` this session].

## Package Legitimacy Audit

No external packages are installed or recommended by this phase (D-06). `gsd_run query package-legitimacy check` was therefore not run. **Packages removed due to [SLOP]:** none. **Packages flagged [SUS]:** none.

## Architecture Patterns

### System Architecture Diagram

```
                      +----------------- Python live path (default) -----------------+
 broker msg           |                                                              |
 (MQTT5 props /  -->  | adapter.on_message(topic,msg, trace_headers={traceparent,    |
  AMQP hdrs /         |   tracestate})  [extract only if router.tracer is not None]  |
  Kafka hdrs /        |        |                                                     |
  HTTP/WS)            |        v                                                     |
                      | Router.route -> _route                                       |
                      |   tracer.start_ingress(parent=parse(trace_headers))          |
                      |   +-- sampled? no -> still carry traceparent flag 00, no spans recorded
                      |   firewall / trie match / filter / DLQ / unroutable branches |
                      |   route span (child of ingress) ; ingress+route end on return|
                      |   for each target route:                                     |
                      |     egress span start (child of route)                       |
                      |     publish_kwargs["trace_headers"] = egress ctx             |
                      |     on_confirm/on_error wrapped -> egress.end(OK|ERROR) once |
                      |     adapter.publish() injects headers (MQTT5/AMQP/Kafka/HTTP/WS)
                      +----------------------------+---------------------------------+
                                                   | finished spans (bounded ring, drop-oldest)
                                                   v
                              TraceExporter worker thread -> BoundedExportQueue("traces")
                                  -> OtlpHttpSender POST {endpoint}/v1/traces (5 s, backoff)

  Native path (route_native / shadow / FFI host):
   NativeEngine.route(src_broker, topic, payload, {"trace_headers": {...}})
     -> po_engine_route -> EngineState::route_inner  (spans ingress/route recorded + ended here,
        egress spans STARTED here, each held in a bounded open-span table by u64 handle)
     <- outcome JSON: published[i] = {target_broker, topic, payload_hex, kwargs,
                                      trace:{traceparent, tracestate?, span:<u64>}}   (only when tracing on)
   host publishes via Python adapters, then NativeEngine.end_egress(span_handle, ok)
     -> po_engine_trace_end -> finished span -> sink (bounded) -> po-otlp-traces thread -> POST /v1/traces
```

### Recommended Project Structure
```
src/postoffice/otel/
  tracing.py        # parse/format traceparent, tracestate check, ID gen, sampler, Span, Tracer, TraceConfig
  trace_export.py   # TraceExporter (ring -> BoundedExportQueue -> ExportWorker), OTLP trace JSON encoder
  config.py         # generalize _resolve_endpoint(signal) / reuse helpers (do not copy)
native/libpostoffice/src/otlp/
  trace.rs          # traceparent, sampler, IDs, Span/SpanSink, OTLP trace JSON encode, open-span table
  config.rs / mod.rs / transport.rs   # extend, share sender + backoff (size)
tests/
  test_otel_tracing.py, test_otel_trace_export.py, test_trace_propagation_plugins.py,
  test_native_trace.py (FFI), test_trace_parity.py, test_trace_multihop.py
```

### Pattern 1: One reserved kwarg is the carrier contract (both directions, both engines)
**What:** `trace_headers: Dict[str, str]` with only lowercase keys `traceparent` (and optional `tracestate`). Inbound it is placed in `source_kwargs` by the adapter; the engine pops it before `_translate_semantics` / filters. Outbound the router sets `publish_kwargs["trace_headers"]`; the adapter pops it in `publish()`.
**When:** always; set only when tracing is enabled and a context exists (keeps the off path byte-identical, see Pitfall 1).
**Why a distinct key and not `headers`:** `source_kwargs["headers"]` is already the `$headers.*` filter namespace [VERIFIED: src/postoffice/filtering.py:77-79, 338-342]; mixing would expose trace IDs to filters and violate D-05's "no header values other than trace IDs".

### Pattern 2: Idempotent egress end, no registry in Python
The Python egress span lives in the closure of the wrapped `on_confirm`/`on_error`; `end()` is first-wins under a tiny lock-free flag. If the adapter never confirms (disconnect, dropped buffer), the span is garbage-collected un-exported; no unbounded table. Native cannot hold a Python object, so it needs a **bounded** handle table (cap, drop-oldest, count into the dropped counter).

### Pattern 3: Disabled path = one `None` check
Python: `tr = self.tracer; if tr is None: <existing code>`; adapters read `getattr(self.router, "tracer", None)` once. Rust: `Option<Arc<TraceRecorder>>` on `EngineState`, `None` unless the exporter started.

### Anti-Patterns to Avoid
- **Putting the carrier in `kwargs` of native `published[i]`:** the shadow harness compares `published` dicts for equality [VERIFIED: src/postoffice/shadow.py:`if py_egress != nat_egress`]. Use a sibling `trace` key, present only when tracing is on.
- **Taking the engine state lock to record a span** beyond what `route()` already holds: push to a separate sink `Mutex` that the exporter thread locks alone (never nested the other way) to avoid deadlock.
- **Reading the carrier on every message when tracing is off.**

### Per-adapter carrier table (verified against installed libraries)

| Adapter | Inbound extract | Outbound inject | Notes |
|---------|----------------|-----------------|-------|
| MQTT / NanoMQ (v5 only) | `msg.properties` is `None` on v3.1.1; on v5 `getattr(msg.properties, "UserProperty", [])` -> list of `(str,str)` | `props = Properties(PacketTypes.PUBLISH); props.UserProperty = [("traceparent", tp), ...]; client.publish(topic, payload, qos=, retain=, properties=props)` | paho silently drops `properties` when protocol != v5 [VERIFIED: paho client.py:1754 `if self._protocol != MQTTv5:`]. New explicit ctor param on `MqttClient` (e.g. `mqtt_version: int = 4`, accept 4/5, else `ValueError`); `NanoMqClient` forwards `**kwargs` so it inherits it |
| AMQP | `properties.headers` (dict or None); values may be `str` or `bytes`: decode bytes as UTF-8, ignore other types | `pika.BasicProperties(delivery_mode=..., headers={"traceparent": tp})` inside the `_publish` closure (amqp_client.py:192-194 builds properties) | headers dict is shared with the broker; only add when `trace_headers` present |
| Kafka | `msg.headers()` -> `list[(str, bytes\|None)]` or `None`; match key case-insensitively, `bytes.decode("utf-8", "strict")` guarded | `producer.produce(..., headers=[("traceparent", tp.encode())])`; `int` header value raises `TypeError` | add the header list into `produce_kwargs` (kafka_client.py:178-183) |
| HTTP / webhook | `self.headers.get("traceparent")` (case-insensitive `HTTPMessage`) [VERIFIED runtime] | `headers["traceparent"] = tp` before `urllib.request.Request`; urllib capitalizes keys on the wire (`Traceparent`) [VERIFIED runtime: `{'Traceparent': 'a'}`]; HTTP is case-insensitive, document that D-10 "always lowercase" holds for the logical key | |
| WebSocket | No per-message header carrier exists (frames carry only the JSON envelope `{"topic","payload_b64"}`; handshake headers are per connection) | Recommend JSON envelope fields `traceparent` / `tracestate` (Open Question 2) | `decode_ws_envelope` returns a `(topic, bytes)` tuple asserted by `tests/test_http_websocket_plugins.py:317-320`; add a **new** function for the carrier, do not change the existing return shape |

### Native outcome contract (recommended)
`published[i]` today is exactly (engine.rs:1672-1683):
```rust
published.push(JsonValue::Object(vec![
    ("target_broker".to_string(), JsonValue::Str(target_client.clone())),
    ("topic".to_string(), JsonValue::Str(target_topic)),
    ("payload_hex".to_string(), JsonValue::Str(crate::signing::hex_encode(&out_bytes))),
    ("kwargs".to_string(), JsonValue::Object(publish_kwargs)),
]));
```
and `build_outcome` emits keys `acked, nacked, requeue, firewall_verdict, rule, reason, published, dlq_published` (engine.rs:1719-1731). Add one optional sibling key to each published entry: `"trace": {"traceparent": "...", "tracestate": "...", "span": <u64>}`, absent when tracing is off so outcome JSON and shadow parity are unchanged by default.

### Span model and encoding (mapping decisions left to Claude's discretion)
- Names exactly `ingress`, `route`, `egress` (D-03). Kinds: CONSUMER=5, INTERNAL=1, PRODUCER=4 [CITED: opentelemetry-proto trace.proto]. Status codes UNSET 0 / OK 1 / ERROR 2 [CITED: same].
- OTLP/HTTP JSON: `traceId`/`spanId`/`parentSpanId` are lowercase hex strings (not base64); `startTimeUnixNano`/`endTimeUnixNano` and int attribute values are decimal strings; enums are integers; default path `/v1/traces` [CITED: https://opentelemetry.io/docs/specs/otlp/].
- Envelope: `resourceSpans[].resource.attributes`, `scopeSpans[].scope.name="postoffice"`, `spans[]` (field names per trace.proto `resource`, `scope_spans`, `scope`, `spans`, `trace_state`, `parent_span_id`, `start_time_unix_nano`) [CITED: opentelemetry-proto trace.proto]. Reuse the resource attributes the metrics exporter already builds (`service.name`, `telemetry.sdk.language`).
- Attribute whitelist (D-05): `postoffice.route_id`, `postoffice.source_broker`, `postoffice.target_broker`, `messaging.system`, `messaging.destination.name`, `messaging.message.body.size` (payload bytes; name from semconv [CITED: opentelemetry.io/docs/specs/semconv/registry/attributes/messaging/]), plus `postoffice.status` and `postoffice.reason`. Use the existing metric `error_type` vocabulary for `reason` (shared by both engines: `unroutable`, `unroutable_dropped`, `unroutable_nacked`, `schema_validation_error`, `unregistered_target`, `publish_failure`; Python-only: `circuit_open`, `dlq_recursion`, `retry_exhausted`, `inflight_limit`) [VERIFIED: grep of router.py and engine.rs `record_error` calls]. Use the firewall *action* string (not rule name) for ingress rejects.
- `messaging.system` values: `kafka` -> `kafka`, `amqp` -> `rabbitmq` are semconv well-knowns; semconv has **no** MQTT value, so `mqtt`/`nanomq` -> `mqtt`, `http`/`webhook` -> `http`, `websocket` -> `websocket` are PostOffice conventions [CITED: semconv registry list; mapping itself ASSUMED, A2]. Note semconv now names the attribute `messaging.system.name` and deprecates `messaging.system`; D-05 locks `messaging.system`.
- Sampler: sampled = incoming flag bit 0 if parent valid, else deterministic ratio on the trace ID's low 56 bits `< ratio * 2^56` (same formula in both engines so parent-based decisions agree; exact formula is discretionary, A3). `OTEL_TRACES_SAMPLER_ARG` outside 0..1 or unparsable -> warn once and use 1.0.

### Route ID
`control_plane.py:117` defines the cluster route id as `route_id = f"{source_broker}:{source_topic}->{target_broker}:{target_topic}"` [VERIFIED]. In the engines `route_config` does not carry the source *pattern*, and `TopicTrie` may be backed by a native trie whose payload identity is not guaranteed (`trie.py:28-31` `insert_python_payload`), so an `id()` side table is unsafe. Recommendation: in both engines compute `postoffice.route_id` with the **concrete message topic** as `source_topic` and document that it equals the control-plane id only for non-wildcard routes (Open Question 3).

## Don't Hand-Roll

| Problem | Don't Build | Use Instead | Why |
|---------|-------------|-------------|-----|
| Bounded drop-oldest export queue + backoff + sender (Python) | New queue/sender | `BoundedExportQueue`, `OtlpHttpSender`, `ExportWorker(produce=, interval_s=)` in `otel/pipeline.py` | Already proven; `ExportWorker` already supports a `produce` callable, so traces drain a span ring into batches with no new thread class |
| Bounded queue / backoff / http_post (Rust) | A second sender | `transport::{BoundedQueue, compute_backoff, http_post, JitterRng}` and the `Worker.send_due` loop | Size budget: duplication costs bytes. Parameterize the existing worker (metrics tick vs span-drain tick) |
| Endpoint, header, timeout, resource-attr parsing | New env parsers | Python `config.py` helpers (`_parse_kv_list`, `_first_nonempty`, `redact_endpoint`) and Rust `parse_endpoint`/`parse_kv_list` (currently private; make `pub(super)`) | Same redaction/never-log-secrets rules (Phase 10/11) |
| Collector fakes | New fake servers | `FakeOtlpCollector` / Rust `FakeCollector`/`ScriptedCollector` | Hermetic loopback already works for any path |
| Trace/Span ID randomness | CSPRNG machinery | Python `random.getrandbits`; Rust xorshift seeded like `JitterRng::new` (RandomState + nanos), mix in a per-thread counter | W3C requires random-ish IDs, not secrets; no new crates. Reject all-zero IDs |
| W3C parsing | Regex-free ad-hoc split without checks | One function per engine with the full rule set below | Spec has several silent-failure rules |

**W3C rules both parsers must implement** [CITED: https://www.w3.org/TR/trace-context/]: version-00 header is exactly 55 chars `vv-<32 hex>-<16 hex>-<2 hex>`, lowercase hex only; version `ff` invalid; all-zero trace-id or parent-id invalid; for versions > `00` parse only the first four fields (length >= 55, and character 56 must be `-` if longer) and never assume more; mask flags (`flags & 0x01`) rather than comparing; invalid/absent traceparent -> new root and discard tracestate; tracestate without a valid traceparent is discarded; tracestate kept only if <= 32 members and <= 512 chars (D-08 drops, does not truncate); outgoing parent-id is always the new egress span ID; always emit version `00`; set only the sampled bit.

**Key insight:** every piece of this is small, but the *edge cases* (flag masking, all-zero IDs, tracestate limits, idempotent span end, bounded handle table) are where hand-rolled tracers go wrong, so put them in one pure, heavily unit-tested function per engine and test both against the same vector table.

## Common Pitfalls

### Pitfall 1: Tracing-off path changes existing behavior or fixtures
**What goes wrong:** adding `trace_headers` to `publish_kwargs` unconditionally breaks MagicMock `publish.assert_called_with(...)` tests and the shadow `py_egress != nat_egress` comparison.
**How to avoid:** only add kwargs/outcome keys when a tracer exists. Add a test asserting byte-identical `publish` kwargs and outcome JSON with tracing disabled.
**Warning signs:** existing router/plugin/shadow tests failing after the change.

### Pitfall 2: Egress callbacks absent when there is no coordinator
`router.py:751-755` sets `on_confirm`/`on_error` only `if coordinator:` (callbacks exist). MQTT/HTTP sources often have none. The tracer must install its own wrapper around whatever is (or is not) in `publish_kwargs` **before** the circuit-breaker wrappers at router.py:789-825 read `orig_confirm`/`orig_error`, and must also end the span ERROR in the `except Exception` branch at router.py:834-836, the circuit-open branch (router.py:761-787, including the `buffer_publish` failover, where the span stays open until flush), the transform-error branch and the unregistered-target branch. `end()` must be idempotent: `MqttClient.publish` calls `on_error` then re-raises (mqtt_client.py:165-169), so both paths fire.

### Pitfall 3: Native `route()` holds the engine mutex
`po_engine_route` does `(*engine).0.state.lock().unwrap()` then `guard.route(...)` (lib.rs:1290-1291). Recording a span must be O(1), allocation-light, and use a separate sink lock. Wall-clock timestamps must come from `SystemTime`, not `now_sec` (callers pass a synthetic clock; engine.rs:1335-1337 says timing never uses `now_sec`).

### Pitfall 4: Native open-span table is untrusted-input-sized
Each routed message creates one handle per fan-out target; a host that never calls `po_engine_trace_end` grows the table without bound. Cap it (e.g. 4096), evict oldest, increment the traces dropped counter, and make `trace_end` on an unknown/evicted handle a no-op returning `PO_OK`.

### Pitfall 5: Edge size gate (hard constraint)
`scripts/verify_edge_profile.py` gates the stripped edge `libpostoffice.so` at +128 KiB over `docs/benchmarks/edge_size_baseline.json` (`"libpostoffice_so_stripped_bytes": 938520`), worker < 1 MiB stripped [VERIFIED: verify_edge_profile.py:41-44]. Phase 11 ended at +98304 B, i.e. **32 KiB headroom**; Phase 11 found `sort_by`, `mpsc`, `to_lowercase`, `format!` and a ~19 KiB inlined `encode_otlp_json` to be the size drivers [VERIFIED: 11-GAP-SIZE.md, 11-VERIFICATION.md:88]. Plan: (1) Wave 0 builds the edge profile and records a size after a stub tracer; (2) share the worker/sender; (3) avoid `format!`/`sort_by`/`to_lowercase`/`mpsc`/`BTreeMap::clone`; use `sort_stable_by`, ASCII helpers, manual hex; (4) reclaim headroom from the Phase 11 "Not done" list (~4 KiB `BTreeMap::clone`, `format!` in `encode.rs`/`transport.rs`) if needed; (5) do not raise limits or re-baseline (Phase 11 precedent). If tracing cannot fit, stop and ask (Open Question 4).

### Pitfall 6: Python `BaseClient(**kwargs)` silently swallows unknown ctor arguments
`MqttClient.__init__(..., **kwargs)` forwards to `BaseClient.__init__(..., **kwargs)` which discards them. An `mqtt_version` that is not an **explicit** parameter of `MqttClient` is silently ignored. Declare it explicitly and validate (`ValueError` on anything but 4/5).

### Pitfall 7: Enabling traces by accident for metrics-only users
`OTEL_EXPORTER_OTLP_ENDPOINT` (base) today turns on metrics in both engines. If the base endpoint also enables traces, existing Phase 10/11 deployments start exporting spans at ratio 1.0 after upgrading (Open Question 1). Honor `OTEL_TRACES_EXPORTER=none` to opt out.

### Pitfall 8: Header values from untrusted peers
Inbound `traceparent`/`tracestate` are attacker-controlled. Length-check **before** parsing (reject > 512 chars tracestate, traceparent must be 55 chars for `00`), decode Kafka/AMQP bytes strictly, ignore non-str header types, never log header values (log only a fixed debug message, D-11).

### Pitfall 9: MQTT 5 behavior change
`mqtt.Client(..., protocol=MQTTv5)` changes session semantics (clean start/session expiry) and `_on_connect` already uses the VERSION2 signature with `properties` so the callback needs no change, but `reload_security()` rebuilds the client through `_init_paho_client` and must preserve the protocol choice. Keep v3.1.1 the default (D-09).

### Pitfall 10: Dropped-counter shape in native
Native `postoffice_otel_dropped_total` is hard-coded to `signal="metrics"` (engine.rs:551: `"postoffice_otel_dropped_total{{signal=\"metrics\"}} {}.0\n"`) and the same family is re-encoded in `otlp/encode.rs`. Adding `signal="traces"` requires a second `Arc<AtomicU64>` and updates to both renderers and the Phase 9/11 parity tests. Python's counter already takes any `signal` label (metrics.py:178-191). The HELP text says "batches"; decide span-vs-batch units once (Open Question 8).

### Pitfall 11: Ingress/route span lifetime
Ingress and route spans end when `_route`/`route_inner` returns (synchronous), not at ack time (acks can happen later on other threads). Egress spans may outlive their parents; that is valid in OTel and is what D-03/D-04 prescribe.

## Code Examples

### Pure traceparent parse (reference semantics for both engines)
```python
# Source: W3C Trace Context https://www.w3.org/TR/trace-context/ (rules above)
import re
_HEX = re.compile(r"[0-9a-f]+\Z")

def parse_traceparent(value):
    """Returns (trace_id, parent_id, sampled) or None (=> start a new root)."""
    if not isinstance(value, str) or len(value) < 55 or len(value) > 512:
        return None
    version = value[0:2]
    if version == "ff" or not _HEX.match(version) or len(version) != 2:
        return None
    if value[2] != "-" or value[35] != "-" or value[52] != "-":
        return None
    trace_id, parent_id, flags = value[3:35], value[36:52], value[53:55]
    if len(value) > 55 and (version == "00" or value[55] != "-"):
        return None                      # version 00 must be exactly 55 chars
    if not (_HEX.match(trace_id) and _HEX.match(parent_id) and _HEX.match(flags)):
        return None                      # uppercase and non-hex rejected
    if trace_id == "0" * 32 or parent_id == "0" * 16:
        return None
    return trace_id, parent_id, bool(int(flags, 16) & 0x01)
```

### paho v5 publish with user property (verified in `.venv`)
```python
# Source: paho-mqtt 2.1.0 (runtime probe); MqttClient.publish gains this when self._mqtt_v5
from paho.mqtt.properties import Properties
from paho.mqtt.packettypes import PacketTypes
props = Properties(PacketTypes.PUBLISH)
props.UserProperty = [("traceparent", tp)]          # + ("tracestate", ts) if valid
info = self.client.publish(topic, message, qos=qos, retain=retain, properties=props)
# inbound (on_message): msg.properties is None on v3.1.1
ups = getattr(msg.properties, "UserProperty", []) if msg.properties is not None else []
carrier = {k.lower(): v for k, v in ups if isinstance(k, str) and isinstance(v, str)}
```

### Kafka headers (verified accepted by confluent-kafka 2.15.1)
```python
# inbound: msg.headers() -> [(str, bytes|None)] | None
hdrs = {k.lower(): v.decode("utf-8") for k, v in (msg.headers() or [])
        if isinstance(k, str) and isinstance(v, bytes) and k.lower() in ("traceparent", "tracestate")}
# outbound
produce_kwargs["headers"] = [("traceparent", tp.encode("utf-8"))]
```

### OTLP trace JSON (shape the encoder must emit; ints as strings, enums as ints)
```json
{"resourceSpans":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"postoffice"}}]},
 "scopeSpans":[{"scope":{"name":"postoffice"},"spans":[
  {"traceId":"4bf92f3577b34da6a3ce929d0e0e4736","spanId":"00f067aa0ba902b7",
   "parentSpanId":"b7ad6b7169203331","name":"egress","kind":4,
   "startTimeUnixNano":"1763700000000000000","endTimeUnixNano":"1763700000001500000",
   "attributes":[{"key":"postoffice.target_broker","value":{"stringValue":"kafka1"}},
                 {"key":"messaging.message.body.size","value":{"intValue":"42"}}],
   "status":{"code":1}}]}]}]}
```
(Root spans omit `parentSpanId`; `traceState` only when a valid tracestate was received.)

### Python hook skeleton (Router)
```python
# in Router._route, immediately after ack/nack are resolved; tracer is None => zero cost
tr = self.tracer
scope = tr.start_ingress(source_client, source_topic, len(message),
                         source_kwargs.pop("trace_headers", None)) if tr is not None else None
# every early return calls scope.finish(status, reason); the per-route loop does:
#   egress = scope.start_egress(route_id, target_client, target_topic, len(out_message))
#   publish_kwargs["trace_headers"] = egress.headers
#   publish_kwargs["on_confirm"] = egress.wrap_confirm(publish_kwargs.get("on_confirm"))
#   publish_kwargs["on_error"]   = egress.wrap_error(publish_kwargs.get("on_error"))
```
Prefer wrapping the existing body in `try/finally` so no early return leaks an open ingress span.

## State of the Art

| Old Approach | Current Approach | When Changed | Impact |
|--------------|------------------|--------------|--------|
| `messaging.system` | `messaging.system.name` (new), `messaging.system` deprecated | recent semconv | D-05 locks the old name; emit it as decided |
| Sampling on trace ID with ad-hoc bits | Consistent probability on 56 random bits | OTel spec, ongoing | Use the same 56-bit rule in both engines |

**Deprecated/outdated:** none relevant; OTLP JSON `traceId` hex (not base64) is the spec behavior [CITED: otel OTLP spec].

## Assumptions Log

| # | Claim | Section | Risk if Wrong |
|---|-------|---------|---------------|
| A1 | NanoMQ accepts MQTT 5 (from the in-repo docstring "inherently supports MQTT 3.1.1 and 5.0") | Per-adapter table | MQTT 5 opt-in against NanoMQ fails at connect; opt-in only, low blast radius |
| A2 | `messaging.system` value mapping `amqp->rabbitmq`, `mqtt/nanomq->mqtt`, `http/webhook->http`, `websocket->websocket` | Span model | Dashboard filters differ; cosmetic |
| A3 | Ratio sampler on low 56 bits of trace ID (`< ratio * 2^56`) | Span model | Sampling differs from other vendors' ratio samplers for the same trace ID; consistency inside PostOffice is what matters |
| A4 | Honor only `parentbased_traceidratio` (+ `OTEL_TRACES_SAMPLER_ARG`) and `OTEL_TRACES_EXPORTER=none`; other `OTEL_TRACES_SAMPLER` values warn and fall back | Pitfall 7 | Operators expecting `always_off` get ratio 1.0 until warned |
| A5 | `po_engine_trace_end` as an additive ABI function with `PO_ABI_VERSION` unchanged (Phase 11 precedent) | Summary | If the project requires a version bump for any new symbol, header/test updates grow |
| A6 | A 4096-entry open-span cap and 2048-span ring are reasonable defaults (OTel BSP default queue is 2048) | Pitfall 4 | Too small drops egress spans under bursts; tunable constant |
| A7 | WebSocket carrier as JSON envelope fields | Per-adapter table | User may prefer handshake-header or no WS support; see Open Question 2 |

## Open Questions

1. **Does the generic `OTEL_EXPORTER_OTLP_ENDPOINT` enable traces?**
   - Known: D-06 says traces honor both `OTEL_EXPORTER_OTLP_ENDPOINT` and `_TRACES_ENDPOINT`; D-07 says "off unless a *traces* endpoint is configured"; metrics already use the base endpoint.
   - Unclear: whether base-endpoint-only deployments (Phase 10/11 users) should start exporting spans.
   - Recommendation: follow the OTel standard (base endpoint enables traces, `/v1/traces` appended), honor `OTEL_TRACES_EXPORTER=none`, call it out in docs. Needs user confirmation (A4/Pitfall 7).
2. **WebSocket per-message carrier.** No header carrier exists per frame. Recommend optional `traceparent`/`tracestate` fields in the JSON envelope (new decode helper, existing tuple API untouched); carrier-less `topic:payload` and raw frames start new traces (D-11).
3. **`postoffice.route_id` definition.** Recommend concrete-topic form `f"{source_broker}:{source_topic}->{target_broker}:{target_topic}"` in both engines (matches `control_plane.py:117` for non-wildcard routes).
4. **Edge size budget.** 32 KiB headroom; tracing (IDs, W3C parse, sampler, span sink, encoder, open-span table, config) is unmeasured. Wave 0 must measure; if it cannot fit without raising limits, escalate to the user (options: a cargo feature excluded from `edge`, or re-baseline, both contradict D-06 as written).
5. **Live traffic under `use_native_engine=True` is routed by the Python `Router`, which D-02 leaves tracer-less.** Native spans therefore only cover `route_native()`/FFI hosts. Confirm this is acceptable (document it) rather than wiring adapters to the native engine, which would be a new feature.
6. **D-01 "no ABI change" vs D-02 end-span call:** resolved here as additive `po_engine_trace_end` (header comment for `po_engine_start_otlp_export` must also say it starts the traces exporter). Confirm.
7. **`adapters.rs` / standalone worker scope.** They contain no network adapters and the worker does not route (verified), so the "native adapters extract/inject" part of D-01 becomes shared pure helpers plus tests; criteria 2-3 for native are provable only through the FFI/Python hosts.
8. **Drop-counter unit.** HELP text says "batches". Recommend counting spans evicted from the ring and batches dropped by the queue under the same `signal="traces"` label and updating HELP to "items" in both engines.

## Environment Availability

| Dependency | Required By | Available | Version | Fallback |
|------------|------------|-----------|---------|----------|
| Python venv | All Python work/tests | yes | `.venv` Python 3.13 (system `python3` 3.14.7) | — |
| paho-mqtt / pika / confluent-kafka | Adapter carriers | yes | 2.1.0 / 1.4.4 / 2.15.1 | — |
| cargo / rustc | Native build, edge size gate | yes | 1.89.0 | — |
| Docker / real brokers | Not needed | n/a | — | Hermetic mocks and loopback sockets only |

**Missing dependencies:** none. Use `CARGO_TARGET_DIR=/datanapps/cargo-target/<name>` and a `/datanapps` `TMPDIR`; never `/tmp` (project rule). Python loads `native/libpostoffice/target/release/libpostoffice.so`, so run the default-target `cargo build --release` after every Rust edit before Python native tests [CITED: 11-VALIDATION.md note].

## Validation Architecture

### Test Framework
| Property | Value |
|----------|-------|
| Framework | Python `unittest` + Rust `#[test]` (inline `mod tests`) |
| Config file | none (`native/libpostoffice/Cargo.toml` for Rust) |
| Quick run command | `PYTHONPATH=src .venv/bin/python -m unittest tests.test_otel_tracing tests.test_trace_propagation_plugins` and `CARGO_TARGET_DIR=/datanapps/cargo-target/po12-q cargo test --release --manifest-path native/libpostoffice/Cargo.toml --lib trace` |
| Full suite command | `cargo test --release --manifest-path native/libpostoffice/Cargo.toml && cargo build --release --manifest-path native/libpostoffice/Cargo.toml && PYTHONPATH=src .venv/bin/python scripts/verify_edge_profile.py && PYTHONPATH=src .venv/bin/python -m unittest discover tests/` |

The existing OTLP pipeline tests run in about 3 s (`tests.test_otel_pipeline`: 52 tests OK, verified this session).

### Phase Requirements -> Test Map
| Req ID | Behavior | Test Type | Automated Command | File Exists? |
|--------|----------|-----------|-------------------|-------------|
| OTEL-03 | Router emits ingress/route/egress with attrs, no payload, in loopback collector | integration (loopback) | `python -m unittest tests.test_otel_tracing` | Wave 0 |
| OTEL-03 | Native emits same span set via `route_native` + `end_egress` | integration (FFI) | `python -m unittest tests.test_native_trace` | Wave 0 |
| OTEL-03 | Python vs native span name/kind/attr-key/parent-structure parity (IDs ignored) | parity | `python -m unittest tests.test_trace_parity` | Wave 0 |
| OTEL-04 | Per-adapter extract + inject (MQTT5, AMQP, Kafka, HTTP, WS) with mocks | unit | `python -m unittest tests.test_trace_propagation_plugins` | Wave 0 |
| OTEL-04 | W3C vector table passes in both parsers (valid, uppercase, ff, zero IDs, short, version>00, flags mask, tracestate limits) | unit (both) | Python unittest + `cargo test ... trace` | Wave 0 |
| OTEL-04 | Multi-hop MQTT->Kafka->AMQP is one trace ID with correct parent links | integration | `python -m unittest tests.test_trace_multihop` | Wave 0 |
| OTEL-03/04 (SC4) | Absent/malformed/carrier-less ingress: new root, routed and acked | unit | in `test_otel_tracing` | Wave 0 |
| OTEL-06 (SC5) | Off by default (no thread/no queue, publish kwargs and outcome byte-identical); collector down never blocks or drops routing; ring/queue bounded | unit + outage | `python -m unittest tests.test_otel_tracing tests.test_native_trace` | Wave 0 |
| Size gate | Edge size/RSS/throughput | script | `PYTHONPATH=src .venv/bin/python scripts/verify_edge_profile.py` | exists |

### Sampling Rate
- **Per task commit:** quick run command for the touched engine.
- **Per wave merge:** full suite command.
- **Phase gate:** full suite green and `verify_edge_profile.py` passing before `/gsd-verify-work`.

### Wave 0 Gaps
- [ ] `tests/test_otel_tracing.py`, `tests/test_trace_propagation_plugins.py`, `tests/test_native_trace.py`, `tests/test_trace_parity.py`, `tests/test_trace_multihop.py`
- [ ] Extend `tests/fakes_otlp_collector.py` with span helpers (flatten `resourceSpans`, find by name) and `tests/native_otlp_helpers.py`
- [ ] Rust `trace.rs` unit tests; edge size stub measurement (Pitfall 5)
- [ ] Update `tests/test_phase1_idl_contracts.py` expected-symbol list and `include/postoffice.h` for `po_engine_trace_end`; extend `src/postoffice/metrics_parity.py`/Phase 9-11 parity tests for `signal="traces"`

## Security Domain

### Applicable ASVS Categories (level 1)

| ASVS Category | Applies | Standard Control |
|---------------|---------|-----------------|
| V2 Authentication | no | Collector auth headers are Phase 10/11 config; reuse redaction, add nothing |
| V3 Session Management | no | — |
| V4 Access Control | no | — |
| V5 Input Validation | yes | Strict W3C parse with length caps before parsing; tracestate <= 512/<= 32; strict UTF-8 decode of Kafka/AMQP header bytes; ignore non-str types |
| V6 Cryptography | no | Trace IDs are not secrets; no hand-rolled crypto. HTTPS to collector stays Python-only (Rust is plain HTTP by Phase 11 D-02) |
| V7 Logging | yes | Never log payload or header values; fixed debug messages (D-11) |
| V8 Data Protection | yes | Attribute whitelist; no payload content; topics are the only free-form string (document PII risk of topic names) |
| V12 Resources | yes | Bounded span ring, open-span table, export queue; drop-oldest; counted |

### Known Threat Patterns

| Pattern | STRIDE | Standard Mitigation |
|---------|--------|---------------------|
| Forged `traceparent` with sampled flag to force 100% span recording | DoS / Tampering | Parent-based sampling honors the flag (D-07) so mitigate by bounded ring/queue and drop counter; residual risk documented |
| Oversized/malformed tracestate or headers to bloat memory | DoS | Length/member caps before storing; drop invalid tracestate |
| Payload or header leakage through span attributes | Information Disclosure | Fixed attribute whitelist; tests assert absence of payload bytes and non-trace headers in exported JSON |
| Trace ID collision/zero IDs | Spoofing | Reject all-zero, regenerate |
| Unbounded open egress spans (native) | DoS | Capped handle table with drop-oldest |
| Log injection via collector text | Tampering | Reuse existing `_sanitize`/`sanitize` |

## Sources

### Primary (HIGH confidence)
- Codebase read this session: `src/postoffice/router.py`, `base_client.py`, `app.py`, `native.py` (route/FFI), `otel/{pipeline,config,__init__}.py`, `plugins/{mqtt,amqp,kafka,nanomq,http,websocket}_client.py`, `shadow.py`, `filtering.py`, `control_plane.py:117`, `native/libpostoffice/src/{engine.rs,lib.rs,adapters.rs,otlp/*,bin/postoffice-worker.rs}`, `include/postoffice.h`, `scripts/verify_edge_profile.py`, `docs/benchmarks/edge_size_baseline.json`, Phase 10/11 planning docs.
- Runtime probes in `.venv` (paho 2.1.0, pika 1.4.4, confluent-kafka 2.15.1, urllib, http.client).
- W3C Trace Context https://www.w3.org/TR/trace-context/ ; OTLP spec https://opentelemetry.io/docs/specs/otlp/ ; opentelemetry-proto `trace.proto` (raw.githubusercontent.com/open-telemetry/opentelemetry-proto) .

### Secondary (MEDIUM confidence)
- OTel semconv messaging registry https://opentelemetry.io/docs/specs/semconv/registry/attributes/messaging/

### Tertiary (LOW confidence)
- None beyond the `[ASSUMED]` items in the Assumptions Log.

## Metadata

**Confidence breakdown:**
- Standard stack: HIGH - no new packages; versions probed.
- Architecture: HIGH for Python; MEDIUM for native (handle table, shared worker refactor, size).
- Pitfalls: HIGH - each tied to a read line range.

**Research date:** 2026-11-21
**Valid until:** 2026-12-21 (stable domain; revisit if semconv `messaging.system.name` migration lands in D-05)
