# Phase 12: Distributed Tracing & Context Propagation - Context

**Gathered:** 2026-11-20
**Status:** Ready for planning

<domain>
## Phase Boundary

Each routed message produces ingress, route, and egress spans in both the Python and native engines, with W3C `traceparent` extracted from and injected into MQTT 5 user properties, AMQP headers, Kafka headers, and HTTP/WebSocket headers, so a multi-hop journey appears as one trace. Tracing is off by default and never blocks or drops routing (Phase 10 safety gate). Logs/DLQ export (Phase 13) and runtime ControlPlane config (Phase 14) are out of scope.

</domain>

<decisions>
## Implementation Decisions

### Native carrier path and span ownership
- **D-01:** Inbound carrier headers are extracted by the adapter and passed in the existing `source_kwargs` JSON blob to `po_engine_route`; no ABI change. Native creates the spans, and returns per-target outgoing trace context (traceparent/tracestate) in the route outcome JSON; adapters inject it on publish. The standalone Rust worker's own adapters (`adapters.rs`) implement the same extract/inject. — **Reversibility:** costly — defines the Python/native contract and outcome JSON shape.
- **D-02:** With `use_native_engine=True`, native emits all spans and the Python tracer does not start (same no-double-export rule as Phase 11 D-01). Because Python adapters perform the publish under a Python-hosted native engine, egress completion is reported back into the engine (an end-span call keyed by span handle) so native exports the finished egress span.

### Span model
- **D-03:** Per message: `ingress` (SpanKind CONSUMER, child of the incoming traceparent if valid) → `route` (INTERNAL, child of ingress) → one `egress` (PRODUCER) per fan-out target, each a child of `route`. Each egress span's own span ID is what gets injected as the outgoing `traceparent`, so the next hop's ingress parents to it. — **Reversibility:** costly — span names/shape become part of dashboards and conformance.
- **D-04:** An egress span ends on broker publish confirm (success) or error (status ERROR) via the existing `on_confirm`/`on_error` callbacks, not on enqueue. Spans for DLQ'd/unroutable/filtered messages carry a status plus a reason code.
- **D-05:** Attributes: `postoffice.route_id`, `postoffice.source_broker` / `postoffice.target_broker`, `messaging.system`, `messaging.destination.name` (topic), payload size in bytes, status/DLQ reason code. Never payload content, and no header values other than trace IDs.

### Export and sampling
- **D-06:** Spans are exported with the hand-rolled OTLP/HTTP JSON pipeline (`POST /v1/traces`), reusing Phase 10's `BoundedExportQueue` (Python) and Phase 11's Rust exporter: drop-oldest buffer, 5 s timeout, capped backoff, automatic resume. No new dependencies in either engine (Rust: no new `[dependencies]`; `scripts/verify_edge_profile.py` budgets must still pass). Honors `OTEL_EXPORTER_OTLP_ENDPOINT` / `_TRACES_ENDPOINT`, headers, timeout, `OTEL_SDK_DISABLED`, `OTEL_SERVICE_NAME`. Drops reported via `postoffice_otel_dropped_total{signal="traces"}`. Env-only (runtime config is Phase 14).
- **D-07:** Tracing is off unless a traces endpoint is configured. Sampler is `parentbased_traceidratio` with default ratio 1.0 (`OTEL_TRACES_SAMPLER_ARG`): honor the incoming sampled flag, apply the ratio to new roots. Unsampled messages still propagate a traceparent with flag `00` but record and export nothing. Disabled path adds no allocation or lock to the routing hot path.
- **D-08:** `tracestate` is passed through verbatim when valid (<= 512 bytes, <= 32 members) and dropped when invalid; PostOffice adds no vendor entry.

### Carrier mapping and fallbacks
- **D-09:** MQTT 5 is opt-in via a protocol option on the MQTT and NanoMQ adapters; the default stays MQTT 3.1.1 (unchanged behavior). On MQTT 5 the carrier is user properties; on 3.1.1 ingress starts a new root trace and egress cannot inject. — **Reversibility:** costly — adapter config surface and paho v5 callback path.
- **D-10:** Carrier keys are lowercase `traceparent` and `tracestate` everywhere (MQTT 5 user properties, AMQP headers as str, Kafka headers as UTF-8 bytes, HTTP/WebSocket headers). Inbound lookup is case-insensitive; outbound is always lowercase.
- **D-11:** Absent or malformed `traceparent` (bad version/length, all-zero IDs) and carrier-less ingress start a new root trace; the message is routed and acked normally. No DLQ, no nack, no new metric (debug log only). Egress still injects the new context wherever the target protocol has a carrier.

### Claude's Discretion
- Module layout (e.g. `otel/tracing.py`, `otlp/trace.rs`), ID generation approach, exact OTLP trace JSON mapping, span-handle representation across the FFI, thread/lock mechanics, and test seams (extend the loopback fake collector and the Python-vs-native parity approach to traces).

</decisions>

<canonical_refs>
## Canonical References

**Downstream agents MUST read these before planning or implementing.**

### Requirements and roadmap
- `.planning/ROADMAP.md` — Phase 12 goal and 5 success criteria
- `.planning/REQUIREMENTS.md` — OTEL-03, OTEL-04 (and OTEL-06 safety gate)
- `.planning/STATE.md` — Phase 12 blocker note: MQTT 3.1.1 has no user properties; define new-trace fallback

### Prior phase decisions (export pipeline to reuse)
- `.planning/phases/10-python-otlp-metrics-export-safety-gates/10-CONTEXT.md` — hand-rolled OTLP/HTTP JSON, `BoundedExportQueue`, env-only config, safety gate
- `.planning/phases/11-native-otlp-metrics-export/11-CONTEXT.md` — Rust exporter, no-double-export rule, no new crates, edge size budget
- `.planning/phases/09-native-metrics-parity/09-CONTEXT.md` — Python/native parity-check approach

### Code
- `src/postoffice/otel/` (`config.py`, `pipeline.py`, `metrics_bridge.py`) — Python export pipeline
- `native/libpostoffice/src/otlp/` (`config.rs`, `encode.rs`, `transport.rs`) — native exporter
- `src/postoffice/router.py` (`route`, `_route`) and `native/libpostoffice/src/engine.rs` (`route`, `route_inner`) — span insertion points
- `src/postoffice/native.py` (`NativeEngine.route`) and `native/libpostoffice/src/lib.rs` (`po_engine_route`) — FFI boundary carrying `source_kwargs_json`
- `src/postoffice/plugins/` (`mqtt_client.py`, `amqp_client.py`, `kafka_client.py`, `http_client.py`, `websocket_client.py`) and `native/libpostoffice/src/adapters.rs` — carrier extract/inject
- External: W3C Trace Context spec (`traceparent` / `tracestate` format and validity rules) — no local copy

</canonical_refs>

<code_context>
## Existing Code Insights

### Reusable Assets
- `source_kwargs` plumbing: `BaseClient.on_message(**kwargs)` -> `Router.route(**source_kwargs)` and `NativeEngine.route(source_kwargs)` -> `po_engine_route` already carry a JSON kwargs blob.
- `BoundedExportQueue` and native OTLP transport/config modules from Phases 10-11.
- `BaseClient.publish(..., on_confirm, on_error, **kwargs)` gives the egress-end hook and a place to pass outgoing headers.

### Established Patterns
- Constructors are side-effect free; exporters start in `PostOffice.start()` and stop in `stop()`.
- Python and native parity proven by hermetic tests against a loopback fake collector and the conformance/shadow harness.
- Invalid config warns and disables; never raises or panics.

### Integration Points
- Router `route`/`_route` and native `route_inner` (ingress/route spans); fan-out coordinator and publish confirm callbacks (egress spans).
- MQTT adapter currently uses `mqtt.Client(CallbackAPIVersion.VERSION2)` without a protocol option (MQTT 3.1.1).

</code_context>

<specifics>
## Specific Ideas

No specific requirements — open to standard approaches (W3C Trace Context semantics).

</specifics>

<deferred>
## Deferred Ideas

- Optional `opentelemetry-sdk` Python extra — rejected for this milestone (single hand-rolled wire path).
- A `postoffice_trace_context_invalid_total` metric — not added; revisit only if operators need it.
- Switching the MQTT default to MQTT 5 — not now; would change shipped behavior.

</deferred>

---

*Phase: 12-Distributed Tracing & Context Propagation*
*Context gathered: 2026-11-20*

## Planning-time decisions (user-confirmed after research, 2026-11-21)
- **D-07 (amends D-01):** Additive ABI call `po_engine_trace_end(handle, status)` is ALLOWED, with a bounded open-span handle table; optional `trace` key on `published[i]` only when tracing is on (default-off output byte-identical).
- **D-08:** Generic `OTEL_EXPORTER_OTLP_ENDPOINT` also enables traces; `OTEL_TRACES_EXPORTER=none` opts out.
- **D-09:** Edge size budget (~32 KiB headroom): Wave-0 measurement; if tracing cannot fit, STOP and escalate to the user. Never raise limits or re-baseline.
- **D-10 (amends D-02):** Under `use_native_engine=True`, the Python Router still traces live adapter traffic.
- Remaining research open questions (OQ2 WebSocket envelope fields, OQ3 route_id concrete-topic form, OQ8 dropped-counter units): follow the researcher's recommendations in 12-RESEARCH.md.
