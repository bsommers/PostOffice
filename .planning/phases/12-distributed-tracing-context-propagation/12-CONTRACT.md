# Phase 12 Shared Contract (Python and native engines)

**Purpose:** one source of truth that every Phase 12 plan cites, so the Python tracer, the Rust tracer, the adapters and the cross-engine parity tests cannot drift. It records Claude's-discretion mappings (CONTEXT "Claude's Discretion") and the locked decisions they implement. Locked decisions win over anything here.

Decision labels: CONTEXT.md reuses D-07..D-10 for two different things. "D-07 (sampler)", "D-08 (tracestate)", "D-09 (MQTT 5)", "D-10 (carrier keys)" are the original decisions. "planning D-07 (trace_end ABI)", "planning D-08 (generic endpoint enables traces)", "planning D-09 (size budget)", "planning D-10 (Python tracer under native)" are the planning-time decisions appended to CONTEXT.md.

## C1. Carrier kwarg (D-01, D-10, planning D-07)

- One reserved kwarg `trace_headers`: a dict of lowercase string keys `traceparent` (required) and `tracestate` (optional). It is never named `headers` (that is the `$headers.*` filter namespace, `src/postoffice/filtering.py`).
- Inbound: an adapter puts `trace_headers` into the kwargs it passes to `BaseClient.on_message` (Python) or into `source_kwargs` (native `po_engine_route`), only when tracing is active and a carrier was present. Carrier-less ingress passes nothing (D-11).
- Outbound (Python): the Router sets `publish_kwargs["trace_headers"]` only when its tracer is active; adapters pop it in `publish()` and never forward it to a broker library. Outbound keys are always lowercase (D-10).
- Outbound (native): `published[i]` gains a sibling key `trace` only when the native tracer is active: `{"traceparent": str, "tracestate": str (only when valid), "span": int}`. `span` is a handle >= 1 below 2^53 (process counter) or `0` for an unsampled egress; `po_engine_trace_end(engine, span_handle, status)` completes it (status 1 = OK, 2 = ERROR, any other value is treated as ERROR; unknown, evicted or `0` handle is a no-op returning PO_OK; null engine is PO_ERR_INVALID_ARGUMENT). `PO_ABI_VERSION` is unchanged. With tracing off the outcome JSON and publish kwargs are byte-identical to today.
- The router pops `trace_headers` from `source_kwargs` before filters, retry cap and `_translate_semantics` (Python); native evaluates filters on a copy without that key only when the key is present.
- Adapters decide "tracing active" with `postoffice.otel.tracing.active_tracer(router)`, which is an `isinstance(..., Tracer)` check. Many existing tests pass `MagicMock()` routers whose attributes are truthy, so a bare truthiness check is forbidden.
- Header-value discipline (ASVS V5): length-check before parsing, `traceparent` at most 512 characters, `tracestate` at most 512 characters and 32 members, strict UTF-8 decode of bytes (invalid means ignore), non-string/bytes values ignored, key match case-insensitive, never log a header value.

## C2. Span model (D-03, D-04, D-05, D-11)

Per message, in both engines:

| Span | Kind (OTLP int) | Parent | Starts / ends |
|------|-----------------|--------|---------------|
| `ingress` | CONSUMER (5) | remote parent-id when the incoming `traceparent` is valid, else none (new root) | starts when routing begins, ends when the route call returns |
| `route` | INTERNAL (1) | `ingress` | created only after the ingress firewall passes; ends with ingress |
| `egress` | PRODUCER (4) | `route` | one per matched, filter-passing target route; ends on publish confirm (OK) or error (ERROR), never on enqueue |

The egress span's own span-id is the parent-id injected into the outgoing `traceparent`. Ingress and route never wait for acks; egress may outlive them.

Attribute whitelist (exact keys; nothing else may ever be set; never payload content; never header values other than trace IDs):

| Span | Attributes |
|------|------------|
| `ingress` | `postoffice.source_broker`, `messaging.system` (source protocol), `messaging.destination.name` (source topic), `messaging.message.body.size` (int) |
| `route` | `postoffice.source_broker`, `messaging.destination.name` (source topic), `messaging.message.body.size` (int) |
| `egress` | `postoffice.route_id`, `postoffice.source_broker`, `postoffice.target_broker`, `messaging.system` (target protocol), `messaging.destination.name` (target topic), `messaging.message.body.size` (outbound size after any transform, int) |
| any span with a reason | plus `postoffice.reason` |

String attribute values (topics and broker names are the only free-form strings) are truncated to 256 characters at a character boundary in both engines; integer values are `messaging.message.body.size` only.

Status and reason (reason vocabulary is the `postoffice_routing_errors_total{error_type}` set plus `filtered`; a reason equals the last error type the same branch records):

| Situation | Span carrying it | OTLP status | `postoffice.reason` |
|-----------|------------------|-------------|---------------------|
| Normal path, confirmed | every span | OK (1) | absent |
| Firewall verdict other than allow | `ingress` only (no `route`, no `egress`) | ERROR (2) | the verdict action string (not the rule name) |
| No trie match, policy `dlq` handled it | `route` | ERROR | `unroutable` |
| No trie match, dropped (policy `drop`, `dlq` fell through, or no nack callback) | `route` | ERROR | `unroutable_dropped` |
| No trie match, nacked | `route` | ERROR | `unroutable_nacked` |
| Every match filtered out or assigned to the peer engine | `route` | OK | `filtered` |
| Per-target schema transform failure | `egress` (started and ended at once) | ERROR | `schema_validation_error` |
| Target broker not registered | `egress` (started and ended at once) | ERROR | `unregistered_target` |
| Publish exception, adapter `on_error`, native simulated `fail_publish` | `egress` | ERROR | `publish_failure` |
| Python circuit breaker open and not buffered | `egress` | ERROR | `circuit_open` |
| Python circuit breaker open and buffered | `egress` stays open until the flushed publish confirms or errors | | |

Messages shed by the in-flight limiter (`Router._shed_over_cap`) never enter `_route` and produce no spans. DLQ publishes produce no extra egress span; the DLQ outcome is visible through the status and reason above.

## C3. Derived values

- `postoffice.route_id` = `<source_broker>:<source_topic>-><target_broker>:<target_topic>` with the concrete message topic as `source_topic` (OQ3). It equals `control_plane.py` route ids only for non-wildcard routes.
- `messaging.system` from the broker's protocol name: `kafka` -> `kafka`, `amqp` -> `rabbitmq`, `mqtt` and `nanomq` -> `mqtt`, `http` and `webhook` -> `http`, `websocket` -> `websocket`; any other protocol string of at most 64 printable ASCII characters is used as given; unregistered, unknown or non-string -> `unknown`. Python reads `client.protocol_name` (set by `ClientRegistry.create_client`); native reads `BrokerRegistration.protocol`.

## C4. W3C Trace Context and sampling (D-07 sampler, D-08 tracestate, D-11)

- `traceparent` version `00` is exactly 55 characters `vv-<32 hex>-<16 hex>-<2 hex>`, lowercase hex only. Version `ff` is invalid. All-zero trace-id or parent-id is invalid. For versions above `00` only the first four fields are parsed: length at least 55 and, when longer, character 56 must be `-`. Flags are masked with `0x01`. Over 512 characters, surrounding whitespace and uppercase hex are invalid. Invalid or absent means a new root trace and the incoming `tracestate` is discarded.
- `tracestate` is kept verbatim when valid and dropped when invalid (never truncated). Valid: 1 to 32 members separated by commas with optional space or tab around each member, total length at most 512 characters, each member `key=value`; key starts with a lowercase letter or digit and uses only lowercase letters, digits and `_ - * /` plus at most one `@` (key at most 256 characters; at most 241 before `@` and 14 after); value 1 to 256 printable ASCII characters (0x20 to 0x7e) excluding `,` and `=` and not ending in a space; duplicate keys, empty members (including a trailing comma), non-ASCII and control characters are invalid. PostOffice never adds a vendor entry. `tracestate` without a valid `traceparent` is discarded.
- Outgoing context: version `00`, new egress span-id, flags `01` when sampled else `00`, tracestate passed through when it was valid.
- IDs: trace-id 16 random bytes, span-id 8 random bytes, never all zero, lowercase hex. Not secrets; no CSPRNG machinery or new crates.
- Sampler (both engines, parent-based): a valid incoming `traceparent` decides (flag bit 0). Otherwise `sampled = low56(trace_id) < threshold` where `low56` is the last 14 hex digits read big-endian and `threshold = floor(ratio * 72057594037927936.0)` computed in IEEE double (2^56). Ratio 1.0 is always sampled, 0.0 never. Unsampled messages create no span objects and export nothing but still propagate a `traceparent` with flag `00` (D-07).

## C5. Environment matrix for traces (D-06, D-07, planning D-08), env-only

| Variable | Behavior |
|----------|----------|
| `OTEL_SDK_DISABLED` | `true` (any case, trimmed) disables silently |
| `OTEL_TRACES_EXPORTER` | `none` (any case, trimmed) disables (planning D-08 opt-out); any other non-blank value is ignored |
| `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` | used as given, wins over the base endpoint |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | base endpoint also enables traces: trailing `/` trimmed, `/v1/traces` appended (planning D-08) |
| neither endpoint | tracing is off: no object graph, no thread, no socket |
| `OTEL_EXPORTER_OTLP_TRACES_HEADERS` over `OTEL_EXPORTER_OTLP_HEADERS` | per header name, case-insensitive (same parser as metrics) |
| `OTEL_EXPORTER_OTLP_TRACES_TIMEOUT` then `OTEL_EXPORTER_OTLP_TIMEOUT` | ms, positive integer, invalid warns and keeps 5000 |
| `OTEL_EXPORTER_OTLP_TRACES_PROTOCOL` then `OTEL_EXPORTER_OTLP_PROTOCOL` | `grpc` disables with a warning, unknown values warn and send JSON |
| `OTEL_RESOURCE_ATTRIBUTES`, `OTEL_SERVICE_NAME` | same rules as metrics (service name wins; `telemetry.sdk.language` python or rust) |
| `OTEL_TRACES_SAMPLER` | unset, `parentbased_traceidratio` or `traceidratio` use the ratio; `parentbased_always_on` or `always_on` mean 1.0; `parentbased_always_off` or `always_off` mean 0.0; any other value warns once and disables tracing (fail closed; this deviates from the RESEARCH A4 fall-back deliberately). Every variant stays parent-based (D-07) |
| `OTEL_TRACES_SAMPLER_ARG` | finite float in [0, 1]; invalid warns once and uses 1.0; ignored for the `always_*` names |
| `OTEL_BSP_SCHEDULE_DELAY` | batch flush interval in ms (default 5000); invalid warns and keeps the default. Standard OTel variable, used instead of a hidden test seam in the C ABI |
| `OTEL_METRIC_EXPORT_INTERVAL`, `OTEL_EXPORTER_OTLP_METRICS_*` | never affect traces; an invalid metrics value never disables traces |

Blank values count as unset. Invalid configuration warns once (fixed text plus variable name or the redacted endpoint, never a value) and disables; it never raises or panics. Rust refuses `https://` exactly like Phase 11 D-02.

## C6. Python API (`src/postoffice/otel/tracing.py`, `trace_export.py`)

- Constants `SPAN_KIND_INTERNAL=1`, `SPAN_KIND_PRODUCER=4`, `SPAN_KIND_CONSUMER=5`, `STATUS_UNSET=0`, `STATUS_OK=1`, `STATUS_ERROR=2`.
- `parse_traceparent(value) -> Optional[(trace_id, parent_id, sampled)]`; `format_traceparent(trace_id, span_id, sampled) -> str`; `valid_tracestate(value) -> Optional[str]` (the value when valid); `messaging_system(protocol_name) -> str`; `carrier_from_pairs(pairs) -> Optional[dict]` and `carrier_from_mapping(mapping) -> Optional[dict]` (strict, case-insensitive, lowercase keys, `None` when no usable `traceparent`); `active_tracer(router) -> Optional[Tracer]`.
- `Span` with `name, kind, trace_id, span_id, parent_span_id, trace_state, start_ns, end_ns, status, attributes`; attribute setting enforces the C2 whitelist.
- `Tracer(sink, sampler_ratio=1.0)`; `start_ingress(source_broker, source_protocol, source_topic, payload_size, carrier) -> IngressScope`. No tracer entry point may ever raise into routing: internal failures degrade to a no-op scope.
- `IngressScope`: `begin_route()`, `mark(reason, error=False)` (route outcome), `block(action)` (firewall: ends ingress ERROR, no route), `finish()` (idempotent; ends route then ingress), `start_egress(route_id, target_broker, target_protocol, target_topic, size) -> EgressSpan`.
- `EgressSpan`: `headers` (dict for `publish_kwargs["trace_headers"]`, carries flag `00` when unsampled), `wrap_confirm(cb)`, `wrap_error(cb)` (wrappers end the span then call the original, which may be `None`), `end_ok()`, `fail(reason)`. `end_ok`/`fail` are idempotent (first call wins) because `MqttClient.publish` calls `on_error` and then re-raises.
- `TraceExporter(config, metrics_manager, *, flush_interval_s=None, ring_cap=2048, backoff_initial=None, backoff_max=None, queue_maxlen=None, queue_max_bytes=None)` with `from_env(metrics_manager, environ=None, **overrides) -> Optional[TraceExporter]`, `start()`, `stop()`, `is_running`, `submit(span)` (never blocks or raises; drop-oldest, counted), `tracer` property. Thread name `postoffice-otel-traces` (from `ExportWorker`). It reuses `BoundedExportQueue`, `OtlpHttpSender`, `ExportWorker` unchanged.
- `OtelConfig.from_env(environ=None, signal="metrics")` gains `signal="traces"`; `OtelConfig` gains defaulted fields `sampler_ratio: float = 1.0` and `flush_interval_ms: int = 5000`.
- `Router` gains `tracer: Optional[Tracer] = None` (set by `PostOffice` only). Disabled path costs one `None` check and one dict pop.

## C7. Rust API (`native/libpostoffice/src/otlp/trace.rs`)

- Pure functions `parse_traceparent`, `format_traceparent`, `valid_tracestate`, sampler threshold, ID generator seeded like `JitterRng` (RandomState plus nanos plus a counter), all std only.
- `SpanData` (ids, optional parent, `&'static str` name, kind, start/end ns from `SystemTime`, status, optional trace state, attribute list restricted to the C2 keys). `TraceRecorder` (held as `Arc`, own `Mutex`, never nested under the engine state lock beyond O(1) pushes): bounded ring (2048, drop-oldest, counted into a shared `Arc<AtomicU64>`), bounded open-egress table (4096; the oldest, and any span open longer than 5 minutes, is ended UNSET with reason `unfinished` and exported through the ring; handles from a process-wide counter, unique across recorder restarts), `drain(max)`.
- Per-message builder `MessageTrace` owned by one `route()` call: `begin_message(...)`, `block_at_ingress(action)`, `begin_route()`, `mark(reason, error)`, `start_egress(...) -> (handle, traceparent, tracestate)`, `fail_egress(..., reason)`, `finish()`; plus `TraceRecorder::end_egress(handle, ok)`.
- `encode_trace_batch(spans, resource_attributes) -> Option<Vec<u8>>`.
- `EngineState.tracer: Option<Arc<TraceRecorder>>` is `None` unless the traces exporter started. Names are the contract between plans 12-02, 12-05 and 12-06; a plan that must deviate records it in its SUMMARY.
- Size rules (11-GAP-SIZE.md): avoid `format!`, `to_lowercase`, `sort_by`, `mpsc`, `BTreeMap::clone`; hand-rolled hex and decimal; reuse `transport::{BoundedQueue, compute_backoff, http_post, JitterRng}` and the one worker loop (parameterize it, do not copy it); no `[dependencies]`.

## C8. OTLP trace JSON (both engines)

`POST <endpoint>` (default path `/v1/traces`), `Content-Type: application/json`: `resourceSpans[]` with `resource.attributes` (the metrics resource attributes), one `scopeSpans[]` with `scope.name = "postoffice"`, `spans[]`. Per span: `traceId` and `spanId` and `parentSpanId` lowercase hex strings (`parentSpanId` omitted for roots), `traceState` only when a valid tracestate was received, `name`, `kind` (int), `startTimeUnixNano` and `endTimeUnixNano` decimal strings, `attributes` as `{"key", "value": {"stringValue"}}` or `{"key", "value": {"intValue": "<decimal string>"}}`, `status: {"code": 1|2}`. At most 512 spans per payload. Wall-clock times come from `SystemTime`/`time.time_ns()`, never from the synthetic `now_sec` that callers pass to the native engine.

## C9. Bounds and drop accounting (OTEL-06)

Span ring 2048 (drop-oldest, one drop per evicted span), open-egress table 4096 (native only), export queue 2048 batches / 16 MiB (existing defaults). All drops are counted in `postoffice_otel_dropped_total{signal="traces"}`; the family HELP becomes "Telemetry export items (batches or spans) dropped before delivery, by signal" in both engines. Tracing never blocks, raises into, or drops routing; a collector outage affects only the export side.

## C10. Test-infrastructure rules

- Existing Phase 10/11 metrics suites set only `OTEL_EXPORTER_OTLP_ENDPOINT`; with planning D-08 that now also enables traces. Metrics-focused fixtures opt out with `OTEL_TRACES_EXPORTER=none` (assertions are never weakened). New trace tests opt in explicitly.
- Python hermetic tests use `FakeOtlpCollector` and `OTEL_BSP_SCHEDULE_DELAY` (or the `flush_interval_s` seam) to avoid waiting the default 5 s. Span helpers `flatten_spans(requests)`, `find_span(spans, name)` and `span_attr_map(span)` live in `tests/fakes_otlp_collector.py` (added by plan 12-01); import them instead of re-parsing OTLP JSON.
- Rust tests never call `std::env::set_var`; everything goes through the injectable lookup closure.
- Never write build or test output under `/tmp`: `TMPDIR=/datanapps/claude-tmp/po-tmp`, cargo targets under `/datanapps/cargo-target/po12-*`. After any Rust edit run the default-target `cargo build --release --manifest-path native/libpostoffice/Cargo.toml` before Python native tests (Python loads `native/libpostoffice/target/release/libpostoffice.so`).
- Edge size measurements write their report with `--output` to the scratch directory; only the phase gate plan regenerates the tracked `docs/benchmarks/edge_profile_report.json`.
