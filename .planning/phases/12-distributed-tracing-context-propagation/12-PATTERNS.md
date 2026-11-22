# Phase 12: Distributed Tracing & Context Propagation - Pattern Map

**Mapped:** 2026-11-21
**Files analyzed:** 19 (new/modified)
**Analogs found:** 17 / 19

All analog paths were checked as git-tracked (`src/postoffice/otel/*`, `native/libpostoffice/src/otlp/*` confirmed via `git ls-files`).

## File Classification

| New/Modified File | Role | Data Flow | Closest Analog | Match |
|---|---|---|---|---|
| `src/postoffice/otel/tracing.py` (new) | utility/service | transform | `otel/metrics_bridge.py` (OTLP JSON mapping helpers) | role-match |
| `src/postoffice/otel/trace_export.py` (new) | service (exporter) | batch / event-driven | `otel/__init__.py` `MetricsExporter` + `otel/pipeline.py` | exact |
| `src/postoffice/otel/config.py` (mod) | config | request-response | itself, `_resolve_endpoint` (121-128) | exact |
| `src/postoffice/router.py` (mod `_route`) | service | request-response | itself (lines 583-840) | exact |
| `src/postoffice/app.py` (mod `_start_otel`/`_stop_otel`) | facade | lifecycle | itself (323-360) | exact |
| `src/postoffice/native.py` (mod: `end_egress`) | binding | request-response | `NativeEngine.start_otlp_export` | role-match |
| `src/postoffice/plugins/mqtt_client.py` (mod) | plugin | pub-sub | itself (40, 102-103, 142-171) | exact |
| `src/postoffice/plugins/nanomq_client.py` (mod) | plugin | pub-sub | inherits mqtt (forwards `**kwargs`) | exact |
| `src/postoffice/plugins/amqp_client.py` (mod) | plugin | pub-sub | itself (130-160, 186-200) | exact |
| `src/postoffice/plugins/kafka_client.py` (mod) | plugin | streaming | itself (165-185, 242-250) | exact |
| `src/postoffice/plugins/http_client.py` (mod) | plugin | request-response | itself (~131 `on_message`) | exact |
| `src/postoffice/plugins/websocket_client.py` (mod) | plugin | event-driven | itself (257, 424; add new decode helper) | role-match |
| `native/libpostoffice/src/otlp/trace.rs` (new) | utility/service | transform/batch | `otlp/encode.rs` + `otlp/mod.rs` | role-match |
| `native/libpostoffice/src/otlp/{config,mod,transport}.rs` (mod) | config/service | batch | themselves | exact |
| `native/libpostoffice/src/engine.rs` (mod `route_inner`, `build_outcome`) | service | request-response | itself (1672-1731) | exact |
| `native/libpostoffice/src/lib.rs` + `include/postoffice.h` (mod: `po_engine_trace_end`) | FFI | request-response | `po_engine_start_otlp_export` (lib.rs:1353-1376) | exact |
| `tests/test_otel_tracing.py`, `test_otel_trace_export.py`, `test_trace_propagation_plugins.py`, `test_trace_multihop.py` (new) | test | loopback | `tests/test_otel_pipeline.py`, `test_otel_lifecycle.py`, `fakes_otlp_collector.py` | exact |
| `tests/test_native_trace.py`, `test_trace_parity.py` (new) | test | FFI/parity | `tests/test_native_otlp_export.py`, `test_native_otlp_parity.py`, `native_otlp_helpers.py` | exact |
| `adapters.rs` / standalone worker | - | - | none (state machines only; shared helpers only) | none |
| Rust `trace.rs` open-span handle table | utility | bounded table | none | none |

## Pattern Assignments

### `src/postoffice/otel/trace_export.py` (exporter, batch)

**Analog:** `src/postoffice/otel/pipeline.py` + `MetricsExporter` in `otel/__init__.py`.

**Imports/pipeline reuse** (pipeline.py 1-30): `BoundedExportQueue(signal, maxlen, max_bytes, on_drop)`, `OtlpHttpSender(url, headers, timeout_s)`, `ExportWorker(signal, queue, sender, *, produce=callable, interval_s=...)`.
```python
class ExportWorker:
    def __init__(self, signal, queue, sender, *, produce=None, interval_s=None,
                 backoff_initial=None, backoff_max=None, rng=None) -> None:
    ...
    threading.Thread(target=self._run, name=f"postoffice-otel-{self.signal}", daemon=True)
```
Pass `signal="traces"` and a `produce` that drains the span ring into one JSON batch. Drops go to `postoffice_otel_dropped_total{signal="traces"}` via `on_drop` (see metrics.py:178-191, accepts any signal label).

**Resource/attr helper pattern** (metrics_bridge.py ~20): `[{"key": str(k), "value": {"stringValue": str(v)}} for k in sorted(mapping)]`; ints as decimal-string `intValue`. Reuse resource attributes (service.name, telemetry.sdk.language).

### `src/postoffice/otel/config.py` (config)

**Analog:** `_resolve_endpoint` (121-128):
```python
def _resolve_endpoint(environ):
    specific = _first_nonempty(environ, "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT")
    if specific: return specific
    base = _first_nonempty(environ, "OTEL_EXPORTER_OTLP_ENDPOINT")
    if base: return base.rstrip("/") + "/v1/metrics"
    return ""
```
Generalize to `_resolve_endpoint(environ, signal)` ("traces" -> `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`, `/v1/traces`); reuse `_first_nonempty`, `_parse_kv_list`, `redact_endpoint`. Honor `OTEL_TRACES_EXPORTER=none` (D-08). Invalid values warn and disable, never raise.

### `src/postoffice/app.py` (lifecycle)

**Analog:** `_start_otel` / `_stop_otel` (323-360):
```python
if self.native_engine is not None:
    logger.debug("OTLP export is owned by the native engine; ...")
    ... self.native_engine.start_otlp_export() ... return
if self._otel_exporter is not None and self._otel_exporter.is_running: return
try:
    from postoffice.otel import MetricsExporter
    exporter = MetricsExporter.from_env(self.metrics_manager)
    if exporter is not None: exporter.start(); self._otel_exporter = exporter
except Exception as exc:
    self._otel_exporter = None
    logger.warning("OTLP metrics export failed to start (%s)", type(exc).__name__)
```
Copy for the Python tracer, but per D-10 (planning) the Python Router tracer still starts for live adapter traffic under `use_native_engine=True`. Constructors stay side-effect free; set `router.tracer` in `start()`, clear in `stop()`.

### `src/postoffice/router.py` (service, request-response)

**Analog:** itself. Hook points (all in `_route`, begins 583):
- Ingress: after `ack_fn/nack_fn` resolved (~592-600): `tr = self.tracer; scope = tr.start_ingress(...) if tr is not None else None`; pop `trace_headers` from `source_kwargs` (so it does not reach filters/translate).
- Per-target: set `publish_kwargs["trace_headers"]`, wrap `on_confirm`/`on_error` BEFORE the circuit-breaker block reads them (router.py 751-755 sets coordinator callbacks, 789-825 read `orig_confirm/orig_error`):
```python
if coordinator:
    publish_kwargs["on_confirm"] = coordinator.on_confirm
    publish_kwargs["on_error"] = (lambda err, _c=coordinator, _rc=route_config: _c.on_error(err, _rc))
...
orig_confirm = publish_kwargs.get("on_confirm")
orig_error = publish_kwargs.get("on_error")
```
- Also end egress ERROR in: transform-error branch (~735), circuit-open branch (761-787), `except Exception` publish branch (834-836), unregistered-target branch. `end()` must be idempotent (MqttClient calls `on_error` then re-raises).
- Wrap body in `try/finally` so ingress/route never leak. Off path: one `None` check; add no kwargs when tracer is None (Pitfall 1).

### Plugins (carrier extract/inject)

**MQTT** `plugins/mqtt_client.py`: extract at `_on_message` (102-103):
```python
def _on_message(self, client, userdata, msg):
    self.on_message(msg.topic, msg.payload, qos=msg.qos)
```
-> add `trace_headers` from `getattr(msg.properties, "UserProperty", [])` only when v5 and tracer is on. Ctor: add explicit `mqtt_version: int = 4` (validate 4/5, `ValueError` otherwise; BaseClient swallows unknown kwargs). `_init_paho_client` (line 40) `mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=self.name)` -> add `protocol=mqtt.MQTTv5` when 5; preserve on `reload_security()`. Inject in `publish` (160-167): `self.client.publish(topic, message, qos=qos, retain=retain)` -> add `properties=` only when `trace_headers` present and v5. `NanoMqClient` forwards `**kwargs`.

**AMQP** `plugins/amqp_client.py`: extract in `_on_message` (130-160) where `extra_kwargs = {"exchange": method.exchange}` is built (add `properties.headers` decode, str/bytes only); inject at 192-194:
```python
properties=pika.BasicProperties(delivery_mode=kwargs.get('delivery_mode', 1))
```
-> add `headers={"traceparent": tp, ...}` inside the `_publish` closure only when present.

**Kafka** `plugins/kafka_client.py`: extract at the `self.on_message(msg.topic(), msg.value(), ack_fn=_ack, key=..., partition=..., offset=...)` call (~242) from `msg.headers()`; inject via `produce_kwargs["headers"] = [("traceparent", tp.encode("utf-8"))]` next to `key`/`partition` (178-183).

**HTTP** `plugins/http_client.py` (~131 `client_ref.on_message(topic, body, ack_fn=..., nack_fn=...)`): `self.headers.get("traceparent")`; inject in outbound request headers before `urllib.request.Request`.

**WebSocket** `plugins/websocket_client.py` (on_message at 257, 424): add a NEW helper alongside `decode_ws_envelope` (do not change its tuple return, asserted in tests/test_http_websocket_plugins.py:317-320) reading optional envelope `traceparent`/`tracestate`.

### `native/libpostoffice/src/engine.rs` (service)

**Analog:** itself. `published[i]` push (~1672-1683) and `build_outcome` (~1719-1731, keys `acked, nacked, requeue, firewall_verdict, rule, reason, published, dlq_published`):
```rust
published.push(JsonValue::Object(vec![
    ("target_broker".to_string(), JsonValue::Str(target_client.clone())),
    ("topic".to_string(), JsonValue::Str(target_topic)),
    ("payload_hex".to_string(), JsonValue::Str(crate::signing::hex_encode(&out_bytes))),
    ("kwargs".to_string(), JsonValue::Object(publish_kwargs)),
]));
```
Add sibling `"trace"` key only when tracing on. Use `Option<Arc<TraceRecorder>>` on `EngineState`; use `SystemTime` (not `now_sec`) for span times; separate sink mutex (never nested under the state lock beyond O(1) push). Dropped counter at engine.rs:551 is hard-coded `signal="metrics"`; add traces counter in both renderers (also `otlp/encode.rs`).

### `native/libpostoffice/src/lib.rs` + `include/postoffice.h`

**Analog:** `po_engine_start_otlp_export` (lib.rs 1353-1363):
```rust
#[no_mangle]
pub unsafe extern "C" fn po_engine_start_otlp_export(engine: *mut PoEngineHandle) -> PoStatus {
    catch_unwind(AssertUnwindSafe(|| {
        if engine.is_null() { return PoStatus::ErrInvalidArgument; }
        let _ = (*engine).0.start_otlp_exporter();
        PoStatus::Ok
    })).unwrap_or(PoStatus::ErrInternal)
}
```
Copy for `po_engine_trace_end(engine, handle: u64, status: i32)`; unknown/evicted handle returns `Ok` (no-op). Do not bump `PO_ABI_VERSION`. Update `tests/test_phase1_idl_contracts.py` symbol list and header comment.

### `native/libpostoffice/src/otlp/trace.rs` and exporter sharing

**Analog:** `otlp/mod.rs` (`start` at 120, `stop` 149, `queue_depth` 166), `transport.rs` (`BoundedQueue`, `compute_backoff`, `http_post`, `JitterRng`), `config.rs` (`parse_endpoint`, `parse_kv_list` -> make `pub(super)`). Parameterize the existing worker (metrics tick vs span drain) instead of duplicating. Size rules (Pitfall 5): avoid `format!`, `sort_by`, `to_lowercase`, `mpsc`, `BTreeMap::clone`; manual hex. Tests via `otlp::test_support::{FakeCollector, ScriptedCollector, wait_until}` (mod.rs ~379-690).

### Tests

**Analogs:** `tests/fakes_otlp_collector.py` (`FakeOtlpCollector`, path-agnostic; add span-flatten helpers), `tests/native_otlp_helpers.py`, `tests/test_otel_pipeline.py` (outage/backoff), `tests/test_otel_lifecycle.py` (start/stop), `tests/test_native_otlp_parity.py` (Python-vs-native parity), all mock network clients hermetically (MagicMock). Include a vector table shared by Python and Rust W3C parsers, and byte-identical-when-off assertions.

## Shared Patterns

### Reserved carrier kwarg
`trace_headers: {"traceparent": str, "tracestate": str}` (lowercase keys, D-10). Not `headers` (filtering.py 77-79, 338-342 owns `$headers.*`). Set only when tracing is on.
**Apply to:** router.py, all 5 plugins, native `source_kwargs`.

### Disabled path
Single `None` check; no allocation/lock; no new kwargs/outcome keys. **Apply to:** router, adapters, engine.rs.

### Error handling / safety
Invalid config: `logger.warning(... type(exc).__name__)`, disable, never raise. Never log header values or payload (fixed debug message, D-11). Length-check before parse (traceparent exactly 55 for v00, tracestate <=512 chars / <=32 members, drop not truncate). Strict UTF-8 decode for Kafka/AMQP bytes; ignore non-str types.

### Bounded everything
Span ring 2048, open-span table 4096 (drop-oldest, counted); export via `BoundedExportQueue`.

## No Analog Found

| File | Role | Reason |
|---|---|---|
| Native adapters extract/inject (`adapters.rs`, standalone worker) | adapter | Only state machines exist; implement shared pure helpers in `trace.rs` |
| Rust open-span handle table | utility | No bounded handle table exists; use RESEARCH.md Pitfall 4 |

## Metadata

**Analog search scope:** `src/postoffice/{router,app,otel,plugins}`, `native/libpostoffice/src/{lib,engine,otlp}`, `tests/`
**Pattern extraction date:** 2026-11-21
