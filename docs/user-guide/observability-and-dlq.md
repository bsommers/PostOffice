# Observability & Dead Letter Queues

[← Back to User Guide](README.md) | [← Back to Project README](../../README.md)

PostOffice provides enterprise-grade observability and failure isolation via Prometheus metrics instrumentation and configurable Dead Letter Queue (DLQ) poison-pill quarantine.

---

## Table of Contents
- [Prometheus Metrics Instrumentation](#prometheus-metrics-instrumentation)
  - [Metric Collectors Reference](#metric-collectors-reference)
  - [Enabling the HTTP Scraping Endpoint](#enabling-the-http-scraping-endpoint)
  - [Native Engine Metrics Server](#native-engine-metrics-server)
  - [Metric Parity Between Engines](#metric-parity-between-engines)
  - [Scraping via Prometheus / OpenTelemetry](#scraping-via-prometheus--opentelemetry)
- [OpenTelemetry (OTLP) Metrics Export](#opentelemetry-otlp-metrics-export)
  - [Enabling Export](#enabling-export)
  - [Environment Variables](#environment-variables)
  - [What Is Exported](#what-is-exported)
  - [Safety Guarantees](#safety-guarantees)
  - [Operational Notes](#operational-notes)
  - [Troubleshooting and Security](#troubleshooting-and-security)
- [Distributed Tracing (OTLP Traces)](#distributed-tracing-otlp-traces)
  - [Enabling Tracing](#enabling-tracing)
  - [Tracing Environment Variables](#tracing-environment-variables)
  - [Span Model](#span-model)
  - [Context Propagation Carriers](#context-propagation-carriers)
  - [Sampling and tracestate](#sampling-and-tracestate)
  - [Native engine tracing](#native-engine-tracing)
  - [Tracing Safety Guarantees and Limits](#tracing-safety-guarantees-and-limits)
  - [Tracing Troubleshooting and Privacy](#tracing-troubleshooting-and-privacy)
- [Dead Letter Queue (DLQ) Routing](#dead-letter-queue-dlq-routing)
  - [Global Default vs. Per-Route DLQ](#global-default-vs-per-route-dlq)
  - [Structured Forensic JSON Envelope](#structured-forensic-json-envelope)
  - [Binary & Base64 Payload Safety](#binary--base64-payload-safety)
  - [Anti-Recursion Loop Protection](#anti-recursion-loop-protection)

---

## Prometheus Metrics Instrumentation

PostOffice embeds Prometheus instrumentation via `MetricsManager`, providing real-time visibility into message throughput, routing latencies, error classifications, and dead-letter dispatches.

### Metric Collectors Reference

| Metric Name | Type | Labels | Description |
|---|---|---|---|
| `postoffice_messages_routed_total` | Counter | `source_broker`, `target_broker`, `status` | Total count of messages routed, labeled by delivery outcome (`"success"` or `"error"`). |
| `postoffice_routing_errors_total` | Counter | `source_broker`, `error_type` | Total errors encountered, classified by type (`"unroutable"`, `"unroutable_nacked"`, `"unroutable_dropped"`, `"publish_failure"`, `"circuit_breaker_open"`, `"schema_validation_error"`, `"unregistered_target"`, `"dlq_recursion"`). |
| `postoffice_routing_duration_seconds` | Histogram | `source_broker` | Latency distribution of routing operations from ingress receipt to egress dispatch. Both engines use the same default buckets: `0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1.0, 2.5, 5.0, 7.5, 10.0` plus `+Inf`. |
| `postoffice_dlq_messages_total` | Counter | `source_broker`, `dlq_broker`, `dlq_topic` | Total messages diverted into Dead Letter Queues. |
| `postoffice_dlq_refused_total` | Counter | `source_broker`, `reason` | DLQ writes refused by the budget (`oversize`, `rate`, `bytes`). A rising value means a sender is misbehaving or misconfigured. |
| `postoffice_control_events_total` | Counter | `result` | Control Plane events seen by a Data Plane worker, by outcome (`applied`, `stale`, `gap`, `unsigned`, `bad_signature`, `bad_version`, `oversize`, `rate_limited`, `forbidden_action`, `invalid`). See [Securing the Control Plane](distributed-plane.md#securing-the-control-plane). |
| `postoffice_ingress_total` | Counter | `source_broker`, `rule`, `action` | Messages stopped by the ingress firewall. See [Ingress Firewall](ingress-firewall.md#metrics). |
| `postoffice_sender_events_total` | Counter | `source_broker`, `category` | Problem events attributed to senders. |
| `postoffice_inflight_messages` | Gauge | `source_broker` | Accepted messages not yet acknowledged. The engines differ: the Python engine reports leases for sources with `set_inflight_limit` until ack/nack. The native engine is route-scoped: it counts a message from entry to exit of `route()` and emits a `0.0` series for every accepted source. Because scrapes serialise with routing, the native value reads as an idle/presence indicator rather than a queue depth. |
| `postoffice_circuit_breaker_state` | Gauge | `target_broker` | Current state of per-broker egress circuit breaker (`0` = `CLOSED`, `1` = `OPEN`, `2` = `HALF_OPEN`). |
| `postoffice_otel_dropped_total` | Counter | `signal` | Telemetry export items dropped before delivery to the OTLP collector. An item is a batch for `signal="metrics"` (export queue overflow or a non-retryable collector response) and a span for `signal="traces"` (span ring or native open-egress table overflow, plus batches the traces export queue drops, counted per batch). Created lazily: the `metrics` sample exists once the metrics exporter has started and the `traces` sample once the traces exporter has started, on either the Python or the native engine. Without OTEL configuration the family is absent and `/metrics` is unchanged. See [OpenTelemetry (OTLP) Metrics Export](#opentelemetry-otlp-metrics-export) and [Distributed Tracing (OTLP Traces)](#distributed-tracing-otlp-traces). |

### Enabling the HTTP Scraping Endpoint

Pass `metrics_port` when initializing `PostOffice`:

```python
from postoffice.app import PostOffice

po = PostOffice(metrics_port=9100)
po.add_broker("mqtt_local", "mqtt", host="localhost", port=1883)
po.add_route("mqtt_local", "sensors/#", "kafka_main", "raw.sensors")
po.start()
```

With the Python engine, when `po.start()` is called, a lightweight WSGI HTTP server starts in a background daemon thread exposing `/metrics` on port 9100. Calling `po.stop()` or `po.reset()` terminates the server cleanly.

### Native Engine Metrics Server

With the native engine, the Rust `NativeEngine` serves `/metrics`, `/healthz` and `/readyz` itself:

```python
po = PostOffice(metrics_port=9100, use_native_engine=True)   # starts nothing yet
po.start()                      # brings up the native server
print(po.native_metrics_port)   # the bound port (use metrics_port=0 for an ephemeral port)
po.set_metrics_port(9200)       # move it; addr=None keeps the current bind address
po.stop()                       # tears the server down (po.reset() does too)
```

- **Lifecycle:** construction has no side effects (decision D-03, which takes precedence over the ROADMAP wording that says construction starts it). The server starts in `po.start()`, `po.set_metrics_port(port, addr=None)` moves a running server, and `po.stop()` / `po.reset()` tear it down.
- **Failures:** a bind failure raises `RuntimeError` from `start()`, naming the address and port. If a `set_metrics_port` move fails, the previous server is restored.
- **Bind address:** the default stays `127.0.0.1`. The endpoint is unauthenticated, so widen `addr` only explicitly and front it with network controls (firewall, mesh policy or an authenticating proxy).
- **Single scrape target:** the native server replaces the Python server, so each worker exposes exactly one scrape target.
- **Scope:** the native scrape shows only traffic routed through `route_native` / the native engine. Messages that flow through the Python `Router` via broker plugins are not in that scrape.

### Metric Parity Between Engines

Both engines expose the same nine metric families with the same label names, including `postoffice_sender_events_total` (`source_broker`, `category`), the routing-duration histogram and the inflight gauge. Python's `*_created` gauge families are an artifact of `prometheus_client`; the native engine intentionally does not emit them and the parity check ignores them.

To check parity programmatically:

```python
from postoffice.metrics_parity import diff_metric_shapes

diffs = diff_metric_shapes(python_text, native_text)   # [] when shapes match
```

`diff_metric_shapes` compares family names, types, sample names and (where both sides have samples) label-name sets. During shadow runs, `ShadowHarness.metrics_diffs()` runs the same check against both engines, and `ShadowHarness.run_soak` reports any divergence as `metrics:<family>:<kind>` entries in `ShadowReport`, which then is not clean.

Python loads the prebuilt `libpostoffice.so`, so after editing Rust, rebuild it before running tests or the parity check:

```bash
cargo build --release --manifest-path native/libpostoffice/Cargo.toml
```

### Scraping via Prometheus / OpenTelemetry

Add the scrape target to your `prometheus.yml`:

```yaml
scrape_configs:
  - job_name: 'postoffice'
    static_configs:
      - targets: ['localhost:9100']
    scrape_interval: 5s
```

Sample output from `curl http://localhost:9100/metrics`:
```text
# HELP postoffice_messages_routed_total Total number of messages successfully or unsuccessfully routed
# TYPE postoffice_messages_routed_total counter
postoffice_messages_routed_total{source_broker="mqtt_local",status="success",target_broker="kafka_main"} 14205.0

# HELP postoffice_routing_duration_seconds Latency of message routing operations in seconds
# TYPE postoffice_routing_duration_seconds histogram
postoffice_routing_duration_seconds_bucket{le="0.005",source_broker="mqtt_local"} 14190.0
postoffice_routing_duration_seconds_bucket{le="0.01",source_broker="mqtt_local"} 14205.0
# ... remaining default buckets up to 10.0 ...
postoffice_routing_duration_seconds_bucket{le="+Inf",source_broker="mqtt_local"} 14205.0
postoffice_routing_duration_seconds_sum{source_broker="mqtt_local"} 8.52
postoffice_routing_duration_seconds_count{source_broker="mqtt_local"} 14205.0
```

---

## OpenTelemetry (OTLP) Metrics Export

Both engines can push the same metrics that `/metrics` serves to any OTLP/HTTP collector: the Python exporter in `src/postoffice/otel/` and the native exporter inside `libpostoffice` (`native/libpostoffice/src/otlp/`). Export is opt-in, off by default and configured only through the standard `OTEL_*` environment variables, which are the same for both exporters (there is no Python API or Control Plane setting for it). Both use OTLP/HTTP with JSON encoding and the standard library only, so neither adds a dependency (no pip package, no OpenTelemetry SDK, no new Rust crate). The sections below describe the Python exporter; [Native Engine Export](#native-engine-export) lists what differs. Distributed tracing is a second signal on the same configuration: see [Distributed Tracing (OTLP Traces)](#distributed-tracing-otlp-traces), and note that a base `OTEL_EXPORTER_OTLP_ENDPOINT` now enables traces as well as metrics.

### Enabling Export

Set an endpoint before `po.start()`; nothing is started or connected without one:

```bash
export OTEL_EXPORTER_OTLP_ENDPOINT="https://collector.example.com:4318"
export OTEL_SERVICE_NAME="postoffice-worker"
export OTEL_RESOURCE_ATTRIBUTES="deployment.environment=prod,service.instance.id=worker-1"
export OTEL_EXPORTER_OTLP_HEADERS="authorization=Bearer%20<token>"
export OTEL_METRIC_EXPORT_INTERVAL=15000
PYTHONPATH=src python src/postoffice/worker.py
```

Embedded applications need no code change: `PostOffice.start()` reads the environment and starts the exporter, `stop()` and `reset()` stop it. The `PostOffice` constructor starts nothing.

> **Upgrade note.** `OTEL_EXPORTER_OTLP_ENDPOINT` is the base URL for every OTLP signal. Since distributed tracing was added, a deployment that sets only the base endpoint for metrics also exports traces to `<endpoint>/v1/traces`. Set `OTEL_TRACES_EXPORTER=none` to keep traces off, or point only `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` at the collector.

### Environment Variables

| Variable | Default | Meaning |
|---|---|---|
| `OTEL_EXPORTER_OTLP_ENDPOINT` | unset (export off) | Base collector URL (`http://` or `https://`). `/v1/metrics` is appended to it for metrics and `/v1/traces` for traces, so a base endpoint also enables [tracing](#distributed-tracing-otlp-traces) unless `OTEL_TRACES_EXPORTER=none`. |
| `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` | unset | Full metrics URL, used as-is (no path appended). Takes precedence over the generic endpoint. |
| `OTEL_SDK_DISABLED` | unset | `true` disables export even when an endpoint is set. |
| `OTEL_SERVICE_NAME` | `postoffice` | Value of the `service.name` resource attribute. Takes precedence over `service.name` in `OTEL_RESOURCE_ATTRIBUTES`. |
| `OTEL_RESOURCE_ATTRIBUTES` | unset | Comma-separated `key=value` resource attributes (percent-decoded). `telemetry.sdk.language` defaults to `python`. |
| `OTEL_EXPORTER_OTLP_HEADERS` | unset | Comma-separated `key=value` request headers (values percent-decoded), for example an `authorization` header. |
| `OTEL_EXPORTER_OTLP_METRICS_HEADERS` | unset | Same format; overrides `OTEL_EXPORTER_OTLP_HEADERS` per header name (case-insensitive). |
| `OTEL_METRIC_EXPORT_INTERVAL` | `60000` | Export interval in milliseconds. Must be a positive integer, otherwise export is disabled with a warning. |
| `OTEL_EXPORTER_OTLP_TIMEOUT` | `5000` | Per-request timeout in milliseconds, applied to connect, send and read. An invalid value logs a warning and the default is used. |
| `OTEL_EXPORTER_OTLP_METRICS_TIMEOUT` | unset | Same, overriding `OTEL_EXPORTER_OTLP_TIMEOUT`. |
| `OTEL_EXPORTER_OTLP_PROTOCOL` | unset | `http/json` or `http/protobuf` are accepted, but the body is always JSON. `grpc` is rejected: a warning is logged and export is disabled. Any other value logs a warning and JSON is sent. |
| `OTEL_EXPORTER_OTLP_METRICS_PROTOCOL` | unset | Same, overriding `OTEL_EXPORTER_OTLP_PROTOCOL`. |

Invalid configuration (bad URL scheme or port, credentials in the URL, a non-numeric interval, `grpc`) logs one warning and leaves export off; it never raises and never stops routing. Header and resource-attribute entries that are malformed, contain control characters or use a reserved header name (`Content-Type`, `Content-Length`, `Host`, `Connection`, `Transfer-Encoding`) are skipped with a warning that names only the position, never the value. At most 64 entries of at most 4096 characters are read per list.

### What Is Exported

The exporter reads the existing Prometheus registry once per interval, so nothing changes on the routing hot path. Metric names and label keys match `/metrics`:

| Prometheus type | OTLP data |
|---|---|
| Counter | Monotonic cumulative Sum (names keep the `_total` suffix) |
| Gauge | Gauge |
| Histogram | Cumulative Histogram; the finite `le` values become explicit bounds and `+Inf` is implied |

`_created` series are not exported as metrics; they supply the start time of the matching counter. `postoffice_otel_dropped_total` appears in the export as soon as the exporter starts.

### Safety Guarantees

A slow, failing or absent collector cannot slow, block or lose routing or upstream acknowledgements:

- One daemon thread (`postoffice-otel-metrics`) does all network I/O. Routing and ack callbacks never touch the export queue or a socket.
- The export queue holds at most 2048 batches and about 16 MiB. When it is full the oldest batch is dropped first, and each drop increments `postoffice_otel_dropped_total{signal="metrics"}`.
- Every request has a 5 second timeout by default (see `OTEL_EXPORTER_OTLP_TIMEOUT`). Redirects are not followed, and https connections verify certificates and host names.
- Connection errors, timeouts and HTTP 429, 502, 503 and 504 are retried with exponential backoff (1 second initial, jittered, capped at 60 seconds); an integer `Retry-After` is honored up to that cap. Any other error status drops the batch so one bad batch cannot block the queue.
- Recovery is automatic: when the collector returns, the same worker thread resumes within roughly one backoff cap and replays retained snapshots oldest first. Counters and histograms are cumulative, so replay is safe and the collector sees a non-decreasing value.
- `PostOffice.stop()` returns promptly and leaves no exporter thread, even when the collector is down.

These guarantees are enforced by the facade-level `OutageSafetyTests` in `tests/test_otel_lifecycle.py` (stuck sender, throughput of at least half the no-exporter baseline with the collector down, returning 500 or 503, or slow, bounded queue, recovery without restart, prompt stop).

### Native Engine Export

With `use_native_engine=True` the native engine exports OTLP metrics itself and the Python metrics exporter does not start, so no metric is exported twice. (Traces are different: the Python tracer still runs for live adapter traffic next to the native tracer; see [Native engine tracing](#native-engine-tracing).)

**Enabling.** Set `OTEL_EXPORTER_OTLP_ENDPOINT` (and any other `OTEL_*` variable from the table above) before `po.start()`, or before `NativeEngine.start_metrics_server` when you drive the engine directly. Nothing is started or connected without an endpoint.

**When it runs.** The exporter starts together with the native metrics server. When no `metrics_port` is configured, `PostOffice.start()` starts it through the argument-less C functions `po_engine_start_otlp_export` and `po_engine_stop_otlp_export` (additive; `PO_ABI_VERSION` is unchanged). It stops with the metrics server, `stop()` or `reset()`. `set_metrics_port` restarts it and discards any buffered batches.

**Differences from the Python exporter.** Everything else (variable names, defaults, caps, redaction rules, metric names, kinds and label sets) is the same.

| Aspect | Python exporter | Native exporter |
|---|---|---|
| Transport | `http://` and `https://` | Plain HTTP/1.1 only. An `https://` endpoint logs a warning and disables native export; use a local collector or sidecar to terminate TLS. |
| `telemetry.sdk.language` | `python` | `rust` |
| Collector `partialSuccess` body | Parsed; a rejection is logged | Not parsed or logged |
| Worker thread | `postoffice-otel-metrics` | `po-otlp-metrics` |
| Diagnostics | `logging` | stderr, lines prefixed `postoffice:` |

**Safety guarantees.** The native exporter keeps at most 2048 batches and about 16 MiB, dropping the oldest first and counting every drop in `postoffice_otel_dropped_total{signal="metrics"}`. Requests time out after 5 seconds by default, failures back off from 1 s to 60 s with jitter and honor `Retry-After`, only 429, 502, 503, 504 and I/O errors are retried, and stopping is prompt and bounded. Routing never touches the buffer or the network, so a down, slow or erroring collector cannot slow or lose routing and acks (`tests/test_native_otlp_outage.py`).

**Edge budget.** The exporter is compiled into both the `edge` and the default profile with no cargo feature and no new dependency. `scripts/verify_edge_profile.py` gates the stripped `postoffice-worker` under 1 MiB and at most 128 KiB growth per stripped artifact over the recorded `docs/benchmarks/edge_size_baseline.json`, and measures RSS and throughput with the exporter running.

**Rebuild reminder.** Python loads the prebuilt `libpostoffice.so`, so run `cargo build --release --manifest-path native/libpostoffice/Cargo.toml` after editing Rust.

### Operational Notes

- Export starts in `PostOffice.start()` and stops in `stop()` and `reset()`. Starting twice does not create a second exporter.
- The worker exports immediately when it starts and then once per interval.
- There is no final flush at shutdown: up to one interval of data may not be exported.
- With `use_native_engine=True` the Python metrics exporter does not start; the native metrics exporter takes over (see [Native Engine Export](#native-engine-export)). The Python tracer is not part of that switch and keeps running for live adapter traffic (see [Native engine tracing](#native-engine-tracing)).
- JSON is the only encoding; a collector that accepts only protobuf is not supported.
- Metrics and traces are exported; logs are not. Runtime configuration through the Control Plane is not part of this feature.

### Troubleshooting and Security

- To confirm export, check that the collector receives `POST /v1/metrics` and that `postoffice_otel_dropped_total` stays flat. A rising value means the collector is unreachable, too slow, or rejecting batches.
- Warnings you may see: `OTLP export disabled: ...` (configuration rejected, see the table above), `OTLP metrics send failed (...)` (collector unreachable or returning a retryable status), `OTLP metrics batch dropped (HTTP <status>)` (non-retryable response), and `OTLP collector ... partially rejected data` (the collector accepted the request but rejected some data points).
- Native engine warnings go to stderr with the prefix `postoffice:`: `native metrics export disabled: ...` (an `https://` endpoint, credentials in the URL, an invalid interval or `grpc`), `OTLP metrics export to <endpoint> failed (...); retrying with backoff`, and `OTLP metrics batch dropped by <endpoint> (HTTP <status>)`.
- Prefer `https://` for any non-loopback collector on the Python engine. The native exporter refuses `https://`; send to a local collector or sidecar over plain HTTP and let it forward over TLS.
- Pass credentials only through `OTEL_EXPORTER_OTLP_HEADERS` or `OTEL_EXPORTER_OTLP_METRICS_HEADERS`. Credentials embedded in the URL are rejected, and header values are never logged. The native exporter follows the same rule: credentials only through the headers variables.
- Label values such as broker and topic names are exported, so the collector must be a trusted destination.

## Distributed Tracing (OTLP Traces)

PostOffice can export one trace per routed message to an OTLP/HTTP collector and carry the W3C Trace Context (`traceparent`, `tracestate`) across hops, so a message relayed through MQTT, Kafka, AMQP, HTTP and WebSocket shows up as one connected trace. Tracing is a second signal on the same `OTEL_*` configuration as [metrics export](#opentelemetry-otlp-metrics-export), implemented by both engines: the Python tracer in `src/postoffice/otel/tracing.py` and `trace_export.py`, and the native tracer in `native/libpostoffice/src/otlp/trace.rs`. Both use OTLP/HTTP with JSON encoding and the standard library only (no pip package, no OpenTelemetry SDK, no new Rust crate), and both produce the same spans for the same traffic.

### Enabling Tracing

Tracing is off unless an OTLP endpoint is configured; with no endpoint there is no object graph, no thread and no socket. Either endpoint variable enables it:

- `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` is the full traces URL and is used exactly as given.
- `OTEL_EXPORTER_OTLP_ENDPOINT` is the base URL; a trailing `/` is trimmed and `/v1/traces` is appended.

```bash
export OTEL_EXPORTER_OTLP_ENDPOINT="http://collector.example.com:4318"
export OTEL_SERVICE_NAME="postoffice-worker"
export OTEL_TRACES_SAMPLER="parentbased_traceidratio"
export OTEL_TRACES_SAMPLER_ARG="0.1"
PYTHONPATH=src python src/postoffice/worker.py
```

> **Upgrade consequence.** Deployments that set only the base `OTEL_EXPORTER_OTLP_ENDPOINT` for metrics now also export traces to `<endpoint>/v1/traces`. Set `OTEL_TRACES_EXPORTER=none` to opt out, or configure only `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` for metrics. Spans carry broker and topic names (see [Tracing Troubleshooting and Privacy](#tracing-troubleshooting-and-privacy)), so check that the collector is a trusted destination before upgrading.

`PostOffice.start()` reads the environment and starts the tracer; `stop()` and `reset()` stop it. The `PostOffice` constructor starts nothing. Invalid configuration logs one warning (fixed text plus the variable name, never a value) and leaves tracing off; it never raises and never stops routing.

### Tracing Environment Variables

The traces variables mirror the metrics ones. Blank values count as unset. Metrics-only variables (`OTEL_METRIC_EXPORT_INTERVAL`, `OTEL_EXPORTER_OTLP_METRICS_*`) never affect traces, and an invalid metrics value never disables traces.

| Variable | Behavior |
|---|---|
| `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` | Full traces URL, used as given; wins over the base endpoint. |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | Base URL; `/v1/traces` is appended, so it also enables traces. |
| neither endpoint | Tracing is off. |
| `OTEL_TRACES_EXPORTER` | `none` (any case, surrounding whitespace ignored) disables tracing even when an endpoint is set. Any other non-blank value is ignored. |
| `OTEL_SDK_DISABLED` | `true` (any case) disables tracing silently, together with metrics. |
| `OTEL_EXPORTER_OTLP_TRACES_HEADERS` | Request headers, overriding `OTEL_EXPORTER_OTLP_HEADERS` per header name (case-insensitive). Same parser and limits as metrics; header values are never logged. |
| `OTEL_EXPORTER_OTLP_TRACES_TIMEOUT`, then `OTEL_EXPORTER_OTLP_TIMEOUT` | Per-request timeout in milliseconds, a positive integer. Invalid values warn and keep 5000. |
| `OTEL_EXPORTER_OTLP_TRACES_PROTOCOL`, then `OTEL_EXPORTER_OTLP_PROTOCOL` | `grpc` disables tracing with a warning; unknown values warn and JSON is sent. |
| `OTEL_RESOURCE_ATTRIBUTES`, `OTEL_SERVICE_NAME` | Same resource as metrics. `service.name` from `OTEL_SERVICE_NAME` wins; `telemetry.sdk.language` is `python` or `rust`. |
| `OTEL_TRACES_SAMPLER` | Unset, `parentbased_traceidratio` or `traceidratio`: use the ratio from `OTEL_TRACES_SAMPLER_ARG`. `parentbased_always_on` or `always_on`: ratio 1.0. `parentbased_always_off` or `always_off`: ratio 0.0. **Any other value warns once and disables tracing** (fail closed). Every variant is parent-based; see [Sampling and tracestate](#sampling-and-tracestate). |
| `OTEL_TRACES_SAMPLER_ARG` | Ratio, a finite number in `[0, 1]`. Invalid values warn once and use 1.0. Ignored for the `always_*` names. |
| `OTEL_BSP_SCHEDULE_DELAY` | How often finished spans are flushed, in milliseconds (default 5000). Invalid values warn and keep the default. |

The native exporter refuses `https://` endpoints exactly like the metrics exporter (see [Native Engine Export](#native-engine-export)); the Python tracer accepts both schemes.

### Span Model

Each routed message produces up to three spans, with the same shape in both engines:

| Span | Kind | Parent | Lifetime |
|---|---|---|---|
| `ingress` | CONSUMER | The remote parent id when the incoming `traceparent` is valid, otherwise none (a new root trace). | Starts when routing begins and ends when the route call returns. |
| `route` | INTERNAL | `ingress` | Created only after the ingress firewall allowed the message; ends together with `ingress`. |
| `egress` | PRODUCER | `route` | One per matched target route that passed its filters. Ends when the adapter confirms the publish (OK) or reports an error (ERROR), never when the message is merely queued. |

`ingress` and `route` never wait for acknowledgements; `egress` may outlive them. The egress span id is the parent id written into the outgoing `traceparent`, so the next hop's `ingress` span is parented to it.

Spans carry only these attributes, and nothing else is ever set:

| Span | Attributes |
|---|---|
| `ingress` | `postoffice.source_broker`, `messaging.system` (source protocol), `messaging.destination.name` (source topic), `messaging.message.body.size` |
| `route` | `postoffice.source_broker`, `messaging.destination.name`, `messaging.message.body.size` |
| `egress` | `postoffice.route_id`, `postoffice.source_broker`, `postoffice.target_broker`, `messaging.system` (target protocol), `messaging.destination.name` (target topic), `messaging.message.body.size` (size after any transform) |
| any span with a reason | plus `postoffice.reason` |

`postoffice.route_id` is `<source_broker>:<source_topic>-><target_broker>:<target_topic>` with the concrete message topic, so for wildcard routes it differs from the route id in the Control Plane. `messaging.system` is `kafka`, `rabbitmq` (AMQP), `mqtt` (`mqtt` and `nanomq`), `http` (`http` and `webhook`), `websocket`, or `unknown` for an unregistered or unrecognized broker. String values are truncated to 256 characters.

Outcomes appear as the span status (OK or ERROR) and `postoffice.reason`, which uses the `error_type` vocabulary of `postoffice_routing_errors_total` plus `filtered`:

| Situation | Span | Status | `postoffice.reason` |
|---|---|---|---|
| Normal path, confirmed | every span | OK | absent |
| Ingress firewall verdict other than allow | `ingress` only (no `route`, no `egress`) | ERROR | the verdict action (not the rule name) |
| No route matches, handled by the DLQ | `route` | ERROR | `unroutable` |
| No route matches, dropped | `route` | ERROR | `unroutable_dropped` |
| No route matches, nacked | `route` | ERROR | `unroutable_nacked` |
| Every match filtered out (or assigned to the other engine) | `route` | OK | `filtered` |
| Per-target schema transform failure | `egress` (started and ended at once) | ERROR | `schema_validation_error` |
| Target broker not registered | `egress` (started and ended at once) | ERROR | `unregistered_target` |
| Publish exception or adapter error | `egress` | ERROR | `publish_failure` |
| Circuit breaker open and the publish was not buffered (Python) | `egress` | ERROR | `circuit_open` |
| Circuit breaker open and buffered (Python) | `egress` stays open until the flushed publish confirms or fails | | |
| DLQ write refused (native) | `route` | ERROR | `dlq_recursion` |

Not recorded in spans: payload content and any header value other than the trace ids (the contents of `traceparent` and `tracestate` are exported only as `traceId`, `parentSpanId` and `traceState`). Topic names are free-form and are exported. Messages shed by the in-flight limiter never enter routing and produce no spans, and DLQ publishes produce no extra egress span (the DLQ outcome is visible in the status and reason above).

### Context Propagation Carriers

Every adapter extracts an incoming context and injects the child context on egress, but only while tracing is active; with tracing off, adapters behave exactly as before. Logical keys are always lowercase `traceparent` and `tracestate`.

| Transport | Carrier | Notes |
|---|---|---|
| MQTT 5 (`mqtt`, `nanomq`) | User properties `traceparent` and `tracestate` | Opt-in with `mqtt_version=5` in the broker options (`po.add_broker("m", "mqtt", host="...", mqtt_version=5)`). The default stays MQTT 3.1.1, which cannot carry or inject a `traceparent`: such messages start a new trace and outgoing messages carry no context. Only the integers 4 and 5 are accepted. |
| AMQP | Message headers `traceparent` and `tracestate` | Values are strings. |
| Kafka | Record headers `traceparent` and `tracestate` | Values are UTF-8 bytes. |
| HTTP and webhook | Request headers `traceparent` and `tracestate` | Inbound matching is case-insensitive. `urllib` capitalizes header names on the wire (`Traceparent`); HTTP header names are case-insensitive, so receivers are unaffected. Only printable ASCII values are sent. |
| WebSocket | Optional top-level string fields `traceparent` and `tracestate` in the JSON envelope (`{"topic", "payload_b64" or "payload", "traceparent", "tracestate"}`) | The `topic:payload` text form and raw frames carry no context and start a new trace. |

**Fallbacks.** An absent, malformed or unusable carrier, or a transport that has none, starts a new trace. The message is routed and acknowledged normally: no DLQ, no nack and no metric is involved. Header values are length-checked (at most 512 characters, `tracestate` at most 32 members), decoded as strict UTF-8 and never logged.

### Sampling and tracestate

- **Parent-based ratio sampling.** A valid incoming `traceparent` decides: its sampled flag wins. For a new root the ratio from `OTEL_TRACES_SAMPLER_ARG` applies, deterministically from the trace id. Every `OTEL_TRACES_SAMPLER` variant stays parent-based, so `always_off` creates no new roots but still records messages whose upstream parent was sampled. An incoming sampled flag is honored even with `always_off` or a ratio of 0; to cap span volume from untrusted senders, rely on the ingress firewall and in-flight limits rather than on the sampler.
- **Unsampled messages** record nothing and export nothing, but still propagate a `traceparent` with flags `00`, so a downstream hop keeps the decision.
- **`traceparent`** follows W3C Trace Context: version `00` is exactly 55 lowercase characters, version `ff`, all-zero ids, uppercase hex and surrounding whitespace are invalid, and a newer version is parsed on its first four fields. An invalid value, and any `tracestate` that came with it, is discarded.
- **`tracestate`** is passed through verbatim when valid (at most 32 members and 512 characters, W3C key and value rules, no duplicate keys) and dropped entirely when invalid; it is never truncated. It is exported as `traceState` on each span. PostOffice never adds a vendor entry.

### Native engine tracing

The native engine implements the same spans, sampler and `OTEL_*` rules.

- **What it covers.** Native spans cover `route_native` and FFI hosts that call `po_engine_route`. A caller passes the incoming carrier as `source_kwargs["trace_headers"]` (an object with `traceparent` and optional `tracestate` strings); the key is removed before filters, schema transforms or publish kwargs see it.
- **Completing egress spans.** With a tracer active, each entry of the outcome's `published` list carries a sibling key `trace`: `{"traceparent": ..., "tracestate": ... (only when valid), "span": <handle>}`. Send `traceparent` (and `tracestate`) to the target broker, then report the publish result: `po_engine_trace_end(engine, span_handle, status)` in C (1 = OK, 2 = ERROR, anything else is treated as ERROR), `NativeEngine.end_egress(span_handle, ok=True)` in Python, or `PostOffice.end_native_egress(span_handle, ok=True)` on the facade. A handle of `0` (unsampled) or an unknown, repeated or evicted handle is a harmless no-op. The function is additive; `PO_ABI_VERSION` is unchanged. With tracing off, the outcome JSON has no `trace` key and is byte-identical to before; callers that compare outcomes exactly must ignore the key when tracing is on.
- **Python tracer under `use_native_engine=True`.** The Python `Router` still routes live adapter traffic, so the Python tracer keeps running next to the native one. Native spans only cover traffic that goes through the native engine.
- **Differences from the Python tracer.** The same as for metrics: plain HTTP only (an `https://` endpoint disables native tracing with a warning) and no collector `partialSuccess` parsing. Worker threads are `postoffice-otel-traces` (Python) and `po-otlp-traces` (native); diagnostics go to `logging` and to stderr with the prefix `postoffice:`.
- **Facade lifecycle.** `PostOffice.start()` starts the native traces exporter together with the native metrics exporter (also without a `metrics_port`); `stop()` and `reset()` stop it.

### Tracing Safety Guarantees and Limits

A slow, failing or absent collector cannot slow, block or lose routing and acknowledgements (`tests/test_otel_trace_outage.py`, `tests/test_native_trace.py`).

- **Off by default and inert.** Without a traces endpoint the routing hot path pays one `None` check and one kwarg pop.
- **Bounded memory.** Finished spans wait in a ring of 2048 spans and the native engine keeps at most 4096 open egress spans. The ring drops the oldest span when full; the open table ends the oldest as unfinished (see below) instead of discarding it. The export queue keeps the metrics limits (2048 batches, about 16 MiB). Every drop is counted in `postoffice_otel_dropped_total{signal="traces"}`.
- **Fault isolation.** Tracer failures degrade to a no-op and never reach routing. The same timeouts, backoff (1 s to 60 s with jitter), `Retry-After` handling and prompt `stop()` as the metrics exporter apply, and recovery needs no restart.
- **No final flush.** Spans are exported every `OTEL_BSP_SCHEDULE_DELAY` (5 s by default); up to one interval of spans can be lost at shutdown.
- **Unconfirmed egress spans.** An egress span ends when the adapter confirms or fails the publish. In the native engine, an open egress span that the host has not ended within 5 minutes, or that is pushed out when the 4096-span table is full, is ended with status unset and `postoffice.reason` `unfinished` and exported with the next batch (it is not counted as a drop); a late `po_engine_trace_end` for it is a no-op. Handles are unique for the life of the process, so a stale handle held across a metrics-server or exporter restart is also a no-op. In the Python tracer, an egress span whose publish is never confirmed (for example, a buffered publish that is never flushed) stays open and is eventually discarded.
- **A forged sampled flag can force recording.** A peer that sends `traceparent` with flags `01` makes this process record that message. The only bounds are the span ring and the export queue, so account for span volume when ingress comes from untrusted senders, and use the ingress firewall and in-flight limits as for any other load.
- **Edge size budget.** Tracing is compiled into both the `edge` and the default profile with no cargo feature and no new dependency. `scripts/verify_edge_profile.py` gates it against the unchanged `docs/benchmarks/edge_size_baseline.json`: the stripped `libpostoffice.so` may grow at most 131,072 bytes over that baseline and the worker must stay under 1 MiB. The baseline was recorded with rustc 1.89.0, so the older and newer compilers around it were measured too. With tracing included, `libpostoffice.so` grows by +110,600 B with rustc 1.88.0, +118,416 B with rustc 1.90.0 and about +59 KB with rustc 1.100.1 (the last not re-measured after the review fixes); all three pass the unchanged limit and the stricter 118,784 B reserve the phase kept for itself. Getting there took size trims that change no output (flat metric snapshots, one counter key type, fewer `format!` sites in the renderers and a small merge sort in place of the standard sort); `scripts/edge_size_probe.py` measures and attributes the size per toolchain, and the Phase 12 notes in `.planning/phases/12-distributed-tracing-context-propagation/12-SIZE.md` hold the full measurements and the trim log. Idle RSS (about 14 MB), loaded RSS (about 37 MB) and throughput stay far inside their budgets on every toolchain.

### Tracing Troubleshooting and Privacy

- To confirm export, check that the collector receives `POST /v1/traces` (or the path of your `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`). A rising `postoffice_otel_dropped_total{signal="traces"}` means spans are being dropped because the collector is unreachable, too slow or rejecting batches, or because span volume exceeds the ring; lower `OTEL_TRACES_SAMPLER_ARG` to reduce it.
- No traces at all: check `OTEL_TRACES_EXPORTER` and `OTEL_SDK_DISABLED`, that an endpoint is set, and that `OTEL_TRACES_SAMPLER` is a supported name (otherwise tracing is disabled with a warning).
- Warnings you may see: `OTLP export disabled: ...` or `OTLP trace export disabled: ...` (configuration rejected, including an unsupported sampler), `OTEL_TRACES_SAMPLER_ARG must be a number in [0, 1]; using 1.0`, `OTEL_BSP_SCHEDULE_DELAY must be a positive integer ...`, `OTLP traces send failed (...)` and `OTLP traces batch dropped (HTTP <status>)`. Native warnings go to stderr with the prefix `postoffice:`.
- **Privacy.** Spans export broker names, route ids, topics and payload sizes. Topic names are free-form (MQTT topics, Kafka topics, AMQP routing keys) and may carry identifiers, so treat the collector as a trusted destination. Payload content and header values other than the trace ids are never recorded. Pass credentials only through `OTEL_EXPORTER_OTLP_HEADERS` or `OTEL_EXPORTER_OTLP_TRACES_HEADERS`.

---

## Dead Letter Queue (DLQ) Routing

When a message cannot be delivered—whether due to missing routes, broker connection failures, or schema validation errors—letting it retry endlessly creates a "poison pill" that blocks upstream queues.

PostOffice captures failed payloads into a Dead Letter Queue and acknowledges upstream messages so production traffic continues flowing uninterrupted.

### Unroutable Messages (no matching route)

What happens to a message that matches no route is a policy (`on_unroutable`), **default `nack`**:

| Policy | Behaviour |
|---|---|
| `nack` (default) | `nack(requeue=False)` to the source. Never requeued, because an unroutable message fails identically on redelivery. Counted as `unroutable_nacked`. |
| `dlq` | Published to the DLQ (subject to the DLQ budget below). If the DLQ is unset, refuses the write, or fails, falls back to `nack`. |
| `drop` | Acknowledged and discarded. Counted as `unroutable_dropped`. |

```python
po = PostOffice(dlq_broker="kafka_bus", dlq_topic="deadletter.global", on_unroutable="dlq")
po.set_unroutable_policy("drop", broker="mqtt_noisy")   # per-source override
```

Not every source can be pushed back. A non-requeue nack on **Kafka** skips the message and on **MQTT** has no effect, so for those sources an unroutable message is effectively shed. It is always counted (`unroutable_nacked` / `unroutable_dropped`), so watch those counters.

### DLQ Budget (flood protection)

Every DLQ write (unroutable, conversion failure, delivery failure) passes through an admission budget, tracked **per source broker** so one noisy source cannot exhaust another's allowance:

| Limit | Default | Refusal reason |
|---|---|---|
| `max_message_bytes` | 262144 | `oversize`. The message is **refused, never truncated or stored** |
| `msgs_per_sec` | 100 | `rate` |
| `bytes_per_sec` | 1048576 | `bytes` |

```python
po.set_dlq_budget(max_message_bytes=65536, msgs_per_sec=20, bytes_per_sec=262144)
```

A refused write counts in `postoffice_dlq_refused_total`, the source is nacked without requeue, and nothing is logged above DEBUG per message. Refusals are not necessarily attacks: a stuck device or a bad rollout looks the same, so use the counter's rate and `source_broker` label to investigate.

### Protecting MQTT sources

PostOffice cannot slow an MQTT publisher: the client library acknowledges QoS 1/2 messages on arrival, so PostOffice can only shed (drop and count). Set limits on the broker itself, as the primary control:

| Broker | Settings to review |
|---|---|
| Mosquitto | `message_size_limit`, `max_inflight_messages`, `max_queued_messages`, `max_connections`, per-user ACLs |
| NanoMQ | `mqtt.max_packet_size`, `mqtt.max_inflight_window`, `mqtt.max_mqueue_len`, ACLs, connection limits |
| RabbitMQ | per-consumer `prefetch_count`, queue `max-length`/`x-max-length-bytes`, `max_message_size` |
| Kafka | `message.max.bytes`, topic quotas (`producer_byte_rate`, `consumer_byte_rate`) |

Check exact setting names against your broker version.

### Global Default vs. Per-Route DLQ

You can define a global default DLQ on `PostOffice`, and selectively override it for sensitive routes:

```python
# Configure global fallback DLQ on Kafka
po = PostOffice(dlq_broker="kafka_bus", dlq_topic="deadletter.global")

# Standard route uses global DLQ
po.add_route("mqtt_edge", "telemetry/#", "kafka_bus", "telemetry.raw")

# High-priority payment route overrides DLQ to dedicated quarantine queue
po.add_route(
    source_broker="mqtt_edge",
    source_topic="payments/orders",
    target_broker="rabbit_mq",
    target_topic="orders.processed",
    dlq_broker="rabbit_mq",
    dlq_topic="orders.failed_deadletter"
)
```

### Structured Forensic JSON Envelope

All dead-letter payloads are wrapped in a forensic JSON envelope (`format_dlq_payload`):

```json
{
  "source_broker": "mqtt_edge",
  "source_topic": "sensors/temperature",
  "timestamp": "2026-10-08T20:15:30.124567+00:00",
  "error": "Schema transformation error: could not convert string to float: 'NOT_A_FLOAT'",
  "payload": "{\"sensor_id\": \"dev-1\", \"temperature\": \"NOT_A_FLOAT\"}",
  "is_base64": false,
  "metadata": {}
}
```

### Binary & Base64 Payload Safety

If the failed message contains binary data that is not valid UTF-8 (e.g. raw Protobuf or compressed Avro bytes), `format_dlq_payload` automatically Base64-encodes the payload and sets `"is_base64": true`. This guarantees safe JSON serialization without payload corruption.

### Anti-Recursion Loop Protection

If an error occurs while processing a message that originated from the Dead Letter Queue topic itself, attempting to DLQ the failure again would create an infinite recursive bounce loop.

PostOffice detects this condition:
```
source_broker == target_broker and source_topic == target_topic
```
When recursion is detected:
1. Logs a `CRITICAL` recursion warning.
2. Increments `postoffice_routing_errors_total{error_type="dlq_recursion"}`.
3. Drops the looping message.
4. Invokes `nack_fn(requeue=False)` to permanently reject the message and prevent broker requeueing.
