# Phase 10: Python OTLP Metrics Export & Safety Gates - Research

**Researched:** 2026-11-17
**Domain:** Hand-rolled OTLP/HTTP JSON metrics export (stdlib only) bridged from `prometheus_client`, with a bounded drop-oldest export pipeline
**Confidence:** HIGH (wire format and OTEL_* semantics cited from the spec; bridge behaviour verified by running `registry.collect()` this session)

<user_constraints>
## User Constraints (from CONTEXT.md)

### Locked Decisions
- **D-01:** Hand-rolled OTLP/HTTP with JSON encoding (`/v1/metrics`, `Content-Type: application/json`), stdlib only (`urllib`/`http.client`). No `opentelemetry-*` packages and no new pip dependency. Same wire format native will use in Phase 11. — Reversibility: costly (wire format is shared by both engines).
- **D-02:** The exporter snapshots the existing `prometheus_client` registry (the `MetricsManager` registry) once per export interval and converts families to OTLP: Counter -> monotonic cumulative Sum, Gauge -> Gauge, Histogram -> cumulative Histogram. Names and label keys are identical to Prometheus output (counters keep their Prometheus names; `*_created` families are dropped). No changes to the routing hot path or to `record_*` methods.
- **D-03:** A reusable `BoundedExportQueue`/exporter class: fixed-size `collections.deque(maxlen=N)` (default 2048 batches, drop-oldest), one daemon worker thread, 5 s connect/send timeout, exponential backoff capped at 60 s, resumes automatically when the collector returns (no restart). Routing and ack paths never touch the queue or network. Drops are counted and exposed as `postoffice_otel_dropped_total` (new metric, label `signal`). The class is signal-agnostic so Phases 11-13 reuse it.
- **D-04:** Env-only. Export is on only when `OTEL_EXPORTER_OTLP_ENDPOINT` or `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` is set and `OTEL_SDK_DISABLED` is not `true`. Honored vars: `OTEL_SERVICE_NAME`, `OTEL_RESOURCE_ATTRIBUTES`, `OTEL_EXPORTER_OTLP_HEADERS` (and `_METRICS_HEADERS`), `OTEL_METRIC_EXPORT_INTERVAL` (ms, default 60000), `OTEL_EXPORTER_OTLP_TIMEOUT`. Starts in `PostOffice.start()`, stops in `stop()`; the constructor stays side-effect free. With no `OTEL_*` config: no thread, no socket, Prometheus unchanged. Invalid config (bad endpoint/interval) logs a warning and disables export; it does not raise. No constructor argument now (runtime config is Phase 14).

### Claude's Discretion
- Module/file layout (e.g. `src/postoffice/otel/` or `otel_export.py`), exact JSON field mapping details, temporality start-time handling, and test seams (loopback fake collector).

### Deferred Ideas (OUT OF SCOPE)
- Protobuf encoding (revisit if a collector requires it); constructor-arg or runtime configuration (Phase 14); native exporter (Phase 11); traces/logs reuse (Phases 12-13).
</user_constraints>

<phase_requirements>
## Phase Requirements

| ID | Description | Research Support |
|----|-------------|------------------|
| OTEL-01 | Python engine exports metrics over OTLP/HTTP, bridged from existing metrics, configured via standard `OTEL_*` env vars | Bridge mapping table, OTLP JSON rules, env-var parsing rules below |
| OTEL-06 | OTel export is opt-in and off by default; a collector outage never blocks or drops routing (bounded buffer, drop-oldest) | Pipeline design, lazy-counter registration, lifecycle wiring, test strategy |
</phase_requirements>

## Summary

All required capability exists in the stdlib. `prometheus_client` 0.26.0 `registry.collect()` yields `Metric` families whose `.samples` carry everything needed (verified by running it: counter samples `<name>_total` + `<name>_created`; histogram samples `_bucket` (cumulative, `le` label string), `_count`, `_sum`, `_created`; gauge sample name equals family name). The bridge is a pure function `registry -> ExportMetricsServiceRequest dict`. The pipeline is a separate signal-agnostic class (queue + single worker thread + `http.client` sender) that routing code never touches.

Three details are easy to get wrong and are called out under Pitfalls: (1) OTLP `bucketCounts` are per-bucket (NOT cumulative like Prometheus) and have `len(explicitBounds)+1` entries; (2) registering `postoffice_otel_dropped_total` unconditionally changes `/metrics` output (an empty labelled Counter still emits `# HELP`/`# TYPE`) and would break the "Prometheus unchanged" criterion and the phase-9 nine-family parity test, so register it lazily only when export is enabled; (3) 64-bit ints in OTLP JSON are decimal strings.

**Primary recommendation:** New package `src/postoffice/otel/` (`config.py`, `pipeline.py`, `metrics_bridge.py`, `__init__.py`), `http.client`-based sender (not `urllib`), single worker thread that both snapshots on schedule and drains the queue with backoff, started/stopped from `PostOffice.start()/stop()` and skipped when `native_engine is not None`.

## Architectural Responsibility Map

| Capability | Primary Tier | Secondary Tier | Rationale |
|------------|-------------|----------------|-----------|
| Env config parsing/validation | Python process (config module) | — | Read once at `start()`; injected `environ` mapping for tests |
| Registry -> OTLP conversion | Exporter worker thread | `MetricsManager.registry` (read-only) | Off the routing hot path; only `collect()` touches shared state |
| Bounded buffering / drop-oldest | Pipeline class (in-process) | — | Must be signal-agnostic for Phases 11-13 |
| Network send / retry / backoff | Exporter worker thread | — | Routing/ack threads never do I/O for telemetry |
| Lifecycle | `PostOffice.start()/stop()` | `reset()` via `stop()` | Mirrors Phase 9 native metrics lifecycle |
| Drop accounting | `MetricsManager` (lazy counter) | — | Surfaces in Prometheus + (bridged) OTLP |

## Standard Stack

### Core
| Library | Version | Purpose | Why Standard |
|---------|---------|---------|--------------|
| Python stdlib `http.client`, `json`, `threading`, `collections.deque`, `urllib.parse`, `time`, `random` | Python 3.12+ (venv is 3.13.7) | Transport, encoding, queue, thread | D-01: no new dependency |
| `prometheus_client` | 0.26.0 (already in `requirements.txt`, installed in `.venv`) | Source registry snapshot via `registry.collect()` | Existing dependency [VERIFIED: `.venv` importlib.metadata -> 0.26.0] |

### Alternatives Considered
| Instead of | Could Use | Tradeoff |
|------------|-----------|----------|
| `http.client` | `urllib.request` | urllib honors `HTTP_PROXY`/`*_proxy` env and follows redirects and supports `file:` schemes; `http.client` does none of that. Use `http.client` (own connect+request, `Connection: close`). |
| Hand-rolled | `opentelemetry-exporter-otlp-proto-http` | Locked out by D-01. |

**Installation:** none. **Package Legitimacy Audit:** no external packages are introduced; audit not applicable.

## Architecture Patterns

### System Architecture Diagram

```
 env (OTEL_*) --> OtelConfig.from_env(environ) --disabled/invalid--> [nothing started]
                         | enabled
 PostOffice.start() --> MetricsExporter.start()  (skipped if native_engine is not None)
                         |
                         v
          worker thread "postoffice-otel-metrics"  (daemon, Event-stop)
   loop: wait(min(next_tick, next_retry))
     tick due?  -> registry.collect() -> bridge -> JSON bytes -> queue.offer()  [drop-oldest + count]
     retry due? -> head = queue.peek() -> sender.post(bytes, timeout=5s)
                     200            -> popleft, backoff reset (partialSuccess -> warn, no retry)
                     429/502/503/504-> keep head, backoff*=2 (cap 60s, honor Retry-After)
                     other 4xx/5xx  -> popleft + count drop (non-retryable, do not retry)
                     conn refused / timeout -> keep head, backoff
 routing / acks  ----X (never touch queue, thread, or socket)
 PostOffice.stop()/reset() -> exporter.stop(): Event.set(), join(timeout=2)
```

### Recommended Project Structure
```
src/postoffice/otel/
├── __init__.py          # MetricsExporter (wires config + bridge + pipeline), start()/stop()
├── config.py            # OtelConfig.from_env(environ) -> OtelConfig | None (never raises)
├── pipeline.py          # BoundedExportQueue, OtlpHttpSender  (signal-agnostic, reused by 11-13)
└── metrics_bridge.py    # registry_to_otlp_json(registry, resource, start_ns_fallback, now_ns) -> bytes
tests/test_otel_config.py, test_otel_bridge.py, test_otel_pipeline.py, test_otel_lifecycle.py
tests/fakes_otlp_collector.py   # loopback fake collector
```

### Pattern 1: Env parsing rules (all pure, take `environ: Mapping[str,str]`)
- Enabled iff (`OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` or `OTEL_EXPORTER_OTLP_ENDPOINT` non-empty) and `OTEL_SDK_DISABLED.strip().lower() != "true"`. Empty value == unset. [CITED: opentelemetry.io/docs/specs/otel/configuration/sdk-environment-variables/ — "Any value that represents a Boolean MUST be set to true only by the case-insensitive string "true""; "The SDK MUST interpret an empty value ... the same way as when the variable is unset"]
- Metrics endpoint is used as-is; generic endpoint is a base URL to which `v1/metrics` is appended (insert `/` if base lacks trailing slash). [CITED: opentelemetry.io/docs/specs/otel/protocol/exporter/ — "the URL MUST be used as-is without any modification"; "`OTEL_EXPORTER_OTLP_ENDPOINT` is used as a base URL and the signals are sent to these paths relative to that"]
- Validate: scheme in {`http`,`https`}, non-empty hostname, valid port. Else warn + disable.
- `OTEL_METRIC_EXPORT_INTERVAL`: integer ms, default 60000; unparsable or <=0 -> warn and use default (spec says numeric parse failure SHOULD warn and ignore; CONTEXT D-04 says bad interval disables export — follow CONTEXT: warn + disable). [CITED: same sdk-environment-variables page, default `60000` ms]
- `OTEL_SERVICE_NAME` wins over `service.name` in `OTEL_RESOURCE_ATTRIBUTES`. [CITED: sdk-environment-variables page]
- `OTEL_RESOURCE_ATTRIBUTES` / `OTEL_EXPORTER_OTLP_[METRICS_]HEADERS`: comma-separated `key=value`, split on first `=`, strip whitespace, percent-decode values (`urllib.parse.unquote`), skip malformed entries with a warning. Format is W3C-Baggage-like [CITED: exporter spec for HEADERS; percent-decoding for resource attrs is [ASSUMED] from SDK convention]. Signal-specific headers override generic ones per key [ASSUMED: spec states only the general "each option MUST be overridable by a signal specific option"].
- Timeout: `OTEL_EXPORTER_OTLP_METRICS_TIMEOUT` > `OTEL_EXPORTER_OTLP_TIMEOUT` in **milliseconds** (spec table default is 10000 ms; fetched page rendered "10s" ambiguously [ASSUMED: ms]); default **5000 ms per D-03**. Unparsable -> default.
- `OTEL_EXPORTER_OTLP_PROTOCOL` (spec values `grpc`, `http/protobuf`, `http/json`; default `http/protobuf` [CITED: exporter spec]): recommend `grpc` -> warn + disable; every other value sends JSON (OTLP/HTTP receivers distinguish by Content-Type). [ASSUMED recommendation — flag to user, see Open Questions]
- Default `service.name`: `"postoffice"` plus `telemetry.sdk.language="python"`. (Spec default is `unknown_service`; deviation is deliberate and cheap to revisit.) [ASSUMED]

### Pattern 2: Registry -> OTLP JSON mapping

| Prometheus (`registry.collect()`) | OTLP JSON | Notes |
|---|---|---|
| Counter family; samples named `<fam>_total` | `{"name":"<fam>_total","sum":{"aggregationTemporality":2,"isMonotonic":true,"dataPoints":[...]}}` | `aggregationTemporality` 2 = CUMULATIVE [CITED: metrics.proto]. Name keeps `_total` (D-02). |
| Counter `<fam>_created` sample | becomes `startTimeUnixNano` for the same label set (`str(int(v*1e9))`) | Drop as a metric (D-02). Fallback to exporter start time if absent (`PROMETHEUS_DISABLE_CREATED_SERIES` can remove it). |
| Gauge family; sample name == family name | `{"name":..., "gauge":{"dataPoints":[...]}}` | Gauge has no temporality; start time ignored [CITED: metrics.proto]. |
| Histogram; `_bucket{le}` cumulative, `_count`, `_sum`, `_created` | `{"histogram":{"aggregationTemporality":2,"dataPoints":[{"startTimeUnixNano","timeUnixNano","count","sum","bucketCounts","explicitBounds","attributes"}]}}` | Group by label set minus `le`. Sort buckets by `float(le)`. `explicitBounds` = finite `le` values (drop `+Inf`). `bucketCounts[i]` = cum[i] - cum[i-1] (**per-bucket**), length = len(bounds)+1. `count` = the `+Inf` cumulative so count == sum(bucketCounts) [CITED: metrics.proto — "count must equal the sum of bucket_counts"; "bucket_counts ... must be by one greater than ... explicit_bounds"]. |

Values verified from this session (`metrics.py` read): families and labels to be exported verbatim:
`postoffice_messages_routed` ['source_broker','target_broker','status'], `postoffice_routing_errors` ['source_broker','error_type'], `postoffice_routing_duration_seconds` ['source_broker'] (Histogram, default buckets), `postoffice_dlq_messages` ['source_broker','dlq_broker','dlq_topic'], `postoffice_ingress` ['source_broker','rule','action'], `postoffice_sender_events` ['source_broker','category'], `postoffice_inflight_messages` Gauge ['source_broker'], `postoffice_control_events` ['result'], `postoffice_dlq_refused` ['source_broker','reason'] [VERIFIED: src/postoffice/metrics.py:113-174]. Do not hardcode this list; iterate the registry so new families flow through.

Encoding rules [CITED: opentelemetry.io/docs/specs/otlp/]: lowerCamelCase keys; enums as integers; 64-bit ints (`timeUnixNano`, `startTimeUnixNano`, `count`, `bucketCounts` elements) as decimal strings; `Content-Type: application/json`; path `/v1/metrics`; success is HTTP 200 and a populated `partialSuccess` must NOT be retried.

Envelope:
```python
# Source: OTLP JSON spec (opentelemetry.io/docs/specs/otlp/) + metrics.proto field names
{"resourceMetrics": [{
  "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "postoffice"}}]},
  "scopeMetrics": [{"scope": {"name": "postoffice"}, "metrics": [ ... ]}]}]}
```
Point attributes: `[{"key": k, "value": {"stringValue": v}}]` from sample labels (minus `le`). Use `asDouble` for all number points. Omit `unit` so names stay identical downstream (setting unit `s` could make some collectors rewrite names). Skip any non-finite value (NaN/Inf) and serialize with `json.dumps(..., separators=(",", ":"), allow_nan=False)`; wrap the whole snapshot in try/except so a bad collect never kills the thread. Skip families with zero samples and omit the envelope entirely if nothing to send.

### Pattern 3: Pipeline class (signal-agnostic)
```python
class BoundedExportQueue:
    def __init__(self, signal: str, maxlen: int = 2048, on_drop=lambda signal, n: None): ...
    def offer(self, payload: bytes) -> None:     # non-blocking, O(1), never raises
        with self._lock:                         # lock held only for len check + append, never across I/O
            if len(self._dq) == self._dq.maxlen: self._dq.popleft(); self._on_drop(self.signal, 1)
            self._dq.append(payload)
    def peek(self): ...                          # worker only
    def popleft(self): ...
```
- Worker uses one `threading.Event` for both stop and timed waits (`stop_event.wait(timeout)`), so `stop()` is prompt and backoff is interruptible. Use a monotonic clock (`time.monotonic`) for scheduling; `time.time_ns()` only for payload timestamps.
- Single loop schedules two deadlines (`next_tick`, `next_retry`) so snapshots continue to be offered while the collector is down (this is what makes drop-oldest observable and keeps the newest data). Each send attempt is bounded by the socket timeout, so a tick is delayed by at most ~5 s.
- Backoff: `min(60, 1 * 2**n)` with full jitter; honor `Retry-After` (seconds) on 429/503 capped at 60 s. Reset on success. [CITED: otlp spec — retry 429/502/503/504 with exponential backoff, honor Retry-After; "All other 4xx or 5xx response status codes MUST NOT be retried"]
- Constructor takes injectable `backoff_initial`, `backoff_max`, `interval`, `timeout`, `rng`, so tests run in milliseconds.
- Sender: `http.client.HTTPConnection/HTTPSConnection(host, port, timeout=timeout)`; one connection per export; `Connection: close`; read at most a small cap of the response (e.g. 64 KiB) and discard; never follow redirects (3xx = non-retryable failure).

### Pattern 4: Lifecycle wiring in `app.py`
- `__init__`: add only `self._otel_exporter = None` (no side effects).
- `start()` [VERIFIED: app.py:316-336]: after the metrics server block, call `self._start_otel()`; wrap in `try/except Exception` -> `logger.warning`; skip (debug log) when `self.native_engine is not None` (Phase 11 owns native; avoids double export). Guard double `start()`.
- `stop()` [VERIFIED: app.py:338-350]: call `self._stop_otel()` next to `self.router.metrics.stop_server()`; idempotent. `reset()` calls `stop()`, so it is covered; `MetricsManager` survives reset, hence the lazy dropped-counter must be get-or-create (re-registering raises `ValueError: Duplicated timeseries`).
- Lazy counter: add `MetricsManager.otel_dropped_counter()` that creates `Counter("postoffice_otel_dropped_total", "...", ["signal"], registry=self.registry)` once (under a lock) and caches it. Do NOT create it in `MetricsManager.__init__`.
- Final flush on `stop()`: optional single best-effort snapshot+send inside the same join window; must never exceed the join timeout (2 s) — acceptable to skip.

### Anti-Patterns to Avoid
- **Unconditional `postoffice_otel_dropped_total` in `__init__`:** changes `/metrics` (HELP/TYPE lines appear even with no children) and likely breaks `tests/test_native_metrics_parity.py` which asserts a fixed nine-family set (`NINE_FAMILIES`) [VERIFIED: tests/test_native_metrics_parity.py:15-25].
- **Sending from routing/ack threads or doing `queue.put` blocking calls.** Use only non-blocking `offer`.
- **`urllib.request.urlopen`:** proxy env + redirect + scheme surprises.
- **Reading env in `__init__` or at import:** violates "constructor side-effect free".
- **Counting the Python registry when `use_native_engine=True`.**

## Don't Hand-Roll

| Problem | Don't Build | Use Instead | Why |
|---------|-------------|-------------|-----|
| Prometheus sample parsing/text re-parse | Parse `get_metrics_text()` | `registry.collect()` objects | Structured, no escaping bugs; text parser exists (`prometheus_client.parser`) only for tests |
| URL parsing/validation | regex | `urllib.parse.urlsplit` (+ `.hostname`, `.port`) | Handles IPv6, ports, userinfo |
| Percent-decoding of attrs/headers | custom | `urllib.parse.unquote` | Edge cases |
| Header injection checks | custom | `http.client.putheader` already rejects invalid names/values (raises `ValueError`) — catch at config time | |
| Bounded queue | custom ring buffer | `collections.deque(maxlen=)` (+ lock for drop counting) | Atomic append/popleft |

**Key insight:** the real work is the OTLP semantics (per-bucket histogram counts, start times, string-encoded int64, retry classification), not the plumbing.

## Common Pitfalls

### Pitfall 1: Cumulative vs per-bucket histogram counts
**What goes wrong:** Sending Prometheus cumulative `le` counts as `bucketCounts`; collector rejects (sum != count) or shows wrong distribution.
**How to avoid:** diff adjacent cumulative values; assert `sum(bucketCounts) == count` in a unit test.

### Pitfall 2: Adding the dropped counter changes Prometheus output
**What goes wrong:** Criterion 1 ("Prometheus /metrics unchanged") and the nine-family parity test fail with no OTEL config.
**How to avoid:** lazy get-or-create only when exporter starts; test `get_metrics_text()` byte-equality before/after `start()`/`stop()` with no OTEL env, and that the family is absent.

### Pitfall 3: Timeouts are per socket operation
**What goes wrong:** `timeout=5` on `http.client` bounds each connect/send/recv, not the total; a slow-drip collector can hold the worker longer. Routing is unaffected (separate thread) but `stop()` may not join within 2 s.
**How to avoid:** keep thread daemon; `join(timeout=2)` and log if still alive; optionally track a total deadline per send. Do not add anything that waits on the worker in routing paths.

### Pitfall 4: Gauge callbacks execute on the exporter thread
**What goes wrong:** `inflight` gauges use `set_function(depth_fn)` [VERIFIED: metrics.py:183-185], so `collect()` calls `limiter.inflight` from the exporter thread; an exception or lock wait there would break the snapshot.
**How to avoid:** wrap `collect()` in try/except per snapshot (log once, skip tick); the same callbacks already run on scrape threads, so this is not a new risk class.

### Pitfall 5: Retry classification
Only 429/502/503/504 and connection-level failures/timeouts retry. A 400 (or 401/403/404) must pop the batch (count it as dropped) or the queue will wedge on a poison batch. Do not retry a 200 with `partialSuccess`.

### Pitfall 6: Memory bound by batches, not bytes
2048 batches is bounded in count, but each snapshot can be large (cardinality guard is per label name, up to 100 values each, so `dlq_*` series can reach large cross-products). Recommend an additional total-byte cap (e.g. 16 MiB default, drop-oldest until under) in `BoundedExportQueue`; this refines D-03 without contradicting it (see Open Questions).

### Pitfall 7: JSON NaN
`json.dumps` default emits invalid `NaN`; use `allow_nan=False` and filter non-finite samples.

### Pitfall 8: Re-registering on restart
`stop()` then `start()` on the same `PostOffice` must build a fresh exporter/thread; the dropped counter must be get-or-create.

## Code Examples

### Histogram conversion core
```python
# Source: derived from metrics.proto semantics (CITED above) and verified registry.collect() output
def _hist_point(buckets: dict[float, float], count_sum: float, start_ns: int, now_ns: int, attrs):
    bounds = sorted(b for b in buckets if b != float("inf"))
    cum = [buckets[b] for b in bounds] + [buckets[float("inf")]]
    per = [int(cum[0])] + [int(cum[i] - cum[i - 1]) for i in range(1, len(cum))]
    return {"attributes": attrs, "startTimeUnixNano": str(start_ns), "timeUnixNano": str(now_ns),
            "count": str(int(cum[-1])), "sum": count_sum,
            "bucketCounts": [str(c) for c in per], "explicitBounds": bounds}
```

### Fake collector test seam
```python
# ThreadingHTTPServer on ("127.0.0.1", 0); mode in {"ok","down","slow","5xx","400","partial"}
# "down" = bind then close the listening socket (connection refused); "slow" = sleep > timeout
# Records (path, headers, parsed JSON body) for assertions; switch mode at runtime to test recovery (SC4).
```

## State of the Art

| Old Approach | Current Approach | Impact |
|--------------|------------------|--------|
| OTLP/JSON enums as strings / hex-vs-base64 ids | Enums as ints; traceId/spanId hex | Matters for Phase 12 reuse; metrics use only ints |
| Default OTLP protocol grpc in SDKs | Spec default `http/protobuf` | We send JSON; receivers key off Content-Type |

## Assumptions Log

| # | Claim | Section | Risk if Wrong |
|---|-------|---------|---------------|
| A1 | `OTEL_EXPORTER_OTLP_TIMEOUT` unit is milliseconds | Pattern 1 | Users set seconds-like values; timeouts wrong by 1000x |
| A2 | Signal-specific headers override generic per key | Pattern 1 | Header merge surprises |
| A3 | Resource attribute values are percent-decoded | Pattern 1 | Encoded values appear literally |
| A4 | `grpc` protocol -> warn+disable; other values send JSON | Pattern 1 | Operator expects protobuf |
| A5 | Default `service.name="postoffice"` instead of spec `unknown_service` | Pattern 1 | Naming expectation mismatch |
| A6 | Omitting `unit` preserves names in downstream collectors | Pattern 2 | Cosmetic; none for names |

## Open Questions

1. **Byte cap on the queue (Pitfall 6).** Recommend adding `max_bytes` alongside `maxlen=2048`. Needs user OK since D-03 specifies only batch count.
2. **Bad interval: disable (CONTEXT D-04) vs fall back to default (spec).** Research follows CONTEXT (disable + warn).
3. **Backlog replay order after recovery.** FIFO sends up to 2048 stale cumulative snapshots; alternative is send-newest-first or collapse on recovery. Recommend FIFO for simplicity (cumulative data is idempotent); revisit if byte cap is not adopted.
4. **`OTEL_EXPORTER_OTLP_PROTOCOL`/default service name handling** (A4, A5).

## Environment Availability

| Dependency | Required By | Available | Version | Fallback |
|------------|------------|-----------|---------|----------|
| Python (venv) | all | yes | 3.13.7 | — |
| prometheus_client | bridge | yes | 0.26.0 | — |
| Real OTLP collector | not needed | n/a | — | Loopback fake collector (hermetic) |

No missing dependencies; no network required for tests.

## Validation Architecture

### Test Framework
| Property | Value |
|----------|-------|
| Framework | stdlib `unittest` + `unittest.mock` |
| Config file | none |
| Quick run command | `PYTHONPATH=src .venv/bin/python -m unittest tests/test_otel_bridge.py tests/test_otel_pipeline.py tests/test_otel_config.py tests/test_otel_lifecycle.py` |
| Full suite command | `PYTHONPATH=src .venv/bin/python -m unittest discover tests/` |

### Phase Requirements -> Test Map
| Req ID | Behavior | Test Type | Automated Command | File Exists? |
|--------|----------|-----------|-------------------|-------------|
| OTEL-06 / SC1 | No OTEL env => no thread named `postoffice-otel*`, `HTTPConnection` never called, `get_metrics_text()` identical, `postoffice_otel_dropped` family absent | unit | `... tests/test_otel_lifecycle.py` | Wave 0 |
| OTEL-01 / SC2 | Fake collector receives `/v1/metrics` JSON with identical names/label keys as `get_metrics_text()` (compare via `prometheus_client.parser`); resource attrs, service.name precedence, headers, interval honored | unit | `... tests/test_otel_bridge.py tests/test_otel_config.py` | Wave 0 |
| OTEL-01 | Histogram: `sum(bucketCounts)==count`, `len(bucketCounts)==len(bounds)+1`, int64 fields are strings; NaN skipped | unit | `... tests/test_otel_bridge.py` | Wave 0 |
| OTEL-06 / SC3 | Collector `down`/`slow`/`5xx`: `router.route` latency unchanged and never blocks (call returns while worker is stuck in send); queue len <= maxlen; oldest dropped; `postoffice_otel_dropped_total{signal="metrics"}` increments; 400 pops batch, no wedge | unit | `... tests/test_otel_pipeline.py` | Wave 0 |
| OTEL-06 / SC4 | Switch fake collector from `down` to `ok` mid-run; export resumes with no restart; backoff resets | unit | `... tests/test_otel_pipeline.py` | Wave 0 |
| D-04 | Invalid endpoint/interval/`OTEL_SDK_DISABLED=true` => warning, no thread, no raise; `use_native_engine=True` => no Python exporter; start/stop/start works; reset() stops | unit | `... tests/test_otel_config.py tests/test_otel_lifecycle.py` | Wave 0 |

Throughput guard: prefer a structural assertion (routing completes while sender is blocked on a hung fake collector) plus a loose ratio check (e.g. down-collector rate >= 0.5x baseline) to avoid flakiness on shared machines.

### Sampling Rate
- Per task commit: quick run command above
- Per wave merge: full suite
- Phase gate: full suite green before `/gsd-verify-work`

### Wave 0 Gaps
- [ ] `tests/fakes_otlp_collector.py` — loopback fake collector with modes ok/down/slow/5xx/400/partial
- [ ] four test files above; shared helper for injected `environ`, tiny interval/backoff

## Security Domain

### Applicable ASVS Categories (level 1)

| ASVS Category | Applies | Standard Control |
|---------------|---------|-----------------|
| V2/V3 Auth/Session | no | — (outbound only; auth is via operator-supplied headers) |
| V4 Access Control | no | — |
| V5 Input Validation | yes | Validate/parse all env input (`urlsplit`, int parsing, scheme allow-list); never raise at start |
| V6 Cryptography | yes | `https` uses `ssl.create_default_context()` (cert + hostname verification); no custom crypto |
| V7 Logging | yes | Never log header values or URL userinfo; log host:port only |
| V12/V13 Resource limits | yes | Bounded queue (+ byte cap), bounded response read, socket timeouts |

### Known Threat Patterns

| Pattern | STRIDE | Standard Mitigation |
|---------|--------|---------------------|
| Header/CRLF injection via `OTEL_EXPORTER_OTLP_HEADERS` | Tampering | `http.client` rejects invalid header names/values; validate at config time -> disable |
| Credential leakage (auth headers, `user:pass@` in URL) in logs | Information disclosure | Redact; log scheme/host/port only |
| Unbounded memory from collector outage | Denial of service | `deque(maxlen)` + byte cap; drop-oldest |
| Redirect/proxy/`file:` scheme surprises | Tampering/SSRF | `http.client`, scheme allow-list `http`/`https`, no redirect following |
| Oversized collector response | DoS | Read capped bytes only |
| Telemetry stalls routing | DoS | No shared locks held across I/O; routing never touches queue |

## Sources

### Primary (HIGH confidence)
- https://opentelemetry.io/docs/specs/otlp/ — JSON encoding, path, Content-Type, 200/partial success, retryable codes, Retry-After
- https://opentelemetry.io/docs/specs/otel/protocol/exporter/ — endpoint semantics, headers, timeout, protocol values
- https://opentelemetry.io/docs/specs/otel/configuration/sdk-environment-variables/ — OTEL_SDK_DISABLED, OTEL_SERVICE_NAME precedence, OTEL_METRIC_EXPORT_INTERVAL, boolean/invalid parsing
- https://raw.githubusercontent.com/open-telemetry/opentelemetry-proto/main/opentelemetry/proto/metrics/v1/metrics.proto — Sum/Gauge/Histogram fields, bucket length rule, temporality enum
- Local: `src/postoffice/metrics.py`, `src/postoffice/app.py`, `tests/test_native_metrics_parity.py`, live `registry.collect()` run

### Tertiary (LOW)
- SDK conventions for percent-decoding and header precedence (A2, A3) — not confirmed against the spec text this session

## Metadata

**Confidence breakdown:**
- Standard stack: HIGH — stdlib only, locked
- Architecture: HIGH — mirrors Phase 9 lifecycle; bridge verified against live collect()
- Pitfalls: HIGH for wire/Prometheus issues; MEDIUM for env-unit assumptions (A1)

**Research date:** 2026-11-17
**Valid until:** 2026-12-17 (OTLP JSON/metrics v1 is stable)

## Project Constraints (from CLAUDE.md)
- Python 3.12+; run with `PYTHONPATH=src` and `.venv/bin/python`; unit tests hermetic (loopback sockets only, no external services).
- TDD: write failing tests first; run `PYTHONPATH=src .venv/bin/python -m unittest discover tests/` before claiming completion.
- Dependencies limited to existing set (`paho-mqtt`, `pika`, `confluent-kafka`, `redis`, `prometheus-client`); no new packages (also D-01).
- Conventions: `snake_case` modules, `PascalCase` classes, `_private` helpers, daemon threads with `threading.Event` stop and `join(timeout=2)`, `logger.error`/`warning` rather than crashes, type hints on public APIs, `ValueError` for validation errors in public APIs (config parsing here must warn, not raise, per D-04).
- Doc update expected: `docs/user-guide/observability-and-dlq.md` (add OTLP section and `postoffice_otel_dropped_total`). Build output never in `/tmp`; use `/datanapps` if any build output arises.
