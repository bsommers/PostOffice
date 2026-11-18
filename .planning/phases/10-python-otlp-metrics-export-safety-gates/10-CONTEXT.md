# Phase 10: Python OTLP Metrics Export & Safety Gates - Context

**Gathered:** 2026-11-17
**Status:** Ready for planning

<domain>
## Phase Boundary

Opt-in OTLP/HTTP metrics export from the Python engine, bridged from the existing Prometheus metrics, configured by standard `OTEL_*` env vars, with a bounded drop-oldest export pipeline that can never stall routing or acks. Covers OTEL-01 and OTEL-06. The pipeline is built as a reusable class because Phases 11-13 (native, traces, logs) reuse the same gate. Native export (Phase 11), spans (12), logs (13) and runtime ControlPlane config (14) are out of scope.

</domain>

<decisions>
## Implementation Decisions

### OTLP implementation
- **D-01:** Hand-rolled OTLP/HTTP with JSON encoding (`/v1/metrics`, `Content-Type: application/json`), stdlib only (`urllib`/`http.client`). No `opentelemetry-*` packages and no new pip dependency. Same wire format native will use in Phase 11. — **Reversibility:** costly (wire format is shared by both engines).

### Metric bridge
- **D-02:** The exporter snapshots the existing `prometheus_client` registry (the `MetricsManager` registry) once per export interval and converts families to OTLP: Counter -> monotonic cumulative Sum, Gauge -> Gauge, Histogram -> cumulative Histogram. Names and label keys are identical to Prometheus output (counters keep their Prometheus names; `*_created` families are dropped). No changes to the routing hot path or to `record_*` methods.

### Safety pipeline
- **D-03:** A reusable `BoundedExportQueue`/exporter class: fixed-size `collections.deque(maxlen=N)` (default 2048 batches, drop-oldest), one daemon worker thread, 5 s connect/send timeout, exponential backoff capped at 60 s, resumes automatically when the collector returns (no restart). Routing and ack paths never touch the queue or network. Drops are counted and exposed as `postoffice_otel_dropped_total` (new metric, label `signal`). The class is signal-agnostic so Phases 11-13 reuse it.

### Enable surface and config
- **D-04:** Env-only. Export is on only when `OTEL_EXPORTER_OTLP_ENDPOINT` or `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` is set and `OTEL_SDK_DISABLED` is not `true`. Honored vars: `OTEL_SERVICE_NAME`, `OTEL_RESOURCE_ATTRIBUTES`, `OTEL_EXPORTER_OTLP_HEADERS` (and `_METRICS_HEADERS`), `OTEL_METRIC_EXPORT_INTERVAL` (ms, default 60000), `OTEL_EXPORTER_OTLP_TIMEOUT`. Starts in `PostOffice.start()`, stops in `stop()`; the constructor stays side-effect free. With no `OTEL_*` config: no thread, no socket, Prometheus unchanged. Invalid config (bad endpoint/interval) logs a warning and disables export; it does not raise. No constructor argument now (runtime config is Phase 14).

### Claude's Discretion
- Module/file layout (e.g. `src/postoffice/otel/` or `otel_export.py`), exact JSON field mapping details, temporality start-time handling, and test seams (loopback fake collector).

</decisions>

<canonical_refs>
## Canonical References

**Downstream agents MUST read these before planning or implementing.**

- `.planning/REQUIREMENTS.md` — OTEL-01, OTEL-06
- `.planning/ROADMAP.md` — Phase 10 goal and 4 success criteria
- `.planning/phases/09-native-metrics-parity/09-CONTEXT.md` — canonical metric/label set; D-01 bucket bounds become OTLP histogram bounds
- `src/postoffice/metrics.py` — `MetricsManager`, registry, `LabelGuard`
- `src/postoffice/app.py` — `PostOffice.start()/stop()` lifecycle wiring (see Phase 9 native server hooks)
- OTLP/HTTP JSON spec (opentelemetry-proto, metrics v1) — wire format reference for the researcher

</canonical_refs>

<code_context>
## Existing Code Insights

### Reusable Assets
- `MetricsManager` registry and `get_metrics_text()`; `LabelGuard` cardinality cap.
- Phase 9 `start()/stop()` metrics-server lifecycle in `app.py` as the pattern for exporter lifecycle.

### Established Patterns
- Daemon threads with `threading.Event` stop and `join(timeout=2)`.
- Hermetic tests: loopback sockets only, no external services.

### Integration Points
- `PostOffice.start()/stop()` and `reset()`; the native engine path (Phase 11 will add its own exporter, so Python exporter must not double-export when `use_native_engine=True`).

</code_context>

<specifics>
## Specific Ideas

- Fake OTLP collector in tests as a loopback `http.server`, with modes: ok, down (refused), slow (sleeps past timeout), returns 5xx.
- Throughput guard test: routing rate with collector down within noise of baseline.

</specifics>

<deferred>
## Deferred Ideas

- Protobuf encoding (revisit if a collector requires it); constructor-arg or runtime configuration (Phase 14); native exporter (Phase 11); traces/logs reuse (Phases 12-13).

</deferred>
