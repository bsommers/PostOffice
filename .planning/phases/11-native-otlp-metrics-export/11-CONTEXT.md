# Phase 11: Native OTLP Metrics Export - Context

**Gathered:** 2026-11-18
**Status:** Ready for planning

<domain>
## Phase Boundary

Opt-in OTLP/HTTP metrics export from the native engine (`native/libpostoffice`), emitting the same metric names, types, and label sets as the Python exporter (Phase 10), with no new third-party Rust dependencies and the edge profile still inside its size/RSS budget. Covers OTEL-02. Traces (12), logs (13), and runtime ControlPlane config (14) are out of scope.

</domain>

<decisions>
## Implementation Decisions

### Exporter location
- **D-01:** The exporter is a std-only Rust thread inside `libpostoffice`, started alongside the native metrics server and stopped with it. It serves the standalone `postoffice-worker` and any FFI host. When `use_native_engine=True`, the Python exporter must NOT start (no double export). — **Reversibility:** costly — defines which side owns export for native deployments.

### Transport and HTTPS
- **D-02:** Native speaks plain HTTP/1.1 over `std::net::TcpStream`, OTLP/HTTP JSON (`POST /v1/metrics`, `Content-Type: application/json`), same wire format as Phase 10 D-01. An `https://` endpoint logs a clear warning and disables native export (no TLS, no new crates); docs point to a local collector/sidecar for TLS. — **Reversibility:** costly — adding TLS later needs a dependency decision.

### Build profile
- **D-03:** Compiled into both server and edge profiles with no new cargo feature; inactive unless an OTLP endpoint is configured. `scripts/verify_edge_profile.py` must still pass its size and RSS budgets, and `Cargo.toml` must gain no new `[dependencies]`.

### Config
- **D-04:** Native reads the standard `OTEL_*` env vars itself, with the same semantics as Phase 10 D-04 (`OTEL_EXPORTER_OTLP_ENDPOINT` / `_METRICS_ENDPOINT`, `OTEL_SDK_DISABLED`, `OTEL_SERVICE_NAME`, `OTEL_RESOURCE_ATTRIBUTES`, `OTEL_EXPORTER_OTLP_HEADERS`/`_METRICS_HEADERS`, `OTEL_METRIC_EXPORT_INTERVAL` default 60000 ms, `OTEL_EXPORTER_OTLP_TIMEOUT`). Invalid config warns and disables export; never panics. Env-only, no FFI config surface (runtime config is Phase 14).

### Safety gate
- **D-05:** Same gate as Phase 10 D-03: bounded drop-oldest buffer (default 2048 batches), 5 s connect/send timeout, exponential backoff capped at 60 s, automatic resume. Routing and ack paths never touch the buffer or network (snapshot taken on the exporter thread from a short lock hold). Drops are exposed as `postoffice_otel_dropped_total{signal}`, created lazily like Python.

### Parity proof
- **D-06:** A hermetic test points the Python and native exporters at the existing loopback fake collector with identical traffic and diffs metric names, types, and label sets from the received OTLP payloads (reusing Phase 9's parity helper approach). Collector-down test proves routing/acks unaffected and buffer bounded.

### Claude's Discretion
- Rust module layout (e.g. `otlp.rs`), hand-rolled JSON/HTTP encoding details, temporality start-time handling, thread/stop mechanics, and how the Python wrapper skips its exporter under native.

</decisions>

<canonical_refs>
## Canonical References

**Downstream agents MUST read these before planning or implementing.**

### Requirements and roadmap
- `.planning/REQUIREMENTS.md` — OTEL-02
- `.planning/ROADMAP.md` — Phase 11 goal and 3 success criteria

### Prior phase decisions
- `.planning/phases/10-python-otlp-metrics-export-safety-gates/10-CONTEXT.md` — OTLP JSON wire format, bridge mapping, safety pipeline, env var semantics
- `.planning/phases/09-native-metrics-parity/09-CONTEXT.md` — canonical metric names, labels, histogram buckets

### Code
- `src/postoffice/otel/` (`config.py`, `metrics_bridge.py`, `pipeline.py`) — Python reference implementation to match
- `native/libpostoffice/src/engine.rs` — `MetricsRegistry`, `render_prometheus`, `start_metrics_server`/`stop_metrics_server`
- `native/libpostoffice/src/lib.rs` — C ABI metrics server entry points
- `native/libpostoffice/Cargo.toml` — features and dependency constraints
- `scripts/verify_edge_profile.py` — edge size/RSS budget gate
- `docs/user-guide/observability-and-dlq.md` — OTLP docs section to extend

</canonical_refs>

<code_context>
## Existing Code Insights

### Reusable Assets
- Native `MetricsRegistry` already holds all series (sender_events, routing_duration, inflight, etc.).
- Python fake OTLP collector fixtures and parity helper (`src/postoffice/metrics_parity.py`) from Phases 9-10.
- `redis_sync.rs` shows the std `TcpStream` pattern with timeouts.

### Established Patterns
- Hand-rolled std-only networking in Rust; metrics server thread with `Arc<AtomicBool>` stop and `JoinHandle`.

### Integration Points
- `start_metrics_server`/`stop_metrics_server` lifecycle; `PostOffice.start()` skips the Python exporter under `use_native_engine=True`.

</code_context>

<specifics>
## Specific Ideas

- Edge profile report (`docs/benchmarks/edge_profile_report.json`) regenerated to show the budget still holds.

</specifics>

<deferred>
## Deferred Ideas

- Native TLS/HTTPS export (needs a dependency decision); protobuf encoding; FFI/runtime config (Phase 14).

</deferred>
