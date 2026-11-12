# Phase 9: Native Metrics Parity - Context

**Gathered:** 2026-11-11
**Status:** Ready for planning

<domain>
## Phase Boundary

Native-engine deployments expose the same Prometheus metric series as the Python engine, served by a metrics server that `PostOffice` starts itself. Covers NMET-01..04 only. OTLP export is Phases 10+; Python metric definitions are not changed here.

</domain>

<decisions>
## Implementation Decisions

### Duration histogram
- **D-01:** `postoffice_routing_duration_seconds` uses the Prometheus default buckets (0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1.0, 2.5, 5.0, 7.5, 10.0, +Inf) in native, label `source_broker`, with `_bucket`/`_sum`/`_count` series, identical to Python. Python is not changed. — **Reversibility:** costly — bucket boundaries become part of dashboards and later OTLP histogram bounds.

### Inflight gauge
- **D-02:** `postoffice_inflight_messages` in native is accepted-not-acked per `source_broker` (+1 on accept, -1 on ack/nack), the same definition as Python. Native ack/nack paths must update the gauge.

### Server lifecycle
- **D-03:** With `use_native_engine=True`, the native metrics/health server starts in `PostOffice.start()` (not the constructor) when a metrics port is set. `set_metrics_port` moves the native server (restart on the new port/addr), `stop()` tears it down. The constructor stays free of side effects. Native replaces the Python metrics server when the native engine is on (single scrape target per worker).

### Parity check
- **D-04:** A standalone unit test renders Python and native `/metrics` after identical traffic and diffs metric names, types, and label sets. Shadow mode additionally asserts parity at runtime and flags divergence. The 71-vector conformance suite is not extended for this.

### Claude's Discretion
- Exact Rust data structures for the histogram/gauge, the FFI/`NativeEngine` surface for start/stop/move, and the shadow-hook wiring details.

</decisions>

<canonical_refs>
## Canonical References

**Downstream agents MUST read these before planning or implementing.**

### Requirements and roadmap
- `.planning/REQUIREMENTS.md` — NMET-01..04
- `.planning/ROADMAP.md` — Phase 9 goal and 4 success criteria

### Existing metrics code
- `src/postoffice/metrics.py` — Python metric names, labels, `start_server` (/metrics, /healthz, /readyz)
- `native/libpostoffice/src/engine.rs` — `render_prometheus` (~L339), `record_sender_event` (~L327), `start_metrics_server` (~L1875), `stop_metrics_server`
- `native/libpostoffice/src/lib.rs` — `po_engine_start_metrics_server` / `po_engine_stop_metrics_server` C ABI (~L1312)
- `src/postoffice/app.py` — `PostOffice.__init__`, `set_metrics_port`, `start`, `stop`
- `tests/test_conformance.py`, `tests/test_phase3_shadow_mode.py` — conformance and shadow-mode patterns
- `docs/user-guide/observability-and-dlq.md` — documented metric set to update

</canonical_refs>

<code_context>
## Existing Code Insights

### Reusable Assets
- Native already records sender events (`record_sender_event`) but `render_prometheus` never emits them (NMET-01 is mostly a render fix).
- Native `start_metrics_server` / `stop_metrics_server` and the C ABI already exist; the Python wrapper and `PostOffice` wiring are missing.

### Established Patterns
- Native renders Prometheus text by hand with `escape_str_inner` and `{}.0` counter formatting; labels sorted alphabetically.
- Python uses `prometheus_client` with a per-instance registry.

### Integration Points
- `PostOffice.start()/stop()/set_metrics_port` in `app.py`; `NativeEngine` Python wrapper (module `postoffice.native`); shadow mode in the router.

</code_context>

<specifics>
## Specific Ideas

No specific requirements; the Python engine is the reference for names, labels, and semantics.

</specifics>

<deferred>
## Deferred Ideas

- Latency-tuned sub-millisecond buckets for both engines (would need a deliberate dashboard migration).
- Running both Python and native servers on separate ports.

</deferred>

---

*Phase: 9-Native Metrics Parity*
