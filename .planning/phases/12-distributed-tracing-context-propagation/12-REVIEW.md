---
phase: 12-distributed-tracing-context-propagation
reviewed: 2026-12-02T00:00:00Z
depth: standard
files_reviewed: 24
files_reviewed_list:
  - include/postoffice.h
  - native/libpostoffice/src/engine.rs
  - native/libpostoffice/src/firewall.rs
  - native/libpostoffice/src/lib.rs
  - native/libpostoffice/src/otlp/config.rs
  - native/libpostoffice/src/otlp/encode.rs
  - native/libpostoffice/src/otlp/mod.rs
  - native/libpostoffice/src/otlp/trace.rs
  - native/libpostoffice/src/otlp/transport.rs
  - scripts/edge_size_probe.py
  - src/postoffice/app.py
  - src/postoffice/metrics.py
  - src/postoffice/native.py
  - src/postoffice/otel/config.py
  - src/postoffice/otel/trace_export.py
  - src/postoffice/otel/tracing.py
  - src/postoffice/plugins/amqp_client.py
  - src/postoffice/plugins/http_client.py
  - src/postoffice/plugins/kafka_client.py
  - src/postoffice/plugins/mqtt_client.py
  - src/postoffice/plugins/websocket_client.py
  - src/postoffice/registry.py
  - src/postoffice/router.py
  - src/postoffice/shadow.py
findings:
  critical: 0
  warning: 4
  info: 5
  total: 9
status: issues_found
---

# Phase 12: Code Review Report

**Reviewed:** 2026-12-02
**Depth:** standard (with cross-file tracing of the FFI, recorder and router paths)
**Files Reviewed:** 24 source files (golden fixtures and test modules read only for intent)
**Status:** issues_found

## Summary

Range `4992e3a..HEAD` over `src native include scripts`. No critical issues: untrusted `traceparent` /
`tracestate` parsing is length-capped before any scan, byte-indexed and allocation-free in Rust
(multi-byte, NUL and oversize input are simply invalid); span attributes are a closed enum (Rust) or
whitelist (Python), payload bytes are never an input (only lengths), and `trace_headers` is stripped from
the kwargs the routing logic and filters see. `po_engine_trace_end` is wrapped in `catch_unwind`, null
checked, takes the recorder `Arc` out under a short poison-tolerant lock and never holds two locks (lock
order is engine state, then recorder; no cycle with the exporter thread). The 12-09 refactors check out:
`order_desc` is a correct stable descending merge sort (ties go left; verified against the std sort in
its own test), the `CounterKey` padding keeps BTreeMap order and the label-to-key mapping of
`render_prometheus` / `encode_otlp_json` is unchanged, and `write_escaped_str` is exactly what
`escape_str_inner` called, so label escaping is unchanged. What remains are correctness and robustness
weaknesses in handle lifecycle, sampling trust, and cross-engine validator drift.

## Warnings

### WR-01: Egress span handles restart at 1 for every new recorder; a stale handle completes an unrelated span

**File:** `native/libpostoffice/src/otlp/trace.rs:470` (`next_handle: 1`), `native/libpostoffice/src/engine.rs:2380-2389` (a new `TraceRecorder` per start), `engine.rs:2437-2442` (stop and `start_metrics_server` tear the recorder down)
**Issue:** Handles are only unique within one recorder. `Engine::stop_otlp_exporter` (also run by `stop_metrics_server`, and `start_metrics_server` calls that first) clears the tracer, and the next start builds a recorder whose `next_handle` is again 1. A host that routed a message before the restart still holds `published[i].trace.span = 7`; when its publish confirms after the restart it calls `po_engine_trace_end(7, ...)`. That now matches whichever new open span got handle 7 and ends it early with the wrong status (a failed delivery of an old message marks a live, healthy egress span ERROR/`publish_failure`, or an OK confirm closes a span that is still in flight). Wrong telemetry, silently, and the doc comment promises "unknown ... handles are no-ops".
**Fix:** Seed handles from a process-wide counter so spaces never overlap across recorders:
```rust
static NEXT_HANDLE: AtomicU64 = AtomicU64::new(1);
// open_insert: let h = NEXT_HANDLE.fetch_add(1, Ordering::Relaxed); if h >= MAX_HANDLE { return 0; }
// binary_search_by_key stays valid because handles inside one recorder remain increasing.
```

### WR-02: Open egress spans are never auto-ended; un-ended spans are evicted silently, counted as export drops, and never exported

**File:** `native/libpostoffice/src/otlp/trace.rs:500-516` (`open_insert`, drop-oldest at `OPEN_CAP`), `src/postoffice/app.py:294` / `native.py:1143` (only caller surface; nothing in-repo calls `end_native_egress`)
**Issue:** Every sampled native route puts one boxed span into the open table until the host calls `po_engine_trace_end`. A native host that was written before Phase 12 (or any host that forgets or loses a confirm, e.g. MQTT QoS>0 where `_on_publish` can fire before `_inflight_publishes[mid]` is set) never ends them. Because `OTEL_EXPORTER_OTLP_ENDPOINT` alone now enables traces (C5), a metrics-only deployment upgrades into this state. After 4096 messages every new egress evicts the oldest and does `dropped.fetch_add(1)`. Failure scenario: `postoffice_otel_dropped_total{signal="traces"}` climbs on every message, which reads as a broken collector, while no egress span is ever exported (only ingress and route), plus up to 4096 spans (a few KB each) stay resident.
**Fix:** Give open spans a deadline and finish them instead of discarding: on eviction (and from the exporter tick for entries older than N seconds) end the span with `STATUS_UNSET` / reason `unfinished` and push it to the ring, and count only ring/queue drops in the dropped metric. Alternatively have `route` end egress spans itself when the host has declared it does not call `po_engine_trace_end`.

### WR-03: An untrusted `sampled` flag overrides the configured sampler, so any producer can force recording and export

**File:** `native/libpostoffice/src/otlp/trace.rs:579-582` (`begin_message`), `src/postoffice/otel/tracing.py:537-548` (`start_ingress`), `native/libpostoffice/src/otlp/config.rs:593-620` (`always_off` and `traceidratio` mapped to parent-based)
**Issue:** A message carrying `00-<id>-<id>-01` is always sampled, even with `OTEL_TRACES_SAMPLER=always_off` or `OTEL_TRACES_SAMPLER_ARG=0`. The OTel meaning of `always_off`/`traceidratio` ignores the parent, and operators set them to cap tracing cost. Scenario: an anonymous MQTT publisher sends a flood of sampled traceparents; each message creates 3+ spans carrying the topic and route id, the 2048-entry ring (drop-oldest) is overwritten so legitimate sampled traces are evicted, and the collector receives attacker-controlled volume. Memory stays bounded, but sampling cost control is lost. The contract (D-07) chose this deliberately, so it needs a trust boundary rather than a silent default.
**Fix:** Honor the parent flag only when the operator picks a `parentbased_*` sampler, and apply the ratio/always_off unconditionally for the non-parent-based names; or add an opt-in env (for example `POSTOFFICE_TRACE_TRUST_REMOTE_SAMPLING`, default off for sources that are not authenticated) and a hard per-second cap on remotely forced traces.

### WR-04: Rust and Python tracestate validators disagree on the system-id key start

**File:** `native/libpostoffice/src/otlp/trace.rs:144-166` (`valid_ts_key`) vs `src/postoffice/otel/tracing.py:37` (`_TS_KEY_SYSTEM_RE`)
**Issue:** For a key `tenant@system`, Python requires the system part to start with `[a-z0-9]`; Rust accepts any `ts_key_char`, so `a@-b=1`, `a@_x=1` and `a@*y=1` are valid in Rust and invalid in Python (W3C requires the system id to start with a lowercase letter, so Rust over-accepts the most). The same inbound header therefore propagates through the native engine and is silently reset to a fresh root tracestate by the Python Router, so a mixed fleet or the shadow harness sees different downstream context for identical input.
**Fix:** In Rust, after locating `@`, require `b[i + 1]` to match `a..z` (and tighten Python to `[a-z]` to match the spec, or both to `[a-z0-9]` consistently), and add a shared vector table of valid and invalid keys exercised by both test suites.

## Info

### IN-01: `start_otlp_exporters_with_lookup` reprints configuration warnings on every idempotent call

**File:** `native/libpostoffice/src/engine.rs:2364`, `engine.rs:2371`
**Issue:** `print_warnings` runs whenever an exporter is not running. A traces-only misconfiguration (for example an unknown `OTEL_TRACES_SAMPLER`) is reprinted on every `start_metrics_server` or `po_engine_start_otlp_export`, and a shared bad `OTEL_EXPORTER_OTLP_PROTOCOL` warns twice per start (metrics and traces). The contract says "warns once".
**Fix:** Remember `warned_metrics` / `warned_traces` flags on `Engine`, or only parse when the signal is not running and has not already failed validation.

### IN-02: Stopping the exporter discards undrained spans and the recorder

**File:** `native/libpostoffice/src/engine.rs:2437-2443`, `src/postoffice/otel/trace_export.py:215-222`
**Issue:** `stop_otlp_exporter` clears the tracer and stops the worker without a final drain; up to one flush interval (default 5 s) of finished spans, plus every open egress, is lost on shutdown or on a metrics-server restart, with no drop counted. Python `TraceExporter.stop` has the same behavior.
**Fix:** Do one best-effort bounded drain-and-post before joining (bounded by the existing stop timeout) and count what could not be sent.

### IN-03: Loop variable `key` shadows the Kafka message key

**File:** `src/postoffice/plugins/kafka_client.py:191`
**Issue:** `for key in ("traceparent", "tracestate")` rebinds `key`, which three lines earlier held `kwargs.get("key")`. It is harmless today because `produce_kwargs["key"]` is already set, but any later use of `key` in `publish` would silently read `"tracestate"`.
**Fix:** Rename the loop variable (`header_name`).

### IN-04: WebSocket trace decoding duplicates `decode_ws_envelope`

**File:** `src/postoffice/plugins/websocket_client.py:129-163`
**Issue:** `decode_ws_envelope_with_trace` re-implements the whole envelope decode so the two copies can drift (any future fix to topic or payload handling must be made twice, and tracing-on and tracing-off then route differently). Python trace IDs also come from the global Mersenne-Twister `random` (`tracing.py:237`), so a host that calls `random.seed(...)` makes IDs deterministic and able to collide across workers.
**Fix:** Have `decode_ws_envelope` call a shared helper that returns the parsed document, and use `secrets.randbits` (or `os.urandom`) for trace and span ids.

### IN-05: `po_engine_trace_end` serializes behind the engine state lock

**File:** `native/libpostoffice/src/lib.rs:1382-1403`
**Issue:** The call locks the whole `EngineState` only to clone the `Arc<TraceRecorder>`, but `route()` holds that same lock for the entire routing call and the metrics server holds it while rendering. Delivery-report and confirm threads (for example the Kafka poll callback) therefore queue behind routing and metrics scrapes for a one-pointer read. There is no deadlock (no path takes recorder then state), only latency.
**Fix:** Keep an `Arc<RwLock<Option<Arc<TraceRecorder>>>>` (or `ArcSwapOption`) on `Engine` beside the state mutex so `trace_end` never touches the state lock.

---

_Reviewed: 2026-12-02_
_Reviewer: Claude (gsd-code-reviewer)_
_Depth: standard_

---

## Fixes applied

Applied 2026-12-02 (WR-01, WR-02, WR-04; info items not in scope; WR-03 not changed by decision).

- **WR-01 fixed** (`e3928dd`): egress handles come from a process-wide `NEXT_HANDLE` counter, taken under the recorder lock so each open table
  stays sorted. A handle from a previous recorder is now an unknown handle (no-op). Test: `handles_are_unique_across_recorders_so_a_stale_handle_is_a_noop`.
  Tests that pinned handles to 1, 2, 3 now assert increasing, non-zero handles.
- **WR-02 fixed** (`d3b857c`): an open egress span older than 5 minutes (`OPEN_MAX_AGE_NS`) is reaped on every exporter flush tick
  (`TraceRecorder::reap_open`), and cap eviction ends the oldest the same way: status UNSET, `postoffice.reason` `unfinished`, exported through
  the ring. Only a ring overflow counts as a drop, so the dropped metric no longer climbs for unconfirmed spans; a late `po_engine_trace_end`
  is a no-op. Tests: `aged_open_egress_spans_are_reaped_and_exported_as_unfinished`, the updated eviction test and
  `the_flush_tick_reaps_aged_open_egress_spans_and_exports_them_unfinished` (worker tick). User guide and 12-CONTRACT.md updated. A trim in
  `parse_endpoint` (one shared `format!`, same text) keeps the 1.90.0 library under the size rule; see 12-SIZE.md.
- **WR-03 not changed** (decision: ParentBased sampling is the C5 contract): `3625f8d` documents in the user guide sampling section that an
  incoming sampled flag is honored even with `always_off` or a ratio of 0.
- **WR-04 fixed** (`3bb352e`): Rust and Python both require the tracestate system id to start with `[a-z]` (W3C `lcalpha`; Python accepted a
  digit, Rust accepted any key character). Shared vectors added to `tests/data/w3c_trace_vectors.json`, exercised by both suites.

