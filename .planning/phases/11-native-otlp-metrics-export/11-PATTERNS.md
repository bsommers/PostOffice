# Phase 11: Native OTLP Metrics Export - Pattern Map

**Mapped:** 2026-11-19
**Files analyzed:** 9
**Analogs found:** 9 / 9 (all tracked in git)

## File Classification

| New/Modified File | Role | Data Flow | Closest Analog | Match Quality |
|---|---|---|---|---|
| `native/libpostoffice/src/otlp.rs` (new) | service (exporter thread, config, encoder, HTTP client) | batch / request-response | `src/postoffice/otel/pipeline.py` + `config.py` + `metrics_bridge.py` (behavior); `native/libpostoffice/src/redis_sync.rs` (std TcpStream style); `engine.rs` metrics server (thread + stop) | role-match (behavioral spec exists in Python) |
| `native/libpostoffice/src/engine.rs` (mod) | service | event-driven | itself: `start_metrics_server` / `stop_metrics_server` / `Drop` (lines ~1997-2080), `MetricsRegistry` (~286-300) | exact |
| `native/libpostoffice/src/lib.rs` (mod: `pub mod otlp;`) | config | n/a | module list lines 8-18 | exact |
| `src/postoffice/metrics_parity.py` (mod: OTLP shape differ) | utility | transform | `metric_shape` / `diff_metric_shapes` / `FamilyShape` / `ShapeDiff` in same file | exact |
| `tests/test_native_otlp_export.py` (new) | test | request-response | `tests/test_otel_lifecycle.py`, `tests/test_native_metrics_parity.py`, `tests/fakes_otlp_collector.py` | exact |
| `scripts/verify_edge_profile.py` (mod: size gate) | utility | batch | its own `gates` dict / `run_verification` (lines ~456-510) | exact |
| `docs/benchmarks/edge_profile_report.json` (regen) | config | file-I/O | existing report; keep keys additive | exact |
| `docs/user-guide/observability-and-dlq.md` (mod) | docs | n/a | existing OTLP section | exact |
| `src/postoffice/app.py` (verify only) | facade | n/a | `_start_otel` lines 317-322 already returns early under native | exact (no change expected) |

## Pattern Assignments

### `native/libpostoffice/src/otlp.rs` (std-only exporter)

**Imports/net style analog:** `redis_sync.rs` lines 1-35
```rust
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::time::Duration;
// connect + timeouts:
let _ = stream.set_read_timeout(Some(Duration::from_millis(timeout_ms)));
let _ = stream.set_write_timeout(Some(Duration::from_millis(timeout_ms)));
```
Use `ToSocketAddrs` + `TcpStream::connect_timeout` instead of plain `connect` (research Pitfall 7).

**JSON escaping:** `json.rs` lines 157-175 `pub fn write_escaped_str(out: &mut String, s: &str)`. Test round-trip with `crate::json::parse_json`.

**Histogram/bucket source:** `engine.rs` ~253-270: `DURATION_BUCKET_BOUNDS: [f64;14]`, `DurationHistogram { buckets:[u64;14] (non-cumulative), sum, count }` (fields are private; add a crate-visible accessor or make `pub(crate)`). Overflow bucket = `count - sum(buckets)`. Float formatting: `format!("{:?}", v)`; skip non-finite.

**Registry shape to walk:** `engine.rs` ~286-298 MetricsRegistry (9 maps: routing_duration, inflight, messages_routed, routing_errors, dlq_messages, dlq_refused, ingress, sender_events, control_events).

**Thread + stop analog:** `engine.rs` 2005-2078
```rust
let stop = Arc::new(AtomicBool::new(false));
self.server_stop = Arc::clone(&stop);
let state = Arc::clone(&self.state);
let handle = thread::spawn(move || { while !stop.load(Ordering::Relaxed) { ... } });
self.server_thread = Some(handle);
...
pub fn stop_metrics_server(&mut self) {
    self.server_stop.store(true, Ordering::Relaxed);
    if let Some(handle) = self.server_thread.take() { let _ = handle.join(); }
}
```
Deviation (per RESEARCH Pattern 2): use `mpsc::channel` + `recv_timeout` and bounded `is_finished()` poll (<= 2 s, then detach) instead of unbounded `join`; lock with `unwrap_or_else(|e| e.into_inner())` (existing code uses `.unwrap()`); wrap loop body in `catch_unwind(AssertUnwindSafe(..))`.

**HTTP request/response framing analog:** `engine.rs` ~2051 response format string (`HTTP/1.1 ...\r\nContent-Length: ...\r\nConnection: close\r\n\r\n`); mirror for the POST request in RESEARCH "Request skeleton".

**Behavior spec to port (Python reference, tracked):**
- `src/postoffice/otel/pipeline.py` lines 12-24: constants `DEFAULT_QUEUE_MAXLEN=2048`, `DEFAULT_QUEUE_MAX_BYTES=16 MiB`, backoff 1.0/60.0, `RESPONSE_READ_CAP=64 KiB`, `RETRYABLE_STATUS={429,502,503,504}`; `BoundedExportQueue` drop-oldest semantics (line ~34+); outcome enum ok/retry/drop.
- `src/postoffice/otel/config.py`: `redact_endpoint` (lines 31-47), env parse rules, `DEFAULT_INTERVAL_MS=60000`, `DEFAULT_TIMEOUT_S=5.0`, `MAX_KV_ENTRIES=64`, `MAX_KV_LEN=4096`, `RESERVED_HEADERS`.
- `src/postoffice/otel/metrics_bridge.py`: JSON shape (temporality=2, int64 as strings, scope name `postoffice`, attrs sorted by key, `asDouble`).

**Config testing pattern:** parse through injectable `Fn(&str)->Option<String>` lookup; never `set_var` in cargo tests.

**Test pattern:** inline `#[cfg(test)] mod tests { use super::*; ... }` (engine.rs ~2082); hermetic `TcpListener::bind("127.0.0.1:0")` fake collector.

### `native/libpostoffice/src/engine.rs` (wiring)
- Add exporter handle fields next to `server_stop`/`server_thread` in `Engine` (constructor ~1990).
- `start_metrics_server` (1997): after server thread spawn, call idempotent `start_otlp_exporter` (reads env once; `None` config => nothing spawned).
- `stop_metrics_server` (2068) and `Drop for Engine` (2076) call stop of exporter.
- `MetricsRegistry`: add `otel_dropped: Option<Arc<AtomicU64>>` created on first start; render in `render_prometheus` (396-509) only when `Some` (keeps Phase 9 `NINE_FAMILIES` tests green, `tests/test_native_metrics_parity.py:19-29`).
- Open Question 1 (export with `metrics_port=None`, optional new C ABI `po_engine_start_otlp_export`) needs a planner/user decision; ABI analog is `lib.rs` 1312-1345 (`po_engine_start_metrics_server` / `po_engine_stop_metrics_server`, `catch_unwind` wrappers).

### `src/postoffice/metrics_parity.py` (OTLP shape differ)
**Analog:** same file, `FamilyShape` (line 37), `ShapeDiff` (50), `metric_shape` (65), `diff_metric_shapes` (91). Copy dataclass + diff-kind convention; add `otlp_metric_shape(payload)` and `diff_otlp_shapes(...)` with kinds `missing_in_native`, `missing_in_python`, `kind_mismatch`, `label_names_mismatch`, `bounds_mismatch`; compare only families populated on both sides plus `require_populated`.

### `tests/test_native_otlp_export.py`
**Analog imports** (`tests/test_otel_lifecycle.py` 1-30):
```python
sys.path.insert(0, os.path.dirname(__file__))
from fakes_otlp_collector import FakeOtlpCollector, wait_until  # noqa: E402
from postoffice.app import PostOffice  # noqa: E402

def env_with(**extra):
    env = {k: v for k, v in os.environ.items() if not k.startswith("OTEL_")}
    env.update(extra)
    return env
```
Use `mock.patch.dict(os.environ, env_with(...), clear=True)` before `start_metrics_server`. Traffic harness: `tests/test_native_metrics_parity.py` ~174-260 (ShadowHarness). Collector modes ok/down/slow + `set_response` from `tests/fakes_otlp_collector.py`. Helper `_find_metric(payload, name)` pattern at test_otel_lifecycle.py ~46. Classes: ParityTests, OffByDefaultTests, OutageSafetyTests, LifecycleTests. Rebuild `.so` first (Pitfall 1).

### `scripts/verify_edge_profile.py`
**Analog:** `run_verification` lines 456-510; gates dict at ~502-506 (`idle_rss_gate`, `loaded_rss_gate`, `throughput_gate`, `all_gates_passed`) and `measure_file_sizes` (226). Add `size_gate` (stripped worker < 1 MiB, delta cap vs baseline), include in `all_gates_passed` (481) and print line (~538); keep report keys additive (`tests/test_edge_packaging.py:80-81` and `test_persisted_benchmark_report_satisfies_edge_slos`).

## Shared Patterns

### Never panic / never block routing
Source: `engine.rs` 2005-2078 (short `state.lock()` hold), research Pattern 1/3. Apply to all exporter code: clone snapshot under lock, encode off-lock, `catch_unwind` per iteration.

### Secret-safe logging
Source: `src/postoffice/otel/config.py` 31-47 `redact_endpoint`. Log only `scheme://host[:port]`; never header values, attribute values, userinfo, path.

### Zero new dependencies
Gate: `git diff --exit-code native/libpostoffice/Cargo.toml native/libpostoffice/Cargo.lock`.

## No Analog Found

| File | Role | Reason |
|---|---|---|
| (Rust HTTP client / bounded queue pieces of `otlp.rs`) | service | No Rust HTTP client or queue-with-eviction exists; port from Python `pipeline.py` and `redis_sync.rs` socket style. Existing `queue.rs` not examined as analog; planner may check it. |

## Metadata

**Analog search scope:** `native/libpostoffice/src`, `src/postoffice/otel`, `src/postoffice/metrics_parity.py`, `tests/`, `scripts/`
**Tracked-source check:** all named paths confirmed in `git ls-files` (src files listed; Cargo.toml, otel/*, fakes_otlp_collector tracked).
**Pattern extraction date:** 2026-11-19
