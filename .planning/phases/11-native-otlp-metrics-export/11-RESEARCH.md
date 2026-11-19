# Phase 11: Native OTLP Metrics Export - Research

**Researched:** 2026-11-18
**Domain:** std-only Rust OTLP/HTTP JSON metrics exporter inside `native/libpostoffice` (mirror of the Phase 10 Python exporter)
**Confidence:** HIGH (all behavior to mirror was read in this session; OTLP wire rules cited from the spec)

<user_constraints>
## User Constraints (from CONTEXT.md)

### Locked Decisions
- **D-01:** The exporter is a std-only Rust thread inside `libpostoffice`, started alongside the native metrics server and stopped with it. It serves the standalone `postoffice-worker` and any FFI host. When `use_native_engine=True`, the Python exporter must NOT start (no double export). — **Reversibility:** costly — defines which side owns export for native deployments.
- **D-02:** Native speaks plain HTTP/1.1 over `std::net::TcpStream`, OTLP/HTTP JSON (`POST /v1/metrics`, `Content-Type: application/json`), same wire format as Phase 10 D-01. An `https://` endpoint logs a clear warning and disables native export (no TLS, no new crates); docs point to a local collector/sidecar for TLS. — **Reversibility:** costly — adding TLS later needs a dependency decision.
- **D-03:** Compiled into both server and edge profiles with no new cargo feature; inactive unless an OTLP endpoint is configured. `scripts/verify_edge_profile.py` must still pass its size and RSS budgets, and `Cargo.toml` must gain no new `[dependencies]`.
- **D-04:** Native reads the standard `OTEL_*` env vars itself, with the same semantics as Phase 10 D-04 (`OTEL_EXPORTER_OTLP_ENDPOINT` / `_METRICS_ENDPOINT`, `OTEL_SDK_DISABLED`, `OTEL_SERVICE_NAME`, `OTEL_RESOURCE_ATTRIBUTES`, `OTEL_EXPORTER_OTLP_HEADERS`/`_METRICS_HEADERS`, `OTEL_METRIC_EXPORT_INTERVAL` default 60000 ms, `OTEL_EXPORTER_OTLP_TIMEOUT`). Invalid config warns and disables export; never panics. Env-only, no FFI config surface (runtime config is Phase 14).
- **D-05:** Same gate as Phase 10 D-03: bounded drop-oldest buffer (default 2048 batches), 5 s connect/send timeout, exponential backoff capped at 60 s, automatic resume. Routing and ack paths never touch the buffer or network (snapshot taken on the exporter thread from a short lock hold). Drops are exposed as `postoffice_otel_dropped_total{signal}`, created lazily like Python.
- **D-06:** A hermetic test points the Python and native exporters at the existing loopback fake collector with identical traffic and diffs metric names, types, and label sets from the received OTLP payloads (reusing Phase 9's parity helper approach). Collector-down test proves routing/acks unaffected and buffer bounded.

### Claude's Discretion
Rust module layout (e.g. `otlp.rs`), hand-rolled JSON/HTTP encoding details, temporality start-time handling, thread/stop mechanics, and how the Python wrapper skips its exporter under native.

### Deferred Ideas (OUT OF SCOPE)
Native TLS/HTTPS export (needs a dependency decision); protobuf encoding; FFI/runtime config (Phase 14). Also out of scope: traces (12), logs (13).
</user_constraints>

<phase_requirements>
## Phase Requirements

| ID | Description | Research Support |
|----|-------------|------------------|
| OTEL-02 | Native engine exports the same metrics over OTLP/HTTP with no new third-party Rust dependencies and the edge profile within its size budget | Metric/label/bucket tables below (parity), std-only HTTP/JSON design, size baseline + gate recommendation, parity + outage test plan |
</phase_requirements>

## Project Constraints (from CLAUDE.md)
- Tests: `PYTHONPATH=src .venv/bin/python -m unittest discover tests/`; unit tests hermetic (loopback sockets only, as Phase 10 did); TDD red-green; run the full suite before claiming done; atomic commits.
- Python 3.12+, no new Python deps. Rust: no new `[dependencies]` (D-03).
- Edits only through a GSD workflow; naming per conventions (snake_case, `_private` helpers).
- Temp/build output on `/datanapps`, never `/tmp` (use `CARGO_TARGET_DIR=/datanapps/cargo-target/<x>`; note `TMPDIR` must point at a writable dir for rustc, e.g. the session scratchpad - `/datanapps/tmp` is not writable here).

## Summary

Phase 10 already did everything Python-side that Phase 11 needs: `PostOffice._start_otel` returns early when `self.native_engine is not None` (app.py:317-322), docs already describe the env vars, and `tests/fakes_otlp_collector.py` provides a loopback collector (modes ok/down/slow, `set_response`). Phase 11 is therefore almost entirely a Rust job: one new std-only module (`otlp.rs`) containing env config parsing, endpoint parsing, a registry-snapshot to OTLP-JSON encoder, a bounded drop-oldest queue, a minimal HTTP/1.1 POST client and the worker loop, plus wiring in `Engine::start_metrics_server`/`stop_metrics_server` and a `postoffice_otel_dropped_total` counter in `MetricsRegistry`.

The native `MetricsRegistry` (engine.rs:286-298) maps 1:1 to the Python families, so the encoder is a straightforward walk over nine `BTreeMap`s plus one histogram. Exact OTLP field shapes are fixed by `metrics_bridge.py` (read in full); mirror it field-for-field. The work is dominated by safety details: never block routing (clone a snapshot under the engine `Mutex`, encode after releasing it), never hang on connect/DNS/read, bounded stop, no panics, no secret leakage in logs.

Edge budget: no new deps means the size delta is only the new code (est. tens of KB). Baseline measured this session at HEAD (edge profile): stripped worker 615,064 B, stripped `libpostoffice.so` 938,520 B. The verify script has **no explicit binary-size gate** (only RSS/throughput; tests assert <4 MiB, PROJECT.md says worker <1 MB stripped), so the plan should add one.

**Primary recommendation:** Add `native/libpostoffice/src/otlp.rs` (std-only), single exporter thread owning its queue (no queue mutex), snapshot-clone under the state lock, encode and send off-lock; start/stop it from `Engine::start_metrics_server`/`stop_metrics_server`; prove parity with a Python-side OTLP shape differ and outage safety with loopback tests; add a stripped-size gate and regenerate `edge_profile_report.json`.

## Architectural Responsibility Map

| Capability | Primary Tier | Secondary Tier | Rationale |
|------------|-------------|----------------|-----------|
| OTEL_* env parsing and validation | Native engine (`otlp.rs`) | - | D-04: native reads env itself |
| Registry snapshot | Native engine (`MetricsRegistry` under `EngineState` Mutex) | - | Only place series live |
| OTLP JSON encoding | Native engine | - | Same wire format as Python; no Python on the path |
| Export queue, backoff, HTTP send | Native exporter thread | - | Keeps I/O off routing/ack paths |
| Skipping the Python exporter | Python facade (`app.py`, already done) | - | `native_engine is not None` guard exists |
| Drop counter exposure | Native `MetricsRegistry` / Prometheus text | OTLP payload | Python exposes it in both |
| Parity proof | Python test helper (`metrics_parity.py`) + loopback collector | - | Compares received payloads |
| TLS | External collector/sidecar | - | D-02: no TLS in native |

## Standard Stack

### Core
| Library | Version | Purpose | Why Standard |
|---------|---------|---------|--------------|
| Rust `std` only (rustc/cargo 1.89.0 installed) | - | `net::TcpStream`, `ToSocketAddrs`, `thread`, `sync::{mpsc, atomic, Mutex}`, `collections::VecDeque`, `time` | D-02/D-03; `redis_sync.rs` already uses this pattern |
| In-crate `json::write_escaped_str` | - | JSON string escaping for names/labels/attrs | Already in repo (json.rs:157-175) |
| In-crate `json::parse_json` | - | Test-only round-trip validation of produced JSON | Already in repo (json.rs:269) |

### Supporting
| Library | Version | Purpose | When to Use |
|---------|---------|---------|-------------|
| Python `tests/fakes_otlp_collector.py` | repo | Loopback fake collector | Python-level native tests |
| Python `postoffice.metrics_parity` | repo | Extend with an OTLP shape differ | D-06 parity test |

### Alternatives Considered
| Instead of | Could Use | Tradeoff |
|------------|-----------|----------|
| std HTTP | `ureq`/`hyper`/`opentelemetry-otlp` | Forbidden by D-03 |
| TLS | rustls/native-tls | Forbidden by D-02; deferred |
| Mutex-guarded queue | Exporter-thread-owned `VecDeque` | Production and send happen on the same thread, so no lock is needed (Python needs one only for tests/introspection) |

**Installation:** none. `Cargo.toml` `[dependencies]` must stay absent; `Cargo.lock` currently contains only the `postoffice` package [VERIFIED: native/libpostoffice/Cargo.lock read this session].

## Package Legitimacy Audit

No external packages are installed in this phase (std only; Python side uses repo code). Nothing to audit. **Packages removed (SLOP):** none. **Packages flagged (SUS):** none. Gate to verify in the plan: `git diff native/libpostoffice/Cargo.toml native/libpostoffice/Cargo.lock` is empty.

## Architecture Patterns

### System Architecture Diagram

```
 routing / ack paths (FFI route(), Python facade)          OTEL_* env (read once at start)
        |                                                        |
        v                                                        v
 EngineState (Arc<Mutex>) --- metrics: MetricsRegistry     OtlpConfig::from_lookup
        ^   (short lock; the only touchpoint)                    | None => no thread, no socket
        |                                                        v Some(cfg)
        |                                       Engine::start_otlp_exporter  (called by start_metrics_server)
        |                                                        |
        |                              +-------- exporter thread (std::thread, owns queue) --------+
        |   tick every interval_ms     |                                                          |
        +-- lock; clone MetricsSnapshot; unlock -> encode_otlp_json -> BoundedQueue.offer          |
                                       |      (evict oldest if >2048 batches or >16 MiB;          |
                                       |       evicted count -> Arc<AtomicU64> dropped)           |
                                       |                                                          |
                                       | head batch -> http_post (connect_timeout, rw timeouts)   |
                                       |   2xx => pop;  429/502/503/504/io-error => backoff+retry |
                                       |   other status => pop + dropped+1                        |
                                       | wait = mpsc::recv_timeout(min(next tick, next send))     |
                                       +----------------------------------------------------------+
 stop_metrics_server -> drop Sender (wakes thread) -> poll is_finished() <= 2 s -> detach if stuck
 Collector (HTTP only; https:// => warn + disabled; TLS via sidecar)
```

### Recommended Project Structure
```
native/libpostoffice/src/
├── otlp.rs        # NEW: config, endpoint, snapshot encoder, queue, http_post, worker (+ #[cfg(test)] tests)
├── engine.rs      # MetricsRegistry: otel_dropped Option<Arc<AtomicU64>> + render; Engine: exporter handle + start/stop wiring
└── lib.rs         # `pub mod otlp;`  (no new C ABI required by D-01/D-04, see Open Question 1)
src/postoffice/metrics_parity.py   # + otlp_metric_shape / diff_otlp_shapes
tests/test_native_otlp_export.py   # NEW Python loopback tests; reuses tests/fakes_otlp_collector.py
docs/user-guide/observability-and-dlq.md  # extend OTLP section for native; edge report regenerated
```

### Pattern 1: Snapshot off-lock
**What:** Under the lock only `clone()` plain data; encode JSON after dropping the guard. Lock poison must not kill the exporter: `state.lock().unwrap_or_else(|e| e.into_inner())`.
**Why:** `Engine.state` is the same `Mutex<EngineState>` routing uses (engine.rs:1983, and the metrics server locks it at 2043). D-05 requires a short hold.
```rust
// Source: pattern from engine.rs:2035-2048 (lock use) + D-05
struct MetricsSnapshot { /* clones of the 9 maps */ }
let snap = {
    let g = state.lock().unwrap_or_else(|e| e.into_inner());
    MetricsSnapshot::from(&g.metrics)          // BTreeMap clones only
};                                              // guard dropped here
let payload = encode_otlp_json(&snap, &cfg.resource, now_unix_ns, dropped.load(Relaxed));
```

### Pattern 2: Stop via channel, bounded join
`mpsc::channel::<()>()`; the worker waits with `rx.recv_timeout(wait)`; `Err(Disconnected)` means stop. `stop` drops the `Sender`, then polls `JoinHandle::is_finished()` up to ~2 s and detaches otherwise (DNS or a blocked read cannot hang the caller). `is_finished` compiled and returned `true` after the worker exited on rustc 1.89 [VERIFIED: probe built and run this session].

### Pattern 3: Never-panic worker
Wrap each loop iteration in `std::panic::catch_unwind(AssertUnwindSafe(..))` (Cargo `panic = "unwind"`), log once, continue. A panic must never propagate across FFI or kill routing.

### Anti-Patterns to Avoid
- **Encoding JSON while holding the state lock** - stalls routing for the encode duration.
- **`TcpStream::connect` without timeout** (blocks for OS default, minutes) - use `ToSocketAddrs` + `connect_timeout` per address.
- **Reading the response to EOF** - a keep-alive-happy collector ignoring `Connection: close` would hang to the read timeout; read headers, then at most `Content-Length` (cap 64 KiB).
- **Logging header values, resource-attribute values, URL userinfo/path/query** - log only `scheme://host[:port]` (mirror `redact_endpoint`, config.py:31-47).
- **Reading `std::env` inside tests** - parse via an injectable lookup closure (`Fn(&str)->Option<String>`); never `set_var` in cargo tests (parallel threads).
- **Restarting export when only the metrics port moves without telling the user** - `set_metrics_port` does stop+start (app.py:141-145), which restarts the exporter and discards buffered batches; acceptable, document it.

## Parity Spec (what the encoder must emit)

Native metric families, verbatim from `render_prometheus` (engine.rs:396-509) [VERIFIED: engine.rs read]:

| OTLP metric name | Kind | Attribute keys | Native source |
|---|---|---|---|
| `postoffice_messages_routed_total` | Sum, monotonic, cumulative | `source_broker`, `status`, `target_broker` | `messages_routed` |
| `postoffice_routing_errors_total` | Sum | `error_type`, `source_broker` | `routing_errors` |
| `postoffice_routing_duration_seconds` | Histogram, cumulative | `source_broker` | `routing_duration` |
| `postoffice_dlq_messages_total` | Sum | `dlq_broker`, `dlq_topic`, `source_broker` | `dlq_messages` |
| `postoffice_dlq_refused_total` | Sum | `reason`, `source_broker` | `dlq_refused` |
| `postoffice_ingress_total` | Sum | `action`, `rule`, `source_broker` | `ingress` |
| `postoffice_sender_events_total` | Sum | `category`, `source_broker` | `sender_events` |
| `postoffice_inflight_messages` | Gauge | `source_broker` | `inflight` (emit `max(0)`) |
| `postoffice_control_events_total` | Sum | `result` | `control_events` |
| `postoffice_otel_dropped_total` | Sum | `signal` (`"metrics"`) | `Arc<AtomicU64>` |

Histogram bounds (verbatim engine.rs:253-255): `pub const DURATION_BUCKET_BOUNDS: [f64; 14] = [ 0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1.0, 2.5, 5.0, 7.5, 10.0, ];`. `DurationHistogram.buckets` is already non-cumulative per finite bucket (engine.rs:263-270), exactly what OTLP `bucketCounts` needs; the overflow bucket is `count - sum(buckets)`.

Python bridge shape to mirror [VERIFIED: src/postoffice/otel/metrics_bridge.py read]:
- `AGGREGATION_TEMPORALITY_CUMULATIVE = 2` (line 16); enums are integers.
- Request: `{"resourceMetrics":[{"resource":{"attributes":[...]},"scopeMetrics":[{"scope":{"name":"postoffice"},"metrics":[...]}]}]}` (scope default `"postoffice"`, line 167; lines 185-190), compact separators.
- Attributes: `{"key":k,"value":{"stringValue":v}}`, sorted by key (line 20).
- Sum: `{"name","sum":{"aggregationTemporality":2,"isMonotonic":true,"dataPoints":[{"attributes","startTimeUnixNano":"<str>","timeUnixNano":"<str>","asDouble":<float>}]}}` - counters keep their `_total` sample names; value as `asDouble` float.
- Gauge: `{"name","gauge":{"dataPoints":[{"attributes","timeUnixNano","asDouble"}]}}` (no start time).
- Histogram: `{"name","histogram":{"aggregationTemporality":2,"dataPoints":[{"attributes","startTimeUnixNano","timeUnixNano","count":"<str>","sum":<float>,"bucketCounts":["<str>",...15],"explicitBounds":[14 floats]}]}}`.
- All int64 values are decimal strings; non-finite points skipped; a metric with no points is omitted; if no metrics at all, nothing is queued. Resource: `service.name` default `postoffice`, `telemetry.sdk.language` default `python` (native: use `rust`, see Open Question 3).
- Spec backing: int64 as decimal strings, enums as integers, lowerCamelCase keys [CITED: https://opentelemetry.io/docs/specs/otlp/].

Behavior to mirror from `pipeline.py` [VERIFIED: read this session]: `DEFAULT_QUEUE_MAXLEN = 2048`, `DEFAULT_QUEUE_MAX_BYTES = 16 * 1024 * 1024`, `DEFAULT_BACKOFF_INITIAL = 1.0`, `DEFAULT_BACKOFF_MAX = 60.0`, `RESPONSE_READ_CAP = 64 * 1024`, `RETRYABLE_STATUS = frozenset({429, 502, 503, 504})`; fixed headers `Content-Type: application/json`, `Connection: close`, `User-Agent: postoffice-otel/1`; user headers cannot override those. Outcome table: 2xx ok; retryable status or any I/O/timeout error => retry with backoff; any other status (incl. 3xx/4xx/other 5xx) => drop that batch and count it; redirects not followed. `compute_backoff`: `Retry-After` integer seconds only (clamped to max), else `base = min(max, initial * 2^(failures-1))`, delay `base/2 + uniform(0, base/2)`. The producer keeps ticking (and evicting) during backoff; consecutive failure logs: first at WARN, rest at debug; recovery logs once. Python also pre-creates `postoffice_otel_dropped_total{signal="metrics"}` at start (metrics.py:178-191 lazy create; otel `start()` touches `.labels(signal="metrics")`), so it appears with value 0 as soon as export starts.

Config semantics to mirror [VERIFIED: config.py read]: `DEFAULT_INTERVAL_MS = 60000`, `DEFAULT_TIMEOUT_S = 5.0`, `MAX_KV_ENTRIES = 64`, `MAX_KV_LEN = 4096`, `RESERVED_HEADERS = frozenset({"content-type", "content-length", "host", "connection", "transfer-encoding"})`. Rules: `OTEL_SDK_DISABLED` == `true` (case-insensitive) => off; blank counts as unset; `_METRICS_ENDPOINT` used as-is, else `OTEL_EXPORTER_OTLP_ENDPOINT` + `/v1/metrics` (trailing `/` stripped); scheme must be http/https with host and valid port; userinfo (`@` in netloc) => disabled; interval positive ASCII-digit integer else disabled; protocol `grpc` => disabled, unknown => warn only; timeout (`_METRICS_TIMEOUT` before generic) invalid => warn + default; kv lists split on `,`, entry needs `=`, key an RFC 7230 token, value percent-decoded, control chars rejected, for headers: reserved names rejected and value must be latin-1 encodable, duplicate header names case-insensitive (later wins), `_METRICS_HEADERS` overrides generic per name; `OTEL_SERVICE_NAME` overrides `service.name` attribute. Every parse failure warns once with entry position/kind only, never a value. Rust must additionally reject integer overflow (parse as `u64`; failure => invalid).

## Don't Hand-Roll

| Problem | Don't Build | Use Instead | Why |
|---------|-------------|-------------|-----|
| JSON string escaping | New escaper | `json::write_escaped_str` (json.rs:157) | Already handles quotes, controls, `\u00XX` |
| JSON validity check in tests | Ad-hoc string asserts | `json::parse_json` round trip, then walk `JsonValue` | Proves well-formed output |
| Float formatting | `format!("{}")` | `format!("{:?}", v)` (as engine.rs:440 does for sum) | Debug prints `1.0`, `1e-7`; always valid JSON; skip non-finite first |
| Fake collector | New Python server | `tests/fakes_otlp_collector.py` | Phase 10 asset |
| Python-side shape diffing | New framework | Extend `postoffice/metrics_parity.py` | D-06 says reuse Phase 9 approach |
| Hermetic Rust collector | External tool | `std::net::TcpListener` on `127.0.0.1:0` in `#[cfg(test)]` | std-only, hermetic |

**Key insight:** The parts that look hard (HTTP, JSON) are small if scoped: POST only, no TLS, no redirects, no keep-alive, no chunked request bodies, response parsing limited to status line + `Retry-After` + `Content-Length`. Do not generalize.

## Common Pitfalls

### Pitfall 1: Stale `libpostoffice.so` in Python tests
**What goes wrong:** `get_libpostoffice()` only runs `cargo build` when the `.so` is missing (native.py:86-92). Python tests exercise an old binary after Rust edits.
**How to avoid:** Every Rust-changing task ends with `cargo build --release --manifest-path native/libpostoffice/Cargo.toml` (and `cargo test --release --lib`) before the Python suite; set `TMPDIR` to a writable dir.
**Warning signs:** new Python tests fail with "no requests received" while Rust tests pass.

### Pitfall 2: Native exporter silently never starts under `PostOffice(use_native_engine=True)` with `metrics_port=None`
**What goes wrong:** Python skips its exporter under native (app.py:319-321) and native starts the exporter only inside `start_metrics_server`, which runs only if `metrics_port is not None` (app.py:349-352). See Open Question 1.

### Pitfall 3: Collector-down tests that can't see the queue
**What goes wrong:** Native has no `queue_depth` introspection like Python's `MetricsExporter`. **How to avoid:** bound proof in Rust unit tests with an options struct (small `maxlen`/`max_bytes`, tiny backoff); at the Python level observe `postoffice_otel_dropped_total{signal="metrics"}` in `NativeEngine.metrics_text()` using `OTEL_METRIC_EXPORT_INTERVAL=1` (2048 batches fill in ~2-4 s). Do NOT add hidden env knobs for queue size.

### Pitfall 4: Process env visibility
`os.environ[...] = x` / `mock.patch.dict(os.environ, ...)` reach libc `getenv`, so Rust `std::env::var` sees them in-process via ctypes [VERIFIED: probe this session - set, read via libc getenv returned `b'hello'`, deleted returned `None`]. Native reads env once at exporter start, so patch the env before `start_metrics_server`.

### Pitfall 5: Counter start time
Native has no `_created`. Using "exporter start" for all series makes counts that accumulated before a late start look like a spike. Capture `start_unix_ns` when the `MetricsRegistry` is created (or first start) and use it as `startTimeUnixNano` for every counter/histogram point, never later than `timeUnixNano`.

### Pitfall 6: Drop counter vs. parity test expectations
Phase 9 tests assert exactly nine families (`NINE_FAMILIES`, tests/test_native_metrics_parity.py:19-29). The tenth family must exist **only after the exporter starts** (Python parity), so existing tests stay green. Hold it as `Option<Arc<AtomicU64>>` in `MetricsRegistry`, created on first start and retained after stop (Python's counter also persists in the manager).

### Pitfall 7: Hang risks on the exporter thread
DNS (`to_socket_addrs`), connect, write and read can each block. Use `connect_timeout`, `set_read_timeout`/`set_write_timeout`, and an overall per-request deadline (shrink the read timeout to remaining time each read). Stop is bounded by `is_finished` polling, so a stuck request cannot hang `stop_metrics_server` or `Drop`.

### Pitfall 8: Response splitting / log injection
Collector response text is untrusted: if logging `partialSuccess.errorMessage`, truncate (200) and replace control characters as `_sanitize` does (pipeline.py:213-218). Parsing `partialSuccess` is optional; status-based handling is mandatory.

## Code Examples

### Request skeleton (HTTP/1.1, std only)
```rust
// Source: mirrors pipeline.py OtlpHttpSender fixed headers; format style from engine.rs:2051
let head = format!(
    "POST {target} HTTP/1.1\r\nHost: {host_hdr}\r\nContent-Type: application/json\r\n\
     Content-Length: {len}\r\nConnection: close\r\nUser-Agent: postoffice-otel/1\r\n{user_headers}\r\n",
    len = payload.len()
);
// connect: for addr in (host, port).to_socket_addrs()? { TcpStream::connect_timeout(&addr, timeout) }
// then set_write_timeout / set_read_timeout; write_all(head); write_all(payload); read headers (<=64 KiB)
```
`Host` must include `:port` when not 80; bracket IPv6. Header names/values were pre-validated at config time (token names, no CR/LF) so no injection path exists.

### Payload fragment (must equal Python's shape)
```json
{"resourceMetrics":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"postoffice"}}]},
 "scopeMetrics":[{"scope":{"name":"postoffice"},"metrics":[
  {"name":"postoffice_messages_routed_total","sum":{"aggregationTemporality":2,"isMonotonic":true,
    "dataPoints":[{"attributes":[{"key":"source_broker","value":{"stringValue":"a"}}],
      "startTimeUnixNano":"1700000000000000000","timeUnixNano":"1700000060000000000","asDouble":3.0}]}},
  {"name":"postoffice_routing_duration_seconds","histogram":{"aggregationTemporality":2,"dataPoints":[
    {"attributes":[...],"startTimeUnixNano":"...","timeUnixNano":"...","count":"2","sum":0.3,
     "bucketCounts":["0","1",...],"explicitBounds":[0.005,0.01,...,10.0]}]}}]}]}]}
```

### Python-side OTLP shape differ (new, in `metrics_parity.py`)
Reduce a received request to `{name: (kind, is_monotonic, temporality, frozenset(frozenset(attr keys) per point), tuple(explicitBounds))}` and diff two such maps (kinds: `missing_in_native`, `missing_in_python`, `kind_mismatch`, `label_names_mismatch`, `bounds_mismatch`), comparing only families populated on both sides plus a `require_populated` list - the same convention as `diff_metric_shapes` (metrics_parity.py docstring). Resource attributes (`telemetry.sdk.language`) and values are never compared.

## State of the Art

| Old Approach | Current Approach | When Changed | Impact |
|--------------|------------------|--------------|--------|
| Per-signal ad-hoc exporters | One bounded queue + worker pattern, signal-agnostic (Python `pipeline.py`) | Phase 10 | Native `otlp.rs` should keep the queue/worker/HTTP pieces separable so Phases 12-13 can reuse them |

**Deprecated/outdated:** none relevant. OTLP spec retry rules confirm the retryable set (429/502/503/504) and `Retry-After` honoring, "All other 4xx and 5xx codes must not be retried" [CITED: https://opentelemetry.io/docs/specs/otlp/].

## Edge Budget Findings

- Baseline, HEAD, edge profile built this session with `cargo build --release --no-default-features --features edge`: `postoffice-worker` 714,080 B unstripped / **615,064 B stripped**; `libpostoffice.so` 1,097,776 B / **938,520 B stripped** [VERIFIED: built and `strip`ped this session]. (The persisted 2026-11-06 report shows 602,776 / 897,560 stripped; code has grown since - record a fresh baseline before changing code and compare against that.)
- Existing gates: idle RSS < 64 MB, loaded RSS < 128 MB, throughput >= 1000 msg/s (verify_edge_profile.py:44-46); `tests/test_edge_packaging.py:80-81` asserts stripped sizes < 4 MiB; PROJECT.md EDGE-01 states stripped worker < 1 MB. There is **no per-phase size-delta gate**.
- `postoffice-worker` only calls `converge_from_redis` and does not start a metrics server (bin/postoffice-worker.rs:45-53), so with LTO the exporter should be largely dead-stripped from the worker binary; growth shows mainly in `libpostoffice.so`.
- The loaded-workload child never starts the metrics server, so the current RSS gate would **not exercise** the exporter. Recommend: (a) add a stripped-size gate (worker < 1 MiB, and a delta cap vs the recorded baseline, e.g. +64 KB) to the script's `gates` and report; (b) in the child, optionally set `OTEL_EXPORTER_OTLP_ENDPOINT` to an unreachable loopback port and call `engine.start_metrics_server("127.0.0.1", 0)` so RSS is measured with the exporter running [ASSUMED - design suggestion]; (c) regenerate `docs/benchmarks/edge_profile_report.json` (per CONTEXT specifics). `test_persisted_benchmark_report_satisfies_edge_slos` reads that file, so keep keys additive.
- Memory ceiling of exporter: queue <= 16 MiB hard cap by bytes (typical batch is a few KB, so 2048 batches stay far below). The cap is not in D-05 but is what Python does; keeps edge RSS bounded regardless of cardinality.

## Runtime State Inventory
Not a rename/refactor phase - omitted.

## Assumptions Log

| # | Claim | Section | Risk if Wrong |
|---|-------|---------|---------------|
| A1 | Adding a byte cap (16 MiB) in addition to the 2048-batch cap matches intent of "same gate as Phase 10" | Parity Spec / Edge Budget | Low; user may prefer count-only |
| A2 | Native `telemetry.sdk.language` default should be `rust` (Python uses `python`) | Parity Spec | Low; dashboards keyed on it differ |
| A3 | Adding a stripped-size gate/delta cap to `verify_edge_profile.py` is acceptable scope | Edge Budget | Low; success criterion 2 says "size/memory budget" but no size gate exists today |
| A4 | Exercising the exporter inside the edge loaded child is worthwhile | Edge Budget | Low; extra measurement only |
| A5 | Equal-jitter backoff RNG can be a tiny xorshift seeded from `RandomState`/time (no `rand`) | Code design | Low |

## Open Questions

1. **Export when `metrics_port is None` under native**
   - Known: D-01 couples start/stop to the metrics server; Python wrapper skips its exporter whenever `native_engine` is set; the standalone `postoffice-worker` binary has no long-running loop or metrics server today.
   - Unclear: a native `PostOffice` without `metrics_port` would silently export nothing, contradicting success criterion 1 ("same OTEL_* settings").
   - Recommendation: implement `Engine::start_otlp_exporter`/`stop_otlp_exporter` as idempotent primitives, call them from `start_metrics_server`/`stop_metrics_server` (honors D-01), and ALSO add two argument-less C ABI functions (`po_engine_start_otlp_export`/`po_engine_stop_otlp_export`, lifecycle only, no config surface so D-04 holds) that `PostOffice._start_otel/_stop_otel` call under native when the metrics server is not running. Needs user confirmation since it adds ABI surface (and `PO_ABI_VERSION` stays 1 only if additive is considered compatible). If rejected: document the limitation in the user guide and add a test that pins it.
2. **Byte cap** - see A1.
3. **`telemetry.sdk.language`** - see A2.
4. **Backoff/test seams** - Rust `OtlpOptions { queue_maxlen, queue_max_bytes, backoff_initial, backoff_max }` (defaults 2048 / 16 MiB / 1 s / 60 s), crate-visible `Engine::start_otlp_exporter_with(cfg, opts)` for cargo tests only; not exposed via FFI.

## Environment Availability

| Dependency | Required By | Available | Version | Fallback |
|------------|------------|-----------|---------|----------|
| rustc / cargo | build + cargo tests | yes | 1.89.0 | - |
| `strip` | size measurement | yes | (binutils) | script falls back to unstripped |
| Python venv `.venv` | unittest suite | yes (per CLAUDE.md) | 3.12+ | - |
| Writable `TMPDIR` for rustc | builds | `/datanapps/tmp` NOT writable here | - | set `TMPDIR` to scratchpad/other writable dir |
| Loopback sockets | tests | yes | - | - |

**Missing with no fallback:** none.

## Validation Architecture

### Test Framework
| Property | Value |
|----------|-------|
| Framework | Python `unittest` (project standard) + Rust built-in `#[test]` (cargo, inline `mod tests`, as in engine.rs) |
| Config file | none (`Cargo.toml` for Rust) |
| Quick run command | `cd native/libpostoffice && TMPDIR=<writable> cargo test --release --lib otlp` and `PYTHONPATH=src .venv/bin/python -m unittest tests/test_native_otlp_export.py` |
| Full suite command | `cargo build --release --manifest-path native/libpostoffice/Cargo.toml && cargo test --release --manifest-path native/libpostoffice/Cargo.toml && PYTHONPATH=src .venv/bin/python -m unittest discover tests/` plus `python scripts/verify_edge_profile.py` |

### Phase Requirements -> Test Map
| Req ID | Behavior | Test Type | Automated Command | File Exists? |
|--------|----------|-----------|-------------------|-------------|
| OTEL-02 | Config parsing parity table (endpoint precedence, disabled, bad interval/timeout/port/userinfo/https/grpc, kv lists, headers) | Rust unit | `cargo test --release --lib otlp::tests::config` | Wave 0 (otlp.rs) |
| OTEL-02 | Encoder output is valid JSON (via `parse_json`) with names/kinds/temporality/bounds/int64-as-string as spec | Rust unit | `cargo test --release --lib otlp::tests::encode` | Wave 0 |
| OTEL-02 | Native payload shape == Python payload shape for identical traffic | Python integ | `unittest tests.test_native_otlp_export.ParityTests` (ShadowHarness traffic as in test_native_metrics_parity.py:174-260; Python via `MetricsExporter`, native via `start_metrics_server` with patched env; diff via new `diff_otlp_shapes`) | Wave 0 |
| OTEL-02 | Off by default: no OTEL env => no request, `/metrics` has exactly the nine families; `OTEL_SDK_DISABLED=true` and `https://` => no request, warning, server still works | Python integ | `unittest tests.test_native_otlp_export.OffByDefaultTests` | Wave 0 |
| OTEL-02 | `use_native_engine=True` starts no Python exporter | Python | existing `tests/test_otel_lifecycle.py::test_native_engine_skips_python_exporter` (keep green) | yes |
| OTEL-02/06 | Collector down / 500 / 503 / slow: `route` throughput >= 0.5x baseline (Phase 10's ratio), acks unaffected | Python integ | `unittest tests.test_native_otlp_export.OutageSafetyTests` | Wave 0 |
| OTEL-02/06 | Queue bounded drop-oldest + byte cap; drops counted; 4xx batch dropped+counted; 5xx/refused retried; recovery without restart; Retry-After honored; backoff capped 60 s | Rust unit (std fake collector, small options) | `cargo test --release --lib otlp::tests::pipeline` | Wave 0 |
| OTEL-02/06 | `postoffice_otel_dropped_total{signal="metrics"}` absent before start, `0.0` after start, rises when overflow (interval 1 ms, collector down) | Python integ | `unittest ...OutageSafetyTests.test_drop_counter_*` | Wave 0 |
| OTEL-02 | Stop is prompt (<= ~2 s) even with a `slow` collector; restart exports again; `Drop` joins | Python + Rust | `...LifecycleTests` | Wave 0 |
| OTEL-02 | No panic on hostile config / hostile responses (garbage status line, huge headers, no response, RST) | Rust unit | `cargo test --release --lib otlp::tests::hostile` | Wave 0 |
| OTEL-02 | No new deps; stripped-size and RSS budgets hold | script + git | `git diff --exit-code native/libpostoffice/Cargo.toml native/libpostoffice/Cargo.lock`; `python scripts/verify_edge_profile.py`; `tests/test_edge_packaging.py` | partly (size gate Wave 0) |

### Sampling Rate
- **Per task commit:** `cargo test --release --lib otlp` (Rust tasks) or the single new Python test module.
- **Per wave merge:** full cargo test + full unittest discover.
- **Phase gate:** full suite green + `verify_edge_profile.py` pass + report regenerated before `/gsd-verify-work`.

### Wave 0 Gaps
- [ ] `native/libpostoffice/src/otlp.rs` with inline test module (config, encode, pipeline, hostile)
- [ ] `tests/test_native_otlp_export.py` (parity, off-by-default, outage, lifecycle)
- [ ] `src/postoffice/metrics_parity.py` OTLP shape differ (+ its own unit tests)
- [ ] Size gate in `scripts/verify_edge_profile.py` and baseline recorded before first Rust change

## Security Domain

### Applicable ASVS Categories (level 1, `security_enforcement` on)

| ASVS Category | Applies | Standard Control |
|---------------|---------|-----------------|
| V2 Authentication | no (client only) | credentials only via `OTEL_EXPORTER_OTLP_HEADERS`; reject userinfo in URL |
| V3 Session Management | no | - |
| V4 Access Control | no | - |
| V5 Input Validation | yes | validate all env input (token header names, no CR/LF/control chars, reserved headers, limits 64 entries / 4096 chars, integer overflow, port range, scheme); treat collector responses as untrusted (read caps, sanitize logged text) |
| V6 Cryptography | yes (negative) | no TLS in native (D-02): `https://` disables export rather than downgrading to plaintext; docs steer to a local sidecar |
| V7 Error handling/logging | yes | never log header values, resource-attribute values, userinfo, path, query; log `scheme://host[:port]` only |

### Known Threat Patterns

| Pattern | STRIDE | Standard Mitigation |
|---------|--------|---------------------|
| Header/request injection via env values | Tampering | token-validate names, reject control chars in values, fixed headers non-overridable |
| Silent plaintext downgrade of an `https://` endpoint (credential/data exposure) | Information disclosure | refuse and warn; never connect |
| Secret leakage in logs | Information disclosure | redacted endpoint logging, position-only warnings |
| Malicious/slow collector (hang, huge response) | DoS | connect/read/write timeouts + total deadline, 64 KiB read cap, bounded stop, bounded queue (count + bytes) |
| Collector outage stalls routing | DoS | exporter-thread-only I/O; snapshot clone under short lock; no queue or socket on routing path |
| Unbounded label cardinality inflating payloads | DoS | existing `LabelGuard` caps (engine.rs:224-248); byte cap on queue |
| Panic across FFI | DoS | `catch_unwind` in worker; poison-tolerant locking |

## Sources

### Primary (HIGH confidence)
- Repo files read this session: `11-CONTEXT.md`, `10-CONTEXT.md`, `src/postoffice/otel/{config,metrics_bridge,pipeline,__init__}.py`, `src/postoffice/{app.py (300-380, 125-160),metrics.py (100-200),native.py (76-115,1070-1120),metrics_parity.py (1-80)}`, `native/libpostoffice/src/{engine.rs (215-515,1975-2080), lib.rs (1295-1360), json.rs (150-177), redis_sync.rs (1-60), bin/postoffice-worker.rs}`, `Cargo.toml`, `Cargo.lock`, `scripts/verify_edge_profile.py`, `tests/{fakes_otlp_collector,test_otel_lifecycle,test_native_metrics_parity,test_native_metrics_lifecycle,test_edge_packaging}.py`, `docs/user-guide/observability-and-dlq.md` (OTLP section), `docs/benchmarks/edge_profile_report.json`
- Local probes: edge build sizes; `JoinHandle::is_finished`; `os.environ` -> libc `getenv`
- https://opentelemetry.io/docs/specs/otlp/ - JSON encoding rules, retry/Retry-After, `/v1/metrics`

### Secondary / Tertiary
- None.

## Metadata

**Confidence breakdown:**
- Standard stack: HIGH - std-only, constrained by D-02/D-03
- Architecture: HIGH - mirrors a shipped, read-in-full Python implementation and existing Rust patterns
- Pitfalls: HIGH - derived from reading actual lifecycle/wiring code; Open Question 1 is a real gap needing a decision

**Research date:** 2026-11-18
**Valid until:** 2026-12-18 (stable; re-check only if Phase 10 Python behavior changes)
