# Phase 9: Native Metrics Parity - Research

**Researched:** 2026-11-11
**Domain:** Rust (std-only) Prometheus text rendering + ctypes FFI wiring + Python facade lifecycle + parity test
**Confidence:** HIGH (all findings come from reading in-repo source this session; no external packages involved)

<user_constraints>
## User Constraints (from CONTEXT.md)

### Locked Decisions
- **D-01:** `postoffice_routing_duration_seconds` uses the Prometheus default buckets (0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1.0, 2.5, 5.0, 7.5, 10.0, +Inf) in native, label `source_broker`, with `_bucket`/`_sum`/`_count` series, identical to Python. Python is not changed. — **Reversibility:** costly — bucket boundaries become part of dashboards and later OTLP histogram bounds.
- **D-02:** `postoffice_inflight_messages` in native is accepted-not-acked per `source_broker` (+1 on accept, -1 on ack/nack), the same definition as Python. Native ack/nack paths must update the gauge.
- **D-03:** With `use_native_engine=True`, the native metrics/health server starts in `PostOffice.start()` (not the constructor) when a metrics port is set. `set_metrics_port` moves the native server (restart on the new port/addr), `stop()` tears it down. The constructor stays free of side effects. Native replaces the Python metrics server when the native engine is on (single scrape target per worker).
- **D-04:** A standalone unit test renders Python and native `/metrics` after identical traffic and diffs metric names, types, and label sets. Shadow mode additionally asserts parity at runtime and flags divergence. The 71-vector conformance suite is not extended for this.

### Claude's Discretion
- Exact Rust data structures for the histogram/gauge, the FFI/`NativeEngine` surface for start/stop/move, and the shadow-hook wiring details.

### Deferred Ideas (OUT OF SCOPE)
- Latency-tuned sub-millisecond buckets for both engines (would need a deliberate dashboard migration).
- Running both Python and native servers on separate ports.
</user_constraints>

<phase_requirements>
## Phase Requirements

| ID | Description | Research Support |
|----|-------------|------------------|
| NMET-01 | Native `/metrics` renders `postoffice_sender_events_total` with same labels as Python | Native already records into `sender_events` (engine.rs:259, 327-333; call sites 1217, 1245) but `render_prometheus` (339-410) never emits it. Pure render fix; labels `category`,`source_broker` (alphabetical in native text). |
| NMET-02 | Native renders `postoffice_routing_duration_seconds` histogram + `postoffice_inflight_messages` gauge | Neither exists in `MetricsRegistry`. Need new state, timing wrapper around `EngineState::route`, render code. See Patterns 1-3. |
| NMET-03 | `PostOffice(use_native_engine=True)` starts native metrics/health server; `set_metrics_port` applies | Rust server + C ABI + `NativeEngine.start_metrics_server/stop_metrics_server` already exist; only `app.py` wiring is missing (`start()` L268-274, `stop()` L283-293, `set_metrics_port` L123-127). |
| NMET-04 | Conformance/shadow check asserts same metric names and label sets | New parser-based comparison helper + standalone unit test + `ShadowHarness` hook (shadow.py L104-325). |
</phase_requirements>

## Summary

Phase 9 is small, std-only Rust plus thin Python wiring. Native already records sender events and has a working TCP `/metrics` `/healthz` `/readyz` server with C ABI and ctypes wrappers; it just never renders `sender_events`, has no histogram or inflight gauge, and `PostOffice` never starts the server. No new crates or Python packages are needed (`native/libpostoffice/Cargo.toml` has no `[dependencies]`).

Three findings change the planning and need attention:

1. **Native has no real in-flight lifecycle.** `EngineState::route` (engine.rs:1188-1539) is synchronous and returns `acked`/`nacked`/`requeue` in the same call. Every return path sets either acked or nacked (verified: firewall Drop->acked, Reject->nacked; unroutable; fan-out). There is no limiter and no host-side confirm call in native. Meanwhile the scrape thread and `po_engine_route` both take `state.lock()` (lib.rs ~1287; engine.rs:1913, 1921), so a gauge held inside the state mutex can never be observed non-zero by a scrape. Python's gauge is itself only populated for sources with an inflight limit (`set_inflight_source` is only called from `Router.set_inflight_limit`, router.py:363-378); otherwise the series is absent. See Open Question 1.
2. **Python's `generate_latest` output contains `_created` gauge families** (`postoffice_routing_duration_seconds_created`, `postoffice_sender_events_created`, ...; verified by running `MetricsManager` this session). Native will not emit them. The parity comparison must normalize/ignore `*_created` families, otherwise NMET-04 fails on the shipped build.
3. **`libpostoffice.so` is loaded from a pre-built `native/libpostoffice/target/release/libpostoffice.so`; `get_libpostoffice()` only runs `cargo build` when the file is missing** (native.py ~L70-95). After editing Rust, Python tests silently run against the stale .so. Plans must include an explicit `cargo build --release --manifest-path native/libpostoffice/Cargo.toml` before any Python-side verification.

**Primary recommendation:** Add `inflight` + `routing_duration` state to `MetricsRegistry`, time `route()` via an `Instant`-based wrapper, render all missing families with the exact Python text shape (`{:?}` float formatting, hard-coded `le` strings), wire `PostOffice.start/stop/set_metrics_port` to `NativeEngine.start_metrics_server/stop_metrics_server`, and add a text-exposition parser helper (in `src/postoffice/`, reused by test and `ShadowHarness`) that compares family name, type, and per-sample label-name sets while ignoring `*_created`.

## Architectural Responsibility Map

| Capability | Primary Tier | Secondary Tier | Rationale |
|------------|-------------|----------------|-----------|
| Metric state (counters/histogram/gauge) | Native core (`engine.rs` `MetricsRegistry`) | — | Native engine owns its own registry; Python registry untouched (D-01). |
| Prometheus text rendering | Native core (`render_prometheus`) | — | Hand-rendered, no deps. |
| HTTP scrape server | Native core (`Engine::start_metrics_server`) | C ABI (`lib.rs`) | Already implemented; reuse. |
| Server lifecycle (start/stop/move) | Python facade (`PostOffice`) | `NativeEngine` ctypes wrapper | D-03: facade owns lifecycle, constructor side-effect free. |
| Parity check | Python test + `src/postoffice/shadow.py` helper | — | D-04. |

## Standard Stack

### Core
| Library | Version | Purpose | Why Standard |
|---------|---------|---------|--------------|
| Rust std only | rustc/cargo 1.89.0 on this host [VERIFIED: `cargo --version`] | Histogram, gauge, render, `std::time::Instant` | Project constraint: no new Rust deps (STATE.md: OTEL-02 constraint, edge budget). |
| `prometheus_client` | already in repo | Python reference output for diffing | Existing Python engine. |
| `unittest` + `ctypes` | stdlib | Tests / FFI | Project convention (CLAUDE.md). |

### Alternatives Considered
| Instead of | Could Use | Tradeoff |
|------------|-----------|----------|
| Hand-rendered text | `prometheus` Rust crate | Violates no-new-deps constraint and edge size budget. Rejected. |
| `prometheus_client.parser.text_string_to_metric_families` for parsing | hand-rolled regex parser | The prometheus_client parser handles escaping/`le`; prefer it for Python-side parsing of both outputs (it is already a project dependency). It folds counters to family name without `_total`, which is fine if applied to both sides. [ASSUMED] — verify behavior on native output (`1.0` formatting, label ordering) in Wave 0 before relying on it. |

**Installation:** none. Rebuild native after Rust edits:
```bash
cargo build --release --manifest-path /home/bill/src/meso/PostOffice/native/libpostoffice/Cargo.toml
```

## Package Legitimacy Audit

No external packages are installed or added by this phase. Audit not applicable.

**Packages removed due to [SLOP] verdict:** none
**Packages flagged as suspicious [SUS]:** none

## Architecture Patterns

### System Architecture Diagram

```
 host caller ──route_native()──► NativeEngine.route ──ctypes──► po_engine_route
                                                                   │ lock(state)
                                                                   ▼
                                   EngineState::route  ◄── wrapper: Instant start
                                    │  firewall → trie → fan-out → DLQ
                                    │  records: routed/errors/dlq/ingress/sender_events
                                    ▼
                          wrapper end: observe duration(source_broker), inflight +1/-1
                                    │
                                    ▼
                       MetricsRegistry (counters, histogram, inflight)
                                    ▲
 Prometheus ──GET /metrics──► Engine::start_metrics_server thread ──lock(state)──► render_prometheus()
 k8s probe  ──GET /healthz|/readyz──► same thread

 PostOffice.start()  ──► NativeEngine.start_metrics_server(addr, port) ──► po_engine_start_metrics_server
 PostOffice.set_metrics_port() ─► (running?) stop + start on new port/addr
 PostOffice.stop()   ──► NativeEngine.stop_metrics_server()

 Parity: same traffic ─► Python MetricsManager.get_metrics_text()  ┐
                      └► NativeEngine.metrics_text()               ┴► parse ► diff(name,type,label-name sets) ► test / ShadowHarness
```

### Recommended Project Structure
```
native/libpostoffice/src/engine.rs   # MetricsRegistry (+histogram, +inflight), render_prometheus, route wrapper
src/postoffice/app.py                # start/stop/set_metrics_port native branches
src/postoffice/metrics.py or new src/postoffice/metrics_parity.py  # parse + diff helper (reused by shadow.py)
src/postoffice/shadow.py             # ShadowHarness: metrics parity diff in step()/run_soak
tests/test_native_metrics_parity.py  # new standalone test (D-04)
docs/user-guide/observability-and-dlq.md  # document native parity + server lifecycle
```

### Pattern 1: Histogram state and render (D-01)
**What:** Per-`source_broker` struct `{ bucket_counts: [u64; 15], sum: f64, count: u64 }` in a `BTreeMap<String, Hist>`; observe with inclusive upper bound (`v <= bound`), render cumulative counts.
**Reference output shape** [VERIFIED: ran `MetricsManager` this session]:
```
# HELP postoffice_routing_duration_seconds Time taken in seconds to route a message from ingress to egress dispatch
# TYPE postoffice_routing_duration_seconds histogram
postoffice_routing_duration_seconds_bucket{le="0.005",source_broker="a"} 1.0
... le="0.01","0.025","0.05","0.075","0.1","0.25","0.5","0.75","1.0","2.5","5.0","7.5","10.0","+Inf"
postoffice_routing_duration_seconds_count{source_broker="a"} 1.0
postoffice_routing_duration_seconds_sum{source_broker="a"} 0.003
```
Label order: `le` first alphabetically then `source_broker` (matches native's alphabetical convention). Use constant `le` strings (do not format floats) and `{:?}` (or explicit `.0` guarantee) for `_sum` so `1.0` is not rendered as `1`. Bucket/count values use `{}.0` like the existing counters. `+Inf` bucket must equal `_count`.
**Source of bounds:** D-01 list above, verbatim.

### Pattern 2: Timing in the route wrapper
`EngineState::route` has many early returns (firewall block 1222, unroutable 1265-1316, no-active-routes 1332, normal end 1529). Python observes duration on all of these (router.py:508, 622, 659, 867). Do not instrument each return. Rename the existing body to `route_inner`, make `route` a thin wrapper: `let t = Instant::now(); inflight_begin(sb); let out = self.route_inner(...); observe(sb, t.elapsed().as_secs_f64()); inflight_end(sb); out`. Do **not** use the `now_sec` argument for timing: it is caller-supplied (tests/shadow pass synthetic clocks).
Apply the existing `label("source_broker", ...)` guard to histogram and gauge keys so the cardinality cap behaves like counters (Python guards these via `LabelGuard`, metrics.py `_label`).

### Pattern 3: Inflight gauge (D-02) — see Open Question 1
Recommended minimal design: `inflight: BTreeMap<String, i64>` in `MetricsRegistry` with `pub fn inflight_begin(&mut self, sb)` / `inflight_end(&mut self, sb)` (saturating at 0), called by the route wrapper (accept = entry, ack/nack = every exit, since every outcome sets acked or nacked). Render `# TYPE postoffice_inflight_messages gauge` with `{source_broker="x"} N.0`; emit a series (value 0.0) for every source ever accepted so the idle value is observable. HELP text: `Messages accepted from a source and not yet acknowledged or negatively acknowledged` (verbatim from metrics.py).
Verify rise/return deterministically in a Rust `#[cfg(test)]` unit test by calling `inflight_begin`, rendering, `inflight_end`, rendering (a scrape cannot observe the mid-route value because of the state mutex).

### Pattern 4: Lifecycle wiring (D-03)
```python
# app.py (sketch; names verified against native.py:1103-1116)
def start(self):
    self.is_running = True
    if self.metrics_port is not None:
        if self.native_engine is not None:
            self._native_metrics_port = self.native_engine.start_metrics_server(
                self.metrics_addr, self.metrics_port)   # returns bound port; port 0 allowed
        else:
            self.router.metrics.start_server(self.metrics_port, addr=self.metrics_addr)
    ...
def set_metrics_port(self, port, addr=None):
    self.metrics_port = port
    if addr is not None: self.metrics_addr = addr
    if self.native_engine is not None and self.is_running:
        self.native_engine.stop_metrics_server()
        if port is not None:
            self._native_metrics_port = self.native_engine.start_metrics_server(self.metrics_addr, port)
        else: self._native_metrics_port = None
def stop(self):
    self.router.metrics.stop_server()          # harmless no-op if never started
    if self.native_engine is not None:
        self.native_engine.stop_metrics_server()
```
Notes: `Engine::start_metrics_server` already calls `stop_metrics_server()` first (engine.rs:1876), so restart-in-place is safe; `NativeEngine.stop_metrics_server` ignores the return code and is idempotent (stop joins `server_thread.take()`). Python `set_metrics_port` today only stores the value (no restart); keep Python behaviour unchanged. Expose the bound port (e.g. `native_metrics_port` property) so tests can use port 0. `reset()` calls `stop()` (app.py:301) so it already tears the native server down; `start()` after `reset()` restarts it.
Bind errors: ctypes wrapper raises `RuntimeError` on non-OK (native.py:1111-1112). Python's `start_server` would raise `OSError` on bind failure; decide consistent behaviour in plan (recommend: let `RuntimeError` propagate from `start()` is NOT consistent with the current best-effort log-and-continue style for broker connect; at minimum cover with a test).

### Anti-Patterns to Avoid
- **Instrumenting every `return` in `route`:** misses paths; use a wrapper.
- **Using `now_sec` for duration:** synthetic clocks in tests/shadow make durations meaningless/negative.
- **Starting the server in `PostOffice.__init__`:** violates D-03.
- **Comparing raw text Python vs native:** `_created` families, family ordering, value formatting and timing values differ by design.
- **Extending the 71-vector conformance suite:** explicitly out per D-04.

## Don't Hand-Roll

| Problem | Don't Build | Use Instead | Why |
|---------|-------------|-------------|-----|
| Python-side exposition parsing in the parity helper | A regex parser from scratch | `prometheus_client.parser.text_string_to_metric_families` (verify on native output) | Handles quoting/escapes/`le`. [ASSUMED: behaviour on native text, confirm in Wave 0] |
| Native HTTP server | A second server | Existing `Engine::start_metrics_server` + C ABI + ctypes wrappers | Already shipped and tested (test_phase3_native_worker_core.py:349-363, test_phase4_operational_parity.py). |
| Label cardinality cap | New guard logic | `MetricsRegistry::label("source_broker", ..)` (engine.rs:278-285) | Same "other" overflow semantics as Python `LabelGuard`. |
| Rust Prometheus/OTel crates | any | std only | Project constraint (no new Rust deps; edge size budget). |

## Runtime State Inventory

Not a rename/refactor/migration phase. Omitted. (Related: the `.so` build artifact is stale after Rust edits — see Pitfall 1.)

## Common Pitfalls

### Pitfall 1: Stale `libpostoffice.so`
**What goes wrong:** Python tests pass/fail against the old library after Rust changes.
**Why:** `get_libpostoffice()` builds only if `target/release/libpostoffice.so` is absent; the file currently exists (built Nov 11, engine.rs last modified Nov 7). `target/` is git-ignored [VERIFIED: `git check-ignore`].
**How to avoid:** Every plan task that changes Rust runs `cargo build --release --manifest-path ...` before `unittest`; the new parity test should also assert on `po_abi_version`-independent behaviour (e.g. presence of `postoffice_routing_duration_seconds` in `metrics_text()`), failing loudly with "rebuild libpostoffice" hint.
**Warning signs:** `metrics_text()` lacks new families despite correct Rust source.

### Pitfall 2: `_created` families break parity
**What goes wrong:** Python emits `postoffice_*_created` gauge families (verified output above); native does not.
**How to avoid:** Normalize by dropping families whose name ends in `_created` on the Python side (do not add them to native). Document in the helper docstring.

### Pitfall 3: Python inflight series is absent without a limiter
**What goes wrong:** A test that expects the same label *set* for `postoffice_inflight_messages` fails because Python emits no series unless `Router.set_inflight_limit(source, ...)` was called (router.py:363-378).
**How to avoid:** In the parity scenario, call `router.set_inflight_limit` on each source broker on the Python side; in the diff rule, compare label-name sets only for families populated on both sides and always compare name+type. Make the "families with zero samples" case explicit in the helper (report as `unobserved`, fail only if the scenario was expected to populate it).

### Pitfall 4: Float formatting
Rust `format!("{}", 1.0_f64)` prints `1`; Python prints `1.0`. Counters in native use `{}.0` on integers; for `_sum` use `{:?}`. Both are valid for Prometheus parsers, but any textual diffing/regex in tests must tolerate it. Very small sums print as `1e-7` under `{:?}`; accepted by parsers.

### Pitfall 5: Scrape serialisation and server limits
Scrape thread locks the whole `EngineState` mutex while rendering (engine.rs:1921), blocking routing during render, and the accept loop is single-threaded with a single 1024-byte read and 500 ms timeouts (1895-1898). Adequate for Phase 9; don't add work under the lock (render only, no I/O). Also `/readyz` on native always returns `ready:true` (engine.rs:1912-1919) vs Python's probe-driven readiness — pre-existing, out of scope; do not "fix" silently.

### Pitfall 6: Replacing the Python server hides Python-router metrics
With `use_native_engine=True`, plugin-driven traffic still flows through the Python `Router` (`add_broker` registers Python clients; only `route_native` hits the native engine). D-03 says native replaces the Python server, so the scraped endpoint reflects native-routed traffic only. Honour D-03 but document it in `observability-and-dlq.md`; flagged as Open Question 2.

### Pitfall 7: Roadmap wording vs D-03
ROADMAP SC3 says "Constructing `PostOffice(use_native_engine=True)` brings up the native metrics/health server"; D-03 (locked, later) says it starts in `start()`. Plan/tests/verification must follow D-03 (server up after `start()`, not after construction).

### Pitfall 8: Docs drift
`docs/user-guide/observability-and-dlq.md` lists `postoffice_circuit_breaker_state`, which is not defined in `metrics.py` (verified by reading the file). `docs/user-guide/README.md:200` mentions `POSTOFFICE_NATIVE_ENGINE=1` but `app.py` only honours the `use_native_engine` argument. Note when updating docs; don't expand scope.

## Code Examples

### Rust unit test skeleton (hermetic, no sockets)
```rust
// in engine.rs #[cfg(test)] mod tests
#[test]
fn test_render_includes_sender_events_duration_inflight() {
    let mut m = MetricsRegistry::new(100);
    m.record_sender_event("a", "oversize");
    m.observe_duration("a", 0.003);   // new
    m.inflight_begin("a");            // new
    let t = m.render_prometheus();
    assert!(t.contains("# TYPE postoffice_sender_events_total counter"));
    assert!(t.contains("postoffice_sender_events_total{category=\"oversize\",source_broker=\"a\"} 1.0"));
    assert!(t.contains("# TYPE postoffice_routing_duration_seconds histogram"));
    assert!(t.contains("postoffice_routing_duration_seconds_bucket{le=\"+Inf\",source_broker=\"a\"} 1.0"));
    assert!(t.contains("postoffice_routing_duration_seconds_count{source_broker=\"a\"} 1.0"));
    assert!(t.contains("postoffice_inflight_messages{source_broker=\"a\"} 1.0"));
    m.inflight_end("a");
    assert!(m.render_prometheus().contains("postoffice_inflight_messages{source_broker=\"a\"} 0.0"));
}
```
(`observe_duration`, `inflight_begin`, `inflight_end` are proposed names — Claude's-discretion.)

### Parity helper contract (Python)
```python
def metric_shape(text: str) -> dict[str, tuple[str, frozenset[frozenset[str]]]]:
    """family -> (type, set of label-name sets); drops *_created; normalises histogram
    _bucket/_sum/_count samples under the base family and removes 'le' from label-name sets."""
def diff_metric_shapes(py_text: str, native_text: str) -> list[str]:
    """Human-readable diffs: missing family, type mismatch, label-name mismatch."""
```
Scenario for the standalone test: identical traffic through `Router` (Python, with `set_inflight_limit` on sources) and `NativeEngine` (or `ShadowHarness`): normal route, error route (`fail_publish`/`egress_failures`), unroutable, ingress firewall block with a category (sender event), DLQ publish. Compare all nine families' names/types; label sets for families populated on both sides. `postoffice_control_events_total` can be name/type only unless driven via `apply_event`.

### Shadow hook
`ShadowHarness` already owns `self.py_router.metrics` (Router → `MetricsManager`) and `self.native` (`NativeEngine.metrics_text()`). Add `metrics_diffs()` returning `diff_metric_shapes(...)`, and fold results into `ShadowReport` (e.g. as `ShadowDiff(idx, "metrics", ...)` appended at the end of `run_soak`, so `is_clean` flips on divergence). Caveat: `_init_engines()` re-creates both on `clear_state` (shadow.py ~L117-124), so evaluate parity after the soak, not across a clear.

## State of the Art

| Old | Current | Impact |
|-----|---------|--------|
| Native `/metrics` renders 6 families (routed, errors, dlq, dlq_refused, ingress, control_events) | Add sender_events counter, duration histogram, inflight gauge → 9 families = Python's set | Python families defined in metrics.py L99-172: messages_routed, routing_errors, routing_duration, dlq_messages, ingress, sender_events, inflight, control_events, dlq_refused. |

## Assumptions Log

| # | Claim | Section | Risk if Wrong |
|---|-------|---------|---------------|
| A1 | `prometheus_client.parser.text_string_to_metric_families` parses native text unchanged and is a suitable base for the parity helper | Don't Hand-Roll | Minor; fall back to small custom parser |
| A2 | Route wrapper cost (an `Instant::now()` pair + two map updates) is negligible versus the edge throughput gate (`scripts/verify_edge_profile.py` THROUGHPUT_MIN_MSG_PER_SEC) | Pattern 2 | Edge throughput gate regresses; run `verify_edge_profile.py` after the change |
| A3 | Route-scoped inflight (+1 at entry, -1 at exit) satisfies D-02/SC2 for native | Pattern 3 / Open Q1 | Gauge always reads 0 in scrapes; user may want host-confirmed semantics |
| A4 | Bind failure on native should surface as an exception from `PostOffice.start()` | Pattern 4 | Behaviour mismatch with Python server on bind failure |

## Open Questions

1. **What does "in flight" mean for native, given `route()` is synchronous?**
   - Known: no native limiter/lease/confirm exists; Python's gauge reflects `InflightLimiter` leases only for limited sources, held until the host's ack/nack callback.
   - Unclear: whether SC2 ("rises while messages are in flight and returns to idle once drained") requires scrape-observable non-zero values.
   - Recommendation: implement route-scoped accounting (Pattern 3) with deterministic Rust-level rise/return test, plus a Python test that the series exists and is 0.0 at idle. Ask the user to confirm (A3) before planning if host-confirmed semantics (new ABI `inflight_begin/confirm`) are wanted; that would be a larger, riskier change (callers that never confirm would leak the gauge).
2. **Python-router traffic visibility when native replaces the Python server (D-03).**
   - Recommendation: keep D-03; document that the native scrape covers `route_native` traffic. No code to bridge Python-router metrics in this phase.
3. **Bind failure behaviour in `PostOffice.start()`** (A4) — recommend raise, with a test; planner to confirm.

## Environment Availability

| Dependency | Required By | Available | Version | Fallback |
|------------|------------|-----------|---------|----------|
| cargo / rustc | Rust changes, `cargo test` | ✓ | 1.89.0 [VERIFIED: `cargo --version`] | — |
| Pre-built `.so` | Python tests | ✓ (stale after edits) | `native/libpostoffice/target/release/libpostoffice.so` | rebuild |
| `.venv` Python 3.12+ | tests | ✓ (per CLAUDE.md; used this session) | — | — |
| Network / brokers | — | not needed (hermetic) | — | — |

`cargo test --release --lib` ran offline this session: 3 passed (no crates to fetch).

## Validation Architecture

### Test Framework
| Property | Value |
|----------|-------|
| Framework | Python `unittest` (stdlib) + Rust `cargo test` (std) |
| Config file | none |
| Quick run command | `PYTHONPATH=src .venv/bin/python -m unittest tests/test_native_metrics_parity.py` |
| Full suite command | `PYTHONPATH=src .venv/bin/python -m unittest discover tests/` and `cargo test --release --lib --manifest-path native/libpostoffice/Cargo.toml` |

### Phase Requirements → Test Map
| Req ID | Behavior | Test Type | Automated Command | File Exists? |
|--------|----------|-----------|-------------------|-------------|
| NMET-01 | sender_events rendered with `category`,`source_broker` | Rust unit + py | `cargo test --release --lib` / parity test | ❌ Wave 0 |
| NMET-02 | histogram bucket/sum/count + inflight gauge render, return to 0 | Rust unit + py via `metrics_text()` and HTTP scrape | as above | ❌ Wave 0 |
| NMET-03 | `start()` brings up native server (port 0 OK), `set_metrics_port` moves it, `stop()` closes it (connection refused) | py unit using `urllib` on 127.0.0.1 | `unittest tests/test_native_metrics_parity.py` | ❌ Wave 0 |
| NMET-04 | Python vs native shape diff passes; deliberately mutated native text fails; ShadowHarness reports divergence | py unit | same | ❌ Wave 0 |

### Sampling Rate
- **Per task commit:** rebuild `.so`, quick run command above.
- **Per wave merge:** full Python suite + `cargo test`.
- **Phase gate:** full suite green (baseline 616 Python tests, 8 Rust tests per STATE.md; `cargo test --lib` printed 3 passed this session — lib-only subset) plus `scripts/verify_edge_profile.py` still passing.

### Wave 0 Gaps
- [ ] `tests/test_native_metrics_parity.py` — NMET-01..04
- [ ] Rust unit tests in `engine.rs` `mod tests`
- [ ] Parity helper module (`diff_metric_shapes`) with a negative test (mutated text must fail)
- [ ] Extend `tests/test_phase4_operational_parity.py`/`test_phase3_native_worker_core.py` only if existing asserts conflict with new output (they assert `postoffice_messages_routed_total` presence only — compatible)

## Security Domain

### Applicable ASVS Categories
| ASVS Category | Applies | Standard Control |
|---------------|---------|-----------------|
| V2/V3 Auth/Session | no | `/metrics` is unauthenticated by design; default bind `127.0.0.1` (`metrics_addr`). Keep loopback default; widening remains explicit (app.py `set_metrics_port` docstring). |
| V4 Access Control | no | — |
| V5 Input Validation | yes | Label values are escaped with `escape_str_inner`; apply it to every new label value (`source_broker`, `category`). Request line parsing already bounded to 1024 bytes. |
| V6 Cryptography | no | — |

### Known Threat Patterns
| Pattern | STRIDE | Mitigation |
|---------|--------|------------|
| Label cardinality explosion via hostile `source_broker` | DoS | Reuse `MetricsRegistry::label` guard for histogram and gauge keys (cap `max_label_values`, overflow `other`). |
| Label/exposition injection (quotes/newlines in broker/category) | Tampering | `escape_str_inner` on all label values; add a test with `"` and `\n` in a broker name. |
| Scrape thread holding state lock while slow client stalls | DoS | Render under lock into a `String`, release lock before socket write (currently `guard` lives until end of the branch tuple; verify it is dropped before `write_all` — engine.rs:1921-1933, `guard` is scoped to the else block). |
| Exposure of metrics on non-loopback | Info disclosure | Default `127.0.0.1`; do not change. |

## Sources

### Primary (HIGH confidence — read this session)
- `/home/bill/src/meso/PostOffice/native/libpostoffice/src/engine.rs` — L215-411 (MetricsRegistry/render), L1188-1565 (route), L1860-1958 (Engine/server)
- `/home/bill/src/meso/PostOffice/native/libpostoffice/src/lib.rs` — L1250-1345 (`po_engine_route`, metrics text/server ABI)
- `/home/bill/src/meso/PostOffice/src/postoffice/metrics.py` — full file (metric names, labels, HELP text)
- `/home/bill/src/meso/PostOffice/src/postoffice/app.py` — full file
- `/home/bill/src/meso/PostOffice/src/postoffice/native.py` — NativeEngine L983-1132, loader L60-95
- `/home/bill/src/meso/PostOffice/src/postoffice/shadow.py` L90-325; `router.py` L340-380, L440-600
- `tests/test_phase4_operational_parity.py`, `tests/test_phase3_native_worker_core.py` L330-365
- Executed `MetricsManager.get_metrics_text()` and `cargo test --release --lib` this session.

### Secondary / Tertiary
- None; no external sources were needed.

## Project Constraints (from CLAUDE.md)
- `PYTHONPATH=src`, run tests with `.venv/bin/python -m unittest discover tests/`; Python 3.12+.
- Hermetic unit tests: no external brokers (loopback HTTP to the in-process server is the established pattern).
- TDD: write failing tests first (Red-Green-Refactor); verify with the full suite before claiming completion.
- Conventions: `snake_case` modules, `_snake_case` helpers, double-quoted strings, type hints on public APIs, logging via `logger`.
- GSD workflow: changes go through GSD commands; atomic commits; no secrets/temp files; keep `.planning/STATE.md` in sync.
- No new dependencies beyond `paho-mqtt`, `pika`, `confluent-kafka`, `redis` (Python) and zero Rust crates (STATE.md/OTEL-02 constraint).

## Metadata

**Confidence breakdown:**
- Standard stack: HIGH — std-only, verified Cargo.toml has no dependencies
- Architecture: HIGH — all touched code read directly
- Pitfalls: HIGH for 1-4, 6-8 (observed); MEDIUM for Open Question 1 (semantic decision)

**Research date:** 2026-11-11
**Valid until:** 2026-12-11 (stable, internal code)
