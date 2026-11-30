---
phase: 12-distributed-tracing-context-propagation
plan: 01
subsystem: observability
tags: [otel, tracing, w3c-trace-context, otlp-http-json, kafka, router]
requires:
  - phase: 10-python-otlp-metrics-export-safety-gates
    provides: BoundedExportQueue, OtlpHttpSender, ExportWorker, OtelConfig, FakeOtlpCollector
provides:
  - otel/tracing.py (C6 API: parse/format traceparent, tracestate check, Tracer, IngressScope, EgressSpan, carrier helpers, active_tracer)
  - otel/trace_export.py (SpanRing, encode_trace_batch, TraceExporter with from_env)
  - OtelConfig.from_env(signal="traces") with sampler_ratio and flush_interval_ms
  - PostOffice tracing lifecycle (_start_tracing/_stop_tracing, Router.tracer)
  - Kafka adapter trace_headers extract/inject
  - shared test helpers flatten_spans / find_span / span_attr_map
affects: [12-02, 12-03, 12-04, 12-05, 12-06, 12-07, 12-08]
tech-stack:
  added: []
  patterns:
    - "Tracer wraps publish callbacks last, immediately before target_obj.publish, so the circuit-breaker DLQ fallback still sees the original on_error"
    - "Router._route pops trace_headers, builds an IngressScope and delegates to the unchanged body in _route_core"
    - "Metrics-only test fixtures opt out of traces with OTEL_TRACES_EXPORTER=none via env_with"
key-files:
  created:
    - src/postoffice/otel/tracing.py
    - src/postoffice/otel/trace_export.py
    - tests/test_trace_tracer.py
    - tests/test_otel_trace_lifecycle.py
  modified:
    - src/postoffice/otel/config.py
    - src/postoffice/router.py
    - src/postoffice/app.py
    - src/postoffice/metrics.py
    - src/postoffice/registry.py
    - src/postoffice/plugins/kafka_client.py
    - tests/fakes_otlp_collector.py
    - tests/native_otlp_helpers.py
    - tests/test_otel_lifecycle.py
    - tests/test_otel_config.py
key-decisions:
  - "Unknown OTEL_TRACES_SAMPLER fails closed (warn once, tracing off), deliberately deviating from RESEARCH A4"
  - "ClientRegistry.create_client now records client.protocol_name (C3 assumed it existed; it did not)"
  - "TraceExporter produce() drains the ring in 512-span chunks and offers all but the last directly to the queue so a busy ring is not throttled to 512 spans per flush interval"
requirements-completed: [OTEL-03, OTEL-04]
duration: 40min
completed: 2026-11-29
status: complete
actuals:
  tokens: 16800
  tasks: 3
  commits: 3
plan_head_before: 4992e3a03c1599713ecbbf05c2c1a9a1d1bdfd40
plan_head_after: 55fe1ef1f2138b4e06649766ff5b89eb5f5b31c1
commits: 3
---

# Phase 12 Plan 01: Python tracer slice Summary

A Kafka message carrying a W3C `traceparent` routed by the Python Router to a Kafka target now yields a connected ingress (CONSUMER) / route (INTERNAL) / egress (PRODUCER) trace at an OTLP/HTTP JSON collector, and the outgoing record carries a lowercase child `traceparent` whose parent-id is the egress span-id. Tracing is off and inert by default.

## Tasks

| Task | Name | Commit |
|------|------|--------|
| 1 | End-to-end Kafka-to-Kafka trace continuation (tracer slice) | 20630b3 |
| 2 | Traces configuration, TraceExporter.from_env, PostOffice lifecycle | 062d48a |
| 3 | Keep Phase 10/11 metrics suites metrics-only; dropped-family HELP | 55fe1ef |

## What was built

- `otel/tracing.py`: strict `parse_traceparent` (all C4 rules), `valid_tracestate`, `messaging_system`, `carrier_from_pairs`/`carrier_from_mapping`, `active_tracer` (`isinstance` check, so `MagicMock` routers are inert), `Span` with a per-span attribute whitelist, `Tracer`, `IngressScope` (`begin_route`, `mark`, `block`, `finish`, `start_egress`) and `EgressSpan` (`headers`, `wrap_confirm`, `wrap_error`, idempotent `end_ok`/`fail`). The C4 parent-based sampler is implemented; unsampled messages create no spans but still propagate a flag `00` traceparent. Every public method degrades to a no-op on `Exception`.
- `otel/trace_export.py`: lock-protected drop-oldest `SpanRing` (2048), `encode_trace_batch` (C8 shape, at most 512 spans), `TraceExporter` on the unchanged Phase 10 pipeline, with `from_env`. Drops are counted in `postoffice_otel_dropped_total{signal="traces"}`.
- `Router`: `tracer = None`; `_route` pops `trace_headers`, creates the scope and delegates to `_route_core` (old body not re-indented); `begin_route()` after the firewall; egress started immediately before `target_obj.publish` and after the circuit-breaker block; `egress.fail("publish_failure")` in the publish exception branch.
- `KafkaClient`: reads `msg.headers()` only when `active_tracer(router)` is set; `publish` injects only `traceparent`/`tracestate` as bytes and never forwards `trace_headers` to the producer.
- `OtelConfig.from_env(signal="traces")`: full C5 matrix, sampler ratio, `OTEL_BSP_SCHEDULE_DELAY`; metrics result unchanged.
- `PostOffice._start_tracing/_stop_tracing`: idempotent, never raises, tracer detached before the exporter stops, also starts under the native engine (planning D-10).
- Test fixtures: `env_with` helpers add `OTEL_TRACES_EXPORTER=none` for metrics-only fixtures; two tests pin the new default and the opt-out; dropped-family HELP now "Telemetry export items (batches or spans) dropped before delivery, by signal".

## Verification

- Full suite `PYTHONPATH=src python -m unittest discover tests/`: 929 tests, OK (baseline 894).
- `tests/test_trace_tracer.py`: 5 tests; `tests/test_otel_trace_lifecycle.py`: 28 tests.
- No existing assertion line was removed or edited (`git diff -U0 ... | grep -c '^-.*assert'` is 0). `requirements.txt` untouched.
- The worktree has no `.venv`; the main checkout interpreter `/home/bill/src/meso/PostOffice/.venv/bin/python` was used with the worktree `PYTHONPATH=src`.

## Deviations from Plan

### Auto-fixed Issues

**1. [Rule 3 - Blocking] `protocol_name` was never set on clients**
- **Found during:** Task 1
- **Issue:** C3/C6 say Python reads `client.protocol_name` "set by `ClientRegistry.create_client`", but no code set it, so `messaging.system` would always be `unknown`.
- **Fix:** `ClientRegistry.create_client` now assigns `client.protocol_name = protocol_name` (guarded).
- **Files modified:** `src/postoffice/registry.py`
- **Commit:** 20630b3

**2. [Design note] Intermediate red commit**
- Commit 062d48a (Task 2) leaves 13 Phase 10/11 assertions failing until the fixture opt-out of Task 3 (55fe1ef) lands; the plan orders them this way. The final state is green.

**3. [Design note] Multi-chunk drain**
- `TraceExporter` produces more than one 512-span payload per flush when the ring is deeper, by offering earlier chunks straight to the existing queue; `ExportWorker`/`pipeline.py` are unchanged.

## Deferred to sibling plans (by design)

Firewall `block`, unroutable/filtered `mark`, schema-failure, unregistered-target and circuit-open egress spans are implemented in the tracer API but not yet wired in `Router` (plan 12-03); other carriers (plan 12-04).

## Known Stubs

None.

## Threat Flags

None beyond the plan's threat model (T-12-01..T-12-05 mitigated: attribute whitelist plus payload/header-leak test, strict header parsing, fault-isolated tracer, bounded ring with drop counter, fixed-text warnings with a log-capture test).

## Self-Check: PASSED

- Files present: tracing.py, trace_export.py, test_trace_tracer.py, test_otel_trace_lifecycle.py.
- Commits present: 20630b3, 062d48a, 55fe1ef.
