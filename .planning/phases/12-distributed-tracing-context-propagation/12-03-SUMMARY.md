---
phase: 12-distributed-tracing-context-propagation
plan: 03
subsystem: observability
tags: [otel, tracing, w3c-trace-context, router, span-model, hermetic-tests]
requires:
  - phase: 12-distributed-tracing-context-propagation
    provides: "12-01 Python tracer slice and ClientRegistry protocol_name; 12-02 tests/data/w3c_trace_vectors.json"
provides:
  - "tests/test_otel_tracing.py: shared vector-table, carrier, sampler, whitelist, scope and never-raises tests for the Python core"
  - "otel/tracing.py hardening: sampled_by_ratio helper, get/items carrier mappings, hostile carrier degrades to a new root, never-raising Span.set_attribute"
  - "Router: spans, statuses and reasons on every C2 branch (firewall, unroutable x3, filtered, schema failure, unregistered target, publish failure, circuit open buffered and not)"
  - "tests/test_trace_router.py: 56 per-branch tests plus traced-vs-untraced delivery parity"
affects: [12-04, 12-07, 12-08]
tech-stack:
  added: []
  patterns:
    - "Router._begin_egress / _fail_egress: one lazily created egress span per target loop iteration; callback wrappers installed last"
    - "run_both(scenario): the same scenario on an untraced and a traced Harness must give identical events and routing metrics"
key-files:
  created:
    - tests/test_otel_tracing.py
    - tests/test_trace_router.py
  modified:
    - src/postoffice/otel/tracing.py
    - src/postoffice/router.py
key-decisions:
  - "Router sets publish_kwargs['trace_headers'] only when the egress carrier is non-empty (a degraded no-op egress adds no kwarg)"
  - "A hostile or non-mapping carrier object is treated as absent (new root trace, still routed), not as a reason to drop tracing for the message"
  - "No-op EgressSpan gets a fresh headers dict per span instead of one shared module-level dict"
requirements-completed: [OTEL-03, OTEL-04]
duration: 55min
completed: 2026-11-29
status: complete
actuals:
  tokens: 32000
  tasks: 2
  commits: 2
plan_head_before: 9af8b31e7848f81cbc5ead96f81a1aebc8881a96
plan_head_after: a22461bc8481ceb4d7b081137bbacb13554f0d86
commits: 2
---

# Phase 12 Plan 03: Python tracer hardening and complete Router span wiring Summary

Every `Router._route_core` exit now emits the 12-CONTRACT.md C2 span set, status and reason, the Python tracing core agrees row for row with the shared W3C vector table, and delivery behavior (ack, nack, DLQ, breaker bookkeeping, routing metrics) is identical with tracing on or off.

## Tasks

| Task | Name | Commit |
|------|------|--------|
| 1 | Harden tracing.py against the shared vectors, whitelist and failure injection | 9c5dd2b |
| 2 | Trace every Router branch, protocol names and the off-path guarantees | a22461b |

## What was built

- **`tests/test_otel_tracing.py`** (78 tests): every row of `traceparent` (20), `tracestate` (15) and `sampler` (9) from `tests/data/w3c_trace_vectors.json`, one `subTest` per row; inline 512/513, NUL, 32/33-member, multi-tenant-length, oversize-hostile-timing cases; carrier extraction from pairs and mappings (including `http.client.HTTPMessage` and a get-only object); sampler decisions end to end with a patched id source; the attribute whitelist, 256-character truncation and exact per-span key sets; scope semantics (`block`, `mark`, idempotent `finish`, first-status-wins egress, `wrap_*` with `None`); failure injection (raising sink, raising clock, raising id source, bad ratios, bad argument types); `messaging_system`.
- **`otel/tracing.py`**: public names and signatures unchanged. Additions and fixes: `sampled_by_ratio(trace_id, ratio)` (the C4 sampler as a pure function, used by the vector test), `carrier_from_mapping` accepts any object exposing `get` (and `items` when present), a hostile carrier degrades to a new root trace instead of a no-op scope, `Span.set_attribute` never raises (an unhashable key used to raise `TypeError`), `IngressScope.finish` ends route and ingress independently so one failing end cannot lose the other, the no-op `EgressSpan` no longer shares one mutable headers dict.
- **`router.py`**: `scope.block(verdict.action.value)` before `_apply_ingress_verdict`; `scope.mark` at the `dlq`-handled, drop, nack and shed branches (reason equals the error type the branch records) and at the filtered/peer-engine exit; new private `_begin_egress` (start span, set `trace_headers`, wrap callbacks, never raises) and `_fail_egress` (start and end at once). Wired at schema-transform failure (`schema_validation_error`), unregistered target (`unregistered_target`), circuit open (span created and callbacks wrapped last, before `buffer_publish`; `circuit_open` when the buffer declines; left open when buffered), and the normal publish (unchanged position, now via the helper). No metric, log, ack, nack or DLQ statement moved.
- **`tests/test_trace_router.py`** (56 tests): per-branch tests, fan-out (distinct ids, shared route parent, per-target `trace_headers`, partial and late confirms), unsampled and malformed carriers, `trace_headers` never reaching a `$kwargs.trace_headers` filter, off-path kwargs and callback-identity checks, in-flight limiter (spans when on, none for a shed message), registry protocol names and `messaging.system`, concrete-topic `route_id`, exact C2 key sets, no payload or credential leakage, 10 KiB topic truncation, and sink-failure isolation.
- **`registry.py`**: no change in this plan (see Deviations).

## Verification

- Full suite `PYTHONPATH=src python -m unittest discover tests/`: 1063 tests OK (929 before this plan).
- Plan verify command (14 suites incl. circuit breaker, firewall, unroutable, filter, schema, DLQ, in-flight, retry, delivery, plugin ingress): 275 tests OK.
- Acceptance: `grep -c 'scope.block'` = 1, `grep -c 'scope.mark'` = 5, `grep -c 'client.protocol_name = ' registry.py` = 1, `git diff` shows no change under `src/postoffice/plugins`, `native`, `tests/data/w3c_trace_vectors.json` or `requirements.txt`.
- RED evidence for Task 2: running `tests/test_trace_router.py` against the 12-01 `router.py` gives 14 failures and 5 errors (every branch case plus the filtered cases); all pass on the new wiring.
- The worktree has no `.venv`; `/home/bill/src/meso/PostOffice/.venv/bin/python` was used with the worktree `PYTHONPATH=src`.

## Deviations from Plan

### Auto-fixed Issues

**1. [Rule 1 - Bug] Unhashable attribute key raised from `Span.set_attribute`**
- **Found during:** Task 1 (RED test `test_unhashable_key_does_not_raise`)
- **Issue:** `key not in frozenset` raises `TypeError` for a list key, violating "no tracer entry point can raise".
- **Fix:** key must be a `str`; whole setter wrapped in `try/except`.
- **Files modified:** `src/postoffice/otel/tracing.py`. **Commit:** 9c5dd2b

**2. [Rule 1 - Bug] Hostile carrier turned the whole message into a no-op scope**
- **Issue:** `carrier.get(...)` on a non-mapping carrier raised inside `start_ingress`, which then returned a no-op scope, so the message got no trace at all instead of a new root trace (OTEL-03 criterion 4).
- **Fix:** carrier parsing has its own `try/except`; failure means "no carrier".
- **Commit:** 9c5dd2b

**3. [Rule 1 - Bug] Shared mutable headers dict on no-op egress spans**
- **Issue:** `_NOOP_EGRESS_HEADERS` was one module-level dict handed to every degraded egress and then into publish kwargs.
- **Fix:** a fresh `{}` per span; the Router only sets `trace_headers` when the carrier is non-empty.
- **Commit:** 9c5dd2b, a22461b

**4. [Rule 1 - Bug] `finish()` could lose the ingress span when the route span failed to end**
- **Fix:** route and ingress are ended in independent `try` blocks.
- **Commit:** 9c5dd2b

### Judgment calls and notes

- **`registry.py` untouched:** plan 12-01 already assigns `client.protocol_name`, so the acceptance grep (baseline "0 at HEAD") was already 1 at this plan's base. The behavior is covered here by `test_registry_records_the_protocol_name_on_created_clients` and the per-protocol span tests.
- **`carrier_from_mapping` widened:** the plan requires `http.client.HTTPMessage`-like input, which is not a `collections.abc.Mapping`; it now accepts any object with `get` (using `items()` when present). Added public helper `sampled_by_ratio` (no existing name changed); plans 12-04 and 12-07 can ignore it.
- **GREEN-before-RED ordering for Task 2:** the Router edits were written before the test file; the RED state was then demonstrated by running the new tests against the unmodified 12-01 `router.py` (14 failures, 5 errors) rather than before editing. Task 1 followed strict RED first (10 failing cases recorded).
- **Two tasks committed as one commit each** (tests and implementation together), not as separate test/feat commits; the plan type is `execute`, not `tdd`.
- **Requeue nacks are delayed:** with the default retry cap a requeue `nack` is scheduled on a timer, so the publish-raises test asserts parity of immediate events instead of an immediate `nack`.
- **Open egress spans on a never-flushed buffer** stay unexported and are garbage-collected with the closure (T-12-14 accepted; documented in plan 12-08).

## Known Stubs

None.

## Threat Flags

None beyond the plan's threat model. T-12-12 (`trace_headers` popped before filters, tested with a `$kwargs.trace_headers.traceparent` filter, with tracing on and off), T-12-13 (wrappers last; traced and untraced runs compared including breaker-without-coordinator DLQ fallback) and T-12-15 (256-character truncation, tested with a 10 KiB topic) are mitigated and tested.

## Self-Check: PASSED

- Files present: `tests/test_otel_tracing.py`, `tests/test_trace_router.py`, `src/postoffice/otel/tracing.py`, `src/postoffice/router.py`.
- Commits 9c5dd2b and a22461b are ancestors of HEAD.
