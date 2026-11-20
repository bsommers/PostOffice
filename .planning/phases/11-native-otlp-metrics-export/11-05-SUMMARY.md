---
phase: 11-native-otlp-metrics-export
plan: 05
subsystem: native-engine
tags: [rust, otlp, http-client, backoff, bounded-queue, std-only]
requires:
  - phase: 11-native-otlp-metrics-export
    provides: "plan 11-01 tracer: BoundedQueue, SendOutcome, http_post, OtlpOptions, ExporterHandle"
provides:
  - "Complete bounded drop-oldest queue semantics with tested edge cases (count and byte cap, oversize drop, zero-limit clamp)"
  - "compute_backoff, parse_retry_after, sanitize, JitterRng pure helpers"
  - "Strict std-only HTTP/1.1 POST client with overall deadline, 64 KiB head cap and Phase 10 outcome classification"
  - "Worker retry/drop/recovery loop with jittered capped backoff, Retry-After, queue_depth publication and sanitized logging"
  - "cfg(test) ScriptedCollector (respond/raw/hang/reset/trickle) for later plans"
affects: [11-06, 11-07, 11-08]
tech-stack:
  added: []
  patterns:
    - "single Instant deadline for connect/write/read; read timeout reset to remaining time before every read"
    - "worker step() returns bool; stop observed via channel disconnect both in the wait and between sends"
    - "cfg(test) log sink on Worker so log hygiene is assertable without capturing stderr"
key-files:
  created: []
  modified:
    - native/libpostoffice/src/otlp/transport.rs
    - native/libpostoffice/src/otlp/mod.rs
key-decisions:
  - "A response declaring Content-Length above 64 KiB is treated as a protocol error and retried (plan behavior list), even for 2xx; Python reads and ignores the body"
  - "Response head without the CRLFCRLF terminator (EOF or cap) always retries; no lenient parse of a partial head"
  - "A Drop outcome resets the failure streak (collector answered) and logs once per drop streak; recovery is logged only on Ok after a Retry streak"
  - "Worker keeps draining a backlog but yields to the loop as soon as a tick is due, so ticking and eviction continue while replaying"
patterns-established:
  - "ExporterHandle::spawn_worker(Worker) with Worker::new; test seams set Worker fields directly (inject_panics, log_sink)"
requirements-completed: [OTEL-02]
duration: ~45min
completed: 2026-11-20
status: complete
actuals:
  tokens: 60000
  tasks: 3
  commits: 3
plan_head_before: 1905647876603f150f58c1105f71124ca9a7e3ee
plan_head_after: 47c2d1a503a74ca479b2c42c94a077302e02e7d9
---

# Phase 11 Plan 05: Native OTLP Exporter Safety Pipeline Summary

**Std-only Rust exporter now has Phase 10's full safety pipeline: bounded drop-oldest queue, strict bounded HTTP/1.1 POST with outcome classification, jittered capped backoff with Retry-After, counted drops, automatic recovery and prompt stop.**

## Accomplishments
- Task 1: pure units in `transport.rs`: `compute_backoff` (equal jitter, exponent capped at 30, Retry-After clamped, saturating math), `parse_retry_after` (1-9 ASCII digits only), `sanitize`, xorshift64 `JitterRng`, plus queue edge-case tests (FIFO eviction counts 0,0,0,1,1, byte-cap eviction, oversize single batch dropped without eviction, zero limits clamped).
- Task 2: `http_post` rewritten. Fixed headers (Host, Content-Type, Content-Length, Connection: close, User-Agent: postoffice-otel/1) first; user headers named like a reserved header, with an invalid name, or with CR/LF/NUL/above-U+00FF values are skipped; values written as latin-1 bytes. One overall deadline across connect_timeout, write and per-read timeouts. Reads only the response head (64 KiB cap), strict `HTTP/1.x ddd` status line in 100..=599. 2xx ok; 429/502/503/504 retry (with Retry-After); everything else drops; redirects never followed; all transport failures retry. Details are fixed vocabulary only.
- Task 3: worker restructured (`Worker::new`, `step`, `tick`, `send_due`). Retry sets `next_send` via `compute_backoff`; Drop pops, counts and continues; Ok resets failures and continues. `dropped.fetch_add` on eviction and on drop. Ticks continue during backoff; stop wakes the wait via channel disconnect and is re-checked between sends. First consecutive failure is one warning, recovery one line; log text is fixed text, status, io kind and `Endpoint.display` only.
- Test support: `ScriptedCollector` with `Step::{Respond, Raw, Hang, Reset, Trickle}` and per-request arrival timestamps.

## Verification
- `cargo test --release --lib` (target `/datanapps/cargo-target/po11-05`): 71 passed, stable across 5 consecutive runs. `otlp::transport` 32 tests, `otlp::tests` 14 (5 from 11-01, 9 in `pipeline`).
- RED confirmed before each GREEN (compile errors for missing helpers; 7 failing http_post cases against the tracer client; missing `start_with_log_sink`).
- `cargo build --release` (default dir) OK; `--no-default-features --features edge` builds OK.
- `PYTHONPATH=src .venv/bin/python -m unittest tests/test_native_otlp_export.py tests/test_native_metrics_lifecycle.py`: 28 tests OK.
- `Cargo.toml` and `Cargo.lock` unchanged.

## Task Commits
1. Task 1 (queue/backoff/Retry-After/sanitize/RNG): `a58fab8`
2. Task 2 (http_post + scripted collector): `5fb46d4`
3. Task 3 (worker semantics + pipeline tests): `47c2d1a`

## Deviations from Plan
None in scope or files. Judgement calls worth noting (all within the plan's behavior list):
- A `Content-Length` above 64 KiB in the response head yields Retry (plan lists "huge Content-Length" among Retry cases). This differs from Python, which would accept a 2xx and ignore the body. Only affects hostile or broken collectors.
- Test-only seam `ExporterHandle::start_with_log_sink` added (cfg(test)); `start_with_injected_panics` re-implemented on top of `Worker::new`. Public signatures from 11-01 are unchanged.

## Known Stubs
None.

## Threat Flags
None beyond the plan's threat register (T-11-15..T-11-19 mitigated and covered by tests: bounded queue and outage test, deadline/hang/trickle tests, header-filter tests, log hygiene test, Retry-After clamp test).

## Self-Check: PASSED
- Files exist: `native/libpostoffice/src/otlp/transport.rs`, `native/libpostoffice/src/otlp/mod.rs`.
- Commits `a58fab8`, `5fb46d4`, `47c2d1a` are ancestors of HEAD.
- Acceptance greps: `fn compute_backoff` 1, `fn parse_retry_after` 1, `connect_timeout` present, `postoffice-otel/1` present, `compute_backoff` in mod.rs present, `dropped.fetch_add` 2 in mod.rs (eviction and drop paths).
