---
phase: 11-native-otlp-metrics-export
plan: 03
subsystem: native-engine
tags: [rust, otlp, config, env-parsing, redaction, std-only]
requires:
  - phase: 11-native-otlp-metrics-export
    provides: otlp/config.rs interfaces and tracer subset (plan 11-01)
provides:
  - Complete native OTEL_* parser matching src/postoffice/otel/config.py (https refused per D-02)
  - parse_kv_list, percent_decode, parse_positive_u64, merge_headers, total redact_endpoint
  - 39 table-driven config::tests including hostile-input and no-secret-in-warning tests
affects: [11-05, 11-07, 11-08]
tech-stack:
  added: []
  patterns:
    - every value reaches warnings only as fixed text plus variable name, kind or entry position
    - slicing only through split_once, get, find on ASCII delimiters (no byte indexing of user text)
key-files:
  created: []
  modified:
    - native/libpostoffice/src/otlp/config.rs
key-decisions:
  - "Non-ASCII anywhere in an endpoint, and a bare host containing a second colon, are refused as invalid endpoint (request-line/Host header guard); Python would accept some of these"
  - "Unknown-protocol and invalid-timeout warnings never echo the offending value"
patterns-established:
  - "parse_kv_list(raw, is_header) -> (entries, warnings) mirrors Python _parse_kv_list including 1-based slot positions counting blank slots"
requirements-completed: [OTEL-02]
duration: ~25min
completed: 2026-11-20
status: complete
actuals:
  tokens: 21000
  tasks: 2
  commits: 2
plan_head_before: 1905647876603f150f58c1105f71124ca9a7e3ee
plan_head_after: 3eff6fd
---

# Phase 11 Plan 03: Native OTEL_* Configuration Matrix Summary

**Std-only Rust parser for the full OTEL_* matrix that behaves like the Python `OtelConfig.from_env` (blank=unset, SDK disable, endpoint precedence, interval/timeout/protocol rules, header and resource-attribute lists), refuses https with a sidecar hint, never panics and never puts a secret in a warning.**

## Accomplishments
- Task 1: endpoint resolution (metrics endpoint as-is and winning; generic plus `/v1/metrics`), hand-written URL splitter (IPv6 brackets, fragment strip, empty path to `/`, host_header port rule), https refusal (D-02), userinfo refusal pointing to `OTEL_EXPORTER_OTLP_HEADERS` without echoing the URL, checked-`u64` interval (invalid disables) and timeout (invalid warns and keeps 5000 ms), grpc disables, unknown protocol warns once.
- Task 2: `parse_kv_list` (64 slots, 4096 chars, token names, control chars including percent-decoded ones, reserved header names, latin-1 header values, later-wins case-insensitive dedupe), `percent_decode` with Python `unquote` semantics, `merge_headers` (metrics overrides generic per name), `OTEL_SERVICE_NAME` over `service.name`, defaults `service.name=postoffice` and `telemetry.sdk.language=rust` (operator value wins), sorted attributes.
- Public names and signatures from 11-01 are unchanged (`parse`, `from_lookup`, `from_env`, `redact_endpoint`, `Endpoint`, `OtlpConfig`, `ConfigOutcome`, constants). Header values returned contain only chars up to U+00FF and no control characters (contract for plan 11-05).

## Verification
- `cargo test --release --lib otlp::config` (target `/datanapps/cargo-target/po11-03`): 39 passed.
- `cargo test --release --lib`: 63 passed (the 11-01 exporter tests included).
- `cargo build --release`: OK. `git diff --exit-code -- native/libpostoffice/Cargo.toml native/libpostoffice/Cargo.lock`: clean.
- Task 1 RED was observed (5 of 22 tests failed against the tracer subset). Task 2 RED was a compile failure of the new tests (they referenced `percent_decode`) before implementation.
- Python test suite not re-run: no Python file changed.

## Task Commits
1. Task 1 (endpoint, interval, timeout, protocol): `661c0e5`
2. Task 2 (headers, attributes, hostile input): `3eff6fd`

## Deviations from Plan
**1. [Rule 2 - Hardening] Non-ASCII endpoints rejected.** Any non-ASCII character in the endpoint (host or path), and an unbracketed host containing a second colon, give the invalid-endpoint warning. The plan only required "no panic" for non-ASCII hosts; accepting them would put non-ASCII text into the request line and `Host` header. Python accepts some of these; no existing Python test relies on it.

**2. Minor:** two existing/new test fn names were renamed so the acceptance greps `grep -c 'fn percent_decode'` and `grep -c 'fn redact_endpoint'` return exactly 1. The 11-01 `https_is_refused_with_redacted_warning` and tracer tests were kept as-is and still pass.

No architectural changes, no auth gates.

## Known Stubs
None.

## Threat Flags
None beyond the plan's threat model (T-11-07 header/request-line injection, T-11-08 secret leakage, T-11-09 panic/unbounded work, T-11-10 https downgrade are all mitigated and covered by tests).

## Self-Check: PASSED
- `native/libpostoffice/src/otlp/config.rs` exists and contains `fn parse_kv_list`, `fn percent_decode`, `fn parse_positive_u64`.
- Commits `661c0e5` and `3eff6fd` are ancestors of HEAD; `commits: 2` measured from `1905647..HEAD`.
