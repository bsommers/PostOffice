---
phase: 10-python-otlp-metrics-export-safety-gates
plan: 02
subsystem: observability
tags: [otlp, opentelemetry, env-config, validation, redaction]
requires: [10-01]
provides:
  - "Complete OtelConfig.from_env: endpoint, interval, timeout, protocol, headers, resource attributes"
  - "Bounded, injection-safe, never-logging header/attribute parser"
  - "tests/test_otel_config.py: pure parsing tests and config-to-wire tests"
affects: [10-05]
tech-stack:
  added: []
  patterns: ["warn-once-and-disable for invalid config", "values never logged; warnings name kind/position only"]
key-files:
  created:
    - tests/test_otel_config.py
  modified:
    - src/postoffice/otel/config.py
key-decisions:
  - "Duplicate header names within one list collapse case-insensitively (last wins); metrics headers override generic per lower-cased key"
  - "Header values that cannot be latin-1 encoded are skipped (http.client would fail at send time)"
  - "Entries beyond the 64th produce a single summarising warning, not one per entry"
  - "A bad timeout falls back to 5000 ms and keeps export on (only a warning); metrics-specific timeout wins even when invalid"
requirements-completed: [OTEL-01]
duration: ~20min
completed: 2026-11-18
status: complete
commits: 2
plan_head_before: 7ad76507fa53596b9457e7d3fa7ad4a6a552f3dd
plan_head_after: 3e5b34fbdbbde1489e5281954b25b0d39ddca4f1
actuals:
  tokens: 14000
  tasks: 2
  commits: 2
---

# Phase 10 Plan 02: Environment configuration surface Summary

Every honored `OTEL_*` variable is now parsed, validated and bounded in `OtelConfig.from_env` (no signature changes); invalid input warns once and disables export without raising, and no log record carries a header value, resource attribute value or URL userinfo.

## Tasks

| Task | Name | Commit |
| ---- | ---- | ------ |
| 1 | Complete OTEL_* parsing, validation and redaction | e36bdcb |
| 2 | Config reaches the wire; invalid config inert | 3e5b34f |

## What was built

- `config.py`: `_first_nonempty`, `_parse_positive_int` (digits only, rejects `+5`, `1.5`, `-5`), `_parse_kv_list` (token-regex names, control-char and latin-1 rejection, reserved header names, 4096-char and 64-entry caps, percent-decoding), `_resolve_endpoint`, `_merge_headers`; endpoint scheme/host/port/userinfo validation; grpc disables, unknown protocol warns and sends JSON; timeout in ms (default 5000); service.name precedence `OTEL_SERVICE_NAME` > resource attributes > `postoffice`; `telemetry.sdk.language` default `python`.
- `redact_endpoint` is total and returns `<invalid-endpoint>` (was `<invalid endpoint>`) for garbage.
- Tests: 38 in `tests/test_otel_config.py` (32 pure parse tests, 6 wire tests via `FakeOtlpCollector`).

## Deviations from Plan

**1. [Interval test shape] Cadence asserted after first export, not from start.**
- **Found during:** Task 2
- **Issue:** The plan's behavior says "with interval 400, no request arrives within the first 150 ms". The 10-01 pipeline (`ExportWorker._run`) produces and sends at t=0, then once per interval, so a first request arrives immediately.
- **Fix:** Test asserts the first export, then no second request within 150 ms and a second within 2 s; interval 40 gives at least 3 within 2 s. No pipeline change (avoids a conflict with 10-04). If first export should be delayed one interval (as in the OTel SDK), that is a pipeline decision for 10-04/10-05.
- **Files modified:** tests/test_otel_config.py
- **Commit:** 3e5b34f

No changes were made to `src/postoffice/otel/__init__.py` or `pipeline.py`.

## Verification

Full suite: 722 tests OK (684 baseline + 38 new). `tests/test_otel_lifecycle.py` and `tests/test_postoffice.py` pass.

## Known Stubs

None.

## Threat Flags

None. T-10-04 (header injection), T-10-05 (secrets in logs) and T-10-06 (endpoint abuse) are mitigated and tested; T-10-07 accepted per plan.

## Self-Check: PASSED
