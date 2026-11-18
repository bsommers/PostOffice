---
phase: "10"
slug: python-otlp-metrics-export-safety-gates
status: complete
nyquist_compliant: true
wave_0_complete: true
created: "2026-11-17"
---

# Phase 10 — Validation Strategy

## Test Infrastructure

| Property | Value |
|----------|-------|
| **Framework** | stdlib `unittest` + `unittest.mock` |
| **Config file** | none |
| **Quick run command** | `PYTHONPATH=src .venv/bin/python -m unittest tests/test_otel_bridge.py tests/test_otel_pipeline.py tests/test_otel_config.py tests/test_otel_lifecycle.py` |
| **Full suite command** | `PYTHONPATH=src .venv/bin/python -m unittest discover tests/` |
| **Estimated runtime** | ~60 seconds |

## Sampling Rate

- **After every task commit:** quick run command
- **After every plan wave:** full suite command
- **Before `/gsd-verify-work`:** full suite green
- **Max feedback latency:** 60 seconds

## Per-Task Verification Map

| Req | Behavior | Test Type | Automated Command | File Exists | Status |
|-----|----------|-----------|-------------------|-------------|--------|
| OTEL-06 / SC1 | No OTEL env => no exporter thread, no connection, /metrics identical | unit | `tests/test_otel_lifecycle.py` (LifecycleTests) | ✅ | ✅ passed (quick run: 141 tests, exit 0) |
| OTEL-01 / SC2 | Fake collector gets /v1/metrics JSON with same names/labels as Prometheus | unit | `tests/test_otel_bridge.py tests/test_otel_config.py` | ✅ | ✅ passed (quick run: 141 tests, exit 0) |
| OTEL-06 / SC3 | Collector down/slow/5xx: routing unaffected, queue bounded, drop-oldest | unit | `tests/test_otel_pipeline.py`, `tests/test_otel_lifecycle.py` (OutageSafetyTests) | ✅ | ✅ passed (quick run: 141 tests, exit 0) |
| OTEL-06 / SC4 | Collector recovery resumes export without restart | unit | `tests/test_otel_pipeline.py`, `tests/test_otel_lifecycle.py` (OutageSafetyTests) | ✅ | ✅ passed (quick run: 141 tests, exit 0) |

Full suite: `PYTHONPATH=src .venv/bin/python -m unittest discover tests/` ran 806 tests, exit 0 (`OK`). `requirements.txt` still 8 lines; importing `postoffice.app` and `postoffice.otel` loads no `opentelemetry` module.

## Wave 0 Requirements

- [x] `tests/fakes_otlp_collector.py` — loopback fake collector (ok/down/slow/5xx/400/partial, switchable)
- [x] `tests/test_otel_config.py`, `test_otel_bridge.py`, `test_otel_pipeline.py`, `test_otel_lifecycle.py`

## Manual-Only Verifications

All phase behaviors have automated verification.

## Validation Sign-Off

- [x] All tasks have `<automated>` verify or Wave 0 dependencies
- [x] No 3 consecutive tasks without automated verify
- [x] Wave 0 covers all MISSING references
- [x] `nyquist_compliant: true` set in frontmatter

**Approval:** approved 2026-11-18 — full suite 806 tests OK.
