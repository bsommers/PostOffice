---
phase: 09-native-metrics-parity
verified: 2026-11-17T00:00:00Z
status: passed
score: 4/4 must-haves verified
covered_files:
  - ".planning/phases/09-native-metrics-parity/09-01-PLAN.md"
  - ".planning/phases/09-native-metrics-parity/09-01-SUMMARY.md"
  - ".planning/phases/09-native-metrics-parity/09-02-PLAN.md"
  - ".planning/phases/09-native-metrics-parity/09-02-SUMMARY.md"
  - ".planning/phases/09-native-metrics-parity/09-03-PLAN.md"
  - ".planning/phases/09-native-metrics-parity/09-03-SUMMARY.md"
  - ".planning/phases/09-native-metrics-parity/09-04-PLAN.md"
  - ".planning/phases/09-native-metrics-parity/09-04-SUMMARY.md"
  - "native/libpostoffice/src/engine.rs"
  - "src/postoffice/app.py"
  - "src/postoffice/metrics_parity.py"
  - "src/postoffice/native.py"
  - "src/postoffice/shadow.py"
  - "tests/test_native_metrics_lifecycle.py"
  - "tests/test_native_metrics_parity.py"
  - "tests/test_native_metrics_render.py"
covered_digest: "v3:sha256:e89b1edc84d44618cf2db06301af659a8ba20f5f6851e351acb56c4853bb6480"
behavior_unverified: 0
overrides_applied: 0
advisory:
  - finding: "Native postoffice_inflight_messages is route-scoped (+1 at route() entry, -1 at every exit), not a queue depth like Python's lease gauge"
    category: other
    reason: "User-resolved in 09-01 (Research Open Question 1). Scrapes serialise with routing on the state mutex, so a mid-route value cannot be seen over HTTP; rise/return is proven at registry level in Rust tests. Documented in observability-and-dlq.md and CHANGELOG."
    evidence_status: "documented deviation, accepted at plan time"
---

# Phase 9: Native Metrics Parity Verification Report

**Phase Goal:** Native-engine deployments expose the same Prometheus metric series as the Python engine, served by a metrics server that `PostOffice` starts itself.
**Status:** passed. **Re-verification:** No.

## Observable Truths

| # | Truth (ROADMAP SC) | Status | Evidence |
|---|---|---|---|
| 1 | Native `/metrics` shows `postoffice_sender_events_total` with Python's label names (`source_broker`, `category`) | VERIFIED | `engine.rs` `render_prometheus` L480-489 renders it; live scrape through `PostOffice(use_native_engine=True)` shows the family. `test_sender_events_scraped_after_start` and shape-parity tests pass. |
| 2 | Duration is a histogram (bucket/sum/count); inflight is a gauge that rises in flight and returns to idle | VERIFIED (see advisory) | Live scrape: 14 D-01 buckets + `+Inf`, `_count`=3.0, `_sum`; inflight gauge `0.0` after drain. Rise proven by Rust `test_inflight_gauge_begin_end` and `test_route_wrapper_observes_every_call_and_drains_inflight`. |
| 3 | `PostOffice(use_native_engine=True)` brings up native server with no extra wiring; `set_metrics_port` moves it | VERIFIED | Constructor has no listener (`native_metrics_port is None`); `start()` binds (app.py L318-323); `set_metrics_port` stop+restart with rollback on failure (L130-157). Live: moved to a new port, old port down, `/healthz` 200. `stop()` tears down. |
| 4 | Conformance/shadow check fails on name/label divergence and passes on the shipped build | VERIFIED | `metrics_parity.diff_metric_shapes` (family, type, sample names, label sets); `ShadowHarness.metrics_diffs` + `metrics:<family>:<kind>` ShadowDiff in shadow.py L314-342. Tests: dropped label, renamed family, patched-native soak divergence all flagged; clean on shipped build. |

**Score:** 4/4

## Behavioral Spot-Checks

| Check | Command | Result |
|---|---|---|
| Rust build | `cargo build --release --manifest-path native/libpostoffice/Cargo.toml` | OK |
| Rust unit tests | `cargo test --release --lib` | 16 passed |
| Python suite | `PYTHONPATH=src .venv/bin/python -m unittest discover tests/` | Ran 665, OK |
| Live end-to-end scrape/move/stop | ad hoc script (3 routed msgs, scrape, `set_metrics_port(0)`) | as stated above |

## Requirements Coverage

NMET-01, NMET-02, NMET-03, NMET-04: SATISFIED. No orphaned requirements. (REQUIREMENTS.md checkboxes/traceability still read Pending/unchecked; update at milestone bookkeeping.)

## Anti-Patterns

No TBD/FIXME/XXX in modified files. No stubs found.

## Notes (non-blocking)

- Inflight semantic difference vs Python (route-scoped, idle/presence indicator) is a documented, user-accepted deviation from D-02's literal wording; the literal SC2 "rises while in flight" is observable only at registry/unit level, not via an HTTP scrape.
- No human verification items.

_Verified: 2026-11-17 / Verifier: Claude (gsd-verifier)_
