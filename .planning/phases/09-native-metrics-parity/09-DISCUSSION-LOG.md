# Phase 9: Native Metrics Parity - Discussion Log

> **Audit trail only.** Do not use as input to planning, research, or execution agents.
> Decisions are captured in CONTEXT.md — this log preserves the alternatives considered.

**Date:** 2026-11-11
**Phase:** 9-Native Metrics Parity
**Areas discussed:** Duration histogram buckets, Inflight gauge semantics, Native server lifecycle, Parity check design

---

## Duration histogram buckets
Options: Prometheus defaults ✓ | Latency-tuned sub-ms | Engine-specific
**User's choice:** Prometheus defaults (Recommended)

## Inflight gauge semantics
Options: Accepted-not-acked per source_broker ✓ | Only during route() call | You decide
**User's choice:** Accepted-not-acked per source_broker (Recommended)

## Native server lifecycle
Options: In start(), like Python ✓ | In constructor | Both servers
**User's choice:** In start(), like Python (Recommended)

## Parity check design
Options: Standalone test + shadow hook ✓ | Conformance vectors | Test only
**User's choice:** Standalone test + shadow hook (Recommended)

## Claude's Discretion
Rust data structures, FFI surface, shadow-hook wiring.

## Deferred Ideas
Sub-ms buckets for both engines; dual servers on separate ports.
