# Phase 10: Python OTLP Metrics Export & Safety Gates - Discussion Log

> **Audit trail only.** Do not use as input to planning, research, or execution agents.

**Date:** 2026-11-17
**Areas discussed:** OTLP implementation, Metric bridge source, Safety pipeline shape, Enable surface & config

- OTLP implementation: hand-rolled JSON stdlib ✓ | hand-rolled protobuf | opentelemetry-sdk. User chose Recommended.
- Metric bridge: snapshot registry per interval ✓ | hook record_* calls. User chose Recommended.
- Safety pipeline: bounded drop-oldest + backoff ✓ | drop-newest. User chose Recommended.
- Enable surface: env-only, explicit endpoint ✓ | env + constructor arg | invalid config raises. User chose Recommended.
