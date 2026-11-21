# Phase 12: Distributed Tracing & Context Propagation - Discussion Log

> **Audit trail only.** Do not use as input to planning, research, or execution agents.
> Decisions are captured in CONTEXT.md — this log preserves the alternatives considered.

**Date:** 2026-11-20
**Phase:** 12-distributed-tracing-context-propagation
**Areas discussed:** Native header carrier path, Span model & timing, Traces export & sampling, Carrier mapping & fallbacks

---

## Native header carrier path
| Option | Selected |
|---|---|
| kwargs in, trace ctx in outcome | ✓ |
| Python owns all carrier I/O | |
| New FFI function for trace ctx | |

Span owner: Native emits, Python doesn't ✓ (alt: Python emits egress spans)

## Span model & timing
Shape: ingress → route → egress per target ✓ (alt: flat span with events). Egress end: on broker confirm/error ✓ (alt: on enqueue). Attributes: route + broker + messaging semconv, no payload ✓ (alt: minimal).

## Traces export & sampling
Export: hand-rolled OTLP/HTTP JSON /v1/traces ✓ (alt: optional SDK extra). Sampling: parentbased_traceidratio default 1.0 ✓ (alts: always sample; ignore parent flag). tracestate: pass through bounded ✓ (alt: don't propagate).

## Carrier mapping & fallbacks
MQTT: opt-in MQTT 5, 3.1.1 = no carrier ✓ (alts: default to 5; defer). Keys: lowercase everywhere ✓ (alt: idiomatic casing). Fallback: new root trace, route normally ✓ (alt: add invalid-context metric).

## Claude's Discretion
Module layout, ID generation, OTLP trace JSON mapping, FFI span-handle representation, test seams.

## Deferred Ideas
SDK extra; invalid-context metric; MQTT 5 default.
