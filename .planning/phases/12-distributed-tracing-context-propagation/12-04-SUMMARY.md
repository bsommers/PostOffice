---
phase: 12-distributed-tracing-context-propagation
plan: 04
subsystem: observability
tags: [otel, tracing, w3c-trace-context, mqtt5, amqp, kafka, http, websocket, carriers]
requires:
  - phase: 12-distributed-tracing-context-propagation
    provides: "otel/tracing.py helpers (active_tracer, carrier_from_pairs, carrier_from_mapping) and the Kafka slice from plan 12-01"
provides:
  - "mqtt_version option (4 default, 5 opt-in) on the MQTT and NanoMQ adapters with MQTT 5 user-property extract and inject"
  - "AMQP header extract and inject"
  - "Kafka outbound hardening (unencodable header values skipped)"
  - "HTTP/webhook header extract and inject"
  - "WebSocket JSON envelope carrier: decode_ws_envelope_with_trace and encode_ws_envelope(trace_headers=)"
affects: [12-07, 12-08]
tech-stack:
  added: []
  patterns:
    - "Adapters read a carrier only when active_tracer(self.router) is not None (isinstance gate; MagicMock routers stay inert)"
    - "trace_headers is never forwarded to a broker library: each adapter maps it to its own carrier and drops the kwarg"
    - "New WebSocket decoder sits beside the untouched decode_ws_envelope instead of changing its return shape"
key-files:
  created:
    - tests/test_trace_propagation_plugins.py
    - tests/test_trace_propagation_http_ws.py
  modified:
    - src/postoffice/plugins/mqtt_client.py
    - src/postoffice/plugins/amqp_client.py
    - src/postoffice/plugins/kafka_client.py
    - src/postoffice/plugins/http_client.py
    - src/postoffice/plugins/websocket_client.py
key-decisions:
  - "mqtt_version is a declared MqttClient.__init__ parameter validated with an exact type check (only the ints 4 and 5), so BaseClient(**kwargs) cannot swallow a bad value and the control-plane validator (which derives accepted kwargs from constructor signatures) accepts it for mqtt and nanomq with no extra code"
  - "HTTP ingress uses carrier_from_pairs(self.headers.items()) rather than carrier_from_mapping because http.client.HTTPMessage is not a collections.abc.Mapping; pairs also keep first-wins semantics for duplicate headers"
  - "decode_ws_envelope_with_trace re-implements the envelope parse (same branches and fallbacks as decode_ws_envelope) so a carrier is only trusted from an envelope that actually decoded as an envelope; a test compares both decoders over a corpus"
  - "HTTP outbound sends only printable ASCII (0x20 to 0x7e) trace values; tab, CR, LF, NUL, DEL and non-ASCII are skipped"
requirements-completed: [OTEL-04]
duration: 35min
completed: 2026-11-29
status: complete
actuals:
  tokens: 14000
  tasks: 2
  commits: 4
plan_head_before: 9af8b31e7848f81cbc5ead96f81a1aebc8881a96
plan_head_after: a794111d8a566a3430bd1bfb8abc7e2f02eda5d6
commits: 4
---

# Phase 12 Plan 04: Carrier adapters Summary

Every transport now continues an incoming W3C trace and injects the child context on egress: MQTT 5 user properties (opt-in via `mqtt_version=5`, default MQTT 3.1.1 untouched), AMQP headers, Kafka headers, HTTP request headers and WebSocket JSON envelope fields, with strict handling of untrusted values and an unchanged tracing-off path.

## Tasks

| Task | Name | Commits |
|------|------|---------|
| 1 | MQTT 5 opt-in, AMQP headers and hardened Kafka headers | 96b0d39 (RED tests), 01dce4c (GREEN) |
| 2 | HTTP/webhook headers and the WebSocket envelope carrier | 8f83a7f (RED tests), a794111 (GREEN) |

## What was built

- `mqtt_client.py`: declared `mqtt_version: int = 4` (exact-type check, only 4 and 5, everything else including `bool`, `"5"`, `5.0` and `None` raises `ValueError` before any paho object exists). `_init_paho_client` adds `protocol=mqtt.MQTTv5` only for 5; the version-4 call is argument-for-argument identical to HEAD and `reload_security()` rebuilds with the same protocol. `_on_message` reads `msg.properties.UserProperty` through `carrier_from_pairs` only when the tracer is active. `publish` builds `Properties(PacketTypes.PUBLISH)` with lowercase `traceparent`/`tracestate` user properties only on a v5 client; on 3.1.1 it logs one fixed debug line (no value) and the paho call equals today's. A buffered publish keeps `trace_headers` in its stored kwargs and injects on flush. `NanoMqClient` needed no code change (it forwards `**kwargs`); tests prove default 4, `mqtt_version=5`, and inbound/outbound.
- `amqp_client.py`: `_on_message` adds `trace_headers` from `carrier_from_mapping(properties.headers)` only when active and usable; `publish` builds `BasicProperties(**props_kwargs)` with `headers=` only when `trace_headers` carries a str `traceparent`/`tracestate`; without it the call equals today's.
- `kafka_client.py`: extraction was already wired by 12-01 (`active_tracer` gate, `carrier_from_pairs`, `headers()` only when active). Hardening: outbound values that cannot be UTF-8 encoded (lone surrogates) are skipped instead of raising out of `publish`.
- `http_client.py`: the webhook handler extracts via `carrier_from_pairs(self.headers.items())` only when `active_tracer(client_ref.router)` is set and adds `trace_headers=` only when a carrier results (response stays 200 and routed otherwise). `publish` adds `traceparent`/`tracestate` request headers only for printable-ASCII str values.
- `websocket_client.py`: `decode_ws_envelope_with_trace(raw) -> (topic, payload, carrier_or_None)` beside the untouched `decode_ws_envelope` (still a 2-tuple); `encode_ws_envelope(topic, message, trace_headers=None)` with byte-identical default output; `_read_loop` uses the new decoder only when tracing is active and calls `on_message(topic, bytes)` exactly as before when no carrier; `publish` passes `trace_headers` into the envelope.

## Carrier mapping (WebSocket is discretionary, OQ2)

The WebSocket carrier is two optional top-level string fields `traceparent` and `tracestate` in the JSON envelope (`{"topic", "payload_b64"|"payload", "traceparent", "tracestate"}`). The `topic:payload` text form and raw frames carry no context and start a new trace.

## HTTP header-name case note

Logical keys are lowercase (`traceparent`, `tracestate`). `urllib.request.Request` stores header names capitalized (`Traceparent`) and HTTP header names are case-insensitive, so the outbound tests assert case-insensitively on `Request.header_items()`. Inbound matching is case-insensitive through the strict helpers.

## Deviations from Plan

### Auto-fixed Issues

**1. [Rule 3 - Blocking] HTTP extraction uses `carrier_from_pairs`, not `carrier_from_mapping`**
- **Found during:** Task 2
- **Issue:** the plan suggested `carrier_from_mapping(self.headers)`, but `http.client.HTTPMessage` is not a `collections.abc.Mapping`, so the helper would always return `None`.
- **Fix:** `carrier_from_pairs(self.headers.items())` (same strict, case-insensitive, first-wins rules).
- **Files modified:** `src/postoffice/plugins/http_client.py`
- **Commit:** a794111

**2. [Test correction] Two test assumptions fixed before GREEN was committed**
- A leading-space traceparent cannot reach the handler because the HTTP parser strips leading whitespace; replaced by a trailing-garbage traceparent.
- `base64.b64decode("!!!")` is lenient (returns `b""`), so an unparseable envelope in the test uses a non-str `payload_b64` instead.

No other deviations. `src/postoffice/otel`, `router.py`, `native/` and `requirements.txt` are untouched.

## Verification

- `tests/test_trace_propagation_plugins.py`: 49 tests; `tests/test_trace_propagation_http_ws.py`: 35 tests (acceptance minimums 30 and 18).
- Plan verify suites (ingress callbacks, plugin security, credential reload, client queuing, phase 3 adapters, tracer, HTTP/WebSocket) all pass.
- Full suite `PYTHONPATH=src .venv/bin/python -m unittest discover tests/`: 1013 tests, OK. One earlier full-suite run showed a single failure in 12-01's `test_trace_tracer.KafkaToKafkaTraceTests.test_record_without_headers_starts_a_new_root_trace` (a `wait_until` timing wait on the exporter flush under whole-suite load); it passed on three isolated reruns and on two further full-suite runs, so it is an intermittent timing flake in that existing test, not related to this plan.
- Acceptance greps: `mqtt_version` count in `mqtt_client.py` is 6, `active_tracer` present in every adapter file, one `decode_ws_envelope_with_trace` and one `decode_ws_envelope(` definition, `git diff --exit-code -- src/postoffice/otel src/postoffice/router.py native requirements.txt` clean.

## Known Stubs

None.

## Threat Flags

None beyond the plan's register: T-12-16 (control characters; HTTP printable-ASCII gate, JSON escaping for WebSocket, values otherwise come from `format_traceparent`/validated tracestate), T-12-17 (strict `carrier_from_*` only, no value logging, tested per adapter), T-12-18 (default construction asserted argument-for-argument identical, `mqtt_version` declared and validated, preserved on reload), T-12-19 (isinstance gate with attribute-raising property objects and `MagicMock` routers), T-12-20 (separate decoder, type and length checks, round-trip tests) are all mitigated and tested.

## Self-Check: PASSED

- FOUND: tests/test_trace_propagation_plugins.py, tests/test_trace_propagation_http_ws.py
- FOUND commits: 96b0d39, 01dce4c, 8f83a7f, a794111
