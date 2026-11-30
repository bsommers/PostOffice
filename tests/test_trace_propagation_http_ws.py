"""Trace context propagation through the HTTP/webhook and WebSocket adapters (Phase 12, OTEL-04).

HTTP ingress runs against the embedded loopback webhook listener; WebSocket frames are fed through a
``socket.socketpair`` so no port is opened. Inbound values are untrusted; the tracing-off path must
be unchanged.
"""

import base64
import http.client
import json
import socket
import unittest
from unittest.mock import MagicMock, patch

from postoffice.metrics import MetricsManager
from postoffice.otel.tracing import Tracer
from postoffice.plugins.http_client import HttpClient, WebhookClient
from postoffice.plugins.websocket_client import (
    OPCODE_TEXT,
    WebSocketClient,
    decode_ws_envelope,
    decode_ws_envelope_with_trace,
    encode_ws_envelope,
    encode_ws_frame,
    read_ws_frame,
)
from postoffice.router import Router

TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736"
PARENT_ID = "00f067aa0ba902b7"
TRACEPARENT = f"00-{TRACE_ID}-{PARENT_ID}-01"
TRACESTATE = "a=1,b=2"


def traced_router():
    router = MagicMock()
    router.tracer = Tracer(lambda span: None)
    return router


def error_or_dlq_samples(router):
    lines = router.metrics.get_metrics_text().splitlines()
    return [
        line for line in lines
        if line and not line.startswith("#") and ("errors_total" in line or "dlq" in line.lower())
    ]


class _HttpIngressBase(unittest.TestCase):
    def _start(self, router, cls=HttpClient):
        client = cls("http_in", router, listen_host="127.0.0.1", listen_port=0)
        client.subscribe("in/#")
        client.connect()
        self.addCleanup(client.disconnect)
        return client

    def _post(self, client, headers, path="/in/t", body=b"payload"):
        conn = http.client.HTTPConnection("127.0.0.1", client.bound_port, timeout=5)
        try:
            conn.request("POST", path, body=body, headers=headers)
            resp = conn.getresponse()
            resp.read()
            return resp.status
        finally:
            conn.close()


class HttpInboundTests(_HttpIngressBase):
    def test_trace_headers_extracted_any_case(self):
        for names in (("traceparent", "tracestate"), ("TraceParent", "TRACESTATE"), ("TRACEPARENT", "TraceState")):
            with self.subTest(names=names):
                router = traced_router()
                client = self._start(router)
                status = self._post(client, {names[0]: TRACEPARENT, names[1]: "a=1"})
                self.assertEqual(status, 200)
                kwargs = router.route.call_args.kwargs
                self.assertEqual(kwargs["trace_headers"], {"traceparent": TRACEPARENT, "tracestate": "a=1"})
                self.assertEqual(router.route.call_args.args[:2], ("http_in", "in/t"))

    def test_webhook_alias_extracts_too(self):
        router = traced_router()
        client = self._start(router, WebhookClient)
        self.assertEqual(self._post(client, {"traceparent": TRACEPARENT}), 200)
        self.assertEqual(router.route.call_args.kwargs["trace_headers"], {"traceparent": TRACEPARENT})

    def test_absent_headers_route_normally(self):
        router = traced_router()
        client = self._start(router)
        self.assertEqual(self._post(client, {}), 200)
        self.assertNotIn("trace_headers", router.route.call_args.kwargs)

    def test_malformed_traceparent_routes_normally_without_carrier(self):
        for bad in (TRACEPARENT.upper(), "garbage", "00-" + "0" * 32 + "-" + PARENT_ID + "-01", " " + TRACEPARENT):
            with self.subTest(value=bad):
                router = traced_router()
                client = self._start(router)
                self.assertEqual(self._post(client, {"traceparent": bad, "tracestate": "a=1"}), 200)
                self.assertNotIn("trace_headers", router.route.call_args.kwargs)

    def test_oversize_traceparent_is_ignored(self):
        router = traced_router()
        client = self._start(router)
        self.assertEqual(self._post(client, {"traceparent": TRACEPARENT + "-" + "x" * 700}), 200)
        self.assertNotIn("trace_headers", router.route.call_args.kwargs)

    def test_tracing_inactive_never_reads_carrier(self):
        router = MagicMock()
        client = self._start(router)
        with patch("postoffice.plugins.http_client.carrier_from_pairs") as extract, \
             patch("postoffice.plugins.http_client.carrier_from_mapping", create=True) as extract_map:
            status = self._post(client, {"traceparent": TRACEPARENT, "tracestate": "a=1"})
        self.assertEqual(status, 200)
        extract.assert_not_called()
        extract_map.assert_not_called()
        self.assertEqual(set(router.route.call_args.kwargs), {"ack_fn", "nack_fn"})

    def test_none_tracer_is_inactive(self):
        router = MagicMock()
        router.tracer = None
        client = self._start(router)
        self.assertEqual(self._post(client, {"traceparent": TRACEPARENT}), 200)
        self.assertEqual(set(router.route.call_args.kwargs), {"ack_fn", "nack_fn"})


class HttpOutboundTests(unittest.TestCase):
    def _publish(self, **kwargs):
        client = WebhookClient("wh", MagicMock(), url="http://127.0.0.1:9/hook", bearer_token="tok")
        client.connect()
        captured = {}

        def fake_urlopen(req, timeout=None, context=None):
            captured["req"] = req
            resp = MagicMock()
            resp.status = 200
            resp.__enter__.return_value = resp
            return resp

        with patch("urllib.request.urlopen", fake_urlopen):
            client.publish("out/t", b"body", **kwargs)
        return {k.lower(): v for k, v in captured["req"].header_items()}

    def test_trace_headers_are_sent_with_existing_headers(self):
        headers = self._publish(trace_headers={"traceparent": TRACEPARENT, "tracestate": TRACESTATE})
        self.assertEqual(headers["traceparent"], TRACEPARENT)
        self.assertEqual(headers["tracestate"], TRACESTATE)
        self.assertEqual(headers["content-type"], "application/octet-stream")
        self.assertEqual(headers["x-postoffice-topic"], "out/t")
        self.assertEqual(headers["authorization"], "Bearer tok")

    def test_without_trace_headers_request_headers_are_unchanged(self):
        headers = self._publish()
        self.assertEqual(
            set(headers), {"content-type", "x-postoffice-topic", "authorization"}
        )

    def test_control_characters_are_not_sent(self):
        for bad in ("a=1\r\nX-Evil: 1", "a=1\nb=2", "a=1\x00", "a=1\x7f", "café=1"):
            with self.subTest(value=bad):
                headers = self._publish(trace_headers={"traceparent": TRACEPARENT, "tracestate": bad})
                self.assertEqual(headers["traceparent"], TRACEPARENT)
                self.assertNotIn("tracestate", headers)
                self.assertNotIn("x-evil", headers)
        headers = self._publish(trace_headers={"traceparent": "00-x\r\nX-Evil: 1"})
        self.assertNotIn("traceparent", headers)
        self.assertNotIn("x-evil", headers)

    def test_non_dict_and_foreign_keys_send_nothing(self):
        headers = self._publish(trace_headers="traceparent")
        self.assertNotIn("traceparent", headers)
        headers = self._publish(trace_headers={"x-secret": "no", "traceparent": 7})
        self.assertEqual(set(headers), {"content-type", "x-postoffice-topic", "authorization"})


class WsEnvelopeTests(unittest.TestCase):
    CORPUS = [
        b"topic:payload",
        b"plain_message",
        b"\xff\xfe\xfd",
        b'{"topic": "t/2", "payload": "hi"}',
        b'{"topic": "t/3", "payload_b64": "aGk="}',
        b'{"topic": "t/4", "payload_b64": "!!!not-base64"}',
        b'{"topic": "t/5"}',
        b'{bad json: here',
        b'{"no_topic": 1}',
        b"",
    ]

    def test_decode_with_trace_reads_envelope_fields(self):
        raw = json.dumps({
            "topic": "t/1", "payload_b64": base64.b64encode(b"hi").decode(),
            "traceparent": TRACEPARENT, "tracestate": "a=1",
        }).encode()
        self.assertEqual(
            decode_ws_envelope_with_trace(raw),
            ("t/1", b"hi", {"traceparent": TRACEPARENT, "tracestate": "a=1"}),
        )

    def test_decode_with_trace_plain_payload_variant(self):
        raw = json.dumps({"topic": "t/1", "payload": "hi", "traceparent": TRACEPARENT}).encode()
        self.assertEqual(
            decode_ws_envelope_with_trace(raw), ("t/1", b"hi", {"traceparent": TRACEPARENT})
        )

    def test_carrierless_forms_match_the_plain_decoder_with_none_carrier(self):
        for raw in self.CORPUS:
            with self.subTest(raw=raw):
                topic, payload, carrier = decode_ws_envelope_with_trace(raw)
                self.assertEqual((topic, payload), decode_ws_envelope(raw))
                self.assertIsNone(carrier)

    def test_hostile_trace_fields_give_none_carrier_and_same_topic_payload(self):
        base = {"topic": "t/1", "payload": "hi"}
        hostile = [
            {"traceparent": 12345},
            {"traceparent": ["a"]},
            {"traceparent": {"x": 1}},
            {"traceparent": None},
            {"traceparent": TRACEPARENT + "-" + "x" * 600},
            {"traceparent": TRACEPARENT.upper()},
            {"tracestate": "a=1"},
        ]
        for extra in hostile:
            with self.subTest(extra=extra):
                raw = json.dumps({**base, **extra}).encode()
                self.assertEqual(decode_ws_envelope_with_trace(raw), ("t/1", b"hi", None))

    def test_non_str_tracestate_is_dropped_but_traceparent_kept(self):
        raw = json.dumps({"topic": "t", "payload": "x", "traceparent": TRACEPARENT, "tracestate": 5}).encode()
        self.assertEqual(
            decode_ws_envelope_with_trace(raw), ("t", b"x", {"traceparent": TRACEPARENT})
        )

    def test_carrier_in_unparseable_envelope_is_not_trusted(self):
        raw = json.dumps({"topic": "t/4", "payload_b64": "!!!", "traceparent": TRACEPARENT}).encode()
        topic, payload, carrier = decode_ws_envelope_with_trace(raw)
        self.assertEqual((topic, payload), decode_ws_envelope(raw))
        self.assertIsNone(carrier)

    def test_plain_decoder_keeps_its_two_tuple_shape_for_traced_envelopes(self):
        raw = json.dumps({"topic": "t/1", "payload": "hi", "traceparent": TRACEPARENT}).encode()
        result = decode_ws_envelope(raw)
        self.assertEqual(result, ("t/1", b"hi"))
        self.assertEqual(len(result), 2)

    def test_encode_without_trace_headers_is_byte_identical(self):
        expected = json.dumps({"topic": "t/1", "payload_b64": base64.b64encode(b"\x00\x01").decode("ascii")}).encode()
        self.assertEqual(encode_ws_envelope("t/1", b"\x00\x01"), expected)
        self.assertEqual(encode_ws_envelope("t/1", b"\x00\x01", None), expected)
        self.assertEqual(encode_ws_envelope("t/1", b"\x00\x01", {}), expected)

    def test_encode_with_trace_headers_adds_string_fields(self):
        raw = encode_ws_envelope("t/1", b"hi", {"traceparent": TRACEPARENT, "tracestate": TRACESTATE})
        doc = json.loads(raw)
        self.assertEqual(doc["traceparent"], TRACEPARENT)
        self.assertEqual(doc["tracestate"], TRACESTATE)
        self.assertEqual(decode_ws_envelope(raw), ("t/1", b"hi"))
        self.assertEqual(
            decode_ws_envelope_with_trace(raw),
            ("t/1", b"hi", {"traceparent": TRACEPARENT, "tracestate": TRACESTATE}),
        )

    def test_encode_ignores_foreign_keys_and_non_str_values(self):
        raw = encode_ws_envelope("t", b"x", {"traceparent": TRACEPARENT, "tracestate": 3, "x-secret": "no"})
        doc = json.loads(raw)
        self.assertEqual(set(doc), {"topic", "payload_b64", "traceparent"})

    def test_encode_control_characters_stay_json_escaped(self):
        raw = encode_ws_envelope("t", b"x", {"traceparent": TRACEPARENT, "tracestate": "a=1\r\n\"}"})
        self.assertNotIn(b"\r", raw)
        self.assertNotIn(b"\n", raw)
        doc = json.loads(raw)
        self.assertEqual(doc["topic"], "t")


class _WsLoopBase(unittest.TestCase):
    def _client(self, router):
        client = WebSocketClient("ws_in", router)
        self.addCleanup(self._close_all)
        return client

    def _close_all(self):
        for s in getattr(self, "_socks", []):
            try:
                s.close()
            except OSError:
                pass

    def _run_loop(self, client, frames):
        """Feeds frames through ``_read_loop`` synchronously; the loop ends at EOF."""
        reader, writer = socket.socketpair()
        self._socks = [reader, writer]
        for frame in frames:
            writer.sendall(frame)
        writer.shutdown(socket.SHUT_WR)
        client._sock = reader
        client._connected = True
        client._read_loop(reader)

    @staticmethod
    def _text_frame(raw):
        return encode_ws_frame(raw, opcode=OPCODE_TEXT, mask=False)


class WsReadLoopTests(_WsLoopBase):
    def test_traced_frame_passes_trace_headers(self):
        router = traced_router()
        client = self._client(router)
        raw = encode_ws_envelope("in/t", b"hi", {"traceparent": TRACEPARENT, "tracestate": "a=1"})
        self._run_loop(client, [self._text_frame(raw)])
        router.route.assert_called_once_with(
            "ws_in", "in/t", b"hi", ack_fn=None, nack_fn=None,
            trace_headers={"traceparent": TRACEPARENT, "tracestate": "a=1"},
        )

    def test_carrierless_frame_calls_on_message_exactly_as_today(self):
        router = traced_router()
        client = self._client(router)
        client.on_message = MagicMock()
        self._run_loop(client, [
            self._text_frame(b"in/t:hello"),
            self._text_frame(encode_ws_envelope("in/u", b"x")),
            self._text_frame(b"raw-without-topic"),
        ])
        self.assertEqual(
            client.on_message.call_args_list,
            [(("in/t", b"hello"),), (("in/u", b"x"),), (("default", b"raw-without-topic"),)],
        )

    def test_tracing_inactive_uses_plain_decoder_even_with_carrier(self):
        router = MagicMock()
        client = self._client(router)
        client.on_message = MagicMock()
        raw = encode_ws_envelope("in/t", b"hi", {"traceparent": TRACEPARENT})
        with patch("postoffice.plugins.websocket_client.decode_ws_envelope_with_trace") as traced:
            self._run_loop(client, [self._text_frame(raw)])
        traced.assert_not_called()
        client.on_message.assert_called_once_with("in/t", b"hi")

    def test_none_tracer_is_inactive(self):
        router = MagicMock()
        router.tracer = None
        client = self._client(router)
        client.on_message = MagicMock()
        raw = encode_ws_envelope("in/t", b"hi", {"traceparent": TRACEPARENT})
        self._run_loop(client, [self._text_frame(raw)])
        client.on_message.assert_called_once_with("in/t", b"hi")


class WsPublishTests(_WsLoopBase):
    def _publish(self, **kwargs):
        client = WebSocketClient("ws_out", MagicMock())
        reader, writer = socket.socketpair()
        self._socks = [reader, writer]
        self.addCleanup(self._close_all)
        client._sock = writer
        client._connected = True
        client.publish("out/t", b"hi", **kwargs)
        opcode, payload, masked = read_ws_frame(reader)
        self.assertEqual(opcode, OPCODE_TEXT)
        self.assertTrue(masked)
        return payload

    def test_publish_with_trace_headers_round_trips(self):
        payload = self._publish(trace_headers={"traceparent": TRACEPARENT, "tracestate": TRACESTATE})
        self.assertEqual(
            decode_ws_envelope_with_trace(payload),
            ("out/t", b"hi", {"traceparent": TRACEPARENT, "tracestate": TRACESTATE}),
        )

    def test_publish_without_trace_headers_is_unchanged(self):
        payload = self._publish()
        self.assertEqual(payload, encode_ws_envelope("out/t", b"hi"))
        self.assertNotIn(b"traceparent", payload)

    def test_buffered_publish_keeps_trace_headers(self):
        client = WebSocketClient("ws_out", MagicMock(), enable_publish_buffer=True)
        carrier = {"traceparent": TRACEPARENT}
        client.publish("out/t", b"hi", trace_headers=carrier)
        self.assertEqual(client._publish_buffer[0].kwargs["trace_headers"], carrier)


class CarrierlessIngressTests(_HttpIngressBase, _WsLoopBase):
    """Real Router and active Tracer: absent or malformed context starts a new root trace (D-11)."""

    def setUp(self):
        self.spans = []
        self.router = Router(metrics_manager=MetricsManager())
        self.router.tracer = Tracer(self.spans.append)
        self.target = MagicMock()
        self.target.name = "dst"
        self.target.protocol_name = "kafka"
        self.target.publish.side_effect = lambda *a, **k: k["on_confirm"]()
        self.router.register_client(self.target)

    def _assert_root_routed_and_clean(self):
        self.target.publish.assert_called_once()
        ingress = [s for s in self.spans if s.name == "ingress"]
        self.assertEqual(len(ingress), 1)
        self.assertIsNone(ingress[0].parent_span_id)
        self.assertEqual(ingress[0].kind, 5)
        self.assertEqual(error_or_dlq_samples(self.router), [])
        # the new root trace is still propagated onward
        self.assertIn("traceparent", self.target.publish.call_args.kwargs["trace_headers"])

    def test_http_without_headers_is_a_new_root_and_acked(self):
        src = HttpClient("src", self.router, listen_host="127.0.0.1", listen_port=0)
        self.router.register_client(src)
        self.router.add_route("src", "in/#", "dst", "out/t")
        src.subscribe("in/#")
        src.connect()
        self.addCleanup(src.disconnect)
        self.assertEqual(self._post(src, {}), 200)
        self._assert_root_routed_and_clean()

    def test_http_malformed_traceparent_is_a_new_root_and_acked(self):
        src = HttpClient("src", self.router, listen_host="127.0.0.1", listen_port=0)
        self.router.register_client(src)
        self.router.add_route("src", "in/#", "dst", "out/t")
        src.subscribe("in/#")
        src.connect()
        self.addCleanup(src.disconnect)
        self.assertEqual(self._post(src, {"traceparent": TRACEPARENT.upper(), "tracestate": "a=1"}), 200)
        self._assert_root_routed_and_clean()
        self.assertNotIn("tracestate", self.target.publish.call_args.kwargs["trace_headers"])

    def test_http_valid_traceparent_continues_the_trace(self):
        src = HttpClient("src", self.router, listen_host="127.0.0.1", listen_port=0)
        self.router.register_client(src)
        self.router.add_route("src", "in/#", "dst", "out/t")
        src.subscribe("in/#")
        src.connect()
        self.addCleanup(src.disconnect)
        self.assertEqual(self._post(src, {"traceparent": TRACEPARENT, "tracestate": "a=1"}), 200)
        ingress = [s for s in self.spans if s.name == "ingress"][0]
        self.assertEqual(ingress.trace_id, TRACE_ID)
        self.assertEqual(ingress.parent_span_id, PARENT_ID)
        out = self.target.publish.call_args.kwargs["trace_headers"]
        self.assertTrue(out["traceparent"].startswith(f"00-{TRACE_ID}-"))
        self.assertEqual(out["tracestate"], "a=1")

    def test_websocket_raw_frame_is_a_new_root_and_routed(self):
        src = WebSocketClient("src", self.router)
        self.router.register_client(src)
        self.router.add_route("src", "in/t", "dst", "out/t")
        self._run_loop(src, [self._text_frame(b"in/t:hello")])
        self._assert_root_routed_and_clean()

    def test_websocket_malformed_trace_field_is_a_new_root_and_routed(self):
        src = WebSocketClient("src", self.router)
        self.router.register_client(src)
        self.router.add_route("src", "in/t", "dst", "out/t")
        raw = json.dumps({
            "topic": "in/t", "payload": "x", "traceparent": {"nested": True}, "tracestate": 9,
        }).encode()
        self._run_loop(src, [self._text_frame(raw)])
        self._assert_root_routed_and_clean()

    def test_websocket_valid_envelope_continues_the_trace(self):
        src = WebSocketClient("src", self.router)
        self.router.register_client(src)
        self.router.add_route("src", "in/t", "dst", "out/t")
        raw = encode_ws_envelope("in/t", b"x", {"traceparent": TRACEPARENT})
        self._run_loop(src, [self._text_frame(raw)])
        ingress = [s for s in self.spans if s.name == "ingress"][0]
        self.assertEqual(ingress.trace_id, TRACE_ID)
        self.assertEqual(ingress.parent_span_id, PARENT_ID)


if __name__ == "__main__":
    unittest.main()
