"""Trace context propagation through the MQTT 5, NanoMQ, AMQP and Kafka adapters (Phase 12, OTEL-04).

Hermetic: real ``paho`` ``Properties`` and ``pika.BasicProperties``, ``mqtt.Client``/``Consumer``/``Producer``
patched, no sockets. Inbound header values are untrusted; the tracing-off path must be unchanged.
"""

import unittest
from unittest.mock import MagicMock, patch

import paho.mqtt.client as paho_client
import pika
from paho.mqtt.packettypes import PacketTypes
from paho.mqtt.properties import Properties

from postoffice.metrics import MetricsManager
from postoffice.otel.tracing import Tracer
from postoffice.plugins.amqp_client import AmqpClient
from postoffice.plugins.kafka_client import KafkaClient
from postoffice.plugins.mqtt_client import MqttClient
from postoffice.plugins.nanomq_client import NanoMqClient
from postoffice.router import Router
from postoffice.validation import plugin_kwargs

TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736"
PARENT_ID = "00f067aa0ba902b7"
TRACEPARENT = f"00-{TRACE_ID}-{PARENT_ID}-01"
TRACESTATE = "a=1,b=2"


def traced_router():
    """A router stand-in with a real Tracer (so ``active_tracer`` is non-None) and a recording ``route``."""
    router = MagicMock()
    router.tracer = Tracer(lambda span: None)
    return router


def props_with(user_properties):
    props = Properties(PacketTypes.PUBLISH)
    if user_properties:
        props.UserProperty = list(user_properties)
    return props


def mqtt_message(topic="devices/d1", payload=b"hello", qos=1, properties=None):
    msg = MagicMock()
    msg.topic = topic
    msg.payload = payload
    msg.qos = qos
    msg.properties = properties
    return msg


class ExplodingProperties:
    """Fails loudly on any attribute access: proves a carrier is never read."""

    def __getattr__(self, name):
        raise AssertionError(f"carrier attribute {name!r} was read")


def route_kwargs(router):
    return router.route.call_args.kwargs


class MqttVersionOptionTests(unittest.TestCase):
    @patch("postoffice.plugins.mqtt_client.mqtt.Client")
    def test_default_construction_is_unchanged(self, MockClient):
        MqttClient("m", MagicMock())
        MockClient.assert_called_once_with(paho_client.CallbackAPIVersion.VERSION2, client_id="m")

    @patch("postoffice.plugins.mqtt_client.mqtt.Client")
    def test_explicit_version_four_is_unchanged(self, MockClient):
        MqttClient("m", MagicMock(), mqtt_version=4)
        MockClient.assert_called_once_with(paho_client.CallbackAPIVersion.VERSION2, client_id="m")

    @patch("postoffice.plugins.mqtt_client.mqtt.Client")
    def test_version_five_adds_protocol_keyword(self, MockClient):
        MqttClient("m", MagicMock(), mqtt_version=5)
        MockClient.assert_called_once_with(
            paho_client.CallbackAPIVersion.VERSION2, client_id="m", protocol=paho_client.MQTTv5
        )

    @patch("postoffice.plugins.mqtt_client.mqtt.Client")
    def test_invalid_versions_raise_value_error(self, MockClient):
        for bad in (3, 6, "5", None, True, False, 5.0, 4.0, 0):
            with self.subTest(value=bad):
                with self.assertRaises(ValueError):
                    MqttClient("m", MagicMock(), mqtt_version=bad)
        MockClient.assert_not_called()

    @patch("postoffice.plugins.mqtt_client.mqtt.Client")
    def test_nanomq_forwards_version_and_defaults_to_four(self, MockClient):
        client = NanoMqClient("n", MagicMock())
        self.assertEqual(client.mqtt_version, 4)
        MockClient.assert_called_once_with(paho_client.CallbackAPIVersion.VERSION2, client_id="n")
        MockClient.reset_mock()
        v5 = NanoMqClient("n5", MagicMock(), mqtt_version=5)
        self.assertEqual(v5.mqtt_version, 5)
        MockClient.assert_called_once_with(
            paho_client.CallbackAPIVersion.VERSION2, client_id="n5", protocol=paho_client.MQTTv5
        )
        with self.assertRaises(ValueError):
            NanoMqClient("bad", MagicMock(), mqtt_version=3)

    @patch("postoffice.plugins.mqtt_client.mqtt.Client")
    def test_reload_security_rebuilds_with_same_protocol(self, MockClient):
        client = MqttClient("m", MagicMock(), mqtt_version=5)
        MockClient.reset_mock()
        client.reload_security({"tls_enabled": False})
        MockClient.assert_called_once_with(
            paho_client.CallbackAPIVersion.VERSION2, client_id="m", protocol=paho_client.MQTTv5
        )
        default = MqttClient("d", MagicMock())
        MockClient.reset_mock()
        default.reload_security({"tls_enabled": False})
        MockClient.assert_called_once_with(paho_client.CallbackAPIVersion.VERSION2, client_id="d")

    def test_option_is_visible_to_control_plane_validation(self):
        self.assertIs(plugin_kwargs("mqtt")["mqtt_version"], int)
        self.assertIs(plugin_kwargs("nanomq")["mqtt_version"], int)


@patch("postoffice.plugins.mqtt_client.mqtt.Client")
class MqttInboundTests(unittest.TestCase):
    def test_v5_user_properties_become_trace_headers(self, MockClient):
        router = traced_router()
        client = MqttClient("mqtt_in", router, mqtt_version=5)
        props = props_with([("traceparent", TRACEPARENT), ("TraceState", "a=1")])
        client._on_message(client.client, None, mqtt_message(properties=props, qos=1))
        router.route.assert_called_once_with(
            "mqtt_in", "devices/d1", b"hello", ack_fn=None, nack_fn=None, qos=1,
            trace_headers={"traceparent": TRACEPARENT, "tracestate": "a=1"},
        )

    def test_mixed_case_traceparent_key_is_matched(self, MockClient):
        router = traced_router()
        client = MqttClient("mqtt_in", router, mqtt_version=5)
        props = props_with([("TraceParent", TRACEPARENT)])
        client._on_message(client.client, None, mqtt_message(properties=props))
        self.assertEqual(route_kwargs(router)["trace_headers"], {"traceparent": TRACEPARENT})

    def test_unrelated_and_hostile_properties_are_ignored(self, MockClient):
        router = traced_router()
        client = MqttClient("mqtt_in", router, mqtt_version=5)
        props = props_with([
            ("traceparent", 12345),
            ("tracestate", b"\xff\xfe"),
            ("authorization", "Bearer secret"),
        ])
        client._on_message(client.client, None, mqtt_message(properties=props))
        self.assertNotIn("trace_headers", route_kwargs(router))
        router.route.assert_called_once()

    def test_oversize_traceparent_is_ignored(self, MockClient):
        router = traced_router()
        client = MqttClient("mqtt_in", router, mqtt_version=5)
        props = props_with([("traceparent", TRACEPARENT + "-" + "x" * 600)])
        client._on_message(client.client, None, mqtt_message(properties=props))
        self.assertNotIn("trace_headers", route_kwargs(router))

    def test_properties_without_user_property_route_normally(self, MockClient):
        router = traced_router()
        client = MqttClient("mqtt_in", router, mqtt_version=5)
        client._on_message(client.client, None, mqtt_message(properties=props_with([])))
        self.assertNotIn("trace_headers", route_kwargs(router))
        self.assertEqual(route_kwargs(router)["qos"], 1)

    def test_mqtt_311_properties_none_routes_normally(self, MockClient):
        router = traced_router()
        client = MqttClient("mqtt_in", router)
        client._on_message(client.client, None, mqtt_message(properties=None))
        router.route.assert_called_once_with(
            "mqtt_in", "devices/d1", b"hello", ack_fn=None, nack_fn=None, qos=1
        )

    def test_tracing_inactive_magicmock_router_never_reads_properties(self, MockClient):
        router = MagicMock()
        client = MqttClient("mqtt_ing", router, mqtt_version=5)
        client._on_message(client.client, None, mqtt_message(properties=ExplodingProperties(), qos=2))
        router.route.assert_called_once_with(
            "mqtt_ing", "devices/d1", b"hello", ack_fn=None, nack_fn=None, qos=2
        )

    def test_tracing_inactive_none_tracer_never_reads_properties(self, MockClient):
        router = MagicMock()
        router.tracer = None
        client = MqttClient("mqtt_ing", router, mqtt_version=5)
        client._on_message(client.client, None, mqtt_message(properties=ExplodingProperties(), qos=0))
        router.route.assert_called_once_with(
            "mqtt_ing", "devices/d1", b"hello", ack_fn=None, nack_fn=None, qos=0
        )

    def test_nanomq_inherits_extraction(self, MockClient):
        router = traced_router()
        client = NanoMqClient("nano_in", router, mqtt_version=5)
        props = props_with([("traceparent", TRACEPARENT)])
        client._on_message(client.client, None, mqtt_message(properties=props))
        self.assertEqual(route_kwargs(router)["trace_headers"], {"traceparent": TRACEPARENT})


@patch("postoffice.plugins.mqtt_client.mqtt.Client")
class MqttOutboundTests(unittest.TestCase):
    def _client(self, MockClient, version=None, **kwargs):
        paho = MockClient.return_value
        paho.is_connected.return_value = True
        paho.publish.return_value = MagicMock(rc=0, mid=1)
        extra = {} if version is None else {"mqtt_version": version}
        return MqttClient("m", MagicMock(), **extra, **kwargs), paho

    def test_v5_injects_lowercase_user_properties(self, MockClient):
        client, paho = self._client(MockClient, 5)
        client.publish(
            "out/topic", b"x", qos=1, retain=True,
            trace_headers={"traceparent": TRACEPARENT, "tracestate": TRACESTATE},
        )
        paho.publish.assert_called_once()
        args, kwargs = paho.publish.call_args
        self.assertEqual(args, ("out/topic", b"x"))
        self.assertEqual(kwargs["qos"], 1)
        self.assertTrue(kwargs["retain"])
        self.assertEqual(
            kwargs["properties"].UserProperty,
            [("traceparent", TRACEPARENT), ("tracestate", TRACESTATE)],
        )
        self.assertNotIn("trace_headers", kwargs)

    def test_v5_traceparent_only(self, MockClient):
        client, paho = self._client(MockClient, 5)
        client.publish("out", b"x", trace_headers={"traceparent": TRACEPARENT})
        props = paho.publish.call_args.kwargs["properties"]
        self.assertEqual(props.UserProperty, [("traceparent", TRACEPARENT)])

    def test_v5_ignores_foreign_keys_and_non_str_values(self, MockClient):
        client, paho = self._client(MockClient, 5)
        client.publish(
            "out", b"x",
            trace_headers={"traceparent": TRACEPARENT, "x-secret": "no", "tracestate": 7},
        )
        props = paho.publish.call_args.kwargs["properties"]
        self.assertEqual(props.UserProperty, [("traceparent", TRACEPARENT)])

    def test_default_311_client_never_injects(self, MockClient):
        client, paho = self._client(MockClient)
        client.publish("out", b"x", qos=0, trace_headers={"traceparent": TRACEPARENT})
        paho.publish.assert_called_once_with("out", b"x", qos=0, retain=False)

    def test_v5_without_trace_headers_has_no_properties(self, MockClient):
        client, paho = self._client(MockClient, 5)
        client.publish("out", b"x", qos=1)
        paho.publish.assert_called_once_with("out", b"x", qos=1, retain=False)

    def test_buffered_publish_keeps_trace_headers_and_injects_on_flush(self, MockClient):
        paho = MockClient.return_value
        paho.is_connected.return_value = False
        paho.publish.return_value = MagicMock(rc=0, mid=2)
        client = MqttClient("m", MagicMock(), mqtt_version=5, enable_publish_buffer=True)
        carrier = {"traceparent": TRACEPARENT}
        client.publish("out", b"x", qos=1, trace_headers=carrier)
        paho.publish.assert_not_called()
        self.assertEqual(client._publish_buffer[0].kwargs["trace_headers"], carrier)
        paho.is_connected.return_value = True
        client.flush_publish_buffer()
        props = paho.publish.call_args.kwargs["properties"]
        self.assertEqual(props.UserProperty, [("traceparent", TRACEPARENT)])

    def test_nanomq_v5_injects(self, MockClient):
        paho = MockClient.return_value
        paho.is_connected.return_value = True
        paho.publish.return_value = MagicMock(rc=0, mid=3)
        client = NanoMqClient("n", MagicMock(), mqtt_version=5)
        client.publish("out", b"x", trace_headers={"traceparent": TRACEPARENT})
        props = paho.publish.call_args.kwargs["properties"]
        self.assertEqual(props.UserProperty, [("traceparent", TRACEPARENT)])


def amqp_properties(headers=..., delivery_mode=None):
    kwargs = {}
    if delivery_mode is not None:
        kwargs["delivery_mode"] = delivery_mode
    if headers is not ...:
        kwargs["headers"] = headers
    return pika.BasicProperties(**kwargs)


def amqp_method(routing_key="sensors.temp", exchange="ex"):
    method = MagicMock()
    method.delivery_tag = 5
    method.exchange = exchange
    method.routing_key = routing_key
    return method


class AmqpInboundTests(unittest.TestCase):
    def _deliver(self, router, properties, auto_ack=True):
        client = AmqpClient("amqp_in", router)
        client._on_message(MagicMock(), amqp_method(), properties, b"body", auto_ack=auto_ack)
        return router.route.call_args

    def test_bytes_and_str_mixed_case_headers(self):
        router = traced_router()
        props = amqp_properties({"traceparent": TRACEPARENT.encode(), "TraceState": "a=1"}, delivery_mode=2)
        call = self._deliver(router, props)
        self.assertEqual(call.args, ("amqp_in", "sensors.temp", b"body"))
        self.assertEqual(call.kwargs["trace_headers"], {"traceparent": TRACEPARENT, "tracestate": "a=1"})
        self.assertEqual(call.kwargs["exchange"], "ex")
        self.assertEqual(call.kwargs["delivery_mode"], 2)

    def test_headers_none_gives_no_carrier(self):
        call = self._deliver(traced_router(), amqp_properties(None, delivery_mode=1))
        self.assertNotIn("trace_headers", call.kwargs)
        self.assertEqual(call.kwargs["delivery_mode"], 1)

    def test_missing_headers_attribute_gives_no_carrier(self):
        class NoHeaders:
            delivery_mode = 2

        call = self._deliver(traced_router(), NoHeaders())
        self.assertNotIn("trace_headers", call.kwargs)
        self.assertEqual(call.kwargs["delivery_mode"], 2)

    def test_non_mapping_headers_give_no_carrier(self):
        call = self._deliver(traced_router(), amqp_properties(["traceparent", TRACEPARENT]))
        self.assertNotIn("trace_headers", call.kwargs)

    def test_non_text_value_is_ignored(self):
        call = self._deliver(traced_router(), amqp_properties({"traceparent": 42}))
        self.assertNotIn("trace_headers", call.kwargs)

    def test_invalid_utf8_value_is_ignored(self):
        call = self._deliver(traced_router(), amqp_properties({"traceparent": b"\xff\xfe\xfd"}))
        self.assertNotIn("trace_headers", call.kwargs)

    def test_malformed_traceparent_is_ignored(self):
        call = self._deliver(traced_router(), amqp_properties({"traceparent": TRACEPARENT.upper()}))
        self.assertNotIn("trace_headers", call.kwargs)

    def test_tracing_inactive_never_reads_headers(self):
        class ExplodingHeaders:
            delivery_mode = 2

            @property
            def headers(self):
                raise AssertionError("headers were read with tracing inactive")

        router = MagicMock()
        call = self._deliver(router, ExplodingHeaders())
        self.assertEqual(call.args, ("amqp_in", "sensors.temp", b"body"))
        self.assertEqual(set(call.kwargs), {"ack_fn", "nack_fn", "exchange", "delivery_mode"})

    def test_manual_ack_still_wired_when_traced(self):
        router = traced_router()
        props = amqp_properties({"traceparent": TRACEPARENT})
        call = self._deliver(router, props, auto_ack=False)
        self.assertIsNotNone(call.kwargs["ack_fn"])
        self.assertIsNotNone(call.kwargs["nack_fn"])
        self.assertIn("trace_headers", call.kwargs)


class AmqpOutboundTests(unittest.TestCase):
    def _client(self):
        client = AmqpClient("amqp_out", MagicMock())
        client.channel = MagicMock()
        client.connection = MagicMock()
        client.connection.add_callback_threadsafe.side_effect = lambda cb: cb()
        return client

    def test_trace_headers_become_amqp_headers(self):
        client = self._client()
        client.publish(
            "q", b"m", exchange="ex", delivery_mode=2,
            trace_headers={"traceparent": TRACEPARENT, "tracestate": TRACESTATE},
        )
        kwargs = client.channel.basic_publish.call_args.kwargs
        self.assertEqual(kwargs["exchange"], "ex")
        self.assertEqual(kwargs["routing_key"], "q")
        self.assertEqual(kwargs["body"], b"m")
        self.assertEqual(kwargs["properties"].delivery_mode, 2)
        self.assertEqual(
            kwargs["properties"].headers, {"traceparent": TRACEPARENT, "tracestate": TRACESTATE}
        )

    def test_without_trace_headers_properties_are_unchanged(self):
        client = self._client()
        client.publish("q", b"m", exchange="ex")
        props = client.channel.basic_publish.call_args.kwargs["properties"]
        self.assertIsNone(props.headers)
        self.assertEqual(props.delivery_mode, 1)

    def test_non_dict_or_foreign_trace_headers_inject_nothing(self):
        client = self._client()
        client.publish("q", b"m", exchange="ex", trace_headers="traceparent")
        client.publish("q", b"m", exchange="ex", trace_headers={"x-secret": "no", "traceparent": 5})
        for call in client.channel.basic_publish.call_args_list:
            self.assertIsNone(call.kwargs["properties"].headers)

    def test_trace_headers_never_reach_pika(self):
        client = self._client()
        client.publish("q", b"m", exchange="ex", trace_headers={"traceparent": TRACEPARENT})
        self.assertNotIn("trace_headers", client.channel.basic_publish.call_args.kwargs)


def kafka_message(headers, topic="orders.in"):
    msg = MagicMock()
    msg.error.return_value = None
    msg.topic.return_value = topic
    msg.value.return_value = b"v"
    msg.key.return_value = b"k"
    msg.partition.return_value = 0
    msg.offset.return_value = 7
    if isinstance(headers, Exception):
        msg.headers.side_effect = headers
    else:
        msg.headers.return_value = headers
    return msg


@patch("postoffice.plugins.kafka_client.Consumer")
@patch("postoffice.plugins.kafka_client.Producer")
class KafkaPropagationTests(unittest.TestCase):
    def _consume(self, router, msg):
        client = KafkaClient("kafka_in", router)
        consumer = MagicMock()
        client.consumer = consumer

        def poll(_timeout):
            client._stop_event.set()
            return msg

        consumer.poll.side_effect = poll
        client._consume_loop()
        return router.route.call_args

    def test_pairs_with_mixed_case_and_none_values(self, _P, _C):
        router = traced_router()
        msg = kafka_message([
            ("TraceParent", TRACEPARENT.encode()), ("x", None), ("tracestate", b"a=1"),
        ])
        call = self._consume(router, msg)
        self.assertEqual(call.kwargs["trace_headers"], {"traceparent": TRACEPARENT, "tracestate": "a=1"})
        self.assertEqual(call.kwargs["key"], b"k")

    def test_headers_none_gives_no_carrier(self, _P, _C):
        call = self._consume(traced_router(), kafka_message(None))
        self.assertNotIn("trace_headers", call.kwargs)

    def test_non_utf8_value_gives_no_carrier(self, _P, _C):
        call = self._consume(traced_router(), kafka_message([("traceparent", b"\xff\xfe\xfd")]))
        self.assertNotIn("trace_headers", call.kwargs)

    def test_headers_call_failure_is_swallowed(self, _P, _C):
        router = traced_router()
        call = self._consume(router, kafka_message(RuntimeError("boom")))
        self.assertNotIn("trace_headers", call.kwargs)
        router.route.assert_called_once()

    def test_tracing_inactive_never_calls_headers(self, _P, _C):
        router = MagicMock()
        msg = kafka_message([("traceparent", TRACEPARENT.encode())])
        call = self._consume(router, msg)
        msg.headers.assert_not_called()
        self.assertNotIn("trace_headers", call.kwargs)

    def test_outbound_headers_are_lowercase_bytes(self, MockProducer, _C):
        client = KafkaClient("kafka_out", MagicMock())
        client.producer = MockProducer.return_value
        client.publish(
            "out", b"v", trace_headers={"traceparent": TRACEPARENT, "tracestate": TRACESTATE},
        )
        produced = client.producer.produce.call_args.kwargs
        self.assertEqual(
            produced["headers"],
            [("traceparent", TRACEPARENT.encode()), ("tracestate", TRACESTATE.encode())],
        )
        self.assertNotIn("trace_headers", produced)

    def test_outbound_without_trace_headers_has_no_headers(self, MockProducer, _C):
        client = KafkaClient("kafka_out", MagicMock())
        client.producer = MockProducer.return_value
        client.publish("out", b"v", key=b"k")
        produced = client.producer.produce.call_args.kwargs
        self.assertNotIn("headers", produced)
        self.assertNotIn("trace_headers", produced)

    def test_outbound_skips_unencodable_and_foreign_values(self, MockProducer, _C):
        client = KafkaClient("kafka_out", MagicMock())
        client.producer = MockProducer.return_value
        client.publish(
            "out", b"v",
            trace_headers={"traceparent": TRACEPARENT, "tracestate": "\ud800", "x-secret": "no"},
        )
        produced = client.producer.produce.call_args.kwargs
        self.assertEqual(produced["headers"], [("traceparent", TRACEPARENT.encode())])


class CarrierlessIngressTests(unittest.TestCase):
    """Real Router and active Tracer: absent or malformed context starts a new root trace (D-11)."""

    def setUp(self):
        self.spans = []
        self.router = Router(metrics_manager=MetricsManager())
        self.router.tracer = Tracer(self.spans.append)
        self.target = MagicMock()
        self.target.name = "dst"
        self.target.protocol_name = "kafka"
        self.router.register_client(self.target)

    def _baseline_samples(self):
        """Counter samples of an identical run with tracing off (the traced run must add none)."""
        router = Router(metrics_manager=MetricsManager())
        target = MagicMock()
        target.name = "dst"
        target.protocol_name = "kafka"
        router.register_client(target)
        return router, target

    @staticmethod
    def _samples(router):
        lines = router.metrics.get_metrics_text().splitlines()
        return sorted(
            line.rsplit(" ", 1)[0] for line in lines
            if line and not line.startswith("#") and "duration" not in line and "_created" not in line
        )

    def _assert_root_routed_and_clean(self):
        self.target.publish.assert_called_once()
        ingress = [s for s in self.spans if s.name == "ingress"]
        self.assertEqual(len(ingress), 1)
        self.assertIsNone(ingress[0].parent_span_id)
        self.assertEqual(ingress[0].kind, 5)
        self.assertFalse(
            [s for s in self._samples(self.router) if "errors_total" in s or "dlq" in s.lower()]
        )

    @patch("postoffice.plugins.mqtt_client.mqtt.Client")
    def test_mqtt_311_starts_root_trace_and_routes(self, MockClient):
        src = MqttClient("src", self.router)
        self.router.register_client(src)
        self.router.add_route("src", "in/t", "dst", "out/t")
        src._on_message(src.client, None, mqtt_message(topic="in/t", properties=None))
        self._assert_root_routed_and_clean()
        # the new root trace is still propagated onward
        self.assertIn("traceparent", self.target.publish.call_args.kwargs["trace_headers"])

    def test_headerless_amqp_starts_root_trace_routes_and_acks(self):
        src = AmqpClient("src", self.router)
        self.router.register_client(src)
        self.router.add_route("src", "in.t", "dst", "out.t")
        conn = MagicMock()
        conn.is_open = True
        conn.add_callback_threadsafe.side_effect = lambda cb: cb()
        src.connection = conn
        ch = MagicMock()
        self.target.publish.side_effect = lambda *a, **k: k["on_confirm"]()
        src._on_message(ch, amqp_method("in.t"), amqp_properties(None), b"x", auto_ack=False)
        self._assert_root_routed_and_clean()
        ch.basic_ack.assert_called_once_with(delivery_tag=5)
        ch.basic_nack.assert_not_called()

    def test_malformed_amqp_traceparent_starts_root_trace_routes_and_acks(self):
        src = AmqpClient("src", self.router)
        self.router.register_client(src)
        self.router.add_route("src", "in.t", "dst", "out.t")
        conn = MagicMock()
        conn.is_open = True
        conn.add_callback_threadsafe.side_effect = lambda cb: cb()
        src.connection = conn
        ch = MagicMock()
        self.target.publish.side_effect = lambda *a, **k: k["on_confirm"]()
        bad = amqp_properties({"traceparent": TRACEPARENT.upper(), "tracestate": "a=1"})
        src._on_message(ch, amqp_method("in.t"), bad, b"x", auto_ack=False)
        self._assert_root_routed_and_clean()
        ch.basic_ack.assert_called_once_with(delivery_tag=5)
        ch.basic_nack.assert_not_called()
        # the malformed context and its tracestate are discarded: no inherited trace id
        self.assertNotEqual(
            [s for s in self.spans if s.name == "ingress"][0].trace_id, TRACE_ID.upper()
        )
        self.assertNotIn("tracestate", self.target.publish.call_args.kwargs["trace_headers"])

    @patch("postoffice.plugins.kafka_client.Consumer")
    @patch("postoffice.plugins.kafka_client.Producer")
    def test_headerless_kafka_starts_root_trace_routes_and_acks(self, _P, _C):
        src = KafkaClient("src", self.router)
        self.router.register_client(src)
        self.router.add_route("src", "in.t", "dst", "out.t")
        consumer = MagicMock()
        src.consumer = consumer
        msg = kafka_message(None, topic="in.t")

        def poll(_timeout):
            src._stop_event.set()
            return msg

        consumer.poll.side_effect = poll
        self.target.publish.side_effect = lambda *a, **k: k["on_confirm"]()
        src._consume_loop()
        self._assert_root_routed_and_clean()
        consumer.commit.assert_called_once()

    def test_no_new_metric_sample_versus_tracing_off(self):
        """Traced carrier-less ingress records the same counter samples as the untraced path."""
        off_router, off_target = self._baseline_samples()
        for router, target in ((off_router, off_target), (self.router, self.target)):
            src = AmqpClient("src", router)
            router.register_client(src)
            router.add_route("src", "in.t", "dst", "out.t")
            conn = MagicMock()
            conn.is_open = True
            conn.add_callback_threadsafe.side_effect = lambda cb: cb()
            src.connection = conn
            target.publish.side_effect = lambda *a, **k: k["on_confirm"]()
            src._on_message(MagicMock(), amqp_method("in.t"), amqp_properties(None), b"x", auto_ack=False)
        off_router.tracer = None
        self.assertEqual(self._samples(off_router), self._samples(self.router))


if __name__ == "__main__":
    unittest.main()
