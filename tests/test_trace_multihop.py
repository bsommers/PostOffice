"""One trace across several relay hops (Phase 12, plan 07, OTEL-04, phase success criterion 3).

Each hop is its own ``Router`` with its own ``TraceExporter`` posting to one loopback ``FakeOtlpCollector``;
the adapters are the real ``MqttClient``/``KafkaClient``/``AmqpClient``/``HttpClient`` with the broker
libraries mocked. The headers a hop injects are captured at its carrier and fed to the next hop exactly as
the broker would deliver them. Scenario B puts the native engine in the middle.

Needs a freshly built ``libpostoffice.so`` for scenario B.
"""

import os
import sys
import time
import unittest
from unittest import mock
from unittest.mock import MagicMock

import pika
from paho.mqtt.packettypes import PacketTypes
from paho.mqtt.properties import Properties

sys.path.insert(0, os.path.dirname(__file__))
from fakes_otlp_collector import FakeOtlpCollector, flatten_spans, span_attr_map, wait_until  # noqa: E402
from native_otlp_helpers import env_with  # noqa: E402

import postoffice.plugins  # noqa: E402,F401  (registers the adapters)
from postoffice.metrics import MetricsManager  # noqa: E402
from postoffice.native import NativeEngine  # noqa: E402
from postoffice.otel.config import OtelConfig  # noqa: E402
from postoffice.otel.trace_export import TraceExporter  # noqa: E402
from postoffice.otel.tracing import carrier_from_pairs  # noqa: E402
from postoffice.registry import ClientRegistry  # noqa: E402
from postoffice.router import Router  # noqa: E402

TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736"
PARENT_ID = "00f067aa0ba902b7"
TP_SAMPLED = f"00-{TRACE_ID}-{PARENT_ID}-01"
TP_UNSAMPLED = f"00-{TRACE_ID}-{PARENT_ID}-00"
PAYLOAD = b'{"card":"4111-1111-1111-1111","note":"classified-payload"}'
SECRET = "hunter2-foreign-header"


class _Response:
    status = 200

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class Chain:
    """Builds hops on demand against one collector and records every captured carrier."""

    def __init__(self, test, collector):
        self.test = test
        self.collector = collector
        self.exporters = []
        self.carriers = {}  # hop name -> traceparent string injected at that hop's egress
        self.states = {}

    def _router(self):
        metrics = MetricsManager()
        router = Router(metrics_manager=metrics)
        config = OtelConfig(
            endpoint=self.collector.url + "/v1/traces",
            resource_attributes={"service.name": "postoffice-multihop"},
        )
        exporter = TraceExporter(config, metrics, flush_interval_s=0.05)
        exporter.start()
        self.test.addCleanup(exporter.stop)
        router.tracer = exporter.tracer
        self.exporters.append(exporter)
        return router

    # -- hop 1: MQTT (3.1.1 or 5) -> Kafka
    def hop_mqtt_to_kafka(self, user_properties, mqtt_version=None):
        router = self._router()
        extra = {} if mqtt_version is None else {"mqtt_version": mqtt_version}
        with mock.patch("postoffice.plugins.mqtt_client.mqtt.Client"):
            src = ClientRegistry.create_client("mqtt", "mqtt_in", router, **extra)
        dst = ClientRegistry.create_client("kafka", "kafka_out", router)
        dst.producer = MagicMock()
        router.register_client(src)
        router.register_client(dst)
        router.add_route("mqtt_in", "devices/d1", "kafka_out", "orders.in")

        msg = MagicMock()
        msg.topic = "devices/d1"
        msg.payload = PAYLOAD
        msg.qos = 0
        if user_properties is None:
            msg.properties = None
        else:
            props = Properties(PacketTypes.PUBLISH)
            props.UserProperty = list(user_properties)
            msg.properties = props
        src._on_message(src.client, None, msg)

        produced = dst.producer.produce.call_args.kwargs
        headers = list(produced.get("headers") or [])
        produced["callback"](None, MagicMock())
        self.carriers["hop1"] = dict((k, v.decode("utf-8")) for k, v in headers)
        return headers

    # -- hop 2: Kafka -> AMQP
    def hop_kafka_to_amqp(self, kafka_headers):
        router = self._router()
        src = ClientRegistry.create_client("kafka", "kafka_in", router)
        dst = ClientRegistry.create_client("amqp", "amqp_out", router)
        dst.channel = MagicMock()
        dst.connection = MagicMock()
        dst.connection.add_callback_threadsafe.side_effect = lambda cb: cb()
        router.register_client(src)
        router.register_client(dst)
        router.add_route("kafka_in", "orders.in", "amqp_out", "orders.q")

        record = MagicMock()
        record.error.return_value = None
        record.topic.return_value = "orders.in"
        record.value.return_value = PAYLOAD
        record.key.return_value = b"k"
        record.partition.return_value = 0
        record.offset.return_value = 7
        record.headers.return_value = kafka_headers
        consumer = MagicMock()
        src.consumer = consumer

        def poll(_timeout):
            if poll.calls == 0:
                poll.calls += 1
                src._stop_event.set()
                return record
            return None

        poll.calls = 0
        consumer.poll.side_effect = poll
        src._consume_loop()
        props = dst.channel.basic_publish.call_args.kwargs["properties"]
        self.carriers["hop2"] = dict(props.headers or {})
        return props

    # -- hop 3: AMQP -> HTTP
    def hop_amqp_to_http(self, amqp_headers):
        router = self._router()
        src = ClientRegistry.create_client("amqp", "amqp_in", router)
        dst = ClientRegistry.create_client("http", "http_out", router, url="http://127.0.0.1:9/hook")
        dst._connected = True
        router.register_client(src)
        router.register_client(dst)
        router.add_route("amqp_in", "orders.q", "http_out", "orders.http")
        conn = MagicMock()
        conn.is_open = True
        conn.add_callback_threadsafe.side_effect = lambda cb: cb()
        src.connection = conn
        method = MagicMock()
        method.delivery_tag = 9
        method.exchange = ""
        method.routing_key = "orders.q"
        props = pika.BasicProperties(headers=amqp_headers)
        with mock.patch("postoffice.plugins.http_client.urllib.request.urlopen", return_value=_Response()) as urlopen:
            src._on_message(MagicMock(), method, props, PAYLOAD, auto_ack=True)
        request = urlopen.call_args.args[0]
        sent = {k.lower(): v for k, v in request.header_items()}
        self.carriers["hop3"] = {k: sent[k] for k in ("traceparent", "tracestate") if k in sent}
        return sent

    def spans(self, expected, timeout=5.0):
        wait_until(lambda: len(flatten_spans(list(self.collector.requests))) >= expected, timeout=timeout)
        time.sleep(0.2)
        return flatten_spans(list(self.collector.requests))



def by_hop(spans):
    """``{source_broker: {"ingress": span, "route": span, "egress": span}}``."""
    hops = {}
    for span in spans:
        broker = span_attr_map(span)["postoffice.source_broker"]
        hops.setdefault(broker, {})[span["name"]] = span
    return hops


def parent_of(traceparent):
    return traceparent.split("-")[2]


class MultiHopTests(unittest.TestCase):
    def setUp(self):
        self.collector = FakeOtlpCollector().start()
        self.addCleanup(self.collector.stop)
        self.chain = Chain(self, self.collector)

    def assert_no_leaks(self):
        body = b"".join(r.body for r in self.collector.requests)
        for needle in (PAYLOAD, b"4111", b"classified-payload", SECRET.encode(), b"00-" + TRACE_ID.encode()):
            self.assertNotIn(needle, body)

    # -- A: all Python, MQTT 5 -> Kafka -> AMQP -> HTTP
    def test_a_mqtt5_kafka_amqp_http_is_one_trace_with_correct_links(self):
        chain = self.chain
        kafka_headers = chain.hop_mqtt_to_kafka(
            [("traceparent", TP_SAMPLED), ("tracestate", "a=1"), ("x-secret", SECRET)], mqtt_version=5
        )
        amqp_props = chain.hop_kafka_to_amqp(kafka_headers)
        http_sent = chain.hop_amqp_to_http(amqp_props.headers)

        spans = chain.spans(9)
        self.assertEqual(len(spans), 9)
        self.assertEqual({s["traceId"] for s in spans}, {TRACE_ID})
        hops = by_hop(spans)
        self.assertEqual(set(hops), {"mqtt_in", "kafka_in", "amqp_in"})
        for chain_spans in hops.values():
            self.assertEqual(set(chain_spans), {"ingress", "route", "egress"})
            self.assertEqual(chain_spans["route"]["parentSpanId"], chain_spans["ingress"]["spanId"])
            self.assertEqual(chain_spans["egress"]["parentSpanId"], chain_spans["route"]["spanId"])
            self.assertEqual(
                (chain_spans["ingress"]["kind"], chain_spans["route"]["kind"], chain_spans["egress"]["kind"]),
                (5, 1, 4),
            )
            for span in chain_spans.values():
                self.assertEqual(span["status"]["code"], 1)

        # hop 1 ingress is a child of the incoming remote span; later hops of the previous egress
        self.assertEqual(hops["mqtt_in"]["ingress"]["parentSpanId"], PARENT_ID)
        self.assertEqual(hops["kafka_in"]["ingress"]["parentSpanId"], hops["mqtt_in"]["egress"]["spanId"])
        self.assertEqual(hops["amqp_in"]["ingress"]["parentSpanId"], hops["kafka_in"]["egress"]["spanId"])

        # what each carrier held: 00-<trace id>-<previous egress span id>-01
        self.assertEqual(
            chain.carriers["hop1"]["traceparent"], f"00-{TRACE_ID}-{hops['mqtt_in']['egress']['spanId']}-01"
        )
        self.assertEqual(
            chain.carriers["hop2"]["traceparent"], f"00-{TRACE_ID}-{hops['kafka_in']['egress']['spanId']}-01"
        )
        self.assertEqual(parent_of(http_sent["traceparent"]), hops["amqp_in"]["egress"]["spanId"])
        self.assertEqual(http_sent["traceparent"], f"00-{TRACE_ID}-{hops['amqp_in']['egress']['spanId']}-01")

        # the foreign header never travels
        self.assertNotIn("x-secret", chain.carriers["hop1"])
        self.assertNotIn(SECRET, repr(chain.carriers))

        # tracestate a=1 verbatim on every hop and every span
        for hop in ("hop1", "hop2", "hop3"):
            self.assertEqual(chain.carriers[hop]["tracestate"], "a=1", hop)
        for span in spans:
            self.assertEqual(span["traceState"], "a=1")
        self.assert_no_leaks()

    # -- B: Python -> native engine -> Python
    def test_b_native_middle_hop_continues_the_same_trace(self):
        chain = self.chain
        kafka_headers = chain.hop_mqtt_to_kafka(
            [("traceparent", TP_SAMPLED), ("tracestate", "a=1")], mqtt_version=5
        )
        carrier = carrier_from_pairs(kafka_headers)
        self.assertIsNotNone(carrier)

        env = env_with(
            OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=self.collector.url + "/v1/traces",
            OTEL_BSP_SCHEDULE_DELAY="50",
        )
        with mock.patch.dict(os.environ, env, clear=True):
            engine = NativeEngine()
            self.addCleanup(engine.stop_otlp_export)
            engine.start_otlp_export()
        engine.register_broker("kafka_in", "kafka", {})
        engine.register_broker("amqp_out", "amqp", {})
        engine.add_route("kafka_in", "orders.in", "amqp_out", "orders.q", {})
        outcome = engine.route("kafka_in", "orders.in", PAYLOAD, source_kwargs={"trace_headers": carrier}, now_sec=10.0)
        trace = outcome["published"][0]["trace"]
        engine.end_egress(trace["span"], True)

        amqp_headers = {"traceparent": trace["traceparent"], "tracestate": trace["tracestate"]}
        chain.hop_amqp_to_http(amqp_headers)

        spans = chain.spans(9)
        self.assertEqual(len(spans), 9)
        self.assertEqual({s["traceId"] for s in spans}, {TRACE_ID})
        hops = by_hop(spans)
        self.assertEqual(set(hops), {"mqtt_in", "kafka_in", "amqp_in"})
        for chain_spans in hops.values():
            self.assertEqual(set(chain_spans), {"ingress", "route", "egress"})
            self.assertEqual(chain_spans["route"]["parentSpanId"], chain_spans["ingress"]["spanId"])
            self.assertEqual(chain_spans["egress"]["parentSpanId"], chain_spans["route"]["spanId"])
        self.assertEqual(hops["mqtt_in"]["ingress"]["parentSpanId"], PARENT_ID)
        self.assertEqual(hops["kafka_in"]["ingress"]["parentSpanId"], hops["mqtt_in"]["egress"]["spanId"])
        # the native egress span id is what the next hop was handed, and its ingress parent
        self.assertEqual(parent_of(trace["traceparent"]), hops["kafka_in"]["egress"]["spanId"])
        self.assertEqual(hops["amqp_in"]["ingress"]["parentSpanId"], hops["kafka_in"]["egress"]["spanId"])
        self.assertEqual(chain.carriers["hop3"]["traceparent"][:36], f"00-{TRACE_ID}-")
        self.assertEqual(
            parent_of(chain.carriers["hop3"]["traceparent"]), hops["amqp_in"]["egress"]["spanId"]
        )
        for span in spans:
            self.assertEqual(span["traceState"], "a=1")
        self.assert_no_leaks()

    # -- C: no carrier at the start
    def test_c_carrierless_first_hop_starts_a_root_and_later_hops_continue_it(self):
        chain = self.chain
        kafka_headers = chain.hop_mqtt_to_kafka(None)  # MQTT 3.1.1: no properties at all
        amqp_props = chain.hop_kafka_to_amqp(kafka_headers)
        http_sent = chain.hop_amqp_to_http(amqp_props.headers)

        spans = chain.spans(9)
        self.assertEqual(len(spans), 9)
        trace_ids = {s["traceId"] for s in spans}
        self.assertEqual(len(trace_ids), 1)
        self.assertNotEqual(trace_ids, {TRACE_ID})
        hops = by_hop(spans)
        self.assertNotIn("parentSpanId", hops["mqtt_in"]["ingress"])
        self.assertEqual(hops["kafka_in"]["ingress"]["parentSpanId"], hops["mqtt_in"]["egress"]["spanId"])
        self.assertEqual(hops["amqp_in"]["ingress"]["parentSpanId"], hops["kafka_in"]["egress"]["spanId"])
        self.assertEqual(parent_of(http_sent["traceparent"]), hops["amqp_in"]["egress"]["spanId"])
        self.assertNotIn("tracestate", http_sent)
        for span in spans:
            self.assertNotIn("traceState", span)
        self.assert_no_leaks()

    # -- D: unsampled chain
    def test_d_unsampled_chain_exports_nothing_and_keeps_flag_00(self):
        chain = self.chain
        kafka_headers = chain.hop_mqtt_to_kafka([("traceparent", TP_UNSAMPLED)], mqtt_version=5)
        amqp_props = chain.hop_kafka_to_amqp(kafka_headers)
        http_sent = chain.hop_amqp_to_http(amqp_props.headers)

        time.sleep(0.4)  # several flush intervals of every exporter
        self.assertEqual(flatten_spans(list(self.collector.requests)), [])
        for hop in ("hop1", "hop2"):
            tp = chain.carriers[hop]["traceparent"]
            self.assertTrue(tp.startswith(f"00-{TRACE_ID}-"), tp)
            self.assertTrue(tp.endswith("-00"), tp)
        self.assertTrue(http_sent["traceparent"].startswith(f"00-{TRACE_ID}-"))
        self.assertTrue(http_sent["traceparent"].endswith("-00"))
        # each hop mints its own parent id, never repeating the incoming remote one
        parents = {parent_of(chain.carriers[h]["traceparent"]) for h in ("hop1", "hop2")}
        parents.add(parent_of(http_sent["traceparent"]))
        self.assertEqual(len(parents), 3)
        self.assertNotIn(PARENT_ID, parents)


if __name__ == "__main__":
    unittest.main()
