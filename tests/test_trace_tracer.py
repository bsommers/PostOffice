"""End-to-end tracer slice (Phase 12, OTEL-03 / OTEL-04): Kafka ingress -> Router -> Kafka egress -> OTLP.

A mocked Kafka consumer delivers a record carrying a W3C ``traceparent``; the real Router, two real
``KafkaClient`` adapters (``Consumer``/``Producer`` patched) and a real ``TraceExporter`` produce one
connected ingress/route/egress trace at a loopback ``FakeOtlpCollector``.
"""

import base64
import os
import sys
import unittest
from unittest import mock
from unittest.mock import MagicMock

sys.path.insert(0, os.path.dirname(__file__))
from fakes_otlp_collector import FakeOtlpCollector, wait_until  # noqa: E402

from postoffice.metrics import MetricsManager  # noqa: E402
from postoffice.otel.config import OtelConfig  # noqa: E402
from postoffice.otel.trace_export import TraceExporter  # noqa: E402
from postoffice.plugins.kafka_client import KafkaClient  # noqa: E402
from postoffice.registry import ClientRegistry  # noqa: E402
from postoffice.router import Router  # noqa: E402

TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736"
PARENT_ID = "00f067aa0ba902b7"
TRACEPARENT = f"00-{TRACE_ID}-{PARENT_ID}-01"
PAYLOAD = b'{"card":"4111-1111-1111-1111","note":"classified-payload"}'


def flatten_spans(requests):
    spans = []
    for req in requests:
        if req.path != "/v1/traces" or not isinstance(req.json, dict):
            continue
        for rs in req.json.get("resourceSpans", []):
            for ss in rs.get("scopeSpans", []):
                spans.extend(ss.get("spans", []))
    return spans


def find_span(spans, name):
    for span in spans:
        if span.get("name") == name:
            return span
    return None


def span_attr_map(span):
    out = {}
    for kv in span.get("attributes", []):
        value = kv["value"]
        out[kv["key"]] = value.get("stringValue", value.get("intValue"))
    return out


def _kafka_message(headers):
    msg = MagicMock()
    msg.error.return_value = None
    msg.topic.return_value = "orders.in"
    msg.value.return_value = PAYLOAD
    msg.key.return_value = b"k1"
    msg.partition.return_value = 0
    msg.offset.return_value = 7
    msg.headers.return_value = headers
    return msg


class KafkaToKafkaTraceTests(unittest.TestCase):
    def setUp(self):
        self.collector = FakeOtlpCollector().start()
        self.addCleanup(self.collector.stop)
        self.metrics = MetricsManager()
        self.router = Router(metrics_manager=self.metrics)
        self.src = ClientRegistry.create_client("kafka", "src", self.router)
        self.dst = ClientRegistry.create_client("kafka", "dst", self.router)
        self.router.register_client(self.src)
        self.router.register_client(self.dst)
        self.router.add_route("src", "orders.in", "dst", "orders.out")
        self.src.consumer = MagicMock()
        self.dst.producer = MagicMock()
        self.exporter = None

    def _enable_tracing(self):
        config = OtelConfig(
            endpoint=self.collector.url + "/v1/traces",
            resource_attributes={"service.name": "postoffice-test"},
        )
        self.exporter = TraceExporter(config, self.metrics, flush_interval_s=0.05)
        self.exporter.start()
        self.addCleanup(self.exporter.stop)
        self.router.tracer = self.exporter.tracer

    def _deliver(self, msg):
        """Runs the source consume loop for exactly one record and returns the egress delivery callback."""
        consumer = self.src.consumer

        def poll(_timeout):
            if poll.calls == 0:
                poll.calls += 1
                self.src._stop_event.set()
                return msg
            return None

        poll.calls = 0
        consumer.poll.side_effect = poll
        self.src._consume_loop()
        return self.dst.producer.produce.call_args.kwargs

    def _confirm(self, produced):
        produced["callback"](None, MagicMock())

    def test_kafka_to_kafka_trace_is_continued(self):
        self._enable_tracing()
        msg = _kafka_message([("traceparent", TRACEPARENT.encode()), ("x-secret", b"hunter2")])
        produced = self._deliver(msg)
        self._confirm(produced)

        self.assertTrue(wait_until(lambda: len(flatten_spans(self.collector.requests)) >= 3))
        spans = flatten_spans(self.collector.requests)
        self.assertEqual(len(spans), 3)
        ingress, route, egress = (find_span(spans, n) for n in ("ingress", "route", "egress"))
        self.assertEqual(ingress["kind"], 5)
        self.assertEqual(ingress["parentSpanId"], PARENT_ID)
        self.assertEqual(ingress["traceId"], TRACE_ID)
        self.assertEqual(route["kind"], 1)
        self.assertEqual(route["parentSpanId"], ingress["spanId"])
        self.assertEqual(egress["kind"], 4)
        self.assertEqual(egress["parentSpanId"], route["spanId"])
        self.assertEqual(egress["status"]["code"], 1)
        self.assertEqual({s["traceId"] for s in spans}, {TRACE_ID})
        self.assertTrue(all(r.path == "/v1/traces" for r in self.collector.requests))
        # the source record is acknowledged only after the egress confirm
        self.src.consumer.commit.assert_called_once()

    def test_outgoing_record_carries_child_traceparent(self):
        self._enable_tracing()
        produced = self._deliver(_kafka_message([("traceparent", TRACEPARENT.encode())]))
        self._confirm(produced)
        self.assertTrue(wait_until(lambda: len(flatten_spans(self.collector.requests)) >= 3))
        egress = find_span(flatten_spans(self.collector.requests), "egress")
        self.assertEqual(
            produced["headers"],
            [("traceparent", f"00-{TRACE_ID}-{egress['spanId']}-01".encode("ascii"))],
        )
        self.assertNotIn("trace_headers", produced)

    def test_exported_spans_hold_whitelisted_attributes_and_no_payload(self):
        self._enable_tracing()
        msg = _kafka_message([
            ("traceparent", TRACEPARENT.encode()),
            ("x-secret", b"hunter2"),
            ("authorization", b"Bearer tok-9f8e7d"),
        ])
        produced = self._deliver(msg)
        self._confirm(produced)
        self.assertTrue(wait_until(lambda: len(flatten_spans(self.collector.requests)) >= 3))
        spans = flatten_spans(self.collector.requests)

        self.assertEqual(
            set(span_attr_map(find_span(spans, "egress"))),
            {
                "postoffice.route_id", "postoffice.source_broker", "postoffice.target_broker",
                "messaging.system", "messaging.destination.name", "messaging.message.body.size",
            },
        )
        attrs = span_attr_map(find_span(spans, "egress"))
        self.assertEqual(attrs["postoffice.route_id"], "src:orders.in->dst:orders.out")
        self.assertEqual(attrs["messaging.system"], "kafka")
        self.assertEqual(attrs["messaging.destination.name"], "orders.out")
        self.assertEqual(attrs["messaging.message.body.size"], str(len(PAYLOAD)))

        body = b"".join(r.body for r in self.collector.requests)
        for needle in (PAYLOAD, base64.b64encode(PAYLOAD), PAYLOAD.hex().encode(),
                       b"classified-payload", b"hunter2", b"tok-9f8e7d"):
            self.assertNotIn(needle, body)

    def test_tracing_off_leaves_publish_and_consume_unchanged(self):
        self.assertIsNone(self.router.tracer)
        msg = _kafka_message([("traceparent", TRACEPARENT.encode())])
        with mock.patch.object(self.dst, "publish", wraps=self.dst.publish) as publish:
            produced = self._deliver(msg)
        self.assertNotIn("headers", produced)
        self.assertNotIn("trace_headers", publish.call_args.kwargs)
        msg.headers.assert_not_called()

    def test_record_without_headers_starts_a_new_root_trace(self):
        self._enable_tracing()
        produced = self._deliver(_kafka_message(None))
        self._confirm(produced)
        self.assertTrue(wait_until(lambda: len(flatten_spans(self.collector.requests)) >= 3))
        spans = flatten_spans(self.collector.requests)
        ingress = find_span(spans, "ingress")
        self.assertNotIn("parentSpanId", ingress)
        self.assertEqual(len({s["traceId"] for s in spans}), 1)
        self.assertEqual(len(ingress["traceId"]), 32)
        self.src.consumer.commit.assert_called_once()


if __name__ == "__main__":
    unittest.main()
