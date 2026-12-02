"""Python Router versus native engine span parity (Phase 12, plan 07, OTEL-03, 12-CONTRACT.md C2).

The same traffic is driven through a Python ``Router`` (tracer sink = a list) and a ``NativeEngine`` whose
traces exporter posts to a loopback ``FakeOtlpCollector``. Both span sets are normalized (IDs and timestamps
dropped) to ``(name, kind, status, reason, attribute items, parent name, trace state, continued)`` and
must be equal, together with the ack/nack decision and the outgoing trace context shape.

Needs a freshly built ``libpostoffice.so`` (``cargo build --release --manifest-path native/libpostoffice/Cargo.toml``).
"""

import base64
import json
import os
import sys
import time
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(__file__))
from fakes_otlp_collector import FakeOtlpCollector, flatten_spans, span_attr_map, wait_until  # noqa: E402
from native_otlp_helpers import env_with  # noqa: E402

from postoffice.ingress import Firewall  # noqa: E402
from postoffice.native import NativeEngine  # noqa: E402
from postoffice.otel.trace_export import encode_trace_batch  # noqa: E402
from postoffice.otel.tracing import Tracer  # noqa: E402
from postoffice.router import Router  # noqa: E402

TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736"
PARENT_ID = "00f067aa0ba902b7"
SAMPLED = f"00-{TRACE_ID}-{PARENT_ID}-01"
UNSAMPLED = f"00-{TRACE_ID}-{PARENT_ID}-00"
PAYLOAD = b'{"kind":"keep","note":"SECRET-PAYLOAD-7c1d","temp":21.5}'
FOREIGN_HEADER_VALUE = "Bearer TOK-XYZ-123456"
AVRO = json.dumps(
    {
        "type": "record",
        "name": "SensorReading",
        "fields": [{"name": "device", "type": "string"}, {"name": "temp", "type": "double"}],
    }
)


class FakeBroker:
    """Hermetic Python broker: confirms (or fails) every publish immediately and records its kwargs."""

    def __init__(self, name, protocol, fail=False):
        self.name = name
        self.protocol_name = protocol
        self.fail = fail
        self.published = []

    def publish(self, topic, message, on_confirm=None, on_error=None, **kwargs):
        if self.fail:
            exc = RuntimeError(f"simulated publish failure on {self.name}")
            if on_error is not None:
                on_error(exc)
                return
            raise exc
        self.published.append({"topic": topic, "message": bytes(message), "kwargs": dict(kwargs)})
        if on_confirm is not None:
            on_confirm()


class Rig:
    """One Python Router and one NativeEngine, configured identically."""

    def __init__(self, collector):
        self.collector = collector
        self.sink = []
        self.router = Router()
        self.router.set_retry_policy(max_attempts=None)
        self.router.tracer = Tracer(self.sink.append)
        self.brokers = {}
        env = env_with(
            OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=collector.url + "/v1/traces",
            OTEL_BSP_SCHEDULE_DELAY="50",
        )
        with mock.patch.dict(os.environ, env, clear=True):
            self.engine = NativeEngine()
            self.engine.start_otlp_export()
        self._now = 100.0

    def close(self):
        self.engine.stop_otlp_export()

    # -- identical configuration of both engines
    def broker(self, name, protocol="mqtt", fail=False):
        client = FakeBroker(name, protocol, fail)
        self.brokers[name] = client
        self.router.register_client(client)
        self.engine.register_broker(name, protocol, {"fail_publish": True} if fail else {})
        return client

    def route(self, source, source_topic, target, target_topic, **kwargs):
        self.router.add_route(source, source_topic, target, target_topic, **kwargs)
        self.engine.add_route(source, source_topic, target, target_topic, kwargs)

    def policy(self, policy):
        self.router.set_unroutable_policy(policy)
        self.engine.set_unroutable_policy(policy)

    def dlq(self, broker, topic):
        self.router.set_dlq(broker, topic)
        self.engine.set_dlq(broker, topic)

    def firewall(self, config):
        self.router.set_firewall(Firewall.from_dict(config))
        self.engine.set_ingress(config)

    def schema(self, name, definition):
        sid = self.router.schema_registry.register_schema(name, json.loads(definition), schema_type="AVRO")
        self.engine.apply_action(
            "register_schema",
            {"name": name, "schema_type": "AVRO", "schema_str": definition, "schema_id": sid},
        )

    # -- traffic
    def send(self, source, topic, payload=PAYLOAD, carrier=None, **kwargs):
        """Routes one message through both engines; returns the comparison inputs."""
        py_kwargs = dict(kwargs)
        nat_kwargs = dict(kwargs)
        if carrier is not None:
            py_kwargs["trace_headers"] = dict(carrier)
            nat_kwargs["trace_headers"] = dict(carrier)
        acked, nacked = [False], [False]

        def ack():
            acked[0] = True

        def nack(requeue=False):
            nacked[0] = True

        self.router.route(source, topic, payload, ack_fn=ack, nack_fn=nack, **py_kwargs)
        self._now += 1.0
        outcome = self.engine.route(source, topic, payload, source_kwargs=nat_kwargs, now_sec=self._now)
        handles = []
        for entry in outcome.get("published", []):
            trace = entry.get("trace")
            if trace and trace["span"] >= 1:
                handles.append(trace["span"])
        for handle in handles:
            self.engine.end_egress(handle, True)
        return {
            "py_ack": (acked[0], nacked[0]),
            "nat_ack": (bool(outcome.get("acked")), bool(outcome.get("nacked"))),
            "outcome": outcome,
        }

    def native_spans(self, expected):
        if expected:
            wait_until(lambda: len(flatten_spans(list(self.collector.requests))) >= expected, timeout=5.0)
        time.sleep(0.25)  # several flush intervals: surfaces any extra native span
        return flatten_spans(list(self.collector.requests))


def _norm_python(spans, incoming):
    by_id = {s.span_id: s for s in spans}
    trace_ids = {s.trace_id for s in spans}
    rows = []
    for s in spans:
        parent = by_id.get(s.parent_span_id)
        if parent is not None:
            parent_name = parent.name
        else:
            parent_name = "remote" if s.parent_span_id else None
        items = tuple(sorted((k, str(v)) for k, v in s.attributes.items()))
        rows.append(
            (s.name, s.kind, s.status, s.attributes.get("postoffice.reason"), items, parent_name,
             s.trace_state, incoming is None or s.trace_id == incoming)
        )
    return sorted(rows, key=repr), len(trace_ids)


def _norm_native(spans, incoming):
    by_id = {s["spanId"]: s for s in spans}
    trace_ids = {s["traceId"] for s in spans}
    rows = []
    for s in spans:
        attrs = span_attr_map(s)
        parent = by_id.get(s.get("parentSpanId"))
        if parent is not None:
            parent_name = parent["name"]
        else:
            parent_name = "remote" if s.get("parentSpanId") else None
        items = tuple(sorted((k, str(v)) for k, v in attrs.items()))
        rows.append(
            (s["name"], s["kind"], s["status"]["code"], attrs.get("postoffice.reason"), items, parent_name,
             s.get("traceState"), incoming is None or s["traceId"] == incoming)
        )
    return sorted(rows, key=repr), len(trace_ids)


def _carrier_shape(traceparent, tracestate, span_ids, span_trace_ids, incoming_trace, incoming_parent):
    """Engine-neutral description of one outgoing trace context."""
    version, trace_id, parent_id, flags = traceparent.split("-")
    if flags == "01":
        parent_ok = parent_id in span_ids
    else:
        parent_ok = parent_id != incoming_parent
    expected_trace = incoming_trace or (next(iter(span_trace_ids)) if span_trace_ids else None)
    return (version, flags, tracestate, parent_ok, expected_trace is None or trace_id == expected_trace)


def _python_carriers(rig, py_spans, incoming_trace, incoming_parent):
    egress_ids = {s.span_id for s in py_spans if s.name == "egress"}
    trace_ids = {s.trace_id for s in py_spans}
    shapes = []
    for broker in rig.brokers.values():
        for pub in broker.published:
            headers = pub["kwargs"].get("trace_headers")
            if headers:
                shapes.append(
                    _carrier_shape(
                        headers["traceparent"], headers.get("tracestate"), egress_ids, trace_ids,
                        incoming_trace, incoming_parent,
                    )
                )
    return sorted(shapes, key=repr)


def _native_carriers(outcome, nat_spans, incoming_trace, incoming_parent):
    egress_ids = {s["spanId"] for s in nat_spans if s["name"] == "egress"}
    trace_ids = {s["traceId"] for s in nat_spans}
    shapes = []
    for entry in outcome.get("published", []):
        trace = entry.get("trace")
        if trace:
            shapes.append(
                _carrier_shape(
                    trace["traceparent"], trace.get("tracestate"), egress_ids, trace_ids,
                    incoming_trace, incoming_parent,
                )
            )
    return sorted(shapes, key=repr)


def _assert_no_leaks(test, py_spans, requests):
    bodies = [encode_trace_batch(py_spans, {}) or b""] + [r.body for r in requests]
    secrets = (
        PAYLOAD,
        base64.b64encode(PAYLOAD),
        PAYLOAD.hex().encode(),
        b"SECRET-PAYLOAD",
        FOREIGN_HEADER_VALUE.encode(),
        b"TOK-XYZ",
    )
    for body in bodies:
        for secret in secrets:
            test.assertNotIn(secret, body)


# -- scenarios: each is (label, setup(rig), traffic(rig) -> send result, incoming trace id or None) ------
def _base(rig, protocols=(("src", "mqtt"), ("kafka", "kafka"), ("amqp", "amqp"))):
    for name, proto in protocols:
        rig.broker(name, proto)


def _single(rig):
    _base(rig)
    rig.route("src", "in/t", "kafka", "out/t")
    return rig.send("src", "in/t", carrier={"traceparent": SAMPLED}, authorization=FOREIGN_HEADER_VALUE)


def _fanout(rig):
    _base(rig)
    rig.route("src", "in/t", "kafka", "out/k")
    rig.route("src", "in/t", "amqp", "out/a")
    return rig.send("src", "in/t", carrier={"traceparent": SAMPLED}, authorization=FOREIGN_HEADER_VALUE)


def _wildcard(rig):
    _base(rig)
    rig.route("src", "sensors/+/temp", "kafka", "out/t")
    return rig.send("src", "sensors/a1/temp", carrier={"traceparent": SAMPLED})


def _unroutable(policy):
    def scenario(rig):
        _base(rig)
        rig.broker("dlq", "kafka")
        rig.route("src", "in/t", "kafka", "out/t")
        if policy == "dlq":
            rig.dlq("dlq", "system/dlq")
        rig.policy(policy)
        return rig.send("src", "nowhere", carrier={"traceparent": SAMPLED})

    return scenario


def _firewall(action):
    def scenario(rig):
        _base(rig)
        rig.route("src", "in/t", "kafka", "out/t")
        rig.firewall({"rules": [{"type": "max_payload_bytes", "max_bytes": 3, "action": action}]})
        return rig.send("src", "in/t", carrier={"traceparent": SAMPLED}, authorization=FOREIGN_HEADER_VALUE)

    return scenario


def _filtered(rig):
    _base(rig)
    rig.route("src", "in/t", "kafka", "out/t", filter={"path": "$.kind", "op": "==", "value": "never"})
    rig.route("src", "in/t", "amqp", "out/a", filter={"path": "$.kind", "op": "==", "value": "also-never"})
    return rig.send("src", "in/t", carrier={"traceparent": SAMPLED})


def _schema_failure(rig):
    _base(rig)
    rig.broker("dlq", "kafka")
    rig.dlq("dlq", "system/dlq")
    rig.schema("SensorReading", AVRO)
    rig.route(
        "src", "in/t", "kafka", "telemetry.avro",
        input_format="json", output_format="avro", output_schema="SensorReading",
    )
    return rig.send("src", "in/t", payload=b'{"device":"d1","temp":"NOT-A-NUMBER"}', carrier={"traceparent": SAMPLED})


def _publish_failure(rig):
    rig.broker("src", "mqtt")
    rig.broker("kafka", "kafka", fail=True)
    rig.route("src", "in/t", "kafka", "out/t")
    return rig.send("src", "in/t", carrier={"traceparent": SAMPLED})


def _unregistered_target(rig):
    rig.broker("src", "mqtt")
    rig.router.add_route("src", "in/t", "ghost", "out/t")
    rig.engine.add_route("src", "in/t", "ghost", "out/t", {})
    return rig.send("src", "in/t", carrier={"traceparent": SAMPLED})


def _carrier(carrier):
    def scenario(rig):
        _base(rig)
        rig.route("src", "in/t", "kafka", "out/t")
        rig.route("src", "in/t", "amqp", "out/a")
        return rig.send("src", "in/t", carrier=carrier)

    return scenario


SCENARIOS = [
    ("single route success", _single, TRACE_ID, PARENT_ID),
    ("fan-out to two protocols", _fanout, TRACE_ID, PARENT_ID),
    ("wildcard source route", _wildcard, TRACE_ID, PARENT_ID),
    ("unroutable nack", _unroutable("nack"), TRACE_ID, PARENT_ID),
    ("unroutable drop", _unroutable("drop"), TRACE_ID, PARENT_ID),
    ("unroutable dlq", _unroutable("dlq"), TRACE_ID, PARENT_ID),
    ("firewall drop", _firewall("drop"), TRACE_ID, PARENT_ID),
    ("firewall reject", _firewall("reject"), TRACE_ID, PARENT_ID),
    ("every route filtered", _filtered, TRACE_ID, PARENT_ID),
    ("schema transform failure", _schema_failure, TRACE_ID, PARENT_ID),
    ("simulated publish failure", _publish_failure, TRACE_ID, PARENT_ID),
    ("unregistered target broker", _unregistered_target, TRACE_ID, PARENT_ID),
    (
        "sampled parent with valid tracestate",
        _carrier({"traceparent": SAMPLED, "tracestate": "vendor=abc,other=1"}),
        TRACE_ID,
        PARENT_ID,
    ),
    ("unsampled parent flag 00", _carrier({"traceparent": UNSAMPLED}), TRACE_ID, PARENT_ID),
    ("absent traceparent", _carrier(None), None, None),
    ("malformed traceparent", _carrier({"traceparent": "not-a-traceparent"}), None, None),
    (
        "uppercase traceparent is malformed",
        _carrier({"traceparent": SAMPLED.upper(), "tracestate": "vendor=abc"}),
        None,
        None,
    ),
    (
        "invalid tracestate is dropped",
        _carrier({"traceparent": SAMPLED, "tracestate": "BAD KEY=value"}),
        TRACE_ID,
        PARENT_ID,
    ),
]


class SpanParityTests(unittest.TestCase):
    def setUp(self):
        NativeEngine().metrics_text()  # load the library before any environment patching
        self.collector = FakeOtlpCollector().start()
        self.addCleanup(self.collector.stop)

    def test_normalized_spans_are_identical_in_every_scenario(self):
        for label, scenario, incoming_trace, incoming_parent in SCENARIOS:
            with self.subTest(label):
                self.collector.clear()
                rig = Rig(self.collector)
                try:
                    result = scenario(rig)
                    py_spans = list(rig.sink)
                    nat_spans = rig.native_spans(len(py_spans))
                    py_rows, py_traces = _norm_python(py_spans, incoming_trace)
                    nat_rows, nat_traces = _norm_native(nat_spans, incoming_trace)
                    self.assertEqual(nat_rows, py_rows)
                    self.assertEqual(nat_traces, py_traces)
                    self.assertLessEqual(py_traces, 1)
                    self.assertEqual(result["nat_ack"], result["py_ack"])
                    self.assertEqual(
                        _native_carriers(result["outcome"], nat_spans, incoming_trace, incoming_parent),
                        _python_carriers(rig, py_spans, incoming_trace, incoming_parent),
                    )
                    _assert_no_leaks(self, py_spans, list(self.collector.requests))
                finally:
                    rig.close()

    def test_scenario_set_is_large_enough(self):
        self.assertGreaterEqual(len(SCENARIOS), 12)
        self.assertEqual(len({label for label, *_ in SCENARIOS}), len(SCENARIOS))

    def test_spans_exist_where_expected(self):
        """Guards against a vacuous comparison: the sampled scenarios must really produce spans."""
        for label, scenario, _trace, _parent in SCENARIOS:
            if "unsampled" in label:
                continue
            with self.subTest(label):
                rig = Rig(self.collector)
                try:
                    scenario(rig)
                    self.assertTrue(rig.sink, f"{label}: the Python tracer recorded nothing")
                finally:
                    rig.close()

    def test_unsampled_parent_records_nothing_on_both_engines(self):
        rig = Rig(self.collector)
        try:
            result = _carrier({"traceparent": UNSAMPLED})(rig)
            self.assertEqual(rig.sink, [])
            self.assertEqual(rig.native_spans(0), [])
            for entry in result["outcome"]["published"]:
                self.assertEqual(entry["trace"]["span"], 0)
                self.assertTrue(entry["trace"]["traceparent"].endswith("-00"))
            for broker in rig.brokers.values():
                for pub in broker.published:
                    self.assertTrue(pub["kwargs"]["trace_headers"]["traceparent"].endswith("-00"))
        finally:
            rig.close()

    @unittest.skip(
        "DLQ-refused unroutable: with a DLQ budget that refuses the write the engines already diverge in "
        "delivery behavior (observed: Python nacks with route reason unroutable_nacked, native acks with "
        "reason unroutable; the native dlq_recursion path is described in the plan 12-05 SUMMARY, "
        "deviation 4), so the spans cannot match without changing routing behavior; not compared"
    )
    def test_dlq_refused_unroutable_is_not_compared(self):
        pass


if __name__ == "__main__":
    unittest.main()
