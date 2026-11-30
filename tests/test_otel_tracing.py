"""Python tracing core against the shared W3C vector table and the 12-CONTRACT.md C1-C4 rules (Phase 12).

``tests/data/w3c_trace_vectors.json`` is the same table the native core consumes; it is read only here.
Everything is hermetic: spans go to a list-collecting sink, no network.
"""

import http.client
import json
import os
import time
import unittest
from unittest import mock

from postoffice.otel import tracing
from postoffice.otel.tracing import (
    STATUS_ERROR,
    STATUS_OK,
    EgressSpan,
    IngressScope,
    Span,
    Tracer,
    carrier_from_mapping,
    carrier_from_pairs,
    format_traceparent,
    messaging_system,
    parse_traceparent,
    sampled_by_ratio,
    valid_tracestate,
)

VECTORS_PATH = os.path.join(os.path.dirname(__file__), "data", "w3c_trace_vectors.json")
with open(VECTORS_PATH, "r", encoding="utf-8") as _fh:
    VECTORS = json.load(_fh)

TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736"
PARENT_ID = "00f067aa0ba902b7"
SAMPLED = f"00-{TRACE_ID}-{PARENT_ID}-01"
UNSAMPLED = f"00-{TRACE_ID}-{PARENT_ID}-00"

INGRESS_KEYS = {
    "postoffice.source_broker", "messaging.system", "messaging.destination.name",
    "messaging.message.body.size",
}
ROUTE_KEYS = {"postoffice.source_broker", "messaging.destination.name", "messaging.message.body.size"}
EGRESS_KEYS = {
    "postoffice.route_id", "postoffice.source_broker", "postoffice.target_broker",
    "messaging.system", "messaging.destination.name", "messaging.message.body.size",
}


class Sink:
    def __init__(self):
        self.spans = []

    def __call__(self, span):
        self.spans.append(span)

    def named(self, name):
        return [s for s in self.spans if s.name == name]


def _scope(tracer, carrier=None, topic="in/t", size=11):
    return tracer.start_ingress("src", "kafka", topic, size, carrier)


class TraceparentVectorTests(unittest.TestCase):
    def test_every_vector_row(self):
        for row in VECTORS["traceparent"]:
            with self.subTest(row["name"]):
                parsed = parse_traceparent(row["header"])
                if row["valid"]:
                    self.assertEqual(parsed, (row["trace_id"], row["parent_id"], row["sampled"]))
                else:
                    self.assertIsNone(parsed)

    def test_vector_table_is_nontrivial(self):
        self.assertGreaterEqual(len(VECTORS["traceparent"]), 20)
        self.assertGreaterEqual(len(VECTORS["tracestate"]), 15)
        self.assertGreaterEqual(len(VECTORS["sampler"]), 9)

    def test_513_character_header_is_invalid(self):
        self.assertIsNone(parse_traceparent("01-" + "a" * 32 + "-" + "b" * 16 + "-01-" + "x" * (513 - 56)))

    def test_512_character_future_version_header_is_valid(self):
        value = "01-" + TRACE_ID + "-" + PARENT_ID + "-01-" + "x" * (512 - 56)
        self.assertEqual(len(value), 512)
        self.assertEqual(parse_traceparent(value), (TRACE_ID, PARENT_ID, True))

    def test_embedded_nul_is_invalid(self):
        self.assertIsNone(parse_traceparent(SAMPLED[:20] + "\x00" + SAMPLED[21:]))
        self.assertIsNone(parse_traceparent(SAMPLED + "\x00"))

    def test_non_string_inputs_do_not_raise(self):
        for value in (None, 7, 1.5, b"00-" + TRACE_ID.encode(), bytearray(b"x"), [], {}, object()):
            with self.subTest(type(value).__name__):
                self.assertIsNone(parse_traceparent(value))

    def test_oversize_hostile_input_is_rejected_quickly(self):
        start = time.perf_counter()
        self.assertIsNone(parse_traceparent("0" * 5_000_000))
        self.assertIsNone(parse_traceparent("00-" + "a" * 1_000_000))
        self.assertLess(time.perf_counter() - start, 1.0)

    def test_format_round_trips_sampled_and_unsampled(self):
        for sampled in (True, False):
            with self.subTest(sampled=sampled):
                header = format_traceparent(TRACE_ID, PARENT_ID, sampled)
                self.assertTrue(header.startswith("00-"))
                self.assertEqual(header, header.lower())
                self.assertEqual(len(header), 55)
                self.assertEqual(parse_traceparent(header), (TRACE_ID, PARENT_ID, sampled))


class TracestateVectorTests(unittest.TestCase):
    def test_every_vector_row(self):
        for row in VECTORS["tracestate"]:
            with self.subTest(row["name"]):
                expected = row["value"] if row["valid"] else None
                self.assertEqual(valid_tracestate(row["value"]), expected)

    def test_32_members_valid_33_invalid(self):
        ok = ",".join(f"k{i}=v" for i in range(32))
        self.assertEqual(valid_tracestate(ok), ok)
        too_many = ",".join(f"k{i}=v" for i in range(33))
        self.assertIsNone(valid_tracestate(too_many))

    def test_512_characters_valid_513_invalid(self):
        base = "a=" + "v" * 254 + ",b=" + "w" * 253  # 256 + 1 + 255 = 512
        self.assertEqual(len(base), 512)
        self.assertEqual(valid_tracestate(base), base)
        longer = base + "x"
        self.assertEqual(len(longer), 513)
        self.assertIsNone(valid_tracestate(longer))

    def test_oversize_checked_before_splitting(self):
        start = time.perf_counter()
        self.assertIsNone(valid_tracestate("a=1," * 2_000_000))
        self.assertLess(time.perf_counter() - start, 1.0)

    def test_multi_tenant_key_lengths(self):
        self.assertEqual(valid_tracestate("t" * 241 + "@" + "s" * 14 + "=v"), "t" * 241 + "@" + "s" * 14 + "=v")
        self.assertIsNone(valid_tracestate("t" * 242 + "@s=v"))
        self.assertIsNone(valid_tracestate("t@" + "s" * 15 + "=v"))
        self.assertIsNone(valid_tracestate("@s=v"))
        self.assertIsNone(valid_tracestate("t@=v"))
        self.assertIsNone(valid_tracestate("a@b@c=v"))

    def test_value_rules(self):
        self.assertEqual(valid_tracestate("a=" + "v" * 256), "a=" + "v" * 256)
        self.assertIsNone(valid_tracestate("a=" + "v" * 257))
        self.assertIsNone(valid_tracestate("a=v,w"))
        self.assertEqual(valid_tracestate("a=v w"), "a=v w")

    def test_non_string_inputs_do_not_raise(self):
        for value in (None, 7, b"a=b", [], object()):
            with self.subTest(type(value).__name__):
                self.assertIsNone(valid_tracestate(value))


class SamplerVectorTests(unittest.TestCase):
    def test_helper_matches_every_row(self):
        for row in VECTORS["sampler"]:
            with self.subTest(row["name"]):
                self.assertIs(sampled_by_ratio(row["trace_id"], row["ratio"]), row["sampled"])

    def test_tracer_decision_matches_every_row(self):
        for row in VECTORS["sampler"]:
            with self.subTest(row["name"]):
                sink = Sink()
                tracer = Tracer(sink, sampler_ratio=row["ratio"])
                real_new_id = tracing._new_id

                def fake_new_id(bits, _t=row["trace_id"]):
                    return _t if bits == 128 else real_new_id(bits)

                with mock.patch.object(tracing, "_new_id", side_effect=fake_new_id):
                    scope = _scope(tracer)
                    scope.finish()
                self.assertEqual(len(sink.named("ingress")), 1 if row["sampled"] else 0)

    def test_ratio_one_and_zero_extremes(self):
        for trace_id in ("0" * 31 + "1", "f" * 32, TRACE_ID):
            self.assertTrue(sampled_by_ratio(trace_id, 1.0))
            self.assertFalse(sampled_by_ratio(trace_id, 0.0))

    def test_bad_inputs_do_not_raise(self):
        self.assertFalse(sampled_by_ratio(None, 0.5))
        self.assertFalse(sampled_by_ratio("zz", 0.5))
        self.assertIsInstance(sampled_by_ratio(TRACE_ID, "x"), bool)


class CarrierPairsTests(unittest.TestCase):
    def test_mixed_case_bytes_and_str(self):
        carrier = carrier_from_pairs([("TraceParent", SAMPLED.encode()), (b"TraceState", "a=1")])
        self.assertEqual(carrier, {"traceparent": SAMPLED, "tracestate": "a=1"})

    def test_unusable_values_are_ignored(self):
        for bad in (b"\xff\xfe\x00", None, 5, "x" * 513, b"x" * 2049):
            with self.subTest(repr(bad)[:20]):
                self.assertIsNone(carrier_from_pairs([("traceparent", bad)]))

    def test_unusable_tracestate_value_is_dropped_but_traceparent_kept(self):
        carrier = carrier_from_pairs([("traceparent", SAMPLED), ("tracestate", b"\xff")])
        self.assertEqual(carrier, {"traceparent": SAMPLED})

    def test_non_str_keys_are_ignored(self):
        self.assertIsNone(carrier_from_pairs([(7, SAMPLED), (None, SAMPLED), (object(), SAMPLED)]))

    def test_oversize_key_is_ignored(self):
        self.assertIsNone(carrier_from_pairs([("traceparent" + "x" * 600, SAMPLED)]))

    def test_duplicate_keys_keep_first_usable(self):
        carrier = carrier_from_pairs([("traceparent", b"\xff"), ("traceparent", SAMPLED), ("traceparent", UNSAMPLED)])
        self.assertEqual(carrier, {"traceparent": SAMPLED})
        carrier = carrier_from_pairs([("traceparent", SAMPLED), ("TRACEPARENT", UNSAMPLED)])
        self.assertEqual(carrier, {"traceparent": SAMPLED})

    def test_tracestate_alone_gives_none(self):
        self.assertIsNone(carrier_from_pairs([("tracestate", "a=1")]))

    def test_invalid_traceparent_gives_none(self):
        self.assertIsNone(carrier_from_pairs([("traceparent", "garbage"), ("tracestate", "a=1")]))

    def test_other_headers_are_never_copied(self):
        carrier = carrier_from_pairs([("traceparent", SAMPLED), ("authorization", "Bearer tok")])
        self.assertEqual(set(carrier), {"traceparent"})

    def test_hostile_containers_do_not_raise(self):
        for value in (None, "traceparent", b"x", 5, [1, 2, 3], [("a",)], [("a", "b", "c")], object()):
            with self.subTest(repr(value)[:20]):
                self.assertIsNone(carrier_from_pairs(value))


class CarrierMappingTests(unittest.TestCase):
    def test_dict_behaves_like_pairs(self):
        carrier = carrier_from_mapping({"TraceParent": SAMPLED, b"tracestate": b"a=1", "x": "y"})
        self.assertEqual(carrier, {"traceparent": SAMPLED, "tracestate": "a=1"})

    def test_dict_unusable_values(self):
        self.assertIsNone(carrier_from_mapping({"traceparent": b"\xff"}))
        self.assertIsNone(carrier_from_mapping({"traceparent": None}))
        self.assertIsNone(carrier_from_mapping({"traceparent": 5}))
        self.assertIsNone(carrier_from_mapping({"traceparent": "x" * 513}))
        self.assertIsNone(carrier_from_mapping({"tracestate": "a=1"}))

    def test_http_message_like_object(self):
        message = http.client.HTTPMessage()
        message["TraceParent"] = SAMPLED
        message["tracestate"] = "a=1"
        message["Host"] = "example"
        self.assertEqual(carrier_from_mapping(message), {"traceparent": SAMPLED, "tracestate": "a=1"})

    def test_object_exposing_only_get(self):
        class OnlyGet:
            def get(self, key, default=None):
                return {"traceparent": SAMPLED, "tracestate": "a=1"}.get(key, default)

        self.assertEqual(carrier_from_mapping(OnlyGet()), {"traceparent": SAMPLED, "tracestate": "a=1"})

    def test_hostile_objects_do_not_raise(self):
        class Raising:
            def get(self, key, default=None):
                raise RuntimeError("boom")

            def items(self):
                raise RuntimeError("boom")

        for value in (None, 5, "traceparent", [], Raising(), object()):
            with self.subTest(repr(value)[:20]):
                self.assertIsNone(carrier_from_mapping(value))


class TracerDecisionTests(unittest.TestCase):
    def test_sampled_parent_wins_at_ratio_zero(self):
        sink = Sink()
        scope = _scope(Tracer(sink, 0.0), {"traceparent": SAMPLED})
        scope.begin_route()
        scope.finish()
        self.assertEqual({s.name for s in sink.spans}, {"ingress", "route"})
        self.assertEqual(sink.named("ingress")[0].parent_span_id, PARENT_ID)
        self.assertEqual(sink.named("ingress")[0].trace_id, TRACE_ID)

    def test_unsampled_parent_wins_at_ratio_one(self):
        sink = Sink()
        scope = _scope(Tracer(sink, 1.0), {"traceparent": UNSAMPLED})
        scope.begin_route()
        egress = scope.start_egress("r", "dst", "kafka", "out", 3)
        egress.end_ok()
        scope.finish()
        self.assertEqual(sink.spans, [])
        tp = parse_traceparent(egress.headers["traceparent"])
        self.assertEqual(tp[0], TRACE_ID)
        self.assertFalse(tp[2])
        self.assertTrue(egress.headers["traceparent"].endswith("-00"))

    def test_no_parent_uses_ratio_sampler(self):
        sink = Sink()
        scope = _scope(Tracer(sink, 1.0))
        scope.finish()
        self.assertEqual(len(sink.named("ingress")), 1)
        self.assertIsNone(sink.named("ingress")[0].parent_span_id)
        sink2 = Sink()
        _scope(Tracer(sink2, 0.0)).finish()
        self.assertEqual(sink2.spans, [])

    def test_new_root_discards_incoming_tracestate(self):
        sink = Sink()
        scope = _scope(Tracer(sink), {"traceparent": "bogus", "tracestate": "a=1"})
        scope.begin_route()
        egress = scope.start_egress("r", "dst", "kafka", "out", 3)
        self.assertNotIn("tracestate", egress.headers)
        scope.finish()
        self.assertTrue(all(s.trace_state is None for s in sink.spans))

    def test_valid_tracestate_passes_through_verbatim_with_valid_parent(self):
        sink = Sink()
        scope = _scope(Tracer(sink), {"traceparent": SAMPLED, "tracestate": "rojo=1, congo=2"})
        egress = scope.start_egress("r", "dst", "kafka", "out", 3)
        self.assertEqual(egress.headers["tracestate"], "rojo=1, congo=2")
        egress.end_ok()
        scope.finish()
        self.assertTrue(all(s.trace_state == "rojo=1, congo=2" for s in sink.spans))

    def test_invalid_tracestate_is_dropped(self):
        scope = _scope(Tracer(Sink()), {"traceparent": SAMPLED, "tracestate": "BAD=1"})
        egress = scope.start_egress("r", "dst", "kafka", "out", 3)
        self.assertNotIn("tracestate", egress.headers)

    def test_ids_are_well_formed_and_unique(self):
        sink = Sink()
        tracer = Tracer(sink)
        for _ in range(5000):
            scope = _scope(tracer)
            scope.finish()
        spans = sink.spans
        self.assertEqual(len(spans), 5000)
        span_ids = {s.span_id for s in spans}
        trace_ids = {s.trace_id for s in spans}
        self.assertEqual(len(span_ids), 5000)
        self.assertEqual(len(trace_ids), 5000)
        for span in spans:
            self.assertRegex(span.trace_id, r"^[0-9a-f]{32}$")
            self.assertRegex(span.span_id, r"^[0-9a-f]{16}$")
            self.assertNotEqual(span.trace_id, "0" * 32)
            self.assertNotEqual(span.span_id, "0" * 16)

    def test_hostile_carrier_object_starts_a_new_root_trace(self):
        class Hostile:
            def __bool__(self):
                raise RuntimeError("boom")

            def get(self, *_):
                raise RuntimeError("boom")

        for carrier in (Hostile(), 5, "traceparent", [1], object()):
            with self.subTest(type(carrier).__name__):
                sink = Sink()
                scope = _scope(Tracer(sink), carrier)
                scope.begin_route()
                scope.finish()
                self.assertEqual({s.name for s in sink.spans}, {"ingress", "route"})
                self.assertIsNone(sink.named("ingress")[0].parent_span_id)

    def test_span_hierarchy_and_kinds(self):
        sink = Sink()
        scope = _scope(Tracer(sink), {"traceparent": SAMPLED})
        scope.begin_route()
        egress = scope.start_egress("r", "dst", "kafka", "out", 3)
        egress.end_ok()
        scope.finish()
        ingress, route, eg = sink.named("ingress")[0], sink.named("route")[0], sink.named("egress")[0]
        self.assertEqual((ingress.kind, route.kind, eg.kind), (5, 1, 4))
        self.assertEqual(route.parent_span_id, ingress.span_id)
        self.assertEqual(eg.parent_span_id, route.span_id)
        self.assertEqual(egress.headers["traceparent"], f"00-{TRACE_ID}-{eg.span_id}-01")
        self.assertTrue(all(s.status == STATUS_OK for s in sink.spans))

    def test_two_egress_spans_have_distinct_ids(self):
        sink = Sink()
        scope = _scope(Tracer(sink))
        scope.begin_route()
        e1 = scope.start_egress("r1", "d1", "kafka", "o1", 1)
        e2 = scope.start_egress("r2", "d2", "mqtt", "o2", 1)
        self.assertNotEqual(e1.headers["traceparent"], e2.headers["traceparent"])
        e1.end_ok()
        self.assertEqual(len(sink.named("egress")), 1)
        e2.end_ok()
        self.assertEqual(len(sink.named("egress")), 2)


class WhitelistTests(unittest.TestCase):
    def _span(self, name="egress"):
        return Span(name, 4, "a" * 32, "b" * 16)

    def test_unknown_key_is_dropped(self):
        span = self._span()
        span.set_attribute("http.url", "x")
        span.set_attribute("payload", "x")
        span.set_attribute("messaging.message.payload", "x")
        self.assertEqual(span.attributes, {})

    def test_key_must_belong_to_the_span_kind(self):
        span = self._span("route")
        span.set_attribute("postoffice.route_id", "x")
        span.set_attribute("postoffice.target_broker", "x")
        span.set_attribute("messaging.system", "x")
        self.assertEqual(span.attributes, {})

    def test_unsupported_value_types_are_dropped(self):
        span = self._span()
        for value in (b"bytes", [1], {"a": 1}, 1.5, None, object(), True):
            span.set_attribute("postoffice.target_broker", value)
            span.set_attribute("messaging.message.body.size", value)
        self.assertEqual(span.attributes, {})

    def test_bool_is_not_an_int(self):
        span = self._span()
        span.set_attribute("messaging.message.body.size", True)
        self.assertEqual(span.attributes, {})
        span.set_attribute("messaging.message.body.size", 5)
        self.assertEqual(span.attributes, {"messaging.message.body.size": 5})

    def test_strings_truncate_at_256_characters(self):
        span = self._span()
        span.set_attribute("messaging.destination.name", "é" * 10_240)
        self.assertEqual(span.attributes["messaging.destination.name"], "é" * 256)
        span.set_attribute("postoffice.target_broker", "b" * 256)
        self.assertEqual(len(span.attributes["postoffice.target_broker"]), 256)

    def test_unhashable_key_does_not_raise(self):
        span = self._span()
        span.set_attribute(["a"], "x")
        span.set_attribute(None, "x")
        self.assertEqual(span.attributes, {})

    def test_exact_key_sets_per_span(self):
        sink = Sink()
        scope = _scope(Tracer(sink))
        scope.begin_route()
        scope.start_egress("r", "dst", "kafka", "out", 3).end_ok()
        scope.finish()
        self.assertEqual(set(sink.named("ingress")[0].attributes), INGRESS_KEYS)
        self.assertEqual(set(sink.named("route")[0].attributes), ROUTE_KEYS)
        self.assertEqual(set(sink.named("egress")[0].attributes), EGRESS_KEYS)

    def test_reason_adds_exactly_one_key(self):
        sink = Sink()
        scope = _scope(Tracer(sink))
        scope.begin_route()
        scope.mark("unroutable", True)
        scope.finish()
        self.assertEqual(set(sink.named("route")[0].attributes), ROUTE_KEYS | {"postoffice.reason"})
        self.assertEqual(set(sink.named("ingress")[0].attributes), INGRESS_KEYS)

    def test_oversize_topic_and_broker_are_truncated_end_to_end(self):
        sink = Sink()
        tracer = Tracer(sink)
        scope = tracer.start_ingress("b" * 5000, "kafka", "t" * 10_240, 5, None)
        scope.begin_route()
        scope.start_egress("r" * 9000, "d" * 9000, "kafka", "o" * 9000, 5).end_ok()
        scope.finish()
        for span in sink.spans:
            for value in span.attributes.values():
                if isinstance(value, str):
                    self.assertLessEqual(len(value), 256)

    def test_no_payload_or_header_content_in_any_attribute(self):
        sink = Sink()
        scope = _scope(Tracer(sink), {"traceparent": SAMPLED, "tracestate": "secret=hunter2"})
        scope.begin_route()
        scope.start_egress("r", "dst", "kafka", "out", 3).end_ok()
        scope.finish()
        blob = json.dumps([s.attributes for s in sink.spans])
        self.assertNotIn("hunter2", blob)
        self.assertNotIn(TRACE_ID, blob)


class ScopeSemanticsTests(unittest.TestCase):
    def test_block_ends_only_ingress_with_error_and_reason(self):
        sink = Sink()
        scope = _scope(Tracer(sink))
        scope.block("reject")
        scope.finish()
        self.assertEqual([s.name for s in sink.spans], ["ingress"])
        span = sink.spans[0]
        self.assertEqual(span.status, STATUS_ERROR)
        self.assertEqual(span.attributes["postoffice.reason"], "reject")

    def test_block_accepts_enum_like_action(self):
        sink = Sink()
        scope = _scope(Tracer(sink))

        class Act:
            value = "drop"

        scope.block(Act())
        self.assertEqual(sink.spans[0].attributes["postoffice.reason"], "drop")

    def test_mark_error_sets_route_error_and_reason(self):
        sink = Sink()
        scope = _scope(Tracer(sink))
        scope.begin_route()
        scope.mark("unroutable_nacked", True)
        scope.finish()
        route = sink.named("route")[0]
        self.assertEqual(route.status, STATUS_ERROR)
        self.assertEqual(route.attributes["postoffice.reason"], "unroutable_nacked")
        self.assertEqual(sink.named("ingress")[0].status, STATUS_OK)

    def test_mark_filtered_keeps_route_ok(self):
        sink = Sink()
        scope = _scope(Tracer(sink))
        scope.begin_route()
        scope.mark("filtered", False)
        scope.finish()
        route = sink.named("route")[0]
        self.assertEqual(route.status, STATUS_OK)
        self.assertEqual(route.attributes["postoffice.reason"], "filtered")

    def test_mark_without_route_is_a_noop(self):
        sink = Sink()
        scope = _scope(Tracer(sink))
        scope.mark("filtered", False)
        scope.finish()
        self.assertEqual([s.name for s in sink.spans], ["ingress"])

    def test_finish_twice_is_harmless(self):
        sink = Sink()
        scope = _scope(Tracer(sink))
        scope.begin_route()
        scope.finish()
        scope.finish()
        self.assertEqual(len(sink.spans), 2)

    def test_end_ok_then_fail_keeps_first(self):
        sink = Sink()
        scope = _scope(Tracer(sink))
        egress = scope.start_egress("r", "d", "kafka", "o", 1)
        egress.end_ok()
        egress.fail("publish_failure")
        self.assertEqual(len(sink.spans), 1)
        self.assertEqual(sink.spans[0].status, STATUS_OK)
        self.assertNotIn("postoffice.reason", sink.spans[0].attributes)

    def test_fail_then_end_ok_keeps_first(self):
        sink = Sink()
        scope = _scope(Tracer(sink))
        egress = scope.start_egress("r", "d", "kafka", "o", 1)
        egress.fail("publish_failure")
        egress.end_ok()
        self.assertEqual(len(sink.spans), 1)
        self.assertEqual(sink.spans[0].status, STATUS_ERROR)
        self.assertEqual(sink.spans[0].attributes["postoffice.reason"], "publish_failure")

    def test_wrap_none_callbacks_end_the_span_and_do_not_fail(self):
        sink = Sink()
        scope = _scope(Tracer(sink))
        e1 = scope.start_egress("r", "d", "kafka", "o", 1)
        self.assertIsNone(e1.wrap_confirm(None)())
        self.assertEqual(sink.spans[-1].status, STATUS_OK)
        e2 = scope.start_egress("r", "d", "kafka", "o", 1)
        self.assertIsNone(e2.wrap_error(None)(RuntimeError("x")))
        self.assertEqual(sink.spans[-1].status, STATUS_ERROR)

    def test_wrappers_call_originals_with_arguments_and_return_values(self):
        sink = Sink()
        scope = _scope(Tracer(sink))
        egress = scope.start_egress("r", "d", "kafka", "o", 1)
        calls = []
        confirm = egress.wrap_confirm(lambda *a, **k: calls.append(("c", a, k)) or "c-ret")
        error = egress.wrap_error(lambda *a, **k: calls.append(("e", a, k)) or "e-ret")
        self.assertEqual(confirm(1, x=2), "c-ret")
        self.assertEqual(error("err"), "e-ret")
        self.assertEqual(calls, [("c", (1,), {"x": 2}), ("e", ("err",), {})])

    def test_wrapper_propagates_original_exception(self):
        sink = Sink()
        egress = _scope(Tracer(sink)).start_egress("r", "d", "kafka", "o", 1)

        def boom():
            raise ValueError("original")

        with self.assertRaises(ValueError):
            egress.wrap_confirm(boom)()
        self.assertEqual(len(sink.spans), 1)

    def test_noop_scope_and_egress_are_usable(self):
        scope = IngressScope.noop()
        scope.begin_route()
        scope.mark("x", True)
        scope.block("drop")
        egress = scope.start_egress("r", "d", "kafka", "o", 1)
        self.assertEqual(egress.headers, {})
        egress.end_ok()
        egress.fail("x")
        self.assertIsNone(egress.wrap_confirm(None)())
        scope.finish()

    def test_noop_egress_headers_are_not_shared(self):
        a = IngressScope.noop().start_egress("r", "d", "kafka", "o", 1)
        b = IngressScope.noop().start_egress("r", "d", "kafka", "o", 1)
        a.headers["traceparent"] = "mutated"
        self.assertEqual(b.headers, {})


class NeverRaisesTests(unittest.TestCase):
    def _exercise(self, tracer):
        scope = tracer.start_ingress("src", "kafka", "t", 1, {"traceparent": SAMPLED, "tracestate": "a=1"})
        scope.begin_route()
        scope.mark("filtered", False)
        egress = scope.start_egress("r", "d", "kafka", "o", 1)
        egress.wrap_confirm(None)()
        egress.fail("publish_failure")
        scope.block("drop")
        scope.finish()
        scope.finish()
        return scope, egress

    def test_raising_sink(self):
        def sink(_span):
            raise RuntimeError("sink down")

        scope, egress = self._exercise(Tracer(sink))
        self.assertIsInstance(egress, EgressSpan)

    def test_raising_clock(self):
        with mock.patch.object(tracing.time, "time_ns", side_effect=RuntimeError("clock")):
            scope = Tracer(Sink()).start_ingress("src", "kafka", "t", 1, None)
            scope.begin_route()
            scope.mark("x", True)
            egress = scope.start_egress("r", "d", "kafka", "o", 1)
            egress.end_ok()
            egress.fail("x")
            scope.finish()
            self.assertIsInstance(scope, IngressScope)

    def test_clock_fails_after_scope_creation(self):
        sink = Sink()
        tracer = Tracer(sink)
        scope = tracer.start_ingress("src", "kafka", "t", 1, None)
        scope.begin_route()
        egress = scope.start_egress("r", "d", "kafka", "o", 1)
        with mock.patch.object(tracing.time, "time_ns", side_effect=RuntimeError("clock")):
            egress.end_ok()
            scope.finish()
        self.assertEqual(egress.headers["traceparent"][:3], "00-")

    def test_raising_id_source(self):
        with mock.patch.object(tracing, "_new_id", side_effect=RuntimeError("rng")):
            scope = Tracer(Sink()).start_ingress("src", "kafka", "t", 1, None)
            scope.begin_route()
            egress = scope.start_egress("r", "d", "kafka", "o", 1)
            egress.end_ok()
            scope.finish()

    def test_bad_ratio_values(self):
        for ratio in ("x", None, float("nan"), -1.0, 5.0, float("inf")):
            with self.subTest(repr(ratio)):
                scope = Tracer(Sink(), ratio).start_ingress("src", "kafka", "t", 1, None)
                scope.finish()

    def test_bad_argument_types(self):
        tracer = Tracer(Sink())
        scope = tracer.start_ingress(None, 7, object(), "size", None)
        scope.begin_route()
        egress = scope.start_egress(None, 5, [], {}, "x")
        egress.end_ok()
        scope.finish()

    def test_active_tracer_requires_a_real_tracer(self):
        tracer = Tracer(Sink())
        router = mock.MagicMock()
        self.assertIsNone(tracing.active_tracer(router))
        router.tracer = tracer
        self.assertIs(tracing.active_tracer(router), tracer)
        self.assertIsNone(tracing.active_tracer(None))

    def test_log_text_never_contains_header_values(self):
        with self.assertLogs("postoffice.otel.tracing", level="DEBUG") as logs:
            logging_sink = mock.Mock(side_effect=RuntimeError("sink down"))
            scope = Tracer(logging_sink).start_ingress(
                "src", "kafka", "t", 1, {"traceparent": SAMPLED, "tracestate": "secret=hunter2"}
            )
            scope.finish()
        text = "\n".join(logs.output)
        self.assertNotIn("hunter2", text)
        self.assertNotIn(TRACE_ID, text)


class MessagingSystemTests(unittest.TestCase):
    def test_c3_mapping(self):
        expected = {
            "kafka": "kafka", "amqp": "rabbitmq", "mqtt": "mqtt", "nanomq": "mqtt",
            "http": "http", "webhook": "http", "websocket": "websocket",
        }
        for protocol, system in expected.items():
            with self.subTest(protocol):
                self.assertEqual(messaging_system(protocol), system)

    def test_other_short_printable_string_passes_through(self):
        self.assertEqual(messaging_system("nats"), "nats")
        self.assertEqual(messaging_system("x" * 64), "x" * 64)

    def test_unknown_for_bad_input(self):
        for value in (None, 5, b"kafka", "", "x" * 65, "bad\nname", "café", "\x00", object()):
            with self.subTest(repr(value)[:20]):
                self.assertEqual(messaging_system(value), "unknown")


if __name__ == "__main__":
    unittest.main()
