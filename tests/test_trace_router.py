"""Router tracing: one span set, status and reason per exit branch (12-CONTRACT.md C2), and no change to
delivery behavior (ack, nack, DLQ, metrics, publish kwargs) with tracing on or off (Phase 12, OTEL-03 / OTEL-04).

Hermetic: a real ``Tracer`` with a list sink, a real ``Router``, in-memory fake clients. No network.
"""

import unittest
from unittest import mock

from postoffice.ingress import Action, Firewall, MaxPayloadBytes
from postoffice.otel.tracing import STATUS_ERROR, STATUS_OK, Tracer
from postoffice.registry import ClientRegistry
from postoffice.router import Router, _FanoutCoordinator

TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736"
PARENT_ID = "00f067aa0ba902b7"
SAMPLED = f"00-{TRACE_ID}-{PARENT_ID}-01"
UNSAMPLED = f"00-{TRACE_ID}-{PARENT_ID}-00"
PAYLOAD = b'{"card":"4111-1111-1111-1111","note":"classified-payload"}'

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

    def only(self, name):
        found = self.named(name)
        assert len(found) == 1, f"expected one {name} span, got {len(found)}"
        return found[0]

    def names(self):
        return sorted(s.name for s in self.spans)


class FakeClient:
    """In-memory broker client; ``mode`` decides how ``publish`` behaves."""

    def __init__(self, name, protocol="kafka", mode="ok", events=None):
        self.name = name
        if protocol is not None:
            self.protocol_name = protocol
        self.mode = mode
        self.events = events
        self.published = []

    def publish(self, topic, message, **kwargs):
        self.published.append((topic, message, kwargs))
        if self.events is not None:
            self.events.append(("publish", self.name, topic))
        on_confirm, on_error = kwargs.get("on_confirm"), kwargs.get("on_error")
        if self.mode == "confirm":
            if on_confirm:
                on_confirm()
        elif self.mode == "error":
            exc = RuntimeError("adapter failure")
            if on_error:
                on_error(exc)
            else:
                raise exc
        elif self.mode == "raise":
            raise RuntimeError("publish blew up")
        elif self.mode == "error_raise":
            exc = RuntimeError("adapter failure then raise")
            if on_error:
                on_error(exc)
            raise exc


class BufferingClient(FakeClient):
    def __init__(self, *args, buffer_ok=True, **kwargs):
        super().__init__(*args, **kwargs)
        self.buffer_ok = buffer_ok
        self.buffered = []

    def buffer_publish(self, topic, message, **kwargs):
        self.buffered.append((topic, message, kwargs))
        return self.buffer_ok


class Harness:
    def __init__(self, traced=True, source_protocol="kafka", dlq=False, sink=None):
        self.events = []
        self.router = Router()
        # Delayed requeues are never delivered here: a real 0.5 s Timer fires into
        # ``events`` mid-comparison on a slow run and makes the on/off check flaky.
        self.router.set_retry_policy(scheduler=lambda delay, fn: None)
        self.sink = sink if sink is not None else Sink()
        if traced:
            self.router.tracer = Tracer(self.sink)
        self.src = FakeClient("src", source_protocol, events=self.events)
        self.router.register_client(self.src)
        self.targets = {}
        if dlq:
            self.dlq = FakeClient("dlq", "kafka", events=self.events)
            self.router.register_client(self.dlq)
            self.router.set_dlq("dlq", "system/dlq")

    def target(self, name="dst", protocol="mqtt", mode="ok", cls=FakeClient, **kwargs):
        client = cls(name, protocol, mode=mode, events=self.events, **kwargs)
        self.router.register_client(client)
        self.targets[name] = client
        return client

    def route(self, source_topic="in/t", target="dst", target_topic="out/t", **route_kwargs):
        self.router.add_route("src", source_topic, target, target_topic, **route_kwargs)

    def ack(self):
        self.events.append(("ack",))

    def nack(self, requeue=True):
        self.events.append(("nack", requeue))

    def send(self, topic="in/t", payload=PAYLOAD, carrier=None, callbacks=True, **kwargs):
        if carrier is not None:
            kwargs["trace_headers"] = carrier
        if callbacks:
            kwargs["ack_fn"] = self.ack
            kwargs["nack_fn"] = self.nack
        self.router.route("src", topic, payload, **kwargs)

    def metrics(self):
        text = self.router.metrics.get_metrics_text()
        return sorted(
            line for line in text.splitlines()
            if line.startswith("postoffice_") and "_total{" in line
        )


def behavior(h):
    return (list(h.events), h.metrics())


def run_both(test, scenario, **harness_kwargs):
    off = Harness(traced=False, **harness_kwargs)
    on = Harness(traced=True, **harness_kwargs)
    scenario(off)
    scenario(on)
    test.assertEqual(behavior(on), behavior(off))
    return on, off


class FirewallBranchTests(unittest.TestCase):
    def _scenario(self, action):
        def scenario(h):
            h.router.set_firewall(Firewall([MaxPayloadBytes(3, action=action)]))
            h.target()
            h.route()
            h.send()
        return scenario

    def test_reject_ends_only_ingress_with_error_and_action_reason(self):
        on, _ = run_both(self, self._scenario(Action.REJECT), dlq=False)
        self.assertEqual(on.sink.names(), ["ingress"])
        span = on.sink.only("ingress")
        self.assertEqual(span.status, STATUS_ERROR)
        self.assertEqual(span.attributes["postoffice.reason"], "reject")
        self.assertEqual(on.events, [("nack", False)])
        self.assertEqual(on.targets["dst"].published, [])

    def test_drop_ends_only_ingress_with_error_and_action_reason(self):
        on, _ = run_both(self, self._scenario(Action.DROP))
        self.assertEqual(on.sink.names(), ["ingress"])
        span = on.sink.only("ingress")
        self.assertEqual(span.status, STATUS_ERROR)
        self.assertEqual(span.attributes["postoffice.reason"], "drop")
        self.assertEqual(on.events, [("ack",)])

    def test_firewall_allow_continues_to_route_and_egress(self):
        def scenario(h):
            h.router.set_firewall(Firewall([MaxPayloadBytes(10_000)]))
            h.target(mode="confirm")
            h.route()
            h.send()

        on, _ = run_both(self, scenario)
        self.assertEqual(on.sink.names(), ["egress", "ingress", "route"])
        self.assertTrue(all(s.status == STATUS_OK for s in on.sink.spans))


class UnroutableBranchTests(unittest.TestCase):
    def _unroutable(self, policy, dlq=False, dlq_mode="ok", callbacks="both"):
        def scenario(h):
            h.router.set_unroutable_policy(policy)
            if dlq_mode != "ok":
                h.dlq.mode = dlq_mode
            if callbacks == "both":
                h.send(topic="nowhere")
            else:
                h.router.route("src", "nowhere", PAYLOAD, ack_fn=h.ack)

        on, _ = run_both(self, scenario, dlq=dlq)
        return on

    def _assert_route(self, h, status, reason):
        self.assertEqual(h.sink.names(), ["ingress", "route"])
        route = h.sink.only("route")
        self.assertEqual(route.status, status)
        self.assertEqual(route.attributes["postoffice.reason"], reason)
        self.assertEqual(h.sink.only("ingress").status, STATUS_OK)

    def test_policy_dlq_handled(self):
        h = self._unroutable("dlq", dlq=True)
        self._assert_route(h, STATUS_ERROR, "unroutable")
        self.assertIn(("publish", "dlq", "system/dlq"), h.events)

    def test_policy_drop(self):
        h = self._unroutable("drop")
        self._assert_route(h, STATUS_ERROR, "unroutable_dropped")
        self.assertEqual(h.events, [("ack",)])

    def test_policy_nack_with_callback(self):
        h = self._unroutable("nack")
        self._assert_route(h, STATUS_ERROR, "unroutable_nacked")
        self.assertEqual(h.events, [("nack", False)])

    def test_policy_nack_without_nack_callback_is_dropped(self):
        h = self._unroutable("nack", callbacks="ack_only")
        self._assert_route(h, STATUS_ERROR, "unroutable_dropped")

    def test_dlq_policy_without_dlq_target_falls_through_to_nack(self):
        h = self._unroutable("dlq", dlq=False)
        self._assert_route(h, STATUS_ERROR, "unroutable_nacked")

    def test_dlq_write_failure_falls_through_to_nack(self):
        h = self._unroutable("dlq", dlq=True, dlq_mode="raise")
        self._assert_route(h, STATUS_ERROR, "unroutable_nacked")

    def test_dlq_write_failure_without_nack_callback_falls_through_to_drop(self):
        h = self._unroutable("dlq", dlq=True, dlq_mode="raise", callbacks="ack_only")
        self._assert_route(h, STATUS_ERROR, "unroutable_dropped")


class FilteredBranchTests(unittest.TestCase):
    def test_content_filter_marks_route_filtered_and_acks(self):
        def scenario(h):
            h.target(mode="confirm")
            h.route(filter={"path": "$.kind", "op": "==", "value": "keep"})
            h.send(payload=b'{"kind": "drop"}')

        on, _ = run_both(self, scenario)
        self.assertEqual(on.sink.names(), ["ingress", "route"])
        route = on.sink.only("route")
        self.assertEqual(route.status, STATUS_OK)
        self.assertEqual(route.attributes["postoffice.reason"], "filtered")
        self.assertEqual(on.events, [("ack",)])
        self.assertEqual(on.targets["dst"].published, [])

    def test_route_assigned_to_peer_engine_is_filtered(self):
        def scenario(h):
            h.router.worker_engine = "python"
            h.target(mode="confirm")
            h.route(engine="native")
            h.send()

        on, _ = run_both(self, scenario)
        self.assertEqual(on.sink.names(), ["ingress", "route"])
        self.assertEqual(on.sink.only("route").attributes["postoffice.reason"], "filtered")
        self.assertEqual(on.sink.only("route").status, STATUS_OK)
        self.assertEqual(on.events, [("ack",)])

    def test_trace_headers_never_reach_a_kwargs_filter(self):
        def scenario(h):
            h.target(mode="confirm")
            h.route(filter={"path": "$kwargs.trace_headers.traceparent", "op": "==", "value": SAMPLED})
            h.send(carrier={"traceparent": SAMPLED})

        on, off = run_both(self, scenario)
        self.assertEqual(on.targets["dst"].published, [])
        self.assertEqual(on.sink.only("route").attributes["postoffice.reason"], "filtered")
        self.assertEqual(off.targets["dst"].published, [])


class EgressFailureBranchTests(unittest.TestCase):
    def test_schema_transform_failure(self):
        def scenario(h):
            h.target(mode="confirm")
            h.route(output_format="json")
            with mock.patch.object(h.router.converter, "convert", side_effect=ValueError("bad schema")):
                h.send()

        on, _ = run_both(self, scenario, dlq=True)
        self.assertEqual(on.sink.names(), ["egress", "ingress", "route"])
        egress = on.sink.only("egress")
        self.assertEqual(egress.status, STATUS_ERROR)
        self.assertEqual(egress.attributes["postoffice.reason"], "schema_validation_error")
        self.assertEqual(on.targets["dst"].published, [])
        self.assertIn(("publish", "dlq", "system/dlq"), on.events)
        self.assertEqual(egress.attributes["messaging.message.body.size"], len(PAYLOAD))

    def test_schema_transform_failure_without_callbacks_uses_dlq_path(self):
        def scenario(h):
            h.target(mode="confirm")
            h.route(output_format="json")
            with mock.patch.object(h.router.converter, "convert", side_effect=ValueError("bad")):
                h.send(callbacks=False)

        on, _ = run_both(self, scenario, dlq=True)
        self.assertEqual(on.sink.only("egress").attributes["postoffice.reason"], "schema_validation_error")
        self.assertEqual(on.events, [("publish", "dlq", "system/dlq")])

    def test_unregistered_target(self):
        def scenario(h):
            h.route(target="ghost")
            h.send()

        on, _ = run_both(self, scenario, dlq=True)
        egress = on.sink.only("egress")
        self.assertEqual(egress.status, STATUS_ERROR)
        self.assertEqual(egress.attributes["postoffice.reason"], "unregistered_target")
        self.assertEqual(egress.attributes["messaging.system"], "unknown")
        self.assertEqual(egress.attributes["postoffice.target_broker"], "ghost")

    def test_publish_raises(self):
        def scenario(h):
            h.target(mode="raise")
            h.route()
            h.send()

        on, _ = run_both(self, scenario)
        egress = on.sink.only("egress")
        self.assertEqual(egress.status, STATUS_ERROR)
        self.assertEqual(egress.attributes["postoffice.reason"], "publish_failure")
        self.assertEqual(on.events, [("publish", "dst", "out/t")])  # the requeue nack is delayed by the retry cap

    def test_adapter_on_error_then_raise_gives_one_egress_span_and_runs_the_original(self):
        def scenario(h):
            h.target(mode="error_raise", protocol="mqtt")
            h.route()
            h.send()

        on, _ = run_both(self, scenario, dlq=True)
        self.assertEqual(len(on.sink.named("egress")), 1)
        self.assertEqual(on.sink.only("egress").attributes["postoffice.reason"], "publish_failure")
        # the coordinator's DLQ-then-ack path still ran exactly as it does untraced
        self.assertIn(("publish", "dlq", "system/dlq"), on.events)

    def test_adapter_on_error_callback_only(self):
        def scenario(h):
            h.target(mode="error")
            h.route()
            h.send()

        on, _ = run_both(self, scenario)
        egress = on.sink.only("egress")
        self.assertEqual(egress.status, STATUS_ERROR)
        self.assertEqual(egress.attributes["postoffice.reason"], "publish_failure")

    def test_breaker_without_coordinator_keeps_the_dlq_fallback(self):
        def scenario(h):
            h.router.configure_circuit_breaker("dst", failure_threshold=5)
            h.target(mode="error")
            h.route()
            h.send(callbacks=False)

        on, off = run_both(self, scenario, dlq=True)
        self.assertEqual(on.events, [("publish", "dst", "out/t"), ("publish", "dlq", "system/dlq")])
        self.assertEqual(on.sink.only("egress").attributes["postoffice.reason"], "publish_failure")

    def test_breaker_failure_bookkeeping_is_unchanged(self):
        def scenario(h):
            cb = h.router.configure_circuit_breaker("dst", failure_threshold=2, recovery_timeout=1000)
            h.target(mode="error")
            h.route()
            h.send()
            h.send()
            h.events.append(("state", cb.state.value if hasattr(cb.state, "value") else str(cb.state)))

        run_both(self, scenario)

    def test_breaker_confirm_and_successful_publish_end_egress_ok(self):
        def scenario(h):
            h.router.configure_circuit_breaker("dst", failure_threshold=2)
            h.target(mode="confirm")
            h.route()
            h.send()

        on, _ = run_both(self, scenario)
        self.assertEqual(on.sink.only("egress").status, STATUS_OK)
        self.assertEqual(on.events[-1], ("ack",))


class CircuitOpenBranchTests(unittest.TestCase):
    def _open(self, h, **target_kwargs):
        cb = h.router.configure_circuit_breaker("dst", failure_threshold=1, recovery_timeout=1000)
        cb.record_failure()
        target = h.target(**target_kwargs)
        h.route()
        return target

    def test_open_and_buffered_keeps_egress_open_until_the_flush_confirms(self):
        def scenario(h):
            self._open(h, cls=BufferingClient, buffer_ok=True)
            h.send()

        on, _ = run_both(self, scenario)
        self.assertEqual(on.sink.names(), ["ingress", "route"])
        target = on.targets["dst"]
        _topic, _msg, kwargs = target.buffered[0]
        self.assertRegex(kwargs["trace_headers"]["traceparent"], r"^00-[0-9a-f]{32}-[0-9a-f]{16}-01$")
        kwargs["on_confirm"]()
        egress = on.sink.only("egress")
        self.assertEqual(egress.status, STATUS_OK)
        self.assertEqual(on.events[-1], ("ack",))
        self.assertEqual(kwargs["trace_headers"]["traceparent"].split("-")[2], egress.span_id)

    def test_buffered_kwargs_are_unchanged_when_tracing_is_off(self):
        h = Harness(traced=False)
        target = self._open(h, cls=BufferingClient, buffer_ok=True)
        h.send()
        kwargs = target.buffered[0][2]
        self.assertNotIn("trace_headers", kwargs)
        self.assertIs(kwargs["on_confirm"].__func__, _FanoutCoordinator.on_confirm)

    def test_open_and_not_buffered_fails_egress_with_circuit_open(self):
        def scenario(h):
            self._open(h, cls=BufferingClient, buffer_ok=False)
            h.send()

        on, _ = run_both(self, scenario, dlq=True)
        egress = on.sink.only("egress")
        self.assertEqual(egress.status, STATUS_ERROR)
        self.assertEqual(egress.attributes["postoffice.reason"], "circuit_open")
        self.assertIn(("publish", "dlq", "system/dlq"), on.events)

    def test_open_without_a_buffer_fails_egress_with_circuit_open(self):
        def scenario(h):
            self._open(h)
            h.send(callbacks=False)

        on, _ = run_both(self, scenario, dlq=True)
        self.assertEqual(on.sink.only("egress").attributes["postoffice.reason"], "circuit_open")
        self.assertEqual(on.events, [("publish", "dlq", "system/dlq")])


class FanoutTests(unittest.TestCase):
    def _fanout(self, **harness_kwargs):
        h = Harness(**harness_kwargs)
        t1 = h.target("t1", "kafka")
        t2 = h.target("t2", "amqp")
        h.route(target="t1", target_topic="o1")
        h.route(target="t2", target_topic="o2")
        return h, t1, t2

    def test_two_egress_spans_are_children_of_the_single_route_span(self):
        h, t1, t2 = self._fanout()
        h.send(carrier={"traceparent": SAMPLED})
        for target in (t1, t2):
            target.published[0][2]["on_confirm"]()
        route = h.sink.only("route")
        egresses = h.sink.named("egress")
        self.assertEqual(len(egresses), 2)
        self.assertEqual({e.parent_span_id for e in egresses}, {route.span_id})
        self.assertEqual(len({e.span_id for e in egresses}), 2)
        self.assertEqual({e.trace_id for e in h.sink.spans}, {TRACE_ID})
        self.assertEqual(
            {e.attributes["messaging.system"] for e in egresses}, {"kafka", "rabbitmq"}
        )

    def test_each_target_receives_its_own_trace_headers(self):
        h, t1, t2 = self._fanout()
        h.send(carrier={"traceparent": SAMPLED})
        for target in (t1, t2):
            target.published[0][2]["on_confirm"]()
        by_topic = {e.attributes["messaging.destination.name"]: e for e in h.sink.named("egress")}
        for target, topic in ((t1, "o1"), (t2, "o2")):
            headers = target.published[0][2]["trace_headers"]
            self.assertEqual(headers["traceparent"], f"00-{TRACE_ID}-{by_topic[topic].span_id}-01")
        self.assertNotEqual(
            t1.published[0][2]["trace_headers"]["traceparent"],
            t2.published[0][2]["trace_headers"]["traceparent"],
        )

    def test_confirming_one_leaves_the_other_open_and_late_confirms_end_later(self):
        h, t1, t2 = self._fanout()
        h.send()
        # route() has returned: ingress and route are already ended, both egress spans are still open
        self.assertEqual(h.sink.names(), ["ingress", "route"])
        t1.published[0][2]["on_confirm"]()
        self.assertEqual(h.sink.names(), ["egress", "ingress", "route"])
        self.assertEqual(h.events, [("publish", "t1", "o1"), ("publish", "t2", "o2")])
        t2.published[0][2]["on_error"](RuntimeError("late"))
        self.assertEqual(sorted(s.status for s in h.sink.named("egress")), [STATUS_OK, STATUS_ERROR])
        late = [s for s in h.sink.named("egress") if s.status == STATUS_ERROR][0]
        self.assertEqual(late.attributes["postoffice.reason"], "publish_failure")

    def test_fanout_delivery_behavior_matches_untraced(self):
        def scenario(h):
            t1 = h.target("t1", "kafka")
            t2 = h.target("t2", "amqp")
            h.route(target="t1", target_topic="o1")
            h.route(target="t2", target_topic="o2")
            h.send()
            t1.published[0][2]["on_confirm"]()
            h.events.append(("after-first-confirm",))
            t2.published[0][2]["on_confirm"]()

        on, _ = run_both(self, scenario)
        self.assertEqual(on.events[-1], ("ack",))
        self.assertEqual(on.events.count(("ack",)), 1)


class SamplingAndCarrierTests(unittest.TestCase):
    def test_unsampled_carrier_records_nothing_but_propagates_flag_00(self):
        h = Harness()
        t = h.target(mode="confirm")
        h.route()
        h.send(carrier={"traceparent": UNSAMPLED})
        self.assertEqual(h.sink.spans, [])
        headers = t.published[0][2]["trace_headers"]
        self.assertEqual(headers["traceparent"][:36], f"00-{TRACE_ID}-")
        self.assertTrue(headers["traceparent"].endswith("-00"))
        self.assertNotEqual(headers["traceparent"].split("-")[2], PARENT_ID)

    def test_carrierless_message_starts_a_new_root_and_is_still_routed_and_acked(self):
        h = Harness()
        h.target(mode="confirm")
        h.route()
        h.send()
        self.assertIsNone(h.sink.only("ingress").parent_span_id)
        self.assertEqual(h.events[-1], ("ack",))

    def test_malformed_carrier_starts_a_new_root_and_is_still_routed_and_acked(self):
        h = Harness()
        t = h.target(mode="confirm")
        h.route()
        h.send(carrier={"traceparent": "not-a-traceparent", "tracestate": "k=v"})
        ingress = h.sink.only("ingress")
        self.assertIsNone(ingress.parent_span_id)
        self.assertNotEqual(ingress.trace_id, TRACE_ID)
        self.assertNotIn("tracestate", t.published[0][2]["trace_headers"])
        self.assertEqual(h.events[-1], ("ack",))

    def test_hostile_carrier_object_is_ignored(self):
        h = Harness()
        h.target(mode="confirm")
        h.route()
        h.send(carrier=object())
        self.assertEqual(h.sink.names(), ["egress", "ingress", "route"])
        self.assertEqual(h.events[-1], ("ack",))

    def test_valid_carrier_continues_the_trace_and_tracestate_passes_through(self):
        h = Harness()
        t = h.target(mode="confirm")
        h.route()
        h.send(carrier={"traceparent": SAMPLED, "tracestate": "rojo=1,congo=2"})
        ingress = h.sink.only("ingress")
        self.assertEqual((ingress.trace_id, ingress.parent_span_id), (TRACE_ID, PARENT_ID))
        self.assertEqual(t.published[0][2]["trace_headers"]["tracestate"], "rojo=1,congo=2")


class OffPathTests(unittest.TestCase):
    def test_publish_kwargs_identical_to_a_router_that_never_had_a_tracer(self):
        def scenario(h, carrier):
            h.target(mode="ok")
            h.route(qos=1)
            h.send(carrier=carrier, qos=1)
            return h.targets["dst"].published[0][2]

        baseline = Harness(traced=False)
        base_kwargs = scenario(baseline, None)
        with_carrier = Harness(traced=False)
        carrier_kwargs = scenario(with_carrier, {"traceparent": SAMPLED, "tracestate": "a=1"})
        self.assertEqual(sorted(carrier_kwargs), sorted(base_kwargs))
        self.assertNotIn("trace_headers", carrier_kwargs)
        self.assertIs(carrier_kwargs["on_confirm"].__func__, base_kwargs["on_confirm"].__func__)
        self.assertEqual(carrier_kwargs["on_error"].__code__, base_kwargs["on_error"].__code__)

    def test_callbacks_are_the_coordinators_when_off(self):
        h = Harness(traced=False)
        h.target(mode="ok")
        h.route()
        h.send()
        kwargs = h.targets["dst"].published[0][2]
        self.assertIs(kwargs["on_confirm"].__func__, _FanoutCoordinator.on_confirm)
        self.assertEqual(sorted(kwargs), ["on_confirm", "on_error"])

    def test_no_callbacks_means_no_extra_kwargs_when_off(self):
        h = Harness(traced=False)
        h.target(mode="ok")
        h.route()
        h.send(callbacks=False, carrier={"traceparent": SAMPLED})
        self.assertEqual(h.targets["dst"].published[0][2], {})

    def test_tracer_is_never_called_when_off(self):
        with mock.patch.object(Tracer, "start_ingress") as start:
            h = Harness(traced=False)
            h.target(mode="confirm")
            h.route()
            h.send(carrier={"traceparent": SAMPLED})
            h.router.set_inflight_limit("src", 5)
            h.send(carrier={"traceparent": SAMPLED})
        start.assert_not_called()

    def test_trace_headers_is_popped_even_when_off(self):
        h = Harness(traced=False)
        h.target(mode="confirm")
        h.route(filter={"path": "$kwargs.trace_headers.traceparent", "op": "==", "value": SAMPLED})
        h.send(carrier={"traceparent": SAMPLED})
        self.assertEqual(h.targets["dst"].published, [])

    def test_traced_publish_kwargs_carry_only_the_router_set_headers(self):
        h = Harness()
        h.target(mode="ok")
        h.route()
        h.send(carrier={"traceparent": SAMPLED, "tracestate": "a=1"}, qos=1)
        kwargs = h.targets["dst"].published[0][2]
        self.assertEqual(sorted(kwargs), ["delivery_mode", "on_confirm", "on_error", "trace_headers"])
        egress = h.sink.named("egress")
        self.assertEqual(egress, [])  # not yet confirmed
        self.assertNotEqual(kwargs["trace_headers"]["traceparent"], SAMPLED)
        self.assertEqual(kwargs["trace_headers"]["tracestate"], "a=1")

    def test_traced_and_untraced_publish_differ_only_by_trace_headers_and_wrapped_callbacks(self):
        on, off = Harness(traced=True), Harness(traced=False)
        for h in (on, off):
            h.target(mode="ok")
            h.route(qos=0)
            h.send(qos=1)
        k_on, k_off = on.targets["dst"].published[0][2], off.targets["dst"].published[0][2]
        self.assertEqual(sorted(set(k_on) - set(k_off)), ["trace_headers"])
        self.assertEqual(sorted(set(k_off) - set(k_on)), [])
        self.assertEqual(k_on["delivery_mode"], k_off["delivery_mode"])


class InflightLimiterTests(unittest.TestCase):
    def test_spans_when_on_and_none_for_a_shed_message(self):
        h = Harness()
        h.target(mode="ok")
        h.route()
        h.router.set_inflight_limit("src", 1)
        h.send()
        self.assertEqual(h.sink.names(), ["ingress", "route"])
        self.assertIn(("publish", "dst", "out/t"), h.events)
        before = len(h.sink.spans)
        h.send()  # the first message holds the only lease: this one is shed
        self.assertEqual(len(h.sink.spans), before)
        self.assertEqual(h.events.count(("publish", "dst", "out/t")), 1)
        self.assertEqual(h.events[-1], ("nack", True))


class ProtocolNameTests(unittest.TestCase):
    EXPECTED = {
        "kafka": "kafka", "amqp": "rabbitmq", "mqtt": "mqtt", "nanomq": "mqtt",
        "http": "http", "webhook": "http", "websocket": "websocket",
    }

    def test_registry_records_the_protocol_name_on_created_clients(self):
        import postoffice.plugins  # noqa: F401  (registers the plugins)

        router = Router()
        for protocol in self.EXPECTED:
            with self.subTest(protocol):
                client = ClientRegistry.create_client(protocol, f"c-{protocol}", router)
                self.assertEqual(client.protocol_name, protocol)

    def test_spans_carry_the_real_protocol_for_ingress_and_egress(self):
        for protocol, system in self.EXPECTED.items():
            with self.subTest(protocol):
                h = Harness(source_protocol=protocol)
                h.target(protocol=protocol, mode="confirm")
                h.route()
                h.send()
                self.assertEqual(h.sink.only("ingress").attributes["messaging.system"], system)
                self.assertEqual(h.sink.only("egress").attributes["messaging.system"], system)

    def test_client_without_protocol_name_gives_unknown(self):
        h = Harness(source_protocol=None)
        h.target(protocol=None, mode="confirm")
        h.route()
        h.send()
        self.assertEqual(h.sink.only("ingress").attributes["messaging.system"], "unknown")
        self.assertEqual(h.sink.only("egress").attributes["messaging.system"], "unknown")

    def test_mock_clients_give_unknown(self):
        h = Harness()
        client = mock.MagicMock()
        client.name = "mocked"
        h.router.register_client(client)
        h.route(target="mocked")
        h.send()
        client.publish.call_args.kwargs["on_confirm"]()
        self.assertEqual(h.sink.only("egress").attributes["messaging.system"], "unknown")


class AttributeTests(unittest.TestCase):
    def test_route_id_uses_the_concrete_topic(self):
        h = Harness()
        h.target(mode="confirm")
        h.route(source_topic="sensors/+/temp", target_topic="out/x")
        h.send(topic="sensors/a/temp")
        self.assertEqual(
            h.sink.only("egress").attributes["postoffice.route_id"], "src:sensors/a/temp->dst:out/x"
        )

    def test_each_span_carries_exactly_its_c2_key_set(self):
        h = Harness()
        h.target(mode="confirm")
        h.route()
        h.send()
        self.assertEqual(set(h.sink.only("ingress").attributes), INGRESS_KEYS)
        self.assertEqual(set(h.sink.only("route").attributes), ROUTE_KEYS)
        self.assertEqual(set(h.sink.only("egress").attributes), EGRESS_KEYS)

    def test_attribute_values(self):
        h = Harness(source_protocol="kafka")
        h.target(protocol="amqp", mode="confirm")
        h.route()
        h.send()
        ingress, route, egress = (h.sink.only(n).attributes for n in ("ingress", "route", "egress"))
        self.assertEqual(ingress["postoffice.source_broker"], "src")
        self.assertEqual(ingress["messaging.destination.name"], "in/t")
        self.assertEqual(ingress["messaging.message.body.size"], len(PAYLOAD))
        self.assertEqual(route["messaging.message.body.size"], len(PAYLOAD))
        self.assertEqual(egress["postoffice.target_broker"], "dst")
        self.assertEqual(egress["messaging.destination.name"], "out/t")
        self.assertEqual(egress["messaging.system"], "rabbitmq")

    def test_no_payload_or_credential_content_in_any_span(self):
        h = Harness()
        h.target(mode="confirm")
        h.route()
        h.send(carrier={"traceparent": SAMPLED, "tracestate": "vendor=hunter2"}, authorization="Bearer tok-1")
        blob = repr([(s.name, s.attributes, s.trace_state) for s in h.sink.spans])
        for needle in ("4111", "classified-payload", "tok-1"):
            self.assertNotIn(needle, blob)

    def test_oversize_topic_is_truncated_to_256_characters(self):
        h = Harness()
        h.target(mode="confirm")
        topic = "t/" + "x" * 10_240
        h.route(source_topic=topic, target_topic=topic)
        h.send(topic=topic)
        for span in h.sink.spans:
            for value in span.attributes.values():
                if isinstance(value, str):
                    self.assertLessEqual(len(value), 256)

    def test_body_size_after_a_transform_is_the_outbound_size(self):
        h = Harness()
        h.target(mode="confirm")
        h.route(output_format="json")
        with mock.patch.object(h.router.converter, "convert", return_value=b"xy"):
            h.send()
        self.assertEqual(h.sink.only("egress").attributes["messaging.message.body.size"], 2)
        self.assertEqual(h.sink.only("route").attributes["messaging.message.body.size"], len(PAYLOAD))

    def test_spans_are_connected_in_one_trace(self):
        h = Harness()
        h.target(mode="confirm")
        h.route()
        h.send(carrier={"traceparent": SAMPLED})
        ingress, route, egress = (h.sink.only(n) for n in ("ingress", "route", "egress"))
        self.assertEqual({s.trace_id for s in h.sink.spans}, {TRACE_ID})
        self.assertEqual(ingress.parent_span_id, PARENT_ID)
        self.assertEqual(route.parent_span_id, ingress.span_id)
        self.assertEqual(egress.parent_span_id, route.span_id)
        self.assertEqual((ingress.kind, route.kind, egress.kind), (5, 1, 4))


class TracerFailureIsolationTests(unittest.TestCase):
    def test_raising_sink_does_not_change_delivery(self):
        def boom(_span):
            raise RuntimeError("sink down")

        def scenario(h):
            h.target(mode="confirm")
            h.route()
            h.send()

        off = Harness(traced=False)
        scenario(off)
        on = Harness(traced=True)
        on.router.tracer = Tracer(boom)
        scenario(on)
        self.assertEqual(on.events, off.events)

    def test_tracer_that_raises_from_start_ingress_is_isolated_by_the_tracer_itself(self):
        h = Harness()
        h.target(mode="confirm")
        h.route()
        with mock.patch("postoffice.otel.tracing.Span", side_effect=RuntimeError("span ctor")):
            h.send()
        self.assertEqual(h.events[-1], ("ack",))
        self.assertEqual(len(h.targets["dst"].published), 1)


if __name__ == "__main__":
    unittest.main()
