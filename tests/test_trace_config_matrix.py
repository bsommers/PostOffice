"""Cross-engine OTEL_* traces configuration matrix (Phase 12, plan 07, 12-CONTRACT.md C5).

Every row is evaluated against the Python engine (``PostOffice.start()``) and the native engine
(``NativeEngine.start_otlp_export()``) and the observations must agree with each other and with the
documented expectation: whether traces are enabled, which traces thread runs, which collector path is hit,
and whether a new root and/or a sampled incoming parent is recorded. ``https://`` is excluded on purpose:
the native engine refuses it by design (Phase 11 D-02) and the Python engine does not.

Observation is through the collector and the thread list only, never through private attributes.
"""

import os
import sys
import threading
import time
import unittest
from unittest import mock
from unittest.mock import MagicMock

sys.path.insert(0, os.path.dirname(__file__))
from fakes_otlp_collector import FakeOtlpCollector, wait_until  # noqa: E402
from native_otlp_helpers import native_trace_threads, routed_engine  # noqa: E402

from postoffice.app import PostOffice  # noqa: E402
from postoffice.native import NativeEngine  # noqa: E402

TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736"
PARENT_ID = "00f067aa0ba902b7"
TP_SAMPLED = f"00-{TRACE_ID}-{PARENT_ID}-01"

TRACES = "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"
BASE = "OTEL_EXPORTER_OTLP_ENDPOINT"
SDK = "OTEL_SDK_DISABLED"
EXPORTER = "OTEL_TRACES_EXPORTER"
SAMPLER = "OTEL_TRACES_SAMPLER"
ARG = "OTEL_TRACES_SAMPLER_ARG"
INTERVAL = "OTEL_METRIC_EXPORT_INTERVAL"

OFF = (False, False, False, ())


def on(path="/v1/traces", root=True, parent=True):
    return (True, root, parent, (path,))


# (label, environment with a {url} placeholder, expected observation)
ROWS = [
    ("traces endpoint only, exact path", {TRACES: "{url}/custom/traces"}, on("/custom/traces")),
    ("traces endpoint with a query", {TRACES: "{url}/custom/traces?tenant=a"}, on("/custom/traces?tenant=a")),
    ("base endpoint only appends v1 traces", {BASE: "{url}"}, on("/v1/traces")),
    ("base endpoint trailing slash is trimmed", {BASE: "{url}/"}, on("/v1/traces")),
    ("both endpoints, traces endpoint wins", {TRACES: "{url}/win/traces", BASE: "{url}"}, on("/win/traces")),
    ("neither endpoint", {}, OFF),
    ("blank traces endpoint counts as unset", {TRACES: "   ", BASE: "{url}"}, on("/v1/traces")),
    ("blank base endpoint counts as unset", {BASE: "  "}, OFF),
    ("exporter none disables", {BASE: "{url}", EXPORTER: "none"}, OFF),
    ("exporter NoNe in mixed case disables", {BASE: "{url}", EXPORTER: "NoNe"}, OFF),
    ("exporter none padded disables", {BASE: "{url}", EXPORTER: "  none  "}, OFF),
    ("exporter otlp is ignored", {BASE: "{url}", EXPORTER: "otlp"}, on()),
    ("blank exporter counts as unset", {BASE: "{url}", EXPORTER: "   "}, on()),
    ("sdk disabled true", {BASE: "{url}", SDK: "true"}, OFF),
    ("sdk disabled TRUE padded", {BASE: "{url}", SDK: " TRUE "}, OFF),
    ("sdk disabled false stays enabled", {BASE: "{url}", SDK: "false"}, on()),
    ("sampler always_on", {BASE: "{url}", SAMPLER: "always_on"}, on()),
    ("sampler parentbased_always_on", {BASE: "{url}", SAMPLER: "parentbased_always_on"}, on()),
    ("sampler name is case-insensitive", {BASE: "{url}", SAMPLER: " ALWAYS_OFF "}, on(root=False)),
    ("sampler always_off records only sampled parents", {BASE: "{url}", SAMPLER: "always_off"}, on(root=False)),
    (
        "sampler parentbased_always_off records only sampled parents",
        {BASE: "{url}", SAMPLER: "parentbased_always_off"},
        on(root=False),
    ),
    ("sampler traceidratio arg 0.0", {BASE: "{url}", SAMPLER: "traceidratio", ARG: "0.0"}, on(root=False)),
    (
        "sampler parentbased_traceidratio arg 0.0",
        {BASE: "{url}", SAMPLER: "parentbased_traceidratio", ARG: "0.0"},
        on(root=False),
    ),
    ("sampler traceidratio arg 1.0", {BASE: "{url}", SAMPLER: "traceidratio", ARG: "1.0"}, on()),
    ("sampler traceidratio invalid arg falls back to 1.0", {BASE: "{url}", SAMPLER: "traceidratio", ARG: "abc"}, on()),
    ("sampler traceidratio out of range arg falls back to 1.0", {BASE: "{url}", SAMPLER: "traceidratio", ARG: "7"}, on()),
    ("sampler unknown name disables", {BASE: "{url}", SAMPLER: "bogus_sampler"}, OFF),
    ("invalid metric interval does not disable traces", {BASE: "{url}", INTERVAL: "abc"}, on()),
    ("zero metric interval does not disable traces", {BASE: "{url}", INTERVAL: "0"}, on()),
    ("grpc protocol disables with a warning", {BASE: "{url}", "OTEL_EXPORTER_OTLP_PROTOCOL": "grpc"}, OFF),
    ("traces grpc protocol disables", {BASE: "{url}", "OTEL_EXPORTER_OTLP_TRACES_PROTOCOL": "grpc"}, OFF),
    ("unknown protocol still sends json", {BASE: "{url}", "OTEL_EXPORTER_OTLP_PROTOCOL": "weird"}, on()),
    ("credentials in the traces endpoint disable", {TRACES: "http://user:pw@{host}/v1/traces"}, OFF),
]


def _clean_env(**extra):
    env = {k: v for k, v in os.environ.items() if not k.startswith("OTEL_")}
    env.update(extra)
    return env


def _render(template, collector):
    host = collector.url.split("//", 1)[1]
    values = {k: v.replace("{url}", collector.url).replace("{host}", host) for k, v in template.items()}
    values["OTEL_BSP_SCHEDULE_DELAY"] = "50"
    return _clean_env(**values)


def _span_requests(collector):
    return [r for r in list(collector.requests) if isinstance(r.json, dict) and "resourceSpans" in r.json]


def _observe(collector, expected):
    """Waits for the spans ``expected`` implies, then returns ``(root exported, parent exported, paths)``."""
    want = 3 * (int(expected[1]) + int(expected[2]))
    if want:
        wait_until(lambda: sum(_count(r) for r in _span_requests(collector)) >= want, timeout=3.0)
        time.sleep(0.15)  # surface any extra span
    else:
        time.sleep(0.45)
    reqs = _span_requests(collector)
    trace_ids = set()
    for req in reqs:
        for rs in req.json["resourceSpans"]:
            for ss in rs["scopeSpans"]:
                trace_ids.update(span["traceId"] for span in ss["spans"])
    root = any(t != TRACE_ID for t in trace_ids)
    parent = TRACE_ID in trace_ids
    paths = tuple(sorted({r.path for r in reqs}))
    return root, parent, paths


def _count(request):
    return sum(len(ss["spans"]) for rs in request.json["resourceSpans"] for ss in rs["scopeSpans"])


class ConfigMatrixBase(unittest.TestCase):
    def setUp(self):
        NativeEngine().metrics_text()  # load the library before patching the environment
        self.collector = FakeOtlpCollector().start()
        self.addCleanup(self.collector.stop)

    def observe_python(self, template, expected):
        patcher = mock.patch("postoffice.registry.ClientRegistry.create_client")
        factory = patcher.start()
        self.addCleanup(patcher.stop)

        def make(protocol, name, router, **kwargs):
            client = MagicMock()
            client.name = name

            def publish(topic, msg, on_confirm=None, on_error=None, **kw):
                if on_confirm:
                    on_confirm()

            client.publish.side_effect = publish
            return client

        factory.side_effect = make
        before = len([t for t in threading.enumerate() if t.name == "postoffice-otel-traces"])
        with mock.patch.dict(os.environ, _render(template, self.collector), clear=True):
            po = PostOffice()
            po.add_broker("src", "mqtt")
            po.add_broker("dst", "mqtt")
            po.add_route("src", "in/#", "dst", "out/x")
            po.start()
        try:
            po.router.route("src", "in/a", b"root", ack_fn=lambda: None)
            po.router.route(
                "src", "in/a", b"child", ack_fn=lambda: None, trace_headers={"traceparent": TP_SAMPLED}
            )
            observed = _observe(self.collector, expected)
            # Counted after the traffic: a native thread sets its kernel name a moment after it spawns.
            enabled = len([t for t in threading.enumerate() if t.name == "postoffice-otel-traces"]) - before == 1
            return (enabled,) + observed
        finally:
            po.stop()

    def observe_native(self, template, expected):
        before = native_trace_threads()
        with mock.patch.dict(os.environ, _render(template, self.collector), clear=True):
            engine = routed_engine(messages=0)
            engine.start_otlp_export()
        try:
            for carrier in (None, {"traceparent": TP_SAMPLED}):
                kwargs = None if carrier is None else {"trace_headers": carrier}
                out = engine.route("src", "in/a", b"x", source_kwargs=kwargs, now_sec=10.0)
                for entry in out["published"]:
                    trace = entry.get("trace")
                    if trace:
                        engine.end_egress(trace["span"], True)
            observed = _observe(self.collector, expected)
            enabled = native_trace_threads() - before == 1  # see the note in observe_python
            return (enabled,) + observed
        finally:
            engine.stop_otlp_export()

    def check_row(self, template, expected):
        python_obs = self.observe_python(template, expected)
        self.collector.clear()
        native_obs = self.observe_native(template, expected)
        self.assertEqual(native_obs, python_obs, "the two engines disagree")
        self.assertEqual(python_obs, expected)


def _make_row_test(template, expected):
    def test(self):
        self.check_row(template, expected)

    return test


class TracesConfigMatrixTests(ConfigMatrixBase):
    """One generated test per matrix row (see ``ROWS``)."""


for _index, (_label, _template, _expected) in enumerate(ROWS):
    _slug = "".join(c if c.isalnum() else "_" for c in _label.lower()).strip("_")
    setattr(TracesConfigMatrixTests, f"test_{_index:02d}_{_slug}", _make_row_test(_template, _expected))


class MatrixShapeTests(unittest.TestCase):
    def test_matrix_labels_are_unique_and_cover_the_contract(self):
        labels = [label for label, _t, _e in ROWS]
        self.assertEqual(len(labels), len(set(labels)))
        self.assertGreaterEqual(len(ROWS), 30)

    def test_https_is_excluded_because_native_refuses_it_by_design(self):
        for _label, template, _expected in ROWS:
            for value in template.values():
                self.assertNotIn("https://", value)


if __name__ == "__main__":
    unittest.main()
