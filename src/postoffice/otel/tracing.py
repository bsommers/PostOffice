"""W3C Trace Context propagation and per-message span model (Phase 12, OTEL-03 / OTEL-04).

One trace per routed message: ``ingress`` (CONSUMER) -> ``route`` (INTERNAL) -> ``egress`` (PRODUCER).
The egress span-id is the parent-id injected into the outgoing ``traceparent``. Span attributes are
restricted to a fixed whitelist (never payload content, never header values other than trace IDs).

Nothing here may raise into routing: every public method of ``Tracer``, ``IngressScope`` and
``EgressSpan`` degrades to a no-op on internal failure. All shapes follow ``12-CONTRACT.md``.
"""

import logging
import random
import re
import threading
import time
from typing import Any, Callable, Dict, Iterable, List, Mapping, Optional, Tuple

logger = logging.getLogger(__name__)

SPAN_KIND_INTERNAL = 1
SPAN_KIND_PRODUCER = 4
SPAN_KIND_CONSUMER = 5

STATUS_UNSET = 0
STATUS_OK = 1
STATUS_ERROR = 2

MAX_HEADER_LEN = 512
MAX_TRACESTATE_MEMBERS = 32
MAX_ATTR_STRING_LEN = 256

_SAMPLER_SPACE = 72057594037927936.0  # 2**56

_TRACEPARENT_RE = re.compile(r"([0-9a-f]{2})-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})")
_TS_KEY_SIMPLE_RE = re.compile(r"[a-z0-9][a-z0-9_\-*/]{0,255}")
_TS_KEY_TENANT_RE = re.compile(r"[a-z0-9][a-z0-9_\-*/]{0,240}")
_TS_KEY_SYSTEM_RE = re.compile(r"[a-z0-9][a-z0-9_\-*/]{0,13}")
_TS_VALUE_RE = re.compile(r"[\x20-\x2b\x2d-\x3c\x3e-\x7e]{1,256}")

_MESSAGING_SYSTEMS = {
    "kafka": "kafka",
    "amqp": "rabbitmq",
    "mqtt": "mqtt",
    "nanomq": "mqtt",
    "http": "http",
    "webhook": "http",
    "websocket": "websocket",
}

_BODY_SIZE = "messaging.message.body.size"
_ATTR_WHITELIST: Dict[str, frozenset] = {
    "ingress": frozenset({
        "postoffice.source_broker", "messaging.system", "messaging.destination.name", _BODY_SIZE,
        "postoffice.reason",
    }),
    "route": frozenset({
        "postoffice.source_broker", "messaging.destination.name", _BODY_SIZE, "postoffice.reason",
    }),
    "egress": frozenset({
        "postoffice.route_id", "postoffice.source_broker", "postoffice.target_broker",
        "messaging.system", "messaging.destination.name", _BODY_SIZE, "postoffice.reason",
    }),
}


# ---------------------------------------------------------------------------
# W3C parsing and formatting
# ---------------------------------------------------------------------------

def parse_traceparent(value: Any) -> Optional[Tuple[str, str, bool]]:
    """Returns ``(trace_id, parent_id, sampled)`` for a valid traceparent, else ``None`` (never raises)."""
    try:
        if not isinstance(value, str):
            return None
        n = len(value)
        if n < 55 or n > MAX_HEADER_LEN:
            return None
        m = _TRACEPARENT_RE.fullmatch(value, 0, 55)
        if m is None:
            return None
        version, trace_id, parent_id, flags = m.groups()
        if version == "ff":
            return None
        if version == "00":
            if n != 55:
                return None
        elif n > 55 and value[55] != "-":
            return None
        if trace_id == "0" * 32 or parent_id == "0" * 16:
            return None
        return trace_id, parent_id, bool(int(flags, 16) & 0x01)
    except Exception:
        return None


def format_traceparent(trace_id: str, span_id: str, sampled: bool) -> str:
    return f"00-{trace_id}-{span_id}-{'01' if sampled else '00'}"


def valid_tracestate(value: Any) -> Optional[str]:
    """Returns ``value`` unchanged when it is a valid W3C tracestate, else ``None`` (never truncates)."""
    try:
        if not isinstance(value, str) or not value or len(value) > MAX_HEADER_LEN:
            return None
        members = value.split(",")
        if len(members) > MAX_TRACESTATE_MEMBERS:
            return None
        seen = set()
        for member in members:
            member = member.strip(" \t")
            if not member:
                return None
            key, sep, val = member.partition("=")
            if not sep or "=" in val:
                return None
            if key in seen:
                return None
            seen.add(key)
            if "@" in key:
                tenant, at, system = key.partition("@")
                if "@" in system or len(key) > 256:
                    return None
                if not _TS_KEY_TENANT_RE.fullmatch(tenant) or not _TS_KEY_SYSTEM_RE.fullmatch(system):
                    return None
            elif not _TS_KEY_SIMPLE_RE.fullmatch(key):
                return None
            if not _TS_VALUE_RE.fullmatch(val) or val.endswith(" "):
                return None
        return value
    except Exception:
        return None


def messaging_system(protocol_name: Any) -> str:
    """Maps a broker protocol name to the OTel ``messaging.system`` value (C3)."""
    try:
        if not isinstance(protocol_name, str) or not protocol_name:
            return "unknown"
        mapped = _MESSAGING_SYSTEMS.get(protocol_name)
        if mapped is not None:
            return mapped
        if len(protocol_name) <= 64 and all(0x20 <= ord(c) <= 0x7e for c in protocol_name):
            return protocol_name
        return "unknown"
    except Exception:
        return "unknown"


def _text(value: Any) -> Optional[str]:
    """str as given, or bytes strictly decoded as UTF-8; anything else (or over-long) is ignored."""
    if isinstance(value, str):
        text = value
    elif isinstance(value, (bytes, bytearray)):
        if len(value) > MAX_HEADER_LEN * 4:
            return None
        try:
            text = bytes(value).decode("utf-8")
        except UnicodeDecodeError:
            return None
    else:
        return None
    if len(text) > MAX_HEADER_LEN:
        return None
    return text


def _carrier(items: Iterable[Tuple[Any, Any]]) -> Optional[Dict[str, str]]:
    found: Dict[str, str] = {}
    for key, value in items:
        name = _text(key)
        if name is None:
            continue
        name = name.lower()
        if name not in ("traceparent", "tracestate") or name in found:
            continue
        text = _text(value)
        if text is not None:
            found[name] = text
    traceparent = found.get("traceparent")
    if traceparent is None or parse_traceparent(traceparent) is None:
        return None
    carrier = {"traceparent": traceparent}
    if "tracestate" in found:
        carrier["tracestate"] = found["tracestate"]
    return carrier


def carrier_from_pairs(pairs: Any) -> Optional[Dict[str, str]]:
    """Extracts a carrier from ``[(key, value), ...]`` (e.g. Kafka headers); ``None`` without a usable traceparent."""
    try:
        if pairs is None or isinstance(pairs, (str, bytes, bytearray)):
            return None
        items: List[Tuple[Any, Any]] = []
        for pair in pairs:
            if isinstance(pair, (tuple, list)) and len(pair) == 2:
                items.append((pair[0], pair[1]))
        return _carrier(items)
    except Exception:
        return None


def carrier_from_mapping(mapping: Any) -> Optional[Dict[str, str]]:
    """Extracts a carrier from a header mapping (AMQP, HTTP, MQTT user properties); ``None`` when unusable.

    Accepts a ``Mapping`` or any object exposing ``get`` (and optionally ``items``), such as
    ``http.client.HTTPMessage``.
    """
    try:
        if mapping is None or isinstance(mapping, (str, bytes, bytearray)):
            return None
        if isinstance(mapping, Mapping):
            return _carrier(list(mapping.items()))
        getter = getattr(mapping, "get", None)
        if not callable(getter):
            return None
        lister = getattr(mapping, "items", None)
        if callable(lister):
            return _carrier(list(lister()))
        return _carrier([(key, getter(key)) for key in ("traceparent", "tracestate")])
    except Exception:
        return None


def active_tracer(router: Any) -> Optional["Tracer"]:
    """The router's tracer when it really is a ``Tracer`` (a ``MagicMock`` router yields ``None``)."""
    try:
        tracer = getattr(router, "tracer", None)
        return tracer if isinstance(tracer, Tracer) else None
    except Exception:
        return None


# ---------------------------------------------------------------------------
# IDs and sampling
# ---------------------------------------------------------------------------

def _new_id(bits: int) -> str:
    value = 0
    while value == 0:
        value = random.getrandbits(bits)
    return f"{value:0{bits // 4}x}"


def _threshold(ratio: float) -> int:
    try:
        if ratio >= 1.0:
            return int(_SAMPLER_SPACE)
        if ratio <= 0.0 or ratio != ratio:
            return 0
        return int(ratio * _SAMPLER_SPACE)
    except Exception:
        return int(_SAMPLER_SPACE)


def sampled_by_ratio(trace_id: Any, ratio: Any) -> bool:
    """Ratio sampler decision for a trace-id (C4): ``low56(trace_id) < floor(ratio * 2**56)`` (never raises)."""
    try:
        return int(trace_id[-14:], 16) < _threshold(ratio)
    except Exception:
        return False


def _truncate(text: str) -> str:
    return text if len(text) <= MAX_ATTR_STRING_LEN else text[:MAX_ATTR_STRING_LEN]


# ---------------------------------------------------------------------------
# Span
# ---------------------------------------------------------------------------

class Span:
    __slots__ = (
        "name", "kind", "trace_id", "span_id", "parent_span_id", "trace_state",
        "start_ns", "end_ns", "status", "attributes",
    )

    def __init__(
        self,
        name: str,
        kind: int,
        trace_id: str,
        span_id: str,
        parent_span_id: Optional[str] = None,
        trace_state: Optional[str] = None,
        start_ns: Optional[int] = None,
    ) -> None:
        self.name = name
        self.kind = kind
        self.trace_id = trace_id
        self.span_id = span_id
        self.parent_span_id = parent_span_id
        self.trace_state = trace_state
        self.start_ns = time.time_ns() if start_ns is None else start_ns
        self.end_ns: Optional[int] = None
        self.status = STATUS_UNSET
        self.attributes: Dict[str, Any] = {}

    def set_attribute(self, key: Any, value: Any) -> None:
        """Sets a whitelisted attribute; unknown keys and unsupported value types are dropped silently."""
        try:
            allowed = _ATTR_WHITELIST.get(self.name)
            if allowed is None or not isinstance(key, str) or key not in allowed:
                return
            if key == _BODY_SIZE:
                if isinstance(value, int) and not isinstance(value, bool):
                    self.attributes[key] = value
                return
            if isinstance(value, str):
                self.attributes[key] = _truncate(value)
        except Exception:
            logger.debug("Trace attribute rejected", exc_info=True)

    def end(self, status: int) -> None:
        self.end_ns = time.time_ns()
        self.status = status


# ---------------------------------------------------------------------------
# Tracer, ingress scope, egress span
# ---------------------------------------------------------------------------

class EgressSpan:
    """One outgoing publish. ``headers`` is the carrier for ``publish_kwargs['trace_headers']``."""

    def __init__(
        self,
        sink: Optional[Callable[[Span], None]],
        span: Optional[Span],
        headers: Optional[Dict[str, str]],
    ) -> None:
        self._sink = sink
        self._span = span
        self.headers: Dict[str, str] = headers if headers is not None else {}
        self._done = span is None
        self._lock = threading.Lock()

    def _end(self, status: int, reason: Optional[str]) -> None:
        try:
            with self._lock:
                if self._done:
                    return
                self._done = True
            span = self._span
            if span is None:
                return
            if reason:
                span.set_attribute("postoffice.reason", reason)
            span.end(status)
            if self._sink is not None:
                self._sink(span)
        except Exception:
            logger.debug("Trace egress end failed", exc_info=True)

    def end_ok(self) -> None:
        self._end(STATUS_OK, None)

    def fail(self, reason: str) -> None:
        self._end(STATUS_ERROR, reason)

    def wrap_confirm(self, original: Optional[Callable[..., Any]]) -> Callable[..., Any]:
        def _confirm(*args, **kwargs):
            self.end_ok()
            if original is not None:
                return original(*args, **kwargs)
            return None

        return _confirm

    def wrap_error(self, original: Optional[Callable[..., Any]]) -> Callable[..., Any]:
        def _error(*args, **kwargs):
            self.fail("publish_failure")
            if original is not None:
                return original(*args, **kwargs)
            return None

        return _error


class IngressScope:
    """Per-message trace state owned by one ``Router._route`` call."""

    def __init__(
        self,
        sink: Optional[Callable[[Span], None]] = None,
        trace_id: str = "",
        sampled: bool = False,
        trace_state: Optional[str] = None,
        ingress: Optional[Span] = None,
        source_broker: str = "",
        source_topic: str = "",
        payload_size: int = 0,
        enabled: bool = False,
    ) -> None:
        self._sink = sink
        self._trace_id = trace_id
        self._sampled = sampled
        self._trace_state = trace_state
        self._ingress = ingress
        self._route: Optional[Span] = None
        self._source_broker = source_broker
        self._source_topic = source_topic
        self._payload_size = payload_size
        self._enabled = enabled
        self._ingress_done = False
        self._route_done = False

    @classmethod
    def noop(cls) -> "IngressScope":
        return cls()

    def _emit(self, span: Span, status: int) -> None:
        if span.status == STATUS_UNSET:
            span.end(status)
        else:
            span.end(span.status)
        if self._sink is not None:
            self._sink(span)

    def begin_route(self) -> None:
        try:
            if not self._enabled or self._route is not None or self._ingress is None:
                return
            route = Span(
                "route", SPAN_KIND_INTERNAL, self._trace_id, _new_id(64),
                parent_span_id=self._ingress.span_id, trace_state=self._trace_state,
            )
            route.set_attribute("postoffice.source_broker", self._source_broker)
            route.set_attribute("messaging.destination.name", self._source_topic)
            route.set_attribute(_BODY_SIZE, self._payload_size)
            self._route = route
        except Exception:
            logger.debug("Trace begin_route failed", exc_info=True)

    def mark(self, reason: str, error: bool = False) -> None:
        """Records the route outcome on the route span (``postoffice.reason`` and status)."""
        try:
            span = self._route
            if span is None or self._route_done:
                return
            span.set_attribute("postoffice.reason", reason)
            span.status = STATUS_ERROR if error else STATUS_OK
        except Exception:
            logger.debug("Trace mark failed", exc_info=True)

    def block(self, action: str) -> None:
        """Firewall verdict other than allow: ends ingress with ERROR; there is no route or egress."""
        try:
            span = self._ingress
            if span is None or self._ingress_done:
                return
            span.set_attribute("postoffice.reason", str(getattr(action, "value", action)))
            span.status = STATUS_ERROR
            self._ingress_done = True
            self._emit(span, STATUS_ERROR)
        except Exception:
            logger.debug("Trace block failed", exc_info=True)

    def finish(self) -> None:
        """Ends route then ingress (idempotent). Egress spans end independently."""
        route = self._route
        if route is not None and not self._route_done:
            self._route_done = True
            try:
                self._emit(route, STATUS_OK)
            except Exception:
                logger.debug("Trace route end failed", exc_info=True)
        ingress = self._ingress
        if ingress is not None and not self._ingress_done:
            self._ingress_done = True
            try:
                self._emit(ingress, STATUS_OK)
            except Exception:
                logger.debug("Trace ingress end failed", exc_info=True)

    def start_egress(
        self,
        route_id: str,
        target_broker: str,
        target_protocol: str,
        target_topic: str,
        size: int,
    ) -> EgressSpan:
        try:
            if not self._enabled:
                return EgressSpan(None, None, {})
            span_id = _new_id(64)
            span: Optional[Span] = None
            if self._sampled:
                parent = self._route if self._route is not None else self._ingress
                span = Span(
                    "egress", SPAN_KIND_PRODUCER, self._trace_id, span_id,
                    parent_span_id=parent.span_id if parent is not None else None,
                    trace_state=self._trace_state,
                )
                span.set_attribute("postoffice.route_id", route_id)
                span.set_attribute("postoffice.source_broker", self._source_broker)
                span.set_attribute("postoffice.target_broker", target_broker)
                span.set_attribute("messaging.system", target_protocol)
                span.set_attribute("messaging.destination.name", target_topic)
                span.set_attribute(_BODY_SIZE, size)
            headers = {"traceparent": format_traceparent(self._trace_id, span_id, self._sampled)}
            if self._trace_state is not None:
                headers["tracestate"] = self._trace_state
            return EgressSpan(self._sink, span, headers)
        except Exception:
            logger.debug("Trace start_egress failed", exc_info=True)
            return EgressSpan(None, None, {})


class Tracer:
    """Creates per-message trace scopes and hands finished spans to ``sink`` (never raises)."""

    def __init__(self, sink: Callable[[Span], None], sampler_ratio: float = 1.0) -> None:
        self._raw_sink = sink
        self.sampler_ratio = sampler_ratio
        self._threshold = _threshold(sampler_ratio)

    def _sink(self, span: Span) -> None:
        try:
            self._raw_sink(span)
        except Exception:
            logger.debug("Trace sink failed", exc_info=True)

    def start_ingress(
        self,
        source_broker: str,
        source_protocol: str,
        source_topic: str,
        payload_size: int,
        carrier: Optional[Mapping[str, Any]] = None,
    ) -> IngressScope:
        try:
            parsed = None
            trace_state = None
            try:
                if carrier:
                    parsed = parse_traceparent(carrier.get("traceparent"))
                    if parsed is not None:
                        trace_state = valid_tracestate(carrier.get("tracestate"))
            except Exception:
                # A hostile carrier object is treated as absent: a new root trace, still routed.
                parsed = None
                trace_state = None
            if parsed is not None:
                trace_id, parent_id, sampled = parsed
            else:
                trace_id, parent_id = _new_id(128), None
                sampled = int(trace_id[-14:], 16) < self._threshold
            ingress: Optional[Span] = None
            if sampled:
                ingress = Span(
                    "ingress", SPAN_KIND_CONSUMER, trace_id, _new_id(64),
                    parent_span_id=parent_id, trace_state=trace_state,
                )
                ingress.set_attribute("postoffice.source_broker", source_broker)
                ingress.set_attribute("messaging.system", source_protocol)
                ingress.set_attribute("messaging.destination.name", source_topic)
                ingress.set_attribute(_BODY_SIZE, payload_size)
            return IngressScope(
                sink=self._sink,
                trace_id=trace_id,
                sampled=sampled,
                trace_state=trace_state,
                ingress=ingress,
                source_broker=source_broker,
                source_topic=source_topic,
                payload_size=payload_size,
                enabled=True,
            )
        except Exception:
            logger.debug("Trace start_ingress failed", exc_info=True)
            return IngressScope.noop()
