"""OTLP/HTTP JSON trace export on the shared Phase 10 pipeline (Phase 12, OTEL-03 / OTEL-06).

Finished spans go into a bounded drop-oldest ring (O(1), never blocks routing); the export worker
thread drains the ring, encodes at most 512 spans per payload and posts through the unchanged
``BoundedExportQueue`` / ``OtlpHttpSender`` / ``ExportWorker``.
"""

import collections
import json
import logging
import threading
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence

from postoffice.otel import pipeline
from postoffice.otel.config import OtelConfig, redact_endpoint
from postoffice.otel.tracing import Span, Tracer

logger = logging.getLogger(__name__)

__all__ = ["SpanRing", "TraceExporter", "encode_trace_batch"]

DEFAULT_RING_CAP = 2048
MAX_SPANS_PER_PAYLOAD = 512
SCOPE_NAME = "postoffice"


class SpanRing:
    """Lock-protected bounded FIFO of finished spans; ``put`` evicts the oldest and counts the drop."""

    def __init__(self, cap: int = DEFAULT_RING_CAP, on_drop: Optional[Callable[[str, int], None]] = None) -> None:
        if cap <= 0:
            raise ValueError("cap must be > 0")
        self.cap = cap
        self._on_drop = on_drop
        self._dq: "collections.deque[Span]" = collections.deque()
        self._lock = threading.Lock()

    def put(self, span: Span) -> None:
        dropped = 0
        with self._lock:
            if len(self._dq) >= self.cap:
                self._dq.popleft()
                dropped = 1
            self._dq.append(span)
        if dropped and self._on_drop is not None:
            try:
                self._on_drop("traces", dropped)
            except Exception:
                logger.debug("Trace ring on_drop callback failed", exc_info=True)

    def drain(self, max_n: int) -> List[Span]:
        with self._lock:
            n = min(max_n, len(self._dq))
            return [self._dq.popleft() for _ in range(n)]

    def __len__(self) -> int:
        with self._lock:
            return len(self._dq)


def _kv_list(attrs: Mapping[str, Any]) -> List[Dict[str, Any]]:
    return [{"key": str(k), "value": {"stringValue": str(v)}} for k, v in attrs.items()]


def _span_json(span: Span) -> Dict[str, Any]:
    attributes: List[Dict[str, Any]] = []
    for key, value in span.attributes.items():
        if isinstance(value, int) and not isinstance(value, bool):
            attributes.append({"key": key, "value": {"intValue": str(value)}})
        else:
            attributes.append({"key": key, "value": {"stringValue": str(value)}})
    out: Dict[str, Any] = {"traceId": span.trace_id, "spanId": span.span_id}
    if span.parent_span_id:
        out["parentSpanId"] = span.parent_span_id
    if span.trace_state:
        out["traceState"] = span.trace_state
    out["name"] = span.name
    out["kind"] = span.kind
    out["startTimeUnixNano"] = str(span.start_ns)
    out["endTimeUnixNano"] = str(span.end_ns if span.end_ns is not None else span.start_ns)
    out["attributes"] = attributes
    out["status"] = {"code": span.status}
    return out


def encode_trace_batch(spans: Sequence[Span], resource_attributes: Mapping[str, str]) -> Optional[bytes]:
    """Compact OTLP/HTTP JSON for at most 512 spans (C8); ``None`` for an empty batch."""
    if not spans:
        return None
    payload = {
        "resourceSpans": [{
            "resource": {"attributes": _kv_list(resource_attributes)},
            "scopeSpans": [{
                "scope": {"name": SCOPE_NAME},
                "spans": [_span_json(s) for s in spans[:MAX_SPANS_PER_PAYLOAD]],
            }],
        }]
    }
    return json.dumps(payload, separators=(",", ":")).encode("utf-8")


class TraceExporter:
    """Wires an OtelConfig, the span ring and the export pipeline into one start/stop unit."""

    def __init__(
        self,
        config: OtelConfig,
        metrics_manager: Any,
        *,
        flush_interval_s: Optional[float] = None,
        ring_cap: int = DEFAULT_RING_CAP,
        backoff_initial: Optional[float] = None,
        backoff_max: Optional[float] = None,
        queue_maxlen: Optional[int] = None,
        queue_max_bytes: Optional[int] = None,
    ) -> None:
        self.config = config
        self._metrics_manager = metrics_manager
        if flush_interval_s is None:
            flush_interval_s = getattr(config, "flush_interval_ms", 5000) / 1000.0
        self._flush_interval_s = flush_interval_s
        self._backoff_initial = pipeline.DEFAULT_BACKOFF_INITIAL if backoff_initial is None else backoff_initial
        self._backoff_max = pipeline.DEFAULT_BACKOFF_MAX if backoff_max is None else backoff_max
        self._queue_maxlen = pipeline.DEFAULT_QUEUE_MAXLEN if queue_maxlen is None else queue_maxlen
        self._queue_max_bytes = pipeline.DEFAULT_QUEUE_MAX_BYTES if queue_max_bytes is None else queue_max_bytes
        self._ring = SpanRing(ring_cap, on_drop=self._on_drop)
        self._worker: Optional[pipeline.ExportWorker] = None
        self._queue: Optional[pipeline.BoundedExportQueue] = None
        self._tracer = Tracer(self.submit, float(getattr(config, "sampler_ratio", 1.0)))

    @classmethod
    def from_env(cls, metrics_manager: Any, environ=None, **overrides) -> Optional["TraceExporter"]:
        """``None`` unless ``OTEL_*`` enables traces (see ``OtelConfig.from_env(signal="traces")``)."""
        config = OtelConfig.from_env(environ, signal="traces")
        if config is None:
            return None
        return cls(config, metrics_manager, **overrides)

    @property
    def tracer(self) -> Tracer:
        return self._tracer

    @property
    def is_running(self) -> bool:
        return self._worker is not None and self._worker.is_alive

    @property
    def consecutive_failures(self) -> int:
        return self._worker.consecutive_failures if self._worker is not None else 0

    @property
    def queue_depth(self) -> int:
        queue = self._queue
        return len(queue) if queue is not None else 0

    def _on_drop(self, signal: str, n: int) -> None:
        logger.debug("OTLP %s items dropped: %d", signal, n)
        try:
            self._metrics_manager.otel_dropped_counter().labels(signal=signal).inc(n)
        except Exception:
            logger.debug("OTLP dropped counter update failed", exc_info=True)

    def submit(self, span: Span) -> None:
        """Hands a finished span to the ring; never blocks or raises."""
        try:
            self._ring.put(span)
        except Exception:
            logger.debug("Trace span submit failed", exc_info=True)

    def start(self) -> None:
        if self.is_running:
            return
        cfg = self.config
        self._queue = queue = pipeline.BoundedExportQueue(
            "traces",
            maxlen=self._queue_maxlen,
            max_bytes=self._queue_max_bytes,
            on_drop=self._on_drop,
        )
        try:
            self._metrics_manager.otel_dropped_counter().labels(signal="traces")
        except Exception:
            logger.debug("OTLP dropped counter unavailable", exc_info=True)
        ring = self._ring

        def produce() -> Optional[bytes]:
            # One payload per call is returned to the worker; earlier chunks of a larger backlog are
            # queued directly so a busy ring is not throttled to 512 spans per flush interval.
            pending: Optional[bytes] = None
            while True:
                spans = ring.drain(MAX_SPANS_PER_PAYLOAD)
                if not spans:
                    return pending
                payload = encode_trace_batch(spans, cfg.resource_attributes)
                if payload is None:
                    continue
                if pending is not None:
                    queue.offer(pending)
                pending = payload
                if len(spans) < MAX_SPANS_PER_PAYLOAD:
                    return pending

        sender = pipeline.OtlpHttpSender(cfg.endpoint, cfg.headers, cfg.timeout_s)
        self._worker = pipeline.ExportWorker(
            "traces",
            queue,
            sender,
            produce=produce,
            interval_s=self._flush_interval_s,
            backoff_initial=self._backoff_initial,
            backoff_max=self._backoff_max,
        )
        self._worker.start()
        logger.info("OTLP trace export started: %s", redact_endpoint(cfg.endpoint))

    def stop(self) -> None:
        worker = self._worker
        if worker is None:
            return
        worker.stop()
        self._worker = None
        self._queue = None
