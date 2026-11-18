"""Opt-in OTLP/HTTP JSON metrics export bridged from the Prometheus registry (Phase 10)."""

import logging
import time
from typing import Any, Optional

from postoffice.otel import pipeline
from postoffice.otel.config import OtelConfig, redact_endpoint
from postoffice.otel.metrics_bridge import registry_to_otlp_json

logger = logging.getLogger(__name__)

__all__ = ["MetricsExporter", "OtelConfig"]


class MetricsExporter:
    """Wires an OtelConfig, the registry bridge and the export pipeline into one start/stop unit."""

    def __init__(
        self,
        config: OtelConfig,
        metrics_manager: Any,
        *,
        backoff_initial: Optional[float] = None,
        backoff_max: Optional[float] = None,
        queue_maxlen: Optional[int] = None,
        queue_max_bytes: Optional[int] = None,
    ) -> None:
        self.config = config
        self._metrics_manager = metrics_manager
        self._backoff_initial = pipeline.DEFAULT_BACKOFF_INITIAL if backoff_initial is None else backoff_initial
        self._backoff_max = pipeline.DEFAULT_BACKOFF_MAX if backoff_max is None else backoff_max
        self._queue_maxlen = pipeline.DEFAULT_QUEUE_MAXLEN if queue_maxlen is None else queue_maxlen
        self._queue_max_bytes = pipeline.DEFAULT_QUEUE_MAX_BYTES if queue_max_bytes is None else queue_max_bytes
        self._worker: Optional[pipeline.ExportWorker] = None
        self._queue: Optional[pipeline.BoundedExportQueue] = None

    @classmethod
    def from_env(cls, metrics_manager: Any, environ=None, **overrides) -> Optional["MetricsExporter"]:
        config = OtelConfig.from_env(environ)
        if config is None:
            return None
        return cls(config, metrics_manager, **overrides)

    @property
    def is_running(self) -> bool:
        return self._worker is not None and self._worker.is_alive

    @property
    def consecutive_failures(self) -> int:
        return self._worker.consecutive_failures if self._worker is not None else 0

    @property
    def queue_depth(self) -> int:
        """Current number of batches waiting in the export queue (0 when not running)."""
        queue = self._queue
        return len(queue) if queue is not None else 0

    def _on_drop(self, signal: str, n: int) -> None:
        logger.debug("OTLP %s batches dropped: %d", signal, n)
        try:
            self._metrics_manager.otel_dropped_counter().labels(signal=signal).inc(n)
        except Exception:
            logger.debug("OTLP dropped counter update failed", exc_info=True)

    def start(self) -> None:
        if self.is_running:
            return
        cfg = self.config
        registry = self._metrics_manager.registry
        fallback_start_ns = time.time_ns()

        def produce() -> Optional[bytes]:
            return registry_to_otlp_json(
                registry, cfg.resource_attributes, time.time_ns(), fallback_start_ns
            )

        self._queue = pipeline.BoundedExportQueue(
            "metrics",
            maxlen=self._queue_maxlen,
            max_bytes=self._queue_max_bytes,
            on_drop=self._on_drop,
        )
        try:
            self._metrics_manager.otel_dropped_counter().labels(signal="metrics")
        except Exception:
            logger.debug("OTLP dropped counter unavailable", exc_info=True)
        sender = pipeline.OtlpHttpSender(cfg.endpoint, cfg.headers, cfg.timeout_s)
        self._worker = pipeline.ExportWorker(
            "metrics",
            self._queue,
            sender,
            produce=produce,
            interval_s=cfg.interval_ms / 1000.0,
            backoff_initial=self._backoff_initial,
            backoff_max=self._backoff_max,
        )
        self._worker.start()
        logger.info(
            "OTLP metrics export started: %s every %d ms", redact_endpoint(cfg.endpoint), cfg.interval_ms
        )

    def stop(self) -> None:
        worker = self._worker
        if worker is None:
            return
        worker.stop()
        self._worker = None
        self._queue = None
