"""OTLP export configuration read from standard ``OTEL_*`` environment variables.

Export is opt-in: ``OtelConfig.from_env`` returns ``None`` (never raises) unless an
OTLP endpoint is configured and the SDK is not disabled.
"""

import logging
import os
import urllib.parse
from dataclasses import dataclass, field
from typing import Dict, Mapping, Optional

logger = logging.getLogger(__name__)

DEFAULT_INTERVAL_MS = 60000
DEFAULT_TIMEOUT_S = 5.0
DEFAULT_SERVICE_NAME = "postoffice"


def redact_endpoint(url: str) -> str:
    """Returns only ``scheme://host[:port]`` so userinfo, path and query never reach a log."""
    try:
        parts = urllib.parse.urlsplit(url)
        host = parts.hostname or ""
        if ":" in host:
            host = f"[{host}]"
        port = parts.port
        netloc = f"{host}:{port}" if port is not None else host
        return f"{parts.scheme}://{netloc}"
    except Exception:
        return "<invalid endpoint>"


@dataclass(frozen=True)
class OtelConfig:
    endpoint: str
    headers: Dict[str, str] = field(default_factory=dict)
    resource_attributes: Dict[str, str] = field(default_factory=dict)
    interval_ms: int = DEFAULT_INTERVAL_MS
    timeout_s: float = DEFAULT_TIMEOUT_S

    @classmethod
    def from_env(cls, environ: Optional[Mapping[str, str]] = None) -> Optional["OtelConfig"]:
        """Builds a config from ``environ`` (default ``os.environ``); ``None`` means export is off."""
        try:
            env = os.environ if environ is None else environ

            def get(name: str) -> str:
                return (env.get(name) or "").strip()

            if get("OTEL_SDK_DISABLED").lower() == "true":
                logger.debug("OTLP export disabled by OTEL_SDK_DISABLED")
                return None

            metrics_endpoint = get("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT")
            base_endpoint = get("OTEL_EXPORTER_OTLP_ENDPOINT")
            if metrics_endpoint:
                endpoint = metrics_endpoint
            elif base_endpoint:
                endpoint = base_endpoint.rstrip("/") + "/v1/metrics"
            else:
                logger.debug("OTLP export not configured")
                return None

            parts = urllib.parse.urlsplit(endpoint)
            if parts.scheme not in ("http", "https") or not parts.hostname:
                logger.warning(
                    "OTLP export disabled: invalid endpoint %s (need http(s)://host[:port])",
                    redact_endpoint(endpoint),
                )
                return None
            parts.port  # raises ValueError on a bad port

            interval_ms = DEFAULT_INTERVAL_MS
            raw_interval = get("OTEL_METRIC_EXPORT_INTERVAL")
            if raw_interval:
                try:
                    interval_ms = int(raw_interval)
                except ValueError:
                    interval_ms = 0
                if interval_ms <= 0:
                    logger.warning(
                        "OTLP export disabled: OTEL_METRIC_EXPORT_INTERVAL must be a positive integer (ms)"
                    )
                    return None

            resource_attributes = {
                "service.name": get("OTEL_SERVICE_NAME") or DEFAULT_SERVICE_NAME,
                "telemetry.sdk.language": "python",
            }
            return cls(
                endpoint=endpoint,
                headers={},
                resource_attributes=resource_attributes,
                interval_ms=interval_ms,
                timeout_s=DEFAULT_TIMEOUT_S,
            )
        except Exception as exc:
            logger.warning("OTLP export disabled: configuration error (%s)", type(exc).__name__)
            return None
