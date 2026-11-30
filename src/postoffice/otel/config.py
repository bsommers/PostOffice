"""OTLP export configuration read from standard ``OTEL_*`` environment variables.

Export is opt-in: ``OtelConfig.from_env`` returns ``None`` (never raises) unless an
OTLP endpoint is configured and the SDK is not disabled. Invalid input warns once and
disables export. No log record ever carries a header value, a resource attribute value
or URL userinfo.
"""

import logging
import math
import os
import re
import urllib.parse
from dataclasses import dataclass, field
from typing import Dict, Mapping, Optional

logger = logging.getLogger(__name__)

DEFAULT_INTERVAL_MS = 60000
DEFAULT_TIMEOUT_S = 5.0
DEFAULT_SERVICE_NAME = "postoffice"
DEFAULT_FLUSH_INTERVAL_MS = 5000
SAMPLER_RATIO_NAMES = frozenset({"", "traceidratio", "parentbased_traceidratio"})
SAMPLER_ALWAYS_ON = frozenset({"always_on", "parentbased_always_on"})
SAMPLER_ALWAYS_OFF = frozenset({"always_off", "parentbased_always_off"})
MAX_KV_ENTRIES = 64
MAX_KV_LEN = 4096
RESERVED_HEADERS = frozenset({"content-type", "content-length", "host", "connection", "transfer-encoding"})

# RFC 7230 token
_TOKEN_RE = re.compile(r"^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$")
_CONTROL_RE = re.compile(r"[\x00-\x1f\x7f]")
_POSITIVE_INT_RE = re.compile(r"^[0-9]+$")


def redact_endpoint(url: str) -> str:
    """Returns only ``scheme://host[:port]`` so userinfo, path and query never reach a log."""
    try:
        parts = urllib.parse.urlsplit(url)
        host = parts.hostname
        if not parts.scheme or not host:
            return "<invalid-endpoint>"
        if ":" in host:
            host = f"[{host}]"
        try:
            port = parts.port
        except ValueError:
            port = None
        netloc = f"{host}:{port}" if port is not None else host
        return f"{parts.scheme}://{netloc}"
    except Exception:
        return "<invalid-endpoint>"


def _first_nonempty(environ: Mapping[str, str], *names: str) -> str:
    """First variable with a non-blank value (stripped); an empty value counts as unset."""
    for name in names:
        value = (environ.get(name) or "").strip()
        if value:
            return value
    return ""


def _parse_positive_int(raw: str) -> Optional[int]:
    """Accepts only a stripped string of ASCII digits with a value above zero."""
    raw = raw.strip()
    if not _POSITIVE_INT_RE.match(raw):
        return None
    value = int(raw)
    return value if value > 0 else None


def _parse_kv_list(raw: str, kind: str) -> Dict[str, str]:
    """Parses ``k=v,k2=v2`` (W3C baggage-style) into an ordered dict.

    ``kind`` is ``"header"`` or ``"resource attribute"``. Unsafe or malformed entries are skipped
    with one warning that names only the kind and entry position, never a value.
    """
    result: Dict[str, str] = {}
    lowered: Dict[str, str] = {}
    is_header = kind == "header"
    for position, entry in enumerate(raw.split(","), start=1):
        if not entry.strip():
            continue
        if position > MAX_KV_ENTRIES:
            logger.warning("OTLP %s entries beyond the first %d are ignored", kind, MAX_KV_ENTRIES)
            break
        reason = None
        key = value = ""
        if len(entry) > MAX_KV_LEN:
            reason = "too long"
        elif "=" not in entry:
            reason = "missing '='"
        else:
            raw_key, raw_value = entry.split("=", 1)
            key = raw_key.strip()
            value = urllib.parse.unquote(raw_value.strip())
            if not key or not _TOKEN_RE.match(key):
                reason = "invalid name"
            elif _CONTROL_RE.search(value):
                reason = "control characters in value"
            elif is_header and key.lower() in RESERVED_HEADERS:
                reason = "reserved name"
            elif is_header and not _latin1(value):
                reason = "unencodable value"
        if reason is not None:
            logger.warning("OTLP %s entry %d skipped (%s)", kind, position, reason)
            continue
        if is_header:
            previous = lowered.pop(key.lower(), None)
            if previous is not None:
                result.pop(previous, None)
            lowered[key.lower()] = key
        result[key] = value
    return result


def _latin1(value: str) -> bool:
    try:
        value.encode("latin-1")
        return True
    except UnicodeEncodeError:
        return False


def _resolve_endpoint(environ: Mapping[str, str], signal: str = "metrics") -> str:
    specific = _first_nonempty(environ, f"OTEL_EXPORTER_OTLP_{signal.upper()}_ENDPOINT")
    if specific:
        return specific
    base = _first_nonempty(environ, "OTEL_EXPORTER_OTLP_ENDPOINT")
    if base:
        return base.rstrip("/") + f"/v1/{signal}"
    return ""


def _resolve_sampler_ratio(env: Mapping[str, str]) -> Optional[float]:
    """Sampling ratio from ``OTEL_TRACES_SAMPLER[_ARG]``; ``None`` (fail closed) for an unknown sampler name.

    Every supported sampler stays parent-based (the incoming traceparent decides first). An invalid
    argument warns once and falls back to 1.0. Warnings never contain the offending value.
    """
    name = _first_nonempty(env, "OTEL_TRACES_SAMPLER").lower()
    if name in SAMPLER_ALWAYS_ON:
        return 1.0
    if name in SAMPLER_ALWAYS_OFF:
        return 0.0
    if name not in SAMPLER_RATIO_NAMES:
        logger.warning("OTLP trace export disabled: OTEL_TRACES_SAMPLER is not a supported sampler")
        return None
    raw = _first_nonempty(env, "OTEL_TRACES_SAMPLER_ARG")
    if not raw:
        return 1.0
    try:
        ratio = float(raw)
    except ValueError:
        ratio = math.nan
    if not math.isfinite(ratio) or ratio < 0.0 or ratio > 1.0:
        logger.warning("OTEL_TRACES_SAMPLER_ARG must be a number in [0, 1]; using 1.0")
        return 1.0
    return ratio


def _merge_headers(generic: Dict[str, str], specific: Dict[str, str]) -> Dict[str, str]:
    overridden = {k.lower() for k in specific}
    merged = {k: v for k, v in generic.items() if k.lower() not in overridden}
    merged.update(specific)
    return merged


@dataclass(frozen=True)
class OtelConfig:
    endpoint: str
    headers: Dict[str, str] = field(default_factory=dict)
    resource_attributes: Dict[str, str] = field(default_factory=dict)
    interval_ms: int = DEFAULT_INTERVAL_MS
    timeout_s: float = DEFAULT_TIMEOUT_S
    sampler_ratio: float = 1.0
    flush_interval_ms: int = DEFAULT_FLUSH_INTERVAL_MS

    @classmethod
    def from_env(
        cls, environ: Optional[Mapping[str, str]] = None, signal: str = "metrics"
    ) -> Optional["OtelConfig"]:
        """Builds a config from ``environ`` (default ``os.environ``); ``None`` means export is off.

        ``signal`` is ``"metrics"`` (default, Phase 10) or ``"traces"`` (Phase 12, 12-CONTRACT.md C5).
        """
        try:
            env = os.environ if environ is None else environ
            is_traces = signal == "traces"

            if _first_nonempty(env, "OTEL_SDK_DISABLED").lower() == "true":
                logger.debug("OTLP export disabled by OTEL_SDK_DISABLED")
                return None
            if is_traces and _first_nonempty(env, "OTEL_TRACES_EXPORTER").lower() == "none":
                logger.debug("OTLP trace export disabled by OTEL_TRACES_EXPORTER")
                return None

            endpoint = _resolve_endpoint(env, "traces" if is_traces else "metrics")
            if not endpoint:
                logger.debug("OTLP export not configured")
                return None

            parts = urllib.parse.urlsplit(endpoint)
            if parts.scheme not in ("http", "https") or not parts.hostname:
                logger.warning(
                    "OTLP export disabled: invalid endpoint %s (need http(s)://host[:port])",
                    redact_endpoint(endpoint),
                )
                return None
            try:
                parts.port
            except ValueError:
                logger.warning("OTLP export disabled: invalid port in endpoint %s", redact_endpoint(endpoint))
                return None
            if "@" in parts.netloc:
                logger.warning(
                    "OTLP export disabled: credentials in the endpoint URL are not allowed for %s; "
                    "supply them through OTEL_EXPORTER_OTLP_HEADERS",
                    redact_endpoint(endpoint),
                )
                return None

            interval_ms = DEFAULT_INTERVAL_MS
            raw_interval = "" if is_traces else _first_nonempty(env, "OTEL_METRIC_EXPORT_INTERVAL")
            if raw_interval:
                parsed_interval = _parse_positive_int(raw_interval)
                if parsed_interval is None:
                    logger.warning(
                        "OTLP export disabled: OTEL_METRIC_EXPORT_INTERVAL must be a positive integer (ms)"
                    )
                    return None
                interval_ms = parsed_interval

            prefix = "OTEL_EXPORTER_OTLP_TRACES_" if is_traces else "OTEL_EXPORTER_OTLP_METRICS_"
            protocol = _first_nonempty(env, prefix + "PROTOCOL", "OTEL_EXPORTER_OTLP_PROTOCOL").lower()
            if protocol == "grpc":
                logger.warning("OTLP export disabled: grpc protocol is not supported (use http/json)")
                return None
            if protocol and protocol not in ("http/protobuf", "http/json"):
                logger.warning("OTLP protocol is not recognized; sending OTLP/HTTP JSON")

            timeout_s = DEFAULT_TIMEOUT_S
            raw_timeout = _first_nonempty(env, prefix + "TIMEOUT", "OTEL_EXPORTER_OTLP_TIMEOUT")
            if raw_timeout:
                parsed_timeout = _parse_positive_int(raw_timeout)
                if parsed_timeout is None:
                    logger.warning(
                        "OTLP timeout must be a positive integer (ms); using default %d ms",
                        int(DEFAULT_TIMEOUT_S * 1000),
                    )
                else:
                    timeout_s = parsed_timeout / 1000.0

            generic_headers = _parse_kv_list(_first_nonempty(env, "OTEL_EXPORTER_OTLP_HEADERS"), "header")
            signal_headers = _parse_kv_list(_first_nonempty(env, prefix + "HEADERS"), "header")
            headers = _merge_headers(generic_headers, signal_headers)

            sampler_ratio = 1.0
            flush_interval_ms = DEFAULT_FLUSH_INTERVAL_MS
            if is_traces:
                resolved = _resolve_sampler_ratio(env)
                if resolved is None:
                    return None
                sampler_ratio = resolved
                raw_delay = _first_nonempty(env, "OTEL_BSP_SCHEDULE_DELAY")
                if raw_delay:
                    parsed_delay = _parse_positive_int(raw_delay)
                    if parsed_delay is None:
                        logger.warning(
                            "OTEL_BSP_SCHEDULE_DELAY must be a positive integer (ms); using default %d ms",
                            DEFAULT_FLUSH_INTERVAL_MS,
                        )
                    else:
                        flush_interval_ms = parsed_delay

            resource_attributes = _parse_kv_list(
                _first_nonempty(env, "OTEL_RESOURCE_ATTRIBUTES"), "resource attribute"
            )
            service_name = _first_nonempty(env, "OTEL_SERVICE_NAME")
            if service_name:
                resource_attributes["service.name"] = service_name
            resource_attributes.setdefault("service.name", DEFAULT_SERVICE_NAME)
            resource_attributes.setdefault("telemetry.sdk.language", "python")

            return cls(
                endpoint=endpoint,
                headers=headers,
                resource_attributes=resource_attributes,
                interval_ms=interval_ms,
                timeout_s=timeout_s,
                sampler_ratio=sampler_ratio,
                flush_interval_ms=flush_interval_ms,
            )
        except Exception as exc:
            logger.warning("OTLP export disabled: configuration error (%s)", type(exc).__name__)
            return None
