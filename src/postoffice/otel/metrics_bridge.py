"""Converts a ``prometheus_client`` registry snapshot into an OTLP/HTTP JSON metrics request.

Counters become monotonic cumulative sums keeping their Prometheus names and label keys
(``*_created`` samples feed the start time). Gauges and histograms are added in plan 10-03.
"""

import json
import logging
import math
from typing import Any, Dict, List, Mapping, Optional, Tuple

logger = logging.getLogger(__name__)

AGGREGATION_TEMPORALITY_CUMULATIVE = 2


def _kv_list(mapping: Mapping[str, str]) -> List[Dict[str, Any]]:
    return [{"key": str(k), "value": {"stringValue": str(mapping[k])}} for k in sorted(mapping)]


def _seconds_to_ns(seconds: float) -> int:
    return int(seconds * 1e9)


def _counter_metrics(family, now_ns: int, fallback_start_ns: int) -> List[Dict[str, Any]]:
    created: Dict[Tuple[str, Tuple[Tuple[str, str], ...]], float] = {}
    values: Dict[Tuple[str, Tuple[Tuple[str, str], ...]], float] = {}
    order: List[Tuple[str, Tuple[Tuple[str, str], ...]]] = []
    for sample in family.samples:
        key = (sample.name, tuple(sorted(sample.labels.items())))
        if sample.name.endswith("_created"):
            created[(sample.name[: -len("_created")] + "_total", key[1])] = sample.value
            continue
        if key not in values:
            order.append(key)
        values[key] = sample.value
    by_name: Dict[str, List[Dict[str, Any]]] = {}
    for key in order:
        name, labels = key
        value = values[key]
        if not math.isfinite(value):
            continue
        start_ns = fallback_start_ns
        if key in created and math.isfinite(created[key]):
            start_ns = _seconds_to_ns(created[key])
        start_ns = min(start_ns, now_ns)
        by_name.setdefault(name, []).append({
            "attributes": _kv_list(dict(labels)),
            "startTimeUnixNano": str(start_ns),
            "timeUnixNano": str(now_ns),
            "asDouble": float(value),
        })
    return [
        {
            "name": name,
            "sum": {
                "aggregationTemporality": AGGREGATION_TEMPORALITY_CUMULATIVE,
                "isMonotonic": True,
                "dataPoints": points,
            },
        }
        for name, points in by_name.items()
        if points
    ]


def registry_to_otlp_json(
    registry,
    resource_attributes: Mapping[str, str],
    now_ns: int,
    fallback_start_ns: int,
    scope_name: str = "postoffice",
) -> Optional[bytes]:
    """Returns OTLP ExportMetricsServiceRequest JSON bytes, or ``None`` when nothing to send or on failure."""
    try:
        metrics: List[Dict[str, Any]] = []
        for family in registry.collect():
            if family.type == "counter":
                metrics.extend(_counter_metrics(family, now_ns, fallback_start_ns))
            else:
                logger.debug("OTLP bridge: skipping unsupported family type %s (%s)", family.type, family.name)
        if not metrics:
            return None
        request = {
            "resourceMetrics": [{
                "resource": {"attributes": _kv_list(resource_attributes)},
                "scopeMetrics": [{"scope": {"name": scope_name}, "metrics": metrics}],
            }]
        }
        return json.dumps(request, separators=(",", ":"), allow_nan=False).encode("utf-8")
    except Exception as exc:
        logger.warning("OTLP metrics snapshot failed (%s: %s)", type(exc).__name__, exc)
        return None
