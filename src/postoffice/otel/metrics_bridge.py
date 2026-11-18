"""Converts a ``prometheus_client`` registry snapshot into an OTLP/HTTP JSON metrics request.

Counters become monotonic cumulative sums keeping their Prometheus names and label keys
(``*_created`` samples feed the start time). Gauges map to OTLP gauges and histograms to cumulative
histograms with per-bucket counts (``+Inf`` bucket dropped from ``explicitBounds``); every int64 is a
decimal string and non-finite points are skipped.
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


LabelKey = Tuple[Tuple[str, str], ...]


def _label_key(labels: Mapping[str, str], drop: Tuple[str, ...] = ()) -> LabelKey:
    return tuple(sorted((k, v) for k, v in labels.items() if k not in drop))


def _finite(value: Any) -> bool:
    return isinstance(value, (int, float)) and math.isfinite(value)


def _start_ns(created: Dict[LabelKey, float], key: LabelKey, now_ns: int, fallback_start_ns: int) -> int:
    """Start time from the ``_created`` sample, else the exporter start; never later than ``now_ns``."""
    start_ns = fallback_start_ns
    value = created.get(key)
    if value is not None and _finite(value):
        start_ns = _seconds_to_ns(value)
    return min(start_ns, now_ns)


def _created_by_labels(family) -> Dict[LabelKey, float]:
    return {
        _label_key(s.labels): s.value for s in family.samples if s.name.endswith("_created")
    }


def _counter_metrics(family, now_ns: int, fallback_start_ns: int) -> List[Dict[str, Any]]:
    created = _created_by_labels(family)
    by_name: Dict[str, Dict[LabelKey, float]] = {}
    for sample in family.samples:
        if sample.name.endswith("_created"):
            continue
        by_name.setdefault(sample.name, {})[_label_key(sample.labels)] = sample.value
    metrics = []
    for name, series in by_name.items():
        points = []
        for key in sorted(series):
            value = series[key]
            if not _finite(value):
                continue
            points.append({
                "attributes": _kv_list(dict(key)),
                "startTimeUnixNano": str(_start_ns(created, key, now_ns, fallback_start_ns)),
                "timeUnixNano": str(now_ns),
                "asDouble": float(value),
            })
        if points:
            metrics.append({
                "name": name,
                "sum": {
                    "aggregationTemporality": AGGREGATION_TEMPORALITY_CUMULATIVE,
                    "isMonotonic": True,
                    "dataPoints": points,
                },
            })
    return metrics


def _gauge_metrics(family, now_ns: int) -> List[Dict[str, Any]]:
    series: Dict[LabelKey, float] = {}
    for sample in family.samples:
        if sample.name == family.name:
            series[_label_key(sample.labels)] = sample.value
    points = [
        {
            "attributes": _kv_list(dict(key)),
            "timeUnixNano": str(now_ns),
            "asDouble": float(series[key]),
        }
        for key in sorted(series)
        if _finite(series[key])
    ]
    if not points:
        return []
    return [{"name": family.name, "gauge": {"dataPoints": points}}]


def _histogram_point(
    key: LabelKey,
    buckets: List[Tuple[float, float]],
    total: Optional[float],
    created: Dict[LabelKey, float],
    now_ns: int,
    fallback_start_ns: int,
) -> Optional[Dict[str, Any]]:
    """Builds one OTLP histogram data point; ``None`` when the series is unusable."""
    if not buckets or total is None or not _finite(total):
        return None
    buckets = sorted(buckets, key=lambda item: item[0])
    if buckets[-1][0] != math.inf or not all(_finite(c) for _, c in buckets):
        return None
    bounds = [bound for bound, _ in buckets[:-1]]
    counts: List[int] = []
    previous = 0
    for _, cumulative in buckets:
        cumulative = int(cumulative)
        counts.append(max(cumulative - previous, 0))
        previous = max(previous, cumulative)
    return {
        "attributes": _kv_list(dict(key)),
        "startTimeUnixNano": str(_start_ns(created, key, now_ns, fallback_start_ns)),
        "timeUnixNano": str(now_ns),
        "count": str(sum(counts)),
        "sum": float(total),
        "bucketCounts": [str(c) for c in counts],
        "explicitBounds": bounds,
    }


def _histogram_metrics(family, now_ns: int, fallback_start_ns: int) -> List[Dict[str, Any]]:
    created = _created_by_labels(family)
    buckets: Dict[LabelKey, List[Tuple[float, float]]] = {}
    sums: Dict[LabelKey, float] = {}
    for sample in family.samples:
        if sample.name.endswith("_bucket"):
            try:
                bound = float(sample.labels["le"])
            except (KeyError, ValueError):
                continue
            buckets.setdefault(_label_key(sample.labels, drop=("le",)), []).append((bound, sample.value))
        elif sample.name.endswith("_sum"):
            sums[_label_key(sample.labels)] = sample.value
    points = []
    for key in sorted(buckets):
        point = _histogram_point(key, buckets[key], sums.get(key), created, now_ns, fallback_start_ns)
        if point is not None:
            points.append(point)
    if not points:
        return []
    return [{
        "name": family.name,
        "histogram": {"aggregationTemporality": AGGREGATION_TEMPORALITY_CUMULATIVE, "dataPoints": points},
    }]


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
            if family.name.endswith("_created"):
                continue
            if family.type == "counter":
                metrics.extend(_counter_metrics(family, now_ns, fallback_start_ns))
            elif family.type == "gauge":
                metrics.extend(_gauge_metrics(family, now_ns))
            elif family.type == "histogram":
                metrics.extend(_histogram_metrics(family, now_ns, fallback_start_ns))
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
