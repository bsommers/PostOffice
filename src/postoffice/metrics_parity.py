"""Prometheus exposition shape comparison for Python vs native metrics (NMET-04).

`diff_metric_shapes` parses two exposition texts (the Python `MetricsManager`
and the native engine) and reports differences in metric family names, family
types, exposed sample names, and label-name sets. Values are never compared.

Family keys are the names `prometheus_client`'s text parser yields: counters
appear without the `_total` suffix and histograms under their base name. The
exposed sample names (for example `_total`, `_bucket`, `_count`, `_sum`) are
compared separately, so a dropped `_sum` is still caught.

Differences that exist by design and are therefore excluded:

* Python `prometheus_client` emits a separate `<name>_created` gauge family per
  counter/histogram; the native engine does not. Any family whose name ends in
  `_created` is skipped.
* The histogram `le` label is excluded from label-name sets (bucket bounds are
  values, not label names).
* Label sets and sample names are compared only for families populated on both
  sides. A family unpopulated on one side (for example Python only exposes the
  inflight series once a limit is configured) is reported only when the caller
  lists it in `require_populated`.

OTLP payload shapes (OTEL-02, D-06)
-----------------------------------

`diff_otlp_shapes` compares two OTLP/HTTP JSON metrics payloads (the Python
`MetricsExporter` against the native exporter). It compares, per metric name:
the kind (`sum`, `gauge` or `histogram`), `isMonotonic` and
`aggregationTemporality`, the set of data point attribute-key sets, and the
histogram `explicitBounds`. It ignores data point values and timestamps, scope
names and resource attributes (`telemetry.sdk.language` differs by design:
`python` versus `rust`). A metric with no data points is treated as absent
because both bridges omit empty metrics. Malformed payloads never raise out of
`diff_otlp_shapes`; they surface as an `unparseable` diff.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Dict, FrozenSet, Iterable, List, Optional, Tuple

from prometheus_client.parser import text_string_to_metric_families

_CREATED_SUFFIX = "_created"
_IGNORED_LABELS = frozenset({"le"})


@dataclass(frozen=True)
class FamilyShape:
    """Names, type, and label-name sets of one metric family."""

    type: str
    label_sets: FrozenSet[FrozenSet[str]]
    sample_names: FrozenSet[str]

    @property
    def populated(self) -> bool:
        return len(self.sample_names) > 0


@dataclass(frozen=True)
class ShapeDiff:
    """One divergence between the Python and native exposition shapes."""

    family: str
    kind: str
    python: object = None
    native: object = None

    def __str__(self) -> str:
        return (
            f"{self.family}: {self.kind} "
            f"(python={self.python!r}, native={self.native!r})"
        )


def metric_shape(text: str) -> Dict[str, FamilyShape]:
    """Parses exposition text into `{family name: FamilyShape}`.

    Raises ValueError when the text cannot be parsed.
    """
    shapes: Dict[str, FamilyShape] = {}
    try:
        families = list(text_string_to_metric_families(text))
    except ValueError:
        raise
    except Exception as exc:  # parser may raise other types on hostile text
        raise ValueError(f"unparseable exposition text: {exc}") from exc
    for family in families:
        if family.name.endswith(_CREATED_SUFFIX):
            continue
        label_sets = frozenset(
            frozenset(k for k in sample.labels if k not in _IGNORED_LABELS)
            for sample in family.samples
        )
        sample_names = frozenset(sample.name for sample in family.samples)
        shapes[family.name] = FamilyShape(
            type=family.type, label_sets=label_sets, sample_names=sample_names
        )
    return shapes


def diff_metric_shapes(
    python_text: str,
    native_text: str,
    require_populated: Iterable[str] = (),
) -> List[ShapeDiff]:
    """Returns the shape differences between Python and native exposition text.

    Always compares family names and types. Compares label-name sets and
    exposed sample names only for families populated on both sides. Families in
    `require_populated` that are unpopulated on either side yield `unobserved`.
    The result is sorted by family then kind.
    """
    diffs: List[ShapeDiff] = []
    py: Dict[str, FamilyShape] = {}
    nat: Dict[str, FamilyShape] = {}
    parsed_ok = True
    try:
        py = metric_shape(python_text)
    except ValueError as exc:
        diffs.append(ShapeDiff("<exposition>", "unparseable", str(exc), None))
        parsed_ok = False
    try:
        nat = metric_shape(native_text)
    except ValueError as exc:
        diffs.append(ShapeDiff("<exposition>", "unparseable", None, str(exc)))
        parsed_ok = False
    if not parsed_ok:
        return sorted(diffs, key=lambda d: (d.family, d.kind))

    for name in sorted(set(py) | set(nat)):
        p = py.get(name)
        n = nat.get(name)
        if n is None:
            diffs.append(ShapeDiff(name, "missing_in_native", p.type, None))
            continue
        if p is None:
            diffs.append(ShapeDiff(name, "missing_in_python", None, n.type))
            continue
        if p.type != n.type:
            diffs.append(ShapeDiff(name, "type_mismatch", p.type, n.type))
            continue
        if p.populated and n.populated:
            if p.sample_names != n.sample_names:
                diffs.append(
                    ShapeDiff(
                        name,
                        "sample_names_mismatch",
                        sorted(p.sample_names),
                        sorted(n.sample_names),
                    )
                )
            if p.label_sets != n.label_sets:
                diffs.append(
                    ShapeDiff(
                        name,
                        "label_names_mismatch",
                        sorted(sorted(s) for s in p.label_sets),
                        sorted(sorted(s) for s in n.label_sets),
                    )
                )

    for name in sorted(set(require_populated)):
        p = py.get(name)
        n = nat.get(name)
        if (p is None or not p.populated) or (n is None or not n.populated):
            diffs.append(
                ShapeDiff(
                    name,
                    "unobserved",
                    bool(p and p.populated),
                    bool(n and n.populated),
                )
            )

    return sorted(diffs, key=lambda d: (d.family, d.kind))


@dataclass(frozen=True)
class OtlpFamilyShape:
    """Kind, monotonicity, temporality, attribute-key sets and bounds of one OTLP metric."""

    kind: str
    is_monotonic: Optional[bool]
    temporality: Optional[int]
    attribute_sets: FrozenSet[FrozenSet[str]]
    bounds: Tuple[float, ...] = ()

    @property
    def populated(self) -> bool:
        return len(self.attribute_sets) > 0


_OTLP_KINDS = ("sum", "gauge", "histogram")


def _require_list(value: Any, what: str) -> List[Any]:
    if not isinstance(value, list):
        raise ValueError(f"{what} must be a list")
    return value


def _require_dict(value: Any, what: str) -> Dict[str, Any]:
    if not isinstance(value, dict):
        raise ValueError(f"{what} must be an object")
    return value


def _point_attribute_keys(point: Dict[str, Any]) -> FrozenSet[str]:
    attributes = _require_list(point.get("attributes", []), "attributes")
    keys = []
    for kv in attributes:
        kv = _require_dict(kv, "attribute")
        key = kv.get("key")
        if not isinstance(key, str):
            raise ValueError("attribute key must be a string")
        keys.append(key)
    return frozenset(keys)


def _metric_shape(metric: Any) -> Optional[Tuple[str, OtlpFamilyShape]]:
    metric = _require_dict(metric, "metric")
    name = metric.get("name")
    if not isinstance(name, str):
        raise ValueError("metric name must be a string")
    present = [k for k in _OTLP_KINDS if k in metric]
    if len(present) != 1:
        raise ValueError(
            f"metric {name!r} must have exactly one of sum/gauge/histogram"
        )
    kind = present[0]
    body = _require_dict(metric[kind], f"metric {name!r} {kind}")
    points = _require_list(body.get("dataPoints", []), "dataPoints")
    attribute_sets = set()
    bounds: Optional[Tuple[float, ...]] = None
    for point in points:
        point = _require_dict(point, "data point")
        attribute_sets.add(_point_attribute_keys(point))
        if kind == "histogram":
            raw = _require_list(point.get("explicitBounds", []), "explicitBounds")
            point_bounds = tuple(raw)
            if bounds is None:
                bounds = point_bounds
            elif bounds != point_bounds:
                raise ValueError(f"metric {name!r} has inconsistent explicitBounds")
    if not points:
        return None
    return name, OtlpFamilyShape(
        kind=kind,
        is_monotonic=bool(body.get("isMonotonic", False)) if kind == "sum" else None,
        temporality=(
            body.get("aggregationTemporality", 0) if kind != "gauge" else None
        ),
        attribute_sets=frozenset(attribute_sets),
        bounds=bounds or (),
    )


def otlp_metric_shape(payload: Any) -> Dict[str, OtlpFamilyShape]:
    """Parses an OTLP metrics payload into `{metric name: OtlpFamilyShape}`.

    Metrics without data points are treated as absent. Raises ValueError when
    the payload is malformed.
    """
    doc = _require_dict(payload, "payload")
    shapes: Dict[str, OtlpFamilyShape] = {}
    for resource in _require_list(doc.get("resourceMetrics"), "resourceMetrics"):
        resource = _require_dict(resource, "resourceMetrics entry")
        for scope in _require_list(resource.get("scopeMetrics", []), "scopeMetrics"):
            scope = _require_dict(scope, "scopeMetrics entry")
            for metric in _require_list(scope.get("metrics", []), "metrics"):
                parsed = _metric_shape(metric)
                if parsed is None:
                    continue
                name, shape = parsed
                prior = shapes.get(name)
                if prior is None:
                    shapes[name] = shape
                    continue
                if (prior.kind, prior.is_monotonic, prior.temporality, prior.bounds) != (
                    shape.kind,
                    shape.is_monotonic,
                    shape.temporality,
                    shape.bounds,
                ):
                    raise ValueError(f"metric {name!r} appears with conflicting shapes")
                shapes[name] = OtlpFamilyShape(
                    kind=prior.kind,
                    is_monotonic=prior.is_monotonic,
                    temporality=prior.temporality,
                    attribute_sets=prior.attribute_sets | shape.attribute_sets,
                    bounds=prior.bounds,
                )
    return shapes


def diff_otlp_shapes(
    python_payload: Any,
    native_payload: Any,
    require_populated: Iterable[str] = (),
) -> List[ShapeDiff]:
    """Returns the shape differences between a Python and a native OTLP payload.

    Compares metric names, kind (including monotonicity and temporality),
    attribute-key sets and histogram bounds; never values, timestamps or
    resource attributes. Names in `require_populated` that are absent on either
    side yield `unobserved`. The result is sorted by family then kind.
    """
    diffs: List[ShapeDiff] = []
    py: Dict[str, OtlpFamilyShape] = {}
    nat: Dict[str, OtlpFamilyShape] = {}
    parsed_ok = True
    try:
        py = otlp_metric_shape(python_payload)
    except ValueError as exc:
        diffs.append(ShapeDiff("<payload>", "unparseable", str(exc), None))
        parsed_ok = False
    try:
        nat = otlp_metric_shape(native_payload)
    except ValueError as exc:
        diffs.append(ShapeDiff("<payload>", "unparseable", None, str(exc)))
        parsed_ok = False
    if not parsed_ok:
        return sorted(diffs, key=lambda d: (d.family, d.kind))

    for name in sorted(set(py) | set(nat)):
        p = py.get(name)
        n = nat.get(name)
        if n is None:
            diffs.append(ShapeDiff(name, "missing_in_native", p.kind, None))
            continue
        if p is None:
            diffs.append(ShapeDiff(name, "missing_in_python", None, n.kind))
            continue
        p_kind = (p.kind, p.is_monotonic, p.temporality)
        n_kind = (n.kind, n.is_monotonic, n.temporality)
        if p_kind != n_kind:
            diffs.append(ShapeDiff(name, "kind_mismatch", p_kind, n_kind))
            continue
        if p.attribute_sets != n.attribute_sets:
            diffs.append(
                ShapeDiff(
                    name,
                    "label_names_mismatch",
                    sorted(sorted(s) for s in p.attribute_sets),
                    sorted(sorted(s) for s in n.attribute_sets),
                )
            )
        if p.bounds != n.bounds:
            diffs.append(ShapeDiff(name, "bounds_mismatch", p.bounds, n.bounds))

    for name in sorted(set(require_populated)):
        p = py.get(name)
        n = nat.get(name)
        if (p is None or not p.populated) or (n is None or not n.populated):
            diffs.append(
                ShapeDiff(
                    name,
                    "unobserved",
                    bool(p and p.populated),
                    bool(n and n.populated),
                )
            )

    return sorted(diffs, key=lambda d: (d.family, d.kind))
