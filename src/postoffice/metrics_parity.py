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
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, FrozenSet, Iterable, List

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
