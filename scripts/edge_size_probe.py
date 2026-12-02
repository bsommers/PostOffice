#!/usr/bin/env python3
"""Edge library size probe (plan 12-09).

Measures and attributes the stripped edge ``libpostoffice.so`` per rust
toolchain. It never gates and never edits limits, baselines or reports: the
stripped size and the delta over the recorded baseline use the definitions of
``scripts/verify_edge_profile.py`` (imported, not copied or modified).

Subcommands:

* ``measure``: build the edge profile with ``cargo +<toolchain>``, strip it,
  print one row per toolchain and optionally write a JSON result and a
  ``<label>-<toolchain>.tsv`` symbol dump (``size<TAB>name``).
* ``diff A.tsv B.tsv``: print the largest symbol size changes between dumps.

Only argument lists are executed (no shell). Toolchain names are validated as
digits and dots, target directories live under ``<root>/po12-09-<tag>-<toolchain>``
and ``/tmp`` is never used. The probe never falls back to a library it did not
build and never installs anything.
"""

from __future__ import annotations

import argparse
import json
import os
import pathlib
import re
import subprocess
import sys
from typing import Any, Dict, List, Optional, Sequence, Tuple

_SCRIPTS_DIR = str(pathlib.Path(__file__).resolve().parent)
if _SCRIPTS_DIR not in sys.path:
    sys.path.insert(0, _SCRIPTS_DIR)

from verify_edge_profile import (  # noqa: E402
    DEFAULT_SIZE_BASELINE_PATH,
    EDGE_SIZE_DELTA_LIMIT_BYTES,
    load_size_baseline,
    measure_file_sizes,
)

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
DEFAULT_MANIFEST_PATH = REPO_ROOT / "native" / "libpostoffice" / "Cargo.toml"

# Plan 12-02 rule: keep a reserve of 12,288 B under the 131,072 B script limit.
PLAN_RULE_BYTES = 118784

DEFAULT_TARGET_ROOT: Optional[pathlib.Path] = (
    pathlib.Path("/datanapps/cargo-target") if os.path.isdir("/datanapps/cargo-target") else None
)

_TOOLCHAIN_RE = re.compile(r"\A[0-9]+\.[0-9]+(\.[0-9]+)?\Z")
_WORD_RE = re.compile(r"\A[A-Za-z0-9][A-Za-z0-9_-]{0,31}\Z")
_HASH_SUFFIX_RE = re.compile(r"::h[0-9a-f]{16}\Z")
_NM_LINE_RE = re.compile(r"^\s*[0-9a-fA-F]+\s+(\d+)\s+\S\s+(.+?)\s*$")
_SIZE_LINE_RE = re.compile(r"^(\.\S+|\S+)\s+(\d+)\s+\d+\s*$")


def validate_toolchain(value: str) -> str:
    """Accept only ``N.N`` or ``N.N.N`` (digits and dots); anything else is an error."""
    if not isinstance(value, str) or not _TOOLCHAIN_RE.match(value):
        raise ValueError(f"toolchain must be digits and dots like 1.90.0, got {value!r}")
    return value


def _validate_word(value: str, what: str) -> str:
    if not isinstance(value, str) or not _WORD_RE.match(value):
        raise ValueError(f"{what} must be letters, digits, '_' or '-', got {value!r}")
    return value


def resolve_target_root(value: Optional[str]) -> pathlib.Path:
    """Return the cargo target root: the explicit value, else the default, never /tmp."""
    if value is None:
        if DEFAULT_TARGET_ROOT is None:
            raise ValueError("no target root: pass --target-root (the probe never uses /tmp)")
        root = pathlib.Path(DEFAULT_TARGET_ROOT)
    else:
        root = pathlib.Path(value)
    resolved = pathlib.Path(os.path.normpath(str(root)))
    if resolved == pathlib.Path("/tmp") or pathlib.Path("/tmp") in resolved.parents:
        raise ValueError("the probe never builds under /tmp; use a directory on /datanapps")
    return root


def parse_nm_sizes(text: str) -> Dict[str, int]:
    """Parse ``nm -S -C -t d`` output into demangled name -> summed size.

    A trailing ``::h<16 hex>`` hash is dropped so monomorphic duplicates sum.
    Lines without a decimal size (undefined or malformed) are ignored.
    """
    sizes: Dict[str, int] = {}
    for line in text.splitlines():
        match = _NM_LINE_RE.match(line)
        if not match:
            continue
        size = int(match.group(1))
        name = _HASH_SUFFIX_RE.sub("", match.group(2))
        sizes[name] = sizes.get(name, 0) + size
    return sizes


def diff_sizes(before: Dict[str, int], after: Dict[str, int]) -> List[Tuple[int, str]]:
    """Return ``(delta, name)`` for grown, new and removed symbols, largest growth first."""
    out: List[Tuple[int, str]] = []
    for name in set(before) | set(after):
        delta = after.get(name, 0) - before.get(name, 0)
        if delta != 0:
            out.append((delta, name))
    out.sort(key=lambda item: (-item[0], item[1]))
    return out


def parse_size_sections(text: str) -> Dict[str, int]:
    """Parse ``size -A -d`` output into section -> bytes (header and Total ignored)."""
    sections: Dict[str, int] = {}
    for line in text.splitlines():
        match = _SIZE_LINE_RE.match(line.strip())
        if not match:
            continue
        name = match.group(1)
        if name in ("section", "Total"):
            continue
        sections[name] = int(match.group(2))
    return sections


def evaluate(lib_stripped_bytes: int, baseline_lib_bytes: int) -> Dict[str, Any]:
    """Delta of the stripped library over the baseline against the rule and the hard limit."""
    delta = lib_stripped_bytes - baseline_lib_bytes
    return {
        "lib_stripped_bytes": lib_stripped_bytes,
        "lib_delta_bytes": delta,
        "over_rule_bytes": max(0, delta - PLAN_RULE_BYTES),
        "over_hard_bytes": max(0, delta - EDGE_SIZE_DELTA_LIMIT_BYTES),
        "rule_met": delta <= PLAN_RULE_BYTES,
        "hard_met": delta <= EDGE_SIZE_DELTA_LIMIT_BYTES,
    }


def build(
    toolchain: str,
    manifest_path: pathlib.Path,
    target_root: pathlib.Path,
    tag: str,
) -> pathlib.Path:
    """Build the edge profile with ``cargo +<toolchain>`` and return the library path."""
    validate_toolchain(toolchain)
    _validate_word(tag, "tag")
    target_dir = pathlib.Path(target_root) / f"po12-09-{tag}-{toolchain}"
    target_dir.mkdir(parents=True, exist_ok=True)
    env = os.environ.copy()
    env["CARGO_TARGET_DIR"] = str(target_dir)
    # A pinned RUSTUP_TOOLCHAIN would be overridden by +toolchain anyway; drop it for clarity.
    env.pop("RUSTUP_TOOLCHAIN", None)
    cmd = [
        "cargo",
        f"+{toolchain}",
        "build",
        "--release",
        "--no-default-features",
        "--features",
        "edge",
        "--manifest-path",
        str(manifest_path),
    ]
    res = subprocess.run(cmd, env=env, capture_output=True, text=True, check=False)
    if res.returncode != 0:
        tail = "\n".join((res.stderr or "").splitlines()[-30:])
        raise RuntimeError(f"cargo +{toolchain} edge build failed:\n{tail}")
    lib = target_dir / "release" / "libpostoffice.so"
    if not lib.is_file():
        raise FileNotFoundError(f"missing build artifact {lib}")
    return lib


def _run_tool(cmd: Sequence[str]) -> str:
    res = subprocess.run(list(cmd), capture_output=True, text=True, check=False)
    if res.returncode != 0:
        raise RuntimeError(f"{cmd[0]} failed: {(res.stderr or '').strip()[-400:]}")
    return res.stdout


def _measure_one(
    toolchain: str,
    manifest: pathlib.Path,
    root: pathlib.Path,
    tag: str,
    baseline_lib: int,
    label: str,
    symbols_dir: Optional[pathlib.Path],
) -> Dict[str, Any]:
    lib = build(toolchain, manifest, root, tag)
    stripped = int(measure_file_sizes(lib)["stripped_bytes"])
    result = evaluate(stripped, baseline_lib)
    sections = parse_size_sections(_run_tool(["size", "-A", "-d", str(lib)]))
    result["text_bytes"] = sections.get(".text", 0)
    result["sections"] = sections
    if symbols_dir is not None:
        symbols = parse_nm_sizes(_run_tool(["nm", "-S", "-C", "-t", "d", str(lib)]))
        symbols_dir.mkdir(parents=True, exist_ok=True)
        rows = sorted(symbols.items(), key=lambda kv: (-kv[1], kv[0]))
        out = symbols_dir / f"{label}-{toolchain}.tsv"
        out.write_text("".join(f"{size}\t{name}\n" for name, size in rows), encoding="utf-8")
    return result


def _cmd_measure(args: argparse.Namespace) -> int:
    root = resolve_target_root(args.target_root)
    baseline = load_size_baseline(pathlib.Path(args.baseline))
    if baseline is None:
        raise RuntimeError(f"size baseline {args.baseline} not found")
    baseline_lib = int(baseline["libpostoffice_so_stripped_bytes"])
    manifest = pathlib.Path(args.manifest_path)
    symbols_dir = pathlib.Path(args.symbols_dir) if args.symbols_dir else None
    results: Dict[str, Any] = {}
    print(f"{'toolchain':10} {'stripped':>10} {'delta':>9} {'over_rule':>9} {'over_hard':>9} {'.text':>9}")
    for toolchain in args.toolchains:
        validate_toolchain(toolchain)
    for toolchain in args.toolchains:
        res = _measure_one(toolchain, manifest, root, args.tag, baseline_lib, args.label, symbols_dir)
        results[toolchain] = res
        print(
            f"{toolchain:10} {res['lib_stripped_bytes']:>10} {res['lib_delta_bytes']:>9} "
            f"{res['over_rule_bytes']:>9} {res['over_hard_bytes']:>9} {res['text_bytes']:>9}"
        )
    if args.json_out:
        payload = {
            "label": args.label,
            "tag": args.tag,
            "baseline_lib_bytes": baseline_lib,
            "rule_bytes": PLAN_RULE_BYTES,
            "hard_limit_bytes": EDGE_SIZE_DELTA_LIMIT_BYTES,
            "results": results,
        }
        out = pathlib.Path(args.json_out)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return 0


def _read_tsv(path: pathlib.Path) -> Dict[str, int]:
    sizes: Dict[str, int] = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        size, _, name = line.partition("\t")
        if size.isdigit() and name:
            sizes[name] = sizes.get(name, 0) + int(size)
    return sizes


def _cmd_diff(args: argparse.Namespace) -> int:
    rows = diff_sizes(_read_tsv(pathlib.Path(args.before)), _read_tsv(pathlib.Path(args.after)))
    top = args.top
    print(f"total symbol delta: {sum(d for d, _ in rows):+d} B over {len(rows)} changed symbols")
    shown = rows[:top] + (rows[-top:] if len(rows) > top else [])
    seen = set()
    for delta, name in shown:
        if name in seen:
            continue
        seen.add(name)
        print(f"{delta:+9d}  {name}")
    return 0


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = parser.add_subparsers(dest="command", required=True)

    m = sub.add_parser("measure", help="build, strip and measure the edge library")
    m.add_argument("--toolchains", nargs="+", required=True, metavar="T")
    m.add_argument("--label", required=True, type=lambda v: _validate_word(v, "label"))
    m.add_argument("--tag", default="work", type=lambda v: _validate_word(v, "tag"))
    m.add_argument("--manifest-path", default=str(DEFAULT_MANIFEST_PATH))
    m.add_argument("--target-root", default=None)
    m.add_argument("--baseline", default=str(DEFAULT_SIZE_BASELINE_PATH))
    m.add_argument("--json-out", default=None)
    m.add_argument("--symbols-dir", default=None)
    m.set_defaults(func=_cmd_measure)

    d = sub.add_parser("diff", help="largest symbol size changes between two dumps")
    d.add_argument("before")
    d.add_argument("after")
    d.add_argument("--top", type=int, default=30)
    d.set_defaults(func=_cmd_diff)
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = _parser().parse_args(argv)
    return int(args.func(args))


if __name__ == "__main__":
    sys.exit(main())
