"""Hermetic unit tests for scripts/edge_size_probe.py (plan 12-09, Task 1).

No cargo, nm, size or strip process runs here: subprocess.run is patched and
the nm / size outputs are canned text.
"""

import pathlib
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT / "scripts"))
import edge_size_probe as probe  # noqa: E402
import verify_edge_profile as vep  # noqa: E402

NM_TEXT = """\
0000000000012345 0000000000000100 T postoffice::engine::route_core::h0123456789abcdef
0000000000012445 0000000000000020 t postoffice::engine::route_core::hfedcba9876543210
0000000000012545 0000000000000040 t core::fmt::write
                 U memcpy@GLIBC_2.14
0000000000012645 t no_size_here
garbage line
0000000000012745 0000000000000007 d some_data
"""

SIZE_TEXT = """\
/path/libpostoffice.so  :
section               size    addr
.dynsym              12000   1000
.text               900000  50000
.eh_frame            40000  90000
Total               952000
"""


class ValidateToolchainTests(unittest.TestCase):
    def test_accepts_known_forms(self) -> None:
        for value in ("1.88.0", "1.90.0", "1.90"):
            self.assertEqual(probe.validate_toolchain(value), value)

    def test_rejects_everything_else(self) -> None:
        for value in (
            "",
            "+1.90.0",
            "stable",
            "../x",
            "1.90 .0",
            "1.90.0;rm",
            "1.90.0\n",
            "1",
            "1.2.3.4",
            "$(id)",
            "1..0",
            ".1.0",
        ):
            with self.subTest(value=value):
                with self.assertRaises(ValueError):
                    probe.validate_toolchain(value)

    def test_rejects_non_string(self) -> None:
        with self.assertRaises(ValueError):
            probe.validate_toolchain(None)  # type: ignore[arg-type]


class ParseNmTests(unittest.TestCase):
    def test_sums_per_name_after_stripping_hash(self) -> None:
        sizes = probe.parse_nm_sizes(NM_TEXT)
        self.assertEqual(sizes["postoffice::engine::route_core"], 100 + 20)
        self.assertEqual(sizes["core::fmt::write"], 40)
        self.assertEqual(sizes["some_data"], 7)

    def test_ignores_lines_without_decimal_size(self) -> None:
        sizes = probe.parse_nm_sizes(NM_TEXT)
        self.assertNotIn("memcpy@GLIBC_2.14", sizes)
        self.assertNotIn("no_size_here", sizes)
        self.assertEqual(len(sizes), 3)

    def test_empty(self) -> None:
        self.assertEqual(probe.parse_nm_sizes(""), {})

    def test_only_trailing_hash_is_removed(self) -> None:
        text = "0000000000000001 0000000000000010 t foo::h0123456789abcdef::bar\n"
        self.assertEqual(probe.parse_nm_sizes(text), {"foo::h0123456789abcdef::bar": 10})


class DiffSizesTests(unittest.TestCase):
    def test_grown_new_and_removed_largest_growth_first(self) -> None:
        before = {"a": 100, "b": 50, "gone": 30, "same": 5}
        after = {"a": 150, "b": 40, "new": 200, "same": 5}
        self.assertEqual(
            probe.diff_sizes(before, after),
            [(200, "new"), (50, "a"), (-10, "b"), (-30, "gone")],
        )

    def test_identical_is_empty(self) -> None:
        self.assertEqual(probe.diff_sizes({"a": 1}, {"a": 1}), [])


class ParseSizeSectionsTests(unittest.TestCase):
    def test_sections_only(self) -> None:
        sections = probe.parse_size_sections(SIZE_TEXT)
        self.assertEqual(
            sections, {".dynsym": 12000, ".text": 900000, ".eh_frame": 40000}
        )

    def test_empty(self) -> None:
        self.assertEqual(probe.parse_size_sections(""), {})


class EvaluateTests(unittest.TestCase):
    def test_constants_follow_the_gate(self) -> None:
        self.assertEqual(probe.PLAN_RULE_BYTES, 118784)
        self.assertEqual(probe.PLAN_RULE_BYTES, vep.EDGE_SIZE_DELTA_LIMIT_BYTES - 12288)

    def test_over_both(self) -> None:
        res = probe.evaluate(938520 + 147456, 938520)
        self.assertEqual(res["lib_delta_bytes"], 147456)
        self.assertEqual(res["over_rule_bytes"], 147456 - 118784)
        self.assertEqual(res["over_hard_bytes"], 147456 - 131072)
        self.assertFalse(res["rule_met"])
        self.assertFalse(res["hard_met"])

    def test_between_rule_and_hard(self) -> None:
        res = probe.evaluate(938520 + 125000, 938520)
        self.assertFalse(res["rule_met"])
        self.assertTrue(res["hard_met"])
        self.assertEqual(res["over_hard_bytes"], 0)

    def test_at_boundaries(self) -> None:
        at_rule = probe.evaluate(938520 + 118784, 938520)
        self.assertTrue(at_rule["rule_met"])
        self.assertEqual(at_rule["over_rule_bytes"], 0)
        at_hard = probe.evaluate(938520 + 131072, 938520)
        self.assertTrue(at_hard["hard_met"])
        over_hard = probe.evaluate(938520 + 131073, 938520)
        self.assertFalse(over_hard["hard_met"])
        self.assertEqual(over_hard["over_hard_bytes"], 1)

    def test_never_negative(self) -> None:
        res = probe.evaluate(900000, 938520)
        self.assertEqual(res["lib_delta_bytes"], -38520)
        self.assertEqual(res["over_rule_bytes"], 0)
        self.assertEqual(res["over_hard_bytes"], 0)
        self.assertTrue(res["rule_met"])
        self.assertTrue(res["hard_met"])


class BuildTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = pathlib.Path(self.tmp.name)
        self.manifest = pathlib.Path("/x/y/Cargo.toml")

    def _fake_run(self, returncode: int = 0, stderr: str = "", make_lib: bool = True):
        calls = []

        def fake(cmd, **kwargs):
            calls.append((cmd, kwargs))
            if make_lib:
                target = pathlib.Path(kwargs["env"]["CARGO_TARGET_DIR"]) / "release"
                target.mkdir(parents=True, exist_ok=True)
                (target / "libpostoffice.so").write_bytes(b"x")
            return subprocess.CompletedProcess(cmd, returncode, "", stderr)

        return fake, calls

    def test_argument_list_and_target_dir(self) -> None:
        fake, calls = self._fake_run()
        with mock.patch.object(probe.subprocess, "run", fake):
            lib = probe.build("1.90.0", self.manifest, self.root, "work")
        cmd, kwargs = calls[0]
        self.assertIsInstance(cmd, list)
        self.assertEqual(
            cmd,
            [
                "cargo",
                "+1.90.0",
                "build",
                "--release",
                "--no-default-features",
                "--features",
                "edge",
                "--manifest-path",
                str(self.manifest),
            ],
        )
        self.assertFalse(kwargs.get("shell", False))
        expected_dir = self.root / "po12-09-work-1.90.0"
        self.assertEqual(kwargs["env"]["CARGO_TARGET_DIR"], str(expected_dir))
        self.assertEqual(lib, expected_dir / "release" / "libpostoffice.so")

    def test_nonzero_exit_raises_with_stderr_tail(self) -> None:
        stderr = "\n".join(f"line{i}" for i in range(100))
        fake, _ = self._fake_run(returncode=101, stderr=stderr, make_lib=False)
        with mock.patch.object(probe.subprocess, "run", fake):
            with self.assertRaises(RuntimeError) as ctx:
                probe.build("1.88.0", self.manifest, self.root, "work")
        self.assertIn("line99", str(ctx.exception))
        self.assertNotIn("line0\n", str(ctx.exception))

    def test_never_falls_back_to_another_library(self) -> None:
        fake, _ = self._fake_run(returncode=101, stderr="boom", make_lib=False)
        crate = self.root / "crate"
        (crate / "target" / "release").mkdir(parents=True)
        (crate / "target" / "release" / "libpostoffice.so").write_bytes(b"stale")
        with mock.patch.object(probe.subprocess, "run", fake):
            with self.assertRaises(RuntimeError):
                probe.build("1.88.0", crate / "Cargo.toml", self.root, "work")

    def test_missing_artifact_is_an_error(self) -> None:
        fake, _ = self._fake_run(returncode=0, make_lib=False)
        with mock.patch.object(probe.subprocess, "run", fake):
            with self.assertRaises(FileNotFoundError):
                probe.build("1.88.0", self.manifest, self.root, "work")

    def test_bad_toolchain_never_reaches_subprocess(self) -> None:
        run = mock.Mock()
        with mock.patch.object(probe.subprocess, "run", run):
            with self.assertRaises(ValueError):
                probe.build("stable", self.manifest, self.root, "work")
            with self.assertRaises(ValueError):
                probe.build("1.90.0", self.manifest, self.root, "../evil")
        run.assert_not_called()


class TargetRootTests(unittest.TestCase):
    def test_explicit_root_is_used(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            self.assertEqual(probe.resolve_target_root(tmp), pathlib.Path(tmp))

    def test_missing_root_without_default_is_error(self) -> None:
        with mock.patch.object(probe, "DEFAULT_TARGET_ROOT", None):
            with self.assertRaises(ValueError):
                probe.resolve_target_root(None)

    def test_tmp_is_never_accepted(self) -> None:
        for value in ("/tmp", "/tmp/x", "/tmp/../tmp/y"):
            with self.subTest(value=value):
                with self.assertRaises(ValueError):
                    probe.resolve_target_root(value)

    def test_default_is_not_tmp(self) -> None:
        default = probe.DEFAULT_TARGET_ROOT
        if default is not None:
            self.assertFalse(str(default).startswith("/tmp"))


class MainTests(unittest.TestCase):
    def test_diff_subcommand(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            a = pathlib.Path(tmp) / "a.tsv"
            b = pathlib.Path(tmp) / "b.tsv"
            a.write_text("10\tfoo\n5\tbar\n", encoding="utf-8")
            b.write_text("30\tfoo\n", encoding="utf-8")
            with mock.patch("builtins.print") as printer:
                code = probe.main(["diff", str(a), str(b), "--top", "5"])
        self.assertEqual(code, 0)
        text = "\n".join(str(c.args[0]) for c in printer.call_args_list if c.args)
        self.assertIn("foo", text)
        self.assertIn("bar", text)


if __name__ == "__main__":
    unittest.main()
