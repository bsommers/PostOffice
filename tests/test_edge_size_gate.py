"""Hermetic unit tests for the edge stripped-binary size gate (Phase 11, D-03).

No cargo build, socket or child process runs here: build and measurement
helpers are patched with unittest.mock.
"""

import json
import pathlib
import sys
import tempfile
import unittest
from unittest import mock

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
BASELINE_PATH = REPO_ROOT / "docs" / "benchmarks" / "edge_size_baseline.json"

# Add scripts directory to sys.path to enable direct module import testing
sys.path.insert(0, str(REPO_ROOT / "scripts"))
import verify_edge_profile as vep  # noqa: E402

WORKER_LIMIT = 1024 * 1024
DELTA_LIMIT = 128 * 1024


def _baseline(worker: int = 500_000, lib: int = 900_000) -> dict:
    return {
        "worker_binary_stripped_bytes": worker,
        "libpostoffice_so_stripped_bytes": lib,
    }


class SizeGateTests(unittest.TestCase):
    def test_constants(self) -> None:
        self.assertEqual(vep.EDGE_WORKER_STRIPPED_LIMIT_BYTES, WORKER_LIMIT)
        self.assertEqual(vep.EDGE_SIZE_DELTA_LIMIT_BYTES, DELTA_LIMIT)
        self.assertEqual(
            vep.DEFAULT_SIZE_BASELINE_PATH,
            REPO_ROOT / "docs" / "benchmarks" / "edge_size_baseline.json",
        )

    def test_equal_to_baseline_passes(self) -> None:
        res = vep.evaluate_size_gate(500_000, 900_000, _baseline())
        self.assertTrue(res["passed"])
        self.assertEqual(res["reasons"], [])
        self.assertEqual(res["worker_delta_bytes"], 0)
        self.assertEqual(res["lib_delta_bytes"], 0)
        self.assertTrue(res["baseline_present"])
        self.assertEqual(res["worker_limit_bytes"], WORKER_LIMIT)
        self.assertEqual(res["delta_limit_bytes"], DELTA_LIMIT)
        self.assertEqual(res["worker_stripped_bytes"], 500_000)
        self.assertEqual(res["lib_stripped_bytes"], 900_000)

    def test_worker_at_limit_fails(self) -> None:
        base = _baseline(worker=WORKER_LIMIT)
        res = vep.evaluate_size_gate(WORKER_LIMIT, 900_000, base)
        self.assertFalse(res["passed"])
        self.assertTrue(any("worker" in r and "limit" in r for r in res["reasons"]))

    def test_worker_just_below_limit_passes(self) -> None:
        base = _baseline(worker=WORKER_LIMIT - 1)
        res = vep.evaluate_size_gate(WORKER_LIMIT - 1, 900_000, base)
        self.assertTrue(res["passed"])

    def test_worker_delta_boundary(self) -> None:
        ok = vep.evaluate_size_gate(500_000 + DELTA_LIMIT, 900_000, _baseline())
        self.assertTrue(ok["passed"])
        bad = vep.evaluate_size_gate(500_000 + DELTA_LIMIT + 1, 900_000, _baseline())
        self.assertFalse(bad["passed"])
        self.assertEqual(bad["worker_delta_bytes"], DELTA_LIMIT + 1)

    def test_lib_delta_boundary(self) -> None:
        ok = vep.evaluate_size_gate(500_000, 900_000 + DELTA_LIMIT, _baseline())
        self.assertTrue(ok["passed"])
        bad = vep.evaluate_size_gate(500_000, 900_000 + DELTA_LIMIT + 1, _baseline())
        self.assertFalse(bad["passed"])
        self.assertEqual(bad["lib_delta_bytes"], DELTA_LIMIT + 1)
        self.assertTrue(any("lib" in r for r in bad["reasons"]))

    def test_negative_delta_passes(self) -> None:
        res = vep.evaluate_size_gate(400_000, 800_000, _baseline())
        self.assertTrue(res["passed"])
        self.assertEqual(res["worker_delta_bytes"], -100_000)
        self.assertEqual(res["lib_delta_bytes"], -100_000)

    def test_missing_baseline_fails_closed(self) -> None:
        res = vep.evaluate_size_gate(500_000, 900_000, None)
        self.assertFalse(res["passed"])
        self.assertFalse(res["baseline_present"])
        self.assertIsNone(res["worker_delta_bytes"])
        self.assertIsNone(res["lib_delta_bytes"])
        self.assertTrue(any("--record-size-baseline" in r for r in res["reasons"]))

    def test_absolute_limit_applies_without_baseline(self) -> None:
        res = vep.evaluate_size_gate(WORKER_LIMIT + 10, 900_000, None)
        self.assertFalse(res["passed"])
        self.assertTrue(any("worker" in r and "limit" in r for r in res["reasons"]))


class LoadSizeBaselineTests(unittest.TestCase):
    def _write(self, tmp: str, text: str) -> pathlib.Path:
        p = pathlib.Path(tmp) / "baseline.json"
        p.write_text(text, encoding="utf-8")
        return p

    def test_missing_path_returns_none(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            self.assertIsNone(vep.load_size_baseline(pathlib.Path(tmp) / "nope.json"))

    def test_valid_file_parses(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            p = self._write(tmp, json.dumps(_baseline(1, 2)))
            data = vep.load_size_baseline(p)
            self.assertEqual(data["worker_binary_stripped_bytes"], 1)
            self.assertEqual(data["libpostoffice_so_stripped_bytes"], 2)

    def test_invalid_json_raises(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            p = self._write(tmp, "{not json")
            with self.assertRaises(ValueError):
                vep.load_size_baseline(p)

    def test_missing_key_raises(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            p = self._write(tmp, json.dumps({"worker_binary_stripped_bytes": 5}))
            with self.assertRaises(ValueError):
                vep.load_size_baseline(p)

    def test_non_integer_raises(self) -> None:
        for bad in ("5", 5.5, None, True, [1]):
            with tempfile.TemporaryDirectory() as tmp:
                d = _baseline()
                d["worker_binary_stripped_bytes"] = bad
                p = self._write(tmp, json.dumps(d))
                with self.assertRaises(ValueError, msg=repr(bad)):
                    vep.load_size_baseline(p)

    def test_non_positive_raises(self) -> None:
        for bad in (0, -1):
            with tempfile.TemporaryDirectory() as tmp:
                d = _baseline()
                d["libpostoffice_so_stripped_bytes"] = bad
                p = self._write(tmp, json.dumps(d))
                with self.assertRaises(ValueError, msg=repr(bad)):
                    vep.load_size_baseline(p)

    def test_non_object_raises(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            p = self._write(tmp, "[1, 2]")
            with self.assertRaises(ValueError):
                vep.load_size_baseline(p)


class RecordSizeBaselineTests(unittest.TestCase):
    def test_writes_expected_keys(self) -> None:
        sizes = {
            "unstripped_bytes": 9,
            "unstripped_kb": 0.0,
            "stripped_bytes": 123_456,
            "stripped_kb": 120.6,
        }
        lib_sizes = dict(sizes, stripped_bytes=654_321)
        with tempfile.TemporaryDirectory() as tmp:
            tmp_p = pathlib.Path(tmp)
            out = tmp_p / "out" / "baseline.json"
            with mock.patch.object(
                vep, "build_edge_profile", return_value=(tmp_p / "w", tmp_p / "l")
            ) as build, mock.patch.object(
                vep, "measure_file_sizes", side_effect=[sizes, lib_sizes]
            ):
                result = vep.record_size_baseline(tmp_p / "crate", tmp_p / "target", out, "7bb482b")
            build.assert_called_once_with(tmp_p / "crate", tmp_p / "target")
            on_disk = json.loads(out.read_text(encoding="utf-8"))
        self.assertEqual(on_disk, result)
        self.assertEqual(
            set(on_disk),
            {
                "profile",
                "base_commit",
                "rustc",
                "recorded_at",
                "worker_binary_stripped_bytes",
                "libpostoffice_so_stripped_bytes",
            },
        )
        self.assertEqual(on_disk["profile"], "edge")
        self.assertEqual(on_disk["base_commit"], "7bb482b")
        self.assertEqual(on_disk["worker_binary_stripped_bytes"], 123_456)
        self.assertEqual(on_disk["libpostoffice_so_stripped_bytes"], 654_321)
        self.assertTrue(on_disk["rustc"])
        self.assertTrue(on_disk["recorded_at"].endswith("Z"))

    def test_rustc_unknown_on_error(self) -> None:
        sizes = {"unstripped_bytes": 1, "unstripped_kb": 0.0, "stripped_bytes": 10, "stripped_kb": 0.0}
        with tempfile.TemporaryDirectory() as tmp:
            tmp_p = pathlib.Path(tmp)
            with mock.patch.object(
                vep, "build_edge_profile", return_value=(tmp_p / "w", tmp_p / "l")
            ), mock.patch.object(
                vep, "measure_file_sizes", return_value=sizes
            ), mock.patch.object(
                vep.subprocess, "run", side_effect=OSError("no rustc")
            ):
                result = vep.record_size_baseline(tmp_p / "c", tmp_p / "t", tmp_p / "b.json", "abc")
        self.assertEqual(result["rustc"], "unknown")


class RunVerificationSizeGateTests(unittest.TestCase):
    """run_verification wiring with build, RSS and throughput measurement mocked."""

    EXISTING_REPORT_KEYS = {
        "profile",
        "created_at",
        "all_gates_passed",
        "idle_rss_mb",
        "loaded_rss_mb",
        "throughput_msg_per_sec",
        "binary_sizes",
        "idle_sync",
        "loaded_workload",
        "gates",
    }
    EXISTING_GATE_KEYS = {"idle_rss_gate", "loaded_rss_gate", "throughput_gate", "all_gates_passed"}

    def _run(self, worker: int, lib: int, baseline_text, otlp_active=True):
        """Runs run_verification with mocks; returns (report, written_report_path_contents)."""

        def sizes(stripped: int) -> dict:
            return {
                "unstripped_bytes": stripped + 1000,
                "unstripped_kb": 1.0,
                "stripped_bytes": stripped,
                "stripped_kb": 1.0,
            }

        idle = {
            "idle_rss_bytes": 1,
            "idle_rss_mb": 1.0,
            "idle_rss_limit_mb": 64.0,
            "passed": True,
            "applied_version": 1,
            "cli_output": {},
        }
        loaded = {
            "loaded_rss_bytes": 1024,
            "loaded_rss_mb": 1.0,
            "throughput_msg_per_sec": 5000.0,
            "loaded_rss_limit_mb": 128.0,
            "throughput_target_msg_per_sec": 1000.0,
            "passed": True,
        }
        if otlp_active is not None:
            loaded["otlp_exporter_active"] = otlp_active
        with tempfile.TemporaryDirectory() as tmp:
            tmp_p = pathlib.Path(tmp)
            baseline_path = tmp_p / "baseline.json"
            if baseline_text is not None:
                baseline_path.write_text(baseline_text, encoding="utf-8")
            out = tmp_p / "report.json"
            with mock.patch.object(
                vep, "build_edge_profile", return_value=(tmp_p / "w", tmp_p / "l")
            ), mock.patch.object(
                vep, "measure_file_sizes", side_effect=[sizes(worker), sizes(lib)]
            ), mock.patch.object(
                vep, "measure_idle_sync_rss", return_value=idle
            ), mock.patch.object(
                vep, "measure_loaded_workload", return_value=loaded
            ), mock.patch.object(
                vep, "DEFAULT_SIZE_BASELINE_PATH", baseline_path
            ):
                report = vep.run_verification(output_path=out, skip_build=False, count=10)
            written = json.loads(out.read_text(encoding="utf-8"))
        return report, written

    def test_size_gate_passes_and_report_is_additive(self) -> None:
        report, written = self._run(500_000, 900_000, json.dumps(_baseline()))
        self.assertTrue(report["gates"]["size_gate"])
        self.assertTrue(report["all_gates_passed"])
        self.assertTrue(report["gates"]["all_gates_passed"])
        self.assertEqual(
            report["size_budget"],
            vep.evaluate_size_gate(500_000, 900_000, _baseline()),
        )
        self.assertTrue(self.EXISTING_REPORT_KEYS <= set(report))
        self.assertTrue(self.EXISTING_GATE_KEYS <= set(report["gates"]))
        self.assertEqual(written["size_budget"], report["size_budget"])

    def test_size_regression_fails_all_gates(self) -> None:
        report, _ = self._run(500_000 + DELTA_LIMIT + 1, 900_000, json.dumps(_baseline()))
        self.assertFalse(report["gates"]["size_gate"])
        self.assertFalse(report["all_gates_passed"])
        self.assertFalse(report["gates"]["all_gates_passed"])
        # existing gates are untouched
        self.assertTrue(report["gates"]["idle_rss_gate"])
        self.assertTrue(report["gates"]["loaded_rss_gate"])
        self.assertTrue(report["gates"]["throughput_gate"])
        self.assertTrue(report["size_budget"]["reasons"])

    def test_otlp_exercised_gate_passes_when_exporter_active(self) -> None:
        report, written = self._run(500_000, 900_000, json.dumps(_baseline()))
        self.assertTrue(report["gates"]["otlp_exercised_gate"])
        self.assertTrue(written["gates"]["otlp_exercised_gate"])
        self.assertTrue(report["all_gates_passed"])

    def test_otlp_exercised_gate_false_fails_all_gates(self) -> None:
        report, written = self._run(
            500_000, 900_000, json.dumps(_baseline()), otlp_active=False
        )
        self.assertFalse(report["gates"]["otlp_exercised_gate"])
        self.assertFalse(report["all_gates_passed"])
        self.assertFalse(report["gates"]["all_gates_passed"])
        self.assertFalse(written["all_gates_passed"])
        # every other gate is untouched
        self.assertTrue(report["gates"]["size_gate"])
        self.assertTrue(report["gates"]["idle_rss_gate"])
        self.assertTrue(report["gates"]["loaded_rss_gate"])
        self.assertTrue(report["gates"]["throughput_gate"])

    def test_otlp_exercised_gate_fails_closed_when_key_missing(self) -> None:
        report, _ = self._run(
            500_000, 900_000, json.dumps(_baseline()), otlp_active=None
        )
        self.assertFalse(report["gates"]["otlp_exercised_gate"])
        self.assertFalse(report["all_gates_passed"])

    def test_cli_summary_prints_otlp_line(self) -> None:
        report, _ = self._run(500_000, 900_000, json.dumps(_baseline()))
        with mock.patch.object(vep, "run_verification", return_value=report), mock.patch.object(
            sys, "argv", ["verify_edge_profile.py", "--skip-build"]
        ), mock.patch("builtins.print") as printed:
            vep.main()
        lines = [str(c.args[0]) for c in printed.call_args_list if c.args]
        otlp_lines = [ln for ln in lines if ln.startswith("OTLP Exporter")]
        self.assertEqual(len(otlp_lines), 1)
        self.assertIn("PASS", otlp_lines[0])

    def test_missing_baseline_fails_closed(self) -> None:
        report, _ = self._run(500_000, 900_000, None)
        self.assertFalse(report["gates"]["size_gate"])
        self.assertFalse(report["all_gates_passed"])
        self.assertFalse(report["size_budget"]["baseline_present"])
        self.assertTrue(report["size_budget"]["reasons"])

    def test_malformed_baseline_fails_closed_without_raising(self) -> None:
        report, _ = self._run(500_000, 900_000, "{not json")
        self.assertFalse(report["gates"]["size_gate"])
        self.assertFalse(report["all_gates_passed"])
        self.assertFalse(report["size_budget"]["baseline_present"])

    def test_cli_summary_prints_size_line(self) -> None:
        report, _ = self._run(500_000, 900_000, json.dumps(_baseline()))
        with mock.patch.object(vep, "run_verification", return_value=report), mock.patch.object(
            sys, "argv", ["verify_edge_profile.py", "--skip-build"]
        ), mock.patch("builtins.print") as printed:
            rc = vep.main()
        self.assertEqual(rc, 0)
        lines = [str(c.args[0]) for c in printed.call_args_list if c.args]
        size_lines = [ln for ln in lines if ln.startswith("Size Budget")]
        self.assertEqual(len(size_lines), 1)
        self.assertIn("PASS", size_lines[0])
        self.assertIn(str(vep.EDGE_WORKER_STRIPPED_LIMIT_BYTES), size_lines[0])

    def test_cli_summary_reports_missing_baseline(self) -> None:
        report, _ = self._run(500_000, 900_000, None)
        with mock.patch.object(vep, "run_verification", return_value=report), mock.patch.object(
            sys, "argv", ["verify_edge_profile.py", "--skip-build"]
        ), mock.patch("builtins.print") as printed:
            rc = vep.main()
        self.assertEqual(rc, 1)
        lines = [str(c.args[0]) for c in printed.call_args_list if c.args]
        size_lines = [ln for ln in lines if ln.startswith("Size Budget")]
        self.assertEqual(len(size_lines), 1)
        self.assertIn("FAIL", size_lines[0])


class TrackedBaselineFileTests(unittest.TestCase):
    def test_tracked_baseline_file(self) -> None:
        self.assertTrue(BASELINE_PATH.is_file(), f"Missing {BASELINE_PATH}")
        data = vep.load_size_baseline(BASELINE_PATH)
        self.assertIsNotNone(data)
        self.assertEqual(data["profile"], "edge")
        self.assertTrue(data["base_commit"].startswith("7bb482b"))
        self.assertTrue(600_000 < data["worker_binary_stripped_bytes"] < 630_000)
        self.assertTrue(920_000 < data["libpostoffice_so_stripped_bytes"] < 960_000)


if __name__ == "__main__":
    unittest.main()
