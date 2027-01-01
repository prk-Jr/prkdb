"""Offline checks for the paired instruction probe."""
from contextlib import redirect_stdout
import io
import json
import shutil
from pathlib import Path
import tempfile
import unittest

import paired_iai as pair


class ProbeTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        for name in pair.NAMES:
            p = self.root / name
            p.mkdir()
            total = {"summary": {"Callgrind": {"Ir": {"metrics": {"Left": {"Int": 155}}}}}}
            row = {
                "module_path": "iai_hot_paths::hot_paths::" + name,
                "profiles": [{"tool": "Callgrind", "summaries": {"total": total}}],
            }
            (p / "summary.json").write_text(json.dumps(row))
            for tid, count in [(1, 100), (2, 55)]:
                (p / f"callgrind.{name}.t{tid}.p1.out").write_text(
                    f"events: Ir Dr\ntotals: {count} 7\n"
                )
        self.key = self.root / "bench_encode_record_key_u64"
        self.summary = self.key / "summary.json"

    def test_two_threads_and_exact_threshold(self):
        counts = pair.counts(self.root)
        self.assertEqual(len(counts), 15)
        self.assertEqual(counts[self.key.name], 155)
        self.assertFalse(pair.regresses(100, 105))
        self.assertTrue(pair.regresses(155, 163))

    def test_regression_fails_after_reporting_every_benchmark(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            for side in ("base", "head"):
                shutil.copytree(self.root, root / side)
            key = root / "head" / self.key.name
            summary = key / "summary.json"
            summary.write_text(summary.read_text().replace("155", "163"))
            thread = next(key.glob("*.t2.*.out"))
            thread.write_text(thread.read_text().replace("55", "63"))
            table = io.StringIO()
            with redirect_stdout(table):
                self.assertEqual(pair.compare(root), 1)
            self.assertEqual(table.getvalue().count("| bench_"), 15)
            self.assertIn("| 155 | 163 | +5.1613% | FAIL |", table.getvalue())

    def test_missing_and_duplicate(self):
        other = self.root / "other"
        other.mkdir()
        copy = other / "summary.json"
        copy.write_bytes(self.summary.read_bytes())
        with self.assertRaises(ValueError):
            pair.counts(self.root)
        copy.unlink()
        self.summary.unlink()
        with self.assertRaises(ValueError):
            pair.counts(self.root)

    def test_incomplete_profile(self):
        next(self.key.glob("*.out")).unlink()
        with self.assertRaises(ValueError):
            pair.counts(self.root)

    def test_invalid_counts(self):
        original = self.summary.read_text()
        for bad in ["0", "-1", "true", "155.0"]:
            self.summary.write_text(original.replace("155", bad))
            with self.assertRaises(ValueError):
                pair.counts(self.root)
        self.summary.write_text(original.replace("Left", "Right"))
        with self.assertRaises(ValueError):
            pair.counts(self.root)

    def test_same_or_unpinned_ref(self):
        for bad in ["a" * 40, "main", "b" * 7, "b" * 41, "--help"]:
            with self.assertRaises(ValueError):
                pair.check_refs("a" * 40, bad)

    def iai_job(self):
        workflow = (Path(__file__).resolve().parents[1] / ".github/workflows/remediation-gate.yml").read_text()
        return workflow.split("  probe-iai:\n")[1].split("  probe-stream-read-profile:")[0]

    def test_apt_refresh_is_mandatory_before_any_probe_package_install(self):
        job = self.iai_job()
        steps = [step for step in job.split("\n      - ") if "apt-get" in step]
        # An unconditional block must fail even on partial index refresh errors.
        self.assertEqual(len(steps), 1)
        self.assertEqual([line.strip() for line in steps[0].splitlines() if line.strip()], [
            "name: Install instruction probe dependencies",
            "run: |",
            "set -euo pipefail",
            "sudo apt-get -o APT::Update::Error-Mode=any update",
            "sudo apt-get install -y protobuf-compiler valgrind",
        ])
        self.assertLess(job.index(steps[0]), job.index("cargo install gungraun-runner"))

    def test_workflow_keeps_single_and_paired_paths_distinct(self):
        job = self.iai_job()
        self.assertIn("if: ${{ inputs.base_ref == '' }}", job)
        self.assertIn("if: ${{ inputs.base_ref != '' }}", job)
        self.assertIn("always() && inputs.base_ref != ''", job)
        self.assertIn("timeout-minutes: 60", job)
        self.assertIn("scripts/paired_iai.py", job)
        self.assertIn("if-no-files-found: error", job)


if __name__ == "__main__":
    unittest.main()
