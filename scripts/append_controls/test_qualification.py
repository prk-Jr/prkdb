import hashlib
from pathlib import Path
import shlex
import unittest
from unittest.mock import patch

import check
import qualification as q


class Qualification(unittest.TestCase):
    def test_job_is_bounded_and_independent(self):
        workflow = (check.REPO / ".github/workflows/remediation-gate.yml").read_text()
        job = workflow.split("  probe-matched-controls:\n")[1].split("  probe-append-controls:\n")[0]
        for item in ("inputs.probe == 'matched-controls'", "github.sha == needs.resolve.outputs.sha",
                     "inputs.ref == github.sha", "inputs.phase == '2'", "fail-fast: false",
                     "timeout-minutes: ${{ matrix.minutes }}", "if: always()", "retention-days: 30",
                     "scripts/paired_iai.py", "scripts/perf_gate_deltas.py floors",
                     "cargo bench --locked", "--separate-threads=yes", "set -euo pipefail"):
            self.assertIn(item, job)
        self.assertNotIn("continue-on-error", job)
        for mode, minutes in (("append", 60), ("read", 60), ("manual", 90), ("nextest", 45)):
            self.assertEqual(job.count(f"check: {mode}, minutes: {minutes}"), 1)

    def test_manual_command_matches_ci(self):
        text = (check.REPO / ".github/workflows/ci.yml").read_text()
        cmd = text[text.index("cargo mutants --no-shuffle --timeout 600"):].split("\n\n")[0]
        cmd = cmd.replace("\\\n", " ").replace("${{ matrix.shard }}", "9")
        self.assertEqual(shlex.split(cmd), q.manual_args())

    def test_inventory_and_outcomes(self):
        data = b"first\nsecond\n"
        with patch.dict(q.INVENTORIES, manual=(2, hashlib.sha256(data).hexdigest())):
            names = q.inventory("manual", data)
            for changed in (b"first\n", b"second\nfirst\n", data * 2):
                with self.assertRaises(ValueError):
                    q.inventory("manual", changed)
        def row(name, state="CaughtMutant"):
            return dict(scenario={"Mutant": {"name": name}}, summary=state)
        baseline = dict(scenario="Baseline", summary="Success")
        q.verify(names, [baseline, row("first"), row("second", "Unviable")])
        for bad in [[row("first"), row("second")], [baseline, row("first")],
                    [baseline, row("first"), row("first")], [baseline, row("first"), row("extra")],
                    [baseline, row("first"), row("second", "Timeout")],
                    [baseline, row("first"), row("second", "MissedMutant")]]:
            with self.assertRaises(ValueError):
                q.verify(names, bad)

    def test_only_exact_sources(self):
        bench = (check.REPO / check.BENCH).read_bytes()
        support = (check.REPO / check.SUPPORT).read_bytes()
        for mode in ("append", "read"):
            self.assertEqual(q.harness(mode, [(bench, support)] * 2), q.matched.generate(bench, support, mode))
            for wrong in [[(bench, support)], [(bench, support), (bench + b" ", support)],
                          [(bench, support), (bench, support + b" ")]]:
                with self.assertRaises(ValueError):
                    q.harness(mode, wrong)
