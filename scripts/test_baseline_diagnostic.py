"""Offline contracts for the Phase 2 baseline probe."""
import copy
from pathlib import Path
import subprocess
import tempfile
import textwrap
import unittest
from unittest.mock import patch

import baseline_diagnostic as probe


class BaselineProbeTests(unittest.TestCase):
    def setUp(self):
        self.plan = {"rust-suites": {
            suite: {"testcases": {
                name: {"ignored": False, "filter-match": {"status": "matches"}}
                for name in names
            }} for suite, names in probe.REQUIRED.items()
        }}

    def test_original_nine_and_full_suites(self):
        probe.check(self.plan)
        self.assertEqual(sum(map(len, probe.REQUIRED.values())), 9)
        self.assertEqual(set(probe.REQUIRED), {"prkdb"} | {
            "prkdb::" + name for name in (
                "distributed_writes", "in_process_cluster", "peer_authz",
                "peer_mtls", "read_consistency_modes", "compaction_test"
            )
        })
        for suite, names in probe.REQUIRED.items():
            for name in names:
                for change in (None, {"ignored": True}, {"filter-match": {"status": "mismatch"}}):
                    plan = copy.deepcopy(self.plan)
                    cases = plan["rust-suites"][suite]["testcases"]
                    if change is None:
                        del cases[name]
                    else:
                        cases[name].update(change)
                    with self.subTest(suite=suite, name=name, change=change):
                        with self.assertRaises(ValueError):
                            probe.check(plan)

    def test_failure_propagates_once(self):
        with patch.object(subprocess, "run", side_effect=subprocess.CalledProcessError(1, [])) as run:
            with self.assertRaises(subprocess.CalledProcessError):
                probe.execute()
            run.assert_called_once()
            args = run.call_args.args[0]
            self.assertTrue(run.call_args.kwargs["check"])
            for flag in ("--no-fail-fast", "--locked", "--lib", "chaos"):
                self.assertIn(flag, args)
            self.assertEqual(args[args.index("--retries")+1], "0")
            self.assertEqual(args.count("--test"), 6)

    def test_revision_guard_refuses_other_phases_and_moving_refs(self):
        workflow = (Path(__file__).resolve().parents[1] / ".github/workflows/remediation-gate.yml").read_text()
        step = workflow.split("  probe-baseline-diagnostic:\n")[1].split("run: |\n")[1]
        script = textwrap.dedent(step.split("      - uses:")[0])
        sha = "a" * 40
        for change in ({}, {"PHASE": "3"}, {"REF": "branch"}, {"GITHUB_SHA": "b" * 40},
                       {"RESOLVED": "c" * 40}):
            with self.subTest(change=change), tempfile.TemporaryDirectory() as tmp:
                env = dict(PHASE="2", REF=sha, GITHUB_SHA=sha, RESOLVED=sha, RUNNER_TEMP=tmp)
                env.update(change)
                run = subprocess.run(["bash", "-c", script], env=env)
                record = Path(tmp) / "baseline" / "revision"
                if change:
                    self.assertNotEqual(run.returncode, 0)
                    self.assertFalse(record.exists())
                else:
                    self.assertEqual(run.returncode, 0)
                    self.assertEqual(record.read_text().strip(), sha)

    def test_job_is_manual_pinned_and_preserves_failures(self):
        workflow = (Path(__file__).resolve().parents[1] / ".github/workflows/remediation-gate.yml").read_text()
        job = workflow.split("  probe-baseline-diagnostic:\n")[1].split("\n  probe-wal-bench:")[0]
        for token in ("inputs.probe == 'baseline-diagnostic'", "timeout-minutes: 45",
                      "persist-credentials: false", 'test "$PHASE" = 2',
                      'test "$REF" = "$GITHUB_SHA"', 'test "$RESOLVED" = "$REF"',
                      'test "$(git rev-parse HEAD)" = "$REF"', "set -euo pipefail",
                      "sudo apt-get update", "if: always()", "retention-days: 30",
                      "if-no-files-found: error", "python3 scripts/baseline_diagnostic.py"):
            self.assertIn(token, job)
        self.assertNotIn("continue-on-error", job)
        self.assertNotIn("|| true", job)
        self.assertLess(job.index('test "$PHASE"'), job.index("actions/checkout"))
        self.assertLess(job.index("sudo apt-get update"), job.index("sudo apt-get install"))


if __name__ == "__main__":
    unittest.main()
