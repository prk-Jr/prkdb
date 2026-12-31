from contextlib import chdir
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import mutation_sync as sync


class MutationSync(unittest.TestCase):
    def test_exact_phase(self):
        for prefix in [["test"], ["nextest", "run"]]:
            self.assertTrue(sync.is_test(prefix + ["--verbose", "--package=prkdb"]))
            self.assertFalse(sync.is_test(prefix + ["--no-run", "--verbose"]))
        for args in [["metadata"], ["nextest", "list"], ["locate-project"], []]:
            self.assertFalse(sync.is_test(args))

    def test_failure_cannot_replace_real_cargo_result(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            args = ["test", "--verbose"]
            with patch.object(sync, "prepare", side_effect=OSError("sync error")), \
                    patch.object(sync.os, "execv") as execute:
                sync.proxy(base, "/real/cargo", args)
                execute.assert_called_once_with("/real/cargo", ["/real/cargo", *args])
            record, = base.glob("*.json")
            self.assertIn("sync error", record.read_text())

    def test_match_every_test_including_baseline_and_reject_infrastructure_credit(self):
        for prefix in [["test"], ["nextest", "run"]]:
            argv = prefix + ["--verbose"]
            phase = dict(phase="Test", argv=[str(sync.PROXY), *argv])
            report = dict(outcomes=[dict(scenario="Baseline", phase_results=[dict(phase="Build"), phase]),
                                    dict(phase_results=[phase]), dict(phase_results=[dict(phase="Build")])])
            ok = dict(argv=argv, after=dict(pages=[102, 0, 0]), files=50)
            sync.audit(report, [ok, ok])
            for records in [[], [ok], [ok]*3, [ok, dict(ok, error="failure")],
                            [ok, dict(ok, after=dict(pages=[0, 0, 1]))], [ok, dict(ok, argv=["bad"])]]:
                with self.assertRaises(ValueError):
                    sync.audit(report, records)
            with self.assertRaises(ValueError):
                sync.audit(dict(outcomes=report["outcomes"][1:]), [ok])
            phase["argv"][0] = "cargo"
            with self.assertRaises(ValueError):
                sync.audit(report, [ok, ok])

    def test_launch_keeps_rustup_selection_and_cargo_proxy(self):
        with tempfile.TemporaryDirectory() as tmp, chdir(tmp), patch.dict(sync.os.environ, {"RUNNER_TEMP": tmp}), \
                patch.object(sync.subprocess, "run"), \
                patch.object(sync.subprocess, "check_output", return_value="/toolchain/bin/cargo\n") as which, \
                patch.object(sync.subprocess, "call", return_value=4) as run:
            for tool in ("cargo", "nextest"):
                args = ["cargo", "mutants", "--test-tool", tool, "--no-shuffle"]
                self.assertEqual(sync.launch(args), 4)
                self.assertEqual(run.call_args.args[0],
                                 ["rustup", "run", "1.100.0", "cargo-mutants", *args[1:]])
                which.assert_called_with(["rustup", "which", "--toolchain", "1.100.0", "cargo"], text=True)
                env = run.call_args.kwargs["env"]
                self.assertEqual(env["CARGO"], str(sync.PROXY))
                self.assertEqual(env["REAL_MUTATION_CARGO"], "/toolchain/bin/cargo")

    def test_mutation_only_dispatch_never_runs_comparisons(self):
        path = sync.PROXY.parents[2] / ".github/workflows/remediation-gate.yml"
        job = path.read_text().split("  probe-matched-controls:\n")[1].split("  probe-append-controls:\n")[0]
        self.assertIn("inputs.probe == 'matched-mutations'", job)
        self.assertIn("""inputs.probe == 'matched-mutations' && '["manual","nextest"]'""", job)
