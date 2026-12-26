"""Local contracts for the PR mutation workflow."""
import json
import os
import pathlib
import sys
import unittest
from unittest.mock import patch

import yaml
import mutation_matrix as matrix


class MatrixTests(unittest.TestCase):
    def test_shard_counts(self):
        for n, expected in [(0,1),(1,1),(12,1),(13,2),(2836,237),(2849,238),(3072,256),(3073,256)]:
            plan = matrix.plan([str(i) for i in range(n)])
            self.assertEqual(plan["shard"], list(range(expected)))
            self.assertEqual(plan["total"], [expected])
            self.assertEqual(json.loads(json.dumps(plan)), plan)

    def test_order_or_size_change_stops_execution(self):
        inv = ["a", "b"]
        token = matrix.plan(inv)["digest"][0]
        matrix.verify(inv, token, 0, 1)
        for rows, index, total in [(["b","a"],0,1),(["a"],0,1),(inv,-1,1),(inv,1,1),(inv,0,2)]:
            with self.assertRaises(ValueError):
                matrix.verify(rows, token, index, total)

    def test_empty_diff_fails_before_discovery(self):
        with patch("mutation_matrix.subprocess.check_output", return_value=b""):
            with self.assertRaises(ValueError):
                matrix.diff("a"*40)

    def test_failure_propagates_and_drift_never_launches(self):
        env = {"SHARD": "1", "TOTAL": "2", "BASE_SHA": "a"*40}
        rows = [str(x) for x in range(13)]
        env["DIGEST"] = matrix.plan(rows)["digest"][0]
        with patch.dict(os.environ, env), patch.object(sys, "argv", ["matrix", "run"]), \
                patch.object(matrix, "diff", return_value=b"nonempty"), \
                patch.object(matrix.subprocess, "check_output", return_value="\n".join(rows)) as listing, \
                patch.object(matrix.subprocess, "call", return_value=2) as execute:
            self.assertEqual(matrix.main(), 2)
            cmd = execute.call_args.args[0]
            self.assertEqual(cmd[:-2], listing.call_args.args[0][:-1])
            self.assertEqual(cmd[-2:], ["--shard", "1/2"])
            listing.return_value = "changed"
            with self.assertRaises(ValueError):
                matrix.main()
            execute.assert_called_once()

    def test_contract(self):
        path = pathlib.Path(__file__).resolve().parents[1]/".github/workflows/ci.yml"
        jobs = yaml.load(path.read_text(),Loader=yaml.BaseLoader)["jobs"]
        job = jobs["mutants-diff"]
        self.assertEqual(job["timeout-minutes"],"45")
        self.assertEqual(job["strategy"]["max-parallel"],"4")
        self.assertEqual(job["strategy"]["fail-fast"],"false")
        self.assertIn("needs.mutants-plan.outputs.matrix",job["strategy"]["matrix"])
        self.assertEqual(set(jobs["mutants-diff-result"]["needs"]),{"mutants-plan","mutants-diff"})
        for job_id in ["mutants-plan","mutants-diff"]:
            steps = jobs[job_id]["steps"]
            self.assertTrue(any(s.get("with",{}).get("tool")=="cargo-mutants@27.1.0" for s in steps))
            self.assertTrue(any("scripts/mutation_matrix.py" in s.get("run","") for s in steps))
        args = matrix.command()
        self.assertIn("--no-shuffle",args)
        self.assertEqual(args[args.index("--timeout")+1],"300")
        self.assertEqual(args[args.index("--jobs")+1],"2")
        self.assertEqual(args[args.index("--test-tool")+1],"nextest")
        self.assertIn("--cargo-arg=--package=prkdb",args)
        self.assertIn("prkdb/chaos",args)
        for flag in ["--package","--test-package"]:
            self.assertEqual([args[i+1] for i,v in enumerate(args) if v==flag],["prkdb","prkdb-cli","prkdb-types","prkdb-core"])
