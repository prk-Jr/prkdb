"""Local contracts for the PR mutation workflow."""
import json
import os
import pathlib
import re
import sys
import tempfile
import unittest
from unittest.mock import patch

import yaml
import mutation_matrix as matrix


class MatrixTests(unittest.TestCase):
    def test_cargo_compaction_workloads_follow_nextest_isolation(self):
        repo = pathlib.Path(__file__).resolve().parents[1]
        config = (repo / ".config/nextest.toml").read_text()
        group = config.split("binary(compaction_test) & (", 1)[1].split('"""', 1)[0]
        exclusive = set(re.findall(r"test\(/\^(\w+)\$/\)", group))
        self.assertEqual(exclusive, {name.split()[-1] for name in
                                     (matrix.SHUTDOWN, matrix.RENAME, matrix.WRITERS)})
        source = (repo / "crates/prkdb/tests/compaction_test.rs").read_text()
        tests = dict(re.findall(r"^#\[tokio::test.*\]\nasync fn (\w+)\(\) \{\n +([^\n]+)",
                                source, re.MULTILINE))
        self.assertEqual(len(tests), source.count("#[tokio::test"))
        self.assertTrue(exclusive < tests.keys())
        for name, first_line in tests.items():
            access = "write" if name in exclusive else "read"
            self.assertEqual(first_line, f"let _workload = WORKLOADS.{access}().await;", name)

        helper = (repo / "crates/prkdb/tests/helpers/close_trace.rs").read_text()
        sync = source + helper
        guards = re.findall(r"#\[test\]\n *fn \w+\(\) \{\n +([^\n]+)", sync)
        self.assertEqual(len(guards), sync.count("#[test]"))
        for first_line in guards:
            self.assertEqual(first_line, "let _workload = crate::WORKLOADS.blocking_read();")

    def test_batch_duplicate_guards_match_exact_mutation_pins(self):
        root = pathlib.Path(__file__).resolve().parents[1]
        source = root / "crates/prkdb-core/src/wal/batch.rs"
        lines = source.read_text().splitlines()
        rules = (root / ".cargo/mutants.toml").read_text().splitlines()
        for ops, function in (("ops", "decode_ops"), ("self.ops", "Batch::encode")):
            with self.subTest(function=function):
                guard = f"if {ops}.len() > 1 {{"
                [line] = [i for i, text in enumerate(lines) if text.strip() == guard]
                self.assertEqual(lines[line + 1].strip(), f"check_event_indices(&{ops})?;")
                column = lines[line].index(">") + 1
                pin = (rf"^crates/prkdb-core/src/wal/batch\.rs:{line + 1}:{column}: "
                       rf"replace > with >= in {function}$")
                self.assertTrue(any(rule.strip() == f"'{pin}'," for rule in rules), pin)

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
        steps = job["steps"]
        index = next(i for i, step in enumerate(steps)
                     if "scripts/mutation_matrix.py run" in step.get("run", ""))
        script = steps[index]["run"]
        self.assertIn("Shutdown-only catch needs review:", script)
        self.assertIn("set -o pipefail", script)
        self.assertIn("exit $status", script)
        self.assertTrue(any(step.get("uses", "").startswith("actions/upload-artifact@")
                            and step.get("if") == "always()"
                            and step["with"]["path"] == "mutants.out/"
                            for step in steps[index+1:]))
        args = matrix.command()
        self.assertIn("--no-shuffle",args)
        self.assertEqual(args[args.index("--timeout")+1],"300")
        # A second worker would share the disk with the timed compaction tests.
        self.assertEqual(args[args.index("--jobs")+1],"1")
        self.assertEqual(args[args.index("--test-tool")+1],"nextest")
        self.assertIn("--cargo-arg=--package=prkdb",args)
        self.assertIn("prkdb/chaos",args)
        for flag in ["--package","--test-package"]:
            self.assertEqual([args[i+1] for i,v in enumerate(args) if v==flag],["prkdb","prkdb-cli","prkdb-types","prkdb-core"])


class CatchReviewTests(unittest.TestCase):
    shutdown = ("prkdb::compaction_test "
                "dropping_the_adapter_stops_a_background_run_and_frees_the_directory")
    failed = f"\x1b[31;1m FAIL\x1b[0m [   4.1s] ( 5/12) {shutdown}\n"
    elapsed = "    drop during a background run returned in 236.326786ms, I/O (...) []\n"

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = pathlib.Path(tmp.name)
        (self.root / "log").mkdir()

    def review(self, *logs, cargo=False):
        outcomes = [{"summary": "Success", "scenario": "Baseline"},
                    {"summary": "Unviable"}]
        for index, log in enumerate(logs):
            path = f"log/{index}.log"
            (self.root / path).write_text(log)
            outcomes.append({"summary": "CaughtMutant", "log_path": path,
                             "scenario": {"Mutant": {"name": f"case {index}"}}})
        (self.root / "outcomes.json").write_text(json.dumps({
            "caught": len(logs), "outcomes": outcomes,
        }))
        return [name for name, _ in matrix.timing_only_catches(self.root, cargo=cargo)]

    def test_cargo_detects_only_timing_failures(self):
        def failed(name):
            return f"test {name.split()[-1]} ... FAILED\n"

        drop = failed(matrix.SHUTDOWN) + self.elapsed
        rename = (failed(matrix.RENAME) +
                  "thread 'a_stop_during_the_renames_keeps_the_renamed_prefix' (22) "
                  "panicked at crates/prkdb/tests/compaction_test.rs:1155:9:\n201ms\n")
        writers = (failed(matrix.WRITERS) +
                   "Durable: p99 put latency went from 2.293801ms to 100.019387ms while compacting\n")
        self.assertEqual(self.review(drop, rename, writers, drop + rename,
                                     drop + failed("other"), drop.replace("236.326786", "199"),
                                     rename.replace("201ms", "wrong prefix"),
                                     failed("unrelated") + self.elapsed, cargo=True),
                         ["case 0", "case 1", "case 2", "case 3"])

    def test_cargo_shutdown_panic_cannot_explain_a_wrong_renamed_prefix(self):
        shutdown = matrix.SHUTDOWN.split()[-1]
        rename = matrix.RENAME.split()[-1]
        failures = f"test {shutdown} ... FAILED\ntest {rename} ... FAILED\n"
        panic = "panicked at crates/prkdb/tests/compaction_test.rs:892:5:\n"
        drop = self.elapsed + f"thread '{shutdown}' (53225) " + panic + "236.326786ms\n"
        prefix = f"thread '{rename}' (53226) " + panic + "wrong prefix\n"
        self.assertEqual(self.review(failures + drop + prefix, failures + prefix + drop,
                                     failures + drop + prefix.replace("wrong prefix", "201ms"),
                                     cargo=True), ["case 2"])

    def test_cargo_rejects_unrecognized_output(self):
        with self.assertRaises(ValueError):
            self.review(self.failed + self.elapsed, cargo=True)
        with self.assertRaises(ValueError):
            self.review("test result: FAILED. 1 failed\n", cargo=True)
        with self.assertRaises(ValueError):
            self.review("test foo ... FAILED\n")

    def test_manual_job_reviews_success_before_always_uploading(self):
        path = pathlib.Path(__file__).resolve().parents[1] / ".github/workflows/ci.yml"
        job = yaml.load(path.read_text(), Loader=yaml.BaseLoader)["jobs"]["mutants"]
        steps = job["steps"]
        run = next(i for i, s in enumerate(steps) if "cargo mutants --no-shuffle" in s.get("run", ""))
        self.assertEqual(steps[run + 1]["run"], "python3 scripts/mutation_matrix.py review-cargo")
        self.assertEqual(steps[run + 2]["if"], "always()")
        self.assertEqual(steps[run + 2]["with"]["path"], "mutants.out/")
        self.assertEqual(job["timeout-minutes"], "90")
        self.assertEqual(job["strategy"]["max-parallel"], "4")

    def test_review_cargo_fails_on_ambiguous_catch(self):
        with patch.object(sys, "argv", ["matrix", "review-cargo"]), \
                patch.object(matrix, "timing_only_catches", return_value=[("case", self.shutdown)]) as audit:
            self.assertEqual(matrix.main(), 1)
            audit.assert_called_once_with(pathlib.Path("mutants.out"), cargo=True)
            audit.return_value = []
            self.assertEqual(matrix.main(), 0)

    def test_repeated_failure_summary_is_one_test(self):
        log = self.failed + self.elapsed + self.failed
        self.assertEqual(self.review(log, log.replace("236.326786ms", "1.3s"),
                                     log.replace("236.326786ms", "200ms")),
                         ["case 0", "case 1", "case 2"])

    def test_other_failure_or_successful_drop_is_not_a_timing_only_catch(self):
        other = self.failed.replace(self.shutdown, "prkdb raft::node::tests::example")
        self.assertEqual(self.review(other, self.failed + self.elapsed + other,
                                     self.failed + self.elapsed.replace("236.326786ms", "199.99ms"),
                                     self.elapsed + other, self.failed), [])

    def test_nextest_reviews_all_timing_failures_together(self):
        shutdown = self.failed + self.elapsed
        writers = self.failed.replace(self.shutdown, matrix.WRITERS)
        latency = "Fast: p99 put latency went from 1ms to 90ms while compacting\n"
        both = shutdown + writers + latency
        other = self.failed.replace(self.shutdown, "prkdb::compaction_test wrong_data")
        self.assertEqual(self.review(both, writers + latency + shutdown,
                                     both + other, shutdown + writers + "no segments rewritten\n"),
                         ["case 0", "case 1"])

    def test_rename_requires_the_duration_panic_not_just_a_late_trace(self):
        test = "a_stop_during_the_renames_keeps_the_renamed_prefix"
        fail = self.failed.replace(self.shutdown, "prkdb::compaction_test " + test)
        panic = f"thread '{test}' panicked at crates/prkdb/tests/compaction_test.rs:1160:5:\n"
        log = fail + "compaction stop total=335ms hook released at=300ms\n" + panic
        self.assertEqual(self.review(log + "\x1b[31;1m200ms\x1b[0m\n" + fail,
                                     log + "1.02s\n", log + "199.99ms\n",
                                     log + "cleanup outlived the blocking hook\n",
                                     fail + "300ms\n", log + "335ms\n" + self.failed),
                         ["case 0", "case 1"])

    def test_writer_requires_the_latency_assertion_and_no_other_failure(self):
        fail = self.failed.replace(self.shutdown,
                                   "prkdb::compaction_test compaction_does_not_stall_writers")
        msg = "Durable: p99 put latency went from 1.737774ms to 92.536433ms while compacting\n"
        self.assertEqual(self.review(fail + msg, fail + msg.replace("Durable", "Fast"),
                                     fail + msg + self.failed, fail + "no segments rewritten\n",
                                     self.failed + msg), ["case 0", "case 1"])

    def test_missing_catch_log_is_an_error(self):
        self.review(self.failed + self.elapsed)
        (self.root / "log/0.log").unlink()
        with self.assertRaises(FileNotFoundError):
            matrix.timing_only_catches(self.root)

    def test_empty_and_incomplete_evidence(self):
        self.assertEqual(self.review(), [])
        with self.assertRaisesRegex(ValueError, "No nextest failure"):
            self.review(self.elapsed)
        report = self.root / "outcomes.json"
        data = json.loads(report.read_text())
        data["outcomes"][-1]["log_path"] = "../outside.log"
        report.write_text(json.dumps(data))
        with self.assertRaisesRegex(ValueError, "Unexpected mutation log path"):
            matrix.timing_only_catches(self.root)
        data["caught"] += 1
        report.write_text(json.dumps(data))
        with self.assertRaisesRegex(ValueError, "Incomplete"):
            matrix.timing_only_catches(self.root)

    def test_successful_shard_needs_review_for_timing_only_catch(self):
        rows = ["example"]
        env = {"SHARD": "0", "TOTAL": "1", "BASE_SHA": "a"*40,
               "DIGEST": matrix.plan(rows)["digest"][0]}
        with patch.dict(os.environ, env), patch.object(sys, "argv", ["matrix", "run"]), \
                patch.object(matrix, "diff", return_value=b"diff"), \
                patch.object(matrix.subprocess, "check_output", return_value="example\n"), \
                patch.object(matrix.subprocess, "call", return_value=0) as execute, \
                patch.object(matrix, "timing_only_catches", return_value=[("example", self.shutdown)]) as audit:
            self.assertNotEqual(matrix.main(), 0)
            execute.assert_called_once()
            audit.return_value = []
            self.assertEqual(matrix.main(), 0)
            execute.return_value = 4
            self.assertEqual(matrix.main(), 4)
            self.assertEqual(audit.call_count, 2)


class SyncContract(unittest.TestCase):
    def test_both_workflows_and_unchanged_inventory(self):
        workflow = pathlib.Path(__file__).resolve().parents[1] / ".github/workflows/ci.yml"
        jobs = yaml.load(workflow.read_text(), Loader=yaml.BaseLoader)["jobs"]
        manual = next(step for step in jobs["mutants"]["steps"]
                      if "cargo mutants --no-shuffle" in step.get("run", ""))
        self.assertIn("mutation_sync.py launch cargo mutants --no-shuffle --timeout 600", manual["run"])
        pr = next(step for step in jobs["mutants-diff"]["steps"]
                  if "scripts/mutation_matrix.py run" in step.get("run", ""))
        self.assertEqual(pr["env"]["MUTATION_BUILD_SYNC"], "1")
        env = dict(SHARD="0", TOTAL="1", BASE_SHA="a"*40,
                   DIGEST=matrix.plan(["a"])["digest"][0], MUTATION_BUILD_SYNC="1")
        with patch.dict(os.environ, env), patch.object(sys, "argv", ["matrix", "run"]), \
                patch.object(matrix, "diff", return_value=b"diff"), \
                patch.object(matrix.subprocess, "check_output", return_value="a\n") as listing, \
                patch.object(matrix.subprocess, "call", return_value=7) as execute:
            self.assertEqual(matrix.main(), 7)
            cmd = execute.call_args.args[0]
            self.assertEqual(cmd[:3], [sys.executable, "scripts/append_controls/mutation_sync.py", "launch"])
            self.assertEqual(cmd[3:], listing.call_args.args[0][:-1] + ["--shard", "0/1"])
