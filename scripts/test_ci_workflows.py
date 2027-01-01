"""Contract checks for CI entry points, shared measurements and compiler selection.

Run with Python >=3.11 and PyYAML 6.0.3. These inspect YAML structure and
execute the required status script's outcome table. Actionlint and hosted
Actions separately validate Actions execution semantics.
"""
import os
import pathlib
import subprocess
import tomllib
import unittest

import yaml

ROOT = pathlib.Path(__file__).resolve().parents[1]


def workflow(name):
    # BaseLoader keeps the YAML key `on` as text rather than YAML 1.1 boolean True.
    path = ROOT / ".github/workflows" / name
    assert path.is_file(), f"Missing workflow entry point: {name}"
    return yaml.load(path.read_text(), Loader=yaml.BaseLoader)


class WorkflowContracts(unittest.TestCase):
    def test_single_wal_benchmark_entry_point(self):
        jobs = workflow("benchmarks.yml")["jobs"]
        commands = "\n".join(step.get("run", "") for job in jobs.values() for step in job.get("steps", []))
        self.assertTrue((ROOT / "crates/prkdb/examples/throughput_bench.rs").is_file())
        self.assertIn("--example throughput_bench", commands)
        self.assertIn("examples/throughput_bench 10000000 --producer-only", commands)
        self.assertNotRegex(commands, r"(comprehensive|partitioned)_bench")
        self.assertIn("is empty: throughput_bench", commands)

    def test_local_and_ordinary_ci_compilers_agree(self):
        pin = tomllib.loads((ROOT / "rust-toolchain.toml").read_text())["toolchain"]["channel"]
        self.assertEqual(pin, "1.100.0")
        self.assertEqual(tomllib.loads((ROOT / "Cargo.toml").read_text())["workspace"]["package"]["rust-version"], pin)
        for path in (ROOT / ".github/workflows").glob("*.yml"):
            for job in workflow(path.name)["jobs"].values():
                for step in job.get("steps", []):
                    action = step.get("uses", "")
                    if action.startswith("dtolnay/rust-toolchain@"):
                        self.assertIn(action.split("@", 1)[1], (pin, "nightly"), path.name)

    def test_performance_setup_requires_callgrind_and_runtime_clang(self):
        jobs = workflow("perf-gate.yml")["jobs"]
        for name in ("same-harness", "phase-two"):
            job = jobs[name]
            self.assertEqual(job["runs-on"], "ubuntu-24.04")
            steps = job["steps"]
            install, = [step for step in steps if step.get("name") == "Install Valgrind"]
            setup = install["run"]
            before = "\n".join(s.get("run", "") for s in steps[:steps.index(install)])
            self.assertIn("sudo apt-get update", before)
            self.assertIn("sudo apt-get install -y --no-install-recommends valgrind libclang1-18", setup)
            self.assertNotIn("libclang-dev", setup)
            # Simulate missing tools as well as a working image. A later
            # successful probe must never hide a failed install.
            for failure in ("sudo", "valgrind", "python3", ""):
                stubs = """
                sudo() { [[ $FAILURE != sudo ]]; }
                valgrind() { [[ $* == '--tool=callgrind --callgrind-out-file=/dev/null /usr/bin/true' && $FAILURE != valgrind ]]; }
                python3() { [[ $FAILURE != python3 ]]; }
                """
                result = subprocess.run(["bash", "-eo", "pipefail", "-c", stubs + setup],
                                        env=dict(os.environ, FAILURE=failure))
                self.assertEqual(result.returncode == 0, not failure, (name, failure))
        commands = "\n".join(s.get("run", "") for s in jobs["same-harness"]["steps"])
        self.assertIn("assert elapsed <= 240,", commands)
        self.assertEqual(jobs["same-harness"]["timeout-minutes"], "45")

    def test_required_performance_context_needs_both_measurements(self):
        jobs = workflow("perf-gate.yml")["jobs"]
        gate = jobs["instruction-count-gate"]
        self.assertEqual(gate["name"], "Instruction-count regression gate")
        self.assertEqual(set(gate["needs"]), {"phase-two", "same-harness"})
        self.assertEqual(gate["if"], "always()")
        step, = gate["steps"]
        self.assertEqual(step["env"], {"PHASE_TWO": "${{ needs.phase-two.result }}",
                                        "PAIRED": "${{ needs.same-harness.result }}"})
        for side in step["env"]:
            for outcome in ("success", "failure", "cancelled", "skipped", ""):
                env = dict(os.environ, PHASE_TWO="success", PAIRED="success")
                env[side] = outcome
                result = subprocess.run(["bash", "-eo", "pipefail", "-c", step["run"]], env=env)
                self.assertEqual(result.returncode == 0, outcome == "success")
        for job, check in (("phase-two", "perf_gate_deltas.py floors"),
                           ("same-harness", "perf_measurement_run.py")):
            commands = "\n".join(s.get("run", "") for s in jobs[job]["steps"])
            self.assertIn(check, commands)
            self.assertIn("perf_gate_deltas.py justify ", commands)

    def test_forward_looking_nightly_check_remains(self):
        actions = [s.get("uses", "") for s in workflow("ci.yml")["jobs"]["nightly-check"]["steps"]]
        self.assertIn("dtolnay/rust-toolchain@nightly", actions)

    def test_scheduled_chaos_retains_prerequisites(self):
        ci = workflow("ci.yml")
        self.assertIn("schedule", ci["on"])
        chaos = ci["jobs"]["chaos-tests"]
        self.assertNotIn("if", chaos, "chaos must run after successful prerequisites on every CI event")
        self.assertEqual(chaos["needs"], ["check", "test"])
        self.assertEqual(chaos["uses"], "./.github/workflows/chaos-tests.yml")

    def test_chaos_workflow_has_direct_default_branch_triggers_for_badge(self):
        chaos = workflow("chaos-tests.yml")
        self.assertTrue({"push", "schedule", "workflow_call", "workflow_dispatch"} <= chaos["on"].keys())
        self.assertIn("main", chaos["on"]["push"]["branches"])
        self.assertNotEqual(chaos["on"]["schedule"], workflow("ci.yml")["on"]["schedule"])
        self.assertEqual(chaos["permissions"], {"contents": "read"})
        self.assertNotEqual(chaos["concurrency"]["group"], workflow("ci.yml")["concurrency"]["group"])

    def test_benchmark_has_independent_scheduled_and_manual_entrypoints(self):
        bench = workflow("benchmarks.yml")
        self.assertTrue({"schedule", "workflow_dispatch", "workflow_call"} <= bench["on"].keys())
        self.assertNotEqual(bench["on"]["schedule"], workflow("ci.yml")["on"]["schedule"])
        self.assertEqual(bench["permissions"], {"contents": "read"})
        self.assertNotEqual(bench["concurrency"]["group"], workflow("ci.yml")["concurrency"]["group"])
        self.assertNotIn("if", bench["jobs"]["benchmark"])
        self.assertEqual(set(bench["jobs"]), {"benchmark"}, "scheduled measurements must not launch the mutation sweep")

    def test_push_and_pr_share_the_same_benchmark(self):
        caller = workflow("ci.yml")["jobs"]["benchmark"]
        self.assertEqual(caller["uses"], "./.github/workflows/benchmarks.yml")
        self.assertEqual(caller["if"], "github.event_name == 'push' || github.event_name == 'pull_request'")
        self.assertNotIn("steps", caller)

    def test_required_benchmark_context_tracks_shared_measurements(self):
        jobs = workflow("ci.yml")["jobs"]
        required = "📊 Benchmarks: Local PrkDB + Kafka Reference"
        caller = jobs["benchmark"]
        self.assertEqual(caller["name"], "Benchmark measurements")
        gate = jobs["benchmark-status"]
        self.assertEqual(gate["name"], required)
        self.assertEqual(gate["needs"], ["benchmark"])
        self.assertEqual(gate["if"], "always() && (github.event_name == 'push' || github.event_name == 'pull_request')")
        self.assertNotIn("uses", gate, "required context must be an ordinary job without reusable-name prefixes")
        self.assertEqual([job["name"] for job in jobs.values() if job.get("name") == required], [required])
        step, = gate["steps"]
        self.assertEqual(step["env"], {"BENCHMARK_RESULT": "${{ needs.benchmark.result }}"})
        self.assertEqual(step["shell"], "bash")

    def test_required_benchmark_status_only_succeeds_for_successful_measurement(self):
        gate = workflow("ci.yml")["jobs"]["benchmark-status"]
        step, = gate["steps"]
        for result in ("success", "failure", "cancelled", "skipped", "", "unexpected"):
            with self.subTest(result=result):
                process = subprocess.run(["bash", "--noprofile", "--norc", "-e", "-o", "pipefail", "-c", step["run"]],
                                         env=dict(os.environ, BENCHMARK_RESULT=result),
                                         capture_output=True, text=True)
                self.assertEqual(process.returncode == 0, result == "success", process.stdout + process.stderr)

    def test_measurement_provenance_is_retained_with_results(self):
        steps = workflow("benchmarks.yml")["jobs"]["benchmark"]["steps"]
        runs = "\n".join(step.get("run", "") for step in steps)
        self.assertIn("rustc -Vv", runs)
        self.assertIn("GITHUB_EVENT_NAME", runs)
        self.assertIn("GITHUB_SHA", runs)
        self.assertIn("benchmark_results/provenance.txt", runs)
        uploads = [step for step in steps if step.get("uses", "").startswith("actions/upload-artifact@")]
        self.assertTrue(any(step["with"]["path"] == "benchmark_results/" for step in uploads))


if __name__ == "__main__":
    unittest.main()
