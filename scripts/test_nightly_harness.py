"""Check the nightly matrix against the original serial runs (requires PyYAML)."""

import itertools
from pathlib import Path
import shlex
import unittest

import yaml


class NightlyHarness(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        workflow = Path(__file__).resolve().parents[1] / ".github/workflows/ci.yml"
        cls.job = yaml.safe_load(workflow.read_text())["jobs"]["nightly-harness"]

    def test_independent_blocking_runs(self):
        self.assertEqual(self.job["timeout-minutes"], 40)
        self.assertFalse(self.job.get("continue-on-error", False))
        self.assertIs(self.job["strategy"]["fail-fast"], False)
        self.assertEqual(
            self.job["if"],
            "github.event_name == 'schedule' || github.event_name == 'workflow_dispatch'",
        )

    def test_exact_seed_coverage(self):
        matrix = self.job["strategy"]["matrix"]
        self.assertEqual(set(matrix), {"mode", "offset"})
        commands = [s for s in self.job["steps"] if "--profile blocking" in s.get("run", "")]
        self.assertEqual(len(commands), 1)
        step = commands[0]
        self.assertFalse(step.get("continue-on-error", False))
        self.assertNotIn("if", step)
        seeds = {"durable": [], "fast": []}
        for mode, offset in itertools.product(matrix["mode"], matrix["offset"]):
            command = step["run"].replace("${{ matrix.mode }}", mode)
            command = command.replace("${{ matrix.offset }}", str(offset))
            args = shlex.split(command)
            self.assertEqual(args[:5], ["cargo", "xtask", "verify", "--profile", "blocking"])
            self.assertEqual(len(args), 11)
            options = dict(zip(args[5::2], args[6::2]))
            start = int(options["--seed-offset"])
            seeds[options["--mode"]].extend(range(start, start + int(options["--seeds"])))
        for values in seeds.values():
            self.assertEqual(sorted(values), list(range(20_000)))

    def test_discovery_once_per_mode(self):
        step, = [s for s in self.job["steps"] if s.get("id") == "discovery"]
        self.assertIs(step["continue-on-error"], True)
        self.assertEqual(step["if"], "matrix.offset == 0")
        self.assertEqual(
            step["run"].strip(),
            "cargo xtask verify --profile discovery --seeds 2000 --mode ${{ matrix.mode }}",
        )
        self.assertEqual(self.job["strategy"]["matrix"]["offset"].count(0), 1)


if __name__ == "__main__":
    unittest.main()
