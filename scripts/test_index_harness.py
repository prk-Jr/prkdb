"""The index and typed checks must complement the existing raw crash checks."""
from pathlib import Path
import unittest

import yaml

ROOT = Path(__file__).resolve().parents[1]


def jobs(name):
    path = ROOT / ".github" / "workflows" / f"{name}.yml"
    return yaml.safe_load(path.read_text())["jobs"]


class IndexHarness(unittest.TestCase):
    def check_commands(self, script, mode, offset=""):
        for profile in ("index --sut typed", "blocking --sut typed"):
            cmd = f"cargo xtask verify --profile {profile} --seeds 1000{offset} --mode {mode}"
            self.assertIn(cmd, script)

    def test_pre_push_and_pull_request(self):
        local = (ROOT / "scripts/pre-push-check.sh").read_text()
        steps = jobs("ci")["harness"]["steps"]
        ci = "\n".join(s.get("run", "") for s in steps if not s.get("continue-on-error"))
        for mode in ("durable", "fast"):
            for script in (ci, local):
                self.assertIn(f"cargo xtask verify --profile blocking --seeds 200 --mode {mode}", script)
                self.check_commands(script, mode)

    def test_phase_shards(self):
        gate = jobs("remediation-gate")
        for name, mode in (("harness", "durable"), ("harness-fast", "fast")):
            job = gate[name]
            self.assertEqual(job["strategy"]["matrix"]["shard"], list(range(10)))
            steps = [s for s in job["steps"] if "--profile index" in s.get("run", "")]
            self.assertEqual(len(steps), 1)
            step = steps[0]
            self.assertFalse(step.get("continue-on-error", False))
            self.assertIn("inputs.phase", step["if"])
            self.assertIn("set -eo pipefail", step["run"])
            self.assertIn("seed_offset=$(( ${{ matrix.shard }} * 1000 ))", step["run"])
            self.check_commands(step["run"], mode, ' --seed-offset "$seed_offset"')
