"""Exercise the manual shutdown probe with a disposable source tree."""
import hashlib
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

import yaml

ROOT = Path(__file__).resolve().parents[1]
SOURCE = "19bb7b87e164309bc082384e566d6e6aa41443cb"
PATCH = "scripts/testdata/close_trace/shutdown.patch"
WORKFLOW = ".github/workflows/remediation-gate.yml"
PROBE = "shutdown-trace"


class ShutdownWorkflow(unittest.TestCase):
    def setUp(self):
        self.flow = yaml.load((ROOT / WORKFLOW).read_text(), Loader=yaml.BaseLoader)
        self.assertIn(PROBE, self.flow["on"]["workflow_dispatch"]["inputs"]["probe"]["options"])
        self.job = self.flow["jobs"]["probe-shutdown-trace"]
        self.steps = self.job["steps"]

    def test_scope_and_capture(self):
        self.assertEqual(self.job["if"], "${{ inputs.probe == 'shutdown-trace' }}")
        self.assertEqual(self.job["timeout-minutes"], "45")
        self.assertEqual(self.job["env"]["SOURCE"], SOURCE)
        self.assertEqual(self.job["env"]["PATCH_SHA256"], hashlib.sha256((ROOT / PATCH).read_bytes()).hexdigest())
        upload = self.steps[-1]
        self.assertEqual(upload["if"], "always()")
        self.assertEqual(upload["uses"], "actions/upload-artifact@v4")
        self.assertEqual(upload["with"]["retention-days"], "30")
        self.assertEqual(upload["with"]["if-no-files-found"], "error")
        self.assertEqual(upload["with"]["path"], "${{ runner.temp }}/shutdown-evidence")
        self.assertEqual(self.flow["permissions"], {"contents": "read"})
        for name, job in self.flow["jobs"].items():
            if name != "probe-shutdown-trace":
                self.assertNotIn(PROBE, str(job))

    def test_reject_wrong_ref_attempt_phase_and_patch(self):
        step = next(s for s in self.steps if s.get("name") == "Check source and apply trace")
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)
            def git(*args):
                return subprocess.check_output(["git", *args], cwd=path, text=True).strip()
            git("init", "-q")
            (path / "example").write_text("before\n")
            git("add", "example")
            git("-c", "commit.gpgsign=false", "-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid", "commit", "-qm", "source")
            source = git("rev-parse", "HEAD")
            patch = path / PATCH
            patch.parent.mkdir(parents=True)
            patch.write_text("--- a/example\n+++ b/example\n@@ -1 +1 @@\n-before\n+after\n")
            git("add", PATCH)
            git("-c", "commit.gpgsign=false", "-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid", "commit", "-qm", "trace")
            head = git("rev-parse", "HEAD")
            env = dict(os.environ, SOURCE=source, GITHUB_SHA=head, REF=head, PHASE="2", BASE_REF="",
                       GITHUB_RUN_ATTEMPT="1", RUNNER_TEMP=tmp, PATCH_SHA256=hashlib.sha256(patch.read_bytes()).hexdigest())
            for fault in ({"REF":source}, {"PHASE":"1"}, {"BASE_REF":head}, {"GITHUB_RUN_ATTEMPT":"2"},
                          {"PATCH_SHA256":"0"*64}, {"GITHUB_SHA":source}, {}):
                run = subprocess.run(["bash", "-eo", "pipefail", "-c", step["run"]], cwd=tmp,
                                     capture_output=True, env={**env, **fault})
                self.assertEqual(run.returncode == 0, not fault, (fault, run.stderr))
                self.assertEqual((path / "example").read_text(), "before\n" if fault else "after\n")

    def test_no_retry_no_missing_evidence_or_hidden_failure(self):
        step = next(s for s in self.steps if s.get("name") == "Run unmutated suite once")
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "shutdown-evidence"
            path.mkdir()
            for status, count in [(0, 0), (0, 2), (1, 1), (0, 1)]:
                stub = """
                cargo() {
                  echo "$*" >> "$RUNNER_TEMP/calls"
                  for ((i=0; i<COUNT; i++)); do echo 'Shutdown timeline [Step { label: "writer joined" }]'; done
                  return "$STATUS"
                }
                """
                calls = Path(tmp) / "calls"
                calls.write_text("")
                run = subprocess.run(["bash", "-eo", "pipefail", "-c", stub + step["run"]],
                                     env=dict(os.environ, RUNNER_TEMP=tmp, COUNT=str(count), STATUS=str(status)),
                                     capture_output=True)
                self.assertEqual(run.returncode == 0, status == 0 and count == 1, run.stderr)
                self.assertEqual(calls.read_text().splitlines(), [
                    "nextest run --verbose --package=prkdb@0.6.0 --features=prkdb/chaos --package=prkdb --retries 0 --success-output immediate --failure-output immediate"])
                self.assertEqual((path / "suite.log").read_text().count("Shutdown timeline"), count)
