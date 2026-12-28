import tempfile
import unittest
from unittest.mock import patch
import json
from pathlib import Path

import profile_lookup as probe


def sample(phase, thread=1):
    return f"""# callgrind format
thread: {thread}
desc: Trigger: Client Request: prkdb-{phase}
events: Ir
summary: 14
fn=outer
1 4
cfn=mi_malloc
calls=1 1
1 10
fn=mi_malloc
1 10
totals: 14
"""


class ProfileTests(unittest.TestCase):
    def test_workflow_pins_the_job_and_requires_evidence(self):
        workflow = (Path(__file__).resolve().parents[2] / ".github/workflows/remediation-gate.yml").read_text()
        self.assertIn("lookup-profile]", workflow)
        job = workflow.split("  probe-lookup-profile:\n")[1].split("  probe-wal-bench:")[0]
        for token in ("inputs.probe == 'lookup-profile'", 'test "$REF" = "$GITHUB_SHA"',
                      'test "$RESOLVED" = "$REF"', 'test "$PHASE" = 2',
                      'test "$(git rev-parse HEAD)" = "$REF"', "timeout-minutes: 45",
                      "persist-credentials: false", "if: always()", "if-no-files-found: error",
                      "retention-days: 30", "--features callgrind", "set -euo pipefail"):
            self.assertIn(token, job)
        self.assertNotIn("continue-on-error", job)
        self.assertLess(job.index("Error-Mode=any"), job.index("apt-get install"))

    def test_complete_capture_and_lost_reader(self):
        def simulate(root, binary, args):
            root.mkdir()
            if not args:
                for i in range(8):
                    for prefix in ("", "pin_"):
                        for phase in ("first", "repeat"):
                            label = f"{prefix}{phase}-{i}"
                            if lost and label == "first-0":
                                continue
                            (root / f"callgrind.{label}").write_text(sample(label, i+1))
                return "16 verified hits"
            n, count = map(int, args)
            data = ["start", "storage", "catalog"]
            if count == 1:
                if n:
                    data.extend(["first", "typed_hit"])
                if n > 1:
                    data.append("second")
                data.extend(["grown", "drop_catalog", "reopened", "reopened_lookup", "verified"])
            else:
                data.append("drop_catalog")
            data.append("drop_storage")
            for label in data[1:]:
                (root / f"callgrind.{label}").write_text(sample(label))
            return "\n".join(json.dumps(dict(phase=k, names=n, catalogs=count)) for k in data)

        for lost in (True, False):
            with tempfile.TemporaryDirectory() as tmp, patch.object(probe, "run", simulate), patch("builtins.print"):
                root = Path(tmp)
                if lost:
                    with self.assertRaises(ValueError):
                        probe.main(root, root)
                else:
                    probe.main(root, root)
                    self.assertEqual(len(list(root.glob("*/profiles.json"))), 6)

    def test_counts_exclusive_cost_only(self):
        row = probe.parse(sample("first"))
        self.assertEqual(row["instructions"], 14)
        self.assertEqual(row["allocator"], 10)

    def test_incomplete_or_wrong_event_rejected(self):
        for change in ("totals: 15", "", "totals: 0"):
            with self.assertRaises(ValueError):
                probe.parse(sample("first").replace("totals: 14", change))
        with self.assertRaises(ValueError):
            probe.parse(sample("first").replace("events: Ir", "events: Dr"))

    def test_distinguish_missing_duplicate_and_mixed_readers(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "callgrind.1").write_text(sample("first", 2))
            with self.assertRaises(ValueError):
                probe.collect(root, ["first", "repeat"])
            for phase, tid in [("first", 2), ("repeat", 3)]:
                (root / "callgrind.2").write_text(sample(phase, tid))
                with self.assertRaises(ValueError):
                    probe.collect(root, ["first", "repeat"])
            (root / "callgrind.2").write_text(sample("repeat", 2))
            self.assertEqual(len(probe.collect(root, ["first", "repeat"])), 2)


if __name__ == "__main__":
    unittest.main()
