import tempfile
import unittest
from pathlib import Path

import return_iai as probe


class ProbeTests(unittest.TestCase):
    def test_fixture(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "bench.rs"
            probe.driver(path)
            src = path.read_text()
            self.assertEqual(src.count("unsafe { begin_window() }"), 1)
            self.assertEqual(src.count("unsafe { end_window() }"), 1)
            self.assertLess(src.index("warm {"), src.index("unsafe { begin_window() }"))
            self.assertLess(src.index("unsafe { end_window() }"), src.index("rt.block_on(verify_postings"))
            self.assertIn("let n = 64u64", src)
            self.assertIn("rx.try_recv()", src)

    def test_measurement(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp)
            name = "fast-100-off"
            raw = p / (name + ".out")
            raw.write_text("events: Ir\ntotals: 123456\n")
            log = p / (name + ".log")
            valid = "checked fast 100 off\n==42== I   refs:      123,456\n"
            log.write_text(valid)
            self.assertEqual(probe.read_cell(p, name), 123456)
            for text in (valid * 2, valid.replace("off", "on"), valid.replace("456", "457"), ""):
                log.write_text(text)
                with self.assertRaises(ValueError):
                    probe.read_cell(p, name)
            log.write_text(valid)
            for text in ("events: Ir\ntotals: 0\n", "events: Ir\n", "events: Dr\ntotals: 123456\n"):
                raw.write_text(text)
                with self.assertRaises(ValueError):
                    probe.read_cell(p, name)

    def test_complete_report(self):
        import contextlib
        import io
        import json

        with tempfile.TemporaryDirectory() as tmp, contextlib.redirect_stdout(io.StringIO()) as output:
            root = Path(tmp)
            for side in ("base", "head"):
                folder = root / ("warm-" + side)
                folder.mkdir()
                counts = {}
                for mode, size, observer in probe.CELLS:
                    name = f"{mode}-{size}-{observer}"
                    (folder / (name + ".out")).write_text("events: Ir\ntotals: 1024\n")
                    (folder / (name + ".log")).write_text(
                        f"checked {mode} {size} {observer}\n==42== I   refs: 1,024\n")
                    counts[name] = 1024
                (folder / "instructions.json").write_text(json.dumps(counts))
            probe.report(root)
            self.assertEqual(output.getvalue().count(" | 1024 | 1024 |"), 8)
            counts.pop("fast-100-off")
            (folder / "instructions.json").write_text(json.dumps(counts))
            with self.assertRaises(ValueError):
                probe.report(root)

    def test_existing_probe_is_still_isolated(self):
        from test_paired_iai import ProbeTests as ExistingProbe
        existing = ExistingProbe().iai_job()
        self.assertNotIn("probe-return-iai:", existing)
        self.assertNotIn("return_iai.sh", existing)

    def test_manual_probe(self):
        workflow = (probe.REPO / ".github/workflows/remediation-gate.yml").read_text()
        self.assertIn("iai, return-iai,", workflow)
        job = workflow.split("  probe-return-iai:", 1)[1].split("\n  probe-", 1)[0]
        for required in ("inputs.probe == 'return-iai'", "timeout-minutes: 60",
                         "persist-credentials: false", "fetch-depth: 0", "if: always()",
                         "retention-days: 30", "test \"$REQUESTED\" = \"$GITHUB_SHA\"",
                         "test \"$BASE\" = " + probe.BASE, "test \"$PHASE\" = 2"):
            self.assertIn(required, job)
        self.assertLess(job.index("Error-Mode=any update"), job.index("install -y"))
        script = (probe.HERE / "return_iai.sh").read_text()
        self.assertIn("set -euo pipefail", script)
        self.assertLess(script.index("scripts/paired_iai.py"), script.index("return_iai.py warm"))

    def test_patch_identity(self):
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaises(ValueError):
                probe.verify_source(Path(tmp))


if __name__ == "__main__":
    unittest.main()
