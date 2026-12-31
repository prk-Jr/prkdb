import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

import check
import build_sync as runner


class BuildSync(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.base = Path(temp.name).resolve()
        self.root = self.base / "compaction-build"
        self.exe = self.root / "debug/build/prkdb/0123456789abcdef/out/compaction_test-0123456789abcdef"
        self.exe.parent.mkdir(parents=True)
        self.exe.write_bytes(b"binary")
        self.argv = [str(self.exe), "--nocapture"]

    def test_only_pending_build_files_once_per_inode(self):
        os.link(self.exe, self.root / "alias")
        other = self.base / "outside"
        other.write_bytes(b"other")
        (self.root / "link").symlink_to(other)
        (self.root / "dirlink").symlink_to(self.base, target_is_directory=True)
        (self.root / "clean").write_bytes(b"clean")
        os.mkfifo(self.root / "pipe")
        for state in [(1, 1, 0), (1, 0, 1)]:
            synced = []

            def pages(fd):
                data = os.pread(fd, 12, 0)
                self.assertIn(data, [b"binary", b"clean"])
                return state if data == b"binary" and not synced else (1, 0, 0)

            report = {}
            runner.drain(self.root, pages, lambda fd: synced.append(os.pread(fd, 12, 0)), report)
            self.assertEqual(synced, [b"binary"])
            self.assertEqual(report["files"], 2)
            self.assertEqual(report["before"]["pages"], [2, *state[1:]])
            self.assertEqual(report["after"]["pages"], [2, 0, 0])

    def test_fail_closed(self):
        pending = lambda fd: (1, 1, 0)
        with self.assertRaises(RuntimeError):
            runner.drain(self.root, pending, Mock(), {})
        with self.assertRaises(OSError):
            runner.drain(self.root, pending, Mock(side_effect=OSError()), {})
        os.link(self.exe, self.base / "external")
        with self.assertRaises(RuntimeError):
            runner.drain(self.root, pending, self.fail, {})

    def test_control_must_observe_dirty_then_clean(self):
        for before, after in [((0, 0, 0), (0, 0, 0)), ((1, 1, 0), (1, 0, 1))]:
            with self.assertRaises(RuntimeError):
                runner.control(self.root, Mock(side_effect=[before, after]), Mock(), {})
        runner.control(self.root, Mock(side_effect=[(1, 1, 0), (1, 0, 0)]), Mock(), {})

    def test_exact_binary_and_arguments(self):
        runner.validate(self.base, self.root, "ordinary", self.argv)
        runner.validate(self.base, self.root, "chaos", [str(self.exe), "--test-threads=4", "--nocapture"])
        for args in [self.argv + ["--ignored"], ["/bin/sh", "--nocapture"], []]:
            with self.assertRaises(ValueError):
                runner.validate(self.base, self.root, "ordinary", args)
        with self.assertRaises(ValueError):
            runner.validate(self.base, self.root, "chaos", self.argv)
        with self.assertRaises(ValueError):
            runner.validate(self.base, self.base, "ordinary", self.argv)

    def test_cargo_build_directory_must_match_binary_hash(self):
        directory = self.root / "debug/build/prkdb/285e82ed5e7537d6/out"
        directory.mkdir(parents=True)
        exe = directory / "compaction_test-285e82ed5e7537d6"
        exe.write_bytes(b"test")
        runner.validate(self.base, self.root, "ordinary", [str(exe), "--nocapture"])
        other = exe.rename(directory / "compaction_test-85fc2e3cf97ac30e")
        with self.assertRaises(ValueError):
            runner.validate(self.base, self.root, "ordinary", [str(other), "--nocapture"])

    def test_executes_exact_command_only_after_recording_clean_scan(self):
        env = dict(RUNNER_TEMP=str(self.base), CARGO_TARGET_DIR=str(self.root),
                   BUILD_CASE="ordinary", EVIDENCE=str(self.base))
        evidence = self.base / "ordinary-build.json"
        for dirty in (True, False):
            pages = Mock(side_effect=[[1, 1, 0], [1, 0, 0], [1, 1, 0], [1, int(dirty), 0]])
            with patch.dict(os.environ, env), patch.object(runner, "observer", return_value=pages), \
                    patch.object(os, "fdatasync", create=True), patch.object(os, "execv") as execute:
                if dirty:
                    with self.assertRaises(RuntimeError):
                        runner.main(self.argv)
                    execute.assert_not_called()
                    self.assertIn("error", json.loads(evidence.read_text()))
                else:
                    runner.main(self.argv)
                    execute.assert_called_once_with(self.argv[0], self.argv)
                    self.assertEqual(json.loads(evidence.read_text())["after"]["pending"], {})
                evidence.unlink()

    def test_only_diagnostic_uses_runner(self):
        workflow = (check.REPO / ".github/workflows/remediation-gate.yml").read_text()
        job = workflow.split("  probe-append-controls:\n")[1].split("  probe-iai:\n")[0]
        self.assertEqual(workflow.count("build_sync.py"), 1)
        self.assertIn("CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUNNER=python3", job)
        self.assertIn("steps.build_sync.outcome == 'success'", job)
        for case in ("ordinary", "chaos"):
            self.assertIn(f"BUILD_CASE: {case}", job)
            self.assertIn(f'test -s "$EVIDENCE/{case}-build.json"', job)
