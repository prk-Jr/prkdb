import pathlib
import tempfile
import tomllib
import unittest

import pilot

ROOT = pathlib.Path(__file__).resolve().parents[2]


class Tools(unittest.TestCase):
    def test_lock_and_toolchain(self):
        cfg = tomllib.loads((ROOT / "mise.toml").read_text())
        self.assertNotIn("rust", cfg["tools"])
        self.assertNotIn("env", cfg)
        lock = tomllib.loads((ROOT / "mise.lock").read_text())
        for name, version in cfg["tools"].items():
            entry, = lock["tools"][name]
            self.assertEqual(entry["version"], version)
            for platform in ["linux-x64", "macos-arm64"]:
                self.assertRegex(entry["platforms." + platform]["checksum"], r"^sha256:[a-f0-9]{64}$")


class CachePilot(unittest.TestCase):
    def test_only_exact_hits_after_seed(self):
        for hit in ("", "false", "true"):
            if hit != "true":
                with self.assertRaises(ValueError):
                    pilot.verify("crate", hit, [1], [1])
            if hit != "false":
                with self.assertRaises(ValueError):
                    pilot.verify("seed", hit, [1], [1])
        pilot.verify("seed", "false", [1], [1])
        pilot.verify("same", "true", [1], [1])
        with self.assertRaises(ValueError):
            pilot.verify("dep", "true", [1], [2])

    def test_mbx_requires_explicit_off(self):
        keys = ("target.views", "cache_links", "scheduler.enabled", "incremental",
                "learned_incremental", "eager_incremental",
                "shared_incremental")
        good = "\n".join(k + " = false" for k in keys)
        pilot.verify_mbx(good)
        for key in keys:
            for changed in ("", key + " = true"):
                with self.assertRaises(ValueError):
                    pilot.verify_mbx(good.replace(key + " = false", changed, 1))

    def test_edits_scoped_to_target_and_restored(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            for name in ["prkdb", "prkdb-types"]:
                src = root / "crates" / name / "src/lib.rs"
                src.parent.mkdir(parents=True)
                src.write_bytes(b"// original")
            for case, name in [("crate", "prkdb"), ("dep", "prkdb-types")]:
                target = root / "crates" / name / "src/lib.rs"
                with self.assertRaises(RuntimeError):
                    with pilot.edit(root, case, True):
                        self.assertIn(b'compile_error!', target.read_bytes())
                        raise RuntimeError()
                self.assertEqual(target.read_bytes(), b"// original")
                with pilot.edit(root, case, False):
                    self.assertIn(b'pub const', target.read_bytes())
            with pilot.edit(root, "same", False):
                self.assertEqual(target.read_bytes(), b"// original")

    def test_changed_crate_is_rechecked(self):
        log = "    Checking prkdb-types v0.6.0 (/checkout/crates/prkdb-types)\n"
        pilot.require_rebuild("dep", log)
        for case in ("dep", "crate"):
            with self.assertRaises(ValueError):
                pilot.require_rebuild(case, "Finished")
        with self.assertRaises(ValueError):
            pilot.require_rebuild("crate", log)

    def test_unrelated_failure_never_counts(self):
        for code, log in [(0, pilot.MARK), (101, "download failed"), (1, pilot.MARK)]:
            with self.assertRaises(ValueError):
                pilot.require_control(code, log)
        pilot.require_control(101, "error: " + pilot.MARK)

    def test_comparison_fails_closed(self):
        results = [dict(arm=arm, case=case, sha="a"*40, run="1", image="x",
                        elapsed=2, seconds=1, source=case, rust="1.100.0", verified=True)
                   for arm in pilot.ARMS for case in pilot.CASES]
        self.assertEqual(len(pilot.compare(results)), 4)
        for bad in [results[:-1], results + results[:1]]:
            with self.assertRaises(ValueError):
                pilot.compare(bad)
        for key in ("sha", "source", "image", "run", "rust", "verified"):
            with self.assertRaises(ValueError):
                pilot.compare([dict(results[0], **{key: "changed"})] + results[1:])

    def test_workflow_bounds(self):
        import yaml
        workflows = ROOT / ".github/workflows"
        gate = yaml.load((workflows / "remediation-gate.yml").read_text(), Loader=yaml.BaseLoader)
        for job in ("cache-seed", "cache-sample"):
            node = gate["jobs"][job]
            self.assertIn("cache-pilot", node["if"])
            self.assertEqual(node["uses"], "./.github/workflows/mbx-pilot.yml")
        self.assertIn("cache-seed", gate["jobs"]["cache-sample"]["needs"])
        doc = yaml.load((workflows / "mbx-pilot.yml").read_text(), Loader=yaml.BaseLoader)
        self.assertEqual(list(doc["on"]), ["workflow_call"])
        self.assertEqual(doc["permissions"], {"contents": "read"})
        steps = doc["jobs"]["check"]["steps"]
        for step in steps:
            if "uses" in step:
                self.assertRegex(step["uses"], r"@[a-f0-9]{40}$")
        mbx, = [s for s in steps if s.get("uses","").startswith("jdx/")]
        for name in ("incremental", "compiler-warm", "raise-dirty-page-limits", "save-on-pull-request"):
            self.assertEqual(mbx["with"][name], "false")
        self.assertIn("seed", mbx["with"]["save-on-workflow-dispatch"])
