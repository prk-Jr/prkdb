import pathlib
import tomllib
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[1]


class Tools(unittest.TestCase):
    def test_lock_and_toolchain(self):
        cfg = tomllib.loads((ROOT / "mise.toml").read_text())
        self.assertEqual(set(cfg["tools"]), {"cargo-nextest", "actionlint"})
        self.assertNotIn("wrappers", cfg)
        self.assertNotIn("env", cfg)
        lock = tomllib.loads((ROOT / "mise.lock").read_text())
        self.assertEqual(set(lock["tools"]), set(cfg["tools"]))
        for name, version in cfg["tools"].items():
            entry, = lock["tools"][name]
            self.assertEqual(entry["version"], version)
            for platform in ["linux-x64", "macos-arm64"]:
                self.assertRegex(entry["platforms." + platform]["checksum"], r"^sha256:[a-f0-9]{64}$")

    def test_pre_push_uses_checkout_and_existing_gate(self):
        tasks = tomllib.loads((ROOT / "mise.toml").read_text())["tasks"]
        self.assertEqual(tasks["pre-push"]["depends"], ["verify-tools"])
        self.assertEqual(tasks["pre-push"]["run"].splitlines(), [
            "export CARGO_INCREMENTAL=0",
            'export CARGO_TARGET_DIR="$(git rev-parse --show-toplevel)/target"',
            "bash scripts/pre-push-check.sh",
        ])
        self.assertIn("rust-toolchain.toml", tasks["verify-tools"]["run"])
