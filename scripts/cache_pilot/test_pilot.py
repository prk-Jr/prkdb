import pathlib
import tomllib
import unittest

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
