"""Consumer checks for the standalone diagnostic; never execute native perf."""
import copy
import importlib.util
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import perf_trace_linux_qualification as q

HERE = Path(__file__).resolve().parent
SPEC = 'docs/superpowers/specs/2026-11-24-perf-preflight-diagnostic-design.md'
PLAN = 'docs/superpowers/plans/2026-11-24-perf-preflight-diagnostic.md'
EXPECTED = tuple(q.ALLOWLIST) + ('scripts/perf_preflight_diagnostic.py',
    'scripts/test_perf_preflight_diagnostic.py', SPEC, PLAN)


class EntryPointTests(unittest.TestCase):
    def test_package_module_is_available(self):
        self.assertTrue((HERE / "perf_preflight_diagnostic.py").is_file(), "diagnostic package module required")


class PackageTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        spec = importlib.util.spec_from_file_location('diagnostic_under_test', HERE / 'perf_preflight_diagnostic.py')
        cls.d = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(cls.d)

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.base = Path(self.temp.name).resolve()
        self.repo = self.base / 'repo'
        self.repo.mkdir()
        for name in EXPECTED:
            path = self.repo / name
            path.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(HERE.parent / name, path)
        self.git('init', '-q')
        self.git('add', '.')
        self.git('-c', 'user.name=Fixture', '-c', 'user.email=fixture@example.invalid',
                 '-c', 'commit.gpgsign=false', 'commit', '-qm', 'fixture sources')
        self.output = self.base / ('preflight-' + 'a' * 32)
        self.env = patch.dict(os.environ, {'RUNNER_TEMP': str(self.base), 'GITHUB_RUN_ID': 'unit-run'})
        self.env.start()
        self.addCleanup(self.env.stop)

    def git(self, *args):
        return subprocess.run(['git', '-C', str(self.repo), *args], capture_output=True,
                              check=True, text=True).stdout.strip()

    def package(self):
        return self.d.package_tooling(self.repo, self.output)

    def test_inventory_explicit_and_roundtrip_binds_git_bytes(self):
        self.assertEqual(self.d.SOURCE_PATHS, EXPECTED)
        self.assertEqual(len(set(EXPECTED)), 41)
        with patch.object(q, 'preflight', side_effect=AssertionError('old preflight called')), \
             patch.object(q, 'verify_tooling', side_effect=AssertionError('old verifier called')), \
             patch.object(q, 'run_command', side_effect=AssertionError('target launched')):
            receipt = self.package()
            rows = self.d.verify_tooling(self.repo, receipt)
        self.assertEqual(set(rows), set(EXPECTED))
        self.assertEqual(receipt['source'], str(self.repo))
        self.assertEqual(receipt['output'], str(self.output))
        self.assertEqual(receipt['provenance']['GITHUB_RUN_ID'], 'unit-run')
        self.assertTrue(receipt['diagnostic_only'])
        self.assertFalse(receipt['timing_eligible'])
        self.assertFalse(receipt['historical_cause_proven'])
        self.assertEqual(receipt['benchmark_invocations'], 0)
        for name, row in rows.items():
            self.assertEqual(row['blob'], self.git('rev-parse', 'HEAD:' + name))
            self.assertEqual((self.output / 'tooling' / name).read_bytes(), (self.repo / name).read_bytes())
        self.d.validate_root(self.output, 'a' * 32)

    def test_inventory_holes_extras_and_type_confusion_refused(self):
        original = self.package()
        for mutation in ('missing', 'extra', 'bool', 'source', 'provenance', 'version'):
            with self.subTest(mutation=mutation):
                receipt = copy.deepcopy(original)
                if mutation == 'missing':
                    receipt['files'].pop(EXPECTED[0])
                elif mutation == 'extra':
                    receipt['files']['../escape'] = receipt['files'][EXPECTED[0]]
                elif mutation == 'bool':
                    receipt['benchmark_invocations'] = False
                elif mutation == 'source':
                    receipt['source'] = str(self.base)
                elif mutation == 'provenance':
                    receipt['provenance']['unexpected'] = 'x'
                else:
                    receipt['version'] = True
                with self.assertRaises(ValueError):
                    self.d.verify_tooling(self.repo, receipt)

    def test_archive_mutations_and_cache_refused(self):
        receipt = self.package()
        path = self.output / 'tooling' / EXPECTED[0]
        data = path.read_bytes()
        path.write_bytes(data + b'changed')
        with self.assertRaises(ValueError):
            self.d.verify_tooling(self.repo, receipt)
        path.write_bytes(data)
        extra = self.output / 'tooling' / '__pycache__'
        extra.mkdir()
        with self.assertRaises(ValueError):
            self.d.verify_tooling(self.repo, receipt)
        extra.rmdir()
        path.unlink()
        with self.assertRaises(ValueError):
            self.d.verify_tooling(self.repo, receipt)

    def test_archive_links_and_fifo_refused_without_blocking(self):
        receipt = self.package()
        path = self.output / 'tooling' / EXPECTED[0]
        path.unlink()
        for kind in ('link', 'fifo'):
            with self.subTest(kind=kind):
                if kind == 'link':
                    path.symlink_to(self.repo / EXPECTED[0])
                else:
                    os.mkfifo(path)
                with self.assertRaises(ValueError):
                    self.d.verify_tooling(self.repo, receipt)
                path.unlink()

    def test_dirty_source_head_and_blob_drift_refused(self):
        receipt = self.package()
        path = self.repo / PLAN
        path.write_bytes(path.read_bytes() + b'\nchanged\n')
        with self.assertRaises(ValueError):
            self.d.verify_tooling(self.repo, receipt)
        self.git('add', '.')
        self.git('-c', 'user.name=Fixture', '-c', 'user.email=fixture@example.invalid',
                 '-c', 'commit.gpgsign=false', 'commit', '-qm', 'changed head')
        with self.assertRaises(ValueError):
            self.d.verify_tooling(self.repo, receipt)
        receipt['git'] = q.git_identity(self.repo)
        with self.assertRaises(ValueError):
            self.d.verify_tooling(self.repo, receipt)

    def test_fresh_external_fixed_root_and_owner_marker(self):
        for output in (self.repo / self.output.name, self.base / 'arbitrary', self.base / 'preflight-short'):
            with self.subTest(output=output), self.assertRaises(ValueError):
                self.d.package_tooling(self.repo, output)
        receipt = self.package()
        with self.assertRaises(ValueError):
            self.package()
        marker = self.output / 'diagnostic-root.json'
        record = json.loads(marker.read_text())
        record['uid'] += 1
        marker.write_text(json.dumps(record))
        with self.assertRaises(ValueError):
            self.d.verify_tooling(self.repo, receipt)

    def test_source_nonregular_oversize_and_links_refused(self):
        path = self.repo / PLAN
        for kind in ('link', 'fifo', 'oversize'):
            data = path.read_bytes()
            path.unlink()
            if kind == 'link':
                path.symlink_to(self.repo / SPEC)
            elif kind == 'fifo':
                os.mkfifo(path)
            else:
                path.write_bytes(b'x' * ((1 << 20) + 1))
            with self.subTest(kind=kind), self.assertRaises(ValueError):
                self.package()
            path.unlink()
            path.write_bytes(data)

    def test_bounded_strict_receipt_parser(self):
        path = self.base / 'receipt.json'
        for data in (b'{"x":1,"x":2}', b'{"x":NaN}', b'x' * ((1 << 20) + 1)):
            path.write_bytes(data)
            with self.assertRaises(ValueError):
                self.d.read_json(path)

    def test_cached_receipt_mutation_and_oversize_refused(self):
        receipt = self.package()
        path = self.output / 'tooling-receipt.json'
        modified = copy.deepcopy(receipt)
        modified['provenance']['GITHUB_RUN_ID'] = 'rewritten'
        path.write_text(json.dumps(modified))
        with self.assertRaises(ValueError):
            self.d.verify_tooling(self.repo, receipt)
        path.write_bytes(b'x' * ((1 << 20) + 1))
        with self.assertRaises(ValueError):
            self.d.verify_tooling(self.repo, receipt)

    def test_closure_duplicates_escaping_and_extra_paths_refused(self):
        for paths in (EXPECTED[:-1], EXPECTED + ('extra.py',),
                      EXPECTED[:-1] + (EXPECTED[0],), EXPECTED[:-1] + ('../escape',)):
            with self.subTest(paths=paths[-1]), patch.object(self.d, 'SOURCE_PATHS', paths):
                with self.assertRaises(ValueError):
                    self.package()

    def test_historical_source_wrapper_type_refused(self):
        for value in (None, [], True):
            with self.subTest(value=value), patch.object(q, 'sources', return_value=value):
                with self.assertRaises(ValueError):
                    self.package()

    def test_source_file_checks_independent_of_clean_identity(self):
        git = q.git_identity(self.repo)
        path = self.repo / PLAN
        data = path.read_bytes()
        for kind in ('link', 'fifo', 'hardlink', 'oversize'):
            path.unlink()
            if kind == 'link':
                path.symlink_to(self.repo / SPEC)
            elif kind == 'fifo':
                os.mkfifo(path)
            elif kind == 'hardlink':
                os.link(self.repo / SPEC, path)
            else:
                path.write_bytes(b'x' * ((1 << 20) + 1))
            with self.subTest(kind=kind), patch.object(q, 'git_identity', return_value=git):
                with self.assertRaises(ValueError):
                    self.package()
            path.unlink()
            path.write_bytes(data)

    def test_receipt_byte_count_boolean_and_output_type_refused(self):
        original = self.package()
        for kind in ('bytes', 'output'):
            receipt = copy.deepcopy(original)
            if kind == 'bytes':
                receipt['files'][EXPECTED[0]]['bytes'] = True
            else:
                receipt['output'] = self.output
            with self.subTest(kind=kind), self.assertRaises(ValueError):
                self.d.verify_tooling(self.repo, receipt)

    def test_owned_root_rejects_unrelated_links_and_fifo(self):
        self.package()
        extra = self.output / 'unrelated'
        for kind in ('link', 'fifo'):
            if kind == 'link':
                extra.symlink_to(self.repo, target_is_directory=True)
            else:
                os.mkfifo(extra)
            with self.subTest(kind=kind), self.assertRaises(ValueError):
                self.d.validate_root(self.output, 'a' * 32)
            extra.unlink()

    def test_root_symlink_alias_and_mode_refused(self):
        alias = self.base / 'alias'
        alias.symlink_to(self.base, target_is_directory=True)
        with self.assertRaises(ValueError):
            self.d.package_tooling(self.repo, alias / self.output.name)
        self.package()
        self.output.chmod(0o755)
        with self.assertRaises(ValueError):
            self.d.validate_root(self.output, 'a' * 32)


if __name__ == '__main__':
    unittest.main()
