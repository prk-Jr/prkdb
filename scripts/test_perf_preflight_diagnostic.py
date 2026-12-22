"""Consumer checks for the standalone diagnostic; never execute native perf."""
import copy
import importlib.util
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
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

    def test_matching_persisted_malformed_receipts_reach_schema_checks(self):
        original = self.package()
        cases = [('provenance', {'extra': None}, 'provenance schema'),
                 ('git', {'head': 'x', 'clean': True}, 'clean HEAD schema'),
                 ('files', {}, 'exact receipt source inventory')]
        for key, value, guard in cases:
            receipt = copy.deepcopy(original)
            receipt[key] = value
            (self.output / 'tooling-receipt.json').write_text(json.dumps(receipt))
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, guard):
                self.d.verify_tooling(self.repo, receipt)
        receipt = copy.deepcopy(original)
        receipt['files'][EXPECTED[0]]['bytes'] = True
        (self.output / 'tooling-receipt.json').write_text(json.dumps(receipt))
        with self.assertRaisesRegex(ValueError, 'source row identity'):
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
            self.output = self.base / ('preflight-' + os.urandom(16).hex())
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
            self.output = self.base / ('preflight-' + os.urandom(16).hex())
            with self.subTest(paths=paths[-1]), patch.object(self.d, 'SOURCE_PATHS', paths):
                with self.assertRaises(ValueError):
                    self.package()

    def test_historical_source_wrapper_type_refused(self):
        for value in (None, [], True):
            self.output = self.base / ('preflight-' + os.urandom(16).hex())
            with self.subTest(value=value), patch.object(q, 'sources', return_value=value):
                with self.assertRaises(ValueError):
                    self.package()

    def test_source_file_checks_independent_of_clean_identity(self):
        git = q.git_identity(self.repo)
        path = self.repo / PLAN
        data = path.read_bytes()
        for kind in ('link', 'fifo', 'hardlink', 'oversize'):
            self.output = self.base / ('preflight-' + os.urandom(16).hex())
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


    def cli(self, command, *extra, expected=0):
        argv = [sys.executable, '-B', 'scripts/perf_preflight_diagnostic.py', command,
                '--repo', str(self.repo), '--root', str(self.output), '--nonce', 'a'*32, *extra]
        env = dict(os.environ, GITHUB_OUTPUT=str(self.base / 'outputs'))
        run = subprocess.run(argv, cwd=self.repo, capture_output=True, text=True, env=env, timeout=10)
        self.assertEqual(run.returncode, expected, run.stderr)

    def test_cli_partial_collection_inventory_and_exclusive_finalization(self):
        self.cli('package')
        self.assertTrue((self.output / 'tooling-receipt.json').exists())
        (self.output / 'stdout.txt').touch()
        self.cli('finalize', expected=1)
        inventory = self.d.read_json(self.output / 'inventory.json')
        self.assertFalse(inventory['accepted'])
        self.assertEqual(inventory['files']['stdout.txt'], q.identity(b''))
        self.assertFalse((self.output / 'result.json').exists())
        self.assertEqual((self.base / 'outputs').read_text(), f'upload_root={self.output}\n')
        self.assertEqual(set(inventory['files']), {str(p.relative_to(self.output))
                         for p in self.output.rglob('*') if p.is_file() and p.name != 'inventory.json'})
        self.cli('finalize', expected=1)
        self.assertEqual(self.d.read_json(self.output / 'inventory.json'), inventory)
        self.assertFalse(list(self.repo.rglob('*.pyc')))

    def test_cli_rejects_overrides_and_unrelated_files(self):
        self.cli('collect', '--command', 'invalid', expected=2)
        self.cli('package')
        (self.output / 'unrelated').write_text('unexpected')
        self.cli('finalize', expected=1)
        self.assertFalse((self.base / 'outputs').exists())

    def test_cli_post_verification_failure_overrides_raw_success(self):
        self.cli('package')
        self.d.write_json(self.output / 'result.json', dict(accepted=True, **self.d.FLAGS))
        self.d.write_json(self.output / 'collection-failure.json', dict(accepted=False))
        self.cli('finalize', expected=1)
        self.assertFalse(self.d.read_json(self.output / 'inventory.json')['accepted'])

    def test_cli_interrupted_setup_before_binding(self):
        args = ['package', '--repo', str(self.repo), '--root', str(self.output), '--nonce', 'a'*32]
        with patch.object(self.d, 'bound_sources', side_effect=KeyboardInterrupt):
            with self.assertRaises(KeyboardInterrupt):
                self.d.main(args)
        self.cli('finalize', expected=1)
        inventory = self.d.read_json(self.output / 'inventory.json')
        self.assertFalse(inventory['accepted'])
        self.assertFalse(inventory['source_verified'])
        self.assertIn('diagnostic-root.json', inventory['files'])
        self.assertIn('upload_root=', (self.base / 'outputs').read_text())

    def test_cli_dirty_setup_retains_failure(self):
        (self.repo / PLAN).write_text('dirty')
        self.cli('package', expected=1)
        self.cli('finalize', expected=1)
        inventory = self.d.read_json(self.output / 'inventory.json')
        self.assertIn('package-failure.json', inventory['files'])
        self.assertFalse(inventory['source_verified'])

    def successful_collection(self):
        self.cli('package')
        result = dict(accepted=True, target_succeeded=True, evidence_complete=True,
                      contained=True, **self.d.FLAGS)
        for name in self.d.REQUIRED:
            self.d.write_json(self.output / name, result if name == 'result.json' else {})
        args = ['collect', '--repo', str(self.repo), '--root', str(self.output), '--nonce', 'a'*32]
        with patch.object(self.d, 'collect', return_value=result):
            self.assertEqual(self.d.main(args), 0)

    def test_cli_complete_inventory(self):
        self.successful_collection()
        self.cli('finalize')
        self.assertTrue(self.d.read_json(self.output / 'inventory.json')['accepted'])

    def test_cli_observation_drift_before_finalization(self):
        self.successful_collection()
        (self.output / 'observation-00.json').write_text('changed')
        self.cli('finalize', expected=1)
        self.assertFalse(self.d.read_json(self.output / 'inventory.json')['accepted'])

    def test_cli_collect_propagates_failure(self):
        args = ['collect', '--repo', str(self.repo), '--root', str(self.output), '--nonce', 'a'*32]
        with patch.object(self.d, 'collect', return_value={'accepted': False}) as collect:
            self.assertEqual(self.d.main(args), 1)
            collect.assert_called_once_with(self.repo, self.output, 'a'*32)


class CollectorTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        spec = importlib.util.spec_from_file_location('observer_under_test', HERE / 'perf_preflight_diagnostic.py')
        cls.d = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(cls.d)

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.base = Path(self.temp.name).resolve()
        self.root = self.base / ('preflight-' + 'b' * 32)
        self.root.mkdir(mode=0o700)
        self.env = patch.dict(os.environ, {'RUNNER_TEMP': str(self.base)})
        self.env.start()
        self.addCleanup(self.env.stop)
        self.d.write_json(self.root / 'diagnostic-root.json',
                          self.d.root_record(self.root, 'b' * 32, self.base))

    def test_stat_parser_parentheses_and_missing_identity(self):
        self.assertTrue(hasattr(self.d, 'parse_proc_stat'), 'bounded stat parser required')
        fields = ['S', '12', '34', '34'] + ['0'] * 15 + ['987'] + ['0'] * 5
        row = self.d.parse_proc_stat(('45 (odd ) ( name) ' + ' '.join(fields)).encode())
        self.assertEqual((row['pid'], row['ppid'], row['pgid'], row['sid'], row['starttime']),
                         (45, 12, 34, 34, 987))
        with self.assertRaises(ValueError):
            self.d.parse_proc_stat(b'45 truncated')

    def test_fake_linux_procfs_reads_bounded_identity_and_reports_inaccessible(self):
        self.assertTrue(hasattr(self.d, 'Procfs'), 'bounded Linux procfs reader required')
        proc = self.base / 'fake-linux-procfs'
        directory = proc / '45'
        directory.mkdir(parents=True)
        fields = ['S', str(os.getpid()), '45', '45'] + ['0'] * 15 + ['987'] + ['0'] * 5
        (directory / 'stat').write_text('45 (fake perf) ' + ' '.join(fields))
        (directory / 'status').write_text('Uid:\t%d\t%d\t%d\t%d\n' % ((os.getuid(),) * 4))
        backend = self.d.Procfs(root=proc)
        row = backend.identity(45, self.d.time.monotonic_ns() + 10**9)
        self.assertEqual(row['uid'], os.getuid())
        self.assertEqual(row['starttime'], 987)
        self.assertIsNone(backend.identity(999, self.d.time.monotonic_ns() + 10**9))
        self.assertTrue(backend.errors)
        (directory / 'status').write_bytes(b'x' * (65536 + 1))
        self.assertIsNone(backend.identity(45, self.d.time.monotonic_ns() + 10**9))
        self.assertLessEqual(backend.attempts, 1024)

    def test_output_retention_is_prefix_and_never_full_tail_hash(self):
        self.assertTrue(hasattr(self.d, 'retain_output'), 'bounded output retention required')
        source = self.base / 'scratch-output'
        source.write_bytes(b'a' * ((1 << 20) + 43))
        receipt = self.d.retain_output(source, self.root / 'stdout.txt')
        self.assertEqual(receipt['original_stat_bytes'], (1 << 20) + 43)
        self.assertEqual(receipt['retained_bytes'], 1 << 20)
        self.assertTrue(receipt['truncated'])
        self.assertEqual(receipt['prefix_sha256'], self.d.hashlib.sha256(b'a' * (1 << 20)).hexdigest())
        self.assertNotIn('sha256', receipt)

    def test_delayed_observation_consumes_fixed_budget_and_timeout_stays_failed(self):
        self.assertTrue(hasattr(self.d, 'run_target'), 'fixed one-target runner required')
        clock = [10**9]
        class Process:
            pid = 77777
            returncode = None
            def poll(self): return self.returncode
            def wait(self, timeout):
                waits.append(timeout)
                clock[0] += int(timeout * 1e9)
                if self.returncode is None:
                    raise subprocess.TimeoutExpired(['perf', '--version'], timeout)
                return self.returncode
            def kill(self): self.returncode = -9
        class Observer:
            def __init__(self, *args, **kwargs):
                self.complete = False
                self.snapshots = []
                self.errors = ['fake Linux observation unavailable']
                self.witnesses = {}
                self.hashes = []
                clock[0] += 4 * 10**9
            def sample(self): pass
            def finish(self, deadline): return []
        waits = []
        cadence = []
        class Event:
            def wait(self, duration):
                cadence.append(duration)
                clock[0] += int(duration * 1e9)
        launches = []
        def launch(argv, **kwargs):
            self.assertEqual(argv, ['perf', '--version'])
            self.assertEqual(set(kwargs), {'stdout', 'stderr', 'start_new_session'})
            self.assertTrue(kwargs['start_new_session'])
            self.assertTrue(self.d.stat.S_ISREG(os.fstat(kwargs['stdout'].fileno()).st_mode))
            self.assertTrue((self.root / 'host.json').is_file())
            launches.append(argv)
            return Process()
        with patch.object(self.d.time, 'monotonic_ns', side_effect=lambda: clock[0]), \
             patch.object(self.d.subprocess, 'Popen', side_effect=launch), \
             patch.object(self.d, 'Observer', Observer), \
             patch.object(self.d.threading, 'Event', Event), \
             patch.object(self.d, 'cleanup_owned', return_value={'contained': True, 'receipts': []}):
            result = self.d.run_target(self.root, 'b' * 32)
        self.assertEqual(launches, [['perf', '--version']])
        self.assertLessEqual(max(waits), 1.0)
        self.assertEqual(sum(waits), 0)
        self.assertAlmostEqual(sum(cadence), 1.0)
        self.assertLessEqual(max(cadence), .1)
        self.assertEqual(result['target_deadline_ns'], result['launch_return_ns'] + 5 * 10**9)
        self.assertTrue(result['timed_out'])
        self.assertFalse(result['target_succeeded'])
        self.assertFalse(result['accepted'])

    def test_real_posix_fake_perf_matches_old_launch_and_inherited_environment(self):
        self.assertTrue(hasattr(self.d, 'run_target'), 'fixed one-target runner required')
        import sys
        bindir = self.base / 'fake-bin'
        bindir.mkdir()
        stub = bindir / 'perf'
        stub.write_text('#!' + sys.executable + ' -B\nimport json,os,sys\nprint(json.dumps(dict(argv=sys.argv[1:], marker=os.environ.get("PRKDB_TEST_MARKER"), sid=os.getsid(0), pid=os.getpid())))\n')
        stub.chmod(0o700)
        with patch.dict(os.environ, {'PATH': str(bindir) + os.pathsep + os.environ['PATH'],
                                    'PRKDB_TEST_MARKER': 'inherited-fixture-only'}):
            old = q.run_command(['perf', '--version'], self.base / 'old', 5)
            result = self.d.run_target(self.root, 'b' * 32)
        self.assertEqual(old['exit_code'], 0)
        oldout = json.loads((self.base / 'old/stdout.txt').read_text())
        newout = json.loads((self.root / 'stdout.txt').read_text())
        for row in (oldout, newout):
            self.assertEqual(row['argv'], ['--version'])
            self.assertEqual(row['marker'], 'inherited-fixture-only')
            self.assertEqual(row['sid'], row['pid'])
        self.assertTrue(result['target_succeeded'])
        self.assertEqual(result['benchmark_invocations'], 0)
        self.assertFalse(result['timing_eligible'])
        self.assertFalse(result['historical_cause_proven'])
        host = (self.root / 'host.json').read_text()
        self.assertNotIn('inherited-fixture-only', host)
        self.assertEqual(json.loads(host)['selected_executable']['path'], str(stub))
        self.assertEqual(list(self.base.glob('perf-preflight-scratch-*')), [])

    def test_cleanup_unknown_group_and_permission_are_not_absence(self):
        self.assertTrue(hasattr(self.d, 'cleanup_owned'), 'witness-based cleanup required')
        class Process:
            pid = 77777
            returncode = 0
            def poll(self): return 0
        class Backend:
            def identity(self, pid, deadline): return None
        with patch.object(self.d.os, 'killpg', side_effect=PermissionError(1, 'fixture denied')) as kill:
            result = self.d.cleanup_owned(Process(), {}, Backend(), self.d.time.monotonic_ns() + 10**9)
        self.assertFalse(result['contained'])
        self.assertEqual([call.args[1] for call in kill.call_args_list], [0])
        self.assertEqual(result['receipts'][0]['outcome'], 'unknown')

    def test_fake_linux_cleanup_refuses_pid_reuse_and_accepts_live_descendant_witness(self):
        class Process:
            pid = 70000
            def poll(self): return 0
        root = dict(pid=70000, starttime=10, ppid=os.getpid(), uid=os.getuid(),
                    pgid=70000, sid=70000, state='S')
        child = dict(root, pid=70001, ppid=70000, starttime=11, ancestry=[root])
        class Backend:
            def __init__(self, rows): self.rows = rows
            def identity(self, pid, deadline): return self.rows.get(pid)
        deadline = self.d.time.monotonic_ns() + 10**9
        with patch.object(self.d.os, 'killpg') as signal_call:
            reused = dict(root, starttime=999)
            result = self.d.cleanup_owned(Process(), {70000: root}, Backend({70000: reused}), deadline)
        self.assertFalse(result['contained'])
        self.assertEqual([call.args[1] for call in signal_call.call_args_list], [0])
        with patch.object(self.d.os, 'killpg', side_effect=[None, None, ProcessLookupError(3, 'gone')]) as signal_call:
            result = self.d.cleanup_owned(Process(), {70000: root, 70001: child}, Backend({70001: child}), deadline)
        self.assertTrue(result['contained'])
        self.assertEqual([call.args[1] for call in signal_call.call_args_list], [0, self.d.signal.SIGKILL, 0])
        self.assertEqual(result['receipts'][1]['witness']['identity']['pid'], 70001)
        # A changed session breaks ownership; a historical chain alone cannot authorize a kill.
        changed = dict(child, sid=999)
        with patch.object(self.d.os, 'killpg') as signal_call:
            result = self.d.cleanup_owned(Process(), {70001: child}, Backend({70001: changed}), deadline)
        self.assertFalse(result['contained'])
        self.assertEqual([call.args[1] for call in signal_call.call_args_list], [0])

    def test_fake_linux_observer_and_deferred_hash_are_bounded_and_reject_drift(self):
        binary = self.base / 'fixture-executable'
        binary.write_bytes(b'fake executable fixture')
        fields = dict(pid=70000, starttime=10, ppid=os.getpid(), uid=os.getuid(), pgid=70000, sid=70000, state='S')
        opened = []
        class Backend:
            mandatory_failed = False
            errors = []
            def identity(self, pid, deadline): return dict(fields)
            def children(self, pid, deadline): return []
            def read(self, pid, name, deadline): return None
            def executable(inner, pid, row, deadline):
                fd = os.open(binary, os.O_RDONLY)
                opened.append(fd)
                info = os.fstat(fd)
                return dict(fd=fd, pid=pid, starttime=10, link=str(binary), device=info.st_dev,
                            inode=info.st_ino, bytes=info.st_size, mtime_ns=info.st_mtime_ns, ctime_ns=info.st_ctime_ns)
        observer = self.d.Observer(70000, self.d.time.monotonic_ns() + 10**9, Backend())
        with patch.object(self.d.os, 'read', side_effect=AssertionError('executable warmed before termination')):
            observer.sample()
        self.assertEqual(len(observer.snapshots), 1)
        self.assertFalse(observer.snapshots[0]['optional']['syscall']['available'])
        binary.write_bytes(b'changed after target')
        rows = observer.finish(self.d.time.monotonic_ns() + 10**9)
        self.assertFalse(rows[0]['available'])
        self.assertIn('drift', rows[0]['error'])
        self.assertFalse(observer.complete)
        with self.assertRaises(OSError): os.fstat(opened[0])
        # Read-attempt cap applies even to nonexistent fake procfs; never scan all /proc.
        backend = self.d.Procfs(root=self.base / 'fake-linux-procfs-absent')
        for _ in range(1100):
            backend.read(70000, 'stat', self.d.time.monotonic_ns() + 10**9, mandatory=True)
        self.assertEqual(backend.attempts, 1024)
        self.assertLessEqual(len(backend.errors), 128)
        self.assertTrue(backend.mandatory_failed)

    def test_real_posix_owned_group_cleanup_terminates_pipe_blocked_child(self):
        import sys
        reader, writer = os.pipe()
        self.addCleanup(os.close, writer)
        proc = subprocess.Popen([sys.executable, '-B', '-c',
                                 'import os,sys; os.read(int(sys.argv[1]),1)', str(reader)],
                                pass_fds=(reader,), start_new_session=True)
        os.close(reader)
        self.addCleanup(lambda: proc.poll() is None and proc.kill())
        self.addCleanup(lambda: proc.poll() is None and proc.wait(timeout=2))
        row = dict(pid=proc.pid, starttime=123, ppid=os.getpid(), uid=os.getuid(),
                   pgid=proc.pid, sid=proc.pid, state='S')
        # POSIX process/group operations are real; identity is explicitly a fake Linux backend on Mac.
        class FakeLinuxBackend:
            def identity(self, pid, deadline):
                if proc.poll() is not None: return None
                return dict(row, pgid=os.getpgid(pid), sid=os.getsid(pid))
        result = self.d.cleanup_owned(proc, {proc.pid: row}, FakeLinuxBackend(),
                                      self.d.time.monotonic_ns() + 2 * 10**9)
        self.assertTrue(result['contained'])
        self.assertIsNotNone(proc.poll())
        self.assertEqual(result['receipts'][1]['operation'], 'signal')

    def test_real_posix_fake_perf_blocks_on_fifo_and_preserves_timeout_result(self):
        import sys
        fifo = self.base / 'outside-upload-blocking-fixture'
        os.mkfifo(fifo)
        bindir = self.base / 'blocking-fake-bin'
        bindir.mkdir()
        stub = bindir / 'perf'
        stub.write_text('#!' + sys.executable + ' -B\nimport os\nos.open(' + repr(str(fifo)) + ', os.O_RDONLY)\n')
        stub.chmod(0o700)
        with patch.dict(os.environ, {'PATH': str(bindir) + os.pathsep + os.environ['PATH']}):
            result = self.d.run_target(self.root, 'b' * 32)
        self.assertTrue(result['timed_out'])
        self.assertFalse(result['target_succeeded'])
        self.assertFalse(result['accepted'])
        self.assertTrue(result['contained'])
        self.assertEqual(result['exit_code'], -self.d.signal.SIGKILL)
        self.assertTrue((self.root / 'host.json').exists())
        self.assertTrue((self.root / 'result.json').exists())
        self.assertLessEqual(result['target_end_ns'] - result['launch_return_ns'], 5_200_000_000)

    def test_real_posix_fake_perf_output_overflow_fails_and_retains_only_prefix(self):
        import sys
        bindir = self.base / 'output-fake-bin'
        bindir.mkdir()
        stub = bindir / 'perf'
        stub.write_text('#!' + sys.executable + ' -B\nimport os\nos.write(1,b"x"*((1<<20)+55))\n')
        stub.chmod(0o700)
        with patch.dict(os.environ, {'PATH': str(bindir) + os.pathsep + os.environ['PATH']}):
            result = self.d.run_target(self.root, 'b' * 32)
        receipt = json.loads((self.root / 'outputs.json').read_text())['stdout.txt']
        self.assertTrue(receipt['truncated'])
        self.assertEqual(receipt['retained_bytes'], 1 << 20)
        self.assertEqual((self.root / 'stdout.txt').stat().st_size, 1 << 20)
        self.assertFalse(result['evidence_complete'])
        self.assertFalse(result['accepted'])

    def test_host_metadata_has_no_subprocess_no_executable_reads_and_prelaunch_failure_receipt(self):
        with patch.object(self.d.subprocess, 'Popen', side_effect=AssertionError('metadata launched a command')), \
             patch.object(self.d.os, 'open', side_effect=AssertionError('metadata opened executable content')):
            host = self.d.host_metadata()
        self.assertEqual(host['uid'], os.getuid())
        self.assertIn('resource_limits', host)
        self.assertIn('affinity', host)
        with patch.object(self.d.subprocess, 'Popen', side_effect=FileNotFoundError('fake missing perf')):
            result = self.d.run_target(self.root, 'b' * 32)
        self.assertFalse(result['accepted'])
        self.assertFalse(result['target_succeeded'])
        self.assertTrue(result['contained'])
        self.assertTrue((self.root / 'host.json').exists())
        self.assertTrue((self.root / 'result.json').exists())

    def test_final_metadata_has_fixed_deadline_and_honest_runtime_scope(self):
        source = (HERE / 'perf_preflight_diagnostic.py').read_text()
        self.assertIn('event.wait(', source)
        self.assertIn('observation-', source)
        import inspect
        self.assertEqual(tuple(inspect.signature(self.d.run_target).parameters), ('root', 'nonce'))
        self.assertEqual(self.d.TARGET_NS, 5_000_000_000)

    def test_fake_linux_reparented_witness_preserves_historical_ancestry(self):
        class Process:
            pid = 70000
            def poll(self): return 0
        root = dict(pid=70000, starttime=10, ppid=os.getpid(), uid=os.getuid(),
                    pgid=70000, sid=70000, state='S')
        child = dict(root, pid=70001, ppid=70000, starttime=11, ancestry=[root])
        current = dict(child, ppid=1)
        class Backend:
            def identity(self, pid, deadline): return current if pid == 70001 else None
        with patch.object(self.d.os, 'killpg', side_effect=[None, None, ProcessLookupError(3, 'gone')]):
            result = self.d.cleanup_owned(Process(), {70000: root, 70001: child}, Backend(),
                                          self.d.time.monotonic_ns() + 10**9)
        self.assertTrue(result['contained'], 'known live descendant remains owned after leader exits')
        witness = result['receipts'][1]['witness']
        self.assertEqual(witness['recorded_ppid'], 70000)
        self.assertEqual(witness['identity']['ppid'], 1)
        self.assertTrue(witness['reparented'])

    def test_sampling_uses_event_cadence_and_budget_not_a_new_wait(self):
        source = (HERE / 'perf_preflight_diagnostic.py').read_text()
        runner = source[source.index('def run_target('):source.index('def collect(')]
        self.assertIn('event.wait(', runner, 'sampler must use bounded event-wait cadence')

    def test_large_optional_proc_fields_cannot_breach_observer_aggregate(self):
        binary = self.base / 'fixture-hash-cap'
        binary.write_bytes(b'12345678')
        fd = os.open(binary, os.O_RDONLY)
        info = os.fstat(fd)
        observer = self.d.Observer(70000, self.d.time.monotonic_ns() + 10**9)
        observer.executables = [dict(fd=fd, pid=70000, starttime=1, link=str(binary),
                                     device=info.st_dev, inode=info.st_ino, bytes=info.st_size,
                                     mtime_ns=info.st_mtime_ns, ctime_ns=info.st_ctime_ns)]
        with patch.object(self.d, 'EXE_HASH_LIMIT', 4), \
             patch.object(self.d.os, 'read', side_effect=AssertionError('overcap executable was read')):
            rows = observer.finish(self.d.time.monotonic_ns() + 10**9)
        self.assertFalse(rows[0]['available'])
        self.assertIn('cap', rows[0]['error'])
        self.assertFalse(observer.complete)

    def test_launch_prefix_receipts_survive_observer_setup_failure(self):
        calls = []
        class Process:
            pid = 70000
            returncode = 0
            def poll(self): return 0
        def launch(argv, **kwargs):
            calls.append(argv)
            before = json.loads((self.root / 'launch-begin.json').read_text())
            self.assertEqual(before['argv'], ['perf', '--version'])
            return Process()
        def setup(pid, deadline):
            after = json.loads((self.root / 'launch-return.json').read_text())
            self.assertEqual(after['pid'], pid)
            self.assertEqual(after['target_deadline_ns'], deadline)
            self.assertEqual(deadline - after['launch_return_ns'], 5 * 10**9)
            raise ValueError('fixture observer failed after receipt')
        with patch.object(self.d.subprocess, 'Popen', side_effect=launch), \
             patch.object(self.d, 'Observer', side_effect=setup), \
             patch.object(self.d, 'cleanup_owned', return_value={'contained': True, 'receipts': []}):
            result = self.d.run_target(self.root, 'b' * 32)
        self.assertEqual(calls, [['perf', '--version']])
        self.assertFalse(result['accepted'])
        self.assertIn('fixture observer failed', result['error'])

    def test_fake_linux_observer_refuses_snapshot_and_descriptor_overrun(self):
        fields = dict(pid=70000, starttime=10, ppid=os.getpid(), uid=os.getuid(), pgid=70000, sid=70000, state='S')
        class Backend:
            mandatory_failed = False
            def identity(self, pid, deadline): return dict(fields)
            def children(self, pid, deadline): return []
            def read(self, pid, name, deadline): return b'x'
            def executable(self, pid, row, deadline): return None
        observer = self.d.Observer(70000, self.d.time.monotonic_ns() + 10**9, Backend())
        for _ in range(65): observer.sample()
        self.assertEqual(len(observer.snapshots), 64)
        self.assertFalse(observer.complete)
        self.assertIn('PID/snapshot cap', observer.errors)

    def test_real_posix_successful_leader_exit_cleans_previously_witnessed_live_child(self):
        import sys
        # Real POSIX fork/session/reparent/group signals; Linux identity values below are fake.
        ready_read, ready_write = os.pipe()
        release_read, release_write = os.pipe()
        block_read, block_write = os.pipe()
        for fd in (ready_read, release_write, block_write): self.addCleanup(os.close, fd)
        script = ('import os,sys\n'
                  'ready,release,block=map(int,sys.argv[1:])\n'
                  'child=os.fork()\n'
                  'if child==0:\n'
                  ' os.close(ready); os.close(release); os.read(block,1); os._exit(0)\n'
                  'os.write(ready,str(child).encode()+b"\\n"); os.close(ready)\n'
                  'os.read(release,1); os._exit(0)\n')
        proc = subprocess.Popen([sys.executable, '-B', '-c', script,
                                 str(ready_write), str(release_read), str(block_read)],
                                pass_fds=(ready_write, release_read, block_read), start_new_session=True)
        for fd in (ready_write, release_read, block_read): os.close(fd)
        def emergency_cleanup():
            # Release only our fixture's pipe, even if an assertion failed.
            try: os.write(block_write, b'x')
            except BrokenPipeError: pass
            if proc.poll() is None: proc.kill()
            proc.wait(timeout=2)
        self.addCleanup(emergency_cleanup)
        child_pid = int(os.read(ready_read, 64).strip())
        root = dict(pid=proc.pid, starttime=10, ppid=os.getpid(), uid=os.getuid(),
                    pgid=proc.pid, sid=proc.pid, state='S')
        child = dict(root, pid=child_pid, starttime=11, ppid=proc.pid, ancestry=[root])
        # This ancestry is observed while the actual parent and child are both alive.
        self.assertEqual(os.getpgid(child_pid), proc.pid)
        os.write(release_write, b'x')
        self.assertEqual(proc.wait(timeout=2), 0)
        class FakeLinuxBackend:
            def identity(self, pid, deadline):
                if pid != child_pid: return None
                try:
                    return dict(child, ppid=1, pgid=os.getpgid(pid), sid=os.getsid(pid))
                except ProcessLookupError:
                    return None
        result = self.d.cleanup_owned(proc, {proc.pid: root, child_pid: child}, FakeLinuxBackend(),
                                      self.d.time.monotonic_ns() + 2 * 10**9)
        signals = [row for row in result['receipts'] if row['operation'] == 'signal']
        self.assertEqual(signals[0]['outcome'], 'sent')
        self.assertEqual(signals[0]['witness']['identity']['pid'], child_pid)
        self.assertTrue(signals[0]['witness']['reparented'])
        # ESRCH establishes containment; zombie/reaping ambiguity must remain a failure.
        self.assertEqual(result['contained'], result['receipts'][-1]['outcome'] == 'absent')

    def test_fake_linux_child_task_and_pid_caps_are_refusals(self):
        fake = self.base / 'fake-linux-procfs-caps'
        tasks = fake / '70000' / 'task'
        tasks.mkdir(parents=True)
        for index in range(9):
            (tasks / str(index + 1)).mkdir()
        backend = self.d.Procfs(fake)
        self.assertEqual(backend.children(70000, self.d.time.monotonic_ns() + 10**9), [])
        self.assertTrue(backend.mandatory_failed)
        self.assertTrue(any('directory cap' in row['detail'] for row in backend.errors))
        (tasks / '9').rmdir()
        for directory in tasks.iterdir():
            (directory / 'children').write_text(' '.join(str(value) for value in range(1, 34)))
        backend = self.d.Procfs(fake)
        backend.children(70000, self.d.time.monotonic_ns() + 10**9)
        self.assertTrue(any('child-ID cap' in row['detail'] for row in backend.errors))

    def test_fake_linux_exec_transition_retains_two_inodes_without_reading_them(self):
        binary_a = self.base / 'first-exe'
        binary_b = self.base / 'second-exe'
        binary_a.write_bytes(b'first')
        binary_b.write_bytes(b'second')
        current = [binary_a]
        row = dict(pid=70000, starttime=10, ppid=os.getpid(), uid=os.getuid(), pgid=70000, sid=70000, state='S')
        class Backend:
            mandatory_failed = False
            def identity(self, pid, deadline): return dict(row)
            def read(self, pid, name, deadline): return b''
            def children(self, pid, deadline): return []
            def executable(self, pid, identity, deadline):
                fd = os.open(current[0], os.O_RDONLY)
                info = os.fstat(fd)
                return dict(fd=fd, pid=pid, starttime=10, link=str(current[0]), device=info.st_dev,
                            inode=info.st_ino, bytes=info.st_size, mtime_ns=info.st_mtime_ns, ctime_ns=info.st_ctime_ns)
        observer = self.d.Observer(70000, self.d.time.monotonic_ns() + 10**9, Backend())
        with patch.object(self.d.os, 'read', side_effect=AssertionError('no executable warmup')):
            observer.sample()
            current[0] = binary_b
            observer.sample()
        self.assertEqual(len(observer.executables), 2)
        hashes = observer.finish(self.d.time.monotonic_ns() + 10**9)
        self.assertEqual([row['sha256'] for row in hashes],
                         [self.d.hashlib.sha256(value).hexdigest() for value in (b'first', b'second')])
        self.assertTrue(observer.complete)

    def test_failed_prefix_retention_preserves_owned_scratch_and_failure_receipt(self):
        class Process:
            pid = 70000
            def poll(self): return 0
        with patch.object(self.d.subprocess, 'Popen', return_value=Process()), \
             patch.object(self.d, 'Observer', side_effect=ValueError('fixture unavailable observer')), \
             patch.object(self.d, 'cleanup_owned', return_value={'contained': True, 'receipts': []}), \
             patch.object(self.d, 'retain_output', side_effect=OSError('fixture retention denied')):
            result = self.d.run_target(self.root, 'b' * 32)
        scratch = list(self.base.glob('perf-preflight-scratch-*'))
        self.assertEqual(len(scratch), 1, 'only surviving prefix must not be silently discarded')
        self.assertEqual(result['scratch']['path'], str(scratch[0]))
        self.assertFalse(result['scratch']['disposed'])
        self.assertFalse(result['accepted'])
        self.assertTrue((self.root / 'result.json').exists())

    def test_target_success_is_independent_of_failed_evidence_retention(self):
        class Process:
            pid = 70000
            def poll(self): return 0
        with patch.object(self.d.subprocess, 'Popen', return_value=Process()), \
             patch.object(self.d, 'Observer', side_effect=ValueError('fixture observation failed')), \
             patch.object(self.d, 'cleanup_owned', return_value={'contained': True, 'receipts': []}), \
             patch.object(self.d, 'retain_output', side_effect=OSError('fixture prefix unavailable')):
            result = self.d.run_target(self.root, 'b' * 32)
        self.assertTrue(result['target_succeeded'], 'zero command exit survives independent evidence failure')
        self.assertFalse(result['evidence_complete'])
        self.assertFalse(result['accepted'])

    def test_collect_refuses_nonlinux_or_effective_root_before_fixed_target(self):
        self.d.write_json(self.root / 'tooling-receipt.json', {})
        for platform, effective_uid in (('darwin', os.getuid()), ('linux', 0)):
            failure = self.root / 'collection-failure.json'
            if failure.exists(): failure.unlink()
            with patch.object(self.d.sys, 'platform', platform), \
                 patch.object(self.d.os, 'geteuid', return_value=effective_uid), \
                 patch.object(self.d, 'verify_tooling'), \
                 patch.object(self.d, 'run_target', side_effect=AssertionError('unsupported target launched')):
                result = self.d.collect(self.base, self.root, 'b' * 32)
            self.assertFalse(result['accepted'])
            self.assertFalse(result['evidence_complete'])
            self.assertIn('ordinary Linux', result['error'])

    def test_uncontained_tree_refuses_deferred_executable_hashes(self):
        binary = self.base / 'uncontained-fixture-executable'
        binary.write_bytes(b'never hash while owned descendants may still live')
        opened = os.open(binary, os.O_RDONLY)
        class Process:
            pid = 70000
            def poll(self): return 0
        class Observer:
            complete = True
            witnesses = {}
            snapshots = [{'identity': {'pid': 70000}}]
            errors = []
            executables = [{'fd': opened, 'pid': 70000}]
            def __init__(self, *args): pass
            def sample(self): pass
            def finish(self, deadline): raise AssertionError('uncontained executable hash attempted')
        with patch.object(self.d.subprocess, 'Popen', return_value=Process()), \
             patch.object(self.d, 'Observer', Observer), \
             patch.object(self.d, 'cleanup_owned', return_value={'contained': False, 'receipts': []}):
            result = self.d.run_target(self.root, 'b' * 32)
        self.assertFalse(result['accepted'])
        self.assertFalse(result['evidence_complete'])
        with self.assertRaises(OSError): os.fstat(opened)

    def test_retained_observer_cap_keeps_bounded_files_and_fails_closed(self):
        class Process:
            pid = 70000
            def poll(self): return 0
        class Observer:
            complete = True
            witnesses = {}
            snapshots = [{'optional': {'fixture': 'x' * 200000}, 'index': value} for value in range(64)]
            errors = []
            def __init__(self, *args): pass
            def sample(self): pass
            def finish(self, deadline): return []
        with patch.object(self.d.subprocess, 'Popen', return_value=Process()), \
             patch.object(self.d, 'Observer', Observer), \
             patch.object(self.d, 'cleanup_owned', return_value={'contained': True, 'receipts': []}):
            result = self.d.run_target(self.root, 'b' * 32)
        snapshots = list(self.root.glob('observation-*.json'))
        self.assertLess(len(snapshots), 64)
        self.assertTrue(all(path.stat().st_size <= (1 << 20) for path in snapshots))
        observer_size = sum(path.stat().st_size for path in snapshots) + (self.root / 'observer.json').stat().st_size
        self.assertLessEqual(observer_size, 8 << 20)
        self.assertLessEqual(self.d.evidence_bytes(self.root), 16 << 20)
        self.assertFalse(result['evidence_complete'])
        self.assertFalse(result['accepted'])

    def test_oversize_single_snapshot_is_refused_without_writing_overcap(self):
        class Process:
            pid = 70000
            def poll(self): return 0
        class Observer:
            complete = True
            witnesses = {}
            snapshots = [{'fixture': 'x' * ((1 << 20) + 1)}]
            errors = []
            def __init__(self, *args): pass
            def sample(self): pass
            def finish(self, deadline): return []
        with patch.object(self.d.subprocess, 'Popen', return_value=Process()), \
             patch.object(self.d, 'Observer', Observer), \
             patch.object(self.d, 'cleanup_owned', return_value={'contained': True, 'receipts': []}):
            result = self.d.run_target(self.root, 'b' * 32)
        self.assertEqual(list(self.root.glob('observation-*.json')), [])
        self.assertFalse(result['accepted'])
        self.assertFalse(result['evidence_complete'])

    def observed_zero(self, fault):
        clock = [0]
        dispose = shutil.rmtree

        def cleanup(path):
            dispose(path)
            if fault == 'disposal':
                clock[0] += self.d.FINALIZE_NS + 1

        class Process:
            pid = 70000
            def poll(self): return 0

        class Observer:
            complete = True
            witnesses = {}
            errors = []
            snapshots = [{'valid': True}]
            def __init__(self, pid, deadline): self.deadline = deadline
            def finish(self, deadline): return []
            def sample(self):
                if fault == 'late':
                    clock[0] = self.deadline + 1
                if fault == 'monitor':
                    raise OSError('monitor failed')

        with (patch.object(self.d.time, 'monotonic_ns', lambda: clock[0]),
              patch.object(self.d.subprocess, 'Popen', return_value=Process()),
              patch.object(self.d, 'Observer', Observer),
              patch.object(self.d.shutil, 'rmtree', cleanup),
              patch.object(self.d, 'cleanup_owned', return_value={'contained': True})):
            result = self.d.run_target(self.root, 'b' * 32)
        self.assertEqual(result['exit_code'], 0)
        return result

    def test_observed_zero_on_time(self):
        self.assertTrue(self.observed_zero(None)['accepted'])

    def test_observed_zero_after_deadline(self):
        result = self.observed_zero('late')
        self.assertTrue(result['timed_out'])
        self.assertFalse(result['accepted'])

    def test_observed_zero_after_monitor_error(self):
        result = self.observed_zero('monitor')
        self.assertFalse(result['evidence_complete'])
        self.assertFalse(result['accepted'])

    def test_observed_zero_after_disposal_overrun(self):
        result = self.observed_zero('disposal')
        self.assertFalse(result['evidence_complete'])
        self.assertFalse(result['accepted'])

    def test_actual_procfs_executable_exec_race_cannot_mix_path_and_inode(self):
        fake = self.base / 'fake-linux-procfs-exec-race'
        pid = 70000
        directory = fake / str(pid)
        directory.mkdir(parents=True)
        fields = ['S', str(os.getpid()), str(pid), str(pid)] + ['0'] * 15 + ['987'] + ['0'] * 5
        (directory / 'stat').write_text(str(pid) + ' (fixture) ' + ' '.join(fields))
        (directory / 'status').write_text('Uid:\t%d\t%d\t%d\t%d\n' % ((os.getuid(),) * 4))
        binary_a, binary_b = self.base / 'race-exe-A', self.base / 'race-exe-B'
        binary_a.write_bytes(b'first-generation-fixture')
        binary_b.write_bytes(b'second-generation-fixture')
        executable = directory / 'exe'
        executable.symlink_to(binary_a)
        backend = self.d.Procfs(fake)
        deadline = self.d.time.monotonic_ns() + 10**9
        expected = backend.identity(pid, deadline)
        links = []
        real_readlink = os.readlink
        def readlink(path):
            path = Path(path)
            links.append(path)
            if path == executable:
                # Old path-first implementation gets A, then opens generation B.
                selected = real_readlink(executable)
            else:
                # Explicit fake Linux /proc/self/fd view; fstat uses the actual FD.
                self.assertEqual(path.parent, fake / 'self' / 'fd')
                info = os.fstat(int(path.name))
                selected = str(binary_a if info.st_ino == binary_a.stat().st_ino else binary_b)
            executable.unlink()
            executable.symlink_to(binary_b)
            return selected
        with patch.object(self.d.os, 'readlink', side_effect=readlink), \
             patch.object(self.d.os, 'read', wraps=os.read):
            row = backend.executable(pid, expected, deadline)
        self.assertIsNotNone(row)
        self.addCleanup(os.close, row['fd'])
        actual = os.fstat(row['fd'])
        self.assertEqual(Path(row['link']).stat().st_ino, actual.st_ino,
                         'executable pathname must identify the held inode, never a previous exec')
        self.assertEqual(row['inode'], actual.st_ino)
        self.assertEqual(links, [fake / 'self' / 'fd' / str(row['fd'])])
        self.assertEqual(row['link_binding'], 'retained-descriptor')
        self.assertFalse(backend.mandatory_failed)

    def test_collect_post_source_failure_preserves_known_target_and_containment(self):
        self.check_post_failure(ValueError('post-target source drift'))

    def test_post_target_git_timeout_preserves_failure_receipt(self):
        self.check_post_failure(subprocess.TimeoutExpired(['git', 'status'], 10))

    def check_post_failure(self, error):
        self.d.write_json(self.root / 'tooling-receipt.json', {})
        raw = dict(accepted=True, target_succeeded=True, evidence_complete=True,
                   contained=True, attribution_supported=False, exit_code=0,
                   pid=70000, target_deadline_ns=12345, **self.d.FLAGS)
        self.d.write_json(self.root / 'result.json', raw)
        before = (self.root / 'result.json').read_bytes()
        with patch.object(self.d.sys, 'platform', 'linux'), \
             patch.object(self.d.os, 'geteuid', return_value=os.getuid()), \
             patch.object(self.d, 'verify_tooling', side_effect=[None, error]), \
             patch.object(self.d, 'run_target', return_value=raw):
            result = self.d.collect(self.base, self.root, 'b' * 32)
        self.assertTrue(result['target_succeeded'])
        self.assertTrue(result['contained'])
        self.assertEqual(result['exit_code'], 0)
        self.assertEqual(result['pid'], 70000)
        self.assertFalse(result['accepted'])
        self.assertFalse(result['evidence_complete'])
        self.assertIn(str(error), result['collection_error'])
        self.assertEqual(result['collection_stage'], 'post-target-source-verification')
        marker = json.loads((self.root / 'collection-failure.json').read_text())
        self.assertEqual(marker, result)
        self.assertEqual((self.root / 'result.json').read_bytes(), before)
        self.assertTrue(raw['accepted'], 'known target result remains immutable')


if __name__ == '__main__':
    unittest.main()
