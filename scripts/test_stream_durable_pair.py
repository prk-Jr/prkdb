"""Offline contracts only. Never launch the measurement from test discovery."""
from unittest import mock
import time
import tempfile
import subprocess
import os
import json
import unittest
from pathlib import Path
from unittest.mock import patch
import stream_durable_pair as pair


def output(cell, n=9000):
    extra = '3000 | ' if cell == pair.STREAM else ''
    return (f'# wal_write_path\n{pair.CONFIG}\n{pair.WRITE_HEADER}\n{pair.STREAM_HEADER}\n'
            f'| {cell} | 1 | 1 KiB | 3000 | 3.1 | 245 | 456 | 700 | {extra}1 2 3 |\n'
            f'DIAGNOSTIC {cell} {n}\n')


class PairTests(unittest.TestCase):
    def test_frozen_sequence(self):
        plan = pair.schedule()
        self.assertEqual(len(plan), 32)
        self.assertEqual([r["block"] for r in plan[::4]], "U1 T1 T2 U2 T3 U3 U4 T4".split())
        for index, order in enumerate(["AS BS AW BW", "BW AW BS AS", "BS AS BW AW", "AW BW AS BS"], 1):
            for mode in "UT":
                cells = [r["side"] + ("S" if r["cell"] == pair.STREAM else "W")
                         for r in plan if r["block"] == mode + str(index)]
                self.assertEqual(cells, order.split())

    def test_exact_counters(self):
        for cell in pair.CELLS:
            self.assertEqual(pair.parse_output(output(cell), cell)["count"], 9000)
        text = output(pair.STREAM)
        for invalid in (text.replace("b1", "b100"), text+text, text.replace("9000","9010"),
                        text.replace("3.1","nan"), text.replace("245","500"),
                        text.replace("reps 1","reps 3"), text.replace("1 KiB","64 KiB"),
                        text.replace("3000 | 1 2 3","4500 | 1 2 3"), text + "| other |\n"):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                pair.parse_output(invalid, pair.STREAM)

    def test_comparisons_never_waive_hold(self):
        runs = [dict(r, **pair.parse_output(output(r["cell"]), r["cell"])) for r in pair.schedule()]
        result = pair.compare(runs)
        self.assertEqual(len(result["candidate_vs_base"]), 16)
        self.assertEqual(len(result["instrumentation"]), 16)
        self.assertFalse(result["timing_eligible"])
        self.assertFalse(result["adopt"])
        for broken in (runs[:-1], runs[::-1], runs + runs[:1]):
            with self.assertRaises(ValueError):
                pair.compare(broken)

    def test_no_build_until_qualification(self):
        with patch.object(pair, 'build_variants') as build, patch.object(
                pair, 'qualification', side_effect=ValueError('unqualified')):
            with self.assertRaisesRegex(ValueError, 'unqualified'):
                pair.experiment(Path('/repo'), Path('/evidence'), Path('/tools'), 1000)
            build.assert_not_called()



class BuildTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.repo = Path(temp.name).resolve() / "repo"
        self.repo.mkdir()
        self.out = self.repo.parent / "out"
        self.out.mkdir()

        def git(*args):
            return subprocess.check_output(
                ["git", "-c", "user.name=test", "-c", "user.email=test@example.org",
                 "-c", "commit.gpgsign=false", "-c", "core.hooksPath=/dev/null", *args],
                cwd=self.repo,
            )

        git("init", "-q")
        (self.repo / "Cargo.lock").write_text("lock")
        bench = self.repo / "crates/prkdb/benches/wal_write_path.rs"
        paths = [bench, self.repo / "crates/prkdb-core/src/wal/log.rs",
                 self.repo / "crates/prkdb/src/stream_log/log.rs"]
        for path in paths:
            path.parent.mkdir(parents=True)
            path.write_text("base\n")
        self.sources = {}
        for name in "AB":
            (self.repo / "revision").write_text(name)
            git("add", ".")
            git("commit", "-qm", name)
            self.sources[name] = git("rev-parse", "HEAD").decode().strip()
        self.patches = self.repo / "scripts/testdata/stream_durable"
        self.patches.mkdir(parents=True)
        bench.write_text("selector\n")
        (self.patches / "selector.patch").write_bytes(git("diff"))
        git("add", ".")
        for path in paths:
            path.write_text("marker\n")
        (self.patches / "markers.patch").write_bytes(git("diff"))
        git("restore", "--staged", "--worktree", "crates")
        git("add", ".")
        git("commit", "-qm", "overlays")
        self.fault = None

    def fake_build(self, src, target, env, deadline):
        self.assertEqual(env["CARGO_INCREMENTAL"], "0")
        self.assertEqual(Path(env["CARGO_TARGET_DIR"]), target)
        self.assertFalse(any(target.iterdir()))
        if self.fault == "source":
            (src / "extra").write_text("unexpected")
        binary = target / "release/deps/wal_write_path-abc"
        binary.parent.mkdir(parents=True)
        binary.write_text("same" if self.fault == "identical" else src.parent.name)
        binary.chmod(0o755)
        event = dict(reason="compiler-artifact", target=dict(name="wal_write_path", kind=["bench"]),
                     fresh=self.fault == "fresh", executable=str(binary))
        (src.parent / "build.jsonl").write_text(json.dumps(event) + "\n")

    def build(self):
        def identity(binary, marked, deadline):
            return pair._elf_identity(
                "Build ID: " + pair._build_digest(binary)[:40],
                "0000 t wal_write_path::main\n" + ("0010 T stream_durable_flush\n" if marked else ""),
                marked,
            )

        with mock.patch.object(pair, "_SOURCES", self.sources), \
                mock.patch.object(pair, "_compile_bench", self.fake_build), \
                mock.patch.object(pair, "_inspect_binary", identity), \
                mock.patch.object(pair, "_toolchain", return_value={"rustc": "1.98.1", "cargo": "1.98.1"}):
            return pair.build_variants(self.repo, self.out, time.monotonic() + 30)

    def test_four_distinct_artifacts_and_tamper_detection(self):
        variants = self.build()
        self.assertEqual(set(variants), {(name, marked) for name in "AB" for marked in (False, True)})
        for binary in variants.values():
            pair.verify_binary(binary)
            self.assertFalse((binary.parent / "target").exists())
        binary.write_text("changed")
        with self.assertRaises(ValueError):
            pair.verify_binary(binary)

    def test_reject_stale_outputs(self):
        (self.out / "stale").touch()
        with self.assertRaises(ValueError):
            self.build()

    def test_reject_patch_drift(self):
        (self.patches / "markers.patch").write_text("changed")
        with self.assertRaises(ValueError):
            self.build()

    def test_reject_source_drift(self):
        self.fault = "source"
        with self.assertRaises(ValueError):
            self.build()

    def test_reject_fresh_cargo_artifact(self):
        self.fault = "fresh"
        with self.assertRaises(ValueError):
            self.build()

    def test_reject_identical_artifacts(self):
        self.fault = "identical"
        with self.assertRaises(ValueError):
            self.build()

    def test_lld_build_id_and_disambiguator(self):
        symbols = "1234 t wal_write_path[aa0123]::main\n"
        for build_id in ("0000000000000000", "a"*17, "b"*31, "c"*39):
            with self.assertRaises(ValueError):
                pair._elf_identity("    Build ID: "+build_id, symbols, False)
        value = pair._elf_identity("    Build ID: ab1234567890cdef", symbols, False)
        self.assertEqual(value["build_id"], "ab1234567890cdef")

    def test_elf_evidence(self):
        symbols = "0000 t wal_write_path::main\n"
        for notes, table, marked in [
            ("", symbols, False), ("Build ID: " + "a"*40, "", False),
            ("Build ID: " + "a"*40, symbols, True),
            ("Build ID: " + "a"*40, symbols + "0010 T stream_durable_flush\n", False),
        ]:
            with self.assertRaises(ValueError):
                pair._elf_identity(notes, table, marked)


class SchedulerJoinTests(unittest.TestCase):
    def setUp(self):
        self.scheduler = dict(category="scheduler", native_pid=2, window_ns=[1, 500],
                              thread_lifetimes_ns={"2": [1, 500], "3": [10, 480]},
                              offcpu=[dict(tid=3, begin_ns=21, end_ns=32, state="D"),
                                      dict(tid=3, begin_ns=40, end_ns=43, state="R+")],
                              wakeup_to_run=[dict(tid=3, begin_ns=30, end_ns=32)])

    def test_clips_sleep_preemption_and_run(self):
        timeline = pair.SchedulerTimeline(self.scheduler, 2)
        self.assertEqual(timeline.split(3, 25, 44), dict(blocked=5, runnable=5, running=9))
        self.assertEqual(timeline.split(3, 21, 22), dict(blocked=1, runnable=0, running=0))

    def test_incomplete_or_ambiguous_sleep_is_rejected(self):
        for starts in ([], [20], [25, 30]):
            self.scheduler["wakeup_to_run"] = [dict(tid=3, begin_ns=t, end_ns=32) for t in starts]
            with self.assertRaises(ValueError):
                pair.SchedulerTimeline(self.scheduler, 2).split(3, 20, 35)

    def test_rejects_bad_process_thread_and_clock(self):
        with self.assertRaises(ValueError):
            pair.SchedulerTimeline(self.scheduler, 7)
        timeline = pair.SchedulerTimeline(self.scheduler, 2)
        for tid, start, end in [(4, 90, 100), (3, 8, 20), (3, 450, 490), (2, 60, 45)]:
            with self.assertRaises(ValueError):
                timeline.split(tid, start, end)

    def fixture(self, path, stream=True):
        stages = ("begin encode_start encode_end enqueue dequeue write_start write_end "
                  "sync_start sync_end hook_start hook_end ack resume end")
        if not stream:
            stages = stages.replace("hook_start hook_end ", "")
        rows = ["pid\ttid\tmonotonic_ns\top\tbatch\tstage\tmeasured\tbytes\tdev\tino\toffset\tlatency_ns"]
        for op in (1, 2, 3):
            for i, stage in enumerate(stages.split()):
                stamp = 60 + (op-1)*100 + i*op
                tid = 3 if 4 <= i <= stages.split().index("ack") else 2
                rows.append(f"2\t{tid}\t{stamp}\t{op}\t{op}\t{stage}\t{int(op>1)}\t1100\t1\t9\t{24+(op-1)*1100}\t{op*15}")
        path.write_text("\n".join(rows)+"\n")

    def test_both_cells_tail_and_byte_reconciliation(self):
        import tempfile
        from pathlib import Path
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "markers"
            for stream, cell in [(True, "stream_append/durable/1w/1k/b1"), (False, "wal_durable/1w/1k")]:
                self.fixture(path, stream)
                result = pair.join_marked(path, self.scheduler, 2, cell, 2)
                self.assertEqual(result["frame_bytes"], 2200)
                op = result["tails"]["p99.9"]
                self.assertEqual(op["operation_id"], 3)
                self.assertEqual(sum(op["totals_ns"].values()), op["elapsed_ns"])
                self.assertEqual("hook" in op["phases"], stream)

    def test_actual_benchmark_latency_selects_tail_after_deschedule(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "markers"
            self.fixture(path)
            path.write_text(path.read_text().replace("\t1124\t30\n", "\t1124\t60\n"))
            op = pair.join_marked(path, self.scheduler, 2, pair.STREAM, 2)["tails"]["p99"]
            self.assertEqual(op["operation_id"], 2)
            self.assertEqual(op["boundary_ns"], 34)

    def test_reject_invalid_markers(self):
        import tempfile
        from pathlib import Path
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "markers"
            self.fixture(path)
            good = path.read_text()
            for old, new in [("monotonic_ns", "realtime_ns"), ("ack", "resume"), ("2224", "2225"),
                             ("\t3\t3\tbegin", "\t3\t2\tbegin"), ("\t160\t", "\t8\t"),
                             ("\t1100\t", "\t1101\t"), ("\t9\t", "\t8\t")]:
                with self.subTest(old=old), self.assertRaises(ValueError):
                    path.write_text(good.replace(old, new, 1))
                    pair.join_marked(path, self.scheduler, 2, "stream_append/durable/1w/1k/b1", 2)

    def test_joint_sync_wait_and_returning_worker_on_the_same_tail(self):
        import tempfile
        from pathlib import Path
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "markers"
            self.fixture(path)
            self.scheduler["thread_lifetimes_ns"]["4"] = [5, 490]
            path.write_text(path.read_text().replace("2\t2\t296", "2\t4\t296")
                            .replace("2\t2\t299", "2\t4\t299"))
            self.scheduler["offcpu"].extend([dict(tid=3, begin_ns=281, end_ns=284, state="D"),
                                            dict(tid=4, begin_ns=290, end_ns=295, state="R")])
            self.scheduler["wakeup_to_run"].append(dict(tid=3, begin_ns=283, end_ns=284))
            result = pair.join_marked(path, self.scheduler, 2, "stream_append/durable/1w/1k/b1", 2)
            op = result["tails"]["p99"]
            self.assertEqual(op["phases"]["sync"], dict(tid=3, blocked=2, runnable=1, running=0))
            self.assertEqual(op["phases"]["resume"], dict(tid=4, blocked=0, runnable=2, running=1))
            self.assertEqual(op["totals_ns"], dict(blocked=2, runnable=3, running=34))
            with self.assertRaises(ValueError):
                pair.join_marked(path, self.scheduler, 2, "stream_append/durable/1w/1k/b1", 3)


class WorkflowTests(unittest.TestCase):
    def test_controls_cannot_be_partial_or_overdue(self):
        donor = mock.Mock()
        good = dict(complete=True, benchmark_invocations=0, end_ns=10, deadline_ns=10,
                    controls=[{}, {}, {}])
        pair.verify_controls(donor, good)
        self.assertEqual([c.args[0] for c in donor.validate_control.call_args_list],
                         ["protected", "deadline", "rescue"])
        for change in (dict(controls=[{}, {}]), dict(end_ns=11), dict(complete=False),
                       dict(benchmark_invocations=1)):
            with self.assertRaises(ValueError):
                pair.verify_controls(donor, {**good, **change})

    def test_workflow_qualifies_before_the_only_run(self):
        repo = Path(__file__).resolve().parents[1]
        text = (repo / pair.FILES[0]).read_text()
        self.assertEqual(text.count("stream_durable_pair.py run"), 1)
        self.assertIn(pair.DONOR, text)
        self.assertIn("timeout-minutes: 60", text)
        blocks = ["qualify-recorders", "check-recorders", "qualification.py controls",
                  "stream_durable_pair.py run"]
        self.assertEqual(sorted(blocks, key=text.index), blocks)
        self.assertNotIn("continue-on-error", text)
        self.assertEqual(set(json.loads(pair.manifest(repo))), set(pair.FILES))

    def test_qualification_inventories_precede_build(self):
        workflow = (Path(__file__).resolve().parents[1] / pair.FILES[0]).read_text()
        self.assertIn('GITHUB_WORKSPACE="$PWD/tools" PYTHONPATH=', workflow)
        for root in ("CTRL", "QUAL"):
            self.assertLess(workflow.index('rescue-upload --root "$' + root + '"'),
                            workflow.index("stream_durable_pair.py run"))

    def test_failed_build_terminates_compiler_group(self):
        with tempfile.TemporaryDirectory() as folder:
            proc = mock.MagicMock(pid=12345)
            proc.__enter__.return_value = proc
            proc.communicate.side_effect = subprocess.TimeoutExpired("cargo", 1)
            proc.wait.side_effect = [subprocess.TimeoutExpired('cargo', 1), -9]
            with mock.patch.object(pair.subprocess, 'Popen', return_value=proc) as launch, \
                    mock.patch.object(pair.os, 'killpg') as terminate:
                with self.assertRaises(subprocess.TimeoutExpired):
                    pair._compile_bench(Path(folder)/'src', Path(folder)/'target', {}, time.monotonic()+1)
                self.assertTrue(launch.call_args.kwargs["start_new_session"])
                terminate.assert_called_once_with(12345, 9)

    def test_reject_competing_process_and_host_drift_even_on_last_row(self):
        good = dict(affinity=[0, 1, 2, 3], temporary_device=3, competing_processes=[])
        pair.verify_host(good, good)
        for change in (dict(affinity=[0, 1]), dict(temporary_device=2),
                       dict(competing_processes=[dict(comm="wal-diag-A")]),
                       dict(competing_processes=[dict(comm="rustc")])):
            with self.assertRaises(ValueError):
                pair.verify_host(good, {**good, **change})


class HostedTests(unittest.TestCase):
    def setUp(self):
        self.repo = Path(__file__).resolve().parents[1]
        self.caller = (self.repo / ".github/workflows/remediation-gate.yml").read_text()
        self.called = (self.repo / ".github/workflows/stream-durable.yml").read_text()

    def test_caller_dispatch_is_pinned(self):
        self.assertIn(".github/workflows/remediation-gate.yml", pair.FILES)
        self.assertIn("uses: ./.github/workflows/stream-durable.yml", self.caller)
        self.assertIn("revision: ${{ needs.resolve.outputs.sha }}", self.caller)
        self.assertIn("manifest: ${{ inputs.manifest }}", self.caller)
        self.assertIn("  workflow_call:", self.called)
        self.assertNotIn("workflow_dispatch:", self.called)
        self.assertIn("runs-on: ubuntu-24.04", self.called)
        self.assertNotIn("stream-durable-isolated", self.called)
        self.assertIn("inputs.probe == 'stream-durable-pair'", self.caller)

    def test_host_and_dispatch_are_checked_before_qualification(self):
        sha = 'a' * 40
        env = dict(GITHUB_REPOSITORY='prk-Jr/prkdb', GITHUB_RUN_ATTEMPT='1',
                   GITHUB_REF='refs/heads/wip-2.15b.6-hosted', GITHUB_EVENT_NAME='workflow_dispatch',
                   GITHUB_SHA=sha, GITHUB_WORKFLOW_SHA=sha, HOST_KIND='github-hosted',
                   REVIEWED_REVISION=sha, EXPECTED_MANIFEST='b' * 64)
        env['GITHUB_WORKFLOW_REF'] = env['GITHUB_REPOSITORY'] + '/.github/workflows/remediation-gate.yml@' + env['GITHUB_REF']
        pair.verify_dispatch(env, 'Linux', 'x86_64', 4)
        for key in env:
            with self.subTest(key=key), self.assertRaises(ValueError):
                pair.verify_dispatch({**env, key: 'invalid'}, 'Linux', 'x86_64', 4)
        for host in [('Darwin','x86_64',4), ('Linux','arm64',4), ('Linux','x86_64',2)]:
            with self.assertRaises(ValueError):
                pair.verify_dispatch(env, *host)

    def test_corrected_package_is_pinned_before_use(self):
        expected = '298cdf12f5e86035f70dd0ba20aef1655c804330'
        self.assertEqual(pair.DONOR, expected)
        self.assertIn(f'ref: {expected}\n          path: tools', self.called)
        guard = f'test "$(git -C tools rev-parse HEAD)" = {expected}'
        self.assertLess(self.called.index(guard), self.called.index('stream_durable_pair.py check'))
        self.assertLess(self.called.index('stream_durable_pair.py check'),
                        self.called.index('perf_trace_linux_qualification.py package'))
        self.assertIn("PYTHONDONTWRITEBYTECODE: '1'", self.called)

    def test_rejects_stale_or_dirty_tools_before_import(self):
        stale = '355fe9af70fda10a85b99caec37448175fac7317'
        previous = 'ecd63c0498d295e44be911f407dd6f4004391b05'
        lifecycle = '2b234b0624202ff3bd9b7a6220cfd193b8beb011'
        reap = '51380ad4a17f1b8d211e433a17480a9c0fcc5e3f'
        for rev, status in [(stale, ''), (previous, ''), (lifecycle, ''), (reap, ''), ('a'*40, ''), (pair.DONOR, ' M scripts/perf_trace_decode.py'),
                            (pair.DONOR, '?? scripts/unreviewed.py')]:
            with self.subTest(revision=rev, status=status), \
                    patch.object(subprocess, 'check_output', side_effect=[rev, status]), \
                    self.assertRaisesRegex(ValueError, 'qualification tools'):
                pair.qualification(Path('tools'))

    def test_original_qualification_and_offline_build_order(self):
        steps = ['stream_durable_pair.py check', 'qualify-recorders', 'check-recorders',
                 'Finalize QUAL', 'qualification.py controls', 'Finalize CTRL',
                 'protobuf-compiler', 'dtolnay/rust-toolchain@1.98.1',
                 'cargo fetch --locked', 'stream_durable_pair.py run']
        self.assertEqual(sorted(steps, key=self.called.index), steps)
        self.assertIn('--offline', pair._BUILD_CMD)
        self.assertEqual(self.called.count("CARGO_NET_OFFLINE: 'false'"), 1)
        self.assertIn("CARGO_NET_OFFLINE: 'true'", self.called)

    def test_probe_refusal_is_a_failure_not_a_skip(self):
        block = self.caller.split('      - name: Bind hosted diagnostic inputs\n')[1].split('      - uses:')[0]
        script = block.split('run: |\n')[1]
        env = dict(PROBE='stream-durable-pair', REF='a'*40, GITHUB_SHA='a'*40,
                   PHASE='2', MANIFEST='f'*64, GITHUB_RUN_ATTEMPT='1',
                   GITHUB_REF='refs/heads/wip-2.15b.6-hosted')
        def run(values):
            return subprocess.run(['bash', '-eu', '-c', script], env=values, capture_output=True).returncode
        self.assertEqual(run(env), 0)
        for key in env.keys() - {'PROBE'}:
            with self.subTest(key=key):
                self.assertNotEqual(run({**env, key:'wrong'}), 0)

    def test_staging_checks_every_workspace_manifest(self):
        import tomllib
        import shlex
        members = tomllib.loads((self.repo / "Cargo.toml").read_text())["workspace"]["members"]
        guard = next(line for line in self.called.splitlines() if "git diff --exit-code" in line)
        paths = shlex.split(guard.split(" HEAD -- ")[1])
        selected = subprocess.check_output(["git", "ls-files", "--", *paths],
                                           cwd=self.repo, text=True).splitlines()
        required = {"Cargo.toml", "Cargo.lock"} | {member + "/Cargo.toml" for member in members}
        self.assertEqual(required.difference(selected), set())
