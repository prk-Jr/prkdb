"""Exercise the complete capture script with canned bench output, without running Rust."""
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import tomllib
import unittest

HERE = Path(__file__).resolve().parent
CRITERION = {
    "storage_bench": [
        f"storage_{group}/{mode}/{case}"
        for mode in ("durable", "fast")
        for group, case in [
            ("put", "single_put"), ("batch", "batch_put_100"), ("get", "single_get"),
            ("mixed", "mixed_70_30"), ("cache", "cache_hit_rate"),
        ]
    ],
    "recovery_bench": [
        f"recovery/{mode}/open_async_after_{source}"
        for mode in ("durable", "fast")
        for source in ("large_wal", "checkpoint_at_tail")
    ],
    "e2e_throughput_bench": [
        "e2e/durable/batch_100_wal", "e2e/fast/batch_100_wal",
        "e2e_throughput/single_event_1kb",
        *[f"e2e_batch_{n}/batch_put_poll" for n in (10, 100, 1000)],
    ],
    "cluster_write_bench": ["cluster_write/put_3_node_quorum"],
    "batch_bench": ["batch/100"],
    "query_bench": ["query/get"],
    "consumer_bench": ["consumer/poll"],
}


def wal_fixture():
    yield "- warm-up 1000 ms, measure 3000 ms, reps 3, tokio worker threads = 4"
    for ops, p50, p99 in [(901, 2, 10), (701, 3, 30), (801, 1, 20)]:
        for cell in ("adapter_put", "adapter_put_durable", "wal_fast", "wal_durable",
                     "compaction_concurrent_put", "model_memcpy_only"):
            for w in (1, 8, 64):
                for v in (1, 64):
                    yield f"| {cell}/{w}w/{v}k | {w} | {v} KiB | {ops} | 1.0 | {p50} | {p99} | 40 | 1 |"
    yield "| stream_read/tail/1k | 1 | 1 KiB | 2 | 3 | 4 | 5 | 6 | 7 |"


class Capture(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        scripts = self.root / "scripts"
        scripts.mkdir()
        for name in ("capture_baseline.sh", "wal_fast_rule.py"):
            shutil.copy(HERE / name, scripts)
        cargo = self.root / "cargo"
        cargo.write_text("""#!/bin/bash
set -eu
[[ $4 == --bench ]]
echo "$5" >> invocations
if [[ $5 == wal_write_path ]]; then [[ $SPIKE_REPS == 3 ]]; fi
cat "$5"
""")
        cargo.chmod(0o755)
        for bench, ids in CRITERION.items():
            (self.root / bench).write_text("".join(
                f"test {name} ... bench:  1,234 ns/iter (+/- 1)\n" for name in ids))
        (self.root / "wal_write_path").write_text("\n".join(wal_fixture()) + "\n")
        self.out = self.root / "output.toml"
        self.out.write_text("old baseline")

    def capture(self):
        git_dir = subprocess.check_output(
            ["git", "rev-parse", "--absolute-git-dir"], cwd=HERE, text=True
        ).strip()
        return subprocess.run(
            ["bash", "scripts/capture_baseline.sh", self.out], cwd=self.root,
            env=dict(os.environ, PATH=f"{self.root}:{os.environ['PATH']}", GIT_DIR=git_dir),
            capture_output=True, text=True,
        )

    def test_routing_and_medians(self):
        result = self.capture()
        self.assertEqual(result.returncode, 0, result.stderr)
        data = tomllib.loads(self.out.read_text())
        self.assertCountEqual((self.root / "invocations").read_text().splitlines(),
                              [*CRITERION, "wal_write_path"])
        for bench, ids in CRITERION.items():
            for name in ids:
                mode = "mode_independent"
                if "/durable/" in name or bench == "cluster_write_bench":
                    mode = "durable"
                elif "/fast/" in name:
                    mode = "fast"
                self.assertEqual(data[mode][bench][name], 1234)
        self.assertEqual(data["durable"]["cluster_write_bench"]["fast"],
                         "n/a: no mode knob in PartitionManager")
        for mode, count in [("durable", 12), ("fast", 18), ("mode_independent", 6)]:
            self.assertEqual(len(data[mode]["wal_write_path"]), count)
        for mode, cell in [("durable", "adapter_put_durable"), ("fast", "adapter_put")]:
            self.assertEqual(data[mode]["wal_write_path"][cell + "/1w/1k"],
                             {"ops_s": 801, "p50_us": 2, "p99_us": 20})

    def test_wal_rejects_invalid_medians_or_wrong_repetitions(self):
        fixture = "\n".join(wal_fixture())
        for old, new in [("| 2 | 10 |", "| NaN | 10 |"), ("reps 3", "reps 2")]:
            with self.subTest(new=new):
                result = subprocess.run(
                    ["python3", "scripts/wal_fast_rule.py", "--emit-toml", "wal_write_path",
                     "--reps", "3"], cwd=self.root, input=fixture.replace(old, new),
                    capture_output=True, text=True,
                )
                self.assertEqual(result.returncode, 2)
                self.assertEqual(result.stdout, "")

    def test_missing_workload_pair_preserves_baseline(self):
        for bench, case in [
            ("storage_bench", "single_get"),
            ("recovery_bench", "open_async_after_large_wal"),
            ("e2e_throughput_bench", "batch_100_wal"),
        ]:
            with self.subTest(bench=bench):
                path = self.root / bench
                original = path.read_text()
                self.out.write_text("old baseline")
                if bench == "e2e_throughput_bench":
                    # Keep matching nonempty mode tables even for the sole WAL pair.
                    path.write_text(original.replace(case, "wrong_workload"))
                else:
                    path.write_text("".join(
                        line for line in original.splitlines(keepends=True) if case not in line
                    ))
                result = self.capture()
                path.write_text(original)
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(self.out.read_text(), "old baseline")

    def test_partial_criterion_rows_do_not_replace_previous_capture(self):
        for bench, row in [
            ("storage_bench", "test storage_get/fast/get ... bench: 43 ns/iter (+/- 1)"),
            ("query_bench", "test query/index ... bench: broken ns/iter (+/- 1)"),
            ("batch_bench", "test batch/200 ... bench: 0 ns/iter (+/- 0)"),
            ("consumer_bench", "test consumer/poll ... bench: 1234 ns/iter (+/- 1)"),
        ]:
            with self.subTest(bench=bench):
                self.out.write_text("old baseline")
                path = self.root / bench
                original = path.read_text()
                path.write_text(original + row + "\n")
                result = self.capture()
                path.write_text(original)
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(self.out.read_text(), "old baseline")

    def test_missing_tables_and_short_wal_do_not_replace_previous_capture(self):
        for bench in ("storage_bench", "e2e_throughput_bench", "cluster_write_bench",
                      "batch_bench", "wal_write_path"):
            with self.subTest(bench=bench):
                self.out.write_text("old baseline")
                path = self.root / bench
                original = path.read_text()
                # The WAL fixture ends in a stream row outside the baseline grid.
                remove = 2 if bench == "wal_write_path" else 1
                path.write_text("".join(original.splitlines(keepends=True)[:-remove]))
                result = self.capture()
                path.write_text(original)
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(self.out.read_text(), "old baseline")


if __name__ == "__main__":
    unittest.main()
