"""Plan PR mutation jobs and verify the ordered inventory before each shard."""
import hashlib
import json
import math
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile

PACKAGES = ("prkdb", "prkdb-cli", "prkdb-types", "prkdb-core")


def command():
    # The feature owner must be present even for core-only baseline builds.
    # One worker. Nextest's threads-required isolates the timed compaction tests only
    # within its own process, so a second worker builds or tests beside them on the same
    # disk. In run 52454236549 that raised the median of compaction_does_not_stall_writers
    # from 0.75s (27 baselines) to 2.7s (61 mutants).
    args = ["cargo", "mutants", "--no-shuffle", "--timeout", "300",
            "--test-tool", "nextest", "--jobs", "1", "--cargo-arg=--package=prkdb",
            "--features", "prkdb/chaos"]
    for flag in ("--test-package", "--package"):
        for package in PACKAGES:
            args.extend([flag, package])
    return args


def diff(base):
    if not re.fullmatch("[0-9a-f]{40}", base):
        raise ValueError("Expected immutable pull request base SHA")
    changes = subprocess.check_output(["git", "diff", base + "...HEAD"])
    if not changes:
        raise ValueError("Empty PR diff: refusing to report unverified mutation coverage")
    return changes


def plan(rows):
    # A historical 115s per mutant, measured with several workers, leaves room for baseline builds within 45m.
    # Above the Actions matrix limit each job gets more work. Never truncate.
    total = min(256, max(1, math.ceil(len(rows) / 12)))
    digest = hashlib.sha256(json.dumps(rows).encode()).hexdigest()
    return {"shard": list(range(total)), "total": [total], "digest": [digest]}


def verify(rows, digest, shard, total):
    expected = plan(rows)
    if expected["digest"] != [digest] or expected["total"] != [total] or shard not in expected["shard"]:
        raise ValueError("Mutation inventory or matrix changed since planning")


# cargo-mutants 27.1.0 records the per-mutant nextest transcript. A slow
# filesystem can fail the shutdown test for a completely unrelated edit.
SHUTDOWN = ("prkdb::compaction_test "
            "dropping_the_adapter_stops_a_background_run_and_frees_the_directory")
ANSI = re.compile(r"\x1b\[[0-9;]*[mK]")
FAILURE = re.compile(r"^\s*FAIL\s+\[[^]]+\]\s+(?:\([^)]*\)\s+)?(.+)$")
DROP_TIME = re.compile(r"^\s*drop during a background run returned in (\d+(?:\.\d+)?)(ms|s),")
RENAME = "prkdb::compaction_test a_stop_during_the_renames_keeps_the_renamed_prefix"
WRITERS = "prkdb::compaction_test compaction_does_not_stall_writers"
RENAME_PANIC = re.compile(
    rf"thread '{re.escape(RENAME.split()[-1])}' (?:\(\d+\) )?"
    r"panicked at (?:.*/)?compaction_test\.rs:\d+:\d+:$"
)
DURATION = re.compile(r"(\d+(?:\.\d+)?)(ms|s)")
P99 = re.compile(r"(?:Durable|Fast): p99 put latency went from \S+ to \S+ while compacting")


def missed_deadline(duration):
    return float(duration[1]) >= (200 if duration[2] == "ms" else 0.2)


CARGO_FAILURE = re.compile(r"test (\S+) \.\.\. FAILED")
CARGO_NAMES = {name.split()[-1]: name for name in (SHUTDOWN, RENAME, WRITERS)}


def timing_only_catches(root, *, cargo=False):
    """Report ambiguous catches without changing cargo-mutants' evidence."""
    report = json.loads((root / "outcomes.json").read_text())
    caught = [o for o in report["outcomes"] if o["summary"] == "CaughtMutant"]
    if len(caught) != report["caught"]:
        raise ValueError("Incomplete caught mutation inventory")
    flagged = []
    for outcome in caught:
        path = (root / outcome["log_path"]).resolve()
        if path.parent != (root.resolve() / "log"):
            raise ValueError("Unexpected mutation log path")
        failures = set()
        late = set()
        after_rename_panic = False
        with path.open(encoding="utf-8", errors="replace") as log:
            for line in log:
                line = ANSI.sub("", line).strip()
                if cargo:
                    # Cargo prints short libtest names, without a nextest binary prefix.
                    if failure := CARGO_FAILURE.fullmatch(line):
                        failures.add(CARGO_NAMES.get(failure[1], failure[1]))
                elif failure := FAILURE.match(line):
                    # Nextest repeats failed tests in the final summary.
                    failures.add(failure[1])
                if elapsed := DROP_TIME.match(line):
                    if missed_deadline(elapsed):
                        late.add(SHUTDOWN)
                # The rename test also prints a trace before checking correctness.
                # Shutdown also panics with a bare duration. Bind it to the named test.
                if after_rename_panic and (elapsed := DURATION.fullmatch(line)) and missed_deadline(elapsed):
                    late.add(RENAME)
                after_rename_panic = bool(RENAME_PANIC.search(line))
                if P99.fullmatch(line):
                    late.add(WRITERS)
        if not failures:
            runner = "Cargo" if cargo else "nextest"
            raise ValueError(f"No {runner} failure found in {path.name}")
        if (cargo or len(failures) == 1) and failures <= late:
            flagged.append((outcome["scenario"]["Mutant"]["name"], ", ".join(sorted(failures))))
    return flagged


def review_catches(*, cargo):
    flagged = timing_only_catches(Path("mutants.out"), cargo=cargo)
    for name, test in flagged:
        reason = "Shutdown" if test == SHUTDOWN else "Compaction timing"
        print(f"{reason}-only catch needs review: {name} ({test})", file=sys.stderr)
    return 1 if flagged else 0


def main():
    if sys.argv[1:] == ["review-cargo"]:
        return review_catches(cargo=True)
    with tempfile.TemporaryDirectory() as scratch:
        path = Path(scratch) / "pr.diff"
        path.write_bytes(diff(os.environ["BASE_SHA"]))
        args = command() + ["--in-diff", str(path)]
        rows = subprocess.check_output(args + ["--list"], text=True).splitlines()
        if sys.argv[1:] == ["plan"]:
            result = plan(rows)
            print(f"{len(rows)} mutations in {len(result['shard'])} shards", file=sys.stderr)
            print("matrix=" + json.dumps(result, separators=(",", ":")))
            return 0
        if sys.argv[1:] != ["run"]:
            raise ValueError("Expected plan or run")
        shard, total = int(os.environ["SHARD"]), int(os.environ["TOTAL"])
        verify(rows, os.environ["DIGEST"], shard, total)
        if rows and os.environ.get("MUTATION_BUILD_SYNC") == "1":
            args = [sys.executable, "scripts/append_controls/mutation_sync.py", "launch", *args]
        status = subprocess.call(args + ["--shard", f"{shard}/{total}"])
        if status or not rows:
            return status
        return review_catches(cargo=False)


if __name__ == "__main__":
    sys.exit(main())
