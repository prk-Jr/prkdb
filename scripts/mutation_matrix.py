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
    args = ["cargo", "mutants", "--no-shuffle", "--timeout", "300",
            "--test-tool", "nextest", "--jobs", "2", "--cargo-arg=--package=prkdb",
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
    # A historical 115s per mutant leaves room for baseline builds within 45m.
    # Above the Actions matrix limit each job gets more work. Never truncate.
    total = min(256, max(1, math.ceil(len(rows) / 12)))
    digest = hashlib.sha256(json.dumps(rows).encode()).hexdigest()
    return {"shard": list(range(total)), "total": [total], "digest": [digest]}


def verify(rows, digest, shard, total):
    expected = plan(rows)
    if expected["digest"] != [digest] or expected["total"] != [total] or shard not in expected["shard"]:
        raise ValueError("Mutation inventory or matrix changed since planning")


def main():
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
        return subprocess.call(args + ["--shard", f"{shard}/{total}"])


if __name__ == "__main__":
    sys.exit(main())
