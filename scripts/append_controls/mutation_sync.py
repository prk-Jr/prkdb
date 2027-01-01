#!/usr/bin/env python3
"""Synchronize the private Cargo build between cargo-mutants build and test phases."""

from collections import Counter
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time
import tomllib

import build_sync

PROXY = Path(__file__).resolve()


def is_test(args):
    return "--no-run" not in args and (args[:1] == ["test"] or args[:2] == ["nextest", "run"])


def prepare(base, record):
    root = base / "target"
    if Path(os.environ["CARGO_TARGET_DIR"]) != root or root.resolve() != root:
        raise ValueError("unexpected mutation target")
    pages = build_sync.observer(base / "pages.so")
    build_sync.control(root, pages, os.fdatasync, record)
    build_sync.drain(root, pages, os.fdatasync, record)


def proxy(base, cargo, args):
    if is_test(args):
        record = dict(argv=args, start_ns=time.monotonic_ns(), page_bytes=os.sysconf("SC_PAGE_SIZE"))
        try:
            prepare(base, record)
        except Exception as error:
            # Never substitute a preparation failure for a test result. Audit it
            # after cargo-mutants exits, even when the mutation was caught.
            record["error"] = repr(error)
        with tempfile.NamedTemporaryFile(mode="w", suffix=".json", dir=base, delete=False) as f:
            json.dump(record, f)
    os.execv(cargo, [cargo, *args])


def audit(report, records):
    expected = Counter()
    baselines = 0
    for outcome in report["outcomes"]:
        for phase in outcome["phase_results"]:
            if phase["phase"] == "Test":
                baselines += outcome.get("scenario") == "Baseline"
                exe, *args = phase["argv"]
                if exe != str(PROXY) or not is_test(args):
                    raise ValueError("unexpected test invocation")
                expected[tuple(args)] += 1
    if baselines != 1 or expected != Counter(tuple(row["argv"]) for row in records):
        raise ValueError("missing or extra mutation preparation")
    for row in records:
        if "error" in row or not row["files"] or row["after"]["pages"][1:] != [0, 0]:
            raise ValueError(f"unverified build writeback {row.get('error', '')}")


def launch(args):
    if args[:2] != ["cargo", "mutants"]:
        raise ValueError("expected cargo mutants")
    base = Path(tempfile.mkdtemp(dir=os.environ["RUNNER_TEMP"])).resolve()
    subprocess.run(["cc", "-Wall", "-Werror", "-fPIC", "-shared", str(PROXY.with_name("pages.c")),
                    "-o", str(base / "pages.so")], check=True)
    pin = tomllib.loads((PROXY.parents[2] / "rust-toolchain.toml").read_text())["toolchain"]["channel"]
    cargo = subprocess.check_output(["rustup", "which", "--toolchain", pin, "cargo"], text=True).strip()
    env = dict(os.environ, CARGO=str(PROXY), REAL_MUTATION_CARGO=cargo,
               MUTATION_BUILD=str(base), CARGO_TARGET_DIR=str(base / "target"),
               CARGO_INCREMENTAL="0")
    # Keep Cargo's rustup environment for compiler subprocesses. Dispatch the
    # plugin via rustup because Cargo itself would overwrite the proxy path.
    status = subprocess.call(["rustup", "run", pin, "cargo-mutants", *args[1:]], env=env)
    output = Path("mutants.out")
    evidence = output / "build-sync"
    if output.is_dir():
        evidence.mkdir()
        for path in base.glob("*.json"):
            shutil.move(path, evidence / path.name)
    if status:
        return status
    report = json.loads((output / "outcomes.json").read_text())
    records = [json.loads(p.read_text()) for p in evidence.glob("*.json")]
    audit(report, records)
    print(f"Verified build synchronization for {len(records)} test phases")
    return 0


if __name__ == "__main__":
    if sys.argv[1:2] == ["launch"]:
        sys.exit(launch(sys.argv[2:]))
    real = os.environ.pop("REAL_MUTATION_CARGO")
    os.environ["CARGO"] = real
    proxy(Path(os.environ.pop("MUTATION_BUILD")), real, sys.argv[1:])
