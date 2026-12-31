"""Prepare matched archives or run one complete pinned mutation shard on Linux."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

import check
import matched

sys.path.insert(0, str(check.REPO / "scripts"))
import mutation_matrix as matrix

MAIN = "c4605817b04431ecbc29c00a37f50641f27546db"
DIGEST = "16d8615eb097f6f48dcc26e26fd1caa8a2a36bd1747e43f34cddd20d147487ce"
INVENTORIES = {
    "manual": (27, "d01a86b74afae34d41f341920ec6b64982416c8e12f345a9aa746430b33d0f81"),
    "nextest": (16, "26a3fb68bd1d35fd9fcf8fb5de205504555a49dde992dde61a5de941ac725016"),
}


def harness(mode, sources):
    if len(sources) != 2 or sources[0] != sources[1]:
        raise ValueError("expected two identical benchmark and support sources")
    return matched.generate(*sources[0], mode)


def stage(mode, root, evidence):
    sources = []
    floors = Path("scripts/perf_gate_floors.toml")
    for side, revision in zip(("base", "head"), check.REVISIONS, strict=True):
        tree = root / side
        tree.mkdir()
        archive = subprocess.check_output(["git", "archive", revision])
        subprocess.run(["tar", "-xf", "-"], cwd=tree, input=archive, check=True)
        if (tree / floors).read_bytes() != floors.read_bytes():
            raise ValueError("different performance floors")
        sources.append(((tree / check.BENCH).read_bytes(), (tree / check.SUPPORT).read_bytes()))
        (evidence / f"{side}.sha").write_text(revision + "\n")
    source = harness(mode, sources)
    for side in ("base", "head"):
        (root / side / check.BENCH).write_bytes(source)
    (evidence / "iai_hot_paths.rs").write_bytes(source)


def manual_args():
    args = ["cargo", "mutants", "--no-shuffle", "--timeout", "600", "--shard", "9/20",
            "--package", "prkdb", "--package", "prkdb-cli"]
    for path in ("prkdb/src/authz/*.rs", "prkdb/src/raft/authz_interceptor.rs",
                 "prkdb/src/raft/peer_auth.rs", "prkdb/src/storage/collection_partitioned_adapter.rs",
                 "prkdb/src/storage/wal_adapter.rs", "prkdb-cli/src/authz_layer.rs",
                 "prkdb-cli/src/admin_principals.rs", "prkdb-cli/src/remote_client.rs"):
        args.extend(["--file", "crates/" + path])
    return args


def inventory(mode, data):
    names = data.decode().splitlines()
    if (len(set(names)), hashlib.sha256(data).hexdigest()) != INVENTORIES[mode]:
        raise ValueError("unexpected mutation shard")
    return names


def verify(names, outcomes):
    baseline = [o["summary"] for o in outcomes if o["scenario"] == "Baseline"]
    mutants = [o for o in outcomes if o["scenario"] != "Baseline"]
    if baseline != ["Success"] or sorted(names) != sorted(o["scenario"]["Mutant"]["name"] for o in mutants):
        raise ValueError("incomplete mutation evidence")
    if any(o["summary"] not in ("CaughtMutant", "Unviable") for o in mutants):
        raise ValueError("unresolved mutations")


def selection(mode, evidence):
    with tempfile.TemporaryDirectory() as tmp:
        if mode == "manual":
            args = manual_args()
        elif mode == "nextest":
            diff = Path(tmp) / "pr.diff"
            diff.write_bytes(matrix.diff(MAIN))
            full = matrix.command() + ["--in-diff", str(diff)]
            rows = subprocess.check_output(full + ["--list"], text=True).splitlines()
            matrix.verify(rows, DIGEST, 115, 256)
            args = full + ["--shard", "115/256"]
        else:
            raise ValueError(mode)
        data = subprocess.check_output(args + ["--list"])
        (evidence / "inventory.txt").write_bytes(data)
        return inventory(mode, data)


def mutations(mode, evidence):
    names = selection(mode, evidence)
    if mode == "manual":
        subprocess.run([sys.executable, "scripts/append_controls/mutation_sync.py", "launch",
                        *manual_args()], check=True)
        subprocess.run([sys.executable, "scripts/mutation_matrix.py", "review-cargo"], check=True)
    else:
        env = dict(os.environ, BASE_SHA=MAIN, DIGEST=DIGEST, SHARD="115", TOTAL="256", MUTATION_BUILD_SYNC="1")
        subprocess.run([sys.executable, "scripts/mutation_matrix.py", "run"], check=True, env=env)
    report = json.loads(Path("mutants.out/outcomes.json").read_text())
    verify(names, report["outcomes"])
    print(f"Verified {len(names)} mutation outcomes on {mode}")


if __name__ == "__main__":
    case = sys.argv[1]
    destination = Path(os.environ["EVIDENCE"])
    if case in INVENTORIES:
        mutations(case, destination)
    elif case in matched.PINS:
        stage(case, Path(os.environ["RUNNER_TEMP"]), destination)
    else:
        raise ValueError(case)
