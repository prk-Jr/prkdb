"""Untimed first-append controls using only disposable Git archives."""
import hashlib
import itertools
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[1]
ORIGINAL_HASH = "ec4eb2d034a7096614fac95231c51a15999a6e9ab0d67a74f1ca2336da2c2ea4"
STREAM_SETUP_HASH = "01d2f389c179c08a39fdf1f3086a976d389f10410384439e15851ba0e8371c0d"
BENCH = "crates/prkdb/benches/iai_hot_paths.rs"
SUPPORT = "crates/prkdb/benches/support/stream_measurement.rs"
REVISIONS = ("1baf1cbaf07a56489d3a646a7d2f0b5bf01eec78",
             "9f29d683a12133291bab530ac78f971bc35eef23")
CELLS = list(itertools.product(("shared", "joined"), ("cold", "sync")))


def generate(bench, support):
    if (hashlib.sha256(bench).hexdigest() not in (ORIGINAL_HASH, STREAM_SETUP_HASH)
            or hashlib.sha256(support).hexdigest() != "235e793804c7242d50fb9af4595865c4d31acea0110ad392337cc11058a57b11"):
        raise ValueError("unexpected official inputs")
    text = bench.decode()
    driver = (HERE / "fixture.rs").read_text()
    for start, stop in [("fn one_kib_value()", "fn wal_adapter_in("),
                        ("const STREAM_RECORDS:", "// Setup for `bench_stream_append_100`")]:
        i = text.index(start)
        driver += "\n" + text[i:text.index(stop, i)]
    return driver


def validate(rows):
    if rows != [f"ok {x} {y} 100 102400" for x, y in CELLS]:
        raise ValueError(rows)


def exercise(rev, tree):
    archive = subprocess.check_output(["git", "archive", rev], cwd=REPO)
    subprocess.run(["tar", "-xf", "-"], input=archive, check=True, cwd=tree)
    driver = generate((tree / BENCH).read_bytes(), (tree / SUPPORT).read_bytes())
    (tree / "crates/prkdb/benches/storage_bench.rs").write_text(driver)
    env = dict(os.environ, CARGO_INCREMENTAL="0", CARGO_TARGET_DIR=str(tree / "target"))
    stream = subprocess.check_output([
        "cargo", "rustc", "--profile", "dev", "--locked", "-p", "prkdb",
        "--bench", "storage_bench", "--message-format=json-render-diagnostics"
    ], cwd=tree, env=env)
    exe, = [j["executable"] for j in map(json.loads, stream.splitlines())
            if j.get("executable") and j["target"]["name"] == "storage_bench"]
    rows = [subprocess.check_output([exe, x, y], cwd=tree, env=env, text=True).strip()
            for x, y in CELLS]
    validate(rows)
    print(rev, hashlib.sha256(driver.encode()).hexdigest(), rows, flush=True)
    subprocess.run(["cargo", "clean", "--target-dir", env["CARGO_TARGET_DIR"]],
                   cwd=tree, env=env, check=True)
    return driver


if __name__ == "__main__":
    drivers = []
    for revision in REVISIONS:
        with tempfile.TemporaryDirectory() as tmp:
            drivers.append(exercise(revision, Path(tmp).resolve()))
    if drivers[0] != drivers[1]:
        sys.exit("fixture mismatch")
