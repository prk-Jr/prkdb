"""Bounded cache smoke test. No performance verdict from a single pair."""
from contextlib import contextmanager
from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
import sys
import time

ARMS = ("rust", "mbx")
CASES = ("seed", "same", "crate", "dep")
MARK = "prkdb-cache-pilot-negative-control"


def verify(case, hit, before, after):
    if case not in CASES or hit != ("false" if case == "seed" else "true"):
        raise ValueError("expected a cold seed and exact warm hits")
    if before != after:
        raise ValueError("writeback settings changed")


def verify_mbx(output):
    for key in ("target.views", "cache_links", "scheduler.enabled", "incremental",
                "learned_incremental", "eager_incremental",
                "shared_incremental"):
        if key + " = false" not in output.splitlines():
            raise ValueError("unverified mbx setting: " + key)


def settings():
    return {key: Path("/proc/sys/vm", key).read_text().strip() for key in (
        "dirty_ratio", "dirty_background_ratio", "dirty_bytes", "dirty_background_bytes")}


@contextmanager
def edit(root, case, broken):
    crate = "prkdb-types" if case == "dep" else "prkdb"
    path = root / "crates" / crate / "src/lib.rs"
    original = path.read_bytes()
    extra = b""
    if broken:
        extra = f'\ncompile_error!("{MARK}");\n'.encode()
    elif case in ("crate", "dep"):
        extra = b"\npub const PRKDB_CACHE_PILOT: u32 = 107;\n"
    try:
        if extra:
            path.write_bytes(original + extra)
        yield sha256(path.read_bytes()).hexdigest()
    finally:
        if extra:
            path.write_bytes(original)


def require_rebuild(case, log):
    crate = {"dep": "prkdb-types", "crate": "prkdb"}.get(case)
    if crate and not any(line.strip().startswith(f"Checking {crate} v") for line in log.splitlines()):
        raise ValueError(f"missing Cargo check of changed crate {crate}")


def require_control(code, log):
    if code != 101 or "error: " + MARK not in log:
        raise ValueError("missing deliberate compile error")


def compare(results):
    cells = {(r["arm"], r["case"]): r for r in results}
    if len(results) != len(cells) or set(cells) != {(a, c) for a in ARMS for c in CASES}:
        raise ValueError("incomplete or duplicate results")
    for key in ("sha", "run", "image", "rust"):
        if len({r[key] for r in results}) != 1:
            raise ValueError("unmatched " + key)
    rows = []
    for case in CASES:
        a, b = (cells[arm, case] for arm in ARMS)
        if a["source"] != b["source"] or any(r["verified"] is not True for r in (a, b)):
            raise ValueError("unverified or mismatched builds")
        rows.append((case, a["elapsed"], b["elapsed"], a["seconds"], b["seconds"]))
    return rows


def call(*args):
    return subprocess.check_output(args, text=True).strip()


def check(root, command, case, dest):
    with edit(root, case, False) as source:
        start = time.monotonic()
        with (dest / "build.log").open("w") as log:
            subprocess.run(command, cwd=root, stdout=log, stderr=subprocess.STDOUT, check=True)
        seconds = time.monotonic() - start
    require_rebuild(case, (dest / "build.log").read_text())
    if case != "seed":
        with edit(root, case, True):
            result = subprocess.run(command, cwd=root, stdout=subprocess.PIPE,
                                    stderr=subprocess.STDOUT, text=True)
            (dest / "control.log").write_text(result.stdout)
            require_control(result.returncode, result.stdout)
    return source, seconds


def main():
    env = os.environ
    dest = Path(env["RUNNER_TEMP"]) / "pilot"
    if sys.argv[1:] == ["compare"]:
        rows = compare([json.loads(p.read_text()) for p in dest.rglob("result.json")])
        with open(env["GITHUB_STEP_SUMMARY"], "a") as out:
            print("### Cache smoke check (seconds, excludes post-job save)", file=out)
            print("|Case|Rust cache + build|mbx setup + build|Cargo build|mbx build|", file=out)
            print("|---|---:|---:|---:|---:|", file=out)
            for name, *values in rows:
                print("|" + name + "|" + "|".join(f"{v:.2f}" for v in values) + "|", file=out)
        return
    if sys.argv[1:] == ["start"]:
        dest.mkdir()
        (dest / "start.json").write_text(json.dumps([settings(), time.monotonic()]))
        return
    if sys.argv[1:] != ["measure"]:
        raise ValueError("unknown command")
    arm, case = env["ARM"], env["CASE"]
    before, start = json.loads((dest / "start.json").read_text())
    verify(case, env["HIT"], before, settings())
    if arm not in ARMS or call("git", "rev-parse", "HEAD") != env["GITHUB_SHA"]:
        raise ValueError("unexpected arm or revision")
    if env["CARGO_INCREMENTAL"] != "0" or env.get("CARGO_TARGET_DIR"):
        raise ValueError("unexpected cargo environment")
    if arm == "mbx":
        if call("mbx", "--version") != "mbx 2.7.1":
            raise ValueError("unexpected mbx")
        verify_mbx(call("mbx", "settings", "ls"))
    rust = call("rustc", "-Vv")
    if not rust.startswith("rustc 1.100.0 "):
        raise ValueError("unexpected rustc")
    command = ["cargo" if arm == "rust" else "mbx", "check", "--locked", "--workspace"]
    # Include only cache setup and the successful check in elapsed time.
    setup = time.monotonic() - start
    source, seconds = check(Path.cwd(), command, case, dest)
    verify(case, env["HIT"], before, settings())
    subprocess.run(["git", "diff", "--exit-code", "HEAD", "--"], check=True)
    data = dict(arm=arm, case=case, sha=env["GITHUB_SHA"], run=env["GITHUB_RUN_ID"],
                image=env["ImageVersion"], rust=rust, hit=env["HIT"], source=source,
                elapsed=setup + seconds, seconds=seconds, verified=True)
    (dest / "result.json").write_text(json.dumps(data, indent=2))


if __name__ == "__main__":
    main()
