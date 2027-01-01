"""Profile the pinned first-append fixtures on x86-64 Linux, outside the gate."""
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import subprocess
import sys
import tempfile

import check


def driver(tree):
    source = check.generate((tree / check.BENCH).read_bytes(), (tree / check.SUPPORT).read_bytes())
    call = "    let ack = black_box(rt.block_on(log.append(black_box(records))).unwrap());"
    source = source.replace(call, "    gungraun::client_requests::callgrind::start_instrumentation();\n"
                            + call + "\n    gungraun::client_requests::callgrind::stop_instrumentation();")
    if hashlib.sha256(source.encode()).hexdigest() != "d4b602097ec40253781f06ea1e2eec5a2777e0c6acff57a7f39435519da814e2":
        raise ValueError("unexpected instrumented driver")
    return source


def reconcile(files, stderr, command):
    threads = {}
    pids = set()
    for text in files:
        def field(name):
            value, = re.findall(rf"^{name}:[ \t]*(.*)$", text, re.M)
            return value.strip()

        if field("cmd") != command or field("events") != "Ir":
            raise ValueError("unexpected command or events")
        pids.add(int(field("pid")))
        thread = int(field("thread"))
        if thread in threads:
            raise ValueError("duplicate thread")
        # Callgrind can report additional threads at process exit after the
        # instrumented interval. Keep their IDs and reject any attributed work.
        if thread > 3:
            if (field("desc: Trigger") != "Program termination"
                    or field("totals") != "0" or field("summary") != "0"
                    or re.search(r"^\s*[*+0-9-]", text, re.M)
                    or not re.fullmatch(r"0\s+totals: 0\s*", text.partition("summary: ")[2])):
                raise ValueError("unexpected additional thread activity")
        threads[thread] = int(field("totals"))
    pid, = pids
    if (len(threads) < 3 or sorted(threads) != list(range(1, len(threads) + 1))
            or threads[1] <= 0 or threads[2] < 0 or threads[3] <= 0):
        raise ValueError("missing or invalid caller, opener or writer")
    if re.findall(r"^==(\d+)== Collected\s+:\s+([\d,]+)$", stderr, re.M) != [
            (str(pid), str(sum(threads.values())))]:
        raise ValueError("process and thread totals disagree")
    return [threads[i] for i in sorted(threads)]


def profile(revision, tree, evidence):
    archive = subprocess.check_output(["git", "archive", revision], cwd=check.REPO)
    subprocess.run(["tar", "-xf", "-"], cwd=tree, input=archive, check=True)
    source = driver(tree)
    (tree / "crates/prkdb/benches/storage_bench.rs").write_text(source)
    (evidence / "driver.rs").write_text(source)
    env = dict(os.environ, CARGO_INCREMENTAL="0", CARGO_TARGET_DIR=str(tree / "target"))
    stream = subprocess.check_output([
        "cargo", "rustc", "--locked", "--profile", "bench", "-p", "prkdb", "--bench",
        "storage_bench", "--message-format=json-render-diagnostics"
    ], cwd=tree, env=env)
    exe, = [j["executable"] for j in map(json.loads, stream.splitlines())
            if j.get("executable") and j["target"]["name"] == "storage_bench"]
    (evidence / "binary.sha256").write_text(hashlib.sha256(Path(exe).read_bytes()).hexdigest())
    rows = []
    results = {}
    for opener, writer in check.CELLS:
        name = f"{opener}-{writer}"
        folder = evidence / name
        folder.mkdir()
        with (folder / "callgrind.log").open("w") as log, (folder / "output").open("w") as stdout:
            subprocess.run([
                "valgrind", "--tool=callgrind", "--error-exitcode=101", "--instr-atstart=no",
                "--separate-threads=yes", f"--callgrind-out-file={folder}/thread",
                exe, opener, writer
            ], check=True, cwd=tree, env=env, stderr=log, stdout=stdout)
        rows.append((folder / "output").read_text().strip())
        files = [p.read_text() for p in folder.glob("thread*") if p.stat().st_size]
        counts = reconcile(files, (folder / "callgrind.log").read_text(), f"{exe} {opener} {writer}")
        results[name] = dict(threads=counts, instructions=sum(counts))
        print(revision, name, counts, sum(counts), flush=True)
    check.validate(rows)
    return results


def main(out):
    if platform.system() != "Linux" or platform.machine() != "x86_64":
        raise ValueError("expected x86-64 Linux")
    results = {}
    for revision in check.REVISIONS:
        evidence = out / revision
        evidence.mkdir()
        with tempfile.TemporaryDirectory() as temp:
            results[revision] = profile(revision, Path(temp), evidence)
    (out / "controls.json").write_text(json.dumps(results, indent=2) + "\n")


if __name__ == "__main__":
    main(Path(sys.argv[1]).resolve())
