"""Build separate disposable source trees and check warm Callgrind evidence."""
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys

from cost import CELLS, fixture
from prepare import HERE, REPO, patch

sys.path.insert(0, str(HERE.parent))
from paired_iai import profile_count

BASE = "9f29d683a12133291bab530ac78f971bc35eef23"
PATCHES = ["completion-check", "completion-trial", "return-check", "return-trial"]
EXPECTED = {
    "index_maintenance.rs": "ef8ca8d3b680a1b88626e6f36d40a1a8b0d20dc265c8ee0410c165f57b324578",
    "indexed_storage.rs": "8d295f672a5ef6c63a3de2a0c93addb2736f2d3840a2fca9cc71ba293b33fc91",
    "lib.rs": "31a1bf0ff1a243537afcab9c5d1cb920d8f61c50fdb7b068b4828a8bb4f491be",
}


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def verify_source(root):
    for name, expected in EXPECTED.items():
        path = root / "crates/prkdb/src" / name
        if not path.is_file() or digest(path) != expected:
            raise ValueError(f"unexpected trial source {name}")


def prepare(root):
    root.mkdir()
    archive = subprocess.check_output(["git", "archive", BASE], cwd=REPO)
    for side in ("base", "head"):
        tree = root / side
        tree.mkdir()
        subprocess.run(["tar", "-xf", "-"], cwd=tree, input=archive, check=True)
    trial = root / "head"
    for name in PATCHES:
        path = HERE / (name + ".patch")
        print(path.name, digest(path))
        subprocess.run(["git", "apply", "--whitespace=error", path], cwd=trial, check=True)
    verify_source(trial)
    # A patch touching any other path, even a different benchmark, is invalid.
    diff = subprocess.run(["diff", "-qr", "base", "head"], cwd=root,
                          capture_output=True, text=True, env=dict(os.environ, LC_ALL="C"))
    expected = {f"Files base/{p} and head/{p} differ" for p in
                ("crates/prkdb/src/index_maintenance.rs", "crates/prkdb/src/indexed_storage.rs")}
    if diff.returncode != 1 or set(diff.stdout.splitlines()) != expected:
        raise ValueError((diff.stdout, diff.stderr))
    print(json.dumps(dict(base=BASE, trial=EXPECTED), sort_keys=True))


def driver(path):
    fixture(path, False)
    src = path.read_text()
    i, j = src.index("fn main()"), src.index("fn check(")
    path.write_text(src[:i] + """
unsafe extern "C" { fn begin_window(); fn end_window(); }
fn main() {
    let args: Vec<_> = std::env::args().collect();
    assert_eq!(args.len(), 4);
    check(&args[1], args[2].parse().unwrap(), args[3] == "on");
}
""" + src[j:])
    marker = "for id in warm + 1..=warm + n {"
    patch(path, marker, "unsafe { begin_window() };\n    " + marker)
    patch(path, "drop(receiver);", "unsafe { end_window() };\n    drop(receiver);")


def read_cell(root, name):
    text = (root / (name + ".log")).read_text()
    markers = re.findall(r"^checked .*$", text, re.M)
    refs = re.findall(r"^==\d+== I\s+refs:\s+([\d,]+)$", text, re.M)
    value = profile_count(root / (name + ".out"))
    if (markers != ["checked " + name.replace("-", " ")] or value <= 0
            or len(refs) != 1 or int(refs[0].replace(",", "")) != value):
        raise ValueError(f"invalid warm evidence for {name}")
    return value


def warm(tree, out):
    out.mkdir()
    bench = tree / "crates/prkdb/benches/storage_bench.rs"
    driver(bench)
    print("warm driver", digest(bench))
    obj = out / "window.o"
    subprocess.run(["cc", "-x", "c", "-c", "-", "-o", obj], check=True, input=b"""
#include <valgrind/callgrind.h>
void begin_window(void) { CALLGRIND_START_INSTRUMENTATION; }
void end_window(void) { CALLGRIND_STOP_INSTRUMENTATION; }
""")
    stream = subprocess.check_output([
        "cargo", "rustc", "--locked", "--profile", "bench", "-p", "prkdb",
        "--bench", "storage_bench", "--message-format=json", "--", "-Clink-arg=" + str(obj)
    ], cwd=tree, env=dict(os.environ, CARGO_TARGET_DIR=str(tree / "target"), CARGO_INCREMENTAL="0"))
    exe, = [j["executable"] for j in map(json.loads, stream.splitlines())
            if j.get("executable") and j["target"]["name"] == "storage_bench"]
    print("warm executable", digest(Path(exe)))
    values = {}
    for mode, size, observer in CELLS:
        name = f"{mode}-{size}-{observer}"
        with (out / (name + ".log")).open("x") as log:
            subprocess.run(["valgrind", "--tool=callgrind", "--instr-atstart=no",
                            "--separate-threads=no", "--callgrind-out-file=" + str(out / (name + ".out")),
                            exe, mode, str(size), observer], cwd=tree, check=True,
                           stdout=log, stderr=subprocess.STDOUT)
        values[name] = read_cell(out, name)
        print(name, values[name], flush=True)
    (out / "instructions.json").write_text(json.dumps(values, indent=2))


def report(root):
    pairs = []
    for side in ("base", "head"):
        folder = root / ("warm-" + side)
        values = {name: read_cell(folder, name)
                  for name in (f"{m}-{s}-{o}" for m, s, o in CELLS)}
        if values != json.loads((folder / "instructions.json").read_text()):
            raise ValueError(f"{side} totals disagree with profiles")
        pairs.append(values)
    print("Diagnostic only. Each window includes 64 warm writes across all threads,")
    print("including row setup and subscriber checks when enabled. No latency inference.\n")
    print("| Mode, bytes, subscriber | Base Ir | Trial Ir | Change |")
    print("|---|---:|---:|---:|")
    for name, baseline in pairs[0].items():
        trial = pairs[1][name]
        print(f"| {name} | {baseline} | {trial} | {(trial - baseline) / baseline:+.2%} |")


if __name__ == "__main__":
    if sys.argv[1] == "prepare":
        prepare(Path(sys.argv[2]).resolve())
    elif sys.argv[1] == "warm":
        warm(Path(sys.argv[2]).resolve(), Path(sys.argv[3]).resolve())
    elif sys.argv[1] == "report":
        report(Path(sys.argv[2]).resolve())
    else:
        sys.exit("expected prepare ROOT, warm TREE OUT or report ROOT")
