"""Untimed allocation and linked text comparison on disposable sources."""
import argparse
import hashlib
import json
import os
import platform
import re
import shutil
import subprocess
from pathlib import Path

from prepare import HERE, REPO, REVISIONS, patch

CELLS = [(mode, size, observer) for mode in ("fast", "durable")
         for size in (100, 1024) for observer in ("off", "on")]


def text_size(report, system="Darwin"):
    if system == "Darwin":
        pattern = r"^[ \t]*Section __text: (\d+)[ \t]*$"
    elif system == "Linux":
        pattern = r"^[ \t]*\.text[ \t]+(\d+)[ \t]+\d+[ \t]*$"
    else:
        raise ValueError(f"unsupported executable format on {system}")
    values = re.findall(pattern, report, re.M)
    if len(values) != 1 or not int(values[0]):
        raise ValueError("expected exactly one positive code section size")
    return int(values[0])


def parse_counts(lines):
    result = {}
    for key, line in zip(CELLS, lines, strict=True):
        mode, size, observer = key
        fields = line.split()
        if fields[:4] != ["cost", mode, str(size), observer]:
            raise ValueError(line)
        boxes, box_bytes, pending, calls, spawn_bytes = map(int, fields[4:])
        if (boxes != 64 or box_bytes < boxes or not 0 < pending <= boxes
                or calls < pending or spawn_bytes < calls):
            raise ValueError(line)
        result["-".join(fields[1:4])] = [boxes, box_bytes, pending, calls, spawn_bytes]
    return result


def fixture(path, counted):
    """Reuse the exact data, reopen and index checks. No event probes or timers."""
    s = (HERE / "fixture.rs").read_text()
    s = s.replace("use prkdb_core::probe::{self, Event::*};", "")
    s = s.replace("check(mode, len);", "check(mode, len, false); check(mode, len, true);")
    s = s.replace("fn check(label: &str, len: usize)", "fn check(label: &str, len: usize, listen: bool)")
    s = s.replace("let n = 16u64;", "let n = 64u64;")
    s = s.replace("let mut traces = Vec::with_capacity(n as usize);", "")
    i = s.index("    probe::reset();")
    j = s.index("        row.id = id;", i)
    setup = "prkdb::requests::self_check();" if counted else ""
    s = s[:i] + """
    let mut receiver = listen.then(|| store.watch());
    """ + setup + """
    for id in warm + 1..=warm + n {
""" + s[j:]
    i = s.index("        probe::mark(Returned);")
    j = s.index("    rt.block_on(verify_postings", i)
    capture = "let counts = prkdb::requests::take();" if counted else ""
    s = s[:i] + """
        if let Some(rx) = &mut receiver {
            match rx.try_recv().unwrap() {
                prkdb::indexed_storage::ChangeEvent::Inserted { data, .. } =>
                    assert_eq!(data, serde_json::to_vec(&row).unwrap()),
                _ => panic!("wrong event"),
            }
            assert!(rx.is_empty());
        }
    }
    """ + capture + """
    drop(receiver);
""" + s[j:]
    i = s.index("    for (id, times) in traces")
    j = s.index("\n}", i)
    print_counts = ('println!("cost {label} {len} {observer} {} {} {} {} {}", '
                    'counts[0],counts[1],counts[2],counts[3],counts[4]);' if counted
                    else 'println!("checked {label} {len} {observer}");')
    s = s[:i] + '    let observer = if listen {"on"} else {"off"};\n    ' + print_counts + s[j:]
    if "probe::" in s or "traces" in s:
        raise ValueError("unexpected fixture")
    path.write_text(s)


def counter(root):
    src = root / "crates/prkdb/src"
    shutil.copyfile(HERE / "requests.rs", src / "requests.rs")
    patch(src / "lib.rs", "static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;",
          "static GLOBAL: requests::Counter = requests::Counter;\npub mod requests;")
    im = src / "index_maintenance.rs"
    patch(im, "let mut future = Box::pin(guarded_tail(future));",
          "let mut future = crate::requests::boxed(|| Box::pin(guarded_tail(future)));")
    patch(im, "Self::Running(tokio::spawn(future))",
          "Self::Running(crate::requests::spawned(|| tokio::spawn(future)))")


def build(out, tag):
    root = out / "tree"
    env = dict(os.environ, CARGO_INCREMENTAL="0", CARGO_TARGET_DIR=str(root / "target"))
    with (out / (tag + ".log")).open("x") as log:
        stream = subprocess.check_output(
            ["cargo", "bench", "--locked", "-p", "prkdb", "--bench", "storage_bench",
             "--no-run", "--message-format=json"], cwd=root, env=env, stderr=log)
    (out / (tag + ".jsonl")).write_bytes(stream)
    binary, = [j["executable"] for j in map(json.loads, stream.splitlines())
               if j.get("executable") and j["target"]["name"] == "storage_bench"]
    exe = out / tag
    shutil.copy2(binary, exe)
    system = platform.system()
    flags = ["-m"] if system == "Darwin" else ["-A", "-d"]
    report = subprocess.check_output(["size", *flags, exe], text=True,
                                     env=dict(os.environ, LC_ALL="C"))
    (out / (tag + ".size")).write_text(report)
    with (out / (tag + ".out")).open("x") as log:
        subprocess.run([exe], cwd=root, env=env, check=True, stdout=log, stderr=subprocess.STDOUT)
    lines = (out / (tag + ".out")).read_text().splitlines()
    result = {"sha256": hashlib.sha256(exe.read_bytes()).hexdigest(), "text": text_size(report, system)}
    if tag.startswith("counts"):
        result["counts"] = parse_counts(lines)
    elif lines != [f"checked {m} {s} {o}" for m, s, o in CELLS]:
        raise ValueError(lines)
    print(tag, result, flush=True)
    return result


def compare(out):
    root = out / "tree"
    bench = root / "crates/prkdb/benches/storage_bench.rs"
    patches = ["completion-check", "completion-trial", "return-check", "return-trial"]
    fixture(bench, False)
    src = root / "crates/prkdb/src"
    originals = {src / file: (src / file).read_bytes()
                 for file in ("lib.rs", "index_maintenance.rs", "indexed_storage.rs")}
    results = {"plain-base": build(out, "plain-base")}
    for name in patches:
        subprocess.run(["git", "apply", "--whitespace=error", HERE / (name + ".patch")],
                       cwd=root, check=True)
    results["plain-trial"] = build(out, "plain-trial")
    fixture(bench, True)
    counter(root)
    results["counts-trial"] = build(out, "counts-trial")
    for name in reversed(patches):
        subprocess.run(["git", "apply", "-R", "--whitespace=error", HERE / (name + ".patch")],
                       cwd=root, check=True)
    results["counts-base"] = build(out, "counts-base")
    for path, original in originals.items():
        path.write_bytes(original)
    (src / "requests.rs").unlink()
    fixture(bench, False)
    results["reverse-control"] = build(out, "reverse-control")
    if results["reverse-control"]["text"] != results["plain-base"]["text"]:
        raise ValueError("code size control mismatch")
    (out / "cost.json").write_text(json.dumps(results, indent=2))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out", type=Path)
    out = parser.parse_args().out.resolve()
    if platform.system() not in ("Darwin", "Linux"):
        parser.error("requires Mach-O size -m or ELF size -A -d")
    out.mkdir()
    root = out / "tree"
    root.mkdir()
    data = subprocess.check_output(["git", "archive", "--format=tar", REVISIONS["head"]], cwd=REPO)
    subprocess.run(["tar", "-xf", "-", "-C", root], input=data, check=True)
    compare(out)


if __name__ == "__main__":
    main()
