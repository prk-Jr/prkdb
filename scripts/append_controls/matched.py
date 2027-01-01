"""Generate one pinned stream setup correction at a time for disposable builds."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile

import check

PINS = {
    "append": "4e14ae01673225eec90821294fd501336b62361703690e45fc37821ffdd3cb24",
    "read": "ae1097a48393a8fbb1e0108a776e0b984ebcf01688d2be49cb350061222bcbb8",
}
APPEND = '''    // Finish opening on a disposable runtime before process-wide instrumentation.
    // Do not send a sync or an append to prepare the WAL writer.
    let (tx, rx) = std::sync::mpsc::channel();
    let setup = Builder::new_current_thread()
        .enable_all()
        .on_thread_stop(move || tx.send(()).unwrap())
        .build()
        .unwrap();
    let log = open_stream(&setup, dir.path());
    drop(setup);
    assert!(rx.try_recv().is_ok(), "opener did not exit");
'''
READ = '''//
// That thread may still be finishing the first read when the measured one is submitted.
// Tokio does not count it as idle then, and would start a second thread, whose start-up
// is about 3 % of this benchmark. With one thread allowed, the read waits for it instead.
fn setup_stream_read() -> (Runtime, TempDir, StreamLog) {
    let rt = Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .expect("runtime builds");
'''


def original_source():
    """Recover the pinned control input without requiring pre-squash Git history."""
    current = (check.REPO / check.BENCH).read_bytes()
    if hashlib.sha256(current).hexdigest() != check.STREAM_SETUP_HASH:
        raise ValueError("unexpected combined stream setup")
    original = current.replace(APPEND.encode(), b"    let log = open_stream(&rt, dir.path());\n")
    original = original.replace(
        READ.encode(),
        b"fn setup_stream_read() -> (Runtime, TempDir, StreamLog) {\n    let rt = current_thread_runtime();\n",
    )
    if hashlib.sha256(original).hexdigest() != check.ORIGINAL_HASH:
        raise ValueError("unexpected original benchmark")
    return original


def generate(source, support, mode):
    check.generate(source, support)  # Require both official source hashes.
    text = source.decode()
    if mode == "append":
        start = text.index("    let log = open_stream(&rt, dir.path());", text.index("fn setup_stream_append"))
        end = text.index("    (rt, dir, log, stream_records())", start)
        replacement = APPEND
    elif mode == "read":
        start = text.index("fn setup_stream_read()")
        end = text.index("    let dir =", start)
        replacement = READ
    else:
        raise ValueError("choose one setup change")
    result = (text[:start] + replacement + text[end:]).encode()
    if hashlib.sha256(result).hexdigest() != PINS[mode]:
        raise ValueError("unreviewed benchmark output")
    return result


def exercise(tree, mode, source):
    bench = tree / check.BENCH
    bench.write_bytes(source)
    env = dict(os.environ, CARGO_TARGET_DIR=str(tree / "target"), CARGO_INCREMENTAL="0")

    def run(*args, **kwargs):
        return subprocess.run(args, check=True, cwd=tree, env=env, **kwargs)

    run("rustfmt", "--edition", "2021", "--check", str(bench))
    run("cargo", "check", "--locked", "-p", "prkdb", "--bench", "iai_hot_paths")
    # Run the exact setup outside Callgrind and check the first offset and payload.
    text = source.decode()
    fixture = (check.HERE / "fixture.rs").read_text()
    driver = fixture[:fixture.index("fn main()")] + "use tempfile::TempDir;\n"
    driver += text[text.index("fn one_kib_value()"):text.index("fn wal_adapter_in(")]
    driver += text[text.index("const STREAM_RECORDS:"):text.index("// One `StreamLog::append`")]
    driver += text[text.index("fn setup_stream_read()"):text.index("// `StreamLog::read_from(Earliest)`")]
    driver += """
fn main() {
    let (rt, dir, log, records) = setup_stream_append();
    let first = log.next_offset();
    assert_eq!(first.raw(), 1 << 16);
""" + fixture[fixture.index("    let ack ="):].replace("{opener} {writer}", "append")
    driver = driver.rstrip()[:-1] + """
    let (rt, _dir, log) = setup_stream_read();
    assert_eq!(rt.block_on(read_100(&log)), STREAM_RECORDS);
    println!("ok read 100");
}
"""
    (tree / "crates/prkdb/benches/storage_bench.rs").write_text(driver)
    output = run("cargo", "rustc", "--profile", "dev", "--locked", "-p", "prkdb",
                 "--bench", "storage_bench", "--message-format=json-render-diagnostics",
                 stdout=subprocess.PIPE)
    exe, = [row["executable"] for row in map(json.loads, output.stdout.splitlines())
            if row.get("executable") and row["target"]["name"] == "storage_bench"]
    rows = run(exe, stdout=subprocess.PIPE, text=True).stdout.splitlines()
    if rows != ["ok append 100 102400", "ok read 100"]:
        raise ValueError(rows)
    print(mode, PINS[mode], rows, flush=True)


if __name__ == "__main__":
    for revision in check.REVISIONS:
        print(revision, flush=True)
        with tempfile.TemporaryDirectory() as tmp:
            tree = Path(tmp)
            archive = subprocess.check_output(["git", "archive", revision], cwd=check.REPO)
            subprocess.run(["tar", "-xf", "-"], cwd=tree, input=archive, check=True)
            original = (tree / check.BENCH).read_bytes()
            for mode in PINS:
                exercise(tree, mode, generate(original, (tree / check.SUPPORT).read_bytes(), mode))
