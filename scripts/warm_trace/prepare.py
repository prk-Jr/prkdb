"""Generate fresh, disposable trace fixtures from two pinned git archives."""
import argparse
import subprocess
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[1]
REVISIONS = {
    "base": "1baf1cbaf07a56489d3a646a7d2f0b5bf01eec78",
    "head": "9f29d683a12133291bab530ac78f971bc35eef23",
}


def patch(path, old, new):
    source = path.read_text()
    if source.count(old) != 1:
        raise ValueError(f"expected one anchor in {path}: {old}")
    path.write_text(source.replace(old, new))


def instrument(root, candidate, compact=False, caller_results=False):
    core = root / "crates/prkdb-core/src"
    api = root / "crates/prkdb/src"
    wal = core / "wal/log.rs"
    adapter = api / "storage/wal_adapter.rs"
    with (core / "probe.rs").open("x") as file:
        file.write((HERE / "trace.rs").read_text())
    patch(core / "lib.rs", "pub mod wal;",
          f"pub mod wal;\npub mod probe;\npub const CANDIDATE: bool = {str(candidate).lower()};")
    for event, anchor in [
        ("Send", "sender.send(request).map_err(|_| WalError::Closed)?;"),
        ("Receive", "let mut batch = vec![req];"),
        ("Callback", "match catch_unwind(AssertUnwindSafe(move || hook(loc))) {"),
    ]:
        patch(wal, anchor, f"crate::probe::mark(crate::probe::Event::{event});\n{anchor}")
    hook = "move || hook(loc)"
    patch(wal, hook, "move || {hook(loc); crate::probe::mark(crate::probe::Event::Applied);}")
    answer = "fn answer(mut self, result: Result<RecordLoc, WalError>) {"
    patch(wal, answer, answer + "crate::probe::mark(crate::probe::Event::Reply);")
    resume = "let loc = ack.await?;" if candidate else "let loc = self.commit(&batch).await?;"
    patch(adapter, resume, resume + "prkdb_core::probe::mark(prkdb_core::probe::Event::Resume);")
    if candidate:
        index = api / "index_maintenance.rs"
        output = "commit_results(registered.end(true), payloads)" if compact else "registered.end(true)"
        patch(index, f"Ok(()) => Ok({output}),",
              f"Ok(()) => {{let v = {output};"
              "prkdb_core::probe::mark(prkdb_core::probe::Event::Finalized);Ok(v)},")
        joined = "prkdb_core::probe::mark(prkdb_core::probe::Event::Joined);"
        if compact:
            patch(index, "tail.finish().await", "let result = tail.finish().await;" + joined + "result")
        elif caller_results:
            # Every foreground insert in this fixture must use the unit result.
            # A fallback to the full result must fail the missing-event check.
            short = "        tail.finish().await?;"
            patch(index, short, short + joined)
        else:
            join = "let prepared = tail.finish().await?;"
            patch(index, join, join + joined)
    (root / "crates/prkdb/benches/storage_bench.rs").write_bytes((HERE / "fixture.rs").read_bytes())


def roll_witness(root):
    """Add a counter only to the automatic, size-triggered roll in commit_batch."""
    core = root / "crates/prkdb-core/src"
    anchor = ('fail_batch(shared, items, format!("segment roll failed: {e}"));'
              '\n            return;\n        }')
    patch(core / "wal/log.rs", anchor, anchor + "\n        crate::probe::rolled();")
    with (core / "probe.rs").open("a") as probe:
        probe.write("""
static ROLLS: AtomicU64 = AtomicU64::new(0);
pub fn rolled() { ROLLS.fetch_add(1, SeqCst); }
pub fn take_rolls() -> u64 { ROLLS.swap(0, SeqCst) }
""")
    bench = root / "crates/prkdb/benches/storage_bench.rs"
    patch(bench, 'for mode in ["fast", "durable"]', 'for mode in ["fast"]')
    patch(bench, "for len in [100, 1024]", "for len in [100]")
    patch(bench, "let n = 16u64;", """assert!(!probe::TIMED);
    let n = 12000u64;
    let mut rolls = Vec::new();""")
    patch(bench, "for id in warm + 1..=warm + n {", """assert_eq!(probe::take_rolls(), 0);
    for id in warm + 1..=warm + n {""")
    patch(bench, "probe::mark(Returned);", """probe::mark(Returned);
        match probe::take_rolls() {
            0 => (),
            1 => rolls.push(id),
            _ => panic!("multiple rolls for one insert"),
        }""")
    patch(bench, 'println!("validated', """assert_eq!(rolls, [2785, 5567, 8349, 11128]);
    println!("validated""")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out", type=Path)
    parser.add_argument("--roll-witness", action="store_true")
    variants = parser.add_mutually_exclusive_group()
    variants.add_argument("--completion", action="store_true",
                        help="compare 9f29d68 to its isolated completion experiment")
    variants.add_argument("--caller-results", action="store_true",
                          help="compare 9f29d68 to the caller-side result experiment")
    args = parser.parse_args()
    experiment = args.completion or args.caller_results
    destination = args.out.resolve()
    destination.mkdir(exist_ok=False)
    for name, revision in REVISIONS.items():
        root = destination / name
        root.mkdir()
        if experiment:
            revision = REVISIONS["head"]
        archive = subprocess.check_output(["git", "archive", "--format=tar", revision], cwd=REPO)
        subprocess.run(["tar", "-xf", "-", "-C", root], input=archive, check=True)
        trial = experiment and name == "head"
        if trial:
            patches = ["completion-check", "completion-trial"]
            if args.caller_results:
                patches.extend(["return-check", "return-trial"])
            for part in patches:
                subprocess.run(["git", "apply", "--whitespace=error",
                                HERE / f"{part}.patch"], cwd=root, check=True)
        instrument(root, experiment or name == "head", trial and args.completion,
                   trial and args.caller_results)
        if experiment:
            patch(root / "crates/prkdb/benches/storage_bench.rs", "fn main() {",
                  "fn main() {assert!(!probe::TIMED);")
        if args.roll_witness:
            roll_witness(root)


if __name__ == "__main__":
    main()
