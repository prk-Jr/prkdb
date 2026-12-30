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


def instrument(root, candidate):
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
        patch(index, "Ok(()) => Ok(registered.end(true)),",
              "Ok(()) => {let v = registered.end(true);"
              "prkdb_core::probe::mark(prkdb_core::probe::Event::Finalized);Ok(v)},")
        join = "let prepared = tail.finish().await?;"
        patch(index, join, join + "prkdb_core::probe::mark(prkdb_core::probe::Event::Joined);")
    (root / "crates/prkdb/benches/storage_bench.rs").write_bytes((HERE / "fixture.rs").read_bytes())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out", type=Path)
    destination = parser.parse_args().out.resolve()
    destination.mkdir(exist_ok=False)
    for name, revision in REVISIONS.items():
        root = destination / name
        root.mkdir()
        archive = subprocess.check_output(["git", "archive", "--format=tar", revision], cwd=REPO)
        subprocess.run(["tar", "-xf", "-", "-C", root], input=archive, check=True)
        instrument(root, name == "head")


if __name__ == "__main__":
    main()
