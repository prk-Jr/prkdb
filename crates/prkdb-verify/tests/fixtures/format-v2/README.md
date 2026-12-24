# Format 2 compatibility contract

Run `cargo nextest run -p prkdb-verify --test storage_compat`. The three read-back
tests open temporary copies. **If any read-back fails, fix the code, never the
fixture.** An intentional format change requires a `FORMAT_VERSION` bump and a
registered migration under D4.

- `data/` covers the keyed WAL, LZ4 batches, deletes, outbox operations,
  events, two indexed collections, compaction, a checkpoint and a five-put tail.
- `builder/` covers typed collections, events, a deletion and a routed write
  using the builder's optimized adapter settings.
- `stream/` covers two partitions, a retained prefix boundary, keyed records
  with headers, LZ4, and a committed next position with its last frame's CRC.

Each adjacent expectations file records the public API's reads. The generator
pins the stream clock and the informational `FORMAT` creator (`golden-v2`),
including the stream marker checksum. After closing its private directories
it validates and clears the stale diagnostic PID in each `LOCK` file.
`regenerating_golden_v2_is_byte_identical` compares every generated file,
including empty locks and JSON. This README is the only handwritten file.

## Compressor upgrades

Compressor output can vary across dependency versions without changing the
format. Regeneration is allowed only when all three conditions hold.

1. All read-back tests pass against the **old** fixture.
2. The same change updates `lz4`, `snap`, `zstd` or their `-sys` crates in
   `Cargo.lock`.
3. Comparing both trees with `cmp` shows differences only in segment files
   containing compressed batches.

Generate into an empty directory and compare before replacing anything.

```sh
old=crates/prkdb-verify/tests/fixtures/format-v2
new=$(mktemp -d)
cargo run -p prkdb-verify --bin golden_v2 "$new"
diff -qr "$old" "$new"  # README.md belongs only to the committed tree
(cd "$new" && find . -type f) | while read -r path; do
    cmp "$old/$path" "$new/$path"
done
```

If all conditions hold, replace only the differing segments, rerun the full
compatibility test and commit as
`test: regenerate golden v2 after <crate> <old> → <new>` with the `cmp` output
in the commit body. For every other difference, fix the format regression or
nondeterminism in the code.
