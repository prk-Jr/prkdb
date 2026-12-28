# Untimed lookup and allocation fixtures

These standalone debug binaries exercise the paths described in
[the first-access design](../../docs/remediation/decisions/2026-12-27-lookup-cost-design.md).
They use no benchmark timer. Run from the repository root.

```sh
export CARGO_INCREMENTAL=0
export CARGO_TARGET_DIR="$(git rev-parse --show-toplevel)/target"
manifest=experiments/lookup-cost/Cargo.toml
cargo test --locked --manifest-path "$manifest"
cargo run --locked --manifest-path "$manifest" --bin thread_probe
for names in 0 1 2 64; do
    cargo run --locked --manifest-path "$manifest" --bin catalog_probe -- "$names"
done
```

The thread probe issues eight acknowledged Durable writes on one thread.
After each write, a fresh OS thread checks the same key twice. Each pair
must produce two cache hits and zero misses. A separate fresh thread
performs the first and second Papaya index reads and verifies a stable
guard ID. This separates the call sites without priming the WAL reader
with another map. A barrier test holds a reader across deletion and
requires exactly one destructor call after worker exit and map teardown.
It checks object reclamation, not thread-local destructor counts or the
exact instructions spent registering a thread. Those need independent
profile evidence.

Run each catalog size in its own process. The binary includes the actual
catalog, key and in-memory storage modules by path so it can wrap MiMalloc
without linking a second global allocator. The integration test launches
the real binary for each size. The allocator records successful requests
on the current thread. A successful reallocation counts as a release and
a request. A failed allocation adds nothing. Counters report requested
bytes, excluding allocator rounding, native allocations and other threads.
The single-thread executor, names and report buffer are prepared before
the first sample. JSON serialization happens after the final sample.

Each line shows the change from the prior phase. Live bytes and the peak
are relative to the start of the cell. Registration of the first typed
JSON collection precedes the warm lookup. Later names use the untyped
API. Reopening builds a fresh catalog over the same in-memory storage.
Verification checks both mapping directions and all IDs. Dropping the
store need not return the live delta to zero. The shared registry holds
a weak owner and prunes old entries when another catalog is created.
Do not attribute every remaining byte to that registry without a stack
profile. These counts cannot qualify throughput or instruction limits.

For the empty-catalog peak, run `catalog_probe 0 64` in a fresh process.
This holds 64 independent empty catalogs simultaneously. The two vectors
that retain the stores and catalogs reserve their space before counting.
The probe releases all catalogs before releasing their stores.

## Linux instruction diagnostics

The manual Phase 2 `lookup-profile` probe requires its full dispatch SHA.
It builds the two binaries with symbols, optimizations and the explicit
`callgrind` feature after installing Valgrind headers. Native runs without
that feature still check functional behavior. They cannot produce profiles.

One process runs eight pairs of fresh WAL and independent map readers.
Each worker dumps its first and repeated lookup separately. The first
returned buffer is checked and released before the second read. Five
separate processes cover each catalog size and the empty cohort. Each
dump covers the work since the previous counter reset on that thread.
The catalog counts include bookkeeping in the allocator hooks. The
report preserves raw profiles and joins each phase to its own allocation
counts. Teardown of catalog and storage is separate from verification.

Inspect `profiles.json` and raw Callgrind files together. Direct instruction
counts exclude call edges to avoid double counting. Allocator contexts use
MiMalloc symbol names and up to six caller levels. Inlining and missing
symbols restrict source attribution. TLS registration edges may include
both a wrapper and its implementation. They do not count executed thread
destructors. Worker exit and the reclamation witness remain outside the
read windows. There is no subtraction from official costs or assertion of
recoverable savings. The raw output for a failed prefix remains evidence
even when a complete report cannot be generated.
