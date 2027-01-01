# First stream append controls

[Linux 52900711387](https://github.com/prk-Jr/prkdb/actions/runs/52900711387)
reported 316,700 instructions on 1baf1cb and 333,689 on 9f29d68 for
`bench_stream_append_100`. The 5.3644% increase exceeds the 5% limit.
Keep that failure. The official benchmark measures the whole process.

## What varied

The earlier [comparison](https://github.com/prk-Jr/prkdb/actions/runs/52745551159)
used the same baseline revision. Callgrind totals for each measured thread
sum to the recorded counts in both runs.

| Run and source | Caller | Tokio blocking worker | WAL writer | Total |
| --- | ---: | ---: | ---: | ---: |
| Earlier 1baf1cb | 45,524 | 0 | 284,331 | 329,855 |
| Earlier 60313ca | 46,043 | 3,279 | 284,322 | 333,644 |
| Current 1baf1cb | 45,730 | 0 | 270,970 | 316,700 |
| Current 9f29d68 | 46,031 | 3,373 | 284,285 | 333,689 |

The current candidate's second thread includes completion of
`StreamLog::open_with_vfs`. The baseline writer's allocator initialization
also differs between runs. For example, the current baseline records no
instructions directly in `_mi_theap_init` on the writer. The current
candidate records 1,089. Thread totals alone cannot establish causality.
Do not subtract those costs from the gate or substitute an earlier run.

## Untimed checks

From the repository root with both commits available locally, run

```sh
python3 -B scripts/append_controls/test_check.py
python3 -B scripts/append_controls/check.py
```

The script extracts each revision into a fresh temporary directory. It
checks the hashes of the original benchmark and shared stream configuration,
copies the exact record generator and stream open helper, and replaces
only the disposable storage bench driver. Cargo builds the driver in the
development profile. Each cell runs in a new process with a new directory.

| Control | Operation before the first append |
| --- | --- |
| shared | Open on the same current-thread runtime as the append. |
| joined | Open on a separate current-thread runtime, drop it and require a worker stop notification. |
| cold | Send no request to the writer after open. |
| sync | Wait for a sync request on the empty stream and verify its position. |

The empty sync forces a round trip to the writer. It does not establish
allocator readiness or prove that the writer is parked. The joined control
also changes runtime lifetime. Neither control is a replacement benchmark.
All cells must append the first 100 keyed 1 KiB records in a single call,
sync, reopen, and preserve every offset, key, value, header and watermark.
The driver collects no timing or instruction data. A change to a benchmark
or a hosted comparison needs separate review.

## Untimed result

On macOS both pinned revisions passed all four cells with identical driver
SHA-256 `d1417671a20753af1d5649dc9743ecd94ad0ff6ddbbef50b655bace74e6c299e`.
Each produced 100 records with 102,400 value bytes. The first fixture
incorrectly expected the resume cursor to equal the high watermark.
The validated driver checks the resume position immediately after the
last record and checks the next frame boundary separately. Resuming at
the cursor must yield no duplicate record.

## Targeted Linux diagnostic

The Phase 2 `append-controls` probe accepts the full workflow commit as
`ref` and requires an empty `base_ref`. The workflow verifies that the
combined crate sources still match e56c4bc. Two independent jobs run once.

* The append job builds disposable archives of 1baf1cb and 9f29d68 with
  the pinned driver. Only the first append is instrumented. Callgrind
  records each thread separately. The parser checks the command, process,
  three required thread IDs and instruction totals against the tool's process total.
  Run 52951055689 also emitted an empty fourth profile. Keep extra consecutive
  thread IDs only for terminal profiles with a zero summary, zero total and
  no intervening cost records. Any additional work stops the diagnostic.
  Each process also checks the original 100 records after reopen.
* The compaction job runs the ordinary Cargo integration binary, then the
  chaos variant with four test threads. Both keep the original deadlines.
  A failure in the first test step remains visible even if the second passes.

Each job retains its logs for 30 days. This probe makes no performance
verdict. Keep the original 15-case comparison, its threshold and the
earlier failure in the qualification record.

### Build writeback diagnostic

Run 52951055689 spent 347.63 ms in required syncs during a 358.43 ms
shutdown. To investigate overlapping build writes, the compaction job
uses a fresh private Cargo target. After each build, the Linux Cargo
runner checks that a temporary file on that filesystem shows dirty
pages before synchronization and no outstanding writes afterward.
It scans nonempty regular build outputs once per inode, runs
`fdatasync` only on outputs with dirty or writeback pages, and scans
again. Unsupported observations, external hard links, sync errors or
remaining build writes fail the diagnostic. The runner then replaces
itself with the original test executable and arguments. No test data
exists during this preparation for the upcoming suite.

Read `ordinary-build.json` and `chaos-build.json` alongside the test logs.
Page counts are ordered as cached, dirty and writeback. The latter two
can overlap. Each scan lists pending files and system-wide memory counters.
Subtract the monotonic start timestamp from the final scan timestamp
to obtain preparation time in nanoseconds. Keep the entire 200 ms
shutdown assertion, including all required syncs. A passing result alone
cannot establish that build traffic caused the earlier failure.

### Matched benchmark setup

Run `python3 -B scripts/append_controls/matched.py` for untimed checks.
It prepares disposable archives of 1baf1cb and 9f29d68, verifies both
input hashes and the generated source hashes, and checks each variant
independently. The append variant opens the stream on a separate runtime
and requires its blocking worker to stop before returning the fixture.
The first append still uses a cold writer. The read variant reproduces
04037ab and caps the blocking pool at one thread for this fixture only.

Each variant compiles the complete benchmark and exercises its setup,
including an append, reopen, record comparison and read. The original
diagnostic revisions stay pinned. For qualification, use the same
benchmark source on both sides, all 15 cases and the 5% gate.

### Matched Linux diagnostic

The Phase 2 probe `matched-controls` requires the full dispatch SHA as
`ref` and an empty `base_ref`. It runs four jobs independently.

* Append and read each compare all 15 cases on 1baf1cb and 9f29d68 using
  one setup variant on both sides. Both jobs retain the generated source,
  the two revisions, floors, logs and profiles. The existing 5% rule
  applies to every case, including the unchanged stream case in each job.
* Manual Cargo shard 9 of 20 covers the 27 mutations skipped when the
  unmodified suite failed in run 52897558319.
* Nextest shard 115 of 256 covers 16 mutations, including the
  `distinct_prefixes` substitution previously credited only because a
  shutdown exceeded 200 ms. The full diff inventory uses c460581 as base.

The shard checks require the exact inventories and all outcomes. Both
runners keep their own time limits and timing-only catch reviews. Logs
and build synchronization records remain available for 30 days.
These results cannot certify the full mutation inventory or replace
the earlier failed performance gate.


### Combined benchmark

The tracked harness combines the independently checked append and read
setups from [run 53000962213](https://github.com/prk-Jr/prkdb/actions/runs/53000962213).
The append control recorded zero opener instructions on both revisions.
Only the stream setup functions change. The measured bodies, records,
first unsynced append, floors and historical six-case overlay stay fixed.

For the paired iai comparison, use the matching baseline commit 8dfe19f
based on 1baf1cb. The benchmark and its hash allowlist are the only
changes on that baseline. The ordinary paired workflow requires identical
benchmark files. Retain the original +5.3644% failure until the combined
comparison passes. The earlier diagnostic workflows validate the entire
crate tree against e56c4bc, so use their original pinned commits when
inspecting those experiments.
