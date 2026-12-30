# Task 2.17 single-client trace validation

This fixture checks the instrumentation for the [warm insert investigation](../../docs/remediation/decisions/2026-12-30-warm-indexed-inserts.md).
It cannot qualify performance. The Fast 1 KiB control failure remains open.

Run from the checkout root with both pinned commits in the local Git object store.
Use a new directory outside every checkout. Each generated tree gets its own target.

```bash
export CARGO_INCREMENTAL=0 CARGO_TARGET_DIR="$(git rev-parse --show-toplevel)/target"
work=$(mktemp -d)
rustc --edition 2021 --test scripts/warm_trace/test_trace.rs -o "$work/control"
"$work/control"
python3 scripts/warm_trace/prepare.py "$work/trees"
bash scripts/warm_trace/check.sh "$work/trees"
```

The generator extracts 1baf1cb and 9f29d68 from Git. Each copy uses its
own original WAL and adapter with narrowly anchored probes and the same
replacement fixture. The check script builds debug binaries and disables
clock sampling. Each Fast and Durable cell warms 1,000 rows, then checks
16 serial inserts of 100 B or 1 KiB. All 1,000 secondary buckets are
checked live and after reopening. The fixture also compares raw maps across
reopen, expected JSON bytes and primary reads. Any unexpected output or
failed assertion invalidates the run.

## Reading the events

The probe assumes one client, one foreground WAL frame per insert and no
unrelated work on the same writer. It uses process-wide slots. It cannot
measure concurrent inserts. The validator rejects missing, duplicate and
reordered observations. Synthetic tests also exercise reversed timestamps.

| Boundary | Meaning |
| --- | --- |
| Start to Send | Row setup, entering Tokio, preparation, registration and admission up to the channel send |
| Send to Receive | Channel send through entry to the writer's append arm, including scheduling |
| Receive to Callback | Batch formation and WAL work before the publication callback |
| Callback to Applied | Execution of the WAL publication callback |
| Applied to Reply | Remaining writer work up to entry to the reply function |
| Reply to Resume | Reply delivery through the adapter observing success |
| Resume to Finalized | Candidate cache refresh and index bookkeeping |
| Finalized to Joined | Candidate completion through return from the caller's finish await, including inline completions |
| Joined to Returned | Remaining candidate work and return to the caller |

The baseline has no Finalized or Joined event. Compare Resume to Returned
for a shared boundary. The trace cannot distinguish a context switch from
other work inside a span. A future Linux build can explicitly opt into
monotonic nanoseconds at compile time with PRKDB_WARM_TRACE_NS. Ordinary
checks unset it. No trace timing, host selection or replacement study is
part of this validation. Preserve the original controls and separately
quantify probe overhead before interpreting durations.
