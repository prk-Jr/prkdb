# Task 2.17 completion result experiment

Keep the change in a [disposable experiment](../../../scripts/warm_trace/README.md#isolated-completion-experiment).
The [earlier traces](2026-12-30-warm-rolls.md) identified additional work
between adapter success and the return to the caller. This experiment
tests one source of unnecessary work in that interval. It leaves the
independent task and its wake-up in place.

## What changes

On 9f29d68 the completion task returns the prepared groups. The caller
builds a list of committed operations including a collection name and
key for every operation. An insert with no subscribers immediately
discards the list. An eight-record WAL test confirmed the unused results.

The trial selects acknowledgement only at the same point where the
caller snapshots subscriber eligibility. It still finishes registration
and updates the index before it reports success. It skips constructing
individual results only when no events or existence counts need them.
For subscribers and counted writes the completion future builds the
requested results. Event delivery stays with the caller. The admission,
acknowledgement, cancellation, error settlement and uniqueness rules
are unchanged.

## Evidence and limits

On this arm64 Mac the Rust result type went from 200 to 104 bytes.
This describes its layout. Neither total allocated memory nor latency
can be inferred from this difference. The new regression failed on
the original code. It passed on the trial and caught separate changes
that discarded subscriber or counted results. Each negative control
returned zero where the caller required eight.

The uninstrumented trial passed both focused tests, 147 index integration
tests, four storage compatibility tests, formatting and Clippy for prkdb
library and tests. In each durability mode the raw harness passed 200
seeds and both typed and index harnesses passed 1,000 seeds each. Both
instrumented builds passed live and reopened checks for 100 B and 1 KiB
in both modes. The 128 traced foreground writes used ordinal markers.

The trial moves result conversion into the completion future. A cancelled
observer may therefore pay for conversion even when the caller disappears.
For immediately ready adapters the conversion can also run before the
caller releases its holds. Check large subscribed batches, counted
upserts, contention and unobserved single writes separately before adoption.
Require a direct comparison with 9f29d68 and the original qualification
gates. The Mac control stop stands. No timing run, production integration
or change to the performance thresholds is approved by this record.
