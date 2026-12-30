# Task 2.17 index completion after cancellation

Keep the [first trial](2026-12-30-index-completion.md) for comparison.
The [successor](../../../scripts/warm_trace/README.md#returning-requested-results-to-the-caller)
is an isolated candidate on the same 9f29d68 sources. Neither trial
changes the PR.

## Reproduction

Two deterministic tests exposed work introduced by the first trial.
An adapter that acknowledged immediately assembled all 512 requested
results with the namespace held exclusively. A second adapter accepted
the same batch and withheld acknowledgement. After dropping the caller
and releasing the acknowledgement, the independent task still assembled
512 unused results. Both cases use a single-thread runtime and a test-only
counter at the point where each result is constructed.

## Change

The independent task finishes index maintenance for every accepted
write even if its caller is cancelled or never polled again. The caller
releases any pre-registration holds before awaiting completion and
building the requested per-key results. When no subscriber or count
needs the results, one write without holds can return unit on success.
Larger batches retain the original handoff and skip unused conversion.

Both tests now pass. The immediately ready batch returns all 512 keys
and payloads in order after releasing the hold. The cancelled batch
leaves all 512 records in storage and builds zero results. Existing tests
cover uncertain acknowledgements, unique claims, events and counts.

## Limits

On arm64 macOS the single-write task result type occupies 48 bytes,
including its error variant. The original result occupies 200 bytes and
the first trial used 104 bytes. Those sizes do not establish total memory
or latency savings. The separate task and its wake-up remain. Two
completion paths can affect generated code size and the surrounding
future. Compare these costs, subscriber and bulk behavior, and all
original performance gates before considering adoption. Retain the
failed Mac control. No new timed study was run.
