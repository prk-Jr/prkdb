# Durable single-writer regression investigation, 23 December 2026

Task 2.15b.6 remains on hold. This proposal authorizes no execution or adoption.

## Evidence

[Paired Linux run 38505427444](https://github.com/prk-Jr/prkdb/actions/runs/38505427444)
used baseline A `f2a798413b0575abd6416d23a16f417a45aab70b` followed by candidate B
`947ef54eac3ccf2b93d3f2e083edf9c9f6f95e9b` on one runner. These are all
three replications for each single-writer 1 KiB cell. Percent changes compare
arithmetic means of the printed rows. Each p99 is a per-replication percentile.

| Cell and measure | A | B | Change |
|---|---|---|---|
| Durable stream b1 records/s | 3507, 3482, 3461 | 3336, 3218, 3284 | −5.86% |
| Durable stream b1 p50 µs | 255.9, 260.5, 262.3 | 266.8, 271.9, 275.3 | +4.53% |
| Durable stream b1 p99 µs | 523.2, 501.3, 540.1 | 711.5, 758.4, 808.2 | +45.60% |
| Raw Durable WAL ops/s | 3209, 3368, 3478 | 3331, 3460, 3473 | +2.08% |
| Raw Durable WAL p99 µs | 731.1, 707.4, 531.7 | 768.5, 528.5, 577.1 | −4.88% |

The stream shift includes the median. A few slow outliers alone cannot explain
that observation. The raw WAL control moved the other way, but ran in a
different time window. A single baseline-first run confounds time with binary.
The added header lookup has no call site in this append workload. Green
instruction counts do not identify time spent waiting for I/O or scheduling.

The [qualification run](https://github.com/prk-Jr/prkdb/actions/runs/38686445143)
stopped at event validation before database execution. The later
[recorder preflight](https://github.com/prk-Jr/prkdb/actions/runs/45434009300)
timed out. A [separate startup diagnostic](https://github.com/prk-Jr/prkdb/actions/runs/51079371712)
observed 21 of 23 process observations blocked in folio_wait_bit_common
during perf startup. It cannot establish the cause of past append delays.
The distinct large-record legacy WAL result belongs to a different workload.

## Proposed finite experiment

Before any workflow or benchmark edit, obtain maintainer approval of the
exact design and file list. Before execution, obtain separate approval of
the reviewed implementation and its exact source manifest. Preserve A and B. Limit changes to an isolated diagnostic
workflow, runner and validator with tests, and identical measurement overlays
for wal_write_path and the WAL writer and stream caller. The hosted successor adds a diagnostic probe to the existing dispatch
workflow and stages build prerequisites on a disposable VM. The production
code, normal gate requirements and time limits stay unchanged.

1. Require the existing recorder, host, lifecycle, syscall, scheduler,
   containment and postmortem checks to pass first, with their original
   limits. A failed or absent check ends the attempt before database work.
   Capture tool versions, CPU, filesystem, mount, free space, load and
   background activity. Use one dedicated Linux host, one filesystem and
   unchanged CPU placement throughout. No concurrent builds or benchmarks.
2. Build four isolated binaries from the locked sources, A and B with the
   same cell selector, then each with identical correlation markers. Record
   source and overlay hashes, toolchain, build flags, binary SHA-256 and
   build IDs. Reject stale builds, mismatched patches, missing symbols,
   identical marked and unmarked binaries, or any extra source differences.
3. Use fresh sibling directories, 1,000 ms warmup, 3,000 ms measurement, four Tokio workers,
   the original uncompressed Durable single-writer 1 KiB b1 stream setup
   and its raw WAL control. Freeze the order before launch. In each block run
   four separate invocations, with S for stream and W for raw WAL. Each
   invocation runs one replication of exactly one cell. Require exact equality
   with `stream_append/durable/1w/1k/b1` or `wal_durable/1w/1k` and verify
   the emitted cell and count. A substring match on b1 also selects b100.

   | Block | Invocation order |
   |---|---|
   | 1 | AS, BS, AW, BW |
   | 2 | BW, AW, BS, AS |
   | 3 | BS, AS, BW, AW |
   | 4 | AW, BW, AS, BS |

4. Pair each unmarked block (U) with its marked and traced counterpart (T).
   Use U1 T1 T2 U2 T3 U3 U4 T4 so each mode goes first twice. Report the
   combined effect of markers and tracing. This design cannot separate them.
   Cap the attempt at 32 invocations total, one job with a 60-minute ceiling,
   including evidence capture. Retain shorter existing limits. Stop on any
   missing row, trace loss, host disqualification, build failure, wall limit
   or integrity failure. Preserve the complete prefix and never replace a run.
5. Correlate monotonic timestamps by process lifetime, thread, operation,
   batch and file identity. Record encode, enqueue, writer dequeue, write,
   sync entry and exit, index hook, acknowledgement and caller resumption.
   Join scheduler switches and wakeups to those intervals, separating blocked,
   runnable and running time. Account for overlapping spans once. Reconcile
   operations and bytes against committed counts. Reject missing joins,
   impossible ordering or mismatched clock domains.

## Decision

Publish every row, order, unprofiled paired deltas by block, p50, p99 and
p99.9, and combined instrumentation effects separately for each binary and workload. For
tail operations show the joint interval breakdown on those same operations.
Never add marginal percentiles. Compare both orderings and the raw control.
Report sync, scheduling or caller cost as a candidate mechanism only if
the same direction persists across both orders in the unprofiled stream,
the traced result reproduces it, and matched interval changes explain it
without unresolved control drift or instrumentation effects. Otherwise
record the outcome as inconclusive. Even a supported mechanism requires
maintainer review. Preserve every performance threshold and the integration
hold until a separately reviewed resolution.

## Local implementation and execution boundary

The isolated implementation has seven source files including both workflows. From its checkout, run
`python3 -B scripts/stream_durable_pair.py manifest` and hash the exact JSON
including its final newline. Review this digest and the full signed commit
before authorizing execution. No execution is authorized by this document.

### Hosted successor

This personally owned repository cannot use the originally proposed
organization runner group. The approved local successor uses the existing
`remediation-gate.yml` manual entry point on `wip-2.15b.6-hosted`. The
`stream-durable-pair` Phase 2 probe calls `stream-durable.yml` from the same
commit. Both workflows are covered by the manifest. The probe checks the
repository, branch, revision, caller, manifest and first attempt. An operator
must obtain separate approval of the signed revision and exact digest before
publishing or dispatching. Input checks establish identity, not authorization.

All qualification, build and measurement work shares one fresh GitHub-hosted
Ubuntu 24.04 x86_64 VM. Require four CPUs, a common filesystem, stable CPU
affinity and the existing privilege separation. The 60-minute job limit
includes staging and evidence upload. Competing processes, missing tools
or failed qualification end the attempt. No persistent runner, production
credentials, repository settings or default branch changes are required.

After recorder and control inventories pass, free space on the VM, install
protoc and Rust 1.98.1, and check that both frozen revisions match the
workspace dependency manifests, Cargo configuration and lockfile. Allow
Cargo network access only for the locked fetch. Verify offline metadata
and retain tool versions and the lockfile hash. The four fresh builds use
the isolated offline configuration without a restored target cache.

Run 51343621922 stopped during scheduler decoding on the fifth invocation.
The corrected decoder preserves spaces in switch names. Offline replay
retained all 230,687 events, including the 28 affected switches. The
incomplete run remains ineligible for timing or attribution. The runner
requires a clean tools checkout at the reviewed revision before packaging
and again before importing the tools for the paired run.

Run 51377323521 stopped during scheduler qualification before any database
work. A process exit contained a spaced thread name. The successor preserves
names in exit, fork, rename, wakeup and switch records and rejects ambiguous
fields. Offline analysis of both retained traces passed. Live qualification
and a complete paired schedule are still required.

Run 51384380628 qualified the three recorders but stopped before database
work. The deadline control probed the process group before confirming the
supervisor had reaped its child. The successor requires a verified wait
receipt and launcher completion before checking group absence. Both
absence checks and all original deadlines remain mandatory. Local tests
cannot establish Linux containment. A new run needs separate approval.

The workflow verifies the pinned qualification package at
`298cdf12f5e86035f70dd0ba20aef1655c804330`, three native recorder proofs
and three real control proofs. Both evidence inventories must pass before
building. The marked calls use the scheduler recorder. Write and sync
intervals come from in-process markers on that same call. The separate
CPU and syscall smoke recordings qualify tools only.

The measured operation count is independent of rounded throughput. The
validator checks the benchmark's actual per-operation latency ranks against
its printed p50, p99 and p99.9. The portion outside the first and last
markers is reported separately as boundary_ns. Queue and resume describe
the receiving thread, whose running time may include unrelated Tokio work.
The workflow retains successful or incomplete evidence for 30 days.
Review all blocks before assigning a cause. No automatic verdict can lift
the performance hold.

### Evidence storage after run 51520639255

All three recorder checks and all three controls passed. The eighteenth
invocation exceeded the 2 GiB rendered evidence limit. The final error
write also invalidated the recorded hash of the result. The 17 complete
rows cannot qualify either binary. Keep this run and its original inventory.

The pinned successor stores one gzip payload per decoded trace and a
receipt with the compressed and decoded identities. It checks the original
size and digest with bounded decompression before removing redundant
stdout. The limit also applies during staging. The final inventory must
describe the last result, including failures. Missing evidence still
disqualifies a run. The protocol, caps, deadlines, measured revisions,
and approval requirements remain unchanged. A successful local replay
cannot establish that a new hosted run fits.
