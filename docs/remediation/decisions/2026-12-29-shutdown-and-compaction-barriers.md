# Shutdown and compaction sync costs on PR #107

For the maintainer. It covers what changed, what is proven and what is only expected, and two decisions.

1. **Shutdown limit: still open.** The 200 ms test on the total is unchanged and still fails on slow disks. A different limit is proposed below, to be decided on the combined Linux evidence.
2. **Downgrade restriction: accepted in principle.** It comes with releasing dead segments faster.

## A 200 ms shutdown cannot be guaranteed on every filesystem

Closing a Fast log runs three syncs in order: the active segment, the new `LOG_STATE`, and the directory after the rename. The clean-close marker holds the final LSN, so none of them can run before the last write. The drop may not return, or release the directory lock, until all three finish.

`crates/prkdb/tests/shutdown_barriers.rs` shows this without a clock. It holds each sync in turn, and each time the drop has not returned and a second open is refused as `Locked`. A drop therefore takes at least as long as those syncs. In CI one state sync has taken 216 ms (run 52454236549, shard 18), 259 ms (run 52257144881, shard 7) and about 914 ms (shard 25 of the latest hosted run, 1.07 s in total). Each exceeds the limit alone.

## Proposed shutdown limit

A shutdown spends time on two things: work prkdb chooses to do, and syncs it must wait for. Only the first can be limited. The proposal has three parts.

| Part | Limit | State |
| --- | --- | --- |
| Operations | A Fast close does one log sync, one state create, write, sync and rename, and one directory sync, however long the log is. A Durable close does none. A compaction told to stop finishes the step in progress and starts no other. That is at most three more syncs. | In force: `crates/prkdb/tests/shutdown_work.rs` |
| Time outside syncs | Under 200 ms | Measured and printed by the shutdown test next to the total. Not a limit |
| Total time | Always measured and logged | In force: the `WAL closed` log line gives `drain`, `log_sync`, `state_write` and `total` |

The second part would replace the 200 ms limit on the total. On shard 25 about 156 ms of the 1.07 s lay outside the state sync, so that run would have passed. That is close to the limit, and part of it was the other syncs. The risk is that a slow sync would no longer fail the test, only show in the log. **The maintainer decided on 30 December 2026 to keep the original 200 ms check on the total as the gate for this candidate.** The final decision follows the combined Linux evidence.

Fewer syncs at close would need the clean-close marker inside the log itself. That is a format change, to be decided before the Task 2.24 freeze.

A close may also have to wait for work whose size varies:

- **A release record being written.** At most 16 MiB, unless one segment needs more.
- **The unlinks of a release.**
- **Unused rewrites.** At most eight files, down from 64. In one loaded run on macOS, 18 unlinks took 259 ms and failed the 200 ms limit on a stopped compaction (STO-37). Eight can still be slow on a busy file system.
- **A fresh checkpoint that a finishing run has started.** It copies the index, so it grows with the number of keys. This is the largest remaining delay that is not a required sync.

### Preparing the state file early is rejected

`2a6d95a` proposed writing and syncing `LOG_STATE.tmp` before the close. Two reasons against it:

- The intact shutdown test, with `chaos` enabled, requires the state file's create, write, sync, rename and directory sync all to follow the drain. Prepared state skips the first two.
- It did not help under load. On ext4 (Linux 6.11, loop device in a local VM, 60 closes per row, two rounds):

| Other writers on the disk | Median close, current | Median close, prepared |
| --- | ---: | ---: |
| None | 8.2 and 4.8 ms | 3.4 and 3.4 ms |
| One bulk writer | 155 and 153 ms | 182 and 154 ms |

This is a model of the system calls, not of prkdb, on a shared laptop.

### Batch cap: 8 or 64 is not decided

The branch uses 8 (`BATCH_SEGMENTS`). The alternative is 64, as before STO-37. Measured on a Mac with 64 KiB segments, about 200 rewrites per run, and one foreground writer:

| Criterion | 8 against 64 |
| --- | --- |
| Compaction time | About the same. Fast medians 1.6 to 1.8 s against 1.6 to 1.9 s. Durable 2.4 to 2.5 s against 2.4 to 3.0 s. |
| Bytes rewritten | About the same. Each rewritten file needs its own sync and directory sync, whatever the cap. |
| Fast put p99 | No clear difference |
| Durable put p99 | Unresolved. 13 to 21 ms against 8 to 11 ms in all four rounds of the first series. In 16 later pairs, comparing puts over 9 ms, 8 was worse in 8 and better in 8. Other programs loaded the machine in most of them. |
| Files to unlink on a stop | Up to 8 against up to 64 |
| Stop time on an idle disk | Medians 11.7 to 13.5 ms against 11.4 to 14.8 ms (Fast), 3.7 to 4.7 ms against 5.1 to 6.0 ms (Durable) |

All production presets use 1 GiB segments. There the cap applies only when a rewrite shrinks a segment below 32 MiB.

Recommendation: keep 8, because it bounds what a stop must clean up at no measured cost in time or bytes. Check Durable put p99 on Linux before making it permanent.

## Fast p99 with 64 writers is an open blocker

On a Mac, two groups of slow writes add up to about 1 % of all writes: one write per writer for each periodic sync, and a stall of about 1.2 ms inside `write_at`, roughly once per 10 MB. So p99 lies on the edge between about 0.1 ms and more than 1 ms.

STO-30 (`c1af808`) was isolated against its parent in 12 pairs. It raised the share of writes slowed by the `write_at` stall in all 12, by 0.12 percentage points at the median. The number of stalls and the share of writes slowed by a sync did not change consistently. Why a stall then holds up more writers is not known.

| Median of 12 runs | Before STO-30 | STO-30 only | Higher in |
| --- | ---: | ---: | ---: |
| p50 | 32.5 µs | 32.3 µs | 8 of 12 |
| p95 | 66 µs | 63 µs | 4 of 12 |
| p99 | 1,170 µs | 1,219 µs | 10 of 12 |
| p99.9 | 11.1 ms | 9.1 ms | 6 of 12 |
| Writes in 3 s | 2.12 million | 2.25 million | 3 of 12 |
| Writes slowed by a sync | 0.47 % | 0.48 % | 8 of 12 |
| Writes slowed by a `write_at` stall | 0.52 % | 0.63 % | 12 of 12 |

The stall also occurs in a plain file test with no syncs, so it comes from the platform. Moving the sync to another thread did not remove slow writes in that test.

The p99 gate is unchanged and no exception is granted. Linux qualification needs `wal_fast/64w/1k` on one host, in at least 12 alternating pairs: `8dfc0fc` against `c1af808` for STO-30 alone, and `1baf1cb` against the final candidate.

## Dead segments are released without a rewrite (STO-29, STO-34)

Compaction used to write, sync and rename an empty copy of each dead leading segment, then unlink it and sync the directory again. It now does step 1 once, then steps 2 to 4 for each part of the range. A part covers about a million records, so most runs have one. This keeps the space and time a release needs small, whatever the size of the log.

1. Make everything the drop relies on durable, as before: the writes that superseded the dead records, the change-stream floor, and the removal of old checkpoints.
2. Write and sync a **release record**, `{log_start}.released.wal.compact`, then sync the directory.
3. Move the log start past the range, durably.
4. Unlink the segments, sync the directory, and unlink the record.

The number of syncs no longer depends on how many segments a part releases. The scan still stops at the first segment holding any live record, retained delete or pending outbox event, so such a segment is never released this way.

**The recovery check is kept.** A segment left below the log start must be fully empty, or be covered by a valid release record. Without one, recovery still refuses it as damage. Tests cover missing, truncated, corrupt, misnamed and short records, and damaged segments. `crates/prkdb-verify/tests/compaction_release_faults.rs` interrupts a run at every file system operation, in both sync modes: by power loss, by the death of the process, and by a single error after which the process carries on.

**No existing file format changes.** The record is an ordinary segment file of empty frames. Its name ends in `.wal.compact`, which every build already treats as an unused rewrite.

**Downgrade restriction.** If a run is killed, loses power or returns an error between steps 3 and 4, a build without this change refuses to open the directory. It sees released segments that still hold data. Nothing is lost: opening the directory once with the newer build finishes the release, and older builds can then open it. STO-29 already had the same restriction for gaps between released segments.

The maintainer accepted this in principle on 30 December 2026. `compaction_release_faults.rs` checks the conditions:

- In both sync modes, recovery is interrupted at every operation, then again at every operation, and a third time at that same operation, by the death of the process, an I/O error, power loss, and a death followed by power loss. The next open has every acknowledged write. In Fast mode too, because the writes that superseded the released records were synced first.
- That open leaves only file kinds an older build knows, and no segment below the log start. Opening again changes no data. In Durable mode it changes no byte.
- A directory whose record is missing or damaged is refused, and no byte of it changes.

Real builds of `1baf1cb` and `88ab77f` were also run on such a directory. Both refused it, naming the segment and the log start, and changed only the process ID in `LOCK`. After one open with the new build, both opened it with every value intact, wrote to it and compacted it, and the new build opened it again.

This does not cover format-2 builds from before `4d3c650`. They cannot read version 2 of `LOG_STATE`, whatever compaction does. No format-2 build has been released. Version 0.6.0 uses format 1 and has no format check: it does not refuse a format-2 directory but ignores the data and starts empty. No change here can prevent that, so the guide warns against it.

The recovery procedure is in `docs/guide/deployment.md`, "Going back to an older build".

**File system assumption.** If the directory sync after the unlinks fails, the next run repeats it and then removes the record. On a file system where a repeated sync can succeed without having persisted the earlier unlinks, a power cut could bring back a segment without its record. The next open would then refuse the directory. It would not lose data silently.

Recovery also syncs the directory before it removes any leftover, so the log start is durable first (STO-33). Only an open that finds leftovers pays for that sync.

The directory sync after each rename of a rewritten segment must stay. It keeps rewritten segments a durable prefix, which is what stops a dropped delete from bringing back an older put.

## The hosted failures

| Failure | What is proven | What is only expected |
| --- | --- | --- |
| Shards 36, 38, 40, 47: unrelated mutants credited to the shutdown deadline | One mutation worker (`93eec5e`) means no parallel build shares the runner with a timed test. | Fewer false catches. A slow disk alone can still cause one while the limit is on total time. |
| Shard 25: 914 ms in the state sync | That sync is required, and no code change here shortens it. | Nothing. It would fail again on the same disk. |
| Shard 68: Durable p99 from 726 µs to 69 ms during compaction | Releasing dead leading segments now takes a fixed number of syncs for up to about a million records, instead of several for each segment. Rewrites of partly live segments do not gain: in Fast mode, batches of eight can need more log syncs than batches of 64. | A lower p99, because fewer syncs compete with the writer's. Not measured on Linux. |

In the ext4 model above, STO-29 alone cut the release phase from between 191 and 214 ms to between 2.5 and 4.6 ms on an idle disk. Writer p99 over a whole run did not improve consistently, so no p99 gain is claimed.

## The writer liveness failure was a real stall

In run 52454236549, shard 8, unrelated tests in separate processes and directories stalled together. One took 30.9 s against a median of 0.18 s, another 6.3 s against 0.02 s. The put waited more than 3.2 s for a Durable sync. The writer had made no progress for over a second, so reporting it unhealthy was correct. The limits did not change.

The review did find two defects nearby. They do not explain that failure. The detector read the system clock, so setting the clock could cause a false report or hide a real one (STO-31). And a Fast put waited for the periodic sync that its batch triggered, although Fast acknowledges after the write (STO-30). Both are fixed.

Reads of the session and cursor state also waited for `LOG_STATE` syncs. They no longer do, and they never see state that is not yet durable (STO-32).
