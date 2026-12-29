# Shutdown and compaction sync costs on PR #107

For the maintainer. It covers what was changed, what cannot be guaranteed, and two decisions that would change an existing contract. Neither has been implemented.

## A 200 ms shutdown cannot be guaranteed on every filesystem

Closing a Fast log runs three syncs in order: the active segment, the new `LOG_STATE`, and the directory after the rename. The clean-close marker holds the final LSN, so none of them can run before the last write. The drop may not return, or release the directory lock, until all three finish.

`crates/prkdb/tests/shutdown_barriers.rs` shows this without a clock. It holds each sync in turn, and each time the drop has not returned and a second open is refused as `Locked`. A drop therefore takes at least as long as those syncs. In CI a single state sync has taken 216 ms (run 52454236549, shard 18) and 259 ms (run 52257144881, shard 7), so the limit was missed before anything else was counted.

The 200 ms test is unchanged. It passes only when the runner's disk is fast enough.

## Preparing the state file early is rejected

`2a6d95a` proposed writing and syncing `LOG_STATE.tmp` before the close. Two reasons against it:

- The intact shutdown test, with `chaos` enabled, requires the state file's create, write, sync, rename and directory sync all to follow the drain. Prepared state skips the first two.
- It did not help under load. On ext4 (Linux 6.11, loop device in a local VM, 60 closes per row, two rounds):

| Other writers on the disk | Median close, current | Median close, prepared |
| --- | ---: | ---: |
| None | 8.2 and 4.8 ms | 3.4 and 3.4 ms |
| One bulk writer | 155 and 153 ms | 182 and 154 ms |

This is a model of the system calls, not of prkdb, on a shared laptop.

## What changed in compaction (STO-29)

Releasing dead segments used to sync the directory after each unlink. It now syncs once after the last. In the regression test, releasing 12 segments goes from 12 directory syncs to 1.

The log start is durable before the first unlink, so no acknowledged data depends on the order. A crash can now leave any subset of the released segments, and recovery accepts the gaps. **For the key-value log, a build without this change refuses to open a directory left with such a gap.** That matters only when downgrading after a crash during a release. Stream logs already accepted gaps.

Recovery now also syncs the directory before it removes any leftover, so the log start is durable first (STO-33). Only an open that finds leftovers pays for that sync.

In the same ext4 model, the release phase took 2.5 to 4.6 ms instead of 191 to 214 ms on an idle disk. Writer p99 over a whole compaction run did not improve consistently, so no p99 gain is claimed.

A stop request is not polled during the release. Once the log start has moved, the release only checks and unlinks dead segments and then syncs once. Stopping part-way would leave that cleanup to the next open.

## The writer liveness failure was a real stall

In run 52454236549, shard 8, unrelated tests in separate processes and directories stalled together. One took 30.9 s against a median of 0.18 s, another 6.3 s against 0.02 s. The put waited more than 3.2 s for a Durable sync. The writer had made no progress for over a second, so reporting it unhealthy was correct. The limits did not change.

The review did find two defects nearby. They do not explain that failure. The detector read the system clock, so setting the clock could cause a false report or hide a real one (STO-31). And a Fast put waited for the periodic sync that its batch triggered, although Fast acknowledges after the write (STO-30). Both are fixed.

## Decisions needed

1. **Shutdown limit.** Either keep the 200 ms wall-clock test and accept failures on slow runners, or replace it with a limit on work outside the required syncs. The second changes the acceptance criterion. Fewer syncs at close would need a different clean-close protocol and probably a format change, before the Task 2.24 freeze.
2. **Rewriting fully dead segments.** Compaction writes, syncs and renames an all-elided copy of each dead leading segment, then deletes it. Skipping the copy would remove two syncs per dead segment, the largest remaining cost. Recovery currently refuses a released segment that still holds live frames, and that check would have to go or be replaced by a durable record of what was released.

The directory sync after each rename must stay. It keeps rewritten segments a durable prefix, which is what stops a dropped delete from bringing back an older put.
