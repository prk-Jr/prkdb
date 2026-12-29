# First indexed insert and WAL cache hit: where the instructions went

Date: 2026-12-29. Branch `wip-107-hotpath-costs`, base `1baf1cb`.

Hosted run 52454236508 failed two historical instruction limits: the first indexed
insert (99,456 against 91,312) and the WAL cache-hit get (2,511 against 2,052).

## Causes and changes

- **Insert.** serde writes a `Vec<u8>` field as a number per byte, and serde_json's
  formatter made one `memcpy` call for each. `record_json` writes the same bytes with
  constant-length appends, taking the digits from a table. The stored JSON is unchanged.
- **Get.** A hit hashed its key twice in the cache, once for the shard and once for the
  shard's map, went through an async lock it never waited on, and carried the file-read
  path's state in the future that every call allocates. The cache now hashes once and uses
  a short synchronous lock, and file reads no longer add state to the future. A run of
  misses still gives its worker back, through Tokio's cooperative budget.
- **Index hash.** The index still uses SipHash with a random key per map, because clients
  choose the keys. It no longer hashes a key's length as well: SipHash's own padding
  already separates byte strings of different lengths.

## What the synchronous lock requires

A thread that waits for it is blocked, not parked, so little may happen while it is held:

- A cached value above 16 KiB is shared by reference count and copied after the unlock.
- Keys and values that an operation displaces are freed after the unlock.
- An insert that grows a shard's map still rehashes that shard's keys under the lock, as
  the base did. This is rare.

## Batches that write one key more than once

All ops of a batch share the frame's LSN, so the LSN check on cached values cannot tell
them apart, and readers do not wait for a frame to be published. Two rules follow:

- The cache stores only the last value a batch has for a key. Early commits of this branch
  (`85f237e` to `2f3c09d`) broke this and must not be used on their own.
- A put or delete that a later op of the batch overrides reaches neither the index nor the
  cache. The base shows such ops for a moment, but nothing in it writes such a batch. The
  `submit_batch` of `wip-claude-107-index2` lets callers do so, so the merged code has to
  apply `overridden_ops` there too.

Not changed: the sync points, the LSN check on every cached value, the retry count for a
frame that compaction moved, cache capacity, the public API and the file formats.

## Local evidence

Callgrind in an amd64 container on an arm64 Mac, at `0949076`; later commits change only
tests and this note. This is screening, not the gate. On the base it gave the hosted figure
exactly for the get, and 3,407 more for the insert, so only the insert's change is
comparable.

| Case | Base | This branch | Hosted limit |
|---|---|---|---|
| WAL cache-hit get | 2,511 | 1,985 | 2,052 |
| First indexed insert | 102,863 | 65,713 | 91,312 |

## Limits

- The historical gate has not passed. It needs a hosted run.
- The merge with `wip-claude-107-index2` has not been measured. Earlier figures for a merge
  with that work predate the changes above and no longer apply.
- Of the get's instructions, 511 are the `seize` crate registering the thread on its first
  read. That happens once per thread, and it stays in the count: registering earlier would
  only hide it.
- Criterion has not been run yet.
