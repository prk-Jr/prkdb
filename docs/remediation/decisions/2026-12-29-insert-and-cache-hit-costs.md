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

Not changed: the sync points, the LSN check on every cached value, the retry count for a
frame that compaction moved, cache capacity, the public API and the file formats.

## Local evidence

Callgrind in an amd64 container on an arm64 Mac. This is screening, not the gate. On the
base it gave the hosted figure exactly for the get, and 3,407 more for the insert, so only
the insert's change is comparable.

| Case | Base | This branch | Hosted limit |
|---|---|---|---|
| WAL cache-hit get | 2,511 | 2,046 | 2,052 |
| First indexed insert | 102,863 | 65,873 | 91,312 |

Merged with `wip-claude-107-index` at `4664dd8`: get 2,048, insert 77,712.

## Limits

- The historical gate has not passed. It needs a hosted run.
- The get's margin is 6 instructions here and 4 once merged, so an unrelated change could use it up. Of the
  rest, 511 are the `seize` crate registering the thread on its first read. That happens
  once per thread, and it stays in the count: registering earlier would only hide it.

## Open choice for the maintainer

Hashing the key for the main index costs about 214 of the remaining instructions. It uses
SipHash, which resists keys chosen to collide. A faster hasher would widen the margin but
weaken that protection, and clients choose the keys. Recommendation: keep SipHash, and
revisit only if the hosted run misses the limit.
