# Stream resume after a lossy restart

24 December 2026. Approved for isolated local implementation. This supersedes the CRC prerequisite for Task 2.15b.6. The accessor at 947ef54 remains unmerged under its performance hold. No diagnostic result, threshold change or publication is implied.

## Why sessions work

Task 2.15b.10 already persists the first LSN available for reuse after recovery of a Fast WAL. Before opening for writes the WAL syncs its surviving prefix. For a given directory and partition, the first subsequent boundary determines whether a delivered frame survived. The session is stable for the lifetime of the opened log. Byte-identical refills have a different history. A content checksum cannot distinguish them.

An offset is a packed EventSeq. If the next position is n, the last delivered frame is (n − 1) shifted right 16 bits. A batch of 65,536 records ends exactly at the next frame's first position. Subtract before shifting. Reject a checked position with no possible predecessor. Ask Wal::cursor_diverged about the resulting frame and the stored session, then apply ordinary next-position bounds. The check requires no historical header I/O. In particular a retained-away durable predecessor does not need to be present. A future or unavailable session fails closed. Sessions identify history within a directory. They do not authenticate a restored directory or distinguish unrelated streams that share a name.

## Compatibility and upgrade

The existing 14-byte version 1 position remains little endian. Its fields are version, next offset (eight bytes), check kind and four bytes of check data. The approved extension uses kind 2 for an unsigned session. Zero is meaningful. If the session cannot fit, refuse the commit before writing. There is no WAL format change or fixture regeneration.

Bare bincode offsets and kind 0 are caller-managed and unchecked. Kind 1 remains readable through the legacy typed API. A session-aware reader refuses kind 1 because it cannot verify the old CRC. It never treats CRC bits as a session. Legacy typed reads likewise refuse kind 2. Raw offset and group reporting remain available. The golden byte test and fuzz seeds pin the new representation alongside the existing format checks.

**Upgrade all consumers sharing an offset store before enabling session commits.** Older binaries reject kind 2. Do not downgrade a group with checked commits or manually strip its checks. Back up the offsets and plan a deliberate replay from a known safe point if a group needs migration. Custom stores must implement both stream position methods to support checked commits. The offset-only default refuses session writes.

## Delivery contract

Pass the stream's validated root name and a static assignment from the coordinator. Quiesce old members before reassigning partitions. The built-in store is a shared Durable KV adapter at `__offsets` using the same VFS. A caller-supplied store owns its persistence policy and must isolate equal names from different roots.

Each poll stages progress until the entire returned batch is available. Latest captures each partition's end at assignment. A timed poll waits for an append after an empty scan and checks the durable watermark again at timeout because a sync alone need not wake append waiters. One oversized first record can exceed the byte budget to make progress.

Commit records the next position following a delivered record. Explicit partial commits must match a record in the last returned batch for that partition. Successful explicit commits supersede pending automatic commits for the same batch. Seek and empty reads create no delivery proof. Automatic commits run on subsequent polls when enabled. Writes are independent across partitions. A failed commit can leave a subset saved. Application processing must tolerate replay.

Divergence and range errors propagate by default. ResetToEarliest explicitly opts into a logged reset. The stream model and keyed-feed mutation witness remain due in Task 2.15b.7 before EVT-07 closure.
