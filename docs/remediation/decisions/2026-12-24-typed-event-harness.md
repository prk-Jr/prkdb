# Typed and event harness: Task 2.18 split and Task 2.21 corrections

24 December 2026. Approved by the maintainer (`.agents/designs/phase2-claude-handoff.md`) for local implementation on `wip-2.18a-events`. This changes no ledger status, threshold, seed count or performance floor.

## Why 2.18 is split

Task 2.18 put three things in one step: typed collections with checkpoint and compaction in the blocking profile, and secondary-index queries. Only the queries depend on Task 2.17 (KEY-02, KEY-04). The typed harness itself does not, and Task 2.21 needs it.

- **2.18a** (now): `TypedSut` (collection `a` through `IndexedStorage::upsert`, collection `b` through a batched `CollectionHandle`), keys that name a collection, and `Checkpoint` and `Compact` in the blocking profile with the plan's weights. Restarts close deterministically and open once.
- **2.18b** (after 2.17): `Sut::index_query`, the checker's index comparison after every restart and power loss, and the test `blocking_profile_checks_secondary_indexes`, all mandatory. Task 2.18 and the Phase 2 gate are not complete until 2.18b passes. 2.18a adds no ignored test in its place.

The CLI default stays `--sut fault` for every profile that uses FaultFs (review, 25 December). Making `typed` the default, as the original 2.18 design said, would switch every existing Fast gate to a run that fails on the base's two-frame `upsert` until 2.17 merges, and would leave no gate on the raw adapter. Typed runs are selected explicitly until then.

The historical branch `wip-2.18` (70bb10c) waited out the data-directory lock with a retry loop and polled until the batching worker released the database. Neither is ported. Since `0d3bfbe`, dropping the last batching handle with nothing unexecuted releases the executor's database at once (STO-13), and every acknowledged batched `put` was flushed. `TypedSut::close` therefore drops every handle and fails if anything still holds the database. The reopen is a single attempt, and a `Locked` error is a finding.

## Why 2.21 changes

**Events are durable in both modes.** The EVT-01 fix (`f875b1c`) makes an event's frame durable before its sequence is returned, in Fast mode too (`power_loss.rs::fast_event_sequence_is_durable_before_ack`). The plan's allowance that a Fast power loss may lose an event and reuse its sequence is obsolete. On one sequential WAL, a synced frame also makes every earlier frame durable. So an acknowledged event commits the whole acknowledged prefix before it, including ordinary Fast writes. Ordinary Fast writes after it can still be lost.

The model enforces this itself: after an acknowledged emit it marks every pending mutation durable. It does not rely on the SUT's own durability report. Batched `b` puts and `b` deletes of a present record also publish an event on `harness_b:0` through the same path (`event_append`, `delete_with_event`). The model applies the same rule to them in `TypedSut` runs.

**Emit uses a dedicated collection.** Task 2.17's KEY-06 fix refuses `CollectionHandle` writes to a collection that `IndexedStorage` allocated, so collection `a` cannot carry events. Collection `b` cannot either: its own puts and deletes already publish on `harness_b:0`, so "exactly one new event per emit" would be ambiguous there. Emit writes `HarnessEvents` (persisted name `harness_events`, stream `harness_events:0`) with `CollectionHandle::put_sync`, under its own keys `[b'e', b'k', id]`. The A/B key generator is unchanged.

**The harness keeps its own history.** `put_sync` returns no sequence. Around every emit the runner reads the outbox and filters the exact stream identity. Everything before the id's last `:` must equal `harness_events:0`, and the suffix must be exactly 20 digits. A repeated id is rejected before any map is built. The runner then requires all of these:

- the stream before the emit equals the history;
- exactly one new row appears;
- earlier rows are unchanged;
- the new row's bytes equal `bincode(OutboxRecord::Put(record))`;
- the new sequence is above every sequence ever published;
- the record reads back;
- the change feed shows the record's put in the same WAL frame as the event.

The raw `FaultSut` and `WalSut` emit through `put_with_event`, and the runner also checks the returned `EventSeq` against the observed row.

After every restart, power loss, checkpoint and compaction, the stream must equal the published history minus explicit drains, with the bytes first observed. The high-water mark survives drains.

A matching payload does not prove that the record and event share one frame. That is why the change-feed check exists, alongside `FaultSut`'s one-frame accounting.

## Weights

2.18a: Put 50, Delete 18, Reopen 7, Crash 7, PowerLoss 8, Checkpoint 5, Compact 5.
2.21: Put 45, Delete 16, Emit 10, Reopen 7, Crash 7, PowerLoss 7, Checkpoint 4, Compact 4.
Discovery gains Emit with 8 and Put falls from 51 to 43, so it still enables every keyed op.

Changing the blocking weights changes which keyed ops a seed draws. Fault parameters come from their own random stream, and the stream workload has its own generator and device, so stream sequences are unchanged. A pinned digest of the stream sequences checks this.
