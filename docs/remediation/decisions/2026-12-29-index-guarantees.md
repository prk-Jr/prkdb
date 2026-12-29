# What `IndexedStorage` guarantees, and where (KEY-02)

29 December 2026. Decided by the maintainer; implemented on `wip-claude-107-index2`. No stored or exported format changes. KEY-02 stays open until its performance is qualified.

## One record may hold `None`

`#[index(unique)]` on an `Option` field treats `None` as a value like any other: at most one record of a collection may hold it. A second one is refused with `UniqueViolation`. This differs from SQL, where a unique column may hold many nulls. It stays this way because changing it would admit data that an existing database refuses. There is no per-field setting; configurable null handling would need its own decision.

`Some(None)`, `()` and a non-finite float have the same JSON form as `None` (`null`), so they count as the same value. The text `"null"` and the empty string do not.

Tests: `crates/prkdb/tests/index_optional.rs`.

## Which backends enforce unique values

A write of several records can only keep unique values and indexes correct if the backend applies all of it or none of it. `StorageAdapter::atomic_batches()` says whether it does. The default is `false`, so a custom adapter has to opt in.

| Backend | Atomic batches | How | Unique values, single records | Unique values, batches and transactions |
| --- | --- | --- | --- | --- |
| `InMemoryAdapter` | yes | one map lock | enforced | enforced |
| `WalStorageAdapter` | yes | one WAL frame | enforced | enforced, up to 64 MiB per write |
| `CollectionPartitionedAdapter` | yes | forwards to one WAL | enforced | enforced, up to 64 MiB per write |
| `SledAdapter` | yes | one sled transaction | enforced | enforced |
| `SqliteAdapter` | yes | one transaction | enforced | enforced |
| `SegmentedLogAdapter` | no | one record per key | enforced | refused with `UnsupportedCapability` |
| `UringSegmentedAdapter` | no | one record per key | enforced | refused with `UnsupportedCapability` |
| Custom adapter | no, unless it says so | | enforced | refused unless atomic |

The refusal comes before anything is written, claimed or announced. It applies to a write of more than one record that stores at least one record in a collection with a unique field. On a backend without atomic batches these still work as before, and an interrupted one can be partly applied:

- batches that only delete;
- batches on collections without a unique field.

"Enforced" covers every write through `IndexedStorage` handles over one storage in one process. An adapter without an `allocation_lock` cannot share its indexes between handles and must be used through one.

## No write goes around the indexes

A collection belongs to `IndexedStorage` from its first write there. An insert, batch or transaction that the backend cannot take (too large, or several records it cannot apply atomically) does not count. Nor does a record that cannot be serialized or indexed. Any other write does, even if it ends up writing nothing: one refused for a duplicate value, `upsert_timestamped`, and, if the collection exists, `update` and `update_where`, which must take the collection before they can read and change its records. From then on every other write path refuses it with an error naming the API and the collection, before changing anything. Reads keep working.

| Path | Refused for an `IndexedStorage` collection |
| --- | --- |
| `CollectionHandle` puts, deletes, batches, time-to-live writes | yes |
| Expiry of records with a time to live | the record stays in storage; `TtlStorage` still reports it as expired |
| `PrkDb` record API by name (HTTP, command line) | yes |
| `PrkDb::put`, `PrkDb::delete` and `PrkDb` transactions with a raw key | yes, when the key belongs to such a collection |
| `CollectionPartitionedAdapter` writes by collection name | yes |
| `Catalog::id_for_name` | yes: it hands out an id to write under |

A raw key shaped like a record of a collection id that nobody has is accepted, since it may be any binary key. No collection is ever given that id, whether the key was written before or after the last open (KEY-23): creating a collection first counts the keys in its range. That takes one count if the id is free, and one more for each used id it tries. On the WAL and in-memory backends it looks at every key in the database, but reads no value. The maintainer accepted this cost on 29 December 2026. Creating a collection in a database of 1 million keys took 0.11 to 0.14 s in memory and 0.13 to 0.25 s on the WAL (fastest and median of 15, release build, 100-byte values, Apple silicon at load 70, so an upper bound); below 100,000 keys the count took under 3 ms. While it counts, other collections can't be created, and raw writes to keys shaped like records of an id that is new to this open wait; ordinary keys don't. On the WAL the count also occupies one async worker thread. (It needs an adapter with an `allocation_lock` and prefix scans, and covers the keys `IndexedStorage` can use, those without a namespace.) Each such id used since the open also takes a map entry in memory until the storage closes, so very many random binary keys that start with a zero byte cost memory. Two paths stay unguarded on purpose:

- **`StorageAdapter` calls (`db.storage()`).** They are the layer underneath, which backup restore and `IndexedStorage` itself use. After writing records there, open a new handle so that its indexes are rebuilt.
- **Multi-raft databases.** Their partitions are not under `IndexedStorage`. The collection catalog there is KEY-05 (Phase 4).

Tests: `crates/prkdb/tests/index_bypass.rs`.

## The 64 MiB limit stays

One write is one WAL frame, whose payload is limited to 64 MiB (`MAX_PAYLOAD_LEN`) before compression. A larger write is refused as a whole, with an error giving its size and the limit, before any record, index entry, unique claim or notification exists. It is never split, because a crash between two frames would leave part of it. Without compression the limit is 6 bytes tighter, because the batch header is part of the payload.

Tests: `the_wal_frame_limit_is_exact_and_refuses_the_whole_write`, `the_compressed_wal_frame_limit_counts_uncompressed_bytes` and `an_oversized_write_is_refused_before_it_is_submitted` in `crates/prkdb/tests/index_backends.rs`.

## Integers are ordered exactly up to 128 bits

This holds at any depth: in tuples, lists, maps and structs as well as plain fields. An integer beyond 128 bits is refused instead of being rounded, with `Validation`, or with `Serialization` if it is also beyond the range of a float (about 310 digits). Index keys exist only in memory, so stored records are unaffected.

## Interrupted writes

A write keeps its unique values claimed until it is known whether it landed. If its runtime shuts down first, the claim is settled in the background with a storage barrier. If that fails, `IndexedStorage` refuses the collection until the database is reopened; the claim is never released early. The same happens if the last handle that uses the collection's indexes goes away before the write is settled.

The other write paths follow the same rule for a collection `IndexedStorage` does not manage yet: it cannot take the collection until their unfinished writes are settled. If one cannot be settled, those paths keep working and only `IndexedStorage` is refused until a reopen.

Tests: `crates/prkdb/tests/index_abandoned.rs`.

## Crash coverage

`cargo xtask verify --profile index --mode durable|fast` checks records, index results, entry counts and unique ownership after every operation, restart and power loss. The typed runs of the existing profiles also compare collection `a`'s index; their operations are unchanged. No gate runs the `index` profile yet: adding it is part of integration.

## What callers may notice

- Writing to an `IndexedStorage` collection through another API now fails. Use `IndexedStorage` for it.
- Restoring a backup with the command line still works for such collections.
- Batches on a unique collection fail on the segmented backends. Write the records one at a time.
- `StorageAdapter` has two new methods with defaults, `atomic_batches` and `check_batch_size`. A custom adapter that already applies `submit_batch` atomically must return `true` from the first to keep accepting batches on unique collections.
- A single put or delete on SQLite is now a transaction of its own, so that an abandoned one cannot land late.
- SQLite and sled batches are now transactions. A batch that fails part way changes nothing.
