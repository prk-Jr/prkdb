# Streams

A stream is an append-only, ordered log of records stored in its own data directory.
Records are immutable. The only way to remove old records is through
[retention](#retention), which you configure. Streams use the same single write-ahead log
as PrkDB's key/value store, with the same durability modes.

Use a stream when you want every event in order (an audit log, change events, a work
queue that consumers read at their own pace). Use a key/value collection when you want
the latest value per key.

## Opening a stream and appending

Run the Rust examples inside an async function on Tokio that can propagate errors with `?`.
Keep `log` open through the reading example.

```rust
use prkdb::stream_log::{Record, StreamConfig, StreamLog};

let log = StreamLog::open(StreamConfig::new("./data/orders")).await?;

let ack = log
    .append(vec![
        Record { key: Some(b"order-1".to_vec()), value: b"created".to_vec(), headers: vec![] },
        Record { key: Some(b"order-1".to_vec()), value: b"paid".to_vec(), headers: vec![] },
    ])
    .await?;

println!("first offset {}, last offset {}", ack.first(), ack.last());
```

- One `append` writes its records as one unit. Crash recovery preserves the entire batch or none of it.
- An append holds 1 to 65,536 records. Each record has an optional key, a value and
  optional headers (name/value pairs).
- A stream directory holds only a stream. Opening it as a key/value store, or a key/value
  directory as a stream, fails before PrkDB writes to the WAL or changes stored data.
  PrkDB acquires the directory lock first, so it can update the process ID in `LOCK`
  even when the format check fails.
- One process at a time can open a stream directory. A second open fails with `Locked`.

### Errors an append can return

- `WriteBackpressure`: the append was refused before it was queued. Nothing was written, so
  retrying is safe.
- `WriteNotConfirmed`: the append was queued but no answer came within the deadline. It
  **may still land**. Retrying can write the records twice, so make records idempotent or
  check before retrying.
- A disk or sync failure stops the stream's writer until the stream is reopened.
  Retention cannot free space on a stopped writer, so keep a stream's size below the
  volume's capacity.

## Offsets

Every record gets an offset (`EventSeq`), a 64-bit number that only grows.

- Offsets are **sparse**. Records in one append have consecutive offsets, but there can
  be gaps between appends. A read in a gap resumes at the next available record.
  Use `batch.next` to continue reading. Subtracting offsets cannot tell you how many
  records remain.
- Offsets are **never reused or renumbered**, across restarts and retention, with one
  exception: in `Fast` mode, a power cut can lose acknowledged records, and their offsets
  are then given to new records.
- `earliest()` is the start of the retained range. `next_offset()` is the exclusive end
  of acknowledged writes and `durable_end()` is the exclusive end of synced writes.
  These boundaries can differ from the last record's offset plus one.

## Reading

```rust
use prkdb::stream_log::{ReadLimits, StartAt};

let mut from = StartAt::Earliest;
loop {
    let batch = log.read_from(from, ReadLimits::default()).await?;
    for record in &batch.records {
        println!("{} {:?}", record.offset, record.value);
    }
    if batch.records.is_empty() {
        break;
    }
    from = StartAt::Offset(batch.next);
}
log.close()?;
```

- `StartAt::Earliest` starts at the oldest stored record. `StartAt::Latest` starts after
  the last one on each call. To follow new appends, save the returned `batch.next` and
  read from `StartAt::Offset(batch.next)` next time.
  `StartAt::Timestamp(ms)` is a coarse seek: it starts at the first record of the oldest
  segment whose newest record is at or after `ms`, so it can return some older records.
  `StartAt::Offset(o)` starts at `o`.
- `ReadLimits { max_records, max_bytes }` stops a batch at whichever comes first, but a
  batch always holds at least one record if one is available, so one large record cannot
  block a reader. The defaults are 1,000 records and 1 MiB.
- An offset below `earliest()` (retention removed it) or above `next_offset()` fails with
  `OffsetOutOfRange { requested, floor, end }`. Offset `0` is always below the floor.
  Read from the beginning with `StartAt::Earliest`.
- `read_from` sees every acknowledged record. In `Fast` mode that includes records a power
  cut can still remove. Use `read_durable_from` to process only synced records.
- `wait_for(after, timeout)` waits for `next_offset()` to exceed `after`. Pass the current
  `next_offset()` to wait for another append.

## Durability modes

Streams use the same two modes as the rest of PrkDB. Set `cfg.wal.sync_mode` before opening the stream.

- **`Durable`** is the default. The writer acknowledges a batch after syncing it to disk.
  Group commit shares one `fdatasync` across the writes in that batch.
- **`Fast`** acknowledges an append once it is written to the operating system. A sync
  starts once `cfg.wal.sync_interval_ms` (default 10 ms) has elapsed since the oldest
  unsynced write.
  `cfg.wal.sync_interval_ms` is a target. It cannot bound data loss because the sync starts
  at the writer's next opportunity and takes as long as the disk does. Every record below
  `durable_end()` survives a power cut. Any acknowledged record at or above it may be lost.
  `log.sync().await` closes that window. When it succeeds, everything acknowledged before
  the call is on disk.

`close()` syncs before it returns and reports a sync failure.

## Retention

By default a stream **keeps every record**. Retention deletes the oldest records, for
every reader, when a segment qualifies. Set these options before opening the stream.

```rust
use prkdb::stream_log::{RetentionPolicy, StreamConfig};
use std::time::Duration;

let mut cfg = StreamConfig::new("./data/orders");
cfg.retention = RetentionPolicy {
    max_age: Some(Duration::from_secs(7 * 24 * 3600)), // delete records older than 7 days
    max_bytes: Some(50 * 1024 * 1024 * 1024),          // target 50 GiB
};
```

- Records are stored in segment files (128 MiB by default) and retention removes whole
  sealed segments, oldest first. A segment qualifies if its newest record has expired
  **or** deleting it would leave at least `max_bytes` bytes. Size retention can therefore
  leave more than the target, and age retention can reduce the stream below it.
- With `max_age` set, the active segment is closed after a quarter of `max_age` (or
  `segment_max_age`), so a stream that stops receiving writes still ages out.
- Retention runs every `retention_interval` (default 60 s). `apply_retention()` runs it
  now and reports what it removed.
- **Retention ignores readers.** A consumer that falls behind loses the records it had
  not read yet, and finds out through `OffsetOutOfRange`. Size the limits for your
  slowest reader.
- Offsets of retained records keep their meaning.
- A crash during retention is completed on the next open.
- On **Windows**, deletion is best effort. An open reader can prevent file removal. Retention
  then reports an error for that run and tries again at the next interval; the stream
  keeps working, and those records are already outside `earliest()`.

## Partitioned streams

A partitioned stream spreads appends over a fixed number of independent streams, for
throughput across writers. Use a separate directory from the single stream above.

```rust
use prkdb::stream_log::{PartitionedStream, Record, Route, StreamConfig};
use std::{path::Path, sync::Arc};

let root = Path::new("./data/order_events");
let orders = Arc::new(PartitionedStream::open(root, 8, StreamConfig::new(root)).await?);
let (partition, ack) = orders
    .append(
        Route::Key(b"customer-42"),
        vec![Record { key: None, value: b"paid".to_vec(), headers: vec![] }],
    )
    .await?;
println!("partition {partition}, offset {}", ack.first());
```

- The partition count is fixed when the stream is created (1 to 256) and stored with it.
  Opening it with a different count is refused.
- `Route::Key(bytes)` sends every append with the same key to the same partition, so
  records for one key stay in order. The mapping is the same on every platform and Rust
  version. `Route::RoundRobin` spreads appends evenly. `Route::Partition(p)` picks one.
- Order is kept within a partition, not across partitions. Each partition has its own
  offsets.
- `orders.partition(p)` returns `Some(&StreamLog)` for a valid partition.

## Consumers

A `StreamConsumer` reads assigned partitions of a `PartitionedStream`. Give each member
of a group a distinct set of partitions and stop the old owner before reassigning one.
The stream name must match the root directory's final component and follow `^[a-z][a-z0-9_]{0,63}$`. This example uses
`orders` from above and imports `AutoOffsetReset` from the `prkdb-types` crate.

```rust
use prkdb::stream_log::{ReadBound, StreamConsumer, StreamConsumerConfig};
use prkdb_types::consumer::AutoOffsetReset;
use std::time::Duration;

let mut config = StreamConsumerConfig::new("billing");
config.auto_offset_reset = AutoOffsetReset::Earliest;
config.read_bound = ReadBound::Durable;
let mut consumer = StreamConsumer::new(
    orders.clone(),
    "order_events",
    (0..orders.partitions()).collect(),
    orders.default_offset_store().await?,
    config,
).await?;

for (partition, record) in consumer.poll(Duration::from_secs(1)).await? {
    println!("{partition} {} {:?}", record.offset, record.value);
}
consumer.commit().await?;
```

With no saved position, the default `Latest` starts at the end captured when the
consumer was created. `Earliest` starts at the retention floor. The default
`ReadBound::Acked` includes unsynced Fast writes. `ReadBound::Durable` waits for
records to be synced before delivering them.

Commit **after** processing succeeds. The built-in Durable store saves the next
position per group and partition. A failure can leave some partitions committed,
so make processing safe to repeat. Use `commit_offsets` for processed prefixes of
the last delivery. Automatic commits are off by default. When enabled, a later
poll commits prior deliveries once the interval has elapsed.

Two errors require a recovery decision by default.

- `OffsetOutOfRange` means the next position is outside the retained range.
  Check whether retention deleted unread records before choosing a new position.
- `OffsetDiverged` means recovery could not confirm the committed record's history.
  After a Fast power loss, another record can occupy the same offset. Reconcile
  any effects of lost records before replaying.

`OnOutOfRange::ResetToEarliest` logs either error and resumes at the oldest retained
record. This can replay records and cannot recover deleted data. Upgrade all consumers
sharing a store before using checked commits. Older clients cannot read the new checks.

## Performance

A [Linux benchmark run](https://github.com/prk-Jr/prkdb/actions/runs/37112266956)
on a GitHub-hosted Ubuntu 24.04.5 runner measured three repetitions at
revision `797f8c6`. With one writer appending one uncompressed 1 KiB record
at a time, the observed ranges were

| Mode    | Records per second | p99 append latency |
| ------- | -----------------: | -----------------: |
| Durable |        3,291–3,527 |     569.1–871.4 µs |
| Fast    |      22,932–23,515 |       54.9–59.6 µs |

Fast can lose acknowledged writes on power loss. Choose the mode based on
the durability your application requires.

The single-reader test measured 1,303.6–1,322.0 MB/s for cached 1 KiB tail
reads and 412.7–413.3 MB/s for cold 64 KiB reads. The two tests use
different record sizes and cache conditions. These historical ranges depend on hardware
and workload.

### Performance targets

The [Linux decision record](../remediation/decisions/2026-12-23-stream-append.md)
requires all three repetitions to meet each target.

| Target                  | Result               | Observation                                                                                                                      |
| ----------------------- | -------------------- | -------------------------------------------------------------------------------------------------------------------------------- |
| T1 single-record append | Miss                 | Fast with one writer and 1 KiB reached 94.38% of raw WAL throughput once, below 95%. All other cases passed.                     |
| T2 batching             | Pass                 | Durable with one writer and 1 KiB exceeded 50× the record rate when batching 100 records.                                        |
| T3 reads                | Tail miss, cold pass | Cached tail reads missed 50% of cached `pread` in every run. Cold reads exceeded 30% of cold `pread`.                            |
| T4 retention            | Miss                 | With 64 Durable writers and 1 KiB records, p99 exceeded 1.2× ordinary append p99 in two runs. All three runs reclaimed segments. |

The [separate T5 reopen test](../remediation/decisions/2026-12-23-stream-reopen.md)
passed locally on an Apple M3 running macOS at revision `58baccd`. For 1 GiB,
stream open averaged 124.719 ms and keyed full replay averaged 446.591 ms.
The Linux probe did not measure this pair.
