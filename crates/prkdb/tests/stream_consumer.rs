//! Stream commits are next positions, bound to the session of the delivered frame.
use prkdb::consumer::ConsumerGroupCoordinator;
use prkdb::partitioning::AssignmentStrategy;
use prkdb::stream_log::*;
use prkdb_core::wal::{CompressionConfig, SyncMode};
use prkdb_types::consumer::AutoOffsetReset;
use prkdb_types::error::StorageError;

use std::{path::Path, sync::Arc, time::Duration};

struct Fixed;
impl Clock for Fixed {
    fn now_ms(&self) -> i64 {
        123
    }
}
fn setup(root: &Path, mode: SyncMode) -> StreamConfig {
    let mut cfg = StreamConfig::new(root);
    cfg.wal.sync_mode = mode;
    cfg.wal.sync_interval_ms = 60_000;
    cfg.wal.segment_bytes = 4096;
    cfg.wal.compression = CompressionConfig::none();
    cfg.clock = Arc::new(Fixed);
    cfg.retention_interval = Duration::ZERO;
    cfg
}
fn rec(n: u8) -> Record {
    Record {
        key: None,
        value: vec![n; 1000],
        headers: vec![],
    }
}
fn config() -> StreamConsumerConfig {
    StreamConsumerConfig {
        auto_offset_reset: AutoOffsetReset::Earliest,
        max_poll_records: 1,
        ..StreamConsumerConfig::new("readers")
    }
}
async fn consumer(s: &Arc<PartitionedStream>, cfg: StreamConsumerConfig) -> StreamConsumer {
    StreamConsumer::new(
        s.clone(),
        "events",
        vec![0],
        s.default_offset_store().await.unwrap(),
        cfg,
    )
    .await
    .unwrap()
}
#[tokio::test]
async fn reset_commit_seek_resume_and_custom_store() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("events");
    let other = dir.path().join("other");
    let offsets = PartitionedStream::open(&other, 1, StreamConfig::new(&other))
        .await
        .unwrap();
    let store = offsets.default_offset_store().await.unwrap();
    let s = Arc::new(
        PartitionedStream::open(&root, 1, StreamConfig::new(&root))
            .await
            .unwrap(),
    );
    let batch = s
        .partition(0)
        .unwrap()
        .append(vec![rec(3), rec(4)])
        .await
        .unwrap();
    for reset in [AutoOffsetReset::None, AutoOffsetReset::Latest] {
        let mut c = StreamConsumer::new(
            s.clone(),
            "events",
            vec![0],
            store.clone(),
            StreamConsumerConfig {
                auto_offset_reset: reset,
                ..config()
            },
        )
        .await
        .unwrap();
        let out = c.poll(Duration::ZERO).await;
        if reset == AutoOffsetReset::None {
            assert!(out.is_err());
        } else {
            assert!(out.unwrap().is_empty());
        }
    }
    let mut c = StreamConsumer::new(s.clone(), "events", vec![0], store.clone(), config())
        .await
        .unwrap();
    assert_eq!(
        c.poll(Duration::ZERO).await.unwrap()[0].1.offset,
        batch.first()
    );
    assert_eq!(c.position(0), Some(batch.last()));
    c.commit().await.unwrap();
    let mut resumed = StreamConsumer::new(s.clone(), "events", vec![0], store.clone(), config())
        .await
        .unwrap();
    assert_eq!(
        resumed.poll(Duration::ZERO).await.unwrap()[0].1.offset,
        batch.last()
    );
    resumed.seek(0, StartAt::Offset(batch.first())).unwrap();
    assert_eq!(
        resumed.poll(Duration::ZERO).await.unwrap()[0].1.offset,
        batch.first()
    );
    assert!(!root.join("__offsets").exists());
    assert!(other.join("__offsets/FORMAT").exists());
    assert!(store
        .get_stream_position("readers", "events", 0)
        .await
        .unwrap()
        .unwrap()
        .session
        .is_some());
}
#[tokio::test]
async fn resume_after_retention_removes_last_consumed_frame() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("events");
    let mut cfg = setup(&root, SyncMode::Durable);
    cfg.retention.max_bytes = Some(1);
    cfg.wal.segment_bytes = 400_000;
    let s = Arc::new(PartitionedStream::open(&root, 1, cfg).await.unwrap());
    let log = s.partition(0).unwrap();
    let mut r = rec(1);
    r.value.resize(300_000, 1);
    let a = log.append(vec![Record::default(); 65536]).await.unwrap();
    let b = log.append(vec![r.clone()]).await.unwrap();
    let mut c = consumer(
        &s,
        StreamConsumerConfig {
            max_poll_records: 65536,
            ..config()
        },
    )
    .await;
    let delivered = c.poll(Duration::ZERO).await.unwrap();
    assert_eq!(delivered.len(), 65536);
    assert_eq!(delivered[65535].1.offset, a.last());
    assert_eq!(c.position(0), Some(b.first()));
    c.commit().await.unwrap();
    let pos = s
        .default_offset_store()
        .await
        .unwrap()
        .get_stream_position("readers", "events", 0)
        .await
        .unwrap()
        .unwrap();
    assert!(pos.session.is_some());
    assert_eq!(pos.offset.0, b.first().raw());
    assert_eq!(log.apply_retention().unwrap().earliest_after, b.first());
    let mut c = consumer(&s, config()).await;
    assert_eq!(c.poll(Duration::ZERO).await.unwrap()[0].1.offset, b.first());
    let last = log.append(vec![r]).await.unwrap();
    assert_eq!(log.apply_retention().unwrap().earliest_after, last.first());
    let mut c = consumer(&s, config()).await;
    assert!(matches!(
        c.poll(Duration::ZERO).await,
        Err(StorageError::OffsetOutOfRange { .. })
    ));
    let mut reset = consumer(
        &s,
        StreamConsumerConfig {
            on_out_of_range: OnOutOfRange::ResetToEarliest,
            ..config()
        },
    )
    .await;
    assert_eq!(
        reset.poll(Duration::ZERO).await.unwrap()[0].1.offset,
        last.first()
    );
}
#[tokio::test]
async fn two_members_consume_disjoint_partitions() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("events");
    let s = Arc::new(
        PartitionedStream::open(&root, 2, StreamConfig::new(&root))
            .await
            .unwrap(),
    );
    let coordinator = ConsumerGroupCoordinator::new(
        s.default_offset_store().await.unwrap(),
        AssignmentStrategy::RoundRobin,
    );
    for (p, id) in ["left", "right"].into_iter().enumerate() {
        s.partition(p as u32)
            .unwrap()
            .append(vec![rec(5)])
            .await
            .unwrap();
        coordinator.register_consumer_with_rebalance("readers", id.to_owned(), 2, None);
    }
    let mut seen = vec![];
    for id in ["left", "right"] {
        let partitions = coordinator.get_consumer_partitions("readers", id);
        let mut c = StreamConsumer::new(
            s.clone(),
            "events",
            partitions,
            s.default_offset_store().await.unwrap(),
            config(),
        )
        .await
        .unwrap();
        seen.push(c.poll(Duration::ZERO).await.unwrap()[0].0);
        c.commit().await.unwrap();
    }
    seen.sort();
    assert_eq!(seen, [0, 1]);
}

#[tokio::test]
async fn automatic_commit_cannot_block_a_live_retention_reset() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("events");
    let mut cfg = setup(&root, SyncMode::Durable);
    cfg.retention.max_bytes = Some(1);
    let s = Arc::new(PartitionedStream::open(&root, 1, cfg).await.unwrap());
    let log = s.partition(0).unwrap();
    let mut record = rec(1);
    record.value.resize(3000, 1);
    log.append(vec![record.clone()]).await.unwrap();
    let mut c = consumer(
        &s,
        StreamConsumerConfig {
            on_out_of_range: OnOutOfRange::ResetToEarliest,
            auto_commit_interval: Some(Duration::ZERO),
            ..config()
        },
    )
    .await;
    assert_eq!(c.poll(Duration::ZERO).await.unwrap().len(), 1);
    assert_eq!(c.committed(0).await.unwrap(), None);
    let next = log.append(vec![record]).await.unwrap().first();
    assert_eq!(log.apply_retention().unwrap().earliest_after, next);
    // Only automatic commits may skip a stale delivery during a reset.
    let stale = c.position(0).unwrap();
    assert!(matches!(
        c.commit().await,
        Err(StorageError::OffsetOutOfRange { requested, floor, .. })
            if requested == stale.raw() && floor == next.raw()
    ));
    assert_eq!(c.committed(0).await.unwrap(), None);
    assert_eq!(c.poll(Duration::ZERO).await.unwrap()[0].1.offset, next);
}

#[tokio::test]
async fn failed_poll_is_atomic_and_unknown_sessions_fail_closed() {
    use prkdb_types::consumer::{Offset, StreamPosition};
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("events");
    let s = Arc::new(
        PartitionedStream::open(&root, 2, StreamConfig::new(&root))
            .await
            .unwrap(),
    );
    let first = s.partition(0).unwrap().append(vec![rec(1)]).await.unwrap();
    let second = s.partition(1).unwrap().append(vec![rec(2)]).await.unwrap();
    let store = s.default_offset_store().await.unwrap();
    let mut c = StreamConsumer::new(
        s.clone(),
        "events",
        vec![0, 1],
        store.clone(),
        StreamConsumerConfig {
            max_poll_records: 2,
            ..config()
        },
    )
    .await
    .unwrap();
    for raw in [0, second.first().raw() + 1] {
        store
            .save_stream_position(
                "readers",
                "events",
                1,
                StreamPosition {
                    offset: Offset(raw),
                    session: Some(u32::MAX),
                },
            )
            .await
            .unwrap();
        let error = c.poll(Duration::ZERO).await.unwrap_err();
        if raw == 0 {
            assert!(matches!(error, StorageError::Validation(_)));
        } else {
            assert!(matches!(error, StorageError::OffsetDiverged { .. }));
        }
        assert_eq!(c.position(0), None);
        c.commit().await.unwrap();
        assert_eq!(c.committed(0).await.unwrap(), None);
    }
    c.seek(1, StartAt::Latest).unwrap();
    assert_eq!(
        c.poll(Duration::ZERO).await.unwrap()[0].1.offset,
        first.first()
    );
    c.commit().await.unwrap();
    assert_eq!(
        store
            .get_stream_position("readers", "events", 1)
            .await
            .unwrap()
            .unwrap()
            .session,
        Some(u32::MAX)
    );
}

#[tokio::test]
async fn clean_reopen_keeps_offsets_and_poll_respects_a_shared_byte_budget() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("events");
    let s = Arc::new(
        PartitionedStream::open(&root, 2, StreamConfig::new(&root))
            .await
            .unwrap(),
    );
    let store = s.default_offset_store().await.unwrap();
    let mut c = StreamConsumer::new(
        s.clone(),
        "events",
        vec![0, 1],
        store,
        StreamConsumerConfig {
            max_poll_records: 2,
            max_poll_bytes: 1500,
            ..config()
        },
    )
    .await
    .unwrap();
    for p in 0..2 {
        s.partition(p)
            .unwrap()
            .append(vec![rec(p as u8)])
            .await
            .unwrap();
    }
    let records = c.poll(Duration::ZERO).await.unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].0, 0);
    c.commit().await.unwrap();
    drop(c);
    Arc::into_inner(s).unwrap().close().unwrap();
    let s = Arc::new(
        PartitionedStream::open(&root, 2, StreamConfig::new(&root))
            .await
            .unwrap(),
    );
    let mut c = StreamConsumer::new(
        s.clone(),
        "events",
        vec![0, 1],
        s.default_offset_store().await.unwrap(),
        config(),
    )
    .await
    .unwrap();
    assert_eq!(c.poll(Duration::ZERO).await.unwrap()[0].0, 1);
    c.commit().await.unwrap();
    let next = s.partition(1).unwrap();
    let (out, ack) = tokio::join!(c.poll(Duration::from_secs(2)), next.append(vec![rec(3)]));
    assert_eq!(out.unwrap()[0].1.offset, ack.unwrap().first());
}

#[tokio::test]
async fn latest_covers_partitions_deferred_by_the_poll_limit() {
    use prkdb_types::consumer::Offset;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("events");
    let s = Arc::new(
        PartitionedStream::open(&root, 2, StreamConfig::new(&root))
            .await
            .unwrap(),
    );
    let store = s.default_offset_store().await.unwrap();
    let first = s.partition(0).unwrap().append(vec![rec(1)]).await.unwrap();
    store
        .save_offset("readers", "events", 0, Offset(first.first().raw()))
        .await
        .unwrap();
    let mut c = StreamConsumer::new(
        s.clone(),
        "events",
        vec![0, 1],
        store,
        StreamConsumerConfig {
            auto_offset_reset: AutoOffsetReset::Latest,
            ..config()
        },
    )
    .await
    .unwrap();
    assert_eq!(c.poll(Duration::ZERO).await.unwrap()[0].0, 0);
    let b = s.partition(1).unwrap().append(vec![rec(2)]).await.unwrap();
    let out = c.poll(Duration::ZERO).await.unwrap();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].1.offset, b.first());
}

#[tokio::test]
async fn explicit_partial_commit_keeps_session_and_supersedes_auto_commit() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("events");
    let s = Arc::new(
        PartitionedStream::open(&root, 1, StreamConfig::new(&root))
            .await
            .unwrap(),
    );
    let store = s.default_offset_store().await.unwrap();
    let batch = s
        .partition(0)
        .unwrap()
        .append(vec![rec(1), rec(2)])
        .await
        .unwrap();
    let mut c = consumer(
        &s,
        StreamConsumerConfig {
            auto_commit_interval: Some(Duration::ZERO),
            max_poll_records: 2,
            ..config()
        },
    )
    .await;
    assert_eq!(c.poll(Duration::ZERO).await.unwrap().len(), 2);
    c.commit_offsets(&[(0, batch.last())]).await.unwrap();
    assert!(c.poll(Duration::ZERO).await.unwrap().is_empty());
    assert_eq!(c.committed(0).await.unwrap(), Some(batch.last()));
    assert!(store
        .get_stream_position("readers", "events", 0)
        .await
        .unwrap()
        .unwrap()
        .session
        .is_some());
}

#[tokio::test]
async fn seek_validates_inclusive_bounds_and_preserves_state_on_error() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("events");
    let stream = Arc::new(
        PartitionedStream::open(&root, 1, StreamConfig::new(&root))
            .await
            .unwrap(),
    );
    let log = stream.partition(0).unwrap();
    let batch = log.append(vec![rec(3), rec(4)]).await.unwrap();
    let floor = log.earliest();
    let end = log.next_offset();
    assert!(floor.raw() > 0 && floor < batch.last() && batch.last() < end);

    let mut c = consumer(&stream, config()).await;
    assert_eq!(c.position(0), None);
    assert_eq!(c.committed(0).await.unwrap(), None);
    for offset in [end, floor] {
        c.seek(0, StartAt::Offset(offset)).unwrap();
        assert_eq!(c.position(0), Some(offset));
    }

    // Poll one record so a rejected seek must also preserve the pending commit.
    assert_eq!(
        c.poll(Duration::ZERO).await.unwrap()[0].1.offset,
        batch.first()
    );
    for raw in [floor.raw() - 1, end.raw() + 1] {
        let err = c
            .seek(0, StartAt::Offset(EventSeq::from_raw(raw)))
            .unwrap_err();
        assert!(matches!(
            err,
            StorageError::OffsetOutOfRange { requested, floor: lo, end: hi }
                if (requested, lo, hi) == (raw, floor.raw(), end.raw())
        ));
        assert_eq!(c.position(0), Some(batch.last()));
    }
    c.commit().await.unwrap();
    c.seek(0, StartAt::Latest).unwrap();
    assert_eq!(c.position(0), Some(end));
    assert_eq!(c.committed(0).await.unwrap(), Some(batch.last()));
}

#[tokio::test]
async fn poll_shares_key_value_and_header_bytes_across_partitions() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("events");
    let stream = Arc::new(
        PartitionedStream::open(&root, 2, StreamConfig::new(&root))
            .await
            .unwrap(),
    );
    // Each record costs 31 bytes including the header name and contents.
    for p in 0..2 {
        let record = Record {
            key: Some(vec![1; 3]),
            value: vec![2; 17],
            headers: vec![("source".to_string(), vec![3; 5])],
        };
        stream
            .partition(p)
            .unwrap()
            .append(vec![record])
            .await
            .unwrap();
    }
    for (budget, expected) in [(62, vec![0, 1]), (61, vec![0]), (30, vec![0])] {
        let mut c = StreamConsumer::new(
            stream.clone(),
            "events",
            vec![0, 1],
            stream.default_offset_store().await.unwrap(),
            StreamConsumerConfig {
                max_poll_records: 2,
                max_poll_bytes: budget,
                ..config()
            },
        )
        .await
        .unwrap();
        let first = c.poll(Duration::ZERO).await.unwrap();
        assert_eq!(
            first.iter().map(|r| r.0).collect::<Vec<_>>(),
            expected,
            "budget {budget}"
        );
        if first.len() == 1 {
            assert_eq!(c.position(1), None);
            let second = c.poll(Duration::ZERO).await.unwrap();
            assert_eq!(second.len(), 1);
            assert_eq!(second[0].0, 1);
        }
        assert!(c.poll(Duration::ZERO).await.unwrap().is_empty());
    }
}

#[tokio::test]
async fn zero_timeout_poll_on_an_empty_stream_needs_no_timer() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("events");
    let stream = Arc::new(
        PartitionedStream::open(&root, 1, StreamConfig::new(&root))
            .await
            .unwrap(),
    );
    let mut c = consumer(&stream, config()).await;
    // Isolate just the poll from the timer-enabled runtime used to open the WAL.
    // An empty nonblocking poll must return after scanning the assigned partition.
    let records = tokio::task::spawn_blocking(move || {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(c.poll(Duration::ZERO))
    })
    .await
    .unwrap()
    .unwrap();
    assert!(records.is_empty());
}

#[tokio::test]
async fn poll_spends_its_record_budget_once_across_three_partitions() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("events");
    let stream = Arc::new(
        PartitionedStream::open(&root, 3, StreamConfig::new(&root))
            .await
            .unwrap(),
    );
    stream
        .partition(0)
        .unwrap()
        .append(vec![rec(1)])
        .await
        .unwrap();
    let middle = stream
        .partition(1)
        .unwrap()
        .append(vec![rec(2), rec(3)])
        .await
        .unwrap();
    stream
        .partition(2)
        .unwrap()
        .append(vec![rec(4)])
        .await
        .unwrap();
    let mut c = StreamConsumer::new(
        stream.clone(),
        "events",
        vec![0, 1, 2],
        stream.default_offset_store().await.unwrap(),
        StreamConsumerConfig {
            max_poll_records: 2,
            max_poll_bytes: 10_000,
            ..config()
        },
    )
    .await
    .unwrap();

    // Only one slot remains on entry to partition 1. Partition 2 has
    // data ready but must not even have a cursor until the next poll.
    let first = c.poll(Duration::ZERO).await.unwrap();
    assert_eq!(
        first
            .iter()
            .map(|(p, r)| (*p, r.value[0]))
            .collect::<Vec<_>>(),
        [(0, 1), (1, 2)]
    );
    assert_eq!(c.position(1), Some(middle.last()));
    assert_eq!(c.position(2), None);
    c.commit().await.unwrap();
    assert_eq!(c.committed(1).await.unwrap(), Some(middle.last()));
    assert_eq!(c.committed(2).await.unwrap(), None);
    let second = c.poll(Duration::ZERO).await.unwrap();
    assert_eq!(
        second
            .iter()
            .map(|(p, r)| (*p, r.value[0]))
            .collect::<Vec<_>>(),
        [(2, 4), (1, 3)]
    );
    assert!(c.poll(Duration::ZERO).await.unwrap().is_empty());
}

#[tokio::test]
async fn automatic_commit_persists_only_previous_deliveries_when_due() {
    for interval in [Duration::ZERO, Duration::MAX] {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("events");
        let s = Arc::new(
            PartitionedStream::open(&root, 1, setup(&root, SyncMode::Durable))
                .await
                .unwrap(),
        );
        let log = s.partition(0).unwrap();
        let batch = log.append(vec![rec(1), rec(2)]).await.unwrap();
        let mut c = consumer(
            &s,
            StreamConsumerConfig {
                auto_commit_interval: Some(interval),
                ..config()
            },
        )
        .await;
        assert_eq!(
            c.poll(Duration::ZERO).await.unwrap()[0].1.offset,
            batch.first()
        );
        assert_eq!(c.committed(0).await.unwrap(), None);
        assert_eq!(
            c.poll(Duration::ZERO).await.unwrap()[0].1.offset,
            batch.last()
        );
        assert_eq!(
            c.committed(0).await.unwrap(),
            interval.is_zero().then_some(batch.last())
        );
        // The delivered cursor follows the last record within its frame.
        // The log end is the next frame and can be farther ahead.
        let delivered = c.position(0).unwrap();
        assert_eq!(delivered.raw(), batch.last().raw() + 1);
        assert!(c.poll(Duration::ZERO).await.unwrap().is_empty());
        assert_eq!(
            c.committed(0).await.unwrap(),
            interval.is_zero().then_some(delivered)
        );
    }
}
