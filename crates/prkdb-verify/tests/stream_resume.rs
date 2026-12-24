//! Stream commits are next positions, bound to the session of the delivered frame.

use prkdb::stream_log::*;
use prkdb_core::wal::{CompressionConfig, SyncMode};
use prkdb_types::consumer::AutoOffsetReset;
use prkdb_types::error::StorageError;
use rand::SeedableRng;
use std::{path::Path, sync::Arc, time::Duration};

use prkdb_verify::faultfs::{FaultFs, Tear};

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
async fn loss(mode: SyncMode, replacement: u8) {
    let fs = Arc::new(FaultFs::new());
    let root = Path::new("/events");
    let cfg = setup(root, mode);
    let s = Arc::new(
        PartitionedStream::open_with_vfs(fs.clone(), root, 1, cfg.clone())
            .await
            .unwrap(),
    );
    let log = s.partition(0).unwrap();
    let first = log.append(vec![rec(1), rec(2)]).await.unwrap();
    let mut c = consumer(&s, config()).await;
    assert_eq!(
        c.poll(Duration::ZERO).await.unwrap()[0].1.offset,
        first.first()
    );
    c.commit().await.unwrap();
    assert_eq!(c.committed(0).await.unwrap(), Some(first.last()));
    fs.power_loss(&mut rand::rngs::StdRng::seed_from_u64(4), Tear::None);
    drop(c);
    drop(s);
    let s = Arc::new(
        PartitionedStream::open_with_vfs(fs, root, 1, cfg)
            .await
            .unwrap(),
    );
    let refill = s
        .partition(0)
        .unwrap()
        .append(vec![rec(replacement), rec(2)])
        .await
        .unwrap();
    let mut c = consumer(&s, config()).await;
    assert_eq!(c.committed(0).await.unwrap(), Some(first.last()));
    if mode == SyncMode::Fast {
        assert_eq!(first.lsn, refill.lsn);
        assert!(
            matches!(c.poll(Duration::ZERO).await,Err(StorageError::OffsetDiverged{committed,..}) if committed==first.last().raw())
        );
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
            refill.first()
        );
    } else {
        assert!(refill.lsn > first.lsn);
        assert_eq!(
            c.poll(Duration::ZERO).await.unwrap()[0].1.offset,
            first.last()
        );
    }
}
#[tokio::test]
async fn fast_refill_diverges_even_when_bytes_are_identical() {
    loss(SyncMode::Fast, 1).await;
    loss(SyncMode::Fast, 9).await;
}
#[tokio::test]
async fn durable_resume_after_power_loss_keeps_the_next_record() {
    loss(SyncMode::Durable, 1).await;
}

#[tokio::test]
async fn synced_fast_prefix_survives_two_lossy_restarts() {
    let fs = Arc::new(FaultFs::new());
    let root = Path::new("/events");
    let cfg = setup(root, SyncMode::Fast);
    let mut s = Arc::new(
        PartitionedStream::open_with_vfs(fs.clone(), root, 1, cfg.clone())
            .await
            .unwrap(),
    );
    let log = s.partition(0).unwrap();
    let batch = log.append(vec![rec(3), rec(4)]).await.unwrap();
    let mut c = consumer(
        &s,
        StreamConsumerConfig {
            read_bound: ReadBound::Durable,
            ..config()
        },
    )
    .await;
    assert!(c.poll(Duration::ZERO).await.unwrap().is_empty());
    log.sync().await.unwrap();
    assert_eq!(
        c.poll(Duration::ZERO).await.unwrap()[0].1.offset,
        batch.first()
    );
    c.commit().await.unwrap();
    drop(c);
    for seed in [3, 4] {
        s.partition(0).unwrap().append(vec![rec(5)]).await.unwrap();
        fs.power_loss(&mut rand::rngs::StdRng::seed_from_u64(seed), Tear::None);
        drop(s);
        s = Arc::new(
            PartitionedStream::open_with_vfs(fs.clone(), root, 1, cfg.clone())
                .await
                .unwrap(),
        );
        assert_eq!(
            s.partition(0).unwrap().next_offset(),
            EventSeq::from_wal(batch.lsn + 1, 0)
        );
        let mut resumed = consumer(&s, config()).await;
        assert_eq!(
            resumed.poll(Duration::ZERO).await.unwrap()[0].1.offset,
            batch.last()
        );
    }
}
