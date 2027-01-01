//! Matched recovery benchmark for streaming design §11.2, T5.
//! Time only the open future. Fixture creation, validation and close are untimed.
use prkdb::storage::WalStorageAdapter;
use prkdb::stream_log::{EventSeq, ReadLimits, Record, StartAt, StreamConfig, StreamLog};
use prkdb_core::wal::WalConfig;
use prkdb_types::storage::StorageAdapter;
use std::time::{Duration, Instant};

const VALUE_BYTES: usize = 1024;
const BATCH: usize = 1000;
pub const GIB_RECORDS: usize = (1 << 30) / VALUE_BYTES;

pub struct Pair {
    pub records: usize,
    pub keyed_first: bool,
    pub keyed_ns: u128,
    pub stream_ns: u128,
}

pub fn verdict(records: usize, keyed_ns: u128, stream_ns: u128) -> &'static str {
    if records != GIB_RECORDS || keyed_ns == 0 || stream_ns == 0 {
        "UNJUDGEABLE"
    } else if stream_ns <= keyed_ns {
        "PASS"
    } else {
        "MISS"
    }
}

fn key(id: usize) -> Vec<u8> {
    format!("recovery-key-{id}").into_bytes()
}

async fn keyed_open(cfg: WalConfig, count: usize) -> u128 {
    let start = Instant::now();
    let db = WalStorageAdapter::open_async(cfg)
        .await
        .expect("keyed open");
    let elapsed = start.elapsed().as_nanos();
    let stats = db.last_recovery();
    assert!(stats.checkpoint_lsn.is_none() && stats.truncated.is_none());
    assert_eq!(stats.frames_replayed, count.div_ceil(BATCH) as u64);
    assert_eq!(
        db.get(&key(count)).await.unwrap().unwrap(),
        vec![b'x'; VALUE_BYTES]
    );
    elapsed
}

async fn stream_open(cfg: StreamConfig, last: EventSeq, end: EventSeq, count: usize) -> u128 {
    let start = Instant::now();
    let log = StreamLog::open(cfg).await.expect("stream open");
    let elapsed = start.elapsed().as_nanos();
    assert_eq!(log.next_offset(), end);
    let batch = log
        .read_from(StartAt::Offset(last), ReadLimits::default())
        .await
        .unwrap();
    assert_eq!(batch.records.len(), 1);
    assert_eq!(batch.records[0].key, Some(key(count)));
    assert_eq!(batch.records[0].value, vec![b'x'; VALUE_BYTES]);
    log.close().expect("close after read");
    elapsed
}

pub async fn measure(records: usize, pairs: usize) -> Vec<Pair> {
    assert!(records > 0 && pairs > 0 && pairs.is_multiple_of(2));
    let dir = tempfile::tempdir().unwrap();
    let keyed = WalConfig {
        log_dir: dir.path().join("keyed"),
        ..WalConfig::benchmark_config()
    };
    let mut stream = StreamConfig::new(dir.path().join("stream"));
    stream.wal = WalConfig {
        log_dir: stream.path.clone(),
        ..keyed.clone()
    };
    stream.retention_interval = Duration::ZERO;
    let db = WalStorageAdapter::open_async(keyed.clone()).await.unwrap();
    let log = StreamLog::open(stream.clone()).await.unwrap();
    let mut last = None;
    for first in (1..=records).step_by(BATCH) {
        let entries: Vec<_> = (first..=records.min(first + BATCH - 1))
            .map(|id| (key(id), vec![b'x'; VALUE_BYTES]))
            .collect();
        let batch = entries
            .iter()
            .map(|(k, v)| Record {
                key: Some(k.clone()),
                value: v.clone(),
                headers: Vec::new(),
            })
            .collect();
        let count = entries.len();
        db.put_batch(entries).await.unwrap();
        let ack = log.append(batch).await.unwrap();
        assert_eq!(ack.count as usize, count);
        last = Some(ack.last());
    }
    db.flush().await.unwrap();
    log.sync().await.unwrap();
    let end = log.next_offset();
    let last = last.unwrap();
    drop(db);
    log.close().unwrap();

    // Warm both paths once, then balance which one goes first.
    keyed_open(keyed.clone(), records).await;
    stream_open(stream.clone(), last, end, records).await;
    let mut samples = Vec::with_capacity(pairs);
    for i in 0..pairs {
        let keyed_first = i % 2 == 0;
        let k = keyed_open(keyed.clone(), records);
        let s = stream_open(stream.clone(), last, end, records);
        let (keyed_ns, stream_ns) = if keyed_first {
            (k.await, s.await)
        } else {
            let stream_ns = s.await;
            (k.await, stream_ns)
        };
        assert!(keyed_ns > 0 && stream_ns > 0);
        samples.push(Pair {
            records,
            keyed_first,
            keyed_ns,
            stream_ns,
        });
    }
    samples
}
