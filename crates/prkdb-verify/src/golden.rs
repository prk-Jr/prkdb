//! Format 2 compatibility fixtures. A read-back failure must be fixed in code
//! or with a format bump and registered migration (D4). Never refresh a broken
//! fixture. Only compressor output may be regenerated, after all old fixtures
//! read successfully, the same change updates lz4, snap, zstd or their -sys
//! crates in Cargo.lock, and cmp shows differences only in compressed segments.
//! See tests/fixtures/format-v2/README.md for the command and commit requirements.

use anyhow::{ensure, Context, Result};
use prkdb::{
    catalog::Catalog,
    consumer::StorageOffsetStore,
    indexed_storage::IndexedStorage,
    keys::encode_record_key,
    prelude::Collection,
    storage::{format::read_format, CollectionPartitionedAdapter, WalStorageAdapter},
    stream_log::{Clock, PartitionedStream, Record, Route, StartAt, StreamConfig},
    PrkDb,
};
use prkdb_core::{
    vfs::{OpenMode, StdVfs, Vfs},
    wal::{
        frame::FrameKind,
        segment::{parse_segment_file_name, scan_segment},
        CompressionConfig, SyncMode, WalConfig,
    },
};
use prkdb_types::{
    consumer::{Offset, OffsetStore, Position},
    storage::StorageAdapter,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{collections::BTreeMap, fs, path::Path, sync::Arc, time::Duration};

#[derive(Collection, Serialize, Deserialize, Debug, Clone, PartialEq)]
#[collection(name = "authors")]
struct Author {
    #[id]
    id: u64,
    name: String,
}

#[derive(Collection, Serialize, Deserialize, Debug, Clone, PartialEq)]
#[collection(name = "books")]
struct Book {
    #[id]
    id: u64,
    title: String,
}

fn wal(path: &Path) -> WalConfig {
    WalConfig {
        log_dir: path.to_owned(),
        segment_bytes: 4096,
        compression: CompressionConfig::default(),
        ..WalConfig::test_config()
    }
}

// Preserve the writer's exact layout, including any unexpected bytes. Only
// the release-dependent creator and the checksum covering it may change.
fn pin_creator(dir: &Path) -> Result<()> {
    let marker = read_format(dir)?.context("missing FORMAT")?;
    let path = dir.join("FORMAT");
    let original = fs::read_to_string(&path)?;
    let mut bytes = original.replacen(
        &format!("created_by = \"{}\"", marker.created_by),
        "created_by = \"golden-v2\"",
        1,
    );
    if let Some((body, old_crc)) = bytes.rsplit_once("checksum = ") {
        ensure!(
            old_crc.len() == 11 && old_crc.ends_with("\"\n"),
            "unexpected checksum format"
        );
        bytes = format!(
            "{body}checksum = \"{:08x}\"\n",
            crc32fast::hash(body.as_bytes())
        );
    }
    let tmp = dir.join("FORMAT.tmp");
    let file = StdVfs.create(&tmp)?;
    file.write_at(0, bytes.as_bytes())?;
    file.sync_data()?;
    drop(file);
    StdVfs.rename(&tmp, &path)?;
    StdVfs.sync_dir(dir)?;
    ensure!(read_format(dir)?.context("missing FORMAT")?.created_by == "golden-v2");
    Ok(())
}

async fn snapshot(
    db: Arc<dyn StorageAdapter>,
    names: &[&str],
    absent: &[Vec<u8>],
) -> Result<Value> {
    let kv: BTreeMap<_, _> = db
        .scan_prefix(b"")
        .await?
        .into_iter()
        .map(|(k, v)| (hex::encode(k), hex::encode(v)))
        .collect();
    for key in absent {
        ensure!(
            db.get(key).await?.is_none(),
            "deleted key {}",
            hex::encode(key)
        );
    }
    let mut outbox: Vec<_> = db
        .outbox_list()
        .await?
        .into_iter()
        .map(|(k, v)| (k, hex::encode(v)))
        .collect();
    outbox.sort();
    let catalog = Catalog::new(db, Vec::new());
    let mut ids = BTreeMap::new();
    for name in names {
        ids.insert(
            name,
            catalog
                .lookup(name)
                .await?
                .context("missing catalog entry")?
                .0,
        );
    }
    Ok(json!({"kv":kv, "outbox":outbox, "catalog":ids,
        "absent":absent.iter().map(hex::encode).collect::<Vec<_>>() }))
}

async fn check_snapshot(db: Arc<dyn StorageAdapter>, expected: &Value) -> Result<()> {
    for (key, value) in expected["kv"].as_object().context("kv")? {
        assert_eq!(
            db.get(&hex::decode(key)?).await?,
            Some(hex::decode(value.as_str().context("value")?)?),
            "key {key}"
        );
    }
    for key in expected["absent"].as_array().context("absent")? {
        assert_eq!(
            db.get(&hex::decode(key.as_str().context("key")?)?).await?,
            None,
            "deleted key {key}"
        );
    }
    Ok(())
}

async fn write_data(path: &Path) -> Result<Value> {
    let db = Arc::new(WalStorageAdapter::open_async(wal(path)).await?);
    db.put(b"live", b"keep this segment").await?;
    db.put(b"gone", b"removed").await?;
    db.delete(b"gone").await?;
    // Each old value is overwritten. Leave live frames among the elisions.
    for i in 0..12u8 {
        db.put(b"obsolete", &payload(i)).await?;
        db.put(&[0xff, i], &[i]).await?;
    }
    db.put_batch((0..50).map(|i| (vec![1, i], vec![i; 100])).collect())
        .await?;
    db.outbox_save("pending", b"work").await?;
    db.outbox_save("done", b"done").await?;
    db.outbox_remove("done").await?;
    db.put_with_event(b"event-key", b"value", "events", b"created")
        .await?;
    db.delete_with_event(b"event-key", "events", b"deleted")
        .await?;
    let indexed = IndexedStorage::new(db.clone());
    indexed
        .insert(&Author {
            id: 1,
            name: "Ada".into(),
        })
        .await?;
    indexed
        .insert(&Book {
            id: 1,
            title: "Notes".into(),
        })
        .await?;
    drop(indexed);
    ensure!(db.compact().await?.segments_rewritten > 0);
    db.save_checkpoint_async().await?;
    for i in 0..5 {
        db.put(&[2, i], &[i]).await?;
    }
    db.flush().await?;
    drop(db);
    pin_creator(path)?;
    let db = Arc::new(WalStorageAdapter::open_async(wal(path)).await?);
    let recovery = db.last_recovery();
    ensure!(
        recovery.checkpoint_lsn.is_some() && recovery.frames_replayed == 5,
        "expected checkpoint and five replayed frames, got {recovery:?}"
    );
    let result = data_snapshot(db).await?;
    ensure!(result["outbox"].as_array().unwrap().len() == 3);
    Ok(result)
}

async fn data_snapshot(db: Arc<WalStorageAdapter>) -> Result<Value> {
    snapshot(
        db,
        &["authors", "books"],
        &[b"gone".to_vec(), b"event-key".to_vec()],
    )
    .await
}

pub async fn check_data_expectations(db: Arc<WalStorageAdapter>, expected: &Value) -> Result<()> {
    check_snapshot(db.clone(), expected).await?;
    assert_eq!(data_snapshot(db).await?, *expected);
    Ok(())
}

async fn write_builder(path: &Path) -> Result<Value> {
    let db = PrkDb::builder().with_data_dir(path).build()?;
    for id in 1..=2 {
        db.collection::<Author>()
            .put(Author {
                id,
                name: format!("Author {id}"),
            })
            .await?;
        db.collection::<Book>()
            .put(Book {
                id,
                title: format!("Book {id}"),
            })
            .await?;
    }
    db.collection::<Book>().delete(&2).await?;
    db.storage().flush().await?;
    drop(db);

    // PrkDb erases the concrete adapter. Reopen with the builder's Legendary
    // configuration to exercise its inherent routing API in the same WAL.
    let routed = CollectionPartitionedAdapter::new(WalConfig {
        log_dir: path.to_owned(),
        segment_bytes: 512 * 1024 * 1024,
        batch_size: 500,
        compression: CompressionConfig::none(),
        sync_mode: SyncMode::Durable,
        ..WalConfig::benchmark_config()
    })?;
    routed
        .put_to_collection("routes", b"key", b"routed")
        .await?;
    routed.flush().await?;
    ensure!(
        routed
            .get_from_collection("routes", b"key")
            .await?
            .as_deref()
            == Some(b"routed".as_slice())
    );
    drop(routed);
    pin_creator(path)?;
    let db = PrkDb::builder().with_data_dir(path).build()?;
    let result = builder_snapshot(&db).await?;
    ensure!(result["outbox"].as_array().unwrap().len() == 5);
    Ok(result)
}

async fn builder_snapshot(db: &PrkDb) -> Result<Value> {
    let catalog = Catalog::new(db.storage().clone(), Vec::new());
    let books = catalog.lookup("books").await?.context("books")?;
    let deleted = encode_record_key(&[], books, &2u64)?;
    let mut result = snapshot(
        db.storage().clone(),
        &["authors", "books", "routes"],
        &[deleted],
    )
    .await?;
    let authors = db.collection::<Author>();
    let books = db.collection::<Book>();
    ensure!(books.get(&2).await?.is_none());
    result["typed"] = json!({
        "authors":{"1":authors.get(&1).await?.context("author 1")?, "2":authors.get(&2).await?.context("author 2")?},
        "books":{"1":books.get(&1).await?.context("book 1")?}
    });
    Ok(result)
}

pub async fn check_builder_expectations(db: &PrkDb, expected: &Value) -> Result<()> {
    check_snapshot(db.storage().clone(), expected).await?;
    assert_eq!(builder_snapshot(db).await?, *expected);
    Ok(())
}

// A non-repeating prefix forces rolls even under LZ4. The repeated suffix
// ensures compression still wins over storing the raw body.
fn payload(seed: u8) -> Vec<u8> {
    let mut bytes = Vec::new();
    for i in 0..320u32 {
        bytes.extend_from_slice(&i.wrapping_mul(2654435761).to_le_bytes());
    }
    bytes.resize(1600, seed);
    bytes
}

struct FixedClock;
impl Clock for FixedClock {
    fn now_ms(&self) -> i64 {
        1_700_000_000_000
    }
}

async fn open_stream(path: &Path) -> Result<PartitionedStream> {
    let mut cfg = StreamConfig::new(path);
    cfg.wal = wal(path);
    cfg.clock = Arc::new(FixedClock);
    cfg.retention_interval = Duration::ZERO;
    cfg.retention.max_bytes = Some(8192);
    Ok(PartitionedStream::open(path, 2, cfg).await?)
}

// Use the validated frame's actual CRC, the check a consumer commits after
// reading its last record. AppendAck exposes the LSN but not the CRC.
fn frame_crc(dir: &Path, lsn: u64) -> Result<u32> {
    let mut crc = None;
    for entry in fs::read_dir(dir)? {
        let path = entry?.path();
        let Some(first) = path
            .file_name()
            .and_then(|s| s.to_str())
            .and_then(parse_segment_file_name)
        else {
            continue;
        };
        let file = StdVfs.open(&path, OpenMode::Read)?;
        scan_segment(file.as_ref(), &path, first, &mut |loc, kind, payload| {
            if loc.lsn == lsn {
                assert_eq!(kind, FrameKind::Records);
                assert_eq!(payload[1], 1, "expected LZ4");
                let mut bytes = [0; 4];
                assert_eq!(file.read_at(loc.offset + 4, &mut bytes)?, 4);
                crc = Some(u32::from_le_bytes(bytes));
            }
            Ok(())
        })?;
    }
    crc.context("missing committed frame")
}

async fn offsets(path: &Path) -> Result<StorageOffsetStore> {
    let db = WalStorageAdapter::open_async(wal(&path.join("__offsets"))).await?;
    Ok(StorageOffsetStore::new(Arc::new(db)))
}

async fn write_stream(path: &Path) -> Result<Value> {
    let stream = open_stream(path).await?;
    for p in 0..2 {
        for i in 0..12u8 {
            stream
                .append(
                    Route::Partition(p),
                    vec![Record {
                        key: Some(vec![i]),
                        value: payload(i),
                        headers: vec![("source".into(), vec![p as u8]), ("index".into(), vec![i])],
                    }],
                )
                .await?;
        }
    }
    let log = stream.partition(0).unwrap();
    let report = log.apply_retention()?;
    ensure!(report.earliest_after > report.earliest_before);
    let next = log
        .read_durable_from(StartAt::Earliest, Default::default())
        .await?
        .next
        .raw();
    stream.close()?;
    let crc = frame_crc(&path.join("partition_0"), (next - 1) >> 16)?;
    offsets(path)
        .await?
        .save_position(
            "readers",
            "stream",
            0,
            Position {
                offset: Offset::from_value(next),
                check: Some(crc),
            },
        )
        .await?;
    for name in ["partition_0", "partition_1", "__offsets"] {
        pin_creator(&path.join(name))?;
    }
    stream_expectations(path).await
}

pub async fn stream_expectations(path: &Path) -> Result<Value> {
    let stream = open_stream(path).await?;
    let mut records = Vec::new();
    let mut committed_next = None;
    for p in 0..stream.partitions() {
        let log = stream.partition(p).unwrap();
        let batch = log
            .read_durable_from(StartAt::Earliest, Default::default())
            .await?;
        ensure!(!batch.records.is_empty() && batch.high_watermark == log.next_offset());
        if p == 0 {
            committed_next = Some(batch.next.raw());
        }
        for record in batch.records {
            records.push(json!({
                "partition":p, "offset":record.offset.raw(),
                "key":record.key.map(hex::encode), "value":hex::encode(record.value),
                "headers":record.headers, "append_time_ms":record.append_time_ms,
            }));
        }
    }
    let position = offsets(path)
        .await?
        .get_position("readers", "stream", 0)
        .await?
        .context("missing position")?;
    ensure!(position.check.is_some() && Some(position.offset.value()) == committed_next);
    stream.close()?;
    Ok(
        json!({"records":records, "position":{"partition":0, "offset":position.offset.value(), "check":position.check}}),
    )
}

/// Generate into a fresh directory. Never append to an existing database.
pub async fn write_golden_v2(out: &Path) -> Result<()> {
    fs::create_dir_all(out)?;
    ensure!(
        fs::read_dir(out)?.next().is_none(),
        "expected empty output directory"
    );
    let data = write_data(&out.join("data")).await?;
    let builder = write_builder(&out.join("builder")).await?;
    let stream = write_stream(&out.join("stream")).await?;
    for (name, value) in [
        ("expected", data),
        ("expected-builder", builder),
        ("expected-stream", stream),
    ] {
        fs::write(out.join(format!("{name}.json")), format!("{value:#}\n"))?;
    }
    // StdVfs writes a diagnostic PID while acquiring each lock. These are
    // private, closed fixtures. Keep the lock files but clear the stale PID.
    for dir in [
        "data",
        "builder",
        "stream",
        "stream/partition_0",
        "stream/partition_1",
        "stream/__offsets",
    ] {
        let lock = out.join(dir).join("LOCK");
        ensure!(fs::read_to_string(&lock)? == format!("{}\n", std::process::id()));
        fs::write(lock, [])?;
    }
    Ok(())
}
