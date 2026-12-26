//! The storage adapter under simulated power loss (Task 2.8a): STO-02 and STO-04 end to end.

use prkdb::storage::compaction::CompactionStep;
use prkdb::storage::config::StorageConfig;
use prkdb::storage::{CompactionConfig, WalStorageAdapter};
use prkdb_core::vfs::{OpenMode, Vfs};
use prkdb_core::wal::{SyncMode, WalConfig};
use prkdb_types::error::StorageError;
use prkdb_types::replication::Change;
use prkdb_types::storage::StorageAdapter;
use prkdb_verify::faultfs::{FaultFs, Tear};
use rand::SeedableRng;
use rand_chacha::ChaCha8Rng;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

fn config(mode: SyncMode) -> StorageConfig {
    let dir = PathBuf::from("/db/wal");
    StorageConfig {
        wal: WalConfig {
            log_dir: dir.clone(),
            sync_mode: mode,
            sync_interval_ms: 3_600_000, // Fast syncs only when asked: deterministic window
            segment_bytes: 16 * 1024,
            ..WalConfig::test_config()
        },
        // Compaction drops every delete it may, so the crash tests cover dropping them.
        compaction: CompactionConfig {
            tombstone_retention_lsns: 0,
            ..CompactionConfig::default()
        },
        ..StorageConfig::new(dir)
    }
}

fn open(fs: &FaultFs, mode: SyncMode) -> WalStorageAdapter {
    WalStorageAdapter::open_with_vfs(config(mode), Arc::new(fs.clone())).expect("open")
}

fn fresh() -> FaultFs {
    let fs = FaultFs::new();
    fs.mkdir_durable(Path::new("/db")).unwrap();
    fs
}

/// STO-02: an acknowledged Durable put survives power loss, whatever the tail looks like.
#[tokio::test(flavor = "multi_thread")]
async fn durable_put_survives_power_loss() {
    for tear in [Tear::None, Tear::Prefix, Tear::ZeroTail, Tear::Garbage] {
        let fs = fresh();
        let db = open(&fs, SyncMode::Durable);
        for i in 0..50u32 {
            db.put(format!("k{i}").as_bytes(), &i.to_le_bytes())
                .await
                .unwrap();
        }
        db.delete(b"k7").await.unwrap();
        fs.power_loss(&mut ChaCha8Rng::seed_from_u64(1), tear);
        drop(db);
        let db = open(&fs, SyncMode::Durable);
        for i in 0..50u32 {
            let want = (i != 7).then(|| i.to_le_bytes().to_vec());
            assert_eq!(
                db.get(format!("k{i}").as_bytes()).await.unwrap(),
                want,
                "k{i} after {tear:?}"
            );
        }
    }
}

/// STO-04 end to end: garbage after the last synced record is truncated at open, earlier
/// keys stay readable, and writes after the reopen survive the next power loss.
#[tokio::test(flavor = "multi_thread")]
async fn a_torn_adapter_tail_keeps_earlier_keys_and_accepts_new_writes() {
    let fs = fresh();
    let db = open(&fs, SyncMode::Fast);
    for i in 0..20u32 {
        db.put(format!("k{i}").as_bytes(), b"early").await.unwrap();
    }
    db.flush().await.unwrap(); // flush == sync: everything above is durable
    for i in 20..30u32 {
        db.put(format!("k{i}").as_bytes(), b"late").await.unwrap();
    }
    fs.power_loss(&mut ChaCha8Rng::seed_from_u64(5), Tear::Garbage);
    drop(db);

    let db = open(&fs, SyncMode::Durable);
    for i in 0..20u32 {
        assert_eq!(
            db.get(format!("k{i}").as_bytes()).await.unwrap().as_deref(),
            Some(&b"early"[..])
        );
    }
    db.put(b"after", b"reopen").await.unwrap();
    fs.power_loss(&mut ChaCha8Rng::seed_from_u64(6), Tear::None);
    drop(db);

    let db = open(&fs, SyncMode::Durable);
    assert_eq!(
        db.get(b"after").await.unwrap().as_deref(),
        Some(&b"reopen"[..])
    );
    for i in 0..20u32 {
        assert!(db.get(format!("k{i}").as_bytes()).await.unwrap().is_some());
    }
}

/// A sealed segment corrupted on disk refuses to open instead of losing data silently.
#[tokio::test(flavor = "multi_thread")]
async fn a_corrupt_sealed_segment_fails_the_open_by_name() {
    let fs = fresh();
    let db = open(&fs, SyncMode::Durable);
    for i in 0..400u32 {
        db.put(format!("k{i}").as_bytes(), &[1u8; 100])
            .await
            .unwrap();
    }
    drop(db);
    let seg = Path::new("/db/wal").join(prkdb_core::wal::segment::segment_file_name(1));
    let f = fs.open(&seg, OpenMode::ReadWrite).unwrap();
    f.write_at(64, &[0xEE; 16]).unwrap();
    f.sync_data().unwrap();
    let err = WalStorageAdapter::open_with_vfs(config(SyncMode::Durable), Arc::new(fs.clone()))
        .err()
        .expect("must refuse");
    assert!(
        err.to_string().contains("00000000000000000001.wal"),
        "{err}"
    );
}

// ---------------------------------------------------------------------------------------
// Compaction under power loss (Task 2.15)
// ---------------------------------------------------------------------------------------

/// Applies a change stream on top of `state`, as a replicating consumer does.
fn replay(mut state: BTreeMap<Vec<u8>, Vec<u8>>, changes: &[Change]) -> BTreeMap<Vec<u8>, Vec<u8>> {
    for c in changes {
        match c {
            Change::Put { key, value, .. } => {
                state.insert(key.clone(), value.clone());
            }
            Change::Delete { key, .. } => {
                state.remove(key);
            }
        }
    }
    state
}

async fn contents(db: &WalStorageAdapter) -> BTreeMap<Vec<u8>, Vec<u8>> {
    let mut out = BTreeMap::new();
    for k in db.get_all_keys() {
        let v = db.get(&k).await.unwrap().expect("indexed key readable");
        out.insert(k, v);
    }
    out
}

/// Enough overwrites, deletes and batches over 16 KiB segments for a compaction to rewrite
/// several sealed segments, drop deletes, and remove fully elided segments from the front;
/// a checkpoint early on, so the run has one to delete, and keys it covers that the
/// rewrite moves. Everything is flushed: the contents
/// before compaction are durable, so every crash must recover exactly them.
async fn compaction_workload(db: &WalStorageAdapter) {
    for round in 0..12u32 {
        for k in 0..24u32 {
            db.put(format!("k{k}").as_bytes(), &[round as u8; 200])
                .await
                .unwrap();
        }
        if round == 3 {
            // Written once, after dead frames in their segment: the rewrite moves them to
            // new offsets, so a checkpoint from before the run would point at stale ones.
            for i in 0..8u32 {
                db.put(format!("stable{i}").as_bytes(), &[0x5A; 100])
                    .await
                    .unwrap();
            }
        }
        if round == 4 {
            db.save_checkpoint_async().await.unwrap();
        }
        if round % 4 == 1 {
            db.delete(format!("k{round}").as_bytes()).await.unwrap();
            db.put_batch(vec![
                (format!("b{round}").into_bytes(), vec![round as u8; 64]),
                (b"k0".to_vec(), vec![0xB0 | round as u8; 32]),
            ])
            .await
            .unwrap();
        }
    }
    db.delete(b"k5").await.unwrap();
    for round in [1u32, 5, 9] {
        // Rewritten, so the oldest segments end up fully elided and are removed.
        db.put(format!("b{round}").as_bytes(), b"again")
            .await
            .unwrap();
    }
    for k in 0..24u32 {
        db.put(format!("tail{k}").as_bytes(), &[0xEE; 200])
            .await
            .unwrap(); // seal the last delete's segment
    }
    db.flush().await.unwrap();
}

type Steps = Arc<parking_lot::Mutex<Vec<CompactionStep>>>;

/// A power loss right after any step of a compaction run — with any tear, in either mode
/// — recovers exactly the contents from before the run, and a later run on the recovered
/// directory keeps them too.
#[tokio::test(flavor = "multi_thread")]
async fn compaction_is_crash_safe_at_every_step() {
    for mode in [SyncMode::Durable, SyncMode::Fast] {
        // A clean run lists the steps; every run of the same workload takes the same ones.
        let fs = fresh();
        let db = open(&fs, mode);
        compaction_workload(&db).await;
        let expected = contents(&db).await;
        // A lagging consumer's state: the first change applied.
        let lagging_state = {
            let first: Vec<Change> = db.get_changes_since(0).await.unwrap()[..1].to_vec();
            replay(BTreeMap::new(), &first)
        };
        let steps: Steps = Arc::default();
        let record = steps.clone();
        db.compact_with_hook(move |step| {
            record.lock().push(step);
            Ok(())
        })
        .await
        .unwrap();
        assert_eq!(contents(&db).await, expected, "{mode:?}: a clean run");
        drop(db);
        let steps = steps.lock().clone();
        for kind in [
            "CompactFileWritten",
            "LogSynced",
            "FloorRaised",
            "CheckpointsDeleted",
            "SegmentReplaced",
            "LogStartRaised",
            "SegmentsRemoved",
            "SegmentsDone",
            "CheckpointWritten",
        ] {
            assert!(
                steps.iter().any(|s| format!("{s:?}").starts_with(kind)),
                "{mode:?}: the workload never reaches {kind}: {steps:?}"
            );
        }

        for (cut, at) in steps.iter().enumerate() {
            for (t, tear) in [Tear::None, Tear::Prefix, Tear::ZeroTail, Tear::Garbage]
                .into_iter()
                .enumerate()
            {
                let fs = fresh();
                let db = open(&fs, mode);
                compaction_workload(&db).await;
                let mut seen = 0usize;
                let power = fs.clone();
                let seed = (cut * 4 + t) as u64;
                let outcome = db
                    .compact_with_hook(move |_| {
                        seen += 1;
                        if seen == cut + 1 {
                            power.power_loss(&mut ChaCha8Rng::seed_from_u64(seed), tear);
                            return Err("power cut".to_string());
                        }
                        Ok(())
                    })
                    .await;
                assert!(
                    outcome.is_err(),
                    "{mode:?} {at:?}: the hook must abort the run"
                );
                drop(db);

                let db = open(&fs, mode);
                let ctx = format!("{mode:?}, power cut after {at:?} (step {cut}), {tear:?}");
                assert_eq!(contents(&db).await, expected, "{ctx}");
                // Never a silently divergent stream: a lagging consumer either converges on
                // the recovered state or is told it is behind a dropped delete.
                match db.get_changes_since(1).await {
                    Ok(changes) => assert_eq!(
                        replay(lagging_state.clone(), &changes),
                        expected,
                        "{ctx}: the stream after cursor 1 does not converge"
                    ),
                    Err(StorageError::CompactedCursor { floor, .. }) => {
                        assert_eq!(floor, db.compaction_floor(), "{ctx}")
                    }
                    Err(e) => panic!("{ctx}: {e}"),
                }
                let report = db.compact().await.unwrap_or_else(|e| panic!("{ctx}: {e}"));
                assert_eq!(contents(&db).await, expected, "{ctx}: then {report:?}");
                drop(db);
                let db = open(&fs, mode);
                assert_eq!(contents(&db).await, expected, "{ctx}: reopened after rerun");
            }
        }
    }
}

/// Fast mode: `k = old` and `gone` are durable in a sealed segment; then, unsynced in the
/// active segment, `k = new`, a marker, and a delete of `gone`.
///
/// `with_delete: false` leaves only the overwrite, whose replacement LSN compaction knows
/// exactly (the conservative bound a dropped put of a deleted key forces would otherwise
/// cover it too).
async fn unsynced_replacements(db: &WalStorageAdapter, with_delete: bool) {
    db.put(b"k", b"old").await.unwrap();
    db.put(b"gone", b"durable").await.unwrap();
    for i in 0..100u32 {
        db.put(format!("filler{i}").as_bytes(), &[1u8; 200])
            .await
            .unwrap(); // seal their segment
    }
    db.flush().await.unwrap(); // `old` and `gone` are durable
    db.put(b"k", b"new").await.unwrap(); // unsynced (no periodic sync for an hour)
    db.put(b"marker", b"before the delete").await.unwrap();
    if with_delete {
        db.delete(b"gone").await.unwrap(); // unsynced
    }
}

/// The case compaction's log sync exists for (Fast mode): an overwrite or a delete that
/// superseded a durable record is still unsynced when compaction drops the old record.
/// Without the sync, a power cut after the rewrite is renamed into place would lose both
/// the old record and its replacement. The cut lands right after every step (the fresh
/// checkpoint at the end syncs the log too, so a cut only after a complete run would not
/// notice a missing sync), with every tear.
#[tokio::test(flavor = "multi_thread")]
async fn compaction_never_drops_a_record_whose_replacement_is_unsynced() {
    for with_delete in [false, true] {
        unsynced_replacements_survive(with_delete).await;
    }
}

async fn unsynced_replacements_survive(with_delete: bool) {
    let fs = fresh();
    let db = open(&fs, SyncMode::Fast);
    unsynced_replacements(&db, with_delete).await;
    let steps: Steps = Arc::default();
    let record = steps.clone();
    let report = db
        .compact_with_hook(move |step| {
            record.lock().push(step);
            Ok(())
        })
        .await
        .unwrap();
    assert!(report.segments_rewritten > 0, "{report:?}");
    drop(db);
    let steps = steps.lock().clone();

    for (cut, at) in steps.iter().enumerate() {
        for tear in [Tear::None, Tear::Prefix, Tear::ZeroTail, Tear::Garbage] {
            let fs = fresh();
            let db = open(&fs, SyncMode::Fast);
            unsynced_replacements(&db, with_delete).await;
            let mut seen = 0usize;
            let power = fs.clone();
            let _ = db
                .compact_with_hook(move |_| {
                    seen += 1;
                    if seen == cut + 1 {
                        power.power_loss(&mut ChaCha8Rng::seed_from_u64(cut as u64), tear);
                        return Err("power cut".to_string());
                    }
                    Ok(())
                })
                .await;
            drop(db);

            let db = open(&fs, SyncMode::Fast);
            let ctx =
                format!("with_delete {with_delete}: power cut after {at:?} (step {cut}), {tear:?}");
            let k = db.get(b"k").await.unwrap();
            assert!(
                k.as_deref() == Some(&b"old"[..]) || k.as_deref() == Some(&b"new"[..]),
                "{ctx}: k must be old or new, got {k:?}"
            );
            // A prefix of the log: if the delete survived, so did the put written before it.
            if db.get(b"gone").await.unwrap().is_none() {
                assert_eq!(
                    db.get(b"marker").await.unwrap().as_deref(),
                    Some(&b"before the delete"[..]),
                    "{ctx}: the delete survived without the write before it"
                );
            }
        }
    }
}

/// `LOG_STATE` records where the log starts: once compaction has removed leading
/// segments, losing the (new) first segment is refused by name instead of opening a log
/// that silently starts later.
#[tokio::test(flavor = "multi_thread")]
async fn a_missing_first_segment_is_refused_after_compaction() {
    let fs = fresh();
    let db = open(&fs, SyncMode::Durable);
    compaction_workload(&db).await;
    let report = db.compact().await.unwrap();
    assert!(report.segments_removed > 0, "{report:?}");
    drop(db);
    let dir = Path::new("/db/wal");
    let mut segments: Vec<PathBuf> = fs
        .read_dir(dir)
        .unwrap()
        .into_iter()
        .filter(|p| p.extension().is_some_and(|e| e == "wal"))
        .collect();
    segments.sort();
    fs.remove(&segments[0]).unwrap();
    fs.sync_dir(dir).unwrap();
    let err = WalStorageAdapter::open_with_vfs(config(SyncMode::Durable), Arc::new(fs.clone()))
        .err()
        .expect("a lost first segment must refuse to open");
    assert!(err.to_string().contains("missing"), "{err}");
}

/// A cursor may be saved before a Fast write reaches disk. The same LSN and
/// even the same bytes do not identify the same incarnation after a cut.
#[tokio::test(flavor = "multi_thread")]
async fn fast_power_loss_under_a_committed_cursor_is_detected() {
    let fs = fresh();
    let db = open(&fs, SyncMode::Fast);
    db.put(b"k", b"stable").await.unwrap();
    db.flush().await.unwrap();
    let (_, stable) = db.get_changes_checked(Default::default()).await.unwrap();
    db.put(b"k", b"lost").await.unwrap();
    let (_, lost) = db.get_changes_checked(stable).await.unwrap();
    assert!(lost.lsn > stable.lsn);
    fs.power_loss(&mut ChaCha8Rng::seed_from_u64(1), Tear::None);
    drop(db);

    let db = open(&fs, SyncMode::Durable);
    assert_eq!(db.get(b"k").await.unwrap().unwrap(), b"stable");
    db.put(b"k", b"lost").await.unwrap();
    let (changes, replacement) = db.get_changes_checked(stable).await.unwrap();
    assert_eq!(changes.len(), 1);
    assert_eq!(lost.lsn, replacement.lsn);
    assert_ne!(lost.session, replacement.session);
    assert!(db.get_changes_since(lost.lsn).await.unwrap().is_empty());
    assert!(matches!(
        db.get_changes_checked(lost).await,
        Err(StorageError::OffsetDiverged { .. })
    ));
    drop(db);
    let db = open(&fs, SyncMode::Fast);
    db.put(b"k", b"later").await.unwrap();
    fs.power_loss(&mut ChaCha8Rng::seed_from_u64(2), Tear::None);
    drop(db);
    let db = open(&fs, SyncMode::Durable);
    assert!(matches!(
        db.get_changes_checked(lost).await,
        Err(StorageError::OffsetDiverged { .. })
    ));
    assert!(db
        .get_changes_checked(replacement)
        .await
        .unwrap()
        .0
        .is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn compaction_under_a_committed_cursor_is_not_divergence() {
    let fs = fresh();
    let db = open(&fs, SyncMode::Fast);
    db.put(b"k", b"original").await.unwrap();
    let (_, cursor) = db.get_changes_checked(Default::default()).await.unwrap();
    for i in 0..180u8 {
        db.put(b"k", &[i; 256]).await.unwrap();
    }
    db.flush().await.unwrap();
    fs.power_loss(&mut ChaCha8Rng::seed_from_u64(3), Tear::None);
    drop(db);
    let db = open(&fs, SyncMode::Durable);
    let report = db.compact().await.unwrap();
    assert!(report.segments_rewritten > 0 || report.segments_removed > 0);
    let (changes, next) = db.get_changes_checked(cursor).await.unwrap();
    assert!(!changes.is_empty());
    assert!(next.lsn > cursor.lsn);
    assert_eq!(next.session, cursor.session + 1);
}

#[test]
fn identical_records_at_a_reused_lsn_belong_to_different_sessions() {
    use prkdb_core::wal::{
        frame::FrameKind,
        records::{Record, RecordBatch},
        CompressionConfig, FrontRelease, Wal, WalOptions,
    };
    let fs = fresh();
    let records = RecordBatch {
        append_time_ms: 7,
        records: vec![Record {
            key: None,
            value: b"same".to_vec(),
            headers: vec![],
        }],
    }
    .encode(&CompressionConfig::default())
    .unwrap();
    let open = || {
        let opts = WalOptions {
            append_kind: FrameKind::Records,
            front_release: FrontRelease::Retention,
            ..WalOptions::from_config(&config(SyncMode::Fast).wal)
        };
        Wal::open(
            Arc::new(fs.clone()),
            Path::new("/db"),
            opts,
            1,
            &mut |_, _, _| Ok(()),
        )
        .unwrap()
        .0
    };
    let wal = open();
    let session = wal.session();
    let first = wal.append_blocking(records.clone(), None).unwrap();
    fs.power_loss(&mut ChaCha8Rng::seed_from_u64(4), Tear::None);
    drop(wal);
    let wal = open();
    let second = wal.append_blocking(records, None).unwrap();
    assert_eq!(first.lsn, second.lsn);
    assert!(wal.cursor_diverged(first.lsn, session));
    assert!(!wal.cursor_diverged(second.lsn, wal.session()));
    let next = wal.session();
    wal.close().unwrap();
    let wal = open();
    assert_eq!(next, wal.session());
    assert!(wal.cursor_diverged(first.lsn, session));
}

/// Simulate process death after recovery has renamed the marker for a
/// Fast-to-Durable transition, but before it has synced the directory.
#[tokio::test(flavor = "multi_thread")]
async fn durable_reopen_persists_a_visible_boundary_before_refilling() {
    let fs = fresh();
    let db = open(&fs, SyncMode::Fast);
    db.put(b"k", b"old").await.unwrap();
    let (_, lost) = db.get_changes_checked(Default::default()).await.unwrap();
    assert_eq!(lost.lsn, 1);
    fs.power_loss(&mut ChaCha8Rng::seed_from_u64(8), Tear::None);
    drop(db);

    let dir = Path::new("/db/wal");
    let mut state = prkdb_core::wal::LogState::default().encode();
    state[48..52].copy_from_slice(&1u32.to_le_bytes());
    state.truncate(52);
    state.extend_from_slice(&1u64.to_le_bytes());
    state.extend_from_slice(&crc32fast::hash(&state).to_le_bytes());
    let tmp = dir.join("LOG_STATE.tmp");
    let file = fs.create(&tmp).unwrap();
    file.write_at(0, &state).unwrap();
    file.sync_data().unwrap();
    drop(file);
    fs.rename(&tmp, &dir.join("LOG_STATE")).unwrap();

    let db = open(&fs, SyncMode::Durable);
    db.put(b"k", b"new").await.unwrap();
    let (_, new) = db.get_changes_checked(Default::default()).await.unwrap();
    assert_eq!(new.session, lost.session + 1);
    fs.power_loss(&mut ChaCha8Rng::seed_from_u64(9), Tear::None);
    drop(db);
    let db = open(&fs, SyncMode::Durable);
    assert_eq!(db.get(b"k").await.unwrap().unwrap(), b"new");
    assert!(matches!(
        db.get_changes_checked(lost).await,
        Err(StorageError::OffsetDiverged { .. })
    ));
    assert!(db.get_changes_checked(new).await.unwrap().0.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn rebuild_advances_through_elided_tail_frames() {
    use rand::RngCore;
    let fs = fresh();
    let db = open(&fs, SyncMode::Fast);
    db.put(b"survivor", b"stable").await.unwrap();
    db.put(b"victim", b"gone").await.unwrap();
    db.delete(b"victim").await.unwrap();
    let (_, before) = db.get_changes_checked(Default::default()).await.unwrap();
    let mut force_roll = vec![0u8; 20 * 1024];
    ChaCha8Rng::seed_from_u64(42).fill_bytes(&mut force_roll);
    db.put(b"lost", &force_roll).await.unwrap();
    fs.power_loss(&mut ChaCha8Rng::seed_from_u64(10), Tear::None);
    drop(db);
    let db = open(&fs, SyncMode::Durable);
    assert!(db.get(b"lost").await.unwrap().is_none());
    let report = db.compact().await.unwrap();
    assert!(report.segments_rewritten > 0);
    assert_eq!(db.compaction_floor(), before.lsn);
    let (changes, cursor) = db.get_changes_checked(Default::default()).await.unwrap();
    assert_eq!(changes.len(), 1);
    assert_eq!(cursor.lsn, before.lsn);
    assert!(db.get_changes_checked(cursor).await.unwrap().0.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn put_with_outbox_is_atomic_under_power_loss() {
    let fs = fresh();
    let db = open(&fs, SyncMode::Fast);
    for i in 0..50u8 {
        db.put_with_outbox(&[i], &[i], &format!("event{i}"), &[i])
            .await
            .unwrap();
        if i == 9 {
            db.flush().await.unwrap();
        }
    }
    fs.power_loss(&mut ChaCha8Rng::seed_from_u64(1), Tear::Prefix);
    drop(db);
    let db = open(&fs, SyncMode::Fast);
    let events = db
        .outbox_list()
        .await
        .unwrap()
        .into_iter()
        .collect::<BTreeMap<_, _>>();
    for i in 0..50u8 {
        let value = db.get(&[i]).await.unwrap();
        if i < 10 {
            assert_eq!(value, Some(vec![i]));
        }
        assert_eq!(value.as_ref(), events.get(&format!("event{i}")));
    }
}

/// A fresh checkpoint would force a sync and hide a missing compaction barrier.
#[tokio::test(flavor = "multi_thread")]
async fn outbox_replacement_is_durable_before_compaction_swap() {
    for remove in [false, true] {
        let fs = fresh();
        let db = open(&fs, SyncMode::Fast);
        db.outbox_save("id", b"old").await.unwrap();
        for i in 0..100u32 {
            db.put(&i.to_le_bytes(), &[1; 200]).await.unwrap();
        }
        db.flush().await.unwrap();
        db.put(b"marker", b"before").await.unwrap();
        if remove {
            db.outbox_remove("id").await.unwrap();
        } else {
            db.outbox_save("id", b"new").await.unwrap();
        }
        let power = fs.clone();
        let cut = db
            .compact_with_hook(move |step| {
                if matches!(step, CompactionStep::SegmentReplaced { .. }) {
                    power.power_loss(&mut ChaCha8Rng::seed_from_u64(42), Tear::None);
                    return Err("power cut".into());
                }
                Ok(())
            })
            .await;
        assert!(cut.unwrap_err().to_string().contains("power cut"));
        drop(db);
        let db = open(&fs, SyncMode::Fast);
        assert_eq!(
            db.get(b"marker").await.unwrap().as_deref(),
            Some(&b"before"[..])
        );
        let expected = if remove {
            vec![]
        } else {
            vec![("id".to_owned(), b"new".to_vec())]
        };
        assert_eq!(db.outbox_list().await.unwrap(), expected);
        assert_eq!(db.compaction_floor(), 0);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn fast_event_sequence_is_durable_before_ack() {
    let fs = fresh();
    let db = open(&fs, SyncMode::Fast);
    let seq = db
        .put_with_event(b"k", b"v", "users:0", b"first")
        .await
        .unwrap();
    db.put(b"temporary", b"lost").await.unwrap();
    fs.power_loss(&mut ChaCha8Rng::seed_from_u64(42), Tear::None);
    drop(db);
    let db = open(&fs, SyncMode::Fast);
    assert_eq!(db.get(b"k").await.unwrap(), Some(b"v".to_vec()));
    assert_eq!(db.get(b"temporary").await.unwrap(), None);
    assert_eq!(
        db.outbox_list().await.unwrap(),
        vec![(format!("users:0:{seq}"), b"first".to_vec())]
    );
    let next = db
        .delete_with_event(b"k", "users:0", b"second")
        .await
        .unwrap();
    assert!(next > seq);
    fs.power_loss(&mut ChaCha8Rng::seed_from_u64(43), Tear::None);
    drop(db);
    let db = open(&fs, SyncMode::Fast);
    assert_eq!(db.get(b"k").await.unwrap(), None);
    assert_eq!(db.outbox_list().await.unwrap().len(), 2);
    assert!(db.event_append("users:0", b"third").await.unwrap() > next);
}

const TEARS: [Tear; 4] = [Tear::None, Tear::Prefix, Tear::ZeroTail, Tear::Garbage];

/// EVT-01 (Task 2.21): an event sequence is never issued twice after every event was
/// drained, the sealed segments holding the events and their removals were compacted,
/// and the power was cut with unsynced Fast writes in flight. Every later event, across a
/// further clean reopen too, gets a sequence above everything ever published, so a
/// sequence that restarts per process or per open is caught.
///
/// Scope: live writes after the events (the filler and the active segment) still survive
/// above them, so this does not exercise a log in which no frame above the events
/// survives. The public API cannot produce one (the active segment always keeps the newest
/// frames), so a next-LSN rule that relied on surviving frames alone is not tested here.
#[tokio::test(flavor = "multi_thread")]
async fn event_ids_never_repeat_after_drain_compact_and_power_loss() {
    for mode in [SyncMode::Durable, SyncMode::Fast] {
        for (fault, tear) in TEARS.into_iter().enumerate() {
            let fs = fresh();
            let db = open(&fs, mode);
            let mut published = Vec::new();
            for i in 0..20u32 {
                let key = format!("k{i}");
                published.push(
                    db.put_with_event(key.as_bytes(), &[0u8; 512], "s:0", &i.to_le_bytes())
                        .await
                        .unwrap(),
                );
            }
            let high = *published.iter().max().unwrap();
            for (id, _) in db.outbox_list().await.unwrap() {
                db.outbox_remove(&id).await.unwrap();
            }
            assert!(db.outbox_list().await.unwrap().is_empty());
            for _ in 0..40 {
                db.put(b"filler", &[1u8; 512]).await.unwrap(); // seal the event segments
            }
            db.flush().await.unwrap();
            let report = db.compact().await.unwrap();
            assert!(report.segments_rewritten > 0, "{mode:?}: {report:?}");
            db.put(b"tail", b"unsynced in Fast").await.unwrap();
            fs.power_loss(&mut ChaCha8Rng::seed_from_u64(fault as u64), tear);
            drop(db);

            let db = open(&fs, mode);
            assert!(
                db.outbox_list().await.unwrap().is_empty(),
                "{mode:?} {tear:?}: drained events came back"
            );
            let next = db.event_append("s:0", b"after").await.unwrap();
            assert!(
                next > high,
                "{mode:?} {tear:?}: {next:?} reissued at or below {high:?}"
            );
            drop(db);
            let db = open(&fs, mode);
            let again = db.event_append("s:0", b"again").await.unwrap();
            assert!(again > next, "{mode:?} {tear:?}: {again:?} after {next:?}");
        }
    }
}

/// EVT-01 (Task 2.21): a checkpoint followed by more events and a power cut neither
/// loses an acknowledged event nor lets a later one reuse a published sequence.
#[tokio::test(flavor = "multi_thread")]
async fn event_id_after_checkpoint_and_power_loss_exceeds_published() {
    for mode in [SyncMode::Durable, SyncMode::Fast] {
        for (fault, tear) in TEARS.into_iter().enumerate() {
            let fs = fresh();
            let db = open(&fs, mode);
            let mut published = BTreeMap::new();
            for i in 0..5u32 {
                let seq = db.event_append("s:0", &i.to_le_bytes()).await.unwrap();
                published.insert(format!("s:0:{seq}"), i.to_le_bytes().to_vec());
            }
            db.save_checkpoint_async().await.unwrap();
            for i in 5..10u32 {
                let seq = db
                    .put_with_event(format!("k{i}").as_bytes(), b"v", "s:0", &i.to_le_bytes())
                    .await
                    .unwrap();
                published.insert(format!("s:0:{seq}"), i.to_le_bytes().to_vec());
            }
            db.put(b"tail", b"unsynced in Fast").await.unwrap();
            fs.power_loss(&mut ChaCha8Rng::seed_from_u64(fault as u64), tear);
            drop(db);

            let db = open(&fs, mode);
            let survived: BTreeMap<_, _> = db.outbox_list().await.unwrap().into_iter().collect();
            assert_eq!(
                survived, published,
                "{mode:?} {tear:?}: acknowledged events changed"
            );
            let next = db.event_append("s:0", b"after").await.unwrap();
            let high = survived
                .keys()
                .map(|id| id.rsplit_once(':').unwrap().1.parse::<u64>().unwrap())
                .max()
                .unwrap();
            assert!(
                next.raw() > high,
                "{mode:?} {tear:?}: {next:?} at or below {high}"
            );
        }
    }
}

/// Task 2.21's model rule, end to end: an acknowledged event makes every write
/// acknowledged before it durable, in Fast mode too, whatever the tear. A write after the
/// event is still in Fast mode's loss window (a clean cut loses it).
#[tokio::test(flavor = "multi_thread")]
async fn fast_event_ack_makes_earlier_writes_durable() {
    for mode in [SyncMode::Durable, SyncMode::Fast] {
        for (fault, tear) in TEARS.into_iter().enumerate() {
            let fs = fresh();
            let db = open(&fs, mode);
            for key in [b"a", b"b", b"c"] {
                db.put(key, b"before").await.unwrap();
            }
            db.delete(b"b").await.unwrap();
            db.put_with_event(b"e", b"event", "s:0", b"payload")
                .await
                .unwrap();
            db.put(b"d", b"after").await.unwrap();
            fs.power_loss(&mut ChaCha8Rng::seed_from_u64(fault as u64), tear);
            drop(db);

            let db = open(&fs, mode);
            assert_eq!(
                db.get(b"a").await.unwrap(),
                Some(b"before".to_vec()),
                "{mode:?} {tear:?}"
            );
            assert_eq!(db.get(b"b").await.unwrap(), None, "{mode:?} {tear:?}");
            assert_eq!(
                db.get(b"c").await.unwrap(),
                Some(b"before".to_vec()),
                "{mode:?} {tear:?}"
            );
            assert_eq!(
                db.get(b"e").await.unwrap(),
                Some(b"event".to_vec()),
                "{mode:?} {tear:?}"
            );
            assert_eq!(
                db.outbox_list().await.unwrap().len(),
                1,
                "{mode:?} {tear:?}"
            );
            let d = db.get(b"d").await.unwrap();
            match (mode, tear) {
                (SyncMode::Durable, _) => assert_eq!(d, Some(b"after".to_vec())),
                (SyncMode::Fast, Tear::None) => assert_eq!(d, None, "unsynced Fast write kept"),
                _ => {}
            }
        }
    }
}
