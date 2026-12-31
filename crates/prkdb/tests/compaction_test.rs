use prkdb::raft::config::ClusterConfig;
use prkdb::raft::node::RaftNode;
use prkdb::raft::state_machine::{PrkDbStateMachine, StateMachine};
use prkdb::storage::WalStorageAdapter;
use prkdb_types::storage::StorageAdapter;
use std::collections::HashMap;
use std::sync::Arc;
use tempfile::TempDir;

// Cargo's libtest runs these workloads together in one process, outside
// nextest's scheduler. Take the guard before creating any files and keep it
// through cleanup. Timed cases retain all their internal writer contention.
static WORKLOADS: tokio::sync::RwLock<()> = tokio::sync::RwLock::const_new(());

/// Bind an ephemeral port and return it, so concurrently-running test binaries
/// cannot collide on a fixed number.
async fn free_port() -> u16 {
    tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("binding an ephemeral port on loopback cannot fail")
        .local_addr()
        .expect("a bound listener always has a local address")
        .port()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_log_compaction() {
    let _workload = WORKLOADS.read().await;
    // Create storage
    let temp_dir = TempDir::new().unwrap();
    let storage = Arc::new(
        WalStorageAdapter::builder(temp_dir.path().to_path_buf())
            .build()
            .expect("Failed to create storage"),
    );

    // Create state machine
    let state_machine = Arc::new(PrkDbStateMachine::new(storage.clone()));

    // Create cluster config.
    //
    // The port is allocated by the OS rather than hardcoded: test binaries in this
    // workspace run concurrently, and 50001 was previously used by both this file
    // and read_index_test.rs.
    let port = free_port().await;
    let mut peers = HashMap::new();
    peers.insert(1, format!("127.0.0.1:{port}"));
    let listen_addr = format!("127.0.0.1:{port}").parse().unwrap();

    let config = ClusterConfig {
        local_node_id: 1,
        listen_addr,
        nodes: vec![(1, listen_addr)],
        election_timeout_min_ms: 1000,
        election_timeout_max_ms: 2000,
        heartbeat_interval_ms: 200,
        partition_id: 0,
    };

    // Create Raft node
    let _node = Arc::new(RaftNode::new(
        config,
        storage.clone(),
        state_machine.clone(),
    ));

    // Write some KV pairs to storage
    for i in 0..100 {
        let key = format!("key_{}", i);
        let value = format!("value_{}", i);
        storage.put(key.as_bytes(), value.as_bytes()).await.unwrap();
    }

    // Create a snapshot using the state_machine directly
    let snapshot_result = state_machine.snapshot().await;
    assert!(snapshot_result.is_ok(), "Snapshot creation should succeed");

    let snapshot_data = snapshot_result.unwrap();
    assert!(!snapshot_data.is_empty(), "Snapshot should contain data");

    println!("✅ Snapshot created: {} bytes", snapshot_data.len());

    // Restore snapshot to a new storage
    let temp_dir2 = TempDir::new().unwrap();
    let storage2 = Arc::new(
        WalStorageAdapter::builder(temp_dir2.path().to_path_buf())
            .build()
            .expect("Failed to create storage"),
    );
    let state_machine2 = Arc::new(PrkDbStateMachine::new(storage2.clone()));

    let restore_result = state_machine2.restore(&snapshot_data).await;
    assert!(restore_result.is_ok(), "Snapshot restore should succeed");

    // Verify all keys are restored
    for i in 0..100 {
        let key = format!("key_{}", i);
        let expected_value = format!("value_{}", i);

        let retrieved = storage2.get(key.as_bytes()).await.unwrap();
        assert!(
            retrieved.is_some(),
            "Key {} should exist after restore",
            key
        );
        assert_eq!(
            String::from_utf8(retrieved.unwrap()).unwrap(),
            expected_value,
            "Value for key {} should match",
            key
        );
    }

    println!("✅ All 100 keys verified after snapshot restore");
}

// ---------------------------------------------------------------------------------------
// WAL compaction (Task 2.15)
// ---------------------------------------------------------------------------------------

/// Compaction keeps exactly the live values, shrinks the log, and survives reopen.
#[tokio::test(flavor = "multi_thread")]
async fn compaction_keeps_only_live_values_and_removes_old_segments() {
    let _workload = WORKLOADS.read().await;
    use prkdb_core::wal::{SyncMode, WalConfig};
    let dir = tempfile::tempdir().unwrap();
    let cfg = || WalConfig {
        log_dir: dir.path().to_path_buf(),
        segment_bytes: 32 * 1024,
        sync_mode: SyncMode::Fast,
        ..WalConfig::test_config()
    };
    let wal_bytes = || -> u64 {
        std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| p.extension().is_some_and(|e| e == "wal"))
            .map(|p| std::fs::metadata(p).unwrap().len())
            .sum()
    };
    let db = WalStorageAdapter::new(cfg()).unwrap();
    for round in 0..50u32 {
        for k in 0..20u32 {
            db.put(format!("k{k}").as_bytes(), &vec![round as u8; 512])
                .await
                .unwrap();
        }
    }
    db.delete(b"k3").await.unwrap();
    db.flush().await.unwrap();
    let before = wal_bytes();
    let report = db.compact().await.unwrap();
    let after = wal_bytes();
    println!("compaction: {before} -> {after} bytes on disk; {report:?}");
    assert!(report.segments_removed > 0, "{report:?}");
    assert!(
        after * 4 < before,
        "compaction must reclaim most of 50 overwrites: {before} -> {after}"
    );
    let check = |db: WalStorageAdapter| async move {
        for k in 0..20u32 {
            let want = (k != 3).then(|| vec![49u8; 512]);
            assert_eq!(
                db.get(format!("k{k}").as_bytes()).await.unwrap(),
                want,
                "k{k}"
            );
        }
    };
    check(db).await;
    check(WalStorageAdapter::open_async(cfg()).await.unwrap()).await;
}

/// A delete survives compaction: the key stays deleted after compact() + reopen even though
/// the put it deleted sat in an older segment.
#[tokio::test(flavor = "multi_thread")]
async fn a_compacted_delete_does_not_resurrect_an_older_put() {
    let _workload = WORKLOADS.read().await;
    use prkdb_core::wal::{SyncMode, WalConfig};
    let dir = tempfile::tempdir().unwrap();
    let cfg = || WalConfig {
        log_dir: dir.path().to_path_buf(),
        segment_bytes: 8 * 1024,
        sync_mode: SyncMode::Fast,
        ..WalConfig::test_config()
    };
    let db = WalStorageAdapter::new_with_config(no_retention(cfg())).unwrap();
    db.put(b"victim", &[1u8; 512]).await.unwrap();
    for i in 0..64u32 {
        db.put(format!("filler{i}").as_bytes(), &[2u8; 512])
            .await
            .unwrap(); // roll past the put
    }
    db.delete(b"victim").await.unwrap();
    for i in 0..64u32 {
        db.put(format!("filler{i}").as_bytes(), &[3u8; 512])
            .await
            .unwrap(); // seal the delete's segment
    }
    db.flush().await.unwrap();
    let floor_before = db.compaction_floor();
    db.compact().await.unwrap();
    assert!(db.compaction_floor() > floor_before);
    assert_eq!(db.get(b"victim").await.unwrap(), None);
    drop(db);
    let db = WalStorageAdapter::new_with_config(no_retention(cfg())).unwrap();
    assert_eq!(db.get(b"victim").await.unwrap(), None);
    // The delete itself was dropped (no retention): nothing in the log mentions the key.
    assert!(db.get_changes_since(0).await.unwrap().iter().all(
        |c| !matches!(c, prkdb_types::replication::Change::Delete { key, .. } if key == b"victim")
    ));
}

/// Writers keep writing while compaction runs; nothing they wrote is lost or reverted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn compaction_races_writers_safely() {
    let _workload = WORKLOADS.read().await;
    use prkdb_core::wal::{SyncMode, WalConfig};
    use std::sync::Arc;
    let dir = tempfile::tempdir().unwrap();
    let cfg = || WalConfig {
        log_dir: dir.path().to_path_buf(),
        segment_bytes: 16 * 1024,
        sync_mode: SyncMode::Fast,
        ..WalConfig::test_config()
    };
    let db = Arc::new(WalStorageAdapter::new(cfg()).unwrap());
    for i in 0..2000u32 {
        db.put(format!("k{}", i % 50).as_bytes(), &i.to_le_bytes())
            .await
            .unwrap();
    }
    let writer = {
        let db = db.clone();
        tokio::spawn(async move {
            for i in 2000..4000u32 {
                db.put(format!("k{}", i % 50).as_bytes(), &i.to_le_bytes())
                    .await
                    .unwrap();
            }
        })
    };
    for _ in 0..5 {
        db.compact().await.unwrap();
    }
    writer.await.unwrap();
    for k in 0..50u32 {
        let last = (2000..4000u32).rev().find(|i| i % 50 == k).unwrap();
        assert_eq!(
            db.get(format!("k{k}").as_bytes()).await.unwrap(),
            Some(last.to_le_bytes().to_vec())
        );
    }
    db.flush().await.unwrap();
    drop(db);
    let db = WalStorageAdapter::open_async(cfg()).await.unwrap();
    for k in 0..50u32 {
        let last = (2000..4000u32).rev().find(|i| i % 50 == k).unwrap();
        assert_eq!(
            db.get(format!("k{k}").as_bytes()).await.unwrap(),
            Some(last.to_le_bytes().to_vec())
        );
    }
}

/// A storage config over `wal` whose compaction drops every delete it may (no tombstone
/// retention), so tests exercise the dropping path.
fn no_retention(wal: prkdb_core::wal::WalConfig) -> prkdb::storage::config::StorageConfig {
    prkdb::storage::config::StorageConfig {
        compaction: prkdb::storage::CompactionConfig {
            tombstone_retention_lsns: 0,
            ..Default::default()
        },
        ..prkdb::storage::config::StorageConfig::new(wal.log_dir.clone())
    }
    .with_wal(wal)
}

trait WithWal {
    fn with_wal(self, wal: prkdb_core::wal::WalConfig) -> Self;
}

impl WithWal for prkdb::storage::config::StorageConfig {
    fn with_wal(mut self, wal: prkdb_core::wal::WalConfig) -> Self {
        self.wal = wal;
        self
    }
}

fn compaction_cfg(dir: &std::path::Path, segment_bytes: u64) -> prkdb_core::wal::WalConfig {
    prkdb_core::wal::WalConfig {
        log_dir: dir.to_path_buf(),
        segment_bytes,
        sync_mode: prkdb_core::wal::SyncMode::Fast,
        ..prkdb_core::wal::WalConfig::test_config()
    }
}

async fn contents(db: &WalStorageAdapter) -> std::collections::BTreeMap<Vec<u8>, Vec<u8>> {
    let mut out = std::collections::BTreeMap::new();
    for k in db.get_all_keys() {
        out.insert(
            k.clone(),
            db.get(&k).await.unwrap().expect("indexed key readable"),
        );
    }
    out
}

fn segment_files(dir: &std::path::Path) -> usize {
    std::fs::read_dir(dir)
        .unwrap()
        .filter(|e| {
            e.as_ref()
                .unwrap()
                .path()
                .extension()
                .is_some_and(|x| x == "wal")
        })
        .count()
}

/// A fully obsolete log is removed without a rewrite. Removals alone still
/// invalidate the old checkpoint and require a replacement.
#[tokio::test(flavor = "multi_thread")]
async fn removing_every_sealed_segment_still_publishes_a_checkpoint() {
    let _workload = WORKLOADS.read().await;
    use prkdb::storage::compaction::CompactionStep;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let dir = tempfile::tempdir().unwrap();
    let cfg = || compaction_cfg(dir.path(), 4096);
    let db = WalStorageAdapter::new(cfg()).unwrap();
    for version in 0..16u8 {
        db.put(b"only", &[version; 1024]).await.unwrap();
    }
    db.flush().await.unwrap();
    let published = Arc::new(AtomicUsize::new(0));
    let observed = published.clone();
    let report = db
        .compact_with_hook(move |step| {
            if matches!(step, CompactionStep::CheckpointWritten) {
                observed.fetch_add(1, Ordering::SeqCst);
            }
            Ok(())
        })
        .await
        .unwrap();
    assert!(report.segments_removed > 0, "{report:?}");
    assert_eq!(report.segments_rewritten, 0, "{report:?}");
    assert_eq!(
        published.load(Ordering::SeqCst),
        1,
        "missing fresh checkpoint"
    );
    drop(db);

    let reopened = WalStorageAdapter::new(cfg()).unwrap();
    assert!(reopened.last_recovery().checkpoint_lsn.is_some());
    assert_eq!(reopened.get(b"only").await.unwrap(), Some(vec![15; 1024]));
}

/// The crash window between compaction's last segment swap and its fresh checkpoint: the
/// checkpoint taken before the run was deleted before the first rename, so a crash right
/// there reopens with no checkpoint (a full replay), never with a stale one whose offsets
/// point into the middle of rewritten frames.
#[tokio::test(flavor = "multi_thread")]
async fn a_crash_before_the_fresh_checkpoint_reopens_by_full_replay() {
    let _workload = WORKLOADS.read().await;
    use prkdb::storage::compaction::CompactionStep;
    let dir = tempfile::tempdir().unwrap();
    let cfg = || compaction_cfg(dir.path(), 8 * 1024);
    let expected = {
        let db = WalStorageAdapter::new(cfg()).unwrap();
        for round in 0..20u32 {
            for k in 0..30u32 {
                db.put(format!("k{k}").as_bytes(), &vec![round as u8; 300])
                    .await
                    .unwrap();
            }
            if round == 10 {
                db.delete(b"k7").await.unwrap();
            }
        }
        db.save_checkpoint_async().await.unwrap();
        db.put(b"tail", b"after the checkpoint").await.unwrap();
        db.flush().await.unwrap();
        let expected = contents(&db).await;
        let err = db
            .compact_with_hook(|step| match step {
                CompactionStep::SegmentsDone => Err("crash here".to_string()),
                _ => Ok(()),
            })
            .await
            .expect_err("the hook aborts the run before its fresh checkpoint");
        assert!(err.to_string().contains("SegmentsDone"), "{err}");
        let left: Vec<_> = std::fs::read_dir(dir.path().join("checkpoints"))
            .map(|d| d.map(|e| e.unwrap().path()).collect())
            .unwrap_or_default();
        assert!(
            left.is_empty(),
            "no checkpoint may survive the run: {left:?}"
        );
        assert_eq!(
            contents(&db).await,
            expected,
            "the live adapter after the run"
        );
        expected
    };
    let db = WalStorageAdapter::open_async(cfg()).await.unwrap();
    assert_eq!(
        db.last_recovery().checkpoint_lsn,
        None,
        "{:?}",
        db.last_recovery()
    );
    assert_eq!(contents(&db).await, expected);

    // A completed run writes a fresh checkpoint, which the next open uses.
    for k in 0..30u32 {
        db.put(format!("k{k}").as_bytes(), &[99u8; 300])
            .await
            .unwrap();
    }
    let expected = contents(&db).await;
    let report = db.compact().await.unwrap();
    assert!(report.segments_rewritten > 0, "{report:?}");
    drop(db);
    let db = WalStorageAdapter::open_async(cfg()).await.unwrap();
    assert!(
        db.last_recovery().checkpoint_lsn.is_some(),
        "{report:?} {:?}",
        db.last_recovery()
    );
    assert!(
        db.last_recovery().rejected_checkpoints.is_empty(),
        "{:?}",
        db.last_recovery()
    );
    assert_eq!(contents(&db).await, expected);
}

/// Readers racing segment swaps never see a wrong value: every key only ever grows, so a
/// read must return a value at least as new as the last one that reader saw for the key,
/// and never `None` (no key is ever deleted).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn readers_racing_compaction_never_see_a_wrong_value() {
    let _workload = WORKLOADS.read().await;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    const KEYS: u32 = 200;
    let dir = tempfile::tempdir().unwrap();
    // A cache far smaller than the key set, so reads go to the WAL and meet the swaps.
    let db = Arc::new(
        WalStorageAdapter::new_with_config(prkdb::storage::config::StorageConfig {
            wal: compaction_cfg(dir.path(), 4 * 1024),
            cache_capacity: 16,
            ..prkdb::storage::config::StorageConfig::new(dir.path().to_path_buf())
        })
        .unwrap(),
    );
    for i in 0..KEYS * 20 {
        db.put(format!("k{}", i % KEYS).as_bytes(), &i.to_be_bytes())
            .await
            .unwrap();
    }
    let done = Arc::new(AtomicBool::new(false));
    let writer = {
        let (db, done) = (db.clone(), done.clone());
        tokio::spawn(async move {
            let mut i = KEYS * 20;
            while !done.load(Ordering::Acquire) {
                db.put(format!("k{}", i % KEYS).as_bytes(), &i.to_be_bytes())
                    .await
                    .unwrap();
                i += 1;
            }
        })
    };
    let readers: Vec<_> = (0..3)
        .map(|r| {
            let (db, done) = (db.clone(), done.clone());
            tokio::spawn(async move {
                let mut seen = vec![0u32; KEYS as usize];
                let mut reads = 0u64;
                while !done.load(Ordering::Acquire) {
                    for k in 0..KEYS {
                        let key = format!("k{k}");
                        let got = match r {
                            0 => db.get(key.as_bytes()).await.unwrap(),
                            1 => db
                                .snapshot_get_many(vec![key.clone().into_bytes()])
                                .await
                                .unwrap()
                                .pop()
                                .unwrap(),
                            _ => db
                                .scan_prefix(key.as_bytes())
                                .await
                                .unwrap()
                                .into_iter()
                                .find(|(found, _)| found == key.as_bytes())
                                .map(|(_, v)| v),
                        };
                        let value = got.unwrap_or_else(|| panic!("reader {r}: k{k} vanished"));
                        let v = u32::from_be_bytes(value.try_into().expect("4-byte value"));
                        assert_eq!(v % KEYS, k, "reader {r}: k{k} returned another key's value");
                        assert!(
                            v >= seen[k as usize],
                            "reader {r}: k{k} went back from {} to {v}",
                            seen[k as usize]
                        );
                        seen[k as usize] = v;
                        reads += 1;
                    }
                }
                reads
            })
        })
        .collect();
    let mut rewritten = 0;
    for _ in 0..20 {
        rewritten += db.compact().await.unwrap().segments_rewritten;
    }
    done.store(true, Ordering::Release);
    writer.await.unwrap();
    for reader in readers {
        assert!(reader.await.unwrap() > 0);
    }
    assert!(rewritten > 0, "the race needs rewrites to race against");
}

fn replay_changes(
    mut state: std::collections::BTreeMap<Vec<u8>, Vec<u8>>,
    changes: &[prkdb_types::replication::Change],
) -> std::collections::BTreeMap<Vec<u8>, Vec<u8>> {
    use prkdb_types::replication::Change;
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

fn change_version(c: &prkdb_types::replication::Change) -> u64 {
    use prkdb_types::replication::Change;
    match c {
        Change::Put { version, .. } | Change::Delete { version, .. } => *version,
    }
}

/// What a change-stream consumer sees after compaction (documented in
/// `prkdb::storage::compaction`). The floor is the highest LSN of a dropped delete, not of
/// every rewritten frame:
/// - a consumer many segments behind, but past the last dropped delete, is served a stream
///   that converges on the current state (though compaction dropped puts in its range);
/// - a consumer behind a dropped delete gets `CompactedCursor`, never a stream that would
///   leave the deleted key in its state;
/// - cursor 0 rebuilds the current state from nothing.
///
/// The floor survives reopen, and LSNs are never reused.
#[tokio::test(flavor = "multi_thread")]
async fn the_change_stream_refuses_only_cursors_behind_a_dropped_delete() {
    let _workload = WORKLOADS.read().await;
    // With a live record in the oldest segment, compaction rewrites the segment holding the
    // delete. Without one, it removes that segment as it is.
    for rewritten in [true, false] {
        a_dropped_delete_refuses_only_cursors_behind_it(rewritten).await;
    }
}

async fn a_dropped_delete_refuses_only_cursors_behind_it(rewritten: bool) {
    use prkdb_types::error::StorageError;
    let dir = tempfile::tempdir().unwrap();
    let cfg = || no_retention(compaction_cfg(dir.path(), 4 * 1024));
    let db = WalStorageAdapter::new_with_config(cfg()).unwrap();
    if rewritten {
        db.put(b"live", b"kept").await.unwrap();
    }
    for round in 0..5u32 {
        for k in 0..10u32 {
            db.put(format!("k{k}").as_bytes(), &[round as u8; 200])
                .await
                .unwrap();
        }
    }
    let behind_the_delete = 12; // a consumer that has applied the first 12 changes
    db.delete(b"k4").await.unwrap();
    let delete_lsn = db.max_offset();
    // Many segments of overwrites after the delete: compaction drops most of them.
    for round in 5..40u32 {
        for k in 0..10u32 {
            if k != 4 {
                db.put(format!("k{k}").as_bytes(), &[round as u8; 200])
                    .await
                    .unwrap();
            }
        }
    }
    let past_the_delete = delete_lsn + 3;
    for k in 0..30u32 {
        db.put(format!("tail{k}").as_bytes(), &[7u8; 200])
            .await
            .unwrap(); // seal the overwrites' segments
    }
    db.flush().await.unwrap();
    let before = db.get_changes_since(0).await.unwrap();
    let last_lsn = db.max_offset();
    // A consumer's state at cursor `c`: the original changes up to it.
    let state_at = |c: u64| {
        let upto: Vec<_> = before
            .iter()
            .filter(|ch| change_version(ch) <= c)
            .cloned()
            .collect();
        replay_changes(Default::default(), &upto)
    };
    assert_eq!(db.compaction_floor(), 0);
    let report = db.compact().await.unwrap();
    let (through, other) = if rewritten {
        (report.segments_rewritten, report.segments_removed)
    } else {
        (report.segments_removed, report.segments_rewritten)
    };
    assert!(through > 3 && other <= 1, "{report:?}");
    assert_eq!(
        db.compaction_floor(),
        delete_lsn,
        "the floor is the dropped delete"
    );
    let current = contents(&db).await;

    // Behind the dropped delete: refused, naming the floor.
    match db.get_changes_since(behind_the_delete).await {
        Err(StorageError::CompactedCursor { cursor, floor }) => {
            assert_eq!((cursor, floor), (behind_the_delete, delete_lsn));
        }
        other => panic!("a cursor behind a dropped delete must be refused, got {other:?}"),
    }
    // Past it, however many compacted segments behind: served, and converges.
    for cursor in [delete_lsn, past_the_delete, past_the_delete + 100] {
        let tail = db
            .get_changes_since(cursor)
            .await
            .unwrap_or_else(|e| panic!("cursor {cursor}: {e}"));
        assert!(tail.iter().all(|c| change_version(c) > cursor));
        assert_eq!(
            replay_changes(state_at(cursor), &tail),
            current,
            "cursor {cursor}: the stream must converge on the current state"
        );
    }
    let skipped = before
        .iter()
        .filter(|c| change_version(c) > past_the_delete)
        .count();
    assert!(
        db.get_changes_since(past_the_delete).await.unwrap().len() < skipped,
        "the served range really was compacted"
    );

    // From 0: the compacted stream rebuilds the current state from nothing.
    let after = db.get_changes_since(0).await.unwrap();
    assert!(after.len() < before.len());
    for change in &after {
        assert!(
            before.contains(change),
            "{change:?} was not in the log before"
        );
    }
    assert_eq!(replay_changes(Default::default(), &after), current);

    drop(db);
    let db = WalStorageAdapter::new_with_config(cfg()).unwrap();
    assert_eq!(db.compaction_floor(), delete_lsn, "the floor is durable");
    assert!(matches!(
        db.get_changes_since(behind_the_delete).await,
        Err(StorageError::CompactedCursor { .. })
    ));
    assert_eq!(
        db.max_offset(),
        last_lsn,
        "compaction never moves the log's end"
    );
    db.put(b"next", b"n").await.unwrap();
    let next = db.get_changes_since(last_lsn).await.unwrap();
    assert_eq!(next.len(), 1);
    assert_eq!(
        change_version(&next[0]),
        last_lsn + 1,
        "LSNs are never reused"
    );
}

/// A delete within the tombstone retention survives compaction (and stays in the change
/// stream); the puts it deleted are still dropped.
#[tokio::test(flavor = "multi_thread")]
async fn a_delete_within_the_retention_survives_compaction() {
    let _workload = WORKLOADS.read().await;
    use prkdb::storage::config::StorageConfig;
    use prkdb::storage::CompactionConfig;
    use prkdb_types::replication::Change;
    let dir = tempfile::tempdir().unwrap();
    let config = || StorageConfig {
        wal: compaction_cfg(dir.path(), 4 * 1024),
        compaction: CompactionConfig {
            tombstone_retention_lsns: 1_000,
            ..CompactionConfig::default()
        },
        ..StorageConfig::new(dir.path().to_path_buf())
    };
    let db = WalStorageAdapter::new_with_config(config()).unwrap();
    for round in 0..10u32 {
        db.put(b"gone", &[round as u8; 200]).await.unwrap();
        db.put(b"kept", &[round as u8; 200]).await.unwrap();
    }
    db.delete(b"gone").await.unwrap();
    for i in 0..40u32 {
        db.put(format!("f{}", i % 5).as_bytes(), &[1u8; 200])
            .await
            .unwrap();
    }
    let report = db.compact().await.unwrap();
    assert!(report.segments_rewritten > 0, "{report:?}");
    let changes = db.get_changes_since(0).await.unwrap();
    let mentions = |key: &[u8]| {
        changes
            .iter()
            .filter(|c| match c {
                Change::Put { key: k, .. } | Change::Delete { key: k, .. } => k == key,
            })
            .count()
    };
    assert!(
        changes
            .iter()
            .any(|c| matches!(c, Change::Delete { key, .. } if key == b"gone")),
        "the delete is retained"
    );
    assert_eq!(
        mentions(b"gone"),
        1,
        "the deleted puts are dropped, the delete kept"
    );
    assert_eq!(mentions(b"kept"), 1);
    // Nothing dropped a delete, so no cursor is refused, however far behind.
    assert_eq!(db.compaction_floor(), 0);
    let tail = db
        .get_changes_since(1)
        .await
        .expect("no delete was dropped");
    assert!(tail
        .iter()
        .any(|c| matches!(c, Change::Delete { key, .. } if key == b"gone")));
    drop(db);
    let db = WalStorageAdapter::new_with_config(config()).unwrap();
    assert_eq!(db.get(b"gone").await.unwrap(), None);
}

/// A `save_checkpoint` while a compaction run is in progress fails at once, naming why,
/// instead of waiting for the run.
#[tokio::test(flavor = "multi_thread")]
async fn a_checkpoint_during_a_compaction_run_fails_fast() {
    let _workload = WORKLOADS.read().await;
    use prkdb::storage::compaction::CompactionStep;
    let dir = tempfile::tempdir().unwrap();
    let db = WalStorageAdapter::new(compaction_cfg(dir.path(), 4 * 1024)).unwrap();
    for round in 0..10u32 {
        for k in 0..20u32 {
            db.put(format!("k{k}").as_bytes(), &[round as u8; 100])
                .await
                .unwrap();
        }
    }
    let other = db.clone();
    let seen = std::sync::Arc::new(std::sync::Mutex::new(None));
    let record = seen.clone();
    db.compact_with_hook(move |step| {
        if matches!(step, CompactionStep::LogSynced) && record.lock().unwrap().is_none() {
            let started = std::time::Instant::now();
            let outcome = other.save_checkpoint();
            *record.lock().unwrap() = Some((outcome, started.elapsed()));
        }
        Ok(())
    })
    .await
    .unwrap();
    let (outcome, took) = seen.lock().unwrap().take().expect("the hook ran");
    let err = outcome.expect_err("refused while the run is in progress");
    assert!(
        err.to_string().contains("compaction run is in progress"),
        "{err}"
    );
    assert!(took < std::time::Duration::from_secs(1), "{took:?}");
    db.save_checkpoint()
        .expect("allowed again once the run is over");
}

#[path = "helpers/close_trace.rs"]
mod close_trace;

/// The time reported outside syncs leaves out each sync once, whatever file it is on,
/// from the start to the return, and nothing else.
#[test]
fn time_outside_syncs_excludes_only_syncs_and_counts_overlaps_once() {
    let _workload = crate::WORKLOADS.blocking_read();
    let ms = std::time::Duration::from_millis;
    let origin = std::time::Instant::now();
    let trace = close_trace::CloseTrace::default();
    for (operation, start, end) in [
        ("other sync", 130, 150),
        ("WAL sync", 110, 120),
        ("directory sync", 140, 160),
        ("directory sync", 142, 145),
        ("state rename", 165, 170),
        ("scratch removal", 170, 180),
        // Running at the start and at the return, and outside both.
        ("WAL sync", 90, 105),
        ("directory sync", 195, 245),
        ("WAL sync", 10, 20),
        ("WAL sync", 300, 310),
    ] {
        trace.add(operation, origin + ms(start), origin + ms(end), true);
    }
    let outside = |from, to| trace.outside_syncs(origin + ms(from), origin + ms(to));
    assert_eq!(outside(100, 200), ms(100 - 5 - 10 - 30 - 5));
    assert_eq!(outside(100, 103), ms(0));
    assert_eq!(outside(165, 180), ms(15));
}

/// Dropping the last handle while a background compaction is running stops it within a
/// frame and releases the directory: a reopen right after the drop succeeds (no
/// `Locked`), and the unfinished rewrite is gone.
#[tokio::test(flavor = "multi_thread")]
async fn dropping_the_adapter_stops_a_background_run_and_frees_the_directory() {
    let _workload = WORKLOADS.write().await;
    use prkdb::storage::config::StorageConfig;
    use prkdb::storage::CompactionConfig;
    use std::time::{Duration, Instant};
    let dir = tempfile::tempdir().unwrap();
    let config = || StorageConfig {
        wal: compaction_cfg(dir.path(), 256 * 1024),
        compaction: CompactionConfig {
            min_wal_size_bytes: 1,
            min_interval: Duration::from_millis(20),
            min_dead_ratio: 0.1,
            // Slow enough that the run is still going when the adapter drops.
            max_bytes_per_sec: Some(256 * 1024),
            ..CompactionConfig::default()
        },
        ..StorageConfig::new(dir.path().to_path_buf())
    };
    let trace = Arc::new(close_trace::CloseTrace::default());
    let db = WalStorageAdapter::open_with_vfs(config(), trace.clone()).unwrap();
    // Live in the oldest segment, so the run has to rewrite it. A dead one is released
    // without a rewrite, too quickly to be interrupted reliably.
    db.put(b"live", b"kept").await.unwrap();
    for round in 0..16u32 {
        db.put_batch(
            (0..200u32)
                .map(|k| (format!("k{k}").into_bytes(), vec![round as u8; 300]))
                .collect(),
        )
        .await
        .unwrap();
    }
    let expected = contents(&db).await;
    let rewriting = || {
        std::fs::read_dir(dir.path()).unwrap().any(|e| {
            e.unwrap()
                .file_name()
                .to_str()
                .is_some_and(|n| n.ends_with(".wal.compact"))
        })
    };
    let deadline = Instant::now() + Duration::from_secs(20);
    while !rewriting() {
        assert!(Instant::now() < deadline, "no background run started");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let kernel_before = close_trace::kernel_io();
    let started = Instant::now();
    drop(db);
    let returned = Instant::now();
    let dropped_in = returned.duration_since(started);
    let reopened = WalStorageAdapter::new_with_config(config());
    // After the reopen, which must directly follow the drop.
    let kernel_after = close_trace::kernel_io();
    let spans = trace.report(started);
    println!(
        "Shutdown cleanup (operation, offset, duration) {:?}",
        trace.cleanup(started, returned)
    );
    #[cfg(feature = "chaos")]
    let timeline = trace.timeline(started, returned);
    #[cfg(feature = "chaos")]
    println!("Shutdown timeline {timeline:?}");
    println!("Kernel I/O before drop: {kernel_before}");
    println!("Kernel I/O after drop and reopen: {kernel_after}");
    let outside = trace.outside_syncs(started, returned);
    println!("drop during a background run returned in {dropped_in:?}, {outside:?} of it outside syncs, I/O (operation, offset, duration, success) {spans:?}");
    assert!(dropped_in < Duration::from_millis(200), "{dropped_in:?}");
    // The clean-close marker must follow the active segment sync. The
    // final rename is durable only after syncing its containing directory.
    let barriers: Vec<_> = spans
        .iter()
        .map(|&(operation, _, _, ok)| {
            assert!(ok, "shutdown I/O failed {spans:?}");
            operation
        })
        .collect();
    assert!(
        barriers.ends_with(&["WAL sync", "state sync", "state rename", "directory sync"]),
        "{spans:?}"
    );
    #[cfg(feature = "chaos")]
    close_trace::validate(&timeline).expect("incomplete shutdown trace");
    let db = reopened.expect("reopen right after the drop");
    assert!(!rewriting(), "the unfinished rewrite was removed");
    assert_eq!(contents(&db).await, expected);
}

/// Compacting twice with nothing new to drop rewrites nothing the second time.
#[tokio::test(flavor = "multi_thread")]
async fn a_second_compaction_with_nothing_dead_changes_nothing() {
    let _workload = WORKLOADS.read().await;
    let dir = tempfile::tempdir().unwrap();
    let db = WalStorageAdapter::new(compaction_cfg(dir.path(), 4 * 1024)).unwrap();
    for round in 0..10u32 {
        for k in 0..20u32 {
            db.put(format!("k{k}").as_bytes(), &[round as u8; 100])
                .await
                .unwrap();
        }
    }
    let first = db.compact().await.unwrap();
    assert!(first.segments_removed > 0, "{first:?}");
    let second = db.compact().await.unwrap();
    assert_eq!(second.segments_rewritten, 0, "{second:?}");
    assert_eq!(second.segments_removed, 0, "{second:?}");
    assert_eq!(second.bytes_before, second.bytes_after, "{second:?}");
}

/// The background task (Task 2.15's trigger) compacts once the log is big enough and dead
/// enough, without anyone calling `compact`.
#[tokio::test(flavor = "multi_thread")]
async fn the_background_task_compacts_when_the_thresholds_are_met() {
    let _workload = WORKLOADS.read().await;
    use prkdb::storage::config::StorageConfig;
    use prkdb::storage::CompactionConfig;
    use std::time::{Duration, Instant};
    let dir = tempfile::tempdir().unwrap();
    let config = StorageConfig {
        wal: compaction_cfg(dir.path(), 4 * 1024),
        compaction: CompactionConfig {
            min_wal_size_bytes: 64 * 1024,
            min_interval: Duration::from_millis(50),
            min_dead_ratio: 0.5,
            ..CompactionConfig::default()
        },
        ..StorageConfig::new(dir.path().to_path_buf())
    };
    let db = WalStorageAdapter::new_with_config(config).unwrap();
    for round in 0..40u32 {
        for k in 0..10u32 {
            db.put(format!("k{k}").as_bytes(), &[round as u8; 200])
                .await
                .unwrap();
        }
    }
    db.flush().await.unwrap();
    // A run may start while the loop above is still writing, so the signal is what a run
    // leaves behind, not a before/after count: the fresh checkpoint it writes (nothing
    // else here writes one), and a log far smaller than what was written.
    let written = 40 * 10 * (17 + 200);
    let checkpoint_written = || {
        std::fs::read_dir(dir.path().join("checkpoints"))
            .map(|d| d.count() > 0)
            .unwrap_or(false)
    };
    let deadline = Instant::now() + Duration::from_secs(20);
    while !checkpoint_written() {
        assert!(
            Instant::now() < deadline,
            "the background task never compacted ({} segments)",
            segment_files(dir.path())
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let on_disk: u64 = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|x| x == "wal"))
        .map(|p| std::fs::metadata(p).unwrap().len())
        .sum();
    assert!(
        on_disk * 2 < written,
        "{on_disk} bytes left of {written} written"
    );
    for k in 0..10u32 {
        assert_eq!(
            db.get(format!("k{k}").as_bytes()).await.unwrap(),
            Some(vec![39u8; 200])
        );
    }
}

/// Below its thresholds the background task leaves the log alone.
#[tokio::test(flavor = "multi_thread")]
async fn the_background_task_waits_for_its_thresholds() {
    let _workload = WORKLOADS.read().await;
    use prkdb::storage::config::StorageConfig;
    use prkdb::storage::CompactionConfig;
    use std::time::Duration;
    let dir = tempfile::tempdir().unwrap();
    let config = StorageConfig {
        wal: compaction_cfg(dir.path(), 4 * 1024),
        compaction: CompactionConfig {
            min_wal_size_bytes: 64 * 1024,
            min_interval: Duration::from_millis(20),
            min_dead_ratio: 0.5,
            ..CompactionConfig::default()
        },
        ..StorageConfig::new(dir.path().to_path_buf())
    };
    let db = WalStorageAdapter::new_with_config(config).unwrap();
    // Plenty of bytes, nothing dead: every key written once.
    for k in 0..400u32 {
        db.put(format!("k{k}").as_bytes(), &[1u8; 200])
            .await
            .unwrap();
    }
    let before = segment_files(dir.path());
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(segment_files(dir.path()), before);
    assert!(
        std::fs::read_dir(dir.path().join("checkpoints")).is_err(),
        "no run happened, so no checkpoint was written"
    );
}

/// Writers are not stalled by compaction: it runs off the WAL writer thread and asks the
/// writer for at most one sync per rewritten segment. Measures put latency with and
/// without compaction running alongside, in both modes, and the space a run reclaims
/// (printed; run with `--no-capture` to see the numbers). The bound is loose on purpose
/// (debug build, shared CI machines): it catches a compaction that holds up the writer
/// for the length of a run, not a few percent.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn compaction_does_not_stall_writers() {
    let _workload = WORKLOADS.write().await;
    use prkdb_core::wal::SyncMode;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    fn summary(mut lat: Vec<Duration>) -> (Duration, Duration, Duration) {
        lat.sort_unstable();
        let at = |q: f64| lat[((lat.len() - 1) as f64 * q) as usize];
        (at(0.5), at(0.99), *lat.last().unwrap())
    }
    async fn timed_puts(db: &WalStorageAdapter, n: u32, tag: u8) -> Vec<Duration> {
        let mut lat = Vec::with_capacity(n as usize);
        for i in 0..n {
            let start = Instant::now();
            db.put(format!("w{}", i % 500).as_bytes(), &[tag; 256])
                .await
                .unwrap();
            lat.push(start.elapsed());
        }
        lat
    }

    for mode in [SyncMode::Fast, SyncMode::Durable] {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(
            WalStorageAdapter::new(prkdb_core::wal::WalConfig {
                sync_mode: mode,
                ..compaction_cfg(dir.path(), 64 * 1024)
            })
            .unwrap(),
        );
        // Mostly dead data across many sealed segments: 40 overwrites of 500 keys.
        for round in 0..40u32 {
            if round == 20 {
                // Never overwritten, so the first run always has both kinds of work:
                // dead segments to release before it, and segments to rewrite from it on.
                db.put(b"live", b"kept").await.unwrap();
            }
            db.put_batch(
                (0..500u32)
                    .map(|k| (format!("w{k}").into_bytes(), vec![round as u8; 256]))
                    .collect(),
            )
            .await
            .unwrap();
        }
        db.flush().await.unwrap();
        let n = if mode == SyncMode::Fast { 3000 } else { 600 };
        let baseline = summary(timed_puts(&db, n, 1).await);

        let busy = Arc::new(AtomicBool::new(true));
        let compactor = {
            let (db, busy) = (db.clone(), busy.clone());
            tokio::spawn(async move {
                let mut runs = Vec::new();
                while busy.load(Ordering::Acquire) {
                    runs.push(db.compact().await.unwrap());
                }
                runs
            })
        };
        let during = summary(timed_puts(&db, n, 2).await);
        busy.store(false, Ordering::Release);
        let runs = compactor.await.unwrap();
        let first = &runs[0];
        println!(
            "{mode:?}: put latency p50/p99/max without compaction {:?}/{:?}/{:?}, during \
             {} compaction runs {:?}/{:?}/{:?}; first run reclaimed {} of {} bytes \
             ({} segments rewritten, {} removed, {} log syncs, longest index update {:?})",
            baseline.0,
            baseline.1,
            baseline.2,
            runs.len(),
            during.0,
            during.1,
            during.2,
            first.bytes_before - first.bytes_after,
            first.bytes_before,
            first.segments_rewritten,
            first.segments_removed,
            first.log_syncs,
            runs.iter().map(|r| r.longest_index_update).max().unwrap(),
        );
        assert!(first.segments_rewritten > 0, "{first:?}");
        assert!(first.segments_removed > 0, "{first:?}");
        assert!(
            first.bytes_after * 4 < first.bytes_before,
            "most of 40 overwrites is reclaimable: {first:?}"
        );
        assert!(
            during.1 <= baseline.1 * 20 + Duration::from_millis(50),
            "{mode:?}: p99 put latency went from {:?} to {:?} while compacting",
            baseline.1,
            during.1
        );
    }
}

/// The index update after a segment swap (moving the segment's live keys to their new
/// offsets) grows with the number of live keys, so it runs outside the WAL's segment table
/// lock: a segment roll on the writer thread never waits for it. Measured against live
/// keys for the review record (`--no-capture`); the bound only catches an update doing far
/// more than a map update per key.
#[tokio::test(flavor = "multi_thread")]
async fn the_index_update_after_a_swap_does_not_hold_up_writers() {
    let _workload = WORKLOADS.read().await;
    use std::time::Duration;
    for (segment_bytes, keys) in [(64 * 1024, 500u32), (1 << 20, 8_000), (4 << 20, 32_000)] {
        let dir = tempfile::tempdir().unwrap();
        let db = WalStorageAdapter::new(compaction_cfg(dir.path(), segment_bytes)).unwrap();
        // One live put per key in the first segments, plus one dead frame per segment so
        // each is rewritten (every live key relocated).
        for chunk in (0..keys).collect::<Vec<_>>().chunks(256) {
            db.put_batch(
                chunk
                    .iter()
                    .map(|k| (format!("key{k:08}").into_bytes(), vec![1u8; 100]))
                    .collect(),
            )
            .await
            .unwrap();
            db.put(b"churn", &[0u8; 100]).await.unwrap();
        }
        for i in 0..(segment_bytes / 1024) {
            db.put(format!("seal{}", i % 7).as_bytes(), &[2u8; 1000])
                .await
                .unwrap();
        }
        let report = db.compact().await.unwrap();
        println!(
            "segment {} KiB, {keys} live keys: {} segments rewritten, longest index update \
             {:?}",
            segment_bytes / 1024,
            report.segments_rewritten,
            report.longest_index_update
        );
        assert!(report.segments_rewritten > 0, "{report:?}");
        assert!(
            report.longest_index_update < Duration::from_secs(5),
            "{report:?}"
        );
    }
}

/// A stop request during the rename phase of a multi-segment batch: the run keeps the
/// segments it already renamed, deletes the rewrites it has not, and returns at once; the
/// directory reopens to the same contents.
#[tokio::test(flavor = "multi_thread")]
async fn a_stop_during_the_renames_keeps_the_renamed_prefix() {
    let _workload = WORKLOADS.write().await;
    use prkdb::storage::compaction::CompactionStep;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Instant;
    let dir = tempfile::tempdir().unwrap();
    let cfg = || compaction_cfg(dir.path(), 4 * 1024);
    let trace = Arc::new(close_trace::CloseTrace::default());
    let config = prkdb::storage::config::StorageConfig {
        wal: cfg(),
        ..Default::default()
    };
    let db = WalStorageAdapter::open_with_vfs(config, trace.clone()).unwrap();
    // One live record in the oldest segment, so that every segment needs a rewrite.
    db.put(b"live", b"kept").await.unwrap();
    for round in 0..20u32 {
        for k in 0..20u32 {
            db.put(format!("k{k}").as_bytes(), &[round as u8; 150])
                .await
                .unwrap();
        }
    }
    db.flush().await.unwrap();
    let expected = contents(&db).await;
    let stop = Arc::new(AtomicBool::new(false));
    let stopped_at = Arc::new(Mutex::new(None));
    let (flag, at) = (stop.clone(), stopped_at.clone());
    // The blocking closure owns the hook. Its capture drops after compact_inner
    // returns, before Tokio hands the result back to this task.
    let released = Arc::new(std::sync::OnceLock::new());
    let guard = close_trace::HookRelease(released.clone());
    let mut written = 0;
    let report = db
        .compact_with_hook_until(
            move |step| {
                let _keep = &guard;
                if matches!(step, CompactionStep::CompactFileWritten { .. }) {
                    written += 1;
                }
                if matches!(step, CompactionStep::SegmentReplaced { .. })
                    && !flag.swap(true, Ordering::AcqRel)
                {
                    *at.lock().unwrap() = Some((Instant::now(), written));
                }
                Ok(())
            },
            stop,
        )
        .await
        .unwrap();
    let (started, written) = stopped_at.lock().unwrap().expect("a segment was replaced");
    let took = started.elapsed();
    trace.check_stop(
        started,
        took,
        *released.get().expect("blocking hook released"),
        written,
    );
    assert!(report.stopped_early, "{report:?}");
    assert_eq!(
        report.segments_rewritten, 1,
        "only the renamed prefix: {report:?}"
    );
    assert!(took < std::time::Duration::from_millis(200), "{took:?}");
    let leftovers: Vec<_> = std::fs::read_dir(dir.path())
        .unwrap()
        .filter_map(|e| e.unwrap().file_name().into_string().ok())
        .filter(|n| n.ends_with(".wal.compact"))
        .collect();
    assert!(
        leftovers.is_empty(),
        "unrenamed rewrites were deleted: {leftovers:?}"
    );
    assert_eq!(contents(&db).await, expected);
    drop(db);
    let db = WalStorageAdapter::new(cfg()).unwrap();
    assert_eq!(contents(&db).await, expected);
    // A later run finishes the job.
    assert!(db.compact().await.unwrap().segments_rewritten > 0);
    assert_eq!(contents(&db).await, expected);
}

#[tokio::test(flavor = "multi_thread")]
async fn compaction_keeps_live_outbox_entries() {
    let _workload = WORKLOADS.read().await;
    use prkdb_core::wal::WalConfig;
    let dir = tempfile::tempdir().unwrap();
    let config = || {
        no_retention(WalConfig {
            log_dir: dir.path().to_path_buf(),
            segment_bytes: 8192,
            ..WalConfig::test_config()
        })
    };
    let db = WalStorageAdapter::new_with_config(config()).unwrap();
    let mut expected = HashMap::new();
    for i in 0..20u8 {
        let id = format!("event{i}");
        db.put_with_outbox(b"same", &[i], &id, &[i; 512])
            .await
            .unwrap();
        if i % 2 == 1 {
            expected.insert(id, vec![i; 512]);
        }
    }
    for i in 0..64u8 {
        db.put(b"other", &[i; 512]).await.unwrap();
    }
    for i in (0..20).step_by(2) {
        db.outbox_remove(&format!("event{i}")).await.unwrap();
    }
    for i in 0..64u8 {
        db.put(b"other", &[i; 512]).await.unwrap();
    }
    db.flush().await.unwrap();
    let report = db.compact().await.unwrap();
    assert!(report.segments_rewritten > 0);
    assert_eq!(db.compaction_floor(), 0);

    assert_eq!(
        db.outbox_list()
            .await
            .unwrap()
            .into_iter()
            .collect::<HashMap<_, _>>(),
        expected
    );
    drop(db);
    let db = WalStorageAdapter::new_with_config(config()).unwrap();
    assert_eq!(
        db.outbox_list()
            .await
            .unwrap()
            .into_iter()
            .collect::<HashMap<_, _>>(),
        expected
    );
}

/// EVT-01 x compaction: event ids are stable. Removing (consuming) some events of a
/// multi-event frame and compacting must not renumber the survivors, before or after reopen.
#[tokio::test(flavor = "multi_thread")]
async fn event_ids_survive_compaction_and_reopen() {
    let _workload = WORKLOADS.read().await;
    use prkdb_core::wal::{SyncMode, WalConfig};
    let dir = tempfile::tempdir().unwrap();
    let cfg = || WalConfig {
        log_dir: dir.path().to_path_buf(),
        segment_bytes: 8 * 1024,
        sync_mode: SyncMode::Fast,
        ..WalConfig::test_config()
    };
    let db = WalStorageAdapter::new(cfg()).unwrap();
    for i in 0..40u32 {
        db.event_append("s:0", &i.to_le_bytes()).await.unwrap();
        db.put(format!("k{}", i % 4).as_bytes(), &[0u8; 512])
            .await
            .unwrap(); // dead weight, seals segments
    }
    let mut before = db.outbox_list().await.unwrap();
    before.sort();
    assert_eq!(before.len(), 40);
    for (id, _) in before.iter().step_by(2) {
        db.outbox_remove(id).await.unwrap(); // consume every other event
    }
    let mut kept = db.outbox_list().await.unwrap();
    kept.sort();
    assert_eq!(kept.len(), 20);
    for _ in 0..16 {
        db.put(b"filler", &[1u8; 512]).await.unwrap(); // seal the segment holding the removes
    }
    db.flush().await.unwrap();
    let report = db.compact().await.unwrap();
    assert!(report.segments_rewritten > 0, "{report:?}");
    let mut after = db.outbox_list().await.unwrap();
    after.sort();
    assert_eq!(after, kept, "ids or payloads changed by compaction");
    drop(db);
    let mut reopened = WalStorageAdapter::open_async(cfg())
        .await
        .unwrap()
        .outbox_list()
        .await
        .unwrap();
    reopened.sort();
    assert_eq!(
        reopened, kept,
        "ids or payloads changed by compaction + reopen"
    );
}

/// Hold the compactor at a known rewrite boundary. A concurrent put must
/// finish before the compactor is allowed to publish that rewrite.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn parked_rewrite_allows_a_durable_put_and_preserves_it_on_reopen() {
    let _workload = WORKLOADS.read().await;
    use prkdb::storage::compaction::CompactionStep;
    use prkdb_core::wal::SyncMode;
    use std::time::Duration;
    let dir = tempfile::tempdir().unwrap();
    let config = || prkdb_core::wal::WalConfig {
        sync_mode: SyncMode::Durable,
        ..compaction_cfg(dir.path(), 4096)
    };
    let db = Arc::new(WalStorageAdapter::new(config()).unwrap());
    for round in 0..4 {
        for id in 0..8 {
            db.put(&[id], &[round; 512]).await.unwrap();
        }
    }
    let (entered, parked) = tokio::sync::oneshot::channel();
    let (resume, resumed) = std::sync::mpsc::channel();
    let other = db.clone();
    let task = tokio::spawn(async move {
        let mut entered = Some(entered);
        other
            .compact_with_hook(move |step| {
                if matches!(step, CompactionStep::CompactFileWritten { .. }) {
                    if let Some(notify) = entered.take() {
                        notify.send(()).map_err(|_| "writer gone".to_owned())?;
                        resumed.recv().map_err(|_| "writer cancelled".to_owned())?;
                    }
                }
                Ok(())
            })
            .await
    });
    parked.await.expect("expected a sealed segment rewrite");
    let write = tokio::time::timeout(Duration::from_secs(1), db.put(&[1], b"new")).await;
    resume.send(()).unwrap();
    let report = task.await.unwrap().unwrap();
    write
        .expect("write waited for the parked compactor")
        .unwrap();
    assert!(report.segments_rewritten > 0);
    assert_eq!(db.get(&[1]).await.unwrap().as_deref(), Some(&b"new"[..]));
    drop(db);
    let db = WalStorageAdapter::new(config()).unwrap();
    assert_eq!(db.get(&[1]).await.unwrap().as_deref(), Some(&b"new"[..]));
}

async fn check_failed_replacement(
    fault: close_trace::ReplacementFault,
    reason: &str,
    renamed: usize,
) {
    use prkdb::storage::compaction::CompactionStep;
    use std::sync::atomic::{AtomicUsize, Ordering};
    let dir = tempfile::tempdir().unwrap();
    let cfg = || compaction_cfg(dir.path(), 4096);
    let trace = Arc::new(close_trace::CloseTrace::default());
    let db = WalStorageAdapter::open_with_vfs(
        prkdb::storage::config::StorageConfig {
            wal: cfg(),
            ..Default::default()
        },
        trace.clone(),
    )
    .unwrap();
    // The first rewrite elides a dead frame before a live outbox entry.
    // Reading the outbox bypasses the key cache and requires correct relocation.
    db.put(&[0], &[0; 512]).await.unwrap();
    db.put_with_outbox(b"stable", b"value", "kept", b"payload")
        .await
        .unwrap();
    let outbox = vec![("kept".to_string(), b"payload".to_vec())];
    for i in 0..96u8 {
        db.put(&[i % 8], &[i; 256]).await.unwrap();
    }
    db.flush().await.unwrap();
    let expected = contents(&db).await;
    let written = Arc::new(AtomicUsize::new(0));
    let counter = written.clone();
    trace.fail_next_replacement(fault);
    let started = std::time::Instant::now();
    let err = db
        .compact_with_hook(move |step| {
            if matches!(step, CompactionStep::CompactFileWritten { .. }) {
                counter.fetch_add(1, Ordering::Relaxed);
            }
            Ok(())
        })
        .await
        .unwrap_err();
    assert!(err.to_string().contains(reason), "{err}");
    let count = written.load(Ordering::Relaxed);
    assert!(count > 1);
    let leftovers: Vec<_> = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|ext| ext == "compact"))
        .collect();
    assert!(
        leftovers.is_empty(),
        "unremoved scratch files: {leftovers:?}"
    );
    let removals: Vec<_> = trace
        .report(started)
        .into_iter()
        .filter(|s| s.0 == "scratch removal")
        .collect();
    assert_eq!(removals.len(), count - renamed);
    assert!(removals.iter().all(|s| s.3));
    assert_eq!(contents(&db).await, expected);
    assert_eq!(db.outbox_list().await.unwrap(), outbox);
    drop(db);
    let db = WalStorageAdapter::new(cfg()).unwrap();
    assert_eq!(contents(&db).await, expected);
    assert_eq!(db.outbox_list().await.unwrap(), outbox);
}

#[tokio::test]
async fn failed_replacement_cleans_current_and_remaining_scratch_files() {
    let _workload = WORKLOADS.read().await;
    check_failed_replacement(
        close_trace::ReplacementFault::Rename,
        "injected segment rename failure",
        0,
    )
    .await;
}

#[tokio::test]
async fn failed_replacement_sync_keeps_the_installed_segment() {
    let _workload = WORKLOADS.read().await;
    check_failed_replacement(
        close_trace::ReplacementFault::AfterRename,
        "injected segment sync failure",
        1,
    )
    .await;
}

/// Releasing the dead segments at the front of the log costs one directory sync however
/// many there are. Each extra one competes with the writer's syncs on a journalling
/// filesystem, and a shutdown that arrives during the release waits for all of them.
#[tokio::test(flavor = "multi_thread")]
async fn releasing_dead_segments_costs_one_directory_sync() {
    let _workload = WORKLOADS.read().await;
    use prkdb::storage::compaction::CompactionStep;
    use std::sync::Mutex;
    use std::time::Instant;
    let dir = tempfile::tempdir().unwrap();
    let trace = Arc::new(close_trace::CloseTrace::default());
    let config = || prkdb::storage::config::StorageConfig {
        wal: compaction_cfg(dir.path(), 4096),
        ..Default::default()
    };
    let db = WalStorageAdapter::open_with_vfs(config(), trace.clone()).unwrap();
    for i in 0..96u8 {
        db.put(&[i % 8], &[i; 512]).await.unwrap();
    }
    db.flush().await.unwrap();
    let expected = contents(&db).await;
    let window = Arc::new(Mutex::new((None, None)));
    let seen = window.clone();
    let report = db
        .compact_with_hook(move |step| {
            match step {
                CompactionStep::LogStartRaised { .. } => {
                    seen.lock().unwrap().0 = Some(Instant::now());
                }
                CompactionStep::SegmentsRemoved => seen.lock().unwrap().1 = Some(Instant::now()),
                _ => {}
            }
            Ok(())
        })
        .await
        .unwrap();
    assert!(report.segments_removed > 4, "{report:?}");
    let (start, end) = *window.lock().unwrap();
    let (start, end) = (start.expect("log start raised"), end.expect("removed"));
    let syncs = trace
        .report(start)
        .into_iter()
        .filter(|s| s.0 == "directory sync" && s.1 <= end.duration_since(start))
        .count();
    assert_eq!(syncs, 1, "{report:?}");
    assert_eq!(contents(&db).await, expected);
    drop(db);
    let db = WalStorageAdapter::new_with_config(config()).unwrap();
    assert_eq!(contents(&db).await, expected);
}

/// The first pass sees one live key after a dead prefix. Supersede it after
/// releasing that prefix, before the second pass writes the replacement.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compaction_releases_a_newly_dead_prefix_unless_stopped() {
    let _workload = WORKLOADS.read().await;
    use prkdb::storage::compaction::CompactionStep;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    for stop_after_swap in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let config = || no_retention(compaction_cfg(dir.path(), 4096));
        let db = WalStorageAdapter::new_with_config(config()).unwrap();
        // Two frames per segment. Only the middle segment needs a rewrite,
        // so a stop after its rename reaches the final release check.
        for i in 0..5u8 {
            let key = if i == 2 { b"live" } else { b"dead" };
            db.put(key, &[i; 1500]).await.unwrap();
        }
        db.flush().await.unwrap();
        let releases = Arc::new(AtomicUsize::new(0));
        let observed = releases.clone();
        let stop = Arc::new(AtomicBool::new(false));
        let flag = stop.clone();
        let writer = db.clone();
        let report = db
            .compact_with_hook_until(
                move |step| {
                    match step {
                        CompactionStep::SegmentsRemoved
                            if observed.fetch_add(1, Ordering::SeqCst) == 0 =>
                        {
                            tokio::runtime::Handle::current()
                                .block_on(writer.put(b"live", b"new"))
                                .unwrap();
                        }
                        CompactionStep::SegmentReplaced { .. } if stop_after_swap => {
                            flag.store(true, Ordering::Release);
                        }
                        _ => {}
                    }
                    Ok(())
                },
                stop,
            )
            .await
            .unwrap();
        assert_eq!(report.segments_rewritten, 1);
        assert_eq!(
            releases.load(Ordering::SeqCst),
            if stop_after_swap { 1 } else { 2 }
        );
        db.flush().await.unwrap();
        drop(db);
        let reopened = WalStorageAdapter::new_with_config(config()).unwrap();
        assert_eq!(
            reopened.get(b"live").await.unwrap().as_deref(),
            Some(&b"new"[..])
        );
        assert_eq!(reopened.get(b"dead").await.unwrap(), Some(vec![4; 1500]));
    }
}
