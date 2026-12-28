//! No clock or performance assertions. Each reader is a new OS thread.
use papaya::{Guard, HashMap};
use prkdb::storage::WalStorageAdapter;
use prkdb_core::wal::{SyncMode, WalConfig};
use prkdb_types::storage::StorageAdapter;
use std::{
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    thread,
};

struct Witness(Arc<AtomicUsize>);
impl Drop for Witness {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

// Keep the reader pinned until deletion, then require reclamation at teardown.
fn check_reclamation() {
    let drops = Arc::new(AtomicUsize::new(0));
    let map = HashMap::new();
    map.pin().insert(1, Witness(drops.clone()));
    let barrier = std::sync::Barrier::new(2);
    thread::scope(|scope| {
        scope.spawn(|| {
            let guard = map.pin();
            let held = guard.get(&1).unwrap();
            barrier.wait();
            barrier.wait();
            assert_eq!(held.0.load(Ordering::SeqCst), 0);
        });
        barrier.wait();
        assert!(map.pin().remove(&1).is_some());
        barrier.wait();
    });
    drop(map);
    assert_eq!(drops.load(Ordering::SeqCst), 1);
}

#[inline(never)]
fn first_pin(map: &HashMap<u64, u64>) -> usize {
    let guard = map.guard();
    assert_eq!(map.get(&1, &guard), Some(&42));
    guard.thread_id()
}
#[inline(never)]
fn repeat_pin(map: &HashMap<u64, u64>) -> usize {
    let guard = map.guard();
    assert_eq!(map.get(&1, &guard), Some(&42));
    guard.thread_id()
}
#[inline(never)]
fn first_hit(db: &WalStorageAdapter, rt: &tokio::runtime::Runtime, key: &[u8]) -> Vec<u8> {
    rt.block_on(db.get(key)).unwrap().unwrap()
}
#[inline(never)]
fn repeat_hit(db: &WalStorageAdapter, rt: &tokio::runtime::Runtime, key: &[u8]) -> Vec<u8> {
    rt.block_on(db.get(key)).unwrap().unwrap()
}
fn run() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let cfg = WalConfig {
        log_dir: dir.path().to_owned(),
        ..WalConfig::test_config()
    };
    assert_eq!(cfg.sync_mode, SyncMode::Durable);
    let db = rt.block_on(async { WalStorageAdapter::new(cfg).unwrap() });
    let map = HashMap::new();
    map.pin().insert(1, 42);
    for i in 0..8u8 {
        let key = [b'k', i];
        let value = vec![i; 1024];
        rt.block_on(db.put(&key, &value)).unwrap();
        let before = db.metrics();
        thread::scope(|s| {
            s.spawn(|| {
                // Do not touch the diagnostic map on the WAL reader.
                assert_eq!(first_hit(&db, &rt, &key), value);
                assert_eq!(repeat_hit(&db, &rt, &key), value);
            })
            .join()
            .unwrap();
            s.spawn(|| {
                let id = first_pin(&map);
                assert_eq!(id, repeat_pin(&map));
            })
            .join()
            .unwrap();
        });
        let after = db.metrics();
        assert_eq!(after.cache_hits - before.cache_hits, 2);
        assert_eq!(after.cache_misses, before.cache_misses);
    }
    drop(db);
    check_reclamation();
}
fn main() {
    run();
    println!("8 fresh WAL readers, 16 verified hits, 8 independent registration controls, reclamation verified");
}
#[test]
fn detects_retention_until_guard_release() {
    check_reclamation();
}
#[test]
fn first_and_repeated_reads_use_distinct_workers_from_the_writer() {
    run();
}
