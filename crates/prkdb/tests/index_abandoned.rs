//! KEY-02: a write whose Tokio runtime shuts down before its outcome is known. Storage may
//! outlive that runtime and still land it, so its unique claims must stay until a storage
//! barrier has settled it, and must then end: writers and queries on another runtime go on.

use prkdb::indexed_storage::IndexedStorage;
use prkdb::storage::{InMemoryAdapter, WalStorageAdapter};
use prkdb::PrkDb;
use prkdb_core::wal::WalConfig;
use prkdb_macros::Collection;
use prkdb_types::error::StorageError;
use prkdb_types::storage::{StorageAdapter, WriteAck, WriteOp};
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::runtime::Runtime;
use tokio::sync::Semaphore;

#[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
struct Login {
    #[id]
    id: u64,
    #[index(unique)]
    name: String,
    #[index]
    team: u32,
}

fn login(id: u64, name: &str) -> Login {
    Login {
        id,
        name: name.into(),
        team: 1,
    }
}

/// Where the armed write stops.
#[derive(Clone, Copy, PartialEq, Debug)]
enum Stop {
    /// Inside `submit_batch`, nothing accepted.
    BeforeSubmit,
    /// Accepted, unacknowledged, not applied yet: it lands in `barrier`, or never.
    Accepted { lands: bool },
    /// Applied, unacknowledged.
    Applied,
    /// Its acknowledgement fails; the settlement then waits in `barrier`.
    Failed { lands: bool },
}

/// Stops the write submitted while `stop` is set, and holds `barrier` until released.
#[derive(Clone)]
struct Stopping(Arc<State>);

struct State {
    inner: InMemoryAdapter,
    stop: Mutex<Option<Stop>>,
    stopped: Semaphore,
    late: Mutex<Option<Vec<WriteOp>>>,
    in_barrier: Semaphore,
    settle: Semaphore,
    fail_barrier: AtomicBool,
}

impl std::ops::Deref for Stopping {
    type Target = State;
    fn deref(&self) -> &State {
        &self.0
    }
}

impl Stopping {
    fn new() -> Self {
        Self(Arc::new(State {
            inner: InMemoryAdapter::new(),
            stop: Mutex::new(None),
            stopped: Semaphore::new(0),
            late: Mutex::new(None),
            in_barrier: Semaphore::new(0),
            settle: Semaphore::new(0),
            fail_barrier: AtomicBool::new(false),
        }))
    }
}

#[async_trait::async_trait]
impl StorageAdapter for Stopping {
    async fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, StorageError> {
        self.inner.get(key).await
    }
    async fn put(&self, key: &[u8], value: &[u8]) -> Result<(), StorageError> {
        self.inner.put(key, value).await
    }
    async fn delete(&self, key: &[u8]) -> Result<(), StorageError> {
        self.inner.delete(key).await
    }
    async fn scan_prefix(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>, StorageError> {
        self.inner.scan_prefix(prefix).await
    }
    fn allocation_lock(&self) -> Option<Arc<tokio::sync::Mutex<()>>> {
        self.inner.allocation_lock()
    }
    fn atomic_batches(&self) -> bool {
        true
    }
    async fn submit_batch(&self, ops: Vec<WriteOp>) -> Result<WriteAck, StorageError> {
        let stop = self.stop.lock().unwrap().take();
        let Some(stop) = stop else {
            return self.inner.submit_batch(ops).await;
        };
        match stop {
            Stop::BeforeSubmit => {}
            Stop::Applied => {
                self.inner.submit_batch(ops).await?.await?;
            }
            Stop::Accepted { lands } | Stop::Failed { lands } => {
                *self.late.lock().unwrap() = lands.then_some(ops);
            }
        }
        self.stopped.add_permits(1);
        if stop == Stop::BeforeSubmit {
            std::future::pending::<()>().await;
        }
        Ok(WriteAck::pending(async move {
            if !matches!(stop, Stop::Failed { .. }) {
                std::future::pending::<()>().await;
            }
            Err(StorageError::WriteNotConfirmed("injected".into()))
        }))
    }
    async fn barrier(&self) -> Result<(), StorageError> {
        self.in_barrier.add_permits(1);
        self.settle.acquire().await.unwrap().forget();
        if self.fail_barrier.load(Ordering::SeqCst) {
            return Err(StorageError::Internal("injected barrier failure".into()));
        }
        let late = self.late.lock().unwrap().take();
        if let Some(ops) = late {
            self.inner.submit_batch(ops).await?.await?;
        }
        Ok(())
    }
}

fn runtime() -> Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}

/// Waits without a timer of its own, so a hang fails the test instead of blocking it.
fn within<T>(rt: &Runtime, future: impl std::future::Future<Output = T>) -> T {
    rt.block_on(async { tokio::time::timeout(Duration::from_secs(20), future).await })
        .expect("hung on a claim nobody will release")
}

/// Starts `write` on a runtime of its own, waits until storage stops it, and shuts that
/// runtime down.
fn abandon<F>(rt: &Runtime, storage: &Stopping, stop: Stop, write: F)
where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    let doomed = runtime();
    *storage.stop.lock().unwrap() = Some(stop);
    doomed.spawn(write);
    within(rt, storage.stopped.acquire()).unwrap().forget();
    if matches!(stop, Stop::Failed { .. }) {
        // The settlement task is what gets dropped here.
        within(rt, storage.in_barrier.acquire()).unwrap().forget();
    }
    doomed.shutdown_timeout(Duration::from_secs(20));
}

const STOPS: [(Stop, bool); 6] = [
    (Stop::BeforeSubmit, false),
    (Stop::Accepted { lands: false }, false),
    (Stop::Accepted { lands: true }, true),
    (Stop::Applied, true),
    (Stop::Failed { lands: false }, false),
    (Stop::Failed { lands: true }, true),
];

/// A writer of the same unique value, on another runtime, waits for the barrier and is then
/// decided by what storage has.
#[test]
fn an_abandoned_write_keeps_its_claims_until_the_barrier_then_frees_them() {
    for (stop, landed) in STOPS {
        let rt = runtime();
        let storage = Stopping::new();
        let db = Arc::new(IndexedStorage::new(Arc::new(storage.clone())));
        within(&rt, db.insert(&login(1, "old"))).unwrap();

        let doomed = {
            let db = db.clone();
            async move {
                let _ = db.insert(&login(1, "new")).await;
            }
        };
        abandon(&rt, &storage, stop, doomed);

        let rival = {
            let db = db.clone();
            rt.spawn(async move { db.insert(&login(2, "new")).await })
        };
        within(&rt, storage.in_barrier.acquire()).unwrap().forget();
        std::thread::sleep(Duration::from_millis(100));
        assert!(
            !rival.is_finished(),
            "{stop:?}: `new` was decided while the write claiming it could still land"
        );
        storage.settle.add_permits(100);

        let rival = within(&rt, rival).unwrap();
        if landed {
            let err = rival.expect_err("the abandoned write holds `new`");
            assert!(matches!(err, StorageError::UniqueViolation { .. }), "{err}");
        } else {
            rival.expect("the abandoned write never landed: `new` is free");
        }
        let owner = if landed { "new" } else { "old" };
        let first = within(&rt, db.get::<Login>(&1)).unwrap().unwrap();
        assert_eq!(first.name, owner, "{stop:?}");
        let expected = if landed { 1 } else { 2 };
        let team = within(&rt, async { db.all::<Login>().await }).unwrap();
        assert_eq!(team.len(), expected, "{stop:?}");
        for l in team {
            let held = within(&rt, db.query_by::<Login>("name", &l.name)).unwrap();
            assert_eq!(held.len(), 1, "{stop:?}: one owner of {}", l.name);
        }
    }
}

/// A read-modify-write already waiting on the abandoned write's outcome is woken by the
/// settlement: nothing on its own runtime could.
#[test]
fn a_waiter_on_another_runtime_is_woken_by_the_settlement() {
    for (stop, landed) in STOPS {
        let rt = runtime();
        let storage = Stopping::new();
        let db = Arc::new(IndexedStorage::new(Arc::new(storage.clone())));
        within(&rt, db.insert(&login(1, "old"))).unwrap();
        *storage.stop.lock().unwrap() = Some(stop);
        let doomed = runtime();
        {
            let db = db.clone();
            doomed.spawn(async move {
                let _ = db.insert(&login(1, "new")).await;
            });
        }
        within(&rt, storage.stopped.acquire()).unwrap().forget();
        let waiter = {
            let db = db.clone();
            rt.spawn(async move { db.update::<Login, _>(&1, |l| l.team += 1).await })
        };
        std::thread::sleep(Duration::from_millis(50));
        assert!(!waiter.is_finished(), "{stop:?}");
        doomed.shutdown_timeout(Duration::from_secs(20));
        storage.settle.add_permits(100);
        let updated = within(&rt, waiter).unwrap().unwrap().unwrap();
        assert_eq!(updated.team, 2);
        assert_eq!(updated.name, if landed { "new" } else { "old" }, "{stop:?}");
    }
}

/// If the barrier cannot settle it either, the collection is quarantined: an error, not a
/// hang, and never a second owner.
#[test]
fn an_abandoned_write_that_cannot_be_settled_quarantines_the_collection() {
    let rt = runtime();
    let storage = Stopping::new();
    let db = Arc::new(IndexedStorage::new(Arc::new(storage.clone())));
    within(&rt, db.insert(&login(1, "old"))).unwrap();
    storage.fail_barrier.store(true, Ordering::SeqCst);
    storage.settle.add_permits(100);
    let write = {
        let db = db.clone();
        async move {
            let _ = db.insert(&login(1, "new")).await;
        }
    };
    abandon(&rt, &storage, Stop::Accepted { lands: true }, write);
    let err = within(&rt, db.insert(&login(2, "new"))).unwrap_err();
    assert!(
        err.to_string().contains("quarantined") && err.to_string().contains("reopen"),
        "{err}"
    );
}

/// The same for a write through the name-based record API: an adoption waits for it to
/// settle and then indexes it if it landed.
#[test]
fn an_adoption_sees_an_abandoned_name_write() {
    for (stop, landed) in STOPS {
        let rt = runtime();
        let storage = Stopping::new();
        let names = Arc::new(
            PrkDb::builder()
                .with_storage(storage.clone())
                .build()
                .unwrap(),
        );
        let json = |l: &Login| serde_json::to_vec(l).unwrap();
        within(
            &rt,
            names.put_collection_record("login", "1", &json(&login(1, "old"))),
        )
        .unwrap();
        let write = {
            let (names, json) = (names.clone(), json(&login(2, "new")));
            async move {
                let _ = names.put_collection_record("login", "2", &json).await;
            }
        };
        abandon(&rt, &storage, stop, write);
        let db = Arc::new(IndexedStorage::new(Arc::new(storage.clone())));
        let adopting = {
            let db = db.clone();
            rt.spawn(async move { db.insert(&login(3, "new")).await })
        };
        std::thread::sleep(Duration::from_millis(100));
        assert!(!adopting.is_finished(), "{stop:?}");
        storage.settle.add_permits(100);
        assert_eq!(within(&rt, adopting).unwrap().is_err(), landed, "{stop:?}");
        let held = within(&rt, db.query_by::<Login>("name", &"new")).unwrap();
        assert_eq!(held.len(), 1, "{stop:?}");
    }
}

/// Only the abandoned write itself used its `Arc` of the adapter, but another handle works
/// over a clone of the adapter and waits for the same claims.
#[test]
fn an_abandoned_write_is_settled_for_a_handle_over_another_adapter_clone() {
    for (stop, landed) in STOPS {
        let rt = runtime();
        let storage = Stopping::new();
        let other = Arc::new(IndexedStorage::new(Arc::new(storage.clone())));
        within(&rt, other.insert(&login(1, "old"))).unwrap();
        let only = IndexedStorage::new(Arc::new(storage.clone()));
        abandon(&rt, &storage, stop, async move {
            let _ = only.insert(&login(1, "new")).await;
        });
        storage.settle.add_permits(100);
        let rival = within(&rt, other.insert(&login(2, "new")));
        assert_eq!(rival.is_err(), landed, "{stop:?}: {rival:?}");
        let held = within(&rt, other.query_by::<Login>("name", &"new")).unwrap();
        assert_eq!(held.len(), 1, "{stop:?}");
    }
}

/// A handle opened over a clone of the adapter after the last one went away neither waits
/// for ever nor becomes a second owner. Which error it gets depends on what the runtime
/// dropped first: the write (settled: it landed) or the handle (nothing left to settle it).
#[test]
fn a_write_abandoned_with_the_last_handle_never_hangs_a_later_one() {
    let rt = runtime();
    let storage = Stopping::new();
    let only = IndexedStorage::new(Arc::new(storage.clone()));
    abandon(&rt, &storage, Stop::Accepted { lands: true }, async move {
        let _ = only.insert(&login(1, "new")).await;
    });
    storage.settle.add_permits(100);
    let later = IndexedStorage::new(Arc::new(storage.clone()));
    let err = within(&rt, later.insert(&login(2, "new"))).unwrap_err();
    assert!(
        matches!(err, StorageError::UniqueViolation { .. }) || err.to_string().contains("reopen"),
        "{err}"
    );
}

/// A collection `IndexedStorage` never adopted has no index to protect: a write to it that
/// cannot be settled does not stop later ordinary writes, only a later adoption.
#[test]
fn an_unsettled_name_write_stops_adoption_but_not_name_writes() {
    let rt = runtime();
    let storage = Stopping::new();
    let names = PrkDb::builder()
        .with_storage(storage.clone())
        .build()
        .unwrap();
    let json = |l: &Login| serde_json::to_vec(l).unwrap();
    within(
        &rt,
        names.put_collection_record("login", "1", &json(&login(1, "a"))),
    )
    .unwrap();
    storage.fail_barrier.store(true, Ordering::SeqCst);
    storage.settle.add_permits(100);
    *storage.stop.lock().unwrap() = Some(Stop::Failed { lands: true });
    within(
        &rt,
        names.put_collection_record("login", "2", &json(&login(2, "b"))),
    )
    .unwrap_err();
    let db = IndexedStorage::new(Arc::new(storage.clone()));
    let err = within(&rt, db.insert(&login(3, "c"))).unwrap_err();
    assert!(err.to_string().contains("quarantined"), "{err}");
    within(
        &rt,
        names.put_collection_record("login", "4", &json(&login(4, "d"))),
    )
    .unwrap();
    let stored = within(&rt, names.get_collection_record("login", "4")).unwrap();
    assert_eq!(stored, Some(json(&login(4, "d"))));
}

/// Applies a batch only once released, inside the submitting future.
#[derive(Clone)]
struct Gated {
    inner: InMemoryAdapter,
    waiting: Arc<Semaphore>,
    release: Arc<Semaphore>,
}

#[async_trait::async_trait]
impl StorageAdapter for Gated {
    async fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, StorageError> {
        self.inner.get(key).await
    }
    async fn put(&self, key: &[u8], value: &[u8]) -> Result<(), StorageError> {
        self.inner.put(key, value).await
    }
    async fn delete(&self, key: &[u8]) -> Result<(), StorageError> {
        self.inner.delete(key).await
    }
    async fn scan_prefix(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>, StorageError> {
        self.inner.scan_prefix(prefix).await
    }
    fn allocation_lock(&self) -> Option<Arc<tokio::sync::Mutex<()>>> {
        self.inner.allocation_lock()
    }
    async fn submit_batch(&self, ops: Vec<WriteOp>) -> Result<WriteAck, StorageError> {
        self.waiting.add_permits(1);
        self.release.acquire().await.unwrap().forget();
        self.inner.submit_batch(ops).await
    }
}

/// An HTTP client that disconnects mid-write does not stop the write.
#[tokio::test]
async fn a_name_write_completes_although_its_caller_is_cancelled() {
    let storage = Gated {
        inner: InMemoryAdapter::new(),
        waiting: Arc::new(Semaphore::new(0)),
        release: Arc::new(Semaphore::new(0)),
    };
    let names = PrkDb::builder()
        .with_storage(storage.clone())
        .build()
        .unwrap();
    let write = names.put_collection_record("login", "1", b"{}");
    tokio::select! {
        biased;
        r = write => panic!("finished early: {r:?}"),
        permit = storage.waiting.acquire() => permit.unwrap().forget(),
    }
    storage.release.add_permits(1);
    tokio::time::timeout(Duration::from_secs(20), async {
        while names
            .get_collection_record("login", "1")
            .await
            .unwrap()
            .is_none()
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the cancelled write was lost");
}

/// The real WAL, whose writer thread outlives every runtime: runtimes shut down at varying
/// points of concurrent value-changing writes, and after each the indexes, the records and
/// a reopened database agree, with one owner per value.
#[test]
fn runtimes_dropped_during_wal_writes_leave_consistent_indexes() {
    let dir = tempfile::tempdir().unwrap();
    let config = || WalConfig {
        log_dir: dir.path().to_path_buf(),
        ..WalConfig::test_config()
    };
    let rt = runtime();
    let check = |db: &IndexedStorage<WalStorageAdapter>| {
        within(&rt, async {
            // Waits until every abandoned write has settled: `all` reads what storage holds
            // now, so a write landing between it and a query would look like a stale index.
            db.query_by::<Login>("team", &1).await.unwrap();
            let mut all = db.all::<Login>().await.unwrap();
            all.sort_by_key(|l| l.id);
            for l in &all {
                let held = db.query_by::<Login>("name", &l.name).await.unwrap();
                assert_eq!(held, std::slice::from_ref(l));
            }
            assert_eq!(
                db.query_by::<Login>("team", &1).await.unwrap().len(),
                all.len()
            );
            all
        })
    };
    let open = || within(&rt, async { WalStorageAdapter::new(config()).unwrap() });
    let db = Arc::new(IndexedStorage::new(Arc::new(open())));
    for round in 0..30u64 {
        let doomed = runtime();
        for task in 0..8u64 {
            let db = db.clone();
            doomed.spawn(async move {
                for i in 0..1_000u64 {
                    // Few ids and names: most writes contend for a key or a value.
                    let _ = db
                        .upsert(&login(task % 5, &format!("n{}", (i + task) % 7)))
                        .await;
                }
            });
        }
        std::thread::sleep(Duration::from_micros(300 * round));
        // Returns once no worker can submit another write.
        doomed.shutdown_timeout(Duration::from_secs(20));
        check(&db);
    }
    let before = check(&db);
    // A settlement thread may still hold the storage for a moment. Dropping the last `Arc`
    // here closes the directory before it is opened again.
    let storage = db.inner().clone();
    drop(db);
    within(&rt, async {
        while Arc::strong_count(&storage) > 1 {
            tokio::task::yield_now().await;
        }
    });
    drop(storage);
    let reopened = IndexedStorage::new(Arc::new(open()));
    assert_eq!(check(&reopened), before);
}
