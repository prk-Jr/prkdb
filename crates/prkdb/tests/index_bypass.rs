//! KEY-02: once `IndexedStorage` manages a collection, every other supported write path
//! refuses it before changing anything, and one that writes before the adoption is seen by
//! it. Reads stay allowed. (`StorageAdapter` itself is the layer beneath the indexes.)

use prkdb::catalog::Catalog;
use prkdb::indexed_storage::IndexedStorage;
use prkdb::keys::{encode_key, encode_record_key, CollectionId, SYSTEM_COLLECTION};
use prkdb::storage::{CollectionPartitionedAdapter, InMemoryAdapter, WalStorageAdapter};
use prkdb::transaction::TransactionExt;
use prkdb::ttl::TtlStorage;
use prkdb::PrkDb;
use prkdb_core::wal::WalConfig;
use prkdb_macros::Collection;
use prkdb_types::error::StorageError;
use prkdb_types::event::EventSeq;
use prkdb_types::storage::StorageAdapter;
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Semaphore;

#[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
#[collection(name = "members")]
struct Member {
    #[id]
    id: u64,
    #[index(unique)]
    email: String,
    #[index]
    team: u32,
}

fn member(id: u64, email: &str) -> Member {
    Member {
        id,
        email: email.into(),
        team: 1,
    }
}

fn json(id: u64, email: &str) -> Vec<u8> {
    serde_json::to_vec(&member(id, email)).unwrap()
}

fn wal(dir: &std::path::Path) -> WalConfig {
    WalConfig {
        log_dir: dir.to_path_buf(),
        ..WalConfig::test_config()
    }
}

/// Allocates `members` without a type or encoding, as a name-based caller does: the only
/// kind of collection both `IndexedStorage` and `CollectionHandle` accept.
async fn allocate<S: StorageAdapter>(storage: &Arc<S>) -> CollectionId {
    Catalog::new(storage.clone(), Vec::new())
        .id_for_name("members")
        .await
        .unwrap()
}

fn key(coll: CollectionId, id: u64) -> Vec<u8> {
    encode_record_key(&[], coll, &id).unwrap()
}

/// The stored members by id, checking that the indexes show exactly them.
async fn members<S: StorageAdapter>(db: &IndexedStorage<S>) -> Vec<(u64, String)> {
    let mut all = db.all::<Member>().await.unwrap();
    all.sort_by_key(|m| m.id);
    let mut indexed = db.query_by::<Member>("team", &1).await.unwrap();
    indexed.sort_by_key(|m| m.id);
    assert_eq!(indexed, all, "the index and storage disagree");
    for m in &all {
        let held = db.query_by::<Member>("email", &m.email).await.unwrap();
        assert_eq!(held.len(), 1, "one owner of {}", m.email);
    }
    all.into_iter().map(|m| (m.id, m.email)).collect()
}

fn refused<T: std::fmt::Debug, E: std::fmt::Display>(result: Result<T, E>, what: &str) {
    let err = result
        .err()
        .unwrap_or_else(|| panic!("{what} was accepted"));
    let text = err.to_string();
    assert!(
        text.contains("managed by IndexedStorage") && text.contains("through IndexedStorage"),
        "{what}: {text}"
    );
}

#[tokio::test]
async fn by_name_writes_of_the_partitioned_adapter_respect_an_adoption() {
    let dir = tempfile::tempdir().unwrap();
    {
        let raw = Arc::new(CollectionPartitionedAdapter::new(wal(dir.path())).unwrap());
        let coll = allocate(&raw).await;
        let id = |n: u64| key(coll, n)[5..].to_vec();
        raw.put_to_collection("members", &id(1), &json(1, "a"))
            .await
            .unwrap();
        let db = IndexedStorage::new(raw.clone());
        // A query loads the indexes without adopting the collection: later by-name writes
        // must still show in them.
        assert_eq!(members(&db).await, [(1, "a".into())]);
        raw.put_batch_to_collection(
            "members",
            vec![(id(2), json(2, "b")), (id(3), json(3, "c"))],
        )
        .await
        .unwrap();
        raw.delete_from_collection("members", &id(1)).await.unwrap();
        assert_eq!(members(&db).await, [(2, "b".into()), (3, "c".into())]);
        db.insert(&member(4, "d")).await.unwrap();
        db.insert(&member(5, "b")).await.unwrap_err();
    }
    // Refused by the handle that adopted it and after a reopen.
    let raw = Arc::new(CollectionPartitionedAdapter::new(wal(dir.path())).unwrap());
    let coll = Catalog::new(raw.clone(), Vec::new())
        .lookup("members")
        .await
        .unwrap()
        .unwrap();
    let id = |n: u64| key(coll, n)[5..].to_vec();
    let before = raw.scan_prefix(b"").await.unwrap();
    refused(
        raw.put_to_collection("members", &id(9), &json(9, "b"))
            .await,
        "put_to_collection",
    );
    refused(
        raw.put_batch_to_collection("members", vec![(id(9), json(9, "b"))])
            .await,
        "put_batch_to_collection",
    );
    refused(
        raw.delete_from_collection("members", &id(2)).await,
        "delete_from_collection",
    );
    assert_eq!(raw.scan_prefix(b"").await.unwrap(), before);
    let read = raw.get_from_collection("members", &id(2)).await.unwrap();
    assert_eq!(read, Some(json(2, "b")), "reads stay allowed");
    raw.put_to_collection("plain", b"k", b"v").await.unwrap();
    assert_eq!(members(&IndexedStorage::new(raw)).await.len(), 3);
}

#[tokio::test]
async fn the_catalog_hands_out_no_write_id_for_a_managed_collection() {
    let storage = Arc::new(InMemoryAdapter::new());
    let catalog = Catalog::new(storage.clone(), Vec::new());
    let coll = catalog.id_for_name("members").await.unwrap();
    assert_eq!(catalog.id_for_name("members").await.unwrap(), coll);
    IndexedStorage::new(storage.clone())
        .insert(&member(1, "a"))
        .await
        .unwrap();
    for catalog in [catalog, Catalog::new(storage, Vec::new())] {
        refused(catalog.id_for_name("members").await, "id_for_name");
        assert_eq!(catalog.lookup("members").await.unwrap(), Some(coll));
    }
}

#[tokio::test]
async fn collection_handle_writes_respect_an_adoption() {
    let storage = InMemoryAdapter::new();
    allocate(&Arc::new(storage.clone())).await;
    let names = PrkDb::builder()
        .with_storage(storage.clone())
        .register_collection::<Member>()
        .build()
        .unwrap();
    let handle = names.collection::<Member>();
    // Resolved (and cached) before the adoption. Its record goes again: `IndexedStorage`
    // cannot read bincode.
    handle.put(member(7, "x")).await.unwrap();
    handle.delete(&7).await.unwrap();
    let db = IndexedStorage::new(Arc::new(storage.clone()));
    db.insert(&member(1, "a")).await.unwrap();
    let events = storage.outbox_list().await.unwrap().len();

    refused(handle.put(member(2, "a")).await, "put");
    refused(handle.put_batch(vec![member(2, "a")]).await, "put_batch");
    refused(handle.delete(&1).await, "delete");
    refused(handle.delete_batch(vec![1]).await, "delete_batch");
    let batching = names
        .collection::<Member>()
        .with_batching(prkdb_core::batch_config::BatchConfig::throughput_optimized());
    let queued = batching.put(member(2, "a")).await;
    refused(queued.and(batching.flush().await), "a batched put");
    assert_eq!(members(&db).await, [(1, "a".into())]);
    assert_eq!(
        storage.outbox_list().await.unwrap().len(),
        events,
        "a refused write publishes no event"
    );
}

#[tokio::test]
async fn raw_keys_of_a_managed_collection_are_refused() {
    let storage = InMemoryAdapter::new();
    let coll = allocate(&Arc::new(storage.clone())).await;
    let raw = PrkDb::builder()
        .with_storage(storage.clone())
        .build()
        .unwrap();
    raw.put(&key(coll, 1), &json(1, "a")).await.unwrap();
    let db = IndexedStorage::new(Arc::new(storage.clone()));
    assert_eq!(members(&db).await, [(1, "a".into())]);
    raw.put(&key(coll, 2), &json(2, "b")).await.unwrap();
    raw.delete(&key(coll, 1)).await.unwrap();
    assert_eq!(members(&db).await, [(2, "b".into())]);
    db.insert(&member(3, "c")).await.unwrap();

    refused(
        raw.put(&key(coll, 4), &json(4, "b")).await,
        "PrkDb::put of a duplicate",
    );
    refused(raw.delete(&key(coll, 2)).await, "PrkDb::delete");
    // The mark itself cannot be removed this way.
    for entry in ["catalog/indexed/members", "catalog/name/members"] {
        let entry = encode_key(&[], SYSTEM_COLLECTION, entry.as_bytes()).unwrap();
        for err in [
            raw.delete(&entry).await.unwrap_err(),
            raw.put(&entry, b"").await.unwrap_err(),
        ] {
            assert!(err.to_string().contains("catalog"), "{err}");
        }
    }
    assert_eq!(members(&db).await, [(2, "b".into()), (3, "c".into())]);
    assert_eq!(raw.get(&key(coll, 2)).await.unwrap(), Some(json(2, "b")));

    // Ordinary keys are stored as given, also binary ones that look like codec keys.
    for free in [
        &b"session:1"[..],
        b"",
        &[0],
        &0u64.to_be_bytes(),
        &u64::MAX.to_be_bytes(),
        &[0, 0, 0, 0, 0, 1, 2],
        &encode_key(&[], CollectionId(99), b"k").unwrap(),
        &encode_key(b"other", coll, b"k").unwrap(),
    ] {
        raw.put(free, b"v").await.unwrap();
        assert_eq!(raw.get(free).await.unwrap(), Some(b"v".to_vec()));
        raw.delete(free).await.unwrap();
    }
}

/// KEY-23: a raw key shaped like a record of a collection id nobody has yet. The key stays
/// as its writer stored it, and collections allocated afterwards get other ids instead of
/// records without index entries.
#[tokio::test]
async fn a_raw_key_of_an_unallocated_collection_never_joins_it() {
    let storage = InMemoryAdapter::new();
    let raw = PrkDb::builder()
        .with_storage(storage.clone())
        .build()
        .unwrap();
    // The next three ids, and one further on.
    let strays: Vec<_> = [1, 2, 3, 5].map(|id| key(CollectionId(id), 1)).into();
    for stray in &strays {
        raw.put(stray, &json(1, "a")).await.unwrap();
    }
    let db = IndexedStorage::new(Arc::new(storage.clone()));
    db.insert(&member(2, "a")).await.unwrap();
    assert_eq!(members(&db).await, [(2, "a".into())]);
    // The id after it is free, the one after that is not.
    raw.put_collection_record("other", "1", b"{}")
        .await
        .unwrap();
    let catalog = Catalog::new(Arc::new(storage.clone()), Vec::new());
    let listed = catalog.list().await.unwrap();
    let ids: Vec<u32> = listed.iter().map(|(_, id)| id.0).collect();
    assert_eq!(ids, [4, 6]);
    for stray in &strays {
        assert_eq!(raw.get(stray).await.unwrap(), Some(json(1, "a")));
        raw.delete(stray).await.unwrap();
    }
    let reopened = IndexedStorage::new(Arc::new(storage));
    assert_eq!(members(&reopened).await, [(2, "a".into())]);
}

/// KEY-23: the same for keys that an earlier process wrote, also a long run of them.
#[tokio::test]
async fn a_raw_key_written_before_a_reopen_never_joins_a_collection() {
    let dir = tempfile::tempdir().unwrap();
    let open = || Arc::new(WalStorageAdapter::new(wal(dir.path())).unwrap());
    let stray = |id| key(CollectionId(id), 1);
    {
        let ttl = TtlStorage::new(open());
        for id in 1..=40 {
            ttl.put(&stray(id), &json(1, "a")).await.unwrap();
        }
    }
    let storage = open();
    let db = IndexedStorage::new(storage.clone());
    db.insert(&member(2, "a")).await.unwrap();
    assert_eq!(members(&db).await, [(2, "a".into())]);
    for id in 1..=40 {
        let kept = storage.get(&stray(id)).await.unwrap();
        assert_eq!(kept, Some(json(1, "a")), "{id}");
    }
}

/// KEY-23: used ids placed where the search for a free one steps do not use up the ids
/// between them, whether the adapter lists the used ids or counts the keys of each.
#[tokio::test]
async fn sparse_raw_keys_never_exhaust_the_collection_ids() {
    async fn check<S: StorageAdapter>(backend: &str, storage: S) {
        let storage = Arc::new(storage);
        // Where doubling steps from 1 land, and again from the last of those.
        let powers = (0..u32::BITS).map(|bit| 1 << bit);
        let top = (1..u32::BITS).map(|bit| (1 << 31) + ((1 << bit) - 1));
        for id in powers.chain(top) {
            // Beneath the raw write path, which would remember the ids: as if from before
            // the open.
            let stray = key(CollectionId(id), 1);
            storage.put(&stray, &json(1, "a")).await.unwrap();
        }
        let db = IndexedStorage::new(storage.clone());
        db.insert(&member(2, "a")).await.expect(backend);
        assert_eq!(members(&db).await, [(2, "a".into())], "{backend}");
        // Ids never go back, so a long jump would use up everything it passed.
        let catalog = Catalog::new(storage, Vec::new());
        let id = catalog.id_for_name("other").await.unwrap();
        assert!(id.0 < 10_000, "{backend}: {id:?}");
    }
    check("listed", InMemoryAdapter::new()).await;
    check("counted", NoLock(InMemoryAdapter::new())).await;
}

/// Memory storage without an `allocation_lock`, so an allocation counts the keys of each id
/// it tries.
struct NoLock(InMemoryAdapter);
#[async_trait::async_trait]
impl StorageAdapter for NoLock {
    async fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, StorageError> {
        self.0.get(key).await
    }
    async fn put(&self, key: &[u8], value: &[u8]) -> Result<(), StorageError> {
        self.0.put(key, value).await
    }
    async fn delete(&self, key: &[u8]) -> Result<(), StorageError> {
        self.0.delete(key).await
    }
    async fn scan_prefix(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>, StorageError> {
        self.0.scan_prefix(prefix).await
    }
    async fn count_prefix(&self, prefix: &[u8]) -> Result<usize, StorageError> {
        self.0.count_prefix(prefix).await
    }
    async fn distinct_prefixes(
        &self,
        prefix: &[u8],
        len: usize,
    ) -> Result<Vec<Vec<u8>>, StorageError> {
        self.0.distinct_prefixes(prefix, len).await
    }
}

/// Memory storage that counts how often an allocation walks the stored keys, and can fail
/// or pause a walk. `count_prefix` always fails: it would be a walk per id.
#[derive(Clone)]
struct Walks {
    inner: InMemoryAdapter,
    walks: Arc<AtomicUsize>,
    fail: Arc<AtomicBool>,
    pause: Arc<AtomicBool>,
    paused: Arc<Semaphore>,
}

impl Walks {
    fn over(inner: InMemoryAdapter) -> Self {
        Self {
            inner,
            walks: Arc::default(),
            fail: Arc::default(),
            pause: Arc::default(),
            paused: Arc::new(Semaphore::new(0)),
        }
    }
}

#[async_trait::async_trait]
impl StorageAdapter for Walks {
    async fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, StorageError> {
        self.inner.get(key).await
    }
    async fn put(&self, key: &[u8], value: &[u8]) -> Result<(), StorageError> {
        self.inner.put(key, value).await
    }
    async fn delete(&self, key: &[u8]) -> Result<(), StorageError> {
        self.inner.delete(key).await
    }
    async fn count_prefix(&self, _: &[u8]) -> Result<usize, StorageError> {
        Err(StorageError::Internal("counted the keys of one id".into()))
    }
    async fn distinct_prefixes(
        &self,
        prefix: &[u8],
        len: usize,
    ) -> Result<Vec<Vec<u8>>, StorageError> {
        self.walks.fetch_add(1, Ordering::SeqCst);
        if self.fail.swap(false, Ordering::SeqCst) {
            return Err(StorageError::BackendError("disk".into()));
        }
        if self.pause.swap(false, Ordering::SeqCst) {
            self.paused.add_permits(1);
            std::future::pending::<()>().await;
        }
        self.inner.distinct_prefixes(prefix, len).await
    }
    fn allocation_lock(&self) -> Option<Arc<tokio::sync::Mutex<()>>> {
        self.inner.allocation_lock()
    }
}

/// KEY-23: one walk over the stored keys serves every collection created while the storage
/// is open, through any handle, and raw keys written after it still count.
#[tokio::test]
async fn creating_collections_walks_the_stored_keys_once_per_open() {
    let storage = Walks::over(InMemoryAdapter::new());
    for id in [1, 2, 3, 5] {
        storage
            .put(&key(CollectionId(id), 1), b"old")
            .await
            .unwrap();
    }
    let create = |name: &'static str| {
        let catalog = Catalog::new(Arc::new(storage.clone()), Vec::new());
        async move { catalog.id_for_name(name).await.map(|id| id.0) }
    };
    assert_eq!(create("a").await.unwrap(), 4);
    assert_eq!(create("b").await.unwrap(), 6);
    let ttl = TtlStorage::new(Arc::new(storage.clone()));
    ttl.put(&key(CollectionId(7), 1), b"new").await.unwrap();
    assert_eq!(create("c").await.unwrap(), 8);
    assert_eq!(storage.walks.load(Ordering::SeqCst), 1);
}

/// KEY-23: a walk that failed or was cancelled part way leaves nothing behind: the next
/// allocation walks again and still avoids the stored key.
#[tokio::test]
async fn an_unfinished_walk_over_the_stored_keys_is_repeated() {
    for cancelled in [false, true] {
        let storage = Walks::over(InMemoryAdapter::new());
        storage.put(&key(CollectionId(1), 1), b"old").await.unwrap();
        let catalog = Arc::new(Catalog::new(Arc::new(storage.clone()), Vec::new()));
        if cancelled {
            storage.pause.store(true, Ordering::SeqCst);
            let first = {
                let catalog = catalog.clone();
                tokio::spawn(async move { catalog.id_for_name("a").await })
            };
            storage.paused.acquire().await.unwrap().forget();
            first.abort();
            assert!(first.await.unwrap_err().is_cancelled());
        } else {
            storage.fail.store(true, Ordering::SeqCst);
            let err = catalog.id_for_name("a").await.unwrap_err();
            assert!(matches!(err, StorageError::BackendError(_)), "{err}");
        }
        assert_eq!(catalog.lookup("a").await.unwrap(), None);
        let id = catalog.id_for_name("a").await.unwrap();
        assert_eq!(id, CollectionId(2), "cancelled: {cancelled}");
        assert_eq!(storage.walks.load(Ordering::SeqCst), 2);
    }
}

/// Without an `allocation_lock` the handles over a storage share nothing, so one cannot know
/// what another wrote since its first look: it looks at the stored keys every time.
#[tokio::test]
async fn an_adapter_without_an_allocation_lock_is_asked_for_every_collection() {
    let storage = Arc::new(NoLock(InMemoryAdapter::new()));
    let catalog = Catalog::new(storage.clone(), Vec::new());
    assert_eq!(catalog.id_for_name("a").await.unwrap(), CollectionId(1));
    let other = TtlStorage::new(storage);
    other.put(&key(CollectionId(2), 1), b"new").await.unwrap();
    assert_eq!(catalog.id_for_name("b").await.unwrap(), CollectionId(3));
}

/// Every backend that walks its keys reports the live ones only, as its scan does.
#[tokio::test]
async fn distinct_prefixes_agree_with_a_scan_on_every_backend_that_has_them() {
    let dir = tempfile::tempdir().unwrap();
    let path = |name: &str| dir.path().join(name);
    let backends: Vec<(&str, Arc<dyn StorageAdapter>)> = vec![
        ("memory", Arc::new(InMemoryAdapter::new())),
        (
            "wal",
            Arc::new(WalStorageAdapter::new(wal(&path("wal"))).unwrap()),
        ),
        (
            "partitioned",
            Arc::new(CollectionPartitionedAdapter::new(wal(&path("part"))).unwrap()),
        ),
        (
            "segmented",
            Arc::new(
                prkdb_storage_segmented::SegmentedLogAdapter::new(path("seg"), 1 << 20, None, 100)
                    .await
                    .unwrap(),
            ),
        ),
    ];
    for (name, storage) in backends {
        for key in [&b"\0a1"[..], b"\0a2", b"\0b1", b"\0gone", b"\0", b"xa1"] {
            storage.put(key, b"v").await.unwrap();
        }
        storage.delete(b"\0gone").await.unwrap();
        let found = storage.distinct_prefixes(&[0], 2).await.unwrap();
        assert_eq!(found, [b"\0a", b"\0b"], "{name}");
        let mut scanned: Vec<_> = storage.scan_prefix(&[0]).await.unwrap();
        scanned.retain(|(key, _)| key.len() >= 2);
        let mut heads: Vec<_> = scanned.iter().map(|(key, _)| key[..2].to_vec()).collect();
        heads.sort();
        heads.dedup();
        assert_eq!(found, heads, "{name}");
    }
}

/// An adapter with only the required methods cannot count keys; it still gets collections.
#[tokio::test]
async fn an_adapter_without_prefix_scans_can_create_collections() {
    struct Required(InMemoryAdapter);
    #[async_trait::async_trait]
    impl StorageAdapter for Required {
        async fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, StorageError> {
            self.0.get(key).await
        }
        async fn put(&self, key: &[u8], value: &[u8]) -> Result<(), StorageError> {
            self.0.put(key, value).await
        }
        async fn delete(&self, key: &[u8]) -> Result<(), StorageError> {
            self.0.delete(key).await
        }
    }
    let names = PrkDb::builder()
        .with_storage(Required(InMemoryAdapter::new()))
        .build()
        .unwrap();
    names.put_collection_record("a", "1", b"{}").await.unwrap();
    let stored = names.get_collection_record("a", "1").await.unwrap();
    assert_eq!(stored, Some(b"{}".to_vec()));
}

/// KEY-23: the same while the raw write is still on its way to storage.
#[tokio::test]
async fn an_allocation_avoids_the_id_of_a_raw_write_in_flight() {
    for cancelled in [false, true] {
        let storage = Queued {
            inner: InMemoryAdapter::new(),
            hold: Arc::default(),
            held: Arc::new(Semaphore::new(0)),
            release: Arc::new(Semaphore::new(0)),
            running: Arc::default(),
        };
        let ttl = Arc::new(TtlStorage::new(Arc::new(storage.clone())));
        let stray = key(CollectionId(1), 1);
        storage.hold.store(true, Ordering::SeqCst);
        let write = {
            let (ttl, stray) = (ttl.clone(), stray.clone());
            tokio::spawn(async move { ttl.put(&stray, &json(1, "a")).await })
        };
        storage.held.acquire().await.unwrap().forget();
        if cancelled {
            write.abort();
        }
        let db = Arc::new(IndexedStorage::new(Arc::new(storage.clone())));
        db.insert(&member(2, "a")).await.unwrap();
        storage.release.add_permits(1);
        assert_eq!(write.await.is_err(), cancelled);
        storage.barrier().await.unwrap();
        assert_eq!(members(&db).await, [(2, "a".into())]);
        assert_eq!(ttl.get(&stray).await.unwrap(), Some(json(1, "a")));
    }
}

/// KEY-23 on the real WAL: raw writers aim at the id being allocated. Whichever comes first,
/// no accepted raw record is in the collection.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn raw_writers_racing_an_allocation_never_reach_the_collection() {
    for round in 0..20u64 {
        let dir = tempfile::tempdir().unwrap();
        let storage = Arc::new(WalStorageAdapter::new(wal(dir.path())).unwrap());
        let ttl = Arc::new(TtlStorage::new(storage.clone()));
        let writers: Vec<_> = (0..4u64)
            .map(|writer| {
                let ttl = ttl.clone();
                tokio::spawn(async move {
                    for n in 0..20u64 {
                        let id = 100 + writer * 20 + n;
                        for coll in [1, 2] {
                            // Refused once the collection has that id.
                            let _ = ttl.put(&key(CollectionId(coll), id), &json(id, "a")).await;
                        }
                    }
                })
            })
            .collect();
        tokio::time::sleep(Duration::from_micros(200 * round)).await;
        let db = IndexedStorage::new(storage.clone());
        db.insert(&member(1, "a")).await.unwrap();
        for writer in writers {
            writer.await.unwrap();
        }
        assert_eq!(members(&db).await, [(1, "a".into())], "round {round}");
    }
}

/// KEY-23 on the real WAL: ordinary writes that grow its key map during the walk over the
/// stored keys hide none of them from it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_walk_sees_every_stored_key_while_other_writes_grow_the_map() {
    let ordinary = |n: u32| (format!("ordinary/{n}").into_bytes(), vec![1]);
    for round in 0..5 {
        let dir = tempfile::tempdir().unwrap();
        let storage = Arc::new(WalStorageAdapter::new(wal(dir.path())).unwrap());
        // Enough keys that the walk also gives way to other tasks.
        let mut stored: Vec<_> = (0..40_000).map(ordinary).collect();
        stored.extend((1..=200).map(|id| (key(CollectionId(id), 1), json(1, "a"))));
        storage.put_batch(stored).await.unwrap();

        let done = Arc::new(AtomicBool::new(false));
        let started = Arc::new(Semaphore::new(0));
        let writer = tokio::spawn({
            let (storage, done, started) = (storage.clone(), done.clone(), started.clone());
            async move {
                let mut next = 40_000;
                while !done.load(Ordering::SeqCst) {
                    let more = (next..next + 5_000).map(ordinary).collect();
                    storage.put_batch(more).await.unwrap();
                    next += 5_000;
                    started.add_permits(1);
                }
            }
        });
        started.acquire().await.unwrap().forget();
        let id = allocate(&storage).await;
        done.store(true, Ordering::SeqCst);
        writer.await.unwrap();
        assert_eq!(id, CollectionId(201), "round {round}");
    }
}

/// `IndexedStorage` works in the empty namespace: a namespaced database's collection of the
/// same name is another collection.
#[tokio::test]
async fn a_namespaced_database_is_not_affected_by_an_adoption() {
    let storage = InMemoryAdapter::new();
    let db = IndexedStorage::new(Arc::new(storage.clone()));
    db.insert(&member(1, "a")).await.unwrap();
    let other = PrkDb::builder()
        .with_storage(storage)
        .with_namespace("other")
        .register_collection::<Member>()
        .build()
        .unwrap();
    let handle = other.collection::<Member>();
    handle.put(member(1, "a")).await.unwrap();
    assert_eq!(handle.get(&1).await.unwrap(), Some(member(1, "a")));
    handle.delete(&1).await.unwrap();
    assert_eq!(members(&db).await, [(1, "a".into())]);
}

#[tokio::test]
async fn a_raw_transaction_touching_a_managed_collection_writes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(WalStorageAdapter::new(wal(dir.path())).unwrap());
    let coll = allocate(&storage).await;
    let db = IndexedStorage::new(storage.clone());
    let mut tx = storage.begin_transaction();
    tx.put(key(coll, 1), json(1, "a")).unwrap();
    tx.commit().await.unwrap();
    assert_eq!(members(&db).await, [(1, "a".into())]);
    let mut tx = storage.begin_transaction();
    tx.put(key(coll, 2), json(2, "b")).unwrap();
    tx.delete(key(coll, 1)).unwrap();
    tx.commit().await.unwrap();
    assert_eq!(members(&db).await, [(2, "b".into())]);
    db.insert(&member(3, "c")).await.unwrap();

    let mut put = storage.begin_transaction();
    put.put(b"free", b"v").unwrap();
    put.put(key(coll, 4), json(4, "b")).unwrap();
    refused(put.commit().await, "a transactional put");
    let mut delete = storage.begin_transaction();
    delete.put(b"free", b"v").unwrap();
    delete.delete(key(coll, 2)).unwrap();
    refused(delete.commit().await, "a transactional delete");
    assert_eq!(storage.get(b"free").await.unwrap(), None);
    assert_eq!(members(&db).await, [(2, "b".into()), (3, "c".into())]);
    let mut free = storage.begin_transaction();
    free.put(b"free", b"v").unwrap();
    free.commit().await.unwrap();
}

/// Refuses every outbox entry, as an overloaded backend does.
#[derive(Clone, Default)]
struct RefusingOutbox(InMemoryAdapter);

#[async_trait::async_trait]
impl StorageAdapter for RefusingOutbox {
    async fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, StorageError> {
        self.0.get(key).await
    }
    async fn put(&self, key: &[u8], value: &[u8]) -> Result<(), StorageError> {
        self.0.put(key, value).await
    }
    async fn delete(&self, key: &[u8]) -> Result<(), StorageError> {
        self.0.delete(key).await
    }
    async fn scan_prefix(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>, StorageError> {
        self.0.scan_prefix(prefix).await
    }
    async fn event_append(&self, _: &str, _: &[u8]) -> Result<EventSeq, StorageError> {
        Err(StorageError::WriteBackpressure("full".into()))
    }
    fn allocation_lock(&self) -> Option<Arc<tokio::sync::Mutex<()>>> {
        self.0.allocation_lock()
    }
}

/// `CollectionHandle` stores the record, then its event. The backend refusing the event
/// does not mean that nothing was written: indexes loaded before it must be rebuilt.
#[tokio::test]
async fn a_partly_refused_handle_write_does_not_leave_stale_indexes() {
    let storage = RefusingOutbox::default();
    allocate(&Arc::new(storage.clone())).await;
    let db = IndexedStorage::new(Arc::new(storage.clone()));
    assert!(members(&db).await.is_empty());
    let handles = PrkDb::builder()
        .with_storage(storage)
        .register_collection::<Member>()
        .build()
        .unwrap();
    let handle = handles.collection::<Member>();
    handle.put_sync(member(1, "a")).await.unwrap_err();
    // The handle stores bincode, which the rebuild reports; stale indexes would be empty.
    let found = db.query_by::<Member>("email", &"a").await;
    assert!(
        matches!(found, Err(StorageError::Corruption(_))),
        "{found:?}"
    );
}

/// A record given a TTL before the adoption is not deleted when it expires, and does not
/// stop the sweep of the other keys.
#[tokio::test]
async fn ttl_writes_and_expiry_respect_an_adoption() {
    let storage = Arc::new(InMemoryAdapter::new());
    let coll = allocate(&storage).await;
    let mut ttl = TtlStorage::new(storage.clone());
    let short = Duration::from_millis(1);
    ttl.put_with_ttl(&key(coll, 1), &json(1, "a"), short)
        .await
        .unwrap();
    ttl.put_with_ttl(b"zz-session", b"v", short).await.unwrap();
    let db = IndexedStorage::new(storage.clone());
    db.insert(&member(2, "b")).await.unwrap();

    ttl.start_cleanup(Duration::from_millis(1));
    while storage.get(b"zz-session").await.unwrap().is_some() {
        tokio::task::yield_now().await;
    }
    ttl.stop_cleanup();
    assert_eq!(ttl.get(&key(coll, 1)).await.unwrap(), None, "expired here");
    let both = [(1, "a".to_string()), (2, "b".to_string())];
    assert_eq!(members(&db).await, both);

    let (k, v) = (key(coll, 3), json(3, "a"));
    refused(ttl.put_with_ttl(&k, &v, short).await, "put_with_ttl");
    refused(ttl.put(&k, &v).await, "put");
    refused(ttl.delete(&key(coll, 2)).await, "delete");
    refused(ttl.expire(&key(coll, 2)).await, "expire");
    assert_eq!(members(&db).await, both);
}

/// Every `put` runs in a task of its own, as in a WAL whose writer applies what was queued
/// even if the caller is gone; `barrier` waits for them. One can be held.
#[derive(Clone)]
struct Queued {
    inner: InMemoryAdapter,
    hold: Arc<AtomicBool>,
    held: Arc<Semaphore>,
    release: Arc<Semaphore>,
    running: Arc<AtomicUsize>,
}

#[async_trait::async_trait]
impl StorageAdapter for Queued {
    async fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, StorageError> {
        self.inner.get(key).await
    }
    async fn put(&self, key: &[u8], value: &[u8]) -> Result<(), StorageError> {
        let (this, key, value) = (self.clone(), key.to_vec(), value.to_vec());
        self.running.fetch_add(1, Ordering::SeqCst);
        tokio::spawn(async move {
            if this.hold.swap(false, Ordering::SeqCst) {
                this.held.add_permits(1);
                this.release.acquire().await.unwrap().forget();
            }
            let result = this.inner.put(&key, &value).await;
            this.running.fetch_sub(1, Ordering::SeqCst);
            result
        })
        .await
        .unwrap()
    }
    async fn delete(&self, key: &[u8]) -> Result<(), StorageError> {
        self.inner.delete(key).await
    }
    async fn scan_prefix(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>, StorageError> {
        self.inner.scan_prefix(prefix).await
    }
    async fn barrier(&self) -> Result<(), StorageError> {
        while self.running.load(Ordering::SeqCst) > 0 {
            tokio::task::yield_now().await;
        }
        Ok(())
    }
    fn allocation_lock(&self) -> Option<Arc<tokio::sync::Mutex<()>>> {
        self.inner.allocation_lock()
    }
}

/// A raw write in flight when `IndexedStorage` first writes the collection, finished or
/// cancelled: the adoption waits for it and counts its unique value. The raw handle exists
/// before the typed one and shares nothing with it but the storage.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_adoption_waits_for_a_raw_write_already_in_flight() {
    for cancelled in [false, true] {
        let storage = Queued {
            inner: InMemoryAdapter::new(),
            hold: Arc::default(),
            held: Arc::new(Semaphore::new(0)),
            release: Arc::new(Semaphore::new(0)),
            running: Arc::default(),
        };
        let coll = allocate(&Arc::new(storage.clone())).await;
        let ttl = Arc::new(TtlStorage::new(Arc::new(storage.clone())));
        storage.hold.store(true, Ordering::SeqCst);
        let write = {
            let ttl = ttl.clone();
            tokio::spawn(async move { ttl.put(&key(coll, 1), &json(1, "a")).await })
        };
        storage.held.acquire().await.unwrap().forget();
        if cancelled {
            write.abort();
        }
        let db = Arc::new(IndexedStorage::new(Arc::new(storage.clone())));
        let adoption = {
            let db = db.clone();
            tokio::spawn(async move { db.insert(&member(2, "a")).await })
        };
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!adoption.is_finished(), "cancelled: {cancelled}");
        storage.release.add_permits(1);
        let err = adoption.await.unwrap().unwrap_err();
        assert!(matches!(err, StorageError::UniqueViolation { .. }), "{err}");
        assert_eq!(write.await.is_err(), cancelled);
        assert_eq!(members(&db).await, [(1, "a".into())]);
        refused(ttl.put(&key(coll, 3), &json(3, "z")).await, "after it");
    }
}

/// Every raw path races one adoption on the real WAL. Whatever each was told, the indexes
/// show what storage holds, and values stay unique among the typed writes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn raw_writers_racing_an_adoption_leave_no_unindexed_record() {
    for round in 0..20u64 {
        let dir = tempfile::tempdir().unwrap();
        let storage = Arc::new(CollectionPartitionedAdapter::new(wal(dir.path())).unwrap());
        let coll = allocate(&storage).await;
        let ttl = Arc::new(TtlStorage::new(storage.clone()));
        let mut writers = Vec::new();
        for i in 1..=20u64 {
            let (storage, ttl) = (storage.clone(), ttl.clone());
            writers.push(tokio::spawn(async move {
                let (k, v) = (key(coll, i), json(i, &format!("raw{i}")));
                let result = if i % 2 == 0 {
                    ttl.put(&k, &v).await
                } else {
                    storage.put_to_collection("members", &k[5..], &v).await
                };
                (i, result.is_ok())
            }));
        }
        for _ in 0..round {
            tokio::task::yield_now().await;
        }
        let db = IndexedStorage::new(storage.clone());
        db.insert(&member(100, "typed")).await.unwrap();
        let mut expected = vec![(100, "typed".to_string())];
        for writer in writers {
            let (i, accepted) = writer.await.unwrap();
            if accepted {
                expected.push((i, format!("raw{i}")));
            }
        }
        expected.sort();
        assert_eq!(members(&db).await, expected, "round {round}");
    }
}
