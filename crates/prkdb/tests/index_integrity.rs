//! KEY-02: defects at the edges of index maintenance that the write-path tests in
//! `indexed_db_tests.rs` do not reach: rebuilt compound indexes, numeric keys, several
//! namespaces over one storage, and collections `IndexedStorage` adopts from the name API.

use prkdb::indexed_storage::IndexedStorage;
use prkdb::storage::{InMemoryAdapter, WalStorageAdapter};
use prkdb::PrkDb;
use prkdb_core::wal::WalConfig;
use prkdb_macros::Collection;
use prkdb_types::error::StorageError;
use prkdb_types::storage::{StorageAdapter, WriteAck, WriteOp};
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use tokio::sync::Semaphore;

#[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
#[collection(name = "members")]
struct Member {
    #[id]
    id: u64,
    #[index]
    role: String,
    #[index(unique)]
    email: String,
}

fn member(id: u64, role: &str, email: &str) -> Member {
    Member {
        id,
        role: role.into(),
        email: email.into(),
    }
}

/// An `IndexedStorage` and a name-API `PrkDb` over one map.
fn shared(ns: Option<&str>) -> (IndexedStorage<InMemoryAdapter>, PrkDb, InMemoryAdapter) {
    let storage = InMemoryAdapter::new();
    let mut builder = PrkDb::builder().with_storage(storage.clone());
    if let Some(ns) = ns {
        builder = builder.with_namespace(ns);
    }
    (
        IndexedStorage::new(Arc::new(storage.clone())),
        builder.build().unwrap(),
        storage,
    )
}

#[tokio::test]
async fn recreating_a_compound_index_replaces_its_entries() {
    let db = IndexedStorage::new(Arc::new(InMemoryAdapter::new()));
    db.insert_batch(&[member(1, "admin", "a"), member(2, "admin", "b")])
        .await
        .unwrap();
    let key = |m: &Member| vec![m.role.clone()];
    db.create_compound_index("by_role", key).await.unwrap();
    db.upsert(&member(1, "user", "a")).await.unwrap();
    assert_eq!(db.create_compound_index("by_role", key).await.unwrap(), 2);
    let found: Vec<Member> = db
        .query_compound("by_role", vec!["admin".to_string()])
        .await
        .unwrap();
    assert_eq!(found, [member(2, "admin", "b")], "no stale or repeated row");
}

#[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
struct Token {
    #[id]
    id: u64,
    #[index(unique)]
    serial: u128,
    #[index]
    delta: i128,
}

/// Integers past 64 bits were compared as `f64`: distinct unique values collided.
#[tokio::test]
async fn integers_beyond_64_bits_are_indexed_exactly() {
    let db = IndexedStorage::new(Arc::new(InMemoryAdapter::new()));
    let base = 1u128 << 100;
    let rows = [
        Token {
            id: 1,
            serial: base,
            delta: i128::MIN,
        },
        Token {
            id: 2,
            serial: base + 1,
            delta: i128::MIN + 1,
        },
        Token {
            id: 3,
            serial: u128::MAX,
            delta: -1,
        },
        Token {
            id: 4,
            serial: 7,
            delta: i128::MAX,
        },
    ];
    for row in &rows {
        db.insert(row).await.unwrap();
    }
    let found = db.query_by::<Token>("serial", &(base + 1)).await.unwrap();
    assert_eq!(found, [rows[1].clone()]);
    let err = db
        .insert(&Token {
            id: 5,
            serial: base,
            delta: 0,
        })
        .await
        .unwrap_err();
    assert!(matches!(err, StorageError::UniqueViolation { .. }), "{err}");
    let ids = |found: Vec<Token>| found.iter().map(|t| t.id).collect::<Vec<_>>();
    let found = db
        .query_range_lockfree::<Token>("delta", &i128::MIN, &i128::MAX)
        .await
        .unwrap();
    assert_eq!(ids(found), [1, 2, 3, 4], "in numeric order");
}

#[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
struct Route {
    #[id]
    id: u64,
    #[index(unique)]
    path: (String, Vec<u128>),
    #[index]
    span: [i128; 2],
}

/// Integers past 64 bits stay exact inside tuples and sequences too: neighbours are two
/// unique values, and ranges and exact lookups tell them apart, also after a reopen.
#[tokio::test]
async fn wide_integers_nested_in_index_values_are_exact() {
    let base = 1u128 << 100;
    let low = -(1i128 << 100);
    let route = |id, last: u128, span| Route {
        id,
        path: ("a".into(), vec![7, last]),
        span,
    };
    let storage = Arc::new(InMemoryAdapter::new());
    let db = IndexedStorage::new(storage.clone());
    db.insert(&route(1, base, [low - 1, 5])).await.unwrap();
    db.insert(&route(2, base + 1, [low, 1])).await.unwrap();
    db.insert(&route(3, base + 2, [low, 2])).await.unwrap();
    let error = db.insert(&route(4, base + 1, [0, 0])).await.unwrap_err();
    assert!(
        matches!(error, StorageError::UniqueViolation { .. }),
        "{error}"
    );
    for db in [db, IndexedStorage::new(storage)] {
        let ids = |found: Vec<Route>| found.iter().map(|r| r.id).collect::<Vec<_>>();
        let path = ("a".to_string(), vec![7, base + 1]);
        assert_eq!(ids(db.query_by("path", &path).await.unwrap()), [2]);
        let found = db
            .query_range("span", &[low, i128::MIN], &[low, 2])
            .await
            .unwrap();
        assert_eq!(ids(found), [2]);
    }
}

#[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
struct Item {
    #[id]
    id: u64,
    #[index]
    price: f64,
}

/// `{"price": 10}` and `{"price": 10.0}` are one number: integer bounds select floats.
#[tokio::test]
async fn numeric_queries_do_not_depend_on_the_bound_type() {
    let db = IndexedStorage::new(Arc::new(InMemoryAdapter::new()));
    for (id, price) in [(1, -3.5), (2, 10.0), (3, 12.5), (4, 50.5)] {
        db.insert(&Item { id, price }).await.unwrap();
    }
    let ids = |found: Vec<Item>| found.iter().map(|i| i.id).collect::<Vec<_>>();
    let range = db.query_range::<Item>("price", &10, &50).await.unwrap();
    assert_eq!(ids(range), [2, 3]);
    assert_eq!(ids(db.query_by::<Item>("price", &10).await.unwrap()), [2]);
}

/// Every float a record holds reads back unchanged and is found by its value.
#[tokio::test]
async fn floats_round_trip_through_storage_and_the_index() {
    let storage = Arc::new(InMemoryAdapter::new());
    let db = IndexedStorage::new(storage.clone());
    let mut state = 0x9e37_79b9_7f4a_7c15u64;
    let mut prices = Vec::new();
    while prices.len() < 2_000 {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        let price = f64::from_bits(state);
        if price.is_finite() {
            prices.push(price);
        }
    }
    let rows: Vec<Item> = (0..)
        .zip(prices)
        .map(|(id, price)| Item { id, price })
        .collect();
    db.insert_batch(&rows).await.unwrap();
    for row in &rows {
        assert_eq!(db.get::<Item>(&row.id).await.unwrap().as_ref(), Some(row));
        assert_eq!(
            db.query_by::<Item>("price", &row.price).await.unwrap(),
            std::slice::from_ref(row)
        );
    }
}

/// Collection ids are allocated per namespace, so two namespaces both have an id 1.
#[tokio::test]
async fn namespaces_over_one_storage_do_not_share_an_index() {
    let (typed, tenant, storage) = shared(Some("tenant"));
    tenant
        .put_collection_record("orders", "1", br#"{"id":"1"}"#)
        .await
        .unwrap();
    let plain = PrkDb::builder().with_storage(storage).build().unwrap();
    plain
        .put_collection_record("members", "9", br#"{"id":9,"role":"r","email":"n@x"}"#)
        .await
        .unwrap();
    typed.insert(&member(1, "admin", "a@x")).await.unwrap();
    let err = typed.insert(&member(2, "admin", "a@x")).await.unwrap_err();
    assert!(
        matches!(&err, StorageError::UniqueViolation { collection, .. } if collection == "members"),
        "{err}"
    );
    let err = plain
        .put_collection_record("members", "3", br#"{"id":3,"role":"r","email":"a@x"}"#)
        .await
        .expect_err("IndexedStorage manages `members`");
    assert!(
        err.to_string().contains("managed by IndexedStorage"),
        "{err}"
    );
    tenant
        .put_collection_record("orders", "2", br#"{"id":"2"}"#)
        .await
        .expect("another tenant's collection is not affected");
}

/// A query neither writes to storage nor takes the collection from the name API, and it
/// sees name-API writes made after it.
#[tokio::test]
async fn a_query_does_not_take_a_collection_from_the_name_api() {
    let (typed, names, storage) = shared(None);
    let put =
        |id: u64, role: &str| serde_json::to_vec(&member(id, role, &format!("{id}@x"))).unwrap();
    names
        .put_collection_record("members", "1", &put(1, "admin"))
        .await
        .unwrap();
    let keys = storage.count_prefix(b"").await.unwrap();
    let admins = || async {
        let mut found = typed.query_by::<Member>("role", &"admin").await.unwrap();
        found.sort_by_key(|m| m.id);
        found.iter().map(|m| m.id).collect::<Vec<_>>()
    };
    assert_eq!(admins().await.len(), 1);
    assert_eq!(
        storage.count_prefix(b"").await.unwrap(),
        keys,
        "a query writes nothing"
    );
    names
        .put_collection_record("members", "2", &put(2, "admin"))
        .await
        .unwrap();
    assert_eq!(admins().await.len(), 2, "the index follows name-API writes");

    // The first typed write takes the collection, knowing every record written before it.
    let err = typed.insert(&member(3, "user", "2@x")).await.unwrap_err();
    assert!(matches!(err, StorageError::UniqueViolation { .. }), "{err}");
    typed.insert(&member(3, "admin", "3@x")).await.unwrap();
    assert_eq!(admins().await.len(), 3);
    names
        .put_collection_record("members", "4", &put(4, "admin"))
        .await
        .expect_err("managed by IndexedStorage from here");
}

/// A record the type cannot decode fails typed access, but the name API that wrote it must
/// still be able to repair it.
#[tokio::test]
async fn an_undecodable_record_leaves_the_name_api_able_to_repair_it() {
    let (typed, names, _) = shared(None);
    names
        .put_collection_record("members", "1", br#"{"foo":1}"#)
        .await
        .unwrap();
    for _ in 0..2 {
        let err = typed.query_by::<Member>("role", &"r").await.unwrap_err();
        assert!(matches!(err, StorageError::Corruption(_)), "{err}");
        let err = typed.insert(&member(2, "r", "b@x")).await.unwrap_err();
        assert!(matches!(err, StorageError::Corruption(_)), "{err}");
    }
    names
        .delete_collection_record("members", "1")
        .await
        .expect("repair");
    typed.insert(&member(2, "r", "b@x")).await.unwrap();
    assert_eq!(
        typed.query_by::<Member>("role", &"r").await.unwrap(),
        [member(2, "r", "b@x")]
    );
}

/// Name-API writes racing the first typed writes: each lands and is indexed, or is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn adoption_races_with_name_writes_without_losing_index_entries() {
    for round in 0..40u64 {
        let (typed, names, _) = shared(None);
        let (typed, names) = (Arc::new(typed), Arc::new(names));
        names
            .put_collection_record("members", "0", br#"{"id":0,"role":"r","email":"0@x"}"#)
            .await
            .unwrap();
        if round % 2 == 0 {
            typed.query_by::<Member>("role", &"r").await.unwrap(); // loaded, not adopted
        }
        let mut tasks = Vec::new();
        for id in 1..12u64 {
            let (typed, names) = (typed.clone(), names.clone());
            tasks.push(tokio::spawn(async move {
                let row = member(id, "r", &format!("{}@x", id / 2));
                if id % 3 == 0 {
                    let _ = typed.insert(&row).await;
                } else {
                    let json = serde_json::to_vec(&row).unwrap();
                    let _ = names
                        .put_collection_record("members", &id.to_string(), &json)
                        .await;
                }
            }));
        }
        for task in tasks {
            task.await.unwrap();
        }
        typed.insert(&member(99, "r", "99@x")).await.unwrap();
        let indexed = typed.query_by::<Member>("role", &"r").await.unwrap().len();
        let stored = typed.count::<Member>().await.unwrap();
        assert_eq!(indexed, stored, "round {round}");
    }
}

/// What the typed crash harness defers to Task 2.18b: after a reopen, postings, ranges and
/// unique enforcement match the stored records.
#[tokio::test(flavor = "multi_thread")]
async fn indexes_match_storage_after_reopening_a_log_with_every_kind_of_write() {
    let dir = tempfile::tempdir().unwrap();
    let config = WalConfig {
        log_dir: dir.path().to_owned(),
        ..WalConfig::test_config()
    };
    {
        let db = IndexedStorage::new(Arc::new(WalStorageAdapter::new(config.clone()).unwrap()));
        let rows: Vec<_> = (0..40).map(|i| member(i, "a", &format!("{i}@x"))).collect();
        db.insert_batch(&rows).await.unwrap();
        db.upsert(&member(1, "b", "moved@x")).await.unwrap();
        db.delete(&member(2, "a", "2@x")).await.unwrap();
        // Swaps two unique values in one frame.
        db.upsert_batch(&[member(3, "a", "4@x"), member(4, "a", "3@x")])
            .await
            .unwrap();
        db.update_where::<Member, _, _>(|m| m.id >= 30, |m| m.role = "c".into())
            .await
            .unwrap();
        let mut tx = db.transaction();
        tx.delete(&member(5, "a", "5@x")).unwrap();
        tx.insert(&member(50, "b", "5@x")).unwrap();
        tx.commit().await.unwrap();
    }
    let db = IndexedStorage::new(Arc::new(
        WalStorageAdapter::open_async(config).await.unwrap(),
    ));
    let all: Vec<Member> = db.filter(|_: &Member| true).await.unwrap();
    assert_eq!(all.len(), 39);
    for m in &all {
        assert_eq!(
            db.query_by::<Member>("email", &m.email).await.unwrap(),
            std::slice::from_ref(m)
        );
        let taken = member(1_000, "z", &m.email);
        let err = db.insert(&taken).await.unwrap_err();
        assert!(matches!(err, StorageError::UniqueViolation { .. }), "{err}");
    }
    for role in ["a", "b", "c"] {
        let stored = all.iter().filter(|m| m.role == role).count();
        assert_eq!(
            db.query_by::<Member>("role", &role).await.unwrap().len(),
            stored
        );
        let range = db
            .query_range_lockfree::<Member>("role", &role, &role)
            .await
            .unwrap();
        assert_eq!(range.len(), stored);
    }
    for freed in ["1@x", "2@x"] {
        db.insert(&member(2_000, "z", freed))
            .await
            .expect("a freed value");
    }
}

/// Holds the catalog's ownership marker and one chosen write, as a WAL does: what was
/// queued lands even if the caller has stopped waiting.
#[derive(Clone)]
struct Held {
    inner: InMemoryAdapter,
    marker: Arc<Gate>,
    write: Arc<Gate>,
}

struct Gate {
    armed: AtomicBool,
    entered: Semaphore,
    release: Semaphore,
}

impl Gate {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            armed: AtomicBool::new(false),
            entered: Semaphore::new(0),
            release: Semaphore::new(0),
        })
    }

    async fn pass(&self) {
        if self.armed.swap(false, Ordering::SeqCst) {
            self.entered.add_permits(1);
            self.release.acquire().await.unwrap().forget();
        }
    }
}

#[async_trait::async_trait]
impl StorageAdapter for Held {
    async fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, StorageError> {
        self.inner.get(key).await
    }
    async fn put(&self, key: &[u8], value: &[u8]) -> Result<(), StorageError> {
        let (held, key, value) = (self.clone(), key.to_vec(), value.to_vec());
        tokio::spawn(async move {
            if key.windows(8).any(|w| w == b"indexed/") {
                held.marker.pass().await;
            }
            held.inner.put(&key, &value).await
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
    fn atomic_batches(&self) -> bool {
        true
    }
    async fn submit_batch(&self, ops: Vec<WriteOp>) -> Result<WriteAck, StorageError> {
        self.write.pass().await;
        self.inner.submit_batch(ops).await
    }
    fn allocation_lock(&self) -> Option<Arc<tokio::sync::Mutex<()>>> {
        self.inner.allocation_lock()
    }
}

/// Counting a prefix walks every key in the database, and scanning one also reads values.
/// Creating a collection counts once, to see that no stored key is in its range already
/// (KEY-23), and never scans; a write to a collection just created does neither.
#[tokio::test]
async fn creating_a_collection_counts_keys_once_and_never_scans() {
    struct NoScans(InMemoryAdapter, AtomicUsize);
    #[async_trait::async_trait]
    impl StorageAdapter for NoScans {
        async fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, StorageError> {
            self.0.get(key).await
        }
        async fn put(&self, key: &[u8], value: &[u8]) -> Result<(), StorageError> {
            self.0.put(key, value).await
        }
        async fn delete(&self, key: &[u8]) -> Result<(), StorageError> {
            self.0.delete(key).await
        }
        async fn scan_prefix(&self, _: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>, StorageError> {
            Err(StorageError::Internal("scanned the database".into()))
        }
        async fn count_prefix(&self, prefix: &[u8]) -> Result<usize, StorageError> {
            self.1.fetch_add(1, Ordering::SeqCst);
            self.0.count_prefix(prefix).await
        }
        fn atomic_batches(&self) -> bool {
            true
        }
        async fn submit_batch(&self, ops: Vec<WriteOp>) -> Result<WriteAck, StorageError> {
            self.0.submit_batch(ops).await
        }
        fn allocation_lock(&self) -> Option<Arc<tokio::sync::Mutex<()>>> {
            self.0.allocation_lock()
        }
    }
    let storage = Arc::new(NoScans(InMemoryAdapter::new(), AtomicUsize::new(0)));
    let counts = || storage.1.load(Ordering::SeqCst);
    let db = IndexedStorage::new(storage.clone());
    db.insert(&member(1, "r", "a@x")).await.unwrap();
    assert_eq!(counts(), 1);
    let err = db.insert(&member(2, "r", "a@x")).await.unwrap_err();
    assert!(matches!(err, StorageError::UniqueViolation { .. }), "{err}");
    let mut tx = db.transaction();
    tx.insert(&Item { id: 1, price: 1.0 }).unwrap();
    tx.insert(&Item { id: 2, price: 2.0 }).unwrap();
    tx.commit().await.unwrap();
    assert_eq!(db.query_by::<Item>("price", &2).await.unwrap().len(), 1);
    assert_eq!(counts(), 2, "two collections");
}

/// The first typed write is cancelled while its ownership marker is queued, and a
/// name-based write slips in before the marker lands. The retry must see that write.
#[tokio::test]
async fn a_retry_after_a_cancelled_adoption_sees_every_name_write() {
    let storage = Held {
        inner: InMemoryAdapter::new(),
        marker: Gate::new(),
        write: Gate::new(),
    };
    let typed = Arc::new(IndexedStorage::new(Arc::new(storage.clone())));
    let names = Arc::new(
        PrkDb::builder()
            .with_storage(storage.clone())
            .build()
            .unwrap(),
    );
    let json = |m: &Member| serde_json::to_vec(m).unwrap();
    names
        .put_collection_record("members", "0", &json(&member(0, "r", "0@x")))
        .await
        .unwrap();

    storage.marker.armed.store(true, Ordering::SeqCst);
    let insert = |m: Member| {
        let typed = typed.clone();
        tokio::spawn(async move { typed.insert(&m).await })
    };
    let first = insert(member(2, "r", "dup@x"));
    storage.marker.entered.acquire().await.unwrap().forget();
    first.abort();
    assert!(first.await.unwrap_err().is_cancelled());

    storage.write.armed.store(true, Ordering::SeqCst);
    let name_write = {
        let (names, json) = (names.clone(), json(&member(1, "r", "dup@x")));
        tokio::spawn(async move { names.put_collection_record("members", "1", &json).await })
    };
    storage.write.entered.acquire().await.unwrap().forget();
    let before = storage.count_prefix(b"").await.unwrap();
    storage.marker.release.add_permits(1);
    while storage.count_prefix(b"").await.unwrap() == before {
        tokio::task::yield_now().await;
    }

    let retry = insert(member(2, "r", "dup@x"));
    for _ in 0..100 {
        tokio::task::yield_now().await; // as far as the retry gets with the name write out
    }
    storage.write.release.add_permits(1);
    name_write.await.unwrap().unwrap();
    let outcome = retry.await.unwrap();
    assert!(
        matches!(outcome, Err(StorageError::UniqueViolation { .. })),
        "{outcome:?}"
    );
    let holders = typed.filter(|m: &Member| m.email == "dup@x").await.unwrap();
    assert_eq!(holders, [member(1, "r", "dup@x")]);
}

/// A record whose value moves within the queried range is in the range throughout: every
/// query returns it, once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_range_query_returns_each_moving_record_exactly_once() {
    let db = Arc::new(IndexedStorage::new(Arc::new(InMemoryAdapter::new())));
    let rows = 8u64;
    for id in 0..rows {
        db.insert(&Item { id, price: 0.0 }).await.unwrap();
    }
    let stop = Arc::new(AtomicBool::new(false));
    let movers: Vec<_> = (0..rows)
        .map(|id| {
            let (db, stop) = (db.clone(), stop.clone());
            tokio::spawn(async move {
                let mut step = id;
                while !stop.load(Ordering::Relaxed) {
                    step += 1;
                    let price = (step % 1_000) as f64;
                    db.upsert(&Item { id, price }).await.unwrap();
                    tokio::task::yield_now().await;
                }
            })
        })
        .collect();
    let mut wrong = Vec::new();
    for _ in 0..2_000 {
        let found = db.query_range::<Item>("price", &0, &1_000).await.unwrap();
        let mut ids: Vec<_> = found.iter().map(|i| i.id).collect();
        ids.sort_unstable();
        if ids != (0..rows).collect::<Vec<_>>() {
            wrong.push(ids);
        }
    }
    stop.store(true, Ordering::Relaxed);
    for mover in movers {
        mover.await.unwrap();
    }
    assert!(wrong.is_empty(), "{} of 2000: {:?}", wrong.len(), wrong[0]);
}
