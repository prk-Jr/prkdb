use prkdb::indexed_storage::IndexedStorage;
use prkdb::storage::WalStorageAdapter;
use prkdb_core::wal::WalConfig;
use prkdb_macros::Collection;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tempfile::tempdir;

#[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
struct TestUser {
    #[id]
    id: String,
    #[index]
    score: i32,
    #[index]
    email: String,
}

#[tokio::test(flavor = "multi_thread")]
async fn test_persistence_and_index_recovery() {
    let temp_dir = tempdir().unwrap();
    let config = WalConfig {
        log_dir: temp_dir.path().to_path_buf(),
        ..WalConfig::default()
    };

    // 1. Create DB and insert data
    {
        let storage = Arc::new(WalStorageAdapter::new(config.clone()).unwrap());
        let db = IndexedStorage::new(storage);

        let users = vec![
            TestUser {
                id: "u1".into(),
                score: 100,
                email: "u1@test.com".into(),
            },
            TestUser {
                id: "u2".into(),
                score: 200,
                email: "u2@test.com".into(),
            },
            TestUser {
                id: "u3".into(),
                score: 300,
                email: "u3@test.com".into(),
            },
        ];
        db.insert_batch(&users).await.unwrap();

        // Ensure data is on disk
        // WalStorageAdapter usually persists immediately or soon
        // Save indexes before closing
        db.save_indexes(temp_dir.path().join("indexes.db"))
            .await
            .unwrap();
    }

    // 2. Re-open DB and verify data + indexes
    {
        // Use open_async() to recover existing data from WAL without blocking the test runtime
        let storage = Arc::new(WalStorageAdapter::open_async(config).await.unwrap());
        let db = IndexedStorage::new(storage);

        // Load indexes
        db.load_indexes(temp_dir.path().join("indexes.db"))
            .await
            .unwrap();

        // Verify Get
        let u1 = db
            .get::<TestUser>(&"u1".to_string())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(u1.score, 100);

        // Verify Index Query (lock-free)
        let high_scores: Vec<TestUser> =
            db.query_range_lockfree("score", &150, &350).await.unwrap();
        assert_eq!(high_scores.len(), 2); // u2 and u3

        let by_email: Vec<TestUser> = db.query_by("email", &"u2@test.com").await.unwrap();
        assert_eq!(by_email.len(), 1);
        assert_eq!(by_email[0].id, "u2");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_transaction_rollback_persistence() {
    let temp_dir = tempdir().unwrap();
    let config = WalConfig {
        log_dir: temp_dir.path().to_path_buf(),
        ..WalConfig::default()
    };

    let storage = Arc::new(WalStorageAdapter::new(config).unwrap());
    let db = IndexedStorage::new(storage);

    let mut tx = db.transaction();
    tx.insert(&TestUser {
        id: "tx_user".into(),
        score: 50,
        email: "tx@test.com".into(),
    })
    .unwrap();
    tx.savepoint("sp1");
    tx.insert(&TestUser {
        id: "tx_user_2".into(),
        score: 60,
        email: "tx2@test.com".into(),
    })
    .unwrap();
    tx.rollback_to("sp1").unwrap();
    tx.commit().await.unwrap();

    // Verify only tx_user exists
    assert!(db
        .get::<TestUser>(&"tx_user".to_string())
        .await
        .unwrap()
        .is_some());
    assert!(db
        .get::<TestUser>(&"tx_user_2".to_string())
        .await
        .unwrap()
        .is_none());
}

#[tokio::test(flavor = "multi_thread")]
async fn test_range_query_pagination_integration() {
    let temp_dir = tempdir().unwrap();
    let config = WalConfig {
        log_dir: temp_dir.path().to_path_buf(),
        ..WalConfig::default()
    };

    let storage = Arc::new(WalStorageAdapter::new(config).unwrap());
    let db = IndexedStorage::new(storage);

    // Insert 50 users
    let users: Vec<TestUser> = (0..50)
        .map(|i| TestUser {
            id: format!("{:03}", i),
            score: i,
            email: format!("u{}@test.com", i),
        })
        .collect();
    db.insert_batch(&users).await.unwrap();

    // Range query pagination is not implemented yet, so this integration test
    // only verifies the lock-free range query path returns the expected window.
    let range_res: Vec<TestUser> = db.query_range_lockfree("score", &10, &19).await.unwrap();
    assert_eq!(range_res.len(), 10);
    for u in range_res {
        assert!(u.score >= 10 && u.score <= 19);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_transaction_updates_lockfree_index() {
    let temp_dir = tempdir().unwrap();
    let config = WalConfig {
        log_dir: temp_dir.path().to_path_buf(),
        ..WalConfig::default()
    };

    let storage = Arc::new(WalStorageAdapter::new(config).unwrap());
    let db = IndexedStorage::new(storage);

    let mut tx = db.transaction();
    tx.insert(&TestUser {
        id: "tx_lockfree".into(),
        score: 999,
        email: "lockfree@test.com".into(),
    })
    .unwrap();
    tx.commit().await.unwrap();

    // Verify lock-free query finds it immediately
    // Note: Range must be within same digit count because serde_json serializes numbers as strings
    // and "999" > "1000" lexicographically.
    let res: Vec<TestUser> = db.query_range_lockfree("score", &990, &999).await.unwrap();
    assert_eq!(res.len(), 1);
    assert_eq!(res[0].id, "tx_lockfree");
}

// ---------------------------------------------------------------------------
// KEY-02 / KEY-04: index maintenance from the prior record, unique enforcement,
// indexes rebuilt from storage.
// ---------------------------------------------------------------------------

use prkdb::storage::InMemoryAdapter;
use prkdb_types::error::StorageError;

#[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
struct Account {
    #[id]
    id: u64,
    #[index]
    role: String,
    #[index(unique)]
    email: String,
}

fn acct(id: u64, role: &str, email: &str) -> Account {
    Account {
        id,
        role: role.into(),
        email: email.into(),
    }
}

fn is_unique_violation(err: &StorageError, field: &str) -> bool {
    matches!(err, StorageError::UniqueViolation { field: f, .. } if f == field)
}

fn wal(dir: &std::path::Path) -> WalConfig {
    WalConfig {
        log_dir: dir.to_path_buf(),
        ..WalConfig::test_config()
    }
}

/// KEY-02: an upsert moves the record to its new index value and out of the old one.
#[tokio::test]
async fn upsert_moves_the_record_to_its_new_index_value() {
    let db = IndexedStorage::new(Arc::new(InMemoryAdapter::new()));
    db.insert(&acct(1, "admin", "a@x")).await.unwrap();
    db.upsert(&acct(1, "user", "a@x")).await.unwrap();
    assert!(db
        .query_by::<Account>("role", &"admin")
        .await
        .unwrap()
        .is_empty());
    assert_eq!(
        db.query_by::<Account>("role", &"user").await.unwrap(),
        vec![acct(1, "user", "a@x")]
    );
}

#[tokio::test]
async fn insert_over_an_existing_id_replaces_its_index_entries() {
    let db = IndexedStorage::new(Arc::new(InMemoryAdapter::new()));
    db.insert(&acct(1, "admin", "a@x")).await.unwrap();
    db.insert(&acct(1, "user", "b@x")).await.unwrap();
    assert!(db
        .query_by::<Account>("role", &"admin")
        .await
        .unwrap()
        .is_empty());
    assert!(db
        .query_by::<Account>("email", &"a@x")
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn a_unique_index_rejects_a_duplicate_without_writing() {
    let db = IndexedStorage::new(Arc::new(InMemoryAdapter::new()));
    db.insert(&acct(1, "admin", "a@x")).await.unwrap();
    let err = db
        .insert(&acct(2, "user", "a@x"))
        .await
        .expect_err("duplicate email");
    assert!(is_unique_violation(&err, "email"), "{err}");
    assert!(
        db.get::<Account>(&2).await.unwrap().is_none(),
        "no partial write"
    );
    assert!(
        db.query_by::<Account>("role", &"user")
            .await
            .unwrap()
            .is_empty(),
        "no index residue"
    );
}

#[tokio::test]
async fn a_unique_index_allows_rewriting_the_same_record() {
    let db = IndexedStorage::new(Arc::new(InMemoryAdapter::new()));
    db.insert(&acct(1, "admin", "a@x")).await.unwrap();
    db.upsert(&acct(1, "owner", "a@x")).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_inserts_of_one_unique_value_admit_exactly_one() {
    let db = Arc::new(IndexedStorage::new(Arc::new(InMemoryAdapter::new())));
    let tasks: Vec<_> = (0..16u64)
        .map(|id| {
            let db = db.clone();
            tokio::spawn(async move { db.insert(&acct(id, "r", "same@x")).await })
        })
        .collect();
    let mut ok = 0;
    for t in tasks {
        match t.await.unwrap() {
            Ok(()) => ok += 1,
            Err(e) => assert!(is_unique_violation(&e, "email"), "{e}"),
        }
    }
    assert_eq!(ok, 1);
    assert_eq!(
        db.query_by::<Account>("email", &"same@x")
            .await
            .unwrap()
            .len(),
        1
    );
}

/// Two `IndexedStorage`s over one storage enforce one unique index, not one each.
#[tokio::test]
async fn two_indexed_storages_over_one_storage_share_unique_enforcement() {
    let storage = Arc::new(InMemoryAdapter::new());
    let a = IndexedStorage::new(storage.clone());
    let b = IndexedStorage::new(storage);
    a.insert(&acct(1, "r", "a@x")).await.unwrap();
    let err = b.insert(&acct(2, "r", "a@x")).await.expect_err("duplicate");
    assert!(is_unique_violation(&err, "email"), "{err}");
    assert_eq!(b.query_by::<Account>("role", &"r").await.unwrap().len(), 1);
}

/// Freeing a unique value and taking it in one call is allowed; two records of one
/// batch taking the same value are not, and nothing of that batch is written.
#[tokio::test]
async fn batches_check_unique_values_against_the_batch_and_the_store() {
    let db = IndexedStorage::new(Arc::new(InMemoryAdapter::new()));
    db.insert_batch(&[acct(1, "r", "a@x"), acct(2, "r", "b@x")])
        .await
        .unwrap();
    // Swap the two emails in one batch.
    db.upsert_batch(&[acct(1, "r", "b@x"), acct(2, "r", "a@x")])
        .await
        .unwrap();
    assert_eq!(
        db.query_by::<Account>("email", &"a@x").await.unwrap(),
        vec![acct(2, "r", "a@x")]
    );
    let err = db
        .insert_batch(&[acct(3, "n", "c@x"), acct(4, "n", "c@x")])
        .await
        .expect_err("duplicate inside the batch");
    assert!(is_unique_violation(&err, "email"), "{err}");
    assert!(db.get::<Account>(&3).await.unwrap().is_none());
    let err = db
        .insert_batch(&[acct(5, "n", "e@x"), acct(6, "n", "a@x")])
        .await
        .expect_err("duplicate of a stored record");
    assert!(is_unique_violation(&err, "email"), "{err}");
    assert!(db.get::<Account>(&5).await.unwrap().is_none());
    assert!(db
        .query_by::<Account>("role", &"n")
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn a_transaction_with_a_unique_violation_writes_nothing() {
    let db = IndexedStorage::new(Arc::new(InMemoryAdapter::new()));
    db.insert(&acct(1, "r", "a@x")).await.unwrap();
    let mut tx = db.transaction();
    tx.insert(&acct(2, "t", "b@x")).unwrap();
    tx.insert(&acct(3, "t", "a@x")).unwrap();
    let err = tx.commit().await.expect_err("duplicate");
    assert!(is_unique_violation(&err, "email"), "{err}");
    assert!(db.get::<Account>(&2).await.unwrap().is_none());
    // Deleting the holder and taking its value in one transaction is fine.
    let mut tx = db.transaction();
    tx.delete(&acct(1, "r", "a@x")).unwrap();
    tx.insert(&acct(3, "t", "a@x")).unwrap();
    tx.commit().await.unwrap();
    assert_eq!(
        db.query_by::<Account>("email", &"a@x").await.unwrap(),
        vec![acct(3, "t", "a@x")]
    );
}

/// `update`, `update_where`, `delete_where` and `delete` all index from the stored
/// record, whatever the caller passes.
#[tokio::test]
async fn every_write_path_maintains_the_index() {
    let db = IndexedStorage::new(Arc::new(InMemoryAdapter::new()));
    db.insert_batch(&[
        acct(1, "a", "1@x"),
        acct(2, "a", "2@x"),
        acct(3, "b", "3@x"),
    ])
    .await
    .unwrap();
    db.update::<Account, _>(&1, |r| r.role = "c".into())
        .await
        .unwrap();
    assert_eq!(db.query_by::<Account>("role", &"c").await.unwrap().len(), 1);
    assert_eq!(db.query_by::<Account>("role", &"a").await.unwrap().len(), 1);
    let n = db
        .update_where::<Account, _, _>(|r| r.role == "a", |r| r.role = "d".into())
        .await
        .unwrap();
    assert_eq!(n, 1);
    assert!(db
        .query_by::<Account>("role", &"a")
        .await
        .unwrap()
        .is_empty());
    let n = db
        .delete_where::<Account, _>(|r| r.role == "b")
        .await
        .unwrap();
    assert_eq!(n, 1);
    assert!(db
        .query_by::<Account>("email", &"3@x")
        .await
        .unwrap()
        .is_empty());
    // A stale copy of the record still deletes its stored index entries.
    db.delete(&acct(1, "stale", "stale@x")).await.unwrap();
    assert!(db
        .query_by::<Account>("role", &"c")
        .await
        .unwrap()
        .is_empty());
    // The freed unique value can be taken again.
    db.insert(&acct(9, "z", "1@x")).await.unwrap();
    let err = db
        .update::<Account, _>(&2, |r| r.email = "1@x".into())
        .await
        .expect_err("update into a taken unique value");
    assert!(is_unique_violation(&err, "email"), "{err}");
    assert_eq!(
        db.get::<Account>(&2).await.unwrap().unwrap().email,
        "2@x",
        "the failed update wrote nothing"
    );
}

#[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
struct Reading {
    #[id]
    id: u64,
    #[index]
    value: i64,
    #[index]
    label: String,
}

/// Index values sort as the values do (not as their JSON text), so range queries span
/// digit counts and signs, and prefix queries match prefixes.
#[tokio::test]
async fn index_range_and_prefix_queries_follow_value_order() {
    let db = IndexedStorage::new(Arc::new(InMemoryAdapter::new()));
    let values = [-100i64, -5, 0, 9, 10, 99, 100, 1000];
    let rows: Vec<Reading> = values
        .iter()
        .enumerate()
        .map(|(i, v)| Reading {
            id: i as u64,
            value: *v,
            label: format!("l{v}"),
        })
        .collect();
    db.insert_batch(&rows).await.unwrap();
    let mut got: Vec<i64> = db
        .query_range_lockfree::<Reading>("value", &-5, &100)
        .await
        .unwrap()
        .into_iter()
        .map(|r| r.value)
        .collect();
    got.sort();
    assert_eq!(got, vec![-5, 0, 9, 10, 99, 100]);
    let mut got: Vec<i64> = db
        .query_range::<Reading>("value", &-100, &10)
        .await
        .unwrap()
        .into_iter()
        .map(|r| r.value)
        .collect();
    got.sort();
    assert_eq!(got, vec![-100, -5, 0, 9], "half-open");
    // An i32 literal finds an i64 field: integer width does not matter.
    assert_eq!(
        db.query_by::<Reading>("value", &9i32).await.unwrap().len(),
        1
    );
    let mut got: Vec<String> = db
        .query_prefix::<Reading>("label", "l1")
        .await
        .unwrap()
        .into_iter()
        .map(|r| r.label)
        .collect();
    got.sort();
    assert_eq!(got, vec!["l10", "l100", "l1000"]);
}

/// KEY-04: after a reopen the indexes are rebuilt from the stored records, and the
/// unique index sees the records written before the restart.
#[tokio::test(flavor = "multi_thread")]
async fn indexes_and_unique_checks_see_records_written_before_a_reopen() {
    let dir = tempdir().unwrap();
    {
        let db = IndexedStorage::new(Arc::new(WalStorageAdapter::new(wal(dir.path())).unwrap()));
        db.insert(&acct(1, "admin", "a@x")).await.unwrap();
        db.upsert(&acct(1, "user", "a@x")).await.unwrap();
        db.insert(&acct(2, "user", "b@x")).await.unwrap();
        db.delete(&acct(2, "user", "b@x")).await.unwrap();
        db.inner().flush().await.unwrap();
    }
    let db = IndexedStorage::new(Arc::new(
        WalStorageAdapter::open_async(wal(dir.path()))
            .await
            .unwrap(),
    ));
    assert_eq!(
        db.query_by::<Account>("role", &"user").await.unwrap(),
        vec![acct(1, "user", "a@x")]
    );
    assert!(db
        .query_by::<Account>("role", &"admin")
        .await
        .unwrap()
        .is_empty());
    let err = db
        .insert(&acct(3, "x", "a@x"))
        .await
        .expect_err("duplicate");
    assert!(is_unique_violation(&err, "email"), "{err}");
    db.insert(&acct(3, "x", "b@x")).await.unwrap();
}

/// A saved index file is a warm start at most: a file older than the data must not
/// hide records or let a duplicate through.
#[tokio::test(flavor = "multi_thread")]
async fn a_stale_index_file_does_not_override_the_stored_records() {
    let dir = tempdir().unwrap();
    let file = dir.path().join("indexes.db");
    let db = IndexedStorage::new(Arc::new(InMemoryAdapter::new()));
    db.insert(&acct(1, "admin", "a@x")).await.unwrap();
    db.save_indexes(&file).await.unwrap();
    db.upsert(&acct(1, "user", "b@x")).await.unwrap();
    db.load_indexes(&file).await.unwrap();
    assert_eq!(
        db.query_by::<Account>("role", &"user").await.unwrap(),
        vec![acct(1, "user", "b@x")]
    );
    assert!(db
        .query_by::<Account>("role", &"admin")
        .await
        .unwrap()
        .is_empty());
    let err = db
        .insert(&acct(2, "x", "b@x"))
        .await
        .expect_err("duplicate");
    assert!(is_unique_violation(&err, "email"), "{err}");
}

// ---------------------------------------------------------------------------
// The write lock covers the unique check and the write's ordering, not its
// durability: writers share WAL syncs, and in-flight unique claims hold.
// ---------------------------------------------------------------------------

use prkdb_types::storage::{StorageAdapter, WriteAck, WriteOp};
use std::sync::atomic::{AtomicBool, Ordering};

/// 64 concurrent inserts of one unique value on a Durable WAL: exactly one wins.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn concurrent_durable_inserts_of_one_unique_value_admit_exactly_one() {
    let dir = tempdir().unwrap();
    let db = Arc::new(IndexedStorage::new(Arc::new(
        WalStorageAdapter::new(wal(dir.path())).unwrap(),
    )));
    let tasks: Vec<_> = (0..64u64)
        .map(|id| {
            let db = db.clone();
            tokio::spawn(async move { db.insert(&acct(id, "r", "same@x")).await })
        })
        .collect();
    let mut ok = 0;
    for t in tasks {
        match t.await.unwrap() {
            Ok(()) => ok += 1,
            Err(e) => assert!(is_unique_violation(&e, "email"), "{e}"),
        }
    }
    assert_eq!(ok, 1);
    assert_eq!(db.count::<Account>().await.unwrap(), 1);
    assert_eq!(
        db.query_by::<Account>("email", &"same@x")
            .await
            .unwrap()
            .len(),
        1
    );
}

/// An adapter whose acknowledgements complete only once `parties` of them are waiting
/// at the same time, or that fails the next acknowledgement (writing or not).
struct Gate {
    inner: InMemoryAdapter,
    barrier: Option<Arc<tokio::sync::Barrier>>,
    fail_next: AtomicBool,
    fail_writes: bool,
}

impl Gate {
    fn new(parties: Option<usize>) -> Self {
        Self {
            inner: InMemoryAdapter::new(),
            barrier: parties.map(|n| Arc::new(tokio::sync::Barrier::new(n))),
            fail_next: AtomicBool::new(false),
            fail_writes: false,
        }
    }
}

#[async_trait::async_trait]
impl StorageAdapter for Gate {
    async fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, StorageError> {
        self.inner.get(key).await
    }
    async fn put(&self, key: &[u8], value: &[u8]) -> Result<(), StorageError> {
        self.inner.put(key, value).await
    }
    async fn delete(&self, key: &[u8]) -> Result<(), StorageError> {
        self.inner.delete(key).await
    }
    async fn scan_prefix(&self, p: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>, StorageError> {
        self.inner.scan_prefix(p).await
    }
    async fn count_prefix(&self, p: &[u8]) -> Result<usize, StorageError> {
        self.inner.count_prefix(p).await
    }
    fn allocation_lock(&self) -> Option<Arc<tokio::sync::Mutex<()>>> {
        self.inner.allocation_lock()
    }
    fn atomic_batches(&self) -> bool {
        true
    }
    async fn submit_batch(&self, ops: Vec<WriteOp>) -> Result<WriteAck, StorageError> {
        let fail = self.fail_next.swap(false, Ordering::SeqCst);
        if !fail || self.fail_writes {
            self.inner.submit_batch(ops).await?.await?;
        }
        let barrier = self.barrier.clone();
        Ok(WriteAck::pending(async move {
            if fail {
                return Err(StorageError::WriteNotConfirmed("injected".into()));
            }
            if let Some(barrier) = barrier {
                barrier.wait().await;
            }
            Ok(())
        }))
    }
}

/// Writers to one collection wait for their acknowledgements concurrently: with the lock
/// held across the acknowledgement, the gate (which needs all eight waiting at once)
/// would never open.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writers_to_one_collection_await_acknowledgements_concurrently() {
    let db = Arc::new(IndexedStorage::new(Arc::new(Gate::new(Some(8)))));
    let tasks: Vec<_> = (0..8u64)
        .map(|id| {
            let db = db.clone();
            tokio::spawn(async move { db.insert(&acct(id, "r", &format!("{id}@x"))).await })
        })
        .collect();
    let all = async {
        for t in tasks {
            t.await.unwrap().unwrap();
        }
    };
    tokio::time::timeout(std::time::Duration::from_secs(10), all)
        .await
        .expect("acknowledgements were serialized");
    assert_eq!(db.query_by::<Account>("role", &"r").await.unwrap().len(), 8);
}

/// While a write is in flight its unique values are claimed: a second writer of the same
/// value is refused, and the record is not visible in the index until acknowledged.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_in_flight_write_claims_its_unique_values() {
    let db = Arc::new(IndexedStorage::new(Arc::new(Gate::new(Some(2)))));
    let first = {
        let db = db.clone();
        tokio::spawn(async move { db.insert(&acct(1, "r", "a@x")).await })
    };
    // Let the first write reach its acknowledgement (it waits there for a partner).
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert!(
        db.query_by::<Account>("email", &"a@x")
            .await
            .unwrap()
            .is_empty(),
        "not visible in the index before its acknowledgement"
    );
    let err = db
        .insert(&acct(2, "r", "a@x"))
        .await
        .expect_err("claimed by the in-flight write");
    assert!(is_unique_violation(&err, "email"), "{err}");
    // Release the first write with a partner on another value.
    db.insert(&acct(3, "r", "c@x")).await.unwrap();
    first.await.unwrap().unwrap();
    assert_eq!(
        db.query_by::<Account>("email", &"a@x").await.unwrap().len(),
        1
    );
}

/// A write that fails after it was submitted releases its claims; whether it landed is
/// unknown, so the indexes are rebuilt from storage and the next check uses the truth.
#[tokio::test]
async fn a_failed_write_releases_its_claims_and_the_index_is_rebuilt() {
    for landed in [false, true] {
        let gate = Gate {
            fail_writes: landed,
            ..Gate::new(None)
        };
        gate.fail_next.store(true, Ordering::SeqCst);
        let db = IndexedStorage::new(Arc::new(gate));
        db.insert(&acct(1, "r", "a@x"))
            .await
            .expect_err("injected failure");
        let second = db.insert(&acct(2, "r", "a@x")).await;
        if landed {
            let err = second.expect_err("the failed write landed: a@x is taken");
            assert!(is_unique_violation(&err, "email"), "{err}");
            assert_eq!(
                db.query_by::<Account>("email", &"a@x").await.unwrap(),
                vec![acct(1, "r", "a@x")]
            );
        } else {
            second.expect("the failed write did not land: a@x is free");
            assert_eq!(
                db.query_by::<Account>("email", &"a@x").await.unwrap(),
                vec![acct(2, "r", "a@x")]
            );
        }
    }
}

/// A read-modify-write sees an in-flight write to the same key, so a concurrent update
/// is not lost and index deltas start from the right prior record.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn concurrent_updates_of_one_record_are_not_lost() {
    #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    struct Counter {
        #[id]
        id: u64,
        #[index]
        n: u64,
    }
    let dir = tempdir().unwrap();
    let db = Arc::new(IndexedStorage::new(Arc::new(
        WalStorageAdapter::new(wal(dir.path())).unwrap(),
    )));
    db.insert(&Counter { id: 1, n: 0 }).await.unwrap();
    let tasks: Vec<_> = (0..32)
        .map(|_| {
            let db = db.clone();
            tokio::spawn(async move { db.update::<Counter, _>(&1, |c| c.n += 1).await })
        })
        .collect();
    for t in tasks {
        t.await.unwrap().unwrap();
    }
    assert_eq!(db.get::<Counter>(&1).await.unwrap().unwrap().n, 32);
    assert_eq!(db.query_by::<Counter>("n", &32).await.unwrap().len(), 1);
    for stale in 0..32u64 {
        assert!(
            db.query_by::<Counter>("n", &stale)
                .await
                .unwrap()
                .is_empty(),
            "{stale}"
        );
    }
}

// ---------------------------------------------------------------------------
// Review of Task 2.17: writes whose acknowledgement fails, is cancelled, or lands late.
// ---------------------------------------------------------------------------

mod late_acks {
    use super::*;
    use std::sync::atomic::{AtomicU64, AtomicU8, AtomicUsize};
    use std::time::Duration;

    #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    struct LateAccount {
        #[id]
        id: u64,
        #[index]
        role: String,
        #[index(unique)]
        email: String,
    }

    #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    struct LatePlain {
        #[id]
        id: u64,
        v: String,
    }

    fn acct(id: u64, email: &str) -> LateAccount {
        LateAccount {
            id,
            role: "r".into(),
            email: email.into(),
        }
    }

    const LAND_LATER: u8 = 1;
    const SLOW_ACK: u8 = 3;

    /// Controls when a write lands and is acknowledged. Mode 0: applied when the ack is
    /// awaited, after `delay_ms`. `LAND_LATER`: the ack fails `WriteNotConfirmed` at once
    /// and the write lands 300 ms later (a WAL client timeout on a write the writer still
    /// holds). `SLOW_ACK`: applied and acknowledged 300 ms after submit. `barrier` waits
    /// for every late write, as the WAL's does.
    struct Late {
        inner: Arc<InMemoryAdapter>,
        mode: AtomicU8,
        delay_ms: u64,
        get_many_sleep_ms: AtomicU64,
        landing: Arc<AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl StorageAdapter for Late {
        async fn get(&self, k: &[u8]) -> Result<Option<Vec<u8>>, StorageError> {
            self.inner.get(k).await
        }
        async fn get_many(&self, keys: Vec<Vec<u8>>) -> Result<Vec<Option<Vec<u8>>>, StorageError> {
            let r = self.inner.get_many(keys).await;
            let ms = self.get_many_sleep_ms.load(Ordering::SeqCst);
            if ms > 0 {
                tokio::time::sleep(Duration::from_millis(ms)).await;
            }
            r
        }
        async fn put(&self, k: &[u8], v: &[u8]) -> Result<(), StorageError> {
            self.inner.put(k, v).await
        }
        async fn delete(&self, k: &[u8]) -> Result<(), StorageError> {
            self.inner.delete(k).await
        }
        async fn scan_prefix(&self, p: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>, StorageError> {
            self.inner.scan_prefix(p).await
        }
        async fn count_prefix(&self, p: &[u8]) -> Result<usize, StorageError> {
            self.inner.count_prefix(p).await
        }
        fn allocation_lock(&self) -> Option<Arc<tokio::sync::Mutex<()>>> {
            self.inner.allocation_lock()
        }
        async fn barrier(&self) -> Result<(), StorageError> {
            while self.landing.load(Ordering::SeqCst) > 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            Ok(())
        }
        fn atomic_batches(&self) -> bool {
            true
        }
        async fn submit_batch(&self, ops: Vec<WriteOp>) -> Result<WriteAck, StorageError> {
            let mode = self.mode.swap(0, Ordering::SeqCst);
            let inner = self.inner.clone();
            let delay = self.delay_ms;
            match mode {
                LAND_LATER => {
                    let landing = self.landing.clone();
                    landing.fetch_add(1, Ordering::SeqCst);
                    tokio::spawn(async move {
                        tokio::time::sleep(Duration::from_millis(300)).await;
                        inner.submit_batch(ops).await.unwrap().await.unwrap();
                        landing.fetch_sub(1, Ordering::SeqCst);
                    });
                    Ok(WriteAck::pending(async {
                        Err(StorageError::WriteNotConfirmed("timeout".into()))
                    }))
                }
                SLOW_ACK => Ok(WriteAck::pending(async move {
                    tokio::time::sleep(Duration::from_millis(300)).await;
                    inner.submit_batch(ops).await?.await
                })),
                _ => Ok(WriteAck::pending(async move {
                    if delay > 0 {
                        tokio::time::sleep(Duration::from_millis(delay)).await;
                    }
                    inner.submit_batch(ops).await?.await
                })),
            }
        }
    }

    fn late(delay_ms: u64) -> Arc<Late> {
        Arc::new(Late {
            inner: Arc::new(InMemoryAdapter::new()),
            mode: AtomicU8::new(0),
            delay_ms,
            get_many_sleep_ms: AtomicU64::new(0),
            landing: Arc::new(AtomicUsize::new(0)),
        })
    }

    /// Review finding 1: a write whose ack failed but which lands later keeps its unique
    /// claim (and the collection is not rebuilt) until a storage barrier issued after it
    /// completes, so a second writer of the value is refused.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_late_landing_write_keeps_its_unique_value() {
        let a = late(0);
        let db = IndexedStorage::new(a.clone());
        db.insert(&acct(100, "seed@x")).await.unwrap();
        a.mode.store(LAND_LATER, Ordering::SeqCst);
        assert!(db.insert(&acct(1, "dup@x")).await.is_err());
        let err = db
            .insert(&acct(2, "dup@x"))
            .await
            .expect_err("the first write landed: dup@x is taken");
        assert!(super::is_unique_violation(&err, "email"), "{err}");
        tokio::time::sleep(Duration::from_millis(400)).await;
        assert!(db.get::<LateAccount>(&1).await.unwrap().is_some());
        assert!(db.get::<LateAccount>(&2).await.unwrap().is_none());
        assert_eq!(
            db.query_by::<LateAccount>("email", &"dup@x").await.unwrap(),
            vec![acct(1, "dup@x")],
            "the late write is indexed once the barrier confirmed it"
        );
    }

    /// Review finding 2: a write cancelled after registration still completes its
    /// bookkeeping (it runs in its own task): the record is indexed, its unique value is
    /// held, and no later rebuild hangs.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_cancelled_insert_still_finishes_its_bookkeeping() {
        let a = late(0);
        let db = Arc::new(IndexedStorage::new(a.clone()));
        db.insert(&acct(100, "seed@x")).await.unwrap();
        a.mode.store(SLOW_ACK, Ordering::SeqCst);
        let r = tokio::time::timeout(Duration::from_millis(50), db.insert(&acct(1, "c@x"))).await;
        assert!(r.is_err(), "cancelled while waiting for the ack");
        tokio::time::sleep(Duration::from_millis(400)).await;
        assert_eq!(
            db.query_by::<LateAccount>("role", &"r")
                .await
                .unwrap()
                .len(),
            2,
            "the cancelled write is indexed"
        );
        let err = db
            .insert(&acct(2, "c@x"))
            .await
            .expect_err("c@x is held by the cancelled write");
        assert!(super::is_unique_violation(&err, "email"), "{err}");
        // A failure that forces a rebuild must not hang on a leaked in-flight count.
        a.mode.store(LAND_LATER, Ordering::SeqCst);
        let _ = db.insert(&acct(3, "d@x")).await;
        tokio::time::timeout(Duration::from_secs(5), db.insert(&acct(4, "e@x")))
            .await
            .expect("no hang")
            .unwrap();
    }

    /// Review findings 3 and 4: in a collection without indexes a delete racing a put to
    /// the same key is ordered after it (never skipped), and no per-key state is kept.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_delete_after_a_put_is_kept_in_an_unindexed_collection() {
        let a = late(50);
        let db = Arc::new(IndexedStorage::new(a.clone()));
        db.insert(&LatePlain {
            id: 9,
            v: "warm".into(),
        })
        .await
        .unwrap();
        let put = {
            let db = db.clone();
            tokio::spawn(async move {
                db.insert(&LatePlain {
                    id: 1,
                    v: "x".into(),
                })
                .await
            })
        };
        tokio::time::sleep(Duration::from_millis(10)).await;
        a.get_many_sleep_ms.store(200, Ordering::SeqCst);
        let del = {
            let db = db.clone();
            tokio::spawn(async move {
                db.delete(&LatePlain {
                    id: 1,
                    v: String::new(),
                })
                .await
            })
        };
        put.await.unwrap().unwrap();
        del.await.unwrap().unwrap();
        assert!(
            db.get::<LatePlain>(&1).await.unwrap().is_none(),
            "delete lost"
        );
        assert_eq!(
            db.index_stats()
                .await
                .get("late_plain")
                .copied()
                .unwrap_or(0),
            0,
            "no per-key index state for a collection without indexes"
        );
    }
}

fn reading(id: u64, value: i64) -> Reading {
    Reading {
        id,
        value,
        label: format!("l{value}"),
    }
}

/// The ordered view a range or prefix query builds is kept in step with later writes:
/// new values, moved values and deleted records.
#[tokio::test]
async fn range_and_prefix_queries_follow_writes_after_the_first_query() {
    let db = IndexedStorage::new(Arc::new(InMemoryAdapter::new()));
    db.insert_batch(&(0..50).map(|i| reading(i, i as i64)).collect::<Vec<_>>())
        .await
        .unwrap();
    let values = |rs: Vec<Reading>| {
        let mut v: Vec<i64> = rs.into_iter().map(|r| r.value).collect();
        v.sort();
        v
    };
    let in_range = db
        .query_range_lockfree::<Reading>("value", &10, &12)
        .await
        .unwrap();
    assert_eq!(values(in_range), vec![10, 11, 12]);
    // After the first query: a new value, a moved value, a deleted record.
    db.insert(&reading(100, 11)).await.unwrap();
    db.upsert(&reading(12, 500)).await.unwrap();
    db.delete(&reading(10, 10)).await.unwrap();
    db.insert(&reading(101, -7)).await.unwrap();
    let in_range = db
        .query_range_lockfree::<Reading>("value", &-10, &12)
        .await
        .unwrap();
    let expected: Vec<i64> = std::iter::once(-7)
        .chain((0..10).map(|i| i as i64))
        .chain([11, 11])
        .collect();
    assert_eq!(values(in_range), expected);
    let labels = |rs: Vec<Reading>| {
        let mut v: Vec<String> = rs.into_iter().map(|r| r.label).collect();
        v.sort();
        v
    };
    assert_eq!(
        labels(db.query_prefix::<Reading>("label", "l50").await.unwrap()),
        vec!["l500"]
    );
    db.delete(&reading(12, 500)).await.unwrap();
    assert_eq!(
        labels(db.query_prefix::<Reading>("label", "l50").await.unwrap()),
        Vec::<String>::new()
    );
}

/// Every IndexedStorage write is one WAL frame: an upsert over an existing id, an update,
/// a batch, an update_where and a transaction that deletes and puts. (Task 2.18's harness
/// found that a delete frame followed by a put frame loses the record if power fails
/// between them.)
#[tokio::test(flavor = "multi_thread")]
async fn every_indexed_write_is_one_wal_frame() {
    let dir = tempdir().unwrap();
    let wal_adapter = Arc::new(WalStorageAdapter::new(wal(dir.path())).unwrap());
    let db = IndexedStorage::new(wal_adapter.clone());
    let frames = || wal_adapter.write_path_health().publishes_total;
    db.insert(&acct(1, "a", "1@x")).await.unwrap();
    db.insert(&acct(2, "a", "2@x")).await.unwrap();
    // The first insert also allocated the collection and recorded its owner.
    let mut before = frames();
    let mut one_frame = |what: &str, frames_now: u64| {
        assert_eq!(
            frames_now - before,
            1,
            "{what} wrote {} frames",
            frames_now - before
        );
        before = frames_now;
    };
    db.upsert(&acct(1, "b", "1@x")).await.unwrap();
    one_frame("upsert", frames());
    db.update::<Account, _>(&1, |r| r.role = "c".into())
        .await
        .unwrap();
    one_frame("update", frames());
    db.upsert_batch(&[acct(1, "d", "1@x"), acct(2, "d", "2@x")])
        .await
        .unwrap();
    one_frame("upsert_batch", frames());
    db.update_where::<Account, _, _>(|r| r.role == "d", |r| r.role = "e".into())
        .await
        .unwrap();
    one_frame("update_where", frames());
    let mut tx = db.transaction();
    tx.delete(&acct(2, "e", "2@x")).unwrap();
    tx.insert(&acct(3, "f", "2@x")).unwrap();
    tx.commit().await.unwrap();
    one_frame("transaction delete + insert", frames());
    db.delete_where::<Account, _>(|r| r.role == "e")
        .await
        .unwrap();
    one_frame("delete_where", frames());
    db.insert(&acct(10, "g", "10@x")).await.unwrap();
    one_frame("insert", frames());
    db.insert_batch(&[acct(11, "g", "11@x"), acct(12, "g", "12@x")])
        .await
        .unwrap();
    one_frame("insert_batch", frames());
    db.delete(&acct(10, "g", "10@x")).await.unwrap();
    one_frame("delete", frames());
    db.delete_batch(&[acct(11, "g", "11@x"), acct(12, "g", "12@x")])
        .await
        .unwrap();
    one_frame("delete_batch", frames());
    db.insert(&reading(1, 1)).await.unwrap();
    before = frames();
    let mut tx = db.transaction();
    tx.insert(&acct(13, "h", "13@x")).unwrap();
    tx.insert(&reading(2, 2)).unwrap();
    tx.commit().await.unwrap();
    assert_eq!(frames() - before, 1, "transaction over two collections");
}

/// Refuses one selected batch before admission, after its caller registered the write.
/// Explicit polling holds its successor at the per-key submission barrier.
struct RefuseDelete {
    inner: InMemoryAdapter,
    refuse_next: AtomicBool,
    entered: AtomicBool,
    release: tokio::sync::Semaphore,
}

#[async_trait::async_trait]
impl StorageAdapter for RefuseDelete {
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
        if self.refuse_next.swap(false, Ordering::SeqCst) {
            self.entered.store(true, Ordering::SeqCst);
            self.release.acquire().await.unwrap().forget();
            return Err(StorageError::WriteBackpressure(
                "injected before admission".into(),
            ));
        }
        self.inner.submit_batch(ops).await
    }
}

#[tokio::test]
async fn a_refused_pending_delete_does_not_skip_its_acknowledged_successor() {
    let adapter = Arc::new(RefuseDelete {
        inner: InMemoryAdapter::new(),
        refuse_next: AtomicBool::new(false),
        entered: AtomicBool::new(false),
        release: tokio::sync::Semaphore::new(0),
    });
    let db = IndexedStorage::new(adapter.clone());
    let original = acct(1, "r", "held@x");
    db.insert(&original).await.unwrap();
    adapter.refuse_next.store(true, Ordering::SeqCst);
    let first = db.delete(&original);
    tokio::pin!(first);
    assert!(futures::poll!(&mut first).is_pending());
    assert!(adapter.entered.load(Ordering::SeqCst));
    let second = db.delete(&original);
    tokio::pin!(second);
    assert!(
        futures::poll!(&mut second).is_pending(),
        "successor waits for predecessor submission"
    );
    adapter.release.add_permits(1);
    let (refused, deleted) = tokio::join!(first, second);
    assert!(matches!(refused, Err(StorageError::WriteBackpressure(_))));
    deleted.unwrap();
    assert!(
        db.get::<Account>(&1).await.unwrap().is_none(),
        "acknowledged delete must remove the stored record"
    );
    db.insert(&acct(2, "r", "held@x")).await.unwrap();
    assert_eq!(
        db.query_by::<Account>("email", &"held@x").await.unwrap(),
        vec![acct(2, "r", "held@x")]
    );
}

#[tokio::test]
async fn a_refused_pending_delete_does_not_break_a_transaction_unique_transfer() {
    let adapter = Arc::new(RefuseDelete {
        inner: InMemoryAdapter::new(),
        refuse_next: AtomicBool::new(false),
        entered: AtomicBool::new(false),
        release: tokio::sync::Semaphore::new(0),
    });
    let db = IndexedStorage::new(adapter.clone());
    let original = acct(1, "r", "held@x");
    db.insert(&original).await.unwrap();
    adapter.refuse_next.store(true, Ordering::SeqCst);
    let first = db.delete(&original);
    tokio::pin!(first);
    assert!(futures::poll!(&mut first).is_pending());
    assert!(adapter.entered.load(Ordering::SeqCst));
    let mut tx = db.transaction();
    tx.delete(&original).unwrap();
    tx.insert(&acct(2, "r", "held@x")).unwrap();
    let transfer = tx.commit();
    tokio::pin!(transfer);
    assert!(futures::poll!(&mut transfer).is_pending());
    adapter.release.add_permits(1);
    let (refused, transferred) = tokio::join!(first, transfer);
    assert!(matches!(refused, Err(StorageError::WriteBackpressure(_))));
    transferred.unwrap();
    assert!(
        db.get::<Account>(&1).await.unwrap().is_none(),
        "unique transfer must remove its old owner"
    );
    assert_eq!(
        db.query_by::<Account>("email", &"held@x").await.unwrap(),
        vec![acct(2, "r", "held@x")]
    );
    assert_eq!(db.count::<Account>().await.unwrap(), 1);
}

#[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
struct FloatReading {
    #[id]
    id: u64,
    #[index]
    value: f32,
}

#[tokio::test]
async fn nonexact_f32_queries_find_the_same_stored_value() {
    let db = IndexedStorage::new(Arc::new(InMemoryAdapter::new()));
    let record = FloatReading { id: 1, value: 0.1 };
    db.insert(&record).await.unwrap();
    assert_eq!(
        db.query_by::<FloatReading>("value", &0.1f32).await.unwrap(),
        vec![record.clone()]
    );
    assert_eq!(
        db.query_range::<FloatReading>("value", &0.1f32, &0.2f32)
            .await
            .unwrap(),
        vec![record]
    );
}

#[tokio::test]
async fn an_update_does_not_read_bytes_from_a_refused_pending_put() {
    let adapter = Arc::new(RefuseDelete {
        inner: InMemoryAdapter::new(),
        refuse_next: AtomicBool::new(false),
        entered: AtomicBool::new(false),
        release: tokio::sync::Semaphore::new(0),
    });
    let db = IndexedStorage::new(adapter.clone());
    let original = acct(1, "committed", "held@x");
    db.insert(&original).await.unwrap();
    let refused_record = acct(1, "never-admitted", "held@x");
    adapter.refuse_next.store(true, Ordering::SeqCst);
    let first = db.upsert(&refused_record);
    tokio::pin!(first);
    assert!(futures::poll!(&mut first).is_pending());
    assert!(adapter.entered.load(Ordering::SeqCst));
    let update = db.update::<Account, _>(&1, |record| record.role.push('!'));
    tokio::pin!(update);
    assert!(futures::poll!(&mut update).is_pending());
    adapter.release.add_permits(1);
    let (refused, updated) = tokio::join!(first, update);
    assert!(matches!(refused, Err(StorageError::WriteBackpressure(_))));
    assert_eq!(
        updated.unwrap(),
        Some(acct(1, "committed!", "held@x")),
        "a mutation refused before admission cannot affect a later acknowledged read-modify-write"
    );
}

#[tokio::test]
async fn nonexact_f32_queries_find_records_after_reopen() {
    let dir = tempdir().unwrap();
    let record = FloatReading { id: 1, value: 0.1 };
    {
        let storage = Arc::new(WalStorageAdapter::new(wal(dir.path())).unwrap());
        let db = IndexedStorage::new(storage.clone());
        db.insert(&record).await.unwrap();
        storage.flush().await.unwrap();
    }
    let db = IndexedStorage::new(Arc::new(
        WalStorageAdapter::open_async(wal(dir.path()))
            .await
            .unwrap(),
    ));
    assert_eq!(
        db.query_by::<FloatReading>("value", &0.1f32).await.unwrap(),
        vec![record.clone()]
    );
    assert_eq!(
        db.query_range_lockfree::<FloatReading>("value", &0.1f32, &0.1f32)
            .await
            .unwrap(),
        vec![record]
    );
}

/// Deterministic outcome gates distinguish submission, acknowledgement, and settlement.
mod acknowledged_rmw {
    use super::*;
    use std::sync::atomic::{AtomicU8, AtomicUsize};

    struct Outcomes {
        inner: Arc<InMemoryAdapter>,
        next: AtomicU8,
        ack_gate: Arc<tokio::sync::Semaphore>,
        refused_gate: tokio::sync::Semaphore,
        barrier_gate: tokio::sync::Semaphore,
        get_gate: tokio::sync::Semaphore,
        scan_gate: tokio::sync::Semaphore,
        count_gate: tokio::sync::Semaphore,
        block_get: AtomicBool,
        /// Holds back this many further record reads (each until a `get_gate` permit).
        block_gets: AtomicUsize,
        block_scan: AtomicBool,
        block_count: AtomicBool,
        fail_barrier: AtomicBool,
        panic_barrier: AtomicBool,
        barriers: AtomicUsize,
        submissions: AtomicUsize,
        payload_ownership: std::sync::Mutex<Vec<bool>>,
        payload_capacity: std::sync::Mutex<Vec<(usize, usize)>>,
        late: std::sync::Mutex<Option<Vec<WriteOp>>>,
    }

    // Semaphore has no Default, so construct explicitly.
    impl Outcomes {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                inner: Arc::new(InMemoryAdapter::new()),
                next: AtomicU8::new(0),
                ack_gate: Arc::new(tokio::sync::Semaphore::new(0)),
                refused_gate: tokio::sync::Semaphore::new(0),
                barrier_gate: tokio::sync::Semaphore::new(0),
                get_gate: tokio::sync::Semaphore::new(0),
                scan_gate: tokio::sync::Semaphore::new(0),
                count_gate: tokio::sync::Semaphore::new(0),
                block_get: AtomicBool::new(false),
                block_gets: AtomicUsize::new(0),
                block_scan: AtomicBool::new(false),
                block_count: AtomicBool::new(false),
                fail_barrier: AtomicBool::new(false),
                panic_barrier: AtomicBool::new(false),
                barriers: AtomicUsize::new(0),
                submissions: AtomicUsize::new(0),
                payload_ownership: std::sync::Mutex::new(Vec::new()),
                payload_capacity: std::sync::Mutex::new(Vec::new()),
                late: std::sync::Mutex::new(None),
            })
        }
    }

    #[async_trait::async_trait]
    impl StorageAdapter for Outcomes {
        async fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, StorageError> {
            let record_key = prkdb::keys::decode_key(key)
                .is_ok_and(|(_, collection, _)| collection != prkdb::keys::SYSTEM_COLLECTION);
            let counted = || {
                self.block_gets
                    .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                    .is_ok()
            };
            if record_key && (self.block_get.swap(false, Ordering::SeqCst) || counted()) {
                self.get_gate.acquire().await.unwrap().forget();
            }
            self.inner.get(key).await
        }
        async fn put(&self, key: &[u8], value: &[u8]) -> Result<(), StorageError> {
            self.inner.put(key, value).await
        }
        async fn delete(&self, key: &[u8]) -> Result<(), StorageError> {
            self.inner.delete(key).await
        }
        async fn scan_prefix(
            &self,
            prefix: &[u8],
        ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, StorageError> {
            if self.block_scan.swap(false, Ordering::SeqCst) {
                self.scan_gate.acquire().await.unwrap().forget();
            }
            self.inner.scan_prefix(prefix).await
        }
        async fn count_prefix(&self, prefix: &[u8]) -> Result<usize, StorageError> {
            if self.block_count.swap(false, Ordering::SeqCst) {
                self.count_gate.acquire().await.unwrap().forget();
            }
            self.inner.count_prefix(prefix).await
        }
        fn allocation_lock(&self) -> Option<Arc<tokio::sync::Mutex<()>>> {
            self.inner.allocation_lock()
        }
        fn atomic_batches(&self) -> bool {
            true
        }
        async fn submit_batch(&self, mut ops: Vec<WriteOp>) -> Result<WriteAck, StorageError> {
            self.payload_ownership
                .lock()
                .unwrap()
                .extend(ops.iter().filter_map(|op| match op {
                    WriteOp::Put { value, .. } => Some(value.is_unique()),
                    WriteOp::Delete { .. } => None,
                }));
            // Observe the same ownership conversion the WAL performs before caching.
            for op in &mut ops {
                if let WriteOp::Put { value, .. } = op {
                    let owned: Vec<u8> = std::mem::take(value).into();
                    self.payload_capacity
                        .lock()
                        .unwrap()
                        .push((owned.len(), owned.capacity()));
                    *value = owned.into();
                }
            }
            self.submissions.fetch_add(1, Ordering::SeqCst);
            match self.next.swap(0, Ordering::SeqCst) {
                1 => {
                    self.refused_gate.acquire().await.unwrap().forget();
                    Err(StorageError::WriteBackpressure("refused".into()))
                }
                2 => {
                    // Publish in submission order; only acknowledgement is withheld.
                    self.inner.submit_batch(ops).await?.await?;
                    let gate = self.ack_gate.clone();
                    Ok(WriteAck::pending(async move {
                        gate.acquire().await.unwrap().forget();
                        Ok(())
                    }))
                }
                mode @ (3 | 4) => {
                    *self.late.lock().unwrap() = Some(ops);
                    let gate = self.ack_gate.clone();
                    Ok(WriteAck::pending(async move {
                        if mode == 4 {
                            gate.acquire().await.unwrap().forget();
                        }
                        Err(StorageError::WriteNotConfirmed(
                            "original uncertain write".into(),
                        ))
                    }))
                }
                5 => {
                    self.inner.submit_batch(ops).await?.await?;
                    panic!("injected panic after storage accepted the frame");
                }
                6 => {
                    self.inner.submit_batch(ops).await?.await?;
                    let gate = self.ack_gate.clone();
                    Ok(WriteAck::pending(async move {
                        gate.acquire().await.unwrap().forget();
                        panic!("injected acknowledgement panic");
                    }))
                }
                _ => self.inner.submit_batch(ops).await,
            }
        }
        async fn barrier(&self) -> Result<(), StorageError> {
            self.barriers.fetch_add(1, Ordering::SeqCst);
            self.barrier_gate.acquire().await.unwrap().forget();
            assert!(
                !self.panic_barrier.load(Ordering::SeqCst),
                "injected settlement panic"
            );
            if self.fail_barrier.load(Ordering::SeqCst) {
                return Err(StorageError::Internal("permanent settlement error".into()));
            }
            let ops = self.late.lock().unwrap().take();
            if let Some(ops) = ops {
                self.inner.submit_batch(ops).await?.await?;
            }
            Ok(())
        }
    }

    #[tokio::test]
    async fn a_key_callback_waits_for_all_predecessors_after_latest_refusal() {
        let a = Outcomes::new();
        let db = IndexedStorage::new(a.clone());
        db.insert(&acct(1, "original", "a@x")).await.unwrap();
        a.next.store(2, Ordering::SeqCst);
        let older_record = acct(1, "older-landed", "a@x");
        let older = db.insert(&older_record);
        tokio::pin!(older);
        assert!(futures::poll!(&mut older).is_pending());
        a.next.store(1, Ordering::SeqCst);
        let refused_record = acct(1, "latest-refused", "a@x");
        let refused = db.insert(&refused_record);
        tokio::pin!(refused);
        assert!(futures::poll!(&mut refused).is_pending());
        a.refused_gate.add_permits(1);
        assert!(matches!(
            refused.await,
            Err(StorageError::WriteBackpressure(_))
        ));
        let calls = AtomicUsize::new(0);
        let update = db.update::<Account, _>(&1, |r| {
            calls.fetch_add(1, Ordering::SeqCst);
            r.role.push('!');
        });
        tokio::pin!(update);
        assert!(futures::poll!(&mut update).is_pending());
        assert_eq!(
            calls.load(Ordering::SeqCst),
            0,
            "older predecessor still outstanding"
        );
        a.ack_gate.add_permits(1);
        let (_, result) = tokio::join!(older, update);
        assert_eq!(result.unwrap().unwrap().role, "older-landed!");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn unrelated_key_updates_progress_while_a_key_input_waits() {
        let a = Outcomes::new();
        let db = IndexedStorage::new(a.clone());
        db.insert_batch(&[acct(1, "one", "a@x"), acct(2, "two", "b@x")])
            .await
            .unwrap();
        a.next.store(2, Ordering::SeqCst);
        let slow_record = acct(1, "landed", "a@x");
        let slow = db.insert(&slow_record);
        tokio::pin!(slow);
        assert!(futures::poll!(&mut slow).is_pending());
        let blocked = db.update::<Account, _>(&1, |r| r.role.push('!'));
        tokio::pin!(blocked);
        assert!(futures::poll!(&mut blocked).is_pending());
        let independent = db.update::<Account, _>(&2, |r| r.role.push('!'));
        tokio::pin!(independent);
        assert!(
            matches!(futures::poll!(&mut independent), std::task::Poll::Ready(Ok(Some(ref record))) if record.role == "two!"),
            "an unrelated key must finish its mutation successfully"
        );
        a.ack_gate.add_permits(1);
        let (_, result) = tokio::join!(slow, blocked);
        assert_eq!(result.unwrap().unwrap().role, "landed!");
    }

    #[derive(Default)]
    struct WakeCounter(AtomicUsize);

    impl futures::task::ArcWake for WakeCounter {
        fn wake_by_ref(counter: &Arc<Self>) {
            counter.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[tokio::test]
    async fn key_outcome_waiters_are_not_woken_by_unrelated_key_completion() {
        let a = Outcomes::new();
        let db = IndexedStorage::new(a.clone());
        db.insert(&acct(1, "original", "a@x")).await.unwrap();
        a.next.store(2, Ordering::SeqCst);
        let record = acct(1, "predecessor", "a@x");
        let predecessor = db.insert(&record);
        tokio::pin!(predecessor);
        assert!(futures::poll!(&mut predecessor).is_pending());
        let mut input = Box::pin(db.update::<Account, _>(&1, |r| r.role.push('!')));
        let wakes = Arc::new(WakeCounter::default());
        let waker = futures::task::waker(wakes.clone());
        let mut context = std::task::Context::from_waker(&waker);
        assert!(std::future::Future::poll(input.as_mut(), &mut context).is_pending());
        let before = wakes.0.load(Ordering::SeqCst);
        db.insert(&acct(2, "unrelated", "b@x")).await.unwrap();
        assert_eq!(
            wakes.0.load(Ordering::SeqCst),
            before,
            "unrelated completion must not wake or rescan this reserved key"
        );
        a.ack_gate.add_permits(1);
        assert_eq!(input.await.unwrap().unwrap().role, "predecessor!");
        predecessor.await.unwrap();
    }

    #[tokio::test]
    async fn bulk_predicates_include_a_late_landed_write_only_after_settlement() {
        let a = Outcomes::new();
        let db = IndexedStorage::new(a.clone());
        db.insert(&acct(1, "original", "a@x")).await.unwrap();
        a.next.store(3, Ordering::SeqCst);
        assert!(matches!(
            db.insert(&acct(1, "late", "a@x")).await,
            Err(StorageError::WriteNotConfirmed(_))
        ));
        let callbacks = AtomicUsize::new(0);
        let bulk = db.update_where::<Account, _, _>(
            |r| r.role == "late",
            |r| {
                callbacks.fetch_add(1, Ordering::SeqCst);
                r.role.push('!');
            },
        );
        tokio::pin!(bulk);
        assert!(futures::poll!(&mut bulk).is_pending());
        assert_eq!(callbacks.load(Ordering::SeqCst), 0);
        a.barrier_gate.add_permits(1);
        assert_eq!(bulk.await.unwrap(), 1);
        assert_eq!(callbacks.load(Ordering::SeqCst), 1);
        assert_eq!(db.get::<Account>(&1).await.unwrap().unwrap().role, "late!");
        assert_eq!(
            db.query_by::<Account>("role", &"late!")
                .await
                .unwrap()
                .len(),
            1
        );
        assert!(db
            .query_by::<Account>("role", &"original")
            .await
            .unwrap()
            .is_empty());
        assert_eq!(a.barriers.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_panicking_settlement_barrier_wakes_key_bulk_and_read_waits() {
        let a = Outcomes::new();
        let db = IndexedStorage::new(a.clone());
        db.insert(&acct(1, "original", "a@x")).await.unwrap();
        a.next.store(3, Ordering::SeqCst);
        let original = db.insert(&acct(1, "uncertain", "a@x")).await.unwrap_err();
        assert!(
            matches!(original, StorageError::WriteNotConfirmed(ref context)
            if context == "original uncertain write")
        );
        let callbacks = AtomicUsize::new(0);
        let key = db.update::<Account, _>(&1, |_| {
            callbacks.fetch_add(1, Ordering::SeqCst);
        });
        let bulk = db.update_where::<Account, _, _>(
            |_| true,
            |_| {
                callbacks.fetch_add(1, Ordering::SeqCst);
            },
        );
        tokio::pin!(key, bulk);
        assert!(futures::poll!(&mut key).is_pending());
        assert!(futures::poll!(&mut bulk).is_pending());
        a.block_get.store(true, Ordering::SeqCst);
        let read = db.get::<Account>(&1);
        tokio::pin!(read);
        assert!(futures::poll!(&mut read).is_pending());
        let submitted = a.submissions.load(Ordering::SeqCst);
        a.panic_barrier.store(true, Ordering::SeqCst);
        a.barrier_gate.add_permits(1);
        let results = tokio::time::timeout(std::time::Duration::from_secs(1), async {
            (
                key.await.map(|_| ()),
                bulk.await.map(|_| ()),
                read.await.map(|_| ()),
            )
        })
        .await
        .expect("settlement panic must quarantine and wake every dependent wait");
        for result in [results.0, results.1, results.2] {
            assert!(matches!(result, Err(StorageError::Internal(ref context))
                if context.contains("quarantined") && context.contains("reopen")));
        }
        assert_eq!(callbacks.load(Ordering::SeqCst), 0);
        assert_eq!(a.submissions.load(Ordering::SeqCst), submitted);
        assert_eq!(a.barriers.load(Ordering::SeqCst), 1);
        assert!(
            a.late.lock().unwrap().is_some(),
            "unknown frame remains unsettled"
        );
        assert!(matches!(db.insert(&acct(2, "dependent", "a@x")).await,
            Err(StorageError::Internal(ref context)) if context.contains("reopen")));
        assert_eq!(a.submissions.load(Ordering::SeqCst), submitted);
    }

    #[tokio::test]
    async fn inline_and_suspended_tail_panics_quarantine_unknown_accepted_frames() {
        for mode in [5, 6] {
            let a = Outcomes::new();
            let db = IndexedStorage::new(a.clone());
            db.insert(&acct(1, "original", "a@x")).await.unwrap();
            a.next.store(mode, Ordering::SeqCst);
            let record = acct(1, "accepted", "a@x");
            let write = db.insert(&record);
            tokio::pin!(write);
            let error = if mode == 6 {
                assert!(futures::poll!(&mut write).is_pending());
                a.ack_gate.add_permits(1);
                write.await.unwrap_err()
            } else {
                write.await.unwrap_err()
            };
            assert!(matches!(error, StorageError::Internal(ref context)
                if context.contains("outcome unknown") && context.contains("reopen")));
            let callbacks = AtomicUsize::new(0);
            let submitted = a.submissions.load(Ordering::SeqCst);
            let dependent = db
                .update::<Account, _>(&1, |_| {
                    callbacks.fetch_add(1, Ordering::SeqCst);
                })
                .await
                .unwrap_err();
            assert!(matches!(dependent, StorageError::Internal(ref context)
                if context.contains("quarantined") && context.contains("reopen")));
            assert_eq!(callbacks.load(Ordering::SeqCst), 0);
            assert_eq!(a.submissions.load(Ordering::SeqCst), submitted);
            assert_eq!(a.barriers.load(Ordering::SeqCst), 0);
        }
    }

    #[tokio::test]
    async fn an_unpolled_registered_ack_tail_does_not_block_a_same_key_callback() {
        let a = Outcomes::new();
        let db = IndexedStorage::new(a.clone());
        db.insert(&acct(1, "original", "a@x")).await.unwrap();
        a.next.store(2, Ordering::SeqCst);
        let replacement = acct(1, "replacement", "a@x");
        let registered = db.insert(&replacement);
        tokio::pin!(registered);
        assert!(futures::poll!(&mut registered).is_pending());
        a.ack_gate.add_permits(1);
        // Keep the registered caller alive without polling it again. Its ready
        // storage acknowledgement must complete bookkeeping independently.
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            db.update::<Account, _>(&1, |r| r.role.push('!')),
        )
        .await
        .expect("registered tails must progress without further caller polling")
        .unwrap()
        .unwrap();
        assert_eq!(result.role, "replacement!");
        registered.await.unwrap();
    }

    /// Holds key 1's reservation: an update blocked reading its input.
    async fn hold_key_one(a: &Outcomes) {
        a.block_get.store(true, Ordering::SeqCst);
    }

    #[tokio::test]
    async fn queued_updates_take_a_key_in_arrival_order() {
        let a = Outcomes::new();
        let db = IndexedStorage::new(a.clone());
        db.insert(&acct(1, "r", "a@x")).await.unwrap();
        hold_key_one(&a).await;
        let holder = db.update::<Account, _>(&1, |r| r.role.push('H'));
        tokio::pin!(holder);
        assert!(futures::poll!(&mut holder).is_pending());
        let first = db.update::<Account, _>(&1, |r| r.role.push('A'));
        tokio::pin!(first);
        assert!(futures::poll!(&mut first).is_pending());
        let second = db.update::<Account, _>(&1, |r| r.role.push('B'));
        tokio::pin!(second);
        assert!(futures::poll!(&mut second).is_pending());
        a.get_gate.add_permits(1);
        holder.await.unwrap();
        // `second` is polled first, but `first` queued first: the key is `first`'s.
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(50), &mut second)
                .await
                .is_err(),
            "a later update overtook an earlier queued one"
        );
        first.await.unwrap();
        second.await.unwrap();
        assert_eq!(db.get::<Account>(&1).await.unwrap().unwrap().role, "rHAB");
    }

    #[tokio::test]
    async fn a_queued_plain_write_is_not_overtaken_by_a_later_update() {
        let a = Outcomes::new();
        let db = IndexedStorage::new(a.clone());
        db.insert(&acct(1, "r", "a@x")).await.unwrap();
        hold_key_one(&a).await;
        let holder = db.update::<Account, _>(&1, |r| r.role.push('H'));
        tokio::pin!(holder);
        assert!(futures::poll!(&mut holder).is_pending());
        let plain_record = acct(1, "plain", "a@x");
        let plain = db.insert(&plain_record);
        tokio::pin!(plain);
        assert!(futures::poll!(&mut plain).is_pending());
        let update = db.update::<Account, _>(&1, |r| r.role.push('U'));
        tokio::pin!(update);
        assert!(futures::poll!(&mut update).is_pending());
        a.get_gate.add_permits(1);
        holder.await.unwrap();
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(50), &mut update)
                .await
                .is_err(),
            "a later update overtook a queued plain write"
        );
        plain.await.unwrap();
        update.await.unwrap();
        assert_eq!(db.get::<Account>(&1).await.unwrap().unwrap().role, "plainU");
    }

    #[tokio::test]
    async fn a_cancelled_queued_update_leaves_the_queue() {
        let a = Outcomes::new();
        let db = IndexedStorage::new(a.clone());
        db.insert(&acct(1, "r", "a@x")).await.unwrap();
        hold_key_one(&a).await;
        let holder = db.update::<Account, _>(&1, |r| r.role.push('H'));
        tokio::pin!(holder);
        assert!(futures::poll!(&mut holder).is_pending());
        let mut cancelled = Box::pin(db.update::<Account, _>(&1, |r| r.role.push('X')));
        assert!(futures::poll!(&mut cancelled).is_pending());
        let last = db.update::<Account, _>(&1, |r| r.role.push('B'));
        tokio::pin!(last);
        assert!(futures::poll!(&mut last).is_pending());
        drop(cancelled);
        a.get_gate.add_permits(1);
        holder.await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(1), last)
            .await
            .expect("a cancelled queued update must not keep its place")
            .unwrap();
        assert_eq!(db.get::<Account>(&1).await.unwrap().unwrap().role, "rHB");
    }

    #[tokio::test]
    async fn a_cancelled_granted_update_passes_the_key_on() {
        let a = Outcomes::new();
        let db = IndexedStorage::new(a.clone());
        db.insert(&acct(1, "r", "a@x")).await.unwrap();
        hold_key_one(&a).await;
        let holder = db.update::<Account, _>(&1, |r| r.role.push('H'));
        tokio::pin!(holder);
        assert!(futures::poll!(&mut holder).is_pending());
        let mut granted = Box::pin(db.update::<Account, _>(&1, |r| r.role.push('X')));
        assert!(futures::poll!(&mut granted).is_pending());
        let last = db.update::<Account, _>(&1, |r| r.role.push('B'));
        tokio::pin!(last);
        assert!(futures::poll!(&mut last).is_pending());
        a.get_gate.add_permits(1);
        holder.await.unwrap();
        // The key went to `granted`, which is then dropped without being polled again.
        drop(granted);
        tokio::time::timeout(std::time::Duration::from_secs(1), last)
            .await
            .expect("a cancelled granted update must pass the key on")
            .unwrap();
        assert_eq!(db.get::<Account>(&1).await.unwrap().unwrap().role, "rHB");
    }

    #[tokio::test]
    async fn a_queued_plain_write_and_a_bulk_update_do_not_deadlock() {
        let a = Outcomes::new();
        let db = IndexedStorage::new(a.clone());
        db.insert(&acct(1, "r", "a@x")).await.unwrap();
        hold_key_one(&a).await;
        let holder = db.update::<Account, _>(&1, |r| r.role.push('H'));
        tokio::pin!(holder);
        assert!(futures::poll!(&mut holder).is_pending());
        let plain_record = acct(1, "plain", "a@x");
        let plain = db.insert(&plain_record);
        tokio::pin!(plain);
        assert!(futures::poll!(&mut plain).is_pending());
        let bulk = db.update_where::<Account, _, _>(|_| true, |r| r.role.push('B'));
        tokio::pin!(bulk);
        assert!(futures::poll!(&mut bulk).is_pending());
        a.get_gate.add_permits(1);
        // The holder releases key 1 to the queued plain write, and its namespace read to
        // the bulk update, which takes the collection exclusively.
        holder.await.unwrap();
        assert!(futures::poll!(&mut bulk).is_pending());
        // The granted plain write meets the bulk hold: it must give key 1 back rather than
        // hold it while waiting for the bulk operation's mutex.
        assert!(futures::poll!(&mut plain).is_pending());
        let changed = tokio::time::timeout(std::time::Duration::from_secs(1), &mut bulk)
            .await
            .expect("a granted plain write and a bulk update deadlocked")
            .unwrap();
        assert_eq!(changed, 1);
        tokio::time::timeout(std::time::Duration::from_secs(1), plain)
            .await
            .expect("the plain write must finish after the bulk update")
            .unwrap();
        assert_eq!(db.get::<Account>(&1).await.unwrap().unwrap().role, "plain");
    }

    #[tokio::test]
    async fn a_plain_write_queues_again_after_waiting_out_a_bulk_update() {
        let a = Outcomes::new();
        let db = IndexedStorage::new(a.clone());
        db.insert(&acct(1, "r", "a@x")).await.unwrap();
        // A bulk update holds the collection, blocked reading its records.
        a.block_scan.store(true, Ordering::SeqCst);
        let bulk = db.update_where::<Account, _, _>(|_| true, |r| r.role.push('B'));
        tokio::pin!(bulk);
        assert!(futures::poll!(&mut bulk).is_pending());
        // The plain write meets the bulk hold and takes the slow path.
        let plain_record = acct(1, "plain", "a@x");
        let plain = db.insert(&plain_record);
        tokio::pin!(plain);
        assert!(futures::poll!(&mut plain).is_pending());
        a.scan_gate.add_permits(1);
        assert_eq!(bulk.await.unwrap(), 1);
        // The bulk update is over. An update now holds key 1.
        hold_key_one(&a).await;
        let holder = db.update::<Account, _>(&1, |r| r.role.push('H'));
        tokio::pin!(holder);
        assert!(futures::poll!(&mut holder).is_pending());
        // The plain write retries, finds key 1 reserved and must queue for it ...
        assert!(futures::poll!(&mut plain).is_pending());
        // ... ahead of this later update.
        let later = db.update::<Account, _>(&1, |r| r.role.push('L'));
        tokio::pin!(later);
        assert!(futures::poll!(&mut later).is_pending());
        a.get_gate.add_permits(1);
        holder.await.unwrap();
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(50), &mut later)
                .await
                .is_err(),
            "a later update overtook a plain write that had waited out a bulk update"
        );
        plain.await.unwrap();
        later.await.unwrap();
        assert_eq!(db.get::<Account>(&1).await.unwrap().unwrap().role, "plainL");
    }

    #[tokio::test]
    async fn two_multi_key_upserts_queued_on_each_others_keys_do_not_deadlock() {
        let a = Outcomes::new();
        let db = IndexedStorage::new(a.clone());
        db.insert_batch(&[acct(0, "r0", "0@x"), acct(1, "r1", "1@x")])
            .await
            .unwrap();
        // X holds key 1.
        a.block_gets.store(1, Ordering::SeqCst);
        let x = db.update::<Account, _>(&1, |r| r.role.push('X'));
        tokio::pin!(x);
        assert!(futures::poll!(&mut x).is_pending());
        // A wants keys 0 and 1: key 1 is taken, so it queues there.
        let a_records = [acct(0, "a0", "0@x"), acct(1, "a1", "1@x")];
        let batch_a = db.upsert_batch(&a_records);
        tokio::pin!(batch_a);
        assert!(futures::poll!(&mut batch_a).is_pending());
        // Y wants key 0, and E wants keys 0 and 1.
        a.block_gets.store(1, Ordering::SeqCst);
        let y = db.update::<Account, _>(&0, |r| r.role.push('Y'));
        tokio::pin!(y);
        let _ = futures::poll!(&mut y);
        let e_records = [acct(0, "e0", "0@x"), acct(1, "e1", "1@x")];
        let batch_e = db.upsert_batch(&e_records);
        tokio::pin!(batch_e);
        assert!(futures::poll!(&mut batch_e).is_pending());
        a.get_gate.add_permits(4);
        let all = async {
            let (x, y, ra, re) = tokio::join!(x, y, batch_a, batch_e);
            x.unwrap();
            y.unwrap();
            ra.unwrap();
            re.unwrap();
        };
        tokio::time::timeout(std::time::Duration::from_secs(2), all)
            .await
            .expect("two multi-key reservations deadlocked on each other's keys");
        // Every write landed, in some order: each key holds a whole record from one of them,
        // and the two batches each wrote both keys atomically.
        let r0 = db.get::<Account>(&0).await.unwrap().unwrap().role;
        let r1 = db.get::<Account>(&1).await.unwrap().unwrap().role;
        assert!(
            ["a0", "e0", "a0Y", "e0Y"].contains(&r0.as_str()) || r0.ends_with('Y'),
            "{r0}"
        );
        assert!(
            ["a1", "e1", "a1X", "e1X"].contains(&r1.as_str()) || r1.ends_with('X'),
            "{r1}"
        );
    }

    #[tokio::test]
    async fn a_granted_plain_write_that_fails_its_unique_check_passes_the_key_on() {
        let a = Outcomes::new();
        let db = IndexedStorage::new(a.clone());
        db.insert_batch(&[acct(1, "r", "a@x"), acct(2, "other", "taken@x")])
            .await
            .unwrap();
        hold_key_one(&a).await;
        let holder = db.update::<Account, _>(&1, |r| r.role.push('H'));
        tokio::pin!(holder);
        assert!(futures::poll!(&mut holder).is_pending());
        // Queued on key 1; once granted it fails: account 2 holds "taken@x".
        let clash = acct(1, "clash", "taken@x");
        let failing = db.insert(&clash);
        tokio::pin!(failing);
        assert!(futures::poll!(&mut failing).is_pending());
        let last = db.update::<Account, _>(&1, |r| r.role.push('B'));
        tokio::pin!(last);
        assert!(futures::poll!(&mut last).is_pending());
        a.get_gate.add_permits(1);
        holder.await.unwrap();
        let error = failing.await.unwrap_err();
        assert!(is_unique_violation(&error, "email"), "{error:?}");
        tokio::time::timeout(std::time::Duration::from_secs(1), last)
            .await
            .expect("a granted plain write that failed must pass the key on")
            .unwrap();
        assert_eq!(db.get::<Account>(&1).await.unwrap().unwrap().role, "rHB");
    }

    #[tokio::test]
    async fn a_cancelled_granted_plain_write_passes_the_key_on() {
        let a = Outcomes::new();
        let db = IndexedStorage::new(a.clone());
        db.insert(&acct(1, "r", "a@x")).await.unwrap();
        hold_key_one(&a).await;
        let holder = db.update::<Account, _>(&1, |r| r.role.push('H'));
        tokio::pin!(holder);
        assert!(futures::poll!(&mut holder).is_pending());
        let plain_record = acct(1, "plain", "a@x");
        let mut granted = Box::pin(db.insert(&plain_record));
        assert!(futures::poll!(&mut granted).is_pending());
        let last = db.update::<Account, _>(&1, |r| r.role.push('B'));
        tokio::pin!(last);
        assert!(futures::poll!(&mut last).is_pending());
        a.get_gate.add_permits(1);
        holder.await.unwrap();
        // Key 1 went to the plain write, which is dropped before it registers.
        drop(granted);
        tokio::time::timeout(std::time::Duration::from_secs(1), last)
            .await
            .expect("a cancelled granted plain write must pass the key on")
            .unwrap();
        assert_eq!(db.get::<Account>(&1).await.unwrap().unwrap().role, "rHB");
    }

    #[tokio::test]
    async fn an_unpolled_earlier_write_does_not_block_a_later_same_key_write() {
        let a = Outcomes::new();
        let db = IndexedStorage::new(a.clone());
        db.insert(&acct(1, "original", "a@x")).await.unwrap();
        // The earlier write suspends inside submission (it will be refused), so it has not
        // fixed its log position yet; its caller then stops polling it. Its tail stays
        // parked with that caller until someone needs it.
        a.next.store(1, Ordering::SeqCst);
        let earlier_record = acct(1, "earlier", "a@x");
        let earlier = db.insert(&earlier_record);
        tokio::pin!(earlier);
        assert!(futures::poll!(&mut earlier).is_pending());
        a.refused_gate.add_permits(1);
        // The later write to the same key must wait until the earlier one is submitted or
        // gives up. It has to move the parked tail to a task rather than wait on a tail
        // nobody drives.
        let later_record = acct(1, "later", "a@x");
        tokio::time::timeout(std::time::Duration::from_secs(1), db.insert(&later_record))
            .await
            .expect("a later same-key write must drive an unpolled earlier write")
            .unwrap();
        assert_eq!(db.get::<Account>(&1).await.unwrap().unwrap().role, "later");
        assert!(matches!(
            earlier.await,
            Err(StorageError::WriteBackpressure(_))
        ));
    }

    #[tokio::test]
    async fn buffered_eight_inserts_allow_bulk_updates_in_the_stream_loop_body() {
        use futures::{stream, StreamExt};
        let a = Outcomes::new();
        let db = IndexedStorage::new(a.clone());
        db.insert(&acct(0, "original", "0@x")).await.unwrap();
        let mut inserts = stream::iter(1..=8)
            .map(|id| {
                let db = &db;
                let a = &a;
                async move {
                    a.next.store(2, Ordering::SeqCst);
                    db.insert(&acct(id, "inserted", &format!("{id}@x"))).await
                }
            })
            .buffered(8);
        let next = inserts.next();
        tokio::pin!(next);
        assert!(futures::poll!(&mut next).is_pending());
        assert_eq!(a.submissions.load(Ordering::SeqCst), 9);
        // Release the first yielded item separately, then make every other ack
        // ready while the stream's caller is inside its bulk-update loop body.
        a.ack_gate.add_permits(1);
        next.await.unwrap().unwrap();
        a.ack_gate.add_permits(7);
        let changed = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            db.update_where::<Account, _, _>(|_| true, |r| r.role.push('!')),
        )
        .await
        .expect("buffered registered tails must settle while the loop body awaits bulk")
        .unwrap();
        assert_eq!(changed, 9);
        while let Some(result) = inserts.next().await {
            result.unwrap();
        }
        for id in 1..=8 {
            assert_eq!(
                db.get::<Account>(&id).await.unwrap().unwrap().role,
                "inserted!"
            );
        }
    }

    #[tokio::test]
    async fn transaction_payloads_compact_once_before_retention_policy_selection() {
        for subscribed in [false, true] {
            let a = Outcomes::new();
            let db = IndexedStorage::new(a.clone());
            let _receiver = subscribed.then(|| db.watch());
            let record = acct(1, &"x".repeat(1024), "transaction@x");
            let mut tx = db.transaction();
            tx.insert(&record).unwrap();
            tx.commit().await.unwrap();
            assert_eq!(db.get::<Account>(&1).await.unwrap(), Some(record));
            for &(len, capacity) in a.payload_capacity.lock().unwrap().iter() {
                assert_eq!(
                    capacity, len,
                    "transaction cache must retain record length only"
                );
            }
            assert_eq!(*a.payload_ownership.lock().unwrap(), vec![!subscribed]);
        }
    }

    #[tokio::test]
    async fn transferred_payloads_keep_cached_record_capacity_at_record_length() {
        for subscribed in [false, true] {
            let a = Outcomes::new();
            let db = IndexedStorage::new(a.clone());
            let _receiver = subscribed.then(|| db.watch());
            for (id, payload_len) in [0, 128, 1024, 8192].into_iter().enumerate() {
                let record = acct(id as u64, &"x".repeat(payload_len), &format!("{id}@x"));
                db.insert(&record).await.unwrap();
                assert_eq!(db.get::<Account>(&record.id).await.unwrap(), Some(record));
            }
            for &(len, capacity) in a.payload_capacity.lock().unwrap().iter() {
                assert_eq!(
                    capacity, len,
                    "cached record data must not retain serializer scratch capacity"
                );
            }
            assert!(a
                .payload_ownership
                .lock()
                .unwrap()
                .iter()
                .all(|unique| *unique != subscribed));
        }
    }

    #[tokio::test]
    async fn unsubscribed_writes_transfer_unique_payloads_and_preserve_mixed_bulk_bytes() {
        let a = Outcomes::new();
        let db = IndexedStorage::new(a.clone());
        db.insert_batch(&[acct(1, "one", "a@x"), acct(2, "two", "b@x")])
            .await
            .unwrap();
        assert!(
            a.payload_ownership
                .lock()
                .unwrap()
                .iter()
                .all(|unique| *unique),
            "unsubscribed storage must own the payload buffers"
        );
        assert_eq!(
            db.update_where::<Account, _, _>(|_| true, |r| r.role.push('!'))
                .await
                .unwrap(),
            2
        );
        let mut tx = db.transaction();
        tx.delete(&acct(1, "ignored", "ignored@x")).unwrap();
        tx.insert(&acct(3, "three", "c@x")).unwrap();
        tx.commit().await.unwrap();
        assert!(db.get::<Account>(&1).await.unwrap().is_none());
        assert_eq!(
            db.get::<Account>(&2).await.unwrap(),
            Some(acct(2, "two!", "b@x"))
        );
        assert_eq!(
            db.get::<Account>(&3).await.unwrap(),
            Some(acct(3, "three", "c@x"))
        );
        assert_eq!(
            db.upsert_batch(&[acct(2, "replacement", "b@x"), acct(4, "four", "d@x")])
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            db.query_by::<Account>("role", &"replacement")
                .await
                .unwrap(),
            vec![acct(2, "replacement", "b@x")]
        );
        assert!(a
            .payload_ownership
            .lock()
            .unwrap()
            .iter()
            .all(|unique| *unique));
        assert_eq!(db.count::<Account>().await.unwrap(), 3);
    }

    fn assert_inserted_event(
        receiver: &mut tokio::sync::broadcast::Receiver<prkdb::indexed_storage::ChangeEvent>,
        record: &Account,
    ) {
        match receiver.try_recv().unwrap() {
            prkdb::indexed_storage::ChangeEvent::Inserted { data, .. } => {
                assert_eq!(serde_json::from_slice::<Account>(&data).unwrap(), *record)
            }
            event => panic!("expected full inserted payload, got {event:?}"),
        }
    }

    #[tokio::test]
    async fn subscribed_writes_retain_every_payload_in_mixed_and_bulk_events() {
        let a = Outcomes::new();
        let db = IndexedStorage::new(a.clone());
        let mut receiver = db.watch();
        db.insert_batch(&[acct(1, "one", "a@x"), acct(2, "two", "b@x")])
            .await
            .unwrap();
        assert_inserted_event(&mut receiver, &acct(1, "one", "a@x"));
        assert_inserted_event(&mut receiver, &acct(2, "two", "b@x"));
        assert_eq!(
            db.update_where::<Account, _, _>(|_| true, |r| r.role.push('!'))
                .await
                .unwrap(),
            2
        );
        let mut updated = Vec::new();
        for _ in 0..2 {
            match receiver.try_recv().unwrap() {
                prkdb::indexed_storage::ChangeEvent::Inserted { data, .. } => {
                    updated.push(serde_json::from_slice::<Account>(&data).unwrap())
                }
                event => panic!("expected bulk payload, got {event:?}"),
            }
        }
        updated.sort_by_key(|r| r.id);
        assert_eq!(
            updated,
            vec![acct(1, "one!", "a@x"), acct(2, "two!", "b@x")]
        );
        let mut tx = db.transaction();
        tx.delete(&acct(1, "ignored", "ignored@x")).unwrap();
        tx.insert(&acct(3, "three", "c@x")).unwrap();
        tx.commit().await.unwrap();
        assert!(matches!(
            receiver.try_recv().unwrap(),
            prkdb::indexed_storage::ChangeEvent::Deleted { .. }
        ));
        assert_inserted_event(&mut receiver, &acct(3, "three", "c@x"));
        assert!(
            a.payload_ownership
                .lock()
                .unwrap()
                .iter()
                .all(|unique| !*unique),
            "subscribed writes retain result payloads"
        );
        assert_eq!(
            db.get::<Account>(&3).await.unwrap(),
            Some(acct(3, "three", "c@x"))
        );
    }

    #[tokio::test]
    async fn payload_retention_uses_the_pre_admission_subscriber_snapshot() {
        for subscribed in [false, true] {
            let a = Outcomes::new();
            let db = IndexedStorage::new(a.clone());
            db.insert(&acct(9, "warm", "warm@x")).await.unwrap();
            a.payload_ownership.lock().unwrap().clear();
            let prior_receiver = subscribed.then(|| db.watch());
            a.next.store(2, Ordering::SeqCst);
            let candidate = acct(1, "complete payload", "a@x");
            let write = db.insert(&candidate);
            tokio::pin!(write);
            assert!(futures::poll!(&mut write).is_pending());
            drop(prior_receiver);
            let mut late_receiver = db.watch();
            assert_eq!(*a.payload_ownership.lock().unwrap(), vec![!subscribed]);
            a.ack_gate.add_permits(1);
            write.await.unwrap();
            if subscribed {
                assert_inserted_event(&mut late_receiver, &candidate);
            } else {
                assert!(matches!(
                    late_receiver.try_recv(),
                    Err(tokio::sync::broadcast::error::TryRecvError::Empty)
                ));
            }
            assert_eq!(
                db.get::<Account>(&1).await.unwrap(),
                Some(candidate.clone())
            );
        }
    }

    #[tokio::test]
    async fn transferred_payload_survives_cancellation_before_submission() {
        let a = Outcomes::new();
        let db = IndexedStorage::new(a.clone());
        db.insert(&acct(1, "original", "a@x")).await.unwrap();
        a.payload_ownership.lock().unwrap().clear();
        a.next.store(1, Ordering::SeqCst);
        let refused_record = acct(1, "refused", "a@x");
        let refused = db.insert(&refused_record);
        tokio::pin!(refused);
        assert!(futures::poll!(&mut refused).is_pending());
        let submitted = a.submissions.load(Ordering::SeqCst);
        let accepted = acct(1, "cancelled-before-submit", "a@x");
        {
            let cancelled = db.insert(&accepted);
            tokio::pin!(cancelled);
            assert!(futures::poll!(&mut cancelled).is_pending());
        }
        assert_eq!(a.submissions.load(Ordering::SeqCst), submitted);
        a.refused_gate.add_permits(1);
        assert!(matches!(
            refused.await,
            Err(StorageError::WriteBackpressure(_))
        ));
        let updated = db
            .update::<Account, _>(&1, |r| r.role.push('!'))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(updated, acct(1, "cancelled-before-submit!", "a@x"));
        assert!(a
            .payload_ownership
            .lock()
            .unwrap()
            .iter()
            .all(|unique| *unique));
    }

    #[tokio::test]
    async fn payload_bytes_survive_post_submit_cancellation_with_and_without_subscribers() {
        for subscribed in [false, true] {
            let a = Outcomes::new();
            let db = IndexedStorage::new(a.clone());
            db.insert(&acct(1, "original", "a@x")).await.unwrap();
            a.payload_ownership.lock().unwrap().clear();
            let _receiver = subscribed.then(|| db.watch());
            a.next.store(2, Ordering::SeqCst);
            let accepted = acct(1, "cancelled-after-submit", "a@x");
            {
                let cancelled = db.insert(&accepted);
                tokio::pin!(cancelled);
                assert!(futures::poll!(&mut cancelled).is_pending());
            }
            assert_eq!(*a.payload_ownership.lock().unwrap(), vec![!subscribed]);
            a.ack_gate.add_permits(1);
            let updated = db
                .update::<Account, _>(&1, |r| r.role.push('!'))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(updated, acct(1, "cancelled-after-submit!", "a@x"));
            assert!(a
                .payload_ownership
                .lock()
                .unwrap()
                .iter()
                .all(|unique| *unique == !subscribed));
        }
    }

    #[tokio::test]
    async fn transferred_payload_survives_uncertain_mixed_frame_settlement() {
        let a = Outcomes::new();
        let db = IndexedStorage::new(a.clone());
        db.insert_batch(&[acct(1, "original", "a@x"), acct(2, "delete", "b@x")])
            .await
            .unwrap();
        a.payload_ownership.lock().unwrap().clear();
        a.next.store(3, Ordering::SeqCst);
        let mut tx = db.transaction();
        tx.delete(&acct(2, "ignored", "ignored@x")).unwrap();
        tx.insert(&acct(1, "late full payload", "a@x")).unwrap();
        assert!(matches!(
            tx.commit().await,
            Err(StorageError::WriteNotConfirmed(_))
        ));
        assert_eq!(*a.payload_ownership.lock().unwrap(), vec![true]);
        let query = db.query_by::<Account>("role", &"late full payload");
        tokio::pin!(query);
        assert!(futures::poll!(&mut query).is_pending());
        a.barrier_gate.add_permits(1);
        assert_eq!(
            query.await.unwrap(),
            vec![acct(1, "late full payload", "a@x")]
        );
        assert!(db.get::<Account>(&2).await.unwrap().is_none());
        assert_eq!(db.count::<Account>().await.unwrap(), 1);
        assert_eq!(a.barriers.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn transaction_waits_all_reservations_before_registering_or_claiming() {
        let a = Outcomes::new();
        let db = IndexedStorage::new(a.clone());
        db.insert(&acct(1, "one", "a@x")).await.unwrap();
        a.block_get.store(true, Ordering::SeqCst);
        let reserved = db.update::<Account, _>(&1, |r| r.role.push('!'));
        tokio::pin!(reserved);
        assert!(futures::poll!(&mut reserved).is_pending());
        let count = a.submissions.load(Ordering::SeqCst);
        let mut tx = db.transaction();
        tx.insert(&acct(1, "replacement", "a@x")).unwrap();
        tx.insert(&acct(2, "new", "claim@x")).unwrap();
        let commit = tx.commit();
        tokio::pin!(commit);
        assert!(futures::poll!(&mut commit).is_pending());
        assert_eq!(a.submissions.load(Ordering::SeqCst), count);
        // A write outside the blocked transaction can still claim its second value.
        let winner_record = acct(3, "winner", "claim@x");
        let winner = db.insert(&winner_record);
        tokio::pin!(winner);
        assert!(
            matches!(futures::poll!(&mut winner), std::task::Poll::Ready(Ok(()))),
            "unrelated claim must remain available"
        );
        a.get_gate.add_permits(1);
        reserved.await.unwrap();
        assert!(is_unique_violation(&commit.await.unwrap_err(), "email"));
        assert!(db.get::<Account>(&2).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn a_multicollection_transaction_waiting_on_b_wakes_when_a_quarantines() {
        let a = Outcomes::new();
        let db = IndexedStorage::new(a.clone());
        db.insert(&acct(1, "a", "a@x")).await.unwrap();
        db.insert(&Plain {
            id: 1,
            value: "b".into(),
        })
        .await
        .unwrap();
        let callbacks = AtomicUsize::new(0);
        a.block_get.store(true, Ordering::SeqCst);
        let held_b = db.update::<Plain, _>(&1, |_| {
            callbacks.fetch_add(1, Ordering::SeqCst);
        });
        tokio::pin!(held_b);
        assert!(futures::poll!(&mut held_b).is_pending());
        let initial = a.submissions.load(Ordering::SeqCst);
        let mut tx = db.transaction();
        tx.insert(&acct(1, "replace a", "a@x")).unwrap();
        tx.insert(&Plain {
            id: 1,
            value: "replace b".into(),
        })
        .unwrap();
        let commit = tx.commit();
        tokio::pin!(commit);
        assert!(futures::poll!(&mut commit).is_pending());
        assert_eq!(a.submissions.load(Ordering::SeqCst), initial);
        a.next.store(3, Ordering::SeqCst);
        assert!(matches!(
            db.insert(&acct(2, "uncertain", "b@x")).await,
            Err(StorageError::WriteNotConfirmed(_))
        ));
        a.fail_barrier.store(true, Ordering::SeqCst);
        a.barrier_gate.add_permits(1);
        let error = tokio::time::timeout(std::time::Duration::from_secs(1), commit)
            .await
            .expect("every target quarantine must wake a transaction blocked on another collection")
            .unwrap_err();
        assert!(matches!(error, StorageError::Internal(ref context) if context.contains("reopen")));
        assert_eq!(callbacks.load(Ordering::SeqCst), 0);
        assert_eq!(a.submissions.load(Ordering::SeqCst), initial + 1);
        assert_eq!(a.barriers.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn quarantine_during_canonical_input_reports_zero_callback_execution() {
        let a = Outcomes::new();
        let db = IndexedStorage::new(a.clone());
        db.insert(&acct(1, "original", "a@x")).await.unwrap();
        let callbacks = AtomicUsize::new(0);
        a.block_get.store(true, Ordering::SeqCst);
        let update = db.update::<Account, _>(&1, |_| {
            callbacks.fetch_add(1, Ordering::SeqCst);
        });
        tokio::pin!(update);
        assert!(futures::poll!(&mut update).is_pending());
        a.next.store(3, Ordering::SeqCst);
        assert!(matches!(
            db.insert(&acct(2, "uncertain", "b@x")).await,
            Err(StorageError::WriteNotConfirmed(_))
        ));
        a.fail_barrier.store(true, Ordering::SeqCst);
        a.barrier_gate.add_permits(1);
        let error = tokio::time::timeout(std::time::Duration::from_secs(1), update)
            .await
            .unwrap()
            .unwrap_err();
        assert!(
            matches!(error, StorageError::Internal(ref context) if context.contains("reopen") && context.contains("callback did not run")),
            "{error}"
        );
        assert_eq!(callbacks.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn bulk_predicates_read_canonical_bytes_after_refusal() {
        let a = Outcomes::new();
        let db = IndexedStorage::new(a.clone());
        db.insert(&acct(1, "original", "a@x")).await.unwrap();
        a.next.store(1, Ordering::SeqCst);
        let refused_record = acct(1, "refused", "a@x");
        let first = db.insert(&refused_record);
        tokio::pin!(first);
        assert!(futures::poll!(&mut first).is_pending());
        let calls = AtomicUsize::new(0);
        let bulk = db.update_where::<Account, _, _>(
            |r| r.role == "original",
            |r| {
                calls.fetch_add(1, Ordering::SeqCst);
                r.role.push('!');
            },
        );
        tokio::pin!(bulk);
        assert!(futures::poll!(&mut bulk).is_pending());
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        a.refused_gate.add_permits(1);
        let (_, result) = tokio::join!(first, bulk);
        assert_eq!(result.unwrap(), 1);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            db.get::<Account>(&1).await.unwrap().unwrap().role,
            "original!"
        );
    }

    #[tokio::test]
    async fn a_settled_empty_recovery_removes_prior_unique_and_range_postings() {
        let a = Outcomes::new();
        let db = IndexedStorage::new(a.clone());
        let record = acct(1, "original", "a@x");
        db.insert(&record).await.unwrap();
        assert_eq!(
            db.query_range::<Account>("role", &"a", &"z")
                .await
                .unwrap()
                .len(),
            1
        );
        a.next.store(3, Ordering::SeqCst);
        assert!(matches!(
            db.delete(&record).await,
            Err(StorageError::WriteNotConfirmed(_))
        ));
        a.barrier_gate.add_permits(1);
        assert!(db
            .query_by::<Account>("email", &"a@x")
            .await
            .unwrap()
            .is_empty());
        assert!(db
            .query_range::<Account>("role", &"a", &"z")
            .await
            .unwrap()
            .is_empty());
        assert_eq!(db.count::<Account>().await.unwrap(), 0);
        db.insert(&acct(2, "replacement", "a@x")).await.unwrap();
        assert_eq!(
            db.query_by::<Account>("email", &"a@x").await.unwrap(),
            vec![acct(2, "replacement", "a@x")]
        );
        assert_eq!(a.barriers.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn callback_primary_keys_are_immutable_for_single_and_bulk_updates() {
        let db = IndexedStorage::new(Arc::new(InMemoryAdapter::new()));
        let rows = [acct(1, "one", "a@x"), acct(2, "two", "b@x")];
        db.insert_batch(&rows).await.unwrap();
        let err = db
            .update::<Account, _>(&1, |r| r.id = 3)
            .await
            .expect_err("immutable id");
        assert!(matches!(err, StorageError::Validation(_)));
        let err = db
            .update_where::<Account, _, _>(
                |_| true,
                |r| {
                    r.role.push('!');
                    if r.id == 2 {
                        r.id = 4;
                    }
                },
            )
            .await
            .expect_err("one invalid output refuses the whole frame");
        assert!(matches!(err, StorageError::Validation(_)));
        assert_eq!(db.get::<Account>(&1).await.unwrap(), Some(rows[0].clone()));
        assert_eq!(db.get::<Account>(&2).await.unwrap(), Some(rows[1].clone()));
        assert_eq!(db.count::<Account>().await.unwrap(), 2);
    }

    #[tokio::test]
    async fn upsert_existence_is_canonical_after_a_refused_first_insert() {
        let a = Outcomes::new();
        let db = IndexedStorage::new(a.clone());
        db.insert(&acct(9, "warm", "warm@x")).await.unwrap();
        a.next.store(1, Ordering::SeqCst);
        let candidate = acct(1, "refused", "a@x");
        let first = db.insert(&candidate);
        tokio::pin!(first);
        assert!(futures::poll!(&mut first).is_pending());
        let accepted = acct(1, "accepted", "a@x");
        let upsert = db.upsert(&accepted);
        tokio::pin!(upsert);
        assert!(futures::poll!(&mut upsert).is_pending());
        a.refused_gate.add_permits(1);
        let (_, result) = tokio::join!(first, upsert);
        assert!(!result.unwrap(), "there was no canonical prior record");
    }

    #[tokio::test]
    async fn subscribed_delete_does_not_emit_an_effect_for_a_refused_insert() {
        let a = Outcomes::new();
        let db = IndexedStorage::new(a.clone());
        db.insert(&acct(9, "warm", "warm@x")).await.unwrap();
        let mut receiver = db.watch();
        a.next.store(1, Ordering::SeqCst);
        let candidate = acct(1, "refused", "a@x");
        let first = db.insert(&candidate);
        tokio::pin!(first);
        assert!(futures::poll!(&mut first).is_pending());
        let delete = db.delete(&candidate);
        tokio::pin!(delete);
        assert!(futures::poll!(&mut delete).is_pending());
        a.refused_gate.add_permits(1);
        let (_, result) = tokio::join!(first, delete);
        result.unwrap();
        assert!(matches!(
            receiver.try_recv(),
            Err(tokio::sync::broadcast::error::TryRecvError::Empty)
        ));
    }

    #[tokio::test]
    async fn a_new_subscriber_cannot_turn_unfenced_delete_existence_into_an_effect_event() {
        let a = Outcomes::new();
        let db = IndexedStorage::new(a.clone());
        db.insert(&acct(9, "warm", "warm@x")).await.unwrap();
        a.next.store(1, Ordering::SeqCst);
        let candidate = acct(1, "refused", "a@x");
        let first = db.insert(&candidate);
        tokio::pin!(first);
        assert!(futures::poll!(&mut first).is_pending());
        let delete = db.delete(&candidate);
        tokio::pin!(delete);
        assert!(futures::poll!(&mut delete).is_pending());
        let mut receiver = db.watch();
        a.refused_gate.add_permits(1);
        let (_, result) = tokio::join!(first, delete);
        result.unwrap();
        assert!(matches!(
            receiver.try_recv(),
            Err(tokio::sync::broadcast::error::TryRecvError::Empty)
        ));
    }

    #[tokio::test]
    async fn uncertain_input_waits_for_actual_landing_before_callback() {
        let a = Outcomes::new();
        let db = IndexedStorage::new(a.clone());
        db.insert(&acct(1, "original", "a@x")).await.unwrap();
        a.next.store(3, Ordering::SeqCst);
        assert!(matches!(
            db.insert(&acct(1, "late", "a@x")).await,
            Err(StorageError::WriteNotConfirmed(_))
        ));
        let calls = AtomicUsize::new(0);
        let update = db.update::<Account, _>(&1, |r| {
            calls.fetch_add(1, Ordering::SeqCst);
            r.role.push('!');
        });
        tokio::pin!(update);
        assert!(futures::poll!(&mut update).is_pending());
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        a.barrier_gate.add_permits(1);
        assert_eq!(update.await.unwrap().unwrap().role, "late!");
        assert_eq!(a.barriers.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn same_key_callbacks_observe_each_others_acknowledged_changes() {
        let a = Outcomes::new();
        let db = IndexedStorage::new(a.clone());
        db.insert(&acct(1, "original", "a@x")).await.unwrap();
        a.block_get.store(true, Ordering::SeqCst);
        let calls = AtomicUsize::new(0);
        let first = db.update::<Account, _>(&1, |r| {
            calls.fetch_add(1, Ordering::SeqCst);
            r.role.push('a');
        });
        tokio::pin!(first);
        assert!(futures::poll!(&mut first).is_pending());
        let second = db.update::<Account, _>(&1, |r| {
            calls.fetch_add(1, Ordering::SeqCst);
            r.role.push('b');
        });
        tokio::pin!(second);
        assert!(futures::poll!(&mut second).is_pending());
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        a.get_gate.add_permits(1);
        let (_, result) = tokio::join!(first, second);
        assert_eq!(result.unwrap().unwrap().role, "originalab");
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn bulk_namespace_waits_for_key_input_without_mutex_upgrade_deadlock() {
        let a = Outcomes::new();
        let db = IndexedStorage::new(a.clone());
        db.insert(&acct(1, "original", "a@x")).await.unwrap();
        a.block_get.store(true, Ordering::SeqCst);
        let first = db.update::<Account, _>(&1, |r| r.role.push('a'));
        tokio::pin!(first);
        assert!(futures::poll!(&mut first).is_pending());
        let bulk = db.update_where::<Account, _, _>(|_| true, |r| r.role.push('b'));
        tokio::pin!(bulk);
        assert!(futures::poll!(&mut bulk).is_pending());
        a.get_gate.add_permits(1);
        let (_, result) = tokio::time::timeout(std::time::Duration::from_secs(1), async {
            tokio::join!(first, bulk)
        })
        .await
        .expect("key registration must not need a mutex held by bulk");
        assert_eq!(result.unwrap(), 1);
        assert_eq!(
            db.get::<Account>(&1).await.unwrap().unwrap().role,
            "originalab"
        );
    }

    #[tokio::test]
    async fn cancellation_before_callback_releases_key_reservation_without_invoking_callback() {
        let a = Outcomes::new();
        let db = IndexedStorage::new(a.clone());
        db.insert(&acct(1, "original", "a@x")).await.unwrap();
        let calls = AtomicUsize::new(0);
        a.block_get.store(true, Ordering::SeqCst);
        {
            let cancelled = db.update::<Account, _>(&1, |_| {
                calls.fetch_add(1, Ordering::SeqCst);
            });
            tokio::pin!(cancelled);
            assert!(futures::poll!(&mut cancelled).is_pending());
        }
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        db.update::<Account, _>(&1, |r| r.role.push('!'))
            .await
            .unwrap();
        assert_eq!(
            db.get::<Account>(&1).await.unwrap().unwrap().role,
            "original!"
        );
    }

    #[tokio::test]
    async fn callback_panic_releases_reservation_for_a_successful_same_key_update() {
        let db = IndexedStorage::new(Arc::new(InMemoryAdapter::new()));
        db.insert(&acct(1, "original", "a@x")).await.unwrap();
        use futures::FutureExt;
        let panic =
            std::panic::AssertUnwindSafe(db.update::<Account, _>(&1, |_| panic!("callback panic")))
                .catch_unwind()
                .await;
        assert!(panic.is_err());
        db.update::<Account, _>(&1, |r| r.role.push('!'))
            .await
            .unwrap();
        assert_eq!(
            db.get::<Account>(&1).await.unwrap().unwrap().role,
            "original!"
        );
    }

    #[tokio::test]
    async fn cancellation_after_registration_completes_detached_index_bookkeeping() {
        let a = Outcomes::new();
        let db = IndexedStorage::new(a.clone());
        db.insert(&acct(1, "original", "a@x")).await.unwrap();
        let calls = AtomicUsize::new(0);
        a.next.store(2, Ordering::SeqCst);
        {
            let cancelled = db.update::<Account, _>(&1, |r| {
                calls.fetch_add(1, Ordering::SeqCst);
                r.role.push('a');
            });
            tokio::pin!(cancelled);
            assert!(futures::poll!(&mut cancelled).is_pending());
        }
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "registered callback ran once"
        );
        let successor = db.update::<Account, _>(&1, |r| r.role.push('b'));
        tokio::pin!(successor);
        assert!(futures::poll!(&mut successor).is_pending());
        a.ack_gate.add_permits(1);
        assert_eq!(successor.await.unwrap().unwrap().role, "originalab");
        assert_eq!(
            db.query_by::<Account>("role", &"originalab")
                .await
                .unwrap()
                .len(),
            1
        );
        assert!(db
            .query_by::<Account>("role", &"original")
            .await
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    async fn quarantine_wakes_already_sleeping_key_reservation_and_namespace_waiters() {
        let a = Outcomes::new();
        let db = IndexedStorage::new(a.clone());
        db.insert(&acct(1, "original", "a@x")).await.unwrap();
        a.next.store(4, Ordering::SeqCst);
        let uncertain_record = acct(1, "uncertain", "a@x");
        let uncertain = db.insert(&uncertain_record);
        tokio::pin!(uncertain);
        assert!(futures::poll!(&mut uncertain).is_pending());
        let calls = AtomicUsize::new(0);
        let key = db.update::<Account, _>(&1, |_| {
            calls.fetch_add(1, Ordering::SeqCst);
        });
        tokio::pin!(key);
        assert!(
            futures::poll!(&mut key).is_pending(),
            "waiting existing key count"
        );
        let candidate = acct(1, "next", "a@x");
        let reservation = db.insert(&candidate);
        tokio::pin!(reservation);
        assert!(
            futures::poll!(&mut reservation).is_pending(),
            "waiting reservation release"
        );
        let bulk = db.delete_where::<Account, _>(|_| {
            calls.fetch_add(1, Ordering::SeqCst);
            true
        });
        tokio::pin!(bulk);
        assert!(
            futures::poll!(&mut bulk).is_pending(),
            "waiting namespace exclusive gate"
        );
        a.ack_gate.add_permits(1);
        assert!(matches!(
            uncertain.await,
            Err(StorageError::WriteNotConfirmed(_))
        ));
        let query = db.query_by::<Account>("role", &"original");
        tokio::pin!(query);
        assert!(
            futures::poll!(&mut query).is_pending(),
            "waiting recovery/reload"
        );
        let submitted = a.submissions.load(Ordering::SeqCst);
        a.fail_barrier.store(true, Ordering::SeqCst);
        a.barrier_gate.add_permits(1);
        let results = tokio::time::timeout(std::time::Duration::from_secs(1), async {
            let (key, reservation, bulk, query) = tokio::join!(key, reservation, bulk, query);
            vec![
                key.map(|_| ()),
                reservation,
                bulk.map(|_| ()),
                query.map(|_| ()),
            ]
        })
        .await
        .expect("all already-sleeping waits must wake on quarantine");
        for result in results {
            assert!(
                matches!(result, Err(StorageError::Internal(ref context)) if context.contains("reopen") && context.contains("not submitted"))
            );
        }
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert_eq!(a.submissions.load(Ordering::SeqCst), submitted);
        assert_eq!(a.barriers.load(Ordering::SeqCst), 1);
    }

    #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    struct Plain {
        #[id]
        id: u64,
        value: String,
    }

    #[tokio::test]
    async fn unindexed_upsert_batch_counts_canonical_distinct_existing_keys() {
        let a = Outcomes::new();
        let db = IndexedStorage::new(a.clone());
        db.insert(&Plain {
            id: 9,
            value: "warm".into(),
        })
        .await
        .unwrap();
        a.next.store(1, Ordering::SeqCst);
        let refused = Plain {
            id: 1,
            value: "refused".into(),
        };
        let first = db.insert(&refused);
        tokio::pin!(first);
        assert!(futures::poll!(&mut first).is_pending());
        let rows = [
            Plain {
                id: 1,
                value: "accepted".into(),
            },
            Plain {
                id: 9,
                value: "updated".into(),
            },
            Plain {
                id: 9,
                value: "last".into(),
            },
        ];
        let upsert = db.upsert_batch(&rows);
        tokio::pin!(upsert);
        assert!(futures::poll!(&mut upsert).is_pending());
        a.refused_gate.add_permits(1);
        let (_, result) = tokio::join!(first, upsert);
        assert_eq!(result.unwrap(), 1);
        assert_eq!(db.get::<Plain>(&9).await.unwrap().unwrap().value, "last");
    }

    #[tokio::test]
    async fn delete_counts_keep_accepted_request_semantics_for_duplicates_and_absence() {
        let db = IndexedStorage::new(Arc::new(InMemoryAdapter::new()));
        let record = acct(1, "present", "a@x");
        db.insert(&record).await.unwrap();
        assert_eq!(
            db.delete_batch(&[record.clone(), record.clone(), acct(2, "absent", "b@x")])
                .await
                .unwrap(),
            3
        );
        let mut tx = db.transaction();
        tx.delete(&record).unwrap();
        tx.delete(&record).unwrap();
        assert_eq!(tx.commit().await.unwrap(), 2);
    }

    #[derive(Clone, Debug, Default)]
    struct TimestampCalls(Arc<AtomicUsize>);
    impl PartialEq for TimestampCalls {
        fn eq(&self, other: &Self) -> bool {
            Arc::ptr_eq(&self.0, &other.0)
        }
    }

    #[derive(Collection, Serialize, Deserialize, Clone, Debug)]
    struct Timed {
        #[id]
        id: u64,
        created: u64,
        updated: u64,
        #[serde(skip)]
        calls: TimestampCalls,
    }
    impl prkdb_types::Timestamped for Timed {
        fn created_at(&self) -> u64 {
            self.created
        }
        fn updated_at(&self) -> u64 {
            self.updated
        }
        fn set_created_at(&mut self, value: u64) {
            self.created = value;
        }
        fn set_updated_at(&mut self, value: u64) {
            self.updated = value;
        }
        fn touch(&mut self) {
            self.calls.0.fetch_add(1, Ordering::SeqCst);
            self.updated = 2;
        }
        fn init_timestamps(&mut self) {
            self.calls.0.fetch_add(1, Ordering::SeqCst);
            self.created = 1;
            self.updated = 1;
        }
    }

    #[tokio::test]
    async fn timestamped_upsert_waits_refused_predecessor_before_choosing_timestamps() {
        let a = Outcomes::new();
        let db = IndexedStorage::new(a.clone());
        let calls = Arc::new(AtomicUsize::new(0));
        let refused = Timed {
            id: 1,
            created: 0,
            updated: 0,
            calls: TimestampCalls(calls.clone()),
        };
        // Warm this unindexed collection without the target id.
        db.insert(&Timed {
            id: 9,
            ..refused.clone()
        })
        .await
        .unwrap();
        a.next.store(1, Ordering::SeqCst);
        let first = db.insert(&refused);
        tokio::pin!(first);
        assert!(futures::poll!(&mut first).is_pending());
        let mut record = refused.clone();
        let upsert = db.upsert_timestamped(&mut record);
        tokio::pin!(upsert);
        assert!(futures::poll!(&mut upsert).is_pending());
        assert_eq!(
            calls.load(Ordering::SeqCst),
            0,
            "timestamp choice waits canonical prior existence"
        );
        a.refused_gate.add_permits(1);
        let (_, result) = tokio::join!(first, upsert);
        assert!(!result.unwrap());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(db.get::<Timed>(&1).await.unwrap().unwrap().updated, 1);
    }

    #[tokio::test]
    async fn timestamped_upsert_uses_actual_late_landing_for_timestamp_choice() {
        let a = Outcomes::new();
        let db = IndexedStorage::new(a.clone());
        let calls = Arc::new(AtomicUsize::new(0));
        let late = Timed {
            id: 1,
            created: 5,
            updated: 5,
            calls: TimestampCalls(calls.clone()),
        };
        db.insert(&Timed {
            id: 9,
            ..late.clone()
        })
        .await
        .unwrap();
        a.next.store(3, Ordering::SeqCst);
        assert!(matches!(
            db.insert(&late).await,
            Err(StorageError::WriteNotConfirmed(_))
        ));
        let mut record = late.clone();
        let upsert = db.upsert_timestamped(&mut record);
        tokio::pin!(upsert);
        assert!(futures::poll!(&mut upsert).is_pending());
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        a.barrier_gate.add_permits(1);
        assert!(upsert.await.unwrap());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(db.get::<Timed>(&1).await.unwrap().unwrap().updated, 2);
    }

    #[tokio::test]
    async fn quarantine_refuses_a_registered_successor_waiting_for_submission_order() {
        let a = Outcomes::new();
        let db = IndexedStorage::new(a.clone());
        db.insert(&acct(9, "warm", "warm@x")).await.unwrap();
        a.next.store(1, Ordering::SeqCst);
        let stalled_record = acct(1, "stalled", "a@x");
        let predecessor = db.insert(&stalled_record);
        tokio::pin!(predecessor);
        assert!(futures::poll!(&mut predecessor).is_pending());
        let next_record = acct(1, "next", "a@x");
        let successor = db.insert(&next_record);
        tokio::pin!(successor);
        assert!(
            futures::poll!(&mut successor).is_pending(),
            "registered but not yet submitted"
        );
        a.next.store(3, Ordering::SeqCst);
        assert!(matches!(
            db.insert(&acct(2, "uncertain", "b@x")).await,
            Err(StorageError::WriteNotConfirmed(_))
        ));
        let submitted = a.submissions.load(Ordering::SeqCst);
        a.fail_barrier.store(true, Ordering::SeqCst);
        a.barrier_gate.add_permits(1);
        let result = tokio::time::timeout(std::time::Duration::from_secs(1), successor)
            .await
            .expect("a submission-order waiter must wake on quarantine");
        assert!(
            matches!(result, Err(StorageError::Internal(ref context)) if context.contains("reopen") && context.contains("not submitted"))
        );
        assert_eq!(a.submissions.load(Ordering::SeqCst), submitted);
        a.refused_gate.add_permits(1);
        assert!(matches!(
            predecessor.await,
            Err(StorageError::WriteBackpressure(_))
        ));
    }

    #[tokio::test]
    async fn an_index_query_already_reading_a_record_wakes_on_quarantine() {
        let a = Outcomes::new();
        let db = IndexedStorage::new(a.clone());
        db.insert(&acct(1, "original", "a@x")).await.unwrap();
        a.block_get.store(true, Ordering::SeqCst);
        let query = db.query_by::<Account>("role", &"original");
        tokio::pin!(query);
        assert!(
            futures::poll!(&mut query).is_pending(),
            "index lookup finished; record get is gated"
        );
        a.next.store(3, Ordering::SeqCst);
        assert!(matches!(
            db.insert(&acct(2, "uncertain", "b@x")).await,
            Err(StorageError::WriteNotConfirmed(_))
        ));
        a.fail_barrier.store(true, Ordering::SeqCst);
        a.barrier_gate.add_permits(1);
        let error = tokio::time::timeout(std::time::Duration::from_secs(1), query)
            .await
            .expect("record read must observe quarantine without releasing its get gate")
            .expect_err("a query cannot succeed from quarantined state");
        assert!(matches!(error, StorageError::Internal(ref context) if context.contains("reopen")));
        assert_eq!(a.barriers.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn quarantine_after_callback_reports_submission_refusal_without_denying_callback_execution(
    ) {
        let a = Outcomes::new();
        let db = Arc::new(IndexedStorage::new(a.clone()));
        db.insert(&acct(1, "original", "a@x")).await.unwrap();
        let initial = a.submissions.load(Ordering::SeqCst);
        a.next.store(4, Ordering::SeqCst);
        let (terminal, reached) = std::sync::mpsc::channel();
        let other = {
            let db = db.clone();
            tokio::spawn(async move {
                let error = db.insert(&acct(2, "uncertain", "b@x")).await.unwrap_err();
                assert!(matches!(error, StorageError::WriteNotConfirmed(_)));
                let error = db
                    .query_by::<Account>("role", &"original")
                    .await
                    .unwrap_err();
                assert!(matches!(error, StorageError::Internal(_)));
                terminal.send(()).unwrap();
            })
        };
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            while a.submissions.load(Ordering::SeqCst) == initial {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("uncertain writer reaches the acknowledgement gate");
        let calls = AtomicUsize::new(0);
        let error = db
            .update::<Account, _>(&1, |record| {
                calls.fetch_add(1, Ordering::SeqCst);
                record.role.push('!');
                a.fail_barrier.store(true, Ordering::SeqCst);
                a.barrier_gate.add_permits(1);
                a.ack_gate.add_permits(1);
                reached
                    .recv_timeout(std::time::Duration::from_secs(2))
                    .expect("another key quarantines the collection before callback returns");
            })
            .await
            .unwrap_err();
        other.await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(
            matches!(error, StorageError::Internal(ref context) if context.contains("reopen") && context.contains("not submitted") && !context.contains("callback did not run")),
            "{error}"
        );
        assert_eq!(
            a.submissions.load(Ordering::SeqCst),
            initial + 1,
            "only the other uncertain write was submitted"
        );
    }

    async fn assert_quarantine_interrupts_read<T: std::fmt::Debug>(
        a: &Arc<Outcomes>,
        db: &IndexedStorage<Outcomes>,
        read: impl std::future::Future<Output = Result<T, StorageError>>,
    ) {
        tokio::pin!(read);
        assert!(
            futures::poll!(&mut read).is_pending(),
            "typed read is already waiting in storage"
        );
        a.next.store(3, Ordering::SeqCst);
        assert!(matches!(
            db.insert(&acct(2, "uncertain", "b@x")).await,
            Err(StorageError::WriteNotConfirmed(_))
        ));
        a.fail_barrier.store(true, Ordering::SeqCst);
        a.barrier_gate.add_permits(1);
        let error = tokio::time::timeout(std::time::Duration::from_secs(1), read)
            .await
            .expect("typed read must wake without releasing its storage gate")
            .expect_err("a quarantined typed read cannot return success");
        assert!(
            matches!(error, StorageError::Internal(ref context) if context.contains("reopen")),
            "{error}"
        );
        assert_eq!(a.barriers.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_typed_get_already_waiting_in_storage_wakes_on_quarantine() {
        let a = Outcomes::new();
        let db = IndexedStorage::new(a.clone());
        db.insert(&acct(1, "original", "a@x")).await.unwrap();
        a.block_get.store(true, Ordering::SeqCst);
        assert_quarantine_interrupts_read(&a, &db, db.get::<Account>(&1)).await;
    }

    #[tokio::test]
    async fn a_typed_count_already_waiting_in_storage_wakes_on_quarantine() {
        let a = Outcomes::new();
        let db = IndexedStorage::new(a.clone());
        db.insert(&acct(1, "original", "a@x")).await.unwrap();
        a.block_count.store(true, Ordering::SeqCst);
        assert_quarantine_interrupts_read(&a, &db, db.count::<Account>()).await;
    }

    #[tokio::test]
    async fn a_scan_query_already_waiting_in_storage_wakes_on_quarantine() {
        let a = Outcomes::new();
        let db = IndexedStorage::new(a.clone());
        db.insert(&acct(1, "original", "a@x")).await.unwrap();
        a.block_scan.store(true, Ordering::SeqCst);
        assert_quarantine_interrupts_read(&a, &db, db.query::<Account>().collect()).await;
    }

    #[tokio::test]
    async fn a_typed_exists_already_waiting_in_storage_wakes_on_quarantine() {
        let a = Outcomes::new();
        let db = IndexedStorage::new(a.clone());
        db.insert(&acct(1, "original", "a@x")).await.unwrap();
        a.block_get.store(true, Ordering::SeqCst);
        assert_quarantine_interrupts_read(&a, &db, db.exists::<Account>(&1)).await;
    }

    #[tokio::test]
    async fn a_compound_query_already_waiting_in_storage_wakes_on_quarantine() {
        let a = Outcomes::new();
        let db = IndexedStorage::new(a.clone());
        db.insert(&acct(1, "original", "a@x")).await.unwrap();
        db.create_compound_index::<Account, _>("role_email", |r| {
            vec![r.role.clone(), r.email.clone()]
        })
        .await
        .unwrap();
        a.block_get.store(true, Ordering::SeqCst);
        assert_quarantine_interrupts_read(
            &a,
            &db,
            db.query_compound::<Account>("role_email", vec!["original".into(), "a@x".into()]),
        )
        .await;
    }

    #[tokio::test]
    async fn a_text_search_already_waiting_in_storage_wakes_on_quarantine() {
        let a = Outcomes::new();
        let db = IndexedStorage::new(a.clone());
        db.insert(&acct(1, "original", "a@x")).await.unwrap();
        // Install the existing persisted text format directly to exercise load and
        // quarantine together, independently of text index creation.
        let directory = tempdir().unwrap();
        let path = directory.path().join("indexes.bin");
        let pk = a
            .inner
            .scan_prefix(&[])
            .await
            .unwrap()
            .into_iter()
            .find(|(_, data)| serde_json::from_slice::<Account>(data).is_ok())
            .unwrap()
            .0;
        type Fields =
            std::collections::BTreeMap<String, std::collections::BTreeMap<Vec<u8>, Vec<Vec<u8>>>>;
        let text = std::collections::BTreeMap::from([(
            "role".to_string(),
            std::collections::BTreeMap::from([("original".to_string(), vec![pk])]),
        )]);
        let collections = std::collections::BTreeMap::from([(
            <Account as prkdb_types::collection::Collection>::persisted_name().into_owned(),
            (Fields::new(), Fields::new(), text),
        )]);
        std::fs::write(
            &path,
            bincode::serde::encode_to_vec((1u32, collections), bincode::config::standard())
                .unwrap(),
        )
        .unwrap();
        db.load_indexes(&path).await.unwrap();
        a.block_get.store(true, Ordering::SeqCst);
        assert_quarantine_interrupts_read(&a, &db, db.search::<Account>("role", "original")).await;
    }

    #[tokio::test]
    async fn quarantine_wakes_key_bulk_query_and_registration_waiters() {
        let a = Outcomes::new();
        let db = IndexedStorage::new(a.clone());
        db.insert(&acct(1, "original", "a@x")).await.unwrap();
        a.next.store(3, Ordering::SeqCst);
        let original = db.insert(&acct(1, "uncertain", "a@x")).await.unwrap_err();
        assert!(
            matches!(original, StorageError::WriteNotConfirmed(ref message) if message == "original uncertain write")
        );
        let calls = AtomicUsize::new(0);
        let key = db.update::<Account, _>(&1, |_| {
            calls.fetch_add(1, Ordering::SeqCst);
        });
        let bulk = db.delete_where::<Account, _>(|_| {
            calls.fetch_add(1, Ordering::SeqCst);
            true
        });
        let query = db.query_by::<Account>("role", &"original");
        let candidate = acct(2, "new", "b@x");
        let registration = db.insert(&candidate);
        tokio::pin!(key, bulk, query, registration);
        assert!(futures::poll!(&mut key).is_pending());
        assert!(futures::poll!(&mut bulk).is_pending());
        assert!(futures::poll!(&mut query).is_pending());
        assert!(futures::poll!(&mut registration).is_pending());
        let submitted = a.submissions.load(Ordering::SeqCst);
        a.fail_barrier.store(true, Ordering::SeqCst);
        a.barrier_gate.add_permits(1);
        let results = tokio::time::timeout(std::time::Duration::from_secs(1), async {
            let (key, bulk, query, registration) = tokio::join!(key, bulk, query, registration);
            vec![
                key.map(|_| ()),
                bulk.map(|_| ()),
                query.map(|_| ()),
                registration,
            ]
        })
        .await
        .expect("quarantine must wake every dependent wait");
        for result in results {
            let error = result.unwrap_err();
            assert!(
                matches!(error, StorageError::Internal(ref context) if context.contains("reopen") && context.contains("not submitted")),
                "{error}"
            );
        }
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert_eq!(a.submissions.load(Ordering::SeqCst), submitted);
        assert_eq!(
            a.barriers.load(Ordering::SeqCst),
            1,
            "single settlement attempt"
        );
    }
}
