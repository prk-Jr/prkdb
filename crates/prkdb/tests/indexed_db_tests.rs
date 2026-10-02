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

/// The ordered view a range or prefix query builds is kept in step with later writes:
/// new values, moved values and deleted records.
#[tokio::test]
async fn range_and_prefix_queries_follow_writes_after_the_first_query() {
    let db = IndexedStorage::new(Arc::new(InMemoryAdapter::new()));
    let reading = |id: u64, value: i64| Reading {
        id,
        value,
        label: format!("l{value}"),
    };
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
