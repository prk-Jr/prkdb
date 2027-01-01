//! KEY-02: what `IndexedStorage` guarantees on each storage backend. A write of several
//! records to a collection with a unique index needs a backend that applies a batch
//! completely or not at all; on any other it is refused before it changes anything.

use prkdb::indexed_storage::IndexedStorage;
use prkdb::storage::{CollectionPartitionedAdapter, InMemoryAdapter, WalStorageAdapter};
use prkdb_core::wal::compression::CompressionConfig;
use prkdb_core::wal::frame::MAX_PAYLOAD_LEN;
use prkdb_core::wal::WalConfig;
use prkdb_macros::Collection;
use prkdb_storage_segmented::SegmentedLogAdapter;
use prkdb_storage_sled::SledAdapter;
use prkdb_storage_sql::SqliteAdapter;
use prkdb_types::error::StorageError;
use prkdb_types::storage::{StorageAdapter, WriteAck, WriteOp};
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

#[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
struct Seat {
    #[id]
    id: u64,
    #[index(unique)]
    place: String,
    #[index]
    row: u32,
}

#[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
struct Note {
    #[id]
    id: u64,
    #[index]
    topic: String,
}

fn seat(id: u64, place: &str) -> Seat {
    Seat {
        id,
        place: place.into(),
        row: 1,
    }
}

fn note(id: u64) -> Note {
    Note {
        id,
        topic: "t".into(),
    }
}

fn wal(dir: &std::path::Path) -> WalConfig {
    WalConfig {
        log_dir: dir.to_path_buf(),
        ..WalConfig::test_config()
    }
}

/// `place` of every stored seat by id, and that the indexes agree with storage.
async fn seats<S: StorageAdapter>(db: &IndexedStorage<S>) -> Vec<(u64, String)> {
    let mut all = db.all::<Seat>().await.unwrap();
    all.sort_by_key(|s| s.id);
    for s in &all {
        let held = db.query_by::<Seat>("place", &s.place).await.unwrap();
        assert_eq!(held, std::slice::from_ref(s), "one owner of {}", s.place);
    }
    assert_eq!(
        db.query_by::<Seat>("row", &1).await.unwrap().len(),
        all.len()
    );
    all.into_iter().map(|s| (s.id, s.place)).collect()
}

fn named(expected: &[(u64, &str)]) -> Vec<(u64, String)> {
    expected.iter().map(|(i, p)| (*i, p.to_string())).collect()
}

/// Batches, swaps of a unique value and refused duplicates, then a new handle's rebuild.
async fn batches_keep_unique_values<S: StorageAdapter>(storage: Arc<S>) {
    assert!(storage.atomic_batches());
    let db = IndexedStorage::new(storage.clone());
    db.insert_batch(&[seat(1, "a"), seat(2, "b"), seat(3, "c")])
        .await
        .unwrap();
    let mut swap = db.transaction();
    swap.insert(&seat(1, "b")).unwrap();
    swap.insert(&seat(2, "a")).unwrap();
    swap.delete(&seat(3, "c")).unwrap();
    swap.insert(&seat(4, "c")).unwrap();
    swap.commit().await.unwrap();
    let expected = named(&[(1, "b"), (2, "a"), (4, "c")]);
    assert_eq!(seats(&db).await, expected);
    // Refused as a whole: seat 5 is not written either.
    let err = db
        .insert_batch(&[seat(5, "e"), seat(6, "a")])
        .await
        .unwrap_err();
    assert!(matches!(err, StorageError::UniqueViolation { .. }), "{err}");
    assert_eq!(seats(&db).await, expected);
    storage.barrier().await.unwrap();
    assert_eq!(seats(&IndexedStorage::new(storage)).await, expected);
}

#[tokio::test(flavor = "multi_thread")]
async fn atomic_backends_keep_unique_values_through_batches() {
    let dir = tempfile::tempdir().unwrap();
    let path = |name: &str| dir.path().join(name);
    let sqlite = format!("sqlite://{}", path("seats.db").display());
    batches_keep_unique_values(Arc::new(InMemoryAdapter::new())).await;
    batches_keep_unique_values(Arc::new(WalStorageAdapter::new(wal(&path("wal"))).unwrap())).await;
    batches_keep_unique_values(Arc::new(
        CollectionPartitionedAdapter::new(wal(&path("parts"))).unwrap(),
    ))
    .await;
    batches_keep_unique_values(Arc::new(SledAdapter::open(path("sled")).unwrap())).await;
    batches_keep_unique_values(Arc::new(SqliteAdapter::connect(&sqlite).await.unwrap())).await;
    batches_keep_unique_values(Arc::new(
        SqliteAdapter::connect("sqlite::memory:").await.unwrap(),
    ))
    .await;
}

/// A SQLite batch that fails at its last record leaves no trace of the earlier ones, and
/// the unique values it asked for are free again.
#[tokio::test(flavor = "multi_thread")]
async fn a_batch_failing_halfway_in_sqlite_changes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("seats.db").display());
    let storage = Arc::new(SqliteAdapter::connect(&url).await.unwrap());
    let db = IndexedStorage::new(storage.clone());
    db.insert_batch(&[seat(1, "a"), seat(2, "b")])
        .await
        .unwrap();
    storage
        .migrate_table(
            "CREATE TRIGGER reject BEFORE INSERT ON kv \
             WHEN instr(NEW.v, CAST('boom' AS BLOB)) > 0 \
             BEGIN SELECT RAISE(ABORT, 'rejected'); END",
        )
        .await
        .unwrap();
    // Applied one at a time, the first put would leave seats 1 and 2 both holding "b".
    let mut tx = db.transaction();
    tx.insert(&seat(1, "b")).unwrap();
    tx.insert(&seat(2, "boom")).unwrap();
    let err = tx.commit().await.unwrap_err();
    assert!(matches!(err, StorageError::BackendError(_)), "{err}");
    let kept = named(&[(1, "a"), (2, "b")]);
    assert_eq!(seats(&db).await, kept);
    assert_eq!(seats(&IndexedStorage::new(storage.clone())).await, kept);
    storage.migrate_table("DROP TRIGGER reject").await.unwrap();
    db.insert(&seat(3, "boom")).await.unwrap();
}

/// What a backend without atomic batches still does, and what it refuses untouched.
async fn only_multi_record_unique_writes_are_refused<S: StorageAdapter>(storage: Arc<S>) {
    assert!(!storage.atomic_batches());
    let db = IndexedStorage::new(storage.clone());
    db.insert(&seat(1, "a")).await.unwrap();
    db.insert(&seat(2, "b")).await.unwrap();
    let before = storage.scan_prefix(b"").await.unwrap();
    let mut swap = db.transaction();
    swap.insert(&seat(1, "b")).unwrap();
    swap.insert(&seat(2, "a")).unwrap();
    let mut mixed = db.transaction();
    mixed.insert(&seat(3, "c")).unwrap();
    mixed.insert(&note(1)).unwrap();
    for refused in [
        swap.commit().await.map(drop),
        db.insert_batch(&[seat(3, "c"), seat(4, "d")])
            .await
            .map(drop),
        db.update_where::<Seat, _, _>(|_| true, |s| s.place.push('!'))
            .await
            .map(drop),
    ] {
        let err = refused.unwrap_err();
        assert!(
            matches!(&err, StorageError::UnsupportedCapability(m)
                if m.contains("seat") && m.contains("nothing was written")),
            "{err}"
        );
    }
    assert_eq!(
        storage.scan_prefix(b"").await.unwrap(),
        before,
        "nothing changed"
    );
    assert!(mixed.commit().await.is_err());
    assert_eq!(seats(&db).await, named(&[(1, "a"), (2, "b")]));

    // The refused values were never claimed; single-record writes keep every guarantee.
    db.insert(&seat(3, "c")).await.unwrap();
    db.upsert(&seat(3, "d")).await.unwrap();
    let err = db.insert(&seat(4, "a")).await.unwrap_err();
    assert!(matches!(err, StorageError::UniqueViolation { .. }), "{err}");
    db.delete(&seat(1, "a")).await.unwrap();
    db.insert(&seat(4, "a")).await.unwrap();
    // Neither a batch of deletes nor one without unique indexes can duplicate a value.
    db.delete_batch(&[seat(2, "b"), seat(3, "d")])
        .await
        .unwrap();
    db.insert_batch(&[note(1), note(2)]).await.unwrap();
    assert_eq!(db.query_by::<Note>("topic", &"t").await.unwrap().len(), 2);
    assert_eq!(
        seats(&IndexedStorage::new(storage)).await,
        named(&[(4, "a")])
    );
}

/// A backend with only the required methods.
#[derive(Default)]
struct Minimal {
    inner: InMemoryAdapter,
    submissions: AtomicUsize,
    limit: Option<usize>,
}

#[async_trait::async_trait]
impl StorageAdapter for Minimal {
    async fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, StorageError> {
        self.inner.get(key).await
    }
    async fn put(&self, key: &[u8], value: &[u8]) -> Result<(), StorageError> {
        self.submissions.fetch_add(1, Ordering::SeqCst);
        self.inner.put(key, value).await
    }
    async fn delete(&self, key: &[u8]) -> Result<(), StorageError> {
        self.inner.delete(key).await
    }
    async fn scan_prefix(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>, StorageError> {
        self.inner.scan_prefix(prefix).await
    }
    fn check_batch_size(&self, _: usize, _: usize, bytes: usize) -> Result<(), StorageError> {
        match self.limit {
            Some(limit) if bytes > limit => Err(StorageError::Validation(format!(
                "{bytes} bytes, over the {limit}-byte limit"
            ))),
            _ => Ok(()),
        }
    }
    fn allocation_lock(&self) -> Option<Arc<tokio::sync::Mutex<()>>> {
        self.inner.allocation_lock()
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn backends_without_atomic_batches_refuse_them_for_unique_collections() {
    let dir = tempfile::tempdir().unwrap();
    only_multi_record_unique_writes_are_refused(Arc::new(Minimal::default())).await;
    let segmented = SegmentedLogAdapter::new(dir.path(), 1 << 20, None, 100)
        .await
        .unwrap();
    only_multi_record_unique_writes_are_refused(Arc::new(segmented)).await;
}

/// The size check runs before the write claims anything or reaches the backend.
#[tokio::test]
async fn an_oversized_write_is_refused_before_it_is_submitted() {
    let storage = Arc::new(Minimal {
        limit: Some(500),
        ..Default::default()
    });
    let db = IndexedStorage::new(storage.clone());
    db.insert(&seat(1, "a")).await.unwrap();
    let submitted = storage.submissions.load(Ordering::SeqCst);
    let err = db.insert(&seat(2, &"x".repeat(500))).await.unwrap_err();
    assert!(matches!(err, StorageError::Validation(_)), "{err}");
    assert_eq!(storage.submissions.load(Ordering::SeqCst), submitted);
    assert_eq!(seats(&db).await, named(&[(1, "a")]));
}

/// Only the last write to each record counts, also for whether a collection's first batch is
/// refused: one record given twice is a single write.
#[tokio::test]
async fn a_first_batch_repeating_one_record_counts_as_one_write() {
    let dir = tempfile::tempdir().unwrap();
    let segmented = SegmentedLogAdapter::new(dir.path(), 1 << 20, None, 100);
    let db = IndexedStorage::new(Arc::new(segmented.await.unwrap()));
    let twice = [seat(1, "a"), seat(1, "b")];
    db.insert_batch(&twice).await.unwrap();
    assert_eq!(seats(&db).await, named(&[(1, "b")]));

    // Where all of them are accepted at once, the last one wins too.
    let db = IndexedStorage::new(Arc::new(InMemoryAdapter::new()));
    db.insert_batch(&twice).await.unwrap();
    assert_eq!(seats(&db).await, named(&[(1, "b")]));
}

/// A first write the backend cannot take leaves the storage as it was: no collection id is
/// allocated and the collection is not taken over from the other write paths.
#[tokio::test]
async fn a_refused_first_write_does_not_adopt_the_collection() {
    let storage = Arc::new(Minimal {
        limit: Some(500),
        ..Default::default()
    });
    let db = IndexedStorage::new(storage.clone());
    let untouched = || async { storage.scan_prefix(b"").await.unwrap().is_empty() };

    db.insert_batch(&[seat(1, "a"), seat(2, "b")])
        .await
        .unwrap_err();
    assert!(untouched().await, "a batch");
    db.insert(&seat(1, &"x".repeat(500))).await.unwrap_err();
    assert!(untouched().await, "an oversized record");
    let mut tx = db.transaction();
    tx.insert(&seat(1, "a")).unwrap();
    tx.insert(&note(1)).unwrap();
    tx.commit().await.unwrap_err();
    assert!(untouched().await, "a transaction");

    // Several operations on one record are one write, and deletes from a collection never
    // written are none.
    let mut tx = db.transaction();
    tx.delete(&note(1)).unwrap();
    tx.insert(&seat(1, "a")).unwrap();
    tx.insert(&seat(1, "b")).unwrap();
    tx.commit().await.unwrap();
    assert_eq!(seats(&db).await, named(&[(1, "b")]));
}

#[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
struct Blob {
    #[id]
    id: u64,
    #[index(unique)]
    tag: String,
    body: String,
}

/// The WAL's 64 MiB bound includes the batch's own framing. One byte over it nothing
/// changes: no record, index entry, claim or watch event, for one record or several.
#[tokio::test(flavor = "multi_thread")]
async fn the_wal_frame_limit_is_exact_and_refuses_the_whole_write() {
    // Uncompressed, the payload is the ops and a 6-byte header.
    exact_frame_limit(CompressionConfig::none(), 6).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_compressed_wal_frame_limit_counts_uncompressed_bytes() {
    exact_frame_limit(CompressionConfig::default(), 0).await;
}

async fn exact_frame_limit(compression: CompressionConfig, header: usize) {
    let dir = tempfile::tempdir().unwrap();
    let open = || {
        let config = WalConfig {
            compression: compression.clone(),
            ..wal(dir.path())
        };
        Arc::new(WalStorageAdapter::new(config).unwrap())
    };
    let storage = open();
    let db = IndexedStorage::new(storage.clone());
    let blob = |id, tag: &str, len: usize| Blob {
        id,
        tag: tag.into(),
        body: "x".repeat(len),
    };
    db.insert(&blob(1, "a", 0)).await.unwrap();
    let prefix = prkdb::keys::collection_prefix(
        &[],
        prkdb::catalog::Catalog::new(storage.clone(), vec![])
            .lookup("blob")
            .await
            .unwrap()
            .unwrap(),
    );
    let stored = storage.scan_prefix(&prefix).await.unwrap();
    // Everything in the batch payload but the body: op count, tag, two lengths, key, record.
    let overhead = header + 4 + 1 + 4 + 4 + stored[0].0.len() + stored[0].1.len();

    let mut events = db.watch();
    let over = MAX_PAYLOAD_LEN - overhead + 1;
    let half = MAX_PAYLOAD_LEN / 2;
    let mut tx = db.transaction();
    tx.insert(&blob(1, "z", half)).unwrap();
    tx.insert(&blob(2, "b", half)).unwrap();
    for refused in [
        db.insert(&blob(2, "b", over)).await,
        db.insert_batch(&[blob(2, "b", half), blob(3, "c", half)])
            .await
            .map(drop),
        tx.commit().await.map(drop),
    ] {
        let err = refused.unwrap_err();
        assert!(
            matches!(&err, StorageError::Validation(m)
                if m.contains("64 MiB") && m.contains(&MAX_PAYLOAD_LEN.to_string())
                    && m.contains("nothing was written")),
            "{err}"
        );
    }
    assert!(events.try_recv().is_err(), "no event for a refused write");
    assert_eq!(storage.scan_prefix(&prefix).await.unwrap(), stored);
    for tag in ["b", "c", "z"] {
        assert!(db.query_by::<Blob>("tag", &tag).await.unwrap().is_empty());
    }

    // Exactly at the limit, under the tag the refused writes asked for.
    let largest = blob(2, "b", over - 1);
    db.insert(&largest).await.unwrap();
    drop((db, storage));
    let db = IndexedStorage::new(open());
    assert!(db.get::<Blob>(&2).await.unwrap() == Some(largest));
    let err = db.insert(&blob(3, "b", 0)).await.unwrap_err();
    assert!(matches!(err, StorageError::UniqueViolation { .. }), "{err}");
}

/// A dropped SQLite batch settles behind `barrier`: whatever it did is visible after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sqlite_barrier_waits_for_abandoned_batches() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("kv.db").display());
    let db = Arc::new(SqliteAdapter::connect(&url).await.unwrap());
    let op = |i: u32| WriteOp::Put {
        key: i.to_be_bytes().to_vec().into(),
        value: vec![0u8; 64].into(),
    };
    for round in 0..40u32 {
        let task = {
            let db = db.clone();
            let ops = (0..20).map(|i| op(round * 20 + i)).collect();
            tokio::spawn(async move { db.submit_batch(ops).await })
        };
        tokio::time::sleep(std::time::Duration::from_micros(u64::from(round) * 50)).await;
        task.abort();
        let _: Result<Result<WriteAck, _>, _> = task.await;
        db.barrier().await.unwrap();
        let settled = db.count_prefix(b"").await.unwrap();
        assert_eq!(settled % 20, 0, "all or nothing");
        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        assert_eq!(
            db.count_prefix(b"").await.unwrap(),
            settled,
            "landed after the barrier"
        );
    }
}
