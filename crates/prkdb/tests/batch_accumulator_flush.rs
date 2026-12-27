//! STO-07 end to end: a batched CollectionHandle's flush reports storage failures.

use prkdb::prelude::*;
use prkdb::DbError;
use prkdb_types::error::StorageError;
use prkdb_types::storage::StorageAdapter;

struct RefusesWrites;

#[async_trait::async_trait]
impl StorageAdapter for RefusesWrites {
    async fn get(&self, _: &[u8]) -> Result<Option<Vec<u8>>, StorageError> {
        Ok(None)
    }
    async fn put(&self, _: &[u8], _: &[u8]) -> Result<(), StorageError> {
        Err(StorageError::BackendError("refused".into()))
    }
    async fn delete(&self, _: &[u8]) -> Result<(), StorageError> {
        Ok(())
    }
}

#[derive(Collection, serde::Serialize, serde::Deserialize, Clone, Debug)]
struct Item {
    #[id]
    id: u64,
}

#[tokio::test]
async fn a_batched_handle_flush_reports_failed_writes() {
    let db = PrkDb::builder()
        .with_storage(RefusesWrites)
        .build()
        .unwrap();
    let handle = db
        .collection::<Item>()
        .with_batching(prkdb_core::batch_config::BatchConfig {
            linger_ms: 1,
            max_batch_size: 4,
            ..Default::default()
        });
    handle.put(Item { id: 1 }).await.unwrap(); // accepted into the buffer
    let err = handle
        .flush()
        .await
        .expect_err("the write failed; flush must say so");
    assert!(err.to_string().contains("refused"), "{err}");
}

/// Two clones of one batched handle share its buffer: when the batch holding both writes
/// fails, each clone's flush says so, not only the first to be answered.
#[tokio::test]
async fn every_clone_of_a_batched_handle_sees_the_failure() {
    let db = PrkDb::builder()
        .with_storage(RefusesWrites)
        .build()
        .unwrap();
    let a = db
        .collection::<Item>()
        .with_batching(prkdb_core::batch_config::BatchConfig {
            linger_ms: 1,
            max_batch_size: 4,
            ..Default::default()
        });
    let b = a.clone();
    a.put(Item { id: 1 }).await.unwrap();
    b.put(Item { id: 2 }).await.unwrap();
    let (ra, rb) = tokio::join!(a.flush(), b.flush());
    for r in [ra, rb] {
        let err = r.expect_err("the batch failed; every flush over it must say so");
        // The storage error keeps its variant through the batch executor.
        assert!(
            matches!(err, DbError::Storage(StorageError::BackendError(ref m)) if m.contains("refused")),
            "{err:?}"
        );
    }
}

// A record can be serialized even when its standalone primary key is invalid.
#[derive(Clone, Debug, PartialEq, Eq, Hash, serde::Deserialize)]
struct CheckedId(u64);

impl serde::Serialize for CheckedId {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        if self.0 == 0 {
            return Err(serde::ser::Error::custom("invalid zero key"));
        }
        serializer.serialize_u64(self.0)
    }
}

fn raw_id<S: serde::Serializer>(id: &CheckedId, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_u64(id.0)
}

#[derive(Collection, serde::Serialize, serde::Deserialize, Clone, Debug)]
struct CheckedItem {
    #[id]
    #[serde(serialize_with = "raw_id")]
    id: CheckedId,
}

#[tokio::test]
async fn flush_counts_each_rejected_key_and_reports_the_first_error() {
    let db = PrkDb::builder().build().unwrap();
    let handle =
        db.collection::<CheckedItem>()
            .with_batching(prkdb_core::batch_config::BatchConfig {
                max_batch_size: 3,
                ..Default::default()
            });
    for key in [0, 1, 0] {
        handle
            .put(CheckedItem { id: CheckedId(key) })
            .await
            .unwrap();
    }
    let err = handle.flush().await.unwrap_err();
    assert!(
        matches!(err, DbError::Storage(StorageError::Serialization(ref msg))
        if msg.contains("2 of 3 batched writes failed") && msg.contains("invalid zero key")),
        "{err:?}"
    );
    assert!(handle.get(&CheckedId(1)).await.unwrap().is_some());
}

#[derive(Clone, Default)]
struct Observed(std::sync::Arc<std::sync::Mutex<Vec<u64>>>);

#[async_trait::async_trait]
impl prkdb::compute::ComputeHandler<CheckedItem, PrkDb> for Observed {
    async fn on_put(
        &self,
        item: &CheckedItem,
        _: &prkdb::compute::Context<PrkDb>,
    ) -> Result<(), prkdb_types::error::ComputeError> {
        self.0.lock().unwrap().push(item.id.0);
        Ok(())
    }

    async fn on_delete(
        &self,
        id: &CheckedId,
        _: &prkdb::compute::Context<PrkDb>,
    ) -> Result<(), prkdb_types::error::ComputeError> {
        self.0.lock().unwrap().push(id.0);
        Ok(())
    }
}

#[tokio::test]
async fn batch_effects_only_include_successful_writes() {
    use prkdb::outbox::{OutboxEnvelope, OutboxRecord};
    use prkdb_types::collection::ChangeEvent;
    let observed = Observed::default();
    let db = PrkDb::builder()
        .with_compute_handler::<CheckedItem, _>(observed.clone())
        .build()
        .unwrap();
    let handle = db.collection::<CheckedItem>();
    let mut events = handle.watch();
    let results = handle
        .put_batch([2, 0, 1].map(|v| CheckedItem { id: CheckedId(v) }).to_vec())
        .await
        .unwrap();
    assert!(matches!(results.as_slice(), [Ok(()), Err(_), Ok(())]));
    let ChangeEvent::PutBatch(items) = events.try_recv().unwrap() else {
        panic!("missing batch notification")
    };
    let ids = |rows: &[CheckedItem]| rows.iter().map(|item| item.id.0).collect::<Vec<_>>();
    assert_eq!(ids(&items), vec![2, 1]);
    let outbox = db.storage().outbox_list().await.unwrap();
    assert_eq!(outbox.len(), 1);
    let (env, _) =
        prkdb_types::codec::decode_serde::<OutboxEnvelope<CheckedItem>>(&outbox[0].1).unwrap();
    let OutboxRecord::PutBatch(rows) = env.event else {
        panic!("missing outbox batch")
    };
    assert_eq!(ids(&rows), vec![2, 1]);
    assert_eq!(*observed.0.lock().unwrap(), vec![2, 1]);
    assert_eq!(db.metrics().puts(), 2);
    assert_eq!(db.metrics().outbox_saved(), 2);
    // Each accepted ID is a one-byte varint. The logical outbox put
    // adds its one-byte variant discriminant and the same encoded item.
    assert_eq!(
        db.metrics()
            .get_partition_aggregate_stats()
            .total_bytes_produced,
        2 * (1 + 2)
    );

    let deleted = handle
        .delete_batch(vec![CheckedId(7), CheckedId(1)])
        .await
        .unwrap();
    assert!(matches!(deleted.as_slice(), [Ok(()), Ok(())]));
    let ChangeEvent::DeleteBatch(keys) = events.try_recv().unwrap() else {
        panic!("missing delete batch")
    };
    assert_eq!(keys, vec![CheckedId(1)]);
    assert_eq!(*observed.0.lock().unwrap(), vec![2, 1, 1]);
}

#[tokio::test]
async fn empty_batch_effects_are_suppressed() {
    let db = PrkDb::builder().build().unwrap();
    let handle = db.collection::<CheckedItem>();
    let mut events = handle.watch();
    let result = handle
        .put_batch(vec![CheckedItem { id: CheckedId(0) }])
        .await
        .unwrap();
    assert!(matches!(result.as_slice(), [Err(_)]));
    let result = handle.delete_batch(vec![CheckedId(9)]).await.unwrap();
    assert!(matches!(result.as_slice(), [Ok(())]));
    assert!(matches!(
        events.try_recv(),
        Err(tokio::sync::broadcast::error::TryRecvError::Empty)
    ));
    assert!(db.storage().outbox_list().await.unwrap().is_empty());
    assert_eq!(db.metrics().outbox_saved(), 0);
    assert_eq!(db.metrics().puts(), 0);
}
