use prkdb::compute::{ComputeHandler, Context};
use prkdb::{prelude::*, storage::InMemoryAdapter};
use serde::{Deserialize, Serialize};
use std::sync::{Arc, Mutex};

#[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
struct User {
    #[id]
    id: u64,
    name: String,
}

impl User {
    fn new(id: u64, name: &str) -> Self {
        Self {
            id,
            name: name.into(),
        }
    }
}

struct CounterHandler {
    puts: Arc<Mutex<u64>>,
    dels: Arc<Mutex<u64>>,
}

#[async_trait::async_trait]
impl ComputeHandler<User, PrkDb> for CounterHandler {
    async fn on_put(
        &self,
        _item: &User,
        _ctx: &Context<PrkDb>,
    ) -> Result<(), prkdb_types::error::ComputeError> {
        *self.puts.lock().unwrap() += 1;
        Ok(())
    }
    async fn on_delete(
        &self,
        _id: &u64,
        _ctx: &Context<PrkDb>,
    ) -> Result<(), prkdb_types::error::ComputeError> {
        *self.dels.lock().unwrap() += 1;
        Ok(())
    }
}

#[tokio::test]
async fn cdc_outbox_and_drain_publish() {
    let puts = Arc::new(Mutex::new(0u64));
    let dels = Arc::new(Mutex::new(0u64));
    let handler = CounterHandler {
        puts: puts.clone(),
        dels: dels.clone(),
    };

    let db = Builder::new()
        .with_storage(InMemoryAdapter::new())
        .register_collection::<User>()
        .with_compute_handler::<User, _>(handler)
        .build()
        .unwrap();

    let coll = db.collection::<User>();

    coll.put(User::new(1, "a")).await.unwrap();
    coll.put(User::new(2, "b")).await.unwrap();
    coll.delete(&1).await.unwrap();

    assert_eq!(*puts.lock().unwrap(), 2);
    assert_eq!(*dels.lock().unwrap(), 1);

    // Drain outbox to publish again (simulates replay)
    prkdb::outbox::drain_outbox_for::<User>(&db).await.unwrap();

    assert_eq!(*puts.lock().unwrap(), 4);
    assert_eq!(*dels.lock().unwrap(), 2);
}

#[tokio::test]
async fn checked_collection_cursor_survives_clean_reopen_and_rejects_future_sessions() {
    use prkdb_types::storage::ChangeCursor;
    let dir = tempfile::tempdir().unwrap();
    let open = || {
        Builder::new()
            .with_data_dir(dir.path())
            .register_collection::<User>()
            .build()
            .unwrap()
    };
    let db = open();
    db.collection::<User>()
        .put(User::new(1, "one"))
        .await
        .unwrap();
    let (changes, cursor) = db
        .changes_in_collection_checked("", ChangeCursor::default())
        .await
        .unwrap();
    assert!(!changes.is_empty());
    assert_eq!(changes.last().unwrap().version(), cursor.lsn);
    drop(db);
    let db = open();
    let (_, after) = db.changes_in_collection_checked("", cursor).await.unwrap();
    assert_eq!(cursor.session, after.session);
    let future = ChangeCursor {
        session: after.session + 1,
        ..after
    };
    assert!(db
        .changes_in_collection_checked("absent", future)
        .await
        .is_err());
}

use prkdb::storage::{CollectionPartitionedAdapter, WalStorageAdapter};
use prkdb_core::wal::WalConfig;
use prkdb_types::storage::StorageAdapter;

fn wal(dir: &std::path::Path) -> WalConfig {
    WalConfig {
        log_dir: dir.to_path_buf(),
        ..WalConfig::test_config()
    }
}

/// EVT-02: the WAL adapter's outbox survives a restart, and removals do too.
#[tokio::test(flavor = "multi_thread")]
async fn wal_outbox_survives_restart() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = WalStorageAdapter::new(wal(dir.path())).unwrap();
        db.put_with_outbox(b"k1", b"v1", "users:0:1", b"event-1")
            .await
            .unwrap();
        db.outbox_save("users:0:2", b"event-2").await.unwrap();
        db.outbox_save("users:0:3", b"event-3").await.unwrap();
        db.outbox_remove("users:0:2").await.unwrap();
    }
    let db = WalStorageAdapter::open_async(wal(dir.path()))
        .await
        .unwrap();
    let mut list = db.outbox_list().await.unwrap();
    list.sort();
    assert_eq!(
        list,
        vec![
            ("users:0:1".to_string(), b"event-1".to_vec()),
            ("users:0:3".to_string(), b"event-3".to_vec())
        ]
    );
    assert_eq!(db.get(b"k1").await.unwrap().as_deref(), Some(&b"v1"[..]));
}

/// EVT-02 on the default `with_data_dir` path: the partitioned adapter persists outbox
/// entries (it used to drop them) and writes data + event in one frame (D11: one WAL).
#[tokio::test(flavor = "multi_thread")]
async fn partitioned_outbox_survives_restart_with_its_data() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = CollectionPartitionedAdapter::new(wal(dir.path())).unwrap();
        db.outbox_save("users:0:1", b"event-1").await.unwrap();
        db.put_with_outbox(b"users:k", b"v", "users:0:2", b"event-2")
            .await
            .unwrap();
        db.flush().await.unwrap();
    }
    let db = CollectionPartitionedAdapter::new(wal(dir.path())).unwrap();
    let mut list = db.outbox_list().await.unwrap();
    list.sort();
    assert_eq!(
        list,
        vec![
            ("users:0:1".to_string(), b"event-1".to_vec()),
            ("users:0:2".to_string(), b"event-2".to_vec())
        ]
    );
    assert_eq!(
        db.get(b"users:k").await.unwrap().as_deref(),
        Some(&b"v"[..])
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn changes_since_skips_outbox_ops() {
    use prkdb_types::replication::Change;
    let dir = tempfile::tempdir().unwrap();
    let db = WalStorageAdapter::new(wal(dir.path())).unwrap();
    db.put_with_outbox(b"k", b"v", "users:0:1", b"e")
        .await
        .unwrap();
    db.outbox_save("users:0:2", b"e2").await.unwrap();
    db.outbox_remove("users:0:2").await.unwrap();
    db.put(b"k2", b"v2").await.unwrap();
    let seq = db
        .put_with_event(b"k3", b"v3", "users:0", b"event")
        .await
        .unwrap();
    assert_eq!(seq.raw(), db.max_offset() << 16);
    let later = db.event_append("users:0", b"standalone").await.unwrap();
    assert!(later > seq);
    let changes = db.get_changes_since(0).await.unwrap();
    assert!(
        matches!(changes.as_slice(), [Change::Put {key, value, ..}, Change::Put {key: k2, value: v2, ..}, Change::Put {key: k3, value: v3, ..}]
        if key == b"k" && value == b"v" && k2 == b"k2" && v2 == b"v2" && k3 == b"k3" && v3 == b"v3")
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn checkpoint_preserves_outbox_and_replays_later_changes() {
    let dir = tempfile::tempdir().unwrap();
    let db = WalStorageAdapter::new(wal(dir.path())).unwrap();
    db.put_with_outbox(b"one", b"data", "one", b"message")
        .await
        .unwrap();
    db.outbox_save("remove", b"obsolete").await.unwrap();
    db.outbox_save("replace", b"earlier").await.unwrap();
    let covered = db.max_offset();
    db.save_checkpoint_async().await.unwrap();
    db.outbox_remove("remove").await.unwrap();
    db.delete_with_outbox(b"one", "replace", b"later")
        .await
        .unwrap();
    drop(db);
    let db = WalStorageAdapter::open_async(wal(dir.path()))
        .await
        .unwrap();
    assert_eq!(db.last_recovery().checkpoint_lsn, Some(covered));
    assert_eq!(db.last_recovery().frames_replayed, 2);
    let mut list = db.outbox_list().await.unwrap();
    list.sort();
    assert_eq!(
        list,
        vec![
            ("one".into(), b"message".to_vec()),
            ("replace".into(), b"later".to_vec())
        ]
    );
    assert_eq!(db.get(b"one").await.unwrap(), None);
}
