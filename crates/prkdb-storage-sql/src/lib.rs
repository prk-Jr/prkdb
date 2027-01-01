use async_trait::async_trait;
use prkdb_types::error::StorageError;
use prkdb_types::event::EventSeq;
use prkdb_types::storage::{StorageAdapter, WriteAck, WriteOp};
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous};
use sqlx::{Row, SqlitePool};
use std::str::FromStr;

/// The smallest key greater than every key starting with `prefix`, or `None` if there is
/// none (an empty prefix, or one made only of `0xFF`).
fn prefix_successor(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut end = prefix.to_vec();
    while let Some(last) = end.pop() {
        if last < u8::MAX {
            end.push(last + 1);
            return Some(end);
        }
    }
    None
}

#[derive(Clone)]
pub struct SqliteAdapter {
    pool: SqlitePool,
    event_pool: SqlitePool,
    /// Collection-id allocation lock (`StorageAdapter::allocation_lock`), created at open.
    allocation: std::sync::Arc<tokio::sync::Mutex<()>>,
}

enum EventWrite<'a> {
    Append,
    Put(&'a [u8], &'a [u8]),
    Delete(&'a [u8]),
}

impl SqliteAdapter {
    pub async fn connect(url: &str) -> Result<Self, StorageError> {
        let opts = SqliteConnectOptions::from_str(url)
            .map_err(|e| StorageError::BackendError(e.to_string()))?
            .create_if_missing(true)
            .journal_mode(SqliteJournalMode::Wal)
            .foreign_keys(true)
            .synchronous(SqliteSynchronous::Normal)
            .busy_timeout(std::time::Duration::from_secs(5));

        // SQLite's synchronous setting belongs to a connection. Keep ordinary
        // writes at NORMAL and persist acknowledged sequence allocations at FULL.
        let event_pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_lazy_with(opts.clone().synchronous(SqliteSynchronous::Full));
        let pool = SqlitePoolOptions::new()
            .max_connections(8)
            .connect_with(opts)
            .await
            .map_err(|e| StorageError::BackendError(e.to_string()))?;

        // Initialize schema for KV and outbox
        sqlx::query("CREATE TABLE IF NOT EXISTS kv (k BLOB PRIMARY KEY, v BLOB)")
            .execute(&pool)
            .await
            .map_err(|e| StorageError::BackendError(e.to_string()))?;
        sqlx::query("CREATE TABLE IF NOT EXISTS outbox (id TEXT PRIMARY KEY, payload BLOB)")
            .execute(&pool)
            .await
            .map_err(|e| StorageError::BackendError(e.to_string()))?;
        sqlx::query("CREATE TABLE IF NOT EXISTS outbox_seq (id INTEGER PRIMARY KEY CHECK (id = 1), next INTEGER NOT NULL)")
            .execute(&pool)
            .await
            .map_err(|e| StorageError::BackendError(e.to_string()))?;
        sqlx::query("INSERT OR IGNORE INTO outbox_seq VALUES (1, 1)")
            .execute(&pool)
            .await
            .map_err(|e| StorageError::BackendError(e.to_string()))?;
        sqlx::query("CREATE INDEX IF NOT EXISTS idx_kv_k ON kv(k)")
            .execute(&pool)
            .await
            .ok();
        sqlx::query("CREATE INDEX IF NOT EXISTS idx_outbox_id ON outbox(id)")
            .execute(&pool)
            .await
            .ok();
        Ok(Self {
            pool,
            event_pool,
            allocation: std::sync::Arc::new(tokio::sync::Mutex::new(())),
        })
    }

    async fn write_event(
        &self,
        write: EventWrite<'_>,
        stream: &str,
        payload: &[u8],
    ) -> Result<EventSeq, StorageError> {
        let backend = |e: sqlx::Error| StorageError::BackendError(e.to_string());
        let mut tx = self.event_pool.begin().await.map_err(backend)?;
        // Guard against SQLite promoting an overflowing INTEGER to REAL.
        let raw: i64 = sqlx::query_scalar("UPDATE outbox_seq SET next = next + 1 WHERE id = 1 AND next < 9223372036854775807 RETURNING next - 1")
            .fetch_optional(&mut *tx).await.map_err(backend)?
            .ok_or_else(|| StorageError::Validation("event sequence exhausted".into()))?;
        let seq = EventSeq::from_raw(raw as u64);
        match write {
            EventWrite::Append => {}
            EventWrite::Put(key, value) => {
                sqlx::query(
                    "INSERT INTO kv(k, v) VALUES(?, ?) ON CONFLICT(k) DO UPDATE SET v = excluded.v",
                )
                .bind(key)
                .bind(value)
                .execute(&mut *tx)
                .await
                .map_err(backend)?;
            }
            EventWrite::Delete(key) => {
                sqlx::query("DELETE FROM kv WHERE k = ?")
                    .bind(key)
                    .execute(&mut *tx)
                    .await
                    .map_err(backend)?;
            }
        }
        sqlx::query("INSERT INTO outbox(id, payload) VALUES(?, ?)")
            .bind(format!("{stream}:{seq}"))
            .bind(payload)
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
        tx.commit().await.map_err(backend)?;
        Ok(seq)
    }
}

#[async_trait]
impl StorageAdapter for SqliteAdapter {
    fn allocation_lock(&self) -> Option<std::sync::Arc<tokio::sync::Mutex<()>>> {
        Some(self.allocation.clone())
    }

    async fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, StorageError> {
        let row = sqlx::query("SELECT v FROM kv WHERE k = ?")
            .bind(key)
            .fetch_optional(&self.pool)
            .await
            .map_err(|e| StorageError::BackendError(e.to_string()))?;
        Ok(row.map(|r| r.get::<Vec<u8>, _>(0)))
    }

    /// A transaction, for the reason [`Self::submit_batch`] gives.
    async fn put(&self, key: &[u8], value: &[u8]) -> Result<(), StorageError> {
        let backend = |e: sqlx::Error| StorageError::BackendError(e.to_string());
        let mut tx = self.pool.begin().await.map_err(backend)?;
        sqlx::query(
            "INSERT INTO kv(k, v) VALUES(?, ?) ON CONFLICT(k) DO UPDATE SET v = excluded.v",
        )
        .bind(key)
        .bind(value)
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        tx.commit().await.map_err(backend)
    }

    /// A transaction, for the reason [`Self::submit_batch`] gives.
    async fn delete(&self, key: &[u8]) -> Result<(), StorageError> {
        let backend = |e: sqlx::Error| StorageError::BackendError(e.to_string());
        let mut tx = self.pool.begin().await.map_err(backend)?;
        sqlx::query("DELETE FROM kv WHERE k = ?")
            .bind(key)
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
        tx.commit().await.map_err(backend)
    }

    fn atomic_batches(&self) -> bool {
        true
    }

    /// One transaction, for a single operation too. Its first statement takes the write lock
    /// and it keeps the lock to the end, so a batch whose future was dropped either rolls
    /// back or commits before [`Self::barrier`] gets that lock. (A bare statement still
    /// waiting for the lock could run after it.)
    ///
    /// A plain `BEGIN`, not `begin_with("BEGIN IMMEDIATE")`: sqlx 0.8 has an await between
    /// starting a custom transaction and creating its rollback guard. A future dropped there
    /// returns the connection to the pool with the write lock held.
    async fn submit_batch(&self, ops: Vec<WriteOp>) -> Result<WriteAck, StorageError> {
        let backend = |e: sqlx::Error| StorageError::BackendError(e.to_string());
        if ops.is_empty() {
            return Ok(WriteAck::Done);
        }
        let mut tx = self.pool.begin().await.map_err(backend)?;
        #[cfg(test)]
        tests::checkpoint(tests::Stage::BatchBegin).await;
        // Deletes first, then puts, as the trait's default orders them.
        for op in &ops {
            if let WriteOp::Delete { key } = op {
                sqlx::query("DELETE FROM kv WHERE k = ?")
                    .bind(key.as_ref())
                    .execute(&mut *tx)
                    .await
                    .map_err(backend)?;
                #[cfg(test)]
                tests::checkpoint(tests::Stage::BatchDelete).await;
            }
        }
        for op in &ops {
            if let WriteOp::Put { key, value } = op {
                sqlx::query(
                    "INSERT INTO kv(k, v) VALUES(?, ?) ON CONFLICT(k) DO UPDATE SET v = excluded.v",
                )
                .bind(key.as_ref())
                .bind(value.as_ref())
                .execute(&mut *tx)
                .await
                .map_err(backend)?;
                #[cfg(test)]
                tests::checkpoint(tests::Stage::BatchPut).await;
            }
        }
        tx.commit().await.map_err(backend)?;
        Ok(WriteAck::Done)
    }

    /// Takes the write lock and gives it back: every earlier write to `kv` has committed or
    /// rolled back by then. Bounded by the pool's acquire timeout and SQLite's busy timeout.
    async fn barrier(&self) -> Result<(), StorageError> {
        let unsettled = |e: sqlx::Error| {
            StorageError::WriteNotConfirmed(format!(
                "SQLite settlement was not confirmed ({e}); earlier writes may still land"
            ))
        };
        // A delete takes the write lock even if it matches nothing. A plain `BEGIN` for the
        // reason `submit_batch` gives.
        let mut tx = self.pool.begin().await.map_err(unsettled)?;
        #[cfg(test)]
        tests::checkpoint(tests::Stage::BarrierBegin).await;
        sqlx::query("DELETE FROM kv WHERE k IS NULL AND k IS NOT NULL")
            .execute(&mut *tx)
            .await
            .map_err(unsettled)?;
        #[cfg(test)]
        tests::checkpoint(tests::Stage::BarrierDelete).await;
        tx.rollback().await.map_err(unsettled)
    }

    async fn event_append(&self, stream: &str, payload: &[u8]) -> Result<EventSeq, StorageError> {
        self.write_event(EventWrite::Append, stream, payload).await
    }

    async fn put_with_event(
        &self,
        key: &[u8],
        value: &[u8],
        stream: &str,
        payload: &[u8],
    ) -> Result<EventSeq, StorageError> {
        self.write_event(EventWrite::Put(key, value), stream, payload)
            .await
    }

    async fn delete_with_event(
        &self,
        key: &[u8],
        stream: &str,
        payload: &[u8],
    ) -> Result<EventSeq, StorageError> {
        self.write_event(EventWrite::Delete(key), stream, payload)
            .await
    }

    async fn outbox_save(&self, id: &str, payload: &[u8]) -> Result<(), StorageError> {
        sqlx::query("INSERT INTO outbox(id, payload) VALUES(?, ?) ON CONFLICT(id) DO UPDATE SET payload = excluded.payload")
            .bind(id)
            .bind(payload)
            .execute(&self.pool)
            .await
            .map_err(|e| StorageError::BackendError(e.to_string()))?;
        Ok(())
    }

    async fn outbox_list(&self) -> Result<Vec<(String, Vec<u8>)>, StorageError> {
        let rows = sqlx::query("SELECT id, payload FROM outbox ORDER BY id")
            .fetch_all(&self.pool)
            .await
            .map_err(|e| StorageError::BackendError(e.to_string()))?;
        Ok(rows
            .into_iter()
            .map(|r| (r.get::<String, _>(0), r.get::<Vec<u8>, _>(1)))
            .collect())
    }

    async fn outbox_remove(&self, id: &str) -> Result<(), StorageError> {
        sqlx::query("DELETE FROM outbox WHERE id = ?")
            .bind(id)
            .execute(&self.pool)
            .await
            .map_err(|e| StorageError::BackendError(e.to_string()))?;
        Ok(())
    }

    async fn put_with_outbox(
        &self,
        key: &[u8],
        value: &[u8],
        outbox_id: &str,
        outbox_payload: &[u8],
    ) -> Result<(), StorageError> {
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(|e| StorageError::BackendError(e.to_string()))?;

        sqlx::query(
            "INSERT INTO kv(k, v) VALUES(?, ?) ON CONFLICT(k) DO UPDATE SET v = excluded.v",
        )
        .bind(key)
        .bind(value)
        .execute(&mut *tx)
        .await
        .map_err(|e| StorageError::BackendError(e.to_string()))?;

        sqlx::query("INSERT INTO outbox(id, payload) VALUES(?, ?) ON CONFLICT(id) DO UPDATE SET payload = excluded.payload")
            .bind(outbox_id)
            .bind(outbox_payload)
            .execute(&mut *tx)
            .await
            .map_err(|e| StorageError::BackendError(e.to_string()))?;

        tx.commit()
            .await
            .map_err(|e| StorageError::BackendError(e.to_string()))?;
        Ok(())
    }

    async fn delete_with_outbox(
        &self,
        key: &[u8],
        outbox_id: &str,
        outbox_payload: &[u8],
    ) -> Result<(), StorageError> {
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(|e| StorageError::BackendError(e.to_string()))?;

        sqlx::query("DELETE FROM kv WHERE k = ?")
            .bind(key)
            .execute(&mut *tx)
            .await
            .map_err(|e| StorageError::BackendError(e.to_string()))?;

        sqlx::query("INSERT INTO outbox(id, payload) VALUES(?, ?) ON CONFLICT(id) DO UPDATE SET payload = excluded.payload")
            .bind(outbox_id)
            .bind(outbox_payload)
            .execute(&mut *tx)
            .await
            .map_err(|e| StorageError::BackendError(e.to_string()))?;

        tx.commit()
            .await
            .map_err(|e| StorageError::BackendError(e.to_string()))?;
        Ok(())
    }

    /// `COUNT(*)` over the prefix's key range: no value leaves the database.
    async fn count_prefix(&self, prefix: &[u8]) -> Result<usize, StorageError> {
        let row = match prefix_successor(prefix) {
            Some(end) => {
                sqlx::query("SELECT COUNT(*) FROM kv WHERE k >= ? AND k < ?")
                    .bind(prefix)
                    .bind(end)
                    .fetch_one(&self.pool)
                    .await
            }
            None => {
                sqlx::query("SELECT COUNT(*) FROM kv WHERE k >= ?")
                    .bind(prefix)
                    .fetch_one(&self.pool)
                    .await
            }
        }
        .map_err(|e| StorageError::BackendError(e.to_string()))?;
        let n: i64 = row.get(0);
        Ok(n as usize)
    }

    async fn scan_prefix(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>, StorageError> {
        let rows = sqlx::query("SELECT k, v FROM kv ORDER BY k")
            .fetch_all(&self.pool)
            .await
            .map_err(|e| StorageError::BackendError(e.to_string()))?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let k: Vec<u8> = row.get(0);
            let v: Vec<u8> = row.get(1);
            if prefix.is_empty() || k.starts_with(prefix) {
                out.push((k, v));
            }
        }
        Ok(out)
    }

    async fn scan_range(
        &self,
        start: &[u8],
        end: &[u8],
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, StorageError> {
        let rows = sqlx::query("SELECT k, v FROM kv ORDER BY k")
            .fetch_all(&self.pool)
            .await
            .map_err(|e| StorageError::BackendError(e.to_string()))?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let k: Vec<u8> = row.get(0);
            let v: Vec<u8> = row.get(1);
            if k.as_slice() >= start && k.as_slice() < end {
                out.push((k, v));
            }
        }
        Ok(out)
    }

    async fn migrate_table(&self, ddl: &str) -> Result<(), StorageError> {
        sqlx::query(ddl)
            .execute(&self.pool)
            .await
            .map_err(|e| StorageError::BackendError(e.to_string()))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::SqliteAdapter;
    use prkdb_types::error::StorageError;
    use prkdb_types::storage::StorageAdapter;
    use sqlx::Row;

    #[tokio::test]
    async fn sqlite_event_writer_shares_in_memory_state() {
        let db = SqliteAdapter::connect("sqlite::memory:").await.unwrap();
        db.put_with_event(b"k", b"v", "s", b"put").await.unwrap();
        assert_eq!(db.get(b"k").await.unwrap(), Some(b"v".to_vec()));
    }

    #[tokio::test]
    async fn the_barrier_waits_for_the_write_lock() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite://{}", dir.path().join("kv.db").display());
        let db = SqliteAdapter::connect(&url).await.unwrap();
        db.put(b"kept", b"1").await.unwrap();
        let mut tx = db.pool.begin().await.unwrap();
        sqlx::query("DELETE FROM kv WHERE k = x'00'")
            .execute(&mut *tx)
            .await
            .unwrap();
        // Refused after the busy timeout, not passed, while another writer has the lock.
        assert!(matches!(
            db.barrier().await,
            Err(StorageError::WriteNotConfirmed(_))
        ));
        tx.rollback().await.unwrap();
        db.barrier().await.unwrap();
        assert_eq!(db.get(b"kept").await.unwrap(), Some(b"1".to_vec()));
    }

    /// A single put or delete dropped while it waits for the write lock has landed or
    /// never will once the barrier returns.
    #[tokio::test(flavor = "multi_thread")]
    async fn no_abandoned_single_write_lands_after_the_barrier() {
        use std::time::Duration;
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite://{}", dir.path().join("kv.db").display());
        let db = SqliteAdapter::connect(&url).await.unwrap();
        for round in 0..8u8 {
            db.put(b"deleted", b"1").await.unwrap();
            let mut lock = db.pool.begin().await.unwrap();
            sqlx::query("DELETE FROM kv WHERE k = x'00'")
                .execute(&mut *lock)
                .await
                .unwrap();
            let put_key = [b'p', round];
            for write in [db.put(&put_key, b"1"), db.delete(b"deleted")] {
                tokio::time::timeout(Duration::from_millis(100), write)
                    .await
                    .expect_err("the write lock is held");
            }
            let barrier = tokio::spawn({
                let db = db.clone();
                async move { db.barrier().await }
            });
            tokio::time::sleep(Duration::from_millis(u64::from(round) * 10)).await;
            lock.rollback().await.unwrap();
            barrier.await.unwrap().unwrap();
            let settled = db.scan_prefix(b"").await.unwrap();
            // Longer than SQLite's longest pause between two tries for the lock (100 ms).
            tokio::time::sleep(Duration::from_millis(300)).await;
            assert_eq!(db.scan_prefix(b"").await.unwrap(), settled, "round {round}");
        }
    }

    #[derive(Clone, Copy, PartialEq, Debug)]
    pub(super) enum Stage {
        BatchBegin,
        BatchDelete,
        BatchPut,
        BarrierBegin,
        BarrierDelete,
    }

    tokio::task_local! {
        static CANCEL: (Stage, std::cell::Cell<bool>);
    }

    pub(super) async fn checkpoint(stage: Stage) {
        if CANCEL
            .try_with(|(target, reached)| {
                if *target == stage {
                    reached.set(true);
                    true
                } else {
                    false
                }
            })
            .unwrap_or(false)
        {
            std::future::pending::<()>().await;
        }
    }

    /// SQLx can finish several statements within one poll. Cancel at each
    /// transaction boundary even when the worker wins every scheduling race.
    #[tokio::test]
    async fn a_cancelled_batch_never_keeps_the_write_lock() {
        use prkdb_types::storage::WriteOp;
        use std::task::Poll;
        use Stage::*;
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite://{}", dir.path().join("kv.db").display());
        let db = SqliteAdapter::connect(&url).await.unwrap();
        let batch = || {
            db.submit_batch(vec![
                WriteOp::Put {
                    key: b"a".to_vec().into(),
                    value: b"1".to_vec().into(),
                },
                WriteOp::Delete {
                    key: b"b".to_vec().into(),
                },
            ])
        };
        let call = async |barrier: bool| {
            if barrier {
                db.barrier().await.unwrap();
            } else {
                drop(batch().await.unwrap());
            }
        };
        // Keep this connection checked out so it cannot be the cancelled writer.
        let mut other = db.pool.acquire().await.unwrap();
        db.put(b"b", b"original").await.unwrap();
        for stage in [
            BatchBegin,
            BatchDelete,
            BatchPut,
            BarrierBegin,
            BarrierDelete,
        ] {
            let barrier = matches!(stage, BarrierBegin | BarrierDelete);
            CANCEL
                .scope((stage, false.into()), async {
                    let mut future = Box::pin(call(barrier));
                    std::future::poll_fn(|cx| {
                        use std::future::Future;
                        assert!(future.as_mut().poll(cx).is_pending(), "missed {stage:?}");
                        if CANCEL.with(|(_, reached)| reached.get()) {
                            Poll::Ready(())
                        } else {
                            Poll::Pending
                        }
                    })
                    .await;
                    drop(future);
                })
                .await;
            sqlx::query("INSERT OR REPLACE INTO kv(k,v) VALUES (x'63', x'31')")
                .execute(&mut *other)
                .await
                .unwrap_or_else(|e| panic!("lock retained after {stage:?}: {e}"));
            db.barrier().await.unwrap();
            assert_eq!(db.get(b"a").await.unwrap(), None, "{stage:?}");
            assert_eq!(
                db.get(b"b").await.unwrap(),
                Some(b"original".to_vec()),
                "{stage:?}"
            );
        }

        // Also exercise naturally pending SQLx operations, including inside
        // begin/commit/rollback. A ready poll can skip any number of awaits.
        for barrier in [false, true] {
            let mut stop_at = 0;
            loop {
                use std::future::Future;
                let mut call = Box::pin(call(barrier));
                let mut suspended = 0;
                let done = std::future::poll_fn(|cx| match call.as_mut().poll(cx) {
                    std::task::Poll::Ready(()) => std::task::Poll::Ready(true),
                    std::task::Poll::Pending if suspended == stop_at => {
                        std::task::Poll::Ready(false)
                    }
                    std::task::Poll::Pending => {
                        suspended += 1;
                        std::task::Poll::Pending
                    }
                })
                .await;
                drop(call);
                db.barrier()
                    .await
                    .unwrap_or_else(|e| panic!("dropped at await {stop_at}: {e}"));
                if done {
                    break;
                }
                stop_at += 1;
            }
        }
    }

    #[tokio::test]
    async fn sqlite_event_sequence_survives_reopen_after_drain() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite://{}", dir.path().join("events.db").display());
        let db = SqliteAdapter::connect(&url).await.unwrap();
        let sync: i64 = sqlx::query_scalar("PRAGMA synchronous")
            .fetch_one(&db.event_pool)
            .await
            .unwrap();
        assert_eq!(sync, 2, "event commits require SQLite FULL synchronization");
        let first = db.put_with_event(b"k", b"v", "s", b"put").await.unwrap();
        db.outbox_remove(&format!("s:{first}")).await.unwrap();
        db.event_pool.close().await;
        db.pool.close().await;
        let db = SqliteAdapter::connect(&url).await.unwrap();
        assert_eq!(db.get(b"k").await.unwrap(), Some(b"v".to_vec()));
        let second = db.delete_with_event(b"k", "s", b"del").await.unwrap();
        assert!(second > first);
        assert_eq!(db.get(b"k").await.unwrap(), None);
        assert_eq!(
            db.outbox_list().await.unwrap(),
            vec![(format!("s:{second}"), b"del".to_vec())]
        );
    }

    #[tokio::test]
    async fn sqlite_outbox_failure_rolls_back_kv_and_sequence() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite://{}", dir.path().join("events.db").display());
        let db = SqliteAdapter::connect(&url).await.unwrap();
        db.put(b"k", b"old").await.unwrap();
        db.migrate_table("CREATE TRIGGER reject_event BEFORE INSERT ON outbox BEGIN SELECT RAISE(ABORT, 'reject'); END").await.unwrap();
        assert!(db.put_with_event(b"k", b"new", "s", b"put").await.is_err());
        assert!(db.delete_with_event(b"k", "s", b"del").await.is_err());
        assert_eq!(db.get(b"k").await.unwrap(), Some(b"old".to_vec()));
        assert!(db.outbox_list().await.unwrap().is_empty());
        db.migrate_table("DROP TRIGGER reject_event").await.unwrap();
        assert_eq!(db.event_append("s", b"e").await.unwrap().raw(), 1);
    }

    #[tokio::test]
    async fn sqlite_put_get_outbox() {
        let adapter = SqliteAdapter::connect("sqlite::memory:").await.unwrap();
        adapter.put(b"k", b"v").await.unwrap();
        assert_eq!(adapter.get(b"k").await.unwrap().unwrap(), b"v");
        adapter.outbox_save("e1", b"p").await.unwrap();
        let items = adapter.outbox_list().await.unwrap();
        assert_eq!(items.len(), 1);
        adapter.outbox_remove("e1").await.unwrap();
        assert!(adapter.outbox_list().await.unwrap().is_empty());
    }

    /// Review M2: a key-only `COUNT(*)` over the prefix's range, including a prefix whose
    /// last byte is 0xFF (the range's end carries into the byte before it).
    #[tokio::test]
    async fn sqlite_count_prefix_counts_keys_in_the_prefix_range() {
        let adapter = SqliteAdapter::connect("sqlite::memory:").await.unwrap();
        for key in [&b"a\x01"[..], b"a\xff\x00", b"a\xff\xff", b"b", b"a"] {
            adapter.put(key, b"v").await.unwrap();
        }
        assert_eq!(adapter.count_prefix(b"a").await.unwrap(), 4);
        assert_eq!(adapter.count_prefix(b"a\xff").await.unwrap(), 2);
        assert_eq!(adapter.count_prefix(b"").await.unwrap(), 5);
        assert_eq!(adapter.count_prefix(b"c").await.unwrap(), 0);
        assert_eq!(super::prefix_successor(b"a\xff"), Some(b"b".to_vec()));
        assert_eq!(super::prefix_successor(b"\xff\xff"), None);
    }

    #[tokio::test]
    async fn sqlite_migrate_table_executes_ddl() {
        let adapter = SqliteAdapter::connect("sqlite::memory:").await.unwrap();
        adapter
            .migrate_table("CREATE TABLE IF NOT EXISTS items (id INTEGER PRIMARY KEY, name TEXT)")
            .await
            .unwrap();

        let row = sqlx::query("SELECT name FROM sqlite_master WHERE type='table' AND name='items'")
            .fetch_one(&adapter.pool)
            .await
            .unwrap();
        assert_eq!(row.get::<String, _>(0), "items");
    }
}
