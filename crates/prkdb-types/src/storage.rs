//! Storage adapter traits for PrkDB.
//!
//! This module defines the core storage abstraction that allows plugging in
//! different storage backends (SQLite, Postgres, RocksDB, sled, in-memory, etc.).

use crate::error::StorageError;
use crate::replication::Change;
use async_trait::async_trait;

/// Last completely consumed WAL frame and its restart session. Persist both
/// values together and resume only against the original directory and feed.
/// The default cursor rebuilds from an empty state.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ChangeCursor {
    pub lsn: u64,
    pub session: u64,
}

/// Whether an adapter's write path is still keeping the promises it has accepted.
///
/// # Why this is not just a `bool`
///
/// "Unhealthy" on its own gets an operator no further than the alert did. The three
/// numbers below are what distinguishes the two states that look identical from outside —
/// a database under load with a deep-but-draining queue, and a database whose writer has
/// stopped publishing entirely. The first has a young oldest-write and a moving
/// `last_publish_age_ms`; the second has an oldest-write that only grows.
///
/// Reported by health and readiness probes, so it must be cheap and must never block:
/// every field is read from an atomic.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WritePathHealth {
    /// False once the writer has exited or been declared stalled.
    pub healthy: bool,
    /// Names the cause when `healthy` is false. `None` when healthy.
    pub reason: Option<String>,
    /// Writes enqueued but not yet published.
    pub queue_depth: u64,
    /// How long the oldest unpublished write has been waiting. `0` when the queue is empty.
    pub oldest_unpublished_age_ms: u64,
    /// Time since the last successful publication. `None` if nothing has ever published.
    pub last_publish_age_ms: Option<u64>,
    /// Batches published since start, monotonic. Exported as a counter so the publish rate
    /// is derived by the scraper rather than computed in-process.
    ///
    /// Counts frames the WAL writer completed. For `WalStorageAdapter` that is every write
    /// (one frame per write since Task 2.8a); see [`Self::direct_appends_total`].
    pub publishes_total: u64,
    /// Writes appended straight to the log, bypassing the background writer, monotonic.
    ///
    /// Always `0` for `WalStorageAdapter` since Task 2.8a: every write now goes through
    /// the single WAL's writer thread, so there is one path and `publishes_total` counts
    /// all of it. The field stays so the probe's schema does not change.
    ///
    /// It was a separate series from `publishes_total`, for the reason given there, when
    /// `put` and `delete` appended synchronously while `put_many` queued for a background
    /// flush loop; it kept a single-put workload from looking like an idle database.
    pub direct_appends_total: u64,
}

impl WritePathHealth {
    /// The answer for an adapter with no background writer to supervise.
    ///
    /// Adapters that publish synchronously inside `put` have no window in which a write is
    /// accepted but unpublished, so there is nothing for a watchdog to observe and nothing
    /// that can stall. Saying so explicitly is more useful than making every such adapter
    /// invent an answer.
    pub fn not_applicable() -> Self {
        Self {
            healthy: true,
            reason: None,
            queue_depth: 0,
            oldest_unpublished_age_ms: 0,
            last_publish_age_ms: None,
            publishes_total: 0,
            direct_appends_total: 0,
        }
    }
}

/// One operation of [`StorageAdapter::submit_batch`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WriteOp {
    Put {
        key: bytes::Bytes,
        value: bytes::Bytes,
    },
    Delete {
        key: bytes::Bytes,
    },
}

/// Resolves when a write submitted with [`StorageAdapter::submit_batch`] is acknowledged.
/// `Done` (already acknowledged, as a synchronous adapter's always is) costs no allocation.
pub enum WriteAck {
    Done,
    Pending(std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), StorageError>> + Send>>),
}

impl WriteAck {
    /// An acknowledgement still to come.
    pub fn pending(
        ack: impl std::future::Future<Output = Result<(), StorageError>> + Send + 'static,
    ) -> Self {
        Self::Pending(Box::pin(ack))
    }
}

impl std::future::Future for WriteAck {
    type Output = Result<(), StorageError>;

    fn poll(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        match self.get_mut() {
            WriteAck::Done => std::task::Poll::Ready(Ok(())),
            WriteAck::Pending(ack) => ack.as_mut().poll(cx),
        }
    }
}

/// [`StorageAdapter::distinct_prefixes`] over the live keys of an adapter that has them in
/// memory in no useful order.
#[derive(Debug)]
pub struct DistinctPrefixes<'a> {
    prefix: &'a [u8],
    len: usize,
    found: std::collections::BTreeSet<Vec<u8>>,
}

impl<'a> DistinctPrefixes<'a> {
    pub fn new(prefix: &'a [u8], len: usize) -> Self {
        Self {
            prefix,
            len,
            found: Default::default(),
        }
    }

    pub fn see(&mut self, key: &[u8]) {
        if !key.starts_with(self.prefix) {
            return;
        }
        if let Some(head) = key.get(..self.len) {
            if !self.found.contains(head) {
                self.found.insert(head.to_vec());
            }
        }
    }

    pub fn into_sorted(self) -> Vec<Vec<u8>> {
        self.found.into_iter().collect()
    }
}

/// Async storage adapter port for the hexagonal architecture.
///
/// Implement this trait to plug-in any storage backend (SQLite, Postgres, RocksDB, sled, in-memory, ...).
///
/// # Example
/// ```ignore
/// use prkdb_types::{StorageAdapter, StorageError};
/// use async_trait::async_trait;
///
/// struct InMemoryAdapter {
///     data: std::collections::HashMap<Vec<u8>, Vec<u8>>,
/// }
///
/// #[async_trait]
/// impl StorageAdapter for InMemoryAdapter {
///     async fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, StorageError> {
///         Ok(self.data.get(key).cloned())
///     }
///     
///     async fn put(&self, key: &[u8], value: &[u8]) -> Result<(), StorageError> {
///         // ... implementation
///         Ok(())
///     }
///     
///     async fn delete(&self, key: &[u8]) -> Result<(), StorageError> {
///         // ... implementation
///         Ok(())
///     }
/// }
/// ```
#[async_trait]
pub trait StorageAdapter: Send + Sync + 'static {
    /// Retrieve bytes for a key.
    async fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, StorageError>;

    /// Put bytes under `key`.
    async fn put(&self, key: &[u8], value: &[u8]) -> Result<(), StorageError>;

    /// Put multiple key-value pairs in a single batch operation
    ///
    /// This is significantly more efficient than calling put() in a loop,
    /// as it batches WAL writes and reduces overhead from channels, locks, etc.
    ///
    /// # Performance
    ///
    /// Measured with `cargo bench -p prkdb --bench storage_bench` on an Apple M3
    /// (2026-08-09): single put **822 ops/sec**, 100-key batch **78.4 K ops/sec** — a
    /// **95x** difference. The shape of the win is the point; the absolute numbers are
    /// hardware-specific.
    ///
    /// The earlier "800x faster" claim was unverified and wrong by roughly a factor of
    /// eight. See `docs/benchmarks/methodology.md`.
    async fn put_batch(&self, entries: Vec<(Vec<u8>, Vec<u8>)>) -> Result<(), StorageError> {
        // Default implementation: fall back to individual puts
        for (key, value) in entries {
            self.put(&key, &value).await?;
        }
        Ok(())
    }

    /// Delete a key.
    async fn delete(&self, key: &[u8]) -> Result<(), StorageError>;

    /// Flush pending writes for graceful shutdown.
    async fn flush(&self) -> Result<(), StorageError> {
        Ok(())
    }

    /// Append an event using a storage-assigned sequence. The outbox key is
    /// the stream followed by a colon and the zero-padded sequence.
    async fn event_append(
        &self,
        _stream: &str,
        _payload: &[u8],
    ) -> Result<crate::event::EventSeq, StorageError> {
        Err(StorageError::UnsupportedCapability("event_append".into()))
    }

    /// Store a value and append its event. The default refuses before writing.
    async fn put_with_event(
        &self,
        _key: &[u8],
        _value: &[u8],
        _stream: &str,
        _payload: &[u8],
    ) -> Result<crate::event::EventSeq, StorageError> {
        Err(StorageError::UnsupportedCapability("put_with_event".into()))
    }

    /// Delete a key and append its event. The default refuses before writing.
    async fn delete_with_event(
        &self,
        _key: &[u8],
        _stream: &str,
        _payload: &[u8],
    ) -> Result<crate::event::EventSeq, StorageError> {
        Err(StorageError::UnsupportedCapability(
            "delete_with_event".into(),
        ))
    }

    /// Optional: persist an outbox event (id, payload) for later draining.
    async fn outbox_save(&self, _id: &str, _payload: &[u8]) -> Result<(), StorageError> {
        Err(StorageError::BackendError("outbox not supported".into()))
    }

    /// Optional: list outbox entries (id, payload)
    async fn outbox_list(&self) -> Result<Vec<(String, Vec<u8>)>, StorageError> {
        Err(StorageError::BackendError("outbox not supported".into()))
    }

    /// Optional: remove an outbox entry by id.
    async fn outbox_remove(&self, _id: &str) -> Result<(), StorageError> {
        Err(StorageError::BackendError("outbox not supported".into()))
    }

    /// Optional: atomically write to primary storage and persist outbox event.
    /// Default: not supported, callers should fall back to non-atomic sequence.
    async fn put_with_outbox(
        &self,
        _key: &[u8],
        _value: &[u8],
        _outbox_id: &str,
        _outbox_payload: &[u8],
    ) -> Result<(), StorageError> {
        Err(StorageError::BackendError(
            "atomic put_with_outbox not supported".into(),
        ))
    }

    /// Optional: atomically delete from primary storage and persist outbox event.
    /// Default: not supported, callers should fall back to non-atomic sequence.
    async fn delete_with_outbox(
        &self,
        _key: &[u8],
        _outbox_id: &str,
        _outbox_payload: &[u8],
    ) -> Result<(), StorageError> {
        Err(StorageError::BackendError(
            "atomic delete_with_outbox not supported".into(),
        ))
    }

    /// Optional: scan keys by prefix (lexicographic).
    ///
    /// An adapter that cannot scan returns [`StorageError::UnsupportedCapability`], as this
    /// default does. Any other error means that the scan failed, and fails the operation
    /// that needed it; creating a collection is one, through
    /// [`count_prefix`](Self::count_prefix).
    async fn scan_prefix(&self, _prefix: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>, StorageError> {
        Err(StorageError::UnsupportedCapability("scan_prefix".into()))
    }

    /// How many live keys start with `prefix`, without reading their values.
    ///
    /// The default counts a [`scan_prefix`](Self::scan_prefix), which reads every value;
    /// an adapter that can count from its keys alone (an in-memory index, `COUNT(*)`)
    /// overrides it, because counting a collection must not cost a full read of it.
    /// Creating a collection counts too, to see that no stored key is in its range already.
    /// Errors are as for `scan_prefix`.
    async fn count_prefix(&self, prefix: &[u8]) -> Result<usize, StorageError> {
        Ok(self.scan_prefix(prefix).await?.len())
    }

    /// Optional: the distinct first `len` bytes of the live keys that start with `prefix`
    /// and have at least `len` bytes, sorted, without reading values.
    ///
    /// For an adapter whose [`count_prefix`](Self::count_prefix) walks every key: creating
    /// collections then takes one walk per open storage instead of one per collection. An
    /// adapter with ordered keys counts a range cheaply and keeps the default, as does one
    /// without an [`allocation_lock`](Self::allocation_lock), where it is not used. Errors
    /// are as for `scan_prefix`.
    async fn distinct_prefixes(
        &self,
        _prefix: &[u8],
        _len: usize,
    ) -> Result<Vec<Vec<u8>>, StorageError> {
        Err(StorageError::UnsupportedCapability(
            "distinct_prefixes".into(),
        ))
    }

    /// Optional: scan a half-open key range [start, end) (lexicographic).
    async fn scan_range(
        &self,
        _start: &[u8],
        _end: &[u8],
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, StorageError> {
        Err(StorageError::BackendError(
            "scan_range not supported".into(),
        ))
    }

    /// Optional: run a schema migration expressed as raw SQL.
    /// Non-relational adapters can ignore by keeping the default.
    async fn migrate_table(&self, _ddl: &str) -> Result<(), StorageError> {
        Err(StorageError::BackendError(
            "schema migration not supported".into(),
        ))
    }

    /// Bulk put: write multiple key-value pairs at once.
    /// Default implementation falls back to individual puts.
    async fn put_many(&self, items: Vec<(Vec<u8>, Vec<u8>)>) -> Result<(), StorageError> {
        for (key, value) in items {
            self.put(&key, &value).await?;
        }
        Ok(())
    }

    /// Bulk get: retrieve multiple values by keys.
    /// Default implementation falls back to individual gets.
    async fn get_many(&self, keys: Vec<Vec<u8>>) -> Result<Vec<Option<Vec<u8>>>, StorageError> {
        let mut results = Vec::with_capacity(keys.len());
        for key in keys {
            results.push(self.get(&key).await?);
        }
        Ok(results)
    }

    /// Bulk delete: remove multiple keys at once.
    /// Default implementation falls back to individual deletes.
    async fn delete_many(&self, keys: Vec<Vec<u8>>) -> Result<(), StorageError> {
        for key in keys {
            self.delete(&key).await?;
        }
        Ok(())
    }

    /// Returns once every write submitted before this call has either landed or can no
    /// longer land, so a write whose acknowledgement failed ([`Self::submit_batch`]) is
    /// settled one way or the other. An error means the outcome remains unknown; callers
    /// must preserve unresolved state and fence dependent operations until reopen.
    ///
    /// The default returns at once, which is right for an adapter whose failed writes
    /// never land later (every synchronous one). Asynchronous overrides must bound this
    /// settlement attempt using their configured client deadline. `WalStorageAdapter`
    /// waits for its writer to process everything queued before the call within that bound.
    async fn barrier(&self) -> Result<(), StorageError> {
        Ok(())
    }

    /// Whether [`Self::submit_batch`] applies a batch of any number of operations completely
    /// or not at all, whatever happens: an error, a dropped future, a crash and reopen. Such
    /// an adapter's `submit_batch` also returns `Validation` only if nothing was applied.
    ///
    /// `IndexedStorage` refuses a write of several records that touches a collection with a
    /// `#[index(unique)]` field (`UnsupportedCapability`, before it changes anything) unless
    /// this is `true`: half a batch can leave two records holding one unique value. Writes
    /// of one record, and batches of collections without unique indexes, need no atomicity.
    ///
    /// The default is `false`, which is right for the default `submit_batch`.
    fn atomic_batches(&self) -> bool {
        false
    }

    /// Refuses with `Validation`, naming the limit, a batch this adapter could never accept
    /// for its size: `puts` and `deletes` operations whose keys and values total `bytes`.
    /// `IndexedStorage` asks before it claims the batch's unique values. The default has no
    /// limit. Passing is no guarantee: `submit_batch` may still refuse the encoded batch.
    fn check_batch_size(
        &self,
        _puts: usize,
        _deletes: usize,
        _bytes: usize,
    ) -> Result<(), StorageError> {
        Ok(())
    }

    /// Submits `ops` as one write, in two steps, so a caller can fix the write's order
    /// under its own lock and wait for durability outside it (`IndexedStorage`'s unique
    /// indexes, KEY-02).
    ///
    /// When this returns `Ok(ack)`, the write is **ordered**: a write submitted after this
    /// call returned is applied after it. `ack` must resolve eventually (an adapter bounds
    /// it, as the WAL does with its client timeout); it resolves once the write is
    /// acknowledged (as durable as the adapter's `put` would make it). An error from
    /// either step means the write may or may not have happened, as for `put`; whether it
    /// can still land later is settled by [`Self::barrier`]. The exceptions, which must mean
    /// that nothing was or will be applied: `WriteBackpressure`, `WriteAbandoned`, and
    /// `Validation` for a batch of one operation, or of any size if [`Self::atomic_batches`].
    ///
    /// The default applies the deletes (`delete_many`) and then the puts (`put_batch`)
    /// before returning and resolves `ack` at once: ordered, but neither atomic nor
    /// cancel-safe (dropped between the two calls, it leaves the deletes applied without
    /// the puts). `IndexedStorage` always drives it from a task of its own, so it is never
    /// dropped there. `WalStorageAdapter` appends the ops as one frame and returns as soon
    /// as the frame is queued to its writer.
    ///
    /// An adapter that overrides this with an all-or-nothing implementation should also
    /// return `true` from [`Self::atomic_batches`].
    async fn submit_batch(&self, ops: Vec<WriteOp>) -> Result<WriteAck, StorageError> {
        // One op (the common case) straight through the single-key call.
        if ops.len() == 1 {
            match &ops[0] {
                WriteOp::Put { key, value } => self.put(key, value).await?,
                WriteOp::Delete { key } => self.delete(key).await?,
            }
            return Ok(WriteAck::Done);
        }
        let mut deletes = Vec::new();
        let mut puts = Vec::new();
        for op in ops {
            match op {
                WriteOp::Put { key, value } => puts.push((key, value)),
                WriteOp::Delete { key } => deletes.push(key),
            }
        }
        // One op through the single-key call: no copy into an owned batch.
        match deletes.len() {
            0 => {}
            1 => self.delete(&deletes[0]).await?,
            _ => {
                self.delete_many(deletes.into_iter().map(Vec::from).collect())
                    .await?
            }
        }
        match puts.len() {
            0 => {}
            1 => self.put(&puts[0].0, &puts[0].1).await?,
            _ => {
                self.put_batch(
                    puts.into_iter()
                        .map(|(k, v)| (Vec::from(k), Vec::from(v)))
                        .collect(),
                )
                .await?
            }
        }
        Ok(WriteAck::Done)
    }

    /// Optional: get changes since a specific offset/version.
    /// Used for replication.
    ///
    /// Offset 0 means "rebuild from an empty state". An adapter whose log is compacted
    /// may refuse a non-zero offset below its compaction floor with
    /// [`StorageError::CompactedCursor`]; the consumer must then clear its local state or
    /// load a snapshot before resuming, never continue on its current state.
    async fn get_changes_since(&self, _offset: u64) -> Result<Vec<Change>, StorageError> {
        Err(StorageError::BackendError(
            "get_changes_since not supported".into(),
        ))
    }

    /// Read complete frames after a checked cursor. Persist the returned
    /// cursor only after applying every change. On OffsetDiverged discard the
    /// local view and rebuild. The legacy u64 API cannot detect reused LSNs.
    async fn get_changes_checked(
        &self,
        _cursor: ChangeCursor,
    ) -> Result<(Vec<Change>, ChangeCursor), StorageError> {
        Err(StorageError::BackendError(
            "checked change cursors not supported".into(),
        ))
    }

    /// Checked collection feed. Adapters without this contract fail closed.
    async fn changes_in_collection_checked(
        &self,
        _collection: &str,
        _cursor: ChangeCursor,
    ) -> Result<(Vec<Change>, ChangeCursor), StorageError> {
        Err(StorageError::BackendError(
            "checked collection cursors not supported".into(),
        ))
    }

    /// Changes after `offset` within one collection.
    ///
    /// # Why the collection is part of the cursor
    ///
    /// An adapter that keeps one log per collection numbers each from 1, so `offset` alone
    /// does not identify a position across them — collection `a` offset 5 and collection
    /// `b` offset 5 are unrelated events. Naming the collection makes the pair a real
    /// cursor without needing a cluster-wide sequence, which would mean a log format
    /// change and a write on the hot path.
    ///
    /// The default ignores the collection and defers to
    /// [`get_changes_since`](Self::get_changes_since), which is correct for every adapter
    /// backed by a single log: there is only one, so naming it adds nothing. This is
    /// deliberately a *benign* default rather than one that returns an error — an adapter
    /// that forgets to override it degrades to the single-log answer rather than failing
    /// at runtime.
    async fn changes_in_collection(
        &self,
        _collection: &str,
        offset: u64,
    ) -> Result<Vec<crate::replication::Change>, StorageError> {
        self.get_changes_since(offset).await
    }

    /// Take a full snapshot of the database
    async fn take_snapshot(
        &self,
        _path: std::path::PathBuf,
        _compression: crate::snapshot::CompressionType,
    ) -> Result<u64, StorageError> {
        Err(StorageError::BackendError(
            "take_snapshot not supported".into(),
        ))
    }

    /// The lock that serializes collection-id allocation on this storage (spec §7 2c).
    ///
    /// Several collection catalogs can sit over one storage (`PrkDb`'s, an
    /// `IndexedStorage` wrapping `db.storage()`, `CollectionPartitionedAdapter`'s), and
    /// allocation is read-counter, write-counter, write-entry: two catalogs with their own
    /// locks could both read the same counter and hand one id to two names. The lock
    /// therefore belongs to the storage, and every catalog over it allocates under this
    /// one. An adapter that returns `None` (the default) gets a lock per catalog, so it
    /// must be used through a single catalog. A wrapper returns its inner adapter's lock.
    fn allocation_lock(&self) -> Option<std::sync::Arc<tokio::sync::Mutex<()>>> {
        None
    }

    /// State of the adapter's asynchronous write path, for health and readiness probes.
    ///
    /// Synchronous by design and must stay so. A probe that can block is worse than no
    /// probe: it turns a stalled writer into a stalled *health check*, and the orchestrator
    /// reading it cannot tell the difference between "the answer is bad" and "there is no
    /// answer", so it restarts on timeout — which is the one action guaranteed to lose the
    /// queued writes this is trying to report on.
    fn write_path_health(&self) -> WritePathHealth {
        WritePathHealth::not_applicable()
    }
}

/// Extension trait for transactional storage adapters
#[async_trait]
pub trait TransactionalStorageAdapter: StorageAdapter {
    /// Optional transactional execution: adapter may implement to run the closure within a DB tx.
    /// Default: not supported.
    async fn transaction<F, Fut>(&self, _f: F) -> Result<(), StorageError>
    where
        F: FnOnce() -> Fut + Send,
        Fut: std::future::Future<Output = Result<(), StorageError>> + Send;
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::sync::RwLock;

    struct MockAdapter {
        data: RwLock<HashMap<Vec<u8>, Vec<u8>>>,
    }

    impl MockAdapter {
        fn new() -> Self {
            Self {
                data: RwLock::new(HashMap::new()),
            }
        }
    }

    #[async_trait]
    impl StorageAdapter for MockAdapter {
        async fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, StorageError> {
            Ok(self.data.read().unwrap().get(key).cloned())
        }

        async fn put(&self, key: &[u8], value: &[u8]) -> Result<(), StorageError> {
            self.data
                .write()
                .unwrap()
                .insert(key.to_vec(), value.to_vec());
            Ok(())
        }

        async fn delete(&self, key: &[u8]) -> Result<(), StorageError> {
            self.data.write().unwrap().remove(key);
            Ok(())
        }
    }

    #[tokio::test]
    async fn test_mock_adapter() {
        let adapter = MockAdapter::new();

        adapter.put(b"key1", b"value1").await.unwrap();
        let val = adapter.get(b"key1").await.unwrap();
        assert_eq!(val, Some(b"value1".to_vec()));

        adapter.delete(b"key1").await.unwrap();
        let val = adapter.get(b"key1").await.unwrap();
        assert_eq!(val, None);
    }

    #[tokio::test]
    async fn test_put_batch_default() {
        let adapter = MockAdapter::new();

        let entries = vec![
            (b"k1".to_vec(), b"v1".to_vec()),
            (b"k2".to_vec(), b"v2".to_vec()),
        ];
        adapter.put_batch(entries).await.unwrap();

        assert_eq!(adapter.get(b"k1").await.unwrap(), Some(b"v1".to_vec()));
        assert_eq!(adapter.get(b"k2").await.unwrap(), Some(b"v2".to_vec()));
    }
}
