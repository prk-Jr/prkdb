use super::wal_adapter::WalStorageAdapter;
use crate::catalog::Catalog;
use crate::keys::{collection_prefix, decode_key, encode_key, CollectionId};
use dashmap::DashMap;
use prkdb_core::wal::WalConfig;
use prkdb_metrics::storage::StorageMetrics;
use prkdb_types::error::StorageError;
use prkdb_types::event::EventSeq;
use prkdb_types::replication::Change;
use prkdb_types::snapshot::CompressionType;
use prkdb_types::storage::ChangeCursor;
use prkdb_types::storage::{StorageAdapter, WritePathHealth};

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tracing::{info, instrument};

/// The storage adapter `PrkDb::builder().with_data_dir(..)` builds: one globally ordered
/// WAL for the whole data directory, with a per-collection routing API on top.
///
/// # One WAL per data directory (D11)
///
/// Every collection is stored in the one `WalStorageAdapter` opened at the data
/// directory root. There are no per-collection logs: one log gives one global commit
/// order, atomic writes across collections, and one recovery path (spec 2a). A collection
/// is part of a record's key, built by one private helper (`collection_key`) with the key
/// codec (`crate::keys`, KEY-01) and this adapter's collection catalog; it is never
/// recovered by splitting a key at a delimiter.
///
/// # API
///
/// The [`StorageAdapter`] methods forward to the inner adapter unchanged, so keys written
/// through the trait are stored exactly as given. The routing methods
/// (`get_from_collection`, `put_to_collection`, …) take the collection explicitly (a
/// persisted name, `^[a-z][a-z0-9_]{0,63}$`) and build the stored key from it in the
/// empty namespace, the same key an `IndexedStorage` over this adapter writes for that
/// collection. They exist so callers can name a collection and get per-collection
/// metrics. The routing writes refuse (`Validation`) a collection `IndexedStorage` manages,
/// whose indexes and unique constraints they would bypass; reads of it are allowed. The
/// trait methods do not look at keys, so they must not be used to write such a
/// collection's records.
///
/// # Performance
///
/// One writer with group commit. The throughput figures previously given here were
/// unverified, from no benchmark in this repository. See
/// `docs/benchmarks/methodology.md`.
pub struct CollectionPartitionedAdapter {
    /// The one WAL of this data directory, at its root.
    inner: Arc<WalStorageAdapter>,

    /// Collection ids (empty namespace) over `inner`, allocating under `inner`'s lock, so
    /// it agrees with every other catalog over this storage.
    catalog: Catalog,

    /// Aggregated metrics across all collections
    metrics: Arc<AggregatedMetrics>,

    /// Per-collection size tracking (approximate bytes)
    /// Tracks total bytes written to each collection
    collection_sizes: Arc<DashMap<String, AtomicU64>>,
}

/// Aggregated metrics across all collections
pub struct AggregatedMetrics {
    total_collections: AtomicU64,
    total_writes: AtomicU64,
    total_reads: AtomicU64,
    per_collection_metrics: Arc<DashMap<String, Arc<StorageMetrics>>>,
}

impl AggregatedMetrics {
    fn new() -> Self {
        Self {
            total_collections: AtomicU64::new(0),
            total_writes: AtomicU64::new(0),
            total_reads: AtomicU64::new(0),
            per_collection_metrics: Arc::new(DashMap::new()),
        }
    }

    pub fn get_total_collections(&self) -> u64 {
        self.total_collections.load(Ordering::Relaxed)
    }

    pub fn get_total_writes(&self) -> u64 {
        self.total_writes.load(Ordering::Relaxed)
    }

    pub fn get_total_reads(&self) -> u64 {
        self.total_reads.load(Ordering::Relaxed)
    }

    pub fn get_collection_names(&self) -> Vec<String> {
        self.per_collection_metrics
            .iter()
            .map(|entry| entry.key().clone())
            .collect()
    }
}

impl CollectionPartitionedAdapter {
    /// Open (or create) the data directory at `config.log_dir`.
    ///
    /// The directory's format is checked by the inner adapter's open rules: a pre-D11
    /// layout (a `collections/` directory and no `FORMAT`) is refused as format 1, never
    /// opened as an empty database. Every open error is returned, none panics.
    #[instrument(skip(config), fields(base_dir = %config.log_dir.display()))]
    pub fn new(config: WalConfig) -> Result<Self, StorageError> {
        let inner = Arc::new(WalStorageAdapter::new(config.clone())?);
        info!(
            "Initialized CollectionPartitionedAdapter at {:?}",
            config.log_dir
        );

        Ok(Self {
            catalog: Catalog::new(inner.clone(), Vec::new()),
            inner,
            metrics: Arc::new(AggregatedMetrics::new()),
            collection_sizes: Arc::new(DashMap::new()),
        })
    }

    /// The id to write `collection` with, allocated on first use.
    async fn writable(&self, collection: &str) -> Result<CollectionId, StorageError> {
        self.catalog
            .id_for_name_with(collection, crate::catalog::ValueEncoding::Unspecified)
            .await
    }

    /// Runs a by-name `write` of `ops` operations to collection `coll`, unless
    /// `IndexedStorage` manages it: the write would bypass its indexes and unique
    /// constraints (KEY-02).
    async fn unless_indexed<F>(
        &self,
        coll: CollectionId,
        collection: &str,
        ops: usize,
        write: F,
    ) -> Result<(), StorageError>
    where
        F: std::future::Future<Output = Result<(), StorageError>>,
    {
        let admitted = self
            .catalog
            .admit(
                coll,
                collection,
                "CollectionPartitionedAdapter's by-name API",
            )
            .await?;
        let written = write.await;
        admitted.finish(written.as_ref().err(), ops);
        written
    }

    /// The stored key of `key` in `collection` (the key codec over the empty namespace and
    /// the collection's catalog id): `None` if `collection` was never written.
    async fn existing_key(
        &self,
        collection: &str,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, StorageError> {
        match self.catalog.lookup(collection).await? {
            Some(coll) => Ok(Some(encode_key(&[], coll, key)?)),
            None => Ok(None),
        }
    }

    /// The collection a trait-path key belongs to, for metrics only: the catalog's name for
    /// the collection id the key codec decodes, when the key is a codec key in this
    /// adapter's (empty) namespace. Anything else counts toward the totals only.
    async fn collection_of(&self, key: &[u8]) -> Option<String> {
        let (ns, coll, _) = decode_key(key).ok()?;
        if !ns.is_empty() || coll == crate::keys::SYSTEM_COLLECTION {
            return None;
        }
        self.catalog.name_for(coll).await.ok().flatten()
    }

    /// Record that `collection` has been seen, for `collection_names` and the metrics.
    fn note_collection(&self, collection: &str) {
        if self.metrics.per_collection_metrics.contains_key(collection) {
            return;
        }
        let inserted = self
            .metrics
            .per_collection_metrics
            .entry(collection.to_string())
            .or_insert_with(|| {
                self.metrics
                    .total_collections
                    .fetch_add(1, Ordering::Relaxed);
                Arc::new(StorageMetrics::new())
            });
        drop(inserted);
        crate::prometheus_metrics::COLLECTIONS_ACTIVE
            .with_label_values(&["local"])
            .set(self.metrics.per_collection_metrics.len() as f64);
    }

    /// Add `bytes` to `collection`'s approximate size.
    fn track_size(&self, collection: &str, bytes: u64) {
        let size_counter = self
            .collection_sizes
            .entry(collection.to_string())
            .or_insert_with(|| AtomicU64::new(0));
        let total = size_counter.fetch_add(bytes, Ordering::Relaxed) + bytes;
        crate::prometheus_metrics::COLLECTION_SIZE_BYTES
            .with_label_values(&["local", collection])
            .set(total as f64);
    }

    /// Names of every collection the catalog has allocated in this data directory (empty
    /// namespace), sorted, including those written before this process started.
    pub async fn collection_names(&self) -> Result<Vec<String>, StorageError> {
        Ok(self
            .catalog
            .list()
            .await?
            .into_iter()
            .map(|(name, _)| name)
            .collect())
    }

    /// Get from a specific collection.
    pub async fn get_from_collection(
        &self,
        collection: &str,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, StorageError> {
        self.metrics.total_reads.fetch_add(1, Ordering::Relaxed);
        self.note_collection(collection);
        match self.existing_key(collection, key).await? {
            Some(full) => self.inner.get(&full).await,
            None => Ok(None),
        }
    }

    /// Put to a specific collection.
    pub async fn put_to_collection(
        &self,
        collection: &str,
        key: &[u8],
        value: &[u8],
    ) -> Result<(), StorageError> {
        self.metrics.total_writes.fetch_add(1, Ordering::Relaxed);
        self.note_collection(collection);
        let coll = self.writable(collection).await?;
        let full = encode_key(&[], coll, key)?;
        self.unless_indexed(coll, collection, 1, self.inner.put(&full, value))
            .await?;
        self.track_size(collection, value.len() as u64);
        Ok(())
    }

    /// Delete from a specific collection.
    pub async fn delete_from_collection(
        &self,
        collection: &str,
        key: &[u8],
    ) -> Result<(), StorageError> {
        self.note_collection(collection);
        let Some(coll) = self.catalog.lookup(collection).await? else {
            return Ok(());
        };
        let full = encode_key(&[], coll, key)?;
        self.unless_indexed(coll, collection, 1, self.inner.delete(&full))
            .await
    }

    /// Batch put to a specific collection: one inner `put_batch`, so one frame.
    pub async fn put_batch_to_collection(
        &self,
        collection: &str,
        entries: Vec<(Vec<u8>, Vec<u8>)>,
    ) -> Result<(), StorageError> {
        self.metrics
            .total_writes
            .fetch_add(entries.len() as u64, Ordering::Relaxed);
        self.note_collection(collection);
        let bytes: u64 = entries.iter().map(|(_, v)| v.len() as u64).sum();
        let coll = self.writable(collection).await?;
        let entries = entries
            .into_iter()
            .map(|(key, value)| Ok((encode_key(&[], coll, &key)?, value)))
            .collect::<Result<Vec<_>, StorageError>>()?;
        let ops = entries.len();
        self.unless_indexed(coll, collection, ops, self.inner.put_batch(entries))
            .await?;
        self.track_size(collection, bytes);
        Ok(())
    }

    /// Read one key from each of several collections.
    ///
    /// # Example
    /// ```no_run
    /// # use prkdb::storage::CollectionPartitionedAdapter;
    /// # async fn demo(adapter: &CollectionPartitionedAdapter)
    /// #     -> Result<(), Box<dyn std::error::Error>> {
    /// let queries = vec![
    ///     ("users".to_string(), b"john".to_vec()),
    ///     ("orders".to_string(), b"order_123".to_vec()),
    ///     ("products".to_string(), b"prod_456".to_vec()),
    /// ];
    ///
    /// let results = adapter.multi_collection_get(queries).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn multi_collection_get(
        &self,
        queries: Vec<(String, Vec<u8>)>,
    ) -> Result<Vec<Option<Vec<u8>>>, StorageError> {
        let mut results = Vec::with_capacity(queries.len());
        for (collection, key) in queries {
            results.push(self.get_from_collection(&collection, &key).await?);
        }
        Ok(results)
    }

    /// Get metrics for all collections
    pub fn get_metrics(&self) -> &AggregatedMetrics {
        &self.metrics
    }

    /// Attribute a trait-path write to its collection, when it is known.
    async fn track_trait_write(&self, key: &[u8], bytes: u64) {
        if let Some(collection) = self.collection_of(key).await {
            self.note_collection(&collection);
            self.track_size(&collection, bytes);
        }
    }
}

/// Every method forwards to the one inner WAL adapter, with no key parsing.
///
/// `scripts/check_wrapper_completeness.sh` checks that every method the inner adapter
/// implements is forwarded here: an inherited default would refuse at runtime (S-04,
/// S-05, S-07, S-08).
#[async_trait::async_trait]
impl StorageAdapter for CollectionPartitionedAdapter {
    async fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, StorageError> {
        let start = std::time::Instant::now();
        self.metrics.total_reads.fetch_add(1, Ordering::Relaxed);
        let result = self.inner.get(key).await;

        crate::prometheus_metrics::OPERATION_DURATION
            .with_label_values(&["local", "read"])
            .observe(start.elapsed().as_secs_f64());
        if let Ok(entry) = &result {
            if entry.is_some() {
                crate::prometheus_metrics::CACHE_HITS_TOTAL
                    .with_label_values(&["local"])
                    .inc();
            } else {
                crate::prometheus_metrics::CACHE_MISSES_TOTAL
                    .with_label_values(&["local"])
                    .inc();
            }
        }
        result
    }

    async fn put(&self, key: &[u8], value: &[u8]) -> Result<(), StorageError> {
        let start = std::time::Instant::now();
        self.metrics.total_writes.fetch_add(1, Ordering::Relaxed);
        let result = self.inner.put(key, value).await;

        crate::prometheus_metrics::OPERATION_DURATION
            .with_label_values(&["local", "write"])
            .observe(start.elapsed().as_secs_f64());
        if result.is_ok() {
            self.track_trait_write(key, value.len() as u64).await;
        }
        result
    }

    async fn put_batch(&self, entries: Vec<(Vec<u8>, Vec<u8>)>) -> Result<(), StorageError> {
        self.metrics
            .total_writes
            .fetch_add(entries.len() as u64, Ordering::Relaxed);
        let sizes: Vec<(Vec<u8>, u64)> = entries
            .iter()
            .map(|(k, v)| (k.clone(), v.len() as u64))
            .collect();
        self.inner.put_batch(entries).await?;
        for (key, bytes) in sizes {
            self.track_trait_write(&key, bytes).await;
        }
        Ok(())
    }

    async fn put_many(&self, items: Vec<(Vec<u8>, Vec<u8>)>) -> Result<(), StorageError> {
        self.metrics
            .total_writes
            .fetch_add(items.len() as u64, Ordering::Relaxed);
        self.inner.put_many(items).await
    }

    async fn get_many(&self, keys: Vec<Vec<u8>>) -> Result<Vec<Option<Vec<u8>>>, StorageError> {
        self.metrics
            .total_reads
            .fetch_add(keys.len() as u64, Ordering::Relaxed);
        self.inner.get_many(keys).await
    }

    async fn delete(&self, key: &[u8]) -> Result<(), StorageError> {
        let start = std::time::Instant::now();
        let result = self.inner.delete(key).await;
        crate::prometheus_metrics::OPERATION_DURATION
            .with_label_values(&["local", "delete"])
            .observe(start.elapsed().as_secs_f64());
        result
    }

    async fn delete_many(&self, keys: Vec<Vec<u8>>) -> Result<(), StorageError> {
        self.inner.delete_many(keys).await
    }

    /// The inner WAL's one frame; puts are counted and their sizes tracked once the frame
    /// is queued (sizes are approximate, as for `put_batch`).
    async fn submit_batch(
        &self,
        ops: Vec<prkdb_types::storage::WriteOp>,
    ) -> Result<prkdb_types::storage::WriteAck, StorageError> {
        use prkdb_types::storage::WriteOp;
        let sizes: Vec<(Vec<u8>, u64)> = ops
            .iter()
            .filter_map(|op| match op {
                WriteOp::Put { key, value } => Some((key.to_vec(), value.len() as u64)),
                WriteOp::Delete { .. } => None,
            })
            .collect();
        self.metrics
            .total_writes
            .fetch_add(sizes.len() as u64, Ordering::Relaxed);
        let ack = self.inner.submit_batch(ops).await?;
        for (key, bytes) in sizes {
            self.track_trait_write(&key, bytes).await;
        }
        Ok(ack)
    }

    fn atomic_batches(&self) -> bool {
        self.inner.atomic_batches()
    }

    fn check_batch_size(
        &self,
        puts: usize,
        deletes: usize,
        bytes: usize,
    ) -> Result<(), StorageError> {
        self.inner.check_batch_size(puts, deletes, bytes)
    }

    async fn barrier(&self) -> Result<(), StorageError> {
        self.inner.barrier().await
    }

    async fn flush(&self) -> Result<(), StorageError> {
        StorageAdapter::flush(self.inner.as_ref()).await
    }

    async fn event_append(&self, stream: &str, payload: &[u8]) -> Result<EventSeq, StorageError> {
        self.inner.event_append(stream, payload).await
    }

    async fn put_with_event(
        &self,
        key: &[u8],
        value: &[u8],
        stream: &str,
        payload: &[u8],
    ) -> Result<EventSeq, StorageError> {
        self.metrics.total_writes.fetch_add(1, Ordering::Relaxed);
        let seq = self
            .inner
            .put_with_event(key, value, stream, payload)
            .await?;
        self.track_trait_write(key, value.len() as u64).await;
        Ok(seq)
    }

    async fn delete_with_event(
        &self,
        key: &[u8],
        stream: &str,
        payload: &[u8],
    ) -> Result<EventSeq, StorageError> {
        self.inner.delete_with_event(key, stream, payload).await
    }

    /// Persist the event through the same WAL as the partitioned data.
    async fn outbox_save(&self, id: &str, payload: &[u8]) -> Result<(), StorageError> {
        self.inner.outbox_save(id, payload).await
    }

    async fn outbox_list(&self) -> Result<Vec<(String, Vec<u8>)>, StorageError> {
        self.inner.outbox_list().await
    }

    async fn outbox_remove(&self, id: &str) -> Result<(), StorageError> {
        self.inner.outbox_remove(id).await
    }

    /// One frame for the record and its outbox entry, so atomic.
    async fn put_with_outbox(
        &self,
        key: &[u8],
        value: &[u8],
        outbox_id: &str,
        outbox_payload: &[u8],
    ) -> Result<(), StorageError> {
        self.metrics.total_writes.fetch_add(1, Ordering::Relaxed);
        self.inner
            .put_with_outbox(key, value, outbox_id, outbox_payload)
            .await?;
        self.track_trait_write(key, value.len() as u64).await;
        Ok(())
    }

    async fn delete_with_outbox(
        &self,
        key: &[u8],
        outbox_id: &str,
        outbox_payload: &[u8],
    ) -> Result<(), StorageError> {
        self.inner
            .delete_with_outbox(key, outbox_id, outbox_payload)
            .await
    }

    async fn scan_prefix(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>, StorageError> {
        self.inner.scan_prefix(prefix).await
    }

    async fn count_prefix(&self, prefix: &[u8]) -> Result<usize, StorageError> {
        self.inner.count_prefix(prefix).await
    }

    async fn distinct_prefixes(
        &self,
        prefix: &[u8],
        len: usize,
    ) -> Result<Vec<Vec<u8>>, StorageError> {
        self.inner.distinct_prefixes(prefix, len).await
    }

    async fn scan_range(
        &self,
        start: &[u8],
        end: &[u8],
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, StorageError> {
        self.inner.scan_range(start, end).await
    }

    /// Every change after `offset`, across collections, in commit order: one log has one
    /// order, so the cursor is unambiguous (the old refusal, spec S-09, is gone).
    async fn get_changes_since(&self, offset: u64) -> Result<Vec<Change>, StorageError> {
        self.inner.get_changes_since(offset).await
    }

    /// The changes after `offset` (the global log cursor) whose keys belong to
    /// `collection`: those under the collection's key-codec prefix, which every
    /// routing-API key (and every `IndexedStorage` key) for it starts with. Selected by
    /// that prefix, never by parsing a key. An unknown collection has no changes; an empty
    /// name means every collection (the bare cursor, as the trait default and
    /// `FetchSegment` define it).
    async fn changes_in_collection(
        &self,
        collection: &str,
        offset: u64,
    ) -> Result<Vec<Change>, StorageError> {
        if collection.is_empty() {
            return self.inner.get_changes_since(offset).await;
        }
        let Some(coll) = self.catalog.lookup(collection).await? else {
            return Ok(Vec::new());
        };
        let prefix = collection_prefix(&[], coll);
        Ok(self
            .inner
            .get_changes_since(offset)
            .await?
            .into_iter()
            .filter(|change| match change {
                Change::Put { key, .. } | Change::Delete { key, .. } => key.starts_with(&prefix),
            })
            .collect())
    }

    async fn get_changes_checked(
        &self,
        cursor: ChangeCursor,
    ) -> Result<(Vec<Change>, ChangeCursor), StorageError> {
        self.inner.get_changes_checked(cursor).await
    }

    async fn changes_in_collection_checked(
        &self,
        collection: &str,
        cursor: ChangeCursor,
    ) -> Result<(Vec<Change>, ChangeCursor), StorageError> {
        let (mut changes, next) = self.inner.get_changes_checked(cursor).await?;
        if !collection.is_empty() {
            if let Some(coll) = self.catalog.lookup(collection).await? {
                let prefix = collection_prefix(&[], coll);
                changes.retain(|change| change.key().starts_with(&prefix));
            } else {
                changes.clear();
            }
        }
        Ok((changes, next))
    }

    async fn take_snapshot(
        &self,
        path: PathBuf,
        compression: CompressionType,
    ) -> Result<u64, StorageError> {
        StorageAdapter::take_snapshot(self.inner.as_ref(), path, compression).await
    }

    /// The inner adapter's lock, so this adapter's catalog, `PrkDb`'s and any
    /// `IndexedStorage` over it all allocate under one lock.
    fn allocation_lock(&self) -> Option<Arc<tokio::sync::Mutex<()>>> {
        self.inner.allocation_lock()
    }

    /// The one writer's health.
    fn write_path_health(&self) -> WritePathHealth {
        self.inner.write_path_health()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::keys::SYSTEM_COLLECTION;
    use prkdb_types::replication::Change;

    fn change_keys(changes: Vec<Change>) -> Vec<Vec<u8>> {
        changes
            .into_iter()
            .map(|c| match c {
                Change::Put { key, .. } | Change::Delete { key, .. } => key,
            })
            .collect()
    }

    /// Change keys without the catalog's own entries (collection ids are allocated in the
    /// same log, on first use).
    fn data_keys(changes: Vec<Change>) -> Vec<Vec<u8>> {
        change_keys(changes)
            .into_iter()
            .filter(|k| !matches!(decode_key(k), Ok((ns, c, _)) if ns.is_empty() && c == SYSTEM_COLLECTION))
            .collect()
    }

    /// The routing API's stored key for an existing collection.
    async fn routed(db: &CollectionPartitionedAdapter, collection: &str, key: &[u8]) -> Vec<u8> {
        db.existing_key(collection, key).await.unwrap().unwrap()
    }

    /// D11: every collection lands in the one WAL at the directory root, in one order.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_partitioned_directory_has_one_wal() {
        let dir = tempfile::tempdir().unwrap();
        let db = CollectionPartitionedAdapter::new(WalConfig {
            log_dir: dir.path().to_path_buf(),
            ..WalConfig::test_config()
        })
        .unwrap();
        db.put_to_collection("users", b"1", b"alice").await.unwrap();
        db.put(b"orders:1", b"book").await.unwrap();
        db.put_to_collection("invoices", b"1", b"paid")
            .await
            .unwrap();
        db.put_with_outbox(b"users:2", b"bob", "users:0:1", b"event")
            .await
            .unwrap();
        db.flush().await.unwrap();

        let entries: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().path())
            .collect();
        assert!(
            entries.iter().all(|p| !p.is_dir()),
            "no per-collection directories: {entries:?}"
        );
        assert!(
            entries
                .iter()
                .any(|p| p.extension().is_some_and(|e| e == "wal")),
            "{entries:?}"
        );

        let keys = data_keys(db.get_changes_since(0).await.unwrap());
        assert_eq!(
            keys,
            vec![
                routed(&db, "users", b"1").await,
                b"orders:1".to_vec(),
                routed(&db, "invoices", b"1").await,
                b"users:2".to_vec()
            ],
            "one global commit order across collections"
        );
        assert_eq!(
            db.outbox_list().await.unwrap(),
            vec![("users:0:1".to_string(), b"event".to_vec())]
        );
    }

    /// The pre-D11 layout is refused, not opened as an empty database.
    #[test]
    fn a_per_collection_layout_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join("collections/users")).unwrap();
        let err = CollectionPartitionedAdapter::new(WalConfig {
            log_dir: dir.path().to_path_buf(),
            ..WalConfig::test_config()
        })
        .err()
        .expect("must refuse");
        assert!(err.to_string().contains("format 1"), "{err}");
    }

    /// `changes_in_collection` selects a collection's changes by its key-codec prefix, from
    /// the one log: not a collection whose name merely starts the same, and every
    /// collection for the empty name.
    #[tokio::test(flavor = "multi_thread")]
    async fn changes_in_collection_selects_by_the_collection_key() {
        let dir = tempfile::tempdir().unwrap();
        let db = CollectionPartitionedAdapter::new(WalConfig {
            log_dir: dir.path().to_path_buf(),
            ..WalConfig::test_config()
        })
        .unwrap();
        db.put_to_collection("users", b"1", b"a").await.unwrap();
        db.put_to_collection("users_archive", b"1", b"b")
            .await
            .unwrap();
        db.delete_from_collection("users", b"1").await.unwrap();

        let users_1 = routed(&db, "users", b"1").await;
        assert_eq!(
            change_keys(db.changes_in_collection("users", 0).await.unwrap()),
            vec![users_1.clone(), users_1]
        );
        assert_eq!(
            data_keys(db.changes_in_collection("", 0).await.unwrap()).len(),
            3,
            "the empty name is the bare cursor"
        );
        assert!(db
            .changes_in_collection("nonexistent", 0)
            .await
            .unwrap()
            .is_empty());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_collection_partitioned_basic() {
        let temp_dir = tempfile::tempdir().unwrap();
        let config = WalConfig {
            log_dir: temp_dir.path().to_path_buf(),
            ..WalConfig::test_config()
        };

        let adapter = CollectionPartitionedAdapter::new(config).unwrap();

        // Test direct collection API
        adapter
            .put_to_collection("users", b"john", b"John Doe")
            .await
            .unwrap();

        let value = adapter.get_from_collection("users", b"john").await.unwrap();
        assert_eq!(value, Some(b"John Doe".to_vec()));

        // Test that collections are isolated
        let value = adapter
            .get_from_collection("orders", b"john")
            .await
            .unwrap();
        assert_eq!(value, None);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_storage_adapter_trait() {
        let temp_dir = tempfile::tempdir().unwrap();
        let config = WalConfig {
            log_dir: temp_dir.path().to_path_buf(),
            ..WalConfig::test_config()
        };

        let adapter = CollectionPartitionedAdapter::new(config).unwrap();

        // Test with collection:key format
        adapter.put(b"users:john", b"John Doe").await.unwrap();

        let value = adapter.get(b"users:john").await.unwrap();
        assert_eq!(value, Some(b"John Doe".to_vec()));

        // Different collection
        adapter.put(b"orders:123", b"Order Data").await.unwrap();
        let value = adapter.get(b"orders:123").await.unwrap();
        assert_eq!(value, Some(b"Order Data".to_vec()));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_multi_collection_parallel_get() {
        let temp_dir = tempfile::tempdir().unwrap();
        let config = WalConfig {
            log_dir: temp_dir.path().to_path_buf(),
            ..WalConfig::test_config()
        };

        let adapter = CollectionPartitionedAdapter::new(config).unwrap();

        // Populate multiple collections
        adapter
            .put_to_collection("users", b"john", b"John Doe")
            .await
            .unwrap();
        adapter
            .put_to_collection("orders", b"123", b"Order 123")
            .await
            .unwrap();
        adapter
            .put_to_collection("products", b"456", b"Product 456")
            .await
            .unwrap();

        // Read from all 3 collections in parallel
        let queries = vec![
            ("users".to_string(), b"john".to_vec()),
            ("orders".to_string(), b"123".to_vec()),
            ("products".to_string(), b"456".to_vec()),
        ];

        let results = adapter.multi_collection_get(queries).await.unwrap();

        assert_eq!(results[0], Some(b"John Doe".to_vec()));
        assert_eq!(results[1], Some(b"Order 123".to_vec()));
        assert_eq!(results[2], Some(b"Product 456".to_vec()));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_batch_across_collections() {
        let temp_dir = tempfile::tempdir().unwrap();
        let config = WalConfig {
            log_dir: temp_dir.path().to_path_buf(),
            ..WalConfig::test_config()
        };

        let adapter = CollectionPartitionedAdapter::new(config).unwrap();

        // Batch with mixed collections
        let batch = vec![
            (b"users:john".to_vec(), b"John Doe".to_vec()),
            (b"orders:123".to_vec(), b"Order 123".to_vec()),
            (b"users:jane".to_vec(), b"Jane Doe".to_vec()),
            (b"products:456".to_vec(), b"Product 456".to_vec()),
        ];

        adapter.put_batch(batch).await.unwrap();

        // Verify all entries
        assert_eq!(
            adapter.get(b"users:john").await.unwrap(),
            Some(b"John Doe".to_vec())
        );
        assert_eq!(
            adapter.get(b"orders:123").await.unwrap(),
            Some(b"Order 123".to_vec())
        );
        assert_eq!(
            adapter.get(b"users:jane").await.unwrap(),
            Some(b"Jane Doe".to_vec())
        );
        assert_eq!(
            adapter.get(b"products:456").await.unwrap(),
            Some(b"Product 456".to_vec())
        );
    }

    /// A batch write must actually write.
    ///
    /// Replacing the whole body of `put_batch_to_collection` with `Ok(())` — a batch that
    /// stores nothing and reports success — survived the entire suite (mutation run
    /// 31358158012, shard 6). Nothing read back what a batch wrote, so the loudest
    /// possible failure, silent total data loss on the batch path, was invisible.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_batch_write_is_readable_afterwards() {
        let temp_dir = tempfile::tempdir().unwrap();
        let config = WalConfig {
            log_dir: temp_dir.path().to_path_buf(),
            ..WalConfig::test_config()
        };
        let adapter = CollectionPartitionedAdapter::new(config).unwrap();

        let entries: Vec<(Vec<u8>, Vec<u8>)> = (0..8)
            .map(|i| (format!("k{i}").into_bytes(), format!("v{i}").into_bytes()))
            .collect();

        adapter
            .put_batch_to_collection("users", entries.clone())
            .await
            .expect("the batch commits");

        for (key, value) in &entries {
            assert_eq!(
                adapter.get_from_collection("users", key).await.unwrap(),
                Some(value.clone()),
                "batch key {} did not survive the write",
                String::from_utf8_lossy(key)
            );
        }

        assert!(
            adapter.metrics.get_total_writes() >= entries.len() as u64,
            "the batch path must count its writes"
        );
    }

    /// `collection_names` lists every collection the catalog allocated, sorted and without
    /// duplicates, including after a reopen (Task 2.12: from the catalog, not from what
    /// this process happened to touch).
    #[tokio::test(flavor = "multi_thread")]
    async fn collection_names_lists_what_was_written() {
        let temp_dir = tempfile::tempdir().unwrap();
        let config = WalConfig {
            log_dir: temp_dir.path().to_path_buf(),
            ..WalConfig::test_config()
        };
        {
            let adapter = CollectionPartitionedAdapter::new(config.clone()).unwrap();
            assert!(adapter.collection_names().await.unwrap().is_empty());

            adapter
                .put_to_collection("users", b"a", b"1")
                .await
                .unwrap();
            adapter
                .put_to_collection("orders", b"b", b"2")
                .await
                .unwrap();
            adapter
                .put_to_collection("users", b"c", b"3")
                .await
                .unwrap();
            // A read of an unknown collection allocates nothing.
            assert_eq!(
                adapter.get_from_collection("ghosts", b"a").await.unwrap(),
                None
            );

            assert_eq!(
                adapter.collection_names().await.unwrap(),
                vec!["orders".to_string(), "users".to_string()]
            );
        }
        let reopened = CollectionPartitionedAdapter::new(config).unwrap();
        assert_eq!(
            reopened.collection_names().await.unwrap(),
            vec!["orders".to_string(), "users".to_string()]
        );
        assert_eq!(
            reopened.get_from_collection("users", b"c").await.unwrap(),
            Some(b"3".to_vec())
        );
    }

    /// A trait-path write is attributed to its collection by decoding the key codec and
    /// asking the catalog, never by parsing the key; a key that is not a codec key counts
    /// toward the totals only.
    #[tokio::test(flavor = "multi_thread")]
    async fn trait_path_writes_are_attributed_through_the_catalog() {
        let temp_dir = tempfile::tempdir().unwrap();
        let adapter = CollectionPartitionedAdapter::new(WalConfig {
            log_dir: temp_dir.path().to_path_buf(),
            ..WalConfig::test_config()
        })
        .unwrap();
        // Another catalog over the same storage (as `PrkDb`'s or `IndexedStorage`'s is)
        // allocates the id; this adapter has never seen the name.
        let other = Catalog::new(adapter.inner.clone(), Vec::new());
        let coll = other.id_for_name("events").await.unwrap();
        let key = encode_key(&[], coll, b"1").unwrap();

        assert_eq!(
            adapter.collection_of(&key).await,
            Some("events".to_string())
        );
        assert_eq!(adapter.collection_of(b"events:1").await, None);
        adapter.put(&key, b"v").await.unwrap();
        assert_eq!(
            adapter.metrics.get_collection_names(),
            vec!["events".to_string()]
        );
    }

    /// Every catalog over this adapter allocates under its inner adapter's one lock.
    #[test]
    fn the_allocation_lock_is_the_inner_adapters() {
        let temp_dir = tempfile::tempdir().unwrap();
        let adapter = CollectionPartitionedAdapter::new(WalConfig {
            log_dir: temp_dir.path().to_path_buf(),
            ..WalConfig::test_config()
        })
        .unwrap();
        assert!(Arc::ptr_eq(
            &adapter.allocation_lock().unwrap(),
            &adapter.inner.allocation_lock().unwrap()
        ));
    }

    /// The metrics accessors report what was recorded.
    ///
    /// `get_total_reads` replaced by `1` and `get_collection_names` replaced by an empty,
    /// blank, or junk vector all survived (mutation run 31358158012, shard 5): the
    /// counters were incremented by other tests and read back by none.
    #[tokio::test(flavor = "multi_thread")]
    async fn metrics_report_recorded_activity() {
        let temp_dir = tempfile::tempdir().unwrap();
        let config = WalConfig {
            log_dir: temp_dir.path().to_path_buf(),
            ..WalConfig::test_config()
        };
        let adapter = CollectionPartitionedAdapter::new(config).unwrap();

        adapter
            .put_to_collection("users", b"a", b"1")
            .await
            .unwrap();
        adapter
            .put_to_collection("orders", b"b", b"2")
            .await
            .unwrap();
        for _ in 0..3 {
            adapter.get_from_collection("users", b"a").await.unwrap();
        }

        let metrics = adapter.metrics;
        assert_eq!(
            metrics.get_total_reads(),
            3,
            "three reads were issued; a constant would not track them"
        );
        assert!(metrics.get_total_writes() >= 2);
        assert_eq!(
            metrics.get_total_collections(),
            2,
            "two collections were created; a constant would not track them"
        );

        let mut names = metrics.get_collection_names();
        names.sort();
        assert_eq!(
            names,
            vec!["orders".to_string(), "users".to_string()],
            "the names must be the collections touched, not a placeholder"
        );
    }

    /// `delete_with_outbox` must delete.
    ///
    /// Replacing its body with `Ok(())` — a delete that removes nothing and reports
    /// success — survived the suite (mutation run 31358158012, shard 7).
    #[tokio::test(flavor = "multi_thread")]
    async fn delete_with_outbox_removes_the_key() {
        let temp_dir = tempfile::tempdir().unwrap();
        let config = WalConfig {
            log_dir: temp_dir.path().to_path_buf(),
            ..WalConfig::test_config()
        };
        let adapter = CollectionPartitionedAdapter::new(config).unwrap();

        adapter.put(b"users:gone", b"value").await.unwrap();
        assert_eq!(
            adapter.get(b"users:gone").await.unwrap(),
            Some(b"value".to_vec())
        );

        adapter
            .delete_with_outbox(b"users:gone", "outbox-1", b"event")
            .await
            .expect("the delete succeeds");

        assert_eq!(
            adapter.get(b"users:gone").await.unwrap(),
            None,
            "delete_with_outbox reported success without deleting"
        );
    }

    /// `put_with_outbox` must write, for the same reason.
    #[tokio::test(flavor = "multi_thread")]
    async fn put_with_outbox_writes_the_key() {
        let temp_dir = tempfile::tempdir().unwrap();
        let config = WalConfig {
            log_dir: temp_dir.path().to_path_buf(),
            ..WalConfig::test_config()
        };
        let adapter = CollectionPartitionedAdapter::new(config).unwrap();

        adapter
            .put_with_outbox(b"users:added", b"value", "outbox-1", b"event")
            .await
            .expect("the write succeeds");

        assert_eq!(
            adapter.get(b"users:added").await.unwrap(),
            Some(b"value".to_vec())
        );
    }

    /// The outbox is the inner adapter's: a saved entry is listed, and removing it removes
    /// it. (Before D11 this adapter's outbox was a stub that dropped every entry.)
    #[tokio::test(flavor = "multi_thread")]
    async fn the_outbox_is_the_inner_adapters() {
        let temp_dir = tempfile::tempdir().unwrap();
        let config = WalConfig {
            log_dir: temp_dir.path().to_path_buf(),
            ..WalConfig::test_config()
        };
        let adapter = CollectionPartitionedAdapter::new(config).unwrap();

        adapter.outbox_save("id-1", b"payload").await.unwrap();
        assert_eq!(
            adapter.outbox_list().await.unwrap(),
            vec![("id-1".to_string(), b"payload".to_vec())]
        );
        adapter.outbox_remove("id-1").await.unwrap();
        assert!(adapter.outbox_list().await.unwrap().is_empty());
    }

    /// Flushing must reach disk: a value written and flushed survives a reopen.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_flushed_write_survives_reopening() {
        let temp_dir = tempfile::tempdir().unwrap();
        let config = WalConfig {
            log_dir: temp_dir.path().to_path_buf(),
            ..WalConfig::test_config()
        };

        {
            let adapter = CollectionPartitionedAdapter::new(config.clone()).unwrap();
            adapter.put(b"users:durable", b"value").await.unwrap();
            adapter.flush().await.expect("flush succeeds");
        }

        let reopened = CollectionPartitionedAdapter::new(config).unwrap();
        assert_eq!(
            reopened.get(b"users:durable").await.unwrap(),
            Some(b"value".to_vec()),
            "a flushed write did not survive reopening"
        );
    }

    /// A prefix is a byte prefix over whole keys: a partial collection name selects the
    /// keys it prefixes and no others.
    ///
    /// Before D11 this adapter routed a colon-less prefix by matching collection names, and
    /// an inverted guard there survived the suite (run 31362753534, shard 8). The routing
    /// is gone; the behaviour it had to reproduce is still what callers rely on.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_partial_collection_name_selects_only_matching_collections() {
        let temp_dir = tempfile::tempdir().unwrap();
        let config = WalConfig {
            log_dir: temp_dir.path().to_path_buf(),
            ..WalConfig::test_config()
        };
        let adapter = CollectionPartitionedAdapter::new(config).unwrap();

        adapter.put(b"users:alice", b"a").await.unwrap();
        adapter.put(b"users:bob", b"b").await.unwrap();
        adapter.put(b"orders:1", b"o").await.unwrap();

        // "use" prefixes "users" and not "orders".
        let hits = adapter.scan_prefix(b"use").await.unwrap();
        let mut keys: Vec<String> = hits
            .iter()
            .map(|(k, _)| String::from_utf8_lossy(k).into_owned())
            .collect();
        keys.sort();

        assert_eq!(
            keys,
            vec!["users:alice".to_string(), "users:bob".to_string()],
            "a partial collection name must select the collections it prefixes"
        );
        assert!(
            !keys.iter().any(|k| k.starts_with("orders")),
            "a collection the prefix does not match must not be scanned: {keys:?}"
        );

        // A prefix matching nothing returns nothing rather than everything.
        assert!(
            adapter.scan_prefix(b"zzz").await.unwrap().is_empty(),
            "an unmatched prefix must select no collection"
        );
    }

    /// A range spanning two collections must return rows from both, sorted and half-open.
    ///
    /// Before D11 this adapter narrowed a range to one collection when both bounds named
    /// the same one, and a guard forced to `true` dropped every row of the second
    /// collection (run 31362753534, shard 8). The narrowing is gone with the per-collection
    /// logs; this keeps the cross-collection shape covered.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_range_spanning_collections_returns_rows_from_each() {
        let temp_dir = tempfile::tempdir().unwrap();
        let config = WalConfig {
            log_dir: temp_dir.path().to_path_buf(),
            ..WalConfig::test_config()
        };
        let adapter = CollectionPartitionedAdapter::new(config).unwrap();

        adapter.put(b"orders:1", b"o1").await.unwrap();
        adapter.put(b"orders:2", b"o2").await.unwrap();
        adapter.put(b"users:alice", b"a").await.unwrap();
        adapter.put(b"users:bob", b"b").await.unwrap();

        // "orders:1" ..< "users:c" covers both collections entirely.
        let rows = adapter.scan_range(b"orders:1", b"users:c").await.unwrap();
        let keys: Vec<String> = rows
            .iter()
            .map(|(k, _)| String::from_utf8_lossy(k).into_owned())
            .collect();

        assert_eq!(
            keys,
            vec![
                "orders:1".to_string(),
                "orders:2".to_string(),
                "users:alice".to_string(),
                "users:bob".to_string(),
            ],
            "a range spanning two collections must return rows from both, sorted"
        );

        // Half-open, across the boundary: excluding users:bob must not exclude users:alice.
        let rows = adapter.scan_range(b"orders:2", b"users:bob").await.unwrap();
        let keys: Vec<String> = rows
            .iter()
            .map(|(k, _)| String::from_utf8_lossy(k).into_owned())
            .collect();
        assert_eq!(
            keys,
            vec!["orders:2".to_string(), "users:alice".to_string()],
            "scan_range is half-open [start, end) across collections too"
        );
    }

    /// `flush` must forward to the one WAL, and report a failure rather than swallow it.
    ///
    /// Replacing this method's whole body with `Ok(())` survived the entire suite once (run
    /// 31358158012, shard 7): a value survives a reopen whether or not `flush` ran, so
    /// only an inner flush that fails can tell a wrapper that forwards from one that does
    /// not. `wal_adapter::fault_injection` provides that failure, keyed by the WAL
    /// directory, which since D11 is the data directory root.
    #[tokio::test(flavor = "multi_thread")]
    async fn flush_reports_a_wal_failure_rather_than_swallowing_it() {
        use crate::storage::wal_adapter::fault_injection;

        let temp_dir = tempfile::tempdir().unwrap();
        let config = WalConfig {
            log_dir: temp_dir.path().to_path_buf(),
            ..WalConfig::test_config()
        };
        let adapter = CollectionPartitionedAdapter::new(config).unwrap();

        adapter.put(b"users:a", b"1").await.unwrap();
        adapter.put(b"orders:b", b"2").await.unwrap();

        // Healthy to begin with, so the failure below is attributable to the injection
        // and not to flush being broken already.
        adapter
            .flush()
            .await
            .expect("flush succeeds while the WAL is healthy");

        let failing = temp_dir.path().to_path_buf();
        fault_injection::fail_flush_at(&failing);

        let outcome = adapter.flush().await;

        // Clear before asserting, so a panic does not leave the fault set for the drop
        // path — the adapter flushes as its last handle goes away.
        fault_injection::clear_flush_failure(&failing);

        let err = outcome.expect_err("flush must report the WAL's own flush failure, not Ok");
        assert!(
            err.to_string().contains("injected flush failure"),
            "the error must be the inner failure, not something invented: {err}"
        );

        adapter
            .flush()
            .await
            .expect("flush succeeds again once the injected fault is cleared");
    }

    use std::time::Duration;

    /// Poll until `check` holds, so a test observes a transient window without racing it.
    async fn wait_until(what: &str, limit: Duration, mut check: impl FnMut() -> bool) {
        let deadline = std::time::Instant::now() + limit;
        while std::time::Instant::now() < deadline {
            if check() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!("timed out waiting for {what}");
    }

    /// One writer, one health: a stalled WAL makes the adapter unhealthy, with the queued
    /// write counted and a reason given.
    ///
    /// Before D11 the adapter folded one health report per collection into one; mutation
    /// run 31539366718 found that fold's arithmetic and its `unhealthy.is_empty()` guard
    /// untested. The fold is gone, and this pins the forwarding that replaced it: an
    /// adapter that reported healthy while its writer is stuck keeps `/readyz` routing
    /// traffic to a node whose writes are not being confirmed.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_stalled_wal_makes_the_partitioned_adapter_unhealthy() {
        use crate::storage::wal_adapter::fault_injection::StallGuard;

        let temp_dir = tempfile::tempdir().unwrap();
        let config = WalConfig {
            log_dir: temp_dir.path().to_path_buf(),
            ..WalConfig::test_config()
        };
        let adapter = Arc::new(CollectionPartitionedAdapter::new(config).unwrap());

        adapter
            .put_to_collection("users", b"seed", b"v")
            .await
            .unwrap();
        let healthy = adapter.write_path_health();
        assert!(
            healthy.healthy && healthy.queue_depth == 0,
            "a freshly opened adapter must be healthy, or the assertions below prove \
             nothing: {healthy:?}"
        );

        let _stall = StallGuard::new(temp_dir.path());
        let _stalled = {
            let adapter = adapter.clone();
            tokio::spawn(async move { adapter.put_to_collection("orders", b"queued", b"v").await })
        };

        wait_until(
            "the stalled WAL to be declared unhealthy",
            Duration::from_secs(15),
            || !adapter.write_path_health().healthy,
        )
        .await;

        let health = adapter.write_path_health();
        assert!(
            !health.healthy,
            "a stalled writer means the node is not ready"
        );
        assert_eq!(health.queue_depth, 1, "the one queued write: {health:?}");
        assert!(
            health.reason.is_some(),
            "an unhealthy adapter must name the cause: {health:?}"
        );
    }

    // Both collections share a writer under D11. Seed their catalog entries
    // before observing the queue or counting frames.
    async fn seeded_adapter() -> (tempfile::TempDir, Arc<CollectionPartitionedAdapter>) {
        let dir = tempfile::tempdir().unwrap();
        let adapter = Arc::new(
            CollectionPartitionedAdapter::new(WalConfig {
                log_dir: dir.path().to_path_buf(),
                ..WalConfig::test_config()
            })
            .unwrap(),
        );
        for name in ["users", "orders"] {
            adapter
                .put_to_collection(name, b"seed", b"v")
                .await
                .unwrap();
        }
        (dir, adapter)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn queue_depths_sum_across_collections() {
        use crate::storage::wal_adapter::fault_injection::StallGuard;
        let (dir, adapter) = seeded_adapter().await;
        let stall = StallGuard::new(dir.path());
        let queued = ["users", "orders"].map(|name| {
            let adapter = adapter.clone();
            tokio::spawn(async move { adapter.put_to_collection(name, b"queued", b"v").await })
        });
        wait_until("both collections to queue", Duration::from_secs(10), || {
            adapter.write_path_health().queue_depth == 2
        })
        .await;
        drop(stall);
        for task in queued {
            task.await.unwrap().unwrap();
        }
        assert_eq!(adapter.write_path_health().queue_depth, 0);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_aggregate_publish_total_sums_across_collections() {
        let (_dir, adapter) = seeded_adapter().await;
        let before = adapter.write_path_health().publishes_total;
        for (name, count) in [("users", 2), ("orders", 3)] {
            for key in 0..count {
                adapter.put_to_collection(name, &[key], b"v").await.unwrap();
            }
        }
        let health = adapter.write_path_health();
        assert_eq!(health.publishes_total - before, 5);
        assert_eq!(health.direct_appends_total, 0);
    }
}

#[cfg(test)]
mod forwarding_tests {
    use super::*;

    fn adapter(dir: &std::path::Path) -> CollectionPartitionedAdapter {
        CollectionPartitionedAdapter::new(WalConfig {
            log_dir: dir.to_path_buf(),
            ..WalConfig::test_config()
        })
        .unwrap()
    }

    #[test]
    fn partitioned_adapter_enforces_the_uncompressed_atomic_frame_limit() {
        use prkdb_core::wal::{batch::Batch, frame::MAX_PAYLOAD_LEN};

        let dir = tempfile::tempdir().unwrap();
        let db = adapter(dir.path());
        assert!(db.inner.atomic_batches());
        assert!(db.atomic_batches());
        for (puts, deletes) in [(1, 0), (0, 1), (2, 3)] {
            let limit = MAX_PAYLOAD_LEN - Batch::HEADER_LEN - Batch::raw_len(puts, deletes, 0);
            db.check_batch_size(puts, deletes, limit).unwrap();
            assert!(matches!(
                db.check_batch_size(puts, deletes, limit + 1),
                Err(StorageError::Validation(_))
            ));
        }
    }

    #[tokio::test]
    async fn partitioned_barrier_reaches_the_underlying_wal() {
        use crate::storage::wal_adapter::fault_injection;

        let dir = tempfile::tempdir().unwrap();
        let db = adapter(dir.path());
        let mut entered = fault_injection::observe_barrier(dir.path());
        db.barrier().await.unwrap();
        entered.try_recv().expect("barrier skipped the WAL");
    }

    #[tokio::test]
    async fn partitioned_adapter_shares_allocation_and_health_with_its_writer() {
        let dir = tempfile::tempdir().unwrap();
        let db = adapter(dir.path());
        let inner_lock = db.inner.allocation_lock().unwrap();
        assert!(Arc::ptr_eq(&db.allocation_lock().unwrap(), &inner_lock));
        let before = db.write_path_health().publishes_total;
        db.put(b"a", b"value").await.unwrap();
        assert_eq!(db.write_path_health().publishes_total, before + 1);
    }

    #[tokio::test]
    async fn partitioned_range_feeds_and_snapshot_report_the_same_writes() {
        let dir = tempfile::tempdir().unwrap();
        let db = adapter(dir.path());
        for key in [b"b", b"a", b"c"] {
            db.put(key, key).await.unwrap();
        }
        assert_eq!(
            db.scan_range(b"a", b"c").await.unwrap(),
            [
                (b"a".to_vec(), b"a".to_vec()),
                (b"b".to_vec(), b"b".to_vec())
            ]
        );
        let all = db.get_changes_since(0).await.unwrap();
        assert_eq!(
            all.iter().map(Change::key).collect::<Vec<_>>(),
            [b"b", b"a", b"c"]
        );
        let (checked, end) = db
            .get_changes_checked(ChangeCursor::default())
            .await
            .unwrap();
        assert_eq!(checked, all);
        assert_eq!(db.changes_in_collection("", 0).await.unwrap(), all);
        let path = dir.path().join("export.snapshot");
        let offset = db
            .take_snapshot(path.clone(), CompressionType::None)
            .await
            .unwrap();
        assert_eq!(offset, end.lsn);
        assert!(path.is_file());
    }

    #[tokio::test]
    async fn single_and_bulk_writes_share_deletion_state_after_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let db = adapter(dir.path());
        db.put(b"a", b"first").await.unwrap();
        db.put_batch(vec![(b"b".to_vec(), b"second".to_vec())])
            .await
            .unwrap();
        db.put_many(vec![(b"c".to_vec(), b"third".to_vec())])
            .await
            .unwrap();
        assert_eq!(db.get(b"a").await.unwrap().as_deref(), Some(&b"first"[..]));
        db.delete(b"a").await.unwrap();
        db.flush().await.unwrap();
        drop(db);

        let reopened = adapter(dir.path());
        let keys = [b"b", b"a", b"c"].map(|k| k.to_vec()).to_vec();
        assert_eq!(
            reopened.get_many(keys).await.unwrap(),
            [Some(b"second".to_vec()), None, Some(b"third".to_vec())]
        );
    }

    #[tokio::test]
    async fn bulk_operations_preserve_order_holes_and_prefix_boundaries() {
        let dir = tempfile::tempdir().unwrap();
        let db = adapter(dir.path());
        let keys = vec![
            b"member/b".to_vec(),
            b"absent".to_vec(),
            b"member/a".to_vec(),
            b"member/b".to_vec(),
        ];
        db.put_many(vec![
            (keys[0].clone(), vec![7]),
            (keys[2].clone(), vec![9]),
            (b"members".to_vec(), vec![8]),
        ])
        .await
        .unwrap();
        assert_eq!(
            db.get_many(keys.clone()).await.unwrap(),
            [Some(vec![7]), None, Some(vec![9]), Some(vec![7])]
        );
        assert_eq!(db.count_prefix(b"member/").await.unwrap(), 2);
        db.delete_many(vec![keys[0].clone(), keys[2].clone()])
            .await
            .unwrap();
        assert_eq!(db.get_many(keys).await.unwrap(), [None, None, None, None]);
        assert_eq!(db.get(b"members").await.unwrap(), Some(vec![8]));
    }

    #[tokio::test]
    async fn checked_collection_feed_filters_records_but_advances_to_the_shared_tail() {
        let dir = tempfile::tempdir().unwrap();
        let db = adapter(dir.path());
        let a = encode_key(&[], db.writable("left").await.unwrap(), b"k").unwrap();
        let b = encode_key(&[], db.writable("right").await.unwrap(), b"k").unwrap();
        let (_, start) = db
            .get_changes_checked(ChangeCursor::default())
            .await
            .unwrap();
        db.put(&a, b"one").await.unwrap();
        db.put(&b, b"two").await.unwrap();
        let (all, end) = db.changes_in_collection_checked("", start).await.unwrap();
        assert_eq!(
            all.iter().map(|c| c.key()).collect::<Vec<_>>(),
            [a.as_slice(), b.as_slice()]
        );
        assert!(end.lsn > start.lsn);
        let (left, next) = db
            .changes_in_collection_checked("left", start)
            .await
            .unwrap();
        assert_eq!(left.len(), 1);
        assert_eq!(left[0].key(), a.as_slice());
        assert_eq!(next, end);
        let (missing, next) = db
            .changes_in_collection_checked("missing", start)
            .await
            .unwrap();
        assert!(missing.is_empty());
        assert_eq!(next, end);
    }

    #[tokio::test]
    async fn size_gauge_accumulates_only_writes_in_the_catalog_namespace() {
        let dir = tempfile::tempdir().unwrap();
        let db = adapter(dir.path());
        let name = "size_gauge_scope";
        db.put_to_collection(name, b"a", b"123").await.unwrap();
        db.put_to_collection(name, b"b", b"45678").await.unwrap();
        let id = db.catalog.lookup(name).await.unwrap().unwrap();
        let foreign = encode_key(b"other", id, b"k").unwrap();
        assert_eq!(db.collection_of(&foreign).await, None);
        assert_eq!(
            db.collection_sizes
                .get(name)
                .unwrap()
                .load(Ordering::Relaxed),
            8
        );
        assert_eq!(
            crate::prometheus_metrics::COLLECTION_SIZE_BYTES
                .with_label_values(&["local", name])
                .get(),
            8.0
        );
    }
}
