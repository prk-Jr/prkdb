use crate::batch_accumulator::BatchAccumulator;
use crate::catalog::Resolved;
use crate::compute::{ComputeHandler, Context};
use crate::db::PrkDb;
use crate::error::DbError;
use crate::keys::{collection_prefix, encode_record_key, CollectionId};
use crate::outbox::{event_stream, save_outbox_event, OutboxRecord};
use crate::partitioning::{DefaultPartitioner, PartitionId, Partitioner};
use bincode::{config, serde::encode_to_vec};
use futures::future;
use prkdb_types::codec::decode_serde;
use prkdb_types::collection::{ChangeEvent, Collection};
use prkdb_types::error::StorageError;
use serde::{de::DeserializeOwned, Serialize};
use std::any::TypeId;
use std::marker::PhantomData;
use std::sync::Arc;
use tokio::sync::broadcast;

impl<C: Collection> CollectionHandle<C> {
    fn ensure_event_sender(&self) -> broadcast::Sender<ChangeEvent<C>>
    where
        C: Clone + Send + Sync + 'static,
    {
        const WATCH_CHANNEL_CAPACITY: usize = 1024;

        if let Some(sender) = self.db.event_bus.get(&TypeId::of::<C>()).and_then(|entry| {
            entry
                .downcast_ref::<broadcast::Sender<ChangeEvent<C>>>()
                .cloned()
        }) {
            return sender;
        }

        let (sender, _) = broadcast::channel::<ChangeEvent<C>>(WATCH_CHANNEL_CAPACITY);
        self.db
            .event_bus
            .insert(TypeId::of::<C>(), Box::new(sender.clone()));
        sender
    }

    fn namespace(&self) -> &[u8] {
        self.db.namespace.as_deref().unwrap_or_default()
    }

    /// The collection to write, allocating its id on first use. A record's stored key is the
    /// key codec over this database's namespace and this id (KEY-01). The partition is not
    /// part of the key (D12): partitions are logical (spec 2c) and still route the outbox
    /// stream and the metrics.
    async fn writable_collection(&self) -> Result<Resolved, StorageError> {
        self.db
            .catalog()
            .id_for_encoded::<C>(crate::catalog::ValueEncoding::Bincode)
            .await
    }

    /// Runs `write` to collection `coll`, unless `IndexedStorage` manages it: the write would
    /// bypass its indexes and unique constraints (KEY-02). That can only be a collection
    /// allocated without a value encoding; one this API allocated costs a flag check.
    async fn unless_indexed<F>(&self, coll: Resolved, ops: usize, write: F) -> Result<(), DbError>
    where
        F: std::future::Future<Output = Result<(), DbError>>,
    {
        if !coll.indexable || !self.namespace().is_empty() {
            return write.await;
        }
        let name = C::persisted_name();
        let admission = self.db.catalog().admit(coll.id, &name, "CollectionHandle");
        let admitted = Box::pin(admission).await?;
        let written = write.await;
        match &written {
            Ok(()) => admitted.finish(None, ops),
            Err(DbError::Storage(e)) => admitted.finish(Some(e), ops),
            // Not a storage outcome: treat the write as unsettled.
            Err(e) => admitted.finish(Some(&StorageError::Internal(e.to_string())), ops),
        }
        written
    }

    /// The collection's id if it was ever written; reads never allocate one.
    async fn existing_collection(&self) -> Result<Option<CollectionId>, StorageError> {
        self.db.catalog().lookup_for::<C>().await
    }

    /// [`Self::existing_collection`] for a delete, refused like a put if the collection
    /// stores another encoding: `IndexedStorage` would keep the record's index entries.
    async fn deletable_collection(&self) -> Result<Option<Resolved>, StorageError> {
        self.db
            .catalog()
            .lookup_for_encoded::<C>(crate::catalog::ValueEncoding::Bincode)
            .await
    }
}

/// The storage error inside `err`, or `Internal` with its text for the other kinds.
fn into_storage_error(err: DbError) -> StorageError {
    match err {
        DbError::Storage(e) => e,
        other => StorageError::Internal(other.to_string()),
    }
}

/// `err` with `prefix` put in front of its message, keeping its variant (a caller matching
/// on `BackendError` still sees `BackendError`). Variants without a message are returned
/// unchanged.
fn with_context(err: StorageError, prefix: &str) -> StorageError {
    use StorageError as E;
    let p = |m: String| format!("{prefix}{m}");
    match err {
        E::BackendError(m) => E::BackendError(p(m)),
        E::Serialization(m) => E::Serialization(p(m)),
        E::Deserialization(m) => E::Deserialization(p(m)),
        E::TransactionFailed(m) => E::TransactionFailed(p(m)),
        E::Replication(m) => E::Replication(p(m)),
        E::Internal(m) => E::Internal(p(m)),
        E::WriteNotConfirmed(m) => E::WriteNotConfirmed(p(m)),
        E::WriteBackpressure(m) => E::WriteBackpressure(p(m)),
        E::WriteAbandoned(m) => E::WriteAbandoned(p(m)),
        E::Corruption(m) => E::Corruption(p(m)),
        E::Recovery(m) => E::Recovery(p(m)),
        E::Validation(m) => E::Validation(p(m)),
        E::UnsupportedFormat(m) => E::UnsupportedFormat(p(m)),
        other => other,
    }
}

#[derive(Clone)]
pub struct CollectionHandle<C: Collection> {
    db: PrkDb,
    /// Number of partitions for this collection (0 = no partitioning)
    num_partitions: u32,
    /// Partitioner for determining partition assignment
    partitioner: Option<Arc<dyn Partitioner<C::Id>>>,
    /// Optional batch accumulator for async batching window
    accumulator: Option<Arc<BatchAccumulator<C>>>,
    _marker: PhantomData<C>,
}

impl<C: Collection> CollectionHandle<C>
where
    C: Collection + Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    C::Id: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    pub(crate) fn new(db: PrkDb) -> Self {
        // Check if partitioning is configured for this collection type
        let (num_partitions, partitioner) =
            if let Some((partitions, partitioner)) = db.get_partitioning::<C>() {
                (partitions, Some(partitioner))
            } else {
                (0, None)
            };

        Self {
            db,
            num_partitions,
            partitioner,
            accumulator: None, // Batching disabled by default
            _marker: PhantomData,
        }
    }

    /// Enable async batching window for this collection.
    ///
    /// Operations will be buffered and flushed after `config.linger_ms` or
    /// when `config.max_batch_size` is reached.
    ///
    /// # Example
    /// ```rust
    /// use prkdb::prelude::*;
    /// use prkdb_core::batch_config::BatchConfig;
    /// use serde::{Deserialize, Serialize};
    ///
    /// #[derive(Collection, Serialize, Deserialize, Clone, Debug)]
    /// struct MyItem {
    ///     #[id]
    ///     id: u64,
    /// }
    ///
    /// let db = PrkDb::builder()
    ///     .with_storage(prkdb::storage::InMemoryAdapter::new())
    ///     .register_collection::<MyItem>()
    ///     .build()
    ///     .unwrap();
    ///
    /// // `with_batching` spawns a background flush task, so it must be called from
    /// // inside a Tokio runtime — calling it outside one panics with
    /// // "there is no reactor running".
    /// # tokio::runtime::Runtime::new().unwrap().block_on(async {
    /// let handle = db
    ///     .collection::<MyItem>()
    ///     .with_batching(BatchConfig::throughput_optimized());
    /// # });
    /// ```
    pub fn with_batching(mut self, config: prkdb_core::batch_config::BatchConfig) -> Self {
        // Create executor that calls put_batch
        let db = self.db.clone();
        let executor = move |items: Vec<C>| {
            let db_clone = db.clone();
            async move {
                // Get collection handle and call put_batch
                let handle = db_clone.collection::<C>();
                let results = handle.put_batch(items).await.map_err(into_storage_error)?;

                // Per-item failures reach the accumulator, which returns them from `flush`.
                let n = results.len();
                let mut failures = results.into_iter().filter_map(Result::err);
                match failures.next() {
                    None => Ok(()),
                    Some(first) => {
                        let failed = 1 + failures.count();
                        Err(with_context(
                            into_storage_error(first),
                            &format!("{failed} of {n} batched writes failed; first: "),
                        ))
                    }
                }
            }
        };

        self.accumulator = Some(Arc::new(BatchAccumulator::new(config, executor)));
        self
    }

    /// Enable partitioning for this collection
    pub fn with_partitions(mut self, num_partitions: u32) -> Self {
        self.num_partitions = num_partitions;
        if num_partitions > 0 {
            let partitioner = Arc::new(DefaultPartitioner::new());
            self.partitioner = Some(partitioner.clone());

            // Register partitioning configuration with the database
            self.db
                .register_partitioning::<C>(num_partitions, partitioner);
        }
        self
    }

    /// Set a custom partitioner
    pub fn with_partitioner<P>(mut self, num_partitions: u32, partitioner: P) -> Self
    where
        P: Partitioner<C::Id> + 'static,
    {
        self.num_partitions = num_partitions;
        let partitioner_arc = Arc::new(partitioner);
        self.partitioner = Some(partitioner_arc.clone());

        // Register partitioning configuration with the database
        self.db
            .register_partitioning::<C>(num_partitions, partitioner_arc);
        self
    }

    /// Get the partition for a given item ID
    pub fn get_partition(&self, id: &C::Id) -> Option<PartitionId> {
        if self.num_partitions == 0 {
            return None;
        }
        self.partitioner
            .as_ref()
            .map(|p| p.partition(id, self.num_partitions))
    }

    /// Put an item into storage, run compute handlers (if any), then notify watchers.
    pub async fn put(&self, item: C) -> Result<(), DbError> {
        // If batching is enabled, route through accumulator
        if let Some(accumulator) = &self.accumulator {
            // Accumulator handles buffering and will call put_immediate when ready
            return accumulator.add_put(item).await.map_err(|e| e.into());
        }

        // Otherwise, execute immediately (current behavior)
        self.put_immediate(item).await
    }

    /// Put an item immediately, bypassing batching.
    ///
    /// This method always executes the write immediately regardless of batching configuration.
    /// Use this when you need guaranteed low-latency writes or for debugging.
    ///
    /// # When to use
    ///
    /// - **Critical updates** that cannot tolerate batching delay
    /// - **Debugging** to isolate timing issues  
    /// - **Low-latency requirements** where every millisecond counts
    ///
    /// For normal operations, prefer `put()` which benefits from batching when enabled.
    ///
    /// # Example
    ///
    /// ```no_run
    /// # use prkdb::collection_handle::CollectionHandle;
    /// # use prkdb_types::collection::Collection;
    /// # async fn demo<C: Collection + Clone + Send + Sync + 'static>(
    /// #     handle: &CollectionHandle<C>,
    /// #     item1: C, item2: C, critical_item: C,
    /// # ) -> Result<(), Box<dyn std::error::Error>> {
    /// // High-throughput batched writes
    /// handle.put(item1).await?;
    /// handle.put(item2).await?;
    ///
    /// // Critical write that must complete immediately
    /// handle.put_sync(critical_item).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn put_sync(&self, item: C) -> Result<(), DbError> {
        self.put_immediate(item).await
    }

    /// Immediate put without batching (internal helper).
    async fn put_immediate(&self, item: C) -> Result<(), DbError> {
        let partition = self.get_partition(item.id());
        let coll = self.writable_collection().await?;
        let key = encode_record_key(self.namespace(), coll.id, item.id())?;
        let item_bytes = encode_to_vec(&item, config::standard())
            .map_err(|e| StorageError::Serialization(e.to_string()))?;
        // Persist item and outbox record. Prefer atomic path if adapter supports it.
        let stream = event_stream::<C>(partition);
        let outbox_bytes = encode_to_vec(OutboxRecord::Put(item.clone()), config::standard())
            .map_err(|e| StorageError::Serialization(e.to_string()))?;
        self.unless_indexed(coll, 2, async {
            if self
                .db
                .storage
                .put_with_event(&key, &item_bytes, &stream, &outbox_bytes)
                .await
                .is_err()
            {
                self.db.storage.put(&key, &item_bytes).await?;
                save_outbox_event::<C>(
                    self.db.storage.as_ref(),
                    &stream,
                    &OutboxRecord::Put(item.clone()),
                )
                .await?;
            }
            Ok(())
        })
        .await?;
        self.db.metrics().inc_puts();
        self.db.metrics().inc_outbox_saved();

        // Record partition metrics for produced event
        let partition_id = partition.unwrap_or(0);
        self.db
            .metrics()
            .record_partition_produce(partition_id, item_bytes.len() + outbox_bytes.len());

        let item_arc = Arc::new(item.clone());

        if let Some(handlers) = self.db.compute_handlers.get(&TypeId::of::<C>()) {
            let mut futures_vec = Vec::new();
            for handler_any in handlers.iter() {
                if let Some(concrete_handler) =
                    handler_any.downcast_ref::<Arc<dyn ComputeHandler<C, PrkDb>>>()
                {
                    let item_clone = Arc::clone(&item_arc);
                    let handler_clone = Arc::clone(concrete_handler);
                    let ctx = Context {
                        db: self.db.clone(),
                    };
                    futures_vec.push(async move {
                        if let Err(error)=handler_clone.on_put(&item_clone, &ctx).await { tracing::warn!(%error,"Post-commit handler failed. The write has already committed"); }
                    });
                }
            }
            future::join_all(futures_vec).await;
        }

        if let Some(sender_any) = self.db.event_bus.get(&TypeId::of::<C>()) {
            if let Some(sender) = sender_any.downcast_ref::<broadcast::Sender<ChangeEvent<C>>>() {
                #[allow(
                    clippy::let_underscore_must_use,
                    reason = "Broadcast is optional when there are no live subscribers"
                )]
                let _ = sender.send(ChangeEvent::Put(item_arc.as_ref().clone()));
            }
        }

        Ok(())
    }

    /// Execute every batched write `put` accepted before this call and wait for it.
    ///
    /// Returns the first write failure since the previous flush: with batching enabled,
    /// `put` only queues the item, so this is where a failed write is reported. Without
    /// batching it returns `Ok` at once.
    pub async fn flush(&self) -> Result<(), DbError> {
        if let Some(accumulator) = &self.accumulator {
            accumulator.flush().await?;
        }
        Ok(())
    }

    /// Batch put multiple items at once for improved throughput.
    /// Returns a vector of results, one for each item in the same order.
    pub async fn put_batch(&self, items: Vec<C>) -> Result<Vec<Result<(), DbError>>, DbError> {
        if items.is_empty() {
            return Ok(Vec::new());
        }

        let mut results = Vec::with_capacity(items.len());
        let mut storage_ops = Vec::with_capacity(items.len());
        let mut accepted = Vec::with_capacity(items.len());
        let mut sizes = Vec::with_capacity(items.len());

        let coll = self.writable_collection().await?;

        // Phase 1: Serialize all items in batch (reduces overhead)
        for item in items {
            let partition = self.get_partition(item.id());
            let key = match encode_record_key(self.namespace(), coll.id, item.id()) {
                Ok(k) => k,
                Err(e) => {
                    results.push(Err(e.into()));
                    continue;
                }
            };

            let item_bytes = match encode_to_vec(&item, config::standard()) {
                Ok(b) => b,
                Err(e) => {
                    results.push(Err(StorageError::Serialization(e.to_string()).into()));
                    continue;
                }
            };

            let outbox_bytes =
                match encode_to_vec(OutboxRecord::Put(item.clone()), config::standard()) {
                    Ok(b) => b,
                    Err(e) => {
                        results.push(Err(StorageError::Serialization(e.to_string()).into()));
                        continue;
                    }
                };

            sizes.push((partition, item_bytes.len() + outbox_bytes.len()));
            storage_ops.push((key, item_bytes));
            accepted.push(item);
            results.push(Ok(()));
        }

        // Keep a result for every input, but only publish successfully
        // encoded records after the storage write succeeds.
        if accepted.is_empty() {
            return Ok(results);
        }
        self.unless_indexed(coll, storage_ops.len(), async {
            Ok(self.db.storage.put_many(storage_ops).await?)
        })
        .await?;

        let outbox_records = accepted.iter().cloned().map(OutboxRecord::Put).collect();
        let partition = sizes[0].0;
        let stream = event_stream::<C>(partition);
        crate::outbox::outbox_save_batch(self.db.storage.as_ref(), outbox_records, &stream).await?;

        // Phase 3: Update metrics (batched)
        self.db.metrics().add_puts(accepted.len() as u64);
        self.db.metrics().add_outbox_saved(accepted.len() as u64);

        // Record partition metrics
        for (partition, size) in &sizes {
            let partition_id = partition.unwrap_or(0);
            self.db
                .metrics()
                .record_partition_produce(partition_id, *size);
        }

        // Phase 4: Run compute handlers (still per-item for correctness)
        if let Some(handlers) = self.db.compute_handlers.get(&TypeId::of::<C>()) {
            for item in &accepted {
                let item_arc = Arc::new(item.clone());
                let mut futures_vec = Vec::new();
                for handler_any in handlers.iter() {
                    if let Some(concrete_handler) =
                        handler_any.downcast_ref::<Arc<dyn ComputeHandler<C, PrkDb>>>()
                    {
                        let item_clone = Arc::clone(&item_arc);
                        let handler_clone = Arc::clone(concrete_handler);
                        let ctx = Context {
                            db: self.db.clone(),
                        };
                        futures_vec.push(async move {
                            if let Err(error)=handler_clone.on_put(&item_clone, &ctx).await { tracing::warn!(%error,"Post-commit handler failed. The write has already committed"); }
                        });
                    }
                }
                future::join_all(futures_vec).await;
            }
        }

        // Phase 5: Notify event bus with BATCH event (single broadcast)
        if let Some(sender_any) = self.db.event_bus.get(&TypeId::of::<C>()) {
            if let Some(sender) = sender_any.downcast_ref::<broadcast::Sender<ChangeEvent<C>>>() {
                // Send single batch event instead of N individual events
                #[allow(
                    clippy::let_underscore_must_use,
                    reason = "Broadcast is optional when there are no live subscribers"
                )]
                let _ = sender.send(ChangeEvent::PutBatch(accepted));
            }
        }

        Ok(results)
    }

    /// Batch get multiple items at once for improved throughput.
    /// Returns a vector of Option<C>, one for each ID in the same order.
    pub async fn get_batch(&self, ids: Vec<C::Id>) -> Result<Vec<Option<C>>, DbError> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }

        let mut results = Vec::with_capacity(ids.len());
        let mut keys = Vec::with_capacity(ids.len());
        let Some(coll) = self.existing_collection().await? else {
            return Ok(vec![None; ids.len()]);
        };

        // Phase 1: Build all keys
        for id in &ids {
            keys.push(encode_record_key(self.namespace(), coll, id)?);
        }

        // Phase 2: Fetch all values with bulk API
        let values = self.db.storage.get_many(keys).await?;

        // Phase 3: Deserialize results
        for value_opt in values {
            match value_opt {
                Some(item_bytes) => {
                    let item: C = decode_serde::<C>(&item_bytes)
                        .map_err(|e| StorageError::Deserialization(e.to_string()))?
                        .0;
                    results.push(Some(item));
                }
                None => results.push(None),
            }
        }

        Ok(results)
    }

    /// Batch delete multiple items at once for improved throughput.
    /// Returns a vector of results, one for each ID in the same order.
    pub async fn delete_batch(&self, ids: Vec<C::Id>) -> Result<Vec<Result<(), DbError>>, DbError> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }

        let mut results = Vec::with_capacity(ids.len());
        let mut delete_ops = Vec::new();
        let Some(coll) = self.deletable_collection().await? else {
            // Never written: every id is already absent.
            return Ok(ids.iter().map(|_| Ok(())).collect());
        };

        // Phase 1: Verify items exist and prepare delete operations
        for id in &ids {
            let key = encode_record_key(self.namespace(), coll.id, id)?;

            let maybe_item_bytes = self.db.storage.get(&key).await?;
            if maybe_item_bytes.is_none() {
                results.push(Ok(()));
                continue;
            }

            if let Err(e) = encode_to_vec(OutboxRecord::<C>::Delete(id.clone()), config::standard())
            {
                results.push(Err(StorageError::Serialization(e.to_string()).into()));
                continue;
            }

            delete_ops.push((key, id.clone()));
            results.push(Ok(()));
        }

        if delete_ops.is_empty() {
            return Ok(results);
        }

        // Phase 2: Execute delete operations with bulk API
        let keys_to_delete: Vec<Vec<u8>> = delete_ops.iter().map(|(k, _)| k.clone()).collect();
        self.unless_indexed(coll, keys_to_delete.len(), async {
            Ok(self.db.storage.delete_many(keys_to_delete).await?)
        })
        .await?;

        // Save outbox events with BATCH API (Phase 4 optimization: N → 1 WAL append)
        let outbox_records: Vec<OutboxRecord<C>> = delete_ops
            .iter()
            .map(|(_, id)| OutboxRecord::Delete(id.clone()))
            .collect();
        if let Some((_, id)) = delete_ops.first() {
            let stream = event_stream::<C>(self.get_partition(id));
            crate::outbox::outbox_save_batch(self.db.storage.as_ref(), outbox_records, &stream)
                .await?;
        }

        // Phase 3: Update metrics (batched)
        self.db.metrics().add_deletes(delete_ops.len() as u64);
        self.db.metrics().add_outbox_saved(delete_ops.len() as u64);

        // Phase 4: Run compute handlers
        if let Some(handlers) = self.db.compute_handlers.get(&TypeId::of::<C>()) {
            for (_key, id) in &delete_ops {
                let id_arc = Arc::new(id.clone());
                let mut futures_vec = Vec::new();
                for handler_any in handlers.iter() {
                    if let Some(concrete_handler) =
                        handler_any.downcast_ref::<Arc<dyn ComputeHandler<C, PrkDb>>>()
                    {
                        let handler_clone = Arc::clone(concrete_handler);
                        let id_clone = Arc::clone(&id_arc);
                        let ctx = Context {
                            db: self.db.clone(),
                        };
                        futures_vec.push(async move {
                            if let Err(error)=handler_clone.on_delete(&id_clone, &ctx).await { tracing::warn!(%error,"Post-commit handler failed. The write has already committed"); }
                        });
                    }
                }
                future::join_all(futures_vec).await;
            }
        }

        // Phase 5: Notify event bus with BATCH event (single broadcast)
        if let Some(sender_any) = self.db.event_bus.get(&TypeId::of::<C>()) {
            if let Some(sender) = sender_any.downcast_ref::<broadcast::Sender<ChangeEvent<C>>>() {
                // Send single batch event instead of N individual events
                let ids: Vec<C::Id> = delete_ops.iter().map(|(_, id)| id.clone()).collect();
                #[allow(
                    clippy::let_underscore_must_use,
                    reason = "Broadcast is optional when there are no live subscribers"
                )]
                let _ = sender.send(ChangeEvent::DeleteBatch(ids));
            }
        }

        Ok(results)
    }

    /// Delete an item by the collection's Id type.
    pub async fn delete(&self, id: &C::Id) -> Result<(), DbError> {
        let partition = self.get_partition(id);
        let Some(coll) = self.deletable_collection().await? else {
            return Ok(());
        };
        let key = encode_record_key(self.namespace(), coll.id, id)?;

        let maybe_item_bytes = self.db.storage.get(&key).await?;
        if maybe_item_bytes.is_none() {
            return Ok(());
        }

        // We only need the id for CDC; use provided id
        let owned_id = id.clone();
        let stream = event_stream::<C>(partition);
        let outbox_bytes = encode_to_vec(
            OutboxRecord::<C>::Delete(owned_id.clone()),
            config::standard(),
        )
        .map_err(|e| StorageError::Serialization(e.to_string()))?;
        self.unless_indexed(coll, 2, async {
            if self
                .db
                .storage
                .delete_with_event(&key, &stream, &outbox_bytes)
                .await
                .is_err()
            {
                self.db.storage.delete(&key).await?;
                save_outbox_event::<C>(
                    self.db.storage.as_ref(),
                    &stream,
                    &OutboxRecord::Delete(owned_id.clone()),
                )
                .await?;
            }
            Ok(())
        })
        .await?;
        let id_arc = Arc::new(owned_id);
        self.db.metrics().inc_deletes();
        self.db.metrics().inc_outbox_saved();

        if let Some(handlers) = self.db.compute_handlers.get(&TypeId::of::<C>()) {
            let mut futures_vec = Vec::new();
            for handler_any in handlers.iter() {
                if let Some(concrete_handler) =
                    handler_any.downcast_ref::<Arc<dyn ComputeHandler<C, PrkDb>>>()
                {
                    let handler_clone = Arc::clone(concrete_handler);
                    let id_clone = Arc::clone(&id_arc);
                    let ctx = Context {
                        db: self.db.clone(),
                    };
                    futures_vec.push(async move {
                        if let Err(error)=handler_clone.on_delete(&id_clone, &ctx).await { tracing::warn!(%error,"Post-commit handler failed. The write has already committed"); }
                    });
                }
            }
            future::join_all(futures_vec).await;
        }

        if let Some(sender_any) = self.db.event_bus.get(&TypeId::of::<C>()) {
            if let Some(sender) = sender_any.downcast_ref::<broadcast::Sender<ChangeEvent<C>>>() {
                #[allow(
                    clippy::let_underscore_must_use,
                    reason = "Broadcast is optional when there are no live subscribers"
                )]
                let _ = sender.send(ChangeEvent::Delete(id_arc.as_ref().clone()));
            }
        }

        Ok(())
    }

    /// Get an item by the collection's Id type.
    pub async fn get(&self, id: &C::Id) -> Result<Option<C>, DbError> {
        let Some(coll) = self.existing_collection().await? else {
            return Ok(None);
        };
        let key = encode_record_key(self.namespace(), coll, id)?;

        match self.db.storage.get(&key).await? {
            Some(item_bytes) => {
                let item: C = decode_serde::<C>(&item_bytes)
                    .map_err(|e| StorageError::Deserialization(e.to_string()))?
                    .0;
                Ok(Some(item))
            }
            None => Ok(None),
        }
    }

    pub fn watch(&self) -> broadcast::Receiver<ChangeEvent<C>> {
        self.ensure_event_sender().subscribe()
    }

    /// Every record of this collection whose stored key continues with `prefix` after the
    /// collection prefix. The stored key's tail is the record's id as
    /// [`encode_id`](crate::keys::encode_id) writes it (memcomparable), so `prefix` applies to
    /// those encoded id bytes; `b""` yields the whole collection.
    pub async fn scan_prefix(&self, prefix: &[u8]) -> Result<Vec<C>, DbError> {
        let Some(coll) = self.existing_collection().await? else {
            return Ok(Vec::new());
        };
        let mut key_prefix = collection_prefix(self.namespace(), coll);
        key_prefix.extend_from_slice(prefix);
        let rows = self.db.storage.scan_prefix(&key_prefix).await?;
        let mut out = Vec::with_capacity(rows.len());
        for (_k, v) in rows {
            let (item, _): (C, _) =
                decode_serde(&v).map_err(|e| StorageError::Deserialization(e.to_string()))?;
            out.push(item);
        }
        Ok(out)
    }

    /// Every record whose id is in `[start_id, end_id)`, in id order. The id encoding is
    /// order-preserving ([`crate::keys`]), so the stored keys of the two bounds delimit
    /// exactly that id range.
    pub async fn scan_range_by_id_bytes(
        &self,
        start_id: &C::Id,
        end_id: &C::Id,
    ) -> Result<Vec<C>, DbError> {
        let Some(coll) = self.existing_collection().await? else {
            return Ok(Vec::new());
        };
        let start_key = encode_record_key(self.namespace(), coll, start_id)?;
        let end_key = encode_record_key(self.namespace(), coll, end_id)?;
        let rows = self.db.storage.scan_range(&start_key, &end_key).await?;
        let mut out = Vec::with_capacity(rows.len());
        for (_k, v) in rows {
            let (item, _): (C, _) =
                decode_serde(&v).map_err(|e| StorageError::Deserialization(e.to_string()))?;
            out.push(item);
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[tokio::test]
    async fn only_indexable_default_namespace_writes_need_index_admission() {
        // Record name lookups after resolution. Admission needs the persisted
        // name, but ordinary bincode and namespaced writes already have an ID.
        static LOOKUPS: AtomicUsize = AtomicUsize::new(0);
        #[derive(Debug, Clone, Serialize, serde::Deserialize)]
        struct Record(u64);
        impl Collection for Record {
            type Id = u64;

            fn id(&self) -> &Self::Id {
                &self.0
            }

            fn persisted_name() -> std::borrow::Cow<'static, str> {
                LOOKUPS.fetch_add(1, Ordering::Relaxed);
                "record".into()
            }
        }

        for namespace in ["", "other"] {
            let db = PrkDb::builder()
                .with_storage(crate::storage::InMemoryAdapter::new())
                .with_namespace(namespace)
                .build()
                .unwrap();
            let handle = CollectionHandle::<Record>::new(db);
            for indexable in [false, true] {
                let coll = Resolved {
                    id: CollectionId(1),
                    indexable,
                };
                let mut written = false;
                LOOKUPS.store(0, Ordering::Relaxed);
                handle
                    .unless_indexed(coll, 1, async {
                        written = true;
                        Ok(())
                    })
                    .await
                    .unwrap();
                assert!(written);
                assert_eq!(
                    LOOKUPS.load(Ordering::Relaxed) > 0,
                    indexable && namespace.is_empty(),
                    "namespace={namespace:?}, indexable={indexable}"
                );
            }
        }
    }
}
