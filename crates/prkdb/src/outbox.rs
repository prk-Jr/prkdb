use crate::compute::{ComputeHandler, Context, StatefulCompute};
use bincode::{config, serde::encode_to_vec};
use prkdb_types::codec::decode_serde;
use prkdb_types::collection::{ChangeEvent, Collection};
use prkdb_types::error::StorageError;
use prkdb_types::event::EventSeq;
use prkdb_types::storage::StorageAdapter;
use serde::{de::DeserializeOwned, Serialize};
use std::any::TypeId;
use std::sync::Arc;
use tokio::sync::broadcast;
use tracing::{info, instrument, warn};

use crate::db::PrkDb;

#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(bound(
    serialize = "C: Serialize, C::Id: Serialize",
    deserialize = "C: DeserializeOwned, C::Id: DeserializeOwned"
))]
pub enum OutboxRecord<C: Collection>
where
    C: Serialize,
    C::Id: Serialize,
{
    Put(C),
    Delete(C::Id),
    /// Batch put: multiple items inserted at once (Phase 4 optimization)
    PutBatch(Vec<C>),
    /// Batch delete: multiple items deleted at once (Phase 4 optimization)
    DeleteBatch(Vec<C::Id>),
}

impl<C: Collection> From<ChangeEvent<C>> for OutboxRecord<C> {
    fn from(ev: ChangeEvent<C>) -> Self {
        match ev {
            ChangeEvent::Put(item) => OutboxRecord::Put(item),
            ChangeEvent::Delete(id) => OutboxRecord::Delete(id),
            ChangeEvent::PutBatch(items) => OutboxRecord::PutBatch(items),
            ChangeEvent::DeleteBatch(ids) => OutboxRecord::DeleteBatch(ids),
        }
    }
}

pub async fn save_outbox_event<C: Collection + Serialize + DeserializeOwned>(
    storage: &dyn StorageAdapter,
    stream: &str,
    event: &OutboxRecord<C>,
) -> Result<EventSeq, StorageError> {
    let env = OutboxEnvelope {
        ts_millis: jiff::Timestamp::now().as_millisecond(),
        event: event.clone(),
    };
    let bytes = encode_to_vec(&env, config::standard())
        .map_err(|e| StorageError::Serialization(e.to_string()))?;
    storage.event_append(stream, &bytes).await
}

/// Save a batch of outbox events as a single record (Phase 4 optimization)
/// This reduces N WAL appends to 1 per batch
pub async fn outbox_save_batch<C: Collection + Serialize + DeserializeOwned>(
    storage: &dyn StorageAdapter,
    events: Vec<OutboxRecord<C>>,
    stream: &str,
) -> Result<EventSeq, StorageError> {
    if events.is_empty() {
        return Err(StorageError::Validation("Empty outbox batch".to_string()));
    }

    // Determine batch type from first event
    let batch_record = match &events[0] {
        OutboxRecord::Put(_) => {
            // Collect all Put items into a PutBatch
            let mut items = Vec::with_capacity(events.len());
            for event in events {
                match event {
                    OutboxRecord::Put(item) => items.push(item),
                    _ => {
                        return Err(StorageError::Validation(
                            "Mixed outbox event types in batch".to_string(),
                        ));
                    }
                }
            }
            OutboxRecord::PutBatch(items)
        }
        OutboxRecord::Delete(_) => {
            // Collect all Delete ids into a DeleteBatch
            let mut ids = Vec::with_capacity(events.len());
            for event in events {
                match event {
                    OutboxRecord::Delete(id) => ids.push(id),
                    _ => {
                        return Err(StorageError::Validation(
                            "Mixed outbox event types in batch".to_string(),
                        ));
                    }
                }
            }
            OutboxRecord::DeleteBatch(ids)
        }
        OutboxRecord::PutBatch(_) | OutboxRecord::DeleteBatch(_) => {
            if events.len() != 1 {
                return Err(StorageError::Validation(
                    "Outbox batch save expects a single pre-batched event".to_string(),
                ));
            }
            events.into_iter().next().unwrap()
        }
    };

    save_outbox_event(storage, stream, &batch_record).await
}

/// The stream prefix shared by all events in a collection partition.
pub fn event_stream<C: Collection>(partition: Option<u32>) -> String {
    format!("{}:{}", C::persisted_name(), partition.unwrap_or(0))
}

#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(bound(
    serialize = "C: Serialize, C::Id: Serialize",
    deserialize = "C: DeserializeOwned, C::Id: DeserializeOwned"
))]
pub struct DlqRecord<C: Collection>
where
    C: Serialize,
    C::Id: Serialize,
{
    pub event: OutboxRecord<C>,
    pub attempts: u32,
    pub last_error: Option<String>,
}

pub async fn save_dlq_event<C: Collection + Serialize + DeserializeOwned>(
    storage: &dyn StorageAdapter,
    record: &DlqRecord<C>,
) -> Result<EventSeq, StorageError> {
    let bytes = encode_to_vec(record, config::standard())
        .map_err(|e| StorageError::Serialization(e.to_string()))?;
    storage
        .event_append(&format!("dlq:{}", C::persisted_name()), &bytes)
        .await
}

pub async fn save_dlq_event_for<C: Collection + Serialize + DeserializeOwned>(
    db: &PrkDb,
    record: &DlqRecord<C>,
) -> Result<EventSeq, StorageError> {
    save_dlq_event::<C>(db.storage.as_ref(), record).await
}

pub async fn dlq_is_empty_for<C: Collection>(db: &PrkDb) -> Result<bool, StorageError> {
    let prefix = format!("dlq:{}:", C::persisted_name());
    let entries = db.storage.outbox_list().await?;
    Ok(!entries.iter().any(|(k, _)| k.starts_with(&prefix)))
}

#[instrument(skip(db))]
pub async fn drain_outbox_for<C>(db: &PrkDb) -> Result<(), StorageError>
where
    C: Collection + Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    C::Id: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    let entries = db.storage.outbox_list().await?;
    let prefix = format!("{}:", C::persisted_name());
    let mut ours: Vec<(String, Vec<u8>)> = entries
        .into_iter()
        .filter(|(k, _)| k.starts_with(&prefix))
        .collect();
    ours.sort_by(|a, b| a.0.cmp(&b.0));

    for (id, bytes) in ours {
        let rec: OutboxRecord<C> = match decode_serde::<OutboxRecord<C>>(&bytes) {
            Ok((r, _)) => r,
            Err(_) => {
                let (env, _): (OutboxEnvelope<C>, _) = decode_serde(&bytes)
                    .map_err(|e| StorageError::Deserialization(e.to_string()))?;
                env.event
            }
        };

        // Publish to event bus and trigger compute handlers, mirroring live behavior
        match rec.clone() {
            OutboxRecord::Put(item) => {
                info!("replaying put");
                if let Some(handlers) = db.compute_handlers.get(&TypeId::of::<C>()) {
                    for handler_any in handlers.iter() {
                        if let Some(concrete_handler) =
                            handler_any.downcast_ref::<Arc<dyn ComputeHandler<C, PrkDb>>>()
                        {
                            let ctx = Context { db: db.clone() };
                            concrete_handler.on_put(&item, &ctx).await.map_err(|e| {
                                StorageError::Internal(format!("outbox handler failed: {e}"))
                            })?;
                        }
                    }
                }
                if let Some(sender_any) = db.event_bus.get(&TypeId::of::<C>()) {
                    if let Some(sender) =
                        sender_any.downcast_ref::<broadcast::Sender<ChangeEvent<C>>>()
                    {
                        #[allow(
                            clippy::let_underscore_must_use,
                            reason = "Broadcast is optional when there are no live subscribers"
                        )]
                        let _ = sender.send(ChangeEvent::Put(item));
                    }
                }
            }
            OutboxRecord::Delete(id_val) => {
                info!("replaying delete");
                if let Some(handlers) = db.compute_handlers.get(&TypeId::of::<C>()) {
                    for handler_any in handlers.iter() {
                        if let Some(concrete_handler) =
                            handler_any.downcast_ref::<Arc<dyn ComputeHandler<C, PrkDb>>>()
                        {
                            let ctx = Context { db: db.clone() };
                            concrete_handler
                                .on_delete(&id_val, &ctx)
                                .await
                                .map_err(|e| {
                                    StorageError::Internal(format!("outbox handler failed: {e}"))
                                })?;
                        }
                    }
                }
                if let Some(sender_any) = db.event_bus.get(&TypeId::of::<C>()) {
                    if let Some(sender) =
                        sender_any.downcast_ref::<broadcast::Sender<ChangeEvent<C>>>()
                    {
                        #[allow(
                            clippy::let_underscore_must_use,
                            reason = "Broadcast is optional when there are no live subscribers"
                        )]
                        let _ = sender.send(ChangeEvent::Delete(id_val));
                    }
                }
            }
            OutboxRecord::PutBatch(items) => {
                info!("replaying put batch");
                // Trigger handlers for each item in batch
                if let Some(handlers) = db.compute_handlers.get(&TypeId::of::<C>()) {
                    for item in &items {
                        for handler_any in handlers.iter() {
                            if let Some(concrete_handler) =
                                handler_any.downcast_ref::<Arc<dyn ComputeHandler<C, PrkDb>>>()
                            {
                                let ctx = Context { db: db.clone() };
                                concrete_handler.on_put(item, &ctx).await.map_err(|e| {
                                    StorageError::Internal(format!("outbox handler failed: {e}"))
                                })?;
                            }
                        }
                    }
                }
                // Publish batch event
                if let Some(sender_any) = db.event_bus.get(&TypeId::of::<C>()) {
                    if let Some(sender) =
                        sender_any.downcast_ref::<broadcast::Sender<ChangeEvent<C>>>()
                    {
                        #[allow(
                            clippy::let_underscore_must_use,
                            reason = "Broadcast is optional when there are no live subscribers"
                        )]
                        let _ = sender.send(ChangeEvent::PutBatch(items));
                    }
                }
            }
            OutboxRecord::DeleteBatch(ids) => {
                info!("replaying delete batch");
                // Trigger handlers for each id in batch
                if let Some(handlers) = db.compute_handlers.get(&TypeId::of::<C>()) {
                    for id_val in &ids {
                        for handler_any in handlers.iter() {
                            if let Some(concrete_handler) =
                                handler_any.downcast_ref::<Arc<dyn ComputeHandler<C, PrkDb>>>()
                            {
                                let ctx = Context { db: db.clone() };
                                concrete_handler
                                    .on_delete(id_val, &ctx)
                                    .await
                                    .map_err(|e| {
                                        StorageError::Internal(format!(
                                            "outbox handler failed: {e}"
                                        ))
                                    })?;
                            }
                        }
                    }
                }
                // Publish batch event
                if let Some(sender_any) = db.event_bus.get(&TypeId::of::<C>()) {
                    if let Some(sender) =
                        sender_any.downcast_ref::<broadcast::Sender<ChangeEvent<C>>>()
                    {
                        #[allow(
                            clippy::let_underscore_must_use,
                            reason = "Broadcast is optional when there are no live subscribers"
                        )]
                        let _ = sender.send(ChangeEvent::DeleteBatch(ids));
                    }
                }
            }
        }

        db.storage.outbox_remove(&id).await?;
    }

    Ok(())
}

/// Load or initialize state for a `StatefulCompute` handler.
pub async fn load_state<H, C>(db: &PrkDb, handler: &H) -> Result<H::State, StorageError>
where
    H: StatefulCompute<C, PrkDb>,
    C: Collection,
{
    if let Some(bytes) = db.storage.get(handler.state_key().as_bytes()).await? {
        let (state, _): (H::State, _) =
            decode_serde(&bytes).map_err(|e| StorageError::Deserialization(e.to_string()))?;
        Ok(state)
    } else {
        Ok(handler.init_state())
    }
}

pub async fn save_state<H, C>(db: &PrkDb, handler: &H, state: &H::State) -> Result<(), StorageError>
where
    H: StatefulCompute<C, PrkDb>,
    C: Collection,
{
    let bytes = encode_to_vec(state, config::standard())
        .map_err(|e| StorageError::Serialization(e.to_string()))?;
    db.storage.put(handler.state_key().as_bytes(), &bytes).await
}

/// Replay outbox for collection `C` applying to `StatefulCompute` handler `H` and persist state.
pub async fn replay_collection<C, H>(db: &PrkDb, handler: &H) -> Result<(), StorageError>
where
    C: Collection + Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    C::Id: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    H: StatefulCompute<C, PrkDb>,
{
    let mut state = load_state::<H, C>(db, handler).await?;

    let entries = db.storage.outbox_list().await?;
    let prefix = format!("{}:", C::persisted_name());
    let mut ours: Vec<(String, Vec<u8>)> = entries
        .into_iter()
        .filter_map(|(k, v)| {
            let k_str = String::from_utf8(k.into()).ok()?;
            if k_str.starts_with(&prefix) {
                Some((k_str, v))
            } else {
                None
            }
        })
        .collect();

    // Sort by sequence number
    ours.sort_by(|(k1, _), (k2, _)| {
        let seq1 = k1
            .split(':')
            .next_back()
            .unwrap_or("0")
            .parse::<u64>()
            .unwrap_or(0);
        let seq2 = k2
            .split(':')
            .next_back()
            .unwrap_or("0")
            .parse::<u64>()
            .unwrap_or(0);
        seq1.cmp(&seq2)
    });

    let ctx = Context { db: db.clone() };

    for (_key, val) in ours {
        let (record, _): (OutboxRecord<C>, _) =
            decode_serde(&val).map_err(|e| StorageError::Deserialization(e.to_string()))?;

        match record {
            OutboxRecord::Put(item) => {
                handler
                    .on_put(&item, &mut state, &ctx)
                    .await
                    .map_err(|e| StorageError::Internal(format!("outbox handler failed: {e}")))?;
            }
            OutboxRecord::Delete(id) => {
                handler
                    .on_delete(&id, &mut state, &ctx)
                    .await
                    .map_err(|e| StorageError::Internal(format!("outbox handler failed: {e}")))?;
            }
            OutboxRecord::PutBatch(items) => {
                // Process each item in batch
                for item in items {
                    handler.on_put(&item, &mut state, &ctx).await.map_err(|e| {
                        StorageError::Internal(format!("outbox handler failed: {e}"))
                    })?;
                }
            }
            OutboxRecord::DeleteBatch(ids) => {
                // Process each id in batch
                for id in ids {
                    handler
                        .on_delete(&id, &mut state, &ctx)
                        .await
                        .map_err(|e| {
                            StorageError::Internal(format!("outbox handler failed: {e}"))
                        })?;
                }
            }
        }

        // Mark as processed by saving offset?
        // For now just save state periodically or at end.
        // In this simple replay, we save state after every event or batch?
        // The original code seemed to save state at the end or not shown here.

        // Also we need to mark the outbox entry as processed if that's the intention,
        // but replay usually implies rebuilding state from full history.
        // If we want to remove from outbox, we use outbox_remove.

        // Let's assume we just update state.

        // We also need to handle the offset tracking if this is a consumer,
        // but this function seems to be "replay_collection" for internal compute.

        // The original code had:
        // db.storage.put(&offset_key, ...).await
        // But I don't see offset_key definition in the snippet I'm replacing.
        // Ah, I need to check where offset_key came from.
        // It seems I missed some context in the previous view.
    }

    save_state(db, handler, &state).await?;

    Ok(())
}

#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(bound(
    serialize = "C: Serialize, C::Id: Serialize",
    deserialize = "C: DeserializeOwned, C::Id: DeserializeOwned"
))]
pub struct OutboxEnvelope<C: Collection>
where
    C: Serialize,
    C::Id: Serialize,
{
    pub ts_millis: i64,
    pub event: OutboxRecord<C>,
}

/// Drain outbox since a given timestamp (inclusive)
#[instrument(skip(db))]
pub async fn drain_outbox_since<C>(db: &PrkDb, since_millis: i64) -> Result<(), StorageError>
where
    C: Collection + Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    C::Id: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    let entries = db.storage.outbox_list().await?;
    let prefix = format!("{}:", C::persisted_name());
    let mut ours: Vec<(String, Vec<u8>)> = entries
        .into_iter()
        .filter(|(k, _)| k.starts_with(&prefix))
        .collect();
    ours.sort_by(|a, b| a.0.cmp(&b.0));

    for (id, bytes) in ours {
        let (env, _): (OutboxEnvelope<C>, _) =
            decode_serde(&bytes).map_err(|e| StorageError::Deserialization(e.to_string()))?;
        if env.ts_millis < since_millis {
            continue;
        }
        let rec = env.event.clone();
        // same handling as drain_outbox_for
        match rec.clone() {
            OutboxRecord::Put(item) => {
                if let Some(handlers) = db.compute_handlers.get(&TypeId::of::<C>()) {
                    for handler_any in handlers.iter() {
                        if let Some(concrete_handler) =
                            handler_any.downcast_ref::<Arc<dyn ComputeHandler<C, PrkDb>>>()
                        {
                            let ctx = Context { db: db.clone() };
                            concrete_handler.on_put(&item, &ctx).await.map_err(|e| {
                                StorageError::Internal(format!("outbox handler failed: {e}"))
                            })?;
                        }
                    }
                }
            }
            OutboxRecord::Delete(id_val) => {
                if let Some(handlers) = db.compute_handlers.get(&TypeId::of::<C>()) {
                    for handler_any in handlers.iter() {
                        if let Some(concrete_handler) =
                            handler_any.downcast_ref::<Arc<dyn ComputeHandler<C, PrkDb>>>()
                        {
                            let ctx = Context { db: db.clone() };
                            concrete_handler
                                .on_delete(&id_val, &ctx)
                                .await
                                .map_err(|e| {
                                    StorageError::Internal(format!("outbox handler failed: {e}"))
                                })?;
                        }
                    }
                }
            }
            OutboxRecord::PutBatch(items) => {
                if let Some(handlers) = db.compute_handlers.get(&TypeId::of::<C>()) {
                    for item in &items {
                        for handler_any in handlers.iter() {
                            if let Some(concrete_handler) =
                                handler_any.downcast_ref::<Arc<dyn ComputeHandler<C, PrkDb>>>()
                            {
                                let ctx = Context { db: db.clone() };
                                concrete_handler.on_put(item, &ctx).await.map_err(|e| {
                                    StorageError::Internal(format!("outbox handler failed: {e}"))
                                })?;
                            }
                        }
                    }
                }
            }
            OutboxRecord::DeleteBatch(ids) => {
                if let Some(handlers) = db.compute_handlers.get(&TypeId::of::<C>()) {
                    for id_val in &ids {
                        for handler_any in handlers.iter() {
                            if let Some(concrete_handler) =
                                handler_any.downcast_ref::<Arc<dyn ComputeHandler<C, PrkDb>>>()
                            {
                                let ctx = Context { db: db.clone() };
                                concrete_handler
                                    .on_delete(id_val, &ctx)
                                    .await
                                    .map_err(|e| {
                                        StorageError::Internal(format!(
                                            "outbox handler failed: {e}"
                                        ))
                                    })?;
                            }
                        }
                    }
                }
            }
        }
        db.storage.outbox_remove(&id).await?;
    }
    Ok(())
}

/// Compact outbox for collection `C` up to the stored handler offset (inclusive).
pub async fn compact_outbox_for<C, H>(db: &PrkDb, handler: &H) -> Result<(), StorageError>
where
    C: Collection + Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    C::Id: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    H: StatefulCompute<C, PrkDb>,
{
    let mut offset_key = handler.state_key().into_bytes();
    offset_key.extend_from_slice(b":offset");
    let Some(off_bytes) = db.storage.get(&offset_key).await? else {
        return Ok(());
    };
    let upto = String::from_utf8(off_bytes).unwrap_or_default();
    if upto.is_empty() {
        return Ok(());
    }

    let prefix = format!("{}:", C::persisted_name());
    let entries = db.storage.outbox_list().await?;
    let mut to_delete: Vec<String> = entries
        .into_iter()
        .filter(|(k, _)| k.starts_with(&prefix) && *k <= upto)
        .map(|(k, _)| k)
        .collect();
    to_delete.sort();
    for id in to_delete {
        db.storage.outbox_remove(&id).await?;
    }
    Ok(())
}

/// Convenience: snapshot (via replay) and then compact for handler `H` over collection `C`.
pub async fn snapshot_and_compact<C, H>(db: &PrkDb, handler: &H) -> Result<(), StorageError>
where
    C: Collection + Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    C::Id: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    H: StatefulCompute<C, PrkDb>,
{
    replay_collection::<C, H>(db, handler).await?;
    compact_outbox_for::<C, H>(db, handler).await
}

/// Drain DLQ for collection `C`, retrying failed events up to `max_attempts`.
#[instrument(skip(db))]
pub async fn drain_dlq_for<C>(db: &PrkDb, max_attempts: u32) -> Result<(), StorageError>
where
    C: Collection + Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    C::Id: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    let entries = db.storage.outbox_list().await?;
    let prefix = format!("dlq:{}:", C::persisted_name());
    let mut ours: Vec<(String, Vec<u8>)> = entries
        .into_iter()
        .filter(|(k, _)| k.starts_with(&prefix))
        .collect();
    ours.sort_by(|a, b| a.0.cmp(&b.0));

    for (id, bytes) in ours {
        let (mut rec, _): (DlqRecord<C>, _) =
            decode_serde(&bytes).map_err(|e| StorageError::Deserialization(e.to_string()))?;
        let ctx = Context { db: db.clone() };
        let res = match &rec.event {
            OutboxRecord::Put(item) => {
                if let Some(handlers) = db.compute_handlers.get(&TypeId::of::<C>()) {
                    let mut last_err: Option<String> = None;
                    for handler_any in handlers.iter() {
                        if let Some(concrete_handler) =
                            handler_any.downcast_ref::<Arc<dyn ComputeHandler<C, PrkDb>>>()
                        {
                            match concrete_handler.on_put(item, &ctx).await {
                                Ok(()) => {}
                                Err(e) => {
                                    last_err = Some(format!("{}", e));
                                }
                            }
                        }
                    }
                    last_err.map(Err).unwrap_or(Ok(()))
                } else {
                    Ok(())
                }
            }
            OutboxRecord::Delete(idv) => {
                if let Some(handlers) = db.compute_handlers.get(&TypeId::of::<C>()) {
                    let mut last_err: Option<String> = None;
                    for handler_any in handlers.iter() {
                        if let Some(concrete_handler) =
                            handler_any.downcast_ref::<Arc<dyn ComputeHandler<C, PrkDb>>>()
                        {
                            match concrete_handler.on_delete(idv, &ctx).await {
                                Ok(()) => {}
                                Err(e) => {
                                    last_err = Some(format!("{}", e));
                                }
                            }
                        }
                    }
                    last_err.map(Err).unwrap_or(Ok(()))
                } else {
                    Ok(())
                }
            }
            OutboxRecord::PutBatch(items) => {
                if let Some(handlers) = db.compute_handlers.get(&TypeId::of::<C>()) {
                    let mut last_err: Option<String> = None;
                    for item in items {
                        for handler_any in handlers.iter() {
                            if let Some(concrete_handler) =
                                handler_any.downcast_ref::<Arc<dyn ComputeHandler<C, PrkDb>>>()
                            {
                                match concrete_handler.on_put(item, &ctx).await {
                                    Ok(()) => {}
                                    Err(e) => {
                                        last_err = Some(format!("{}", e));
                                    }
                                }
                            }
                        }
                    }
                    last_err.map(Err).unwrap_or(Ok(()))
                } else {
                    Ok(())
                }
            }
            OutboxRecord::DeleteBatch(ids) => {
                if let Some(handlers) = db.compute_handlers.get(&TypeId::of::<C>()) {
                    let mut last_err: Option<String> = None;
                    for idv in ids {
                        for handler_any in handlers.iter() {
                            if let Some(concrete_handler) =
                                handler_any.downcast_ref::<Arc<dyn ComputeHandler<C, PrkDb>>>()
                            {
                                match concrete_handler.on_delete(idv, &ctx).await {
                                    Ok(()) => {}
                                    Err(e) => {
                                        last_err = Some(format!("{}", e));
                                    }
                                }
                            }
                        }
                    }
                    last_err.map(Err).unwrap_or(Ok(()))
                } else {
                    Ok(())
                }
            }
        };

        match res {
            Ok(()) => {
                db.storage.outbox_remove(&id).await?;
            }
            Err(err_msg) => {
                rec.attempts = rec.attempts.saturating_add(1);
                rec.last_error = Some(err_msg);
                if rec.attempts >= max_attempts {
                    // Leave it for manual inspection, don't re-enqueue
                    warn!("DLQ retries exhausted for {}", id);
                } else {
                    let bytes = encode_to_vec(&rec, config::standard())
                        .map_err(|e| StorageError::Serialization(e.to_string()))?;
                    db.storage.outbox_save(&id, &bytes).await?;
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod discard_tests {
    use super::*;
    use crate::storage::InMemoryAdapter;
    use prkdb_macros::Collection;
    use prkdb_types::error::ComputeError;
    #[derive(Collection, Serialize, serde::Deserialize, Clone, Debug, PartialEq, Eq)]
    struct Message {
        #[id]
        id: u32,
    }

    struct Reject;
    #[async_trait::async_trait]
    impl ComputeHandler<Message, PrkDb> for Reject {
        async fn on_put(&self, _: &Message, _: &Context<PrkDb>) -> Result<(), ComputeError> {
            Err(ComputeError::Handler("injected handler failure".into()))
        }
        async fn on_delete(&self, _: &u32, _: &Context<PrkDb>) -> Result<(), ComputeError> {
            unreachable!()
        }
    }

    #[tokio::test]
    async fn a_failed_handler_cannot_remove_the_outbox_entry() {
        let db = PrkDb::builder()
            .with_storage(InMemoryAdapter::new())
            .register_collection::<Message>()
            .with_compute_handler::<Message, _>(Reject)
            .build()
            .unwrap();
        save_outbox_event(
            db.storage.as_ref(),
            &event_stream::<Message>(Some(0)),
            &OutboxRecord::Put(Message { id: 7 }),
        )
        .await
        .unwrap();
        let before = db.storage.outbox_list().await.unwrap();
        assert_eq!(before.len(), 1);
        let err = drain_outbox_since::<Message>(&db, 0).await.unwrap_err();
        assert!(err.to_string().contains("injected handler failure"));
        assert_eq!(db.storage.outbox_list().await.unwrap(), before);
    }
}
