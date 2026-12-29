//! In-memory storage adapter.
//!
//! This is the default backend when [`PrkDbBuilder`](crate::builder::PrkDbBuilder) is given no
//! data directory, and the one most integration tests use. Nothing here is persisted — the map
//! lives for the process lifetime only.
//!
//! Previously `storage_old_inmemory.rs`. The "old" was a leftover from splitting `storage.rs`
//! into the `storage/` directory, not a statement about the module's status.

use dashmap::DashMap;
use prkdb_types::error::StorageError;
use prkdb_types::event::EventSeq;
use prkdb_types::storage::{DistinctPrefixes, StorageAdapter};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tokio::sync::RwLock;

/// Simple in-memory async StorageAdapter. Great for tests and examples.
///
/// Not meant for production persistence, but supports outbox APIs for feature parity.
#[derive(Clone, Debug)]
pub struct InMemoryAdapter {
    inner: Arc<RwLock<DashMap<Vec<u8>, Vec<u8>>>>,
    outbox: Arc<RwLock<DashMap<String, Vec<u8>>>>,
    next_event: Arc<AtomicU64>,
    /// Collection-id allocation lock, shared by every catalog over this map (clones
    /// included: they share the map).
    allocation: Arc<tokio::sync::Mutex<()>>,
}

impl InMemoryAdapter {
    // Assign under the outbox lock so a consumer can never see a later id first.
    fn append_locked(
        &self,
        outbox: &DashMap<String, Vec<u8>>,
        stream: &str,
        payload: &[u8],
    ) -> Result<EventSeq, StorageError> {
        let raw = self
            .next_event
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
            .map_err(|_| StorageError::Validation("event sequence exhausted".into()))?;
        let seq = EventSeq::from_raw(raw);
        outbox.insert(format!("{stream}:{seq}"), payload.to_vec());
        Ok(seq)
    }

    pub fn new() -> Self {
        Self {
            inner: Arc::new(RwLock::new(DashMap::new())),
            outbox: Arc::new(RwLock::new(DashMap::new())),
            next_event: Arc::new(AtomicU64::new(1)),
            allocation: Arc::new(tokio::sync::Mutex::new(())),
        }
    }
}

impl Default for InMemoryAdapter {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait::async_trait]
impl StorageAdapter for InMemoryAdapter {
    fn allocation_lock(&self) -> Option<Arc<tokio::sync::Mutex<()>>> {
        Some(self.allocation.clone())
    }

    async fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, StorageError> {
        let m = self.inner.read().await;
        Ok(m.get(key).map(|v| v.value().clone()))
    }

    async fn put(&self, key: &[u8], value: &[u8]) -> Result<(), StorageError> {
        let m = self.inner.write().await;
        m.insert(key.to_vec(), value.to_vec());
        Ok(())
    }

    async fn delete(&self, key: &[u8]) -> Result<(), StorageError> {
        let m = self.inner.write().await;
        m.remove(key);
        Ok(())
    }

    async fn event_append(&self, stream: &str, payload: &[u8]) -> Result<EventSeq, StorageError> {
        let outbox = self.outbox.write().await;
        self.append_locked(&outbox, stream, payload)
    }

    async fn put_with_event(
        &self,
        key: &[u8],
        value: &[u8],
        stream: &str,
        payload: &[u8],
    ) -> Result<EventSeq, StorageError> {
        let kv = self.inner.write().await;
        let outbox = self.outbox.write().await;
        let seq = self.append_locked(&outbox, stream, payload)?;
        kv.insert(key.to_vec(), value.to_vec());
        Ok(seq)
    }

    async fn delete_with_event(
        &self,
        key: &[u8],
        stream: &str,
        payload: &[u8],
    ) -> Result<EventSeq, StorageError> {
        let kv = self.inner.write().await;
        let outbox = self.outbox.write().await;
        let seq = self.append_locked(&outbox, stream, payload)?;
        kv.remove(key);
        Ok(seq)
    }

    async fn outbox_save(&self, id: &str, payload: &[u8]) -> Result<(), StorageError> {
        let o = self.outbox.write().await;
        o.insert(id.to_string(), payload.to_vec());
        Ok(())
    }

    async fn outbox_list(&self) -> Result<Vec<(String, Vec<u8>)>, StorageError> {
        let o = self.outbox.read().await;
        Ok(o.iter()
            .map(|entry| (entry.key().clone(), entry.value().clone()))
            .collect())
    }

    async fn outbox_remove(&self, id: &str) -> Result<(), StorageError> {
        let o = self.outbox.write().await;
        o.remove(id);
        Ok(())
    }

    async fn put_with_outbox(
        &self,
        key: &[u8],
        value: &[u8],
        outbox_id: &str,
        outbox_payload: &[u8],
    ) -> Result<(), StorageError> {
        // Best-effort atomicity under a single write lock
        let m = self.inner.write().await;
        let o = self.outbox.write().await;
        m.insert(key.to_vec(), value.to_vec());
        o.insert(outbox_id.to_string(), outbox_payload.to_vec());
        Ok(())
    }

    async fn delete_with_outbox(
        &self,
        key: &[u8],
        outbox_id: &str,
        outbox_payload: &[u8],
    ) -> Result<(), StorageError> {
        let m = self.inner.write().await;
        let o = self.outbox.write().await;
        m.remove(key);
        o.insert(outbox_id.to_string(), outbox_payload.to_vec());
        Ok(())
    }

    async fn scan_prefix(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>, StorageError> {
        let m = self.inner.read().await;
        let mut res = Vec::new();
        for entry in m.iter() {
            if entry.key().starts_with(prefix) {
                res.push((entry.key().clone(), entry.value().clone()));
            }
        }
        res.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(res)
    }

    async fn count_prefix(&self, prefix: &[u8]) -> Result<usize, StorageError> {
        let m = self.inner.read().await;
        Ok(m.iter()
            .filter(|entry| entry.key().starts_with(prefix))
            .count())
    }

    async fn distinct_prefixes(
        &self,
        prefix: &[u8],
        len: usize,
    ) -> Result<Vec<Vec<u8>>, StorageError> {
        let mut found = DistinctPrefixes::new(prefix, len);
        for entry in self.inner.read().await.iter() {
            found.see(entry.key());
        }
        Ok(found.into_sorted())
    }

    async fn scan_range(
        &self,
        start: &[u8],
        end: &[u8],
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, StorageError> {
        let m = self.inner.read().await;
        let mut res = Vec::new();
        for entry in m.iter() {
            if entry.key().as_slice() >= start && entry.key().as_slice() < end {
                res.push((entry.key().clone(), entry.value().clone()));
            }
        }
        res.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(res)
    }

    /// Optimized bulk put: acquire write lock once for all operations
    async fn put_many(&self, items: Vec<(Vec<u8>, Vec<u8>)>) -> Result<(), StorageError> {
        let m = self.inner.write().await;
        for (key, value) in items {
            m.insert(key, value);
        }
        Ok(())
    }

    /// Optimized bulk get: acquire read lock once for all operations
    async fn get_many(&self, keys: Vec<Vec<u8>>) -> Result<Vec<Option<Vec<u8>>>, StorageError> {
        let m = self.inner.read().await;
        let mut results = Vec::with_capacity(keys.len());
        for key in keys {
            results.push(m.get(&key).map(|v| v.value().clone()));
        }
        Ok(results)
    }

    /// Optimized bulk delete: acquire write lock once for all operations
    async fn delete_many(&self, keys: Vec<Vec<u8>>) -> Result<(), StorageError> {
        let m = self.inner.write().await;
        for key in keys {
            m.remove(&key);
        }
        Ok(())
    }

    /// One write lock covers the whole batch.
    fn atomic_batches(&self) -> bool {
        true
    }

    /// One lock for the whole batch, moving the owned buffers in. The default goes through
    /// `put`/`delete`, a second boxed future that copies the key and value again (an
    /// indexed insert spent about 2.6 times the old `put` here). Same order as the default:
    /// deletes, then puts.
    async fn submit_batch(
        &self,
        ops: Vec<prkdb_types::storage::WriteOp>,
    ) -> Result<prkdb_types::storage::WriteAck, StorageError> {
        use prkdb_types::storage::WriteOp;
        let m = self.inner.write().await;
        for op in &ops {
            if let WriteOp::Delete { key } = op {
                m.remove(key.as_ref());
            }
        }
        for op in ops {
            if let WriteOp::Put { key, value } = op {
                m.insert(Vec::from(key), Vec::from(value));
            }
        }
        Ok(prkdb_types::storage::WriteAck::Done)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cloned_writers_share_one_event_sequence() {
        let db = InMemoryAdapter::new();
        let mut writers = Vec::new();
        for i in 0..32u8 {
            let writer = db.clone();
            writers.push(tokio::spawn(async move {
                let seq = writer
                    .put_with_event(&[i], &[i], "s:0", &[i])
                    .await
                    .unwrap();
                (format!("s:0:{seq}"), vec![i])
            }));
        }
        let mut expected = Vec::new();
        for writer in writers {
            expected.push(writer.await.unwrap());
        }
        let mut actual = db.outbox_list().await.unwrap();
        expected.sort();
        actual.sort();
        assert_eq!(actual, expected);
        assert_eq!(db.event_append("other", b"e").await.unwrap().raw(), 33);
    }
}
