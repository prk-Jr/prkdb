use async_trait::async_trait;
use prkdb_types::error::StorageError;
use prkdb_types::event::EventSeq;
use prkdb_types::storage::{StorageAdapter, WriteAck, WriteOp};
use sled::transaction::{ConflictableTransactionError, Transactional};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

const DEFAULT_TREE: &str = "kv";
const OUTBOX_TREE: &str = "outbox";

/// Recursively copy a directory to another location
fn copy_dir_recursive(src: &Path, dst: &Path) -> std::io::Result<()> {
    if !dst.exists() {
        std::fs::create_dir_all(dst)?;
    }

    for entry in std::fs::read_dir(src)? {
        let entry = entry?;
        let ty = entry.file_type()?;

        if ty.is_dir() {
            copy_dir_recursive(&entry.path(), &dst.join(entry.file_name()))?;
        } else {
            std::fs::copy(entry.path(), dst.join(entry.file_name()))?;
        }
    }

    Ok(())
}

pub struct SledAdapter {
    db: sled::Db,
    kv: sled::Tree,
    outbox: sled::Tree,
    db_path: std::path::PathBuf,
    kv_ops_since_flush: AtomicU64,
    outbox_ops_since_flush: AtomicU64,
    flush_every: u64,
    // Serialize id allocation through publication across clones. Otherwise a
    // consumer could commit past a lower id still pending in another writer.
    event_writer: std::sync::Arc<tokio::sync::Mutex<()>>,
    /// Collection-id allocation lock (`StorageAdapter::allocation_lock`), created at open.
    allocation: std::sync::Arc<tokio::sync::Mutex<()>>,
}

impl Clone for SledAdapter {
    fn clone(&self) -> Self {
        Self {
            db: self.db.clone(),
            kv: self.kv.clone(),
            outbox: self.outbox.clone(),
            db_path: self.db_path.clone(),
            kv_ops_since_flush: AtomicU64::new(self.kv_ops_since_flush.load(Ordering::Relaxed)),
            outbox_ops_since_flush: AtomicU64::new(
                self.outbox_ops_since_flush.load(Ordering::Relaxed),
            ),
            flush_every: self.flush_every,
            event_writer: self.event_writer.clone(),
            allocation: self.allocation.clone(),
        }
    }
}

impl SledAdapter {
    pub fn open(path: impl AsRef<std::path::Path>) -> Result<Self, StorageError> {
        let db_path = path.as_ref().to_path_buf();
        let db = sled::open(&path).map_err(|e| StorageError::BackendError(e.to_string()))?;
        let kv = db
            .open_tree(DEFAULT_TREE)
            .map_err(|e| StorageError::BackendError(e.to_string()))?;
        let outbox = db
            .open_tree(OUTBOX_TREE)
            .map_err(|e| StorageError::BackendError(e.to_string()))?;
        Ok(Self {
            db,
            kv,
            outbox,
            db_path,
            kv_ops_since_flush: AtomicU64::new(0),
            outbox_ops_since_flush: AtomicU64::new(0),
            flush_every: 100,
            event_writer: std::sync::Arc::new(tokio::sync::Mutex::new(())),
            allocation: std::sync::Arc::new(tokio::sync::Mutex::new(())),
        })
    }

    fn next_event(&self) -> Result<EventSeq, StorageError> {
        self.db
            .generate_id()
            .map(EventSeq::from_raw)
            .map_err(|e| StorageError::BackendError(e.to_string()))
    }

    /// Counts `ops` applied operations, flushing every `flush_every` of them.
    fn count_kv_ops(&self, ops: u64) -> Result<(), StorageError> {
        if self.kv_ops_since_flush.fetch_add(ops, Ordering::Relaxed) + ops < self.flush_every {
            return Ok(());
        }
        self.kv
            .flush()
            .map_err(|e| StorageError::BackendError(e.to_string()))?;
        self.outbox
            .flush()
            .map_err(|e| StorageError::BackendError(e.to_string()))?;
        self.db
            .flush()
            .map_err(|e| StorageError::BackendError(e.to_string()))?;
        self.kv_ops_since_flush.store(0, Ordering::Relaxed);
        Ok(())
    }

    /// Export database to a backup file
    pub async fn backup_to_path(
        &self,
        backup_path: impl AsRef<std::path::Path>,
    ) -> Result<(), StorageError> {
        let backup_dir = backup_path.as_ref();

        if let Some(parent) = backup_dir.parent() {
            std::fs::create_dir_all(parent).map_err(|e| {
                StorageError::BackendError(format!("Failed to create backup directory: {}", e))
            })?;
        }

        // Flush database first to ensure all data is written
        self.db
            .flush()
            .map_err(|e| StorageError::BackendError(format!("Failed to flush database: {}", e)))?;

        // Copy the database files
        copy_dir_recursive(&self.db_path, backup_dir)
            .map_err(|e| StorageError::BackendError(format!("Backup copy failed: {}", e)))?;

        Ok(())
    }

    /// Trigger database compaction
    pub async fn compact(&self) -> Result<u64, StorageError> {
        // Flush all pending writes first
        self.db
            .flush()
            .map_err(|e| StorageError::BackendError(format!("Flush failed: {}", e)))?;

        // Get space info before compaction
        let before_size = self.db.size_on_disk().map_err(|e| {
            StorageError::BackendError(format!("Failed to get database size: {}", e))
        })?;

        // Trigger compaction by forcing a maintenance operation
        // Sled doesn't have explicit compaction, but we can force garbage collection
        self.kv
            .flush()
            .map_err(|e| StorageError::BackendError(format!("KV tree flush failed: {}", e)))?;
        self.outbox
            .flush()
            .map_err(|e| StorageError::BackendError(format!("Outbox tree flush failed: {}", e)))?;

        let after_size = self.db.size_on_disk().map_err(|e| {
            StorageError::BackendError(format!(
                "Failed to get database size after compaction: {}",
                e
            ))
        })?;

        Ok(before_size.saturating_sub(after_size))
    }

    /// Get database size information
    pub fn get_size_info(&self) -> Result<(u64, u64), StorageError> {
        let disk_size = self
            .db
            .size_on_disk()
            .map_err(|e| StorageError::BackendError(format!("Failed to get disk size: {}", e)))?;

        // Calculate logical size by counting entries (approximation)
        let mut logical_size = 0u64;
        for tree_name in self.db.tree_names() {
            if let Ok(tree) = self.db.open_tree(&tree_name) {
                logical_size += tree.len() as u64;
            }
        }

        Ok((disk_size, logical_size))
    }
}

#[async_trait]
impl StorageAdapter for SledAdapter {
    fn allocation_lock(&self) -> Option<std::sync::Arc<tokio::sync::Mutex<()>>> {
        Some(self.allocation.clone())
    }

    async fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, StorageError> {
        let res = self
            .kv
            .get(key)
            .map_err(|e| StorageError::BackendError(e.to_string()))?;
        Ok(res.map(|ivec| ivec.to_vec()))
    }

    async fn put(&self, key: &[u8], value: &[u8]) -> Result<(), StorageError> {
        self.kv
            .insert(key, value)
            .map_err(|e| StorageError::BackendError(e.to_string()))?;
        // Double-write to outbox to support streaming/subscription
        self.outbox
            .insert(key, value)
            .map_err(|e| StorageError::BackendError(e.to_string()))?;

        self.count_kv_ops(1)
    }

    async fn delete(&self, key: &[u8]) -> Result<(), StorageError> {
        self.kv
            .remove(key)
            .map_err(|e| StorageError::BackendError(e.to_string()))?;
        // Mirror put: remove from outbox too
        self.outbox
            .remove(key)
            .map_err(|e| StorageError::BackendError(e.to_string()))?;

        self.count_kv_ops(1)
    }

    fn atomic_batches(&self) -> bool {
        true
    }

    /// One sled transaction over the key-value tree and its outbox mirror. It never
    /// suspends, so it cannot be abandoned halfway either.
    async fn submit_batch(&self, ops: Vec<WriteOp>) -> Result<WriteAck, StorageError> {
        match ops.as_slice() {
            [] => return Ok(WriteAck::Done),
            [WriteOp::Put { key, value }] => {
                self.put(key, value).await?;
                return Ok(WriteAck::Done);
            }
            [WriteOp::Delete { key }] => {
                self.delete(key).await?;
                return Ok(WriteAck::Done);
            }
            _ => {}
        }
        // Deletes first, then puts, as the trait's default orders them.
        let deletes = ops.iter().filter_map(|op| match op {
            WriteOp::Delete { key } => Some(key),
            WriteOp::Put { .. } => None,
        });
        let puts = ops.iter().filter_map(|op| match op {
            WriteOp::Put { key, value } => Some((key, value)),
            WriteOp::Delete { .. } => None,
        });
        // sled runs the closure again after a conflict: it only touches the two trees.
        (&self.kv, &self.outbox)
            .transaction(|(kv, outbox)| {
                for key in deletes.clone() {
                    kv.remove(key.as_ref())?;
                    outbox.remove(key.as_ref())?;
                }
                for (key, value) in puts.clone() {
                    kv.insert(key.as_ref(), value.as_ref())?;
                    outbox.insert(key.as_ref(), value.as_ref())?;
                }
                Ok::<(), ConflictableTransactionError<std::convert::Infallible>>(())
            })
            .map_err(|e| StorageError::BackendError(e.to_string()))?;
        self.count_kv_ops(ops.len() as u64)?;
        Ok(WriteAck::Done)
    }

    async fn event_append(&self, stream: &str, payload: &[u8]) -> Result<EventSeq, StorageError> {
        let _writer = self.event_writer.lock().await;
        let seq = self.next_event()?;
        self.outbox_save(&format!("{stream}:{seq}"), payload)
            .await?;
        Ok(seq)
    }

    async fn put_with_event(
        &self,
        key: &[u8],
        value: &[u8],
        stream: &str,
        payload: &[u8],
    ) -> Result<EventSeq, StorageError> {
        let _writer = self.event_writer.lock().await;
        let seq = self.next_event()?;
        self.put_with_outbox(key, value, &format!("{stream}:{seq}"), payload)
            .await?;
        Ok(seq)
    }

    async fn delete_with_event(
        &self,
        key: &[u8],
        stream: &str,
        payload: &[u8],
    ) -> Result<EventSeq, StorageError> {
        let _writer = self.event_writer.lock().await;
        let seq = self.next_event()?;
        self.delete_with_outbox(key, &format!("{stream}:{seq}"), payload)
            .await?;
        Ok(seq)
    }

    async fn outbox_save(&self, id: &str, payload: &[u8]) -> Result<(), StorageError> {
        self.outbox
            .insert(id.as_bytes(), payload)
            .map_err(|e| StorageError::BackendError(e.to_string()))?;
        if self.outbox_ops_since_flush.fetch_add(1, Ordering::Relaxed) + 1 >= self.flush_every {
            self.outbox
                .flush()
                .map_err(|e| StorageError::BackendError(e.to_string()))?;
            self.db
                .flush()
                .map_err(|e| StorageError::BackendError(e.to_string()))?;
            self.outbox_ops_since_flush.store(0, Ordering::Relaxed);
        }
        Ok(())
    }

    async fn outbox_list(&self) -> Result<Vec<(String, Vec<u8>)>, StorageError> {
        let mut items = Vec::new();
        for res in self.outbox.iter() {
            let (k, v) = res.map_err(|e| StorageError::BackendError(e.to_string()))?;
            items.push((String::from_utf8_lossy(&k).to_string(), v.to_vec()));
        }
        Ok(items)
    }

    async fn outbox_remove(&self, id: &str) -> Result<(), StorageError> {
        self.outbox
            .remove(id.as_bytes())
            .map_err(|e| StorageError::BackendError(e.to_string()))?;
        if self.outbox_ops_since_flush.fetch_add(1, Ordering::Relaxed) + 1 >= self.flush_every {
            self.outbox
                .flush()
                .map_err(|e| StorageError::BackendError(e.to_string()))?;
            self.db
                .flush()
                .map_err(|e| StorageError::BackendError(e.to_string()))?;
            self.outbox_ops_since_flush.store(0, Ordering::Relaxed);
        }
        Ok(())
    }

    async fn put_with_outbox(
        &self,
        key: &[u8],
        value: &[u8],
        outbox_id: &str,
        outbox_payload: &[u8],
    ) -> Result<(), StorageError> {
        // Each tree commits separately until EVT-04 (Phase 3).
        let mut kv_batch = sled::Batch::default();
        kv_batch.insert(key, value);
        let mut out_batch = sled::Batch::default();
        out_batch.insert(outbox_id.as_bytes(), outbox_payload);
        self.kv
            .apply_batch(kv_batch)
            .map_err(|e| StorageError::BackendError(e.to_string()))?;
        self.outbox
            .apply_batch(out_batch)
            .map_err(|e| StorageError::BackendError(e.to_string()))?;
        self.db
            .flush()
            .map_err(|e| StorageError::BackendError(e.to_string()))?;
        Ok(())
    }

    async fn delete_with_outbox(
        &self,
        key: &[u8],
        outbox_id: &str,
        outbox_payload: &[u8],
    ) -> Result<(), StorageError> {
        let mut kv_batch = sled::Batch::default();
        kv_batch.remove(key);
        let mut out_batch = sled::Batch::default();
        out_batch.insert(outbox_id.as_bytes(), outbox_payload);
        self.kv
            .apply_batch(kv_batch)
            .map_err(|e| StorageError::BackendError(e.to_string()))?;
        self.outbox
            .apply_batch(out_batch)
            .map_err(|e| StorageError::BackendError(e.to_string()))?;
        self.db
            .flush()
            .map_err(|e| StorageError::BackendError(e.to_string()))?;
        Ok(())
    }

    async fn scan_prefix(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>, StorageError> {
        let mut res = Vec::new();
        for item in self.kv.scan_prefix(prefix) {
            let (k, v) = item.map_err(|e| StorageError::BackendError(e.to_string()))?;
            res.push((k.to_vec(), v.to_vec()));
        }
        Ok(res)
    }

    async fn count_prefix(&self, prefix: &[u8]) -> Result<usize, StorageError> {
        let mut n = 0;
        for key in self.kv.scan_prefix(prefix).keys() {
            key.map_err(|e| StorageError::BackendError(e.to_string()))?;
            n += 1;
        }
        Ok(n)
    }

    async fn scan_range(
        &self,
        start: &[u8],
        end: &[u8],
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, StorageError> {
        let mut res = Vec::new();
        for item in self.kv.range(start..end) {
            let (k, v) = item.map_err(|e| StorageError::BackendError(e.to_string()))?;
            res.push((k.to_vec(), v.to_vec()));
        }
        Ok(res)
    }
}

#[cfg(test)]
mod tests {
    use super::SledAdapter;
    use prkdb_types::storage::{StorageAdapter, WriteOp};
    use tempfile::tempdir;

    #[tokio::test]
    async fn sled_event_sequence_survives_reopen_after_drain() {
        let dir = tempdir().unwrap();
        let db = SledAdapter::open(dir.path()).unwrap();
        let first = db.put_with_event(b"k", b"v", "s", b"put").await.unwrap();
        db.outbox_remove(&format!("s:{first}")).await.unwrap();
        db.db.flush().unwrap();
        drop(db);
        let db = SledAdapter::open(dir.path()).unwrap();
        let second = db.delete_with_event(b"k", "s", b"del").await.unwrap();
        let third = db.event_append("t", b"e").await.unwrap();
        assert!(first < second && second < third);
        assert_eq!(db.get(b"k").await.unwrap(), None);
        assert_eq!(
            db.outbox_list().await.unwrap(),
            vec![
                (format!("s:{second}"), b"del".to_vec()),
                (format!("t:{third}"), b"e".to_vec())
            ]
        );
    }

    /// One transaction over both trees: deletes, then puts, a repeated key keeping its last.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn sled_batches_are_atomic_and_survive_reopen() {
        let dir = tempdir().unwrap();
        let db = SledAdapter::open(dir.path()).unwrap();
        assert!(db.atomic_batches());
        let put = |k: &[u8], v: u32| WriteOp::Put {
            key: k.to_vec().into(),
            value: v.to_be_bytes().to_vec().into(),
        };
        let delete = |k: &[u8]| WriteOp::Delete {
            key: k.to_vec().into(),
        };
        db.put(b"gone", b"x").await.unwrap();
        // More than one flush interval of operations.
        for v in 0..150 {
            let ops = vec![put(b"a", 9999), put(b"b", v), put(b"a", v), delete(b"gone")];
            assert!(db.submit_batch(ops).await.is_ok());
        }
        assert_eq!(db.get(b"gone").await.unwrap(), None);
        for key in [b"a", b"b"] {
            let stored = db.get(key).await.unwrap().unwrap();
            assert_eq!(stored, 149u32.to_be_bytes());
            assert_eq!(db.outbox.get(key).unwrap().unwrap(), stored, "mirrored");
        }
        db.db.flush().unwrap();
        drop(db);
        let db = SledAdapter::open(dir.path()).unwrap();
        assert_eq!(db.count_prefix(b"").await.unwrap(), 2);
        assert_eq!(db.get(b"b").await.unwrap().unwrap(), 149u32.to_be_bytes());
    }

    #[tokio::test]
    async fn sled_put_get_delete() {
        let dir = tempdir().unwrap();
        let adapter = SledAdapter::open(dir.path()).unwrap();

        adapter.put(b"a", b"1").await.unwrap();
        assert_eq!(adapter.get(b"a").await.unwrap().unwrap(), b"1");
        adapter.delete(b"a").await.unwrap();
        assert!(adapter.get(b"a").await.unwrap().is_none());

        adapter.outbox_save("e1", b"evt").await.unwrap();
        let mut list = adapter.outbox_list().await.unwrap();
        list.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(list.len(), 1);
        assert_eq!(list[0].0, "e1");
        assert_eq!(list[0].1, b"evt");
        adapter.outbox_remove("e1").await.unwrap();
        assert!(adapter.outbox_list().await.unwrap().is_empty());
    }
}
