//! Segmented log storage adapter implementing `StorageAdapter`.
//! Designed for append-only workloads with simple in-memory indexing rebuilt on startup.
//! This is a pragmatic, test-focused implementation (not production-hardened yet).

use async_trait::async_trait;
use bytes::BufMut;
use prkdb_types::error::StorageError;
use prkdb_types::storage::{DistinctPrefixes, StorageAdapter};
use std::collections::HashMap;
use std::fs;
use std::future::Future;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use tokio::fs::{self as async_fs, OpenOptions};
use tokio::io::{AsyncWriteExt, BufWriter};
use tokio::sync::Mutex;

#[cfg(feature = "uring")]
mod uring;

const SEGMENT_PREFIX: &str = "segment_";
const SEGMENT_EXT: &str = "log";

#[derive(Debug)]
struct SegmentHandle {
    file: BufWriter<tokio::fs::File>,
    size: u64,
}

/// Simple segmented log keyed KV store.
/// Maintains an in-memory index (key -> optional value), rebuilt on startup or restored from checkpoint.
pub struct SegmentedLogAdapter {
    inner: std::sync::Arc<Mutex<Inner>>,
    /// Set when the adapter is dropped. A write whose caller was cancelled runs in a task of
    /// its own, which takes this lock for every step: after the drop it starts nothing more in
    /// a directory that may be open again. (One file operation already handed to Tokio's
    /// blocking threads still runs, as it always did for a dropped write.)
    closed: std::sync::Arc<std::sync::Mutex<bool>>,
    /// Collection-id allocation lock (`StorageAdapter::allocation_lock`), created at open.
    allocation: std::sync::Arc<tokio::sync::Mutex<()>>,
}

#[derive(Debug)]
struct Inner {
    dir: PathBuf,
    segment_size: u64,
    max_segments: Option<usize>,
    ops_since_checkpoint: u64,
    checkpoint_every: u64,
    current: SegmentHandle,
    next_id: usize,
    index: HashMap<Vec<u8>, Option<Vec<u8>>>,
    /// A write failed, or its runtime shut down, between starting its record and applying
    /// it: the segment and `index` may disagree. Set until the adapter is reopened.
    unsettled: bool,
}

impl Drop for SegmentedLogAdapter {
    fn drop(&mut self) {
        *lock_closed(&self.closed) = true;
    }
}

fn lock_closed(closed: &std::sync::Mutex<bool>) -> std::sync::MutexGuard<'_, bool> {
    closed
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

impl SegmentedLogAdapter {
    /// Create adapter in the given directory (will be created if missing) with a max segment size.
    pub async fn new<P: AsRef<Path>>(
        dir: P,
        segment_size: u64,
        max_segments: Option<usize>,
        checkpoint_every: u64,
    ) -> Result<Self, StorageError> {
        let dir_path = dir.as_ref().to_path_buf();
        async_fs::create_dir_all(&dir_path)
            .await
            .map_err(|e| StorageError::BackendError(format!("create dir: {e}")))?;

        let (index, next_id) = Self::load_index(&dir_path).await?;
        let current_id = next_id;
        let current_path = dir_path.join(Self::segment_name(current_id));
        // If last segment exists, append; otherwise create new.
        let (file, size) = if current_path.exists() {
            let metadata = fs::metadata(&current_path)
                .map_err(|e| StorageError::BackendError(format!("metadata: {e}")))?;
            let file = OpenOptions::new()
                .create(true)
                .append(true)
                .open(&current_path)
                .await
                .map_err(|e| StorageError::BackendError(format!("open segment: {e}")))?;
            (file, metadata.len())
        } else {
            let file = OpenOptions::new()
                .create(true)
                .append(true)
                .open(&current_path)
                .await
                .map_err(|e| StorageError::BackendError(format!("open new segment: {e}")))?;
            (file, 0)
        };

        let handle = SegmentHandle {
            file: BufWriter::new(file),
            size,
        };

        Ok(Self {
            allocation: std::sync::Arc::new(tokio::sync::Mutex::new(())),
            closed: std::sync::Arc::default(),
            inner: std::sync::Arc::new(Mutex::new(Inner {
                dir: dir_path,
                segment_size,
                max_segments,
                ops_since_checkpoint: 0,
                checkpoint_every: checkpoint_every.max(1),
                current: handle,
                next_id: current_id + 1,
                index,
                unsettled: false,
            })),
        })
    }

    /// Flush buffered data to disk and persist the current index snapshot.
    pub async fn flush(&self) -> Result<(), StorageError> {
        let mut guard = self.inner.lock().await;
        Self::flush_current(&mut guard).await?;
        Self::persist_index(&guard)?;
        guard.ops_since_checkpoint = 0;
        Ok(())
    }

    fn segment_name(id: usize) -> String {
        format!("{SEGMENT_PREFIX}{id}.{SEGMENT_EXT}")
    }

    fn check_settled(inner: &Inner) -> Result<(), StorageError> {
        if inner.unsettled {
            return Err(StorageError::WriteNotConfirmed(
                "an earlier write to this segmented log was interrupted, so its record may be \
                 partly written; reopen the database"
                    .into(),
            ));
        }
        Ok(())
    }

    /// Appends a put (`Some`) or a delete (`None`) and applies it to the in-memory index.
    /// Once it has the lock it completes even if the caller is cancelled, unless the adapter
    /// is dropped: half a record would make the log read-only until a reopen.
    async fn write(&self, key: &[u8], value: Option<&[u8]>) -> Result<(), StorageError> {
        let guard = self.inner.clone().lock_owned().await;
        let mut write = Box::pin(Self::write_locked(
            guard,
            key.to_vec(),
            value.map(<[u8]>::to_vec),
        ));
        let closed = self.closed.clone();
        let mut write = std::future::poll_fn(move |cx| {
            let closed = lock_closed(&closed);
            if *closed {
                return std::task::Poll::Ready(Err(StorageError::WriteNotConfirmed(
                    "the segmented log was closed during this write; it may or may not have \
                     been written"
                        .into(),
                )));
            }
            write.as_mut().poll(cx)
        });
        // Most appends only fill the write buffer; one that has to wait gets a task.
        let polled =
            std::future::poll_fn(|cx| std::task::Poll::Ready(Pin::new(&mut write).poll(cx))).await;
        match polled {
            std::task::Poll::Ready(written) => written,
            std::task::Poll::Pending => tokio::spawn(write).await.map_err(|e| {
                StorageError::WriteNotConfirmed(format!(
                    "the task writing this segmented log record stopped ({e}); it may or may \
                     not have been written; reopen the database"
                ))
            })?,
        }
    }

    async fn write_locked(
        mut guard: tokio::sync::OwnedMutexGuard<Inner>,
        key: Vec<u8>,
        value: Option<Vec<u8>>,
    ) -> Result<(), StorageError> {
        // Replay stops at a partly written record, so nothing may be appended after one.
        Self::check_settled(&guard)?;
        guard.unsettled = true;
        Self::append_record(
            &mut guard,
            u8::from(value.is_none()),
            &key,
            value.as_deref().unwrap_or(&[]),
        )
        .await?;
        guard.index.insert(key, value);
        guard.unsettled = false;
        if guard.ops_since_checkpoint >= guard.checkpoint_every {
            Self::flush_current(&mut guard).await?;
            Self::persist_index(&guard)?;
            guard.ops_since_checkpoint = 0;
        }
        Ok(())
    }

    async fn flush_current(inner: &mut Inner) -> Result<(), StorageError> {
        inner
            .current
            .file
            .flush()
            .await
            .map_err(|e| StorageError::BackendError(format!("flush: {e}")))?;
        inner
            .current
            .file
            .get_ref()
            .sync_data()
            .await
            .map_err(|e| StorageError::BackendError(format!("sync log: {e}")))?;
        Ok(())
    }

    async fn load_index(
        dir: &Path,
    ) -> Result<(HashMap<Vec<u8>, Option<Vec<u8>>>, usize), StorageError> {
        // The snapshot is the starting point (the whole index: the decode limit scales with
        // the file). The segments are replayed over it: every record it holds was synced to
        // them first, and records written after it are only there.
        let mut index: HashMap<Vec<u8>, Option<Vec<u8>>> = fs::read(dir.join("index.snapshot"))
            .ok()
            .and_then(|bytes| prkdb_types::codec::decode_serde_file(&bytes).ok())
            .map(|(map, _)| map)
            .unwrap_or_default();

        let mut files = fs::read_dir(dir)
            .map_err(|e| StorageError::BackendError(format!("read_dir: {e}")))?
            .filter_map(|res| res.ok())
            .filter_map(|entry| {
                let fname = entry.file_name().to_string_lossy().to_string();
                if fname.starts_with(SEGMENT_PREFIX) {
                    if let Some(id_str) = fname
                        .strip_prefix(SEGMENT_PREFIX)
                        .and_then(|s| s.strip_suffix(&format!(".{SEGMENT_EXT}")))
                    {
                        if let Ok(id) = id_str.parse::<usize>() {
                            return Some((id, entry.path()));
                        }
                    }
                }
                None
            })
            .collect::<Vec<_>>();
        files.sort_by_key(|(id, _)| *id);

        let mut max_id = 0usize;
        for (id, path) in files {
            max_id = max_id.max(id);
            let mut f = fs::File::open(path)
                .map_err(|e| StorageError::BackendError(format!("open segment: {e}")))?;
            Self::replay_segment(&mut f, &mut index)?;
        }
        Ok((index, max_id + 1))
    }

    fn replay_segment(
        file: &mut fs::File,
        index: &mut HashMap<Vec<u8>, Option<Vec<u8>>>,
    ) -> Result<(), StorageError> {
        let mut buf = Vec::new();
        file.read_to_end(&mut buf)
            .map_err(|e| StorageError::BackendError(format!("read segment: {e}")))?;
        let mut cursor: &[u8] = &buf;
        while !cursor.is_empty() {
            if cursor.len() < 13 {
                break;
            }
            let op = cursor[0];
            let key_len = u32::from_le_bytes(
                cursor[1..5]
                    .try_into()
                    .expect("the `cursor.len() < 13` guard above makes this 4 bytes"),
            ) as usize;
            let val_len = u32::from_le_bytes(
                cursor[5..9]
                    .try_into()
                    .expect("the `cursor.len() < 13` guard above makes this 4 bytes"),
            ) as usize;
            if cursor.len() < 13 + key_len + val_len {
                break;
            }
            let key_start = 9;
            let val_start = key_start + key_len;
            let crc_start = val_start + val_len;
            let key = cursor[key_start..val_start].to_vec();
            let val_slice = &cursor[val_start..val_start + val_len];
            let expected_crc =
                u32::from_le_bytes(cursor[crc_start..crc_start + 4].try_into().expect(
                    "the `cursor.len() < 13 + key_len + val_len` guard above makes this 4 bytes",
                ));
            let mut hasher = crc32fast::Hasher::new();
            hasher.update(&cursor[..crc_start]);
            let actual_crc = hasher.finalize();
            if expected_crc != actual_crc {
                break;
            }
            match op {
                0 => {
                    index.insert(key, Some(val_slice.to_vec()));
                }
                1 => {
                    index.insert(key, None);
                }
                _ => {}
            }
            cursor = &cursor[crc_start + 4..];
        }
        Ok(())
    }

    async fn rotate_if_needed(inner: &mut Inner, record_len: u64) -> Result<(), StorageError> {
        if inner.current.size + record_len <= inner.segment_size {
            return Ok(());
        }
        // Flush buffered data before rotating to a new segment.
        Self::flush_current(inner).await?;
        // close current (drop) and open new
        let new_id = inner.next_id;
        inner.next_id += 1;
        let new_path = inner.dir.join(Self::segment_name(new_id));
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&new_path)
            .await
            .map_err(|e| StorageError::BackendError(format!("open rotated segment: {e}")))?;
        inner.current = SegmentHandle {
            file: BufWriter::new(file),
            size: 0,
        };

        if let Some(max) = inner.max_segments {
            // Simple policy: if segment count exceeded max, compact to a single segment backed by current index.
            if new_id + 1 > max {
                Self::compact_in_place(inner)?;
            }
        }
        Ok(())
    }

    async fn append_record(
        inner: &mut Inner,
        op: u8,
        key: &[u8],
        value: &[u8],
    ) -> Result<(), StorageError> {
        let record_len = 1 + 4 + 4 + key.len() as u64 + value.len() as u64 + 4;
        Self::rotate_if_needed(inner, record_len).await?;

        let mut buf = Vec::with_capacity(record_len as usize);
        buf.put_u8(op);
        buf.put_u32_le(key.len() as u32);
        buf.put_u32_le(value.len() as u32);
        buf.extend_from_slice(key);
        buf.extend_from_slice(value);
        let mut hasher = crc32fast::Hasher::new();
        hasher.update(&buf);
        let crc = hasher.finalize();
        buf.put_u32_le(crc);

        inner
            .current
            .file
            .write_all(&buf)
            .await
            .map_err(|e| StorageError::BackendError(format!("write log: {e}")))?;
        inner.current.size += record_len;
        inner.ops_since_checkpoint += 1;
        Ok(())
    }

    /// Compact segments into a single segment reflecting current index.
    pub async fn compact(&self) -> Result<(), StorageError> {
        let mut guard = self.inner.lock().await;
        // Ensure buffered data is on disk before compaction.
        Self::flush_current(&mut guard).await?;
        Self::compact_in_place(&mut guard)?;
        Ok(())
    }

    fn compact_in_place(guard: &mut Inner) -> Result<(), StorageError> {
        let tmp_path = guard.dir.join("compact.tmp");
        {
            let mut f = fs::File::create(&tmp_path)
                .map_err(|e| StorageError::BackendError(format!("compact create: {e}")))?;
            for (k, v_opt) in guard.index.iter() {
                Self::write_record_sync(&mut f, k, v_opt.as_deref())?;
            }
        }
        // Remove old segments
        for ent in (fs::read_dir(&guard.dir)
            .map_err(|e| StorageError::BackendError(format!("read_dir: {e}")))?)
        .flatten()
        {
            let name = ent.file_name().to_string_lossy().to_string();
            if name.starts_with(SEGMENT_PREFIX) {
                let _ = fs::remove_file(ent.path());
            }
        }
        // Move compacted file to new segment 0
        let new_path = guard.dir.join(Self::segment_name(0));
        fs::rename(&tmp_path, &new_path)
            .map_err(|e| StorageError::BackendError(format!("rename compact: {e}")))?;

        let file = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&new_path)
            .map_err(|e| StorageError::BackendError(format!("open compacted: {e}")))?;

        guard.current = SegmentHandle {
            file: BufWriter::new(tokio::fs::File::from_std(file)),
            size: fs::metadata(&new_path)
                .map_err(|e| StorageError::BackendError(format!("meta: {e}")))?
                .len(),
        };
        guard.next_id = 1;
        guard.ops_since_checkpoint = 0;
        Self::persist_index(&*guard)?;
        Ok(())
    }

    fn write_record_sync(
        f: &mut fs::File,
        key: &[u8],
        val: Option<&[u8]>,
    ) -> Result<(), StorageError> {
        let op = if val.is_some() { 0u8 } else { 1u8 };
        let value = val.unwrap_or(&[]);
        let record_len = 1 + 4 + 4 + key.len() + value.len() + 4;
        let mut buf = Vec::with_capacity(record_len);
        buf.put_u8(op);
        buf.put_u32_le(key.len() as u32);
        buf.put_u32_le(value.len() as u32);
        buf.extend_from_slice(key);
        buf.extend_from_slice(value);
        let mut hasher = crc32fast::Hasher::new();
        hasher.update(&buf);
        let crc = hasher.finalize();
        buf.put_u32_le(crc);
        f.write_all(&buf)
            .map_err(|e| StorageError::BackendError(format!("compact write: {e}")))?;
        Ok(())
    }

    fn persist_index(inner: &Inner) -> Result<(), StorageError> {
        let path = inner.dir.join("index.snapshot");
        let bytes = bincode::serde::encode_to_vec(&inner.index, bincode::config::standard())
            .map_err(|e| StorageError::BackendError(format!("serialize index: {e}")))?;
        fs::write(&path, bytes)
            .map_err(|e| StorageError::BackendError(format!("write checkpoint: {e}")))?;
        Ok(())
    }
}

#[async_trait]
impl StorageAdapter for SegmentedLogAdapter {
    fn allocation_lock(&self) -> Option<std::sync::Arc<tokio::sync::Mutex<()>>> {
        Some(self.allocation.clone())
    }

    async fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, StorageError> {
        let guard = self.inner.lock().await;
        Ok(guard.index.get(key).cloned().flatten())
    }

    async fn put(&self, key: &[u8], value: &[u8]) -> Result<(), StorageError> {
        self.write(key, Some(value)).await
    }

    async fn delete(&self, key: &[u8]) -> Result<(), StorageError> {
        self.write(key, None).await
    }

    /// Waits for the write in progress. An interrupted one stays unsettled: only a reopen
    /// tells whether its record is in the segment.
    async fn barrier(&self) -> Result<(), StorageError> {
        Self::check_settled(&*self.inner.lock().await)
    }

    async fn count_prefix(&self, prefix: &[u8]) -> Result<usize, StorageError> {
        let guard = self.inner.lock().await;
        Ok(guard
            .index
            .iter()
            .filter(|(k, v)| v.is_some() && k.starts_with(prefix))
            .count())
    }

    async fn distinct_prefixes(
        &self,
        prefix: &[u8],
        len: usize,
    ) -> Result<Vec<Vec<u8>>, StorageError> {
        let mut found = DistinctPrefixes::new(prefix, len);
        for (key, value) in &self.inner.lock().await.index {
            if value.is_some() {
                found.see(key);
            }
        }
        Ok(found.into_sorted())
    }

    async fn scan_prefix(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>, StorageError> {
        let guard = self.inner.lock().await;
        let mut items: Vec<_> = guard
            .index
            .iter()
            .filter_map(|(k, v)| {
                if k.starts_with(prefix) {
                    v.as_ref().map(|val| (k.clone(), val.clone()))
                } else {
                    None
                }
            })
            .collect();
        items.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(items)
    }

    async fn scan_range(
        &self,
        start: &[u8],
        end: &[u8],
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, StorageError> {
        let guard = self.inner.lock().await;
        let mut items: Vec<_> = guard
            .index
            .iter()
            .filter_map(|(k, v)| {
                if k.as_slice() >= start && k.as_slice() < end {
                    v.as_ref().map(|val| (k.clone(), val.clone()))
                } else {
                    None
                }
            })
            .collect();
        items.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(items)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::Rng;
    use tempfile::tempdir;

    /// A write dropped while its record is being appended leaves the segment and the index
    /// possibly disagreeing, and replay stops at a partial record: nothing more is written,
    /// and `barrier` does not call it settled, until a reopen reads what is there.
    /// A snapshot is older than the segments written after it.
    #[tokio::test]
    async fn reopening_replays_the_segments_written_after_a_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        // Small segments, so later writes are synced by rotation without a new snapshot.
        let open = || SegmentedLogAdapter::new(dir.path(), 64, None, u64::MAX);
        let db = open().await.unwrap();
        db.put(b"changed", b"old").await.unwrap();
        db.put(b"deleted", b"x").await.unwrap();
        db.flush().await.unwrap();
        db.put(b"changed", b"new").await.unwrap();
        db.delete(b"deleted").await.unwrap();
        for i in 0..8u8 {
            db.put(&[i], &[i; 40]).await.unwrap();
        }
        drop(db);
        let db = open().await.unwrap();
        assert_eq!(db.get(b"changed").await.unwrap(), Some(b"new".to_vec()));
        assert_eq!(db.get(b"deleted").await.unwrap(), None);
        // The last record was still in the write buffer; the rest were synced.
        for i in 0..7u8 {
            assert_eq!(db.get(&[i]).await.unwrap(), Some(vec![i; 40]), "{i}");
        }
    }

    /// Puts values over the write buffer, so each append goes to the file, until one suspends
    /// there, and drops that one's future. Returns its value, which no other put had.
    async fn cancel_a_put(db: &SegmentedLogAdapter) -> Vec<u8> {
        for attempt in 0..1_000u32 {
            let mut big = vec![7u8; 1 << 16];
            big[..4].copy_from_slice(&attempt.to_le_bytes());
            let mut write = db.put(b"b", &big);
            let suspended = std::future::poll_fn(|cx| {
                std::task::Poll::Ready(write.as_mut().poll(cx).is_pending())
            })
            .await;
            drop(write);
            if suspended {
                return big;
            }
        }
        panic!("the append never suspended");
    }

    #[tokio::test]
    async fn a_write_completes_although_its_caller_is_cancelled() {
        let dir = tempdir().unwrap();
        let open = || SegmentedLogAdapter::new(dir.path(), 1 << 20, None, 100);
        let cancelled = {
            let db = open().await.unwrap();
            let cancelled = cancel_a_put(&db).await;
            db.barrier().await.unwrap();
            assert!(db.get(b"b").await.unwrap().as_ref() == Some(&cancelled));
            db.put(b"c", b"3").await.unwrap();
            db.flush().await.unwrap();
            cancelled
        };
        let db = open().await.unwrap();
        assert!(db.get(b"b").await.unwrap() == Some(cancelled));
        assert_eq!(db.get(b"c").await.unwrap(), Some(b"3".to_vec()));
    }

    /// The rest of a cancelled write would otherwise rotate or compact under whoever opened
    /// the directory next.
    #[tokio::test]
    async fn a_cancelled_write_stops_when_the_adapter_is_dropped() {
        let dir = tempdir().unwrap();
        let segments = || fs::read_dir(dir.path()).unwrap().count();
        // Too small for two records, so the second one starts a new segment.
        let db = SegmentedLogAdapter::new(dir.path(), 16, None, 100)
            .await
            .unwrap();
        db.put(b"a", b"1").await.unwrap();
        let before = segments();
        let inner = std::sync::Arc::downgrade(&db.inner);
        let mut write = db.put(b"b", b"2");
        let pending =
            std::future::poll_fn(|cx| std::task::Poll::Ready(write.as_mut().poll(cx).is_pending()))
                .await;
        assert!(pending, "a rotation syncs the segment");
        drop(write);
        drop(db);
        tokio::time::timeout(std::time::Duration::from_secs(20), async {
            while inner.strong_count() > 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the write's task never ended");
        assert_eq!(
            segments(),
            before,
            "it rotated after the adapter was dropped"
        );
    }

    /// Only a runtime that shuts down mid-write interrupts it.
    #[test]
    fn an_interrupted_write_stays_unsettled_until_reopen() {
        let runtime = || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
        };
        let dir = tempdir().unwrap();
        let open = || SegmentedLogAdapter::new(dir.path(), 1 << 20, None, 100);
        let rt = runtime();
        {
            let db = rt.block_on(open()).unwrap();
            rt.block_on(async {
                db.put(b"a", b"1").await.unwrap();
                db.barrier().await.unwrap();
            });
            let doomed = runtime();
            doomed.block_on(cancel_a_put(&db));
            drop(doomed);
            rt.block_on(async {
                assert!(matches!(
                    db.barrier().await,
                    Err(StorageError::WriteNotConfirmed(_))
                ));
                assert!(db.put(b"c", b"3").await.is_err());
                assert!(db.delete(b"a").await.is_err());
                assert_eq!(db.get(b"a").await.unwrap(), Some(b"1".to_vec()));
            });
        }
        rt.block_on(async {
            let db = open().await.unwrap();
            db.barrier().await.unwrap();
            db.put(b"c", b"3").await.unwrap();
        });
    }

    /// RFT-11: an index snapshot declaring a 2^62-byte key is refused by the bounded
    /// decode, and the index is rebuilt from the segments instead.
    #[tokio::test]
    async fn rft11_an_oversized_index_snapshot_falls_back_to_replay() {
        let dir = tempdir().unwrap();
        {
            let adapter = SegmentedLogAdapter::new(dir.path(), 1024, None, 100)
                .await
                .unwrap();
            adapter.put(b"k1", b"v1").await.unwrap();
            adapter.flush().await.unwrap();
        }
        // One map entry whose key declares 2^62 bytes.
        let mut hostile = vec![1u8, 0xFD];
        hostile.extend_from_slice(&(1u64 << 62).to_le_bytes());
        std::fs::write(dir.path().join("index.snapshot"), &hostile).unwrap();

        let adapter = SegmentedLogAdapter::new(dir.path(), 1024, None, 100)
            .await
            .unwrap();
        assert_eq!(adapter.get(b"k1").await.unwrap(), Some(b"v1".to_vec()));
    }

    #[tokio::test]
    async fn put_get_delete_round_trip() {
        let dir = tempdir().unwrap();
        let adapter = SegmentedLogAdapter::new(dir.path(), 1024, None, 100)
            .await
            .unwrap();

        adapter.put(b"k1", b"v1").await.unwrap();
        adapter.put(b"k2", b"v2").await.unwrap();

        assert_eq!(adapter.get(b"k1").await.unwrap(), Some(b"v1".to_vec()));
        assert_eq!(adapter.get(b"k2").await.unwrap(), Some(b"v2".to_vec()));

        adapter.delete(b"k1").await.unwrap();
        assert_eq!(adapter.get(b"k1").await.unwrap(), None);
    }

    #[tokio::test]
    async fn rotation_and_reload_preserves_data() {
        let dir = tempdir().unwrap();
        {
            let adapter = SegmentedLogAdapter::new(dir.path(), 64, None, 100)
                .await
                .unwrap();
            for i in 0..20u8 {
                let k = format!("k{i}").into_bytes();
                let v = format!("v{i}").into_bytes();
                adapter.put(&k, &v).await.unwrap();
            }
            // Force some deletes
            adapter.delete(b"k3").await.unwrap();
            adapter.delete(b"k5").await.unwrap();
            adapter.flush().await.unwrap();
        }

        // Reloads from segments
        let adapter = SegmentedLogAdapter::new(dir.path(), 64, None, 100)
            .await
            .unwrap();
        assert_eq!(adapter.get(b"k0").await.unwrap(), Some(b"v0".to_vec()));
        assert_eq!(adapter.get(b"k3").await.unwrap(), None);
        assert_eq!(adapter.get(b"k5").await.unwrap(), None);

        let items = adapter.scan_prefix(b"k").await.unwrap();
        assert!(items.len() >= 18);
    }

    #[tokio::test]
    async fn compaction_reduces_segments() {
        let dir = tempdir().unwrap();
        let adapter = SegmentedLogAdapter::new(dir.path(), 64, None, 100)
            .await
            .unwrap();
        for i in 0..10u8 {
            let k = format!("a{i}").into_bytes();
            let v = format!("b{i}").into_bytes();
            adapter.put(&k, &v).await.unwrap();
        }
        adapter.delete(b"a1").await.unwrap();
        adapter.compact().await.unwrap();
        let items = adapter.scan_prefix(b"a").await.unwrap();
        assert_eq!(items.len(), 9);
        assert_eq!(
            adapter.get(b"a1").await.unwrap(),
            None,
            "delete survives compaction"
        );
    }

    #[tokio::test]
    async fn scan_range_filters_correctly() {
        let dir = tempdir().unwrap();
        let adapter = SegmentedLogAdapter::new(dir.path(), 128, None, 100)
            .await
            .unwrap();
        for i in 0..5u8 {
            let k = format!("key{}", i).into_bytes();
            let v = vec![i];
            adapter.put(&k, &v).await.unwrap();
        }
        let res = adapter.scan_range(b"key1", b"key4").await.unwrap();
        let keys: Vec<_> = res.iter().map(|(k, _)| k.clone()).collect();
        assert_eq!(
            keys,
            vec![b"key1".to_vec(), b"key2".to_vec(), b"key3".to_vec()]
        );
    }

    #[tokio::test]
    async fn handles_random_workload() {
        let dir = tempdir().unwrap();
        let adapter = SegmentedLogAdapter::new(dir.path(), 256, None, 100)
            .await
            .unwrap();
        let mut rng = rand::thread_rng();
        let mut mirror: HashMap<Vec<u8>, Option<Vec<u8>>> = HashMap::new();
        for _ in 0..200 {
            let key = vec![rng.gen::<u8>()];
            if rng.gen_bool(0.2) {
                adapter.delete(&key).await.unwrap();
                mirror.insert(key, None);
            } else {
                let val = vec![rng.gen::<u8>(); 4];
                adapter.put(&key, &val).await.unwrap();
                mirror.insert(key, Some(val));
            }
        }
        // Reload and compare
        let adapter = SegmentedLogAdapter::new(dir.path(), 256, None, 100)
            .await
            .unwrap();
        for (k, v) in mirror {
            let got = adapter.get(&k).await.unwrap();
            assert_eq!(got, v);
        }
    }
}
