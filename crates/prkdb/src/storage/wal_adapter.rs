use super::cache::ShardedLruCache;
use super::checkpoint;
use super::compaction::{self, CompactionReport, CompactionStep, Index};
use super::config::{CompactionConfig, StorageConfig, SyncMode};
use super::recovery::{open_and_recover, RecoveryManager, RecoveryStats};
use super::snapshot::SnapshotWriter;
use super::writer_liveness::{unix_millis, LivenessBounds};
use prkdb_types::event::EventSeq;
use prkdb_types::snapshot::{CompressionType, SnapshotHeader};

use papaya::HashMap as LockFreeHashMap;
use prkdb_core::batching::adaptive::AdaptiveBatchConfig;
use prkdb_core::vfs::{LockGuard, StdVfs, Vfs};
use prkdb_core::wal::batch::{Batch, BatchOp};
use prkdb_core::wal::frame::FrameKind;
use prkdb_core::wal::{
    CommitHook, Lsn, RecordLoc, Wal, WalConfig, WalError, WalHealth, WalOptions,
};
use prkdb_metrics::storage::StorageMetrics;
use prkdb_types::error::StorageError;
use prkdb_types::replication::Change;
use prkdb_types::storage::{ChangeCursor, DistinctPrefixes, StorageAdapter, WritePathHealth};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use tokio::sync::{OwnedRwLockWriteGuard, RwLock};
use tracing::{info, instrument};

/// Builder for WalStorageAdapter
pub struct WalStorageAdapterBuilder {
    config: StorageConfig,
}

impl WalStorageAdapterBuilder {
    pub fn new(log_dir: PathBuf) -> Self {
        Self {
            config: StorageConfig::new(log_dir),
        }
    }

    pub fn with_cache_capacity(mut self, capacity: usize) -> Self {
        self.config.cache_capacity = capacity;
        self
    }

    pub fn with_compaction_config(mut self, config: CompactionConfig) -> Self {
        self.config.compaction = config;
        self
    }

    pub fn with_batching_config(mut self, config: AdaptiveBatchConfig) -> Self {
        self.config.batching = config;
        self
    }

    /// Sets `WalConfig::sync_mode`, the one acknowledgement knob.
    pub fn with_sync_mode(mut self, mode: SyncMode) -> Self {
        self.config.wal.sync_mode = mode;
        self
    }

    pub fn build(self) -> Result<WalStorageAdapter, StorageError> {
        WalStorageAdapter::new_with_config(self.config)
    }
}

/// Test-only fault injection for the storage layer.
///
/// # Why this exists
///
/// `CollectionPartitionedAdapter::flush` forwards to its inner adapter (one per collection
/// before D11), and
/// mutation testing replaced its whole body with `Ok(())` — a flush that flushes nothing
/// and reports success — without a single test noticing (run 31358158012, shard 7). It
/// was unkillable through the public surface: this adapter's `put` path writes through
/// rather than accumulating, so a value survives a reopen whether or not `flush` ran.
///
/// The only observable difference is whether the wrapper *forwards* — which needs an
/// inner adapter that can fail. That is what this provides.
///
/// # Why `cfg(test)` and not a Cargo feature
///
/// Both adapters live in this crate, so a unit test compiles with `cfg(test)` active and
/// can reach this directly. A feature would put fault injection in the public API and
/// risk it being enabled in a release build — the mistake the `chaos` feature already
/// made once, where anyone able to write `CHAOS_CONFIG_PATH` could partition a live
/// cluster. Integration tests in `tests/` compile the crate without `cfg(test)`, so this
/// is invisible there, which is correct: it is a unit-level seam.
///
/// Keyed by WAL directory rather than by a flag on the adapter, so no constructor
/// changes. Tests use a unique `tempdir`, so parallel tests cannot collide.
///
/// # Writer faults go through `Vfs` (Task 2.8b)
///
/// `fail_flush_at` is checked at the top of `flush`, before the WAL: it tests that
/// wrappers forward errors and must not poison the log. The writer faults
/// (`fail_append_at`, `stall_writer_at`, `panic_writer_at`) are injected where a real disk
/// fault reaches the log: `open_inner` wraps the adapter's `Vfs` in [`FaultInjectingVfs`],
/// whose files consult this registry on every `write_at`.
///
/// [`FaultInjectingVfs`]: fault_injection::FaultInjectingVfs
#[cfg(test)]
pub(crate) mod fault_injection {
    use prkdb_core::vfs::{LockGuard, OpenMode, Vfs, VfsFile};
    use std::collections::{HashMap, HashSet};
    use std::io;
    use std::path::{Path, PathBuf};
    use std::sync::{Arc, Condvar, Mutex, OnceLock};

    fn registry(kind: Fault) -> &'static Mutex<HashSet<PathBuf>> {
        static FLUSH_FAILURE: OnceLock<Mutex<HashSet<PathBuf>>> = OnceLock::new();
        static WRITER_STALL: OnceLock<Mutex<HashSet<PathBuf>>> = OnceLock::new();
        static WRITER_PANIC: OnceLock<Mutex<HashSet<PathBuf>>> = OnceLock::new();
        static APPEND_FAILURE: OnceLock<Mutex<HashSet<PathBuf>>> = OnceLock::new();

        let slot = match kind {
            Fault::FlushFailure => &FLUSH_FAILURE,
            Fault::WriterStall => &WRITER_STALL,
            Fault::WriterPanic => &WRITER_PANIC,
            Fault::AppendFailure => &APPEND_FAILURE,
        };
        slot.get_or_init(|| Mutex::new(HashSet::new()))
    }

    /// Notified whenever a stall is cleared; a stalled `write_at` waits on it with the
    /// `WriterStall` registry's mutex.
    fn stall_cleared() -> &'static Condvar {
        static CLEARED: OnceLock<Condvar> = OnceLock::new();
        CLEARED.get_or_init(Condvar::new)
    }

    #[derive(Clone, Copy)]
    enum Fault {
        FlushFailure,
        WriterStall,
        WriterPanic,
        AppendFailure,
    }

    fn arm(kind: Fault, dir: impl Into<PathBuf>) {
        registry(kind)
            .lock()
            .expect("fault registry lock")
            .insert(dir.into());
    }

    fn disarm(kind: Fault, dir: &Path) {
        registry(kind)
            .lock()
            .expect("fault registry lock")
            .remove(dir);
        if matches!(kind, Fault::WriterStall) {
            stall_cleared().notify_all();
        }
    }

    fn armed(kind: Fault, dir: &Path) -> bool {
        registry(kind)
            .lock()
            .expect("fault registry lock")
            .contains(dir)
    }

    /// Make `flush` fail for the adapter whose WAL lives at `dir`.
    pub fn fail_flush_at(dir: impl Into<PathBuf>) {
        arm(Fault::FlushFailure, dir);
    }

    /// Stop failing `flush` for `dir`. Call it when the assertion is done, so a later
    /// flush in the same test — including one during teardown — is not affected.
    pub fn clear_flush_failure(dir: &Path) {
        disarm(Fault::FlushFailure, dir);
    }

    pub(super) fn flush_should_fail(dir: &Path) -> bool {
        armed(Fault::FlushFailure, dir)
    }

    /// Make the WAL writer's `write_at` fail for the adapter whose WAL lives at `dir`, as a
    /// full disk or an I/O error would: the log is poisoned until reopen.
    ///
    /// Distinct from `fail_flush_at`, which fails the caller-facing `flush` and never
    /// reaches the writer.
    pub fn fail_append_at(dir: impl Into<PathBuf>) {
        arm(Fault::AppendFailure, dir);
    }

    pub fn clear_append_failure(dir: &Path) {
        disarm(Fault::AppendFailure, dir);
    }

    fn append_should_fail(dir: &Path) -> bool {
        armed(Fault::AppendFailure, dir)
    }

    /// Make the writer's `write_at` block until [`clear_writer_stall`], with the writer
    /// thread alive.
    ///
    /// This is the failure the liveness spec exists for: the writer runs, and the only
    /// evidence anything is wrong is that the queue stops moving. Tests use [`StallGuard`],
    /// which clears the stall even when an assertion fails: a stall left armed blocks the
    /// writer, and with it the adapter's drop (which joins the writer), for good.
    pub fn stall_writer_at(dir: impl Into<PathBuf>) {
        arm(Fault::WriterStall, dir);
    }

    pub fn clear_writer_stall(dir: &Path) {
        disarm(Fault::WriterStall, dir);
    }

    fn writer_entries() -> &'static Mutex<HashMap<PathBuf, std::sync::mpsc::Sender<()>>> {
        static ENTRIES: OnceLock<Mutex<HashMap<PathBuf, std::sync::mpsc::Sender<()>>>> =
            OnceLock::new();
        ENTRIES.get_or_init(|| Mutex::new(HashMap::new()))
    }

    fn barrier_entries() -> &'static Mutex<HashMap<PathBuf, tokio::sync::oneshot::Sender<()>>> {
        static ENTRIES: OnceLock<Mutex<HashMap<PathBuf, tokio::sync::oneshot::Sender<()>>>> =
            OnceLock::new();
        ENTRIES.get_or_init(|| Mutex::new(HashMap::new()))
    }

    pub fn observe_barrier(dir: &Path) -> tokio::sync::oneshot::Receiver<()> {
        let (sender, receiver) = tokio::sync::oneshot::channel();
        barrier_entries()
            .lock()
            .unwrap()
            .insert(dir.to_owned(), sender);
        receiver
    }

    pub fn barrier_entered(dir: &Path) {
        if let Some(sender) = barrier_entries().lock().unwrap().remove(dir) {
            // The observer can be cancelled while the fault is still armed.
            if sender.send(()).is_err() {
                tracing::debug!("barrier observer already dropped");
            }
        }
    }

    /// Blocks while a stall is armed for `dir`.
    fn wait_while_stalled(dir: &Path) {
        let stalled = registry(Fault::WriterStall)
            .lock()
            .expect("fault registry lock");
        if stalled.contains(dir) {
            if let Some(sender) = writer_entries().lock().unwrap().remove(dir) {
                // The observer can be cancelled while the fault is still armed.
                if sender.send(()).is_err() {
                    tracing::debug!("writer observer already dropped");
                }
            }
        }
        let _released = stall_cleared()
            .wait_while(stalled, |set| set.contains(dir))
            .expect("fault registry lock");
    }

    /// Stalls the writer for `dir` while alive and clears the stall when dropped. Declare
    /// it after the adapter, so it drops (and releases the writer) first.
    pub struct StallGuard(PathBuf);

    impl StallGuard {
        pub fn new_observed(dir: &Path) -> (Self, std::sync::mpsc::Receiver<()>) {
            let (sender, receiver) = std::sync::mpsc::channel();
            writer_entries()
                .lock()
                .unwrap()
                .insert(dir.to_owned(), sender);
            (Self::new(dir), receiver)
        }

        pub fn new(dir: impl Into<PathBuf>) -> Self {
            let dir = dir.into();
            stall_writer_at(dir.clone());
            Self(dir)
        }
    }

    impl Drop for StallGuard {
        fn drop(&mut self) {
            clear_writer_stall(&self.0);
            writer_entries().lock().unwrap().remove(&self.0);
            barrier_entries().lock().unwrap().remove(&self.0);
        }
    }

    /// Make the writer's `write_at` panic.
    pub fn panic_writer_at(dir: impl Into<PathBuf>) {
        arm(Fault::WriterPanic, dir);
    }

    pub fn clear_writer_panic(dir: &Path) {
        disarm(Fault::WriterPanic, dir);
    }

    fn writer_should_panic(dir: &Path) -> bool {
        armed(Fault::WriterPanic, dir)
    }

    /// A `Vfs` whose files consult the fault registry for `dir` on every `write_at`;
    /// everything else is forwarded to `inner` unchanged.
    pub(crate) struct FaultInjectingVfs {
        inner: Arc<dyn Vfs>,
        dir: PathBuf,
    }

    impl FaultInjectingVfs {
        pub(crate) fn new(inner: Arc<dyn Vfs>, dir: PathBuf) -> Self {
            Self { inner, dir }
        }

        fn wrap(&self, file: Arc<dyn VfsFile>) -> Arc<dyn VfsFile> {
            Arc::new(FaultInjectingFile {
                inner: file,
                dir: self.dir.clone(),
            })
        }
    }

    impl Vfs for FaultInjectingVfs {
        fn open(&self, path: &Path, mode: OpenMode) -> io::Result<Arc<dyn VfsFile>> {
            Ok(self.wrap(self.inner.open(path, mode)?))
        }
        fn create(&self, path: &Path) -> io::Result<Arc<dyn VfsFile>> {
            Ok(self.wrap(self.inner.create(path)?))
        }
        fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
            self.inner.rename(from, to)
        }
        fn remove(&self, path: &Path) -> io::Result<()> {
            self.inner.remove(path)
        }
        fn create_dir_all(&self, path: &Path) -> io::Result<()> {
            self.inner.create_dir_all(path)
        }
        fn read_dir(&self, path: &Path) -> io::Result<Vec<PathBuf>> {
            self.inner.read_dir(path)
        }
        fn exists(&self, path: &Path) -> io::Result<bool> {
            self.inner.exists(path)
        }
        fn sync_dir(&self, dir: &Path) -> io::Result<()> {
            self.inner.sync_dir(dir)
        }
        fn lock_exclusive(&self, path: &Path) -> io::Result<Box<dyn LockGuard>> {
            self.inner.lock_exclusive(path)
        }
    }

    struct FaultInjectingFile {
        inner: Arc<dyn VfsFile>,
        dir: PathBuf,
    }

    impl VfsFile for FaultInjectingFile {
        fn write_at(&self, offset: u64, buf: &[u8]) -> io::Result<()> {
            if writer_should_panic(&self.dir) {
                panic!("injected writer panic at {}", self.dir.display());
            }
            if append_should_fail(&self.dir) {
                return Err(io::Error::other("injected append failure"));
            }
            wait_while_stalled(&self.dir);
            self.inner.write_at(offset, buf)
        }
        fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<usize> {
            self.inner.read_at(offset, buf)
        }
        fn set_len(&self, len: u64) -> io::Result<()> {
            self.inner.set_len(len)
        }
        fn len(&self) -> io::Result<u64> {
            self.inner.len()
        }
        fn sync_data(&self) -> io::Result<()> {
            self.inner.sync_data()
        }
    }

    #[cfg(test)]
    #[allow(clippy::let_underscore_must_use, reason = "test scaffolding")]
    mod tests {
        use super::super::{queued_wal_err, wal_err};
        use super::*;
        use prkdb_core::wal::WalError;
        use prkdb_types::error::StorageError;

        #[test]
        fn invalid_record_batches_are_validation_errors() {
            for queued in [false, true] {
                let error = WalError::InvalidRecords("empty batch".into());
                let mapped = if queued {
                    queued_wal_err(error)
                } else {
                    wal_err(error)
                };
                assert!(matches!(mapped, StorageError::Validation(_)), "{mapped:?}");
            }
        }

        #[test]
        fn closed_errors_keep_their_submission_class() {
            assert!(matches!(
                wal_err(WalError::Closed),
                StorageError::WriteAbandoned(_)
            ));
            assert!(matches!(
                queued_wal_err(WalError::Closed),
                StorageError::WriteNotConfirmed(_)
            ));
        }

        use prkdb_core::vfs::StdVfs;
        use std::time::Duration;

        /// A file under `root`, created through a wrapper registered for `dir`.
        fn file_for(root: &Path, name: &str, dir: &Path) -> Arc<dyn VfsFile> {
            FaultInjectingVfs::new(Arc::new(StdVfs), dir.to_path_buf())
                .create(&root.join(name))
                .expect("create")
        }

        #[test]
        fn a_registered_directory_fails_its_writes_and_an_unregistered_one_does_not() {
            let root = tempfile::tempdir().unwrap();
            let armed_dir = root.path().join("armed");
            let armed_file = file_for(root.path(), "a", &armed_dir);
            let other_file = file_for(root.path(), "b", &root.path().join("other"));

            fail_append_at(&armed_dir);
            let failed = armed_file.write_at(0, b"x");
            let unaffected = other_file.write_at(0, b"y");
            clear_append_failure(&armed_dir);

            let error = failed.expect_err("an armed directory's write must fail");
            assert!(error.to_string().contains("injected append failure"));
            unaffected.expect("another directory's writes are untouched");
            armed_file
                .write_at(0, b"z")
                .expect("once cleared, writes pass again");
        }

        #[test]
        fn a_registered_directory_stalls_its_writes_until_cleared() {
            let root = tempfile::tempdir().unwrap();
            let dir = root.path().join("stalled");
            let file = file_for(root.path(), "a", &dir);
            let other_file = file_for(root.path(), "b", &root.path().join("free"));

            let guard = StallGuard::new(&dir);
            let (tx, rx) = std::sync::mpsc::channel();
            let writer = std::thread::spawn(move || {
                tx.send(file.write_at(0, b"x").is_ok()).unwrap();
            });
            assert!(
                rx.recv_timeout(Duration::from_millis(200)).is_err(),
                "the write must block while the stall is armed"
            );
            other_file
                .write_at(0, b"y")
                .expect("an unregistered directory does not stall");

            drop(guard);
            assert_eq!(
                rx.recv_timeout(Duration::from_secs(5)),
                Ok(true),
                "clearing the stall must release the blocked write"
            );
            writer.join().unwrap();
        }

        #[test]
        fn a_registered_directory_panics_on_write_and_an_unregistered_one_does_not() {
            let root = tempfile::tempdir().unwrap();
            let dir = root.path().join("panics");
            let file = file_for(root.path(), "a", &dir);
            let other_file = file_for(root.path(), "b", &root.path().join("calm"));

            panic_writer_at(&dir);
            let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _ = file.write_at(0, b"x");
            }));
            let unaffected = other_file.write_at(0, b"y");
            clear_writer_panic(&dir);

            assert!(outcome.is_err(), "an armed directory's write must panic");
            unaffected.expect("another directory's writes are untouched");
            file.write_at(0, b"x")
                .expect("once cleared, writes pass again");
        }
    }
}

/// Storage adapter backed by the single, globally ordered write-ahead log
/// ([`prkdb_core::wal::Wal`]).
///
/// Every mutating call encodes one [`Batch`] and appends it as one frame: one LSN, one
/// sync in `SyncMode::Durable`. The frame's keys are published into the in-memory index
/// by a commit hook that the WAL's writer thread runs in LSN order, after the frame is
/// durable (`Durable`) or written (`Fast`), so the live index always equals what recovery
/// would rebuild from the same log (STO-03). Recovery loads the newest valid index
/// checkpoint ([`Self::save_checkpoint`]) and replays the frames after it, or replays the
/// whole log when there is none ([`Self::last_recovery`] says which).
#[derive(Clone)]
pub struct WalStorageAdapter {
    /// Every handle a caller holds carries this; the background compaction task's never
    /// does. Declared before `inner` so it drops first: the last caller's handle waits
    /// here for a background run to let go of the adapter, and the log and its directory
    /// lock are released as that handle's drop returns.
    _guard: Option<Arc<HandleGuard>>,
    inner: Arc<WalStorageInner>,
}

/// What the background compaction task and the callers' handles share. Lives outside
/// `WalStorageInner`, so the task can consult it without keeping the adapter alive.
#[derive(Default)]
struct BackgroundGate {
    #[cfg(test)]
    queued: tokio::sync::Notify,
    state: parking_lot::Mutex<GateState>,
    idle: parking_lot::Condvar,
    /// `state.closing`, for the per-frame poll in a running compaction.
    closing: AtomicBool,
}

#[derive(Default)]
struct GateState {
    closing: bool,
    /// A background pass holds a strong reference to the adapter.
    running: bool,
}

/// Dropped with the last handle a caller holds: stops the background task and waits for
/// a pass in progress to drop its reference (a run stops within a frame of noticing).
struct HandleGuard(Arc<BackgroundGate>, #[cfg(feature = "chaos")] Arc<dyn Vfs>);

impl Drop for HandleGuard {
    fn drop(&mut self) {
        #[cfg(feature = "chaos")]
        self.1.shutdown_event("last handle");
        let mut state = self.0.state.lock();
        state.closing = true;
        self.0.closing.store(true, Ordering::Release);
        if state.running {
            let started = std::time::Instant::now();
            while state.running {
                self.0.idle.wait(&mut state);
            }
            // The WAL logs the rest of a slow shutdown itself ("WAL closed").
            info!(waited = ?started.elapsed(), "closing waited for a compaction to stop");
        }
        #[cfg(feature = "chaos")]
        {
            drop(state);
            self.1.shutdown_event("pass released");
        }
    }
}

/// Marks a claimed pass finished when its adapter has dropped, including on unwind.
struct PassDone(Arc<BackgroundGate>);

impl Drop for PassDone {
    fn drop(&mut self) {
        self.0.state.lock().running = false;
        self.0.idle.notify_all();
    }
}

/// Write-path accounting for [`WalStorageAdapter::write_path_health`], updated by the
/// commit hooks on the WAL writer thread (atomics only: a hook must not block).
#[derive(Debug, Default)]
struct PublishProgress {
    /// Appends handed to the writer and not yet disposed of by it (answered or dropped).
    in_flight: AtomicU64,
    /// Frames whose commit hook has run.
    frames: AtomicU64,
    /// Wall-clock millis of the last completed frame; 0 = never.
    last_publish_ms: AtomicU64,
    /// Whether the last health observation saw a stall, so `writer_stalls_total` counts
    /// each stall once, on the observation that first sees it.
    stall_observed: AtomicBool,
}

/// Counts one append as in flight from its admission until the writer is done with it.
/// Moved into the commit hook, so it is released when the hook runs or, if the writer
/// answers the request with an error instead, when the request is dropped.
struct InFlight(Arc<PublishProgress>);

impl InFlight {
    fn new(progress: Arc<PublishProgress>) -> Self {
        progress.in_flight.fetch_add(1, Ordering::AcqRel);
        Self(progress)
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        self.0.in_flight.fetch_sub(1, Ordering::AcqRel);
    }
}

/// key -> (LSN of the frame the value was read from, value).
type ValueCache = ShardedLruCache<Vec<u8>, (Lsn, CachedValue)>;

/// The largest value a cache hit copies while it holds the shard's lock.
const COPY_UNDER_LOCK_MAX: usize = 16 * 1024;

/// A cached value. Cloning one happens under a shard's lock, which blocks every thread
/// waiting for that shard, and a value can be `MAX_PAYLOAD_LEN` (64 MiB) long. So a large
/// value is shared, and copied by `into_vec` once the lock is free. A small one is copied
/// in place, which takes less time than sharing it would save.
#[derive(Clone, Debug)]
enum CachedValue {
    Small(Vec<u8>),
    Large(Arc<Vec<u8>>),
}

impl CachedValue {
    #[inline]
    fn into_vec(self) -> Vec<u8> {
        match self {
            Self::Small(value) => value,
            Self::Large(value) => Arc::unwrap_or_clone(value),
        }
    }
}

impl From<Vec<u8>> for CachedValue {
    #[inline]
    fn from(value: Vec<u8>) -> Self {
        if value.len() <= COPY_UNDER_LOCK_MAX {
            Self::Small(value)
        } else {
            Self::Large(Arc::new(value))
        }
    }
}

/// Refreshes `cache` from a committed frame's ops (see [`WalStorageAdapter::write`]).
async fn refresh_cache(cache: &ValueCache, mut ops: Vec<BatchOp>, loc: RecordLoc) {
    if ops.len() == 1 {
        match ops.pop().expect("one operation") {
            BatchOp::Put { key, value } => cache.put(key, (loc.lsn, value.into())).await,
            BatchOp::Delete { key } => cache.remove(&key).await,
            BatchOp::Event { .. } | BatchOp::OutboxPut { .. } | BatchOp::OutboxRemove { .. } => {}
        }
        return;
    }
    let overridden = overridden_ops(&ops);
    let mut deleted = Vec::new();
    let mut written = Vec::new();
    for (i, op) in ops.into_iter().enumerate() {
        if overridden.get(i) == Some(&true) {
            continue;
        }
        match op {
            BatchOp::Put { key, value } => written.push((key, (loc.lsn, value.into()))),
            BatchOp::Delete { key } => deleted.push(key),
            BatchOp::Event { .. } | BatchOp::OutboxPut { .. } | BatchOp::OutboxRemove { .. } => {}
        }
    }
    if !deleted.is_empty() {
        cache.remove_batch(deleted).await;
    }
    if !written.is_empty() {
        // In op order, so the last put of a key in this batch is what stays cached.
        cache.put_batch(written).await;
    }
}

struct WalStorageInner {
    config: StorageConfig,
    wal: Wal,
    /// key -> location of the frame holding its latest put. Written only by commit hooks,
    /// which the WAL writer runs in LSN order (STO-03).
    index: Arc<Index>,
    /// Held for write by a commit hook while it publishes one batch; for read while
    /// `snapshot_get_many` resolves its keys. Never held across an await.
    publish: Arc<parking_lot::RwLock<()>>,
    /// Highest LSN whose hook has run.
    applied_lsn: Arc<AtomicU64>,
    /// A validated memo: an entry is used only when its LSN equals the index's.
    cache: Arc<ValueCache>,
    outbox: Arc<LockFreeHashMap<String, RecordLoc>>,
    /// Collection-id allocation lock (`StorageAdapter::allocation_lock`), created at open.
    allocation: Arc<tokio::sync::Mutex<()>>,
    metrics: Arc<StorageMetrics>,
    transaction_barrier: Arc<RwLock<()>>,
    bounds: LivenessBounds,
    recovery: Arc<RecoveryManager>,
    /// The filesystem the log lives on; checkpoints are written through it too.
    vfs: Arc<dyn Vfs>,
    /// One `save_checkpoint` at a time (they share the temp file name for a given LSN).
    /// A compaction run holds it from its first checkpoint deletion to its fresh
    /// checkpoint, so no checkpoint is written in between (Task 2.15).
    checkpointing: parking_lot::Mutex<()>,
    /// One compaction run at a time. Taken before `checkpointing`.
    compacting: parking_lot::Mutex<()>,
    /// What the open that created this adapter did to rebuild the index.
    last_recovery: RecoveryStats,
    progress: Arc<PublishProgress>,
    /// The data-directory lock (STO-10). Last, so it drops after `wal`, whose drop closes
    /// the log and joins its writer: nothing writes the directory once it is released.
    _lock: Box<dyn LockGuard>,
}

fn dir_err(dir: &Path, e: std::io::Error) -> StorageError {
    StorageError::Internal(format!("{}: {e}", dir.display()))
}

/// Maps a WAL error onto the storage error a caller can act on (D12).
pub(crate) fn wal_err(e: WalError) -> StorageError {
    match e {
        WalError::Poisoned(reason) => StorageError::Internal(format!(
            "WAL poisoned: {reason}; reopen the database. The outcome of the write that \
                 failed is unknown: its frame may have reached the disk and reappear after \
                 the reopen"
        )),
        WalError::Closed => {
            StorageError::WriteAbandoned("the WAL is closed and accepts no more writes".to_string())
        }
        e @ (WalError::RecordTooLarge { .. }
        | WalError::EmptyRecord { .. }
        | WalError::InvalidRecords(_)) => StorageError::Validation(e.to_string()),
        e @ (WalError::CorruptSegment { .. }
        | WalError::ReplayFailed { .. }
        | WalError::UnsupportedFormat { .. }
        | WalError::Corruption(_)
        | WalError::ChecksumMismatch { .. }
        | WalError::Moved { .. }) => StorageError::Corruption(e.to_string()),
        e => StorageError::Internal(e.to_string()),
    }
}

/// Maps an error from awaiting an append the writer already owns (after
/// `append_reserved` returned `Ok`).
///
/// `Closed` here does not mean "nothing was written": the request's reply is dropped
/// unanswered when the writer thread dies outside the hook's `catch_unwind`, possibly
/// after `write_at` succeeded, and that frame replays on reopen. So it is
/// `WriteNotConfirmed`, never the definite `WriteAbandoned` that `wal_err` gives a
/// refusal before queueing.
pub(crate) fn queued_wal_err(e: WalError) -> StorageError {
    match e {
        WalError::Closed => StorageError::WriteNotConfirmed(
            "the WAL writer stopped before answering; the write may have landed".to_string(),
        ),
        e => wal_err(e),
    }
}

/// Event identity is independent of the operation position after compaction.
pub(super) fn event_id(lsn: Lsn, idx: u16, stream: &str) -> Result<String, WalError> {
    let seq = EventSeq::try_from_wal(lsn, idx)
        .ok_or_else(|| WalError::Corruption("event sequence out of range".into()))?;
    Ok(format!("{stream}:{seq}"))
}

/// The value a batch holds for `key`: the last op for it wins; `None` if the last op is a
/// delete or the batch never mentions the key (a stale location).
fn value_in_batch(ops: Vec<BatchOp>, key: &[u8]) -> Option<Vec<u8>> {
    ops.into_iter()
        .rev()
        .find_map(|op| match op {
            BatchOp::Put { key: k, value } if k == key => Some(Some(value)),
            BatchOp::Delete { key: k } if k == key => Some(None),
            _ => None,
        })
        .flatten()
}

/// Marks the puts and deletes that a later op of the batch overrides. Readers wait for
/// neither the index nor the cache, so these must not reach either, not even for a moment:
/// no commit ever held them. Empty unless the batch has both kinds: repeated deletes are
/// harmless, and repeated puts share one location, with `ShardedLruCache::put_batch`
/// keeping only the last of them.
fn overridden_ops(ops: &[BatchOp]) -> Vec<bool> {
    let puts = ops.iter().any(|op| matches!(op, BatchOp::Put { .. }));
    if !(puts && ops.iter().any(|op| matches!(op, BatchOp::Delete { .. }))) {
        return Vec::new();
    }
    let mut later = std::collections::HashSet::with_capacity(ops.len());
    let mut overridden: Vec<bool> = ops
        .iter()
        .rev()
        .map(|op| match op {
            BatchOp::Put { key, .. } | BatchOp::Delete { key } => !later.insert(key),
            BatchOp::Event { .. } | BatchOp::OutboxPut { .. } | BatchOp::OutboxRemove { .. } => {
                false
            }
        })
        .collect();
    overridden.reverse();
    overridden
}

/// How many times a read re-resolves a key whose frame compaction moved under it.
const STALE_READ_RETRIES: usize = 3;

/// A cache miss blocks on the file and never suspends, so a task reading many uncached
/// keys in a row would keep its worker to itself. This is its yield point, taken once the
/// task has used up its cooperative budget.
#[inline]
async fn yield_after_many_misses() {
    tokio::task::coop::consume_budget().await;
}

/// One attempt at reading a key from a location (see `WalStorageAdapter::read_at`).
enum ReadAt {
    Value(Option<Vec<u8>>),
    /// Compaction moved the frame: re-resolve the key and try again.
    Stale,
}

fn raft_key() -> Vec<u8> {
    let mut key = b"__raft_log/".to_vec();
    key.extend_from_slice(uuid::Uuid::new_v4().as_bytes());
    key
}

impl WalStorageAdapter {
    /// Return the exact scan limit, including a trailing run of dropped
    /// deletes. Never advance over an unreadable acknowledged frame.
    fn scan_changes(&self, offset: Lsn) -> Result<(Vec<Change>, Lsn), StorageError> {
        let below_floor = |floor: u64| offset != 0 && offset < floor;
        let floor = self.inner.wal.deletes_compacted_through();
        if below_floor(floor) {
            return Err(StorageError::CompactedCursor {
                cursor: offset,
                floor,
            });
        }
        let mut changes = Vec::new();
        let cap = self.inner.wal.acked_lsn();
        let mut visited = offset;
        let _flow = self
            .inner
            .wal
            .scan_from_loc_capped(
                offset.saturating_add(1),
                cap,
                None,
                &mut |loc, kind, payload| {
                    // Elided frames advance the cursor even though they have no operations.
                    visited = loc.lsn;
                    if kind != FrameKind::Batch {
                        return Ok(std::ops::ControlFlow::Continue(()));
                    }
                    for op in Batch::decode(payload)?.ops {
                        changes.push(match op {
                            BatchOp::OutboxPut { .. }
                            | BatchOp::OutboxRemove { .. }
                            | BatchOp::Event { .. } => continue,
                            BatchOp::Put { key, value } => Change::Put {
                                key,
                                value,
                                version: loc.lsn,
                            },
                            BatchOp::Delete { key } => Change::Delete {
                                key,
                                version: loc.lsn,
                            },
                        });
                    }
                    Ok(std::ops::ControlFlow::Continue(()))
                },
            )
            .map_err(wal_err)?;
        let floor = self.inner.wal.deletes_compacted_through();
        if below_floor(floor) {
            return Err(StorageError::CompactedCursor {
                cursor: offset,
                floor,
            });
        }
        if visited < cap && self.inner.wal.log_state().log_start <= cap {
            return Err(StorageError::Corruption(format!(
                "change scan ended at {visited} before acknowledged LSN {cap}"
            )));
        }
        Ok((changes, cap))
    }

    pub(crate) async fn acquire_transaction_write_guard(&self) -> OwnedRwLockWriteGuard<()> {
        self.inner.transaction_barrier.clone().write_owned().await
    }

    /// Create a builder for WalStorageAdapter
    pub fn builder(log_dir: PathBuf) -> WalStorageAdapterBuilder {
        WalStorageAdapterBuilder::new(log_dir)
    }

    /// Create a new WAL storage adapter with default configuration. Creates the directory
    /// if it is missing and recovers whatever log it holds.
    #[instrument(skip(config), fields(log_dir = %config.log_dir.display()))]
    pub fn new(config: WalConfig) -> Result<Self, StorageError> {
        Self::new_with_config(StorageConfig {
            wal: config,
            ..StorageConfig::default()
        })
    }

    /// Create a new WAL storage adapter with custom configuration. Creates the directory
    /// if it is missing and recovers whatever log it holds.
    #[instrument(skip(config), fields(log_dir = %config.wal.log_dir.display()))]
    pub fn new_with_config(config: StorageConfig) -> Result<Self, StorageError> {
        Self::open_inner(config, Arc::new(StdVfs))
    }

    /// Open a WAL storage adapter and rebuild its index by replaying the log.
    ///
    /// Creates the directory if it is missing, like every other constructor (it used to
    /// fail instead; nothing depended on that).
    #[instrument(skip(config), fields(log_dir = %config.log_dir.display()))]
    pub fn open(config: WalConfig) -> Result<Self, StorageError> {
        Self::new(config)
    }

    /// [`Self::open`], run on the blocking pool so a long replay does not stall a runtime
    /// worker.
    #[instrument(skip(config), fields(log_dir = %config.log_dir.display()))]
    pub async fn open_async(config: WalConfig) -> Result<Self, StorageError> {
        tokio::task::spawn_blocking(move || Self::open(config))
            .await
            .map_err(|e| StorageError::Internal(format!("WAL open task failed: {e}")))?
    }

    /// Opens on any `Vfs`: the harness passes `FaultFs`.
    pub fn open_with_vfs(config: StorageConfig, vfs: Arc<dyn Vfs>) -> Result<Self, StorageError> {
        Self::open_inner(config, vfs)
    }

    /// The one open path. Synchronous: `Wal::open` needs no runtime.
    fn open_inner(config: StorageConfig, vfs: Arc<dyn Vfs>) -> Result<Self, StorageError> {
        let log_dir = config.wal.log_dir.clone();
        info!("Opening WalStorageAdapter at {}", log_dir.display());
        #[cfg(test)]
        let vfs: Arc<dyn Vfs> = Arc::new(fault_injection::FaultInjectingVfs::new(
            vfs,
            log_dir.clone(),
        ));

        // The data-directory lock (STO-10), before anything else reads or writes the
        // directory, held until the last clone of this adapter drops (a refused open drops
        // it on return). The directory must exist to hold `LOCK`. It and every missing
        // ancestor are created durably (the parent of each synced), so nothing written
        // under them can be lost with an unsynced directory entry (STO-15).
        prkdb_core::vfs::create_dir_all_durable(vfs.as_ref(), &log_dir)
            .map_err(|e| dir_err(&log_dir, e))?;
        let lock = super::lock::lock_data_dir(vfs.as_ref(), &log_dir)?;

        // The open rules (spec 2b, D3): before `Wal::open`, so `FORMAT` exists before the
        // first segment, and a format-1 directory (no `FORMAT`, old files) is refused
        // before an empty log could be opened next to it and make the database look wiped.
        super::format::ensure_format(vfs.as_ref(), &log_dir, super::format::Kind::Kv)?;

        // Recovery (Task 2.14): the newest valid index checkpoint, then the frames after it;
        // a full replay when there is none or it does not fit the log.
        let start = std::time::Instant::now();
        let index = Index::default();
        let outbox = LockFreeHashMap::new();
        let (wal, recovered) = open_and_recover(
            vfs.clone(),
            &log_dir,
            WalOptions::from_config(&config.wal),
            &index,
            &outbox,
        )
        .map_err(wal_err)?;
        info!(
            checkpoint_lsn = ?recovered.checkpoint_lsn,
            checkpoint_entries = recovered.checkpoint_entries,
            frames_replayed = recovered.frames_replayed,
            frames_scanned = recovered.frames_scanned,
            truncated = ?recovered.truncated,
            rejected_checkpoints = recovered.rejected_checkpoints.len(),
            "recovered {} in {:?}",
            log_dir.display(),
            start.elapsed()
        );

        let metrics = Arc::new(StorageMetrics::new());
        let applied_lsn = wal.next_lsn().saturating_sub(1);
        let inner = WalStorageInner {
            wal,
            index: Arc::new(index),
            publish: Arc::new(parking_lot::RwLock::new(())),
            applied_lsn: Arc::new(AtomicU64::new(applied_lsn)),
            cache: Arc::new(ShardedLruCache::with_metrics(
                config.cache_capacity,
                metrics.clone(),
            )),
            outbox: Arc::new(outbox),
            allocation: Arc::new(tokio::sync::Mutex::new(())),
            metrics,
            transaction_barrier: Arc::new(RwLock::new(())),
            bounds: LivenessBounds::from_max_flush_ms(config.batching.max_flush_ms),
            recovery: Arc::new(RecoveryManager::new(vfs.clone(), log_dir)),
            vfs,
            checkpointing: parking_lot::Mutex::new(()),
            compacting: parking_lot::Mutex::new(()),
            last_recovery: recovered,
            progress: Arc::new(PublishProgress::default()),
            config,
            _lock: lock,
        };
        let gate = Arc::new(BackgroundGate::default());
        let adapter = Self {
            _guard: Some(Arc::new(HandleGuard(
                gate.clone(),
                #[cfg(feature = "chaos")]
                inner.vfs.clone(),
            ))),
            inner: Arc::new(inner),
        };
        adapter.spawn_background_compaction(gate);
        Ok(adapter)
    }

    /// Encodes `batch`, appends it as one frame, and publishes it into the index from
    /// the WAL writer thread (LSN order) before returning its location.
    /// Derive both index updates from the exact operations encoded in the frame.
    ///
    /// Admission and completion are timed separately, which is what makes the two error
    /// kinds honest: waiting for admission past the client bound is `WriteBackpressure`
    /// (nothing was queued), no answer after the request was queued is
    /// `WriteNotConfirmed` (the write is with the writer and may still land).
    async fn commit(&self, batch: &Batch) -> Result<RecordLoc, StorageError> {
        self.enqueue(batch).await?.await
    }

    /// The first half of [`Self::commit`]: returns as soon as the frame is queued to the
    /// writer thread, which appends frames in queue order, so the frame's place in the log
    /// is fixed when this returns. The returned future is the second half: the wait for
    /// the writer's answer (`StorageAdapter::submit_batch`).
    async fn enqueue(
        &self,
        batch: &Batch,
    ) -> Result<
        impl std::future::Future<Output = Result<RecordLoc, StorageError>> + Send + 'static,
        StorageError,
    > {
        let inner = &self.inner;
        let payload = batch
            .encode(&inner.config.wal.compression)
            .map_err(wal_err)?;
        enum Update {
            Put(Vec<u8>),
            Delete(Vec<u8>),
            Event(String, u16),
            Save(String),
            Remove(String),
        }
        let mut has_event = false;
        let overridden = overridden_ops(&batch.ops);
        let updates: Vec<_> = batch
            .ops
            .iter()
            .enumerate()
            .filter(|(i, _)| overridden.get(*i) != Some(&true))
            .map(|(_, op)| match op {
                BatchOp::Put { key, .. } => Update::Put(key.clone()),
                BatchOp::Delete { key } => Update::Delete(key.clone()),
                BatchOp::Event { stream, idx, .. } => {
                    has_event = true;
                    Update::Event(stream.clone(), *idx)
                }
                BatchOp::OutboxPut { id, .. } => Update::Save(id.clone()),
                BatchOp::OutboxRemove { id } => Update::Remove(id.clone()),
            })
            .collect();
        let (index, publish, applied) = (
            inner.index.clone(),
            inner.publish.clone(),
            inner.applied_lsn.clone(),
        );
        let (outbox_map, progress, metrics) = (
            inner.outbox.clone(),
            inner.progress.clone(),
            inner.metrics.clone(),
        );
        let bound = inner.bounds.client_bound;
        let reservation = match tokio::time::timeout(bound, inner.wal.reserve(payload.len())).await
        {
            Ok(r) => r.map_err(wal_err)?,
            Err(_) => {
                return Err(StorageError::WriteBackpressure(format!(
                    "WAL admission queue full for {}ms; nothing was written",
                    bound.as_millis()
                )))
            }
        };

        // Counted from here, not before `reserve`: a write still waiting for admission
        // is not queued, and must not show in `queue_depth`.
        let in_flight = InFlight::new(inner.progress.clone());
        let hook: CommitHook = Box::new(move |loc| {
            let _in_flight = in_flight;
            {
                let _visible = publish.write();
                let pinned = index.pin();
                for update in updates {
                    match update {
                        Update::Put(key) => {
                            pinned.insert(key, loc);
                        }
                        Update::Delete(key) => {
                            pinned.remove(&key);
                        }
                        Update::Event(stream, idx) => {
                            // The writer checked the LSN before append and synced before this hook.
                            let seq = EventSeq::from_wal(loc.lsn, idx);
                            outbox_map.pin().insert(format!("{stream}:{seq}"), loc);
                        }
                        Update::Save(id) => {
                            outbox_map.pin().insert(id, loc);
                        }
                        Update::Remove(id) => {
                            outbox_map.pin().remove(&id);
                        }
                    }
                }
                applied.store(loc.lsn, Ordering::Release);
            }
            let now = unix_millis();
            progress.frames.fetch_add(1, Ordering::AcqRel);
            progress.last_publish_ms.store(now, Ordering::Release);
            metrics.record_writer_publish(1, now);
        });

        // From here the writer owns the request: a timeout means "not confirmed", not
        // "not written".
        let pending = if has_event {
            inner.wal.append_reserved_event(reservation, payload, hook)
        } else {
            inner.wal.append_reserved(reservation, payload, Some(hook))
        }
        .map_err(wal_err)?;
        Ok(async move {
            match tokio::time::timeout(bound, pending).await {
                Ok(r) => r.map_err(queued_wal_err),
                Err(_) => Err(StorageError::WriteNotConfirmed(format!(
                    "no result from the WAL writer within {}ms",
                    bound.as_millis()
                ))),
            }
        })
    }

    /// Commits `ops` as one frame, then refreshes the cache from them. The cache is only
    /// a memo keyed by LSN, so this is never needed for correctness, only for the next
    /// read of a key just written.
    async fn write(&self, ops: Vec<BatchOp>) -> Result<RecordLoc, StorageError> {
        let batch = Batch { ops };
        let loc = self.commit(&batch).await?;
        refresh_cache(&self.inner.cache, batch.ops, loc).await;
        Ok(loc)
    }

    async fn write_event(
        &self,
        change: Option<BatchOp>,
        stream: &str,
        payload: &[u8],
    ) -> Result<EventSeq, StorageError> {
        let _guard = self.inner.transaction_barrier.read().await;
        let event = BatchOp::Event {
            idx: 0,
            stream: stream.into(),
            payload: payload.to_vec(),
        };
        let ops = match change {
            Some(op) => vec![op, event],
            None => vec![event],
        };
        let loc = self.write(ops).await?;
        Ok(EventSeq::from_wal(loc.lsn, 0))
    }

    async fn put_batch_impl(&self, entries: Vec<(Vec<u8>, Vec<u8>)>) -> Result<(), StorageError> {
        if entries.is_empty() {
            return Ok(());
        }
        let total_bytes: u64 = entries
            .iter()
            .map(|(key, value)| (key.len() + value.len()) as u64)
            .sum();
        self.inner.metrics.record_write(total_bytes);

        let ops = entries
            .into_iter()
            .map(|(key, value)| BatchOp::Put { key, value })
            .collect();
        self.write(ops).await.map(|_| ())
    }

    async fn delete_many_impl(&self, keys: Vec<Vec<u8>>) -> Result<(), StorageError> {
        if keys.is_empty() {
            return Ok(());
        }
        let total_bytes: u64 = keys.iter().map(|key| key.len() as u64).sum();
        self.inner
            .metrics
            .record_write_batch(keys.len() as u64, total_bytes);

        let ops = keys
            .into_iter()
            .map(|key| BatchOp::Delete { key })
            .collect();
        self.write(ops).await.map(|_| ())
    }

    pub(crate) async fn put_batch_unlocked(
        &self,
        entries: Vec<(Vec<u8>, Vec<u8>)>,
    ) -> Result<(), StorageError> {
        self.put_batch_impl(entries).await
    }

    pub(crate) async fn delete_many_unlocked(
        &self,
        keys: Vec<Vec<u8>>,
    ) -> Result<(), StorageError> {
        self.delete_many_impl(keys).await
    }

    /// Makes every write acknowledged so far durable (`Wal::sync`). In `SyncMode::Durable`
    /// they already are; in `Fast` this closes the window a power cut could take.
    pub async fn flush(&self) -> Result<(), StorageError> {
        #[cfg(test)]
        if fault_injection::flush_should_fail(&self.inner.config.wal.log_dir) {
            return Err(StorageError::Internal(format!(
                "injected flush failure at {}",
                self.inner.config.wal.log_dir.display()
            )));
        }

        self.inner.wal.sync().await.map_err(wal_err)?;
        Ok(())
    }

    /// Append a single Raft entry to the WAL
    ///
    /// Returns the LSN of the frame holding the entry.
    pub async fn append_raft_entry(&self, data: &[u8]) -> Result<u64, StorageError> {
        let ops = vec![BatchOp::Put {
            key: raft_key(),
            value: data.to_vec(),
        }];
        Ok(self.commit(&Batch { ops }).await?.lsn)
    }

    /// Append multiple Raft entries as one frame: one write and one sync for the batch.
    ///
    /// # Returns
    /// One LSN per entry, in input order. The whole batch is one frame, so every entry
    /// carries that frame's LSN.
    pub async fn append_raft_entries_batch(
        &self,
        entries: &[Vec<u8>],
    ) -> Result<Vec<u64>, StorageError> {
        if entries.is_empty() {
            return Ok(Vec::new());
        }
        let ops = entries
            .iter()
            .map(|data| BatchOp::Put {
                key: raft_key(),
                value: data.clone(),
            })
            .collect();
        let loc = self.commit(&Batch { ops }).await?;
        Ok(vec![loc.lsn; entries.len()])
    }

    /// Get a snapshot of current metrics
    ///
    /// The write-path gauges (`writer_healthy`, `write_queue_depth`,
    /// `write_queue_oldest_age_ms`, `writer_stalls_total`) are refreshed from
    /// [`Self::write_path_health`] first: the WAL computes its health on demand, so there
    /// is no background task to keep them current between reads.
    pub fn metrics(&self) -> prkdb_metrics::storage::MetricsSnapshot {
        self.write_path_health();
        self.inner.metrics.snapshot()
    }

    /// Get the recovery manager
    pub fn recovery(&self) -> Arc<RecoveryManager> {
        self.inner.recovery.clone()
    }

    /// Get all keys in the storage (for snapshotting)
    pub fn get_all_keys(&self) -> Vec<Vec<u8>> {
        let pinned = self.inner.index.pin();
        pinned.iter().map(|(key, _)| key.to_vec()).collect()
    }

    /// The cached value of `key` if it was read from the frame at `lsn`. Counts the hit or
    /// the miss.
    #[inline]
    fn cached(&self, key: &[u8], lsn: Lsn) -> Option<Vec<u8>> {
        let metrics = &self.inner.metrics;
        let Some((_, hit)) = self.inner.cache.get_if(key, |(at, _)| *at == lsn) else {
            metrics.record_cache_miss();
            return None;
        };
        let value = hit.into_vec();
        metrics.record_cache_hit();
        metrics.record_read((key.len() + value.len()) as u64);
        Some(value)
    }

    /// The value stored for `key` in the frame at `loc`: from the cache if it holds that
    /// exact LSN, otherwise read from the WAL (CRC, LSN and length verified) and cached.
    ///
    /// `Stale` when `loc` no longer names the key's frame because compaction moved it
    /// (Task 2.15): the WAL says `Moved`, or the frame no longer carries a put for the key
    /// while the index has moved on from `loc`. A frame without the key that the index
    /// still points at reads as absent (a stale or corrupt entry must not answer with
    /// another key's value).
    async fn read_at(&self, key: &[u8], loc: RecordLoc) -> Result<ReadAt, StorageError> {
        if let Some(value) = self.cached(key, loc.lsn) {
            return Ok(ReadAt::Value(Some(value)));
        }
        yield_after_many_misses().await;
        self.read_uncached(key, loc)
    }

    // Keep WAL reads and batch decoding out of the cache-hit path.
    #[inline(never)]
    fn read_uncached(&self, key: &[u8], loc: RecordLoc) -> Result<ReadAt, StorageError> {
        let metrics = &self.inner.metrics;
        let payload = match self.inner.wal.read(loc) {
            Ok(payload) => payload,
            Err(WalError::Moved { .. }) => return Ok(ReadAt::Stale),
            Err(e) => return Err(wal_err(e)),
        };
        let batch = Batch::decode(&payload).map_err(wal_err)?;
        let Some(value) = value_in_batch(batch.ops, key) else {
            let current = self.inner.index.pin().get(key).copied();
            return Ok(if current == Some(loc) {
                ReadAt::Value(None)
            } else {
                ReadAt::Stale
            });
        };
        metrics.record_read((key.len() + value.len()) as u64);
        self.inner
            .cache
            .store(key.to_vec(), (loc.lsn, value.clone().into()));
        Ok(ReadAt::Value(Some(value)))
    }

    /// [`Self::read_at`], re-resolving `key` through the index and retrying (up to
    /// [`STALE_READ_RETRIES`] times) when compaction moved its frame. A key the index no
    /// longer holds reads as absent; one whose location is still stale after the retries
    /// is reported as corruption.
    #[inline]
    async fn read_value(
        &self,
        key: &[u8],
        loc: RecordLoc,
    ) -> Result<Option<Vec<u8>>, StorageError> {
        if let Some(value) = self.cached(key, loc.lsn) {
            return Ok(Some(value));
        }
        yield_after_many_misses().await;
        self.read_missed(key, loc)
    }

    /// [`Self::read_value`] once the cache has missed at `loc`.
    #[inline(never)]
    fn read_missed(&self, key: &[u8], mut loc: RecordLoc) -> Result<Option<Vec<u8>>, StorageError> {
        for attempt in 0..=STALE_READ_RETRIES {
            if attempt > 0 {
                if let Some(value) = self.cached(key, loc.lsn) {
                    return Ok(Some(value));
                }
            }
            if let ReadAt::Value(value) = self.read_uncached(key, loc)? {
                return Ok(value);
            }
            match self.inner.index.pin().get(key).copied() {
                Some(now) => loc = now,
                None => return Ok(None),
            }
        }
        Err(StorageError::Corruption(format!(
            "the location of a key is still stale after {STALE_READ_RETRIES} retries: \
             {loc:?} in {}",
            self.inner.config.wal.log_dir.display()
        )))
    }

    /// The index entries whose key satisfies `keep`, sorted by key. The index guard is
    /// released before this returns, so callers can await while reading the values.
    fn locations_where(&self, keep: impl Fn(&[u8]) -> bool) -> Vec<(Vec<u8>, RecordLoc)> {
        let mut hits: Vec<(Vec<u8>, RecordLoc)> = {
            let pinned = self.inner.index.pin();
            pinned
                .iter()
                .filter(|(key, _)| keep(key))
                .map(|(key, loc)| (key.clone(), *loc))
                .collect()
        };
        hits.sort_by(|a, b| a.0.cmp(&b.0));
        hits
    }

    async fn read_all(
        &self,
        hits: Vec<(Vec<u8>, RecordLoc)>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, StorageError> {
        let mut rows = Vec::with_capacity(hits.len());
        for (key, loc) in hits {
            if let Some(value) = self.read_value(&key, loc).await? {
                rows.push((key, value));
            }
        }
        Ok(rows)
    }

    /// Read several keys as of a single instant.
    ///
    /// # Why `get_many` is not this
    ///
    /// `get_many` takes no barrier, so a batch write landing midway through is visible to
    /// some of its keys and not others. Reading `a` and `b` while another task commits
    /// `{a, b}` as one batch could therefore observe the old `a` with the new `b` — the
    /// money-disappears symptom that spec S-03 was filed for.
    ///
    /// This resolves every key to a location while holding the publication lock for read,
    /// which excludes the commit hooks that publish batches, so every key is observed on
    /// the same side of every batch commit. The values are then read from those fixed
    /// locations, with no lock held across an await.
    ///
    /// # What this is not
    ///
    /// Not a transaction and not MVCC. It gives an atomic read, not a repeatable one. For
    /// read-modify-write, use a `Serializable` transaction.
    ///
    /// # Compaction
    ///
    /// If compaction moves one of the resolved frames before it is read, re-resolving that
    /// key alone could pair a newer value with the other keys' older ones, so the whole
    /// snapshot is taken again, at a later instant (up to [`STALE_READ_RETRIES`] times).
    pub async fn snapshot_get_many(
        &self,
        keys: Vec<Vec<u8>>,
    ) -> Result<Vec<Option<Vec<u8>>>, StorageError> {
        'snapshot: for _ in 0..=STALE_READ_RETRIES {
            let locations: Vec<Option<RecordLoc>> = {
                let _visible = self.inner.publish.read();
                let pinned = self.inner.index.pin();
                keys.iter().map(|key| pinned.get(key).copied()).collect()
            };
            let mut values = Vec::with_capacity(keys.len());
            for (key, loc) in keys.iter().zip(locations) {
                values.push(match loc {
                    Some(loc) => match self.read_at(key, loc).await? {
                        ReadAt::Value(value) => value,
                        ReadAt::Stale => continue 'snapshot,
                    },
                    None => None,
                });
            }
            return Ok(values);
        }
        Err(StorageError::Corruption(format!(
            "snapshot read: a location is still stale after {STALE_READ_RETRIES} retries in {}",
            self.inner.config.wal.log_dir.display()
        )))
    }

    /// Highest LSN that is both published into the index and visible to
    /// `get_changes_since` (`min(applied, acked)`).
    ///
    /// A hook publishes a frame just before the writer answers its caller, so the index
    /// can briefly be ahead of what `get_changes_since` (capped at the WAL's acked
    /// watermark) exposes. Taking the minimum means a consumer that sets its cursor to
    /// this value never skips a change it has not been shown yet.
    ///
    /// Exposed so a wrapper holding several adapters can record the maximum across all of
    /// them in a merged snapshot header.
    pub fn max_offset(&self) -> u64 {
        let applied = self.inner.applied_lsn.load(Ordering::Acquire);
        applied.min(self.inner.wal.acked_lsn())
    }

    /// Highest LSN that is durable on disk: everything at or below it survives a power
    /// cut. Equal to [`Self::max_offset`] in `SyncMode::Durable`; may trail it in `Fast`
    /// until the next periodic sync or [`Self::flush`].
    pub fn durable_lsn(&self) -> u64 {
        self.inner.wal.durable_lsn()
    }

    /// Get the log directory path
    pub fn get_log_dir(&self) -> PathBuf {
        self.inner.config.wal.log_dir.clone()
    }

    /// Makes everything acknowledged so far durable, then writes a snapshot of the index
    /// so the next open replays only the frames after it (Task 2.14).
    ///
    /// The snapshot is fuzzy, and writers are never paused: `covered` is the highest
    /// published LSN when the snapshot starts (every frame at or below it is reflected in
    /// the index), then the index is copied while writes continue, so entries published
    /// meanwhile may or may not be in it. Recovery replays every frame above `covered` on
    /// top, in LSN order, which makes the result exactly the full replay's (spec 2d:
    /// `recover(checkpoint, wal) == recover(∅, wal)`).
    ///
    /// Only durable frames are referenced: the log is synced after the copy and before the
    /// file is written, and the sync's durable watermark must cover `covered` and every
    /// entry's LSN, so in `SyncMode::Fast` the snapshot never points at a frame a power
    /// cut could still take. The file is written atomically (see
    /// [`checkpoint::write_checkpoint`]) and replaces the previous one.
    ///
    /// Blocks the calling thread for the copy and the fsyncs; async callers use
    /// [`Self::save_checkpoint_async`].
    ///
    /// While a compaction run is in progress this fails at once instead of waiting for it:
    /// the run deletes every checkpoint before its first rename and writes a fresh one when
    /// it finishes (Task 2.15).
    pub fn save_checkpoint(&self) -> Result<(), StorageError> {
        if self.inner.compacting.is_locked() {
            return Err(StorageError::Internal(
                "checkpoint not written: a WAL compaction run is in progress, and it writes \
                 a fresh checkpoint when it finishes"
                    .to_string(),
            ));
        }
        let _one_at_a_time = self.inner.checkpointing.lock();
        self.write_checkpoint_locked()
    }

    /// [`Self::save_checkpoint`]'s work; the caller holds `checkpointing`.
    fn write_checkpoint_locked(&self) -> Result<(), StorageError> {
        let inner = &self.inner;

        // Acquire pairs with the hook's Release store: every insert and remove of every
        // frame up to `covered` is visible to the copy below.
        let covered = inner.applied_lsn.load(Ordering::Acquire);
        let mut entries: Vec<(Vec<u8>, RecordLoc)> = {
            let pinned = inner.index.pin();
            pinned
                .iter()
                .map(|(key, loc)| (key.clone(), *loc))
                .collect()
        };
        // Sorted, so the same index always encodes to the same bytes.
        entries.sort_unstable_by(|a, b| a.0.cmp(&b.0));

        let mut outbox: Vec<_> = inner
            .outbox
            .pin()
            .iter()
            .map(|(id, loc)| (id.as_bytes().to_vec(), *loc))
            .collect();
        outbox.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        let durable = inner.wal.sync_blocking().map_err(wal_err)?;
        let newest = entries
            .iter()
            .chain(&outbox)
            .map(|(_, loc)| loc.lsn)
            .max()
            .unwrap_or(0)
            .max(covered);
        if durable < newest {
            // Unreachable while hooks run on the writer thread before it serves the sync;
            // checked because a checkpoint referencing a frame that is not durable would
            // outlive that frame after a power cut.
            return Err(StorageError::Internal(format!(
                "checkpoint not written: the log is durable to LSN {durable}, but the \
                 snapshot references LSN {newest}"
            )));
        }
        checkpoint::write_indexes(
            inner.vfs.as_ref(),
            &inner.config.wal.log_dir,
            covered,
            &entries,
            &outbox,
        )?;
        Ok(())
    }

    /// [`Self::save_checkpoint`] for async callers: runs on tokio's blocking pool, so the
    /// index copy, the encode and the fsyncs do not hold a runtime worker. Outside a tokio
    /// runtime it runs inline (there is no worker to protect, and no pool to run on).
    pub async fn save_checkpoint_async(&self) -> Result<(), StorageError> {
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return self.save_checkpoint();
        };
        let this = self.clone();
        runtime
            .spawn_blocking(move || this.save_checkpoint())
            .await
            .map_err(|e| StorageError::Internal(format!("checkpoint task failed: {e}")))?
    }

    /// Compacts the log: rewrites the sealed segments keeping only live records, removes
    /// the leading segments left with none, and writes a fresh checkpoint (Task 2.15; the
    /// design, its crash-safety argument and what change-stream consumers see afterwards
    /// are in [`compaction`]'s module docs).
    ///
    /// Writers are never paused: the run reads and rewrites sealed segments only, off the
    /// WAL writer thread, and asks the writer for at most one sync per batch of rewrites,
    /// and none when everything the rewrites rely on is already durable. Readers racing a
    /// segment swap re-resolve their location and retry. Runs on tokio's blocking pool
    /// (inline outside a runtime); one run at a time, and `save_checkpoint` refuses while
    /// one is in progress.
    ///
    /// Not on Windows: a rewrite is renamed over a segment file the log holds open, which
    /// Windows refuses. There this logs and returns an empty report.
    pub async fn compact(&self) -> Result<CompactionReport, StorageError> {
        self.compact_with_hook(|_| Ok(())).await
    }

    /// [`Self::compact`] for callers that are not async; blocks the calling thread.
    pub fn compact_blocking(&self) -> Result<CompactionReport, StorageError> {
        self.compact_inner(&mut |_| Ok(()), &|| false)
    }

    /// [`Self::compact`] with a hook called after every step of the run
    /// ([`CompactionStep`]); an `Err` from it aborts the run right there. For crash tests,
    /// which cut power at a chosen step.
    #[doc(hidden)]
    pub async fn compact_with_hook<F>(&self, hook: F) -> Result<CompactionReport, StorageError>
    where
        F: FnMut(CompactionStep) -> Result<(), String> + Send + 'static,
    {
        self.compact_with_hook_until(hook, Arc::new(AtomicBool::new(false)))
            .await
    }

    /// [`Self::compact_with_hook`] that also stops early once `stop` is set, as a
    /// background run does when the adapter closes. For tests of the stop path.
    #[doc(hidden)]
    pub async fn compact_with_hook_until<F>(
        &self,
        mut hook: F,
        stop: Arc<AtomicBool>,
    ) -> Result<CompactionReport, StorageError>
    where
        F: FnMut(CompactionStep) -> Result<(), String> + Send + 'static,
    {
        let stopped = move || stop.load(Ordering::Acquire);
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return self.compact_inner(&mut hook, &stopped);
        };
        let this = self.clone();
        runtime
            .spawn_blocking(move || this.compact_inner(&mut hook, &stopped))
            .await
            .map_err(|e| StorageError::Internal(format!("compaction task failed: {e}")))?
    }

    /// The change-stream compaction floor: the highest LSN of a delete compaction dropped
    /// (0 = none). `get_changes_since` refuses a non-zero cursor below it
    /// ([`StorageError::CompactedCursor`]); see `get_changes_since` for what a consumer
    /// does then.
    pub fn compaction_floor(&self) -> u64 {
        self.inner.wal.deletes_compacted_through()
    }

    fn compaction_ctx<'a>(&'a self, stop: &'a dyn Fn() -> bool) -> compaction::Ctx<'a> {
        let inner = &self.inner;
        compaction::Ctx {
            wal: &inner.wal,
            index: &inner.index,
            outbox: &inner.outbox,
            vfs: inner.vfs.as_ref(),
            log_dir: &inner.config.wal.log_dir,
            compression: &inner.config.wal.compression,
            tombstone_retention_lsns: inner.config.compaction.tombstone_retention_lsns,
            max_bytes_per_sec: inner.config.compaction.max_bytes_per_sec,
            release_record_bytes: compaction::RELEASE_RECORD_BYTES,
            stop,
        }
    }

    fn compact_inner(
        &self,
        hook: &mut dyn FnMut(CompactionStep) -> Result<(), String>,
        stop: &dyn Fn() -> bool,
    ) -> Result<CompactionReport, StorageError> {
        if cfg!(windows) {
            info!("WAL compaction is not supported on Windows (a segment is renamed over while open); skipped");
            return Ok(CompactionReport::default());
        }
        let inner = &self.inner;
        let _one_run = inner.compacting.lock();
        let _no_checkpoints_meanwhile = inner.checkpointing.lock();
        compaction::run(&self.compaction_ctx(stop), hook, &|| {
            self.write_checkpoint_locked()
        })
    }

    /// Starts the background compaction task (see [`CompactionConfig`]) when a tokio
    /// runtime exists. Between checks the task holds only a weak reference, so it never
    /// keeps the adapter (or its data-directory lock) alive. A pass holds a strong one;
    /// the last caller's handle, as it drops, tells the pass to stop (it stops within a
    /// frame) and waits for it to let go, so a reopen right after the drop never finds the
    /// directory locked.
    fn spawn_background_compaction(&self, gate: Arc<BackgroundGate>) {
        let interval = self.inner.config.compaction.min_interval;
        if interval.is_zero()
            || self.inner.config.compaction.min_wal_size_bytes == u64::MAX
            || cfg!(windows)
        {
            return;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let weak = Arc::downgrade(&self.inner);
        runtime.spawn(async move {
            loop {
                tokio::time::sleep(interval).await;
                if gate.closing.load(Ordering::Acquire) {
                    return;
                }
                // Queued work must not pin the directory. The last handle
                // may itself be occupying the last blocking worker.
                let pending = weak.clone();
                let pass_gate = gate.clone();
                let pass = tokio::task::spawn_blocking(move || {
                    // Claim only on a running worker and before upgrading.
                    // A concurrent last drop either closed the gate already
                    // or will wait for this pass to relinquish the adapter.
                    {
                        let mut state = pass_gate.state.lock();
                        if state.closing {
                            return Ok(None);
                        }
                        state.running = true;
                    }
                    // Declare before the adapter so unwinding drops it last.
                    let _done = PassDone(pass_gate.clone());
                    let Some(inner) = pending.upgrade() else {
                        return Ok(None);
                    };
                    let adapter = WalStorageAdapter {
                        _guard: None,
                        inner,
                    };
                    adapter
                        .background_compaction_pass(&|| pass_gate.closing.load(Ordering::Acquire))
                });
                #[cfg(test)]
                gate.queued.notify_one();
                match pass.await {
                    Ok(Ok(Some(report))) => info!(?report, "background WAL compaction ran"),
                    Ok(Ok(None)) => {}
                    Ok(Err(e)) => tracing::warn!(error = %e, "background WAL compaction failed"),
                    Err(e) => tracing::warn!(error = %e, "background WAL compaction task failed"),
                }
            }
        });
    }

    /// One background check: compacts if the thresholds are met.
    fn background_compaction_pass(
        &self,
        stop: &dyn Fn() -> bool,
    ) -> Result<Option<CompactionReport>, StorageError> {
        let config = &self.inner.config.compaction;
        let total = self.inner.wal.log_bytes().map_err(wal_err)?;
        if total < config.min_wal_size_bytes || stop() {
            return Ok(None);
        }
        let (sealed, reclaimable) = compaction::reclaimable(&self.compaction_ctx(stop))?;
        if sealed == 0 || (reclaimable as f64) < config.min_dead_ratio * sealed as f64 {
            return Ok(None);
        }
        self.compact_inner(&mut |_| Ok(()), stop).map(Some)
    }

    /// What the open that created this adapter did to rebuild its index: the checkpoint
    /// it loaded (if any), how many frames it replayed, the torn tail it truncated, and
    /// any checkpoint it ignored and why. Also logged at `info` on open.
    pub fn last_recovery(&self) -> &RecoveryStats {
        &self.inner.last_recovery
    }

    /// Take a full snapshot of the database
    ///
    /// This captures the current state of the database (all key-value pairs)
    /// and writes it to the specified path.
    ///
    /// Returns the max_offset that this snapshot corresponds to.
    pub async fn take_snapshot(
        &self,
        path: &Path,
        compression: CompressionType,
    ) -> Result<u64, StorageError> {
        let max_offset = self.max_offset();
        let keys = self.get_all_keys();
        let count = keys.len() as u64;

        info!(
            "Starting snapshot: {} keys, max_offset={}",
            count, max_offset
        );

        // Producer-Consumer pattern: Use a blocking task for file I/O
        // to avoid blocking the async runtime.
        let (tx, mut rx) = tokio::sync::mpsc::channel::<(Vec<u8>, Vec<u8>)>(1024);
        let writer_path = path.to_path_buf();

        let write_task = tokio::task::spawn_blocking(move || -> Result<(), StorageError> {
            let header = SnapshotHeader::new(max_offset, count, compression);
            let mut writer = SnapshotWriter::new(&writer_path, header)?;

            while let Some((key, val)) = rx.blocking_recv() {
                writer.write_entry(&key, &val)?;
            }
            writer.finish()?;
            Ok(())
        });

        for key in keys {
            // May see updates newer than `max_offset`; replay applies them idempotently.
            if let Some(val) = self.get(&key).await? {
                if tx.send((key, val)).await.is_err() {
                    return Err(StorageError::Internal(
                        "Snapshot writer task failed".to_string(),
                    ));
                }
            }
        }
        drop(tx); // Signal completion

        match write_task.await {
            Ok(res) => res?,
            Err(e) => {
                return Err(StorageError::Internal(format!(
                    "Snapshot task join error: {}",
                    e
                )))
            }
        }

        info!("Snapshot completed successfully");
        Ok(max_offset)
    }

    /// State of the write path, for health and readiness probes.
    ///
    /// Computed on demand from the WAL's own state and a few atomics: there is no
    /// watchdog task, so an idle adapter performs no wakeups at all. Synchronous and
    /// non-blocking apart from the WAL's uncontended health read lock: a probe that can
    /// block turns a stalled writer into a stalled health check.
    ///
    /// Each call also refreshes the `StorageMetrics` write-path gauges, and counts a stall
    /// in `writer_stalls_total` the first time an observation sees it (a stall nobody
    /// observes is not counted).
    pub fn write_path_health(&self) -> WritePathHealth {
        let progress = &self.inner.progress;
        let wal_health = self.inner.wal.health();
        let stalled = matches!(wal_health, WalHealth::Stalled { .. });
        let was_stalled = progress.stall_observed.swap(stalled, Ordering::AcqRel);
        if stalled && !was_stalled {
            self.inner.metrics.record_writer_stall();
        }
        let (healthy, reason, oldest_unpublished_age_ms) = match wal_health {
            WalHealth::Healthy => (true, None, 0),
            WalHealth::Stalled {
                queued_bytes,
                oldest_ms,
            } => (
                false,
                Some(format!(
                    "WAL writer stalled: {queued_bytes} byte(s) queued, oldest waiting \
                     {oldest_ms}ms with no batch completed"
                )),
                oldest_ms,
            ),
            WalHealth::Poisoned(reason) => (false, Some(reason), 0),
            WalHealth::Closed => (false, Some("WAL closed".to_string()), 0),
        };
        let last = progress.last_publish_ms.load(Ordering::Acquire);
        let queue_depth = progress.in_flight.load(Ordering::Acquire);
        let metrics = &self.inner.metrics;
        metrics.set_writer_healthy(healthy);
        metrics.set_write_queue(queue_depth, oldest_unpublished_age_ms);
        WritePathHealth {
            healthy,
            reason,
            queue_depth,
            oldest_unpublished_age_ms,
            last_publish_age_ms: (last != 0).then(|| unix_millis().saturating_sub(last)),
            publishes_total: progress.frames.load(Ordering::Acquire),
            direct_appends_total: 0,
        }
    }
}

#[async_trait::async_trait]
impl StorageAdapter for WalStorageAdapter {
    fn allocation_lock(&self) -> Option<Arc<tokio::sync::Mutex<()>>> {
        Some(self.inner.allocation.clone())
    }

    async fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, StorageError> {
        let loc = self.inner.index.pin().get(key).copied();
        let Some(loc) = loc else {
            // Not served from the cache either: count it as a miss, as before.
            self.inner.metrics.record_cache_miss();
            return Ok(None);
        };
        // Written out rather than awaiting `read_value`: the trait allocates this future
        // on every call, and awaiting would store the key and the location in it twice.
        if let Some(value) = self.cached(key, loc.lsn) {
            return Ok(Some(value));
        }
        yield_after_many_misses().await;
        self.read_missed(key, loc)
    }

    /// Put a key-value pair: one frame.
    async fn put(&self, key: &[u8], value: &[u8]) -> Result<(), StorageError> {
        let _guard = self.inner.transaction_barrier.read().await;
        self.put_batch_impl(vec![(key.to_vec(), value.to_vec())])
            .await
    }

    /// Put several key-value pairs as one frame: one write and one sync, and visible
    /// together (decision record risk 4).
    async fn put_batch(&self, entries: Vec<(Vec<u8>, Vec<u8>)>) -> Result<(), StorageError> {
        let _guard = self.inner.transaction_barrier.read().await;
        self.put_batch_impl(entries).await
    }

    /// Put multiple key-value pairs as one frame.
    async fn put_many(&self, items: Vec<(Vec<u8>, Vec<u8>)>) -> Result<(), StorageError> {
        let _guard = self.inner.transaction_barrier.read().await;
        if items.is_empty() {
            return Ok(());
        }
        let total_bytes: u64 = items.iter().map(|(k, v)| (k.len() + v.len()) as u64).sum();
        self.inner
            .metrics
            .record_write_batch(items.len() as u64, total_bytes);

        let ops = items
            .into_iter()
            .map(|(key, value)| BatchOp::Put { key, value })
            .collect();
        self.write(ops).await.map(|_| ())
    }

    /// Delete a key
    async fn delete(&self, key: &[u8]) -> Result<(), StorageError> {
        let _guard = self.inner.transaction_barrier.read().await;
        self.delete_many_impl(vec![key.to_vec()]).await
    }

    async fn flush(&self) -> Result<(), StorageError> {
        WalStorageAdapter::flush(self).await
    }

    /// Retrieve multiple records by key: `get` per key.
    ///
    /// # Example
    ///
    /// ```rust
    /// use prkdb::storage::WalStorageAdapter;
    /// use prkdb_core::wal::WalConfig;
    /// use prkdb::prelude::*;
    /// use std::sync::Arc;
    ///
    /// # tokio::runtime::Runtime::new().unwrap().block_on(async {
    /// let dir = tempfile::tempdir().unwrap();
    /// let config = WalConfig {
    ///     log_dir: dir.path().to_path_buf(),
    ///     ..WalConfig::test_config()
    /// };
    ///
    /// let adapter = WalStorageAdapter::new(config).unwrap();
    ///
    /// // Put some data
    /// adapter.put(b"key1", b"value1").await.unwrap();
    /// adapter.put(b"key2", b"value2").await.unwrap();
    ///
    /// // Get many
    /// let ids = vec![b"key1".to_vec(), b"key2".to_vec()];
    /// let results = adapter.get_many(ids).await.unwrap();
    ///
    /// assert_eq!(results[0], Some(b"value1".to_vec()));
    /// assert_eq!(results[1], Some(b"value2".to_vec()));
    /// # });
    /// ```
    async fn get_many(&self, keys: Vec<Vec<u8>>) -> Result<Vec<Option<Vec<u8>>>, StorageError> {
        let mut values = Vec::with_capacity(keys.len());
        for key in &keys {
            values.push(self.get(key).await?);
        }
        Ok(values)
    }

    /// Delete several keys as one frame.
    async fn delete_many(&self, keys: Vec<Vec<u8>>) -> Result<(), StorageError> {
        let _guard = self.inner.transaction_barrier.read().await;
        self.delete_many_impl(keys).await
    }

    /// Waits for the writer to process every request queued before this call: a `Sync`
    /// request, which the writer handles only after committing (and publishing) the
    /// appends ahead of it. A poisoned or closed log publishes nothing more, so those
    /// answers settle the earlier writes too.
    async fn barrier(&self) -> Result<(), StorageError> {
        #[cfg(test)]
        fault_injection::barrier_entered(&self.inner.config.wal.log_dir);
        let bound = self.inner.bounds.client_bound;
        match tokio::time::timeout(bound, self.inner.wal.sync()).await {
            Ok(Ok(_) | Err(WalError::Poisoned(_)) | Err(WalError::Closed)) => Ok(()),
            Ok(Err(error)) => Err(wal_err(error)),
            Err(_) => Err(StorageError::WriteNotConfirmed(format!(
                "WAL settlement was not confirmed within {}ms; earlier writes may still land",
                bound.as_millis()
            ))),
        }
    }

    /// A batch is one frame.
    fn atomic_batches(&self) -> bool {
        true
    }

    /// The limits [`Batch::encode`] (the uncompressed ops) and the WAL (the frame payload)
    /// enforce. Without compression the payload is the ops and a header; with it, only a
    /// batch just under the limit that does not compress can still be refused later.
    fn check_batch_size(
        &self,
        puts: usize,
        deletes: usize,
        bytes: usize,
    ) -> Result<(), StorageError> {
        use prkdb_core::wal::{frame::MAX_PAYLOAD_LEN, CompressionType};
        let compression = self.inner.config.wal.compression.compression_type;
        let header = if compression == CompressionType::None {
            Batch::HEADER_LEN
        } else {
            0
        };
        // These are caller-supplied counts, not necessarily lengths of real
        // buffers. Each contributes at least one byte. Bounding them first
        // keeps 4 + 9*puts + 5*deletes + bytes + header safe even on 32 bits.
        if puts.max(deletes).max(bytes) > MAX_PAYLOAD_LEN {
            return Err(StorageError::Validation(format!(
                "a write of {puts} puts, {deletes} deletes and {bytes} data bytes exceeds the \
                 {MAX_PAYLOAD_LEN}-byte (64 MiB) limit of one atomic write; nothing was written; \
                 split it into smaller writes"
            )));
        }
        let len = Batch::raw_len(puts, deletes, bytes) + header;
        if len <= MAX_PAYLOAD_LEN {
            return Ok(());
        }
        Err(StorageError::Validation(format!(
            "a write of {} records encodes to {len} bytes, over the {MAX_PAYLOAD_LEN}-byte \
             (64 MiB) limit of one atomic write; nothing was written; split it into smaller \
             writes",
            puts + deletes
        )))
    }

    /// One frame for all of `ops`, puts and deletes together; ordered when the frame is
    /// queued to the writer, acknowledged when the writer answers (as `put_batch`).
    async fn submit_batch(
        &self,
        ops: Vec<prkdb_types::storage::WriteOp>,
    ) -> Result<prkdb_types::storage::WriteAck, StorageError> {
        use prkdb_types::storage::WriteOp;
        if ops.is_empty() {
            return Ok(prkdb_types::storage::WriteAck::Done);
        }
        // Held until the ack, as `put` holds it for its whole write.
        let guard = self.inner.transaction_barrier.clone().read_owned().await;
        let total_bytes: u64 = ops
            .iter()
            .map(|op| match op {
                WriteOp::Put { key, value } => (key.len() + value.len()) as u64,
                WriteOp::Delete { key } => key.len() as u64,
            })
            .sum();
        self.inner
            .metrics
            .record_write_batch(ops.len() as u64, total_bytes);
        let batch = Batch {
            ops: ops
                .into_iter()
                .map(|op| match op {
                    WriteOp::Put { key, value } => BatchOp::Put {
                        key: key.into(),
                        value: value.into(),
                    },
                    WriteOp::Delete { key } => BatchOp::Delete { key: key.into() },
                })
                .collect(),
        };
        let ack = self.enqueue(&batch).await?;
        // Only the cache is needed after the ack: one shared refcount, not the handle's two.
        let cache = self.inner.cache.clone();
        Ok(prkdb_types::storage::WriteAck::pending(async move {
            let _guard = guard;
            let loc = ack.await?;
            refresh_cache(&cache, batch.ops, loc).await;
            Ok(())
        }))
    }

    async fn event_append(&self, stream: &str, payload: &[u8]) -> Result<EventSeq, StorageError> {
        self.write_event(None, stream, payload).await
    }

    async fn put_with_event(
        &self,
        key: &[u8],
        value: &[u8],
        stream: &str,
        payload: &[u8],
    ) -> Result<EventSeq, StorageError> {
        self.inner
            .metrics
            .record_write((key.len() + value.len()) as u64);
        self.write_event(
            Some(BatchOp::Put {
                key: key.to_vec(),
                value: value.to_vec(),
            }),
            stream,
            payload,
        )
        .await
    }

    async fn delete_with_event(
        &self,
        key: &[u8],
        stream: &str,
        payload: &[u8],
    ) -> Result<EventSeq, StorageError> {
        self.inner.metrics.record_write(key.len() as u64);
        self.write_event(Some(BatchOp::Delete { key: key.to_vec() }), stream, payload)
            .await
    }

    async fn outbox_save(&self, id: &str, payload: &[u8]) -> Result<(), StorageError> {
        let _guard = self.inner.transaction_barrier.read().await;
        self.write(vec![BatchOp::OutboxPut {
            id: id.into(),
            payload: payload.to_vec(),
        }])
        .await
        .map(|_| ())
    }

    async fn outbox_list(&self) -> Result<Vec<(String, Vec<u8>)>, StorageError> {
        // Resolve a consistent set of locations without holding publication locks
        // across I/O. A compaction can move a frame after the snapshot.
        'snapshot: for _ in 0..=STALE_READ_RETRIES {
            let locations: Vec<_> = {
                let _visible = self.inner.publish.read();
                self.inner
                    .outbox
                    .pin()
                    .iter()
                    .map(|(id, loc)| (id.clone(), *loc))
                    .collect()
            };
            let mut messages = Vec::with_capacity(locations.len());
            for (id, loc) in locations {
                let bytes = match self.inner.wal.read(loc) {
                    Ok(bytes) => bytes,
                    Err(WalError::Moved { .. }) => continue 'snapshot,
                    Err(error) => return Err(wal_err(error)),
                };
                let batch = Batch::decode(&bytes).map_err(wal_err)?;
                let payload = batch
                    .ops
                    .into_iter()
                    .rev()
                    .find_map(|op| match op {
                        BatchOp::Event {
                            idx,
                            stream,
                            payload,
                        } if event_id(loc.lsn, idx, &stream).is_ok_and(|key| key == id) => {
                            Some(Some(payload))
                        }
                        BatchOp::OutboxPut { id: key, payload } if key == id => Some(Some(payload)),
                        BatchOp::OutboxRemove { id: key } if key == id => Some(None),
                        _ => None,
                    })
                    .flatten();
                match payload {
                    Some(payload) => messages.push((id, payload)),
                    None if self.inner.outbox.pin().get(&id) != Some(&loc) => continue 'snapshot,
                    None => {
                        return Err(StorageError::Corruption(format!(
                            "missing outbox entry at LSN {}",
                            loc.lsn
                        )))
                    }
                }
            }
            return Ok(messages);
        }
        Err(StorageError::Corruption(
            "outbox snapshot locations remained stale".into(),
        ))
    }

    async fn outbox_remove(&self, id: &str) -> Result<(), StorageError> {
        let _guard = self.inner.transaction_barrier.read().await;
        self.write(vec![BatchOp::OutboxRemove { id: id.into() }])
            .await
            .map(|_| ())
    }

    /// Commit the key and event in one WAL frame and one publication step.
    async fn put_with_outbox(
        &self,
        key: &[u8],
        value: &[u8],
        outbox_id: &str,
        outbox_payload: &[u8],
    ) -> Result<(), StorageError> {
        let _guard = self.inner.transaction_barrier.read().await;
        self.inner
            .metrics
            .record_write((key.len() + value.len()) as u64);
        let ops = vec![
            BatchOp::Put {
                key: key.to_vec(),
                value: value.to_vec(),
            },
            BatchOp::OutboxPut {
                id: outbox_id.to_owned(),
                payload: outbox_payload.to_vec(),
            },
        ];
        self.write(ops).await.map(|_| ())
    }

    /// The delete and its event are one frame; see `put_with_outbox`.
    async fn delete_with_outbox(
        &self,
        key: &[u8],
        outbox_id: &str,
        outbox_payload: &[u8],
    ) -> Result<(), StorageError> {
        let _guard = self.inner.transaction_barrier.read().await;
        self.inner.metrics.record_write_batch(1, key.len() as u64);
        let ops = vec![
            BatchOp::Delete { key: key.to_vec() },
            BatchOp::OutboxPut {
                id: outbox_id.to_owned(),
                payload: outbox_payload.to_vec(),
            },
        ];
        self.write(ops).await.map(|_| ())
    }

    /// Every live key beginning with `prefix`, sorted by key, from the index.
    async fn scan_prefix(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>, StorageError> {
        let hits = self.locations_where(|key| key.starts_with(prefix));
        self.read_all(hits).await
    }

    /// From the in-memory index alone: no WAL read, no value copied.
    async fn count_prefix(&self, prefix: &[u8]) -> Result<usize, StorageError> {
        let pinned = self.inner.index.pin();
        Ok(pinned.keys().filter(|key| key.starts_with(prefix)).count())
    }

    /// From the in-memory index alone, giving other tasks a turn during a long walk.
    async fn distinct_prefixes(
        &self,
        prefix: &[u8],
        len: usize,
    ) -> Result<Vec<Vec<u8>>, StorageError> {
        const KEYS_PER_TURN: usize = 16 * 1024;
        let mut found = DistinctPrefixes::new(prefix, len);
        let pinned = self.inner.index.pin_owned();
        for (n, key) in pinned.keys().enumerate() {
            if n % KEYS_PER_TURN == KEYS_PER_TURN - 1 {
                tokio::task::yield_now().await;
            }
            found.see(key);
        }
        Ok(found.into_sorted())
    }

    /// Every change in the log after `offset` (an LSN), one per op, in LSN order. Reads
    /// acknowledged frames (`Wal::scan_from`), so a Fast-mode write is visible to a
    /// consumer as soon as it is acknowledged.
    ///
    /// # Cursors and compaction (Task 2.15)
    ///
    /// - **Cursor 0 means "rebuild from an empty state".** After compaction the stream from
    ///   0 lacks dropped ops; replayed onto nothing it yields exactly the current state, so
    ///   it is always served. Applied on top of existing state it is *not* safe: a dropped
    ///   delete would leave a deleted key behind.
    /// - A cursor other than 0 below the compaction floor ([`Self::compaction_floor`], the
    ///   highest LSN of a delete compaction dropped) is refused with
    ///   [`StorageError::CompactedCursor`]: the stream after it misses that delete. A
    ///   consumer resynchronising after it must **clear its local state** and replay from
    ///   0, **or load a snapshot** and resume from the snapshot's offset (at or above the
    ///   floor); it must never keep its state and continue from 0 or from the floor.
    /// - A cursor at or above the floor gets a stream that converges: it may lack
    ///   intermediate overwrites that compaction dropped, never a key's last write or a
    ///   delete. The floor is checked again after the scan, since a compaction raises it
    ///   before renaming anything it covers.
    /// Outbox operations are replicated separately by id and never appear as user keys.
    async fn get_changes_since(&self, offset: u64) -> Result<Vec<Change>, StorageError> {
        self.scan_changes(offset).map(|(changes, _)| changes)
    }

    async fn get_changes_checked(
        &self,
        cursor: ChangeCursor,
    ) -> Result<(Vec<Change>, ChangeCursor), StorageError> {
        let wal = &self.inner.wal;
        if wal.cursor_diverged(cursor.lsn, cursor.session) {
            return Err(StorageError::OffsetDiverged {
                committed: cursor.lsn,
                reason: format!(
                    "change cursor from session {} is outside the surviving WAL prefix",
                    cursor.session
                ),
            });
        }
        let (changes, lsn) = self.scan_changes(cursor.lsn)?;
        Ok((
            changes,
            ChangeCursor {
                lsn,
                session: wal.session(),
            },
        ))
    }

    async fn changes_in_collection_checked(
        &self,
        _collection: &str,
        cursor: ChangeCursor,
    ) -> Result<(Vec<Change>, ChangeCursor), StorageError> {
        self.get_changes_checked(cursor).await
    }

    /// Every live key in `[start, end)`, sorted by key, from the index.
    async fn scan_range(
        &self,
        start: &[u8],
        end: &[u8],
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, StorageError> {
        let hits = self.locations_where(|key| key >= start && key < end);
        self.read_all(hits).await
    }

    async fn take_snapshot(
        &self,
        path: PathBuf,
        compression: CompressionType,
    ) -> Result<u64, StorageError> {
        self.take_snapshot(&path, compression).await
    }

    fn write_path_health(&self) -> WritePathHealth {
        WalStorageAdapter::write_path_health(self)
    }
}

#[cfg(test)]
#[allow(clippy::let_underscore_must_use, reason = "test scaffolding")]
mod tests {
    use super::*;
    use std::env;
    use std::fs;
    use std::time::{Duration, Instant};

    async fn cached_entry(cache: &ValueCache, key: &[u8]) -> Option<(Lsn, Vec<u8>)> {
        cache
            .get(&key.to_vec())
            .await
            .map(|(lsn, value)| (lsn, value.into_vec()))
    }

    #[tokio::test]
    async fn single_op_cache_refresh_keeps_lsn_lru_and_delete_semantics() {
        let cache = ValueCache::with_shard_count(2, 1);
        let loc = |lsn| RecordLoc {
            lsn,
            segment: 1,
            offset: 0,
            payload_len: 0,
        };
        let put = |key: &[u8], value: &[u8]| BatchOp::Put {
            key: key.to_vec(),
            value: value.to_vec(),
        };
        refresh_cache(&cache, vec![put(b"a", b"one")], loc(10)).await;
        refresh_cache(&cache, vec![put(b"b", b"two")], loc(20)).await;
        assert_eq!(
            cached_entry(&cache, b"a").await,
            Some((10, b"one".to_vec()))
        );
        refresh_cache(&cache, vec![put(b"c", b"three")], loc(30)).await;
        assert_eq!(
            cached_entry(&cache, b"b").await,
            None,
            "the least-recently-used key must be evicted"
        );
        assert_eq!(
            cached_entry(&cache, b"a").await,
            Some((10, b"one".to_vec()))
        );
        refresh_cache(&cache, vec![put(b"a", b"updated")], loc(40)).await;
        assert_eq!(
            cached_entry(&cache, b"a").await,
            Some((40, b"updated".to_vec()))
        );
        refresh_cache(
            &cache,
            vec![BatchOp::Delete { key: b"c".to_vec() }],
            loc(50),
        )
        .await;
        assert_eq!(cached_entry(&cache, b"c").await, None);
        assert_eq!(cache.len().await, 1);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn single_op_submission_refreshes_cache_only_after_acknowledgement() {
        use prkdb_types::storage::WriteOp;
        let dir = tempfile::tempdir().unwrap();
        let adapter = WalStorageAdapter::new(WalConfig {
            log_dir: dir.path().to_path_buf(),
            ..WalConfig::test_config()
        })
        .unwrap();
        adapter.put(b"cached", b"original").await.unwrap();
        let original = cached_entry(&adapter.inner.cache, b"cached").await.unwrap();
        let stall = fault_injection::StallGuard::new(dir.path());
        let ack = adapter
            .submit_batch(vec![WriteOp::Put {
                key: bytes::Bytes::from_static(b"cached"),
                value: bytes::Bytes::from_static(b"updated"),
            }])
            .await
            .unwrap();
        assert_eq!(
            cached_entry(&adapter.inner.cache, b"cached").await,
            Some(original.clone())
        );
        assert_eq!(
            adapter.get(b"cached").await.unwrap(),
            Some(b"original".to_vec())
        );
        let mut transaction = Box::pin(adapter.acquire_transaction_write_guard());
        let mut context = std::task::Context::from_waker(futures::task::noop_waker_ref());
        assert!(
            std::future::Future::poll(transaction.as_mut(), &mut context).is_pending(),
            "the transaction barrier must remain held through acknowledgement and cache refresh"
        );
        drop(stall);
        ack.await.unwrap();
        let updated = cached_entry(&adapter.inner.cache, b"cached").await.unwrap();
        assert!(updated.0 > original.0);
        assert_eq!(updated.1, b"updated");
        let guard = transaction.await;
        drop(guard);
        let ack = adapter
            .submit_batch(vec![WriteOp::Delete {
                key: bytes::Bytes::from_static(b"cached"),
            }])
            .await
            .unwrap();
        ack.await.unwrap();
        assert_eq!(cached_entry(&adapter.inner.cache, b"cached").await, None);
        assert_eq!(adapter.get(b"cached").await.unwrap(), None);
    }

    /// STO-09: `builder(..).with_cache_capacity(n)` reaches `new_with_config`, which used
    /// to hard-code 100,000 entries and ignore the knob.
    #[tokio::test(flavor = "multi_thread")]
    async fn new_with_config_honors_cache_capacity() {
        let dir = tempfile::tempdir().unwrap();
        let adapter = WalStorageAdapter::builder(dir.path().to_path_buf())
            .with_cache_capacity(1_600)
            .build()
            .unwrap();
        assert_eq!(adapter.inner.cache.capacity(), 1_600);
    }

    /// `with_compaction_config` takes `prkdb::storage::CompactionConfig` (Task 2.8c moved
    /// it out of `prkdb-core`'s compaction module, which Task 2.9 deletes) and keeps it.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_builder_keeps_the_compaction_config() {
        let dir = tempfile::tempdir().unwrap();
        let wanted = crate::storage::CompactionConfig {
            min_wal_size_bytes: 1,
            min_interval: Duration::from_secs(1),
            min_dead_ratio: 0.25,
            tombstone_retention_lsns: 9,
            max_bytes_per_sec: Some(1 << 20),
        };
        let adapter = WalStorageAdapter::builder(dir.path().to_path_buf())
            .with_compaction_config(wanted.clone())
            .build()
            .unwrap();
        assert_eq!(adapter.inner.config.compaction, wanted);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_wal_adapter_put_get() {
        let dir = env::temp_dir().join("test_wal_adapter_async");
        let _ = fs::remove_dir_all(&dir);

        let config = WalConfig {
            log_dir: dir.clone(),
            ..WalConfig::test_config()
        };

        let adapter = WalStorageAdapter::new(config).unwrap();

        // Put
        adapter.put(b"key1", b"value1").await.unwrap();

        // Get
        let value = adapter.get(b"key1").await.unwrap();
        assert_eq!(value, Some(b"value1".to_vec()));

        // Clean up
        fs::remove_dir_all(&dir).unwrap();
    }

    /// Review M2: `count_prefix` counts live keys from the index, deletes included, and
    /// agrees with a prefix scan.
    #[tokio::test(flavor = "multi_thread")]
    async fn count_prefix_counts_live_keys_from_the_index() {
        let dir = tempfile::tempdir().unwrap();
        let adapter = WalStorageAdapter::new(WalConfig {
            log_dir: dir.path().to_path_buf(),
            ..WalConfig::test_config()
        })
        .unwrap();
        for i in 0..10u8 {
            adapter.put(&[b'p', i], b"v").await.unwrap();
        }
        adapter.put(b"q", b"v").await.unwrap();
        adapter.delete(&[b'p', 3]).await.unwrap();
        assert_eq!(adapter.count_prefix(b"p").await.unwrap(), 9);
        assert_eq!(
            adapter.count_prefix(b"p").await.unwrap(),
            adapter.scan_prefix(b"p").await.unwrap().len()
        );
        assert_eq!(adapter.count_prefix(b"").await.unwrap(), 10);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_wal_adapter_delete() {
        let dir = env::temp_dir().join("test_wal_adapter_delete_async");
        let _ = fs::remove_dir_all(&dir);

        let config = WalConfig {
            log_dir: dir.clone(),
            ..WalConfig::test_config()
        };

        let adapter = WalStorageAdapter::new(config).unwrap();

        // Put
        adapter.put(b"key1", b"value1").await.unwrap();

        // Delete
        adapter.delete(b"key1").await.unwrap();

        // Should not exist
        let value = adapter.get(b"key1").await.unwrap();
        assert_eq!(value, None);

        // Clean up
        fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_wal_adapter_bulk_operations() {
        let dir = env::temp_dir().join("test_wal_adapter_bulk");
        let _ = fs::remove_dir_all(&dir);

        let config = WalConfig {
            log_dir: dir.clone(),
            ..WalConfig::test_config()
        };

        let adapter = WalStorageAdapter::new(config).unwrap();

        // Bulk put
        let items = vec![
            (b"key1".to_vec(), b"value1".to_vec()),
            (b"key2".to_vec(), b"value2".to_vec()),
            (b"key3".to_vec(), b"value3".to_vec()),
        ];
        adapter.put_many(items).await.unwrap();

        // Bulk get
        let keys = vec![b"key1".to_vec(), b"key2".to_vec(), b"key3".to_vec()];
        let values = adapter.get_many(keys).await.unwrap();

        assert_eq!(values.len(), 3);
        assert_eq!(values[0], Some(b"value1".to_vec()));
        assert_eq!(values[1], Some(b"value2".to_vec()));
        assert_eq!(values[2], Some(b"value3".to_vec()));

        // Clean up
        fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_wal_adapter_recovery() {
        let dir = env::temp_dir().join("test_wal_adapter_recovery_async");
        let _ = fs::remove_dir_all(&dir);

        let config = WalConfig {
            log_dir: dir.clone(),
            ..WalConfig::test_config()
        };

        // 1. Write some data
        {
            let adapter = WalStorageAdapter::new(config.clone()).unwrap();
            adapter.put(b"key1", b"value1").await.unwrap();
            adapter.put(b"key2", b"value2").await.unwrap();
            adapter.flush().await.unwrap();
        }

        // 2. Reopen and verify
        {
            let adapter = WalStorageAdapter::open(config).unwrap();
            let value1 = adapter.get(b"key1").await.unwrap();
            let value2 = adapter.get(b"key2").await.unwrap();

            assert_eq!(value1, Some(b"value1".to_vec()));
            assert_eq!(value2, Some(b"value2".to_vec()));
        }

        // Clean up
        fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_wal_adapter_recovery_with_multiple_records() {
        let dir = env::temp_dir().join("test_wal_adapter_recovery_multiple_records");
        let _ = fs::remove_dir_all(&dir);

        let config = WalConfig {
            log_dir: dir.clone(),
            ..WalConfig::test_config()
        };

        {
            let adapter = WalStorageAdapter::new(config.clone()).unwrap();
            for i in 0..10 {
                let key = format!("cycle_key_{}", i);
                let value = format!("cycle_value_{}", i);
                adapter.put(key.as_bytes(), value.as_bytes()).await.unwrap();
            }
            adapter.flush().await.unwrap();
        }

        let adapter = WalStorageAdapter::open(config).unwrap();
        assert_eq!(
            adapter.get_changes_since(0).await.unwrap().len(),
            10,
            "reopened WAL should expose all records"
        );
        assert_eq!(adapter.max_offset(), 10, "one frame per put, LSNs from 1");

        for i in 0..10 {
            let key = format!("cycle_key_{}", i);
            let expected = format!("cycle_value_{}", i).into_bytes();
            assert_eq!(adapter.get(key.as_bytes()).await.unwrap(), Some(expected));
        }

        fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_wal_adapter_recovery_with_tempdir() {
        let dir = tempfile::tempdir().unwrap();
        let config = WalConfig {
            log_dir: dir.path().to_path_buf(),
            ..WalConfig::test_config()
        };

        {
            let adapter = WalStorageAdapter::new(config.clone()).unwrap();
            for i in 0..10 {
                let key = format!("cycle_0_key_{}", i);
                let value = format!("cycle_0_value_{}", i);
                adapter.put(key.as_bytes(), value.as_bytes()).await.unwrap();
            }
            adapter.flush().await.unwrap();
        }

        let adapter = WalStorageAdapter::open(config).unwrap();
        assert_eq!(
            adapter.get_changes_since(0).await.unwrap().len(),
            10,
            "reopened WAL should expose all records"
        );

        for i in 0..10 {
            let key = format!("cycle_0_key_{}", i);
            let expected = format!("cycle_0_value_{}", i).into_bytes();
            assert_eq!(adapter.get(key.as_bytes()).await.unwrap(), Some(expected));
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_wal_adapter_replication() {
        let dir = env::temp_dir().join("test_wal_adapter_replication");
        let _ = fs::remove_dir_all(&dir);
        let config = WalConfig {
            log_dir: dir.clone(),
            ..WalConfig::test_config()
        };

        let adapter = WalStorageAdapter::new(config).unwrap();

        // 1. Initial write
        adapter.put(b"key1", b"value1").await.unwrap();

        // 2. Get changes from beginning (offset 0)
        let changes = adapter.get_changes_since(0).await.unwrap();
        assert_eq!(changes.len(), 1);

        match &changes[0] {
            Change::Put {
                key,
                value,
                version,
            } => {
                assert_eq!(key, b"key1");
                assert_eq!(value, b"value1");
                assert!(*version > 0);
            }
            _ => panic!("Expected Put change"),
        }

        let first_offset = match &changes[0] {
            Change::Put { version, .. } => *version,
            _ => 0,
        };

        // 3. Write more data
        adapter.put(b"key2", b"value2").await.unwrap();
        adapter.delete(b"key1").await.unwrap();

        // 4. Get changes since first offset
        let new_changes = adapter.get_changes_since(first_offset).await.unwrap();
        assert_eq!(new_changes.len(), 2);

        match &new_changes[0] {
            Change::Put { key, value, .. } => {
                assert_eq!(key, b"key2");
                assert_eq!(value, b"value2");
            }
            _ => panic!("Expected Put change"),
        }

        match &new_changes[1] {
            Change::Delete { key, .. } => {
                assert_eq!(key, b"key1");
            }
            _ => panic!("Expected Delete change"),
        }

        // Clean up
        fs::remove_dir_all(&dir).unwrap();
    }

    /// A slow reader or writer can store its entry after the key has moved on. The entry
    /// names an older frame than the index does, so it may cost a miss and nothing else.
    #[tokio::test]
    async fn an_entry_stored_late_is_never_served() {
        let dir = tempfile::tempdir().unwrap();
        let db = WalStorageAdapter::new(WalConfig {
            log_dir: dir.path().to_path_buf(),
            ..WalConfig::test_config()
        })
        .unwrap();
        let key = b"k".to_vec();
        db.put(&key, b"old").await.unwrap();
        let old = db.inner.cache.get(&key).await.unwrap();
        let late = || db.inner.cache.put(key.clone(), old.clone());

        db.put(&key, b"new").await.unwrap();
        late().await;
        assert_eq!(db.get(&key).await.unwrap(), Some(b"new".to_vec()));
        late().await;
        assert_eq!(
            db.snapshot_get_many(vec![key.clone()]).await.unwrap(),
            [Some(b"new".to_vec())]
        );
        late().await;
        assert_eq!(
            db.scan_prefix(b"k").await.unwrap(),
            [(key.clone(), b"new".to_vec())]
        );

        db.delete(&key).await.unwrap();
        late().await;
        assert_eq!(db.get(&key).await.unwrap(), None);
        assert!(db.scan_prefix(b"k").await.unwrap().is_empty());

        db.put(&key, b"again").await.unwrap();
        late().await;
        assert_eq!(db.get(&key).await.unwrap(), Some(b"again".to_vec()));
    }

    /// Every op of a batch has the frame's LSN, so the LSN cannot tell two values of one key
    /// apart: the cache has to be left holding the last.
    #[tokio::test]
    async fn the_last_op_of_a_key_in_a_batch_wins_cached_and_uncached() {
        let dir = tempfile::tempdir().unwrap();
        let db = WalStorageAdapter::new(WalConfig {
            log_dir: dir.path().to_path_buf(),
            ..WalConfig::test_config()
        })
        .unwrap();
        let put = |value: &[u8]| BatchOp::Put {
            key: b"k".to_vec(),
            value: value.to_vec(),
        };
        let del = || BatchOp::Delete { key: b"k".to_vec() };
        for (ops, last) in [
            (vec![put(b"1"), put(b"2")], Some(b"2".to_vec())),
            (vec![put(b"3"), del(), put(b"4")], Some(b"4".to_vec())),
            (vec![put(b"5"), del()], None),
            (vec![del(), put(b"6")], Some(b"6".to_vec())),
        ] {
            db.write(ops).await.unwrap();
            let cached = db.inner.cache.get(&b"k".to_vec()).await;
            assert_eq!(cached.map(|(_, value)| value.into_vec()), last, "cached");
            assert_eq!(db.get(b"k").await.unwrap(), last);
            db.inner.cache.clear().await;
            assert_eq!(db.get(b"k").await.unwrap(), last, "from the file");
        }
    }

    #[test]
    fn only_overridden_puts_and_deletes_are_marked() {
        let put = |key: &str| BatchOp::Put {
            key: key.into(),
            value: Vec::new(),
        };
        let del = |key: &str| BatchOp::Delete { key: key.into() };
        let remove = || BatchOp::OutboxRemove { id: "k".into() };
        let event = || BatchOp::Event {
            stream: "k".into(),
            idx: 0,
            payload: Vec::new(),
        };
        // The other ops take part in no override, but keep their places in the result.
        let ops = [put("k"), event(), remove(), del("k"), put("j"), remove()];
        assert_eq!(
            overridden_ops(&ops),
            [true, false, false, false, false, false]
        );
        let ops = [del("k"), put("k"), event(), put("k"), del("j")];
        assert_eq!(overridden_ops(&ops), [true, true, false, false, false]);
        for one_kind in [vec![], vec![put("k"), put("k")], vec![del("k"), del("k")]] {
            assert!(overridden_ops(&one_kind).is_empty());
        }
    }

    /// Readers do not wait for a frame to be published, so an op that a later one in its
    /// batch overrides must not reach the index. The ops between the two keep the wrong
    /// state visible for long enough that a reader would see it.
    #[test]
    fn readers_never_see_an_overridden_op_of_a_batch() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let _in_runtime = rt.enter();
        let dir = tempfile::tempdir().unwrap();
        let db = WalStorageAdapter::new(WalConfig {
            log_dir: dir.path().to_path_buf(),
            ..WalConfig::test_config()
        })
        .unwrap();
        let put = |key: &[u8]| BatchOp::Put {
            key: key.to_vec(),
            value: b"v".to_vec(),
        };
        let del = |key: &[u8]| BatchOp::Delete { key: key.to_vec() };
        let filler = || (0..5_000u32).map(|i| put(&i.to_be_bytes()));
        rt.block_on(db.put(b"kept", b"v")).unwrap();

        let done = AtomicBool::new(false);
        // Reads made while a batch was being published: without any, nothing was tested.
        let during_publish = AtomicU64::new(0);
        std::thread::scope(|scope| {
            let (started, wait) = std::sync::mpsc::channel();
            let (db, done, during_publish) = (&db, &done, &during_publish);
            let reader = scope.spawn(move || {
                started.send(()).unwrap();
                let (mut dead, mut missing) = (0, 0);
                while !done.load(Ordering::Acquire) {
                    let publishing = || db.inner.publish.try_read().is_none();
                    let before = publishing();
                    let index = db.inner.index.pin();
                    dead += u32::from(index.contains_key(&b"dead"[..]));
                    missing += u32::from(!index.contains_key(&b"kept"[..]));
                    if before && publishing() {
                        during_publish.fetch_add(1, Ordering::Relaxed);
                    }
                }
                (dead, missing)
            });
            wait.recv().unwrap();
            let written = rt.block_on(async {
                for _ in 0..200 {
                    if during_publish.load(Ordering::Relaxed) >= 100 {
                        break;
                    }
                    let mut ops = vec![put(b"dead"), del(b"kept")];
                    ops.extend(filler());
                    ops.extend([del(b"dead"), put(b"kept")]);
                    db.write(ops).await?;
                }
                Ok::<_, StorageError>(())
            });
            done.store(true, Ordering::Release);
            written.unwrap();
            assert_eq!(reader.join().unwrap(), (0, 0), "(dead, missing) sightings");
            assert!(during_publish.load(Ordering::Relaxed) >= 100);
        });
    }

    /// A hit clones the cached value under the shard's lock, so the clone of a large one
    /// must not copy its bytes.
    #[tokio::test]
    async fn only_small_values_are_copied_under_the_shard_lock() {
        let dir = tempfile::tempdir().unwrap();
        let db = WalStorageAdapter::new(WalConfig {
            log_dir: dir.path().to_path_buf(),
            ..WalConfig::test_config()
        })
        .unwrap();
        for (len, shared) in [
            (0, false),
            // Literal sizes, so that a change of the limit has to be made here too.
            (16_384, false),
            (16_385, true),
        ] {
            let key = len.to_string().into_bytes();
            let value: Vec<u8> = (0..len).map(|i| (i % 251) as u8).collect();
            db.put(&key, &value).await.unwrap();
            // Cached by the write, then by a read that missed.
            for refill in [false, true] {
                if refill {
                    db.inner.cache.clear().await;
                    assert_eq!(db.get(&key).await.unwrap().unwrap(), value);
                }
                let (_, a) = db.inner.cache.get(&key).await.unwrap();
                let (_, b) = db.inner.cache.get(&key).await.unwrap();
                let same = matches!((&a, &b), (CachedValue::Large(a), CachedValue::Large(b)) if Arc::ptr_eq(a, b));
                assert_eq!(same, shared, "{len} bytes, refill {refill}");
                drop((a, b));
                let hits = db.metrics().cache_hits;
                let mut read = db.get(&key).await.unwrap().unwrap();
                assert_eq!(db.metrics().cache_hits, hits + 1);
                assert_eq!(read, value);
                // What a caller gets is its own: changing it leaves the cache alone.
                read.push(1);
                assert_eq!(db.get(&key).await.unwrap().unwrap(), value);
            }
        }
    }

    /// `StorageAdapter::get` allocates its future on every call, hits included, so state
    /// that only a miss needs must stay out of it.
    #[tokio::test]
    async fn the_get_future_stays_small() {
        let dir = tempfile::tempdir().unwrap();
        let db = WalStorageAdapter::new(WalConfig {
            log_dir: dir.path().to_path_buf(),
            ..WalConfig::test_config()
        })
        .unwrap();
        let size = std::mem::size_of_val(&*db.get(b"k"));
        // The adapter, the key, one location and the await state.
        assert!(size <= 96, "{size} bytes");
    }

    /// A long run of uncached reads never waits for anything, so it has to give the
    /// worker back by itself.
    #[tokio::test]
    async fn a_task_reading_many_uncached_keys_yields_its_worker() {
        let dir = tempfile::tempdir().unwrap();
        let db = WalStorageAdapter::new(WalConfig {
            log_dir: dir.path().to_path_buf(),
            ..WalConfig::test_config()
        })
        .unwrap();
        db.put(b"k", b"v").await.unwrap();
        let keys = vec![b"k".to_vec()];
        let snapshots = async {
            for _ in 0..1_000 {
                db.inner.cache.clear().await;
                assert_eq!(
                    db.snapshot_get_many(keys.clone()).await.unwrap(),
                    [Some(b"v".to_vec())]
                );
            }
        };
        let scans = async {
            for _ in 0..1_000 {
                db.inner.cache.clear().await;
                assert_eq!(
                    db.scan_prefix(b"k").await.unwrap(),
                    [(b"k".to_vec(), b"v".to_vec())]
                );
            }
        };
        let gets = async {
            for _ in 0..1_000 {
                db.inner.cache.clear().await;
                assert_eq!(db.get(b"k").await.unwrap(), Some(b"v".to_vec()));
            }
        };
        tokio::pin!(snapshots, scans, gets);
        assert!(futures::poll!(&mut snapshots).is_pending());
        tokio::task::yield_now().await;
        assert!(futures::poll!(&mut scans).is_pending());
        tokio::task::yield_now().await;
        assert!(futures::poll!(&mut gets).is_pending());
        snapshots.await;
        scans.await;
        gets.await;
    }

    /// A retry re-resolves the key and looks in the cache again, and every lookup counts.
    #[tokio::test]
    async fn a_stale_read_counts_the_cache_lookup_of_each_attempt() {
        let dir = tempfile::tempdir().unwrap();
        let db = WalStorageAdapter::new(WalConfig {
            log_dir: dir.path().to_path_buf(),
            ..WalConfig::test_config()
        })
        .unwrap();
        db.put(b"k", b"v").await.unwrap();
        db.put(b"other", b"w").await.unwrap();
        // A frame without the key, which the index does not name for it either.
        let stale = db.inner.index.pin().get(&b"other"[..]).copied().unwrap();
        for (cached, hits, misses) in [(true, 1, 1), (false, 0, 2)] {
            if !cached {
                db.inner.cache.clear().await;
            }
            let before = db.metrics();
            let value = db.read_value(b"k", stale).await.unwrap();
            assert_eq!(value.unwrap(), b"v");
            let after = db.metrics();
            assert_eq!(after.cache_hits - before.cache_hits, hits, "{cached}");
            assert_eq!(after.cache_misses - before.cache_misses, misses, "{cached}");
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn stale_cached_value_is_a_single_miss_then_a_hit() {
        let dir = tempfile::tempdir().unwrap();
        let db = WalStorageAdapter::builder(dir.path().to_owned())
            .build()
            .unwrap();
        db.put(b"k", b"old").await.unwrap();
        let stale = db.inner.cache.get(&b"k".to_vec()).await.unwrap();
        db.put(b"k", b"new").await.unwrap();
        db.inner.cache.put(b"k".to_vec(), stale).await;
        let before = db.metrics();
        assert_eq!(db.get(b"k").await.unwrap().unwrap(), b"new");
        assert_eq!(db.get(b"k").await.unwrap().unwrap(), b"new");
        let after = db.metrics();
        assert_eq!(after.cache_misses - before.cache_misses, 1);
        assert_eq!(after.cache_hits - before.cache_hits, 1);
        // The read from the file and the hit each count the key and the value.
        assert_eq!(
            after.read_bytes_total - before.read_bytes_total,
            2 * (1 + 3)
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_wal_adapter_cache() {
        let dir = tempfile::tempdir().unwrap();
        let config = WalConfig {
            log_dir: dir.path().to_path_buf(),
            ..WalConfig::test_config()
        };

        let adapter = WalStorageAdapter::new(config).unwrap();

        // Put a key
        adapter.put(b"cached_key", b"cached_value").await.unwrap();

        // First get - served from the cache the put populated
        let val1 = adapter.get(b"cached_key").await.unwrap();
        assert_eq!(val1, Some(b"cached_value".to_vec()));

        // Second get - should hit cache (faster)
        let val2 = adapter.get(b"cached_key").await.unwrap();
        assert_eq!(val2, Some(b"cached_value".to_vec()));

        // Delete - the index no longer has the key, whatever the cache holds
        adapter.delete(b"cached_key").await.unwrap();

        // Get after delete - should return None
        let val3 = adapter.get(b"cached_key").await.unwrap();
        assert_eq!(val3, None);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_wal_adapter_metrics() {
        let dir = tempfile::tempdir().unwrap();
        let config = WalConfig {
            log_dir: dir.path().to_path_buf(),
            ..WalConfig::test_config()
        };

        let adapter = WalStorageAdapter::new(config).unwrap();

        // Initial metrics should be zero
        let metrics = adapter.metrics();
        assert_eq!(metrics.writes_total, 0);
        assert_eq!(metrics.reads_total, 0);
        assert_eq!(metrics.cache_hits, 0);
        assert_eq!(metrics.cache_misses, 0);

        // Test write metrics
        adapter.put(b"key1", b"value1").await.unwrap();

        let metrics = adapter.metrics();
        assert!(
            metrics.writes_total >= 1,
            "Expected at least 1 write, got {}",
            metrics.writes_total
        );
        assert_eq!(metrics.write_bytes_total, 10); // "key1" (4) + "value1" (6) = 10

        // Write-through caching: the put populated the cache, so the first get is a hit.
        let _ = adapter.get(b"key1").await.unwrap();
        let metrics = adapter.metrics();
        assert_eq!(
            metrics.cache_hits, 1,
            "Expected cache hit after put. Metrics: {:?}",
            metrics
        );
        assert_eq!(
            metrics.cache_misses, 0,
            "Expected no cache misses. Metrics: {:?}",
            metrics
        );
        assert_eq!(metrics.reads_total, 1);

        // Test cache hit on second read
        let _ = adapter.get(b"key1").await.unwrap();
        let metrics = adapter.metrics();
        assert_eq!(metrics.cache_hits, 2);
        assert_eq!(metrics.cache_misses, 0);
        assert_eq!(metrics.reads_total, 2);

        // Test batch write metrics
        let items = vec![
            (b"key2".to_vec(), b"value2".to_vec()),
            (b"key3".to_vec(), b"value3".to_vec()),
        ];
        adapter.put_many(items).await.unwrap();

        let metrics = adapter.metrics();
        assert_eq!(metrics.write_batches_total, 1);
        assert!(metrics.writes_total >= 3); // At least 3 writes total

        // Test delete metrics
        adapter.delete(b"key1").await.unwrap();

        let metrics = adapter.metrics();
        assert!(metrics.writes_total >= 4); // Delete is also a write

        // Test that getting a non-existent key records a cache miss
        let _ = adapter.get(b"nonexistent").await.unwrap();
        let metrics = adapter.metrics();
        assert_eq!(metrics.cache_misses, 1); // One miss for non-existent key
    }

    /// The first segment file of `dir`'s log.
    fn first_segment(dir: &Path) -> PathBuf {
        dir.join(prkdb_core::wal::segment::segment_file_name(1))
    }

    /// A torn tail (a crash mid-write) is truncated at open: the database opens, the key
    /// before the tear is readable, the torn record is gone, and writes continue.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_wal_adapter_auto_recovery_on_startup() {
        let dir = tempfile::tempdir().unwrap();
        let config = WalConfig {
            log_dir: dir.path().to_path_buf(),
            ..WalConfig::test_config()
        };

        {
            let adapter = WalStorageAdapter::new(config.clone()).unwrap();
            adapter.put(b"key1", b"value1").await.unwrap();
            adapter.put(b"key2", b"value2").await.unwrap();
        }

        // Tear the last frame: cut the file a few bytes short of its end.
        let segment = first_segment(dir.path());
        let len = fs::metadata(&segment).unwrap().len();
        fs::OpenOptions::new()
            .write(true)
            .open(&segment)
            .unwrap()
            .set_len(len - 3)
            .unwrap();

        let adapter =
            WalStorageAdapter::open(config).expect("a torn tail must be truncated, not refused");
        assert_eq!(
            adapter.get(b"key1").await.unwrap(),
            Some(b"value1".to_vec())
        );
        assert_eq!(
            adapter.get(b"key2").await.unwrap(),
            None,
            "the torn record must be truncated, not half-read"
        );
        adapter.put(b"key3", b"value3").await.unwrap();
        assert_eq!(
            adapter.get(b"key3").await.unwrap(),
            Some(b"value3".to_vec())
        );
    }

    /// Corruption in a sealed segment is found by the health check on a running database,
    /// and refuses the next open by name rather than silently truncating the log there.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_wal_adapter_runtime_corruption_detection() {
        let dir = tempfile::tempdir().unwrap();
        let config = WalConfig {
            log_dir: dir.path().to_path_buf(),
            segment_bytes: 4096,
            ..WalConfig::test_config()
        };

        let adapter = WalStorageAdapter::new(config.clone()).unwrap();
        for i in 0..100u32 {
            adapter
                .put(format!("key{i}").as_bytes(), &[7u8; 64])
                .await
                .unwrap();
        }
        assert!(
            adapter.inner.wal.segments().len() >= 2,
            "the first segment must be sealed for this test to mean anything"
        );
        adapter.recovery().check_health().await.expect("healthy");

        // Corrupt a frame body in the first (sealed) segment WHILE OPEN.
        let segment = first_segment(dir.path());
        {
            use std::io::{Seek, Write};
            let mut file = fs::OpenOptions::new().write(true).open(&segment).unwrap();
            file.seek(std::io::SeekFrom::Start(
                prkdb_core::wal::segment::SEGMENT_HEADER_LEN + 40,
            ))
            .unwrap();
            file.write_all(&[0xAB; 8]).unwrap();
            file.sync_all().unwrap();
        }

        let error = adapter
            .recovery()
            .check_health()
            .await
            .expect_err("the health check must find the corruption");
        assert!(
            matches!(error, StorageError::Corruption(ref m) if m.contains("00000000000000000001.wal")),
            "the health check must name the file: {error}"
        );
        drop(adapter);

        let error = WalStorageAdapter::open(config)
            .err()
            .expect("a corrupt sealed segment must refuse the open");
        assert!(
            error.to_string().contains("00000000000000000001.wal"),
            "the open error must name the file: {error}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_wal_adapter_builder() {
        let dir = tempfile::tempdir().unwrap();

        // Create adapter with small cache capacity using builder
        let adapter = WalStorageAdapter::builder(dir.path().to_path_buf())
            .with_cache_capacity(5) // Very small cache
            .build()
            .expect("Failed to build adapter");

        // Insert more items than cache capacity
        for i in 0..10 {
            let key = format!("key{}", i).into_bytes();
            let value = format!("value{}", i).into_bytes();
            adapter.put(&key, &value).await.unwrap();
        }

        let _metrics = adapter.metrics();

        // Verify we can read back
        let val = adapter.get(b"key9").await.unwrap();
        assert_eq!(val, Some(b"value9".to_vec()));
        let val = adapter.get(b"key0").await.unwrap();
        assert_eq!(
            val,
            Some(b"value0".to_vec()),
            "an evicted key reads from the WAL"
        );
    }

    /// put_with_outbox / delete_with_outbox are one frame: the key and its event are
    /// published together, and neither call falls back to the trait's "not supported".
    #[tokio::test(flavor = "multi_thread")]
    async fn outbox_writes_are_one_frame_with_their_data() {
        let dir = tempfile::tempdir().unwrap();
        let db = WalStorageAdapter::new(WalConfig {
            log_dir: dir.path().to_path_buf(),
            ..WalConfig::test_config()
        })
        .unwrap();
        let before = db.inner.wal.next_lsn();
        db.put_with_outbox(b"k", b"v", "users:0:1", b"put-event")
            .await
            .expect("implemented, not the trait default");
        assert_eq!(
            db.inner.wal.next_lsn(),
            before + 1,
            "data and event must be one frame"
        );
        assert_eq!(db.get(b"k").await.unwrap().as_deref(), Some(&b"v"[..]));
        db.delete_with_outbox(b"k", "users:0:2", b"delete-event")
            .await
            .unwrap();
        assert_eq!(db.inner.wal.next_lsn(), before + 2);
        assert_eq!(db.get(b"k").await.unwrap(), None);
        let mut outbox = db.outbox_list().await.unwrap();
        outbox.sort();
        assert_eq!(
            outbox,
            vec![
                ("users:0:1".to_string(), b"put-event".to_vec()),
                ("users:0:2".to_string(), b"delete-event".to_vec()),
            ]
        );
    }

    // ------------------------------------------------------------------------------
    // WAL writer liveness — docs/superpowers/specs/2026-08-11-wal-writer-liveness.md
    //
    // Every test below observes the write path from the *caller's* side, because that is
    // where the defect lived: a queued write is a promise, and the failure mode was that
    // nothing kept it and nothing said so. Writer faults (panic, stall, failed append) are
    // injected where a real disk fault reaches the log: `fault_injection::FaultInjectingVfs`.
    // ------------------------------------------------------------------------------

    /// Dropping the last handle closes the log durably: the `Wal` drains its queue,
    /// syncs, and joins its writer, so everything written before the drop is there on
    /// reopen, including in `Fast` mode, where nothing else would have synced it.
    #[tokio::test(flavor = "multi_thread")]
    async fn dropping_the_last_handle_closes_the_log_durably() {
        let dir = tempfile::tempdir().unwrap();
        let config = WalConfig {
            log_dir: dir.path().to_path_buf(),
            sync_mode: SyncMode::Fast,
            sync_interval_ms: 3_600_000, // only the close can sync
            ..WalConfig::test_config()
        };
        let pairs: Vec<(Vec<u8>, Vec<u8>)> = (0..100)
            .map(|i| (format!("k{i}").into_bytes(), format!("v{i}").into_bytes()))
            .collect();

        {
            let adapter = WalStorageAdapter::new(config.clone()).expect("adapter opens");
            adapter.put_many(pairs.clone()).await.expect("written");
            assert!(
                adapter.durable_lsn() < adapter.max_offset(),
                "nothing may have synced the write yet, or the close proves nothing"
            );
            // Dropped here: the last handle, so the log closes.
        }

        let adapter = WalStorageAdapter::open(config).expect("reopen");
        for (k, v) in &pairs {
            assert_eq!(adapter.get(k).await.unwrap().as_ref(), Some(v));
        }
    }

    /// A batch write reports the bytes it wrote, and `flush` syncs what was acknowledged.
    ///
    /// `put_many` sums `key.len() + value.len()` across the batch for the write-bytes
    /// counter; `*` there turns a sum into a product and inflates the figure an operator
    /// sizes disks from. The lengths below are chosen so the two cannot coincide.
    ///
    /// `flush` returning a bare `Ok(())` is the more serious of the pair: in `Fast` mode it
    /// is the only thing that makes an acknowledged write survive a power cut before the
    /// periodic sync. Asserted through the durable watermark, with the periodic sync pushed
    /// out of reach so that nothing but the flush can move it.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_batch_reports_its_bytes_and_flush_syncs_what_is_acknowledged() {
        let dir = tempfile::tempdir().unwrap();
        let adapter = WalStorageAdapter::new(WalConfig {
            log_dir: dir.path().to_path_buf(),
            sync_mode: SyncMode::Fast,
            sync_interval_ms: 3_600_000,
            ..WalConfig::test_config()
        })
        .expect("adapter opens");

        // 3 + 5 and 4 + 6: sums 8 and 10 for 18 total, products 15 and 24 for 39.
        let items = vec![
            (b"abc".to_vec(), b"12345".to_vec()),
            (b"defg".to_vec(), b"123456".to_vec()),
        ];
        let expected: u64 = items.iter().map(|(k, v)| (k.len() + v.len()) as u64).sum();

        let before = adapter.metrics().write_bytes_total;
        adapter.put_many(items).await.expect("batch written");
        assert_eq!(
            adapter.metrics().write_bytes_total - before,
            expected,
            "a batch must report the bytes it wrote, not the product of the lengths"
        );

        let applied = adapter.inner.applied_lsn.load(Ordering::Acquire);
        assert!(
            adapter.inner.wal.durable_lsn() < applied,
            "the write must not be durable yet, or flush has nothing to do"
        );

        // Through the trait, deliberately: a caller holding a `dyn StorageAdapter` goes
        // through the impl, which is a separate function that delegates.
        StorageAdapter::flush(&adapter)
            .await
            .expect("flush succeeds");

        assert_eq!(
            adapter.inner.wal.durable_lsn(),
            applied,
            "flush reported success without syncing what was acknowledged"
        );
    }

    /// A batch of interleaved puts and deletes is one frame, applied in op order by the
    /// commit hook: the last op for a key decides it, both live and after a reopen.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_mixed_batch_applies_its_puts_and_deletes_in_order() {
        let dir = tempfile::tempdir().unwrap();
        let config = WalConfig {
            log_dir: dir.path().to_path_buf(),
            ..WalConfig::test_config()
        };
        let adapter = WalStorageAdapter::new(config.clone()).expect("adapter opens");

        let put = |key: &[u8], value: &[u8]| BatchOp::Put {
            key: key.to_vec(),
            value: value.to_vec(),
        };
        let delete = |key: &[u8]| BatchOp::Delete { key: key.to_vec() };

        // `survivor` ends on a put, `casualty` ends on a delete: between them they cover
        // switching in both directions and a trailing delete.
        adapter
            .write(vec![
                put(b"survivor", b"first"),
                put(b"casualty", b"doomed"),
                delete(b"survivor"),
                put(b"survivor", b"second"),
                delete(b"casualty"),
            ])
            .await
            .expect("the batch commits");
        assert_eq!(adapter.max_offset(), 1, "the whole batch is one frame");

        // Live, then reopened (one open at a time: the directory is locked, STO-10).
        let mut adapter = Some(adapter);
        for reopen in [false, true] {
            if reopen {
                drop(adapter.take());
                adapter = Some(WalStorageAdapter::open(config.clone()).unwrap());
            }
            let adapter = adapter.as_ref().unwrap();
            assert_eq!(
                adapter.get(b"survivor").await.expect("read survivor"),
                Some(b"second".to_vec()),
                "the last write for this key was a put; a delete applied after it means \
                 the batch was reordered"
            );
            assert_eq!(
                adapter.get(b"casualty").await.expect("read casualty"),
                None,
                "the last write for this key was a delete, the final op in the batch"
            );
        }
    }

    /// Once the log is closed, a write is refused definitely: `WalError::Closed` means
    /// nothing was queued, so the caller must be told to retry (`WriteAbandoned`), not
    /// that the write may still land.
    ///
    /// The adapter has no `close` of its own before Task 2.9 (dropping the last handle is
    /// the close), so this pins the mapping every write path goes through.
    #[test]
    fn a_write_after_close_is_refused() {
        let error = wal_err(WalError::Closed);
        assert!(
            error.is_write_abandoned(),
            "a closed log queued nothing, so the refusal must be definite; got: {error}"
        );

        let queued = queued_wal_err(WalError::Closed);
        assert!(
            queued.is_write_unconfirmed(),
            "a request the writer already owned may have been written before the writer \
             stopped, so its outcome is unknown, not abandoned; got: {queued}"
        );
        assert!(
            queued_wal_err(WalError::Poisoned("x".to_string()))
                .to_string()
                .contains("reopen the database"),
            "other errors after queueing map as before"
        );

        let poisoned = wal_err(WalError::Poisoned("injected".to_string()));
        assert!(
            poisoned.to_string().contains("reopen the database"),
            "a poisoned log must tell the operator what clears it; got: {poisoned}"
        );
    }

    /// A stale index entry must not hand back another key's value.
    ///
    /// `get` resolves a key to a frame through the index, decodes that frame, and returns
    /// only the op for the key it was asked for. An index entry pointing at the wrong
    /// frame — stale after compaction, or corrupted — must read as absent, not as the
    /// other key's value.
    ///
    /// Poking the index directly is the point rather than a shortcut. The guard's whole
    /// job is to be right when the index is wrong, and no amount of ordinary writing makes
    /// the index wrong.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_stale_index_entry_does_not_return_another_keys_value() {
        let dir = tempfile::tempdir().unwrap();
        let adapter = WalStorageAdapter::new(WalConfig {
            log_dir: dir.path().to_path_buf(),
            ..WalConfig::test_config()
        })
        .expect("adapter opens");

        adapter
            .put(b"alpha", b"value-for-alpha")
            .await
            .expect("write alpha");
        adapter
            .put(b"beta", b"value-for-beta")
            .await
            .expect("write beta");

        assert_eq!(
            adapter.get(b"alpha").await.expect("read alpha"),
            Some(b"value-for-alpha".to_vec()),
            "the honest read must work before the index is poisoned, or the assertion \
             below would pass for the wrong reason"
        );

        // Point `alpha` at `beta`'s frame. This is what a stale entry looks like.
        let beta_loc = {
            let pinned = adapter.inner.index.pin();
            *pinned.get(&b"beta".to_vec()).expect("beta is indexed")
        };
        adapter
            .inner
            .index
            .pin()
            .insert(b"alpha".to_vec(), beta_loc);

        // The cache would answer from the earlier read and never reach the WAL.
        adapter.inner.cache.clear().await;

        assert_eq!(
            adapter
                .get(b"alpha")
                .await
                .expect("read alpha through the stale entry"),
            None,
            "a frame without an op for the requested key must not answer for that key"
        );
    }

    /// A config whose stall bound is short enough to observe inside a test.
    ///
    /// `max_flush_ms` is the knob the bounds derive from, so setting it here is the same
    /// lever an operator has — the test is not reaching past the mechanism to a private
    /// constant.
    ///
    /// The WAL declares a stall after `max(1s, 100 × sync_interval_ms)` with requests
    /// queued and no batch completed; `test_config`'s 10 ms interval makes that 1 s. The
    /// client bound is `128 × max_flush_ms` (`LivenessBounds`).
    fn liveness_config(dir: &Path, max_flush_ms: u64, max_pending: usize) -> StorageConfig {
        StorageConfig {
            wal: WalConfig {
                log_dir: dir.to_path_buf(),
                ..WalConfig::test_config()
            },
            batching: AdaptiveBatchConfig {
                max_flush_ms,
                max_pending,
                min_batch_size: 1,
                max_batch_size: max_pending,
                ..AdaptiveBatchConfig::default()
            },
            ..StorageConfig::default()
        }
    }

    /// A healthy adapter under tight bounds must not be reported as stalled. A detector
    /// that fires on everything would make the database unusable.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_working_writer_is_never_reported_as_stalled() {
        let dir = tempfile::tempdir().unwrap();
        let adapter = Arc::new(
            WalStorageAdapter::new_with_config(liveness_config(dir.path(), 25, 65_536))
                .expect("adapter opens"),
        );

        // Continuous writes for longer than the WAL's 1s stall bound, observed while they
        // are in flight: the metrics are sampled every 10ms, so a stall reported at any
        // point would be counted in `writer_stalls_total`.
        let writer = {
            let adapter = adapter.clone();
            tokio::spawn(async move {
                let started = Instant::now();
                let mut written = 0u64;
                while started.elapsed() < Duration::from_millis(1_500) {
                    adapter
                        .put(format!("k{written}").as_bytes(), b"v")
                        .await
                        .expect("an ordinary write must succeed");
                    written += 1;
                }
                written
            })
        };
        while !writer.is_finished() {
            let metrics = adapter.metrics();
            assert!(
                metrics.writer_healthy,
                "a busy writer reported as unhealthy"
            );
            assert_eq!(
                metrics.writer_stalls_total, 0,
                "a busy writer reported as stalled"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let written = writer.await.expect("the writer task must not panic");

        let health = adapter.write_path_health();
        assert!(health.healthy, "healthy writer reported as {health:?}");
        assert_eq!(health.queue_depth, 0);
        assert_eq!(health.publishes_total, written);
        assert!(health.last_publish_age_ms.is_some());
        let metrics = adapter.metrics();
        assert_eq!(metrics.writer_stalls_total, 0);
        assert!(metrics.writer_healthy);
        assert_eq!(metrics.write_queue_depth, 0);
        assert_eq!(metrics.writer_publishes_total, written);
        assert!(metrics.writer_last_publish_unix_ms.is_some());
    }

    /// Dropping an adapter joins the WAL's writer thread before the drop returns.
    ///
    /// The old adapter aborted two tokio tasks and let them notice on their next tick;
    /// the `Wal` instead drains, syncs and joins its `prkdb-wal-writer` thread in its own
    /// `Drop`, which runs when the last `Arc<WalStorageInner>` goes. So: the drop returns
    /// promptly, the inner state (and with it the `Wal`) is gone once it has, and the
    /// directory reopens with everything written before it.
    #[tokio::test(flavor = "multi_thread")]
    async fn dropping_an_adapter_joins_the_writer_thread() {
        let dir = tempfile::tempdir().unwrap();
        let config = WalConfig {
            log_dir: dir.path().to_path_buf(),
            ..WalConfig::test_config()
        };
        let adapter = WalStorageAdapter::new(config.clone()).expect("adapter opens");
        adapter.put(b"k", b"v").await.unwrap();
        let inner = Arc::downgrade(&adapter.inner);

        let started = Instant::now();
        drop(adapter);
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "dropping the adapter took {:?}",
            started.elapsed()
        );
        assert!(
            inner.upgrade().is_none(),
            "the adapter's state, and the Wal whose Drop joins the writer, must be gone"
        );

        let reopened = WalStorageAdapter::open(config).expect("reopen");
        assert_eq!(reopened.get(b"k").await.unwrap(), Some(b"v".to_vec()));
    }

    /// Poll until `check` holds, so a test observes a transient window without racing it.
    async fn wait_until(what: &str, limit: Duration, mut check: impl FnMut() -> bool) {
        let deadline = Instant::now() + limit;
        while Instant::now() < deadline {
            if check() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!("timed out waiting for {what}");
    }

    /// Acceptance 1: a writer that panics answers every waiter, and no caller blocks.
    ///
    /// The panic is injected in `write_at`, on the writer thread. Waiters whose request
    /// was in the batch being written get `WriteNotConfirmed`: their reply is dropped
    /// unanswered by the unwinding, and a panic after the bytes reached the file would
    /// leave the frame on disk. Every request after that, and every later write, gets the
    /// poisoned error, which names the panic, as does the health reason.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_panicking_write_poisons_and_answers_every_waiter() {
        let dir = tempfile::tempdir().unwrap();
        let adapter = Arc::new(
            WalStorageAdapter::new_with_config(liveness_config(dir.path(), 25, 65_536))
                .expect("adapter opens"),
        );
        adapter
            .put(b"before", b"v")
            .await
            .expect("healthy before the fault");

        fault_injection::panic_writer_at(dir.path());
        let waiters: Vec<_> = (0..8u32)
            .map(|i| {
                let adapter = adapter.clone();
                tokio::spawn(async move { adapter.put(format!("k{i}").as_bytes(), b"v").await })
            })
            .collect();
        let mut outcomes = Vec::new();
        for waiter in waiters {
            outcomes.push(tokio::time::timeout(Duration::from_secs(10), waiter).await);
        }
        let later = adapter.put(b"later", b"v").await;
        fault_injection::clear_writer_panic(dir.path());

        for outcome in outcomes {
            let error = outcome
                .expect("every waiter must be answered, not left waiting")
                .expect("the waiting task must not panic")
                .expect_err("a panicking writer cannot confirm a write");
            assert!(
                error.is_write_unconfirmed() || error.to_string().contains("injected writer panic"),
                "a waiter is either not confirmed (in the batch that panicked) or refused \
                 with the panic named; got: {error}"
            );
        }
        let later = later.expect_err("a poisoned log refuses later writes");
        assert!(
            later.to_string().contains("injected writer panic")
                && later.to_string().contains("reopen the database"),
            "a later write must name the panic and what clears it; got: {later}"
        );

        let health = adapter.write_path_health();
        assert!(!health.healthy);
        assert!(
            health
                .reason
                .as_deref()
                .is_some_and(|reason| reason.contains("panicked")),
            "the health reason must name the panic: {health:?}"
        );
        assert_eq!(health.queue_depth, 0, "no waiter may be left behind");
        for i in 0..8u32 {
            assert_eq!(adapter.get(format!("k{i}").as_bytes()).await.unwrap(), None);
        }
        assert_eq!(
            adapter.get(b"before").await.unwrap(),
            Some(b"v".to_vec()),
            "what was published before the panic stays readable"
        );
    }

    /// Acceptance 2: a writer that is alive but completes nothing is detected and reported
    /// unhealthy; the waiting caller is answered `WriteNotConfirmed` at its client bound,
    /// and (acceptance 3) that write may still land: once the stall clears, it does.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_stalled_writer_is_reported_unhealthy() {
        let dir = tempfile::tempdir().unwrap();
        // max_flush_ms 25 => client bound 3.2s, beyond the WAL's 1s stall bound.
        let adapter = WalStorageAdapter::new_with_config(liveness_config(dir.path(), 25, 65_536))
            .expect("adapter opens");
        let bound = LivenessBounds::from_max_flush_ms(25).client_bound;

        let stall = fault_injection::StallGuard::new(dir.path());
        let started = Instant::now();
        let outcome = tokio::time::timeout(Duration::from_secs(20), adapter.put(b"k", b"v")).await;
        let elapsed = started.elapsed();
        let health = adapter.write_path_health();
        drop(stall);

        let error = outcome
            .expect("the caller must be answered, not left waiting")
            .expect_err("a stalled writer confirmed nothing");
        assert!(
            error.is_write_unconfirmed(),
            "the request was queued with the writer, so its outcome is unknown; got: {error}"
        );
        assert!(
            elapsed >= bound && elapsed < bound + Duration::from_secs(5),
            "the caller is answered at its client bound ({bound:?}), took {elapsed:?}"
        );
        assert!(!health.healthy, "the health probe must report the stall");
        assert!(
            health
                .reason
                .as_deref()
                .is_some_and(|reason| reason.contains("stalled")),
            "{health:?}"
        );
        assert_eq!(health.queue_depth, 1);
        assert!(health.oldest_unpublished_age_ms >= 1_000, "{health:?}");

        wait_until("the writer to recover", Duration::from_secs(10), || {
            let health = adapter.write_path_health();
            health.healthy && health.queue_depth == 0
        })
        .await;
        assert_eq!(
            adapter.get(b"k").await.unwrap(),
            Some(b"v".to_vec()),
            "a not-confirmed write may still land, and this one did"
        );
    }

    /// Acceptance 3, at the boundary that matters: the variant survives the trait object
    /// every caller in the codebase actually holds. `PrkDb` stores an
    /// `Arc<dyn StorageAdapter>`, so a variant flattened on the way through it would make
    /// the distinction unobservable however carefully it is defined.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_not_confirmed_variant_survives_the_storage_adapter_boundary() {
        let dir = tempfile::tempdir().unwrap();
        // max_flush_ms 5 => client bound 640ms.
        let storage: Arc<dyn StorageAdapter> = Arc::new(
            WalStorageAdapter::new_with_config(liveness_config(dir.path(), 5, 65_536))
                .expect("adapter opens"),
        );

        let _stall = fault_injection::StallGuard::new(dir.path());
        let result = tokio::time::timeout(
            Duration::from_secs(20),
            storage.put_many(vec![(b"k".to_vec(), b"v".to_vec())]),
        )
        .await
        .expect("the caller must be answered");

        let error = result.expect_err("a stalled writer confirmed nothing");
        assert!(
            matches!(error, StorageError::WriteNotConfirmed(_)),
            "the variant must arrive intact rather than as Internal; got: {error:?}"
        );
        wait_until(
            "the stall to show through the trait object",
            Duration::from_secs(10),
            || !storage.write_path_health().healthy,
        )
        .await;
    }

    #[tokio::test]
    async fn a_settlement_barrier_uses_the_configured_client_deadline() {
        let dir = tempfile::tempdir().unwrap();
        let config = liveness_config(dir.path(), 5, 65_536);
        let adapter = WalStorageAdapter::new_with_config(config).unwrap();
        let bound = adapter.inner.bounds.client_bound;
        tokio::time::pause();
        let (stall, entered) = fault_injection::StallGuard::new_observed(dir.path());
        let write = adapter.put(b"barrier-key", b"value");
        tokio::pin!(write);
        let write_deadline = tokio::time::sleep(bound);
        tokio::pin!(write_deadline);
        assert!(futures::poll!(&mut write_deadline).is_pending());
        assert!(futures::poll!(&mut write).is_pending());
        entered
            .recv_timeout(Duration::from_secs(5))
            .expect("real writer entered stalled write_at before clock advancement");
        tokio::time::advance(bound - Duration::from_millis(1)).await;
        assert!(futures::poll!(&mut write).is_pending());
        tokio::time::advance(Duration::from_millis(1)).await;
        write_deadline.await;
        tokio::task::yield_now().await;
        assert!(matches!(
            futures::poll!(&mut write),
            std::task::Poll::Ready(Err(StorageError::WriteNotConfirmed(_)))
        ));
        let barrier = adapter.barrier();
        tokio::pin!(barrier);
        let barrier_deadline = tokio::time::sleep(bound);
        tokio::pin!(barrier_deadline);
        assert!(futures::poll!(&mut barrier_deadline).is_pending());
        assert!(futures::poll!(&mut barrier).is_pending());
        tokio::time::advance(bound - Duration::from_millis(1)).await;
        assert!(futures::poll!(&mut barrier).is_pending());
        tokio::time::advance(Duration::from_millis(1)).await;
        barrier_deadline.await;
        tokio::task::yield_now().await;
        assert!(matches!(
            futures::poll!(&mut barrier),
            std::task::Poll::Ready(Err(StorageError::WriteNotConfirmed(_)))
        ));
        drop(stall);
        tokio::time::resume();
        adapter.barrier().await.unwrap();
    }

    #[tokio::test]
    async fn a_real_wal_settlement_deadline_quarantines_indexed_storage_waits() {
        use crate::indexed_storage::IndexedStorage;
        #[derive(prkdb_macros::Collection, serde::Serialize, serde::Deserialize, Clone, Debug)]
        struct DeadlineRecord {
            #[id]
            id: u64,
            #[index]
            role: String,
        }
        let dir = tempfile::tempdir().unwrap();
        let config = liveness_config(dir.path(), 5, 65_536);
        {
            let adapter = Arc::new(WalStorageAdapter::new_with_config(config.clone()).unwrap());
            let db = IndexedStorage::new(adapter.clone());
            db.insert(&DeadlineRecord {
                id: 1,
                role: "original".into(),
            })
            .await
            .unwrap();
            let bound = adapter.inner.bounds.client_bound;
            tokio::time::pause();
            let (stall, entered) = fault_injection::StallGuard::new_observed(dir.path());
            let settlement_entered = fault_injection::observe_barrier(dir.path());
            let record = DeadlineRecord {
                id: 1,
                role: "late".into(),
            };
            let write = db.insert(&record);
            tokio::pin!(write);
            assert!(futures::poll!(&mut write).is_pending());
            entered
                .recv_timeout(Duration::from_secs(5))
                .expect("real writer entered before clock advancement");
            tokio::time::advance(bound).await;
            assert!(matches!(
                write.await,
                Err(StorageError::WriteNotConfirmed(_))
            ));
            // If settlement skips the WAL, the observer stays registered forever.
            // Bound the observation with the same paused clock as the write.
            tokio::time::timeout(bound, settlement_entered)
                .await
                .expect("settlement did not enter the WAL barrier")
                .expect("one settlement timer was registered");
            let configured_deadline = tokio::time::sleep(bound);
            tokio::pin!(configured_deadline);
            assert!(futures::poll!(&mut configured_deadline).is_pending());
            let callbacks = AtomicU64::new(0);
            let key = db.update::<DeadlineRecord, _>(&1, |_| {
                callbacks.fetch_add(1, Ordering::SeqCst);
            });
            let bulk = db.update_where::<DeadlineRecord, _, _>(
                |_| true,
                |_| {
                    callbacks.fetch_add(1, Ordering::SeqCst);
                },
            );
            let query = db.query_by::<DeadlineRecord>("role", &"original");
            tokio::pin!(key, bulk, query);
            assert!(futures::poll!(&mut key).is_pending());
            assert!(futures::poll!(&mut bulk).is_pending());
            assert!(futures::poll!(&mut query).is_pending());
            tokio::time::advance(bound - Duration::from_millis(1)).await;
            assert!(futures::poll!(&mut key).is_pending());
            assert!(futures::poll!(&mut bulk).is_pending());
            assert!(futures::poll!(&mut query).is_pending());
            tokio::time::advance(Duration::from_millis(1)).await;
            // The exact configured sleep uses the same timer wheel as timeout;
            // completion must already be observable when that timer fires.
            configured_deadline.await;
            tokio::task::yield_now().await;
            for result in [
                futures::poll!(&mut key).map(|r| r.map(|_| ())),
                futures::poll!(&mut bulk).map(|r| r.map(|_| ())),
                futures::poll!(&mut query).map(|r| r.map(|_| ())),
            ] {
                assert!(
                    matches!(result, std::task::Poll::Ready(Err(StorageError::Internal(ref message))) if message.contains("quarantined") && message.contains("reopen"))
                );
            }
            assert_eq!(callbacks.load(Ordering::SeqCst), 0);
            assert!(matches!(
                db.insert(&DeadlineRecord {
                    id: 2,
                    role: "refused".into()
                })
                .await,
                Err(StorageError::Internal(_))
            ));
            drop(stall);
            tokio::time::resume();
            adapter.barrier().await.unwrap();
            assert!(matches!(
                db.get::<DeadlineRecord>(&1).await,
                Err(StorageError::Internal(_))
            ));
        }
        let reopened = IndexedStorage::new(Arc::new(
            WalStorageAdapter::new_with_config(config).unwrap(),
        ));
        assert_eq!(
            reopened
                .get::<DeadlineRecord>(&1)
                .await
                .unwrap()
                .unwrap()
                .role,
            "late"
        );
        assert!(reopened.get::<DeadlineRecord>(&2).await.unwrap().is_none());
    }

    /// Acceptance 4: with admission exhausted and the writer stalled, a new write waits up
    /// to its client bound and is then refused with backpressure, never queued; memory
    /// stays bounded by `max_queued_bytes`. A write still waiting when the writer resumes
    /// gets in.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_full_queue_makes_writers_wait_then_refuses() {
        let dir = tempfile::tempdir().unwrap();
        let max_flush_ms = 10; // client bound 1.28s
        let bound = LivenessBounds::from_max_flush_ms(max_flush_ms).client_bound;
        let mut config = liveness_config(dir.path(), max_flush_ms, 65_536);
        config.wal.max_queued_bytes = 256;
        let adapter = Arc::new(WalStorageAdapter::new_with_config(config).expect("adapter opens"));

        let stall = fault_injection::StallGuard::new(dir.path());
        // A payload at least as large as the admission budget holds all of it until the
        // writer answers it.
        let filler = {
            let adapter = adapter.clone();
            tokio::spawn(async move { adapter.put(b"filler", &[7u8; 512]).await })
        };
        wait_until("the filler to be queued", Duration::from_secs(10), || {
            adapter.write_path_health().queue_depth == 1
        })
        .await;

        for attempt in 0..3 {
            let key = format!("overflow{attempt}");
            let started = Instant::now();
            let error = tokio::time::timeout(
                bound + Duration::from_secs(5),
                adapter.put(key.as_bytes(), b"v"),
            )
            .await
            .expect("a refused write must be answered at its bound, not left waiting")
            .expect_err("admission is exhausted");
            assert!(
                matches!(error, StorageError::WriteBackpressure(_)),
                "a refused write must say so definitely, so retrying is safe; got: {error:?}"
            );
            assert!(
                started.elapsed() >= bound,
                "the writer must wait for admission up to its bound ({bound:?}) before being \
                 refused; waited {:?}",
                started.elapsed()
            );
            assert_eq!(
                adapter.write_path_health().queue_depth,
                1,
                "a refused write must not be queued"
            );
            assert_eq!(adapter.get(key.as_bytes()).await.unwrap(), None);
        }

        // Backpressure, not a wall: a write waiting for admission gets in once the writer
        // resumes.
        // Drive this exact request while the filler owns all permits. Release
        // the writer as soon as the request is pending, without a scheduling gap.
        let waiting = adapter.put(b"waiting", b"v");
        tokio::pin!(waiting);
        assert!(
            futures::poll!(&mut waiting).is_pending(),
            "the write completed while the filler still held admission"
        );
        assert_eq!(adapter.write_path_health().queue_depth, 1);
        drop(stall);
        tokio::time::timeout(Duration::from_secs(20), waiting)
            .await
            .expect("the waiting write must resolve once the writer resumes")
            .expect("the waiting write must be admitted and land");
        assert_eq!(adapter.get(b"waiting").await.unwrap(), Some(b"v".to_vec()));

        // The filler was queued for longer than its own client bound, so it was answered
        // not-confirmed; it was with the writer all along, and landed once released.
        let filled = tokio::time::timeout(Duration::from_secs(20), filler)
            .await
            .expect("the filler resolves")
            .expect("the task must not panic");
        assert!(
            filled.as_ref().is_err_and(|e| e.is_write_unconfirmed()),
            "{filled:?}"
        );
        assert_eq!(adapter.get(b"filler").await.unwrap(), Some(vec![7u8; 512]));
    }

    /// The observability the spec asks for, read where an operator reads it: queue depth,
    /// the age of the oldest unpublished write, the publish count and the time of the last
    /// publish, while a stall forms and after it clears.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_write_path_publishes_the_numbers_that_show_a_stall_forming() {
        let dir = tempfile::tempdir().unwrap();
        // max_flush_ms 5000 => client bound 640s: the write waits out the stall.
        let adapter = Arc::new(
            WalStorageAdapter::new_with_config(liveness_config(dir.path(), 5_000, 65_536))
                .expect("adapter opens"),
        );
        adapter.put(b"seed", b"v").await.expect("seed write");
        let idle = adapter.write_path_health();
        assert!(idle.healthy && idle.queue_depth == 0, "{idle:?}");
        assert_eq!(idle.publishes_total, 1);

        let stall = fault_injection::StallGuard::new(dir.path());
        let filler = {
            let adapter = adapter.clone();
            tokio::spawn(async move { adapter.put(b"k", b"v").await })
        };
        wait_until(
            "the queued write to show in the depth gauge",
            Duration::from_secs(10),
            || adapter.write_path_health().queue_depth == 1,
        )
        .await;
        wait_until(
            "the stall to be reported with the oldest write's age",
            Duration::from_secs(10),
            || {
                let health = adapter.write_path_health();
                !health.healthy && health.oldest_unpublished_age_ms >= 1_000
            },
        )
        .await;
        let stalled = adapter.write_path_health();
        assert_eq!(
            stalled.publishes_total, 1,
            "nothing publishes while stalled"
        );
        assert!(stalled.last_publish_age_ms.is_some_and(|age| age >= 1_000));
        // The same numbers through `StorageMetrics`, and the stall counted once however
        // often it is observed.
        let gauges = adapter.metrics();
        assert!(!gauges.writer_healthy);
        assert_eq!(gauges.write_queue_depth, 1);
        assert!(gauges.write_queue_oldest_age_ms >= 1_000, "{gauges:?}");
        assert_eq!(adapter.metrics().writer_stalls_total, 1);

        drop(stall);
        tokio::time::timeout(Duration::from_secs(20), filler)
            .await
            .expect("the write resolves once the writer resumes")
            .expect("the filler task must not panic")
            .expect("the write publishes");

        let after = adapter.write_path_health();
        assert!(after.healthy, "{after:?}");
        assert_eq!(after.queue_depth, 0);
        assert_eq!(after.oldest_unpublished_age_ms, 0);
        assert_eq!(after.publishes_total, 2);
        assert!(after.last_publish_age_ms.is_some_and(|age| age < 1_000));
        let gauges = adapter.metrics();
        assert!(gauges.writer_healthy);
        assert_eq!(gauges.write_queue_depth, 0);
        assert_eq!(gauges.write_queue_oldest_age_ms, 0);
        assert_eq!(
            gauges.writer_stalls_total, 1,
            "a recovered stall stays counted"
        );
        assert_eq!(gauges.writer_publishes_total, 2);
        assert!(gauges.writer_last_publish_unix_ms.is_some());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn terminal_wal_barrier_settlement_prevents_any_later_publication() {
        let dir = tempfile::tempdir().unwrap();
        let adapter = WalStorageAdapter::new(WalConfig {
            log_dir: dir.path().to_path_buf(),
            ..WalConfig::test_config()
        })
        .unwrap();
        adapter.put(b"canonical", b"original").await.unwrap();
        fault_injection::fail_append_at(dir.path());
        let failed = adapter.put(b"canonical", b"unpublished").await;
        fault_injection::clear_append_failure(dir.path());
        assert!(failed.is_err());
        adapter
            .barrier()
            .await
            .expect("terminal poison proves earlier requests cannot land");
        let publishes = adapter.write_path_health().publishes_total;
        assert_eq!(
            adapter.get(b"canonical").await.unwrap(),
            Some(b"original".to_vec())
        );
        assert!(adapter.put(b"canonical", b"later").await.is_err());
        adapter.barrier().await.unwrap();
        assert_eq!(adapter.write_path_health().publishes_total, publishes);
        assert_eq!(
            adapter.get(b"canonical").await.unwrap(),
            Some(b"original".to_vec())
        );
    }

    /// A write whose append failed is never visible, does not count as a publish, and
    /// poisons the log until reopen, as a real disk error would (fsyncgate: no retry).
    #[tokio::test(flavor = "multi_thread")]
    async fn a_failed_append_is_never_visible() {
        let dir = tempfile::tempdir().unwrap();
        let config = WalConfig {
            log_dir: dir.path().to_path_buf(),
            ..WalConfig::test_config()
        };
        let adapter = WalStorageAdapter::new(config.clone()).expect("adapter opens");
        assert!(adapter.write_path_health().last_publish_age_ms.is_none());

        fault_injection::fail_append_at(dir.path());
        let refused = adapter.put(b"k", b"v").await;
        let later = adapter.put(b"k2", b"v2").await;
        fault_injection::clear_append_failure(dir.path());

        let error = refused.expect_err("a failed append must be reported to its caller");
        assert!(
            error.to_string().contains("injected append failure")
                && error.to_string().contains("reopen the database"),
            "the error must carry the cause and what clears it; got: {error}"
        );
        assert_eq!(adapter.get(b"k").await.unwrap(), None);
        let later = later.expect_err("the log stays poisoned after a failed write");
        assert!(later.to_string().contains("WAL poisoned"), "{later}");

        let health = adapter.write_path_health();
        assert!(!health.healthy);
        assert!(
            health
                .reason
                .as_deref()
                .is_some_and(|reason| reason.contains("injected append failure")),
            "{health:?}"
        );
        assert_eq!(health.publishes_total, 0, "nothing reached the log");
        assert!(
            health.last_publish_age_ms.is_none(),
            "a failed append must not advance the last-publish clock"
        );
        assert_eq!(adapter.metrics().writer_last_publish_unix_ms, None);

        drop(adapter);
        let reopened = WalStorageAdapter::open(config).expect("reopen clears the poison");
        assert_eq!(reopened.get(b"k").await.unwrap(), None);
        assert_eq!(reopened.get(b"k2").await.unwrap(), None);
        reopened.put(b"k3", b"v3").await.expect("writes again");
        assert_eq!(reopened.write_path_health().publishes_total, 1);
    }
}

#[cfg(test)]
mod adapter_boundary_tests {
    use super::*;
    use std::time::Duration;

    fn adapter(dir: &tempfile::TempDir) -> WalStorageAdapter {
        WalStorageAdapter::builder(dir.path().to_path_buf())
            .build()
            .unwrap()
    }

    #[cfg(not(windows))]
    #[test]
    fn queued_compaction_cannot_pin_the_directory_or_block_last_drop() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        let dir = tempfile::tempdir().unwrap();
        runtime.block_on(async {
            let config = || StorageConfig {
                compaction: CompactionConfig {
                    min_interval: Duration::from_millis(1),
                    min_wal_size_bytes: 1,
                    ..CompactionConfig::default()
                },
                ..StorageConfig::new(dir.path().to_path_buf())
            };
            let adapter = WalStorageAdapter::new_with_config(config()).unwrap();
            let gate = adapter._guard.as_ref().unwrap().0.clone();
            // Only the compaction task may be queued. The sole blocking
            // worker remains occupied until we have reopened the directory.
            let (entered, ready) = tokio::sync::oneshot::channel();
            let (release, held) = std::sync::mpsc::channel::<()>();
            let worker = tokio::task::spawn_blocking(move || {
                entered.send(()).unwrap();
                held.recv()
            });
            ready.await.unwrap();
            tokio::time::timeout(Duration::from_secs(2), gate.queued.notified())
                .await
                .unwrap();
            // Assert before drop. A regression unwinds the channel first,
            // releasing the worker instead of deadlocking the test.
            assert!(!gate.state.lock().running, "a queued pass claimed the gate");
            assert_eq!(Arc::strong_count(&adapter.inner), 1);
            drop(adapter);
            let reopened = WalStorageAdapter::new_with_config(config()).unwrap();
            release.send(()).unwrap();
            worker.await.unwrap().expect("worker release signal");
            drop(reopened);
        });
    }

    #[tokio::test]
    async fn only_the_last_adapter_stops_background_compaction() {
        let dir = tempfile::tempdir().unwrap();
        let adapter =
            WalStorageAdapter::new_with_config(StorageConfig::new(dir.path().to_path_buf()))
                .unwrap();
        let gate = adapter._guard.as_ref().unwrap().0.clone();
        let last = adapter.clone();
        drop(adapter);
        assert!(!gate.state.lock().closing);
        assert!(!gate.closing.load(Ordering::Acquire));
        drop(last);
        assert!(gate.state.lock().closing);
        assert!(gate.closing.load(Ordering::Acquire));
    }

    #[test]
    fn dropping_an_unrun_compaction_pass_releases_the_gate() {
        let gate = Arc::new(BackgroundGate::default());
        gate.state.lock().running = true;
        // The runtime can discard the task before its closure runs. Observe
        // the completion state directly before attempting a blocking close.
        drop(PassDone(gate.clone()));
        assert!(!gate.state.lock().running);
    }

    #[test]
    fn raft_keys_use_independent_binary_uuids() {
        let a = raft_key();
        let b = raft_key();
        assert_ne!(a, b);
        for key in [a, b] {
            let suffix = key.strip_prefix(b"__raft_log/").unwrap();
            assert_eq!(uuid::Uuid::from_slice(suffix).unwrap().get_version_num(), 4);
        }
    }

    #[tokio::test]
    async fn deletes_shadow_earlier_values_and_evict_cached_writes() {
        let dir = tempfile::tempdir().unwrap();
        let db = adapter(&dir);
        let key = b"key".to_vec();
        let put = BatchOp::Put {
            key: key.clone(),
            value: vec![7],
        };
        let del = BatchOp::Delete { key: key.clone() };
        assert_eq!(value_in_batch(vec![put.clone(), del.clone()], &key), None);
        db.write(vec![put]).await.unwrap();
        assert!(db.inner.cache.get(&key).await.is_some());
        db.write(vec![del]).await.unwrap();
        assert!(db.inner.cache.get(&key).await.is_none());
    }

    #[tokio::test]
    async fn distinct_prefixes_yields_once_per_full_turn_of_live_keys() {
        use std::task::Poll;

        // Poll the scan directly so neither wall time nor another task's scheduling
        // can obscure an early, missing or repeated cooperative yield.
        let dir = tempfile::tempdir().unwrap();
        let db = adapter(&dir);
        db.put_batch(
            (0..16_383u16)
                .map(|key| (key.to_be_bytes().to_vec(), vec![1]))
                .collect(),
        )
        .await
        .unwrap();
        {
            let mut short = db.distinct_prefixes(&[0xff], 1);
            assert!(matches!(futures::poll!(&mut short), Poll::Ready(Ok(v)) if v.is_empty()));
        }
        db.put(&[0xff, 0], b"v").await.unwrap();
        let mut full = db.distinct_prefixes(&[0xff], 1);
        assert!(futures::poll!(&mut full).is_pending());
        assert!(matches!(
            futures::poll!(&mut full),
            Poll::Ready(Ok(v)) if v == [vec![0xff]]
        ));
    }

    #[test]
    fn atomic_frame_limit_reports_encoded_bytes_when_payload_alone_fills_the_limit() {
        use prkdb_core::wal::{frame::MAX_PAYLOAD_LEN, CompressionType};

        for (compression, header) in [
            (CompressionType::None, Batch::HEADER_LEN),
            (CompressionType::Lz4, 0),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let mut config = WalConfig::test_config();
            config.log_dir = dir.path().to_path_buf();
            config.compression.compression_type = compression;
            let db = WalStorageAdapter::new(config).unwrap();
            // At the input bound the diagnostic still knows the exact length
            // checked, including the header only for uncompressed writes.
            let encoded = Batch::raw_len(1, 0, MAX_PAYLOAD_LEN) + header;
            let Err(StorageError::Validation(message)) = db.check_batch_size(1, 0, MAX_PAYLOAD_LEN)
            else {
                panic!("a full payload cannot leave space for framing");
            };
            assert!(message.contains(&format!("{encoded} bytes")), "{message}");
        }
    }

    #[test]
    fn atomic_frame_limits_reject_overflowing_counts_and_payloads() {
        let dir = tempfile::tempdir().unwrap();
        let db = adapter(&dir);
        for (puts, deletes, bytes) in [
            (1, 0, usize::MAX),
            (usize::MAX, 0, 0),
            (0, usize::MAX, 0),
            (usize::MAX, 1, 0),
            (1, 1, usize::MAX - 18),
        ] {
            assert!(matches!(
                db.check_batch_size(puts, deletes, bytes),
                Err(StorageError::Validation(_))
            ));
        }
    }

    #[tokio::test]
    async fn submit_batch_counts_put_keys_values_and_delete_keys() {
        use prkdb_types::storage::WriteOp;

        let dir = tempfile::tempdir().unwrap();
        let db = adapter(&dir);
        db.put(b"gone", b"old").await.unwrap();
        let before = db.metrics();
        db.submit_batch(vec![
            WriteOp::Put {
                key: bytes::Bytes::from_static(b"abc"),
                value: bytes::Bytes::from_static(b"12345"),
            },
            WriteOp::Delete {
                key: bytes::Bytes::from_static(b"gone"),
            },
        ])
        .await
        .unwrap()
        .await
        .unwrap();
        let after = db.metrics();
        assert_eq!(after.write_batches_total - before.write_batches_total, 1);
        assert_eq!(after.writes_total - before.writes_total, 2);
        assert_eq!(
            after.write_bytes_total - before.write_bytes_total,
            3 + 5 + 4
        );
    }

    #[tokio::test]
    async fn event_and_outbox_metrics_charge_only_the_record_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let db = adapter(&dir);
        let before = db.metrics().write_bytes_total;
        db.put_with_event(b"abc", b"12345", "stream", b"payload")
            .await
            .unwrap();
        assert_eq!(db.metrics().write_bytes_total - before, 8);
        db.put_with_outbox(b"def", b"67589", "message", b"payload")
            .await
            .unwrap();
        assert_eq!(db.metrics().write_bytes_total - before, 16);
        let (rows, cursor) = db
            .changes_in_collection_checked("items", ChangeCursor::default())
            .await
            .unwrap();
        assert_eq!(
            rows.iter().map(|row| row.key()).collect::<Vec<_>>(),
            [b"abc".as_slice(), b"def".as_slice()]
        );
        assert_eq!(cursor.lsn, db.inner.wal.acked_lsn());
    }

    #[tokio::test]
    async fn snapshot_resolves_each_id_independently_and_rejects_a_removed_id() {
        let dir = tempfile::tempdir().unwrap();
        let db = adapter(&dir);
        let loc = db
            .write(vec![
                BatchOp::OutboxPut {
                    id: "a".into(),
                    payload: vec![1],
                },
                BatchOp::OutboxPut {
                    id: "b".into(),
                    payload: vec![2],
                },
                BatchOp::OutboxPut {
                    id: "c".into(),
                    payload: vec![3],
                },
                BatchOp::OutboxRemove { id: "c".into() },
                BatchOp::Event {
                    idx: 0,
                    stream: "updates".into(),
                    payload: vec![4],
                },
            ])
            .await
            .unwrap();
        let messages = db.outbox_list().await.unwrap();
        assert_eq!(messages.len(), 3);
        assert!(messages.contains(&("a".to_owned(), vec![1])));
        assert!(messages.contains(&("b".to_owned(), vec![2])));
        // Model a corrupt index pointing to a frame where the final operation removed c.
        db.inner.outbox.pin().insert("c".to_owned(), loc);
        assert!(
            matches!(db.outbox_list().await,Err(StorageError::Corruption(message)) if message.contains("missing outbox entry"))
        );
    }

    #[tokio::test]
    async fn checkpoint_refuses_coverage_beyond_the_synced_tail() {
        let dir = tempfile::tempdir().unwrap();
        let db = adapter(&dir);
        db.put(b"k", b"v").await.unwrap();
        db.inner
            .applied_lsn
            .store(db.inner.wal.acked_lsn() + 1, Ordering::Release);
        assert!(
            matches!(db.save_checkpoint(),Err(StorageError::Internal(message)) if message.contains("snapshot references LSN"))
        );
    }

    #[tokio::test]
    async fn disabling_either_background_limit_leaves_the_gate_unclaimed() {
        for (min_interval, min_wal_size_bytes) in
            [(Duration::ZERO, 1), (Duration::from_secs(1), u64::MAX)]
        {
            let dir = tempfile::tempdir().unwrap();
            let db = WalStorageAdapter::builder(dir.path().to_path_buf())
                .with_compaction_config(crate::storage::CompactionConfig {
                    min_interval,
                    min_wal_size_bytes,
                    ..Default::default()
                })
                .build()
                .unwrap();
            let gate = Arc::new(BackgroundGate::default());
            db.spawn_background_compaction(gate.clone());
            assert_eq!(Arc::strong_count(&gate), 1);
        }
    }

    /// A sealed segment with a dead record and a live one, so compaction rewrites it.
    async fn partly_obsolete_segment(db: &WalStorageAdapter) {
        db.put(b"live", b"kept").await.unwrap();
        obsolete_segment(db).await;
    }

    async fn obsolete_segment(db: &WalStorageAdapter) {
        db.put(b"k", b"old").await.unwrap();
        db.inner.wal.roll().await.unwrap();
        db.put(b"k", b"new").await.unwrap();
    }

    #[tokio::test]
    async fn blocking_compaction_reclaims_an_obsolete_segment() {
        let dir = tempfile::tempdir().unwrap();
        let db = adapter(&dir);
        obsolete_segment(&db).await;
        let report = db.compact_blocking().unwrap();
        assert_eq!(report.segments_removed, 1);
        assert!(report.bytes_after < report.bytes_before);
        assert_eq!(db.get(b"k").await.unwrap(), Some(b"new".to_vec()));
    }

    #[tokio::test]
    async fn background_limits_are_inclusive_and_both_must_be_met() {
        let dir = tempfile::tempdir().unwrap();
        let reference = adapter(&dir);
        obsolete_segment(&reference).await;
        let size = reference.inner.wal.log_bytes().unwrap();
        for (min_wal_size_bytes, min_dead_ratio, ready) in [
            (size + 1, 1.0, false),
            (size, 1.0, true),
            (size - 1, 0.5, true),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let db = WalStorageAdapter::builder(dir.path().to_path_buf())
                .with_compaction_config(crate::storage::CompactionConfig {
                    min_interval: Duration::ZERO,
                    min_wal_size_bytes,
                    min_dead_ratio,
                    ..Default::default()
                })
                .build()
                .unwrap();
            assert!(db.background_compaction_pass(&|| false).unwrap().is_none());
            obsolete_segment(&db).await;
            assert_eq!(db.inner.wal.log_bytes().unwrap(), size);
            assert_eq!(
                db.background_compaction_pass(&|| false).unwrap().is_some(),
                ready
            );
        }
    }
    #[tokio::test]
    async fn change_scan_refuses_a_missing_acknowledged_frame() {
        use prkdb_core::wal::segment::segment_file_name;
        let dir = tempfile::tempdir().unwrap();
        let db = adapter(&dir);
        let loc = db
            .write(vec![BatchOp::Put {
                key: b"k".to_vec(),
                value: vec![1],
            }])
            .await
            .unwrap();
        db.flush().await.unwrap();
        assert_eq!(db.inner.wal.log_state().log_start, loc.lsn);
        let path = db
            .inner
            .config
            .wal
            .log_dir
            .join(segment_file_name(loc.segment));
        // Simulate losing the entire acknowledged frame while the writer is idle.
        std::fs::OpenOptions::new()
            .write(true)
            .open(path)
            .unwrap()
            .set_len(loc.offset)
            .unwrap();
        assert!(
            matches!(db.scan_changes(0),Err(StorageError::Corruption(message)) if message.contains("before acknowledged LSN"))
        );
    }

    #[tokio::test]
    async fn reclaimable_distinguishes_shutdown_from_corruption() {
        use prkdb_core::wal::segment::segment_file_name;
        let dir = tempfile::tempdir().unwrap();
        let db = adapter(&dir);
        db.put(b"key", b"value").await.unwrap();
        db.inner.wal.roll().await.unwrap();
        let sealed = db.inner.wal.sealed_segments().unwrap();
        assert_eq!(sealed.len(), 1);
        assert_eq!(
            compaction::reclaimable(&db.compaction_ctx(&|| true)).unwrap(),
            (sealed[0].len, 0)
        );
        let file = dir.path().join(segment_file_name(sealed[0].first_lsn));
        // Damage the header without changing the enumerated segment length.
        use std::io::Write;
        std::fs::OpenOptions::new()
            .write(true)
            .open(file)
            .unwrap()
            .write_all(&[0; 8])
            .unwrap();
        assert!(compaction::reclaimable(&db.compaction_ctx(&|| false)).is_err());
    }

    #[tokio::test]
    async fn background_pass_skips_a_small_fraction_of_dead_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let db = WalStorageAdapter::builder(dir.path().to_path_buf())
            .with_compaction_config(crate::storage::CompactionConfig {
                min_interval: Duration::ZERO,
                min_wal_size_bytes: 0,
                min_dead_ratio: 0.9,
                ..Default::default()
            })
            .build()
            .unwrap();
        assert!(db.background_compaction_pass(&|| false).unwrap().is_none());
        db.put(b"keep", &[7; 128]).await.unwrap();
        db.put(b"other", b"old").await.unwrap();
        db.inner.wal.roll().await.unwrap();
        db.put(b"other", b"new").await.unwrap();
        let (sealed, dead) = compaction::reclaimable(&db.compaction_ctx(&|| false)).unwrap();
        assert!(dead > 0 && dead * 10 < sealed * 9);
        assert!(db.background_compaction_pass(&|| false).unwrap().is_none());
    }

    use prkdb_core::vfs::{OpenMode, VfsFile};
    type ReadHook = Arc<std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>>>;
    #[derive(Default)]
    struct MovingFs(ReadHook, Arc<RewriteProbe>);
    #[derive(Default)]
    struct RewriteProbe {
        fail_after_rename: AtomicBool,
        renamed: AtomicBool,
        payload_written: AtomicBool,
        synced: AtomicBool,
    }
    struct MovingFile(Arc<dyn VfsFile>, ReadHook, Option<Arc<RewriteProbe>>);
    impl VfsFile for MovingFile {
        fn read_at(&self, offset: u64, buf: &mut [u8]) -> std::io::Result<usize> {
            let callback = self.1.lock().unwrap().take();
            if let Some(callback) = callback {
                callback();
            }
            self.0.read_at(offset, buf)
        }
        fn write_at(&self, offset: u64, buf: &[u8]) -> std::io::Result<()> {
            self.0.write_at(offset, buf)?;
            if let Some(probe) = &self.2 {
                if offset != 0 {
                    probe.payload_written.store(true, Ordering::Release);
                }
            }
            Ok(())
        }
        fn len(&self) -> std::io::Result<u64> {
            self.0.len()
        }
        fn set_len(&self, len: u64) -> std::io::Result<()> {
            self.0.set_len(len)
        }
        fn sync_data(&self) -> std::io::Result<()> {
            if let Some(probe) = &self.2 {
                probe.synced.store(true, Ordering::Release);
            }
            self.0.sync_data()
        }
    }
    impl Vfs for MovingFs {
        fn open(&self, p: &Path, m: OpenMode) -> std::io::Result<Arc<dyn VfsFile>> {
            Ok(Arc::new(MovingFile(
                StdVfs.open(p, m)?,
                self.0.clone(),
                None,
            )))
        }
        fn create(&self, p: &Path) -> std::io::Result<Arc<dyn VfsFile>> {
            Ok(Arc::new(MovingFile(
                StdVfs.create(p)?,
                self.0.clone(),
                p.extension()
                    .is_some_and(|ext| ext == "compact")
                    .then(|| self.1.clone()),
            )))
        }
        fn rename(&self, a: &Path, b: &Path) -> std::io::Result<()> {
            StdVfs.rename(a, b)?;
            if a.extension().is_some_and(|ext| ext == "compact") {
                self.1.renamed.store(true, Ordering::Release);
            }
            Ok(())
        }
        fn remove(&self, p: &Path) -> std::io::Result<()> {
            StdVfs.remove(p)
        }
        fn create_dir_all(&self, p: &Path) -> std::io::Result<()> {
            StdVfs.create_dir_all(p)
        }
        fn read_dir(&self, p: &Path) -> std::io::Result<Vec<PathBuf>> {
            StdVfs.read_dir(p)
        }
        fn exists(&self, p: &Path) -> std::io::Result<bool> {
            StdVfs.exists(p)
        }
        fn sync_dir(&self, d: &Path) -> std::io::Result<()> {
            if self.1.renamed.load(Ordering::Acquire)
                && self.1.fail_after_rename.swap(false, Ordering::AcqRel)
            {
                return Err(std::io::Error::other("rewrite directory sync"));
            }
            StdVfs.sync_dir(d)
        }
        fn lock_exclusive(&self, p: &Path) -> std::io::Result<Box<dyn LockGuard>> {
            StdVfs.lock_exclusive(p)
        }
    }

    #[cfg(not(windows))]
    #[tokio::test]
    async fn compaction_starts_another_batch_at_the_segment_limit() {
        let dir = tempfile::tempdir().unwrap();
        let db = adapter(&dir);
        // The oldest segment keeps one live value, so none can go without a rewrite.
        // The final unsealed put supersedes every other sealed value.
        db.put(b"live", b"kept").await.unwrap();
        for i in 0..=compaction::BATCH_SEGMENTS {
            db.put(b"key", &i.to_le_bytes()).await.unwrap();
            db.inner.wal.roll().await.unwrap();
        }
        db.put(b"key", b"current").await.unwrap();
        let mut batches = Vec::new();
        let mut written = 0;
        db.compact_inner(
            &mut |step| {
                match step {
                    CompactionStep::CompactFileWritten { .. } => written += 1,
                    CompactionStep::LogSynced => batches.push(std::mem::take(&mut written)),
                    _ => {}
                }
                Ok(())
            },
            &|| false,
        )
        .unwrap();
        assert_eq!(batches, [8, 1]);
        assert_eq!(db.get(b"key").await.unwrap().unwrap(), b"current");
    }

    #[cfg(not(windows))]
    #[tokio::test]
    async fn compaction_cleanup_ignores_unrelated_files_and_reports_scan_failures() {
        let dir = tempfile::tempdir().unwrap();
        let db = adapter(&dir);
        let scratch = dir.path().join("old.wal.compact");
        let unrelated = dir.path().join("keep.compact");
        std::fs::write(&scratch, b"discard").unwrap();
        std::fs::write(&unrelated, b"keep").unwrap();
        let mut steps = Vec::new();
        db.compact_inner(
            &mut |s| {
                steps.push(s);
                Ok(())
            },
            &|| false,
        )
        .unwrap();
        assert!(!scratch.exists());
        assert_eq!(std::fs::read(unrelated).unwrap(), b"keep");
        assert!(steps.is_empty(), "no rewrite should publish a checkpoint");

        obsolete_segment(&db).await;
        let stopped = db.compact_inner(&mut |_| Ok(()), &|| true).unwrap();
        assert!(stopped.stopped_early);
        let first = db.inner.wal.sealed_segments().unwrap()[0].first_lsn;
        let file = db.inner.wal.segment_path(first);
        use std::io::Write;
        std::fs::OpenOptions::new()
            .write(true)
            .open(file)
            .unwrap()
            .write_all(&[0; 8])
            .unwrap();
        assert!(db.compact_blocking().is_err());
    }

    #[cfg(not(windows))]
    #[tokio::test]
    async fn compaction_syncs_only_when_the_replacement_needs_it() {
        for (flush, dead) in [(false, false), (true, false), (false, true), (true, true)] {
            let dir = tempfile::tempdir().unwrap();
            let mut config = StorageConfig::new(dir.path().to_owned());
            config.wal.sync_mode = prkdb_core::wal::SyncMode::Fast;
            // Keep periodic syncing out of this fixture so the test controls
            // whether the replacement is durable when compaction starts.
            config.wal.sync_interval_ms = 60_000;
            let db = WalStorageAdapter::new_with_config(config).unwrap();
            if dead {
                obsolete_segment(&db).await;
            } else {
                partly_obsolete_segment(&db).await;
            }
            if flush {
                db.flush().await.unwrap();
            }
            let wal = &db.inner.wal;
            let needed = wal.acked_lsn();
            assert_eq!(wal.durable_lsn() == needed, flush);
            let report = db
                .compact_inner(
                    &mut |step| {
                        if step == CompactionStep::LogSynced {
                            assert_eq!(wal.durable_lsn(), needed);
                        }
                        Ok(())
                    },
                    &|| false,
                )
                .unwrap();
            assert_eq!(report.log_syncs, if flush { 0 } else { 1 });
            assert_eq!(report.segments_rewritten, usize::from(!dead));
            assert_eq!(report.segments_removed, usize::from(dead));
        }
    }

    #[cfg(not(windows))]
    #[tokio::test]
    async fn replacement_sync_failure_still_relocates_the_surviving_value() {
        let dir = tempfile::tempdir().unwrap();
        let fs = Arc::new(MovingFs::default());
        let db =
            WalStorageAdapter::open_with_vfs(StorageConfig::new(dir.path().to_owned()), fs.clone())
                .unwrap();
        db.put(b"k", &[7; 256]).await.unwrap();
        db.put(b"survivor", b"value").await.unwrap();
        db.inner.wal.roll().await.unwrap();
        db.put(b"k", b"new").await.unwrap();
        let location = || *db.inner.index.pin().get(&b"survivor"[..]).unwrap();
        let before = location();
        fs.1.fail_after_rename.store(true, Ordering::Release);
        let error = db.compact_blocking().unwrap_err();
        assert!(
            error.to_string().contains("rewrite directory sync"),
            "{error}"
        );
        let after = location();
        assert_eq!(after.lsn, before.lsn);
        assert!(after.offset < before.offset);
        db.inner.cache.clear().await;
        assert_eq!(db.get(b"survivor").await.unwrap().unwrap(), b"value");
    }

    #[tokio::test]
    async fn cancellation_after_the_last_write_skips_only_the_discarded_rewrite_sync() {
        let dir = tempfile::tempdir().unwrap();
        let fs = Arc::new(MovingFs::default());
        let db =
            WalStorageAdapter::open_with_vfs(StorageConfig::new(dir.path().to_owned()), fs.clone())
                .unwrap();
        partly_obsolete_segment(&db).await;
        let cancelled = || fs.1.payload_written.load(Ordering::Acquire);
        let report = db.compact_inner(&mut |_| Ok(()), &cancelled).unwrap();
        assert!(cancelled());
        assert!(
            !fs.1.synced.load(Ordering::Acquire),
            "cancelled scratch file was synced"
        );
        assert_eq!(report.segments_rewritten, 0);
        assert!(!std::fs::read_dir(dir.path()).unwrap().any(|entry| entry
            .unwrap()
            .path()
            .extension()
            .is_some_and(|ext| ext == "compact")));
        assert_eq!(db.get(b"k").await.unwrap().unwrap(), b"new");

        // The same rewrite without cancellation must still sync before publication.
        db.compact_blocking().unwrap();
        assert!(fs.1.synced.load(Ordering::Acquire));
        drop(db);
        let reopened = adapter(&dir);
        assert_eq!(reopened.get(b"k").await.unwrap().unwrap(), b"new");
    }

    #[tokio::test]
    async fn a_changed_outbox_location_is_resolved_again_before_reporting_corruption() {
        let dir = tempfile::tempdir().unwrap();
        let fs = Arc::new(MovingFs::default());
        let db =
            WalStorageAdapter::open_with_vfs(StorageConfig::new(dir.path().to_owned()), fs.clone())
                .unwrap();
        let stale = db
            .write(vec![BatchOp::Put {
                key: b"k".to_vec(),
                value: vec![2],
            }])
            .await
            .unwrap();
        let current = db
            .write(vec![BatchOp::OutboxPut {
                id: "a".into(),
                payload: vec![8],
            }])
            .await
            .unwrap();
        let index = db.inner.outbox.clone();
        // Model a snapshot whose old offset no longer contains this message.
        // Publish the corrected mapping exactly between snapshot and read.
        index.pin().insert("a".into(), stale);
        *fs.0.lock().unwrap() = Some(Box::new(move || {
            index.pin().insert("a".into(), current);
        }));
        assert_eq!(db.outbox_list().await.unwrap(), [("a".into(), vec![8])]);
        assert!(fs.0.lock().unwrap().is_none());
    }
}

/// The rules of `overridden_ops`, checked through the public `submit_batch`.
#[cfg(test)]
mod submit_batch_override_tests {
    use super::*;
    use prkdb_types::storage::WriteOp;

    fn open(dir: &Path) -> WalStorageAdapter {
        WalStorageAdapter::new(WalConfig {
            log_dir: dir.to_path_buf(),
            ..WalConfig::test_config()
        })
        .unwrap()
    }

    fn put(key: &[u8], value: &[u8]) -> WriteOp {
        WriteOp::Put {
            key: key.to_vec().into(),
            value: value.to_vec().into(),
        }
    }

    fn del(key: &[u8]) -> WriteOp {
        WriteOp::Delete {
            key: key.to_vec().into(),
        }
    }

    async fn cached(db: &WalStorageAdapter, key: &[u8]) -> Option<Vec<u8>> {
        let hit = db.inner.cache.get(&key.to_vec()).await;
        hit.map(|(_, value)| value.into_vec())
    }

    #[tokio::test]
    async fn the_last_op_of_each_key_wins_cached_uncached_and_after_reopening() {
        type Case = (&'static str, Vec<WriteOp>, [Option<&'static [u8]>; 2]);
        let cases: Vec<Case> = vec![
            (
                "repeated put",
                vec![put(b"a", b"1"), put(b"a", b"2")],
                [Some(b"2"), Some(b"old")],
            ),
            (
                "put then delete",
                vec![put(b"a", b"1"), del(b"a")],
                [None, Some(b"old")],
            ),
            (
                "delete then put",
                vec![del(b"a"), put(b"a", b"1")],
                [Some(b"1"), Some(b"old")],
            ),
            (
                "put, delete, put",
                vec![put(b"a", b"1"), del(b"a"), put(b"a", b"2")],
                [Some(b"2"), Some(b"old")],
            ),
            (
                "interleaved keys",
                vec![
                    put(b"a", b"1"),
                    del(b"b"),
                    put(b"b", b"2"),
                    del(b"a"),
                    put(b"b", b"3"),
                ],
                [None, Some(b"3")],
            ),
            (
                "interleaved the other way",
                vec![del(b"a"), put(b"b", b"1"), put(b"a", b"2"), del(b"b")],
                [Some(b"2"), None],
            ),
        ];
        for (name, ops, want) in cases {
            let dir = tempfile::tempdir().unwrap();
            let db = open(dir.path());
            db.put(b"a", b"old").await.unwrap();
            db.put(b"b", b"old").await.unwrap();
            db.submit_batch(ops).await.unwrap().await.unwrap();
            for (key, want) in [&b"a"[..], b"b"].into_iter().zip(want) {
                let want = want.map(<[u8]>::to_vec);
                assert_eq!(cached(&db, key).await, want, "{name}: cached");
                assert_eq!(db.get(key).await.unwrap(), want, "{name}: read");
            }
            db.inner.cache.clear().await;
            for (key, want) in [&b"a"[..], b"b"].into_iter().zip(want) {
                let want = want.map(<[u8]>::to_vec);
                assert_eq!(db.get(key).await.unwrap(), want, "{name}: from the file");
            }
            drop(db);
            let db = open(dir.path());
            for (key, want) in [&b"a"[..], b"b"].into_iter().zip(want) {
                let want = want.map(<[u8]>::to_vec);
                assert_eq!(db.get(key).await.unwrap(), want, "{name}: reopened");
            }
        }
    }

    /// Reads made while batches are published see only states that a commit left behind.
    #[test]
    fn readers_during_a_publish_see_no_overridden_op() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let _in_runtime = rt.enter();
        let dir = tempfile::tempdir().unwrap();
        let db = open(dir.path());
        rt.block_on(async {
            db.put(b"kept", b"good").await.unwrap();
            db.put(b"twice", b"good").await.unwrap();
        });
        let done = AtomicBool::new(false);
        let during_publish = AtomicU64::new(0);
        std::thread::scope(|scope| {
            let (db, done, during_publish, rt) = (&db, &done, &during_publish, &rt);
            let reader = scope.spawn(move || {
                let mut wrong = std::collections::BTreeMap::<&str, u32>::new();
                while !done.load(Ordering::Acquire) {
                    let publishing = || db.inner.publish.try_read().is_none();
                    let before = publishing();
                    let read = |key: &[u8]| rt.block_on(db.get(key)).unwrap();
                    if read(b"dead").is_some() {
                        *wrong.entry("a deleted put was read").or_default() += 1;
                    }
                    if read(b"kept").as_deref() != Some(&b"good"[..]) {
                        *wrong.entry("a replaced key was missing").or_default() += 1;
                    }
                    if read(b"twice").as_deref() != Some(&b"good"[..]) {
                        *wrong.entry("a superseded put was read").or_default() += 1;
                    }
                    if before && publishing() {
                        during_publish.fetch_add(1, Ordering::Relaxed);
                    }
                }
                wrong
            });
            let written = rt.block_on(async {
                for _ in 0..200 {
                    if during_publish.load(Ordering::Relaxed) >= 100 {
                        break;
                    }
                    let mut ops = vec![put(b"dead", b"bad"), del(b"kept"), put(b"twice", b"bad")];
                    ops.extend((0..5_000u32).map(|i| put(&i.to_be_bytes(), b"v")));
                    ops.extend([del(b"dead"), put(b"kept", b"good"), put(b"twice", b"good")]);
                    db.submit_batch(ops).await?.await?;
                }
                Ok::<_, StorageError>(())
            });
            done.store(true, Ordering::Release);
            written.unwrap();
            assert_eq!(reader.join().unwrap(), std::collections::BTreeMap::new());
            assert!(during_publish.load(Ordering::Relaxed) >= 100);
        });
    }
}
