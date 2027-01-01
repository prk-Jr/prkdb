//! `Wal`: the single, globally ordered write-ahead log (Task 2.6, decision record §7).
//!
//! One dedicated writer thread owns the active segment and every mutation to it. Callers
//! reserve admission (bounded by bytes), queue a payload, and either await the ack
//! (`Reservation`/`PendingAppend`) or block on it (`append_blocking`). The writer batches
//! whatever is already queued into one `write_at`, syncs per `SyncMode`, runs commit hooks
//! in LSN order, then answers every request in the batch. Any I/O error, or a panicking
//! hook, poisons the log: no failed `fsync` is ever retried (fsyncgate).
//!
//! Ported from the Task 2.1 spike's `SingleLog`/`writer_loop` and completed with
//! everything the spike deliberately omitted: error poisoning, bounded admission, reads,
//! recovery and the writer-liveness probe (decision record §6 risk 5).

use crate::vfs::{OpenMode, Vfs, VfsFile};
use crate::wal::config::{FrontRelease, SyncMode, WalConfig};
use crate::wal::frame::{encode_frame, FrameKind, Lsn, MAX_PAYLOAD_LEN};
use crate::wal::log_state::{LogState, Restarts, StateFile};
use crate::wal::release;
use crate::wal::segment::{
    read_frame, scan_segment, scan_segment_flow, scan_segment_from, segment_file_name,
    write_segment_header, RecordLoc, ScanFlowVisitor, ScanVisitor, SegmentScan, SEGMENT_HEADER_LEN,
};
use crate::wal::WalError;
use std::collections::BTreeMap;
use std::ops::ControlFlow;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::{Path, PathBuf};
use std::sync::atomic::{fence, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::{Arc, OnceLock, RwLock};
use std::task::{Context as TaskContext, Poll};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};
use tokio::sync::{oneshot, watch, OwnedSemaphorePermit, Semaphore};

/// Options the writer thread runs under. Constructed from [`WalConfig`] with
/// [`WalOptions::from_config`].
#[derive(Debug, Clone)]
pub struct WalOptions {
    pub sync_mode: SyncMode,
    /// Fast mode's sync target (see [`SyncMode::Fast`]): a target, not a bound on what a
    /// power cut can lose. `durable_lsn` is the guarantee.
    pub sync_interval: Duration,
    pub segment_bytes: u64,
    pub max_batch_bytes: usize,
    pub max_queued_bytes: usize,
    /// What may release segments from the front of the log; fixed at open. Keyed
    /// directories keep the default, [`FrontRelease::ElidedOnly`].
    pub front_release: FrontRelease,
    /// Frame kind assigned to every append. Keyed writers retain `Batch`.
    pub append_kind: FrameKind,
    /// Exclusive bound on allocated LSNs. Streams reserve their final offset block
    /// for the next cursor; `None` preserves the keyed writer's unrestricted range.
    pub lsn_limit: Option<Lsn>,
}

impl WalOptions {
    pub fn from_config(c: &WalConfig) -> Self {
        WalOptions {
            sync_mode: c.sync_mode,
            sync_interval: Duration::from_millis(c.sync_interval_ms),
            segment_bytes: c.segment_bytes,
            max_batch_bytes: c.max_batch_bytes,
            max_queued_bytes: c.max_queued_bytes,
            front_release: FrontRelease::ElidedOnly,
            append_kind: FrameKind::Batch,
            lsn_limit: None,
        }
    }
}

/// Runs on the writer thread, in LSN order, after the frame is durable (`Durable`) or
/// written (`Fast`), and before the appender's future resolves. Must not block or panic;
/// a panic poisons the log (it runs inside the writer's `catch_unwind`).
pub type CommitHook = Box<dyn FnOnce(RecordLoc) + Send>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WalHealth {
    Healthy,
    /// Requests are queued and no batch or Fast catch-up sync completed for longer than
    /// the stall bound.
    Stalled {
        queued_bytes: usize,
        oldest_ms: u64,
    },
    Poisoned(String),
    Closed,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct RecoveryReport {
    pub segments: usize,
    pub frames: u64,
    pub next_lsn: Lsn,
    /// Set when the last segment ended in a torn frame and was truncated.
    pub truncated: Option<(PathBuf, u64, crate::wal::frame::FrameFault)>,
}

/// A sealed segment (any but the active, last one), as compaction sees it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SealedSegment {
    /// The segment's first LSN (its file-name key).
    pub first_lsn: Lsn,
    /// The first LSN of the next segment: this one holds exactly `first_lsn..next_lsn`.
    pub next_lsn: Lsn,
    /// File length in bytes.
    pub len: u64,
}

/// A segment's read handle, and how many times compaction replaced the file under it
/// since this `Wal` was opened (0 = never). A read that finds the wrong frame in a
/// segment with a nonzero generation is `WalError::Moved`, not corruption.
#[derive(Clone)]
struct SegmentHandle {
    file: Arc<dyn VfsFile>,
    generation: u64,
    /// The file this one replaced, kept readable from the swap until the caller has moved
    /// its index to the new offsets ([`Wal::release_replaced`]): a location from before
    /// the swap is read there, so the index update can run outside the segments lock.
    previous: Option<Arc<dyn VfsFile>>,
}

impl SegmentHandle {
    fn new(file: Arc<dyn VfsFile>) -> Self {
        SegmentHandle {
            file,
            generation: 0,
            previous: None,
        }
    }
}

/// `Wal::open`'s log-start rule: removes, oldest first, every segment that ends at or
/// before `state.log_start`, and returns the segments that remain. A crash between
/// `LOG_STATE`'s write and their removal leaves them, or any subset of them: the removals
/// share one directory sync ([`Wal::remove_leading_segments`]), and a filesystem may
/// persist unsynced unlinks in any combination. So a gap between two leftovers is not
/// damage. Every one is checked before any is removed, so a refusal changes nothing: each
/// must end at or before the log start, and under [`FrontRelease::ElidedOnly`] be fully
/// elided (compaction released it), without a damaged frame, and end at or before the
/// next segment present. A leftover that still holds live frames is accepted only if the
/// release record of this log start covers it (see [`release`]). Under
/// [`FrontRelease::Retention`] its frames are not read. The
/// first removal waits for a directory sync that makes the log start itself durable.
fn remove_leftovers_before(
    vfs: &dyn Vfs,
    dir: &Path,
    segment_lsns: Vec<Lsn>,
    records: &[PathBuf],
    state: LogState,
    front_release: FrontRelease,
) -> Result<Vec<Lsn>, WalError> {
    let leftovers = segment_lsns
        .iter()
        .take_while(|first| **first < state.log_start)
        .count();
    let released = match release::read(vfs, dir, state.log_start) {
        Err(e @ WalError::Io(_)) if leftovers > 0 => return Err(e),
        read => read,
    };
    if let (0, Err(error)) = (leftovers, &released) {
        tracing::warn!(%error, "removing a release record that cannot be read; no segment needs it");
    }
    for i in 0..leftovers {
        let first = segment_lsns[i];
        let path = dir.join(segment_file_name(first));
        let next = segment_lsns.get(i + 1).copied();
        if next.is_none_or(|next| next > state.log_start) {
            return Err(WalError::CorruptSegment {
                path,
                offset: 0,
                reason: format!(
                    "segment starts before the log start {} (LOG_STATE) but does not end \
                     at or before it",
                    state.log_start
                ),
            });
        }
        if front_release == FrontRelease::Retention {
            continue;
        }
        let file = vfs.open(&path, OpenMode::Read)?;
        let scan = scan_segment(&*file, &path, first, &mut |loc, kind, _| {
            if kind == FrameKind::Elided {
                return Ok(());
            }
            let why = match &released {
                Ok(Some(from)) if *from <= first => return Ok(()),
                Ok(Some(from)) => format!("its release record starts at LSN {from}"),
                Ok(None) => "it has no release record".to_string(),
                Err(e) => format!("its release record is not valid: {e}"),
            };
            Err(WalError::CorruptSegment {
                path: path.clone(),
                offset: loc.offset,
                reason: format!(
                    "segment before the log start {} (LOG_STATE) holds a live frame \
                     (lsn {}), and {why}",
                    state.log_start, loc.lsn
                ),
            })
        })?;
        let next = next.expect("checked above");
        if scan.next_lsn > next {
            return Err(WalError::CorruptSegment {
                path,
                offset: scan.valid_len,
                reason: format!(
                    "released segment holds LSNs up to {}, but the next segment starts at \
                     {next}",
                    scan.next_lsn - 1
                ),
            });
        }
        // Ending short of `next` is a gap an interrupted release may leave.
        check_whole(&path, &scan, scan.next_lsn)?;
    }
    // Still before removing anything: a record may be the only proof of what is missing.
    match segment_lsns.get(leftovers) {
        Some(&first) if first != state.log_start => {
            return Err(WalError::CorruptSegment {
                path: dir.join(segment_file_name(first)),
                offset: 0,
                reason: format!(
                    "the log starts at LSN {} (LOG_STATE), but its first segment starts \
                     at {first}: the segments holding LSNs {}..{first} are missing",
                    state.log_start, state.log_start
                ),
            });
        }
        None if state.log_start > 1 => {
            return Err(WalError::CorruptSegment {
                path: dir.join(crate::wal::log_state::LOG_STATE_FILE),
                offset: 0,
                reason: format!(
                    "LOG_STATE says the log starts at LSN {}, but the directory holds no \
                     segment",
                    state.log_start
                ),
            });
        }
        _ => {}
    }
    if leftovers > 0 {
        // A process killed between LOG_STATE's rename and its directory sync leaves a log
        // start only the page cache holds. Make it durable before unlinking what it
        // releases, or a power cut could keep the unlinks and lose the log start.
        vfs.sync_dir(dir)?;
    }
    for &first in &segment_lsns[..leftovers] {
        let path = dir.join(segment_file_name(first));
        tracing::info!(
            path = %path.display(),
            ?front_release,
            "removing a segment already released below the log start"
        );
        vfs.remove(&path)?;
    }
    // Also with nothing left to remove: a process killed before its own sync may have
    // unlinked the segments a record covers.
    if leftovers > 0 || !records.is_empty() {
        vfs.sync_dir(dir)?;
    }
    for record in records {
        vfs.remove(record)?;
    }
    Ok(segment_lsns[leftovers..].to_vec())
}

/// A sealed segment's scan must have read every byte as a good frame and ended exactly
/// where the next segment starts.
pub(super) fn check_whole(path: &Path, scan: &SegmentScan, next_lsn: Lsn) -> Result<(), WalError> {
    if let Some((offset, fault)) = scan.stopped {
        return Err(WalError::CorruptSegment {
            path: path.to_path_buf(),
            offset,
            reason: format!("{fault:?} in a sealed segment"),
        });
    }
    if scan.next_lsn != next_lsn {
        return Err(WalError::CorruptSegment {
            path: path.to_path_buf(),
            offset: scan.valid_len,
            reason: format!(
                "sealed segment ends before LSN {}, but the next segment starts at {next_lsn}",
                scan.next_lsn
            ),
        });
    }
    Ok(())
}

/// Milliseconds on a monotonic clock, for the stall times in [`Shared`]. Setting the
/// system clock must neither report a working writer as stalled nor hide a stalled one.
/// Starts at 1, because `oldest_enqueued_ms` uses 0 for an empty queue.
fn now_ms() -> u64 {
    static ORIGIN: OnceLock<Instant> = OnceLock::new();
    stall_timestamp_ms(ORIGIN.get_or_init(Instant::now).elapsed())
}

#[inline]
fn stall_timestamp_ms(elapsed: Duration) -> u64 {
    1 + elapsed.as_millis() as u64
}

/// State shared between `Wal` (and its clones' callers) and the writer thread.
struct Shared {
    next_lsn: AtomicU64,
    durable_lsn: AtomicU64,
    /// Watermark of LSNs that have been answered `Ok` to their caller (spec MEDIUM review
    /// fix): `== durable_lsn` in `SyncMode::Durable` (the sync happens before any reply is
    /// sent), but ahead of `durable_lsn` in `SyncMode::Fast`, where a reply is answered
    /// right after the write, before the periodic sync catches up. A batch item answered
    /// `Poisoned` (including one whose commit hook panicked, and everything after it in
    /// the same batch) never raises this watermark, even though its frame may already be
    /// physically written — "acked" means the caller was told `Ok`, nothing else.
    acked_lsn: AtomicU64,
    /// `acked_lsn`, published once per batch for readers waiting on new data
    /// ([`Wal::subscribe_acked`]). The writer skips it while no receiver exists, so a log
    /// nobody watches pays one fence and one atomic load per batch.
    acked_tx: watch::Sender<Lsn>,
    /// Fixed at open (see [`WalOptions::front_release`]).
    front_release: FrontRelease,
    health: RwLock<InternalHealth>,
    /// Read handles for `read`/`scan_from`, keyed by each segment's first LSN. Written by
    /// the writer thread (a roll adds the new active segment) and by compaction (a
    /// rewritten sealed segment's handle is replaced, a fully elided leading one removed).
    segments: RwLock<BTreeMap<Lsn, SegmentHandle>>,
    /// Every segment whose first LSN is below this was removed by compaction since open;
    /// 0 = none. A location in such a segment is stale (`Moved`), not corrupt.
    removed_below: AtomicU64,
    /// The filesystem, for compaction's renames and removals (the writer thread owns its
    /// own clone for rolls).
    vfs: Arc<dyn Vfs>,
    /// The durable `LOG_STATE` as last written (or read at open). The mutex serialises
    /// its rewrites.
    /// Held across each `LOG_STATE` write, syncs included. Readers use the two fields
    /// below instead (STO-32).
    log_state: std::sync::Mutex<StateFile>,
    /// `log_state.log` as last made durable. Set only after its write succeeded, before
    /// the update returns.
    durable_log: RwLock<LogState>,
    restarts: Restarts,
    /// `log_state.deletes_compacted_through`, readable without the lock. Raised *before*
    /// the file is written and before any rename it covers, so a reader that checks it
    /// after scanning never misses a rewrite that could have dropped a delete it scanned
    /// past.
    deletes_compacted_through: AtomicU64,
    queued_bytes: AtomicUsize,
    last_progress_ms: AtomicU64,
    oldest_enqueued_ms: AtomicU64,
    admission: Arc<Semaphore>,
    dir: PathBuf,
    sync_interval: Duration,
    max_queued_bytes: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum InternalHealth {
    Running,
    Poisoned(String),
    Closed,
}

impl Shared {
    /// Raises the published `acked_lsn` to the current one, if any receiver exists. The
    /// `SeqCst` fence pairs with the one in [`Wal::subscribe_acked`]: either this load of
    /// the receiver count sees the new subscriber, or the subscriber's load of
    /// `acked_lsn` sees every ack raised before this call. So no subscriber misses a
    /// wake-up for an ack it did not see.
    fn publish_acked(&self) {
        fence(Ordering::SeqCst);
        if self.acked_tx.receiver_count() == 0 {
            return;
        }
        self.refresh_acked();
    }

    /// Raises the published value to `acked_lsn` (monotonic: never lowers it), waking
    /// receivers only if it rose.
    fn refresh_acked(&self) {
        let acked = self.acked_lsn.load(Ordering::Acquire);
        self.acked_tx.send_if_modified(|published| {
            if acked > *published {
                *published = acked;
                true
            } else {
                false
            }
        });
    }

    fn health_snapshot(&self, now_ms: impl FnOnce() -> u64) -> WalHealth {
        match &*self.health.read().expect("health lock poisoned") {
            InternalHealth::Poisoned(reason) => return WalHealth::Poisoned(reason.clone()),
            InternalHealth::Closed => return WalHealth::Closed,
            InternalHealth::Running => {}
        }
        let queued_bytes = self.queued_bytes.load(Ordering::Acquire);
        if queued_bytes > 0 {
            let last_progress = self.last_progress_ms.load(Ordering::Acquire);
            let oldest = self.oldest_enqueued_ms.load(Ordering::Acquire);
            let stall_bound_ms = std::cmp::max(1000, 100 * self.sync_interval.as_millis() as u64);
            let now = now_ms();
            // Measure elapsed time from whichever of "the last batch completed" or "the
            // oldest still-queued request arrived" is more recent. Using only
            // `last_progress_ms` would misreport a freshly queued request as long-stalled
            // right after any idle period longer than the stall bound, because
            // `last_progress_ms` is stale from before the idle time even though the
            // request itself has waited no time at all.
            let reference = std::cmp::max(last_progress, oldest);
            if now.saturating_sub(reference) > stall_bound_ms {
                return WalHealth::Stalled {
                    queued_bytes,
                    oldest_ms: now.saturating_sub(oldest),
                };
            }
        }
        WalHealth::Healthy
    }
}

/// Blocks the calling thread on `fut`, outside tokio's cooperative budget.
///
/// Every blocking wait in this file (`append_blocking`, `sync_blocking`, the close in
/// `Drop`) waits on tokio primitives (the admission `Semaphore`, reply `oneshot`s) with
/// `futures::executor::block_on`. When the caller is a tokio task, those primitives charge
/// the task's cooperative budget. Once it is spent, each of their polls answers `Pending`
/// and wakes itself so the task yields back to the runtime, which refills the budget. But
/// `block_on` is not the runtime: it re-polls on the wake, gets `Pending` again, and spins
/// forever on that worker. A task reaches an empty budget after about 128 ready awaits in
/// a row, so a checkpoint or a drop after a burst of writes hung.
///
/// `tokio::task::unconstrained` turns budgeting off for the wrapped future, which is what
/// a blocking wait means anyway: it gives the runtime nothing back until it returns. It
/// fixes all three waits in one place and keeps them on the same async code as their
/// `async` versions. Replacing the replies with `std::sync::mpsc` would fix the oneshots
/// only: `append_blocking` also waits on the admission semaphore, which would need a
/// second, std-based admission path. Outside a runtime, `unconstrained` is a no-op.
fn block_on_unbudgeted<F: std::future::Future>(fut: F) -> F::Output {
    futures::executor::block_on(tokio::task::unconstrained(fut))
}

/// Admission permits for one payload of `len` bytes. Nothing is queued yet: dropping a
/// `Reservation` returns the permits and leaves no trace in the log.
pub struct Reservation {
    permit: OwnedSemaphorePermit,
    len: usize,
}

/// A slot in the pending-reply channel. Its `Drop` answers `Err(WalError::Closed)` if the
/// request is dropped (writer panic, queue teardown) without ever being answered, mirroring
/// today's `PendingWrite` drop guard.
struct Reply(Option<oneshot::Sender<Result<RecordLoc, WalError>>>);

impl Reply {
    fn answer(mut self, result: Result<RecordLoc, WalError>) {
        if let Some(tx) = self.0.take() {
            #[allow(
                clippy::let_underscore_must_use,
                reason = "The caller may have cancelled its reply receiver"
            )]
            let _ = tx.send(result);
        }
    }
}

impl Drop for Reply {
    fn drop(&mut self) {
        if let Some(tx) = self.0.take() {
            #[allow(
                clippy::let_underscore_must_use,
                reason = "The caller may have cancelled its reply receiver"
            )]
            let _ = tx.send(Err(WalError::Closed));
        }
    }
}

enum Request {
    Append {
        event: bool,
        payload: Vec<u8>,
        hook: Option<CommitHook>,
        reply: Reply,
        enqueued_at_ms: u64,
        _permit: OwnedSemaphorePermit,
    },
    Sync {
        reply: oneshot::Sender<Result<Lsn, WalError>>,
    },
    /// Seal the active segment if it holds a frame (see [`Wal::roll`]).
    Roll {
        reply: oneshot::Sender<Result<Option<Lsn>, WalError>>,
    },
    Close {
        reply: oneshot::Sender<Result<(), WalError>>,
    },
}

/// An append that is already queued for the writer. Awaiting it yields the result; dropping
/// it does not cancel the write (the writer still commits it), which is why a timeout on
/// this future means "not confirmed", never "not written".
pub struct PendingAppend {
    rx: oneshot::Receiver<Result<RecordLoc, WalError>>,
}

impl std::future::Future for PendingAppend {
    type Output = Result<RecordLoc, WalError>;
    fn poll(mut self: std::pin::Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Self::Output> {
        match std::pin::Pin::new(&mut self.rx).poll(cx) {
            Poll::Ready(Ok(r)) => Poll::Ready(r),
            Poll::Ready(Err(_)) => Poll::Ready(Err(WalError::Closed)),
            Poll::Pending => Poll::Pending,
        }
    }
}

pub struct Wal {
    shared: Arc<Shared>,
    sender: Option<mpsc::Sender<Request>>,
    writer: Option<JoinHandle<()>>,
}

/// The active segment, owned by the writer thread only.
struct ActiveSegment {
    first_lsn: Lsn,
    file: Arc<dyn VfsFile>,
    write_pos: u64,
}

impl Wal {
    /// Opens and recovers.
    ///
    /// Directory: `dir` and any missing ancestors are created with
    /// [`create_dir_all_durable`](crate::vfs::create_dir_all_durable), which syncs the
    /// parent of every ancestor entry, including existing ones (STO-16).
    /// Recovery: lists `*.wal`, sorts by first LSN, checks each segment's first LSN equals
    /// the previous segment's `next_lsn`, scans every segment, and calls `replay` for every
    /// frame with lsn >= `replay_from` in LSN order.
    ///
    /// Log start (Task 2.15): `LOG_STATE` (see [`LogState`]) records the first LSN of the
    /// log, which compaction moves forward when it removes fully elided segments from the
    /// front. Segments that start before it are what a crash between writing `LOG_STATE`
    /// and removing them leaves: each must end at or before the log start and, under
    /// [`FrontRelease::ElidedOnly`], be entirely elided; all are checked, then removed
    /// here (one `sync_dir` before the first, one after the last); one that fails a check is
    /// `CorruptSegment` and nothing is removed. Under [`FrontRelease::Retention`] (streams, Task 2.15b) their
    /// frames are not checked: retention released them live. A first segment that
    /// starts *after* the log start means segments are missing: `CorruptSegment` naming the
    /// missing LSN range. Last segment: a torn tail is logged,
    /// truncated (`set_len` + `sync_data`) and reported. Earlier segment: any fault is
    /// `CorruptSegment` and nothing is modified. A zero-length or header-only last segment
    /// is valid (a crash right after a roll or right after creation); a zero-length one is
    /// completed by writing its header (+ `sync_data`) before use.
    ///
    /// First segment: when the directory holds no segment, `open` creates
    /// `{next_lsn:020}.wal` (next_lsn = 1 for a new log) **before returning**: `create` →
    /// `write_segment_header` → `sync_data` → `sync_dir(dir)`. So the log's existence is
    /// durable before the first append in either mode, and a power cut between `open` and
    /// the first sync leaves a valid empty log, never a directory the next open cannot read.
    ///
    /// Every decode failure the caller's `replay` closure reports is wrapped with the
    /// segment path, byte offset and LSN of the frame that failed (spec §8 "refuse to open,
    /// name the file"): the closure only sees raw payload bytes, so it cannot name its own
    /// location without this wrapping.
    pub fn open(
        vfs: Arc<dyn Vfs>,
        dir: &Path,
        opts: WalOptions,
        replay_from: Lsn,
        replay: &mut ScanVisitor<'_>,
    ) -> Result<(Wal, RecoveryReport), WalError> {
        crate::vfs::create_dir_all_durable(&*vfs, dir)?;

        let listed = vfs.read_dir(dir)?;
        let records: Vec<PathBuf> = listed
            .iter()
            .filter(|p| release::is_record(p))
            .cloned()
            .collect();
        let mut segment_lsns: Vec<Lsn> = listed
            .into_iter()
            .filter_map(|p| {
                p.file_name()
                    .and_then(|n| n.to_str())
                    .and_then(crate::wal::segment::parse_segment_file_name)
            })
            .collect();
        segment_lsns.sort_unstable();

        let mut state = StateFile::read(&*vfs, dir)?;
        let log_state = state.log;
        // Stream offsets reserve the final LSN block for their terminal cursor.
        // Reject exhausted input before recovery can remove retention leftovers,
        // truncate a torn tail, or create a new active segment. Far from the bound,
        // the tail's byte length proves it cannot contain enough frames to reach it,
        // so the normal recovery scan remains the only frame scan.
        if let Some(limit) = opts.lsn_limit {
            let exhausted = || {
                WalError::InvalidRecords(format!(
                    "offset-limit {limit} exceeded by the recovered WAL"
                ))
            };
            if log_state.log_start > limit {
                return Err(exhausted());
            }
            if let Some(&first) = segment_lsns.last() {
                if first > limit {
                    return Err(exhausted());
                }
                let path = dir.join(segment_file_name(first));
                let file = vfs.open(&path, OpenMode::Read)?;
                let max_frames = file.len()?.saturating_sub(SEGMENT_HEADER_LEN)
                    / crate::wal::frame::FRAME_HEADER_LEN as u64;
                if max_frames > limit.saturating_sub(first) {
                    let scan = scan_segment(&*file, &path, first, &mut |loc, _, _| {
                        if loc.lsn >= limit {
                            Err(exhausted())
                        } else {
                            Ok(())
                        }
                    })?;
                    if scan.next_lsn > limit {
                        return Err(exhausted());
                    }
                }
            }
        }
        let segment_lsns = remove_leftovers_before(
            &*vfs,
            dir,
            segment_lsns,
            &records,
            log_state,
            opts.front_release,
        )?;
        let mut report = RecoveryReport::default();
        let mut next_lsn: Lsn = log_state.log_start;
        let mut segments: BTreeMap<Lsn, SegmentHandle> = BTreeMap::new();

        for (idx, &first_lsn) in segment_lsns.iter().enumerate() {
            let is_last = idx + 1 == segment_lsns.len();
            let path = dir.join(segment_file_name(first_lsn));
            let file = vfs.open(&path, OpenMode::ReadWrite)?;

            if first_lsn == 0 {
                return Err(WalError::CorruptSegment {
                    path: path.clone(),
                    offset: 0,
                    reason: "segment first_lsn 0: LSNs start at 1".to_string(),
                });
            }
            if first_lsn != next_lsn {
                return Err(WalError::CorruptSegment {
                    path: path.clone(),
                    offset: 0,
                    reason: format!(
                        "segment first_lsn {first_lsn} does not continue the previous segment's next_lsn {next_lsn}"
                    ),
                });
            }

            let file_len = file.len()?;
            if file_len == 0 {
                // A crash right after `create`, before the header was written. Valid only
                // for the last segment.
                if !is_last {
                    return Err(WalError::CorruptSegment {
                        path: path.clone(),
                        offset: 0,
                        reason: "zero-length segment before the last one".to_string(),
                    });
                }
                state.check_recovery(dir, first_lsn)?;
                write_segment_header(&*file, first_lsn)?;
                file.sync_data()?;
                segments.insert(first_lsn, SegmentHandle::new(file.clone()));
                report.segments += 1;
                continue;
            }

            let scan = scan_segment(&*file, &path, first_lsn, &mut |loc, kind, payload| {
                report.frames += 1;
                if loc.lsn >= replay_from {
                    replay(loc, kind, payload).map_err(|e| WalError::ReplayFailed {
                        path: path.clone(),
                        offset: loc.offset,
                        lsn: loc.lsn,
                        source: Box::new(e),
                    })?;
                }
                Ok(())
            })?;

            if let Some((offset, fault)) = scan.stopped {
                if is_last {
                    state.check_recovery(dir, scan.next_lsn)?;
                    tracing::warn!(
                        path = %path.display(),
                        offset,
                        ?fault,
                        "torn tail in the last WAL segment; truncating"
                    );
                    file.set_len(offset)?;
                    file.sync_data()?;
                    report.truncated = Some((path.clone(), offset, fault));
                } else {
                    return Err(WalError::CorruptSegment {
                        path: path.clone(),
                        offset,
                        reason: format!("{fault:?}"),
                    });
                }
            }

            next_lsn = scan.next_lsn;
            segments.insert(first_lsn, SegmentHandle::new(file.clone()));
            report.segments += 1;
        }

        if segments.is_empty() {
            state.check_recovery(dir, next_lsn)?;
            // First segment: created and made durable before `open` returns, in either
            // mode, so a power cut right after leaves a valid empty log.
            let path = dir.join(segment_file_name(next_lsn));
            let file = vfs.create(&path)?;
            write_segment_header(&*file, next_lsn)?;
            file.sync_data()?;
            vfs.sync_dir(dir)?;
            segments.insert(next_lsn, SegmentHandle::new(file));
            report.segments += 1;
        }
        report.next_lsn = next_lsn;

        let active_first_lsn = *segments.keys().next_back().expect("at least one segment");
        let active_file = segments
            .get(&active_first_lsn)
            .expect("just inserted")
            .file
            .clone();
        // H2: a frame can be physically present and get replayed above without ever having
        // been fsynced (Fast mode, or a process restart that is not an actual power loss —
        // the bytes simply never left the page cache with a durability guarantee). Syncing
        // the active segment once here, before `durable_lsn` is set to cover everything we
        // just replayed, closes that gap: whatever we are about to report as durable really
        // is, so a real power loss right after `open` returns cannot lose it a second time.
        // Idempotent and cheap when the segment was already fully synced.
        active_file.sync_data()?;
        // The boundary becomes durable only after its recovered prefix and
        // before a Fast writer can reuse any LSN. This also covers Records.
        state.begin(&*vfs, dir, next_lsn, opts.sync_mode == SyncMode::Fast)?;
        let write_pos = active_file.len()?;
        let active = ActiveSegment {
            first_lsn: active_first_lsn,
            file: active_file,
            write_pos,
        };

        let shared = Arc::new(Shared {
            next_lsn: AtomicU64::new(next_lsn),
            durable_lsn: AtomicU64::new(next_lsn.saturating_sub(1)),
            // Recovery: everything replayed was just made durable by the sync above, and
            // was reported to `replay` as if committed, so it counts as acked too.
            acked_lsn: AtomicU64::new(next_lsn.saturating_sub(1)),
            acked_tx: watch::Sender::new(next_lsn.saturating_sub(1)),
            front_release: opts.front_release,
            health: RwLock::new(InternalHealth::Running),
            segments: RwLock::new(segments),
            removed_below: AtomicU64::new(0),
            vfs: vfs.clone(),
            durable_log: RwLock::new(state.log),
            restarts: state.restarts().clone(),
            log_state: std::sync::Mutex::new(state),
            deletes_compacted_through: AtomicU64::new(log_state.deletes_compacted_through),
            queued_bytes: AtomicUsize::new(0),
            last_progress_ms: AtomicU64::new(now_ms()),
            oldest_enqueued_ms: AtomicU64::new(0),
            admission: Arc::new(Semaphore::new(opts.max_queued_bytes.max(1))),
            dir: dir.to_path_buf(),
            sync_interval: opts.sync_interval,
            max_queued_bytes: opts.max_queued_bytes.max(1),
        });

        let (tx, rx) = mpsc::channel::<Request>();
        let writer_shared = shared.clone();
        let writer_vfs = vfs;
        let writer_dir = dir.to_path_buf();
        let writer_opts = opts;
        let writer = std::thread::Builder::new()
            .name("prkdb-wal-writer".to_string())
            .spawn(move || {
                #[cfg(feature = "shutdown-trace")]
                let trace = writer_vfs.clone();
                writer_thread(
                    writer_shared,
                    rx,
                    active,
                    writer_opts,
                    writer_dir,
                    writer_vfs,
                );
                #[cfg(feature = "shutdown-trace")]
                trace.shutdown_event("writer exiting");
            })
            .map_err(WalError::Io)?;

        Ok((
            Wal {
                shared,
                sender: Some(tx),
                writer: Some(writer),
            },
            report,
        ))
    }

    /// Waits for admission permits (`min(len, max_queued_bytes)` bytes). Refuses a `len`
    /// over `MAX_PAYLOAD_LEN` with `RecordTooLarge` and a `len` of 0 with `EmptyRecord`
    /// (a frame of length 0 reads back as a torn tail, STO-17), and returns
    /// `Poisoned`/`Closed` without waiting when the log cannot accept writes.
    pub async fn reserve(&self, len: usize) -> Result<Reservation, WalError> {
        if len == 0 {
            return Err(WalError::EmptyRecord {
                path: self.shared.dir.clone(),
            });
        }
        if len > MAX_PAYLOAD_LEN {
            return Err(WalError::RecordTooLarge {
                path: self.shared.dir.clone(),
                len,
                max: MAX_PAYLOAD_LEN,
            });
        }
        self.fail_fast_if_unhealthy()?;

        // `min(len, max_queued_bytes)`: a single payload larger than the admission bound
        // still gets in eventually rather than blocking forever waiting for permits that
        // can never all exist.
        let cap = self.shared.max_queued_bytes;
        let n = std::cmp::min(len, cap) as u32;
        let permit = self
            .shared
            .admission
            .clone()
            .acquire_many_owned(n)
            .await
            .map_err(|_| WalError::Closed)?;
        Ok(Reservation { permit, len })
    }

    /// Queues `payload` under `r` (synchronously: when this returns `Ok`, the writer owns
    /// the request). Errors if `payload.len()` differs from the reserved length.
    pub fn append_reserved(
        &self,
        r: Reservation,
        payload: Vec<u8>,
        hook: Option<CommitHook>,
    ) -> Result<PendingAppend, WalError> {
        self.submit_reserved(r, payload, hook, false)
    }

    /// Event IDs expose the frame LSN. An event-bearing batch must reach
    /// stable storage before publication even on an otherwise Fast WAL.
    pub fn append_reserved_event(
        &self,
        r: Reservation,
        payload: Vec<u8>,
        hook: CommitHook,
    ) -> Result<PendingAppend, WalError> {
        self.submit_reserved(r, payload, Some(hook), true)
    }

    fn submit_reserved(
        &self,
        r: Reservation,
        payload: Vec<u8>,
        hook: Option<CommitHook>,
        event: bool,
    ) -> Result<PendingAppend, WalError> {
        if payload.len() != r.len {
            return Err(WalError::Serialization(format!(
                "append_reserved: payload is {} bytes, reservation was for {}",
                payload.len(),
                r.len
            )));
        }
        let sender = self.sender.as_ref().ok_or(WalError::Closed)?;
        let (tx, rx) = oneshot::channel();
        let now = now_ms();
        // L-b: claim the "oldest still queued" stamp *before* `queued_bytes` goes above
        // zero, and only if the queue was genuinely empty (`compare_exchange`, not a
        // load-then-store): otherwise a health check that runs in the gap between the two
        // could see `queued_bytes > 0` with a stale-or-missing timestamp, and a second
        // appender racing this one could clobber the first appender's own stamp.
        #[allow(
            clippy::let_underscore_must_use,
            reason = "A racing producer already installed the oldest queued timestamp"
        )]
        let _ = self.shared.oldest_enqueued_ms.compare_exchange(
            0,
            now,
            Ordering::AcqRel,
            Ordering::Relaxed,
        );
        let request = Request::Append {
            event,
            payload,
            hook,
            reply: Reply(Some(tx)),
            enqueued_at_ms: now,
            _permit: r.permit,
        };
        self.shared.queued_bytes.fetch_add(r.len, Ordering::AcqRel);
        sender.send(request).map_err(|_| WalError::Closed)?;
        Ok(PendingAppend { rx })
    }

    /// `reserve` + `append_reserved` + await.
    pub async fn append(
        &self,
        payload: Vec<u8>,
        hook: Option<CommitHook>,
    ) -> Result<RecordLoc, WalError> {
        let r = self.reserve(payload.len()).await?;
        self.append_reserved(r, payload, hook)?.await
    }

    /// For callers that are not async (checkpoint, compaction, tests). Waits with
    /// [`block_on_unbudgeted`] on the same `reserve`/`PendingAppend` futures; never with
    /// tokio's `blocking_recv`/`blocking_lock`, which panic when called from inside a
    /// runtime. Safe on a runtime worker thread because the writer is a `std::thread`, not
    /// a task that this blocked worker would have to run; it only blocks that worker for
    /// the duration of the write.
    pub fn append_blocking(
        &self,
        payload: Vec<u8>,
        hook: Option<CommitHook>,
    ) -> Result<RecordLoc, WalError> {
        block_on_unbudgeted(self.append(payload, hook))
    }

    /// Makes every write acknowledged so far durable; returns the durable watermark.
    pub async fn sync(&self) -> Result<Lsn, WalError> {
        let sender = self.sender.as_ref().ok_or(WalError::Closed)?;
        let (tx, rx) = oneshot::channel();
        sender
            .send(Request::Sync { reply: tx })
            .map_err(|_| WalError::Closed)?;
        rx.await.unwrap_or(Err(WalError::Closed))
    }

    /// `sync` for non-async callers; waits with [`block_on_unbudgeted`] (see
    /// `append_blocking`).
    pub fn sync_blocking(&self) -> Result<Lsn, WalError> {
        block_on_unbudgeted(self.sync())
    }

    /// Seals the active segment if it holds at least one frame, exactly as a roll on size
    /// does: `sync_data` of the old segment, then the next segment created, its header
    /// synced, and the directory synced. Returns the new active segment's first LSN, or
    /// `None` (nothing done) when the active segment is empty. For a stream's retention,
    /// which can only remove sealed segments (Task 2.15b.1, design note §8.2). A failure
    /// poisons the log, like any writer I/O error.
    pub async fn roll(&self) -> Result<Option<Lsn>, WalError> {
        let sender = self.sender.as_ref().ok_or(WalError::Closed)?;
        let (tx, rx) = oneshot::channel();
        sender
            .send(Request::Roll { reply: tx })
            .map_err(|_| WalError::Closed)?;
        rx.await.unwrap_or(Err(WalError::Closed))
    }

    /// `roll` for non-async callers; waits with [`block_on_unbudgeted`] (see
    /// `append_blocking`).
    pub fn roll_blocking(&self) -> Result<Option<Lsn>, WalError> {
        block_on_unbudgeted(self.roll())
    }

    /// A receiver of `acked_lsn` (see [`Wal::acked_lsn`]), updated once per group-commit
    /// batch after every frame in it is acked, so a reader woken by
    /// [`watch::Receiver::changed`] finds those frames within [`Wal::scan_from`]'s cap.
    /// The receiver starts at the current value, already marked seen: the pattern is
    /// "scan, then wait for `changed`, then scan again", and no ack after the subscription
    /// is missed. When the log is poisoned, `changed` fires once more with the value
    /// unchanged, so a waiter can see [`Wal::health`]; it errors once the `Wal` is closed
    /// and dropped. Commit hooks are
    /// no substitute: they run before `acked_lsn` moves.
    pub fn subscribe_acked(&self) -> watch::Receiver<Lsn> {
        let mut rx = self.shared.acked_tx.subscribe();
        // Pairs with the fence in `Shared::publish_acked`; see there.
        fence(Ordering::SeqCst);
        self.shared.refresh_acked();
        rx.borrow_and_update();
        rx
    }

    /// Reads the payload of the frame at `loc`, verifying that it is that frame (CRC, LSN,
    /// payload length; see [`read_frame`]).
    ///
    /// A mismatch is `CorruptSegment`, except in a segment compaction rewrote or removed
    /// since this `Wal` was opened, where it is `Moved`: the location predates the rewrite
    /// and the caller must re-resolve it (Task 2.15). A rewrite swaps the handle and runs
    /// the caller's index update under one lock (see [`Wal::replace_segment`]), so a
    /// location read from the index after a `Moved` points into the current file.
    pub fn read(&self, loc: RecordLoc) -> Result<Vec<u8>, WalError> {
        let path = self.shared.dir.join(segment_file_name(loc.segment));
        let handle = {
            let segments = self.shared.segments.read().expect("segments lock poisoned");
            segments.get(&loc.segment).cloned()
        };
        let Some(handle) = handle else {
            if loc.segment < self.shared.removed_below.load(Ordering::Acquire) {
                return Err(WalError::Moved {
                    path,
                    offset: loc.offset,
                    lsn: loc.lsn,
                });
            }
            return Err(WalError::CorruptSegment {
                path,
                offset: loc.offset,
                reason: "no such segment".to_string(),
            });
        };
        match read_frame(&*handle.file, &path, loc) {
            Err(WalError::CorruptSegment { .. } | WalError::RecordTooLarge { .. })
                if handle.generation > 0 =>
            {
                // A location from before a swap whose index update is still running: the
                // replaced file still holds exactly that frame.
                if let Some(previous) = &handle.previous {
                    if let Ok(payload) = read_frame(&**previous, &path, loc) {
                        return Ok(payload);
                    }
                }
                Err(WalError::Moved {
                    path,
                    offset: loc.offset,
                    lsn: loc.lsn,
                })
            }
            other => other,
        }
    }

    /// Visits acked frames with lsn >= `from`, in order (reads through `Vfs`). "Acked"
    /// means answered `Ok` to the caller (`acked_lsn`, see `Shared`'s field docs) — in
    /// `SyncMode::Fast` this is ahead of `durable_lsn`, since a write is answered right
    /// after it reaches the OS, before the periodic sync catches up. This is the right
    /// default for a consumer whose own cursor must not skip an acked write (Task 2.8a's
    /// `get_changes_since`/`read_from`): capping at `durable_lsn` instead would let a
    /// cursor jump straight past a Fast-acked record that hasn't synced yet. A caller that
    /// must never see anything that could still be lost to a crash (compaction, a
    /// checkpoint) wants [`Wal::scan_durable_from`] instead.
    pub fn scan_from(&self, from: Lsn, visit: &mut ScanVisitor<'_>) -> Result<(), WalError> {
        self.scan_from_capped(from, self.acked_lsn(), &mut |loc, kind, payload| {
            visit(loc, kind, payload).map(|()| ControlFlow::Continue(()))
        })
        .map(|_| ())
    }

    /// [`Wal::scan_from`] with a visitor that can stop the scan: `ControlFlow::Break`
    /// ends it after that frame, and is returned. A bounded read uses it so it never
    /// decodes the rest of the log (Task 2.15b.1).
    pub fn scan_from_flow(
        &self,
        from: Lsn,
        visit: &mut ScanFlowVisitor<'_>,
    ) -> Result<ControlFlow<()>, WalError> {
        self.scan_from_capped(from, self.acked_lsn(), visit)
    }

    /// Like [`Wal::scan_from`], but bounded by `durable_lsn` instead of `acked_lsn`: never
    /// visits a frame that a crash right now could still lose. For compaction and
    /// checkpoint callers, which must only ever persist state built from data that is
    /// already durable.
    pub fn scan_durable_from(
        &self,
        from: Lsn,
        visit: &mut ScanVisitor<'_>,
    ) -> Result<(), WalError> {
        self.scan_from_capped(from, self.durable_lsn(), &mut |loc, kind, payload| {
            visit(loc, kind, payload).map(|()| ControlFlow::Continue(()))
        })
        .map(|_| ())
    }

    /// [`Wal::scan_durable_from`] with a visitor that can stop the scan (see
    /// [`Wal::scan_from_flow`]).
    pub fn scan_durable_from_flow(
        &self,
        from: Lsn,
        visit: &mut ScanFlowVisitor<'_>,
    ) -> Result<ControlFlow<()>, WalError> {
        self.scan_from_capped(from, self.durable_lsn(), visit)
    }

    /// Starts at the segment holding `from` (the last one whose first LSN is `<= from`,
    /// or the oldest if `from` precedes them all), so a read near the tail of a long log
    /// opens no earlier segment (Task 2.15b.1); frames below `from` in that segment are
    /// still decoded and skipped.
    ///
    /// M3: a frame past `cap` is never visited, and ends the scan (frames are in LSN
    /// order). The cap is checked in every segment, not only the last one listed: `cap`
    /// is sampled before the segments are listed, and a roll in between seals the segment
    /// it was sampled against (STO-15). It costs the same one comparison per frame.
    ///
    /// Every segment but the last one listed is sealed, and a sealed segment is whole: a
    /// scan fault in it, or an end short of the LSN the next segment starts at (a
    /// segment cut exactly between two frames scans without a fault, STO-14), is
    /// `CorruptSegment`. That end check runs once per segment the scan reads to its end.
    /// A fault on the last segment's tail is expected (a write in flight, or a crash not
    /// yet recovered from) and is silently bounded by `cap` regardless of whether
    /// `scan_segment` itself reports a fault. A CRC-valid frame of an unknown kind is
    /// `UnsupportedFormat` in any segment (STO-11).
    fn scan_from_capped(
        &self,
        from: Lsn,
        cap: Lsn,
        visit: &mut ScanFlowVisitor<'_>,
    ) -> Result<ControlFlow<()>, WalError> {
        self.scan_from_loc_capped(from, cap, None, visit)
    }

    /// Visits frames from `from` through `min(cap, acked_lsn)`, inclusive. A durable
    /// reader supplies `durable_lsn` as its cap. The cap applies to every segment.
    ///
    /// A sparse index may supply a frame location at or before `from` in the selected
    /// starting segment. A stale, unrelated, or invalid hint falls back to scanning
    /// that segment from its header. Handles are cloned under the segments lock, so
    /// retention or a roll cannot change this scan's segment snapshot.
    pub fn scan_from_loc_capped(
        &self,
        from: Lsn,
        cap: Lsn,
        start: Option<RecordLoc>,
        visit: &mut ScanFlowVisitor<'_>,
    ) -> Result<ControlFlow<()>, WalError> {
        let cap = cap.min(self.acked_lsn());
        let segments: Vec<(Lsn, Arc<dyn VfsFile>)> = {
            let segments = self.shared.segments.read().expect("segments lock poisoned");
            let first = segments
                .range(..=from)
                .next_back()
                .map_or(0, |(first, _)| *first);
            segments
                .range(first..)
                .map(|(k, v)| (*k, v.file.clone()))
                .collect()
        };
        let last_idx = segments.len().saturating_sub(1);
        for (idx, (first_lsn, file)) in segments.iter().enumerate() {
            if *first_lsn > cap {
                break;
            }
            let is_last = idx == last_idx;
            let path = self.shared.dir.join(segment_file_name(*first_lsn));
            let hint = start.filter(|loc| {
                idx == 0
                    && loc.segment == *first_lsn
                    && loc.lsn >= *first_lsn
                    && loc.lsn <= from
                    && loc.offset >= SEGMENT_HEADER_LEN
                    && read_frame(&**file, &path, *loc).is_ok()
            });
            let mut visitor_broke = false;
            let mut cap_reached = false;
            let mut capped_visit = |loc: RecordLoc, kind, payload: &[u8]| {
                if loc.lsn > cap {
                    cap_reached = true;
                    return Ok(ControlFlow::Break(()));
                }
                if loc.lsn >= from {
                    let flow = visit(loc, kind, payload)?;
                    if flow.is_break() {
                        visitor_broke = true;
                        return Ok(flow);
                    }
                }
                // Stop at the cap itself: do not decode even the following frame.
                if loc.lsn == cap {
                    cap_reached = true;
                    return Ok(ControlFlow::Break(()));
                }
                Ok(ControlFlow::Continue(()))
            };
            let scan = match hint {
                Some(loc) => scan_segment_from(
                    &**file,
                    &path,
                    *first_lsn,
                    (loc.lsn, loc.offset),
                    &mut capped_visit,
                )?,
                None => scan_segment_flow(&**file, &path, *first_lsn, &mut capped_visit)?,
            };
            if visitor_broke {
                return Ok(ControlFlow::Break(()));
            }
            if cap_reached {
                break;
            }
            if !is_last {
                check_whole(&path, &scan, segments[idx + 1].0)?;
            }
        }
        Ok(ControlFlow::Continue(()))
    }

    pub fn next_lsn(&self) -> Lsn {
        self.shared.next_lsn.load(Ordering::Acquire)
    }

    pub fn durable_lsn(&self) -> Lsn {
        self.shared.durable_lsn.load(Ordering::Acquire)
    }

    /// The watermark of LSNs answered `Ok` to their caller so far (see `Shared::acked_lsn`
    /// docs). `>= durable_lsn` always; equal to it in `SyncMode::Durable`.
    pub fn acked_lsn(&self) -> Lsn {
        self.shared.acked_lsn.load(Ordering::Acquire)
    }

    pub fn health(&self) -> WalHealth {
        self.shared.health_snapshot(now_ms)
    }

    /// What may release segments from the front of this log (fixed at open).
    pub fn front_release(&self) -> FrontRelease {
        self.shared.front_release
    }

    /// First LSNs of the segments, oldest first (tests, compaction).
    pub fn segments(&self) -> Vec<Lsn> {
        self.shared
            .segments
            .read()
            .expect("segments lock poisoned")
            .keys()
            .copied()
            .collect()
    }

    /// The sealed segments, oldest first: every segment but the active (last) one.
    /// Compaction only ever touches these (Task 2.15). A segment is sealed once the writer
    /// rolled past it, which it does only after syncing it, so a sealed segment is whole
    /// and durable.
    pub fn sealed_segments(&self) -> Result<Vec<SealedSegment>, WalError> {
        let segments: Vec<(Lsn, Arc<dyn VfsFile>)> = self
            .shared
            .segments
            .read()
            .expect("segments lock poisoned")
            .iter()
            .map(|(k, v)| (*k, v.file.clone()))
            .collect();
        segments
            .windows(2)
            .map(|pair| {
                Ok(SealedSegment {
                    first_lsn: pair[0].0,
                    next_lsn: pair[1].0,
                    len: pair[0].1.len()?,
                })
            })
            .collect()
    }

    /// Total bytes of every segment file, the active one included.
    pub fn log_bytes(&self) -> Result<u64, WalError> {
        let files: Vec<Arc<dyn VfsFile>> = self
            .shared
            .segments
            .read()
            .expect("segments lock poisoned")
            .values()
            .map(|h| h.file.clone())
            .collect();
        let mut total = 0;
        for file in files {
            total += file.len()?;
        }
        Ok(total)
    }

    /// The path of the segment file starting at `first_lsn`.
    pub fn segment_path(&self, first_lsn: Lsn) -> PathBuf {
        self.shared.dir.join(segment_file_name(first_lsn))
    }

    /// How many times compaction replaced the segment starting at `first_lsn` since this
    /// `Wal` was opened; `None` if there is no such segment.
    pub fn segment_generation(&self, first_lsn: Lsn) -> Option<u64> {
        self.shared
            .segments
            .read()
            .expect("segments lock poisoned")
            .get(&first_lsn)
            .map(|h| h.generation)
    }

    /// The current handle of the sealed segment starting at `first_lsn`, and the first LSN
    /// of the segment after it.
    fn sealed_handle(&self, first_lsn: Lsn) -> Result<(SegmentHandle, Lsn), WalError> {
        let segments = self.shared.segments.read().expect("segments lock poisoned");
        let handle = segments.get(&first_lsn).cloned().ok_or_else(|| {
            WalError::CompactionRefused(format!("no segment starts at LSN {first_lsn}"))
        })?;
        let next = segments
            .range((
                std::ops::Bound::Excluded(first_lsn),
                std::ops::Bound::Unbounded,
            ))
            .next()
            .map(|(k, _)| *k)
            .ok_or_else(|| {
                WalError::CompactionRefused(format!(
                    "the segment at LSN {first_lsn} is the active segment; only sealed \
                     segments are compacted"
                ))
            })?;
        Ok((handle, next))
    }

    /// Visits every frame of the sealed segment starting at `first_lsn`, through its
    /// current handle. A sealed segment is whole: any frame fault, or an LSN range that
    /// does not end where the next segment starts, is `CorruptSegment`.
    pub fn scan_sealed(
        &self,
        first_lsn: Lsn,
        visit: &mut ScanVisitor<'_>,
    ) -> Result<SegmentScan, WalError> {
        let (handle, next_lsn) = self.sealed_handle(first_lsn)?;
        let path = self.segment_path(first_lsn);
        let scan = scan_segment(&*handle.file, &path, first_lsn, visit)?;
        check_whole(&path, &scan, next_lsn)?;
        Ok(scan)
    }

    /// Replaces the sealed segment starting at `first_lsn` with the file at `compacted`
    /// (Task 2.15). The caller has written `compacted` completely and `sync_data`ed it.
    ///
    /// 1. `compacted` is checked: a segment header for `first_lsn`, every frame whole, and
    ///    exactly the LSN range of the segment it replaces (`CompactionRefused` if not;
    ///    nothing changes).
    /// 2. `rename(compacted, {first_lsn:020}.wal)`, then `sync_dir`. The rename is atomic:
    ///    a crash leaves the old file or the new one under the name, never neither.
    /// 3. Under the segments lock, in constant time: the read handle is swapped, the
    ///    segment's generation bumped, and the replaced file kept as the segment's
    ///    `previous` handle. A location from before the swap that does not match the new
    ///    file is read from the replaced one, which still holds exactly that frame, so the
    ///    caller moves its index to the new offsets *after* this returns, outside the lock
    ///    (a segment roll on the writer thread never waits for it), and then calls
    ///    [`Wal::release_replaced`]. After the release, a stale location is `Moved` and
    ///    re-resolves to the moved index entry.
    ///
    /// If the rename succeeded, the swap happens even when the `sync_dir` fails (the name
    /// already points at the new file), and the sync error is returned afterwards so the
    /// caller stops: the rename is then not known to be durable. The caller still moves
    /// its index and releases the replaced file.
    pub fn replace_segment(&self, first_lsn: Lsn, compacted: &Path) -> Result<(), WalError> {
        let (_, next_lsn) = self.sealed_handle(first_lsn)?;
        let target = self.segment_path(first_lsn);
        let file = self.shared.vfs.open(compacted, OpenMode::Read)?;
        let scan = scan_segment(&*file, compacted, first_lsn, &mut |_, _, _| Ok(()))?;
        if scan.stopped.is_some() || scan.next_lsn != next_lsn {
            return Err(WalError::CompactionRefused(format!(
                "{} does not hold exactly LSNs {first_lsn}..{next_lsn} of the segment it \
                 would replace (scan: {scan:?})",
                compacted.display()
            )));
        }
        self.shared.vfs.rename(compacted, &target)?;
        let synced = self.shared.vfs.sync_dir(&self.shared.dir);
        {
            let mut segments = self
                .shared
                .segments
                .write()
                .expect("segments lock poisoned");
            let replaced = segments.get(&first_lsn).cloned();
            let generation = replaced.as_ref().map_or(0, |h| h.generation) + 1;
            segments.insert(
                first_lsn,
                SegmentHandle {
                    file,
                    generation,
                    previous: replaced.map(|h| h.file),
                },
            );
        }
        synced.map_err(WalError::Io)
    }

    /// Drops the file a [`Wal::replace_segment`] replaced, once the caller's index points
    /// at the new offsets. No-op if there is none.
    pub fn release_replaced(&self, first_lsn: Lsn) {
        let mut segments = self
            .shared
            .segments
            .write()
            .expect("segments lock poisoned");
        if let Some(handle) = segments.get_mut(&first_lsn) {
            handle.previous = None;
        }
    }

    /// The durable log state: where the log starts and the compaction floor.
    pub fn log_state(&self) -> LogState {
        *self
            .shared
            .durable_log
            .read()
            .expect("durable log lock poisoned")
    }

    /// Persist alongside the last consumed LSN, scoped to this WAL directory.
    pub fn session(&self) -> u64 {
        self.shared.restarts.session()
    }

    /// Whether a later restart dropped the cursor, even if its bytes were
    /// reissued. A cursor from outside the known session range is unsafe.
    pub fn cursor_diverged(&self, lsn: Lsn, session: u64) -> bool {
        lsn > self.acked_lsn() || self.shared.restarts.diverged(lsn, session)
    }

    /// Makes `next` durable, then visible to [`Wal::log_state`].
    fn update_log_state(&self, state: &mut StateFile, next: LogState) -> Result<(), WalError> {
        state.update_log(next, &*self.shared.vfs, &self.shared.dir)?;
        *self
            .shared
            .durable_log
            .write()
            .expect("durable log lock poisoned") = next;
        Ok(())
    }

    /// The change-stream compaction floor: the highest LSN of a `Delete` compaction dropped
    /// (0 = none). A cursor below it may have missed that delete; a cursor at or above it
    /// has missed only superseded puts, whose last write it still sees.
    pub fn deletes_compacted_through(&self) -> Lsn {
        self.shared
            .deletes_compacted_through
            .load(Ordering::Acquire)
    }

    /// Raises the compaction floor to `lsn` (no-op if already there) and makes it durable
    /// in `LOG_STATE`. Compaction calls it before the renames that drop a delete at `lsn`;
    /// the in-memory floor rises before the file is written.
    pub fn raise_deletes_compacted_through(&self, lsn: Lsn) -> Result<(), WalError> {
        let mut state = self
            .shared
            .log_state
            .lock()
            .expect("log state lock poisoned");
        if lsn <= state.log.deletes_compacted_through {
            return Ok(());
        }
        self.shared
            .deletes_compacted_through
            .fetch_max(lsn, Ordering::AcqRel);
        let next = LogState {
            deletes_compacted_through: lsn,
            ..state.log
        };
        self.update_log_state(&mut state, next)
    }

    /// Moves the durable log start to `upto` (the first LSN of a later segment, so every
    /// segment before it is sealed) after checking, under [`FrontRelease::ElidedOnly`],
    /// that every segment before it is fully elided or covered by a release record
    /// ([`Wal::record_release`]). Under [`FrontRelease::Retention`]
    /// that check is skipped: retention releases live data on purpose. Called before
    /// [`Wal::remove_leading_segments`], so a crash in between leaves segments `open`
    /// recognises as released and removes.
    pub fn set_log_start(&self, upto: Lsn) -> Result<(), WalError> {
        let mut state = self
            .shared
            .log_state
            .lock()
            .expect("log state lock poisoned");
        if upto <= state.log.log_start {
            return Ok(());
        }
        let leading: Vec<Lsn> = {
            let segments = self.shared.segments.read().expect("segments lock poisoned");
            if !segments.contains_key(&upto) {
                return Err(WalError::CompactionRefused(format!(
                    "no segment starts at LSN {upto}, so it cannot become the log start"
                )));
            }
            segments.range(..upto).map(|(k, _)| *k).collect()
        };
        if self.shared.front_release == FrontRelease::ElidedOnly {
            let recorded = release::read(&*self.shared.vfs, &self.shared.dir, upto)?;
            for first in leading {
                self.check_released(first, recorded)?;
            }
        }
        let next = LogState {
            log_start: upto,
            ..state.log
        };
        self.update_log_state(&mut state, next)
    }

    /// Records, durably, that `dead` is about to be released without being rewritten. The
    /// caller has established that no frame in it is live, and that everything which
    /// superseded those frames is durable. `dead` must be exactly the oldest sealed
    /// segments, as [`Wal::sealed_segments`] returned them (`CompactionRefused` if not).
    /// Returns the log start that releases them: pass it to [`Wal::set_log_start`], then
    /// call [`Wal::finish_release`]. Until the log start moves, nothing is released, and
    /// [`Wal::discard_release`] undoes this.
    pub fn record_release(&self, dead: &[SealedSegment]) -> Result<Lsn, WalError> {
        let refuse = |why: &str| Err(WalError::CompactionRefused(why.to_string()));
        if self.shared.front_release != FrontRelease::ElidedOnly {
            return refuse("only a compacted log records releases; retention needs none");
        }
        let (Some(first), Some(last)) = (dead.first(), dead.last()) else {
            return refuse("no segment to release");
        };
        if !self.sealed_segments()?.starts_with(dead) {
            return refuse("only the oldest sealed segments, without a gap, can be released");
        }
        self.check_log_start_settled()?;
        let upto = last.next_lsn;
        let vfs = &*self.shared.vfs;
        if let Err(e) = release::write(vfs, &self.shared.dir, first.first_lsn, upto) {
            // Do not keep a partial record: a full disk needs its space back, and nothing
            // relies on it, because the log start has not moved.
            let record = release::record_path(&self.shared.dir, upto);
            if let Err(kept) = vfs.remove(&record) {
                tracing::warn!(path = %record.display(), error = %kept, "could not remove an unfinished release record");
            }
            return Err(e);
        }
        Ok(upto)
    }

    /// Removes the record of a release that never moved the log start.
    pub fn discard_release(&self, upto: Lsn) -> Result<(), WalError> {
        if upto <= self.log_state().log_start {
            return Err(WalError::CompactionRefused(format!(
                "the release up to LSN {upto} has already moved the log start"
            )));
        }
        self.check_log_start_settled()?;
        let record = release::record_path(&self.shared.dir, upto);
        Ok(self.shared.vfs.remove(&record)?)
    }

    /// Refuses while `LOG_STATE` names another log start than this log uses: an update
    /// failed after its rename, and the record of that release must stay until
    /// [`Wal::finish_release`] has put the current one back.
    fn check_log_start_settled(&self) -> Result<(), WalError> {
        let visible = LogState::read(&*self.shared.vfs, &self.shared.dir)?.log_start;
        let current = self.log_state().log_start;
        if visible != current {
            return Err(WalError::CompactionRefused(format!(
                "LOG_STATE names log start {visible}, but the log starts at {current}: \
                 finish the failed release first"
            )));
        }
        Ok(())
    }

    /// Removes every segment before the durable log start, then the release records.
    /// Returns how many segments it removed. Also finishes a release that an error
    /// interrupted, so a compaction calls it before anything else.
    pub fn finish_release(&self) -> Result<usize, WalError> {
        let vfs = &*self.shared.vfs;
        let dir = &self.shared.dir;
        let records: Vec<PathBuf> = vfs
            .read_dir(dir)?
            .into_iter()
            .filter(|p| release::is_record(p))
            .collect();
        let log_start = self.log_state().log_start;
        let removed = self.remove_leading_segments(log_start)?;
        if records.is_empty() {
            return Ok(removed);
        }
        let current = release::record_path(dir, log_start);
        if records.iter().any(|r| *r != current) {
            let mut state = self
                .shared
                .log_state
                .lock()
                .expect("log state lock poisoned");
            let log = state.log;
            // If an update of LOG_STATE failed after its rename, the file names the log
            // start this record proves. Put the current one back first. If it failed
            // before, nothing needs writing, which a full disk would not allow. An
            // earlier attempt may have put it back without syncing the directory.
            if LogState::read(vfs, dir)? != log {
                self.update_log_state(&mut state, log)?;
            } else {
                vfs.sync_dir(dir)?;
            }
        } else if removed == 0 {
            // An earlier attempt may have unlinked the segments and failed to sync.
            vfs.sync_dir(dir)?;
        }
        for record in &records {
            vfs.remove(record)?;
        }
        Ok(removed)
    }

    /// Whether the segment at `first_lsn` may go: covered by the release record, whose
    /// first LSN is `recorded`, or fully elided.
    fn check_released(&self, first_lsn: Lsn, recorded: Option<Lsn>) -> Result<(), WalError> {
        if recorded.is_some_and(|from| from <= first_lsn) {
            return Ok(());
        }
        self.check_fully_elided(first_lsn)
    }

    fn check_fully_elided(&self, first_lsn: Lsn) -> Result<(), WalError> {
        let (handle, next_lsn) = self.sealed_handle(first_lsn)?;
        let path = self.segment_path(first_lsn);
        let scan = scan_segment(&*handle.file, &path, first_lsn, &mut |loc, kind, _| {
            if kind == FrameKind::Elided {
                Ok(())
            } else {
                Err(WalError::CompactionRefused(format!(
                    "{} still holds a live frame (lsn {}); only fully elided segments \
                     are released",
                    path.display(),
                    loc.lsn
                )))
            }
        })?;
        check_whole(&path, &scan, next_lsn)
    }

    /// Removes, oldest first, every segment that starts before `upto`. `upto` must not be
    /// past the durable log start ([`Wal::set_log_start`] first; `CompactionRefused`
    /// otherwise), each segment must be sealed, and under [`FrontRelease::ElidedOnly`]
    /// each is checked again: fully elided, or covered by the release record. Returns
    /// how many segments were removed.
    ///
    /// One `sync_dir` covers every removal. The durable log start already excludes these
    /// segments, so their removal only reclaims space, and `open` finishes it whichever
    /// unlinks a crash persisted. A sync per segment bought nothing and made a compaction
    /// compete with the writer's own syncs once per released segment. A failed removal
    /// still syncs the ones before it, then returns its error.
    pub fn remove_leading_segments(&self, upto: Lsn) -> Result<usize, WalError> {
        let log_start = self
            .shared
            .log_state
            .lock()
            .expect("log state lock poisoned")
            .log
            .log_start;
        if upto > log_start {
            return Err(WalError::CompactionRefused(format!(
                "segments before LSN {upto} are not released: the durable log start is \
                 {log_start}"
            )));
        }
        let oldest = {
            let segments = self.shared.segments.read().expect("segments lock poisoned");
            segments.keys().next().copied()
        };
        // As at open, a record that no segment needs is not read.
        let needed = self.shared.front_release == FrontRelease::ElidedOnly
            && oldest.is_some_and(|first| first < upto);
        let recorded = if needed {
            release::read(&*self.shared.vfs, &self.shared.dir, log_start)?
        } else {
            None
        };
        let mut removed = 0;
        let result = self.unlink_leading_segments(upto, recorded, &mut removed);
        let synced = if removed > 0 {
            self.shared.vfs.sync_dir(&self.shared.dir)
        } else {
            Ok(())
        };
        result?;
        synced.map_err(WalError::Io)?;
        Ok(removed)
    }

    /// [`Wal::remove_leading_segments`]'s unlinks, counted in `removed` as they succeed.
    fn unlink_leading_segments(
        &self,
        upto: Lsn,
        recorded: Option<Lsn>,
        removed: &mut usize,
    ) -> Result<(), WalError> {
        loop {
            let oldest = {
                let segments = self.shared.segments.read().expect("segments lock poisoned");
                segments.keys().next().copied()
            };
            let Some(first_lsn) = oldest.filter(|first| *first < upto) else {
                return Ok(());
            };
            if self.shared.front_release == FrontRelease::ElidedOnly {
                self.check_released(first_lsn, recorded)?;
            }
            let (_, next_lsn) = self.sealed_handle(first_lsn)?;
            self.shared.vfs.remove(&self.segment_path(first_lsn))?;
            let mut segments = self
                .shared
                .segments
                .write()
                .expect("segments lock poisoned");
            segments.remove(&first_lsn);
            self.shared.removed_below.store(next_lsn, Ordering::Release);
            *removed += 1;
        }
    }

    /// Drains the queue, syncs, joins the writer. `Drop` does the same and logs errors.
    pub fn close(mut self) -> Result<(), WalError> {
        self.close_internal()
    }

    fn close_internal(&mut self) -> Result<(), WalError> {
        let mut result = Ok(());
        if let Some(sender) = self.sender.take() {
            let (tx, rx) = oneshot::channel();
            #[cfg(feature = "shutdown-trace")]
            self.shared.vfs.shutdown_event("enqueue close");
            if sender.send(Request::Close { reply: tx }).is_ok() {
                result = block_on_unbudgeted(rx).unwrap_or(Err(WalError::Closed));
                #[cfg(feature = "shutdown-trace")]
                self.shared.vfs.shutdown_event("reply received");
            }
            drop(sender);
        }
        if let Some(handle) = self.writer.take() {
            #[cfg(feature = "shutdown-trace")]
            self.shared.vfs.shutdown_event("join started");
            if handle.join().is_err() {
                tracing::warn!("WAL writer thread panicked during shutdown");
            }
            #[cfg(feature = "shutdown-trace")]
            self.shared.vfs.shutdown_event("writer joined");
        }
        result
    }

    fn fail_fast_if_unhealthy(&self) -> Result<(), WalError> {
        match self.shared.health_snapshot(now_ms) {
            WalHealth::Poisoned(reason) => Err(WalError::Poisoned(reason)),
            WalHealth::Closed => Err(WalError::Closed),
            WalHealth::Healthy | WalHealth::Stalled { .. } => Ok(()),
        }
    }
}

impl Drop for Wal {
    fn drop(&mut self) {
        if self.sender.is_some() {
            if let Err(e) = self.close_internal() {
                tracing::warn!(error = %e, "error while closing WAL on drop");
            }
        }
    }
}

// ---------------------------------------------------------------------------------------
// Writer thread
// ---------------------------------------------------------------------------------------

struct DrainedAppend {
    event: bool,
    payload: Vec<u8>,
    hook: Option<CommitHook>,
    reply: Reply,
    permit_len: usize,
    /// Held until the item is answered (success or failure), per the design note that
    /// admission permits are released only once the writer answers the request.
    _permit: OwnedSemaphorePermit,
}

fn writer_thread(
    shared: Arc<Shared>,
    rx: mpsc::Receiver<Request>,
    active: ActiveSegment,
    opts: WalOptions,
    dir: PathBuf,
    vfs: Arc<dyn Vfs>,
) {
    let mut active = active;
    let result = catch_unwind(AssertUnwindSafe(|| {
        writer_body(&shared, &rx, &mut active, &opts, &dir, &vfs)
    }));
    if let Err(panic) = result {
        let msg = panic_message(&panic);
        poison(&shared, format!("writer panicked: {msg}"));
        // Keep answering anything already queued (and anything that arrives before the
        // sender side notices the log is poisoned) with `Poisoned`, then exit once the
        // channel disconnects.
        drain_after_poison(&shared, &rx);
    }
}

fn panic_message(panic: &Box<dyn std::any::Any + Send>) -> String {
    if let Some(s) = panic.downcast_ref::<&str>() {
        (*s).to_string()
    } else if let Some(s) = panic.downcast_ref::<String>() {
        s.clone()
    } else {
        "unknown panic".to_string()
    }
}

/// Marks the log poisoned. Keeps the first cause: a later failure (for example the writer
/// panicking while it answers requests after an I/O error) must not hide the one that
/// explains it.
fn poison(shared: &Arc<Shared>, reason: String) {
    let first = {
        let mut health = shared.health.write().expect("health lock poisoned");
        let first = *health == InternalHealth::Running;
        if first {
            *health = InternalHealth::Poisoned(reason);
        }
        first
    };
    if first {
        // No ack will ever come again: wake every `subscribe_acked` waiter (the value is
        // unchanged) so it finds `health()` poisoned instead of waiting forever.
        shared.acked_tx.send_modify(|_| {});
    }
}

fn drain_after_poison(shared: &Arc<Shared>, rx: &mpsc::Receiver<Request>) {
    while let Ok(req) = rx.recv() {
        answer_poisoned(shared, req);
    }
}

fn answer_poisoned(shared: &Arc<Shared>, req: Request) {
    let reason = match &*shared.health.read().expect("health lock poisoned") {
        InternalHealth::Poisoned(r) => r.clone(),
        _ => "poisoned".to_string(),
    };
    match req {
        Request::Append {
            payload,
            hook,
            reply,
            ..
        } => {
            shared.queued_bytes.fetch_sub(
                payload
                    .len()
                    .min(shared.queued_bytes.load(Ordering::Acquire)),
                Ordering::AcqRel,
            );
            // A failed hook owns the adapter's in-flight guard. Release it
            // before waking the waiter, while the admission permit is held.
            drop(hook);
            reply.answer(Err(WalError::Poisoned(reason)));
        }
        Request::Sync { reply } => {
            #[allow(
                clippy::let_underscore_must_use,
                reason = "The caller may have cancelled its reply receiver"
            )]
            let _ = reply.send(Err(WalError::Poisoned(reason)));
        }
        Request::Roll { reply } => {
            #[allow(
                clippy::let_underscore_must_use,
                reason = "The caller may have cancelled its reply receiver"
            )]
            let _ = reply.send(Err(WalError::Poisoned(reason)));
        }
        Request::Close { reply } => {
            #[allow(
                clippy::let_underscore_must_use,
                reason = "The caller may have cancelled its reply receiver"
            )]
            let _ = reply.send(Err(WalError::Poisoned(reason)));
        }
    }
}

/// Returns when the writer should exit (a clean `Close`, or the channel disconnecting
/// because every `Wal` handle was dropped without calling `close`).
fn writer_body(
    shared: &Arc<Shared>,
    rx: &mpsc::Receiver<Request>,
    active: &mut ActiveSegment,
    opts: &WalOptions,
    dir: &Path,
    vfs: &Arc<dyn Vfs>,
) {
    let mut pending: Option<Request> = None;
    // Tracks the highest LSN written (but, in Fast mode, possibly not yet synced).
    let mut last_written_lsn: Lsn = shared.durable_lsn.load(Ordering::Acquire);
    let mut unsynced_since: Option<Instant> = None;

    loop {
        let req = match pending.take() {
            Some(r) => r,
            None => {
                let timeout = unsynced_since.map(|since| {
                    opts.sync_interval
                        .saturating_sub(since.elapsed())
                        .max(Duration::from_millis(0))
                });
                match timeout {
                    None => match rx.recv() {
                        Ok(r) => r,
                        Err(_) => return, // every handle dropped: treat as an implicit close
                    },
                    Some(t) => match rx.recv_timeout(t) {
                        Ok(r) => r,
                        Err(RecvTimeoutError::Timeout) => {
                            if !catch_up_sync(shared, active, last_written_lsn) {
                                drain_after_poison(shared, rx);
                                return;
                            }
                            unsynced_since = None;
                            continue;
                        }
                        Err(RecvTimeoutError::Disconnected) => return,
                    },
                }
            }
        };

        match req {
            Request::Close { reply } => {
                #[cfg(feature = "shutdown-trace")]
                vfs.shutdown_event("dequeue close");
                let closing = Instant::now();
                // Drain and commit whatever is already queued before the final sync, so a
                // caller that enqueues writes and then calls `close()` doesn't lose them.
                let mut drained = Vec::new();
                while let Ok(more) = rx.try_recv() {
                    match more {
                        Request::Append { .. } => drained.push(more),
                        // A Sync/Close racing in behind this Close cannot be honoured once
                        // shutdown has started; answer it the same way a dropped sender
                        // would (see `Reply`'s drop guard for the Append case).
                        Request::Sync { reply } => {
                            #[allow(
                                clippy::let_underscore_must_use,
                                reason = "The caller may have cancelled its reply receiver"
                            )]
                            let _ = reply.send(Err(WalError::Closed));
                        }
                        Request::Roll { reply } => {
                            #[allow(
                                clippy::let_underscore_must_use,
                                reason = "The caller may have cancelled its reply receiver"
                            )]
                            let _ = reply.send(Err(WalError::Closed));
                        }
                        Request::Close { reply } => {
                            #[allow(
                                clippy::let_underscore_must_use,
                                reason = "The caller may have cancelled its reply receiver"
                            )]
                            let _ = reply.send(Err(WalError::Closed));
                        }
                    }
                }
                // L2: chunk by `max_batch_bytes` rather than committing everything queued
                // as one giant write, so a close under heavy backlog does not bypass the
                // same batch-size cap every other write goes through.
                let mut poisoned_during_drain = false;
                let mut chunk: Vec<Request> = Vec::new();
                let mut chunk_bytes = 0usize;
                let mut drained_iter = drained.into_iter();
                while let Some(item) = drained_iter.next() {
                    let len = request_payload_len(&item);
                    if !chunk.is_empty() && chunk_bytes + len > opts.max_batch_bytes {
                        commit_batch(
                            shared,
                            active,
                            opts,
                            dir,
                            vfs,
                            drained_into(std::mem::take(&mut chunk)),
                            &mut last_written_lsn,
                            &mut unsynced_since,
                        );
                        chunk_bytes = 0;
                        if matches!(
                            &*shared.health.read().expect("health lock poisoned"),
                            InternalHealth::Poisoned(_)
                        ) {
                            // L-a: `item` (the one that just triggered this chunk boundary)
                            // and everything still unconsumed in `drained_iter` must not
                            // fall through to a bare `Closed` via `Reply`'s drop guard when
                            // we `break` below — answer them `Poisoned`, like every other
                            // still-queued request once the log is poisoned.
                            answer_poisoned(shared, item);
                            for rest in drained_iter {
                                answer_poisoned(shared, rest);
                            }
                            poisoned_during_drain = true;
                            break;
                        }
                    }
                    chunk_bytes += len;
                    chunk.push(item);
                }
                if !poisoned_during_drain && !chunk.is_empty() {
                    commit_batch(
                        shared,
                        active,
                        opts,
                        dir,
                        vfs,
                        drained_into(chunk),
                        &mut last_written_lsn,
                        &mut unsynced_since,
                    );
                    if matches!(
                        &*shared.health.read().expect("health lock poisoned"),
                        InternalHealth::Poisoned(_)
                    ) {
                        poisoned_during_drain = true;
                    }
                }
                if poisoned_during_drain {
                    let reason = match &*shared.health.read().expect("health lock poisoned") {
                        InternalHealth::Poisoned(r) => r.clone(),
                        _ => unreachable!(),
                    };
                    #[allow(
                        clippy::let_underscore_must_use,
                        reason = "The caller may have cancelled its reply receiver"
                    )]
                    let _ = reply.send(Err(WalError::Poisoned(reason)));
                    *shared.health.write().expect("health lock poisoned") = InternalHealth::Closed;
                    drain_after_poison(shared, rx);
                    return;
                }
                #[cfg(feature = "shutdown-trace")]
                vfs.shutdown_event("drain complete");
                let drain = closing.elapsed();
                let mut log_synced = drain;
                // Only a synced Fast session may clear its dirty marker.
                // Sync even an idle handle so a stale pre-crash writer cannot
                // publish a close against a subsequent incarnation.
                let final_result = if opts.sync_mode == SyncMode::Fast {
                    let synced = active.file.sync_data();
                    log_synced = closing.elapsed();
                    synced.map_err(WalError::Io).and_then(|()| {
                        shared
                            .log_state
                            .lock()
                            .expect("log state lock poisoned")
                            .finish(&**vfs, dir, last_written_lsn + 1)
                    })
                } else {
                    debug_assert!(unsynced_since.is_none());
                    Ok(())
                };
                if final_result.is_ok() {
                    shared
                        .durable_lsn
                        .store(last_written_lsn, Ordering::Release);
                }
                *shared.health.write().expect("health lock poisoned") = InternalHealth::Closed;
                #[cfg(feature = "shutdown-trace")]
                vfs.shutdown_event("reply sending");
                // Where a slow shutdown went: writing what was queued is this log's own
                // work; the other two are syncs the close has to wait for.
                let total = closing.elapsed();
                tracing::info!(
                    ?drain,
                    log_sync = ?log_synced.saturating_sub(drain),
                    state_write = ?total.saturating_sub(log_synced),
                    ?total,
                    ok = final_result.is_ok(),
                    dir = %dir.display(),
                    "WAL closed"
                );
                #[allow(
                    clippy::let_underscore_must_use,
                    reason = "The caller may have cancelled its reply receiver"
                )]
                let _ = reply.send(final_result);
                #[cfg(feature = "shutdown-trace")]
                vfs.shutdown_event("reply sent");
                // Answer anything that raced in after Close but before the sender was
                // dropped, so nothing is silently lost.
                while let Ok(more) = rx.try_recv() {
                    match more {
                        Request::Append { hook, reply, .. } => {
                            drop(hook);
                            reply.answer(Err(WalError::Closed));
                        }
                        Request::Sync { reply } => {
                            #[allow(
                                clippy::let_underscore_must_use,
                                reason = "The caller may have cancelled its reply receiver"
                            )]
                            let _ = reply.send(Err(WalError::Closed));
                        }
                        Request::Roll { reply } => {
                            #[allow(
                                clippy::let_underscore_must_use,
                                reason = "The caller may have cancelled its reply receiver"
                            )]
                            let _ = reply.send(Err(WalError::Closed));
                        }
                        Request::Close { reply } => {
                            #[allow(
                                clippy::let_underscore_must_use,
                                reason = "The caller may have cancelled its reply receiver"
                            )]
                            let _ = reply.send(Err(WalError::Closed));
                        }
                    }
                }
                return;
            }
            Request::Sync { reply } => {
                if unsynced_since.is_some() {
                    match active.file.sync_data() {
                        Ok(()) => {
                            shared
                                .durable_lsn
                                .store(last_written_lsn, Ordering::Release);
                            unsynced_since = None;
                        }
                        Err(e) => {
                            poison(shared, format!("sync failed: {e}"));
                            #[allow(
                                clippy::let_underscore_must_use,
                                reason = "The caller may have cancelled its reply receiver"
                            )]
                            let _ =
                                reply.send(Err(WalError::Poisoned(format!("sync failed: {e}"))));
                            drain_after_poison(shared, rx);
                            return;
                        }
                    }
                }
                #[allow(
                    clippy::let_underscore_must_use,
                    reason = "The caller may have cancelled its reply receiver"
                )]
                let _ = reply.send(Ok(shared.durable_lsn.load(Ordering::Acquire)));
            }
            Request::Roll { reply } => {
                if active.write_pos == SEGMENT_HEADER_LEN {
                    #[allow(
                        clippy::let_underscore_must_use,
                        reason = "The caller may have cancelled its reply receiver"
                    )]
                    let _ = reply.send(Ok(None));
                    continue;
                }
                if let Err(e) = roll_segment(shared, active, dir, vfs) {
                    let reason = format!("segment roll failed: {e}");
                    poison(shared, reason.clone());
                    #[allow(
                        clippy::let_underscore_must_use,
                        reason = "The caller may have cancelled its reply receiver"
                    )]
                    let _ = reply.send(Err(WalError::Poisoned(reason)));
                    drain_after_poison(shared, rx);
                    return;
                }
                // The roll synced every frame written so far (all in the sealed segment)
                // and raised `durable_lsn` over them: nothing is left unsynced.
                unsynced_since = None;
                #[allow(
                    clippy::let_underscore_must_use,
                    reason = "The caller may have cancelled its reply receiver"
                )]
                let _ = reply.send(Ok(Some(active.first_lsn)));
            }
            Request::Append {
                event: first_event, ..
            } => {
                let mut batch = vec![req];
                let mut batch_bytes = request_payload_len(batch.last().expect("just pushed"));
                loop {
                    match rx.try_recv() {
                        Ok(Request::Append {
                            event,
                            payload,
                            hook,
                            reply,
                            enqueued_at_ms,
                            _permit,
                        }) => {
                            let len = payload.len();
                            // Keep Fast acknowledgements independent of an adjacent
                            // event's mandatory sync, preserving submission order.
                            if batch_bytes + len > opts.max_batch_bytes
                                || (opts.sync_mode == SyncMode::Fast && first_event != event)
                            {
                                pending = Some(Request::Append {
                                    event,
                                    payload,
                                    hook,
                                    reply,
                                    enqueued_at_ms,
                                    _permit,
                                });
                                break;
                            }
                            batch_bytes += len;
                            batch.push(Request::Append {
                                event,
                                payload,
                                hook,
                                reply,
                                enqueued_at_ms,
                                _permit,
                            });
                        }
                        Ok(other) => {
                            pending = Some(other);
                            break;
                        }
                        Err(_) => break,
                    }
                }
                let drained: Vec<DrainedAppend> = batch.into_iter().map(into_drained).collect();
                commit_batch(
                    shared,
                    active,
                    opts,
                    dir,
                    vfs,
                    drained,
                    &mut last_written_lsn,
                    &mut unsynced_since,
                );
                if matches!(
                    &*shared.health.read().expect("health lock poisoned"),
                    InternalHealth::Poisoned(_)
                ) {
                    // M1: a request already dequeued into `pending` (deferred past this
                    // batch's `max_batch_bytes` cap, or a Sync/Close that arrived behind
                    // it) must not simply be dropped here — that would answer it `Closed`
                    // via `Reply`'s drop guard instead of `Poisoned`.
                    if let Some(p) = pending.take() {
                        answer_poisoned(shared, p);
                    }
                    drain_after_poison(shared, rx);
                    return;
                }
                // M2: keep `oldest_enqueued_ms` tracking the oldest request that is still
                // actually queued, using its own `enqueued_at_ms` rather than a shared
                // counter that a straight reset-to-zero could desynchronize from
                // `queued_bytes` when something is still outstanding (see `health_snapshot`).
                match &pending {
                    Some(Request::Append { enqueued_at_ms, .. }) => {
                        shared
                            .oldest_enqueued_ms
                            .store(*enqueued_at_ms, Ordering::Release);
                    }
                    _ => {
                        if shared.queued_bytes.load(Ordering::Acquire) == 0 {
                            // L-b: clear only if nothing has claimed the marker since we
                            // observed it above (`compare_exchange`, not a plain store) —
                            // an appender's own `compare_exchange(0, now)` in
                            // `append_reserved` could otherwise be undone by a writer that
                            // last checked `queued_bytes` a moment too early.
                            #[cfg(test)]
                            if let Some(enqueue) = boundary_tests::BEFORE_CLEAR.take() {
                                enqueue();
                            }
                            let current = shared.oldest_enqueued_ms.load(Ordering::Acquire);
                            let cleared = current == 0
                                || shared
                                    .oldest_enqueued_ms
                                    .compare_exchange(
                                        current,
                                        0,
                                        Ordering::AcqRel,
                                        Ordering::Relaxed,
                                    )
                                    .is_ok();
                            // Re-check: if an appender raced in between our `queued_bytes`
                            // read and the clear above, restore a fresh timestamp rather
                            // than leave the marker at 0 while something is now queued. If
                            // that appender's own stamp is already in place (its
                            // `compare_exchange` ran first), this one is a harmless no-op.
                            if cleared && shared.queued_bytes.load(Ordering::Acquire) > 0 {
                                #[allow(
                                    clippy::let_underscore_must_use,
                                    reason = "A racing producer already installed the oldest queued timestamp"
                                )]
                                let _ = shared.oldest_enqueued_ms.compare_exchange(
                                    0,
                                    now_ms(),
                                    Ordering::AcqRel,
                                    Ordering::Relaxed,
                                );
                            }
                        }
                    }
                }
                // H1: under saturation the writer never reaches the idle `recv_timeout`
                // branch above, so the interval is checked here too. A busy writer starts
                // a sync at its next batch boundary after `sync_interval` has passed since
                // the first unsynced batch was written. The target does not bound the
                // sync's completion or what a power cut can lose.
                //
                // This comes after the batch is answered (Fast acknowledges after the
                // write, STO-30) and after its stall marker is cleared, so a request
                // arriving during the sync is timed from its own arrival.
                if unsynced_since.is_some_and(|since| since.elapsed() >= opts.sync_interval) {
                    if !catch_up_sync(shared, active, last_written_lsn) {
                        if let Some(p) = pending.take() {
                            answer_poisoned(shared, p);
                        }
                        drain_after_poison(shared, rx);
                        return;
                    }
                    unsynced_since = None;
                }
            }
        }
    }
}

/// Syncs the writes Fast mode has already acknowledged. A failure poisons the log for
/// everything from here on, per fsyncgate, without failing what was acknowledged, and
/// returns `false`.
fn catch_up_sync(shared: &Arc<Shared>, active: &ActiveSegment, last_written_lsn: Lsn) -> bool {
    if let Err(e) = active.file.sync_data() {
        poison(shared, format!("periodic Fast sync failed: {e}"));
        return false;
    }
    shared
        .durable_lsn
        .store(last_written_lsn, Ordering::Release);
    // A finished sync is progress: what queued up behind it gets the full stall bound.
    shared.last_progress_ms.store(now_ms(), Ordering::Release);
    true
}

fn request_payload_len(req: &Request) -> usize {
    match req {
        Request::Append { payload, .. } => payload.len(),
        _ => 0,
    }
}

fn into_drained(req: Request) -> DrainedAppend {
    match req {
        Request::Append {
            event,
            payload,
            hook,
            reply,
            _permit,
            ..
        } => {
            let permit_len = payload.len();
            DrainedAppend {
                event,
                payload,
                hook,
                reply,
                permit_len,
                _permit,
            }
        }
        _ => unreachable!("into_drained called on a non-Append request"),
    }
}

fn drained_into(reqs: Vec<Request>) -> Vec<DrainedAppend> {
    reqs.into_iter().map(into_drained).collect()
}

/// Writes one group-commit batch: frames every item into one buffer, rolls the segment
/// first if needed, issues one `write_at`, syncs per `SyncMode`, runs hooks in LSN order,
/// then answers every reply. On any I/O error the log is poisoned and every item in this
/// batch (the caller drains and poisons everything queued afterward).
#[allow(clippy::too_many_arguments)]
fn commit_batch(
    shared: &Arc<Shared>,
    active: &mut ActiveSegment,
    opts: &WalOptions,
    dir: &Path,
    vfs: &Arc<dyn Vfs>,
    mut items: Vec<DrainedAppend>,
    last_written_lsn: &mut Lsn,
    unsynced_since: &mut Option<Instant>,
) {
    // Allocate only the legal prefix before doing any I/O, including a roll. The
    // writer alone owns allocation, so concurrent producers need no extra mutex.
    let start_lsn = shared.next_lsn.load(Ordering::Acquire);
    if let Some(limit) = opts.lsn_limit {
        let allowed = limit.saturating_sub(start_lsn).min(items.len() as u64) as usize;
        for item in items.split_off(allowed) {
            shared
                .queued_bytes
                .fetch_sub(item.permit_len, Ordering::AcqRel);
            drop(item.hook);
            item.reply.answer(Err(WalError::InvalidRecords(format!(
                "offset-limit {limit} exhausted: append LSN must be below the exclusive bound"
            ))));
        }
        if items.is_empty() {
            return;
        }
    }
    // Check at allocation time on the writer, after any queued predecessors.
    // Refusing a sequence must not consume an LSN or reject ordinary writes.
    let event_limit = prkdb_types::event::WAL_LSN_LIMIT;
    if event_limit.saturating_sub(start_lsn) < items.len() as u64 {
        let mut next = start_lsn;
        for item in items.extract_if(.., |item| {
            if item.event && next >= event_limit {
                true
            } else {
                next += 1;
                false
            }
        }) {
            shared
                .queued_bytes
                .fetch_sub(item.permit_len, Ordering::AcqRel);
            drop(item.hook);
            item.reply.answer(Err(WalError::InvalidRecords(
                "event sequence range exhausted".into(),
            )));
        }
        if items.is_empty() {
            return;
        }
    }
    let total_queued: usize = items.iter().map(|i| i.permit_len).sum();

    // Roll first if this batch would push a non-empty active segment past `segment_bytes`.
    // A batch larger than `segment_bytes` still lands whole in one segment; it just gets
    // that segment to itself (it is only "non-empty" here because we always roll before
    // writing into a segment that already holds data it would overflow).
    let mut frame_bytes = 0usize;
    let mut sync_before_publish = opts.sync_mode == SyncMode::Durable;
    for item in &items {
        sync_before_publish |= item.event;
        frame_bytes += crate::wal::frame::FRAME_HEADER_LEN + item.payload.len();
    }
    if active.write_pos > SEGMENT_HEADER_LEN
        && active.write_pos + frame_bytes as u64 > opts.segment_bytes
    {
        if let Err(e) = roll_segment(shared, active, dir, vfs) {
            fail_batch(shared, items, format!("segment roll failed: {e}"));
            return;
        }
    }

    let mut buf = Vec::with_capacity(frame_bytes);
    let mut locs = Vec::with_capacity(items.len());
    let mut lsn = start_lsn;
    let base_offset = active.write_pos;
    for item in &items {
        let offset = base_offset + buf.len() as u64;
        encode_frame(&mut buf, lsn, opts.append_kind, &item.payload);
        locs.push(RecordLoc {
            lsn,
            segment: active.first_lsn,
            offset,
            payload_len: item.payload.len() as u32,
        });
        lsn += 1;
    }

    if let Err(e) = active.file.write_at(base_offset, &buf) {
        fail_batch(shared, items, format!("write_at failed: {e}"));
        return;
    }
    active.write_pos += buf.len() as u64;
    shared.next_lsn.store(lsn, Ordering::Release);
    *last_written_lsn = lsn - 1;

    if sync_before_publish {
        if let Err(e) = active.file.sync_data() {
            fail_batch(shared, items, format!("sync_data failed: {e}"));
            return;
        }
        shared
            .durable_lsn
            .store(*last_written_lsn, Ordering::Release);
        *unsynced_since = None;
    } else if unsynced_since.is_none() {
        // The writer loop starts the catch-up sync once this batch is answered.
        *unsynced_since = Some(Instant::now());
    }

    shared
        .queued_bytes
        .fetch_sub(total_queued, Ordering::AcqRel);
    shared.last_progress_ms.store(now_ms(), Ordering::Release);

    // M1: a hook is caller code running on the writer thread; a panic in it must not take
    // the whole writer thread down (that would also lose every later-in-batch item's
    // answer to a bare `Closed`, via `Reply`'s drop guard, instead of `Poisoned`). Once a
    // hook panics, the frames for this item and everything after it in the batch are
    // still durably on disk (or written, in Fast mode), but we can no longer trust that
    // hook-driven side effects ran in order, so the log is poisoned and every remaining
    // item in this batch — including the one whose hook panicked — is answered Poisoned.
    let mut mid_batch_poison: Option<String> = None;
    for (item, loc) in items.into_iter().zip(locs) {
        if let Some(reason) = &mid_batch_poison {
            drop(item.hook);
            item.reply.answer(Err(WalError::Poisoned(reason.clone())));
            continue;
        }
        if let Some(hook) = item.hook {
            match catch_unwind(AssertUnwindSafe(move || hook(loc))) {
                Ok(()) => {}
                Err(panic) => {
                    let reason = format!("commit hook panicked: {}", panic_message(&panic));
                    poison(shared, reason.clone());
                    mid_batch_poison = Some(reason.clone());
                    item.reply.answer(Err(WalError::Poisoned(reason)));
                    continue;
                }
            }
        }
        // MEDIUM (review): raise the acked watermark right before answering `Ok`, so a
        // concurrent `scan_from` can never observe `acked_lsn >= loc.lsn` before the
        // caller could possibly have observed the same `Ok`. Items answered `Poisoned`
        // above (including one whose hook panicked, and everything after it) never reach
        // this line, so `acked_lsn` only ever covers what was actually acked.
        shared.acked_lsn.fetch_max(loc.lsn, Ordering::Release);
        item.reply.answer(Ok(loc));
    }
    // Once per batch, after every `Ok` above: a reader woken here finds the whole batch
    // within `scan_from`'s cap (Task 2.15b.1).
    shared.publish_acked();
}

fn fail_batch(shared: &Arc<Shared>, items: Vec<DrainedAppend>, reason: String) {
    poison(shared, reason.clone());
    let total_queued: usize = items.iter().map(|i| i.permit_len).sum();
    shared
        .queued_bytes
        .fetch_sub(total_queued, Ordering::AcqRel);
    for item in items {
        drop(item.hook);
        item.reply.answer(Err(WalError::Poisoned(reason.clone())));
    }
}

fn roll_segment(
    shared: &Arc<Shared>,
    active: &mut ActiveSegment,
    dir: &Path,
    vfs: &Arc<dyn Vfs>,
) -> Result<(), WalError> {
    active.file.sync_data()?;
    let new_first_lsn = shared.next_lsn.load(Ordering::Acquire);
    // L-c: the sync just above made the whole old segment durable, in every `SyncMode`
    // (Fast included). Nothing else would otherwise advance `durable_lsn` for it until the
    // next periodic/explicit sync, so a Fast-mode `durable_lsn` reader could lag behind
    // what a crash right now would actually still keep. `fetch_max` because this can race
    // a `commit_batch` sync completing concurrently is not possible here (single writer
    // thread calls both), but stays monotonic regardless.
    shared
        .durable_lsn
        .fetch_max(new_first_lsn.saturating_sub(1), Ordering::Release);
    let path = dir.join(segment_file_name(new_first_lsn));
    let file = vfs.create(&path)?;
    write_segment_header(&*file, new_first_lsn)?;
    file.sync_data()?;
    vfs.sync_dir(dir)?;
    shared
        .segments
        .write()
        .expect("segments lock poisoned")
        .insert(new_first_lsn, SegmentHandle::new(file.clone()));
    *active = ActiveSegment {
        first_lsn: new_first_lsn,
        file,
        write_pos: SEGMENT_HEADER_LEN,
    };
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::vfs::StdVfs;
    use std::sync::Barrier;

    fn opts(mode: SyncMode) -> WalOptions {
        WalOptions {
            sync_mode: mode,
            sync_interval: Duration::from_millis(20),
            segment_bytes: 1 << 20,
            max_batch_bytes: 1 << 20,
            max_queued_bytes: 4096,
            front_release: crate::wal::config::FrontRelease::ElidedOnly,
            append_kind: FrameKind::Batch,
            lsn_limit: None,
        }
    }

    #[test]
    fn stall_clock_reserves_zero_for_an_empty_queue() {
        for (elapsed, expected) in [
            (Duration::ZERO, 1),
            (Duration::from_nanos(999_999), 1),
            (Duration::from_millis(1), 2),
            (Duration::from_millis(1234), 1235),
        ] {
            assert_eq!(stall_timestamp_ms(elapsed), expected, "{elapsed:?}");
        }
    }

    /// Stall times must not move when the system clock is set. A reading taken from the
    /// wall clock is decades of milliseconds; a monotonic one is this process's age.
    #[test]
    fn stall_times_do_not_come_from_the_wall_clock() {
        let before = now_ms();
        assert_ne!(before, 0, "0 marks an empty queue");
        let started = Instant::now();
        while started.elapsed() < Duration::from_millis(5) {
            std::thread::yield_now();
        }
        let after = now_ms();
        assert!(after >= before + 4, "{before} then {after}");
        let year_ms = 365 * 24 * 3_600 * 1_000;
        assert!(after < year_ms, "{after} ms is not a process age");
    }

    #[test]
    fn health_snapshot_exact_stall_boundary_remains_healthy() {
        // No writer traffic. Model a pending request with either an older
        // progress timestamp or a batch completed since the enqueue.
        for mode in [SyncMode::Durable, SyncMode::Fast] {
            for (interval_ms, bound_ms) in [(5, 1000), (20, 2000)] {
                let dir = tempfile::tempdir().unwrap();
                let mut options = opts(mode);
                options.sync_interval = Duration::from_millis(interval_ms);
                let (wal, _) =
                    Wal::open(Arc::new(StdVfs), dir.path(), options, 1, &mut |_, _, _| {
                        Ok(())
                    })
                    .unwrap();
                let shared = &wal.shared;
                shared.queued_bytes.store(17, Ordering::Release);
                for (progress, oldest) in [(100, 300), (300, 100)] {
                    shared.last_progress_ms.store(progress, Ordering::Release);
                    shared.oldest_enqueued_ms.store(oldest, Ordering::Release);
                    let boundary = 300 + bound_ms;
                    assert_eq!(shared.health_snapshot(|| boundary - 1), WalHealth::Healthy);
                    assert_eq!(shared.health_snapshot(|| boundary), WalHealth::Healthy);
                    assert_eq!(
                        shared.health_snapshot(|| boundary + 1),
                        WalHealth::Stalled {
                            queued_bytes: 17,
                            oldest_ms: boundary + 1 - oldest,
                        }
                    );
                }
                shared.queued_bytes.store(0, Ordering::Release);
                wal.close().unwrap();
            }
        }
    }

    /// A `VfsFile` whose `write_at` blocks on a barrier starting from its *second* call.
    /// The first call is `Wal::open`'s own synchronous segment-header write, which must
    /// complete before the test (running on the same thread) can get anywhere near the
    /// barrier; the second call is the first real batch write, which is exactly the point
    /// a test wants to catch the writer thread busy.
    struct BlockingFile {
        fail_sync: bool,
        inner: Arc<dyn VfsFile>,
        barrier: Option<Arc<Barrier>>,
        calls: AtomicU64,
    }
    impl VfsFile for BlockingFile {
        fn write_at(&self, offset: u64, buf: &[u8]) -> std::io::Result<()> {
            if self.calls.fetch_add(1, Ordering::SeqCst) == 1 {
                if let Some(barrier) = &self.barrier {
                    barrier.wait();
                }
            }
            self.inner.write_at(offset, buf)
        }
        fn read_at(&self, offset: u64, buf: &mut [u8]) -> std::io::Result<usize> {
            self.inner.read_at(offset, buf)
        }
        fn set_len(&self, len: u64) -> std::io::Result<()> {
            self.inner.set_len(len)
        }
        fn len(&self) -> std::io::Result<u64> {
            self.inner.len()
        }
        fn sync_data(&self) -> std::io::Result<()> {
            if self.fail_sync && self.calls.load(Ordering::SeqCst) > 1 {
                return Err(std::io::Error::other("injected event sync failure"));
            }
            self.inner.sync_data()
        }
    }
    struct BlockingVfs {
        fail_sync: bool,
        barrier: Option<Arc<Barrier>>,
    }
    impl Vfs for BlockingVfs {
        fn open(&self, p: &Path, m: OpenMode) -> std::io::Result<Arc<dyn VfsFile>> {
            StdVfs.open(p, m)
        }
        fn create(&self, p: &Path) -> std::io::Result<Arc<dyn VfsFile>> {
            Ok(Arc::new(BlockingFile {
                fail_sync: self.fail_sync,
                inner: StdVfs.create(p)?,
                barrier: self.barrier.clone(),
                calls: AtomicU64::new(0),
            }))
        }
        fn rename(&self, a: &Path, b: &Path) -> std::io::Result<()> {
            StdVfs.rename(a, b)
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
            StdVfs.sync_dir(d)
        }
        fn lock_exclusive(&self, p: &Path) -> std::io::Result<Box<dyn crate::vfs::LockGuard>> {
            StdVfs.lock_exclusive(p)
        }
    }

    #[tokio::test]
    async fn fast_write_ahead_of_event_does_not_inherit_its_sync_failure() {
        let dir = tempfile::tempdir().unwrap();
        let vfs = Arc::new(BlockingVfs {
            fail_sync: true,
            barrier: None,
        });
        let mut o = opts(SyncMode::Fast);
        o.sync_interval = Duration::from_secs(3600);
        let (wal, _) = Wal::open(vfs, dir.path(), o, 1, &mut |_, _, _| Ok(())).unwrap();
        // Hold the first write through admission of both subsequent requests.
        // If the writer drops the hook without publishing, the notification
        // channel closes and the test fails instead of waiting on a barrier.
        let (resume, release) = mpsc::channel();
        let (tx, rx) = mpsc::channel();
        let first = wal
            .append_reserved(
                wal.reserve(1).await.unwrap(),
                vec![1],
                Some(Box::new(move |_| {
                    tx.send(()).unwrap();
                    release.recv().unwrap();
                })),
            )
            .unwrap();
        // Wait until the first write has reached publication.
        rx.recv().unwrap();
        let ordinary = wal
            .append_reserved(wal.reserve(1).await.unwrap(), vec![2], None)
            .unwrap();
        let published = Arc::new(AtomicU64::new(0));
        let observed = published.clone();
        let event = wal
            .append_reserved_event(
                wal.reserve(1).await.unwrap(),
                vec![3],
                Box::new(move |loc| {
                    observed.store(loc.lsn, Ordering::SeqCst);
                }),
            )
            .unwrap();
        resume.send(()).unwrap();
        first.await.unwrap();
        ordinary.await.unwrap();
        assert!(event.await.is_err());
        assert_eq!(published.load(Ordering::SeqCst), 0);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn reserve_blocks_while_the_writer_is_busy_then_completes() {
        let dir = tempfile::tempdir().unwrap();
        let barrier = Arc::new(Barrier::new(2));
        let vfs = Arc::new(BlockingVfs {
            fail_sync: false,
            barrier: Some(barrier.clone()),
        });
        let mut o = opts(SyncMode::Fast);
        o.max_queued_bytes = 8; // tiny, so a second reservation must wait
        let (wal, _) = Wal::open(vfs, dir.path(), o, 1, &mut |_, _, _| Ok(())).unwrap();
        let wal = Arc::new(wal);

        // Fill the tiny admission budget; the writer will block in `write_at` on the
        // barrier once it picks this up.
        let w1 = wal.clone();
        let first = tokio::spawn(async move { w1.append(vec![0u8; 8], None).await });

        // Give the writer a moment to pick up the first request and block on the barrier.
        tokio::time::sleep(Duration::from_millis(50)).await;

        let w2 = wal.clone();
        let mut second = tokio::spawn(async move { w2.reserve(8).await });
        let res = tokio::time::timeout(Duration::from_millis(100), &mut second).await;
        assert!(
            res.is_err(),
            "reserve must stay pending while admission is exhausted"
        );

        barrier.wait(); // release the writer
        let first_result = first.await.unwrap();
        assert!(first_result.is_ok());

        // L1: the second reservation must complete promptly once admission frees up.
        let second_result = tokio::time::timeout(Duration::from_secs(2), second)
            .await
            .expect("second reservation must complete within 2s of the barrier releasing")
            .expect("join");
        assert!(second_result.is_ok());

        Arc::try_unwrap(wal).ok().unwrap().close().unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn dropping_a_pending_append_still_commits_it() {
        let dir = tempfile::tempdir().unwrap();
        let (wal, _) = Wal::open(
            Arc::new(StdVfs),
            dir.path(),
            opts(SyncMode::Durable),
            1,
            &mut |_, _, _| Ok(()),
        )
        .unwrap();
        let r = wal.reserve(5).await.unwrap();
        let pending = wal.append_reserved(r, b"hello".to_vec(), None).unwrap();
        drop(pending); // does not cancel the write
                       // Give the writer a moment to commit.
        tokio::time::sleep(Duration::from_millis(50)).await;
        wal.close().unwrap();

        let mut seen = Vec::new();
        let (_, _) = Wal::open(
            Arc::new(StdVfs),
            dir.path(),
            opts(SyncMode::Durable),
            1,
            &mut |loc, _, p| {
                seen.push((loc.lsn, p.to_vec()));
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(seen, vec![(1, b"hello".to_vec())]);
    }

    /// The drop guard, in isolation: a request destroyed without an answer (writer panic,
    /// queue teardown) answers `Err(Closed)` rather than closing the channel silently, so
    /// its caller is never left with a bare `oneshot` cancellation. (Moved here from the
    /// adapter's `PendingWrite` tests in Task 2.8c.)
    #[test]
    fn dropping_an_unanswered_reply_answers_closed() {
        let (tx, mut rx) = oneshot::channel();
        drop(Reply(Some(tx)));
        match rx.try_recv() {
            Ok(Err(WalError::Closed)) => {}
            other => panic!("the drop guard must answer Closed, got {other:?}"),
        }
    }

    /// The other direction: once the sender has been taken out, the guard sends nothing,
    /// or every answered request would race its own destructor.
    #[test]
    fn a_reply_whose_sender_was_taken_sends_nothing() {
        let (tx, mut rx) = oneshot::channel::<Result<RecordLoc, WalError>>();
        let mut reply = Reply(Some(tx));
        let taken = reply.0.take().expect("the reply holds its sender");
        drop(reply);
        assert!(
            matches!(rx.try_recv(), Err(oneshot::error::TryRecvError::Empty)),
            "a disarmed guard must not answer"
        );

        // `answer` is the production way to take it: the caller sees that answer only.
        drop(taken);
        let (tx, mut rx) = oneshot::channel();
        let loc = RecordLoc {
            lsn: 7,
            segment: 1,
            offset: SEGMENT_HEADER_LEN,
            payload_len: 3,
        };
        Reply(Some(tx)).answer(Ok(loc));
        match rx.try_recv() {
            Ok(Ok(got)) => assert_eq!(got, loc),
            other => panic!("the answer must arrive, not the guard's Closed: {other:?}"),
        }
    }

    #[test]
    fn append_blocking_and_sync_blocking_work_on_a_current_thread_runtime() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let (wal, _) = Wal::open(
                Arc::new(StdVfs),
                dir.path(),
                opts(SyncMode::Durable),
                1,
                &mut |_, _, _| Ok(()),
            )
            .unwrap();
            // `append_blocking`/`sync_blocking` must not need the (single) runtime worker
            // to make progress on anything else: the writer is a `std::thread`.
            let loc = wal.append_blocking(b"x".to_vec(), None).unwrap();
            assert_eq!(loc.lsn, 1);
            let synced = wal.sync_blocking().unwrap();
            assert!(synced >= 1);
            wal.close().unwrap();
        });
    }

    /// STO-15: a scan samples its cap, then lists the segments. A roll in between turns
    /// the segment the cap was taken against into a sealed one, and the cap used to be
    /// applied to the last segment only, so the frames past it were visited. The race is
    /// replayed deterministically by passing the cap a scan would have sampled before the
    /// roll.
    #[test]
    fn a_cap_sampled_before_a_roll_still_bounds_the_rolled_segment() {
        let dir = tempfile::tempdir().unwrap();
        let (wal, _) = Wal::open(
            Arc::new(StdVfs),
            dir.path(),
            opts(SyncMode::Durable),
            1,
            &mut |_, _, _| Ok(()),
        )
        .unwrap();
        for i in 0..4u8 {
            wal.append_blocking(vec![i; 8], None).unwrap();
        }
        let sampled_cap = 2;
        assert_eq!(wal.roll_blocking().unwrap(), Some(5));
        wal.append_blocking(vec![9; 8], None).unwrap();

        let mut seen = Vec::new();
        let flow = wal
            .scan_from_capped(1, sampled_cap, &mut |loc, _, _| {
                seen.push(loc.lsn);
                Ok(ControlFlow::Continue(()))
            })
            .unwrap();
        assert!(flow.is_continue(), "the cap is not the visitor stopping");
        assert_eq!(seen, vec![1, 2], "no frame above the sampled cap");
        wal.close().unwrap();
    }
}

#[cfg(test)]
mod boundary_tests {
    use super::*;
    use crate::vfs::StdVfs;

    fn open(dir: &Path, opts: WalOptions) -> Result<(Wal, RecoveryReport), WalError> {
        Wal::open(Arc::new(StdVfs), dir, opts, 1, &mut |_, _, _| Ok(()))
    }

    fn options() -> WalOptions {
        WalOptions::from_config(&WalConfig::test_config())
    }

    #[test]
    fn failed_append_releases_hook_before_waking_but_permit_after_reply() {
        use std::sync::atomic::AtomicBool;
        use std::task::{Context, Wake, Waker};
        struct Witness {
            hook: std::sync::Weak<()>,
            permits: Arc<tokio::sync::Semaphore>,
            woke: AtomicBool,
            released: AtomicBool,
            held: AtomicBool,
        }
        impl Wake for Witness {
            fn wake(self: Arc<Self>) {
                self.released
                    .store(self.hook.upgrade().is_none(), Ordering::SeqCst);
                self.held
                    .store(self.permits.available_permits() == 0, Ordering::SeqCst);
                self.woke.store(true, Ordering::SeqCst);
            }
        }
        let dir = tempfile::tempdir().unwrap();
        let (wal, _) = open(dir.path(), options()).unwrap();
        for batch in [true, false] {
            let owner = Arc::new(());
            let permits = Arc::new(tokio::sync::Semaphore::new(1));
            let _permit = permits.clone().try_acquire_owned().unwrap();
            let witness = Arc::new(Witness {
                hook: Arc::downgrade(&owner),
                permits,
                woke: AtomicBool::new(false),
                released: AtomicBool::new(false),
                held: AtomicBool::new(false),
            });
            let waker = Waker::from(witness.clone());
            let (tx, mut rx) = oneshot::channel();
            assert!(std::future::Future::poll(
                std::pin::Pin::new(&mut rx),
                &mut Context::from_waker(&waker)
            )
            .is_pending());
            let reply = Reply(Some(tx));
            let hook: Option<CommitHook> = Some(Box::new(move |_| drop(owner)));
            wal.shared.queued_bytes.fetch_add(1, Ordering::AcqRel);
            if batch {
                fail_batch(
                    &wal.shared,
                    vec![DrainedAppend {
                        event: false,
                        payload: vec![1],
                        hook,
                        reply,
                        permit_len: 1,
                        _permit,
                    }],
                    "injected failure".into(),
                );
            } else {
                answer_poisoned(
                    &wal.shared,
                    Request::Append {
                        event: false,
                        payload: vec![1],
                        hook,
                        reply,
                        enqueued_at_ms: 0,
                        _permit,
                    },
                );
            }
            assert!(matches!(rx.try_recv(), Ok(Err(WalError::Poisoned(_)))));
            assert!(witness.woke.load(Ordering::SeqCst));
            assert!(witness.held.load(Ordering::SeqCst));
            assert_eq!(witness.permits.available_permits(), 1);
            assert_eq!(wal.shared.queued_bytes.load(Ordering::Acquire), 0);
            assert!(
                witness.released.load(Ordering::SeqCst),
                "hook held at wake, batch={batch}"
            );
        }
    }

    #[test]
    fn recovery_counts_empty_repaired_and_replayed_segments() {
        let dir = tempfile::tempdir().unwrap();
        let (wal, report) = open(dir.path(), options()).unwrap();
        assert_eq!((report.segments, report.frames, report.next_lsn), (1, 0, 1));
        wal.append_blocking(vec![1], None).unwrap();
        wal.append_blocking(vec![2], None).unwrap();
        wal.close().unwrap();
        let empty = dir.path().join(segment_file_name(3));
        std::fs::write(&empty, []).unwrap();
        let (wal, report) = open(dir.path(), options()).unwrap();
        assert_eq!((report.segments, report.frames, report.next_lsn), (2, 2, 3));
        assert_eq!(std::fs::metadata(empty).unwrap().len(), SEGMENT_HEADER_LEN);
        wal.close().unwrap();
    }

    #[test]
    fn missing_compacted_prefix_or_empty_interior_must_not_be_repaired() {
        let dir = tempfile::tempdir().unwrap();
        let first = dir.path().join(segment_file_name(1));
        std::fs::write(&first, []).unwrap();
        std::fs::write(dir.path().join(segment_file_name(2)), []).unwrap();
        assert!(
            matches!(open(dir.path(), options()),Err(WalError::CorruptSegment{reason,..}) if reason.contains("zero-length segment"))
        );
        assert_eq!(std::fs::metadata(first).unwrap().len(), 0);

        let dir = tempfile::tempdir().unwrap();
        LogState {
            log_start: 4,
            deletes_compacted_through: 2,
        }
        .write(&StdVfs, dir.path())
        .unwrap();
        assert!(matches!(
            open(dir.path(), options()),
            Err(WalError::CorruptSegment { .. })
        ));
        assert!(!dir.path().join(segment_file_name(4)).exists());
    }

    #[test]
    fn recovery_accepts_the_last_legal_frame_but_no_later_frame() {
        let dir = tempfile::tempdir().unwrap();
        let (wal, _) = open(dir.path(), options()).unwrap();
        let loc = wal.append_blocking(vec![1; 128], None).unwrap();
        wal.close().unwrap();
        let mut opts = options();
        opts.lsn_limit = Some(loc.lsn + 1);
        let (wal, report) = open(dir.path(), opts).unwrap();
        assert_eq!(report.next_lsn, loc.lsn + 1);
        wal.close().unwrap();
        let mut opts = options();
        opts.lsn_limit = Some(loc.lsn);
        assert!(matches!(
            open(dir.path(), opts),
            Err(WalError::InvalidRecords(_))
        ));
    }

    #[test]
    fn exact_segment_fill_stays_on_disk_and_the_next_append_rolls() {
        let dir = tempfile::tempdir().unwrap();
        let mut opts = options();
        opts.segment_bytes =
            SEGMENT_HEADER_LEN + 2 * (crate::wal::frame::FRAME_HEADER_LEN as u64 + 8);
        let (wal, _) = open(dir.path(), opts).unwrap();
        let mut a = wal.append_blocking(vec![1; 8], None).unwrap();
        let b = wal.append_blocking(vec![2; 8], None).unwrap();
        let c = wal.append_blocking(vec![3; 8], None).unwrap();
        assert_eq!(a.segment, b.segment);
        assert_eq!(c.segment, c.lsn);
        assert_ne!(a.segment, c.segment);
        a.segment = wal.shared.removed_below.load(Ordering::Acquire);
        assert!(matches!(wal.read(a), Err(WalError::CorruptSegment { .. })));
        wal.close().unwrap();
    }

    #[test]
    fn cursor_checks_both_session_and_acknowledged_tail() {
        let dir = tempfile::tempdir().unwrap();
        let (wal, _) = open(dir.path(), options()).unwrap();
        let first = wal.append_blocking(vec![1], None).unwrap().lsn;
        let last = wal.append_blocking(vec![2], None).unwrap().lsn;
        assert_eq!(wal.session(), 0);
        assert!(!wal.cursor_diverged(first, 0));
        assert!(!wal.cursor_diverged(last, 0));
        assert!(wal.cursor_diverged(last + 1, 0));
        assert!(wal.cursor_diverged(first, 1));
        wal.close().unwrap();
        // Persist a dirty Fast session, as if the process stopped before close.
        let mut state = super::super::log_state::StateFile::read(&StdVfs, dir.path()).unwrap();
        state.begin(&StdVfs, dir.path(), last + 1, true).unwrap();
        let (wal, _) = open(dir.path(), options()).unwrap();
        assert_eq!(wal.session(), 1);
        wal.append_blocking(vec![3], None).unwrap();
        assert!(wal.cursor_diverged(last + 1, 0));
        assert!(!wal.cursor_diverged(last + 1, 1));
        wal.close().unwrap();
    }

    #[tokio::test]
    async fn admission_includes_maximum_payload_and_refuses_a_closed_log() {
        let dir = tempfile::tempdir().unwrap();
        let (mut wal, _) = open(dir.path(), options()).unwrap();
        drop(wal.reserve(MAX_PAYLOAD_LEN).await.unwrap());
        wal.close_internal().unwrap();
        assert!(matches!(wal.reserve(1).await, Err(WalError::Closed)));
    }

    #[test]
    fn drain_preserves_payloads_events_and_permits() {
        let permits = Arc::new(tokio::sync::Semaphore::new(7));
        let mut requests = Vec::new();
        for n in [3, 4] {
            let (tx, _rx) = oneshot::channel();
            let request = Request::Append {
                event: n == 4,
                payload: vec![n; n as usize],
                hook: None,
                reply: Reply(Some(tx)),
                enqueued_at_ms: 1,
                _permit: permits.clone().try_acquire_many_owned(n.into()).unwrap(),
            };
            assert_eq!(request_payload_len(&request), n as usize);
            requests.push(request);
        }
        let drained = drained_into(requests);
        assert_eq!(drained.len(), 2);
        assert_eq!(permits.available_permits(), 0);
        for (item, n) in drained.iter().zip([3, 4]) {
            assert_eq!(item.event, n == 4);
            assert_eq!(item.payload, vec![n; n as usize]);
            assert_eq!(item.permit_len, n as usize);
        }
        drop(drained);
        assert_eq!(permits.available_permits(), 7);
    }

    #[test]
    fn writer_panic_reason_retains_owned_and_static_messages() {
        let owned: Box<dyn std::any::Any + Send> = Box::new(String::from("writer I/O"));
        let literal: Box<dyn std::any::Any + Send> = Box::new("sync");
        assert_eq!(panic_message(&owned), "writer I/O");
        assert_eq!(panic_message(&literal), "sync");
    }
    #[test]
    fn recovery_preflight_accepts_a_tail_strictly_shorter_than_the_limit() {
        let dir = tempfile::tempdir().unwrap();
        let (wal, _) = open(dir.path(), options()).unwrap();
        wal.append_blocking(vec![1; 128], None).unwrap();
        wal.close().unwrap();
        let mut opts = options();
        opts.lsn_limit = Some(3);
        let (wal, report) = open(dir.path(), opts).unwrap();
        assert_eq!(report.next_lsn, 2);
        wal.close().unwrap();
    }

    #[test]
    fn advancing_retention_preserves_the_compaction_floor_on_disk() {
        let dir = tempfile::tempdir().unwrap();
        let mut opts = options();
        opts.front_release = FrontRelease::Retention;
        opts.segment_bytes = SEGMENT_HEADER_LEN + crate::wal::frame::FRAME_HEADER_LEN as u64 + 1;
        let (wal, _) = open(dir.path(), opts).unwrap();
        let first = wal.append_blocking(vec![1], None).unwrap();
        let second = wal.append_blocking(vec![2], None).unwrap();
        wal.raise_deletes_compacted_through(first.lsn).unwrap();
        wal.set_log_start(second.lsn).unwrap();
        assert_eq!(
            LogState::read(&StdVfs, dir.path()).unwrap(),
            LogState {
                log_start: second.lsn,
                deletes_compacted_through: first.lsn
            }
        );
        wal.close().unwrap();
    }

    #[test]
    fn oversized_first_frame_does_not_replace_an_empty_segment() {
        let dir = tempfile::tempdir().unwrap();
        let mut opts = options();
        opts.segment_bytes = SEGMENT_HEADER_LEN + crate::wal::frame::FRAME_HEADER_LEN as u64 + 1;
        let (wal, _) = open(dir.path(), opts).unwrap();
        let initial = wal.shared.segments.read().unwrap()[&1].file.clone();
        wal.append_blocking(vec![1; 128], None).unwrap();
        assert!(Arc::ptr_eq(
            &initial,
            &wal.shared.segments.read().unwrap()[&1].file
        ));
        wal.close().unwrap();
    }

    // Preload a complete queue before entering the writer loop. This makes the
    // Close/Append ordering deterministic without relying on thread scheduling.
    #[test]
    fn normal_and_shutdown_drains_observe_exact_batch_boundaries() {
        for (closing, lengths, tails, oldest) in [
            (true, [2usize, 3, 4, 2], [3, 3, 4, 5], [11, 11, 11, 11]),
            (false, [2, 3, 4, 2], [3, 3, 4, 5], [11, 11, 13, 14]),
            (false, [1, 2, 3, 2], [3, 3, 5, 5], [11, 11, 13, 13]),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let mut opts = options();
            opts.max_batch_bytes = 5;
            opts.sync_mode = SyncMode::Durable;
            let (mut wal, _) = open(dir.path(), options()).unwrap();
            wal.close_internal().unwrap();
            let shared = &wal.shared;
            *shared.health.write().unwrap() = InternalHealth::Running;
            let mut active = ActiveSegment {
                first_lsn: 1,
                write_pos: SEGMENT_HEADER_LEN,
                file: shared.segments.read().unwrap()[&1].file.clone(),
            };
            let (tx, rx) = mpsc::channel();
            let (reply, closed) = oneshot::channel();
            let mut requests = vec![];
            let mut replies = vec![];
            let observations = Arc::new(std::sync::Mutex::new(Vec::new()));
            for (i, n) in lengths.into_iter().enumerate() {
                let (reply, recv) = oneshot::channel();
                let stats = observations.clone();
                let s = shared.clone();
                let hook = Box::new(move |_: RecordLoc| {
                    stats.lock().unwrap().push((
                        s.next_lsn.load(Ordering::Acquire),
                        s.oldest_enqueued_ms.load(Ordering::Acquire),
                    ))
                });
                requests.push(Request::Append {
                    event: i == 1,
                    payload: vec![1; n],
                    hook: Some(hook),
                    reply: Reply(Some(reply)),
                    enqueued_at_ms: 11 + i as u64,
                    _permit: shared
                        .admission
                        .clone()
                        .try_acquire_many_owned(n as u32)
                        .unwrap(),
                });
                replies.push(recv);
            }
            shared.oldest_enqueued_ms.store(11, Ordering::Release);
            shared
                .queued_bytes
                .store(lengths.iter().sum(), Ordering::Release);
            requests.insert(
                if closing { 0 } else { requests.len() },
                Request::Close { reply },
            );
            for req in requests {
                tx.send(req).unwrap();
            }
            drop(tx);
            writer_body(shared, &rx, &mut active, &opts, dir.path(), &shared.vfs);
            closed.blocking_recv().unwrap().unwrap();
            for (i, r) in replies.into_iter().enumerate() {
                assert_eq!(r.blocking_recv().unwrap().unwrap().lsn, i as u64 + 1);
            }
            assert_eq!(shared.queued_bytes.load(Ordering::Acquire), 0);
            let observations = observations.lock().unwrap();
            assert_eq!(observations.iter().map(|x| x.0).collect::<Vec<_>>(), tails);
            if !closing {
                assert_eq!(observations.iter().map(|x| x.1).collect::<Vec<_>>(), oldest);
                assert_eq!(shared.oldest_enqueued_ms.load(Ordering::Acquire), 0);
            }
        }
    }
    #[test]
    fn exhausted_event_ids_skip_only_events_without_advancing_the_tail() {
        let limit = prkdb_types::event::WAL_LSN_LIMIT;
        let dir = tempfile::tempdir().unwrap();
        let mut opts = options();
        opts.sync_mode = SyncMode::Durable;
        let (mut wal, _) = open(dir.path(), options()).unwrap();
        wal.close_internal().unwrap();
        let shared = &wal.shared;
        *shared.health.write().unwrap() = InternalHealth::Running;
        shared.next_lsn.store(limit - 1, Ordering::Release);
        shared.queued_bytes.store(5, Ordering::Release);
        let mut active = ActiveSegment {
            first_lsn: 1,
            write_pos: SEGMENT_HEADER_LEN,
            file: shared.segments.read().unwrap()[&1].file.clone(),
        };
        let mut items = Vec::new();
        let mut replies = Vec::new();
        for event in [true, true, false, true, false] {
            let (tx, rx) = oneshot::channel();
            items.push(DrainedAppend {
                event,
                payload: vec![1],
                hook: None,
                reply: Reply(Some(tx)),
                permit_len: 1,
                _permit: shared.admission.clone().try_acquire_owned().unwrap(),
            });
            replies.push(rx);
        }
        let mut last = limit - 2;
        commit_batch(
            shared,
            &mut active,
            &opts,
            dir.path(),
            &shared.vfs,
            items,
            &mut last,
            &mut None,
        );
        for (rx, expected) in
            replies
                .into_iter()
                .zip([Some(limit - 1), None, Some(limit), None, Some(limit + 1)])
        {
            let result = rx.blocking_recv().unwrap();
            if let Some(lsn) = expected {
                assert_eq!(result.unwrap().lsn, lsn);
            } else {
                assert!(matches!(result, Err(WalError::InvalidRecords(_))));
            }
        }
        assert_eq!(shared.next_lsn.load(Ordering::Acquire), limit + 2);
        assert_eq!(shared.queued_bytes.load(Ordering::Acquire), 0);
    }

    #[test]
    fn close_reports_failed_drain_and_releases_every_permit() {
        let dir = tempfile::tempdir().unwrap();
        let mut opts = options();
        opts.max_batch_bytes = 1;
        let (mut wal, _) = open(dir.path(), options()).unwrap();
        wal.close_internal().unwrap();
        let shared = &wal.shared;
        *shared.health.write().unwrap() = InternalHealth::Running;
        let file = StdVfs
            .open(&dir.path().join(segment_file_name(1)), OpenMode::Read)
            .unwrap();
        let mut active = ActiveSegment {
            first_lsn: 1,
            write_pos: SEGMENT_HEADER_LEN,
            file,
        };
        let (tx, rx) = mpsc::channel();
        let (reply, closed) = oneshot::channel();
        tx.send(Request::Close { reply }).unwrap();
        let mut replies = Vec::new();
        let permits = shared.admission.available_permits();
        for _ in 0..3 {
            let (reply, recv) = oneshot::channel();
            tx.send(Request::Append {
                event: false,
                payload: vec![1],
                hook: None,
                reply: Reply(Some(reply)),
                enqueued_at_ms: 1,
                _permit: shared.admission.clone().try_acquire_owned().unwrap(),
            })
            .unwrap();
            replies.push(recv);
        }
        shared.queued_bytes.store(3, Ordering::Release);
        drop(tx);
        writer_body(shared, &rx, &mut active, &opts, dir.path(), &shared.vfs);
        assert!(
            matches!(closed.blocking_recv().unwrap(),Err(WalError::Poisoned(reason)) if reason.contains("write_at"))
        );
        for r in replies {
            assert!(matches!(
                r.blocking_recv().unwrap(),
                Err(WalError::Poisoned(_))
            ));
        }
        assert_eq!(shared.admission.available_permits(), permits);
        assert_eq!(shared.queued_bytes.load(Ordering::Acquire), 0);
    }
    // Observe the optional read-only preflight separately from read-write recovery.
    struct ProbeFile {
        inner: Arc<dyn VfsFile>,
        reads: Arc<AtomicU64>,
    }
    impl VfsFile for ProbeFile {
        fn read_at(&self, offset: u64, buf: &mut [u8]) -> std::io::Result<usize> {
            self.reads.fetch_add(1, Ordering::Relaxed);
            self.inner.read_at(offset, buf)
        }
        fn write_at(&self, offset: u64, buf: &[u8]) -> std::io::Result<()> {
            assert!(!buf.is_empty(), "empty writer batch");
            self.inner.write_at(offset, buf)
        }
        fn len(&self) -> std::io::Result<u64> {
            self.inner.len()
        }
        fn set_len(&self, len: u64) -> std::io::Result<()> {
            self.inner.set_len(len)
        }
        fn sync_data(&self) -> std::io::Result<()> {
            self.inner.sync_data()
        }
    }
    #[derive(Default)]
    struct ProbeFs(Arc<AtomicU64>);
    impl Vfs for ProbeFs {
        fn open(&self, p: &Path, m: OpenMode) -> std::io::Result<Arc<dyn VfsFile>> {
            if matches!(m, OpenMode::Read) && p.extension().is_some_and(|ext| ext == "wal") {
                Ok(Arc::new(ProbeFile {
                    inner: StdVfs.open(p, m)?,
                    reads: self.0.clone(),
                }))
            } else {
                StdVfs.open(p, m)
            }
        }
        fn create(&self, p: &Path) -> std::io::Result<Arc<dyn VfsFile>> {
            Ok(Arc::new(ProbeFile {
                inner: StdVfs.create(p)?,
                reads: Default::default(),
            }))
        }
        fn rename(&self, a: &Path, b: &Path) -> std::io::Result<()> {
            StdVfs.rename(a, b)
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
            StdVfs.sync_dir(d)
        }
        fn lock_exclusive(&self, p: &Path) -> std::io::Result<Box<dyn crate::vfs::LockGuard>> {
            StdVfs.lock_exclusive(p)
        }
    }

    #[test]
    fn preflight_reads_only_when_the_tail_could_exceed_the_remaining_lsns() {
        use crate::wal::frame::FRAME_HEADER_LEN;
        for overflow in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let fs = Arc::new(ProbeFs::default());
            let (wal, _) =
                Wal::open(fs.clone(), dir.path(), options(), 1, &mut |_, _, _| Ok(())).unwrap();
            let loc = wal.append_blocking(vec![1], None).unwrap();
            if overflow {
                // Two frames occupy exactly three headers' worth of bytes.
                wal.append_blocking(vec![2; FRAME_HEADER_LEN - 1], None)
                    .unwrap();
            }
            wal.close().unwrap();
            fs.0.store(0, Ordering::Relaxed);
            let mut opts = options();
            opts.lsn_limit = Some(loc.lsn + 1);
            let result = Wal::open(fs.clone(), dir.path(), opts, 1, &mut |_, _, _| Ok(()));
            if overflow {
                assert!(matches!(result, Err(WalError::InvalidRecords(_))));
                assert!(fs.0.load(Ordering::Relaxed) > 0);
            } else {
                let (wal, _) = result.unwrap();
                assert_eq!(fs.0.load(Ordering::Relaxed), 0);
                wal.close().unwrap();
            }
        }
    }

    #[test]
    fn closing_an_idle_writer_never_issues_an_empty_write() {
        let dir = tempfile::tempdir().unwrap();
        let (wal, _) = Wal::open(
            Arc::new(ProbeFs::default()),
            dir.path(),
            options(),
            1,
            &mut |_, _, _| Ok(()),
        )
        .unwrap();
        wal.close().unwrap();
    }
    thread_local! {
        pub(super) static BEFORE_CLEAR: std::cell::Cell<Option<Box<dyn FnOnce()>>> = const { std::cell::Cell::new(None) };
    }

    #[test]
    fn an_append_racing_the_empty_queue_check_retains_a_stall_timestamp() {
        let dir = tempfile::tempdir().unwrap();
        let mut opts = options();
        opts.sync_mode = SyncMode::Durable;
        let (mut wal, _) = open(dir.path(), opts.clone()).unwrap();
        wal.close_internal().unwrap();
        let shared = &wal.shared;
        *shared.health.write().unwrap() = InternalHealth::Running;
        let mut active = ActiveSegment {
            first_lsn: 1,
            write_pos: SEGMENT_HEADER_LEN,
            file: shared.segments.read().unwrap()[&1].file.clone(),
        };
        let (tx, rx) = mpsc::channel();
        let append = |hook: Option<CommitHook>| {
            let (reply, recv) = oneshot::channel();
            (
                Request::Append {
                    event: false,
                    payload: vec![1],
                    hook,
                    reply: Reply(Some(reply)),
                    enqueued_at_ms: 11,
                    _permit: shared.admission.clone().try_acquire_many_owned(1).unwrap(),
                },
                recv,
            )
        };
        shared.queued_bytes.store(1, Ordering::Release);
        shared.oldest_enqueued_ms.store(11, Ordering::Release);
        let observer = shared.clone();
        let (second, second_reply) = append(Some(Box::new(move |_| {
            assert_ne!(observer.oldest_enqueued_ms.load(Ordering::Acquire), 0);
        })));
        let producer = shared.clone();
        let (reply, closed) = oneshot::channel();
        // Stage the next requests after batch collection. The producer's byte
        // count becomes visible at the interleaving point below. Keeping the
        // sender out of the probe also makes a skipped probe observable.
        let enqueue = tx.clone();
        let (first, first_reply) = append(Some(Box::new(move |_| {
            enqueue.send(second).unwrap();
            enqueue.send(Request::Close { reply }).unwrap();
        })));
        tx.send(first).unwrap();
        drop(tx);
        BEFORE_CLEAR.set(Some(Box::new(move || {
            // The writer observed zero bytes, while the old timestamp
            // still prevents the producer from installing its own.
            assert_eq!(producer.queued_bytes.fetch_add(1, Ordering::AcqRel), 0);
            assert_eq!(
                producer.oldest_enqueued_ms.compare_exchange(
                    0,
                    12,
                    Ordering::AcqRel,
                    Ordering::Relaxed
                ),
                Err(11)
            );
        })));
        writer_body(shared, &rx, &mut active, &opts, dir.path(), &shared.vfs);
        assert!(BEFORE_CLEAR.take().is_none(), "queue probe was skipped");
        assert_eq!(first_reply.blocking_recv().unwrap().unwrap().lsn, 1);
        assert_eq!(second_reply.blocking_recv().unwrap().unwrap().lsn, 2);
        closed.blocking_recv().unwrap().unwrap();
        assert_eq!(shared.queued_bytes.load(Ordering::Acquire), 0);
        assert_eq!(shared.oldest_enqueued_ms.load(Ordering::Acquire), 0);
    }
}
