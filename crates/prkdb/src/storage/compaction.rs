//! Compaction of the single write-ahead log (Task 2.15, spec 2d): rewrite sealed segments
//! keeping only live records, make each rewrite durable, then drop segments that hold
//! nothing.
//!
//! [`WalStorageAdapter::compact`](super::WalStorageAdapter::compact) is the entry point;
//! this module holds the run itself.
//!
//! # What is live
//!
//! A `Put` op is live iff the index still points at its frame (`index[key].lsn ==
//! frame.lsn`); of several puts of one key in one frame only the last is kept, since
//! replay applies them in order. A `Delete` op is kept while it is within the tombstone
//! retention (`CompactionConfig::tombstone_retention_lsns`: its LSN is within that many
//! LSNs of the log's end when the run starts) and dropped after that. Keeping a delete is
//! always safe. Dropping one is safe because every older put of its key is already dead,
//! and compaction runs as a prefix, oldest segment first (next section), so those puts
//! were rewritten away, durably, before the delete is dropped, and no replay can resurrect
//! them. A frame with no op left becomes an `Elided` frame (17-byte header, empty payload,
//! same LSN), so every segment keeps contiguous LSNs and recovery's continuity check is
//! unchanged. A frame that keeps every op is copied byte for byte; one that loses some is
//! re-encoded with the log's compression settings. Either way it keeps its LSN.
//!
//! Trade-off: an elided record still costs its 17-byte header until every frame of its
//! segment is elided and the segment is removed from the front of the log.
//!
//! # A run
//!
//! One run at a time. A run takes the sealed segments (never the active one) and walks
//! them oldest first, always from the oldest: the prefix rule above is what makes dropping
//! a delete safe, so it is not an optimisation to relax.
//!
//! First, the leading segments with nothing live are released without a rewrite (STO-34):
//! the dry pass below stops at the first segment that keeps an op; the log sync, the floor
//! and the checkpoints are handled for the segments before it exactly as in steps 2 to 4;
//! [`Wal::record_release`] makes a record of the range durable; then
//! `LOG_STATE.log_start` moves past them ([`Wal::set_log_start`]) and they are removed
//! ([`Wal::finish_release`]). A long run goes in parts of [`RELEASE_RECORD_BYTES`], oldest
//! first, so no crash can keep a dropped delete's older put. This is durable before anything after it is
//! renamed.
//!
//! The rest is rewritten in batches of up to [`BATCH_SEGMENTS`] rewritten segments or
//! [`BATCH_BYTES`] of rewrite output:
//!
//! 1. Per segment, oldest first: liveness against the live index (a dry pass; a segment
//!    with nothing to drop is left alone and counts as done), then
//!    `{first:020}.wal.compact` is written (a segment header, then every frame, live or
//!    elided) and `sync_data`ed. Liveness only shrinks between the passes.
//! 2. **One log sync for the batch, only if needed.** In `SyncMode::Fast` the index
//!    publishes a frame once it is written, before it is synced, so an op can look dead
//!    because a newer, still unsynced write superseded it; dropping the old op and then
//!    losing power would lose both. A put dropped because its key now points elsewhere was
//!    superseded by exactly that newer put (`index[key].lsn`); a put whose key is gone was
//!    superseded by a delete whose LSN is unknown, bounded by the log's end after the
//!    pass. The log is synced only if the highest such LSN is not yet durable. (In Durable
//!    mode the index only publishes synced frames, so no sync is ever needed.)
//! 3. **Raise the change-stream floor** (`LOG_STATE.deletes_compacted_through`, made
//!    durable) to the highest LSN of a `Delete` the batch drops, before anything is
//!    renamed. A change-stream cursor below it gets [`StorageError::CompactedCursor`]
//!    instead of a stream missing that delete.
//! 4. Before the first rename of the run: **delete every index checkpoint** and sync
//!    `checkpoints/`. A rewrite keeps the segment's first LSN and therefore its file name,
//!    so a checkpoint taken before it would still pass recovery's check against the log
//!    (`checkpoint::validate_against_log`) with stale offsets. Deleting them before any
//!    rewritten segment is visible means a crash anywhere in the run leaves no
//!    checkpoint, which is a full replay, never a stale one.
//! 5. Per segment, oldest first, [`Wal::replace_segment`]: rename over `{first:020}.wal`,
//!    `sync_dir`, swap the read handle, and move the index entries of the segment's live
//!    puts to their new offsets with a compare-and-set (only an entry whose LSN is still
//!    the frame's moves; a key overwritten meanwhile keeps its newer location).
//!
//! A leading segment whose last live op died between the two passes is entirely elided by
//! its rewrite, and is then released in the same way, without a record. `Wal::open` removes
//! whichever released segments a crash left. Finally,
//! if anything changed, a fresh checkpoint is written from the post-swap index. Never the
//! other way round: a fresh checkpoint written before the old ones are gone would leave a
//! loadable stale one in the window.
//!
//! A crash at any point leaves each segment either old or rewritten (rename is atomic, and
//! a rewrite is synced before it is renamed), rewritten segments always a prefix of the
//! sealed ones, the floor at or above every dropped delete, and no checkpoint that
//! predates a rewrite: recovery rebuilds exactly the pre-compaction state.
//!
//! A run polls its stop condition (the background task's: the last handle to the adapter
//! dropped) on every frame, between the syncs of steps 2 to 4, before every rename, before
//! the log start moves and before the fresh checkpoint. It keeps the segments it has
//! already renamed, deletes the rewrites and the release record it has not used, and
//! returns, so a closing adapter waits only for the step in progress. Once the log start has moved it finishes the release: one unlink per
//! segment and one directory sync.
//!
//! # What change-stream consumers see
//!
//! `get_changes_since` reads what is on disk. Surviving ops keep their LSNs (versions),
//! so cursors stay valid and LSNs are never reused; ops removed by compaction are gone.
//!
//! The change-stream floor ([`Wal::deletes_compacted_through`]) is the highest LSN of a
//! dropped `Delete`, not of every changed frame: a consumer that applies the stream after
//! cursor `c` on top of its state at `c` converges on the current state unless it missed
//! a dropped delete. A dropped put `p > c` was superseded; follow its key's later writes to
//! the last one: either it survives (the consumer sees it, after `p`) or it is a delete
//! `d > p > c`, which is either kept (seen) or dropped (and then `floor >= d > c`). So:
//!
//! - a cursor at or above the floor gets a stream that converges (it may lack intermediate
//!   overwrites, never a final value or a delete);
//! - a cursor below it, other than 0, gets [`StorageError::CompactedCursor`]: the consumer
//!   must clear its state or load a snapshot, and resume at or above the floor;
//! - cursor 0 means "rebuild from an empty state": replaying the compacted stream onto
//!   nothing yields the current state exactly, so it is always served.
//!
//! `CompactionConfig::tombstone_retention_lsns` keeps recent deletes, so a consumer less
//! than that many LSNs behind never sees the error. Other streams built on the log
//! (outbox, events; Tasks 2.19-2.20) keep their own floors if they offer cursors.

use super::checkpoint;
use super::key_hash::ByteKeyState;
use papaya::HashMap as LockFreeHashMap;
use prkdb_core::vfs::{Vfs, VfsFile};
use prkdb_core::wal::batch::{Batch, BatchOp};
use prkdb_core::wal::frame::{encode_frame, FrameKind, FRAME_HEADER_LEN};
use prkdb_core::wal::segment::{write_segment_header, SEGMENT_HEADER_LEN};
use prkdb_core::wal::{CompressionConfig, Lsn, RecordLoc, SealedSegment, Wal, WalError};
use prkdb_types::error::StorageError;
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};
use tracing::{info, warn};

/// What one compaction run did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CompactionReport {
    /// Sealed segments replaced by a rewrite.
    pub segments_rewritten: usize,
    /// Segments with nothing live removed from the front of the log. A dead segment is
    /// removed as it is, so it does not count as rewritten.
    pub segments_removed: usize,
    /// Bytes of the sealed segments the run considered, before it.
    pub bytes_before: u64,
    /// Bytes of the same segments after it (0 for a removed one).
    pub bytes_after: u64,
    /// Log syncs the run asked the WAL writer for (at most one per batch).
    pub log_syncs: usize,
    /// The longest index update after a segment swap (moving the segment's live keys to
    /// their new offsets). It runs outside the WAL's segment table lock, so writers and
    /// segment rolls never wait for it; readers of a key it has not moved yet read the
    /// replaced file.
    pub longest_index_update: Duration,
    /// Whether the run stopped early because the adapter was closing.
    pub stopped_early: bool,
}

/// A point in a compaction run, handed to the test hook of
/// [`WalStorageAdapter::compact_with_hook`](super::WalStorageAdapter::compact_with_hook)
/// right after the step completes. Each is a distinct on-disk state a crash can leave.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompactionStep {
    /// `{segment:020}.wal.compact` is written and synced; nothing visible has changed.
    CompactFileWritten { segment: Lsn },
    /// The batch's log sync is done (or was not needed): every write that superseded an
    /// op the batch drops is durable.
    LogSynced,
    /// `LOG_STATE.deletes_compacted_through` covers every delete the batch drops.
    FloorRaised { floor: Lsn },
    /// Every index checkpoint is deleted and `checkpoints/` synced (once per run, before
    /// the first rename).
    CheckpointsDeleted,
    /// The rewrite is renamed over `{segment:020}.wal`, the directory synced, the read
    /// handle swapped and the index moved to the new offsets.
    SegmentReplaced { segment: Lsn },
    /// The record that the dead leading segments are released is durable. They are not
    /// released yet.
    ReleaseRecorded { log_start: Lsn },
    /// `LOG_STATE.log_start` is moved past the dead leading segments, which still exist.
    LogStartRaised { log_start: Lsn },
    /// Those segments are removed and the directory synced.
    SegmentsRemoved,
    /// Every segment is done; the fresh checkpoint is next.
    SegmentsDone,
    /// The fresh checkpoint is written; the run is complete.
    CheckpointWritten,
}

/// The test hook: called after each step; an `Err` aborts the run there (the step itself
/// has already happened).
pub(crate) type StepHook<'a> = dyn FnMut(CompactionStep) -> Result<(), String> + 'a;

/// Every live key and the location of the frame holding its latest put.
pub(crate) type Index = LockFreeHashMap<Vec<u8>, RecordLoc, ByteKeyState>;

/// What a run needs from the adapter.
pub(crate) struct Ctx<'a> {
    pub wal: &'a Wal,
    pub index: &'a Index,
    pub outbox: &'a LockFreeHashMap<String, RecordLoc>,
    pub vfs: &'a dyn Vfs,
    pub log_dir: &'a Path,
    pub compression: &'a CompressionConfig,
    /// Deletes within this many LSNs of the log's end are kept.
    pub tombstone_retention_lsns: u64,
    /// Upper bound on the bytes a run reads and writes per second; `None` = unlimited.
    pub max_bytes_per_sec: Option<u64>,
    /// Dead segments are released in parts whose record is at most this long
    /// ([`RELEASE_RECORD_BYTES`]).
    pub release_record_bytes: u64,
    /// Polled on every frame; `true` ends the run early.
    pub stop: &'a dyn Fn() -> bool,
}

/// Suffix of a rewrite before it is renamed into place. `Wal::open` ignores such files
/// (they do not parse as segment names); a run removes leftovers before it starts.
const COMPACT_SUFFIX: &str = ".compact";

/// Rewrites are written in chunks of about this many bytes, so a 1 GiB segment is never
/// held in memory.
const WRITE_CHUNK: usize = 1 << 20;

/// A batch (one log sync) holds at most this many rewritten segments. A stopped run has to
/// unlink the ones it has not renamed while the closing adapter waits, and on a busy file
/// system each unlink can take tens of milliseconds, so this is small. It only matters for
/// segments under 32 MiB: larger ones reach the next limit first.
pub const BATCH_SEGMENTS: usize = 8;
/// ...or this many bytes of rewrites waiting to be renamed (the extra disk space a run
/// needs at most, beyond one segment).
pub const BATCH_BYTES: u64 = 256 << 20;

/// The most a release record may hold, unless a single segment needs more: about a million
/// LSNs. It bounds the space a release needs before it frees any, and the write a closing
/// adapter may have to wait for.
pub(crate) const RELEASE_RECORD_BYTES: u64 = 16 << 20;

/// The marker error a stopped pass returns; never escapes this module.
const STOPPED: &str = "compaction stopped: the adapter is closing";

fn compact_path(wal: &Wal, first_lsn: Lsn) -> PathBuf {
    let mut name = wal.segment_path(first_lsn).into_os_string();
    name.push(COMPACT_SUFFIX);
    PathBuf::from(name)
}

fn is_stop(e: &WalError) -> bool {
    matches!(e, WalError::CompactionRefused(why) if why == STOPPED)
}

fn wal_storage_err(e: WalError) -> StorageError {
    match e {
        e @ (WalError::CorruptSegment { .. }
        | WalError::ReplayFailed { .. }
        | WalError::UnsupportedFormat { .. }) => StorageError::Corruption(e.to_string()),
        e => StorageError::Internal(format!("compaction: {e}")),
    }
}

fn io_err(path: &Path, e: std::io::Error) -> StorageError {
    StorageError::Internal(format!("compaction: {}: {e}", path.display()))
}

/// Paces a run to `max_bytes_per_sec`.
struct Throttle {
    started: Instant,
    bytes: u64,
    rate: Option<u64>,
}

impl Throttle {
    fn new(rate: Option<u64>) -> Self {
        Throttle {
            started: Instant::now(),
            bytes: 0,
            rate: rate.filter(|r| *r > 0),
        }
    }

    fn below_sleep_threshold(ahead: Duration) -> bool {
        ahead < Duration::from_millis(2)
    }

    /// Accounts for `bytes` and sleeps while the run is ahead of its rate, in slices of
    /// at most 10 ms so that a stop request is noticed promptly.
    fn charge(&mut self, bytes: u64, stop: &dyn Fn() -> bool) -> Result<(), WalError> {
        let Some(rate) = self.rate else { return Ok(()) };
        self.bytes += bytes;
        let due = Duration::from_secs_f64(self.bytes as f64 / rate as f64);
        loop {
            let ahead = due.saturating_sub(self.started.elapsed());
            if Self::below_sleep_threshold(ahead) {
                return Ok(());
            }
            if stop() {
                // Do not resume decoding or writing a discarded frame on shutdown.
                return Err(WalError::CompactionRefused(STOPPED.to_string()));
            }
            std::thread::sleep(ahead.min(Duration::from_millis(10)));
        }
    }
}

/// Scratch bytes already queued for rename. The last segment may cross
/// the limit, but another segment may only start strictly below it.
#[derive(Default)]
struct RewriteBudget {
    queued: u64,
}

impl RewriteBudget {
    fn has_room(&self) -> bool {
        self.queued < BATCH_BYTES
    }

    fn record(&mut self, bytes: u64) {
        self.queued += bytes;
    }
}

/// An index entry to move when the segment's rewrite is swapped in.
enum Target {
    Key(Vec<u8>),
    Outbox(String),
}

struct Relocation {
    target: Target,
    lsn: Lsn,
    to: RecordLoc,
}

/// Liveness for one segment, and the rewrite it implies.
struct Plan {
    /// Whether the rewrite differs from the current file at all.
    changed: bool,
    /// Every frame of the rewrite is `Elided`.
    all_elided: bool,
    /// Length of the rewrite in bytes.
    new_len: u64,
    relocations: Vec<Relocation>,
    /// The log must be durable to this LSN before the rewrite is renamed (0 = nothing).
    durable_needed: Lsn,
    /// Highest LSN of a `Delete` the rewrite drops (0 = none).
    max_dropped_delete: Lsn,
}

/// Where a rewrite goes while it is being computed: nowhere (a dry pass), or a file.
struct Sink<'f> {
    file: Option<&'f dyn VfsFile>,
    path: &'f Path,
    buf: Vec<u8>,
    /// File offset of `buf[0]`.
    flushed: u64,
}

impl Sink<'_> {
    fn offset(&self) -> u64 {
        self.flushed + self.buf.len() as u64
    }

    fn frame(&mut self, lsn: Lsn, kind: FrameKind, payload: &[u8]) -> Result<(), WalError> {
        if self.file.is_some() {
            encode_frame(&mut self.buf, lsn, kind, payload);
            if self.buf.len() >= WRITE_CHUNK {
                self.flush()?;
            }
        } else {
            self.flushed += (FRAME_HEADER_LEN + payload.len()) as u64;
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<(), WalError> {
        if let Some(file) = self.file {
            if !self.buf.is_empty() {
                file.write_at(self.flushed, &self.buf).map_err(|e| {
                    WalError::Io(std::io::Error::new(
                        e.kind(),
                        format!("{}: {e}", self.path.display()),
                    ))
                })?;
                self.flushed += self.buf.len() as u64;
                self.buf.clear();
            }
        }
        Ok(())
    }
}

/// Computes liveness for `seg` against the index and, when `out` is set, writes the
/// rewrite into it (header included; the caller syncs it). `horizon`: deletes at or above
/// this LSN are kept.
fn plan_segment(
    ctx: &Ctx<'_>,
    seg: &SealedSegment,
    out: Option<(&dyn VfsFile, &Path)>,
    horizon: Lsn,
    throttle: &mut Throttle,
) -> Result<Plan, WalError> {
    if let Some((file, _)) = out {
        write_segment_header(file, seg.first_lsn)?;
    }
    let mut sink = Sink {
        file: out.map(|(f, _)| f),
        path: out.map_or(ctx.log_dir, |(_, p)| p),
        buf: Vec::new(),
        flushed: SEGMENT_HEADER_LEN,
    };
    let mut changed = false;
    let mut all_elided = true;
    let mut relocations = Vec::new();
    let mut durable_needed: Lsn = 0;
    let mut superseded_by_delete = false;
    let mut max_dropped_delete: Lsn = 0;
    let index = ctx.index.pin();
    let outbox = ctx.outbox.pin();

    ctx.wal
        .scan_sealed(seg.first_lsn, &mut |loc, kind, payload| {
            if (ctx.stop)() {
                return Err(WalError::CompactionRefused(STOPPED.to_string()));
            }
            throttle.charge((FRAME_HEADER_LEN + payload.len()) as u64, ctx.stop)?;
            if kind == FrameKind::Elided {
                return sink.frame(loc.lsn, FrameKind::Elided, &[]);
            }
            let ops = Batch::decode(payload)?.ops;
            // Walking backwards: the first put of a key seen is the frame's last one for it,
            // the only one replay leaves in effect. A delete marks its key seen (an earlier
            // put of that key in the frame is superseded inside the frame, durably).
            let mut seen: HashSet<&[u8]> = HashSet::new();
            let mut seen_ids = HashSet::new();
            let mut keep = vec![false; ops.len()];
            for (i, op) in ops.iter().enumerate().rev() {
                match op {
                    BatchOp::Put { key, .. } => {
                        if !seen.insert(key.as_slice()) {
                            continue;
                        }
                        match index.get(key) {
                            Some(at) if at.lsn == loc.lsn => keep[i] = true,
                            // Superseded by exactly this later put.
                            Some(at) => durable_needed = durable_needed.max(at.lsn),
                            // Superseded by a delete whose LSN is not known here.
                            None => superseded_by_delete = true,
                        }
                    }
                    BatchOp::Event { .. } | BatchOp::OutboxPut { .. } => {
                        let id = match op {
                            BatchOp::Event { idx, stream, .. } => {
                                super::wal_adapter::event_id(loc.lsn, *idx, stream)?
                            }
                            BatchOp::OutboxPut { id, .. } => id.clone(),
                            _ => unreachable!(),
                        };
                        if !seen_ids.insert(id.clone()) {
                            continue;
                        }
                        match outbox.get(&id) {
                            Some(at) if at.lsn == loc.lsn => keep[i] = true,
                            Some(at) => durable_needed = durable_needed.max(at.lsn),
                            None => superseded_by_delete = true,
                        }
                    }
                    BatchOp::OutboxRemove { id } => {
                        seen_ids.insert(id.clone());
                        // Outbox tombstones do not advance the key change-feed floor.
                        keep[i] = loc.lsn >= horizon;
                    }
                    BatchOp::Delete { key } => {
                        seen.insert(key.as_slice());
                        keep[i] = loc.lsn >= horizon;
                        if !keep[i] {
                            max_dropped_delete = max_dropped_delete.max(loc.lsn);
                        }
                    }
                }
            }
            let kept = keep.iter().filter(|k| **k).count();
            if kept == 0 {
                changed = true;
                return sink.frame(loc.lsn, FrameKind::Elided, &[]);
            }
            all_elided = false;
            let offset = sink.offset();
            let rewritten;
            let new_payload: &[u8] = if kept == ops.len() {
                payload
            } else {
                changed = true;
                let live: Vec<BatchOp> = ops
                    .iter()
                    .zip(&keep)
                    .filter(|(_, k)| **k)
                    .map(|(op, _)| op.clone())
                    .collect();
                rewritten = Batch { ops: live }.encode(ctx.compression)?;
                &rewritten
            };
            let to = RecordLoc {
                lsn: loc.lsn,
                segment: seg.first_lsn,
                offset,
                payload_len: new_payload.len() as u32,
            };
            for (op, k) in ops.iter().zip(&keep) {
                if !*k {
                    continue;
                }
                let target = match op {
                    BatchOp::Put { key, .. } => Target::Key(key.clone()),
                    BatchOp::Event { stream, idx, .. } => {
                        Target::Outbox(super::wal_adapter::event_id(loc.lsn, *idx, stream)?)
                    }
                    BatchOp::OutboxPut { id, .. } => Target::Outbox(id.clone()),
                    _ => continue,
                };
                relocations.push(Relocation {
                    target,
                    lsn: loc.lsn,
                    to,
                });
            }
            if sink.file.is_some() {
                throttle.charge((FRAME_HEADER_LEN + new_payload.len()) as u64, ctx.stop)?;
            }
            sink.frame(loc.lsn, FrameKind::Batch, new_payload)
        })?;
    sink.flush()?;
    if superseded_by_delete {
        // The delete was published before this load: a hook runs only after `next_lsn`
        // covers its frame.
        durable_needed = durable_needed.max(ctx.wal.next_lsn().saturating_sub(1));
    }
    Ok(Plan {
        changed,
        all_elided,
        new_len: sink.offset(),
        relocations,
        durable_needed,
        max_dropped_delete,
    })
}

/// Removes leftover `*.wal.compact` files from an interrupted run.
fn remove_stale_rewrites(ctx: &Ctx<'_>) -> Result<(), StorageError> {
    let listed = ctx
        .vfs
        .read_dir(ctx.log_dir)
        .map_err(|e| io_err(ctx.log_dir, e))?;
    let mut removed = false;
    for path in listed {
        let stale = path
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| n.ends_with(".wal.compact"));
        if stale {
            ctx.vfs.remove(&path).map_err(|e| io_err(&path, e))?;
            removed = true;
        }
    }
    if removed {
        ctx.vfs
            .sync_dir(ctx.log_dir)
            .map_err(|e| io_err(ctx.log_dir, e))?;
    }
    Ok(())
}

/// The deletes a run started now would keep: those at or above this LSN.
fn tombstone_horizon(ctx: &Ctx<'_>) -> Lsn {
    ctx.wal
        .next_lsn()
        .saturating_sub(ctx.tombstone_retention_lsns)
}

/// Bytes a compaction could reclaim now: `(sealed bytes, reclaimable bytes)`. A dry pass
/// over every sealed segment (reads only), for the background trigger's dead ratio.
pub(crate) fn reclaimable(ctx: &Ctx<'_>) -> Result<(u64, u64), StorageError> {
    let sealed = ctx.wal.sealed_segments().map_err(wal_storage_err)?;
    let horizon = tombstone_horizon(ctx);
    let mut throttle = Throttle::new(ctx.max_bytes_per_sec);
    let mut total = 0u64;
    let mut reclaimable = 0u64;
    let mut leading = true;
    for seg in &sealed {
        total += seg.len;
        let plan = match plan_segment(ctx, seg, None, horizon, &mut throttle) {
            Ok(plan) => plan,
            Err(e) if is_stop(&e) => return Ok((total, 0)),
            Err(e) => return Err(wal_storage_err(e)),
        };
        leading &= plan.all_elided;
        reclaimable += if leading {
            seg.len
        } else {
            seg.len.saturating_sub(plan.new_len)
        };
    }
    Ok((total, reclaimable))
}

/// Deletes every checkpoint (and temp file) and syncs `checkpoints/`. Unlike the cleanup
/// after a checkpoint write, failures are errors: the run must not rename a rewrite while
/// a checkpoint that predates it can still be loaded.
fn delete_checkpoints(ctx: &Ctx<'_>) -> Result<(), StorageError> {
    let dir = checkpoint::checkpoint_dir(ctx.log_dir);
    if !ctx.vfs.exists(&dir).map_err(|e| io_err(&dir, e))? {
        return Ok(());
    }
    let listed = ctx.vfs.read_dir(&dir).map_err(|e| io_err(&dir, e))?;
    for path in &listed {
        ctx.vfs.remove(path).map_err(|e| io_err(path, e))?;
    }
    ctx.vfs.sync_dir(&dir).map_err(|e| io_err(&dir, e))
}

fn step(hook: &mut StepHook<'_>, at: CompactionStep) -> Result<(), StorageError> {
    hook(at).map_err(|why| {
        StorageError::Internal(format!(
            "compaction aborted by its test hook at {at:?}: {why}"
        ))
    })
}

/// Moves the index entries of a rewritten segment's live puts to their new offsets: only
/// an entry whose LSN is still the frame's (a key overwritten meanwhile keeps its newer
/// location).
fn relocate(ctx: &Ctx<'_>, relocations: Vec<Relocation>) {
    let keys = ctx.index.pin();
    let outbox = ctx.outbox.pin();
    for r in relocations {
        let update = |at: &RecordLoc| if at.lsn == r.lsn { r.to } else { *at };
        match r.target {
            Target::Key(key) => {
                keys.update(key, update);
            }
            Target::Outbox(id) => {
                outbox.update(id, update);
            }
        }
    }
}

/// What dropping the dead ops of some segments relies on.
#[derive(Debug, Clone, Copy, Default)]
struct Drops {
    /// The log must be durable to this LSN first (0 = nothing).
    durable_needed: Lsn,
    /// Highest LSN of a dropped `Delete` (0 = none).
    max_delete: Lsn,
}

impl Drops {
    fn and(self, plan: &Plan) -> Drops {
        Drops {
            durable_needed: self.durable_needed.max(plan.durable_needed),
            max_delete: self.max_delete.max(plan.max_dropped_delete),
        }
    }
}

/// Steps 2 to 4 of the module docs: everything that must be durable before ops disappear
/// from the log, whether by a rename or by moving the log start. `false` if the run was
/// told to stop: it does not start the next sync, and nothing may be dropped. What it has
/// done is safe to keep; the floor is only higher than it needs to be.
fn make_safe_to_drop(
    ctx: &Ctx<'_>,
    hook: &mut StepHook<'_>,
    drops: Drops,
    checkpoints_deleted: &mut bool,
    report: &mut CompactionReport,
) -> Result<bool, StorageError> {
    // 2. One log sync, only if something the drops rely on is not durable.
    let needed = drops.durable_needed;
    if ctx.wal.durable_lsn() < needed {
        let durable = ctx.wal.sync_blocking().map_err(wal_storage_err)?;
        report.log_syncs += 1;
        if durable < needed {
            return Err(StorageError::Internal(format!(
                "compaction: the log synced to LSN {durable}, short of LSN {needed} \
                 that the dropped ops rely on"
            )));
        }
    }
    step(hook, CompactionStep::LogSynced)?;
    if (ctx.stop)() {
        return Ok(false);
    }

    // 3. The change-stream floor covers every dropped delete.
    let floor = drops.max_delete;
    ctx.wal
        .raise_deletes_compacted_through(floor)
        .map_err(wal_storage_err)?;
    step(hook, CompactionStep::FloorRaised { floor })?;
    if (ctx.stop)() {
        return Ok(false);
    }

    // 4. No checkpoint may outlive the ops it points at.
    if !*checkpoints_deleted {
        delete_checkpoints(ctx)?;
        *checkpoints_deleted = true;
        step(hook, CompactionStep::CheckpointsDeleted)?;
    }
    Ok(!(ctx.stop)())
}

/// Rewrites written but not yet renamed into place. Whatever is left when it drops (a
/// stopped run, an error) is removed, best effort; the next run removes anything a crash
/// left.
struct Pending<'a> {
    vfs: &'a dyn Vfs,
    rewrites: Vec<(usize, Plan, PathBuf)>,
}

impl Drop for Pending<'_> {
    fn drop(&mut self) {
        for (_, _, path) in self.rewrites.drain(..) {
            if let Err(e) = self.vfs.remove(&path) {
                warn!(path = %path.display(), error = %e, "could not remove an unused compaction rewrite");
            }
        }
    }
}

/// How many of the `dead` segments (at least one) to release under one record of at most
/// `limit` bytes.
fn release_part(dead: &[SealedSegment], limit: u64) -> usize {
    let first = dead[0].first_lsn;
    let fits = |seg: &&SealedSegment| (seg.next_lsn - first) * FRAME_HEADER_LEN as u64 <= limit;
    dead.iter().take_while(fits).count().max(1)
}

/// The length of the record that releases `part`.
fn record_len(part: &[SealedSegment]) -> u64 {
    let lsns: u64 = part.iter().map(|seg| seg.next_lsn - seg.first_lsn).sum();
    SEGMENT_HEADER_LEN + lsns * FRAME_HEADER_LEN as u64
}

/// Moves the log start past `leading`, whose segments are fully elided or covered by a
/// release record, and removes them.
fn release(
    ctx: &Ctx<'_>,
    hook: &mut StepHook<'_>,
    leading: &[SealedSegment],
    lengths: &mut [u64],
    report: &mut CompactionReport,
) -> Result<(), StorageError> {
    let Some(last) = leading.last() else {
        return Ok(());
    };
    let log_start = last.next_lsn;
    ctx.wal.set_log_start(log_start).map_err(wal_storage_err)?;
    step(hook, CompactionStep::LogStartRaised { log_start })?;
    report.segments_removed += ctx.wal.finish_release().map_err(wal_storage_err)?;
    lengths[..leading.len()].fill(0);
    step(hook, CompactionStep::SegmentsRemoved)
}

/// One compaction run (see the module docs). The caller holds the adapter's compaction
/// lock and its checkpoint lock for the whole call. `write_checkpoint` writes a
/// checkpoint without taking that lock again.
pub(crate) fn run(
    ctx: &Ctx<'_>,
    hook: &mut StepHook<'_>,
    write_checkpoint: &dyn Fn() -> Result<(), StorageError>,
) -> Result<CompactionReport, StorageError> {
    if (ctx.stop)() {
        return Ok(CompactionReport {
            stopped_early: true,
            ..CompactionReport::default()
        });
    }
    // A release that an error interrupted keeps its record until it is finished, so this
    // comes before stale files are cleaned up.
    let finished = ctx.wal.finish_release().map_err(wal_storage_err)?;
    remove_stale_rewrites(ctx)?;
    let sealed = ctx.wal.sealed_segments().map_err(wal_storage_err)?;
    let horizon = tombstone_horizon(ctx);
    let mut throttle = Throttle::new(ctx.max_bytes_per_sec);
    let mut report = CompactionReport {
        segments_removed: finished,
        bytes_before: sealed.iter().map(|s| s.len).sum(),
        ..CompactionReport::default()
    };
    let mut lengths: Vec<u64> = sealed.iter().map(|s| s.len).collect();
    let mut elided = vec![false; sealed.len()];
    let mut checkpoints_deleted = false;
    let mut next = 0;

    let stopped = |mut report: CompactionReport, lengths: &[u64]| {
        info!("compaction stopped early: the adapter is closing");
        report.bytes_after = lengths.iter().sum();
        report.stopped_early = true;
        Ok(report)
    };

    // Release the leading segments with nothing live, as they are.
    let mut drops = Drops::default();
    let mut first_kept = None;
    let mut unrewritten = false;
    for (i, seg) in sealed.iter().enumerate() {
        let dry = match plan_segment(ctx, seg, None, horizon, &mut throttle) {
            Ok(plan) => plan,
            Err(e) if is_stop(&e) => return stopped(report, &lengths),
            Err(e) => return Err(wal_storage_err(e)),
        };
        if !dry.all_elided {
            first_kept = Some(dry);
            break;
        }
        elided[i] = true;
        unrewritten |= dry.changed;
        drops = drops.and(&dry);
        next = i + 1;
    }
    let dead = next;
    if (ctx.stop)() {
        return stopped(report, &lengths);
    }
    if unrewritten {
        if !make_safe_to_drop(ctx, hook, drops, &mut checkpoints_deleted, &mut report)? {
            return stopped(report, &lengths);
        }
        // Oldest part first, so a dropped delete never goes before an older put of its key.
        let mut from = 0;
        while from < dead {
            if (ctx.stop)() {
                return stopped(report, &lengths);
            }
            let to = from + release_part(&sealed[from..dead], ctx.release_record_bytes);
            let part = &sealed[from..to];
            // Pacing fails only when the run is told to stop.
            if throttle.charge(record_len(part), ctx.stop).is_err() {
                return stopped(report, &lengths);
            }
            let upto = ctx.wal.record_release(part).map_err(wal_storage_err)?;
            step(hook, CompactionStep::ReleaseRecorded { log_start: upto })?;
            if (ctx.stop)() {
                ctx.wal.discard_release(upto).map_err(wal_storage_err)?;
                return stopped(report, &lengths);
            }
            release(ctx, hook, &sealed[..to], &mut lengths, &mut report)?;
            from = to;
        }
    } else {
        release(ctx, hook, &sealed[..dead], &mut lengths, &mut report)?;
    }

    while next < sealed.len() {
        #[cfg(any(test, debug_assertions))]
        let batch_start = next;
        // 1. Plan and write a batch of rewrites.
        let mut pending = Pending {
            vfs: ctx.vfs,
            rewrites: Vec::new(),
        };
        let mut budget = RewriteBudget::default();
        while next < sealed.len() && pending.rewrites.len() < BATCH_SEGMENTS && budget.has_room() {
            let (i, seg) = (next, &sealed[next]);
            next += 1;
            #[cfg(any(test, debug_assertions))]
            assert!(next > i, "compaction segment scan made no progress");
            // The first of them was already planned, by the pass that found it live.
            let planned = match first_kept.take() {
                Some(plan) => Ok(plan),
                None => plan_segment(ctx, seg, None, horizon, &mut throttle),
            };
            let dry = match planned {
                Ok(plan) => plan,
                Err(e) if is_stop(&e) => return stopped(report, &lengths),
                Err(e) => return Err(wal_storage_err(e)),
            };
            if !dry.changed {
                elided[i] = dry.all_elided;
                continue;
            }
            if (ctx.stop)() {
                return stopped(report, &lengths);
            }
            let path = compact_path(ctx.wal, seg.first_lsn);
            let file = ctx.vfs.create(&path).map_err(|e| io_err(&path, e))?;
            let written = plan_segment(ctx, seg, Some((&*file, &path)), horizon, &mut throttle);
            // Registered before anything can fail, so the file is cleaned up either way.
            let plan = match written {
                Ok(plan) => plan,
                Err(e) => {
                    pending.rewrites.push((i, dry, path));
                    return if is_stop(&e) {
                        stopped(report, &lengths)
                    } else {
                        Err(wal_storage_err(e))
                    };
                }
            };
            budget.record(plan.new_len);
            pending.rewrites.push((i, plan, path.clone()));
            // Cancellation may arrive while the last frame is throttled or
            // written. Pending will unlink this unpublished scratch file.
            if (ctx.stop)() {
                drop(file);
                return stopped(report, &lengths);
            }
            let synced = file.sync_data();
            drop(file);
            synced.map_err(|e| io_err(&path, e))?;
            step(
                hook,
                CompactionStep::CompactFileWritten {
                    segment: seg.first_lsn,
                },
            )?;
        }
        // Even a dry pass with no rewrites must consume at least one segment.
        #[cfg(any(test, debug_assertions))]
        assert!(next > batch_start, "compaction batch made no progress");
        if pending.rewrites.is_empty() {
            continue;
        }
        if (ctx.stop)() {
            return stopped(report, &lengths);
        }

        // 2 to 4. Durable supersession, the change-stream floor, no stale checkpoint.
        let plans = pending.rewrites.iter().map(|(_, plan, _)| plan);
        let drops = plans.fold(Drops::default(), Drops::and);
        if !make_safe_to_drop(ctx, hook, drops, &mut checkpoints_deleted, &mut report)? {
            return stopped(report, &lengths);
        }

        // 5. Renames, oldest first.
        let rewrites = std::mem::take(&mut pending.rewrites);
        let mut rest = rewrites.into_iter();
        while let Some((i, plan, path)) = rest.next() {
            if (ctx.stop)() {
                // The renamed prefix stays (each rename is complete and durable); the
                // rest are deleted unrenamed when `pending` drops.
                pending.rewrites = std::iter::once((i, plan, path)).chain(rest).collect();
                return stopped(report, &lengths);
            }
            let seg = &sealed[i];
            let generation = ctx.wal.segment_generation(seg.first_lsn);
            if let Err(e) = ctx.wal.replace_segment(seg.first_lsn, &path) {
                if ctx.wal.segment_generation(seg.first_lsn) != generation {
                    // The rename succeeded but its directory sync failed. Keep the
                    // installed prefix readable and clean only the remaining rewrites.
                    pending.rewrites = rest.collect();
                    relocate(ctx, plan.relocations);
                    ctx.wal.release_replaced(seg.first_lsn);
                } else {
                    // No swap. This rewrite still owns its scratch path.
                    pending.rewrites = std::iter::once((i, plan, path)).chain(rest).collect();
                }
                return Err(wal_storage_err(e));
            }
            let start = Instant::now();
            relocate(ctx, plan.relocations);
            let held = start.elapsed();
            ctx.wal.release_replaced(seg.first_lsn);
            report.longest_index_update = report.longest_index_update.max(held);
            report.segments_rewritten += 1;
            lengths[i] = plan.new_len;
            elided[i] = plan.all_elided;
            if let Err(e) = step(
                hook,
                CompactionStep::SegmentReplaced {
                    segment: seg.first_lsn,
                },
            ) {
                pending.rewrites = rest.collect();
                return Err(e);
            }
        }
    }

    // Leading segments whose rewrite turned out to hold nothing live.
    let leading = elided.iter().take_while(|e| **e).count();
    if leading > dead && !(ctx.stop)() {
        release(ctx, hook, &sealed[..leading], &mut lengths, &mut report)?;
    }
    report.bytes_after = lengths.iter().sum();

    if report.segments_rewritten + report.segments_removed > 0 {
        step(hook, CompactionStep::SegmentsDone)?;
        if (ctx.stop)() {
            return stopped(report, &lengths);
        }
        // Only after the last swap and index update: the checkpoint reads the post-swap
        // index, so its locations are the rewritten ones.
        if let Err(e) = write_checkpoint() {
            // The compaction itself is complete and durable; without a checkpoint the next
            // open replays the whole log, which is correct, only slower.
            warn!(error = %e, "compaction finished but its fresh checkpoint was not written");
        } else {
            step(hook, CompactionStep::CheckpointWritten)?;
        }
    }
    info!(
        rewritten = report.segments_rewritten,
        removed = report.segments_removed,
        bytes_before = report.bytes_before,
        bytes_after = report.bytes_after,
        log_syncs = report.log_syncs,
        longest_index_update = ?report.longest_index_update,
        "WAL compaction run finished"
    );
    Ok(report)
}

#[cfg(test)]
mod rewrite_contract_tests {
    use super::*;
    use prkdb_core::vfs::StdVfs;
    use prkdb_core::wal::{WalConfig, WalOptions};

    #[test]
    fn rewrite_limits_and_throttle_account_for_each_chunk() {
        assert_eq!(WRITE_CHUNK, 1_048_576);
        assert_eq!(BATCH_BYTES, 268_435_456);
        let mut throttle = Throttle::new(Some(1));
        // Cancellation ends pacing immediately, but cannot erase work.
        for size in [23, 42] {
            let err = throttle.charge(size, &|| true).unwrap_err();
            assert!(is_stop(&err));
        }
        assert_eq!(throttle.bytes, 65);
    }

    #[test]
    fn rewrite_path_and_stop_marker_are_distinct_from_live_data_and_errors() {
        let dir = tempfile::tempdir().unwrap();
        let opts = WalOptions::from_config(&WalConfig::default());
        let (wal, _) = Wal::open(
            std::sync::Arc::new(StdVfs),
            dir.path(),
            opts,
            1,
            &mut |_, _, _| Ok(()),
        )
        .unwrap();
        let live = wal.segment_path(1);
        assert_eq!(compact_path(&wal, 1), live.with_extension("wal.compact"));
        wal.close().unwrap();
        assert!(is_stop(&WalError::CompactionRefused(STOPPED.into())));
        assert!(!is_stop(&WalError::CompactionRefused("busy".into())));
    }

    #[test]
    fn sink_flushes_at_the_chunk_boundary() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("scratch");
        let file = StdVfs.create(&path).unwrap();
        let mut sink = Sink {
            file: Some(&*file),
            path: &path,
            buf: Vec::new(),
            flushed: 0,
        };
        sink.frame(1, FrameKind::Batch, b"a").unwrap();
        assert_eq!(file.len().unwrap(), 0);
        let remaining = WRITE_CHUNK - sink.buf.len() - FRAME_HEADER_LEN;
        sink.frame(2, FrameKind::Batch, &vec![0; remaining])
            .unwrap();
        assert!(sink.buf.is_empty());
        assert_eq!(file.len().unwrap(), WRITE_CHUNK as u64);
    }

    #[tokio::test]
    async fn stop_during_throttle_does_not_write_a_discarded_frame() {
        let dir = tempfile::tempdir().unwrap();
        let (wal, _) = Wal::open(
            std::sync::Arc::new(StdVfs),
            dir.path(),
            WalOptions::from_config(&WalConfig::default()),
            1,
            &mut |_, _, _| Ok(()),
        )
        .unwrap();
        let compression = CompressionConfig::default();
        let batch = Batch {
            ops: vec![BatchOp::OutboxPut {
                id: "old".into(),
                payload: vec![1; 100],
            }],
        };
        wal.append(batch.encode(&compression).unwrap(), None)
            .await
            .unwrap();
        wal.roll().await.unwrap();
        let seg = wal.sealed_segments().unwrap().remove(0);
        let path = dir.path().join("scratch");
        let file = StdVfs.create(&path).unwrap();
        // The frame starts while the adapter is open. The first throttle
        // poll then observes shutdown, before any sleep or payload write.
        let started = std::cell::Cell::new(false);
        let ctx = Ctx {
            wal: &wal,
            index: &Index::default(),
            outbox: &LockFreeHashMap::new(),
            vfs: &StdVfs,
            log_dir: dir.path(),
            compression: &compression,
            tombstone_retention_lsns: 0,
            max_bytes_per_sec: Some(1),
            release_record_bytes: RELEASE_RECORD_BYTES,
            stop: &|| started.replace(true),
        };
        let result = plan_segment(
            &ctx,
            &seg,
            Some((&*file, &path)),
            0,
            &mut Throttle::new(ctx.max_bytes_per_sec),
        );
        assert_eq!(
            file.len().unwrap(),
            SEGMENT_HEADER_LEN,
            "wrote a cancelled frame"
        );
        assert!(matches!(result, Err(ref e) if is_stop(e)));
    }

    /// A long dead run is released in parts, so that one record stays small and a stop is
    /// noticed between them.
    #[test]
    fn dead_segments_are_released_in_parts_of_bounded_record_size() {
        let seg = |first_lsn, next_lsn| SealedSegment {
            first_lsn,
            next_lsn,
            len: 1,
        };
        let frames = |n: u64| n * FRAME_HEADER_LEN as u64;
        let dead = [seg(1, 11), seg(11, 21), seg(21, 31), seg(31, 100)];
        assert_eq!(release_part(&dead, frames(20)), 2);
        assert_eq!(release_part(&dead, frames(20) - 1), 1);
        assert_eq!(release_part(&dead, frames(99)), 4);
        // A segment is released whole, however many frames it has.
        assert_eq!(release_part(&dead[3..], frames(1)), 1);
        assert_eq!(RELEASE_RECORD_BYTES, 16_777_216);
        assert_eq!(record_len(&dead[1..3]), SEGMENT_HEADER_LEN + frames(20));
    }

    /// A stop during the first scan ends the run without an error, and a run counts the
    /// segments of a release that an earlier one left unfinished.
    #[tokio::test]
    async fn a_run_reports_a_stop_while_scanning_and_a_release_it_finished() {
        let dir = tempfile::tempdir().unwrap();
        let (wal, _) = Wal::open(
            std::sync::Arc::new(StdVfs),
            dir.path(),
            WalOptions::from_config(&WalConfig::default()),
            1,
            &mut |_, _, _| Ok(()),
        )
        .unwrap();
        let compression = CompressionConfig::default();
        for _ in 0..3 {
            let ops = vec![BatchOp::OutboxPut {
                id: "gone".into(),
                payload: vec![1; 10],
            }];
            let batch = Batch { ops }.encode(&compression).unwrap();
            wal.append(batch, None).await.unwrap();
            wal.roll().await.unwrap();
        }
        let polls = std::cell::Cell::new(0);
        let stop_at = std::cell::Cell::new(1);
        let ctx = Ctx {
            wal: &wal,
            index: &Index::default(),
            outbox: &LockFreeHashMap::new(),
            vfs: &StdVfs,
            log_dir: dir.path(),
            compression: &compression,
            tombstone_retention_lsns: 0,
            max_bytes_per_sec: None,
            release_record_bytes: RELEASE_RECORD_BYTES,
            stop: &|| polls.replace(polls.get() + 1) >= stop_at.get(),
        };
        let mut steps = 0;
        let mut hook = |_| {
            steps += 1;
            Ok(())
        };
        // Not told to stop at the start; told to at the first frame.
        let report = run(&ctx, &mut hook, &|| Ok(())).unwrap();
        assert!(report.stopped_early);
        assert_eq!(report.bytes_after, report.bytes_before);

        let sealed = wal.sealed_segments().unwrap();
        let upto = wal.record_release(&sealed[..2]).unwrap();
        wal.set_log_start(upto).unwrap();
        stop_at.set(usize::MAX);
        let report = run(&ctx, &mut hook, &|| Ok(())).unwrap();
        assert_eq!(report.segments_removed, 3, "two finished, one released");
        assert!(steps > 0);
    }

    #[tokio::test]
    async fn every_part_of_a_dead_run_is_released_oldest_first() {
        let dir = tempfile::tempdir().unwrap();
        let (wal, _) = Wal::open(
            std::sync::Arc::new(StdVfs),
            dir.path(),
            WalOptions::from_config(&WalConfig::default()),
            1,
            &mut |_, _, _| Ok(()),
        )
        .unwrap();
        let compression = CompressionConfig::default();
        let put = Batch {
            ops: vec![BatchOp::Put {
                key: b"k".to_vec(),
                value: vec![1; 10],
            }],
        }
        .encode(&compression)
        .unwrap();
        for _ in 0..5 {
            wal.append(put.clone(), None).await.unwrap();
            wal.append(put.clone(), None).await.unwrap();
            wal.roll().await.unwrap();
        }
        // Stops after `stop_after` parts.
        for (stop_after, starts) in [(1, vec![5]), (9, vec![9, 11])] {
            let stop = std::cell::Cell::new(false);
            let ctx = Ctx {
                wal: &wal,
                index: &Index::default(),
                outbox: &LockFreeHashMap::new(),
                vfs: &StdVfs,
                log_dir: dir.path(),
                compression: &compression,
                tombstone_retention_lsns: 0,
                max_bytes_per_sec: None,
                release_record_bytes: 4 * FRAME_HEADER_LEN as u64,
                stop: &|| stop.get(),
            };
            let mut seen = Vec::new();
            let report = run(
                &ctx,
                &mut |step| {
                    if let CompactionStep::LogStartRaised { log_start } = step {
                        seen.push(log_start);
                        stop.set(seen.len() == stop_after);
                    }
                    Ok(())
                },
                &|| Ok(()),
            )
            .unwrap();
            assert_eq!(seen, starts);
            assert_eq!(report.stopped_early, stop.get());
            assert_eq!(wal.log_state().log_start, *starts.last().unwrap());
            let left = wal.sealed_segments().unwrap();
            assert!(left.iter().all(|s| s.first_lsn >= *starts.last().unwrap()));
            let bytes: u64 = left.iter().map(|s| s.len).sum();
            assert_eq!(report.bytes_after, bytes);
        }
    }

    #[tokio::test]
    async fn outbox_rewrite_keeps_only_current_records_and_charges_exact_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let (wal, _) = Wal::open(
            std::sync::Arc::new(StdVfs),
            dir.path(),
            WalOptions::from_config(&WalConfig::default()),
            1,
            &mut |_, _, _| Ok(()),
        )
        .unwrap();
        let compression = CompressionConfig::default();
        let put = |id: &str| BatchOp::OutboxPut {
            id: id.to_owned(),
            payload: vec![7; 18],
        };
        let remove = || BatchOp::OutboxRemove {
            id: "removed".into(),
        };
        let encode = |ops| Batch { ops }.encode(&compression).unwrap();
        let original = encode(vec![put("old"), put("live"), remove()]);
        let first = wal.append(original.clone(), None).await.unwrap();
        wal.roll().await.unwrap();
        let newer = wal.append(encode(vec![put("old")]), None).await.unwrap();
        let outbox = LockFreeHashMap::new();
        outbox.pin().insert("live".into(), first);
        outbox.pin().insert("old".into(), newer);
        let checked = std::cell::Cell::new(false);
        let ctx = Ctx {
            wal: &wal,
            index: &Index::default(),
            outbox: &outbox,
            vfs: &StdVfs,
            log_dir: dir.path(),
            compression: &compression,
            tombstone_retention_lsns: 0,
            max_bytes_per_sec: None,
            release_record_bytes: RELEASE_RECORD_BYTES,
            // This segment contains one frame. At u64::MAX bytes per second
            // both charges round to zero. Only the frame's entry check may
            // poll for cancellation. Fail before a broken throttle can sleep.
            stop: &|| {
                assert!(
                    !checked.replace(true),
                    "unexpected pacing of a zero-delay rewrite"
                );
                false
            },
        };
        let seg = wal.sealed_segments().unwrap().remove(0);
        for (horizon, expected) in [
            (first.lsn, encode(vec![put("live"), remove()])),
            (newer.lsn, encode(vec![put("live")])),
        ] {
            let path = dir.path().join(format!("{horizon}.compact"));
            let file = StdVfs.create(&path).unwrap();
            checked.set(false);
            let mut throttle = Throttle::new(Some(u64::MAX));
            let plan =
                plan_segment(&ctx, &seg, Some((&*file, &path)), horizon, &mut throttle).unwrap();
            assert!(checked.get(), "missing frame cancellation check");
            assert!(plan.changed);
            assert_eq!(plan.durable_needed, newer.lsn);
            assert_eq!(plan.relocations.len(), 1);
            assert_eq!(
                throttle.bytes,
                (2 * FRAME_HEADER_LEN + original.len() + expected.len()) as u64
            );
            let mut bytes = Vec::new();
            encode_frame(&mut bytes, first.lsn, FrameKind::Batch, &expected);
            assert_eq!(
                &std::fs::read(path).unwrap()[SEGMENT_HEADER_LEN as usize..],
                bytes
            );
        }
        wal.close().unwrap();
    }

    #[test]
    fn throttle_skips_only_delays_shorter_than_two_milliseconds() {
        assert!(Throttle::below_sleep_threshold(Duration::ZERO));
        assert!(Throttle::below_sleep_threshold(Duration::from_micros(1999)));
        assert!(!Throttle::below_sleep_threshold(Duration::from_millis(2)));
        assert!(!Throttle::below_sleep_threshold(Duration::from_micros(
            2001
        )));
    }

    #[test]
    fn rewrite_budget_stops_at_the_exact_cumulative_limit() {
        let mut budget = RewriteBudget::default();
        assert!(budget.has_room());
        budget.record(100 * 1024 * 1024);
        budget.record(156 * 1024 * 1024 - 1);
        assert!(budget.has_room());
        budget.record(1);
        assert!(!budget.has_room());
        let mut oversized = RewriteBudget::default();
        oversized.record(BATCH_BYTES + 1);
        assert!(!oversized.has_room());
    }
}
