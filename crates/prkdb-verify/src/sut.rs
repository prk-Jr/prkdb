//! Drives the real embedded storage through its public API.

use crate::faultfs::{FaultFs, Tear};
use crate::model::{Key, Mode, Value};
use crate::ops::index_tag;
use prkdb::collection_handle::CollectionHandle;
use prkdb::indexed_storage::IndexedStorage;
use prkdb::outbox::{event_stream, OutboxRecord};
use prkdb::storage::config::StorageConfig;
use prkdb::storage::WalStorageAdapter;
use prkdb::PrkDb;
use prkdb_core::batch_config::BatchConfig;
use prkdb_core::vfs::Vfs;
use prkdb_core::wal::segment::parse_segment_file_name;
use prkdb_core::wal::{SyncMode, WalConfig};
use prkdb_macros::Collection;
use prkdb_types::error::StorageError;
use prkdb_types::replication::Change;
use prkdb_types::storage::{ChangeCursor, StorageAdapter};
use rand::SeedableRng;
use rand_chacha::ChaCha8Rng;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

/// Returned by `Sut` methods a SUT does not implement. The runner treats it as
/// a harness error (the profile asked for an op this SUT cannot do), never as
/// a finding. New `Sut` methods get default bodies returning this, so adding
/// an op never breaks existing implementations.
#[derive(Debug)]
pub struct Unsupported(pub &'static str);

impl std::fmt::Display for Unsupported {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "SUT does not support {}", self.0)
    }
}

impl std::error::Error for Unsupported {}

#[async_trait::async_trait]
pub trait Sut: Send {
    async fn put(&mut self, k: &Key, v: &Value) -> anyhow::Result<()>;
    async fn delete(&mut self, k: &Key) -> anyhow::Result<()>;
    async fn get(&mut self, k: &Key) -> anyhow::Result<Option<Value>>;
    async fn reopen(&mut self) -> anyhow::Result<()>;
    async fn crash(&mut self) -> anyhow::Result<()>;
    async fn checkpoint(&mut self) -> anyhow::Result<()>;
    /// Runs a WAL compaction to completion (Task 2.15).
    async fn compact(&mut self) -> anyhow::Result<()> {
        Err(Unsupported("compact").into())
    }
    /// Cuts power (everything not synced may be lost or torn per `tear`,
    /// with `fault_seed` driving the fault injector's choices), then reopens.
    /// Only SUTs on a simulated filesystem can do this.
    async fn power_loss(&mut self, _tear: Tear, _fault_seed: u64) -> anyhow::Result<()> {
        Err(Unsupported("power_loss").into())
    }
    /// How many of the most recently acknowledged mutations the SUT itself
    /// says are not yet durable (`0` = everything acknowledged is durable).
    /// The runner moves every older pending mutation into the model's durable
    /// state after each op, so the Fast check's lower bound follows the SUT's
    /// own sync points (close, open, segment roll) and not only the ones the
    /// model can see. `None` (the default): the SUT cannot tell, and only
    /// `Reopen`/`Checkpoint` (and, in Durable mode, every ack) mark durability.
    fn unsynced_acked(&self) -> Option<u64> {
        None
    }
    /// Writes record `k` = `v` ([`crate::ops::event_key`]) and publishes exactly one event
    /// for it on [`EVENT_STREAM`], in one atomic write (Task 2.21). Returns the event's
    /// sequence when the write API returns one, so the runner can check it against the
    /// row that appeared.
    async fn emit(&mut self, _k: &Key, _v: &Value) -> anyhow::Result<Option<u64>> {
        Err(Unsupported("emit").into())
    }
    /// The exact bytes the event published by `emit(k, v)` must hold, computed from the
    /// record, not read back.
    fn event_payload(&self, _k: &Key, _v: &Value) -> anyhow::Result<Vec<u8>> {
        Err(Unsupported("event_payload").into())
    }
    /// Every outbox row `(id, payload)` as the storage lists it, unfiltered: the runner
    /// picks out [`EVENT_STREAM`] itself. `None` (the default): this SUT has no outbox.
    async fn outbox_rows(&mut self) -> anyhow::Result<Option<Vec<(String, Vec<u8>)>>> {
        Ok(None)
    }
    /// Whether the record `emit(k, v)` wrote is a put in the same WAL frame as event
    /// `seq` (the frame at LSN `seq >> 16`), from the change feed. `None` (the default):
    /// the SUT cannot tell.
    async fn shares_frame(
        &mut self,
        _k: &Key,
        _v: &Value,
        _seq: u64,
    ) -> anyhow::Result<Option<bool>> {
        Ok(None)
    }
    /// Whether an acknowledged put of `k`, or delete of a present `k`, publishes an event
    /// through the synced event path, and so makes every earlier acknowledged write durable
    /// in either mode (`TypedSut`'s collection `b`). A static property of the API the SUT
    /// writes `k` with, not a durability report.
    fn publishes_event(&self, _k: &Key) -> bool {
        false
    }
    /// The keys of collection `a` whose [`index_tag`] is `tag`, answered by its secondary
    /// index (Task 2.18b). `None` (the default): the SUT has no index.
    async fn index_query(&mut self, _tag: u8) -> anyhow::Result<Option<BTreeSet<Key>>> {
        Ok(None)
    }
    /// Entries in that index. Queries re-check the records they find, so only this shows an
    /// entry left without its record.
    async fn index_entries(&mut self) -> anyhow::Result<Option<usize>> {
        Ok(None)
    }
    /// The first LSNs of the WAL segment files that exist now, if the SUT can tell.
    /// The runner samples it after every op and counts the distinct segments a run
    /// ever had, so a run proves it crossed segment boundaries even when compaction
    /// later removes the old segments (see `Report::segment_rolls`).
    fn segment_first_lsns(&self) -> Option<Vec<u64>> {
        None
    }
}

/// The event stream every SUT emits on: `HarnessEvents`' partition 0.
pub const EVENT_STREAM: &str = "harness_events:0";

/// The event payload a raw SUT (`WalSut`, `FaultSut`) publishes for `emit(k, v)`.
pub fn raw_event_payload(k: &Key, v: &Value) -> Vec<u8> {
    [b"event:".as_slice(), k, b"=", v].concat()
}

/// Check the storage key even for typed values. A serialized id does not prove
/// which slot was written, and a previous put could satisfy the read-back.
/// Scan from just below the frame at LSN `seq >> 16`. A higher compaction floor refuses it
/// (`CompactedCursor`); then the scan starts at 0, which no floor refuses. The frame was
/// just written, so it is its key's last write and compaction cannot have dropped it.
async fn put_in_event_frame(
    db: &WalStorageAdapter,
    expected_key: &[u8],
    value: &[u8],
    seq: u64,
) -> anyhow::Result<bool> {
    let lsn = seq >> 16;
    let changes = match db.get_changes_since(lsn.saturating_sub(1)).await {
        Err(StorageError::CompactedCursor { .. }) => db.get_changes_since(0).await?,
        result => result?,
    };
    Ok(changes.iter().any(|change| match change {
        Change::Put {
            key,
            value: stored,
            version,
        } => *version == lsn && stored == value && key == expected_key,
        Change::Delete { .. } => false,
    }))
}

pub struct WalSut {
    dir: PathBuf,
    _tmp: tempfile::TempDir,
    db: Option<WalStorageAdapter>,
}

fn config(dir: &std::path::Path) -> WalConfig {
    WalConfig {
        log_dir: dir.to_path_buf(),
        ..WalConfig::test_config()
    }
}

impl WalSut {
    pub async fn new() -> anyhow::Result<Self> {
        let tmp = tempfile::tempdir()?;
        let dir = tmp.path().to_path_buf();
        let db = WalStorageAdapter::new(config(&dir))?;
        Ok(Self {
            dir,
            _tmp: tmp,
            db: Some(db),
        })
    }
    fn db(&self) -> &WalStorageAdapter {
        self.db.as_ref().expect("open")
    }
    async fn open(&mut self) -> anyhow::Result<()> {
        self.db = Some(WalStorageAdapter::open_async(config(&self.dir)).await?);
        Ok(())
    }
}

#[async_trait::async_trait]
impl Sut for WalSut {
    async fn put(&mut self, k: &Key, v: &Value) -> anyhow::Result<()> {
        Ok(self.db().put(k, v).await?)
    }
    async fn delete(&mut self, k: &Key) -> anyhow::Result<()> {
        Ok(self.db().delete(k).await?)
    }
    async fn get(&mut self, k: &Key) -> anyhow::Result<Option<Value>> {
        Ok(self.db().get(k).await?)
    }
    async fn reopen(&mut self) -> anyhow::Result<()> {
        self.db().flush().await?;
        self.db = None;
        self.open().await
    }
    async fn crash(&mut self) -> anyhow::Result<()> {
        // In-process "crash": drop without an explicit flush. Drop now closes the
        // log, which syncs; this is a clean process exit, and power loss is
        // `PowerLoss` from Task 2.10b. Real process-kill coverage comes from the
        // SIGKILL test (Task 1.10); do not read a green run as more.
        self.db = None;
        self.open().await
    }
    async fn checkpoint(&mut self) -> anyhow::Result<()> {
        self.db().flush().await?;
        Ok(self.db().save_checkpoint_async().await?)
    }
    async fn compact(&mut self) -> anyhow::Result<()> {
        self.db().compact().await?;
        Ok(())
    }
    async fn emit(&mut self, k: &Key, v: &Value) -> anyhow::Result<Option<u64>> {
        let seq = self
            .db()
            .put_with_event(k, v, EVENT_STREAM, &raw_event_payload(k, v))
            .await?;
        Ok(Some(seq.raw()))
    }
    fn event_payload(&self, k: &Key, v: &Value) -> anyhow::Result<Vec<u8>> {
        Ok(raw_event_payload(k, v))
    }
    async fn outbox_rows(&mut self) -> anyhow::Result<Option<Vec<(String, Vec<u8>)>>> {
        Ok(Some(self.db().outbox_list().await?))
    }
    async fn shares_frame(&mut self, k: &Key, v: &Value, seq: u64) -> anyhow::Result<Option<bool>> {
        Ok(Some(put_in_event_frame(self.db(), k, v, seq).await?))
    }
}

/// Where `FaultSut` and `TypedSut` keep their log on the simulated filesystem.
const FAULT_LOG_DIR: &str = "/db/wal";

/// Segment size for `FaultSut` and `TypedSut`. A `FaultSut` frame is ~50 bytes
/// (17-byte frame header plus a one-op batch), so a 512-byte segment holds ~9
/// frames after its 24-byte header: a default 80-op sequence rolls several times,
/// and recovery and power loss keep crossing segment boundaries. `TypedSut`'s
/// frames are larger (a JSON or bincode record, an outbox entry), so it rolls
/// more often still.
const FAULT_SEGMENT_BYTES: u64 = 512;

/// The adapter configuration both `FaultFs` SUTs open with.
///
/// In Fast mode the periodic sync timer is pinned off (an hour), and the background
/// compaction task is off in both modes (`Compact` ops run it on demand), so nothing
/// depends on a timer firing and every seed is deterministic.
fn fault_config(mode: Mode) -> StorageConfig {
    let (sync_mode, sync_interval_ms) = match mode {
        Mode::Durable => (SyncMode::Durable, WalConfig::test_config().sync_interval_ms),
        // Explicit syncs only: deterministic.
        Mode::Fast => (SyncMode::Fast, 3_600_000),
    };
    StorageConfig {
        wal: WalConfig {
            log_dir: PathBuf::from(FAULT_LOG_DIR),
            segment_bytes: FAULT_SEGMENT_BYTES,
            sync_mode,
            sync_interval_ms,
            ..WalConfig::test_config()
        },
        compaction: prkdb::storage::CompactionConfig {
            // Compaction drops every delete it may, so `Compact` exercises dropping them.
            tombstone_retention_lsns: 0,
            // No background task: a zero interval turns it off.
            min_interval: Duration::ZERO,
            ..Default::default()
        },
        ..StorageConfig::default()
    }
}

/// Opens the adapter on `fs` with [`fault_config`], once. The previous instance must
/// already be closed: a `Locked` error here is a finding (STO-10, STO-13), never
/// something to wait out.
pub(crate) async fn open_on_faultfs(fs: &FaultFs, mode: Mode) -> anyhow::Result<WalStorageAdapter> {
    let config = fault_config(mode);
    let vfs = Arc::new(fs.clone());
    Ok(
        tokio::task::spawn_blocking(move || WalStorageAdapter::open_with_vfs(config, vfs))
            .await??,
    )
}

/// The first LSNs of the segment files in [`FAULT_LOG_DIR`] on `fs`.
pub(crate) fn segment_first_lsns_on(fs: &FaultFs) -> Option<Vec<u64>> {
    let entries = fs.read_dir(Path::new(FAULT_LOG_DIR)).ok()?;
    Some(
        entries
            .iter()
            .filter_map(|p| p.file_name()?.to_str())
            .filter_map(parse_segment_file_name)
            .collect(),
    )
}

/// The WAL adapter on [`FaultFs`] (Durable or Fast), for power-loss testing.
///
/// Configured by [`fault_config`]: no timer-driven syncs or compactions. The remaining
/// syncs (explicit flushes, and the WAL's own on open, close and segment roll)
/// are reported to the runner through [`Sut::unsynced_acked`], from the
/// adapter's `max_offset()` (last acknowledged LSN) and `durable_lsn()`. That
/// mapping holds because every `put`/`delete` writes exactly one frame and
/// nothing else writes frames in these profiles; `put`/`delete` check it and
/// fail loudly if it ever stops holding.
pub struct FaultSut {
    fs: FaultFs,
    mode: Mode,
    db: Option<WalStorageAdapter>,
}

impl FaultSut {
    pub async fn new(mode: Mode) -> anyhow::Result<Self> {
        let fs = FaultFs::new();
        fs.mkdir_durable(Path::new("/db"))?;
        let mut sut = Self { fs, mode, db: None };
        sut.open().await?;
        Ok(sut)
    }

    async fn open(&mut self) -> anyhow::Result<()> {
        self.db = Some(open_on_faultfs(&self.fs, self.mode).await?);
        Ok(())
    }

    fn db(&self) -> &WalStorageAdapter {
        self.db.as_ref().expect("open")
    }

    /// The open adapter, for test wrappers that inject faults through its public API.
    pub fn adapter(&self) -> &WalStorageAdapter {
        self.db()
    }

    /// Fails unless the mutation just acknowledged wrote exactly one frame:
    /// [`Sut::unsynced_acked`] counts frames, and the model counts mutations.
    fn one_frame_since(&self, before: u64) -> anyhow::Result<()> {
        let after = self.db().max_offset();
        if after != before + 1 {
            anyhow::bail!(
                "FaultSut frame accounting broke: one mutation moved the log from LSN \
                 {before} to {after}; unsynced_acked would mislead the checker"
            );
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl Sut for FaultSut {
    async fn put(&mut self, k: &Key, v: &Value) -> anyhow::Result<()> {
        let before = self.db().max_offset();
        self.db().put(k, v).await?;
        self.one_frame_since(before)
    }
    async fn delete(&mut self, k: &Key) -> anyhow::Result<()> {
        let before = self.db().max_offset();
        self.db().delete(k).await?;
        self.one_frame_since(before)
    }
    async fn get(&mut self, k: &Key) -> anyhow::Result<Option<Value>> {
        Ok(self.db().get(k).await?)
    }
    async fn reopen(&mut self) -> anyhow::Result<()> {
        self.db().flush().await?;
        self.db = None;
        self.open().await
    }
    async fn crash(&mut self) -> anyhow::Result<()> {
        // A process exit: written data stays in FaultFs's page cache (and the
        // drop closes the log, which syncs). Power loss is `power_loss`.
        self.db = None;
        self.open().await
    }
    async fn checkpoint(&mut self) -> anyhow::Result<()> {
        Ok(self.db().save_checkpoint_async().await?)
    }
    async fn compact(&mut self) -> anyhow::Result<()> {
        self.db().compact().await?;
        Ok(())
    }
    async fn power_loss(&mut self, tear: Tear, fault_seed: u64) -> anyhow::Result<()> {
        // The loss comes first: the adapter's handles are stale afterwards, so
        // the sync its drop attempts fails harmlessly and cannot make anything
        // durable after the fact.
        self.fs
            .power_loss(&mut ChaCha8Rng::seed_from_u64(fault_seed), tear);
        self.db = None;
        self.open().await
    }
    async fn emit(&mut self, k: &Key, v: &Value) -> anyhow::Result<Option<u64>> {
        let before = self.db().max_offset();
        let seq = self
            .db()
            .put_with_event(k, v, EVENT_STREAM, &raw_event_payload(k, v))
            .await?;
        self.one_frame_since(before)?;
        Ok(Some(seq.raw()))
    }
    fn event_payload(&self, k: &Key, v: &Value) -> anyhow::Result<Vec<u8>> {
        Ok(raw_event_payload(k, v))
    }
    async fn outbox_rows(&mut self) -> anyhow::Result<Option<Vec<(String, Vec<u8>)>>> {
        Ok(Some(self.db().outbox_list().await?))
    }
    async fn shares_frame(&mut self, k: &Key, v: &Value, seq: u64) -> anyhow::Result<Option<bool>> {
        Ok(Some(put_in_event_frame(self.db(), k, v, seq).await?))
    }
    fn unsynced_acked(&self) -> Option<u64> {
        // Read durable first: it only grows, so a sync landing between the two
        // loads can only make the answer larger (conservative), never smaller.
        let db = self.db.as_ref()?;
        let durable = db.durable_lsn();
        Some(db.max_offset().saturating_sub(durable))
    }
    fn segment_first_lsns(&self) -> Option<Vec<u64>> {
        segment_first_lsns_on(&self.fs)
    }
}

/// Collection `a` of [`TypedSut`]: written with `IndexedStorage::upsert`, with a
/// secondary index on `tag` ([`index_tag`] of `v`).
#[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
#[collection(name = "harness_a")]
pub struct HarnessA {
    #[id]
    pub id: u64,
    pub v: Vec<u8>,
    #[index]
    pub tag: u8,
}

/// Collection `b` of [`TypedSut`]: written through a batched `CollectionHandle`.
#[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
#[collection(name = "harness_b")]
pub struct HarnessB {
    #[id]
    pub id: u64,
    pub v: Vec<u8>,
    #[index]
    pub tag: u8,
}

/// The event-carrying collection of [`TypedSut`] (Task 2.21): written only by
/// [`Sut::emit`], with `CollectionHandle::put_sync`, which stores the record and its event
/// (`OutboxRecord::Put`) on [`EVENT_STREAM`] in one frame.
#[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
#[collection(name = "harness_events")]
pub struct HarnessEvents {
    #[id]
    pub id: u64,
    pub v: Vec<u8>,
}

/// The typed handles of one open of [`TypedSut`]'s database, all over one adapter.
struct TypedDb {
    /// For checkpoints, compactions, flushes and the LSN watermarks.
    adapter: WalStorageAdapter,
    /// Collection `a`'s API (its own catalog over the same storage).
    indexed: IndexedStorage<WalStorageAdapter>,
    /// The database collection `b` is written through.
    db: PrkDb,
    /// Collection `b`'s batched handle: its worker's executor holds a clone of `db`.
    b: CollectionHandle<HarnessB>,
    /// The unbatched handle [`Sut::emit`] writes `HarnessEvents` with.
    events: CollectionHandle<HarnessEvents>,
}

/// The batching window for collection `b`: the linger timer never fires (an hour),
/// so a batch executes only at the `flush` that follows every `put` — deterministic,
/// and the only acknowledgement of a batched write is that flush (STO-07).
fn harness_batching() -> BatchConfig {
    BatchConfig {
        linger_ms: 3_600_000,
        max_batch_size: 64,
        max_buffer_bytes: 1024 * 1024,
        compression: Default::default(),
    }
}

/// The [`HarnessEvents`] record an event key `[b'e', b'k', id]` and value stand for.
fn event_record(k: &Key, v: &Value) -> anyhow::Result<HarnessEvents> {
    match split_key(k)? {
        (b'e', id) => Ok(HarnessEvents { id, v: v.clone() }),
        _ => anyhow::bail!("TypedSut: emit needs an event key, got {k:?}"),
    }
}

/// The stream [`EVENT_STREAM`] names: what `CollectionHandle` publishes `HarnessEvents`
/// on (no partitions).
pub fn harness_events_stream() -> String {
    event_stream::<HarnessEvents>(None)
}

/// A harness key's collection byte and id.
fn split_key(k: &Key) -> anyhow::Result<(u8, u64)> {
    match k.as_slice() {
        [coll @ (b'a' | b'b' | b'e'), b'k', id] => Ok((*coll, u64::from(*id))),
        _ => anyhow::bail!("TypedSut: {k:?} is not a harness (collection, id) key"),
    }
}

/// The typed API over the WAL adapter on [`FaultFs`] (Task 2.18a, spec §7.1 "after 2d").
///
/// A harness key `[coll, b'k', id]` ([`crate::ops::key`]) is record `id` of collection
/// `coll`: `a` is [`HarnessA`], written with `IndexedStorage::upsert` and deleted with
/// `IndexedStorage::delete`; `b` is [`HarnessB`], written through
/// `PrkDb::collection::<HarnessB>().with_batching(..)`, where each `put` is followed by
/// `flush()` and only a successful flush acknowledges it (STO-07: a flush returning
/// before the write is a lost acknowledged write at the next crash or power loss).
/// Both collections share ids `0..8`, so a key codec that ignored the collection would
/// mix them (KEY-01). `Checkpoint` and `Compact` run on the adapter underneath, so this
/// SUT covers everything `FaultSut` does plus the typed layers.
///
/// A typed mutation writes several frames (catalog entries on first use, the record,
/// index entries, an outbox entry), so [`Sut::unsynced_acked`] counts acknowledged
/// mutations whose last frame is above the adapter's durable LSN: it records
/// `max_offset()` after every acknowledged mutation.
///
/// Restarts close deterministically. Every batched `put` was flushed before it was
/// acknowledged, so when the last `b` handle drops nothing is left unexecuted and the
/// accumulator releases its executor's database at once (`batch_accumulator` module
/// docs, STO-13); then the last adapter handle drops and releases the data-directory
/// lock. [`TypedSut::close`] checks that nothing still holds the database instead of
/// waiting for it, and the reopen is attempted once: a lingering holder or lock is a
/// finding.
///
/// Event keys `[b'e', b'k', id]` are [`HarnessEvents`] records, written only by
/// [`Sut::emit`] (Task 2.21). `b`'s batched puts and its deletes of present records also
/// publish events, on `harness_b:0` ([`Sut::publishes_event`]).
///
/// Collection `a`'s index answers [`Sut::index_query`] (Task 2.18b), compared after every
/// restart, checkpoint and compaction. Unique values are [`crate::index_sut`]'s.
pub struct TypedSut {
    fs: FaultFs,
    mode: Mode,
    open: Option<TypedDb>,
    /// `max_offset()` after each acknowledged mutation since the last restart, oldest
    /// first; entries at or below the durable LSN are pruned.
    acked_ends: VecDeque<u64>,
}

impl TypedSut {
    pub async fn new(mode: Mode) -> anyhow::Result<Self> {
        let fs = FaultFs::new();
        fs.mkdir_durable(Path::new("/db"))?;
        let mut sut = Self {
            fs,
            mode,
            open: None,
            acked_ends: VecDeque::new(),
        };
        sut.open().await?;
        Ok(sut)
    }

    async fn open(&mut self) -> anyhow::Result<()> {
        let adapter = open_on_faultfs(&self.fs, self.mode).await?;
        let db = PrkDb::builder()
            .with_storage(adapter.clone())
            .register_collection::<HarnessB>()
            .register_collection::<HarnessEvents>()
            .build()?;
        let indexed = IndexedStorage::new(Arc::new(adapter.clone()));
        let b = db
            .collection::<HarnessB>()
            .with_batching(harness_batching());
        let events = db.collection::<HarnessEvents>();
        self.open = Some(TypedDb {
            adapter,
            indexed,
            db,
            b,
            events,
        });
        self.acked_ends.clear();
        Ok(())
    }

    /// Drops every handle without flushing anything, and fails unless that released the
    /// database: no worker, executor or handle may still hold it (see the type docs).
    async fn close(&mut self) -> anyhow::Result<()> {
        let Some(TypedDb {
            adapter,
            indexed,
            db,
            b,
            events,
        }) = self.open.take()
        else {
            return Ok(());
        };
        let storage = Arc::downgrade(db.storage());
        drop(events);
        drop(b);
        drop(indexed);
        drop(db);
        let holders = storage.strong_count();
        if holders > 0 {
            anyhow::bail!(
                "TypedSut: {holders} holder(s) kept the database after its last handle \
                 dropped; the data directory would stay locked (STO-13)"
            );
        }
        drop(adapter);
        Ok(())
    }

    fn handles(&self) -> &TypedDb {
        self.open.as_ref().expect("open")
    }

    /// Records the log position after an acknowledged mutation and forgets the
    /// positions that are durable already.
    fn acked(&mut self) {
        let db = self.handles();
        let durable = db.adapter.durable_lsn();
        let end = db.adapter.max_offset();
        while self.acked_ends.front().is_some_and(|&e| e <= durable) {
            self.acked_ends.pop_front();
        }
        self.acked_ends.push_back(end);
    }

    /// The open database, for test wrappers that write through other typed paths.
    pub fn database(&self) -> &PrkDb {
        &self.handles().db
    }

    /// Opens a second adapter on the same simulated disk while this one is open, for
    /// tests of the data-directory lock: it must be refused.
    pub async fn open_second_instance(&self) -> anyhow::Result<WalStorageAdapter> {
        open_on_faultfs(&self.fs, self.mode).await
    }
}

#[async_trait::async_trait]
impl Sut for TypedSut {
    async fn put(&mut self, k: &Key, v: &Value) -> anyhow::Result<()> {
        let (coll, id) = split_key(k)?;
        let db = self.handles();
        let (v, tag) = (v.clone(), index_tag(v));
        if coll == b'e' {
            anyhow::bail!("TypedSut: event records are written only by emit, not put {k:?}");
        } else if coll == b'a' {
            db.indexed.upsert(&HarnessA { id, v, tag }).await?;
        } else {
            db.b.put(HarnessB { id, v, tag }).await?;
            db.b.flush().await?;
        }
        self.acked();
        Ok(())
    }
    async fn delete(&mut self, k: &Key) -> anyhow::Result<()> {
        let (coll, id) = split_key(k)?;
        let db = self.handles();
        if coll == b'e' {
            anyhow::bail!("TypedSut: event records are never deleted, got delete {k:?}");
        } else if coll == b'a' {
            // `IndexedStorage::delete` takes the record, for its index values.
            if let Some(record) = db.indexed.get::<HarnessA>(&id).await? {
                db.indexed.delete(&record).await?;
            }
        } else {
            db.b.delete(&id).await?;
        }
        self.acked();
        Ok(())
    }
    async fn get(&mut self, k: &Key) -> anyhow::Result<Option<Value>> {
        let (coll, id) = split_key(k)?;
        let db = self.handles();
        Ok(match coll {
            b'a' => db.indexed.get::<HarnessA>(&id).await?.map(|r| r.v),
            b'b' => db.b.get(&id).await?.map(|r| r.v),
            _ => db.events.get(&id).await?.map(|r| r.v),
        })
    }
    async fn reopen(&mut self) -> anyhow::Result<()> {
        let db = self.handles();
        db.b.flush().await?;
        db.adapter.flush().await?;
        self.close().await?;
        self.open().await
    }
    async fn crash(&mut self) -> anyhow::Result<()> {
        // A process exit: written data stays in FaultFs's page cache (and the last
        // adapter handle's drop closes the log, which syncs).
        self.close().await?;
        self.open().await
    }
    async fn checkpoint(&mut self) -> anyhow::Result<()> {
        Ok(self.handles().adapter.save_checkpoint_async().await?)
    }
    async fn compact(&mut self) -> anyhow::Result<()> {
        self.handles().adapter.compact().await?;
        Ok(())
    }
    async fn power_loss(&mut self, tear: Tear, fault_seed: u64) -> anyhow::Result<()> {
        // The loss first, as in `FaultSut`: the old handles are stale afterwards.
        self.fs
            .power_loss(&mut ChaCha8Rng::seed_from_u64(fault_seed), tear);
        self.close().await?;
        self.open().await
    }
    async fn emit(&mut self, k: &Key, v: &Value) -> anyhow::Result<Option<u64>> {
        let record = event_record(k, v)?;
        self.handles().events.put_sync(record).await?;
        self.acked();
        // `put_sync` returns no sequence: the runner observes the stream instead.
        Ok(None)
    }
    fn event_payload(&self, k: &Key, v: &Value) -> anyhow::Result<Vec<u8>> {
        Ok(bincode::serde::encode_to_vec(
            OutboxRecord::Put(event_record(k, v)?),
            bincode::config::standard(),
        )?)
    }
    async fn outbox_rows(&mut self) -> anyhow::Result<Option<Vec<(String, Vec<u8>)>>> {
        Ok(Some(self.handles().adapter.outbox_list().await?))
    }
    async fn shares_frame(&mut self, k: &Key, v: &Value, seq: u64) -> anyhow::Result<Option<bool>> {
        let record = event_record(k, v)?;
        let db = self.handles();
        // Observe the persisted catalog in the harness's default namespace.
        // A check must never allocate a missing collection.
        let catalog = prkdb::catalog::Catalog::new(db.db.storage().clone(), vec![]);
        let Some(coll) = catalog.lookup_for::<HarnessEvents>().await? else {
            return Ok(Some(false));
        };
        let key = prkdb::keys::encode_record_key(&[], coll, &record.id)?;
        let stored = bincode::serde::encode_to_vec(record, bincode::config::standard())?;
        Ok(Some(
            put_in_event_frame(&db.adapter, &key, &stored, seq).await?,
        ))
    }
    fn publishes_event(&self, k: &Key) -> bool {
        k.first() == Some(&b'b')
    }
    fn unsynced_acked(&self) -> Option<u64> {
        // Read durable first: it only grows, so a sync landing in between can only
        // make the answer larger (conservative), never smaller.
        let durable = self.open.as_ref()?.adapter.durable_lsn();
        Some(
            self.acked_ends
                .iter()
                .rev()
                .take_while(|&&e| e > durable)
                .count() as u64,
        )
    }
    async fn index_query(&mut self, tag: u8) -> anyhow::Result<Option<BTreeSet<Key>>> {
        let found = self
            .handles()
            .indexed
            .query_by::<HarnessA>("tag", &tag)
            .await?;
        let count = found.len();
        let keys = found
            .iter()
            .map(|r| Ok(vec![b'a', b'k', u8::try_from(r.id)?]))
            .collect::<anyhow::Result<BTreeSet<Key>>>()?;
        anyhow::ensure!(keys.len() == count, "a query returned a record twice");
        Ok(Some(keys))
    }
    async fn index_entries(&mut self) -> anyhow::Result<Option<usize>> {
        let stats = self.handles().indexed.collection_stats::<HarnessA>().await;
        Ok(Some(stats.total_entries))
    }
    fn segment_first_lsns(&self) -> Option<Vec<u64>> {
        segment_first_lsns_on(&self.fs)
    }
}

/// Check a keyed change-feed consumer across a power cut in an isolated WAL.
pub async fn check_change_feed(mode: Mode, fault_seed: u64) -> anyhow::Result<()> {
    check_change_feed_with(mode, fault_seed, async |db, cursor| {
        db.get_changes_checked(cursor)
            .await
            .map(|(changes, _)| changes)
    })
    .await
}

async fn check_change_feed_with(
    mode: Mode,
    fault_seed: u64,
    resume: impl std::ops::AsyncFnOnce(
        &WalStorageAdapter,
        ChangeCursor,
    ) -> Result<Vec<Change>, StorageError>,
) -> anyhow::Result<()> {
    let mut sut = FaultSut::new(mode).await?;
    let key = b"k".to_vec();
    let stable = b"stable".to_vec();
    let value = fault_seed.to_le_bytes().to_vec();
    sut.put(&key, &stable).await?;
    sut.db().flush().await?;
    let (_, prefix) = sut
        .db()
        .get_changes_checked(ChangeCursor::default())
        .await?;

    // Commit the consumer cursor independently of the producer's next sync.
    sut.put(&key, &value).await?;
    let (consumed, saved) = sut.db().get_changes_checked(prefix).await?;
    anyhow::ensure!(
        saved.lsn == prefix.lsn + 1
            && consumed == [Change::put(key.as_slice(), value.as_slice(), saved.lsn)],
        "change feed did not deliver the acknowledged put at {saved:?}"
    );

    sut.power_loss(Tear::None, fault_seed).await?;
    match mode {
        Mode::Durable => {
            anyhow::ensure!(sut.get(&key).await? == Some(value), "durable put lost");
            anyhow::ensure!(
                resume(sut.db(), saved).await?.is_empty(),
                "durable put replayed"
            );
        }
        Mode::Fast => {
            anyhow::ensure!(
                sut.get(&key).await? == Some(stable),
                "expected only the synced prefix"
            );
            // Reissue the same bytes at the consumed LSN. Only the session
            // distinguishes the replacement from the lost change.
            sut.put(&key, &value).await?;
            let (refill, replacement) = sut.db().get_changes_checked(prefix).await?;
            anyhow::ensure!(
                refill == consumed
                    && replacement.lsn == saved.lsn
                    && replacement.session != saved.session,
                "expected {saved:?} to be refilled in a new session, got {replacement:?}"
            );
            match resume(sut.db(), saved).await {
                Err(StorageError::OffsetDiverged { committed, .. }) if committed == saved.lsn => {}
                result => anyhow::bail!("expected OffsetDiverged for {saved:?}, got {result:?}"),
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(flavor = "multi_thread")]
    async fn typed_event_rejects_the_wrong_storage_key_for_identical_bytes() -> anyhow::Result<()> {
        for mode in [Mode::Durable, Mode::Fast] {
            let requested = crate::ops::event_key(0);
            let value = b"same".to_vec();
            let mut sut = TypedSut::new(mode).await?;
            sut.emit(&requested, &value).await?;
            let rows = sut.outbox_rows().await?.unwrap();
            assert_eq!(rows.len(), 1);
            let original = rows[0].0.rsplit_once(':').unwrap().1.parse()?;
            assert_eq!(
                sut.shares_frame(&requested, &value, original).await?,
                Some(true)
            );

            // Same event and serialized record, but the new frame writes id 1's slot.
            let db = &sut.handles().adapter;
            let catalog = prkdb::catalog::Catalog::new(Arc::new(db.clone()), vec![]);
            let coll = catalog.lookup_for::<HarnessEvents>().await?.unwrap();
            let other = prkdb::keys::encode_record_key(&[], coll, &1_u64)?;
            let stored = bincode::serde::encode_to_vec(
                event_record(&requested, &value)?,
                bincode::config::standard(),
            )?;
            let seq = db
                .put_with_event(&other, &stored, EVENT_STREAM, &rows[0].1)
                .await?
                .raw();
            assert!(seq > original);
            assert_eq!(sut.get(&requested).await?, Some(value.clone()));
            assert_eq!(
                sut.shares_frame(&requested, &value, seq).await?,
                Some(false)
            );
        }
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn event_frame_requires_the_requested_key_even_for_equal_values() -> anyhow::Result<()> {
        let requested = crate::ops::event_key(0);
        let other = crate::ops::event_key(1);
        let value = b"same".to_vec();
        let mut sut = FaultSut::new(Mode::Durable).await?;
        sut.put(&requested, &value).await?;
        // A stale read of the requested key will still match the expected bytes.
        let seq = sut
            .adapter()
            .put_with_event(
                &other,
                &value,
                EVENT_STREAM,
                &raw_event_payload(&requested, &value),
            )
            .await?
            .raw();
        assert_eq!(sut.get(&requested).await?, Some(value.clone()));
        assert_eq!(sut.shares_frame(&other, &value, seq).await?, Some(true));
        assert_eq!(
            sut.shares_frame(&requested, &value, seq).await?,
            Some(false)
        );
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn change_feed_survives_or_reports_divergence() {
        for mode in [Mode::Durable, Mode::Fast] {
            check_change_feed(mode, 42).await.unwrap();
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn change_feed_catches_hidden_divergence() {
        let err = check_change_feed_with(Mode::Fast, 42, async |db, cursor| {
            match db.get_changes_checked(cursor).await {
                Err(StorageError::OffsetDiverged { .. }) => db.get_changes_since(cursor.lsn).await,
                result => result.map(|(changes, _)| changes),
            }
        })
        .await
        .unwrap_err();
        assert!(err.to_string().contains("expected OffsetDiverged"), "{err}");
    }
}
