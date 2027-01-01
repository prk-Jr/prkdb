//! Secondary indexes and unique ownership across crashes and power loss (Task 2.18b).
//!
//! One collection with a unique optional field and a plain indexed one, written through
//! every `IndexedStorage` write path over the WAL adapter on [`FaultFs`]. The workload has
//! its own operations and random stream, so it leaves the sequences of every other profile
//! unchanged. The model holds whole records; one mutation may change several of them.
//!
//! After every operation (index maintenance) and every restart (index rebuild):
//!
//! - storage holds exactly the model's records: every acknowledged one in Durable mode, and
//!   after a power loss in Fast mode those of one prefix of the acknowledged *mutations*,
//!   so a batch survives completely or not at all;
//! - no two records hold one unique value;
//! - each index query returns exactly the records holding the value;
//! - the indexes hold one entry per record and field. Queries re-check the records they
//!   find, so they hide an entry without its record; the count does not;
//! - a write that would give a value a second owner is refused and changes nothing. After
//!   every restart this is tried for every held value, before any query built the index.
use crate::faultfs::{FaultFs, Tear};
use crate::model::Mode;
use crate::ops::Op;
use crate::runner::{OpCounts, Outcome};
use crate::sut::{open_on_faultfs, segment_first_lsns_on};
use anyhow::{bail, ensure, Result};
use prkdb::indexed_storage::IndexedStorage;
use prkdb::storage::WalStorageAdapter;
use prkdb_macros::Collection;
use prkdb_types::error::StorageError;
use rand::{seq::SliceRandom, Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::Path;
use std::sync::Arc;

const IDS: u64 = 8;
/// Values of the unique field besides `None`: fewer than [`IDS`], so writes collide.
const SLOTS: u8 = 6;
const TAGS: u8 = 3;
/// The id the check after a restart tries to give held values to. Never stored.
const INTRUDER: u64 = 100;

/// One record.
#[derive(Collection, Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
#[collection(name = "harness_slots")]
pub struct Row {
    #[id]
    pub id: u64,
    #[index(unique)]
    pub slot: Option<u8>,
    #[index]
    pub tag: u8,
    /// Distinguishes writes that keep both indexed values.
    pub version: u32,
}

/// Each id's new record, or `None` for a delete. One mutation is one atomic write.
pub type Mutation = Vec<(u64, Option<Row>)>;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum IndexOp {
    /// `upsert`: a new id, or a record whose indexed values may change.
    Upsert(Row),
    /// `insert_batch` of distinct ids.
    InsertBatch(Vec<Row>),
    /// `upsert_batch`: two stored records exchange their unique values.
    Swap(u64, u64),
    /// A transaction deleting `from` and storing `to` with the unique value `from` held.
    Replace {
        from: u64,
        to: u64,
    },
    Delete(u64),
    DeleteBatch(Vec<u64>),
    Checkpoint,
    Compact,
    Reopen,
    Crash,
    PowerLoss {
        tear: Tear,
        fault_seed: u64,
    },
}

pub const KINDS: &[&str] = &[
    "IndexUpsert",
    "IndexInsertBatch",
    "IndexSwap",
    "IndexReplace",
    "IndexDelete",
    "IndexDeleteBatch",
    "IndexCheckpoint",
    "IndexCompact",
    "IndexReopen",
    "IndexCrash",
    "IndexPowerLoss",
];

/// Situations a run must reach to mean anything, counted beside the operations.
pub const EVENTS: &[&str] = &[
    "IndexRefused",
    "IndexValueChanged",
    "IndexReinserted",
    "IndexRolled",
];
/// The [`OpCounts`] key of the implicit trailing reopen.
pub const FINAL_REOPEN: &str = "IndexReopen(final)";

impl IndexOp {
    pub fn name(&self) -> &'static str {
        match self {
            Self::Upsert(_) => "IndexUpsert",
            Self::InsertBatch(_) => "IndexInsertBatch",
            Self::Swap(..) => "IndexSwap",
            Self::Replace { .. } => "IndexReplace",
            Self::Delete(_) => "IndexDelete",
            Self::DeleteBatch(_) => "IndexDeleteBatch",
            Self::Checkpoint => "IndexCheckpoint",
            Self::Compact => "IndexCompact",
            Self::Reopen => "IndexReopen",
            Self::Crash => "IndexCrash",
            Self::PowerLoss { .. } => "IndexPowerLoss",
        }
    }

    /// The change this operation makes to `state`. `None`: it has nothing to act on.
    fn mutation(&self, state: &Rows) -> Option<Mutation> {
        Some(match self {
            Self::Upsert(row) => vec![(row.id, Some(*row))],
            Self::InsertBatch(rows) => rows.iter().map(|r| (r.id, Some(*r))).collect(),
            Self::Swap(a, b) => {
                let (a, b) = (state.get(a)?, state.get(b)?);
                let with = |row: &Row, slot| (row.id, Some(Row { slot, ..*row }));
                vec![with(a, b.slot), with(b, a.slot)]
            }
            Self::Replace { from, to } => {
                let old = state.get(from)?;
                vec![(*from, None), (*to, Some(Row { id: *to, ..*old }))]
            }
            Self::Delete(id) => vec![(*id, None)],
            Self::DeleteBatch(ids) => ids.iter().map(|id| (*id, None)).collect(),
            _ => return None,
        })
    }
}

pub fn generate(seed: u64, len: usize) -> Vec<IndexOp> {
    let mut rng = ChaCha8Rng::seed_from_u64(seed ^ 0x494e_4458);
    let mut fault = ChaCha8Rng::seed_from_u64(seed ^ 0x4641_554c_5449);
    let row = |rng: &mut ChaCha8Rng, id, version| Row {
        id,
        slot: Some(rng.gen_range(0..=SLOTS)).filter(|&s| s < SLOTS),
        tag: rng.gen_range(0..TAGS),
        version,
    };
    let distinct = |rng: &mut ChaCha8Rng, n: usize| {
        let ids: Vec<u64> = (0..IDS).collect();
        ids.choose_multiple(rng, n).copied().collect::<Vec<_>>()
    };
    (0..len as u32)
        .map(|i| match rng.gen_range(0..100) {
            0..=33 => {
                let id = rng.gen_range(0..IDS);
                IndexOp::Upsert(row(&mut rng, id, i))
            }
            34..=45 => {
                let n = rng.gen_range(2..=3);
                let ids = distinct(&mut rng, n);
                IndexOp::InsertBatch(ids.into_iter().map(|id| row(&mut rng, id, i)).collect())
            }
            46..=53 => {
                let ids = distinct(&mut rng, 2);
                IndexOp::Swap(ids[0], ids[1])
            }
            54..=61 => {
                let ids = distinct(&mut rng, 2);
                IndexOp::Replace {
                    from: ids[0],
                    to: ids[1],
                }
            }
            62..=70 => IndexOp::Delete(rng.gen_range(0..IDS)),
            71..=74 => IndexOp::DeleteBatch(distinct(&mut rng, 2)),
            75..=78 => IndexOp::Checkpoint,
            79..=82 => IndexOp::Compact,
            83..=86 => IndexOp::Reopen,
            87..=90 => IndexOp::Crash,
            _ => IndexOp::PowerLoss {
                tear: Tear::random(&mut fault),
                fault_seed: fault.gen(),
            },
        })
        .collect()
}

/// Records by id.
type Rows = BTreeMap<u64, Row>;

fn apply(mutation: &Mutation, rows: &mut Rows) {
    for (id, row) in mutation {
        match row {
            Some(row) => rows.insert(*id, *row),
            None => rows.remove(id),
        };
    }
}

/// A unique value two records of `rows` hold.
fn shared_slot(rows: &Rows) -> Option<Option<u8>> {
    let mut seen = BTreeSet::new();
    rows.values().map(|r| r.slot).find(|s| !seen.insert(*s))
}

/// The database under test. Tests wrap [`IndexSut`] to prove that a broken one is caught.
#[async_trait::async_trait]
pub trait IndexIo: Send {
    fn inner(&mut self) -> &mut IndexSut;
    /// Writes `mutation` with the API `op` names. `false`: refused as a unique violation.
    async fn write(&mut self, op: &IndexOp, mutation: &Mutation) -> Result<bool> {
        self.inner().write_rows(op, mutation).await
    }
    async fn by_tag(&mut self, tag: u8) -> Result<Vec<Row>> {
        self.inner().query("tag", &tag).await
    }
    async fn by_slot(&mut self, slot: Option<u8>) -> Result<Vec<Row>> {
        self.inner().query("slot", &slot).await
    }
}

pub struct IndexSut {
    fs: FaultFs,
    mode: Mode,
    open: Option<(WalStorageAdapter, IndexedStorage<WalStorageAdapter>)>,
    /// `max_offset()` after each acknowledged mutation since the last restart.
    acked_ends: VecDeque<u64>,
}

impl IndexIo for IndexSut {
    fn inner(&mut self) -> &mut IndexSut {
        self
    }
}

impl IndexSut {
    pub async fn new(mode: Mode) -> Result<Self> {
        let fs = FaultFs::new();
        fs.mkdir_durable(Path::new("/db"))?;
        let mut sut = Self {
            fs,
            mode,
            open: None,
            acked_ends: VecDeque::new(),
        };
        sut.start().await?;
        Ok(sut)
    }

    async fn start(&mut self) -> Result<()> {
        let adapter = open_on_faultfs(&self.fs, self.mode).await?;
        let indexed = IndexedStorage::new(Arc::new(adapter.clone()));
        self.open = Some((adapter, indexed));
        self.acked_ends.clear();
        Ok(())
    }

    pub fn adapter(&self) -> &WalStorageAdapter {
        &self.open.as_ref().expect("open").0
    }

    pub fn indexed(&self) -> &IndexedStorage<WalStorageAdapter> {
        &self.open.as_ref().expect("open").1
    }

    pub async fn write_rows(&mut self, op: &IndexOp, mutation: &Mutation) -> Result<bool> {
        let db = self.indexed();
        let rows: Vec<Row> = mutation.iter().filter_map(|(_, row)| *row).collect();
        // Deletes go by id; the other fields are not read.
        let gone: Vec<Row> = mutation
            .iter()
            .filter(|(_, row)| row.is_none())
            .map(|(id, _)| Row {
                id: *id,
                slot: None,
                tag: 0,
                version: 0,
            })
            .collect();
        let result = match op {
            IndexOp::Upsert(row) => db.upsert(row).await.map(drop),
            IndexOp::InsertBatch(_) => db.insert_batch(&rows).await.map(drop),
            IndexOp::Swap(..) => db.upsert_batch(&rows).await.map(drop),
            IndexOp::Replace { .. } => {
                let mut tx = db.transaction();
                for row in &gone {
                    tx.delete(row)?;
                }
                for row in &rows {
                    tx.insert(row)?;
                }
                tx.commit().await.map(drop)
            }
            IndexOp::Delete(_) => db.delete(&gone[0]).await,
            IndexOp::DeleteBatch(_) => db.delete_batch(&gone).await.map(drop),
            other => unreachable!("{other:?} writes nothing"),
        };
        match result {
            Ok(()) => Ok(true),
            Err(StorageError::UniqueViolation { .. }) => Ok(false),
            Err(e) => Err(e.into()),
        }
    }

    /// Every stored record, from a scan of the storage.
    async fn rows(&self) -> Result<Rows> {
        let all = self.indexed().all::<Row>().await?;
        let count = all.len();
        let rows: Rows = all.into_iter().map(|r| (r.id, r)).collect();
        ensure!(
            rows.len() == count,
            "repeated record: an id was stored twice"
        );
        Ok(rows)
    }

    async fn query(&self, field: &str, value: &(impl Serialize + Sync)) -> Result<Vec<Row>> {
        Ok(self.indexed().query_by::<Row>(field, value).await?)
    }

    fn acked(&mut self) {
        let end = self.adapter().max_offset();
        self.acked_ends.push_back(end);
    }

    /// Acknowledged mutations that may still be lost, as `Sut::unsynced_acked` reports them.
    fn unsynced(&mut self) -> usize {
        let durable = self.adapter().durable_lsn();
        while self.acked_ends.front().is_some_and(|&end| end <= durable) {
            self.acked_ends.pop_front();
        }
        self.acked_ends.len()
    }

    /// Restarts once, waiting for nothing: a lock still held is a finding.
    async fn restart(&mut self, op: &IndexOp) -> Result<()> {
        match op {
            IndexOp::Reopen => self.adapter().flush().await?,
            IndexOp::Crash => {}
            IndexOp::PowerLoss { tear, fault_seed } => self
                .fs
                .power_loss(&mut ChaCha8Rng::seed_from_u64(*fault_seed), *tear),
            other => unreachable!("{other:?} is not a restart"),
        }
        self.open = None;
        self.start().await
    }

    fn segments(&self) -> BTreeSet<u64> {
        segment_first_lsns_on(&self.fs)
            .unwrap_or_default()
            .into_iter()
            .collect()
    }
}

/// What the database may hold: `durable` plus any prefix of `pending`.
#[derive(Default)]
struct IndexModel {
    durable: Rows,
    pending: VecDeque<Mutation>,
    deleted: BTreeSet<u64>,
}

impl IndexModel {
    fn state(&self) -> Rows {
        let mut rows = self.durable.clone();
        self.pending.iter().for_each(|m| apply(m, &mut rows));
        rows
    }

    /// All but the newest `unsynced` mutations are durable.
    fn keep_pending(&mut self, unsynced: usize) {
        while self.pending.len() > unsynced {
            let mutation = self.pending.pop_front().expect("longer than unsynced");
            apply(&mutation, &mut self.durable);
        }
    }

    /// Adopts what a restart left. In Fast mode a power loss may keep any prefix of the
    /// pending mutations; every other restart keeps all of them.
    fn recover(&mut self, stored: &Rows, any_prefix: bool) -> Result<()> {
        let full = self.state();
        let mut prefix = self.durable.clone();
        let mut fits = *stored == full;
        if any_prefix && !fits {
            fits = prefix == *stored;
            for mutation in &self.pending {
                apply(mutation, &mut prefix);
                fits |= prefix == *stored;
            }
            ensure!(
                fits,
                "no acknowledged prefix: stored {stored:?}, durable {:?}, pending {:?}",
                self.durable,
                self.pending
            );
        }
        ensure!(fits, "lost records: stored {stored:?}, expected {full:?}");
        self.durable = stored.clone();
        self.pending.clear();
        Ok(())
    }
}

/// Compares the storage and every index query with `expected`. Returns the comparisons.
async fn check(io: &mut impl IndexIo, expected: &Rows) -> Result<usize> {
    let stored = io.inner().rows().await?;
    if let Some(slot) = shared_slot(&stored) {
        bail!("duplicate owner: of slot {slot:?} in {stored:?}");
    }
    ensure!(
        stored == *expected,
        "wrong records: stored {stored:?}, expected {expected:?}"
    );
    let mut checks = stored.len() + 1;
    let holding = |keep: &dyn Fn(&Row) -> bool| -> Vec<Row> {
        expected.values().filter(|r| keep(r)).copied().collect()
    };
    for tag in 0..TAGS {
        let mut found = io.by_tag(tag).await?;
        found.sort_by_key(|r| r.id);
        let want = holding(&|r| r.tag == tag);
        ensure!(
            found == want,
            "wrong index result: tag {tag} found {found:?}, expected {want:?}"
        );
        checks += 1;
    }
    for slot in (0..SLOTS).map(Some).chain([None]) {
        let found = io.by_slot(slot).await?;
        let want = holding(&|r| r.slot == slot);
        ensure!(
            found == want,
            "wrong index result: slot {slot:?} found {found:?}, expected {want:?}"
        );
        checks += 1;
    }
    let stats = io.inner().indexed().collection_stats::<Row>().await;
    let tags: BTreeSet<u8> = expected.values().map(|r| r.tag).collect();
    let want = (2 * expected.len(), expected.len() + tags.len());
    ensure!(
        (stats.total_entries, stats.unique_values) == want,
        "wrong index entries: {} entries of {} values, expected {want:?} for {expected:?}",
        stats.total_entries,
        stats.unique_values
    );
    Ok(checks + 1)
}

/// Every held value is still owned: another record cannot take it.
async fn check_ownership(io: &mut impl IndexIo, stored: &Rows) -> Result<usize> {
    for held in stored.values() {
        let row = Row {
            id: INTRUDER,
            ..*held
        };
        let op = IndexOp::Upsert(row);
        ensure!(
            !io.write(&op, &vec![(INTRUDER, Some(row))]).await?,
            "duplicate accepted: {row:?} took the slot of {held:?} after a restart"
        );
    }
    Ok(stored.len())
}

async fn step(
    io: &mut impl IndexIo,
    model: &mut IndexModel,
    op: &IndexOp,
    mode: Mode,
    counts: &mut OpCounts,
) -> Result<usize> {
    let mut checks = 0;
    let before = model.state();
    match op {
        IndexOp::Checkpoint => {
            io.inner().adapter().save_checkpoint_async().await?;
            model.keep_pending(0);
        }
        IndexOp::Compact => {
            io.inner().adapter().compact().await?;
        }
        IndexOp::Reopen | IndexOp::Crash | IndexOp::PowerLoss { .. } => {
            io.inner().restart(op).await?;
            let stored = io.inner().rows().await?;
            let lossy = mode == Mode::Fast && matches!(op, IndexOp::PowerLoss { .. });
            model.recover(&stored, lossy)?;
            checks += check_ownership(io, &stored).await?;
        }
        write => {
            // Nothing to act on: not counted as run.
            let Some(mutation) = write.mutation(&before) else {
                return Ok(0);
            };
            let mut after = before.clone();
            apply(&mutation, &mut after);
            let allowed = shared_slot(&after).is_none();
            let accepted = io.write(write, &mutation).await?;
            ensure!(
                accepted || !allowed,
                "valid write refused: {write:?} over {before:?}"
            );
            ensure!(
                allowed || !accepted,
                "duplicate accepted: {write:?} over {before:?}"
            );
            if accepted {
                note(&mutation, &before, &mut model.deleted, counts);
                model.pending.push_back(mutation);
                io.inner().acked();
            } else {
                *counts.entry("IndexRefused").or_default() += 1;
            }
        }
    }
    *counts.entry(op.name()).or_default() += 1;
    let unsynced = io.inner().unsynced();
    model.keep_pending(unsynced);
    Ok(checks + check(io, &model.state()).await?)
}

/// Counts value-changing updates and ids stored again after a delete.
fn note(mutation: &Mutation, before: &Rows, deleted: &mut BTreeSet<u64>, counts: &mut OpCounts) {
    for (id, row) in mutation {
        match (row, before.get(id)) {
            (Some(new), Some(old)) if (new.slot, new.tag) != (old.slot, old.tag) => {
                *counts.entry("IndexValueChanged").or_default() += 1;
            }
            (Some(_), None) if deleted.remove(id) => {
                *counts.entry("IndexReinserted").or_default() += 1;
            }
            (None, Some(_)) => drop(deleted.insert(*id)),
            _ => {}
        }
    }
}

/// Runs `ops` and a trailing reopen, checking after each. A finding is an
/// [`Outcome::SutError`] whose text before the first `:` names its kind.
pub async fn exercise(
    io: &mut impl IndexIo,
    ops: &[IndexOp],
    mode: Mode,
    counts: &mut OpCounts,
) -> Outcome {
    let mut model = IndexModel::default();
    let mut checks = 0;
    let mut segments = io.inner().segments();
    for (at, op) in ops.iter().enumerate() {
        match step(io, &mut model, op, mode, counts).await {
            Ok(n) => checks += n,
            Err(e) => return finding(at, op, &e),
        }
        let now = io.inner().segments();
        *counts.entry("IndexRolled").or_default() += now.difference(&segments).count() as u64;
        segments.extend(now);
    }
    let mut last = OpCounts::new();
    match step(io, &mut model, &IndexOp::Reopen, mode, &mut last).await {
        Ok(n) => checks += n,
        Err(e) => return finding(ops.len(), &IndexOp::Reopen, &e),
    }
    *counts.entry(FINAL_REOPEN).or_default() += 1;
    Outcome::Pass { checks }
}

fn finding(at: usize, op: &IndexOp, error: &anyhow::Error) -> Outcome {
    Outcome::SutError {
        at,
        op: Op::Index(op.clone()),
        error: format!("{error:#}"),
    }
}
