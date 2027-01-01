//! Task 2.18b: secondary indexes and unique values across restarts and power loss, and
//! proof that the harness reports each way of breaking them.

use prkdb::catalog::Catalog;
use prkdb::keys::encode_record_key;
use prkdb_types::storage::StorageAdapter;
use prkdb_verify::checker::IndexFault;
use prkdb_verify::faultfs::Tear;
use prkdb_verify::index_sut::{exercise, generate, IndexIo, IndexOp, IndexSut, Mutation, Row};
use prkdb_verify::model::{Key, Mode, Value};
use prkdb_verify::ops::{self, Op, Profile};
use prkdb_verify::runner::{run, run_ops, OpCounts, Outcome, RunConfig, INDEX_QUERIES};
use prkdb_verify::sut::{Sut, TypedSut};
use std::collections::BTreeSet;
use std::sync::Arc;

const MODES: [Mode; 2] = [Mode::Durable, Mode::Fast];

fn config(profile: Profile, mode: Mode) -> RunConfig {
    RunConfig {
        first_seed: 0,
        seeds: 20,
        ops: 80,
        profile,
        mode,
        repro_attempts: 1,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn index_profile_is_green() {
    for mode in MODES {
        let report = run(|| TypedSut::new(mode), &config(Profile::Index, mode))
            .await
            .unwrap();
        assert!(report.failure.is_none(), "{mode:?}: {:?}", report.failure);
        assert!(report.checks > 0);
        let missing = report.missing_op_kinds(Profile::Index);
        assert!(missing.is_empty(), "{mode:?}: never happened: {missing:?}");
    }
}

/// The typed blocking runs compare collection `a`'s index too, with unchanged operations.
#[tokio::test(flavor = "multi_thread")]
async fn blocking_profile_checks_secondary_indexes() {
    for mode in MODES {
        let report = run(|| TypedSut::new(mode), &config(Profile::Blocking, mode))
            .await
            .unwrap();
        assert!(report.failure.is_none(), "{mode:?}: {:?}", report.failure);
        assert!(report.op_counts.get(INDEX_QUERIES).copied().unwrap_or(0) > 0);
    }
}

fn digest(profile: Profile) -> u64 {
    let mut digest: u64 = 0xcbf2_9ce4_8422_2325;
    for seed in 0..32 {
        for op in ops::generate(seed, 80, profile) {
            for byte in format!("{op:?}").bytes() {
                digest = (digest ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3);
            }
        }
    }
    digest
}

/// Pinned from `4664dd8`, before the index workload existed.
#[test]
fn the_index_workload_leaves_every_other_sequence_unchanged() {
    assert_eq!(
        [Profile::Core, Profile::Blocking, Profile::Discovery].map(digest),
        [
            14_460_179_396_328_909_281,
            11_339_819_969_809_032_589,
            2_815_953_855_784_577_215
        ]
    );
}

/// One way of breaking the indexes under a harness that must notice.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Bug {
    None,
    /// A batch reaches the log as one frame per record.
    SplitBatch,
    /// A delete that leaves the record's index entries.
    StaleEntry,
    /// A refused duplicate is stored anyway.
    StoresRefused,
    /// A duplicate is accepted.
    AcceptsDuplicate,
    /// A query misses a record.
    MissesRecord,
}

struct Broken {
    sut: IndexSut,
    bug: Bug,
}

impl Broken {
    /// The storage key of `id`, for writes that go around the index.
    async fn key(&self, id: u64) -> Vec<u8> {
        let catalog = Catalog::new(Arc::new(self.sut.adapter().clone()), vec![]);
        let coll = catalog.lookup_for::<Row>().await.unwrap().unwrap();
        encode_record_key(&[], coll, &id).unwrap()
    }
}

#[async_trait::async_trait]
impl IndexIo for Broken {
    fn inner(&mut self) -> &mut IndexSut {
        &mut self.sut
    }
    async fn write(&mut self, op: &IndexOp, mutation: &Mutation) -> anyhow::Result<bool> {
        match (self.bug, op) {
            (Bug::SplitBatch, IndexOp::InsertBatch(rows)) => {
                for row in rows {
                    if !self
                        .sut
                        .write_rows(&IndexOp::Upsert(*row), &vec![(row.id, Some(*row))])
                        .await?
                    {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            (Bug::StaleEntry, IndexOp::Delete(id)) => {
                let key = self.key(*id).await;
                self.sut.adapter().delete(&key).await?;
                Ok(true)
            }
            (Bug::StoresRefused | Bug::AcceptsDuplicate, IndexOp::Upsert(row)) => {
                let accepted = self.sut.write_rows(op, mutation).await?;
                if !accepted {
                    let key = self.key(row.id).await;
                    let bytes = serde_json::to_vec(row)?;
                    self.sut.adapter().put(&key, &bytes).await?;
                }
                Ok(accepted || self.bug == Bug::AcceptsDuplicate)
            }
            _ => self.sut.write_rows(op, mutation).await,
        }
    }
    async fn by_tag(&mut self, tag: u8) -> anyhow::Result<Vec<Row>> {
        let mut found = self.sut.by_tag(tag).await?;
        if self.bug == Bug::MissesRecord {
            found.pop();
        }
        Ok(found)
    }
}

fn row(id: u64, slot: Option<u8>) -> Row {
    Row {
        id,
        slot,
        tag: 0,
        version: 0,
    }
}

/// The finding `ops` give under `bug`; the same operations pass without it.
async fn finding(bug: Bug, ops: &[IndexOp], mode: Mode) -> Option<String> {
    for bug in [Bug::None, bug] {
        let sut = IndexSut::new(mode).await.unwrap();
        let outcome = exercise(&mut Broken { sut, bug }, ops, mode, &mut OpCounts::new()).await;
        match outcome {
            Outcome::Pass { .. } => {}
            Outcome::SutError { error, .. } if bug != Bug::None => return Some(error),
            other => panic!("{bug:?} on {ops:?}: {other:?}"),
        }
    }
    None
}

#[tokio::test(flavor = "multi_thread")]
async fn the_index_harness_catches_each_broken_index() {
    let two = [IndexOp::Upsert(row(1, None)), IndexOp::Upsert(row(2, None))];
    for (bug, ops, kind) in [
        (
            Bug::StaleEntry,
            vec![IndexOp::Upsert(row(1, None)), IndexOp::Delete(1)],
            "wrong index entries:",
        ),
        (Bug::StoresRefused, two.to_vec(), "duplicate owner:"),
        (Bug::AcceptsDuplicate, two.to_vec(), "duplicate accepted:"),
        (Bug::MissesRecord, two[..1].to_vec(), "wrong index result:"),
    ] {
        for mode in MODES {
            let found = finding(bug, &ops, mode).await;
            let found = found.unwrap_or_else(|| panic!("{bug:?} was not caught"));
            assert!(found.starts_with(kind), "{bug:?}: {found}");
        }
    }
}

/// Fast mode may lose a batch, but only as a whole.
#[tokio::test(flavor = "multi_thread")]
async fn the_index_harness_catches_a_batch_torn_by_power_loss() {
    let mut caught = 0;
    for fault_seed in 0..40 {
        let ops = [
            IndexOp::Upsert(row(1, Some(1))),
            IndexOp::Checkpoint,
            IndexOp::InsertBatch(vec![row(2, Some(2)), row(3, Some(3)), row(4, Some(4))]),
            IndexOp::PowerLoss {
                tear: Tear::Prefix,
                fault_seed,
            },
        ];
        if let Some(found) = finding(Bug::SplitBatch, &ops, Mode::Fast).await {
            assert!(found.starts_with("no acknowledged prefix:"), "{found}");
            caught += 1;
        }
    }
    assert!(caught > 0, "no power loss tore the split batch");
}

/// `TypedSut` with collection `a`'s index broken.
struct BrokenTyped {
    inner: TypedSut,
    stale: bool,
}

#[async_trait::async_trait]
impl Sut for BrokenTyped {
    async fn put(&mut self, k: &Key, v: &Value) -> anyhow::Result<()> {
        self.inner.put(k, v).await
    }
    async fn delete(&mut self, k: &Key) -> anyhow::Result<()> {
        self.inner.delete(k).await
    }
    async fn get(&mut self, k: &Key) -> anyhow::Result<Option<Value>> {
        self.inner.get(k).await
    }
    async fn reopen(&mut self) -> anyhow::Result<()> {
        self.inner.reopen().await
    }
    async fn crash(&mut self) -> anyhow::Result<()> {
        self.inner.crash().await
    }
    async fn checkpoint(&mut self) -> anyhow::Result<()> {
        self.inner.checkpoint().await
    }
    async fn index_query(&mut self, tag: u8) -> anyhow::Result<Option<BTreeSet<Key>>> {
        let mut found = self.inner.index_query(tag).await?;
        if !self.stale {
            found.as_mut().unwrap().clear();
        }
        Ok(found)
    }
    async fn index_entries(&mut self) -> anyhow::Result<Option<usize>> {
        let entries = self.inner.index_entries().await?;
        Ok(entries.map(|n| n + usize::from(self.stale)))
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn typed_runs_catch_a_wrong_or_stale_index() {
    let ops = [Op::Put(ops::key(0), b"v".to_vec()), Op::Crash];
    for stale in [false, true] {
        let mode = Mode::Durable;
        let mut inner = TypedSut::new(mode).await.unwrap();
        let control = run_ops(&mut inner, &ops, mode).await.unwrap();
        assert!(control.is_pass(), "{control:?}");
        let inner = TypedSut::new(mode).await.unwrap();
        let outcome = run_ops(&mut BrokenTyped { inner, stale }, &ops, mode)
            .await
            .unwrap();
        let Outcome::IndexMismatch { at: 1, fault, .. } = &outcome else {
            panic!("{outcome:?}");
        };
        assert_eq!(stale, matches!(fault, IndexFault::Entries { .. }));
    }
}

#[test]
fn index_sequences_are_reproducible() {
    assert_eq!(generate(7, 200), generate(7, 200));
    assert_ne!(generate(7, 200), generate(8, 200));
}
