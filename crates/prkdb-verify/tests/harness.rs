//! Phase 1 gate tests (Task 1.8): prove the crash/restart harness can itself
//! fail, that the blocking profile is green on current code, and that the
//! discovery profile no longer finds STO-01 (checkpoint recovery dropped
//! pre-checkpoint keys until Task 2.8a).
//!
//! These are NOT the harness unit self-tests in `self_test.rs` (which prove
//! the runner/checker/minimizer correctly detect and shrink each class of
//! finding using small, fast, deterministic wrappers). This file exercises
//! the real WAL storage end to end and is the actual Phase 1 gate. From Task
//! 2.10b it runs the WAL adapter on `FaultFs` (`FaultSut`), so the blocking
//! profile's `PowerLoss` ops are real simulated power cuts, in both Durable and
//! Fast mode. From Task 2.18a the blocking profile also checkpoints and compacts,
//! and its gate runs the typed collection API on the same adapter (`TypedSut`).

use prkdb_verify::faultfs::Tear;
use prkdb_verify::model::{Key, Mode, Value};
use prkdb_verify::ops::{Op, Profile};
use prkdb_verify::runner::{run, run_seeds, Failure, Outcome, RunConfig};
use prkdb_verify::sut::{FaultSut, Sut, TypedSut};

/// Wraps a `FaultSut`, silently dropping every 10th `put` (acking it to the
/// caller/model without ever writing it to storage) — a lossy implementation
/// the harness must catch. This is the Phase 1 gate's meta-test: if the
/// harness can't catch this, it can't be trusted to catch anything else.
struct LossySut {
    inner: FaultSut,
    put_count: u64,
}

#[async_trait::async_trait]
impl Sut for LossySut {
    async fn put(&mut self, k: &Key, v: &Value) -> anyhow::Result<()> {
        self.put_count += 1;
        if self.put_count.is_multiple_of(10) {
            // Ack without writing: the model believes this put succeeded, but
            // storage never saw it.
            return Ok(());
        }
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
    async fn compact(&mut self) -> anyhow::Result<()> {
        self.inner.compact().await
    }
    async fn power_loss(&mut self, tear: Tear, fault_seed: u64) -> anyhow::Result<()> {
        self.inner.power_loss(tear, fault_seed).await
    }
}

/// The Phase 1 gate's meta-test: a SUT that drops every 10th put must be
/// caught by the harness as a finding. If this test can't fail, the harness
/// can't be trusted to gate anything else.
#[tokio::test(flavor = "multi_thread")]
async fn meta_harness_catches_a_lossy_sut() {
    let make = || async {
        Ok(LossySut {
            inner: FaultSut::new(Mode::Durable).await?,
            put_count: 0,
        })
    };
    let report = run_seeds(make, 0, 30, 60, Profile::Blocking)
        .await
        .expect("harness error");
    let failure = report
        .failure
        .expect("expected the lossy SUT (drops every 10th put) to be caught as a finding");
    assert!(
        matches!(failure.outcome, Outcome::Mismatch { .. }),
        "expected a Mismatch finding for the dropped put, got {:?}",
        failure.outcome
    );
}

/// Every keyed op kind of `report`'s run executed: PowerLoss, Checkpoint and Compact
/// above all, which only the blocking profile's gate exercises under power loss.
fn assert_blocking_kinds_ran(report: &prkdb_verify::runner::Report) {
    for kind in ["PowerLoss", "Checkpoint", "Compact"] {
        assert!(
            report.op_counts.get(kind).copied().unwrap_or(0) > 0,
            "{kind} never ran: {:?}",
            report.op_counts
        );
    }
    assert!(
        report.missing_op_kinds(Profile::Blocking).is_empty(),
        "blocking kinds never executed: {:?}",
        report.missing_op_kinds(Profile::Blocking)
    );
}

/// The blocking profile (Put/Delete/Reopen/Crash/PowerLoss/Checkpoint/Compact over the
/// typed collections, plus the stream sequence) must be green on current code in
/// Durable mode: no findings, a non-vacuous number of checks performed, and every
/// keyed op kind executed.
#[tokio::test(flavor = "multi_thread")]
async fn blocking_profile_is_green_on_current_code() {
    let cfg = RunConfig {
        first_seed: 0,
        seeds: 20,
        ops: 60,
        profile: Profile::Blocking,
        mode: Mode::Durable,
        repro_attempts: 1,
    };
    let report = run(|| TypedSut::new(Mode::Durable), &cfg)
        .await
        .expect("harness error");
    assert!(
        report.failure.is_none(),
        "blocking profile found a failure on current code: {:?}",
        report.failure
    );
    assert!(
        report.checks > report.stream_checks,
        "vacuous run: no keyed comparisons were performed"
    );
    assert_blocking_kinds_ran(&report);
}

/// True only for STO-01's own shape: a minimized sequence containing a
/// `Checkpoint` after which an acknowledged key comes back missing. A checkpoint
/// that errors, or restores a stale value, is a different bug and must not keep
/// this tripwire green after STO-01 is fixed.
fn is_sto01(failure: &Failure) -> bool {
    failure.ops.iter().any(|op| matches!(op, Op::Checkpoint))
        && matches!(
            &failure.outcome,
            Outcome::Mismatch { mismatch, .. }
                if mismatch.expected.is_some() && mismatch.actual.is_none()
        )
}

/// STO-01 regression (was the discovery tripwire): the discovery profile, which includes
/// `Checkpoint`, finds no checkpoint-shaped loss.
#[tokio::test(flavor = "multi_thread")]
async fn discovery_profile_checkpoint_keeps_every_key() {
    // Discovery includes `PowerLoss`, which only the `FaultFs`-backed SUTs support.
    let report = run_seeds(
        || TypedSut::new(Mode::Durable),
        0,
        100,
        60,
        Profile::Discovery,
    )
    .await
    .expect("harness error");
    if let Some(f) = &report.failure {
        assert!(
            !is_sto01(f),
            "STO-01 is back: seed {} ops {:?}",
            f.seed,
            f.ops
        );
        panic!("discovery found a different failure; record it in the ledger: {f:?}");
    }
    assert!(report.checks > 0, "vacuous run");
}

/// Op coverage is reported: a green run must show which op kinds actually
/// executed, so a disabled op can't hide behind a passing report.
#[tokio::test(flavor = "multi_thread")]
async fn report_counts_ops_per_kind() {
    let report = run_seeds(
        || FaultSut::new(Mode::Durable),
        0,
        20,
        60,
        Profile::Blocking,
    )
    .await
    .expect("harness error");
    assert!(report.failure.is_none(), "{:?}", report.failure);
    assert!(report.op_counts.get("Put").copied().unwrap_or(0) > 0);
    assert!(report.op_counts.get("Reopen").copied().unwrap_or(0) > 0);
    assert!(
        report.missing_op_kinds(Profile::Blocking).is_empty(),
        "blocking kinds never executed: {:?} (counts {:?})",
        report.missing_op_kinds(Profile::Blocking),
        report.op_counts
    );
    // From Task 2.18a a blocking run executes every keyed kind Discovery enables.
    assert!(
        report.missing_op_kinds(Profile::Discovery).is_empty(),
        "{:?}",
        report.missing_op_kinds(Profile::Discovery)
    );
    let formatted = report.format_op_counts();
    assert!(formatted.starts_with("Put:"), "{formatted}");
    assert!(formatted.contains("Checkpoint:"), "{formatted}");
}

/// A Fast-mode SUT that loses data it had already synced must be caught: the checker
/// may only accept prefixes that start at the last durable point.
struct ForgetsSyncedKey {
    inner: FaultSut,
}

#[async_trait::async_trait]
impl Sut for ForgetsSyncedKey {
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
    async fn compact(&mut self) -> anyhow::Result<()> {
        self.inner.compact().await
    }
    async fn power_loss(&mut self, tear: Tear, fault_seed: u64) -> anyhow::Result<()> {
        self.inner.power_loss(tear, fault_seed).await?;
        // Simulates a WAL that discarded synced data: key 0 vanishes whatever the model says.
        self.inner.delete(&prkdb_verify::ops::key(0)).await
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn fast_mode_checker_catches_lost_synced_data() {
    let cfg = RunConfig {
        first_seed: 0,
        seeds: 40,
        ops: 60,
        profile: Profile::Blocking,
        mode: Mode::Fast,
        repro_attempts: 1,
    };
    let report = run(
        || async {
            Ok(ForgetsSyncedKey {
                inner: FaultSut::new(Mode::Fast).await?,
            })
        },
        &cfg,
    )
    .await
    .expect("harness error");
    let f = report
        .failure
        .expect("a SUT that loses synced data must be caught in Fast mode");
    assert!(
        f.ops.iter().any(|o| matches!(o, Op::PowerLoss { .. })),
        "{:?}",
        f.ops
    );
}

#[test]
fn blocking_profile_includes_power_loss() {
    assert!(
        (0..20).any(|s| prkdb_verify::ops::generate(s, 200, Profile::Blocking)
            .iter()
            .any(|o| matches!(o, Op::PowerLoss { .. })))
    );
    assert!(
        (0..50).all(|s| !prkdb_verify::ops::generate(s, 200, Profile::Core)
            .iter()
            .any(|o| matches!(o, Op::PowerLoss { .. }))),
        "Core stays the Phase 1 op set"
    );
}

/// The blocking profile must be green in Fast mode too: whatever a power loss
/// takes, what survives is one prefix of the acknowledged writes, no shorter
/// than the last point the model knows was synced.
#[tokio::test(flavor = "multi_thread")]
async fn blocking_profile_is_green_in_fast_mode() {
    let cfg = RunConfig {
        first_seed: 0,
        seeds: 20,
        ops: 60,
        profile: Profile::Blocking,
        mode: Mode::Fast,
        repro_attempts: 1,
    };
    let report = run(|| TypedSut::new(Mode::Fast), &cfg)
        .await
        .expect("harness error");
    assert!(report.failure.is_none(), "{:?}", report.failure);
    assert_blocking_kinds_ran(&report);
    assert!(
        report.segment_rolls.unwrap_or(0) > 0,
        "no segment ever rolled: {:?}",
        report.segment_rolls
    );
}

/// Review H1: the gate's default sequence length (80 ops) must cross segment
/// boundaries, or roll-time syncs and multi-segment recovery go untested (a
/// WAL that skipped the old segment's sync on roll stayed green when no seed
/// ever rolled). Every seed here must roll, and several times on average.
#[tokio::test(flavor = "multi_thread")]
async fn a_default_length_seed_rolls_segments() {
    for mode in [Mode::Durable, Mode::Fast] {
        let mut total = 0;
        for seed in 0..20 {
            let cfg = RunConfig {
                first_seed: seed,
                seeds: 1,
                ops: 80,
                profile: Profile::Blocking,
                mode,
                repro_attempts: 1,
            };
            let report = run(|| FaultSut::new(mode), &cfg)
                .await
                .expect("harness error");
            assert!(report.failure.is_none(), "{:?}", report.failure);
            let rolls = report
                .segment_rolls
                .expect("FaultSut must report segment counts");
            assert!(rolls > 0, "{mode:?} seed {seed} never rolled a segment");
            total += rolls;
        }
        assert!(total >= 60, "{mode:?}: only {total} rolls in 20 seeds");
    }
}

#[test]
fn blocking_profile_checkpoints_and_compacts() {
    let ops: Vec<Op> = (0..20)
        .flat_map(|s| prkdb_verify::ops::generate(s, 200, Profile::Blocking))
        .collect();
    assert!(ops.iter().any(|o| matches!(o, Op::Checkpoint)));
    assert!(ops.iter().any(|o| matches!(o, Op::Compact)));
    assert!(
        ops.iter()
            .any(|o| matches!(o, Op::Put(k, _) if k[0] == b'a'))
            && ops
                .iter()
                .any(|o| matches!(o, Op::Put(k, _) if k[0] == b'b')),
        "both collections"
    );
}

/// Rewrites a harness key into collection `a`, so collections `a` and `b` collide.
fn in_collection_a(k: &Key) -> Key {
    let mut k = k.clone();
    k[0] = b'a';
    k
}

/// KEY-01 through the harness: a SUT that ignores the collection must be caught.
struct IgnoresCollection {
    inner: TypedSut,
}

#[async_trait::async_trait]
impl Sut for IgnoresCollection {
    async fn put(&mut self, k: &Key, v: &Value) -> anyhow::Result<()> {
        self.inner.put(&in_collection_a(k), v).await
    }
    async fn delete(&mut self, k: &Key) -> anyhow::Result<()> {
        self.inner.delete(&in_collection_a(k)).await
    }
    async fn get(&mut self, k: &Key) -> anyhow::Result<Option<Value>> {
        self.inner.get(&in_collection_a(k)).await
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
    async fn compact(&mut self) -> anyhow::Result<()> {
        self.inner.compact().await
    }
    async fn power_loss(&mut self, tear: Tear, fault_seed: u64) -> anyhow::Result<()> {
        self.inner.power_loss(tear, fault_seed).await
    }
    fn unsynced_acked(&self) -> Option<u64> {
        self.inner.unsynced_acked()
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn typed_harness_catches_colliding_collections() {
    let cfg = RunConfig {
        first_seed: 0,
        seeds: 30,
        ops: 60,
        profile: Profile::Blocking,
        mode: Mode::Durable,
        repro_attempts: 1,
    };
    let report = run(
        || async {
            Ok(IgnoresCollection {
                inner: TypedSut::new(Mode::Durable).await?,
            })
        },
        &cfg,
    )
    .await
    .expect("harness error");
    let failure = report
        .failure
        .expect("a SUT that mixes collections a and b must be caught");
    assert!(
        matches!(&failure.outcome, Outcome::Mismatch { .. }),
        "expected a value mismatch from the collision, got {:?}",
        failure.outcome
    );
}

/// Positive control for KEY-01: equal ids in collections `a` and `b` stay two records,
/// across every kind of restart.
#[tokio::test(flavor = "multi_thread")]
async fn typed_collections_with_equal_ids_stay_apart() {
    for mode in [Mode::Durable, Mode::Fast] {
        let mut sut = TypedSut::new(mode).await.unwrap();
        let (a, b) = (prkdb_verify::ops::key(1), prkdb_verify::ops::key(9));
        assert_eq!((a[0], a[2]), (b'a', 1));
        assert_eq!((b[0], b[2]), (b'b', 1));
        sut.put(&a, &b"in a".to_vec()).await.unwrap();
        sut.put(&b, &b"in b".to_vec()).await.unwrap();
        sut.checkpoint().await.unwrap();
        for step in 0..3 {
            match step {
                0 => sut.reopen().await.unwrap(),
                1 => sut.crash().await.unwrap(),
                _ => sut.power_loss(Tear::None, 7).await.unwrap(),
            }
            assert_eq!(sut.get(&a).await.unwrap(), Some(b"in a".to_vec()));
            assert_eq!(sut.get(&b).await.unwrap(), Some(b"in b".to_vec()));
        }
    }
}

/// Restarts release the data-directory lock without waiting: every reopen, crash and
/// power loss succeeds on its single open attempt, and while the database is open a
/// second instance on the same disk is refused as `Locked`.
#[tokio::test(flavor = "multi_thread")]
async fn typed_sut_restarts_release_the_lock_deterministically() {
    use prkdb_types::error::StorageError;
    for mode in [Mode::Durable, Mode::Fast] {
        let mut sut = TypedSut::new(mode).await.unwrap();
        for i in 0..30u8 {
            let k = prkdb_verify::ops::key(i % prkdb_verify::ops::KEY_SPACE);
            sut.put(&k, &vec![i]).await.unwrap();
            match i % 3 {
                0 => sut.reopen().await,
                1 => sut.crash().await,
                _ => sut.power_loss(Tear::None, u64::from(i)).await,
            }
            .unwrap_or_else(|e| panic!("{mode:?} restart {i} did not reopen at once: {e:#}"));
            let Err(err) = sut.open_second_instance().await else {
                panic!("{mode:?}: a second instance opened the locked data directory");
            };
            assert!(
                matches!(
                    err.downcast_ref::<StorageError>(),
                    Some(StorageError::Locked(_))
                ),
                "{err:#}"
            );
        }
    }
}

/// Tripwire for KEY-02's write path (Task 2.17): on this base `IndexedStorage::upsert`
/// overwrites a record as a delete and a separate insert, so a Fast power cut that tears
/// between them loses a record whose previous value was already durable (here made
/// durable by collection `b`'s synced event). No prefix of the acknowledged writes
/// explains a missing record. Found by `cargo xtask verify --profile blocking --mode fast
/// --seed 16` (minimized). Task 2.17's single-frame `IndexedStorage` writes
/// (`every_indexed_write_is_one_wal_frame`) remove the loss: this test then fails, and
/// becomes the regression test asserting `is_pass()`.
#[tokio::test(flavor = "multi_thread")]
async fn typed_upsert_torn_by_power_loss_loses_the_record_tripwire() {
    let a7 = prkdb_verify::ops::key(7);
    let ops = vec![
        Op::Put(a7.clone(), b"v16-23".to_vec()),
        Op::Put(prkdb_verify::ops::key(8), b"v16-46".to_vec()),
        Op::Put(a7.clone(), b"v16-75".to_vec()),
        Op::PowerLoss {
            tear: Tear::Prefix,
            fault_seed: 8_058_716_532_553_726_203,
        },
    ];
    let mut sut = TypedSut::new(Mode::Fast).await.unwrap();
    let outcome = prkdb_verify::runner::run_ops(&mut sut, &ops, Mode::Fast)
        .await
        .expect("harness error");
    match &outcome {
        Outcome::Mismatch { mismatch, .. } => {
            assert_eq!(mismatch.key, a7);
            assert_eq!(mismatch.actual, None, "{mismatch:?}");
            assert!(
                mismatch.acceptable.iter().all(Option::is_some),
                "{mismatch:?}"
            );
        }
        other => panic!(
            "the torn two-frame upsert no longer loses the record: if Task 2.17 merged, \
             turn this tripwire into a regression test asserting a pass ({other:?})"
        ),
    }
}

mod streams {
    use super::*;
    use prkdb::stream_log::{AppendAck, EventSeq, ReadBatch, Record, StartAt};
    use prkdb_core::wal::frame::{encode_frame, FrameKind};
    use prkdb_core::wal::records::{RecordBatch, RECORDS_HEADER_LEN};
    use prkdb_core::wal::{CompressionConfig, CompressionType};
    use prkdb_types::error::StorageError;
    use prkdb_verify::stream_sut::{exercise, Size, StreamIo, StreamOp, StreamSut};

    #[tokio::test]
    async fn stream_profile_emits_every_op() {
        let cfg = RunConfig {
            first_seed: 0,
            seeds: 4,
            ops: 80,
            mode: Mode::Fast,
            profile: Profile::Stream,
            repro_attempts: 1,
        };
        let r = run(|| FaultSut::new(Mode::Fast), &cfg).await.unwrap();
        assert!(r.failure.is_none(), "{:?}", r.failure);
        for name in [
            "StreamAppend",
            "StreamRead",
            "AdvanceClock",
            "Retain",
            "Roll",
            "Crash",
            "Reopen",
            "PowerLoss",
            "ChangeFeed",
        ] {
            assert!(
                r.op_counts.get(name).copied().unwrap_or_default() > 0,
                "missing {name}"
            );
        }
        assert!(r.segment_rolls.unwrap() > 0 && r.checks > 0);
    }

    #[tokio::test]
    async fn blocking_checks_both_feeds_across_fast_power_loss() {
        let cfg = RunConfig {
            first_seed: 0,
            seeds: 8,
            ops: 80,
            mode: Mode::Fast,
            profile: Profile::Blocking,
            repro_attempts: 1,
        };
        let r = run(|| FaultSut::new(Mode::Fast), &cfg).await.unwrap();
        assert!(r.failure.is_none(), "{:?}", r.failure);
        for name in [
            "PowerLoss",
            "ChangeFeed",
            "StreamPowerLoss",
            "StreamRolled",
            "StreamRetained",
            "StreamRefill",
        ] {
            assert!(
                r.op_counts.get(name).copied().unwrap_or_default() > 0,
                "missing {name}"
            );
        }
    }

    enum Bug {
        DropTenth,
        Renumber,
        IgnoreFloor,
    }
    struct Broken {
        real: StreamSut,
        bug: Bug,
        count: usize,
    }
    #[async_trait::async_trait]
    impl StreamIo for Broken {
        fn inner(&self) -> &StreamSut {
            &self.real
        }
        fn inner_mut(&mut self) -> &mut StreamSut {
            &mut self.real
        }
        async fn append(&mut self, p: u32, rows: Vec<Record>) -> Result<AppendAck, StorageError> {
            self.count += 1;
            if matches!(self.bug, Bug::DropTenth) && self.count.is_multiple_of(10) {
                return Ok(AppendAck {
                    lsn: self.real.log(p).next_offset().raw() >> 16,
                    count: rows.len() as u32,
                });
            }
            self.real.append(p, rows).await
        }
        async fn read(&self, p: u32, from: StartAt) -> Result<ReadBatch, StorageError> {
            let mut result = self.real.read(p, from).await;
            if let Ok(batch) = &mut result {
                if matches!(self.bug, Bug::Renumber) && self.real.restarts() > 0 {
                    for r in &mut batch.records {
                        r.offset = EventSeq::from_raw(r.offset.raw() + 1);
                    }
                }
            }
            if matches!(self.bug, Bug::IgnoreFloor)
                && matches!(from,StartAt::Offset(x) if x<self.real.log(p).earliest())
            {
                return self.real.read(p, StartAt::Earliest).await;
            }
            result
        }
    }
    async fn witness(bug: Bug, ops: Vec<StreamOp>, reason: &str) {
        let mut wrapped = Broken {
            real: StreamSut::new(Mode::Durable).await.unwrap(),
            bug,
            count: 0,
        };
        let out = exercise(&mut wrapped, &ops, Mode::Durable, &mut Default::default()).await;
        assert!(
            matches!(&out, Outcome::SutError{error,..} if error.contains(reason)),
            "{out:?}"
        );
    }
    fn append() -> StreamOp {
        StreamOp::Append {
            partition: 0,
            n: 1,
            size: Size::Small,
            tag: 42,
            keys: true,
            headers: true,
        }
    }
    #[tokio::test]
    async fn stream_checker_catches_dropped_tenth_ack() {
        witness(Bug::DropTenth, vec![append(); 10], "end").await;
    }
    #[tokio::test]
    async fn stream_checker_catches_renumber_after_reopen() {
        witness(Bug::Renumber, vec![append(), StreamOp::Reopen], "offset").await;
    }
    #[tokio::test]
    async fn stream_checker_catches_missing_floor_check() {
        witness(
            Bug::IgnoreFloor,
            vec![append(), StreamOp::AdvanceClock(1000), StreamOp::Retain],
            "below floor",
        )
        .await;
    }

    async fn malformed(compress: bool) {
        let batch = RecordBatch {
            append_time_ms: 1,
            records: vec![Record {
                key: Some(vec![1]),
                value: vec![7; 4096],
                headers: vec![("a".into(), vec![])],
            }],
        };
        let good = batch.encode(&CompressionConfig::none()).unwrap();
        // Keep the outer header, compression and CRC valid. Only a reader
        // walking the actual record fields can distinguish these mutations.
        for fault in ["valid", "flags", "length", "utf8", "trailing"] {
            let mut payload = good.clone();
            match fault {
                "flags" => payload[RECORDS_HEADER_LEN] |= 0x80,
                "length" => payload[RECORDS_HEADER_LEN + 1..RECORDS_HEADER_LEN + 5].fill(0xff),
                "utf8" => {
                    let name = payload.len() - 5;
                    assert_eq!(payload[name], b'a');
                    payload[name] = 0xff;
                }
                "trailing" => {
                    payload.push(0);
                    let len = (payload.len() - RECORDS_HEADER_LEN) as u32;
                    payload[2..6].copy_from_slice(&len.to_le_bytes());
                }
                _ => {}
            }
            if compress {
                let packed = prkdb_core::wal::compression::compress(
                    &payload[RECORDS_HEADER_LEN..],
                    &CompressionConfig::default(),
                )
                .unwrap();
                payload.truncate(RECORDS_HEADER_LEN);
                payload[1] = CompressionType::Lz4 as u8;
                payload.extend(packed);
            }
            let mut frame = vec![];
            encode_frame(&mut frame, 1, FrameKind::Records, &payload);
            prkdb_verify::fuzz_entry::fix_frame_crcs(&mut frame);
            prkdb_verify::fuzz_entry::frame_decode(&frame);
            let sut = StreamSut::from_frame(&frame)
                .await
                .expect("header-only open");
            let check = sut.check_frame(batch.clone()).await;
            if fault == "valid" {
                assert_eq!(check.unwrap(), 2);
            } else {
                let err = check.unwrap_err();
                assert!(
                    err.downcast_ref::<StorageError>().is_some(),
                    "expected decoder failure for {fault}, got {err}"
                );
            }
        }
    }
    #[tokio::test]
    async fn stream_verifier_rejects_crc_valid_malformed_records_body() {
        malformed(false).await;
    }
    #[tokio::test]
    async fn stream_verifier_rejects_crc_valid_malformed_compressed_records_body() {
        malformed(true).await;
    }
}
