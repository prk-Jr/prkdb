//! Runs op sequences against a fresh SUT, checks after every restart op, and
//! shrinks failing sequences.
//!
//! SUT failures (a `put`/`delete`/`checkpoint` erroring, a `reopen`/`crash`
//! failing to come back up, or a post-restart `get` erroring or disagreeing
//! with the model) are *findings*: they're reported in [`Outcome`], not
//! propagated as `Err`. Only genuine harness bugs (e.g. `tempfile::tempdir()`
//! failing) are allowed to surface as `anyhow::Result::Err` — and so is a SUT
//! returning [`Unsupported`], which means the profile asked for an op this SUT
//! cannot do: a misconfigured run, not a bug in the SUT.

use crate::checker::{
    check_after_power_loss, check_durable, check_event_stream, check_index, emit_and_check,
    CheckOutcome, EmitOutcome, EventCheck, IndexCheck, IndexFault, Mismatch,
};
use crate::model::{EventFault, EventHistory, Mode, Model, Value};
use crate::ops::{generate, Op, Profile, OP_KIND_NAMES};
use crate::sut::{Sut, Unsupported};
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;

/// Executed ops per kind name (see [`Op::kind_name`]), plus [`FINAL_REOPEN`].
pub type OpCounts = BTreeMap<&'static str, u64>;

/// The [`OpCounts`] key for the implicit trailing reopen every sequence gets.
/// Deliberately not `"Reopen"`: it must not satisfy the vacuity check for
/// explicit `Reopen` ops.
pub const FINAL_REOPEN: &str = "Reopen(final)";

/// The [`OpCounts`] key for matched secondary-index queries ([`check_index`]). Not part of
/// [`Report::checks`]: a run on a SUT without an index has none.
pub const INDEX_QUERIES: &str = "IndexQuery";

/// What happened when running a sequence of ops against a SUT.
#[derive(Debug)]
pub enum Outcome {
    /// The whole sequence ran clean. `checks` is the total number of key
    /// comparisons performed across every restart-triggered check (see
    /// [`Report::checks`]).
    Pass { checks: usize },
    /// A post-restart check found a value that disagreed with the model.
    Mismatch {
        /// Index into the op sequence of the restart (`Reopen`/`Crash`/`PowerLoss`) whose
        /// check produced this mismatch, or `ops.len()` for the implicit
        /// trailing reopen every sequence gets.
        at: usize,
        /// The restart op that preceded (and triggered) this check.
        after: Op,
        mismatch: Mismatch,
    },
    /// The event stream broke a rule (Task 2.21): around an `Emit`, or in the check after a
    /// restart, power loss, checkpoint or compaction.
    EventMismatch {
        /// Index into the op sequence of the op whose check found it, or `ops.len()`
        /// for the implicit trailing reopen.
        at: usize,
        /// That op.
        after: Op,
        fault: EventFault,
    },
    /// The secondary index disagreed with the records (Task 2.18b), in the check after a
    /// restart, power loss, checkpoint or compaction.
    IndexMismatch {
        /// Index into the op sequence of the op whose check found it, or `ops.len()`
        /// for the implicit trailing reopen.
        at: usize,
        /// That op.
        after: Op,
        fault: IndexFault,
    },
    /// A SUT call itself returned an error: a put/delete/checkpoint failed, a
    /// reopen/crash failed to bring the SUT back up, or a post-restart get
    /// errored.
    SutError {
        /// Index into the op sequence of the op that errored, or `ops.len()`
        /// for the implicit trailing reopen.
        at: usize,
        /// The op that errored.
        op: Op,
        error: String,
    },
}

/// The presence shape of an acceptable set: (some candidate is "absent",
/// some candidate is "present"). Compared as a set so that a shrink which
/// changes how many prefixes were pending (and thus how many candidates there
/// are) is still recognized as the same bug.
fn acceptable_shape(acceptable: &[Option<Value>]) -> (bool, bool) {
    (
        acceptable.iter().any(Option::is_none),
        acceptable.iter().any(Option::is_some),
    )
}

impl Outcome {
    /// True if `self` and `other` are the same kind of finding: for
    /// `Mismatch`, that also requires the same key AND the same shape (was
    /// the key present in the model vs. the SUT, before vs. after, and the
    /// same presence shape of the acceptable set) — a missing-vs-present
    /// mismatch is a different bug from a present-vs-different-value one,
    /// even on the same key. For `SutError`, that also requires the same op
    /// discriminant (a `Put` failing is a different bug from a `Reopen`
    /// failing, even though both are `SutError`s). Used by the minimizer to
    /// confirm a shrunk sequence still reproduces the *same* bug rather than
    /// a different one.
    ///
    /// A Fast-mode "no prefix fits" finding ([`Mismatch::no_prefix_fits`]) is
    /// about the whole snapshot, not one key: which key it names depends on
    /// which prefix a shrink leaves. Two such findings are the same kind
    /// whatever their keys; one is never the same kind as an ordinary
    /// single-key mismatch.
    pub fn same_kind(&self, other: &Outcome) -> bool {
        match (self, other) {
            (Outcome::Mismatch { mismatch: a, .. }, Outcome::Mismatch { mismatch: b, .. })
                if a.no_prefix_fits() || b.no_prefix_fits() =>
            {
                a.no_prefix_fits() && b.no_prefix_fits()
            }
            (Outcome::Mismatch { mismatch: a, .. }, Outcome::Mismatch { mismatch: b, .. }) => {
                a.key == b.key
                    && (a.expected.is_some(), a.actual.is_some())
                        == (b.expected.is_some(), b.actual.is_some())
                    && acceptable_shape(&a.acceptable) == acceptable_shape(&b.acceptable)
            }
            (
                Outcome::SutError {
                    op: Op::Stream(a),
                    error: x,
                    ..
                },
                Outcome::SutError {
                    op: Op::Stream(b),
                    error: y,
                    ..
                },
            ) => a.name() == b.name() && x.split(':').next() == y.split(':').next(),
            // The text names the broken rule. The op that shows it depends on the shrink.
            (
                Outcome::SutError {
                    op: Op::Index(_),
                    error: x,
                    ..
                },
                Outcome::SutError {
                    op: Op::Index(_),
                    error: y,
                    ..
                },
            ) => x.split(':').next() == y.split(':').next(),
            (Outcome::SutError { op: a, .. }, Outcome::SutError { op: b, .. }) => {
                std::mem::discriminant(a) == std::mem::discriminant(b)
            }
            // The same rule broken: which sequence breaks it depends on the shrink.
            (Outcome::EventMismatch { fault: a, .. }, Outcome::EventMismatch { fault: b, .. }) => {
                std::mem::discriminant(a) == std::mem::discriminant(b)
            }
            (Outcome::IndexMismatch { fault: a, .. }, Outcome::IndexMismatch { fault: b, .. }) => {
                std::mem::discriminant(a) == std::mem::discriminant(b)
            }
            _ => false,
        }
    }

    pub fn is_pass(&self) -> bool {
        matches!(self, Outcome::Pass { .. })
    }
}

/// A minimized failing sequence.
#[derive(Debug)]
pub struct Failure {
    pub seed: u64,
    /// The finding this (minimized) sequence reproduces. Same kind as the
    /// original failure found by [`run`]; carries the op index and, for
    /// a mismatch, the preceding restart op (see [`Outcome`]).
    pub outcome: Outcome,
    /// The minimized op sequence that still reproduces `outcome`.
    pub ops: Vec<Op>,
    /// Length of the original, un-minimized sequence (for reporting the
    /// shrink ratio).
    pub original_len: usize,
}

/// Summary of a [`run`].
#[derive(Debug, Default)]
pub struct Report {
    pub seeds: u64,
    /// Stream checks tracked separately so they cannot mask a vacuous keyed run.
    pub stream_checks: usize,
    /// Total number of keyed and stream comparisons across every check, summed
    /// over every seed that passed. A `Report` with `checks == 0` after at
    /// least one seed ran is a vacuous run and should not be treated as a
    /// green result.
    pub checks: usize,
    /// Ops executed per kind across every seed run (not counting the
    /// minimizer's re-runs). Each sequence's implicit trailing reopen is
    /// counted separately as [`FINAL_REOPEN`], so it can never stand in for
    /// explicit `Reopen` ops. A kind the profile enables but that shows 0
    /// here was never exercised, so a green run says nothing about it.
    pub op_counts: OpCounts,
    /// Segment rolls across every seed run (each seed's distinct segments, sampled
    /// after every op, minus its first), or `None` if the SUT cannot list segments
    /// ([`Sut::segment_first_lsns`]). Counting distinct segments rather than the
    /// final count keeps rolls visible after `Compact` removes old segments.
    /// `Some(0)` means no run ever crossed a segment boundary, so roll and
    /// multi-segment recovery paths went untested.
    pub segment_rolls: Option<u64>,
    pub failure: Option<Failure>,
}

impl Report {
    /// Op kinds `profile` enables that never executed in this run. Non-empty
    /// means the run is vacuous for those kinds.
    pub fn missing_op_kinds(&self, profile: Profile) -> Vec<&'static str> {
        profile
            .op_kinds()
            .into_iter()
            .filter(|kind| self.op_counts.get(kind).copied().unwrap_or(0) == 0)
            .collect()
    }

    /// `op_counts` as `Put:12,Delete:4,…,Reopen(final):N`, in canonical kind
    /// order with the implicit trailing reopens last.
    pub fn format_op_counts(&self) -> String {
        OP_KIND_NAMES
            .iter()
            .chain(
                [
                    "StreamRolled",
                    "StreamRetained",
                    "StreamRefill",
                    "StreamReopen(final)",
                    FINAL_REOPEN,
                    INDEX_QUERIES,
                ]
                .iter(),
            )
            .chain(crate::index_sut::KINDS)
            .chain(crate::index_sut::EVENTS)
            .chain([&crate::index_sut::FINAL_REOPEN])
            .filter_map(|kind| self.op_counts.get(kind).map(|n| format!("{kind}:{n}")))
            .collect::<Vec<_>>()
            .join(",")
    }
}

/// Everything a [`run`] needs besides the SUT factory.
#[derive(Debug, Clone)]
pub struct RunConfig {
    pub first_seed: u64,
    pub seeds: u64,
    /// Ops per generated sequence.
    pub ops: usize,
    pub profile: Profile,
    pub mode: Mode,
    /// Consecutive reproductions of the same finding the minimizer requires
    /// before accepting a shrink (values below 1 are treated as 1).
    pub repro_attempts: usize,
}

/// Turns a SUT error from executing `op` into either a finding or, if the SUT
/// reported the op [`Unsupported`], a harness error.
/// The typed `Unsupported` stays the error's cause, so callers can still
/// `downcast_ref::<Unsupported>()` it.
fn sut_failure(e: anyhow::Error, idx: usize, op: &Op) -> anyhow::Result<Outcome> {
    if e.downcast_ref::<Unsupported>().is_some() {
        return Err(e.context(format!("profile mismatch at op {idx} ({})", op.kind_name())));
    }
    Ok(Outcome::SutError {
        at: idx,
        op: op.clone(),
        error: e.to_string(),
    })
}

/// Adds the SUT's current segments to `segments` (see [`Report::segment_rolls`]).
fn sample_segments(sut: &dyn Sut, segments: &mut Option<BTreeSet<u64>>) {
    if let Some(lsns) = sut.segment_first_lsns() {
        segments.get_or_insert_with(BTreeSet::new).extend(lsns);
    }
}

/// Checks the event stream against `history` after `op` at `idx`: `Ok(())` or the
/// finding.
async fn events_check(
    sut: &mut dyn Sut,
    history: &EventHistory,
    op: &Op,
    idx: usize,
) -> Result<(), Box<Outcome>> {
    match check_event_stream(history, sut).await {
        EventCheck::Ok => Ok(()),
        EventCheck::Fault(fault) => Err(Box::new(Outcome::EventMismatch {
            at: idx,
            after: op.clone(),
            fault,
        })),
        EventCheck::SutError(error) => Err(Box::new(Outcome::SutError {
            at: idx,
            op: op.clone(),
            error,
        })),
    }
}

/// Checks the SUT's secondary index against `model` after `op` at `idx`, adding the matched
/// queries to `counts`: `Ok(())` or the finding.
async fn index_check(
    sut: &mut dyn Sut,
    model: &Model,
    op: &Op,
    idx: usize,
    counts: &mut OpCounts,
) -> Result<(), Box<Outcome>> {
    match check_index(model, sut).await {
        IndexCheck::Ok { queries: 0 } => Ok(()),
        IndexCheck::Ok { queries } => {
            *counts.entry(INDEX_QUERIES).or_default() += queries;
            Ok(())
        }
        IndexCheck::Fault(fault) => Err(Box::new(Outcome::IndexMismatch {
            at: idx,
            after: op.clone(),
            fault,
        })),
        IndexCheck::SutError(error) => Err(Box::new(Outcome::SutError {
            at: idx,
            op: op.clone(),
            error,
        })),
    }
}

/// Runs `restart` (a `Reopen` or `Crash` op) and, if it succeeds, checks the
/// SUT against `model`, then its event stream against `history`. Returns
/// `Ok(Ok(compared))` on success, `Ok(Err(..))`
/// with the finding on failure, and `Err` for a harness error. `idx` is the
/// op's index in the sequence (or `ops.len()` for the implicit trailing
/// reopen), used to label findings.
async fn restart_and_check(
    sut: &mut dyn Sut,
    restart: &Op,
    model: &Model,
    history: &EventHistory,
    idx: usize,
) -> anyhow::Result<Result<usize, Box<Outcome>>> {
    let result = match restart {
        Op::Reopen => sut.reopen().await,
        Op::Crash => sut.crash().await,
        other => unreachable!("restart_and_check called with non-restart op {other:?}"),
    };
    if let Err(e) = result {
        return Ok(Err(Box::new(sut_failure(e, idx, restart)?)));
    }
    Ok(match check_durable(model, sut).await {
        CheckOutcome::Ok { compared } => events_check(sut, history, restart, idx)
            .await
            .map(|()| compared),
        CheckOutcome::Mismatch { mismatch, .. } => Err(Box::new(Outcome::Mismatch {
            at: idx,
            after: restart.clone(),
            mismatch,
        })),
        CheckOutcome::SutError { error, .. } => Err(Box::new(Outcome::SutError {
            at: idx,
            op: restart.clone(),
            error,
        })),
    })
}

/// Runs `ops` against `sut`, checking after every restart (and once more
/// after an implicit trailing reopen, so every sequence verifies at least
/// once). Returns the resulting [`Outcome`] — SUT/model failures are findings
/// carried in `Ok`, not `Err`. `Err` is reserved for harness errors,
/// including a SUT reporting an op [`Unsupported`].
pub async fn run_ops(sut: &mut dyn Sut, ops: &[Op], mode: Mode) -> anyhow::Result<Outcome> {
    run_ops_counted(sut, ops, mode, &mut OpCounts::new(), &mut None).await
}

async fn run_stream(ops: &[Op], mode: Mode, counts: &mut OpCounts) -> anyhow::Result<Outcome> {
    let sequence = ops
        .iter()
        .map(|op| match op {
            Op::Stream(o) => Ok(*o),
            _ => anyhow::bail!("mixed stream and keyed sequence"),
        })
        .collect::<anyhow::Result<Vec<_>>>()?;
    let mut stream = crate::stream_sut::StreamSut::new(mode).await?;
    Ok(crate::stream_sut::exercise(&mut stream, &sequence, mode, counts).await)
}

async fn run_index(ops: &[Op], mode: Mode, counts: &mut OpCounts) -> anyhow::Result<Outcome> {
    let sequence = ops
        .iter()
        .map(|op| match op {
            Op::Index(o) => Ok(o.clone()),
            _ => anyhow::bail!("mixed index and other sequence"),
        })
        .collect::<anyhow::Result<Vec<_>>>()?;
    let mut sut = crate::index_sut::IndexSut::new(mode).await?;
    Ok(crate::index_sut::exercise(&mut sut, &sequence, mode, counts).await)
}

/// [`run_ops`], adding every executed op (including the implicit trailing
/// reopen) to `counts`, and every segment the SUT had to `segments`.
async fn run_ops_counted(
    sut: &mut dyn Sut,
    ops: &[Op],
    mode: Mode,
    counts: &mut OpCounts,
    segments: &mut Option<BTreeSet<u64>>,
) -> anyhow::Result<Outcome> {
    if matches!(ops.first(), Some(Op::Stream(_))) {
        return run_stream(ops, mode, counts).await;
    }
    if matches!(ops.first(), Some(Op::Index(_))) {
        return run_index(ops, mode, counts).await;
    }
    let mut model = Model::default();
    let mut history = EventHistory::default();
    let mut checks = 0;
    sample_segments(sut, segments);

    for (idx, op) in ops.iter().enumerate() {
        *counts.entry(op.kind_name()).or_default() += 1;
        match op {
            // In Durable mode every ack is durable, so the full state stays
            // the only candidate: acked mutations simply join `pending`.
            Op::Stream(_) | Op::Index(_) => {
                anyhow::bail!("mixed keyed, stream or index sequence")
            }
            // A write that publishes an event through the synced event path makes every
            // acknowledged write before it durable, in either mode (Task 2.21).
            Op::Put(k, v) => match sut.put(k, v).await {
                Ok(()) => {
                    model.put(k.clone(), v.clone());
                    if sut.publishes_event(k) {
                        model.mark_durable();
                    }
                }
                Err(e) => return sut_failure(e, idx, op),
            },
            Op::Delete(k) => {
                // Deleting an absent record writes nothing, so publishes nothing.
                let present = model.get(k).is_some();
                match sut.delete(k).await {
                    Ok(()) => {
                        model.delete(k);
                        if present && sut.publishes_event(k) {
                            model.mark_durable();
                        }
                    }
                    Err(e) => return sut_failure(e, idx, op),
                }
            }
            // An acknowledged event is durable in both modes, and on one WAL so is
            // everything acknowledged before it: the model enforces that itself.
            Op::Emit(k, v) => match emit_and_check(&mut history, sut, k, v).await {
                EmitOutcome::Acked => {
                    model.put(k.clone(), v.clone());
                    model.mark_durable();
                }
                EmitOutcome::Failed(e) => return sut_failure(e, idx, op),
                EmitOutcome::Fault(fault) => {
                    return Ok(Outcome::EventMismatch {
                        at: idx,
                        after: op.clone(),
                        fault,
                    })
                }
                EmitOutcome::SutError(error) => {
                    return Ok(Outcome::SutError {
                        at: idx,
                        op: op.clone(),
                        error,
                    })
                }
            },
            // Compaction changes no logical state; whatever it syncs is reported by
            // `unsynced_acked` like any other sync. It must not touch an event.
            Op::Compact => {
                if let Err(e) = sut.compact().await {
                    return sut_failure(e, idx, op);
                }
                if let Err(outcome) = events_check(sut, &history, op, idx).await {
                    return Ok(*outcome);
                }
            }
            Op::Checkpoint => match sut.checkpoint().await {
                Ok(()) => {
                    model.mark_durable();
                    if let Err(outcome) = events_check(sut, &history, op, idx).await {
                        return Ok(*outcome);
                    }
                }
                Err(e) => return sut_failure(e, idx, op),
            },
            Op::PowerLoss { tear, fault_seed } => {
                if let Err(e) = sut.power_loss(*tear, *fault_seed).await {
                    return sut_failure(e, idx, op);
                }
                match check_after_power_loss(&mut model, sut, mode).await {
                    CheckOutcome::Ok { compared } => {
                        checks += compared;
                        if let Err(outcome) = events_check(sut, &history, op, idx).await {
                            return Ok(*outcome);
                        }
                    }
                    CheckOutcome::Mismatch { mismatch, .. } => {
                        return Ok(Outcome::Mismatch {
                            at: idx,
                            after: op.clone(),
                            mismatch,
                        })
                    }
                    CheckOutcome::SutError { error, .. } => {
                        return Ok(Outcome::SutError {
                            at: idx,
                            op: op.clone(),
                            error,
                        })
                    }
                }
            }
            Op::Reopen | Op::Crash => {
                match restart_and_check(sut, op, &model, &history, idx).await? {
                    Ok(n) => {
                        checks += n;
                        // A clean reopen flushes everything. A process exit loses
                        // nothing that was written, but in Fast mode unsynced
                        // writes are still not durable against a later power loss.
                        if matches!(op, Op::Reopen) || mode == Mode::Durable {
                            model.mark_durable();
                        }
                    }
                    Err(outcome) => return Ok(*outcome),
                }
            }
        }
        if matches!(
            op,
            Op::Reopen | Op::Crash | Op::PowerLoss { .. } | Op::Checkpoint | Op::Compact
        ) {
            if let Err(outcome) = index_check(sut, &model, op, idx, counts).await {
                return Ok(*outcome);
            }
        }
        // The SUT's own sync points (a segment roll, the close in a crash, the
        // sync on open) raise the lower bound a later power loss may not go
        // below. Without this, a WAL that lost data it had synced on its own
        // would go unnoticed.
        if let Some(unsynced) = sut.unsynced_acked() {
            let unsynced = usize::try_from(unsynced).unwrap_or(usize::MAX);
            model.mark_durable_prefix(model.pending.len().saturating_sub(unsynced));
        }
        sample_segments(sut, segments);
    }

    *counts.entry(FINAL_REOPEN).or_default() += 1;
    let outcome = restart_and_check(sut, &Op::Reopen, &model, &history, ops.len()).await?;
    sample_segments(sut, segments);
    let compared = match outcome {
        Ok(n) => n,
        Err(outcome) => return Ok(*outcome),
    };
    Ok(
        match index_check(sut, &model, &Op::Reopen, ops.len(), counts).await {
            Ok(()) => Outcome::Pass {
                checks: checks + compared,
            },
            Err(outcome) => *outcome,
        },
    )
}

/// Runs `seeds` seeded sequences (each `len` ops long) in Durable mode against
/// fresh SUTs, stopping at the first finding and minimizing it. Equivalent to
/// `run_seeds_with(.., repro_attempts: 1)`.
pub async fn run_seeds<F, Fut, S>(
    make: F,
    first_seed: u64,
    seeds: u64,
    len: usize,
    profile: Profile,
) -> anyhow::Result<Report>
where
    F: Fn() -> Fut,
    Fut: Future<Output = anyhow::Result<S>>,
    S: Sut,
{
    run_seeds_with(make, first_seed, seeds, len, profile, 1).await
}

/// Like [`run_seeds`], but requires `repro_attempts` consecutive
/// reproductions of the same finding before the minimizer accepts a shrink —
/// useful when the SUT (or fault injection under it) is nondeterministic.
pub async fn run_seeds_with<F, Fut, S>(
    make: F,
    first_seed: u64,
    seeds: u64,
    len: usize,
    profile: Profile,
    repro_attempts: usize,
) -> anyhow::Result<Report>
where
    F: Fn() -> Fut,
    Fut: Future<Output = anyhow::Result<S>>,
    S: Sut,
{
    let config = RunConfig {
        first_seed,
        seeds,
        ops: len,
        profile,
        mode: Mode::Durable,
        repro_attempts,
    };
    run(make, &config).await
}

/// Runs `config.seeds` seeded sequences against fresh SUTs, stopping at the
/// first finding and minimizing it.
pub async fn run<F, Fut, S>(make: F, config: &RunConfig) -> anyhow::Result<Report>
where
    F: Fn() -> Fut,
    Fut: Future<Output = anyhow::Result<S>>,
    S: Sut,
{
    let mut report = Report::default();
    let end = config.first_seed.saturating_add(config.seeds);
    for seed in config.first_seed..end {
        report.seeds += 1;
        // Keep every keyed draw intact. Stream workloads have a separate RNG and device.
        for profile in std::iter::once(config.profile)
            .chain(config.profile.includes_stream().then_some(Profile::Stream))
        {
            let ops = generate(seed, config.ops, profile);
            let mut counts = OpCounts::new();
            let outcome = if profile == Profile::Stream {
                let result = run_stream(&ops, config.mode, &mut counts).await?;
                if config.profile == Profile::Stream {
                    *report.segment_rolls.get_or_insert(0) +=
                        counts.get("StreamRolled").copied().unwrap_or_default();
                }
                result
            } else if profile == Profile::Index {
                let result = run_index(&ops, config.mode, &mut counts).await?;
                *report.segment_rolls.get_or_insert(0) +=
                    counts.get("IndexRolled").copied().unwrap_or_default();
                result
            } else {
                let mut sut = make().await?;
                let mut segments = None;
                let result =
                    run_ops_counted(&mut sut, &ops, config.mode, &mut counts, &mut segments)
                        .await?;
                if let Some(segments) = segments {
                    *report.segment_rolls.get_or_insert(0) +=
                        segments.len().saturating_sub(1) as u64;
                }
                result
            };
            for (key, n) in counts {
                let key = if profile == Profile::Stream && config.profile.includes_stream() {
                    crate::stream_sut::combined_name(key)
                } else {
                    key
                };
                *report.op_counts.entry(key).or_default() += n;
            }
            match outcome {
                Outcome::Pass { checks } => {
                    report.checks += checks;
                    if profile == Profile::Stream {
                        report.stream_checks += checks;
                    }
                }
                outcome => {
                    let original_len = ops.len();
                    let attempts = config.repro_attempts.max(1);
                    let (ops, outcome) =
                        minimize(&make, ops, outcome, config.mode, attempts).await?;
                    report.failure = Some(Failure {
                        seed,
                        outcome,
                        ops,
                        original_len,
                    });
                    return Ok(report);
                }
            }
        }
    }
    Ok(report)
}

/// Greedy one-at-a-time deletion: keep removing ops while the *same* failure
/// (same `Outcome` kind, same key for a mismatch) still reproduces. A
/// candidate that passes, fails differently, or can't even be run (a harness
/// error constructing a fresh SUT) is treated as "not reproduced" and the op
/// is kept. Never re-runs just to rebuild the result: the outcome from the
/// last accepted (or, if none was ever accepted, the original) reproduction
/// is what gets returned.
async fn minimize<F, Fut, S>(
    make: &F,
    ops: Vec<Op>,
    outcome: Outcome,
    mode: Mode,
    repro_attempts: usize,
) -> anyhow::Result<(Vec<Op>, Outcome)>
where
    F: Fn() -> Fut,
    Fut: Future<Output = anyhow::Result<S>>,
    S: Sut,
{
    let mut best_ops = ops;
    let mut best_outcome = outcome;
    let mut i = 0;
    while i < best_ops.len() {
        let mut candidate = best_ops.clone();
        candidate.remove(i);
        match reproduces(make, &candidate, &best_outcome, mode, repro_attempts).await {
            Some(reproduced) => {
                best_ops = candidate;
                best_outcome = reproduced;
                // Don't advance `i`: retry shrinking at the same position.
            }
            None => i += 1,
        }
    }
    Ok((best_ops, best_outcome))
}

/// Runs `ops` up to `attempts` times, requiring every attempt to reproduce
/// the same failure kind as `original`. Returns the last reproduction's
/// `Outcome` on success (all `attempts` reproduced), or `None` if any attempt
/// passed, failed differently, or couldn't be run at all.
async fn reproduces<F, Fut, S>(
    make: &F,
    ops: &[Op],
    original: &Outcome,
    mode: Mode,
    attempts: usize,
) -> Option<Outcome>
where
    F: Fn() -> Fut,
    Fut: Future<Output = anyhow::Result<S>>,
    S: Sut,
{
    let mut last = None;
    for _ in 0..attempts {
        let result = if matches!(
            original,
            Outcome::SutError {
                op: Op::Stream(_),
                ..
            }
        ) {
            run_stream(ops, mode, &mut OpCounts::new()).await
        } else if matches!(
            original,
            Outcome::SutError {
                op: Op::Index(_),
                ..
            }
        ) {
            run_index(ops, mode, &mut OpCounts::new()).await
        } else {
            let mut sut = make().await.ok()?;
            run_ops(&mut sut, ops, mode).await
        };
        match result {
            Ok(outcome) if outcome.same_kind(original) => last = Some(outcome),
            _ => return None,
        }
    }
    last
}
