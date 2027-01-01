//! Post-restart checks. After a restart (and after any power loss in Durable
//! mode) every key's value equals the model's full state. After a power loss
//! in Fast mode the SUT's whole snapshot must equal ONE prefix of the
//! acknowledged mutations no shorter than the last known sync (spec §7).
//!
//! The event stream (Task 2.21) is checked against an [`EventHistory`] the harness keeps
//! itself: around every emit ([`emit_and_check`]) and after every restart, power loss,
//! checkpoint and compaction ([`check_event_stream`]), identically in both modes.
//!
//! A SUT error while checking (e.g. `get` failing after reopen) is itself a
//! finding, not a harness error: it means the implementation under test is
//! broken, not that the harness is.

use crate::model::{stream_rows, EventFault, EventHistory, Key, Mode, Model, Value};
use crate::ops::{index_tag, key, KEY_SPACE, TAGS};
use crate::sut::{Sut, EVENT_STREAM};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Mismatch {
    pub key: Vec<u8>,
    /// The value if every acknowledged mutation survived (the full model
    /// state). Kept for reports and existing callers.
    pub expected: Option<Vec<u8>>,
    /// Every value the checker would have accepted for this key. In Durable
    /// mode this is exactly `[expected]`.
    pub acceptable: Vec<Option<Value>>,
    pub actual: Option<Vec<u8>>,
}

/// The result of comparing every checked key against the model.
#[derive(Debug)]
pub enum CheckOutcome {
    /// Every checked key matched. `compared` is the number of keys compared.
    Ok { compared: usize },
    /// The first key whose value diverged from the model.
    Mismatch { compared: usize, mismatch: Mismatch },
    /// The SUT itself errored while being queried.
    SutError { compared: usize, error: String },
}

impl Mismatch {
    /// True for a Fast-mode "no prefix fits" finding: this key's value on its
    /// own is one the checker would accept (some prefix gives it), yet no
    /// single prefix explains the whole snapshot — the SUT kept a later write
    /// while losing an earlier one. The reported key is then just the first
    /// one that differs from the full state, not the whole story.
    pub fn no_prefix_fits(&self) -> bool {
        self.acceptable.contains(&self.actual)
    }
}

/// The keys every check compares: the generator's full key space
/// ([`KEY_SPACE`] keys from [`key`]) plus every key the model has ever seen
/// touched (see [`Model::touched`]).
fn checked_keys(model: &Model) -> BTreeSet<Key> {
    let mut keys: BTreeSet<Key> = (0..KEY_SPACE).map(key).collect();
    keys.extend(model.touched.iter().cloned());
    keys
}

/// Compares the SUT against the model's full state (every acknowledged
/// mutation survived) over the union of the generator's full key space
/// ([`KEY_SPACE`] keys from [`key`]) and every key the model has ever seen
/// touched (see [`Model::touched`]), so a wider generator, or a bug that
/// reaches outside the nominal key space, can't shrink coverage.
pub async fn check_durable(model: &Model, sut: &mut dyn Sut) -> CheckOutcome {
    let state = model.state();

    let mut compared = 0;
    for k in checked_keys(model) {
        compared += 1;
        match sut.get(&k).await {
            Ok(actual) => {
                let expected = state.get(&k).cloned();
                if expected != actual {
                    return CheckOutcome::Mismatch {
                        compared,
                        mismatch: Mismatch {
                            key: k,
                            acceptable: vec![expected.clone()],
                            expected,
                            actual,
                        },
                    };
                }
            }
            Err(e) => {
                return CheckOutcome::SutError {
                    compared,
                    error: e.to_string(),
                }
            }
        }
    }
    CheckOutcome::Ok { compared }
}

/// The check after a power loss. On success the model learns what survived.
///
/// - Durable: every acknowledged mutation was durable, so this is
///   [`check_durable`]; afterwards everything is durable.
/// - Fast: reads every checked key once, then looks for the LONGEST `n` such
///   that `model.prefix(n)` equals the SUT's whole snapshot. This is one prefix
///   for the entire snapshot, never a per-key test: a per-key test would accept
///   key A from a long prefix together with key B from a short one, i.e. a
///   hole in the log. Prefixes start at `model.durable` (the last sync the
///   model knows of), so losing synced data never fits. On success
///   `model.settle(n)`. On failure the mismatch names the first key whose
///   value is in NO prefix (single-key evidence), with `acceptable` = that
///   key's value in every prefix. Only if every key's value is individually
///   acceptable does it name the first key that differs from the full state;
///   then no single prefix explains the snapshot (see
///   [`Mismatch::no_prefix_fits`]).
pub async fn check_after_power_loss(
    model: &mut Model,
    sut: &mut dyn Sut,
    mode: Mode,
) -> CheckOutcome {
    if mode == Mode::Durable {
        let outcome = check_durable(model, sut).await;
        if matches!(outcome, CheckOutcome::Ok { .. }) {
            model.mark_durable();
        }
        return outcome;
    }

    let keys = checked_keys(model);
    let mut snapshot: BTreeMap<Key, Value> = BTreeMap::new();
    let mut compared = 0;
    for k in &keys {
        compared += 1;
        match sut.get(k).await {
            Ok(Some(v)) => {
                snapshot.insert(k.clone(), v);
            }
            Ok(None) => {}
            Err(e) => {
                return CheckOutcome::SutError {
                    compared,
                    error: e.to_string(),
                }
            }
        }
    }

    // Every key a prefix holds was touched, so it is a checked key: comparing
    // whole maps compares exactly the checked keys.
    let prefixes: Vec<BTreeMap<Key, Value>> =
        (0..=model.pending.len()).map(|n| model.prefix(n)).collect();
    if let Some(n) = (0..prefixes.len()).rev().find(|&n| prefixes[n] == snapshot) {
        model.settle(n);
        return CheckOutcome::Ok { compared };
    }

    // Prefer single-key evidence: a key whose value no prefix gives at all.
    // Only if every key is individually explainable is this a "no prefix
    // fits" finding, reported on the first key that differs from the full
    // state (which is then a legitimately-lost key, not the culprit alone).
    let state = &prefixes[prefixes.len() - 1];
    let acceptable_for = |k: &Key| -> Vec<Option<Value>> {
        let mut acceptable: Vec<Option<Value>> =
            prefixes.iter().map(|p| p.get(k).cloned()).collect();
        acceptable.dedup();
        acceptable
    };
    let (k, acceptable) = keys
        .iter()
        .map(|k| (k, acceptable_for(k)))
        .find(|(k, acceptable)| !acceptable.contains(&snapshot.get(*k).cloned()))
        .or_else(|| {
            keys.iter()
                .find(|k| snapshot.get(*k) != state.get(*k))
                .map(|k| (k, acceptable_for(k)))
        })
        .map(|(k, acceptable)| (k.clone(), acceptable))
        .expect("the snapshot differs from every prefix, so from the full state too");
    CheckOutcome::Mismatch {
        compared,
        mismatch: Mismatch {
            expected: state.get(&k).cloned(),
            actual: snapshot.get(&k).cloned(),
            key: k,
            acceptable,
        },
    }
}

/// How collection `a`'s secondary index disagrees with the model (Task 2.18b).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IndexFault {
    /// A query for `tag` returned other records than those holding it.
    Query {
        tag: u8,
        expected: BTreeSet<Key>,
        actual: BTreeSet<Key>,
    },
    /// The index does not hold exactly one entry per record.
    Entries { expected: usize, actual: usize },
}

/// The result of an index check.
#[derive(Debug)]
pub enum IndexCheck {
    /// `queries` index queries matched; `0` if the SUT has no index.
    Ok {
        queries: u64,
    },
    Fault(IndexFault),
    SutError(String),
}

/// Compares every query of the SUT's index, and its size, with the model's full state.
/// After a power loss the model must have settled on what survived first.
pub async fn check_index(model: &Model, sut: &mut dyn Sut) -> IndexCheck {
    let mut by_tag: BTreeMap<u8, BTreeSet<Key>> = BTreeMap::new();
    for (k, v) in model.state() {
        if k.first() == Some(&b'a') {
            by_tag.entry(index_tag(&v)).or_default().insert(k);
        }
    }
    let mut queries = 0;
    for tag in 0..TAGS {
        let expected = by_tag.get(&tag).cloned().unwrap_or_default();
        match sut.index_query(tag).await {
            Ok(None) => return IndexCheck::Ok { queries: 0 },
            Ok(Some(actual)) if actual == expected => queries += 1,
            Ok(Some(actual)) => {
                return IndexCheck::Fault(IndexFault::Query {
                    tag,
                    expected,
                    actual,
                })
            }
            Err(e) => return IndexCheck::SutError(e.to_string()),
        }
    }
    let expected = by_tag.values().map(BTreeSet::len).sum();
    match sut.index_entries().await {
        Ok(Some(actual)) if actual != expected => {
            IndexCheck::Fault(IndexFault::Entries { expected, actual })
        }
        Ok(_) => IndexCheck::Ok { queries },
        Err(e) => IndexCheck::SutError(e.to_string()),
    }
}

/// The result of an event-stream check.
#[derive(Debug)]
pub enum EventCheck {
    Ok,
    /// The stream disagrees with the history, or an emit broke a rule.
    Fault(EventFault),
    /// The SUT errored while being observed.
    SutError(String),
}

/// The rows of [`EVENT_STREAM`] the SUT lists now. `Ok(None)`: it has no outbox.
async fn observe(sut: &mut dyn Sut) -> Result<Option<Vec<(u64, Vec<u8>)>>, EventCheck> {
    match sut.outbox_rows().await {
        Err(e) => Err(EventCheck::SutError(e.to_string())),
        Ok(None) => Ok(None),
        Ok(Some(rows)) => stream_rows(&rows, EVENT_STREAM)
            .map(Some)
            .map_err(EventCheck::Fault),
    }
}

/// The stream must equal `history` (published minus drained, first bytes). A SUT without
/// an outbox passes only while nothing was ever published.
pub async fn check_event_stream(history: &EventHistory, sut: &mut dyn Sut) -> EventCheck {
    match observe(sut).await {
        Err(check) => check,
        Ok(None) if history.published() == 0 => EventCheck::Ok,
        Ok(None) => EventCheck::Fault(EventFault::Unobservable),
        Ok(Some(rows)) => match history.check(&rows) {
            Ok(()) => EventCheck::Ok,
            Err(fault) => EventCheck::Fault(fault),
        },
    }
}

/// What [`emit_and_check`] found.
#[derive(Debug)]
pub enum EmitOutcome {
    /// Acknowledged and every rule held; the event is in `history`.
    Acked,
    /// The emit call itself failed (including [`crate::sut::Unsupported`]).
    Failed(anyhow::Error),
    Fault(EventFault),
    SutError(String),
}

/// Emits `k` = `v` and checks it (Task 2.21), recording the new event in `history`:
///
/// 1. the stream before the emit equals the history;
/// 2. after it, exactly one new row, and every earlier row unchanged;
/// 3. the new row's bytes are [`Sut::event_payload`];
/// 4. a sequence the write API returned is the new row's;
/// 5. the new sequence is above every sequence ever published;
/// 6. the record reads back;
/// 7. the record's put is in the event's WAL frame, when the SUT can tell.
pub async fn emit_and_check(
    history: &mut EventHistory,
    sut: &mut dyn Sut,
    k: &Key,
    v: &Value,
) -> EmitOutcome {
    let before = match observe(sut).await {
        Ok(Some(rows)) => rows,
        Ok(None) => return EmitOutcome::Fault(EventFault::Unobservable),
        Err(check) => return check.into(),
    };
    if let Err(fault) = history.check(&before) {
        return EmitOutcome::Fault(fault);
    }
    let returned = match sut.emit(k, v).await {
        Ok(returned) => returned,
        Err(e) => return EmitOutcome::Failed(e),
    };
    let after = match observe(sut).await {
        Ok(Some(rows)) => rows,
        Ok(None) => return EmitOutcome::Fault(EventFault::Unobservable),
        Err(check) => return check.into(),
    };
    let earlier: BTreeSet<u64> = before.iter().map(|(seq, _)| *seq).collect();
    let new: Vec<&(u64, Vec<u8>)> = after
        .iter()
        .filter(|(seq, _)| !earlier.contains(seq))
        .collect();
    let expected = match sut.event_payload(k, v) {
        Ok(expected) => expected,
        Err(e) => return EmitOutcome::Failed(e),
    };
    let [(seq, actual)] = new.as_slice() else {
        // No new row, but a published one now holds this emit's bytes: its id was reused.
        let reused = after.iter().find(|(seq, bytes)| {
            *bytes == expected
                && history
                    .live_payload(*seq)
                    .is_some_and(|first| *first != expected)
        });
        return EmitOutcome::Fault(match reused {
            Some((seq, _)) if new.is_empty() => EventFault::Reused { seq: *seq },
            _ => EventFault::NewRows { count: new.len() },
        });
    };
    let (seq, actual) = (*seq, actual.clone());
    if actual != expected {
        return EmitOutcome::Fault(EventFault::WrongPayload {
            seq,
            expected,
            actual,
        });
    }
    if let Some(returned) = returned.filter(|&r| r != seq) {
        return EmitOutcome::Fault(EventFault::AckMismatch {
            returned,
            observed: seq,
        });
    }
    if let Err(fault) = history.publish(seq, actual) {
        return EmitOutcome::Fault(fault);
    }
    // Earlier rows unchanged (and nothing else appeared).
    if let Err(fault) = history.check(&after) {
        return EmitOutcome::Fault(fault);
    }
    match sut.get(k).await {
        Ok(actual) if actual.as_ref() == Some(v) => {}
        Ok(actual) => {
            return EmitOutcome::Fault(EventFault::DataMissing {
                key: k.clone(),
                expected: v.clone(),
                actual,
            })
        }
        Err(e) => return EmitOutcome::SutError(e.to_string()),
    }
    match sut.shares_frame(k, v, seq).await {
        Ok(Some(false)) => EmitOutcome::Fault(EventFault::SplitFrame { seq }),
        Ok(_) => EmitOutcome::Acked,
        Err(e) => EmitOutcome::SutError(e.to_string()),
    }
}

impl From<EventCheck> for EmitOutcome {
    fn from(check: EventCheck) -> Self {
        match check {
            EventCheck::Ok => EmitOutcome::Acked,
            EventCheck::Fault(fault) => EmitOutcome::Fault(fault),
            EventCheck::SutError(error) => EmitOutcome::SutError(error),
        }
    }
}
