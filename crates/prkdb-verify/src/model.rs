//! Pure reference model: what the database may contain after any sequence of
//! acknowledged operations. No I/O.
//!
//! The model answers "which states are acceptable", not "which single state":
//! it keeps the state the SUT certainly made durable plus the ordered list of
//! acknowledged mutations since then. A WAL can only lose a suffix, so every
//! *prefix* of that list applied to the durable state is a candidate (spec §7
//! checker: "SUT state equals the model at some prefix no earlier than the
//! last completed sync").

use std::collections::{BTreeMap, BTreeSet};

pub type Key = Vec<u8>;
pub type Value = Vec<u8>;

/// Durability mode of a run. In `Durable` mode every acknowledged write is
/// durable, so the full state is the only candidate after any restart. In
/// `Fast` mode acknowledged-but-unsynced writes may or may not survive a power
/// loss (Task 2.10b).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    Durable,
    Fast,
}

impl Mode {
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "durable" => Some(Self::Durable),
            "fast" => Some(Self::Fast),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Durable => "durable",
            Self::Fast => "fast",
        }
    }
}

/// One acknowledged mutation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Mutation {
    Put(Key, Value),
    Delete(Key),
}

impl Mutation {
    fn apply(&self, kv: &mut BTreeMap<Key, Value>) {
        match self {
            Mutation::Put(k, v) => {
                kv.insert(k.clone(), v.clone());
            }
            Mutation::Delete(k) => {
                kv.remove(k);
            }
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Model {
    /// State as of the last point the SUT certainly made durable.
    pub durable: BTreeMap<Key, Value>,
    /// Acknowledged mutations since then, oldest first.
    pub pending: Vec<Mutation>,
    /// Every key ever put or deleted, independent of the generator's key
    /// space. The checker verifies the union of this set and the generator's
    /// full key space, so widening the generator (or a bug that touches a key
    /// outside it) can never silently shrink what gets checked.
    pub touched: BTreeSet<Key>,
}

impl Model {
    pub fn put(&mut self, k: Key, v: Value) {
        self.touched.insert(k.clone());
        self.pending.push(Mutation::Put(k, v));
    }

    pub fn delete(&mut self, k: &Key) {
        self.touched.insert(k.clone());
        self.pending.push(Mutation::Delete(k.clone()));
    }

    /// The state if every acknowledged mutation survived.
    pub fn state(&self) -> BTreeMap<Key, Value> {
        self.prefix(self.pending.len())
    }

    /// The value of `k` if every acknowledged mutation survived.
    pub fn get(&self, k: &Key) -> Option<Value> {
        let mut value = self.durable.get(k).cloned();
        for m in &self.pending {
            match m {
                Mutation::Put(pk, v) if pk == k => value = Some(v.clone()),
                Mutation::Delete(dk) if dk == k => value = None,
                _ => {}
            }
        }
        value
    }

    /// `durable` with the first `n` pending mutations applied, for `n` in
    /// `0..=pending.len()`.
    ///
    /// # Panics
    /// If `n > pending.len()`: asking for a prefix that was never
    /// acknowledged is a harness bug.
    pub fn prefix(&self, n: usize) -> BTreeMap<Key, Value> {
        let mut kv = self.durable.clone();
        for m in &self.pending[..n] {
            m.apply(&mut kv);
        }
        kv
    }

    /// A clean reopen, flush or checkpoint happened: everything pending is
    /// durable.
    pub fn mark_durable(&mut self) {
        self.settle(self.pending.len());
    }

    /// The SUT reports that the first `n` pending mutations are durable (its
    /// own sync points: a segment roll, a close, an open). They move into
    /// `durable`; the rest stay pending. `n` is clamped to `pending.len()`.
    pub fn mark_durable_prefix(&mut self, n: usize) {
        let n = n.min(self.pending.len());
        for m in self.pending.drain(..n) {
            m.apply(&mut self.durable);
        }
    }

    /// Power loss kept exactly the first `n` pending mutations; the rest are
    /// gone and nothing is pending any more.
    ///
    /// # Panics
    /// If `n > pending.len()`.
    pub fn settle(&mut self, n: usize) {
        for m in &self.pending[..n] {
            m.apply(&mut self.durable);
        }
        self.pending.clear();
    }
}

/// An event-stream observation the harness rejects (Task 2.21). Every variant names
/// the sequence (or row) it is about, so a report says which event went wrong.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EventFault {
    /// A row of the harness's stream whose id does not end in a 20-digit sequence.
    MalformedId { id: String },
    /// The same id listed twice in one observation.
    DuplicateRow { seq: u64 },
    /// A published, undrained event is gone.
    Missing { seq: u64 },
    /// A row the harness never saw published (or one it drained) is present.
    Extra { seq: u64 },
    /// A published event's stored bytes changed.
    ChangedPayload {
        seq: u64,
        expected: Vec<u8>,
        actual: Vec<u8>,
    },
    /// A newly published sequence is not above every sequence ever published.
    NotIncreasing { seq: u64, high_water: u64 },
    /// An acknowledged emit added this many rows to the stream instead of one.
    NewRows { count: usize },
    /// An emit's event overwrote the published row `seq`: its id was issued again.
    Reused { seq: u64 },
    /// The emitted event's stored bytes are not the expected serialization.
    WrongPayload {
        seq: u64,
        expected: Vec<u8>,
        actual: Vec<u8>,
    },
    /// The id the write API returned is not the row that appeared.
    AckMismatch { returned: u64, observed: u64 },
    /// The record an acknowledged emit wrote does not read back.
    DataMissing {
        key: Key,
        expected: Value,
        actual: Option<Value>,
    },
    /// The emitted record and its event are not in one WAL frame.
    SplitFrame { seq: u64 },
    /// Events were published, but the SUT can no longer list its stream.
    Unobservable,
}

/// The rows of `stream` among an outbox listing `rows` (ids `<stream>:<seq>`), in listing
/// order. A row belongs to `stream` only when everything before the id's last `:` equals
/// `stream` exactly, so `harness_events:01` is never mistaken for `harness_events:0`. The
/// sequence must be exactly 20 ASCII digits (`EventSeq`'s `Display`). A repeated id is
/// rejected before any map is built, so a duplicate cannot be collapsed away.
pub fn stream_rows(
    rows: &[(String, Vec<u8>)],
    stream: &str,
) -> Result<Vec<(u64, Vec<u8>)>, EventFault> {
    let mut seen = BTreeSet::new();
    let mut out = Vec::new();
    for (id, payload) in rows {
        let Some((name, suffix)) = id.rsplit_once(':') else {
            continue;
        };
        if name != stream {
            continue;
        }
        let malformed = || EventFault::MalformedId { id: id.clone() };
        if suffix.len() != 20 || !suffix.bytes().all(|b| b.is_ascii_digit()) {
            return Err(malformed());
        }
        let seq: u64 = suffix.parse().map_err(|_| malformed())?;
        if !seen.insert(seq) {
            return Err(EventFault::DuplicateRow { seq });
        }
        out.push((seq, payload.clone()));
    }
    Ok(out)
}

/// What the harness itself saw published on its event stream, kept outside the SUT
/// across restarts, power losses, checkpoints and compactions (Task 2.21).
///
/// Every acknowledged event is durable in both modes (EVT-01, `f875b1c`), so the stream
/// must always list exactly the published events minus those the harness drained, each
/// with the bytes first observed. The high-water mark never decreases, also when the
/// events holding it are drained: a sequence at or below it is never published again.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EventHistory {
    published: BTreeMap<u64, Vec<u8>>,
    drained: BTreeSet<u64>,
    high_water: Option<u64>,
}

impl EventHistory {
    /// The largest sequence ever published.
    pub fn high_water(&self) -> Option<u64> {
        self.high_water
    }

    /// The bytes first observed for published, undrained `seq`.
    pub fn live_payload(&self, seq: u64) -> Option<&Vec<u8>> {
        self.published
            .get(&seq)
            .filter(|_| !self.drained.contains(&seq))
    }

    /// Number of events ever published, drained ones included.
    pub fn published(&self) -> usize {
        self.published.len()
    }

    /// Records a newly observed event. Refuses a sequence that is not above every
    /// sequence ever published, which also refuses any reuse.
    pub fn publish(&mut self, seq: u64, payload: Vec<u8>) -> Result<(), EventFault> {
        if let Some(high_water) = self.high_water.filter(|&h| seq <= h) {
            return Err(EventFault::NotIncreasing { seq, high_water });
        }
        self.published.insert(seq, payload);
        self.high_water = Some(seq);
        Ok(())
    }

    /// The harness removed `seq` itself: it may be absent from now on, and must never
    /// come back. The high-water mark keeps it.
    pub fn drain(&mut self, seq: u64) {
        self.drained.insert(seq);
    }

    /// Compares one observation of the stream (from [`stream_rows`]) with the history:
    /// every published, undrained event present with its first bytes, and nothing else.
    pub fn check(&self, observed: &[(u64, Vec<u8>)]) -> Result<(), EventFault> {
        let mut by_seq = BTreeMap::new();
        for (seq, payload) in observed {
            if by_seq.insert(*seq, payload).is_some() {
                return Err(EventFault::DuplicateRow { seq: *seq });
            }
        }
        for (seq, expected) in &self.published {
            if self.drained.contains(seq) {
                continue;
            }
            match by_seq.get(seq) {
                None => return Err(EventFault::Missing { seq: *seq }),
                Some(actual) if *actual != expected => {
                    return Err(EventFault::ChangedPayload {
                        seq: *seq,
                        expected: expected.clone(),
                        actual: (*actual).clone(),
                    })
                }
                Some(_) => {}
            }
        }
        match by_seq
            .keys()
            .find(|seq| !self.published.contains_key(seq) || self.drained.contains(seq))
        {
            Some(seq) => Err(EventFault::Extra { seq: *seq }),
            None => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(stream: &str, seq: u64, payload: &[u8]) -> (String, Vec<u8>) {
        (format!("{stream}:{seq:020}"), payload.to_vec())
    }

    #[test]
    fn stream_rows_filter_the_exact_stream() {
        let rows = vec![
            row("harness_events:0", 5, b"a"),
            row("harness_events:01", 6, b"loose prefix"),
            row("harness_b:0", 7, b"unrelated"),
            ("no-separator".to_string(), b"x".to_vec()),
            row("harness_events:0", 3, b"b"),
        ];
        assert_eq!(
            stream_rows(&rows, "harness_events:0").unwrap(),
            vec![(5, b"a".to_vec()), (3, b"b".to_vec())],
            "listing order is kept, not sorted"
        );
    }

    #[test]
    fn stream_rows_reject_malformed_and_duplicate_ids() {
        let short = vec![("harness_events:0:12".to_string(), vec![])];
        assert!(matches!(
            stream_rows(&short, "harness_events:0"),
            Err(EventFault::MalformedId { .. })
        ));
        let sign = vec![("harness_events:0:+0000000000000000001".to_string(), vec![])];
        assert!(matches!(
            stream_rows(&sign, "harness_events:0"),
            Err(EventFault::MalformedId { .. })
        ));
        let twice = vec![
            row("harness_events:0", 9, b"a"),
            row("harness_events:0", 9, b"b"),
        ];
        assert_eq!(
            stream_rows(&twice, "harness_events:0"),
            Err(EventFault::DuplicateRow { seq: 9 })
        );
    }

    #[test]
    fn history_requires_strictly_increasing_sequences() {
        let mut h = EventHistory::default();
        h.publish(10, b"a".to_vec()).unwrap();
        assert_eq!(
            h.publish(10, b"b".to_vec()),
            Err(EventFault::NotIncreasing {
                seq: 10,
                high_water: 10
            })
        );
        assert_eq!(
            h.publish(4, b"b".to_vec()),
            Err(EventFault::NotIncreasing {
                seq: 4,
                high_water: 10
            })
        );
        h.publish(11, b"b".to_vec()).unwrap();
        assert_eq!(h.high_water(), Some(11));
    }

    #[test]
    fn history_check_reports_missing_extra_and_changed_rows() {
        let mut h = EventHistory::default();
        h.publish(1, b"a".to_vec()).unwrap();
        h.publish(2, b"b".to_vec()).unwrap();
        let both = vec![(2, b"b".to_vec()), (1, b"a".to_vec())];
        assert_eq!(h.check(&both), Ok(()), "order does not matter");
        assert_eq!(
            h.check(&[(1, b"a".to_vec())]),
            Err(EventFault::Missing { seq: 2 })
        );
        assert_eq!(
            h.check(&[(1, b"a".to_vec()), (2, b"b".to_vec()), (3, b"c".to_vec())]),
            Err(EventFault::Extra { seq: 3 })
        );
        assert!(matches!(
            h.check(&[(1, b"a".to_vec()), (2, b"B".to_vec())]),
            Err(EventFault::ChangedPayload { seq: 2, .. })
        ));
        // Same payload, changed id: the old id is missing.
        assert_eq!(
            h.check(&[(1, b"a".to_vec()), (5, b"b".to_vec())]),
            Err(EventFault::Missing { seq: 2 })
        );
    }

    #[test]
    fn drained_events_may_go_but_never_return_and_keep_the_high_water() {
        let mut h = EventHistory::default();
        h.publish(1, b"a".to_vec()).unwrap();
        h.publish(2, b"b".to_vec()).unwrap();
        h.drain(2);
        assert_eq!(h.check(&[(1, b"a".to_vec())]), Ok(()));
        assert_eq!(
            h.check(&[(1, b"a".to_vec()), (2, b"b".to_vec())]),
            Err(EventFault::Extra { seq: 2 }),
            "a drained event that reappears is an extra row"
        );
        assert_eq!(
            h.publish(2, b"c".to_vec()),
            Err(EventFault::NotIncreasing {
                seq: 2,
                high_water: 2
            }),
            "draining the newest event must not lower the high-water mark"
        );
        assert_eq!(h.published(), 2);
    }

    #[test]
    fn put_overwrite_delete() {
        let mut m = Model::default();
        m.put(b"a".to_vec(), b"1".to_vec());
        m.put(b"a".to_vec(), b"2".to_vec());
        assert_eq!(m.get(&b"a".to_vec()), Some(b"2".to_vec()));
        m.delete(&b"a".to_vec());
        assert!(m.state().is_empty());
        assert_eq!(m.get(&b"a".to_vec()), None);
    }

    #[test]
    fn touched_survives_delete() {
        let mut m = Model::default();
        m.put(b"a".to_vec(), b"1".to_vec());
        m.delete(&b"a".to_vec());
        assert!(m.touched.contains(b"a".as_slice()));
        assert!(!m.state().contains_key(b"a".as_slice()));
    }

    #[test]
    fn prefix_zero_is_the_durable_state() {
        let mut m = Model::default();
        m.put(b"a".to_vec(), b"1".to_vec());
        m.mark_durable();
        m.put(b"b".to_vec(), b"2".to_vec());
        let p0 = m.prefix(0);
        assert_eq!(p0.len(), 1);
        assert_eq!(p0.get(b"a".as_slice()), Some(&b"1".to_vec()));
        let full = m.state();
        assert_eq!(full.len(), 2);
        assert_eq!(full.get(b"b".as_slice()), Some(&b"2".to_vec()));
    }

    #[test]
    fn settle_keeps_exactly_n_pending() {
        let mut m = Model::default();
        m.put(b"a".to_vec(), b"1".to_vec());
        m.put(b"b".to_vec(), b"2".to_vec());
        m.put(b"c".to_vec(), b"3".to_vec());
        m.settle(1);
        assert!(m.pending.is_empty());
        let s = m.state();
        assert_eq!(s.len(), 1);
        assert_eq!(s.get(b"a".as_slice()), Some(&b"1".to_vec()));
    }

    #[test]
    fn mark_durable_prefix_keeps_the_rest_pending() {
        let mut m = Model::default();
        m.put(b"a".to_vec(), b"1".to_vec());
        m.put(b"b".to_vec(), b"2".to_vec());
        m.put(b"c".to_vec(), b"3".to_vec());
        let before = m.state();
        m.mark_durable_prefix(2);
        assert_eq!(m.pending.len(), 1);
        assert_eq!(m.state(), before);
        assert_eq!(m.prefix(0).len(), 2);
        m.mark_durable_prefix(10);
        assert!(m.pending.is_empty());
        assert_eq!(m.durable, before);
    }

    #[test]
    fn get_agrees_with_state() {
        let mut m = Model::default();
        m.put(b"a".to_vec(), b"1".to_vec());
        m.mark_durable();
        m.delete(&b"a".to_vec());
        m.put(b"b".to_vec(), b"2".to_vec());
        let s = m.state();
        for k in [b"a".to_vec(), b"b".to_vec(), b"c".to_vec()] {
            assert_eq!(m.get(&k), s.get(&k).cloned());
        }
    }
}
