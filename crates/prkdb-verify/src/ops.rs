//! Operation vocabulary and profiles (spec §7.1). The generator draws only ops
//! enabled by the selected profile. Seeds are stable for `rand 0.8` /
//! `rand_chacha 0.3` (pinned in `Cargo.lock`): the same seed always produces the
//! same op sequence for a given profile, as long as those crate versions and
//! the shape of `generate`'s rng calls don't change. Fault parameters
//! (`PowerLoss`'s tear and fault seed) come from a second stream, so adding or
//! retuning faults never changes a seed's workload draws.

use crate::faultfs::Tear;
use crate::model::{Key, Value};
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;

/// Number of distinct keys the generator draws from. Keep this small so
/// overwrites and deletes collide often enough to exercise interesting
/// interleavings.
pub const KEY_SPACE: u8 = 16;

/// Ids per collection: [`KEY_SPACE`] keys are two collections of this many ids each.
pub const IDS_PER_COLLECTION: u8 = 8;

/// The single source of truth for turning a key index into an actual `Key`.
/// Both the generator and the checker (via [`crate::model::Model`]) must go
/// through this so that widening the generator's key space can never
/// accidentally shrink what the checker verifies.
///
/// A key is `(collection, id)` (Task 2.18): `[b'a' + i / 8, b'k', i % 8]`, two
/// collections `a` and `b` whose ids `0..8` collide across collections, which is what
/// KEY-01 (collections sharing a key space) needs to be caught. SUTs over raw bytes
/// store it as is; [`crate::sut::TypedSut`] maps it to a record of that collection.
pub fn key(i: u8) -> Key {
    vec![b'a' + i / IDS_PER_COLLECTION, b'k', i % IDS_PER_COLLECTION]
}

/// The collection byte of event-carrying records ([`Op::Emit`], Task 2.21): a third
/// collection, so neither `a` (`IndexedStorage`, which KEY-06 keeps away from handle
/// writes) nor `b` (whose own puts and deletes publish events) carries them.
pub const EVENT_COLLECTION: u8 = b'e';

/// The key of event record `i % IDS_PER_COLLECTION`: `[b'e', b'k', id]`. Drawn from the
/// same key draw as [`key`], so adding `Emit` changes no other op's key.
pub fn event_key(i: u8) -> Key {
    vec![EVENT_COLLECTION, b'k', i % IDS_PER_COLLECTION]
}

/// Distinct values of collection `a`'s indexed `tag` field.
pub const TAGS: u8 = 4;

/// The indexed `tag` of a collection `a` record holding `v`: its last byte modulo
/// [`TAGS`]. Writing it keeps `IndexedStorage`'s index maintenance on the write path;
/// [`crate::checker::check_index`] queries it (Task 2.18b).
pub fn index_tag(v: &Value) -> u8 {
    v.last().copied().unwrap_or(0) % TAGS
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Op {
    Stream(crate::stream_sut::StreamOp),
    Index(crate::index_sut::IndexOp),
    Put(Key, Value),
    Delete(Key),
    /// Write an event record ([`event_key`]) and publish exactly one event for it, in one
    /// atomic write (Task 2.21). Acknowledged, both are durable in either mode.
    Emit(Key, Value),
    /// Clean close (flush) and reopen.
    Reopen,
    /// Drop the adapter without flushing, then reopen.
    Crash,
    Checkpoint,
    /// Run a WAL compaction to completion (Task 2.15). Changes no logical state.
    Compact,
    /// Power cut: everything not yet synced may be lost or torn per `tear`
    /// (see [`crate::faultfs`]), with `fault_seed` driving FaultFs's choices.
    /// Then the SUT reopens.
    PowerLoss {
        tear: Tear,
        fault_seed: u64,
    },
}

impl Op {
    /// The op's kind name, as counted in [`crate::runner::Report::op_counts`].
    pub fn kind_name(&self) -> &'static str {
        match self {
            Op::Stream(op) => op.name(),
            Op::Index(op) => op.name(),
            Op::Put(..) => Kind::Put.name(),
            Op::Delete(_) => Kind::Delete.name(),
            Op::Emit(..) => Kind::Emit.name(),
            Op::Reopen => Kind::Reopen.name(),
            Op::Crash => Kind::Crash.name(),
            Op::Checkpoint => Kind::Checkpoint.name(),
            Op::Compact => Kind::Compact.name(),
            Op::PowerLoss { .. } => Kind::PowerLoss.name(),
        }
    }
}

/// Every op kind name, in canonical (declaration) order.
pub const OP_KIND_NAMES: &[&str] = &[
    "Put",
    "Delete",
    "Emit",
    "Reopen",
    "Crash",
    "Checkpoint",
    "Compact",
    "PowerLoss",
    "StreamAppend",
    "StreamRead",
    "AdvanceClock",
    "Roll",
    "Retain",
    "StreamReopen",
    "StreamCrash",
    "StreamPowerLoss",
    "ChangeFeed",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Profile {
    Stream,
    /// Secondary indexes and unique values across crashes and power loss (Task 2.18b), a
    /// workload of its own ([`crate::index_sut`]).
    Index,
    /// The Phase 1 blocking table, frozen: the self-tests were tuned on its
    /// seeds and keep reproducing exactly, whatever `Blocking` later becomes.
    Core,
    /// The gating profile: keyed power loss, `Checkpoint` and `Compact` (Task 2.18a, spec
    /// §7.1 "after 2d"), `Emit` (Task 2.21, "after 2e") plus a full independent stream
    /// sequence. Needs a SUT that can lose
    /// power (`TypedSut`, the default, or `FaultSut`).
    Blocking,
    /// Everything implemented so far; failures are findings, not gates.
    Discovery,
}

impl Profile {
    pub fn includes_stream(self) -> bool {
        matches!(self, Self::Discovery | Self::Blocking)
    }
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "stream" => Some(Self::Stream),
            "index" => Some(Self::Index),
            "core" => Some(Self::Core),
            "blocking" => Some(Self::Blocking),
            "discovery" => Some(Self::Discovery),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Stream => "stream",
            Self::Index => "index",
            Self::Core => "core",
            Self::Blocking => "blocking",
            Self::Discovery => "discovery",
        }
    }

    /// Names of the op kinds this profile can generate, in canonical order.
    /// A run in which any of these never executed is vacuous for that kind.
    pub fn op_kinds(self) -> Vec<&'static str> {
        if self == Self::Stream {
            return crate::stream_sut::KINDS.to_vec();
        }
        if self == Self::Index {
            return [crate::index_sut::KINDS, crate::index_sut::EVENTS].concat();
        }
        let table = weights(self);
        OP_KIND_NAMES
            .iter()
            .copied()
            .filter(|name| {
                (self.includes_stream()
                    && crate::stream_sut::KINDS
                        .iter()
                        .any(|kind| crate::stream_sut::combined_name(kind) == *name))
                    || table.iter().any(|(k, w)| *w > 0 && k.name() == *name)
            })
            .collect()
    }
}

/// The op kind a weight table entry selects; `generate` turns this plus the
/// per-op payload (key, value) into an [`Op`].
#[derive(Debug, Clone, Copy)]
enum Kind {
    Put,
    Delete,
    Emit,
    Reopen,
    Crash,
    Checkpoint,
    Compact,
    PowerLoss,
}

impl Kind {
    fn name(self) -> &'static str {
        match self {
            Kind::Put => "Put",
            Kind::Delete => "Delete",
            Kind::Emit => "Emit",
            Kind::Reopen => "Reopen",
            Kind::Crash => "Crash",
            Kind::Checkpoint => "Checkpoint",
            Kind::Compact => "Compact",
            Kind::PowerLoss => "PowerLoss",
        }
    }
}

/// Explicit per-profile weight tables, out of 100. `CORE_WEIGHTS` reproduces
/// exactly the cumulative ranges the generator used before these tables
/// existed (Put 0..=59, Delete 60..=79, Reopen 80..=89, then Crash), so Phase 1
/// seeds still produce the same ops under `Core`.
const CORE_WEIGHTS: &[(Kind, u32)] = &[
    (Kind::Put, 60),
    (Kind::Delete, 20),
    (Kind::Reopen, 10),
    (Kind::Crash, 10),
];
const BLOCKING_WEIGHTS: &[(Kind, u32)] = &[
    (Kind::Put, 45),
    (Kind::Delete, 16),
    (Kind::Emit, 10),
    (Kind::Reopen, 7),
    (Kind::Crash, 7),
    (Kind::PowerLoss, 7),
    (Kind::Checkpoint, 4),
    (Kind::Compact, 4),
];
const DISCOVERY_WEIGHTS: &[(Kind, u32)] = &[
    (Kind::Put, 43),
    (Kind::Emit, 8),
    (Kind::Delete, 20),
    (Kind::Reopen, 8),
    (Kind::Checkpoint, 5),
    (Kind::Compact, 4),
    (Kind::Crash, 5),
    (Kind::PowerLoss, 7),
];

/// XORed into the seed for the fault stream: one rng per concern, so fault
/// draws never shift a seed's workload draws.
const FAULT_STREAM: u64 = 0xFA17_FA17_FA17_FA17;

fn weights(profile: Profile) -> &'static [(Kind, u32)] {
    match profile {
        Profile::Stream | Profile::Index => &[],
        Profile::Core => CORE_WEIGHTS,
        Profile::Blocking => BLOCKING_WEIGHTS,
        Profile::Discovery => DISCOVERY_WEIGHTS,
    }
}

pub fn generate(seed: u64, len: usize, profile: Profile) -> Vec<Op> {
    if profile == Profile::Stream {
        return crate::stream_sut::generate(seed, len)
            .into_iter()
            .map(Op::Stream)
            .collect();
    }
    if profile == Profile::Index {
        return crate::index_sut::generate(seed, len)
            .into_iter()
            .map(Op::Index)
            .collect();
    }
    let mut rng = ChaCha8Rng::seed_from_u64(seed);
    let mut fault_rng = ChaCha8Rng::seed_from_u64(seed ^ FAULT_STREAM);
    let table = weights(profile);
    let total: u32 = table.iter().map(|(_, w)| w).sum();
    (0..len)
        .map(|i| {
            let drawn = rng.gen_range(0..KEY_SPACE);
            let k = key(drawn);
            let mut roll = rng.gen_range(0..total);
            let mut kind = table[0].0;
            for (candidate, weight) in table {
                if roll < *weight {
                    kind = *candidate;
                    break;
                }
                roll -= weight;
            }
            match kind {
                Kind::Put => Op::Put(k, format!("v{seed}-{i}").into_bytes()),
                Kind::Delete => Op::Delete(k),
                Kind::Emit => Op::Emit(event_key(drawn), format!("e{seed}-{i}").into_bytes()),
                Kind::Reopen => Op::Reopen,
                Kind::Crash => Op::Crash,
                Kind::Checkpoint => Op::Checkpoint,
                Kind::Compact => Op::Compact,
                // Drawn only when a PowerLoss is emitted, and from the fault stream.
                Kind::PowerLoss => Op::PowerLoss {
                    tear: Tear::random(&mut fault_rng),
                    fault_seed: fault_rng.gen(),
                },
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn same_seed_same_ops() {
        assert_eq!(
            generate(42, 100, Profile::Blocking),
            generate(42, 100, Profile::Blocking)
        );
    }

    #[test]
    fn core_never_checkpoints() {
        for seed in 0..50 {
            assert!(
                !generate(seed, 200, Profile::Core).contains(&Op::Checkpoint),
                "Core generated a Checkpoint for seed {seed}"
            );
        }
    }

    #[test]
    fn keyed_weight_tables_sum_to_100() {
        for table in [CORE_WEIGHTS, BLOCKING_WEIGHTS, DISCOVERY_WEIGHTS] {
            assert_eq!(table.iter().map(|(_, w)| w).sum::<u32>(), 100);
        }
    }

    #[test]
    fn power_loss_parameters_vary() {
        let losses: Vec<Op> = (0..20)
            .flat_map(|s| generate(s, 200, Profile::Blocking))
            .filter(|op| matches!(op, Op::PowerLoss { .. }))
            .collect();
        for tear in [Tear::None, Tear::Prefix, Tear::ZeroTail, Tear::Garbage] {
            assert!(
                losses
                    .iter()
                    .any(|op| matches!(op, Op::PowerLoss { tear: t, .. } if *t == tear)),
                "{tear:?} never drawn"
            );
        }
        let mut fault_seeds: Vec<u64> = losses
            .iter()
            .filter_map(|op| match op {
                Op::PowerLoss { fault_seed, .. } => Some(*fault_seed),
                _ => None,
            })
            .collect();
        fault_seeds.sort_unstable();
        fault_seeds.dedup();
        assert!(fault_seeds.len() > 1, "fault seeds never vary");
    }

    #[test]
    fn discovery_does_checkpoint() {
        assert!((0..20).any(|s| generate(s, 200, Profile::Discovery).contains(&Op::Checkpoint)));
    }

    #[test]
    fn discovery_and_blocking_compact_and_core_does_not() {
        for profile in [Profile::Discovery, Profile::Blocking] {
            assert!((0..20).any(|s| generate(s, 200, profile).contains(&Op::Compact)));
            assert!((0..20).any(|s| generate(s, 200, profile).contains(&Op::Checkpoint)));
        }
        assert!((0..50).all(|s| !generate(s, 200, Profile::Core).contains(&Op::Compact)));
    }

    #[test]
    fn profiles_round_trip_through_parse() {
        for p in [
            Profile::Core,
            Profile::Blocking,
            Profile::Discovery,
            Profile::Stream,
            Profile::Index,
        ] {
            assert_eq!(Profile::parse(p.as_str()), Some(p));
        }
        assert_eq!(Profile::parse("nope"), None);
    }

    #[test]
    fn op_kinds_follow_the_weight_tables() {
        assert_eq!(Profile::Blocking.op_kinds(), OP_KIND_NAMES.to_vec());
        assert_eq!(
            Profile::Core.op_kinds(),
            vec!["Put", "Delete", "Reopen", "Crash"]
        );
        assert_eq!(Profile::Discovery.op_kinds(), OP_KIND_NAMES.to_vec());
        for op in generate(7, 200, Profile::Discovery) {
            assert!(OP_KIND_NAMES.contains(&op.kind_name()));
        }
    }

    #[test]
    fn key_and_key_space_agree() {
        assert_eq!(key(0), vec![b'a', b'k', 0]);
        assert_eq!(key(7), vec![b'a', b'k', 7]);
        assert_eq!(key(8), vec![b'b', b'k', 0]);
        assert_eq!(key(KEY_SPACE - 1), vec![b'b', b'k', 7]);
        let all: std::collections::BTreeSet<Key> = (0..KEY_SPACE).map(key).collect();
        assert_eq!(all.len(), usize::from(KEY_SPACE), "keys are distinct");
    }

    #[test]
    fn event_keys_are_their_own_collection() {
        let events: std::collections::BTreeSet<Key> = (0..KEY_SPACE).map(event_key).collect();
        assert_eq!(events.len(), usize::from(IDS_PER_COLLECTION));
        assert!(events.iter().all(|k| k[0] == EVENT_COLLECTION));
        assert!((0..KEY_SPACE).all(|i| !events.contains(&key(i))));
    }

    #[test]
    fn blocking_and_discovery_emit_and_core_does_not() {
        for profile in [Profile::Blocking, Profile::Discovery] {
            assert!((0..20).any(|s| generate(s, 200, profile)
                .iter()
                .any(|o| matches!(o, Op::Emit(k, _) if k[0] == EVENT_COLLECTION))));
        }
        assert!((0..50).all(|s| !generate(s, 200, Profile::Core)
            .iter()
            .any(|o| matches!(o, Op::Emit(..)))));
    }

    #[test]
    fn index_tag_is_the_last_byte_mod_tags() {
        assert_eq!(index_tag(&b"v1-7".to_vec()), b'7' % TAGS);
        assert_eq!(index_tag(&Vec::new()), 0);
    }
}
