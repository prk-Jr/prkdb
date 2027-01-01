//! Secondary-index maintenance for [`IndexedStorage`](crate::indexed_storage::IndexedStorage)
//! (KEY-02, KEY-04; spec §7 2e, §9).
//!
//! # Indexes are derived state
//!
//! A collection's secondary indexes live in memory and are **rebuilt from the stored
//! records** (one prefix scan of the collection, Task 2.12's key codec) the first time the
//! collection is used after the storage is opened. There is no on-disk index, so there is
//! no second format to keep in step with the records, and a crash cannot leave an index
//! entry without its record or a record without its entries: the index is recomputed from
//! whatever the WAL replayed. `save_indexes`/`load_indexes` no longer feed the field
//! indexes (a saved file older than the data would hide records and let duplicates
//! through); see `IndexedStorage::load_indexes`.
//!
//! # Locks cover the check and the registration, not durability
//!
//! A write registers itself in one short synchronous critical section: under the shard
//! locks of the keys and unique values it touches (256 shards each per collection), it
//! works out which keys hold a record (in-flight writes first, then the indexes), checks
//! the unique fields of the records it is about to store against the indexes **and the
//! unique values in-flight writes claim** (spec §8: fail before mutation), and records its
//! own claims and its keys' pending outcomes. A unique value's entries and claims live in one
//! shard, so its check and its claim happen under one lock: two writers of one value cannot
//! both pass. The write is then submitted ([`StorageAdapter::submit_batch`]: one WAL frame,
//! its place in the log fixed when the call returns) and its acknowledgement awaited
//! outside every lock, so concurrent writers to one collection share WAL syncs (group
//! commit). Only an earlier in-flight write to the **same key** must be submitted first,
//! so writes to one key reach the log in the order they were registered.
//!
//! On the acknowledgement the key's index entries move to the new values (per-key write
//! sequence numbers make out-of-order acknowledgements harmless) and its claims are
//! released, under the same value-shard lock; until then the write is invisible to index
//! queries. A write that fails after it was registered may or may not be in the log, and
//! may still land later (a WAL client timeout on a queued frame): the collection's indexes
//! are dropped at once, and its claims are kept and no rebuild runs until a storage barrier
//! ([`StorageAdapter::barrier`]) issued after it has settled it. The tail of every write
//! (submit, acknowledgement, bookkeeping) completes even if the caller drops its future.
//! Unique checks are conservative: a value an in-flight write moves away from stays held
//! until that write is acknowledged. A collection without indexes registers only its keys,
//! for per-key ordering and for read-modify-writes. A key RMW reserves its complete input
//! key set under the shard locks, waits every registered predecessor outcome, and reads
//! canonical storage. Shared namespace gates permit independent-key progress; bulk RMW
//! owns the exclusive namespace gate before the write mutex and drains the collection.
//! Failed bounded settlement quarantines the collection until reopen.
//!
//! The locks and indexes are shared by every `IndexedStorage` over one storage (keyed by
//! the storage's [`allocation_lock`](StorageAdapter::allocation_lock), as the catalog's
//! type registry is), so two wrappers over one storage enforce one unique index. An
//! adapter without an allocation lock gets indexes per `IndexedStorage`. Each key namespace
//! has its own registry: collection ids are allocated per namespace. The catalog marks every
//! collection `IndexedStorage` writes ([`adopt`]), and every other write API refuses a
//! marked collection. Until then such a write drops the collection's loaded indexes
//! ([`admit_unindexed`]), so a query never sees stale ones.
//! (Not without an allocation lock: such an adapter shares neither indexes nor catalog, and
//! must be used through one handle.)
//!
//! # Memory
//!
//! Per indexed record the indexes hold: its key once (shared by every map that refers
//! to it), its encoded index values twice (in the record set, to move its entries on the
//! next write, and in the postings), and one hash-set slot per field. A collection
//! without indexes keeps nothing per record, only per key with a write in flight.
//!
//! # Atomicity on the WAL
//!
//! Every write (one record, a batch, a transaction, puts and deletes together) is one
//! `submit_batch`: one WAL frame on `WalStorageAdapter`, so a crash leaves all of it or
//! none of it. An adapter whose batches are not atomic (`StorageAdapter::atomic_batches`)
//! refuses a write of several records that stores one in a collection with a unique field.
//!
//! # Index value encoding
//!
//! An index key is the field's value in an order-preserving, self-delimiting encoding of
//! its JSON form (see [`encode_json_value`]): numbers sort by value whatever their type,
//! width or sign (so `query_by("age", &30)` finds a `u32` field, as the JSON encoding did,
//! and integer bounds select from an `f64` field), exactly for integers up to 128 bits at any
//! depth, strings bytewise, sequences element by element, maps entry by entry in the byte
//! order of their keys (JSON keys are strings, so an integer key sorts as its digits). A
//! wider integer or a number beyond `f64` is refused, never rounded. The JSON
//! text it replaced sorted `9` after `10` and `-1` after `5`, so range queries were wrong
//! across digit counts. A string's encoding without its terminator is a byte prefix of the
//! encoding of every string it prefixes, which is what `query_prefix` scans.

use crate::keys::{collection_prefix, CollectionId};
use dashmap::DashMap;
use once_cell::race::OnceBox;
use parking_lot::{Mutex, MutexGuard, RwLock};
use prkdb_types::error::StorageError;
use prkdb_types::index::{IndexDef, Indexed};
use prkdb_types::storage::{StorageAdapter, WriteOp};
use serde::Serialize;
use smallvec::SmallVec;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::hash::BuildHasher;
use std::ops::Bound;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, PoisonError, Weak};

// ---------------------------------------------------------------------------
// Value encoding
// ---------------------------------------------------------------------------

const TAG_NULL: u8 = 0x10;
const TAG_FALSE: u8 = 0x20;
const TAG_TRUE: u8 = 0x21;
const TAG_NEGATIVE: u8 = 0x30;
const TAG_ZERO: u8 = 0x31;
const TAG_POSITIVE: u8 = 0x32;
const TAG_STR: u8 = 0x50;
const TAG_SEQ: u8 = 0x60;
const TAG_MAP: u8 = 0x70;
/// Ends a sequence or map; below every tag, so a shorter sequence sorts first.
const END: u8 = 0x00;
/// Precedes each map entry.
const ENTRY: u8 = 0x01;

/// The index key of a value given as JSON (what `Indexed::index_values` returns).
pub(crate) fn encode_json_value(json: &[u8]) -> Result<Vec<u8>, StorageError> {
    if let Some(key) = encode_simple_json(json) {
        return Ok(key);
    }
    // Checks syntax, string escapes and nesting depth, so the walk below only has to walk.
    serde_json::from_slice::<serde_json::Value>(json)
        .map_err(|e| StorageError::Serialization(format!("index value is not JSON: {e}")))?;
    let text = std::str::from_utf8(json)
        .map_err(|e| StorageError::Serialization(format!("index value is not UTF-8: {e}")))?;
    let mut out = Vec::with_capacity(json.len() + 16);
    let mut walk = JsonWalk { text, at: 0 };
    walk.value(&mut out)?;
    Ok(out)
}

/// Encodes one JSON value straight from its text. `serde_json::Value` would read an integer
/// over 64 bits inside a sequence or map as the nearest `f64`, merging neighbours (so two
/// different values would share a unique index's key) and misplacing range bounds.
struct JsonWalk<'a> {
    text: &'a str,
    at: usize,
}

impl<'a> JsonWalk<'a> {
    fn malformed(&self) -> StorageError {
        StorageError::Serialization(format!("index value is not JSON at byte {}", self.at))
    }

    /// The next byte that is not whitespace, not consumed.
    fn peek(&mut self) -> Result<u8, StorageError> {
        let bytes = self.text.as_bytes();
        while let Some(b' ' | b'\t' | b'\n' | b'\r') = bytes.get(self.at) {
            #[cfg(any(test, debug_assertions))]
            let previous = self.at;
            self.at += 1;
            #[cfg(any(test, debug_assertions))]
            assert!(self.at > previous, "JSON whitespace made no progress");
        }
        bytes.get(self.at).copied().ok_or_else(|| self.malformed())
    }

    fn value(&mut self, out: &mut Vec<u8>) -> Result<(), StorageError> {
        match self.peek()? {
            b'n' => self.word(4, TAG_NULL, out),
            b't' => self.word(4, TAG_TRUE, out),
            b'f' => self.word(5, TAG_FALSE, out),
            b'"' => {
                out.push(TAG_STR);
                write_str_body(self.string()?.as_bytes(), out);
                out.extend_from_slice(&[0x00, 0x01]);
                Ok(())
            }
            b'[' => {
                out.push(TAG_SEQ);
                #[cfg(any(test, debug_assertions))]
                let previous = self.at;
                self.at += 1;
                #[cfg(any(test, debug_assertions))]
                assert!(self.at > previous, "JSON array opener made no progress");
                while self.peek()? != b']' {
                    #[cfg(any(test, debug_assertions))]
                    let previous = self.at;
                    self.value(out)?;
                    if self.peek()? == b',' {
                        self.at += 1;
                    }
                    #[cfg(any(test, debug_assertions))]
                    assert!(self.at > previous, "JSON array element made no progress");
                }
                self.at += 1;
                out.push(END);
                Ok(())
            }
            b'{' => {
                self.at += 1;
                // Sorted, with the last of equal keys kept, as `serde_json::Value` has them.
                let mut entries = BTreeMap::new();
                while self.peek()? != b'}' {
                    #[cfg(any(test, debug_assertions))]
                    let previous = self.at;
                    let key = self.string()?;
                    self.peek()?;
                    self.at += 1; // ':'
                    let mut value = Vec::new();
                    self.value(&mut value)?;
                    entries.insert(key, value);
                    if self.peek()? == b',' {
                        self.at += 1;
                    }
                    #[cfg(any(test, debug_assertions))]
                    assert!(self.at > previous, "JSON object made no progress");
                }
                self.at += 1;
                out.push(TAG_MAP);
                for (key, value) in entries {
                    out.push(ENTRY);
                    write_str_body(key.as_bytes(), out);
                    out.extend_from_slice(&[0x00, 0x01]);
                    out.extend_from_slice(&value);
                }
                out.push(END);
                Ok(())
            }
            _ => {
                let rest = &self.text[self.at..];
                let len = rest
                    .find(|c: char| !matches!(c, '0'..='9' | '-' | '+' | '.' | 'e' | 'E'))
                    .unwrap_or(rest.len());
                if len == 0 {
                    return Err(self.malformed());
                }
                self.at += len;
                write_number_text(&rest[..len], out)
            }
        }
    }

    fn word(&mut self, len: usize, tag: u8, out: &mut Vec<u8>) -> Result<(), StorageError> {
        self.at += len;
        out.push(tag);
        Ok(())
    }

    /// The string starting here, unescaped.
    fn string(&mut self) -> Result<std::borrow::Cow<'a, str>, StorageError> {
        if self.peek()? != b'"' {
            return Err(self.malformed());
        }
        let bytes = self.text.as_bytes();
        let start = self.at;
        let mut escaped = false;
        let mut end = start + 1;
        loop {
            #[cfg(any(test, debug_assertions))]
            let previous = end;
            match bytes.get(end) {
                Some(b'"') => break,
                Some(b'\\') => {
                    escaped = true;
                    end += 2;
                }
                Some(_) => end += 1,
                None => return Err(self.malformed()),
            }
            #[cfg(any(test, debug_assertions))]
            assert!(end > previous, "JSON string made no progress");
        }
        self.at = end + 1;
        if !escaped {
            return Ok(self.text[start + 1..end].into());
        }
        serde_json::from_str::<String>(&self.text[start..=end])
            .map(Into::into)
            .map_err(|e| StorageError::Serialization(format!("index value is not JSON: {e}")))
    }
}

/// A JSON number, exactly: an integer up to 128 bits, or an `f64`.
fn write_number_text(text: &str, out: &mut Vec<u8>) -> Result<(), StorageError> {
    if let Some((negative, magnitude)) = integer(text) {
        write_number(negative, magnitude, 0, out);
        return Ok(());
    }
    let float = text.contains(['.', 'e', 'E']);
    match text.parse::<f64>() {
        // `-0` is an integer literal with no integer value of its own.
        Ok(f) if f.is_finite() && (float || f == 0.0) => {
            write_float(f, out);
            Ok(())
        }
        Ok(_) => Err(StorageError::Validation(format!(
            "index value {text} has no exact place in an index: integers are supported from \
             i128::MIN to u128::MAX and other numbers within the range of f64; nothing was \
             written or queried"
        ))),
        Err(e) => Err(StorageError::Serialization(format!(
            "index value {text} is not a number: {e}"
        ))),
    }
}

/// An integer literal of at most 128 bits as its sign and magnitude.
fn integer(text: &str) -> Option<(bool, u128)> {
    if let Ok(u) = text.parse::<u64>() {
        return Some((false, u.into()));
    }
    if let Ok(u) = text.parse::<u128>() {
        return Some((false, u));
    }
    let i = text.parse::<i128>().ok().filter(|i| *i < 0)?;
    Some((true, i.unsigned_abs()))
}

/// [`encode_json_value`] without building a `serde_json::Value`, for the common field
/// shapes: an integer, or a string without escapes. `None` for anything else.
fn encode_simple_json(json: &[u8]) -> Option<Vec<u8>> {
    match json.first()? {
        b'"' => {
            let body = json.get(1..json.len() - 1)?;
            if json.len() < 2 || json[json.len() - 1] != b'"' || body.contains(&b'\\') {
                return None;
            }
            let mut out = Vec::with_capacity(body.len() + 3);
            out.push(TAG_STR);
            write_str_body(body, &mut out);
            out.extend_from_slice(&[0x00, 0x01]);
            Some(out)
        }
        b'-' | b'0'..=b'9' => {
            let (negative, magnitude) = integer(std::str::from_utf8(json).ok()?)?;
            let mut out = Vec::with_capacity(number_len(magnitude));
            write_number(negative, magnitude, 0, &mut out);
            Some(out)
        }
        _ => None,
    }
}

/// Reuses a plain string's serializer buffer only when its capacity already matches
/// the encoded key length. Other scalars retain the existing right-sized encoding;
/// serializer scratch capacity must not become retained index state.
fn encode_owned_json_value(mut json: Vec<u8>) -> Result<Vec<u8>, StorageError> {
    if json.first() == Some(&b'"') && json.len() >= 2 && json.last() == Some(&b'"') {
        let body = &json[1..json.len() - 1];
        if !body.contains(&b'\\') && !body.contains(&0) && json.capacity() == json.len() + 1 {
            json[0] = TAG_STR;
            json.truncate(json.len() - 1);
            json.extend_from_slice(&[0x00, 0x01]);
            return Ok(json);
        }
    }
    encode_json_value(&json)
}

/// The index key of a query value: the same encoding as [`encode_json_value`].
pub(crate) fn encode_query_value<V: Serialize + ?Sized>(
    value: &V,
) -> Result<Vec<u8>, StorageError> {
    // Indexed fields arrive as JSON bytes. Preserve that serialization boundary here:
    // to_value widens f32 to f64, whereas to_vec emits its shortest f32 decimal.
    // Using different boundaries makes even a query for the same 0.1f32 miss.
    let json = serde_json::to_vec(value).map_err(|e| {
        StorageError::Serialization(format!("Failed to serialize query value: {e}"))
    })?;
    encode_owned_json_value(json)
}

/// The bytes every encoded string starting with `prefix` starts with.
pub(crate) fn encode_string_prefix(prefix: &str) -> Vec<u8> {
    let mut out = vec![TAG_STR];
    write_str_body(prefix.as_bytes(), &mut out);
    out
}

/// A string's bytes with each `0x00` escaped as `0x00 0xFF`; the terminator `0x00 0x01`
/// then sorts below any continuation, so a string sorts before its extensions.
fn write_str_body(bytes: &[u8], out: &mut Vec<u8>) {
    for &b in bytes {
        out.push(b);
        if b == 0 {
            out.push(0xFF);
        }
    }
}

/// Length of [`write_number`]'s encoding of `mantissa`.
fn number_len(mantissa: u128) -> usize {
    if mantissa == 0 {
        1
    } else if (mantissa << mantissa.leading_zeros()) as u64 == 0 {
        12
    } else {
        20
    }
}

/// `±mantissa × 2^exponent`, exactly, so that numbers sort by value whatever type wrote
/// them: `10`, `10.0` and `10u128` are one key, and integer bounds select floats.
///
/// After a tag for the sign come the exponent of the leading bit (biased, big-endian) and
/// the mantissa shifted to start at its top bit: 64 bits, then `0`, or `1` and the low 64
/// bits if any is set. A negative number's bytes are complemented, reversing their order.
fn write_number(negative: bool, mantissa: u128, exponent: i32, out: &mut Vec<u8>) {
    if mantissa == 0 {
        out.push(TAG_ZERO);
        return;
    }
    let shift = mantissa.leading_zeros();
    let mantissa = mantissa << shift;
    // -1073 (the smallest subnormal) to 1024 (the largest float), 1 to 128 for integers.
    let leading = (exponent + 128 - shift as i32 + 2048) as u16;
    let flip = if negative { 0xFF } else { 0x00 };
    out.push(if negative { TAG_NEGATIVE } else { TAG_POSITIVE });
    let start = out.len();
    out.extend_from_slice(&leading.to_be_bytes());
    out.extend_from_slice(&((mantissa >> 64) as u64).to_be_bytes());
    let low = mantissa as u64;
    out.push(u8::from(low != 0));
    if low != 0 {
        out.extend_from_slice(&low.to_be_bytes());
    }
    for byte in &mut out[start..] {
        *byte ^= flip;
    }
}

fn write_float(f: f64, out: &mut Vec<u8>) {
    if !f.is_finite() {
        // JSON has no such number: serde_json writes them as `null`.
        out.push(TAG_NULL);
        return;
    }
    let bits = f.to_bits();
    let fraction = bits & ((1 << 52) - 1);
    let (mantissa, exponent) = match ((bits >> 52) & 0x7FF) as i32 {
        0 => (fraction, -1074),
        e => (fraction | (1 << 52), e - 1075),
    };
    write_number(f.is_sign_negative(), mantissa.into(), exponent, out);
}

// ---------------------------------------------------------------------------
// Index values, deltas, unique checks
// ---------------------------------------------------------------------------

/// The ordered key can lose the original spelling (for example, negative
/// zero). V1 snapshots require the exact field JSON returned by Indexed.
#[derive(Debug, Clone)]
pub(crate) struct IndexValue {
    ordered: Vec<u8>,
    json: Box<[u8]>,
}

impl std::ops::Deref for IndexValue {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        &self.ordered
    }
}

// Only the ordered key identifies a posting or a unique claim.
impl PartialEq for IndexValue {
    fn eq(&self, other: &Self) -> bool {
        self.ordered == other.ordered
    }
}

pub(crate) type IndexValues = Vec<(&'static str, IndexValue)>;

/// The encoded index values of `record`.
pub(crate) fn index_values_of<T: Indexed>(record: &T) -> Result<IndexValues, StorageError> {
    record
        .index_values()
        .into_iter()
        .map(|(field, json)| {
            Ok((
                field,
                IndexValue {
                    ordered: encode_json_value(&json)?,
                    json: json.into_boxed_slice(),
                },
            ))
        })
        .collect()
}

fn stored_index_values<T: Indexed>(bytes: &[u8]) -> Result<IndexValues, StorageError> {
    let record: T = serde_json::from_slice(bytes).map_err(|e| {
        StorageError::Deserialization(format!("Failed to deserialize stored record: {e}"))
    })?;
    index_values_of(&record)
}

/// A collection's index definitions and how to index one of its stored records, without
/// its type (a transaction holds writes to several types).
#[derive(Clone, Copy)]
pub(crate) struct IndexSpec {
    pub(crate) defs: &'static [IndexDef],
    values_of: fn(&[u8]) -> Result<IndexValues, StorageError>,
}

impl IndexSpec {
    pub(crate) fn of<T: Indexed>() -> Self {
        Self {
            defs: T::indexes(),
            values_of: stored_index_values::<T>,
        }
    }

    /// The index values of a stored (JSON) record.
    pub(crate) fn stored_values(&self, bytes: &[u8]) -> Result<IndexValues, StorageError> {
        (self.values_of)(bytes)
    }
}

impl std::fmt::Debug for IndexSpec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IndexSpec")
            .field("defs", &self.defs)
            .finish_non_exhaustive()
    }
}

// ---------------------------------------------------------------------------
// In-memory field indexes
// ---------------------------------------------------------------------------

/// A stored key, shared by the maps that refer to it (one allocation per write).
type Pk = bytes::Bytes;

/// Fast hashing for shard choice and the shards' maps, seeded randomly once per process
/// (so stored values cannot be chosen to collide), not once per map: a per-map seed costs
/// a seed generation for every value set a write creates.
#[derive(Clone, Debug)]
struct Fast(foldhash::fast::SeedableRandomState);

impl Default for Fast {
    fn default() -> Self {
        static SEED: OnceLock<u64> = OnceLock::new();
        let seed =
            *SEED.get_or_init(|| std::collections::hash_map::RandomState::new().hash_one(0u8));
        Self(foldhash::fast::SeedableRandomState::with_seed(
            seed,
            foldhash::SharedSeed::global_random(),
        ))
    }
}

impl BuildHasher for Fast {
    type Hasher = foldhash::fast::FoldHasher;

    fn build_hasher(&self) -> Self::Hasher {
        self.0.build_hasher()
    }
}
type FastMap<K, V> = HashMap<K, V, Fast>;

/// value -> its entry: the keys indexed under it and the keys of in-flight writes that
/// claim it (unique fields). Hashed: a write's entry moves and an equality lookup are O(1)
/// whatever the collection's size. Range and prefix queries use a per-shard ordered view of
/// a field's distinct values ([`ValueShard::ordered`]), built the first time the field is
/// queried that way and maintained from then on, so writes to fields never range-queried
/// pay nothing for it.
type Postings = hashbrown::HashMap<Vec<u8>, Entry, Fast>;
type FastSet<T> = HashSet<T, Fast>;
/// A field's distinct indexed values in one shard, in order.
type OrderedValues = BTreeSet<Vec<u8>>;

/// One value of one field. A claim and the entry it becomes on acknowledgement share the
/// value's allocation; an entry with neither keys nor claims is removed.
#[derive(Debug, Default)]
struct Entry {
    pks: PkSet,
    claims: SmallVec<[Pk; 1]>,
}

/// A value's keys: one (every unique value, most others) without a set allocation.
#[derive(Debug, Default)]
enum PkSet {
    #[default]
    Empty,
    One(Pk),
    Many(FastSet<Pk>),
}

impl PkSet {
    fn insert(&mut self, pk: &Pk) {
        match self {
            PkSet::Empty => *self = PkSet::One(pk.clone()),
            PkSet::One(one) if one == pk => {}
            PkSet::One(one) => {
                let mut set = FastSet::default();
                set.insert(std::mem::take(one));
                set.insert(pk.clone());
                *self = PkSet::Many(set);
            }
            PkSet::Many(set) => {
                set.insert(pk.clone());
            }
        }
    }

    fn remove(&mut self, pk: &[u8]) {
        match self {
            PkSet::One(one) if **one == *pk => *self = PkSet::Empty,
            PkSet::Many(set) => {
                set.remove(pk);
                if set.is_empty() {
                    *self = PkSet::Empty;
                }
            }
            _ => {}
        }
    }

    fn is_empty(&self) -> bool {
        matches!(self, PkSet::Empty)
    }

    fn len(&self) -> usize {
        match self {
            PkSet::Empty => 0,
            PkSet::One(_) => 1,
            PkSet::Many(set) => set.len(),
        }
    }

    fn iter(&self) -> impl Iterator<Item = &Pk> {
        let (one, many) = match self {
            PkSet::Empty => (None, None),
            PkSet::One(pk) => (Some(pk), None),
            PkSet::Many(set) => (None, Some(set.iter())),
        };
        one.into_iter().chain(many.into_iter().flatten())
    }
}

/// Shards per collection, for keys and for index values each. Writes to different keys and
/// values take different locks, so concurrent writers to one collection do not queue on a
/// single lock.
const SHARDS: usize = 256;

/// [`SHARDS`] locks, each allocated when its shard is first locked for a write. A
/// collection's first insert touches two shards; building all 512 up front cost it
/// 150 KB, as every small collection then kept. A shard, once allocated, is never replaced,
/// so its lock is one lock for the collection's lifetime.
#[derive(Debug)]
struct Shards256<T>(Box<[OnceBox<Mutex<T>>]>);

impl<T: Default> Shards256<T> {
    fn new() -> Self {
        Self((0..SHARDS).map(|_| OnceBox::new()).collect())
    }

    /// Shard `i`, allocated if this is its first use.
    fn at(&self, i: usize) -> &Mutex<T> {
        self.0[i].get_or_init(Box::default)
    }

    /// Shard `i`, unless nothing was ever stored in it.
    fn get(&self, i: usize) -> Option<&Mutex<T>> {
        self.0[i].get()
    }

    /// The allocated shards, in order. A shard allocated meanwhile may be missed: callers
    /// that need every registration hold `meta` or the namespace, as they must to lock the
    /// shards one at a time.
    fn iter(&self) -> impl Iterator<Item = &Mutex<T>> {
        self.0.iter().filter_map(OnceBox::get)
    }
}

/// The keys of one shard: in-flight writes, and each indexed key's current values with the
/// sequence number of the write that set them. A collection without indexes keeps no
/// `records`.
#[derive(Debug, Default)]
struct KeyShard {
    pending: FastMap<Pk, Pending>,
    /// Allocated only while an RMW reserves keys in this shard.
    reservations: Option<FastMap<Pk, Arc<Submitted>>>,
    /// Writers waiting for a reserved key, first come first served: a released reservation
    /// passes straight to the head of its key's queue ([`hand_off`]), so a key stays
    /// reserved while anyone waits and a stream of updates cannot starve a waiter (a racing
    /// wake-all let some same-key updates wait seconds). Allocated only while someone waits.
    /// Acquisition rules and the fair-lock caveat: see [`reserve`].
    queues: Option<FastMap<Pk, std::collections::VecDeque<Arc<Ticket>>>>,
    /// Registered writes to this shard's keys not yet finished (a rebuild waits for every
    /// shard's to reach zero). Counted under the shard's lock: no shared counter that every
    /// writer of the collection would bounce between cores.
    in_flight: usize,
    /// pk -> (write sequence, values; `None` = deleted, kept only while a write to the key
    /// is in flight so an older write acknowledged later cannot resurrect it).
    records: FastMap<Pk, (u64, Option<IndexValues>)>,
}

/// The index values of one shard: field -> value -> entry (indexed keys and in-flight
/// claims).
#[derive(Debug, Default)]
struct ValueShard {
    /// Per field (a handful: looked up by name, not hashed).
    postings: SmallVec<[(&'static str, Postings); 4]>,
    /// The shard's distinct indexed values of each field a range or prefix query has used,
    /// in order; kept in step with `postings` once present.
    ordered: SmallVec<[(&'static str, OrderedValues); 2]>,
}

impl ValueShard {
    fn postings(&self, field: &str) -> Option<&Postings> {
        self.postings
            .iter()
            .find(|(f, _)| *f == field)
            .map(|(_, p)| p)
    }

    fn postings_mut(&mut self, field: &str) -> Option<&mut Postings> {
        self.postings
            .iter_mut()
            .find(|(f, _)| *f == field)
            .map(|(_, p)| p)
    }

    fn ordered_mut(&mut self, field: &str) -> Option<&mut BTreeSet<Vec<u8>>> {
        self.ordered
            .iter_mut()
            .find(|(f, _)| *f == field)
            .map(|(_, o)| o)
    }

    /// `field`'s entry for `value`, created if missing.
    fn entry(&mut self, field: &'static str, value: &[u8]) -> &mut Entry {
        let at = match self.postings.iter().position(|(f, _)| *f == field) {
            Some(at) => at,
            None => {
                self.postings.push((field, Postings::default()));
                self.postings.len() - 1
            }
        };
        self.postings[at].1.entry_ref(value).or_default()
    }

    /// Indexes `pk` under `value`; `claimed`: `pk`'s own claim on it ends in the same step.
    fn add(&mut self, field: &'static str, value: &[u8], pk: &Pk, claimed: bool) {
        let entry = self.entry(field, value);
        let was_empty = entry.pks.is_empty();
        entry.pks.insert(pk);
        if claimed {
            if let Some(i) = entry.claims.iter().position(|h| h == pk) {
                entry.claims.swap_remove(i);
            }
        }
        if was_empty {
            if let Some(ordered) = self.ordered_mut(field) {
                ordered.insert(value.to_vec());
            }
        }
    }

    fn remove(&mut self, field: &str, value: &[u8], pk: &[u8]) {
        let Some(postings) = self.postings_mut(field) else {
            return;
        };
        let Some(entry) = postings.get_mut(value) else {
            return;
        };
        let had = !entry.pks.is_empty();
        entry.pks.remove(pk);
        let emptied = had && entry.pks.is_empty();
        if entry.pks.is_empty() && entry.claims.is_empty() {
            postings.remove(value);
        }
        if emptied {
            if let Some(ordered) = self.ordered_mut(field) {
                ordered.remove(value);
            }
        }
    }

    /// `field`'s ordered view in this shard, built from its postings on first use.
    fn ordered(&mut self, field: &'static str) -> &BTreeSet<Vec<u8>> {
        let at = match self.ordered.iter().position(|(f, _)| *f == field) {
            Some(at) => at,
            None => {
                let built: BTreeSet<Vec<u8>> = self
                    .postings(field)
                    .map(|p| {
                        p.iter()
                            .filter(|(_, e)| !e.pks.is_empty())
                            .map(|(v, _)| v.clone())
                            .collect()
                    })
                    .unwrap_or_default();
                self.ordered.push((field, built));
                self.ordered.len() - 1
            }
        };
        &self.ordered[at].1
    }

    fn claim(&mut self, field: &'static str, value: &[u8], pk: &Pk) {
        self.entry(field, value).claims.push(pk.clone());
    }

    fn release(&mut self, field: &str, value: &[u8], pk: &[u8]) {
        let Some(postings) = self.postings_mut(field) else {
            return;
        };
        let Some(entry) = postings.get_mut(value) else {
            return;
        };
        if let Some(i) = entry.claims.iter().position(|h| **h == *pk) {
            entry.claims.swap_remove(i);
        }
        if entry.pks.is_empty() && entry.claims.is_empty() {
            postings.remove(value);
        }
    }

    /// Drops every indexed key (a failed write), keeping in-flight claims.
    fn clear_indexed(&mut self) {
        for (_, postings) in self.postings.iter_mut() {
            postings.retain(|_, entry| {
                entry.pks = PkSet::Empty;
                !entry.claims.is_empty()
            });
        }
        self.ordered.clear();
    }

    /// Whether a key other than `pk`, and not one `rewritten` reports, holds or claims
    /// `value` in `field`.
    fn held_by_other(
        &self,
        field: &str,
        value: &[u8],
        pk: &[u8],
        rewritten: &impl Fn(&[u8]) -> bool,
    ) -> bool {
        let other = |h: &Pk| **h != *pk && !rewritten(h);
        self.postings(field)
            .and_then(|postings| postings.get(value))
            .is_some_and(|entry| entry.pks.iter().any(other) || entry.claims.iter().any(other))
    }
}

/// The in-flight (registered, not yet finished) writes to one key.
#[derive(Debug)]
struct Pending {
    /// The latest of them: its sequence number, whether it puts a record, and
    /// whether it has been submitted to storage yet.
    seq: u64,
    present: bool,
    submitted: Arc<Submitted>,
    count: usize,
    /// Allocated only when canonical input/rebuild waits for this key's outcomes.
    drained: Option<Arc<Submitted>>,
    /// One of them deletes the key (so the last to finish drops any deletion marker).
    deletes: bool,
}

/// Set once a registered write has been submitted to storage (its log position fixed), or
/// has given up before submitting. A later write to the same key waits for it before
/// submitting, so writes to one key reach the log in the order they were registered.
#[derive(Debug, Default)]
pub(crate) struct Submitted {
    done: std::sync::atomic::AtomicBool,
    /// Writes waiting in [`Self::wait`]: `set` skips `Notify` (a mutex) when there are
    /// none, the common case.
    waiters: AtomicUsize,
    notify: tokio::sync::Notify,
}

impl Submitted {
    fn set(&self) {
        // SeqCst on both sides (here and in `wait`): either the waiter sees `done`, or
        // this sees the waiter.
        self.done.store(true, Ordering::SeqCst);
        if self.waiters.load(Ordering::SeqCst) > 0 {
            self.notify.notify_waiters();
        }
    }

    async fn wait(&self) {
        if self.done.load(Ordering::Acquire) {
            return;
        }
        struct Waiting<'a>(&'a AtomicUsize);
        impl Drop for Waiting<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::SeqCst);
            }
        }
        self.waiters.fetch_add(1, Ordering::SeqCst);
        let _waiting = Waiting(&self.waiters);
        loop {
            // Created before the check: `notify_waiters` wakes it even if not yet polled.
            let notified = self.notify.notified();
            if self.done.load(Ordering::SeqCst) {
                break;
            }
            notified.await;
        }
    }
}

/// A writer's place in a reserved key's queue ([`KeyShard::queues`]). When its turn
/// comes, the key's reservation is installed for `owner` before `granted` is set.
#[derive(Debug, Default)]
struct Ticket {
    owner: Arc<Submitted>,
    granted: Submitted,
}

/// Releases `pk`'s reservation in `shard`: it passes to the next queued ticket, whose
/// `granted` the caller sets once it has dropped the shard's lock, or ends if nobody
/// waits.
fn hand_off(shard: &mut KeyShard, pk: &Pk) -> Option<Arc<Ticket>> {
    let next = shard.queues.as_mut().and_then(|queues| {
        let queue = queues.get_mut(pk)?;
        let next = queue.pop_front();
        if queue.is_empty() {
            queues.remove(pk);
        }
        next
    });
    if shard
        .queues
        .as_ref()
        .is_some_and(|queues| queues.is_empty())
    {
        shard.queues = None;
    }
    let reservations = shard.reservations.get_or_insert_with(FastMap::default);
    match &next {
        Some(ticket) => {
            reservations.insert(pk.clone(), ticket.owner.clone());
        }
        None => {
            reservations.remove(pk);
        }
    }
    if reservations.is_empty() {
        shard.reservations = None;
    }
    next
}

/// Joins `pk`'s queue in `shard`.
fn enqueue(shard: &mut KeyShard, pk: &Pk, ticket: &Arc<Ticket>) {
    shard
        .queues
        .get_or_insert_with(FastMap::default)
        .entry(pk.clone())
        .or_default()
        .push_back(ticket.clone());
}

/// Whether `pk` is reserved by someone other than `owner`. A key with writers queued is
/// always reserved (a release hands it to the next ticket), so a newcomer queues behind
/// them.
fn taken_by_other(shard: &KeyShard, pk: &Pk, owner: &Arc<Submitted>) -> bool {
    shard
        .reservations
        .as_ref()
        .and_then(|reservations| reservations.get(pk))
        .is_some_and(|holder| !Arc::ptr_eq(holder, owner))
}

/// A ticket that has joined a key's queue (or been granted the key) and must give its
/// place back if dropped before its holder takes over the reservation: a queued ticket
/// leaves the queue, a granted one passes the key on.
struct QueuedTicket {
    index: Arc<CollectionIndex>,
    pk: Pk,
    ticket: Arc<Ticket>,
    armed: bool,
}

impl QueuedTicket {
    /// The holder now owns the reservation (or has handed it on itself).
    fn disarm(mut self) {
        self.armed = false;
    }
}

impl Drop for QueuedTicket {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let next = {
            let mut shard = self.index.keys.at(self.index.key_shard(&self.pk)).lock();
            let queued = shard
                .queues
                .as_mut()
                .and_then(|queues| queues.get_mut(&self.pk))
                .and_then(|queue| {
                    let at = queue.iter().position(|t| Arc::ptr_eq(t, &self.ticket))?;
                    queue.remove(at)
                });
            if queued.is_some() {
                if let Some(queues) = shard.queues.as_mut() {
                    if queues.get(&self.pk).is_some_and(|q| q.is_empty()) {
                        queues.remove(&self.pk);
                    }
                    if queues.is_empty() {
                        shard.queues = None;
                    }
                }
                None
            } else if shard
                .reservations
                .as_ref()
                .and_then(|reservations| reservations.get(&self.pk))
                .is_some_and(|holder| Arc::ptr_eq(holder, &self.ticket.owner))
            {
                hand_off(&mut shard, &self.pk)
            } else {
                None
            }
        };
        // A writer that waits for this ticket's holder to release (instead of queueing)
        // must not wait forever.
        self.ticket.owner.set();
        if let Some(next) = next {
            next.granted.set();
        }
    }
}

/// The keys a [`reserve`] call reserved before its [`Exclusive`] exists: released (each
/// passed to its next queued ticket) if the call is dropped or fails first.
struct ReservedKeys {
    index: Arc<CollectionIndex>,
    owner: Arc<Submitted>,
    keys: SmallVec<[Pk; 1]>,
    armed: bool,
}

impl Drop for ReservedKeys {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let mut wake: SmallVec<[Arc<Ticket>; 1]> = SmallVec::new();
        for pk in &self.keys {
            let mut shard = self.index.keys.at(self.index.key_shard(pk)).lock();
            let ours = shard
                .reservations
                .as_ref()
                .and_then(|reservations| reservations.get(pk))
                .is_some_and(|holder| Arc::ptr_eq(holder, &self.owner));
            if ours {
                wake.extend(hand_off(&mut shard, pk));
            }
        }
        self.owner.set();
        for next in wake {
            next.granted.set();
        }
    }
}

/// Passes every key in `granted` (keys a plain write was granted) to its next queued ticket,
/// under the caller's key-shard guards, and signals each ticket's holder released. A ticket
/// whose shard is missing from the guards (an internal error) is not dropped here, which
/// would relock a shard those guards hold: it moves to `wake`, which drops it after the
/// locks are released, so its key is still passed on.
fn release_granted(
    granted: &mut SmallVec<[(usize, QueuedTicket); 1]>,
    key_guards: &mut [Guards<'_, KeyShard>],
    indexes: &[Arc<CollectionIndex>],
    wake: &mut WakeOnDrop,
) -> Result<(), StorageError> {
    let mut failed = None;
    for (at, queued) in granted.drain(..) {
        match guard_for(&mut key_guards[at], indexes[at].key_shard(&queued.pk)) {
            Ok(shard) => {
                if shard
                    .reservations
                    .as_ref()
                    .and_then(|reservations| reservations.get(&queued.pk))
                    .is_some_and(|holder| Arc::ptr_eq(holder, &queued.ticket.owner))
                {
                    wake.0.extend(hand_off(shard, &queued.pk));
                }
            }
            Err(error) => {
                failed.get_or_insert(error);
                // Released (and its holder signalled) once the caller's locks are gone.
                wake.1.push(queued);
                continue;
            }
        }
        queued.ticket.owner.set();
        queued.disarm();
    }
    failed.map_or(Ok(()), Err)
}

/// Tickets granted by hand-offs made under shard locks, woken once the locks are released:
/// explicitly, or when dropped on an early return, so no granted waiter is left asleep.
///
/// `deferred` holds granted tickets that could not be released under the locks (an internal
/// error): dropped here, after the locks, so each still passes its key on.
#[derive(Default)]
struct WakeOnDrop(SmallVec<[Arc<Ticket>; 1]>, SmallVec<[QueuedTicket; 1]>);

impl WakeOnDrop {
    fn wake(&mut self) {
        for ticket in self.0.drain(..) {
            ticket.granted.set();
        }
        self.1.clear();
    }
}

impl Drop for WakeOnDrop {
    fn drop(&mut self) {
        self.wake();
    }
}

/// Marks a write submitted when dropped, on every path (success, error, panic).
struct SetOnDrop(Arc<Submitted>);

impl Drop for SetOnDrop {
    fn drop(&mut self) {
        self.0.set();
    }
}

/// Whether the indexes are usable, and whether a read-modify-write holds the collection.
#[derive(Debug, Default)]
struct Meta {
    loaded: bool,
    exclusive: bool,
    quarantine: Option<String>,
}

/// One collection's indexes and in-flight writes.
///
/// A write's unique check and registration happen atomically under `meta` (shared) and the
/// locks of the key and value shards it touches, taken in a fixed order (meta, key shards,
/// value shards; collections by id). Finishing a write takes its key's shard, then the
/// value shards it changes, one at a time. `write` (an async mutex) is taken only to load
/// the indexes, by the name-based record API, and by a read-modify-write for the time
/// between its read and its registration ([`Exclusive`]).
#[derive(Debug)]
pub(crate) struct CollectionIndex {
    pub(crate) name: Arc<str>,
    write: Arc<tokio::sync::Mutex<()>>,
    namespace: Arc<tokio::sync::RwLock<()>>,
    quarantined: tokio::sync::Notify,
    quarantine_set: std::sync::atomic::AtomicBool,
    meta: RwLock<Meta>,
    keys: Shards256<KeyShard>,
    values: Shards256<ValueShard>,
    hasher: Fast,
    /// The collection's `#[index(unique)]` fields, set by the first load. A unique value's
    /// entries and claims live in the shard of `(field, value)`, so one lock covers its
    /// check and claim; a non-unique value's entries are spread by key, so a value many
    /// records share is not one hot lock.
    unique: OnceLock<Box<[&'static str]>>,
    /// Every indexed field, set by the first load.
    fields: OnceLock<Box<[&'static str]>>,
    /// Writes past the indexes ([`admit_unindexed`]) not yet finished, including failed ones whose
    /// outcome a storage barrier has not settled yet. [`commit`]'s writes are counted per
    /// key shard ([`KeyShard::in_flight`]).
    in_flight: AtomicUsize,
    /// Signalled when a write finishes while a rebuild waits for the last one.
    drained: tokio::sync::Notify,
    /// Rebuilds waiting in [`Self::drain`].
    draining: AtomicUsize,
    /// The catalog's "managed by IndexedStorage" mark is known to be written, and every
    /// name-based write admitted before it has finished.
    marked: std::sync::atomic::AtomicBool,
    /// Updates that move a record from one indexed value to another ([`Self::apply`]).
    moves: Moves,
}

/// Lets a query over many value shards tell whether a record moved between them while it
/// looked: it would see the record in neither place, or in both. Queries scan without a
/// lock and only fall back to holding moves off if one overlapped.
#[derive(Debug, Default)]
struct Moves {
    started: AtomicUsize,
    finished: AtomicUsize,
    /// Shared by moves, exclusive to a scan that must not overlap one.
    gate: RwLock<()>,
}

impl Moves {
    fn begin(&self) -> impl Drop + '_ {
        struct Move<'a>(
            &'a Moves,
            #[allow(dead_code)] parking_lot::RwLockReadGuard<'a, ()>,
        );
        impl Drop for Move<'_> {
            fn drop(&mut self) {
                self.0.finished.fetch_add(1, Ordering::SeqCst);
            }
        }
        let gate = self.gate.read();
        self.started.fetch_add(1, Ordering::SeqCst);
        Move(self, gate)
    }

    /// `scan`'s result from a run that no move overlapped.
    fn undisturbed<R>(&self, scan: impl Fn() -> R) -> R {
        let finished = self.finished.load(Ordering::SeqCst);
        let found = scan();
        // A move the scan saw any part of had started; if all that started by now had
        // finished before the scan, it saw each of them whole.
        if self.started.load(Ordering::SeqCst) == finished {
            return found;
        }
        let _still = self.gate.write();
        scan()
    }
}

/// Read access to a collection's field indexes ([`CollectionIndex::read`]).
pub(crate) struct FieldIndexes<'a>(&'a CollectionIndex);

impl FieldIndexes<'_> {
    /// Primary keys whose `field` is `value`, in key order.
    pub(crate) fn lookup(&self, field: &str, value: &[u8]) -> Vec<Vec<u8>> {
        let pick = |shard: &ValueShard| -> Vec<Vec<u8>> {
            shard
                .postings(field)
                .and_then(|postings| postings.get(value))
                .map(|entry| entry.pks.iter().map(|pk| pk.to_vec()).collect())
                .unwrap_or_default()
        };
        let Some(shard) = self.0.values.get(self.0.value_shard(field, value)) else {
            return Vec::new();
        };
        let mut pks = pick(&shard.lock());
        pks.sort_unstable();
        pks
    }

    /// Primary keys whose `field` is within the bounds, in value order.
    pub(crate) fn range(&self, field: &str, lo: Bound<&[u8]>, hi: Bound<&[u8]>) -> Vec<Vec<u8>> {
        let empty = match (lo, hi) {
            (Bound::Included(l), Bound::Included(h)) => l > h,
            (Bound::Included(l) | Bound::Excluded(l), Bound::Excluded(h))
            | (Bound::Excluded(l), Bound::Included(h)) => l >= h,
            _ => false,
        };
        if empty {
            return Vec::new();
        }
        self.merged(field, (lo, hi), |_| true)
    }

    /// Primary keys whose `field`'s encoded value starts with `prefix`, in value order.
    pub(crate) fn prefix(&self, field: &str, prefix: &[u8]) -> Vec<Vec<u8>> {
        self.merged(field, (Bound::Included(prefix), Bound::Unbounded), |v| {
            v.starts_with(prefix)
        })
    }

    /// The keys of `field`'s values within `bounds` (walked in order, stopping at the
    /// first value `go_on` rejects) from every value shard's ordered view, merged in value
    /// order, then key order.
    fn merged(
        &self,
        field: &str,
        bounds: (Bound<&[u8]>, Bound<&[u8]>),
        go_on: impl Fn(&[u8]) -> bool,
    ) -> Vec<Vec<u8>> {
        let Some(field) = self.0.static_field(field) else {
            return Vec::new();
        };
        let mut entries = self
            .0
            .moves
            .undisturbed(|| self.within(field, bounds, &go_on));
        entries.sort_unstable();
        entries.into_iter().map(|(_, pk)| pk).collect()
    }

    /// `(value, key)` pairs for [`Self::merged`], unordered, one shard at a time.
    fn within(
        &self,
        field: &'static str,
        bounds: (Bound<&[u8]>, Bound<&[u8]>),
        go_on: &impl Fn(&[u8]) -> bool,
    ) -> Vec<(Vec<u8>, Vec<u8>)> {
        let mut entries: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        for shard in self.0.values.iter() {
            let mut shard = shard.lock();
            let shard = &mut *shard;
            let values: Vec<Vec<u8>> = shard
                .ordered(field)
                .range::<[u8], _>(bounds)
                .take_while(|v| go_on(v))
                .cloned()
                .collect();
            let Some(postings) = shard.postings(field) else {
                continue;
            };
            for value in values {
                if let Some(entry) = postings.get(&value) {
                    entries.extend(entry.pks.iter().map(|pk| (value.clone(), pk.to_vec())));
                }
            }
        }
        entries
    }

    /// Indexed records.
    pub(crate) fn record_count(&self) -> usize {
        self.0
            .keys
            .iter()
            .map(|shard| {
                shard
                    .lock()
                    .records
                    .values()
                    .filter(|(_, v)| v.is_some())
                    .count()
            })
            .sum()
    }

    /// `(fields, distinct values, entries)`.
    pub(crate) fn counts(&self) -> (usize, usize, usize) {
        let mut fields = HashSet::new();
        let mut values: HashSet<(&'static str, Vec<u8>)> = HashSet::new();
        let mut entries = 0;
        for shard in self.0.values.iter() {
            for (field, postings) in &shard.lock().postings {
                for (value, entry) in postings.iter().filter(|(_, e)| !e.pks.is_empty()) {
                    fields.insert(*field);
                    values.insert((*field, value.clone()));
                    entries += entry.pks.len();
                }
            }
        }
        (fields.len(), values.len(), entries)
    }

    /// A copy in the saved-index-file shape.
    pub(crate) fn export(&self) -> BTreeMap<String, BTreeMap<Vec<u8>, Vec<Vec<u8>>>> {
        let mut out: BTreeMap<String, BTreeMap<Vec<u8>, Vec<Vec<u8>>>> = BTreeMap::new();
        for shard in self.0.keys.iter() {
            for (pk, (_, record)) in &shard.lock().records {
                for (field, value) in record.iter().flatten() {
                    out.entry(field.to_string())
                        .or_default()
                        .entry(value.json.to_vec())
                        .or_default()
                        .push(pk.to_vec());
                }
            }
        }
        for keys in out.values_mut().flat_map(|values| values.values_mut()) {
            keys.sort_unstable();
        }
        out
    }
}

impl CollectionIndex {
    fn new(name: &str) -> Self {
        Self {
            name: Arc::from(name),
            write: Arc::new(tokio::sync::Mutex::new(())),
            namespace: Arc::new(tokio::sync::RwLock::new(())),
            quarantined: tokio::sync::Notify::new(),
            quarantine_set: std::sync::atomic::AtomicBool::new(false),
            meta: RwLock::new(Meta::default()),
            keys: Shards256::new(),
            values: Shards256::new(),
            hasher: Fast::default(),
            unique: OnceLock::new(),
            fields: OnceLock::new(),
            in_flight: AtomicUsize::new(0),
            drained: tokio::sync::Notify::new(),
            draining: AtomicUsize::new(0),
            marked: std::sync::atomic::AtomicBool::new(false),
            moves: Moves::default(),
        }
    }

    /// Whether the catalog's "managed by IndexedStorage" mark is known to be written.
    pub(crate) fn is_marked(&self) -> bool {
        self.marked.load(Ordering::Acquire)
    }

    pub(crate) fn set_marked(&self) {
        self.marked.store(true, Ordering::Release);
    }

    fn key_shard(&self, pk: &[u8]) -> usize {
        (self.hasher.hash_one(pk) as usize) % SHARDS
    }

    /// The shard of a value: its entries, its claims (unique fields) and its place in the
    /// field's ordered view. One lock covers a unique value's check and claim.
    fn value_shard(&self, field: &str, value: &[u8]) -> usize {
        (self.hasher.hash_one((field, value)) as usize) % SHARDS
    }

    /// The `'static` name of indexed field `field`.
    fn static_field(&self, field: &str) -> Option<&'static str> {
        self.fields.get()?.iter().copied().find(|f| *f == field)
    }

    /// Runs `f` over the field indexes, which show every acknowledged write and no write
    /// before its acknowledgement; `None` if they are not loaded (a failed write dropped
    /// them): the caller loads them and asks again, rather than see a transiently empty
    /// index.
    pub(crate) fn read<R>(&self, f: impl FnOnce(&FieldIndexes<'_>) -> R) -> Option<R> {
        let meta = self.meta.read();
        meta.loaded.then(|| f(&FieldIndexes(self)))
    }

    pub(crate) fn is_loaded(&self) -> bool {
        self.meta.read().loaded
    }

    /// A quarantined collection retains its unresolved mutations until reopen.
    pub(crate) fn check_healthy(&self) -> Result<(), StorageError> {
        if !self.quarantine_set.load(Ordering::Acquire) {
            return Ok(());
        }
        if let Some(reason) = &self.meta.read().quarantine {
            return Err(StorageError::Internal(format!(
                "collection {} quarantined ({reason}); dependent write \
                 was not submitted; reopen the database",
                self.name
            )));
        }
        Ok(())
    }

    fn quarantine(&self, error: &StorageError) {
        {
            let mut meta = self.meta.write();
            meta.loaded = false;
            meta.quarantine.get_or_insert_with(|| error.to_string());
            self.quarantine_set.store(true, Ordering::Release);
        }
        self.quarantined.notify_waiters();
        self.drained.notify_waiters();
    }

    /// Every dependent asynchronous wait is interrupted by quarantine.
    pub(crate) async fn healthy_wait<F: std::future::Future>(
        &self,
        future: F,
    ) -> Result<F::Output, StorageError> {
        let quarantine = self.quarantined.notified();
        self.check_healthy()?;
        tokio::select! {
            biased;
            _ = quarantine => {
                self.check_healthy()?;
                Err(StorageError::Internal(format!(
                    "collection {} received a quarantine signal without a reason; reopen the database", self.name
                )))
            }
            result = future => {
                self.check_healthy()?;
                Ok(result)
            }
        }
    }

    /// A namespace/write hold prevents new registration while this stable snapshot
    /// settles. Per-key signals avoid collection-wide wakes and repeated shard scans.
    async fn drain(&self) -> Result<(), StorageError> {
        self.check_healthy()?;
        let mut outcomes: SmallVec<[Arc<Submitted>; 1]> = SmallVec::new();
        // Registering a write requires loaded indexes, and the first load sets `fields`.
        if self.fields.get().is_some() {
            for shard in self.keys.iter() {
                for pending in shard.lock().pending.values_mut() {
                    outcomes.push(
                        pending
                            .drained
                            .get_or_insert_with(|| Arc::new(Submitted::default()))
                            .clone(),
                    );
                }
            }
        }
        for outcome in outcomes {
            self.healthy_wait(outcome.wait()).await?;
        }
        // Only name-based writes use the collection-wide counter/notification. The
        // caller owns write, so no new name write can enter after this snapshot.
        if self.in_flight.load(Ordering::Acquire) == 0 {
            return self.check_healthy();
        }
        struct Waiting<'a>(&'a AtomicUsize);
        impl Drop for Waiting<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::SeqCst);
            }
        }
        self.draining.fetch_add(1, Ordering::SeqCst);
        let _waiting = Waiting(&self.draining);
        loop {
            let notified = self.drained.notified();
            self.check_healthy()?;
            if self.in_flight.load(Ordering::SeqCst) == 0 {
                return Ok(());
            }
            self.healthy_wait(notified).await?;
        }
    }

    fn end_in_flight(&self) {
        if self.in_flight.fetch_sub(1, Ordering::SeqCst) == 1
            && self.draining.load(Ordering::SeqCst) > 0
        {
            self.drained.notify_waiters();
        }
    }

    /// Replaces the indexes with `records` (a rebuild); no write is in flight.
    fn install(&self, defs: &[IndexDef], records: Vec<(Pk, IndexValues)>) {
        // Rebuilds reuse the immutable definitions already published for this type.
        let initialize_fields = || {
            self.unique
                .get_or_init(|| defs.iter().filter(|d| d.unique).map(|d| d.field).collect());
            self.fields
                .get_or_init(|| defs.iter().map(|d| d.field).collect());
        };
        if records.is_empty() && self.fields.get().is_none() {
            #[cfg(test)]
            if let Some(before_lock) = tests::BEFORE_EMPTY_LOCK.take() {
                before_lock(self);
            }
            let mut meta = self.meta.write();
            if meta.quarantine.is_some() {
                return;
            }
            // An empty canonical first load has never admitted an indexed write:
            // registration requires loaded metadata and field definitions. The shards
            // are therefore still their pristine defaults. Recovery after established
            // fields always takes the full clearing path below, even for no rows.
            if !meta.loaded && self.fields.get().is_none() {
                initialize_fields();
                meta.loaded = true;
                return;
            }
        }
        initialize_fields();
        let mut keys: Vec<KeyShard> = (0..SHARDS).map(|_| KeyShard::default()).collect();
        let mut values: Vec<ValueShard> = (0..SHARDS).map(|_| ValueShard::default()).collect();
        #[cfg(test)]
        tests::FULL_REBUILDS.with(|count| count.set(count.get() + 1));
        for (pk, record) in records {
            for (field, value) in &record {
                values[self.value_shard(field, value)].add(field, value, &pk, false);
            }
            keys[self.key_shard(&pk)]
                .records
                .insert(pk, (0, Some(record)));
        }
        for def in defs.iter().filter(|def| def.unique) {
            let shared = values
                .iter()
                .filter_map(|shard| shard.postings(def.field))
                .flat_map(|postings| postings.values())
                .filter(|entry| entry.pks.len() > 1)
                .count();
            if shared > 0 {
                // Written before enforcement, or by an adapter without atomic batches.
                tracing::warn!(
                    collection = &*self.name,
                    field = def.field,
                    values = shared,
                    "stored records share values of a unique index; writes that keep such a \
                     value are refused until the duplicates are changed or deleted"
                );
            }
        }
        let mut meta = self.meta.write();
        if meta.quarantine.is_some() {
            return;
        }
        for (i, fresh) in keys.into_iter().enumerate() {
            if !fresh.records.is_empty() {
                self.keys.at(i).lock().records = fresh.records;
            } else if let Some(shard) = self.keys.get(i) {
                shard.lock().records = fresh.records;
            }
        }
        for (i, fresh) in values.into_iter().enumerate() {
            let shard = if fresh.postings.is_empty() {
                self.values.get(i)
            } else {
                Some(self.values.at(i))
            };
            if let Some(shard) = shard {
                let mut shard = shard.lock();
                shard.postings = fresh.postings;
                shard.ordered.clear();
            }
        }
        meta.loaded = true;
    }

    /// Drops the indexes after a failed write (its frame may or may not be in the log);
    /// they are rebuilt from storage once no write is in flight. In-flight writes' claims
    /// and pending outcomes stay.
    fn unload(&self) {
        let mut meta = self.meta.write();
        meta.loaded = false;
        for shard in self.keys.iter() {
            shard.lock().records.clear();
        }
        for shard in self.values.iter() {
            shard.lock().clear_indexed();
        }
    }

    /// Ends `writes`. `acked`: its values become visible in the indexes, each unique
    /// claim turning into its entry under one lock. Otherwise (the write failed, and a
    /// storage barrier has settled whether it landed; the indexes were dropped when it
    /// failed) only its claims are released. Either way its keys' pending entries end.
    fn finish(&self, defs: &[IndexDef], writes: &mut [PendingWrite], acked: bool) {
        let indexed = !defs.is_empty();
        let unique = |field: &str| defs.iter().any(|d| d.unique && d.field == field);
        for write in writes.iter_mut() {
            let next = write.next.as_mut().map(|n| std::mem::take(&mut n.values));
            let mut keys = self.keys.at(write.shard).lock();
            if indexed {
                if acked {
                    self.apply(&mut keys, &write.pk, write.seq, next, &unique);
                } else {
                    for (field, value) in next.iter().flatten().filter(|(f, _)| unique(f)) {
                        self.values
                            .at(self.value_shard(field, value))
                            .lock()
                            .release(field, value, &write.pk);
                    }
                }
            }
            let mut drained = None;
            if let Some(pending) = keys.pending.get_mut(&write.pk) {
                pending.count -= 1;
                if pending.count == 0 {
                    let deletes = pending.deletes;
                    drained = pending.drained.take();
                    keys.pending.remove(&write.pk);
                    // Only a delete leaves a deletion marker to drop.
                    if deletes && matches!(keys.records.get(&write.pk), Some((_, None))) {
                        keys.records.remove(&write.pk);
                    }
                }
            }
            keys.in_flight -= 1;
            drop(keys);
            if let Some(drained) = drained {
                drained.set();
            }
        }
    }

    /// Moves `pk`'s index entries to `next` as of write `seq` (unless a later write to it
    /// was applied already: acknowledgements can be processed out of order) and releases
    /// its unique claims, each in the value shard's lock that adds its entry.
    ///
    /// The key's shard stays locked throughout: two acknowledgements of one key must not
    /// interleave their entry moves (the later one's removal of the earlier one's value
    /// could run before that value is added). With 256 shards that lock is rarely shared.
    fn apply(
        &self,
        keys: &mut KeyShard,
        pk: &Pk,
        seq: u64,
        next: Option<IndexValues>,
        unique: &impl Fn(&str) -> bool,
    ) {
        use std::collections::hash_map::Entry as MapEntry;
        let next_values = next.as_deref().unwrap_or_default();
        // One hash for the read and the write of the key's record.
        let mut record = keys.records.entry(pk.clone());
        let prior = match &mut record {
            MapEntry::Occupied(o) if o.get().0 > seq => {
                // Superseded: only the claims go.
                for (field, value) in next_values.iter().filter(|(f, _)| unique(f)) {
                    self.values
                        .at(self.value_shard(field, value))
                        .lock()
                        .release(field, value, pk);
                }
                return;
            }
            MapEntry::Occupied(o) => o.get_mut().1.take().unwrap_or_default(),
            MapEntry::Vacant(_) => Vec::new(),
        };
        let moves = !next_values.is_empty() && prior.iter().any(|e| !next_values.contains(e));
        let _move = moves.then(|| self.moves.begin());
        for (field, value) in prior.iter().filter(|e| !next_values.contains(e)) {
            self.values
                .at(self.value_shard(field, value))
                .lock()
                .remove(field, value, pk);
        }
        for entry @ (field, value) in next_values {
            let added = !prior.contains(entry);
            let is_unique = unique(field);
            if added || is_unique {
                // A unique value's entry and claim share a shard: one lock moves it.
                let mut shard = self.values.at(self.value_shard(field, value)).lock();
                if added {
                    shard.add(field, value, pk, is_unique);
                } else {
                    shard.release(field, value, pk);
                }
            }
        }
        match record {
            MapEntry::Occupied(mut o) => {
                o.insert((seq, next));
            }
            MapEntry::Vacant(v) => {
                v.insert((seq, next));
            }
        }
    }
}

/// Namespace gates separate bulk selection from independent key input reservations.
enum NamespaceGuard {
    Shared {
        _guard: tokio::sync::OwnedRwLockReadGuard<()>,
    },
    Exclusive {
        _guard: tokio::sync::OwnedRwLockWriteGuard<()>,
    },
}

/// RAII ownership from canonical input preparation through mutation registration.
/// `keys == None` is a bulk hold; otherwise only these exact keys are reserved.
pub(crate) struct Exclusive {
    index: Arc<CollectionIndex>,
    coll: CollectionId,
    keys: Option<Vec<Pk>>,
    owner: Option<Arc<Submitted>>,
    _namespace: NamespaceGuard,
    _guard: Option<tokio::sync::OwnedMutexGuard<()>>,
}

impl Exclusive {
    pub(crate) fn index(&self) -> &CollectionIndex {
        &self.index
    }

    fn owns(&self, pk: &[u8], owner: &Arc<Submitted>) -> bool {
        self.owner
            .as_ref()
            .is_some_and(|ours| Arc::ptr_eq(ours, owner))
            && self
                .keys
                .as_ref()
                .is_some_and(|keys| keys.iter().any(|key| &**key == pk))
    }
}

impl Drop for Exclusive {
    fn drop(&mut self) {
        if let Some(keys) = &self.keys {
            let mut granted: SmallVec<[Arc<Ticket>; 1]> = SmallVec::new();
            for pk in keys {
                let mut shard = self.index.keys.at(self.index.key_shard(pk)).lock();
                if let Some(next) = hand_off(&mut shard, pk) {
                    granted.push(next);
                }
            }
            for next in granted {
                next.granted.set();
            }
            if let Some(owner) = &self.owner {
                owner.set();
            } else {
                self.index.quarantine(&StorageError::Internal(
                    "key hold lost its reservation owner; reopen the database".into(),
                ));
            }
        } else {
            self.index.meta.write().exclusive = false;
        }
    }
}

/// Reserve every target key before waiting for existing outcomes. This never holds the
/// collection write mutex while waiting for key outcomes or canonical I/O.
///
/// Contenders for a reserved key queue for it first come first served, read-modify-writes
/// and plain writes alike ([`KeyShard::queues`]): a release hands the key to the head of
/// the queue.
///
/// - A reservation over several keys (`commit` reserves a whole group when it must report
///   prior existence) acquires them in sorted order: when it queues for a key, it first
///   reserves every key before it. Two such reservations therefore cannot deadlock.
/// - A plain write never holds a granted key across a wait: it registers at once or gives
///   the key back (when it must also queue for another key, or wait for a collection's
///   `write` mutex). So a multi-key plain batch can lose its turn under sustained
///   contention; single-key writers cannot.
/// - Like any fair lock, a queued writer whose caller stops polling keeps its place: once
///   granted, the key stays its own until that future is polled again or dropped.
pub(crate) async fn reserve<S: StorageAdapter + ?Sized>(
    storage: &S,
    registry: &IndexRegistry,
    coll: CollectionId,
    name: &str,
    spec: IndexSpec,
    mut keys: Vec<Pk>,
) -> Result<Exclusive, StorageError> {
    let index = registry.collection(coll, name);
    let namespace = index
        .healthy_wait(index.namespace.clone().read_owned())
        .await?;
    loaded(storage, registry, coll, name, spec).await?;
    keys.sort_unstable();
    keys.dedup();
    let mut shards: Shards = keys.iter().map(|pk| index.key_shard(pk)).collect();
    shards.sort_unstable();
    shards.dedup();
    let owner = Arc::new(Submitted::default());
    let mut outcomes: SmallVec<[Arc<Submitted>; 1]> = SmallVec::new();
    // Every key reserved so far (directly or through a queue), released again if this
    // future is dropped or fails before the hold below owns them.
    let mut reserved = ReservedKeys {
        index: index.clone(),
        owner: owner.clone(),
        keys: keys.iter().cloned().collect(),
        armed: true,
    };
    loop {
        let queued = {
            let meta = index.meta.read();
            if let Some(reason) = &meta.quarantine {
                return Err(StorageError::Internal(format!(
                    "collection {name} quarantined ({reason}); \
                    dependent write was not submitted; reopen the database"
                )));
            }
            let mut guards = lock_all(&index.keys, &shards);
            let mut blocked = None;
            for pk in &keys {
                if taken_by_other(guard_for(&mut guards, index.key_shard(pk))?, pk, &owner) {
                    blocked = Some(pk.clone());
                    break;
                }
            }
            match blocked {
                // Ordered acquisition: reserve every key before the blocked one (each is
                // free or already ours) and queue for the blocked one. A holder of an
                // earlier key then never waits for one behind a later key's holder, so two
                // multi-key reservations cannot deadlock.
                Some(pk) => {
                    for earlier in keys.iter().take_while(|k| **k != pk) {
                        guard_for(&mut guards, index.key_shard(earlier))?
                            .reservations
                            .get_or_insert_with(FastMap::default)
                            .insert(earlier.clone(), owner.clone());
                    }
                    let ticket = Arc::new(Ticket {
                        owner: owner.clone(),
                        granted: Submitted::default(),
                    });
                    enqueue(guard_for(&mut guards, index.key_shard(&pk))?, &pk, &ticket);
                    Some(QueuedTicket {
                        index: index.clone(),
                        pk,
                        ticket,
                        armed: true,
                    })
                }
                None => {
                    for pk in &keys {
                        let shard = guard_for(&mut guards, index.key_shard(pk))?;
                        shard
                            .reservations
                            .get_or_insert_with(FastMap::default)
                            .insert(pk.clone(), owner.clone());
                        if let Some(pending) = shard.pending.get_mut(pk) {
                            outcomes.push(
                                pending
                                    .drained
                                    .get_or_insert_with(|| Arc::new(Submitted::default()))
                                    .clone(),
                            );
                        }
                    }
                    None
                }
            }
        };
        let Some(queued) = queued else {
            break;
        };
        index.healthy_wait(queued.ticket.granted.wait()).await?;
        // Granted: the key is reserved for `owner`, so `reserved` releases it from here.
        queued.disarm();
    }
    // Establish ownership before any await, including a cancellation during drain.
    let held = Exclusive {
        index: index.clone(),
        coll,
        keys: Some(keys),
        owner: Some(owner),
        _namespace: NamespaceGuard::Shared { _guard: namespace },
        _guard: None,
    };
    // The hold releases every key from here.
    reserved.armed = false;
    // Empty outcome snapshots do not allocate a waiter or touch the global counter.
    for outcome in outcomes {
        index.healthy_wait(outcome.wait()).await?;
    }
    // An uncertain predecessor unloaded the collection. Its outcome has settled; rebuild
    // under recovery's separate mutex without upgrading the held namespace gate.
    loaded(storage, registry, coll, name, spec).await?;
    Ok(held)
}

/// Bulk selection acquires namespace exclusivity before the recovery/write mutex.
pub(crate) async fn exclusive<S: StorageAdapter + ?Sized>(
    storage: &S,
    registry: &IndexRegistry,
    coll: CollectionId,
    name: &str,
    spec: IndexSpec,
) -> Result<Exclusive, StorageError> {
    let index = registry.collection(coll, name);
    let namespace = index
        .healthy_wait(index.namespace.clone().write_owned())
        .await?;
    let guard = index.healthy_wait(index.write.clone().lock_owned()).await?;
    index.meta.write().exclusive = true;
    let held = Exclusive {
        index: index.clone(),
        coll,
        keys: None,
        owner: None,
        _namespace: NamespaceGuard::Exclusive { _guard: namespace },
        _guard: Some(guard),
    };
    index.drain().await?;
    load_locked(storage, coll, spec, &index).await?;
    Ok(held)
}

/// The ids no collection had when the first allocation since the open walked the stored keys,
/// but that some key looks like a record of. Sorted; `None` before that walk, and where the
/// adapter cannot do it. Later writers add theirs to [`RawIds::ids`], so once is enough.
pub(crate) type StoredIds = Option<Box<[u32]>>;

/// The indexes of every collection over one storage.
#[derive(Debug, Default)]
pub(crate) struct IndexRegistry {
    collections: DashMap<CollectionId, Arc<CollectionIndex>, Fast>,
    pub(crate) raw_ids: RawIds,
}

/// Ids that no collection has but raw keys written since the storage was opened look like
/// records of (KEY-23). An allocation never returns one, even while the write is in flight:
/// those keys would become records without index entries, possibly second owners of a unique
/// value. For keys written earlier it looks at what is stored.
#[derive(Debug, Default)]
pub(crate) struct RawIds {
    pub(crate) ids: DashMap<CollectionId, ()>,
    /// Held to decide what an id is: by an allocation until its entries are stored, by a raw
    /// writer while it checks that the id is free and adds it.
    pub(crate) deciding: tokio::sync::Mutex<StoredIds>,
}

impl IndexRegistry {
    pub(crate) fn collection(&self, coll: CollectionId, name: &str) -> Arc<CollectionIndex> {
        // Read first: `entry` takes the shard's write lock on every call.
        if let Some(index) = self.collections.get(&coll) {
            return index.clone();
        }
        self.collections
            .entry(coll)
            .or_insert_with(|| Arc::new(CollectionIndex::new(name)))
            .clone()
    }

    pub(crate) fn all(&self) -> Vec<Arc<CollectionIndex>> {
        self.collections.iter().map(|e| e.value().clone()).collect()
    }

    pub(crate) fn by_name(&self, name: &str) -> Option<Arc<CollectionIndex>> {
        self.collections
            .iter()
            .find(|e| &*e.value().name == name)
            .map(|e| e.value().clone())
    }
}

/// Storage (by its allocation lock), key namespace, registry.
type Registries = Vec<(Weak<tokio::sync::Mutex<()>>, Box<[u8]>, Arc<IndexRegistry>)>;

fn registries() -> std::sync::MutexGuard<'static, Registries> {
    static REGISTRIES: OnceLock<std::sync::Mutex<Registries>> = OnceLock::new();
    REGISTRIES
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
}

fn is_owner(owner: &Weak<tokio::sync::Mutex<()>>, lock: &Arc<tokio::sync::Mutex<()>>) -> bool {
    std::ptr::eq(owner.as_ptr(), Arc::as_ptr(lock))
}

/// Whether a live handle uses the indexes of the storage whose allocation lock is `lock`.
fn registry_in_use(lock: Option<Arc<tokio::sync::Mutex<()>>>) -> bool {
    lock.is_some_and(|lock| {
        registries()
            .iter()
            .any(|(owner, _, registry)| is_owner(owner, &lock) && Arc::strong_count(registry) > 1)
    })
}

/// The registry of key namespace `ns` over the storage whose allocation lock is `lock`,
/// shared by everything that writes there (a fresh one when the storage has none). Entries
/// for dropped storages are pruned, so a reopened storage starts empty and rebuilds.
pub(crate) fn registry_for(
    lock: Option<Arc<tokio::sync::Mutex<()>>>,
    ns: &[u8],
) -> Arc<IndexRegistry> {
    let Some(lock) = lock else {
        return Arc::new(IndexRegistry::default());
    };
    let mut all = registries();
    all.retain(|(owner, _, _)| owner.strong_count() > 0);
    if let Some((_, _, registry)) = all
        .iter()
        .find(|(owner, n, _)| **n == *ns && is_owner(owner, &lock))
    {
        return registry.clone();
    }
    let registry = Arc::new(IndexRegistry::default());
    all.push((Arc::downgrade(&lock), ns.into(), registry.clone()));
    registry
}

/// Whether `e` says that nothing of the write can land. `whole`: the error is about all of
/// it, because it was a single operation or one batch of an adapter whose batches are atomic
/// ([`StorageAdapter::atomic_batches`]). Otherwise the backend may have refused a later
/// operation after applying earlier ones.
fn definitely_refused(e: &StorageError, whole: bool) -> bool {
    whole
        && matches!(
            e,
            StorageError::WriteBackpressure(_)
                | StorageError::WriteAbandoned(_)
                | StorageError::Validation(_)
        )
}

/// Takes collection `coll` for `IndexedStorage` before its first typed write there: `mark`
/// records it in the catalog, from when on the name-based API refuses to write it.
///
/// Under `write`, which every name-based write takes to check the mark, so each one either
/// finishes before the indexes are read here or sees the mark. A record that does not
/// decode fails this before `mark`: the name-based API that wrote it can still repair it.
pub(crate) async fn adopt<S, F>(
    storage: &S,
    index: &CollectionIndex,
    coll: CollectionId,
    spec: IndexSpec,
    mark: F,
) -> Result<(), StorageError>
where
    S: StorageAdapter + ?Sized,
    F: std::future::Future<Output = Result<(), StorageError>>,
{
    let _write = index.healthy_wait(index.write.lock()).await?;
    if index.is_marked() {
        return Ok(()); // adopted while this waited for `write`
    }
    // Loaded indexes may still miss a name-based write in flight; it drops them when done.
    index.drain().await?;
    load_locked(storage, coll, spec, index).await?;
    index.healthy_wait(mark).await??;
    index.set_marked();
    Ok(())
}

/// [`adopt`] for a collection the caller has just allocated as typed JSON: its indexes are
/// empty and need no scan, which would walk every key in the database.
///
/// The allocation itself is the mark, so the name-based record API never wrote to it, and
/// a typed write needs the indexes loaded. If they are, another handle got here first and
/// they are left alone. `write` keeps its scan and this from overlapping.
pub(crate) async fn adopt_new(
    index: &CollectionIndex,
    spec: IndexSpec,
) -> Result<(), StorageError> {
    let _write = index.healthy_wait(index.write.lock()).await?;
    if index.fields.get().is_none() {
        index.install(spec.defs, Vec::new());
        index.check_healthy()?;
        index.set_marked();
    }
    Ok(())
}

/// This assurance is added only by input preparation, before invoking a callback.
pub(crate) fn callback_not_run(error: StorageError) -> StorageError {
    match error {
        StorageError::Internal(context) if context.contains("quarantined") => {
            StorageError::Internal(format!("{context}; callback did not run"))
        }
        error => error,
    }
}

/// A pre-registration dependency belongs to every target collection. Waiting on one
/// collection must still refuse promptly if any other target becomes quarantined.
async fn healthy_wait_all<F: std::future::Future>(
    indexes: &[Arc<CollectionIndex>],
    future: F,
) -> Result<F::Output, StorageError> {
    if indexes.len() == 1 {
        return indexes[0].healthy_wait(future).await;
    }
    for index in indexes {
        index.check_healthy()?;
    }
    if indexes.is_empty() {
        return Ok(future.await);
    }
    let quarantined = futures::future::try_join_all(
        indexes
            .iter()
            .map(|index| index.healthy_wait(std::future::pending::<()>())),
    );
    tokio::select! {
        biased;
        result = quarantined => Err(result.err().unwrap_or_else(|| StorageError::Internal(
            "quarantine observer completed without an error; reopen the database".into()
        ))),
        result = future => {
            for index in indexes {
                index.check_healthy()?;
            }
            Ok(result)
        }
    }
}

/// Admits one write to `collections` (sorted, distinct) that does not go through
/// `IndexedStorage`: the name-based APIs, `CollectionHandle`, and raw keys that belong to a
/// collection. Under each collection's `write` mutex it checks that `is_indexed` is false
/// (else refuses, naming `api`; nothing was written) and counts the write as in flight, so
/// an `IndexedStorage` that adopts the collection or loads its indexes afterwards does so
/// only once the write has settled, and sees it.
///
/// The caller writes and then calls [`Registered::finish`]. If it is cancelled in between,
/// dropping the result settles the write.
///
/// A quarantine does not refuse the write: a collection `IndexedStorage` does not manage has
/// no index or unique value to protect, and an adoption still fails until a reopen.
pub(crate) async fn admit_unindexed<S, F>(
    storage: Arc<S>,
    collections: PerGroup<Arc<CollectionIndex>>,
    api: &str,
    is_indexed: impl Fn(Arc<str>) -> F,
) -> Result<Registered<S>, StorageError>
where
    S: StorageAdapter + ?Sized,
    F: std::future::Future<Output = Result<bool, StorageError>>,
{
    /// Nothing is written before every collection has admitted the write.
    struct Admitting(PerGroup<Arc<CollectionIndex>>);
    impl Drop for Admitting {
        fn drop(&mut self) {
            for index in &self.0 {
                index.end_in_flight();
            }
        }
    }
    let mut admitted = Admitting(SmallVec::new());
    for index in collections {
        let _write = index.write.lock().await;
        if is_indexed(index.name.clone()).await? {
            return Err(StorageError::Validation(format!(
                "collection {} is managed by IndexedStorage, which maintains its secondary \
                 indexes and #[index(unique)] constraints; {api} would bypass them. Nothing \
                 was written: write it through IndexedStorage (reading it is allowed)",
                index.name
            )));
        }
        index.in_flight.fetch_add(1, Ordering::SeqCst);
        admitted.0.push(index.clone());
    }
    Ok(Registered {
        storage,
        writes: RegisteredWrites::Named(std::mem::take(&mut admitted.0)),
    })
}

/// The registered writes of one submission, from registration until their outcome is known.
/// Exactly one of three things ends them: [`Self::end`] (the outcome is known),
/// a quarantine (it cannot be known), or, if the owner is dropped before either, a
/// settlement on a thread of its own.
///
/// That last case is a Tokio runtime shutting down with the write's completion task still
/// suspended. The storage may outlive the runtime and still land the write, so its claims
/// must neither be released now nor kept forever (later writers and rebuilds, possibly on
/// another runtime, wait for them).
#[must_use = "dropping it unfinished settles the write on a thread of its own"]
pub(crate) struct Registered<S: StorageAdapter + ?Sized> {
    storage: Arc<S>,
    writes: RegisteredWrites,
}

enum RegisteredWrites {
    /// [`commit`]'s: claims and pending outcomes per key.
    Typed(PerGroup<Prepared>),
    /// One write past the indexes ([`admit_unindexed`]), counted in each collection's
    /// [`CollectionIndex::in_flight`].
    Named(PerGroup<Arc<CollectionIndex>>),
    /// Settled, or left registered by a quarantine.
    Closed,
}

impl RegisteredWrites {
    fn indexes(&self) -> impl Iterator<Item = &Arc<CollectionIndex>> {
        let (typed, named) = match self {
            Self::Typed(prepared) => (Some(prepared), None),
            Self::Named(indexes) => (None, Some(indexes)),
            Self::Closed => (None, None),
        };
        let typed = typed.into_iter().flatten().map(|p| &p.index);
        typed.chain(named.into_iter().flatten())
    }

    /// The collection written, when there is one (almost always).
    fn single(&self) -> Option<&Arc<CollectionIndex>> {
        match self {
            Self::Typed(prepared) if prepared.len() == 1 => Some(&prepared[0].index),
            _ => None,
        }
    }
}

impl<S: StorageAdapter + ?Sized> Registered<S> {
    /// Drops the loaded indexes: they no longer show what storage holds.
    fn unload(&self) {
        for index in self.writes.indexes() {
            if index.is_loaded() {
                index.unload();
            }
        }
    }

    /// Ends the writes with a known outcome ([`CollectionIndex::finish`]) and returns them.
    fn end(mut self, acked: bool) -> PerGroup<Prepared> {
        match &mut self.writes {
            RegisteredWrites::Typed(prepared) => {
                for p in prepared {
                    p.index.finish(p.defs, &mut p.writes, acked);
                }
            }
            RegisteredWrites::Named(indexes) => {
                for index in indexes {
                    index.end_in_flight();
                }
            }
            RegisteredWrites::Closed => {}
        }
        match std::mem::replace(&mut self.writes, RegisteredWrites::Closed) {
            RegisteredWrites::Typed(prepared) => prepared,
            _ => SmallVec::new(),
        }
    }

    /// Ends a write past the indexes that made `ops` changes to storage, in any number of
    /// calls, and returned `error`, if any.
    pub(crate) fn finish(self, error: Option<&StorageError>, ops: usize) {
        match error {
            None => {
                // A query may have loaded the indexes before this write: they do not have
                // it. The next use rebuilds them, once `in_flight` says it has settled.
                self.unload();
                self.end(true);
            }
            Some(e) if definitely_refused(e, ops == 1) => {
                self.end(false);
            }
            Some(_) => self.settle_detached(),
        }
    }

    /// Leaves the writes registered for good: nothing can say whether they landed.
    fn quarantine(&mut self, error: &StorageError) {
        for index in std::mem::replace(&mut self.writes, RegisteredWrites::Closed).indexes() {
            index.quarantine(error);
        }
    }

    /// One bounded settlement attempt: after the storage barrier the writes have landed or
    /// never will, so the claims end and the next use rebuilds the indexes from storage.
    async fn settle(mut self) {
        match self.storage.barrier().await {
            Ok(()) => {
                self.end(false);
            }
            Err(error) => self.quarantine(&error),
        }
    }

    /// A failed write may have landed, or land later: its indexes cannot be trusted until a
    /// barrier has settled it, and its claims stay until then.
    fn settle_detached(self) {
        self.unload();
        tokio::spawn(guarded_tail(async move {
            self.settle().await;
            Ok(())
        }));
    }
}

impl<S: StorageAdapter + ?Sized> Drop for Registered<S> {
    fn drop(&mut self) {
        if matches!(self.writes, RegisteredWrites::Closed) {
            return;
        }
        if std::thread::panicking() {
            // Storage may already own the frame. Never release unknown counts or claims.
            self.quarantine(&StorageError::Internal(
                "registered write completion or settlement panicked; outcome unknown; reopen \
                 the database"
                    .into(),
            ));
            return;
        }
        self.unload();
        if Arc::strong_count(&self.storage) == 1 && !registry_in_use(self.storage.allocation_lock())
        {
            // No handle is left to wait for these claims, and keeping the storage would delay
            // its close. The adapter may have been cloned, though, and a handle opened over
            // the clone gets these indexes: it must be refused, not wait for ever.
            self.quarantine(&StorageError::Internal(
                "a write was abandoned by the last handle of its storage; outcome unknown; \
                 reopen the database"
                    .into(),
            ));
            return;
        }
        let storage = self.storage.clone();
        let writes = std::mem::replace(&mut self.writes, RegisteredWrites::Closed);
        let indexes: PerGroup<_> = writes.indexes().cloned().collect();
        let started = std::thread::Builder::new()
            .name("prkdb-index-settle".into())
            .spawn(move || {
                let mut abandoned = Self { storage, writes };
                // The write's own runtime is gone, and the barrier needs a timer.
                match tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                {
                    Ok(runtime) => runtime.block_on(abandoned.settle()),
                    Err(e) => abandoned.quarantine(&StorageError::Internal(format!(
                        "no runtime to settle an abandoned write ({e}); reopen the database"
                    ))),
                }
            });
        if let Err(e) = started {
            let error = StorageError::Internal(format!(
                "no thread to settle an abandoned write ({e}); reopen the database"
            ));
            for index in indexes {
                index.quarantine(&error);
            }
        }
    }
}

impl Registered<dyn StorageAdapter> {
    /// Submits `op`, the write this admitted, and finishes it. Completes even if the caller
    /// is cancelled.
    pub(crate) async fn submit(self, op: WriteOp) -> Result<(), StorageError> {
        StartedTail::start(async move {
            let written = match self.storage.submit_batch(vec![op]).await {
                Ok(ack) => ack.await,
                Err(e) => Err(e),
            };
            self.finish(written.as_ref().err(), 1);
            written
        })
        .await
        .finish()
        .await
    }
}

/// Turns a panic in a registered write's completion or settlement into an error. The
/// write's [`Registered`], dropped by the unwinding, has quarantined its collections.
fn guarded_tail<T, F>(future: F) -> impl std::future::Future<Output = Result<T, StorageError>>
where
    F: std::future::Future<Output = Result<T, StorageError>>,
{
    // A combinator, not an `async fn`: an `async fn` keeps its `future` argument and the
    // `catch_unwind` wrapping it both in its state, doubling the boxed tail every write
    // allocates and copies (760 bytes became 1,576).
    use futures::FutureExt;
    std::panic::AssertUnwindSafe(future)
        .catch_unwind()
        .map(|outcome| {
            outcome.unwrap_or_else(|_| {
                Err(StorageError::Internal(
                    "registered write completion or settlement panicked; outcome unknown; reopen the database".into(),
                ))
            })
        })
}

/// Starts every registered tail before its caller can suspend elsewhere. Ready tails
/// finish inline; a suspended tail owns exactly one independent completion task. Dropping
/// its handle detaches that task, without another spawn or an additional queue. Generic
/// adapters retain their own acknowledgement/liveness contracts; WAL bounds are unchanged.
enum StartedTail<T> {
    Ready(Result<T, StorageError>),
    Running(tokio::task::JoinHandle<Result<T, StorageError>>),
}

impl<T: Send + 'static> StartedTail<T> {
    async fn start<F>(future: F) -> Self
    where
        F: std::future::Future<Output = Result<T, StorageError>> + Send + 'static,
    {
        let mut future = Box::pin(guarded_tail(future));
        // This wrapper always returns Ready: it cannot leave registration ownership
        // dormant in a caller that stops polling before its detached task starts.
        match futures::future::poll_fn(|cx| {
            std::task::Poll::Ready(std::future::Future::poll(future.as_mut(), cx))
        })
        .await
        {
            std::task::Poll::Ready(result) => Self::Ready(result),
            std::task::Poll::Pending => Self::Running(tokio::spawn(future)),
        }
    }

    async fn finish(self) -> Result<T, StorageError> {
        match self {
            Self::Ready(result) => result,
            Self::Running(task) => task.await.map_err(|error| {
                // The task's runtime shut down (a panic is caught inside it).
                StorageError::WriteNotConfirmed(format!(
                    "the runtime completing this write stopped ({error}); it may or may not \
                     have been written"
                ))
            })?,
        }
    }
}

// ---------------------------------------------------------------------------
// Loading and writing
// ---------------------------------------------------------------------------

/// Builds the indexes of `coll` from its stored records unless they are loaded. The
/// caller holds the collection's `write` mutex; a rebuild first waits for in-flight
/// writes (including failed ones a barrier has not settled yet), so the scan sees every
/// write that will ever land before it, and no write registers meanwhile (an unloaded
/// collection's writers take the mutex).
///
/// A stored record that does not decode as the collection's type fails the load, and so
/// every query and write of the collection, with an error naming its key (also logged);
/// delete or rewrite that key through the storage adapter to recover.
async fn load_locked<S: StorageAdapter + ?Sized>(
    storage: &S,
    coll: CollectionId,
    spec: IndexSpec,
    index: &CollectionIndex,
) -> Result<(), StorageError> {
    index.check_healthy()?;
    if index.is_loaded() {
        return Ok(());
    }
    index.drain().await?;
    let mut records = Vec::new();
    let prefix = collection_prefix(&[], coll);
    // A collection without indexes keeps no index state; an empty one needs no scan
    // (key-only count first).
    if !spec.defs.is_empty() && index.healthy_wait(storage.count_prefix(&prefix)).await?? > 0 {
        for (pk, bytes) in index.healthy_wait(storage.scan_prefix(&prefix)).await?? {
            let values = spec.stored_values(&bytes).map_err(|e| {
                let key = pk.iter().map(|b| format!("{b:02x}")).collect::<String>();
                tracing::error!(
                    collection = &*index.name,
                    key = %key,
                    error = %e,
                    "stored record does not decode; the collection's indexes cannot be built"
                );
                StorageError::Corruption(format!(
                    "collection {}: the record at key {key} does not decode ({e}); its \
                     indexes cannot be built until that key is deleted or rewritten",
                    index.name
                ))
            })?;
            records.push((Pk::from(pk), values));
        }
    }
    index.check_healthy()?;
    index.install(spec.defs, records);
    index.check_healthy()
}

/// The loaded indexes of `coll`, for a read.
pub(crate) async fn loaded<S: StorageAdapter + ?Sized>(
    storage: &S,
    registry: &IndexRegistry,
    coll: CollectionId,
    name: &str,
    spec: IndexSpec,
) -> Result<Arc<CollectionIndex>, StorageError> {
    let index = registry.collection(coll, name);
    index.check_healthy()?;
    if !index.is_loaded() {
        let _write = index.healthy_wait(index.write.lock()).await?;
        load_locked(storage, coll, spec, &index).await?;
    }
    Ok(index)
}

/// A new record: its stored bytes and index values.
pub(crate) struct NextRecord {
    pub(crate) data: bytes::Bytes,
    pub(crate) values: IndexValues,
}

/// One key's write: a put (`Some`) or a delete (`None`).
pub(crate) struct PendingWrite {
    pub(crate) pk: Pk,
    pub(crate) next: Option<NextRecord>,
    /// The key's shard, computed once ([`commit`] sets it).
    shard: usize,
    /// The write's place among the writes to its key (set when it registers): an older
    /// write acknowledged later does not overwrite a newer one's index entries.
    seq: u64,
}

impl PendingWrite {
    pub(crate) fn new(pk: Vec<u8>, next: Option<NextRecord>) -> Self {
        Self {
            pk: Pk::from(pk),
            next,
            shard: 0,
            seq: 0,
        }
    }
}

/// A commit's writes to one collection; one, usually, kept on the stack.
pub(crate) type Writes = SmallVec<[PendingWrite; 1]>;
/// A commit's collections; one, usually.
pub(crate) type Groups = SmallVec<[CollectionWrites; 1]>;
/// What a commit did, per key; one, usually.
pub(crate) type CommittedList = SmallVec<[Committed; 1]>;

/// The writes to one collection.
pub(crate) struct CollectionWrites {
    pub(crate) coll: CollectionId,
    pub(crate) name: Arc<str>,
    pub(crate) spec: IndexSpec,
    pub(crate) writes: Writes,
    /// The collection's indexes, if the caller has them (saves a registry lookup).
    pub(crate) index: Option<Arc<CollectionIndex>>,
}

/// Whether the result needs payload bytes after storage owns the operation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PayloadRetention {
    Retain,
    Transfer,
}

/// Operation identity is independent of optional retained result bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum WriteKind {
    Put,
    Delete,
}

/// What one committed key write did.
pub(crate) struct Committed {
    pub(crate) collection: Arc<str>,
    pub(crate) pk: Pk,
    /// A record existed before the write. Exact when requested: affected keys were
    /// reserved and all earlier outcomes settled. Admission-only blind writes may retain
    /// speculative existence; callers never expose that as an exact count or effect event.
    pub(crate) existed: bool,
    pub(crate) kind: WriteKind,
    /// Stored bytes retained for the result only when requested; identity is `kind`.
    pub(crate) data: Option<bytes::Bytes>,
}

struct Prepared {
    index: Arc<CollectionIndex>,
    name: Arc<str>,
    defs: &'static [IndexDef],
    writes: Writes,
    existed: SmallVec<[bool; 4]>,
}

/// Per-collection state of one commit: almost every commit has one collection, so these
/// stay on the stack.
pub(crate) type PerGroup<T> = SmallVec<[T; 1]>;
type Shards = SmallVec<[usize; 2]>;
type Guards<'a, T> = SmallVec<[(usize, MutexGuard<'a, T>); 2]>;

/// Locks the shards at `indices` (sorted, distinct) of `shards`, in order.
fn lock_all<'a, T: Default>(shards: &'a Shards256<T>, indices: &[usize]) -> Guards<'a, T> {
    indices.iter().map(|&i| (i, shards.at(i).lock())).collect()
}

fn guard_for<'g, T>(
    guards: &'g mut [(usize, MutexGuard<'_, T>)],
    i: usize,
) -> Result<&'g mut T, StorageError> {
    let at = guards
        .binary_search_by_key(&i, |(j, _)| *j)
        .map_err(|_| StorageError::Internal(format!("missing locked index shard {i}")))?;
    Ok(&mut guards[at].1)
}

/// The shards one group's write touches: its keys', and its unique values'.
fn shards_of(index: &CollectionIndex, group: &CollectionWrites) -> (Shards, Shards) {
    let mut keys: Shards = group.writes.iter().map(|w| w.shard).collect();
    keys.sort_unstable();
    keys.dedup();
    let mut values: Shards = group
        .writes
        .iter()
        .flat_map(|w| unique_values(group.spec.defs, w))
        .map(|(field, value)| index.value_shard(field, value))
        .collect();
    values.sort_unstable();
    values.dedup();
    (keys, values)
}

/// Writes `groups`.
///
/// In one short synchronous critical section per write (each collection's `meta` shared,
/// then the shards of the keys and unique values it touches): works out which keys hold a
/// record (in-flight writes first, then the indexes), refuses the whole write with
/// [`StorageError::UniqueViolation`] if a unique value would be held twice (counting the
/// values in-flight writes claim), and registers the write's claims and pending outcomes. A
/// collection without indexes only registers its keys (for per-key ordering). From there
/// on the write tail completes even if the caller drops its future, so cancellation cannot leave
/// it half done: it waits only for earlier in-flight writes to the same keys to be
/// submitted, submits ([`StorageAdapter::submit_batch`]: one WAL frame) and awaits the
/// acknowledgement outside every lock, so writers to one collection share WAL syncs.
/// Index entries change only once the write is acknowledged. A key written twice keeps
/// its last write.
///
/// A write whose acknowledgement fails may still land (a WAL client timeout): the
/// collection's indexes are dropped at once, and its claims are kept, and the indexes
/// rebuilt, only after a storage barrier ([`StorageAdapter::barrier`]) has settled it.
///
/// `held`: the caller's exact key reservation or bulk namespace hold; released after
/// registration once the detached tail owns bookkeeping. `want_existed`: fence all
/// target keys and compute canonical [`Committed::existed`], using get_many for unindexed
/// collections. `payloads` independently selects whether to retain stored bytes in the
/// result or transfer their ownership to storage; it never changes operation identity.
pub(crate) async fn commit<S: StorageAdapter + ?Sized>(
    storage: Arc<S>,
    registry: &IndexRegistry,
    mut groups: Groups,
    held: Option<Exclusive>,
    want_existed: bool,
    payloads: PayloadRetention,
) -> Result<CommittedList, StorageError> {
    if groups.len() > 1 {
        groups.sort_by_key(|g| g.coll);
    }
    let indexes: PerGroup<Arc<CollectionIndex>> = groups
        .iter()
        .map(|g| {
            g.index
                .clone()
                .unwrap_or_else(|| registry.collection(g.coll, &g.name))
        })
        .collect();
    for (group, index) in groups.iter_mut().zip(&indexes) {
        if group.writes.len() > 1 {
            group.writes = last_write_per_key(std::mem::take(&mut group.writes));
        }
        for write in &mut group.writes {
            write.shard = index.key_shard(&write.pk);
        }
    }
    check_supported(&*storage, &groups)?;
    let mut holds: Vec<Exclusive> = held.into_iter().collect();
    // A supplied hold must cover the entire matching group before any canonical
    // existence read. Re-reserving an overlapping partial hold would self-deadlock.
    for (group, index) in groups.iter().zip(&indexes) {
        if let Some(hold) = holds.iter().find(|hold| hold.coll == group.coll) {
            if !Arc::ptr_eq(&hold.index, index)
                || hold.keys.as_ref().is_some_and(|keys| {
                    group
                        .writes
                        .iter()
                        .any(|write| !keys.iter().any(|key| key == &write.pk))
                })
            {
                return Err(StorageError::Internal(format!(
                    "input hold does not cover every target key in collection {}; write was not registered", group.name
                )));
            }
        }
    }
    if want_existed {
        // Exact prior existence requires the same outcome fence as a callback. Reserve
        // whole groups in collection order; no pending state or unique claims are changed.
        for group in &groups {
            if !holds.iter().any(|hold| hold.coll == group.coll) {
                holds.push(
                    healthy_wait_all(
                        &indexes,
                        reserve(
                            &*storage,
                            registry,
                            group.coll,
                            &group.name,
                            group.spec,
                            group.writes.iter().map(|write| write.pk.clone()).collect(),
                        ),
                    )
                    .await??,
                );
            }
        }
    }
    let mut stored: PerGroup<Option<Vec<bool>>> = SmallVec::new();
    for group in &groups {
        stored.push(if want_existed && group.spec.defs.is_empty() {
            let keys = group.writes.iter().map(|w| w.pk.to_vec()).collect();
            Some(
                healthy_wait_all(&indexes, storage.get_many(keys))
                    .await??
                    .into_iter()
                    .map(|v| v.is_some())
                    .collect(),
            )
        } else {
            None
        });
    }
    let shards: PerGroup<(Shards, Shards)> = groups
        .iter()
        .zip(&indexes)
        .map(|(g, i)| shards_of(i, g))
        .collect();

    let submitted = Arc::new(Submitted::default());
    let mut priors = Vec::new();
    let held_coll = holds.iter().find(|h| h.keys.is_none()).map(|h| h.coll);
    // A key another writer has reserved: this write queues for it (first come first
    // served) and, once granted, registers and passes it on. `granted` holds the keys it
    // was granted (by group); `wake` the tickets its hand-offs granted, set once the shard
    // locks are released.
    let mut reservation_wait: Option<(usize, QueuedTicket, Arc<Submitted>)> = None;
    let mut granted: SmallVec<[(usize, QueuedTicket); 1]> = SmallVec::new();
    let mut wake = WakeOnDrop::default();
    // Collections to take `write` for before the critical section: unloaded, or held by a
    // read-modify-write. Found by a failed attempt; the fast path takes no async lock.
    let mut slow: HashSet<CollectionId> = HashSet::new();
    let existed = loop {
        wake.wake();
        if let Some((g, queued, holder)) = reservation_wait.take() {
            if slow.is_empty() {
                healthy_wait_all(&indexes, queued.ticket.granted.wait()).await?;
                granted.push((g, queued));
            } else {
                // This write must take a collection's `write` mutex below. It never holds a
                // granted key across that wait (a bulk hold owning the mutex may need the
                // key: deadlock), so here it leaves the queue and waits for the holder's
                // release instead. Rare: only while a collection reloads or a bulk
                // operation holds it.
                drop(queued);
                healthy_wait_all(&indexes, holder.wait()).await?;
            }
        }
        let mut guards = Vec::new();
        for (group, index) in groups.iter().zip(&indexes) {
            if Some(group.coll) == held_coll {
                // The caller holds `write`: load directly if a failed write unloaded it.
                healthy_wait_all(
                    &indexes,
                    load_locked(&*storage, group.coll, group.spec, index),
                )
                .await??;
            } else if slow.contains(&group.coll) {
                guards.push(healthy_wait_all(&indexes, index.write.clone().lock_owned()).await?);
                healthy_wait_all(
                    &indexes,
                    load_locked(&*storage, group.coll, group.spec, index),
                )
                .await??;
            }
        }
        let metas: PerGroup<_> = indexes.iter().map(|i| i.meta.read()).collect();
        // Recheck with all metadata guards held: quarantine cannot race registration.
        if let Some((index, reason)) = indexes
            .iter()
            .zip(&metas)
            .find_map(|(index, meta)| meta.quarantine.as_ref().map(|reason| (index, reason)))
        {
            return Err(StorageError::Internal(format!(
                "collection {} quarantined ({reason}); \
                dependent write was not submitted; reopen the database",
                index.name
            )));
        }
        let blocked: PerGroup<CollectionId> = groups
            .iter()
            .zip(&metas)
            .filter(|(g, m)| !m.loaded || (m.exclusive && Some(g.coll) != held_coll))
            .map(|(g, _)| g.coll)
            .collect();
        if !blocked.is_empty() {
            // Unloaded by a failed write, or held by a read-modify-write: wait for
            // `write` and try again. Give back any granted key first: it must not be held
            // across that wait (see above).
            drop(metas);
            granted.clear();
            slow.extend(blocked);
            continue;
        }
        // Nothing is blocked any more: later contention waits queue first come first served
        // again instead of staying on the slow path's release wait (which a stream of
        // queued updates could starve). This pass keeps the mutexes it already took.
        slow.clear();
        let mut key_guards: PerGroup<_> = indexes
            .iter()
            .zip(&shards)
            .map(|(i, (k, _))| lock_all(&i.keys, k))
            .collect();
        // Check ALL target reservations before any unique claims or registration. A
        // caller's key hold authorizes exactly its owned keys, never a different hold.
        'reservations: for (g, group) in groups.iter().enumerate() {
            for write in &group.writes {
                let owner = guard_for(&mut key_guards[g], write.shard)?
                    .reservations
                    .as_ref()
                    .and_then(|reservations| reservations.get(&write.pk));
                if let Some(owner) = owner {
                    let ours = holds
                        .iter()
                        .any(|hold| hold.coll == group.coll && hold.owns(&write.pk, owner))
                        || granted.iter().any(|(at, queued)| {
                            *at == g
                                && queued.pk == write.pk
                                && Arc::ptr_eq(&queued.ticket.owner, owner)
                        });
                    if !ours {
                        // Give back any key granted earlier rather than hold it while
                        // waiting for this one: two batches waiting on each other's keys
                        // must not deadlock. (So a multi-key batch can lose its turn.)
                        let holder = owner.clone();
                        release_granted(&mut granted, &mut key_guards, &indexes, &mut wake)?;
                        let ticket = Arc::new(Ticket {
                            owner: Arc::new(Submitted::default()),
                            granted: Submitted::default(),
                        });
                        enqueue(
                            guard_for(&mut key_guards[g], write.shard)?,
                            &write.pk,
                            &ticket,
                        );
                        reservation_wait = Some((
                            g,
                            QueuedTicket {
                                index: indexes[g].clone(),
                                pk: write.pk.clone(),
                                ticket,
                                armed: true,
                            },
                            holder,
                        ));
                        break 'reservations;
                    }
                }
            }
        }
        if reservation_wait.is_some() {
            // Contention wait, not a commit retry: no callback or submission occurred.
            drop(key_guards);
            drop(metas);
            drop(guards);
            continue;
        }
        let mut value_guards: PerGroup<_> = indexes
            .iter()
            .zip(&shards)
            .map(|(i, (_, v))| lock_all(&i.values, v))
            .collect();
        for (g, group) in groups.iter().enumerate() {
            check_unique(
                &indexes[g],
                &group.name,
                group.spec.defs,
                &mut value_guards[g],
                &group.writes,
            )?;
        }
        let mut existed: PerGroup<SmallVec<[bool; 4]>> = SmallVec::new();
        for (g, group) in groups.iter_mut().enumerate() {
            let index = &indexes[g];
            let indexed = !group.spec.defs.is_empty();
            let mut group_existed = SmallVec::new();
            for (w, write) in group.writes.iter_mut().enumerate() {
                let KeyShard {
                    pending,
                    records,
                    in_flight,
                    ..
                } = guard_for(&mut key_guards[g], write.shard)?;
                *in_flight += 1;
                let present = write.next.is_some();
                // One hash: whether the key holds a record (an in-flight write to it
                // first, then the indexes) and its registration.
                let held = match pending.entry(write.pk.clone()) {
                    std::collections::hash_map::Entry::Occupied(mut o) => {
                        let pending = o.get_mut();
                        let held = pending.present;
                        priors.push(std::mem::replace(&mut pending.submitted, submitted.clone()));
                        // Sequence numbers only order writes to one key.
                        let seq = pending.seq + 1;
                        write.seq = seq;
                        pending.seq = seq;
                        pending.deletes |= !present;
                        pending.present = present;
                        pending.count += 1;
                        held
                    }
                    std::collections::hash_map::Entry::Vacant(v) => {
                        let (held, seq) = if indexed {
                            match records.get(&write.pk) {
                                Some((applied, values)) => (values.is_some(), applied + 1),
                                None => (false, 1),
                            }
                        } else {
                            (stored[g].as_ref().is_none_or(|s| s[w]), 1)
                        };
                        write.seq = seq;
                        v.insert(Pending {
                            seq,
                            deletes: !present,
                            present,
                            submitted: submitted.clone(),
                            count: 1,
                            drained: None,
                        });
                        held
                    }
                };
                group_existed.push(held);
                for (field, value) in unique_values(group.spec.defs, write) {
                    guard_for(&mut value_guards[g], index.value_shard(field, value))?
                        .claim(field, value, &write.pk);
                }
            }
            existed.push(group_existed);
        }
        // Registered: the keys this write queued for pass to their next waiters.
        release_granted(&mut granted, &mut key_guards, &indexes, &mut wake)?;
        break existed;
    };
    wake.wake();
    // Registered: a read-modify-write's hold ends here, before the write is submitted.
    // Nothing below awaits before the write task owns the registration.
    let mut prepared: PerGroup<Prepared> = SmallVec::new();
    for ((group, index), existed) in groups.into_iter().zip(indexes).zip(existed) {
        prepared.push(Prepared {
            index,
            name: group.name,
            defs: group.spec.defs,
            writes: group.writes,
            existed,
        });
    }
    let mut ops = Vec::with_capacity(prepared.iter().map(|p| p.writes.len()).sum());
    for p in &prepared {
        for write in &p.writes {
            // Pending presence is speculative: an earlier delete can be refused before
            // admission. Always submit the tombstone, ordered after earlier writes,
            // rather than acknowledge a deletion derived from an unconfirmed absence.
            if write.next.is_none() {
                ops.push(WriteOp::Delete {
                    key: write.pk.clone(),
                });
            }
        }
    }
    for p in &mut prepared {
        for write in &mut p.writes {
            if let Some(next) = &mut write.next {
                ops.push(WriteOp::Put {
                    key: write.pk.clone(),
                    value: match payloads {
                        PayloadRetention::Retain => next.data.clone(),
                        PayloadRetention::Transfer => std::mem::take(&mut next.data),
                    },
                });
            }
        }
    }

    let count = ops.len();
    let registered = Registered {
        storage,
        writes: RegisteredWrites::Typed(prepared),
    };
    let tail = StartedTail::start(async move {
        // Set on every path out of here, so later writes to the same keys never wait on
        // a write that is not coming.
        let signal = SetOnDrop(submitted);
        let ready = async {
            for prior in priors {
                match registered.writes.single() {
                    Some(index) => index.healthy_wait(prior.wait()).await?,
                    None => {
                        futures::future::try_join_all(
                            registered
                                .writes
                                .indexes()
                                .map(|index| index.healthy_wait(prior.wait())),
                        )
                        .await?;
                    }
                }
            }
            for index in registered.writes.indexes() {
                index.check_healthy()?;
            }
            Ok::<(), StorageError>(())
        }
        .await;
        if let Err(error) = ready {
            // This tail has never called submit: only its own definitely unsubmitted
            // claims/counts may be released. Uncertain predecessors remain fenced.
            registered.end(false);
            return Err(error);
        }
        let submit = registered.storage.submit_batch(ops).await;
        drop(signal);
        let acked = match submit {
            Ok(ack) => ack.await,
            Err(e) => Err(e),
        };
        match acked {
            Ok(()) => Ok(registered.end(true)),
            Err(e) => {
                if definitely_refused(&e, count == 1 || registered.storage.atomic_batches()) {
                    registered.end(false);
                } else {
                    registered.settle_detached();
                }
                Err(e)
            }
        }
    })
    .await;
    // The started tail owns all bookkeeping before releasing pre-registration holds.
    // Later blind writes keep admission-only pipelining while another key can reserve.
    drop(holds);
    let prepared = tail.finish().await?;

    let mut done: CommittedList = SmallVec::new();
    for p in prepared {
        for (write, existed) in p.writes.into_iter().zip(p.existed) {
            done.push(Committed {
                collection: p.name.clone(),
                pk: write.pk,
                existed,
                kind: if write.next.is_some() {
                    WriteKind::Put
                } else {
                    WriteKind::Delete
                },
                data: match payloads {
                    PayloadRetention::Retain => write.next.map(|n| n.data),
                    PayloadRetention::Transfer => None,
                },
            });
        }
    }
    Ok(done)
}

/// [`check_supported`] for the first write to a collection, before anything allocates or
/// adopts it: a refused write must not take the collection from the other write paths. The
/// keys need not have the collection's id yet, only its length.
///
/// [`commit`] writes only the last write to each key. That is never more operations or bytes
/// than all of them, so finding those first is only worth it if all of them are refused.
pub(crate) fn check_first<S: StorageAdapter + ?Sized>(
    storage: &S,
    mut groups: Groups,
) -> Result<Groups, StorageError> {
    if check_supported(storage, &groups).is_err() {
        for group in &mut groups {
            group.writes = last_write_per_key(std::mem::take(&mut group.writes));
        }
        check_supported(storage, &groups)?;
    }
    Ok(groups)
}

/// Refuses a write the backend cannot apply safely, before it registers anything.
///
/// - Several operations touching a collection with a unique index need a backend that
///   applies them all or none: half of a batch that swaps a value between two records
///   would leave both holding it, whatever the indexes say.
/// - A write over the backend's size limit would claim its unique values for as long as
///   it takes the backend to refuse it, and refuse other writers of them meanwhile.
fn check_supported<S: StorageAdapter + ?Sized>(
    storage: &S,
    groups: &[CollectionWrites],
) -> Result<(), StorageError> {
    let (mut puts, mut deletes, mut bytes) = (0, 0, 0);
    for write in groups.iter().flat_map(|g| &g.writes) {
        bytes += write.pk.len();
        match &write.next {
            Some(next) => {
                puts += 1;
                bytes += next.data.len();
            }
            None => deletes += 1,
        }
    }
    storage.check_batch_size(puts, deletes, bytes)?;
    if puts + deletes > 1 && !storage.atomic_batches() {
        let unique = groups
            .iter()
            // Deletes alone cannot give a value a second owner.
            .find(|g| {
                g.spec.defs.iter().any(|d| d.unique) && g.writes.iter().any(|w| w.next.is_some())
            });
        if let Some(group) = unique {
            return Err(StorageError::UnsupportedCapability(format!(
                "a write of {} records that touches collection {}, which has a unique index, \
                 needs a storage backend with atomic batches (StorageAdapter::atomic_batches), \
                 and this one has none; nothing was written; write the records one at a time \
                 or use a backend that supports it",
                puts + deletes,
                group.name
            )));
        }
    }
    Ok(())
}

/// The unique fields' values of `write`'s new record.
fn unique_values<'w>(
    defs: &'w [IndexDef],
    write: &'w PendingWrite,
) -> impl Iterator<Item = (&'static str, &'w Vec<u8>)> + 'w {
    write.next.iter().flat_map(move |next| {
        next.values
            .iter()
            .filter(move |(field, _)| defs.iter().any(|d| d.unique && d.field == *field))
            .map(|(field, value)| (*field, &value.ordered))
    })
}

fn last_write_per_key(writes: Writes) -> Writes {
    let mut slot: HashMap<Pk, usize> = HashMap::with_capacity(writes.len());
    let mut out: Writes = SmallVec::with_capacity(writes.len());
    for write in writes {
        match slot.get(&write.pk) {
            Some(&i) => out[i] = write,
            None => {
                slot.insert(write.pk.clone(), out.len());
                out.push(write);
            }
        }
    }
    out
}

/// Fails if two records of the write would hold one unique value, or a record would take
/// a value that a record outside the write holds or that an in-flight write claims.
///
/// Conservative by design: a value an in-flight write moves **away** from is still held
/// until that write is acknowledged (it may fail), so a concurrent writer of that value is
/// refused, not admitted early. `values` holds the shards of every unique value of
/// `writes`.
fn check_unique(
    index: &CollectionIndex,
    collection: &str,
    defs: &[IndexDef],
    values: &mut [(usize, MutexGuard<'_, ValueShard>)],
    writes: &[PendingWrite],
) -> Result<(), StorageError> {
    if !defs.iter().any(|def| def.unique) {
        return Ok(());
    }
    let violation = |field: &str| StorageError::UniqueViolation {
        collection: collection.to_owned(),
        field: field.to_owned(),
    };
    // Keys this write rewrites give up their values (it is ordered after every write
    // already in flight to them), so they do not count as holders.
    let rewritten: HashSet<&[u8]> = if writes.len() > 1 {
        for def in defs.iter().filter(|def| def.unique) {
            let mut claimed: HashMap<&[u8], &[u8]> = HashMap::new();
            for write in writes {
                let Some(next) = &write.next else { continue };
                for (_, value) in next.values.iter().filter(|(f, _)| *f == def.field) {
                    if claimed
                        .insert(value, &write.pk)
                        .is_some_and(|other| *other != *write.pk)
                    {
                        return Err(violation(def.field));
                    }
                }
            }
        }
        writes.iter().map(|w| &*w.pk).collect()
    } else {
        HashSet::new()
    };
    let is_rewritten = |pk: &[u8]| rewritten.contains(pk);
    for write in writes {
        for (field, value) in unique_values(defs, write) {
            if guard_for(values, index.value_shard(field, value))?.held_by_other(
                field,
                value,
                &write.pk,
                &is_rewritten,
            ) {
                return Err(violation(field));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    // Both probes are scoped to this test thread. Take the callback before
    // calling it so the intervening install cannot recursively invoke it.
    type InstallHook = fn(&CollectionIndex);
    thread_local! {
        pub(super) static BEFORE_EMPTY_LOCK: std::cell::Cell<Option<InstallHook>> = const { std::cell::Cell::new(None) };
        pub(super) static FULL_REBUILDS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }

    #[test]
    fn empty_install_skips_rebuild_only_while_fields_are_pristine() {
        FULL_REBUILDS.set(0);
        let fresh = CollectionIndex::new("fresh");
        fresh.install(&[], vec![]);
        assert!(fresh.is_loaded());
        assert_eq!(FULL_REBUILDS.get(), 0);
        // Model the inner recheck independently of the callers' write mutex.
        // Another load initialized fields and invalidated its results between
        // the optimistic check and acquisition of the metadata guard.
        let established = CollectionIndex::new("established");
        BEFORE_EMPTY_LOCK.set(Some(|index| {
            index.install(&[], vec![]);
            index.unload();
            assert!(index.fields.get().is_some());
            assert!(!index.is_loaded());
        }));
        established.install(&[], vec![]);
        assert!(established.is_loaded());
        assert_eq!(FULL_REBUILDS.get(), 1);
    }

    const EMPTY_SPEC: IndexSpec = IndexSpec {
        defs: &[],
        values_of: |_| Ok(Vec::new()),
    };

    #[tokio::test]
    async fn last_unindexed_write_only_notifies_registered_drainers() {
        let index = CollectionIndex::new("notices");
        for count in [0, 1, 2] {
            index.in_flight.store(1, Ordering::SeqCst);
            index.draining.store(count, Ordering::SeqCst);
            let wake = index.drained.notified();
            tokio::pin!(wake);
            assert!(futures::poll!(&mut wake).is_pending());
            index.end_in_flight();
            assert_eq!(futures::poll!(&mut wake).is_ready(), count != 0);
        }
    }

    #[test]
    fn rebuild_warns_only_for_shared_unique_values() {
        use tracing_subscriber::prelude::*;
        #[derive(Default, Clone)]
        struct Warnings(Arc<AtomicUsize>);
        impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Warnings {
            fn on_event(
                &self,
                event: &tracing::Event<'_>,
                _: tracing_subscriber::layer::Context<'_, S>,
            ) {
                if *event.metadata().level() == tracing::Level::WARN {
                    self.0.fetch_add(1, Ordering::SeqCst);
                }
            }
        }
        let warnings = Warnings::default();
        let subscriber = tracing_subscriber::registry().with(warnings.clone());
        tracing::subscriber::with_default(subscriber, || {
            for n in 1..=3 {
                let index = CollectionIndex::new("legacy");
                let rows = (0..n)
                    .map(|i| {
                        (
                            Pk::from(vec![i]),
                            vec![(
                                "f",
                                IndexValue {
                                    ordered: key(7),
                                    json: Box::new(*b"7"),
                                },
                            )],
                        )
                    })
                    .collect();
                index.install(
                    &[IndexDef {
                        field: "f",
                        unique: true,
                    }],
                    rows,
                );
                assert_eq!(warnings.0.swap(0, Ordering::SeqCst), usize::from(n > 1));
            }
        });
    }

    #[test]
    fn refused_nonunique_write_leaves_value_shards_unallocated() {
        let index = CollectionIndex::new("refused");
        let defs = [IndexDef {
            field: "f",
            unique: false,
        }];
        index.install(&defs, vec![]);
        let mut put = PendingWrite::new(
            vec![1],
            Some(NextRecord {
                data: Pk::from_static(b"7"),
                values: vec![(
                    "f",
                    IndexValue {
                        ordered: key(7),
                        json: Box::new(*b"7"),
                    },
                )],
            }),
        );
        put.shard = index.key_shard(&put.pk);
        index.keys.at(put.shard).lock().in_flight = 1;
        // A non-unique field never reserves a value. Refusal must not even
        // initialize the shard to search for a claim.
        index.finish(&defs, &mut [put], false);
        assert_eq!(index.values.iter().count(), 0);
    }

    #[test]
    fn late_delete_ack_preserves_newer_put_and_only_final_ack_drains() {
        let index = CollectionIndex::new("outcomes");
        let pk = Pk::from_static(b"k");
        let shard = index.key_shard(&pk);
        let drained = Arc::new(Submitted::default());
        let defs = [IndexDef {
            field: "f",
            unique: false,
        }];
        index.install(&defs, vec![]);
        {
            let mut keys = index.keys.at(shard).lock();
            keys.in_flight = 2;
            keys.pending.insert(
                pk.clone(),
                Pending {
                    seq: 2,
                    present: true,
                    submitted: Arc::default(),
                    count: 2,
                    drained: Some(drained.clone()),
                    deletes: true,
                },
            );
        }
        let mut put = PendingWrite::new(
            pk.to_vec(),
            Some(NextRecord {
                data: Pk::from_static(b"7"),
                values: vec![(
                    "f",
                    IndexValue {
                        ordered: key(7),
                        json: Box::new(*b"7"),
                    },
                )],
            }),
        );
        put.seq = 2;
        put.shard = shard;
        index.finish(&defs, &mut [put], true);
        {
            let keys = index.keys.at(shard).lock();
            assert_eq!(keys.in_flight, 1);
            assert_eq!(keys.pending[&pk].count, 1);
            assert!(!drained.done.load(Ordering::SeqCst));
        }
        let mut delete = PendingWrite::new(pk.to_vec(), None);
        delete.seq = 1;
        delete.shard = shard;
        index.finish(&defs, &mut [delete], true);
        let keys = index.keys.at(shard).lock();
        assert_eq!(keys.in_flight, 0);
        assert!(keys.pending.is_empty());
        assert!(drained.done.load(Ordering::SeqCst));
        assert!(matches!(keys.records.get(&pk), Some((2, Some(_)))));
    }

    #[tokio::test]
    async fn queued_reservation_holds_earlier_keys_and_requires_matching_owner() {
        let storage = crate::storage::InMemoryAdapter::new();
        let registry = IndexRegistry::default();
        let a = Pk::from_static(b"a");
        let b = Pk::from_static(b"b");
        let hold = |keys| {
            reserve(
                &storage,
                &registry,
                CollectionId(1),
                "keys",
                EMPTY_SPEC,
                keys,
            )
        };
        let first = hold(vec![b.clone()]).await.unwrap();
        let owner = first.owner.as_ref().unwrap();
        assert!(first.owns(&b, owner));
        assert!(!first.owns(&a, owner));
        assert!(!first.owns(&b, &Arc::default()));
        let mut queued = Box::pin(hold(vec![b, a.clone()]));
        assert!(futures::poll!(&mut queued).is_pending());
        let mut later = Box::pin(hold(vec![a]));
        assert!(futures::poll!(&mut later).is_pending());
        drop(queued);
        assert!(matches!(
            futures::poll!(&mut later),
            std::task::Poll::Ready(Ok(_))
        ));
    }

    #[test]
    fn registry_lookup_releases_entries_after_last_owner_drops() {
        let owner = Arc::new(tokio::sync::Mutex::new(()));
        let registry = registry_for(Some(owner.clone()), b"expired");
        let weak = Arc::downgrade(&registry);
        drop(registry);
        drop(owner);
        let _fresh = registry_for(Some(Arc::new(tokio::sync::Mutex::new(()))), b"fresh");
        assert!(weak.upgrade().is_none());
    }

    #[test]
    fn ordinary_internal_errors_keep_their_context() {
        assert!(
            matches!(callback_not_run(StorageError::Internal("other".into())),StorageError::Internal(s) if s=="other")
        );
    }

    #[tokio::test]
    async fn healthy_wait_checks_every_target_even_if_dependency_is_ready() {
        assert_eq!(healthy_wait_all(&[], async { 7 }).await.unwrap(), 7);
        let a = Arc::new(CollectionIndex::new("a"));
        let b = Arc::new(CollectionIndex::new("b"));
        b.quarantine(&StorageError::Internal("broken".into()));
        assert!(healthy_wait_all(&[a, b], async {}).await.is_err());
    }

    #[tokio::test]
    async fn partial_admission_and_definite_refusal_end_without_settlement() {
        let storage = Arc::new(InputReadCounter::default());
        let a = Arc::new(CollectionIndex::new("a"));
        let b = Arc::new(CollectionIndex::new("b"));
        let result = admit_unindexed(
            storage.clone(),
            smallvec::smallvec![a.clone(), b],
            "test",
            |name| async move { Ok(&*name == "b") },
        )
        .await;
        assert!(matches!(result, Err(StorageError::Validation(_))));
        assert_eq!(a.in_flight.load(Ordering::SeqCst), 0);
        a.install(&[], vec![]);
        let registered =
            admit_unindexed(storage, smallvec::smallvec![a.clone()], "test", |_| async {
                Ok(false)
            })
            .await
            .unwrap();
        assert_eq!(a.in_flight.load(Ordering::SeqCst), 1);
        registered.finish(Some(&StorageError::Validation("refused".into())), 1);
        assert!(a.is_loaded());
        assert_eq!(a.in_flight.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn single_typed_registration_and_end_preserve_group_identity() {
        let prepared = |name: &'static str| Prepared {
            index: Arc::new(CollectionIndex::new(name)),
            name: name.into(),
            defs: &[],
            writes: Writes::new(),
            existed: SmallVec::new(),
        };
        let a = prepared("a");
        let index = a.index.clone();
        let writes = RegisteredWrites::Typed(smallvec::smallvec![a]);
        assert!(Arc::ptr_eq(writes.single().unwrap(), &index));
        let multiple = RegisteredWrites::Typed(smallvec::smallvec![prepared("b"), prepared("c")]);
        assert!(multiple.single().is_none());
        let registered = Registered {
            storage: Arc::new(InputReadCounter::default()),
            writes,
        };
        let result = registered.end(true);
        assert_eq!(result.len(), 1);
        assert!(Arc::ptr_eq(&result[0].index, &index));
    }

    #[tokio::test]
    async fn first_empty_load_counts_but_never_scans() {
        let storage = InputReadCounter::default();
        let registry = IndexRegistry::default();
        let spec = IndexSpec {
            defs: &[IndexDef {
                field: "f",
                unique: true,
            }],
            ..EMPTY_SPEC
        };
        let index = loaded(&storage, &registry, CollectionId(1), "empty", spec)
            .await
            .unwrap();
        assert!(index.is_loaded());
        assert_eq!(storage.counts.load(Ordering::SeqCst), 1);
        assert_eq!(storage.scans.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn commit_orders_collections_and_coalesces_duplicate_keys() {
        let storage = Arc::new(InputReadCounter::default());
        let registry = IndexRegistry::default();
        let delete = |id| PendingWrite::new(vec![id], None);
        let group = |id: u8, name: &str| CollectionWrites {
            coll: CollectionId(id.into()),
            name: name.into(),
            spec: EMPTY_SPEC,
            writes: smallvec::smallvec![delete(id), delete(id)],
            index: None,
        };
        let result = commit(
            storage.clone(),
            &registry,
            smallvec::smallvec![group(2u8, "second"), group(1u8, "first")],
            None,
            false,
            PayloadRetention::Transfer,
        )
        .await
        .unwrap();
        assert_eq!(result.len(), 2);
        assert_eq!(&*result[0].collection, "first");
        assert_eq!(&*result[1].collection, "second");
        assert_eq!(storage.submissions.load(Ordering::SeqCst), 1);
    }
    #[test]
    fn string_shortcut_requires_a_closing_quote_and_reuses_exact_capacity() {
        // A valid JSON string followed by whitespace needs the general parser.
        let padded = b"\"abc\" ";
        assert_eq!(encode_simple_json(padded), None);
        let plain = b"\"abc\"";
        let expected = encode_json_value(plain).unwrap();
        assert_eq!(encode_json_value(padded).unwrap(), expected);

        let mut input = Vec::with_capacity(expected.len());
        input.extend_from_slice(plain);
        let original = input.as_ptr();
        let encoded = encode_owned_json_value(input).unwrap();
        assert_eq!(encoded, expected);
        assert_eq!(encoded.as_ptr(), original);
        assert_eq!(encoded.capacity(), encoded.len());
    }

    #[test]
    fn number_size_and_biased_exponent_match_the_index_format() {
        for (n, size) in [(0, 1), (1, 12), (1u128 << 64, 12), ((1u128 << 64) + 1, 20)] {
            let mut encoded = Vec::new();
            write_number(false, n, 0, &mut encoded);
            assert_eq!(encoded.len(), size);
            assert_eq!(number_len(n), size);
        }
        for (value, leading) in [(f64::from_bits(1), -1073), (1.0, 1), (f64::MAX, 1024)] {
            let mut encoded = Vec::new();
            write_float(value, &mut encoded);
            assert_eq!(
                u16::from_be_bytes([encoded[1], encoded[2]]),
                (2048 + leading) as u16
            );
        }
    }

    #[test]
    fn index_equality_uses_ordered_bytes_and_debug_shows_definitions() {
        let value = |json: &[u8]| IndexValue {
            ordered: encode_json_value(json).unwrap(),
            json: json.into(),
        };
        assert_eq!(value(b"1"), value(b"1.0"));
        assert_ne!(value(b"1"), value(b"2"));
        let spec = IndexSpec::of::<JsonField>();
        assert_eq!(format!("{spec:?}"), "IndexSpec { defs: [], .. }");
    }

    #[test]
    fn posting_keys_deduplicate_and_remove_only_the_requested_key() {
        let a = Pk::from_static(b"a");
        let b = Pk::from_static(b"b");
        let mut keys = PkSet::default();
        assert_eq!(keys.len(), 0);
        keys.insert(&a);
        keys.insert(&a);
        assert!(matches!(&keys, PkSet::One(pk) if pk == &a));
        keys.remove(&b);
        assert_eq!(keys.iter().collect::<Vec<_>>(), [&a]);
        keys.insert(&b);
        assert_eq!(keys.len(), 2);
        keys.remove(&a);
        assert_eq!(keys.iter().collect::<Vec<_>>(), [&b]);
        keys.remove(&b);
        assert!(keys.is_empty());
    }

    #[test]
    fn clearing_postings_resets_ordered_values_but_keeps_pending_claims() {
        let mut shard = ValueShard::default();
        let pk = Pk::from_static(b"p");
        let claimant = Pk::from_static(b"q");
        shard.add("field", b"a", &pk, false);
        shard.add("field", b"b", &pk, false);
        shard.add("field", b"c", &pk, false);
        shard.claim("field", b"c", &claimant);
        assert_eq!(shard.ordered("field").len(), 3);
        shard.remove("field", b"a", &pk);
        assert!(!shard.ordered("field").contains(&b"a"[..]));
        shard.clear_indexed();
        assert!(shard.ordered("field").is_empty());
        let postings = shard.postings("field").unwrap();
        assert_eq!(postings.len(), 1);
        let entry = &postings[&b"c"[..]];
        assert!(entry.pks.is_empty());
        assert_eq!(entry.claims.as_slice(), &[claimant]);
    }

    #[tokio::test]
    async fn submission_notifies_registered_waiters_only() {
        let idle = Submitted::default();
        // Observe Notify directly without registering a Submitted waiter.
        let probe = idle.notify.notified();
        tokio::pin!(probe);
        assert!(futures::poll!(&mut probe).is_pending());
        idle.set();
        assert!(futures::poll!(&mut probe).is_pending());
        assert!(futures::poll!(std::pin::pin!(idle.wait())).is_ready());

        let busy = Arc::new(Submitted::default());
        let mark = SetOnDrop(busy.clone());
        let waiting = busy.wait();
        tokio::pin!(waiting);
        assert!(futures::poll!(&mut waiting).is_pending());
        assert_eq!(busy.waiters.load(Ordering::SeqCst), 1);
        drop(mark);
        assert!(futures::poll!(&mut waiting).is_ready());
        assert_eq!(busy.waiters.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn abandoned_reservation_passes_the_key_to_its_first_waiter() {
        let index = Arc::new(CollectionIndex::new("queue"));
        let pk = Pk::from_static(b"p");
        let owner = Arc::new(Submitted::default());
        let next = Arc::new(Ticket::default());
        let key = index.keys.at(index.key_shard(&pk));
        {
            let mut shard = key.lock();
            assert!(!taken_by_other(&shard, &pk, &owner));
            shard
                .reservations
                .get_or_insert_with(FastMap::default)
                .insert(pk.clone(), owner.clone());
            assert!(!taken_by_other(&shard, &pk, &owner));
            assert!(taken_by_other(&shard, &pk, &next.owner));
            enqueue(&mut shard, &pk, &next);
        }
        drop(ReservedKeys {
            index: index.clone(),
            owner: owner.clone(),
            keys: smallvec::smallvec![pk.clone()],
            armed: true,
        });
        assert!(owner.done.load(Ordering::Acquire));
        assert!(next.granted.done.load(Ordering::Acquire));
        let shard = key.lock();
        assert!(taken_by_other(&shard, &pk, &owner));
        assert!(!taken_by_other(&shard, &pk, &next.owner));
        assert!(shard.queues.is_none());
    }

    #[test]
    fn releasing_a_granted_ticket_defers_wakeup_until_after_unlock() {
        let index = Arc::new(CollectionIndex::new("queue"));
        let pk = Pk::from_static(b"p");
        let at = index.key_shard(&pk);
        let first = Arc::new(Ticket::default());
        let next = Arc::new(Ticket::default());
        let mut granted = smallvec::smallvec![(
            0,
            QueuedTicket {
                index: index.clone(),
                pk: pk.clone(),
                ticket: first.clone(),
                armed: true,
            }
        )];
        let mut wake = WakeOnDrop::default();
        {
            let mut guards = lock_all(&index.keys, &[at]);
            let shard = guard_for(&mut guards, at).unwrap();
            enqueue(shard, &pk, &first);
            enqueue(shard, &pk, &next);
            hand_off(shard, &pk).unwrap().granted.set();
            release_granted(
                &mut granted,
                &mut [guards],
                std::slice::from_ref(&index),
                &mut wake,
            )
            .unwrap();
        }
        assert!(granted.is_empty());
        assert!(first.owner.done.load(Ordering::Acquire));
        assert!(!next.granted.done.load(Ordering::Acquire));
        drop(wake);
        assert!(next.granted.done.load(Ordering::Acquire));
    }

    #[test]
    fn dropping_a_move_restores_the_single_scan_path() {
        let moves = Moves::default();
        drop(moves.begin());
        let calls = std::cell::Cell::new(0);
        moves.undisturbed(|| calls.set(calls.get() + 1));
        assert_eq!(calls.get(), 1);
    }

    #[test]
    fn routing_uses_the_collection_hash_for_keys_and_field_values() {
        let index = CollectionIndex::new("routing");
        // Use this collection's seed. Collisions and a different seed on
        // the next open are both legitimate.
        for byte in 0..=u8::MAX {
            let key: &[u8] = &[byte];
            let bucket = |hash: u64| (hash as usize) % SHARDS;
            assert_eq!(index.key_shard(key), bucket(index.hasher.hash_one(key)));
            for field in ["price", "stock"] {
                assert_eq!(
                    index.value_shard(field, key),
                    bucket(index.hasher.hash_one((field, key)))
                );
            }
        }
    }

    #[tokio::test]
    async fn draining_unregisters_on_cancellation_and_wakes_only_after_the_last_write() {
        let index = CollectionIndex::new("drain");
        index.in_flight.store(2, Ordering::SeqCst);
        {
            let cancelled = index.drain();
            tokio::pin!(cancelled);
            assert!(futures::poll!(&mut cancelled).is_pending());
            assert_eq!(index.draining.load(Ordering::SeqCst), 1);
        }
        assert_eq!(index.draining.load(Ordering::SeqCst), 0);
        let drain = index.drain();
        let probe = index.drained.notified();
        tokio::pin!(drain, probe);
        assert!(futures::poll!(&mut drain).is_pending());
        assert!(futures::poll!(&mut probe).is_pending());
        index.end_in_flight();
        assert!(futures::poll!(&mut probe).is_pending());
        assert!(futures::poll!(&mut drain).is_pending());
        index.end_in_flight();
        assert!(futures::poll!(&mut probe).is_ready());
        assert!(matches!(
            futures::poll!(&mut drain),
            std::task::Poll::Ready(Ok(()))
        ));
        assert_eq!(index.draining.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn only_handles_for_the_same_storage_and_namespace_share_indexes() {
        let a = Arc::new(tokio::sync::Mutex::new(()));
        let b = Arc::new(tokio::sync::Mutex::new(()));
        let ns = b"registry-isolation";
        let first = registry_for(Some(a.clone()), ns);
        assert!(registry_in_use(Some(a.clone())));
        assert!(!registry_in_use(Some(b.clone())));
        assert!(Arc::ptr_eq(&first, &registry_for(Some(a.clone()), ns)));
        assert!(!Arc::ptr_eq(&first, &registry_for(Some(b.clone()), ns)));
        assert!(!Arc::ptr_eq(
            &first,
            &registry_for(Some(a.clone()), b"other")
        ));
        drop(first);
        assert!(!registry_in_use(Some(a)));
    }

    #[derive(Default)]
    struct InputReadCounter {
        counts: AtomicUsize,
        scans: AtomicUsize,
        inner: crate::storage::InMemoryAdapter,
        reads: AtomicUsize,
        submissions: AtomicUsize,
    }
    #[async_trait::async_trait]
    impl StorageAdapter for InputReadCounter {
        async fn count_prefix(&self, prefix: &[u8]) -> Result<usize, StorageError> {
            self.counts.fetch_add(1, Ordering::SeqCst);
            self.inner.count_prefix(prefix).await
        }
        async fn scan_prefix(
            &self,
            prefix: &[u8],
        ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, StorageError> {
            self.scans.fetch_add(1, Ordering::SeqCst);
            self.inner.scan_prefix(prefix).await
        }
        async fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, StorageError> {
            self.reads.fetch_add(1, Ordering::SeqCst);
            self.inner.get(key).await
        }
        async fn put(&self, key: &[u8], value: &[u8]) -> Result<(), StorageError> {
            self.inner.put(key, value).await
        }
        async fn delete(&self, key: &[u8]) -> Result<(), StorageError> {
            self.inner.delete(key).await
        }
        async fn submit_batch(
            &self,
            ops: Vec<WriteOp>,
        ) -> Result<prkdb_types::storage::WriteAck, StorageError> {
            self.submissions.fetch_add(1, Ordering::SeqCst);
            self.inner.submit_batch(ops).await
        }
    }

    #[tokio::test]
    async fn a_partial_key_hold_refuses_the_entire_group_before_canonical_reads_or_registration() {
        let storage = Arc::new(InputReadCounter::default());
        let registry = IndexRegistry::default();
        let coll = CollectionId(1);
        let spec = IndexSpec {
            defs: &[],
            values_of: |_| Ok(Vec::new()),
        };
        // A false reservation here would enqueue the first request with no
        // owner capable of releasing it. Check the actual shard before waiting.
        let index = registry.collection(coll, "partial");
        let pk = Pk::from_static(b"a");
        assert!(!taken_by_other(
            &index.keys.at(index.key_shard(&pk)).lock(),
            &pk,
            &Arc::default()
        ));
        let held = reserve(
            &*storage,
            &registry,
            coll,
            "partial",
            spec,
            vec![bytes::Bytes::from_static(b"a")],
        )
        .await
        .unwrap();
        let writes = (*b"ab")
            .into_iter()
            .map(|key| {
                PendingWrite::new(
                    vec![key],
                    Some(NextRecord {
                        data: bytes::Bytes::from_static(b"{}"),
                        values: Vec::new(),
                    }),
                )
            })
            .collect();
        let result = commit(
            storage.clone(),
            &registry,
            smallvec::smallvec![CollectionWrites {
                coll,
                name: Arc::from("partial"),
                spec,
                writes,
                index: None,
            }],
            Some(held),
            true,
            PayloadRetention::Transfer,
        )
        .await;
        assert!(
            matches!(result, Err(StorageError::Internal(_))),
            "an input hold must cover every target before any canonical read or registration"
        );
        assert_eq!(storage.reads.load(Ordering::SeqCst), 0);
        assert_eq!(storage.submissions.load(Ordering::SeqCst), 0);
        assert!(registry
            .collection(coll, "partial")
            .keys
            .iter()
            .all(|shard| {
                let shard = shard.lock();
                shard.pending.is_empty() && shard.reservations.is_none()
            }));
    }

    #[tokio::test]
    async fn a_spurious_quarantine_signal_returns_internal_without_panicking() {
        use futures::FutureExt;
        let index = CollectionIndex::new("signal");
        let waiting =
            std::panic::AssertUnwindSafe(index.healthy_wait(std::future::pending::<()>()))
                .catch_unwind();
        tokio::pin!(waiting);
        assert!(futures::poll!(&mut waiting).is_pending());
        index.quarantined.notify_waiters();
        assert!(matches!(waiting.await, Ok(Err(StorageError::Internal(_)))));
    }

    #[test]
    fn a_missing_shard_guard_does_not_panic() {
        let mut guards: Guards<'_, KeyShard> = SmallVec::new();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            guard_for(&mut guards, 0).map(|_| ())
        }));
        assert!(
            matches!(result, Ok(Err(StorageError::Internal(_)))),
            "an internal guard invariant must return a typed error"
        );
    }

    #[tokio::test]
    async fn cancelled_submitted_wait_releases_notification_registration() {
        let signal = Submitted::default();
        let mut waiting = Box::pin(signal.wait());
        assert!(futures::poll!(&mut waiting).is_pending());
        assert_eq!(signal.waiters.load(Ordering::SeqCst), 1);
        drop(waiting);
        assert_eq!(
            signal.waiters.load(Ordering::SeqCst),
            0,
            "cancelled outcome wait must release its notification registration"
        );
    }

    #[tokio::test]
    async fn a_completed_signal_cannot_lose_a_set_before_wait_notification() {
        let signal = Submitted::default();
        signal.set();
        let waiting = signal.wait();
        tokio::pin!(waiting);
        assert!(futures::poll!(&mut waiting).is_ready());
        assert_eq!(signal.waiters.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn an_empty_key_reservation_completes_without_waiting() {
        let storage = crate::storage::InMemoryAdapter::new();
        let registry = IndexRegistry::default();
        let coll = CollectionId(1);
        let held = reserve(
            &storage,
            &registry,
            coll,
            "empty",
            IndexSpec {
                defs: &[],
                values_of: |_| Ok(Vec::new()),
            },
            vec![bytes::Bytes::from_static(b"empty-key")],
        );
        tokio::pin!(held);
        assert!(matches!(
            futures::poll!(&mut held),
            std::task::Poll::Ready(Ok(_))
        ));
        let index = registry.collection(coll, "empty");
        assert_eq!(index.draining.load(Ordering::SeqCst), 0);
        assert!(index
            .keys
            .iter()
            .all(|shard| shard.lock().reservations.is_none()));
    }

    #[derive(Default)]
    struct PanickingNameBarrier {
        accepted: std::sync::Mutex<Vec<WriteOp>>,
        barriers: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl StorageAdapter for PanickingNameBarrier {
        async fn get(&self, _: &[u8]) -> Result<Option<Vec<u8>>, StorageError> {
            Ok(None)
        }
        async fn put(&self, _: &[u8], _: &[u8]) -> Result<(), StorageError> {
            Ok(())
        }
        async fn delete(&self, _: &[u8]) -> Result<(), StorageError> {
            Ok(())
        }
        async fn submit_batch(
            &self,
            ops: Vec<WriteOp>,
        ) -> Result<prkdb_types::storage::WriteAck, StorageError> {
            *self.accepted.lock().unwrap() = ops;
            Err(StorageError::WriteNotConfirmed(
                "original named uncertainty".into(),
            ))
        }
        async fn barrier(&self) -> Result<(), StorageError> {
            self.barriers.fetch_add(1, Ordering::SeqCst);
            panic!("injected name-write settlement panic");
        }
    }

    /// Dropping the last user of a storage does not keep it open to settle the write, and
    /// says so to whoever opens the indexes over a clone of the adapter. While another
    /// handle uses them, the write is settled for it.
    #[tokio::test]
    async fn a_write_dropped_with_the_last_handle_quarantines_instead_of_settling() {
        for other_handle in [false, true] {
            let adapter = crate::storage::InMemoryAdapter::new();
            let registry = registry_for(adapter.allocation_lock(), &[]);
            let index = registry.collection(CollectionId(1), "named");
            let _other = other_handle.then_some(registry);
            let admitted = admit_unindexed(
                Arc::new(adapter.clone()),
                smallvec::smallvec![index.clone()],
                "a test",
                |_| std::future::ready(Ok(false)),
            )
            .await
            .unwrap();
            drop(admitted);
            assert_eq!(index.check_healthy().is_ok(), other_handle);
            if other_handle {
                let drained =
                    tokio::time::timeout(std::time::Duration::from_secs(20), index.drain()).await;
                drained.expect("nobody settled the write").unwrap();
            }
        }
    }

    #[tokio::test]
    async fn a_name_write_settlement_panic_quarantines_without_releasing_unknown_count() {
        let storage = Arc::new(PanickingNameBarrier::default());
        let registry = IndexRegistry::default();
        let index = registry.collection(CollectionId(1), "named");
        let admitted = admit_unindexed(
            storage.clone(),
            smallvec::smallvec![index],
            "a test",
            |_| std::future::ready(Ok(false)),
        )
        .await
        .unwrap();
        let write = storage.submit_batch(vec![WriteOp::Put {
            key: bytes::Bytes::from_static(b"key"),
            value: bytes::Bytes::from_static(b"value"),
        }]);
        let Err(original) = write.await else {
            panic!("the write must fail");
        };
        admitted.finish(Some(&original), 1);
        assert!(
            matches!(original, StorageError::WriteNotConfirmed(ref context)
            if context == "original named uncertainty")
        );
        let index = registry.collection(CollectionId(1), "named");
        let waiting = index.healthy_wait(std::future::pending::<()>());
        tokio::pin!(waiting);
        assert!(futures::poll!(&mut waiting).is_pending());
        let error = tokio::time::timeout(std::time::Duration::from_secs(1), waiting)
            .await
            .expect("name-write settlement panic must wake dependent waits")
            .unwrap_err();
        assert!(matches!(error, StorageError::Internal(ref context)
            if context.contains("quarantined") && context.contains("reopen")));
        assert_eq!(index.in_flight.load(Ordering::SeqCst), 1);
        assert_eq!(storage.barriers.load(Ordering::SeqCst), 1);
        assert_eq!(storage.accepted.lock().unwrap().len(), 1);
    }

    fn key<V: Serialize>(v: V) -> Vec<u8> {
        encode_query_value(&v).unwrap()
    }

    #[test]
    fn integers_sort_numerically_across_widths_and_signs() {
        let sorted = [i64::MIN, -1000, -1, 0, 9, 10, 1000, i64::MAX];
        let keys: Vec<_> = sorted.iter().map(|v| key(*v)).collect();
        assert!(keys.windows(2).all(|w| w[0] < w[1]));
        assert!(key(u64::MAX) > key(i64::MAX));
        assert_eq!(key(30u8), key(30i64), "width does not matter");
        assert_eq!(key(-3i32), key(-3i64));
    }

    #[test]
    fn floats_and_strings_sort_by_value() {
        let floats = [f64::MIN, -2.5, -0.5, 0.0, 0.5, 2.5, f64::MAX];
        let keys: Vec<_> = floats.iter().map(|v| key(*v)).collect();
        assert!(keys.windows(2).all(|w| w[0] < w[1]));
        assert_eq!(key(-0.0f64), key(0.0f64));
        let strings = ["", "a", "a\0", "a\0b", "ab", "b"];
        let keys: Vec<_> = strings.iter().map(|v| key(*v)).collect();
        assert!(keys.windows(2).all(|w| w[0] < w[1]), "{keys:?}");
    }

    #[test]
    fn sequences_sort_element_by_element_and_shorter_first() {
        assert!(key(vec![1, 2]) < key(vec![1, 2, 0]));
        assert!(key(vec![1, 2, 9]) < key(vec![1, 3]));
        assert!(key(("a", 1)) < key(("a", 2)));
        assert_ne!(
            key(vec!["ab", "c"]),
            key(vec!["a", "bc"]),
            "self-delimiting"
        );
    }

    #[test]
    fn a_string_prefix_is_a_byte_prefix_of_its_extensions_only() {
        let p = encode_string_prefix("ab");
        assert!(key("ab").starts_with(&p));
        assert!(key("abc").starts_with(&p));
        assert!(!key("a").starts_with(&p));
        assert!(!key("ac").starts_with(&p));
    }

    /// The encoding defined on parsed values: what [`JsonWalk`] must produce for every value
    /// that `serde_json::Value` holds exactly.
    fn by_value(value: &serde_json::Value) -> Vec<u8> {
        fn write(value: &serde_json::Value, out: &mut Vec<u8>) {
            use serde_json::Value;
            match value {
                Value::Null => out.push(TAG_NULL),
                Value::Bool(b) => out.push(if *b { TAG_TRUE } else { TAG_FALSE }),
                Value::Number(n) => {
                    if let Some(u) = n.as_u64() {
                        write_number(false, u.into(), 0, out);
                    } else if let Some(i) = n.as_i64() {
                        write_number(i < 0, i.unsigned_abs().into(), 0, out);
                    } else {
                        write_float(n.as_f64().unwrap(), out);
                    }
                }
                Value::String(s) => {
                    out.push(TAG_STR);
                    write_str_body(s.as_bytes(), out);
                    out.extend_from_slice(&[0x00, 0x01]);
                }
                Value::Array(items) => {
                    out.push(TAG_SEQ);
                    items.iter().for_each(|item| write(item, out));
                    out.push(END);
                }
                Value::Object(map) => {
                    out.push(TAG_MAP);
                    for (key, item) in map {
                        out.push(ENTRY);
                        write_str_body(key.as_bytes(), out);
                        out.extend_from_slice(&[0x00, 0x01]);
                        write(item, out);
                    }
                    out.push(END);
                }
            }
        }
        let mut out = Vec::new();
        write(value, &mut out);
        out
    }

    #[test]
    fn encoding_from_text_matches_the_encoding_of_the_parsed_value() {
        for json in [
            "null",
            " true ",
            "false",
            "-0",
            "-0.0",
            "1e2",
            "5e-324",
            "0.1",
            "[]",
            "{}",
            "[ 1 , [ -2 , 1.5 ] , \"a\" , null ]",
            r#"{"b": 1, "a": [true, {"z": -9223372036854775808}], "": 18446744073709551615}"#,
            r#"{"a": 1, "b": 2, "a": 3}"#,
            r#""a\"b\\""#,
            r#"["\u0000", "\ud83d\ude00", "caf\u00e9\n", "]", "}", ","]"#,
            r#"{"\u0061\"": {"]": "\\"}}"#,
        ] {
            let value = serde_json::from_str(json).unwrap();
            assert_eq!(
                encode_json_value(json.as_bytes()).unwrap(),
                by_value(&value),
                "{json}"
            );
        }
    }

    /// Unique ownership and range bounds are decided on these bytes, so neighbours past 64
    /// bits must stay distinct and ordered inside a compound value as well.
    #[test]
    fn wide_integers_nested_in_compound_values_keep_their_exact_order() {
        let ascending = [
            i128::MIN,
            i128::MIN + 1,
            -(1i128 << 64) - 1,
            -(1i128 << 64),
            i128::from(i64::MIN) - 1,
            i128::from(i64::MIN),
            -1,
            0,
            i128::from(u64::MAX),
            i128::from(u64::MAX) + 1,
            i128::from(u64::MAX) + 2,
            i128::MAX - 1,
            i128::MAX,
        ];
        let map = |n: i128| std::collections::BTreeMap::from([("k", n)]);
        for pair in ascending.windows(2) {
            let (a, b) = (pair[0], pair[1]);
            assert!(key(vec![a]) < key(vec![b]), "sequence {a} {b}");
            assert!(key(("x", a, 9)) < key(("x", b, 0)), "tuple {a} {b}");
            assert!(key(map(a)) < key(map(b)), "map {a} {b}");
            assert!(
                key(vec![(1, map(a))]) < key(vec![(1, map(b))]),
                "nested {a} {b}"
            );
        }
        assert!(key([u128::MAX - 1]) < key([u128::MAX]));
        assert!(key([i128::MAX as u128]) < key([i128::MAX as u128 + 1]));
        // Integers and floats share one order at any depth.
        assert_eq!(key([1u128 << 100]), key([(1u128 << 100) as f64]));
        assert!(key([(1u128 << 100) as f64]) < key([(1u128 << 100) + 1]));
        assert!(key([-(1i128 << 100) - 1]) < key([-((1u128 << 100) as f64)]));
        assert_eq!(
            key((7u8, -3i8)),
            key((7u128, -3i128)),
            "width does not matter"
        );
    }

    #[test]
    fn numbers_without_an_exact_place_are_refused_not_rounded() {
        let wide = "340282366920938463463374607431768211456"; // u128::MAX + 1
        let low = "-170141183460469231731687303715884105729"; // i128::MIN - 1
        for json in [
            wide.to_string(),
            low.to_string(),
            format!("[{wide}]"),
            format!(r#"{{"k": [1, {low}]}}"#),
        ] {
            let error = encode_json_value(json.as_bytes()).unwrap_err();
            assert!(
                matches!(&error, StorageError::Validation(m) if m.contains("i128::MIN")),
                "{json}: {error}"
            );
        }
    }

    #[test]
    fn json_walk_skips_only_json_whitespace_without_consuming_the_token() {
        let mut walk = JsonWalk {
            text: " \t\n\r1 \r\n\t",
            at: 0,
        };
        for _ in 0..2 {
            assert_eq!(walk.peek().unwrap(), b'1');
            assert_eq!(walk.at, 4);
        }
        walk.value(&mut Vec::new()).unwrap();
        assert_eq!(walk.at, 5);
        assert!(walk.peek().is_err());
        assert_eq!(walk.at, walk.text.len());
    }

    #[test]
    fn json_walk_consumes_nested_values_and_escaped_strings_exactly() {
        for text in [
            r#""ab\nc\"d\\λ""#,
            r#"[[1],2,{"x":true,"y":null}]"#,
            r#"{"a":["λ","ab\tc",1],"b":{"x":[]}}"#,
        ] {
            let mut walk = JsonWalk { text, at: 0 };
            let mut encoded = Vec::new();
            walk.value(&mut encoded).unwrap();
            assert_eq!(walk.at, text.len());
            assert_eq!(encoded, by_value(&serde_json::from_str(text).unwrap()));
        }
    }

    #[test]
    fn malformed_or_too_deep_index_json_is_an_error() {
        let deep = "[".repeat(100_000);
        let closed = format!("{}{}", "[".repeat(200), "]".repeat(200));
        for json in [
            deep.as_bytes(),
            closed.as_bytes(),
            b"[\"\xff\"]",
            br#"["\ud800"]"#,
            br#"["\q"]"#,
            b"[1 2]",
            b"[1,]",
            b"{\"a\" 1}",
            b"[1] 2",
            b"[01]",
            b"[1e999]",
        ] {
            assert!(
                matches!(encode_json_value(json), Err(StorageError::Serialization(_))),
                "{:?}",
                &json[..json.len().min(20)]
            );
        }
        let allowed = format!("{}{}", "[".repeat(100), "]".repeat(100));
        assert!(encode_json_value(allowed.as_bytes()).is_ok());
    }

    #[test]
    fn the_simple_json_fast_path_matches_the_general_encoder() {
        for json in [
            "0",
            "42",
            "-7",
            "18446744073709551615",
            "-9223372036854775808",
            r#""""#,
            r#""abc""#,
            "\"caf\u{e9}\"",
        ] {
            let json = json.as_bytes();
            let value: serde_json::Value = serde_json::from_slice(json).unwrap();
            assert_eq!(encode_simple_json(json), Some(by_value(&value)), "{json:?}");
        }
        for json in ["1.5", r#""a\nb""#, "true", "null", "[1]", "-0"] {
            let json = json.as_bytes();
            assert_eq!(encode_simple_json(json), None, "{json:?}");
        }
    }

    #[derive(serde::Serialize, serde::Deserialize)]
    struct JsonField(serde_json::Value);

    impl Indexed for JsonField {
        fn indexes() -> &'static [IndexDef] {
            &[]
        }

        fn index_values(&self) -> Vec<(&'static str, Vec<u8>)> {
            vec![("value", serde_json::to_vec(&self.0).unwrap())]
        }
    }

    #[test]
    fn consumed_scalar_buffers_preserve_every_existing_index_encoding_byte() {
        for value in [
            serde_json::json!(null),
            serde_json::json!(true),
            serde_json::json!(false),
            serde_json::json!(0),
            serde_json::json!(u64::MAX),
            serde_json::json!(i64::MIN),
            serde_json::json!(-7),
            serde_json::json!(0.1),
            serde_json::json!(-0.0),
            serde_json::json!(""),
            serde_json::json!("plain"),
            serde_json::json!("caf\u{e9}"),
            serde_json::json!("nul\0byte"),
            serde_json::json!("escaped\nquote\"slash\\"),
            serde_json::json!([1, "nested", null]),
            serde_json::json!({"k": [1.5, true]}),
            serde_json::json!("x".repeat(4096)),
        ] {
            let json = serde_json::to_vec(&value).unwrap();
            let mut compact = Vec::with_capacity(json.len() + 1);
            compact.extend_from_slice(&json);
            assert_eq!(
                encode_owned_json_value(compact).unwrap(),
                encode_json_value(&json).unwrap()
            );
            let actual = index_values_of(&JsonField(value)).unwrap();
            assert_eq!(actual.len(), 1);
            assert_eq!(actual[0].0, "value");
            assert_eq!(actual[0].1.ordered, encode_json_value(&json).unwrap());
            assert_eq!(actual[0].1.json.as_ref(), json);
        }
        for scalar in [0.1f32, 1.5, f32::MIN, f32::MAX] {
            let json = serde_json::to_vec(&scalar).unwrap();
            let actual =
                index_values_of(&JsonField(serde_json::from_slice(&json).unwrap())).unwrap();
            assert_eq!(actual.len(), 1);
            assert_eq!(actual[0].0, "value");
            assert_eq!(actual[0].1.ordered, encode_json_value(&json).unwrap());
            assert_eq!(actual[0].1.json.as_ref(), json);
        }
    }

    #[test]
    fn consumed_scalar_buffers_preserve_malformed_input_behavior() {
        for json in [
            b"".as_slice(),
            b"garbage",
            b"\"",
            b"\"unterminated",
            b"-",
            b"[1",
            b"{",
            b"\"a\\x\"",
            b"\"a\"b\"",
            b"\"raw\0x\"",
            b"\"raw\nx\"",
            b"\"\xff\"",
            b"00",
            b"01",
            b"-0",
            b"1e2",
        ] {
            let borrowed = std::panic::catch_unwind(|| encode_json_value(json))
                .ok()
                .map(|result| result.map_err(|error| error.to_string()));
            for capacity in [json.len(), json.len() + 1] {
                let mut scratch = Vec::with_capacity(capacity);
                scratch.extend_from_slice(json);
                let owned = std::panic::catch_unwind(|| encode_owned_json_value(scratch))
                    .ok()
                    .map(|result| result.map_err(|error| error.to_string()));
                assert_eq!(owned, borrowed, "input: {json:?}, capacity: {capacity}");
            }
        }
    }

    #[test]
    fn scalar_index_values_do_not_retain_oversized_serializer_scratch_buffers() {
        for value in [
            serde_json::json!(0),
            serde_json::json!(u64::MAX),
            serde_json::json!(i64::MIN),
            serde_json::json!("small"),
        ] {
            let serialized = serde_json::to_vec(&value).unwrap();
            let mut scratch = Vec::with_capacity(1024 * 1024);
            scratch.extend_from_slice(&serialized);
            let expected = encode_json_value(&scratch).unwrap();
            let encoded = encode_owned_json_value(scratch).unwrap();
            assert_eq!(encoded, expected);
            assert_eq!(
                encoded.capacity(),
                encoded.len(),
                "an index key must not retain serializer scratch capacity"
            );
        }
    }

    #[test]
    fn v1_export_preserves_distinct_json_for_equal_ordered_keys() {
        let index = CollectionIndex::new("signed zero");
        let mut records = Vec::new();
        for (pk, number) in [(b"a", -0.0), (b"b", 0.0)] {
            records.push((
                Pk::from_static(pk),
                index_values_of(&JsonField(serde_json::json!(number))).unwrap(),
            ));
        }
        index.install(
            &[IndexDef {
                field: "value",
                unique: false,
            }],
            records,
        );
        let values = index.read(|fields| fields.export()).unwrap();
        assert_eq!(values["value"][b"-0.0".as_slice()], [b"a".to_vec()]);
        assert_eq!(values["value"][b"0.0".as_slice()], [b"b".to_vec()]);
        assert_eq!(
            index
                .read(|fields| fields.lookup("value", &key(0.0)))
                .unwrap()
                .len(),
            2
        );
    }

    #[test]
    fn an_empty_reload_after_prior_data_clears_postings_records_and_range_results() {
        let index = CollectionIndex::new("reload");
        let defs = [IndexDef {
            field: "f",
            unique: true,
        }];
        let value = key(7u64);
        index.install(
            &defs,
            vec![(
                Pk::from_static(b"pk"),
                vec![(
                    "f",
                    IndexValue {
                        ordered: value.clone(),
                        json: Box::new(*b"7"),
                    },
                )],
            )],
        );
        assert_eq!(
            index.read(|fields| fields.lookup("f", &value)).unwrap(),
            vec![b"pk".to_vec()]
        );
        assert_eq!(
            index
                .read(|fields| fields.range("f", Bound::Unbounded, Bound::Unbounded))
                .unwrap()
                .len(),
            1
        );
        // The next acknowledged canonical scan has no rows. This is a reload, never a
        // pristine install merely because that scan is empty.
        index.install(&defs, Vec::new());
        assert_eq!(index.read(|fields| fields.record_count()), Some(0));
        assert_eq!(index.read(|fields| fields.counts()), Some((0, 0, 0)));
        assert!(index
            .read(|fields| fields.lookup("f", &value))
            .unwrap()
            .is_empty());
        assert!(index
            .read(|fields| fields.range("f", Bound::Unbounded, Bound::Unbounded))
            .unwrap()
            .is_empty());
    }

    #[test]
    fn a_pristine_empty_install_cannot_resurrect_quarantined_metadata() {
        let index = CollectionIndex::new("quarantined");
        index.quarantine(&StorageError::Internal("unsettled".into()));
        index.install(
            &[IndexDef {
                field: "f",
                unique: true,
            }],
            Vec::new(),
        );
        assert!(!index.is_loaded());
        assert!(matches!(
            index.check_healthy(),
            Err(StorageError::Internal(_))
        ));
    }

    #[test]
    fn json_and_query_values_encode_alike() {
        assert_eq!(encode_json_value(b"30").unwrap(), key(30u32));
        assert_eq!(encode_json_value(b"\"x\"").unwrap(), key("x"));
        assert_eq!(
            encode_json_value(&serde_json::to_vec(&1.5f32).unwrap()).unwrap(),
            key(1.5f64)
        );
    }

    /// One order over every number: integers of any width and floats, compared by value.
    #[test]
    fn numbers_of_every_type_encode_in_one_numeric_order() {
        let ascending = [
            key(f64::MIN),
            key(i128::MIN),
            key(i128::MIN + 1),
            key(-(1i128 << 100) - 1), // differs from the next only past 64 bits
            key(-(1i128 << 100)),
            key(i64::MIN),
            key(i64::MIN + 1),
            key(-10),
            key(-3.5),
            key(-1),
            key(-f64::MIN_POSITIVE),
            key(-5e-324),
            key(0),
            key(5e-324),
            key(f64::MIN_POSITIVE),
            key(0.5),
            key(1),
            key(1.5),
            key(9),
            key(10),
            key((1u64 << 53) - 1),
            key(1u64 << 53),
            key((1u64 << 53) + 1), // not an f64
            key(u64::MAX),
            key(1u128 << 64),
            key((1u128 << 64) + 1),
            key(1u128 << 100),
            key((1u128 << 100) + 1),
            key(u128::MAX),
            key(f64::MAX),
        ];
        for (i, pair) in ascending.windows(2).enumerate() {
            assert!(pair[0] < pair[1], "position {i}");
        }
        for (int, float) in [(0, 0.0), (0, -0.0), (10, 10.0), (-7, -7.0)] {
            assert_eq!(key(int), key(float));
        }
        assert_eq!(key(1u128 << 100), key((1u128 << 100) as f64));
        assert_eq!(key(f64::NAN), key(()), "JSON writes both as null");
        for n in [0, 1, u64::MAX.into(), (1 << 64) + 1, 1 << 100, u128::MAX] {
            let mut out = Vec::new();
            write_number(false, n, 0, &mut out);
            assert_eq!(out.len(), number_len(n));
        }
    }

    /// A small collection does not pay for shards it never uses.
    #[test]
    fn a_first_insert_allocates_only_the_shards_it_writes() {
        let index = CollectionIndex::new("lazy");
        assert_eq!(index.keys.iter().count() + index.values.iter().count(), 0);
        let defs = [IndexDef {
            field: "f",
            unique: false,
        }];
        let value = IndexValue {
            ordered: key(7u64),
            json: Box::new(*b"7"),
        };
        index.install(&defs, vec![(Pk::from_static(b"pk"), vec![("f", value)])]);
        assert_eq!(index.keys.iter().count(), 1);
        assert_eq!(index.values.iter().count(), 1);
        assert!(index
            .read(|fields| fields.lookup("f", &key(8u64)))
            .unwrap()
            .is_empty());
        assert_eq!(index.values.iter().count(), 1, "a lookup allocates none");
    }

    /// First writers queued behind an adoption go on once it is done. Adopting again, each
    /// would wait for the acknowledgement of the one before it.
    #[tokio::test]
    async fn a_writer_queued_behind_an_adoption_does_not_drain_again() {
        let storage = InputReadCounter::default();
        let index = CollectionIndex::new("queued");
        let spec = IndexSpec {
            defs: &[],
            values_of: |_| Ok(Vec::new()),
        };
        let adopting = index.write.lock().await;
        let mut queued = Box::pin(adopt(&storage, &index, CollectionId(1), spec, async {
            panic!("marked twice")
        }));
        assert!(futures::poll!(&mut queued).is_pending());
        index.set_marked();
        index.in_flight.fetch_add(1, Ordering::SeqCst); // the first writer's, unacknowledged
        drop(adopting);
        assert!(matches!(
            futures::poll!(&mut queued),
            std::task::Poll::Ready(Ok(()))
        ));
    }

    #[test]
    fn a_refusal_is_definite_only_if_it_is_about_the_whole_write() {
        for refusal in [
            StorageError::Validation("too large".into()),
            StorageError::WriteBackpressure("full".into()),
            StorageError::WriteAbandoned("stopped".into()),
        ] {
            assert!(definitely_refused(&refusal, true));
            assert!(!definitely_refused(&refusal, false));
        }
        let unknown = StorageError::Internal("unknown".into());
        assert!(!definitely_refused(&unknown, true));
    }

    #[test]
    fn nonexact_f32_json_and_query_values_encode_alike() {
        for value in [0.1f32, -0.1f32, f32::MIN_POSITIVE, f32::MAX] {
            assert_eq!(
                encode_json_value(&serde_json::to_vec(&value).unwrap()).unwrap(),
                key(value),
                "{value}"
            );
        }
        assert_eq!(
            encode_json_value(&serde_json::to_vec(&vec![0.1f32]).unwrap()).unwrap(),
            key(vec![0.1f32])
        );
    }

    #[test]
    fn ranges_respect_bounds_and_never_panic_when_inverted() {
        let index = CollectionIndex::new("c");
        index.install(
            &[IndexDef {
                field: "f",
                unique: false,
            }],
            (0u8..5)
                .map(|v| {
                    (
                        Pk::from(vec![v]),
                        vec![(
                            "f",
                            IndexValue {
                                ordered: vec![v],
                                json: Box::new([b'0' + v]),
                            },
                        )],
                    )
                })
                .collect(),
        );
        let range = |lo, hi| index.read(|fields| fields.range("f", lo, hi)).unwrap();
        assert_eq!(
            range(Bound::Unbounded, Bound::Unbounded),
            (0u8..5).map(|v| vec![v]).collect::<Vec<_>>(),
            "merged across shards in value order"
        );
        assert_eq!(
            range(Bound::Included(&[1][..]), Bound::Excluded(&[3][..])).len(),
            2
        );
        assert_eq!(
            range(Bound::Included(&[1][..]), Bound::Included(&[3][..])).len(),
            3
        );
        assert!(range(Bound::Included(&[3][..]), Bound::Included(&[1][..])).is_empty());
        assert!(range(Bound::Included(&[3][..]), Bound::Excluded(&[3][..])).is_empty());
        assert_eq!(
            range(Bound::Included(&[3][..]), Bound::Included(&[3][..])).len(),
            1
        );
    }
}
