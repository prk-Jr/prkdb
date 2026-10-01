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
//! locks of the keys and unique values it touches (32 shards each per collection), it
//! works out which keys hold a record (in-flight writes first, then the indexes), checks
//! the unique fields of the records it is about to store against the indexes **and the
//! unique values in-flight writes claim** (spec §8: fail before mutation), and records its
//! own claims and its keys' pending bytes. A unique value's entries and claims live in one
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
//! queries. A write that fails after it was registered may or may not be in the log: its
//! claims are released and the collection's indexes are dropped, to be rebuilt from
//! storage once no write is in flight. A read-modify-write (`update`, `update_where`,
//! `delete_where`) holds the collection's async `write` mutex from its read until its
//! write is registered ([`Exclusive`]), and reads the pending bytes of an in-flight write
//! to the same key before storage, which does not have them yet.
//!
//! The locks and indexes are shared by every `IndexedStorage` over one storage (keyed by
//! the storage's [`allocation_lock`](StorageAdapter::allocation_lock), as the catalog's
//! type registry is), so two wrappers over one storage enforce one unique index. An
//! adapter without an allocation lock gets indexes per `IndexedStorage`. The catalog marks
//! every collection `IndexedStorage` writes, and the name-based record API (HTTP, CLI)
//! refuses to write a marked collection ([`unindexed_write`]).
//!
//! # Atomicity on the WAL
//!
//! Every write (one record, a batch, a transaction, puts and deletes together) is one
//! `submit_batch`: one WAL frame on `WalStorageAdapter`, so a crash leaves all of it or
//! none of it. Adapters without a native `submit_batch` apply the deletes, then the puts.
//!
//! # Index value encoding
//!
//! An index key is the field's value in an order-preserving, self-delimiting encoding of
//! its JSON form (see [`encode_json_value`]): integers sort numerically whatever their
//! width or sign (so `query_by("age", &30)` finds a `u32` field, as the JSON encoding did),
//! floats numerically, strings bytewise, sequences and maps element by element. The JSON
//! text it replaced sorted `9` after `10` and `-1` after `5`, so range queries were wrong
//! across digit counts. A string's encoding without its terminator is a byte prefix of the
//! encoding of every string it prefixes, which is what `query_prefix` scans.

use crate::keys::{collection_prefix, CollectionId};
use dashmap::DashMap;
use parking_lot::{Mutex, MutexGuard, RwLock};
use prkdb_types::error::StorageError;
use prkdb_types::index::{IndexDef, Indexed};
use prkdb_types::storage::{StorageAdapter, WriteOp};
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::hash::BuildHasher;
use std::ops::Bound;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, PoisonError, Weak};

// ---------------------------------------------------------------------------
// Value encoding
// ---------------------------------------------------------------------------

const TAG_NULL: u8 = 0x10;
const TAG_FALSE: u8 = 0x20;
const TAG_TRUE: u8 = 0x21;
const TAG_NEG_INT: u8 = 0x30;
const TAG_INT: u8 = 0x31;
const TAG_FLOAT: u8 = 0x40;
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
    let value: serde_json::Value = serde_json::from_slice(json)
        .map_err(|e| StorageError::Serialization(format!("index value is not JSON: {e}")))?;
    Ok(encode_value(&value))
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
            let text = std::str::from_utf8(json).ok()?;
            let mut out = Vec::with_capacity(9);
            if let Ok(u) = text.parse::<u64>() {
                out.push(TAG_INT);
                out.extend_from_slice(&u.to_be_bytes());
            } else {
                let i = text.parse::<i64>().ok().filter(|i| *i < 0)?;
                out.push(TAG_NEG_INT);
                out.extend_from_slice(&((i as u64) ^ (1 << 63)).to_be_bytes());
            }
            Some(out)
        }
        _ => None,
    }
}

/// The index key of a query value: the same encoding as [`encode_json_value`].
pub(crate) fn encode_query_value<V: Serialize + ?Sized>(
    value: &V,
) -> Result<Vec<u8>, StorageError> {
    let value = serde_json::to_value(value).map_err(|e| {
        StorageError::Serialization(format!("Failed to serialize query value: {e}"))
    })?;
    Ok(encode_value(&value))
}

/// The bytes every encoded string starting with `prefix` starts with.
pub(crate) fn encode_string_prefix(prefix: &str) -> Vec<u8> {
    let mut out = vec![TAG_STR];
    write_str_body(prefix.as_bytes(), &mut out);
    out
}

fn encode_value(value: &serde_json::Value) -> Vec<u8> {
    let mut out = Vec::with_capacity(16);
    write_value(value, &mut out);
    out
}

fn write_value(value: &serde_json::Value, out: &mut Vec<u8>) {
    use serde_json::Value;
    match value {
        Value::Null => out.push(TAG_NULL),
        Value::Bool(b) => out.push(if *b { TAG_TRUE } else { TAG_FALSE }),
        Value::Number(n) => {
            if let Some(u) = n.as_u64() {
                out.push(TAG_INT);
                out.extend_from_slice(&u.to_be_bytes());
            } else if let Some(i) = n.as_i64() {
                // Negative (non-negative values took the branch above): flipping the sign
                // bit makes the two's-complement bytes sort numerically.
                out.push(TAG_NEG_INT);
                out.extend_from_slice(&((i as u64) ^ (1 << 63)).to_be_bytes());
            } else {
                out.push(TAG_FLOAT);
                out.extend_from_slice(&float_key(n.as_f64().unwrap_or(f64::NAN)));
            }
        }
        Value::String(s) => {
            out.push(TAG_STR);
            write_str_body(s.as_bytes(), out);
            out.extend_from_slice(&[0x00, 0x01]);
        }
        Value::Array(items) => {
            out.push(TAG_SEQ);
            for item in items {
                write_value(item, out);
            }
            out.push(END);
        }
        Value::Object(map) => {
            out.push(TAG_MAP);
            for (key, item) in map {
                out.push(ENTRY);
                write_str_body(key.as_bytes(), out);
                out.extend_from_slice(&[0x00, 0x01]);
                write_value(item, out);
            }
            out.push(END);
        }
    }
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

/// IEEE-754 bits rearranged so the bytes sort numerically; `-0.0` is `0.0`.
fn float_key(f: f64) -> [u8; 8] {
    let f = if f == 0.0 { 0.0 } else { f };
    let bits = f.to_bits();
    let key = if bits >> 63 == 1 {
        !bits
    } else {
        bits ^ (1 << 63)
    };
    key.to_be_bytes()
}

// ---------------------------------------------------------------------------
// Index values, deltas, unique checks
// ---------------------------------------------------------------------------

/// `(field, encoded value)` for every indexed field of one record.
pub(crate) type IndexValues = Vec<(&'static str, Vec<u8>)>;

/// The encoded index values of `record`.
pub(crate) fn index_values_of<T: Indexed>(record: &T) -> Result<IndexValues, StorageError> {
    record
        .index_values()
        .into_iter()
        .map(|(field, json)| Ok((field, encode_json_value(&json)?)))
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

/// value -> primary keys, both in byte order.
type Postings = BTreeMap<Vec<u8>, BTreeSet<Vec<u8>>>;

/// Shards per collection, for keys and for index values each. Writes to different keys and
/// values take different locks, so concurrent writers to one collection do not queue on a
/// single lock (they did, and it capped Fast-mode throughput well below the WAL's).
const SHARDS: usize = 32;

/// The keys of one shard: in-flight writes, and each indexed key's current values with
/// the sequence number of the write that set them.
#[derive(Debug, Default)]
struct KeyShard {
    pending: HashMap<Vec<u8>, Pending>,
    /// pk -> (write sequence, values; `None` = deleted, kept only while a write to the key
    /// is in flight so an older write acknowledged later cannot resurrect it).
    records: HashMap<Vec<u8>, (u64, Option<IndexValues>)>,
}

impl KeyShard {
    fn exists(&self, pk: &[u8], indexed: bool) -> Option<bool> {
        match self.pending.get(pk) {
            Some(pending) => Some(pending.data.is_some()),
            None if indexed => Some(matches!(self.records.get(pk), Some((_, Some(_))))),
            None => None,
        }
    }
}

/// The index values of one shard: field -> value -> primary keys, and the unique values
/// claimed by in-flight writes (value -> the claiming keys, one per write).
#[derive(Debug, Default)]
struct ValueShard {
    postings: HashMap<&'static str, Postings>,
    claims: HashMap<&'static str, HashMap<Vec<u8>, Vec<Vec<u8>>>>,
}

impl ValueShard {
    fn add(&mut self, field: &'static str, value: &[u8], pk: &[u8]) {
        self.postings
            .entry(field)
            .or_default()
            .entry(value.to_vec())
            .or_default()
            .insert(pk.to_vec());
    }

    fn remove(&mut self, field: &str, value: &[u8], pk: &[u8]) {
        if let Some(postings) = self.postings.get_mut(field) {
            if let Some(pks) = postings.get_mut(value) {
                pks.remove(pk);
                if pks.is_empty() {
                    postings.remove(value);
                }
            }
        }
    }

    fn claim(&mut self, field: &'static str, value: &[u8], pk: &[u8]) {
        self.claims
            .entry(field)
            .or_default()
            .entry(value.to_vec())
            .or_default()
            .push(pk.to_vec());
    }

    fn release(&mut self, field: &str, value: &[u8], pk: &[u8]) {
        let Some(values) = self.claims.get_mut(field) else {
            return;
        };
        if let Some(holders) = values.get_mut(value) {
            if let Some(i) = holders.iter().position(|h| h == pk) {
                holders.swap_remove(i);
            }
            if holders.is_empty() {
                values.remove(value);
            }
        }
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
        let other = |h: &Vec<u8>| h.as_slice() != pk && !rewritten(h);
        self.postings
            .get(field)
            .and_then(|postings| postings.get(value))
            .is_some_and(|pks| pks.iter().any(other))
            || self
                .claims
                .get(field)
                .and_then(|values| values.get(value))
                .is_some_and(|pks| pks.iter().any(other))
    }
}

/// The in-flight (registered, not yet acknowledged) writes to one key.
#[derive(Debug)]
struct Pending {
    /// The latest of them: its sequence number, the bytes it stores (`None`: delete), and
    /// whether it has been submitted to storage yet.
    seq: u64,
    data: Option<Arc<Vec<u8>>>,
    submitted: Arc<Submitted>,
    count: usize,
}

/// Set once a registered write has been submitted to storage (its log position fixed).
/// A later write to the same key waits for it before submitting, so writes to one key
/// reach the log in the order their index updates are sequenced.
#[derive(Debug, Default)]
pub(crate) struct Submitted {
    done: std::sync::atomic::AtomicBool,
    notify: tokio::sync::Notify,
}

impl Submitted {
    fn set(&self) {
        self.done.store(true, Ordering::Release);
        self.notify.notify_waiters();
    }

    async fn wait(&self) {
        loop {
            // Created before the check: `notify_waiters` wakes it even if not yet polled.
            let notified = self.notify.notified();
            if self.done.load(Ordering::Acquire) {
                return;
            }
            notified.await;
        }
    }
}

/// Marks a write submitted when dropped, on every path (success, error, cancellation).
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
}

/// One collection's indexes and in-flight writes.
///
/// A write's unique check and registration happen atomically under `meta` (shared) and the
/// locks of the key and value shards it touches, taken in a fixed order (meta, key shards,
/// value shards; collections by id). Applying an acknowledged write takes its key's shard,
/// then the value shards it changes, one at a time. `write` (an async mutex) is taken only
/// to load the indexes, by the name-based record API, and by a read-modify-write for the
/// time between its read and its registration ([`Exclusive`]).
#[derive(Debug)]
pub(crate) struct CollectionIndex {
    pub(crate) name: String,
    write: Arc<tokio::sync::Mutex<()>>,
    meta: RwLock<Meta>,
    keys: Box<[Mutex<KeyShard>]>,
    values: Box<[Mutex<ValueShard>]>,
    hasher: std::collections::hash_map::RandomState,
    /// The collection's `#[index(unique)]` fields, set by the first load. A unique value's
    /// entries and claims live in the shard of `(field, value)`, so one lock covers its
    /// check and claim; a non-unique value's entries are spread by key, so a value many
    /// records share is not one hot lock.
    unique: OnceLock<Box<[&'static str]>>,
    next_seq: AtomicU64,
    in_flight: AtomicUsize,
    /// Signalled when a write finishes while a rebuild waits for the last one.
    drained: tokio::sync::Notify,
    /// Rebuilds waiting in [`Self::drain`].
    draining: AtomicUsize,
}

/// Read access to a collection's field indexes ([`CollectionIndex::read`]).
pub(crate) struct FieldIndexes<'a>(&'a CollectionIndex);

impl FieldIndexes<'_> {
    /// Primary keys whose `field` is `value`, in key order.
    pub(crate) fn lookup(&self, field: &str, value: &[u8]) -> Vec<Vec<u8>> {
        let pick = |shard: &ValueShard| -> Vec<Vec<u8>> {
            shard
                .postings
                .get(field)
                .and_then(|postings| postings.get(value))
                .map(|pks| pks.iter().cloned().collect())
                .unwrap_or_default()
        };
        if self.0.is_unique(field) {
            return pick(&self.0.values[self.0.value_shard(field, value)].lock());
        }
        // A non-unique value's keys are spread over every shard.
        let mut pks: Vec<Vec<u8>> = self
            .0
            .values
            .iter()
            .flat_map(|shard| pick(&shard.lock()))
            .collect();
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
        self.merged(field, |postings| {
            postings
                .range::<[u8], _>((lo, hi))
                .map(|(v, pks)| (v.clone(), pks.iter().cloned().collect()))
                .collect()
        })
    }

    /// Primary keys whose `field`'s encoded value starts with `prefix`, in value order.
    pub(crate) fn prefix(&self, field: &str, prefix: &[u8]) -> Vec<Vec<u8>> {
        self.merged(field, |postings| {
            postings
                .range::<[u8], _>((Bound::Included(prefix), Bound::Unbounded))
                .take_while(|(value, _)| value.starts_with(prefix))
                .map(|(v, pks)| (v.clone(), pks.iter().cloned().collect()))
                .collect()
        })
    }

    /// `pick`'s entries from every value shard, merged in value order, then key order.
    fn merged(
        &self,
        field: &str,
        pick: impl Fn(&Postings) -> Vec<(Vec<u8>, Vec<Vec<u8>>)>,
    ) -> Vec<Vec<u8>> {
        let mut entries: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        for shard in self.0.values.iter() {
            if let Some(postings) = shard.lock().postings.get(field) {
                for (value, pks) in pick(postings) {
                    entries.extend(pks.into_iter().map(|pk| (value.clone(), pk)));
                }
            }
        }
        entries.sort_unstable();
        entries.into_iter().map(|(_, pk)| pk).collect()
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
                fields.insert(*field);
                values.extend(postings.keys().map(|v| (*field, v.clone())));
                entries += postings.values().map(BTreeSet::len).sum::<usize>();
            }
        }
        (fields.len(), values.len(), entries)
    }

    /// A copy in the saved-index-file shape.
    pub(crate) fn export(&self) -> BTreeMap<String, BTreeMap<Vec<u8>, Vec<Vec<u8>>>> {
        let mut out: BTreeMap<String, BTreeMap<Vec<u8>, Vec<Vec<u8>>>> = BTreeMap::new();
        for shard in self.0.values.iter() {
            for (field, postings) in &shard.lock().postings {
                let into = out.entry(field.to_string()).or_default();
                for (value, pks) in postings {
                    let all = into.entry(value.clone()).or_default();
                    all.extend(pks.iter().cloned());
                    all.sort_unstable();
                }
            }
        }
        out
    }
}

impl CollectionIndex {
    fn new(name: &str) -> Self {
        Self {
            name: name.to_owned(),
            write: Arc::new(tokio::sync::Mutex::new(())),
            meta: RwLock::new(Meta::default()),
            keys: (0..SHARDS).map(|_| Mutex::default()).collect(),
            values: (0..SHARDS).map(|_| Mutex::default()).collect(),
            hasher: Default::default(),
            unique: OnceLock::new(),
            next_seq: AtomicU64::new(0),
            in_flight: AtomicUsize::new(0),
            drained: tokio::sync::Notify::new(),
            draining: AtomicUsize::new(0),
        }
    }

    fn key_shard(&self, pk: &[u8]) -> usize {
        (self.hasher.hash_one(pk) as usize) % SHARDS
    }

    /// The shard of a unique value: its entry and its claims.
    fn value_shard(&self, field: &str, value: &[u8]) -> usize {
        (self.hasher.hash_one((field, value)) as usize) % SHARDS
    }

    fn is_unique(&self, field: &str) -> bool {
        self.unique
            .get()
            .is_some_and(|unique| unique.contains(&field))
    }

    /// The shard of `pk`'s entry for `value` in `field`.
    fn entry_shard(&self, field: &str, value: &[u8], pk: &[u8]) -> usize {
        if self.is_unique(field) {
            self.value_shard(field, value)
        } else {
            (self.hasher.hash_one((field, value, pk)) as usize) % SHARDS
        }
    }

    /// Runs `f` over the field indexes (empty until loaded). They show every acknowledged
    /// write, and no write before its acknowledgement.
    pub(crate) fn read<R>(&self, f: impl FnOnce(&FieldIndexes<'_>) -> R) -> R {
        f(&FieldIndexes(self))
    }

    pub(crate) fn is_loaded(&self) -> bool {
        self.meta.read().loaded
    }

    /// The bytes the latest in-flight write to `pk` stores: `Some(None)` for a delete,
    /// `None` if no write to `pk` is in flight. A read-modify-write reads this before
    /// storage, which does not have the write yet.
    pub(crate) fn pending_record(&self, pk: &[u8]) -> Option<Option<Vec<u8>>> {
        self.keys[self.key_shard(pk)]
            .lock()
            .pending
            .get(pk)
            .map(|p| p.data.as_ref().map(|d| d.to_vec()))
    }

    /// Every key with a write in flight and the bytes its latest one stores.
    pub(crate) fn pending_records(&self) -> Vec<(Vec<u8>, Option<Vec<u8>>)> {
        let mut out = Vec::new();
        for shard in self.keys.iter() {
            out.extend(
                shard
                    .lock()
                    .pending
                    .iter()
                    .map(|(pk, p)| (pk.clone(), p.data.as_ref().map(|d| d.to_vec()))),
            );
        }
        out
    }

    /// Waits until no write to this collection is in flight.
    async fn drain(&self) {
        self.draining.fetch_add(1, Ordering::SeqCst);
        loop {
            let notified = self.drained.notified();
            if self.in_flight.load(Ordering::SeqCst) == 0 {
                break;
            }
            notified.await;
        }
        self.draining.fetch_sub(1, Ordering::SeqCst);
    }

    /// Replaces the indexes with `records` (a rebuild); no write is in flight.
    fn install(&self, defs: &[IndexDef], records: Vec<(Vec<u8>, IndexValues)>) {
        let _ = self
            .unique
            .set(defs.iter().filter(|d| d.unique).map(|d| d.field).collect());
        let mut keys: Vec<KeyShard> = (0..SHARDS).map(|_| KeyShard::default()).collect();
        let mut values: Vec<ValueShard> = (0..SHARDS).map(|_| ValueShard::default()).collect();
        for (pk, record) in records {
            for (field, value) in &record {
                values[self.entry_shard(field, value, &pk)].add(field, value, &pk);
            }
            keys[self.key_shard(&pk)]
                .records
                .insert(pk, (0, Some(record)));
        }
        let mut meta = self.meta.write();
        for (shard, fresh) in self.keys.iter().zip(keys) {
            *shard.lock() = fresh;
        }
        for (shard, fresh) in self.values.iter().zip(values) {
            *shard.lock() = fresh;
        }
        meta.loaded = true;
    }

    /// Drops the indexes after a failed write (its frame may or may not be in the log);
    /// they are rebuilt from storage once no write is in flight. In-flight writes' claims
    /// and pending bytes stay.
    fn unload(&self) {
        let mut meta = self.meta.write();
        meta.loaded = false;
        for shard in self.keys.iter() {
            shard.lock().records.clear();
        }
        for shard in self.values.iter() {
            shard.lock().postings.clear();
        }
    }

    /// Ends write `seq`: on success its values become visible in the indexes, its claims
    /// turning into index entries in the same step; on failure the indexes are dropped.
    /// Either way its claims are released and its keys' pending entries end.
    fn finish(&self, seq: u64, defs: &[IndexDef], writes: &mut [PendingWrite], acked: bool) {
        if !acked {
            self.unload();
        }
        let unique = |field: &str| defs.iter().any(|d| d.unique && d.field == field);
        for write in writes.iter_mut() {
            let next = write.next.as_mut().map(|n| std::mem::take(&mut n.values));
            let mut keys = self.keys[self.key_shard(&write.pk)].lock();
            if acked {
                self.apply(&mut keys, &write.pk, seq, next.as_deref(), &unique);
                if let Some(entry) = keys.records.get_mut(&write.pk) {
                    if entry.0 == seq {
                        entry.1 = next;
                    }
                }
            } else {
                for (field, value) in next.iter().flatten().filter(|(f, _)| unique(f)) {
                    self.values[self.value_shard(field, value)]
                        .lock()
                        .release(field, value, &write.pk);
                }
            }
            if let Some(pending) = keys.pending.get_mut(&write.pk) {
                pending.count -= 1;
                if pending.count == 0 {
                    keys.pending.remove(&write.pk);
                    if matches!(keys.records.get(&write.pk), Some((_, None))) {
                        keys.records.remove(&write.pk);
                    }
                }
            }
        }
        if self.in_flight.fetch_sub(1, Ordering::SeqCst) == 1
            && self.draining.load(Ordering::SeqCst) > 0
        {
            self.drained.notify_waiters();
        }
    }

    /// Moves `pk`'s index entries to `next` as of write `seq` (unless a later write to it
    /// was applied already: acknowledgements can be processed out of order) and releases
    /// its unique claims, each in the value shard's lock that adds its entry. Records `seq`
    /// for `pk`; the caller stores the values.
    fn apply(
        &self,
        keys: &mut KeyShard,
        pk: &[u8],
        seq: u64,
        next: Option<&[(&'static str, Vec<u8>)]>,
        unique: &impl Fn(&str) -> bool,
    ) {
        let next = next.unwrap_or_default();
        let prior = match keys.records.get_mut(pk) {
            Some((applied, _)) if *applied > seq => {
                // Superseded: only the claims go.
                for (field, value) in next.iter().filter(|(f, _)| unique(f)) {
                    self.values[self.value_shard(field, value)]
                        .lock()
                        .release(field, value, pk);
                }
                return;
            }
            Some((applied, values)) => {
                *applied = seq;
                values.take().unwrap_or_default()
            }
            None => {
                keys.records.insert(pk.to_vec(), (seq, None));
                Vec::new()
            }
        };
        for (field, value) in prior.iter().filter(|e| !next.contains(e)) {
            self.values[self.entry_shard(field, value, pk)]
                .lock()
                .remove(field, value, pk);
        }
        for entry @ (field, value) in next {
            let added = !prior.contains(entry);
            let is_unique = unique(field);
            if added || is_unique {
                // A unique value's entry and claim share a shard: one lock moves it.
                let mut shard = self.values[self.entry_shard(field, value, pk)].lock();
                if added {
                    shard.add(field, value, pk);
                }
                if is_unique {
                    shard.release(field, value, pk);
                }
            }
        }
    }
}

/// A read-modify-write's hold on one collection, from before its read until its write is
/// registered: no other write registers meanwhile (they wait for `write`), so what it read
/// (storage overlaid with the in-flight writes) is what its write replaces. Writes already
/// in flight are not waited for: they are ordered before it, and their pending bytes are
/// what it reads. [`commit`] releases it as soon as the write is registered, before the
/// write is submitted.
pub(crate) struct Exclusive {
    index: Arc<CollectionIndex>,
    coll: CollectionId,
    _guard: tokio::sync::OwnedMutexGuard<()>,
}

impl Exclusive {
    /// The held collection's indexes.
    pub(crate) fn index(&self) -> &CollectionIndex {
        &self.index
    }
}

impl Drop for Exclusive {
    fn drop(&mut self) {
        self.index.meta.write().exclusive = false;
    }
}

/// Takes collection `coll` for a read-modify-write (see [`Exclusive`]), its indexes loaded.
pub(crate) async fn exclusive<S: StorageAdapter + ?Sized>(
    storage: &S,
    registry: &IndexRegistry,
    coll: CollectionId,
    name: &str,
    spec: IndexSpec,
) -> Result<Exclusive, StorageError> {
    let index = registry.collection(coll, name);
    let guard = index.write.clone().lock_owned().await;
    load_locked(storage, coll, spec, &index).await?;
    // Under `meta` for writing: registrations in progress (holding it shared) finish first.
    index.meta.write().exclusive = true;
    Ok(Exclusive {
        index,
        coll,
        _guard: guard,
    })
}

/// The indexes of every collection over one storage.
#[derive(Debug, Default)]
pub(crate) struct IndexRegistry {
    collections: DashMap<CollectionId, Arc<CollectionIndex>>,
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
            .find(|e| e.value().name == name)
            .map(|e| e.value().clone())
    }
}

type Registries = std::sync::Mutex<Vec<(Weak<tokio::sync::Mutex<()>>, Arc<IndexRegistry>)>>;

/// The registry shared by every `IndexedStorage` over the storage whose allocation lock is
/// `lock` (a fresh one when the storage has none). Entries for dropped storages are
/// pruned, so a reopened storage starts empty and rebuilds.
pub(crate) fn registry_for(lock: Option<Arc<tokio::sync::Mutex<()>>>) -> Arc<IndexRegistry> {
    static REGISTRIES: OnceLock<Registries> = OnceLock::new();
    let Some(lock) = lock else {
        return Arc::new(IndexRegistry::default());
    };
    let mut all = REGISTRIES
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    all.retain(|(owner, _)| owner.strong_count() > 0);
    if let Some((_, registry)) = all
        .iter()
        .find(|(owner, _)| owner.upgrade().is_some_and(|l| Arc::ptr_eq(&l, &lock)))
    {
        return registry.clone();
    }
    let registry = Arc::new(IndexRegistry::default());
    all.push((Arc::downgrade(&lock), registry.clone()));
    registry
}

/// A write to collection `coll` that does not go through `IndexedStorage` (the name-based
/// record API). Under the collection's `write` mutex it runs `refuse` (which fails if the
/// catalog marks the collection as managed by `IndexedStorage`) and counts the write as in
/// flight, so an `IndexedStorage` that loads the collection's indexes afterwards rebuilds
/// them only once the write landed. It is submitted and awaited after the mutex is
/// released.
pub(crate) async fn unindexed_write<S, F>(
    storage: &S,
    registry: &IndexRegistry,
    coll: CollectionId,
    name: &str,
    ops: Vec<WriteOp>,
    refuse: F,
) -> Result<(), StorageError>
where
    S: StorageAdapter + ?Sized,
    F: std::future::Future<Output = Result<(), StorageError>>,
{
    let index = registry.collection(coll, name);
    let guard = index.write.clone().lock_owned().await;
    refuse.await?;
    index.in_flight.fetch_add(1, Ordering::SeqCst);
    drop(guard);
    let acked = match storage.submit_batch(ops).await {
        Ok(ack) => ack.await,
        Err(e) => Err(e),
    };
    index.finish(0, &[], &mut [], true);
    acked
}

// ---------------------------------------------------------------------------
// Loading and writing
// ---------------------------------------------------------------------------

/// Builds the indexes of `coll` from its stored records unless they are loaded. The
/// caller holds the collection's `write` mutex; a rebuild first waits for in-flight
/// writes, so the scan sees every write that will ever be acknowledged before it, and no
/// write registers meanwhile (an unloaded collection's writers take the mutex).
async fn load_locked<S: StorageAdapter + ?Sized>(
    storage: &S,
    coll: CollectionId,
    spec: IndexSpec,
    index: &CollectionIndex,
) -> Result<(), StorageError> {
    if index.is_loaded() {
        return Ok(());
    }
    index.drain().await;
    let mut records = Vec::new();
    let prefix = collection_prefix(&[], coll);
    // Key-only count first: an empty collection (every first use) needs no scan.
    if !spec.defs.is_empty() && storage.count_prefix(&prefix).await? > 0 {
        for (pk, bytes) in storage.scan_prefix(&prefix).await? {
            records.push((pk, spec.stored_values(&bytes)?));
        }
    }
    index.install(spec.defs, records);
    Ok(())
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
    if !index.is_loaded() {
        let _write = index.write.lock().await;
        load_locked(storage, coll, spec, &index).await?;
    }
    Ok(index)
}

/// A new record: its stored bytes and index values.
pub(crate) struct NextRecord {
    pub(crate) data: Arc<Vec<u8>>,
    pub(crate) values: IndexValues,
}

/// One key's write: a put (`Some`) or a delete (`None`).
pub(crate) struct PendingWrite {
    pub(crate) pk: Vec<u8>,
    pub(crate) next: Option<NextRecord>,
}

/// The writes to one collection.
pub(crate) struct CollectionWrites {
    pub(crate) coll: CollectionId,
    pub(crate) name: String,
    pub(crate) spec: IndexSpec,
    pub(crate) writes: Vec<PendingWrite>,
}

/// What one committed key write did.
pub(crate) struct Committed {
    pub(crate) collection: String,
    pub(crate) pk: Vec<u8>,
    /// A record was stored under `pk` before the write.
    pub(crate) existed: bool,
    /// The bytes stored, `None` for a delete.
    pub(crate) data: Option<Arc<Vec<u8>>>,
}

struct Prepared {
    index: Arc<CollectionIndex>,
    name: String,
    defs: &'static [IndexDef],
    writes: Vec<PendingWrite>,
    existed: Vec<bool>,
    seq: u64,
}

/// Locks the shards at `indices` (sorted, distinct) of `shards`, in order.
fn lock_all<'a, T>(shards: &'a [Mutex<T>], indices: &[usize]) -> Vec<(usize, MutexGuard<'a, T>)> {
    indices.iter().map(|&i| (i, shards[i].lock())).collect()
}

fn guard_for<'g, T>(guards: &'g mut [(usize, MutexGuard<'_, T>)], i: usize) -> &'g mut T {
    let at = guards
        .binary_search_by_key(&i, |(j, _)| *j)
        .expect("shard locked");
    &mut guards[at].1
}

/// The shards one group's write touches: its keys', and its unique values'.
fn shards_of(index: &CollectionIndex, group: &CollectionWrites) -> (Vec<usize>, Vec<usize>) {
    let mut keys: Vec<usize> = group
        .writes
        .iter()
        .map(|w| index.key_shard(&w.pk))
        .collect();
    keys.sort_unstable();
    keys.dedup();
    let mut values: Vec<usize> = group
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
/// values in-flight writes claim), and registers the write's claims and pending bytes.
/// Then, outside every lock, it waits only for earlier in-flight writes to the same keys
/// to be submitted, submits ([`StorageAdapter::submit_batch`]: one WAL frame) and awaits
/// the acknowledgement, so writers to one collection share WAL syncs. Index entries change
/// only once the write is acknowledged. A key written twice keeps its last write.
///
/// `held`: the read-modify-write hold the caller took on one of the collections
/// ([`exclusive`]); released once the write is registered.
pub(crate) async fn commit<S: StorageAdapter + ?Sized>(
    storage: &S,
    registry: &IndexRegistry,
    mut groups: Vec<CollectionWrites>,
    held: Option<Exclusive>,
) -> Result<Vec<Committed>, StorageError> {
    groups.sort_by_key(|g| g.coll);
    for group in &mut groups {
        if group.writes.len() > 1 {
            group.writes = last_write_per_key(std::mem::take(&mut group.writes));
        }
    }
    let indexes: Vec<Arc<CollectionIndex>> = groups
        .iter()
        .map(|g| registry.collection(g.coll, &g.name))
        .collect();
    // A collection without indexes keeps no record set: read existence from storage.
    let mut stored: Vec<Option<Vec<bool>>> = Vec::with_capacity(groups.len());
    for group in &groups {
        stored.push(if group.spec.defs.is_empty() {
            let keys = group.writes.iter().map(|w| w.pk.clone()).collect();
            Some(
                storage
                    .get_many(keys)
                    .await?
                    .into_iter()
                    .map(|v| v.is_some())
                    .collect(),
            )
        } else {
            None
        });
    }
    let shards: Vec<(Vec<usize>, Vec<usize>)> = groups
        .iter()
        .zip(&indexes)
        .map(|(g, i)| shards_of(i, g))
        .collect();

    let submitted = Arc::new(Submitted::default());
    let mut priors = Vec::new();
    let held_coll = held.as_ref().map(|h| h.coll);
    // Collections to take `write` for before the critical section: unloaded, or held by a
    // read-modify-write. Found by a failed attempt; the fast path takes no async lock.
    let mut slow: HashSet<CollectionId> = HashSet::new();
    let (existed, seqs) = loop {
        let mut guards = Vec::new();
        for (group, index) in groups.iter().zip(&indexes) {
            if Some(group.coll) == held_coll {
                // The caller holds `write`: load directly if a failed write unloaded it.
                load_locked(storage, group.coll, group.spec, index).await?;
            } else if slow.contains(&group.coll) {
                guards.push(index.write.clone().lock_owned().await);
                load_locked(storage, group.coll, group.spec, index).await?;
            }
        }
        let metas: Vec<_> = indexes.iter().map(|i| i.meta.read()).collect();
        let blocked: Vec<CollectionId> = groups
            .iter()
            .zip(&metas)
            .filter(|(g, m)| !m.loaded || (m.exclusive && Some(g.coll) != held_coll))
            .map(|(g, _)| g.coll)
            .collect();
        if !blocked.is_empty() {
            // Unloaded by a failed write, or held by a read-modify-write: wait for
            // `write` and try again.
            drop(metas);
            slow.extend(blocked);
            continue;
        }
        let mut key_guards: Vec<_> = indexes
            .iter()
            .zip(&shards)
            .map(|(i, (k, _))| lock_all(&i.keys, k))
            .collect();
        let mut value_guards: Vec<_> = indexes
            .iter()
            .zip(&shards)
            .map(|(i, (_, v))| lock_all(&i.values, v))
            .collect();
        let mut existed = Vec::with_capacity(groups.len());
        for (g, group) in groups.iter().enumerate() {
            let index = &indexes[g];
            let indexed = !group.spec.defs.is_empty();
            existed.push(
                group
                    .writes
                    .iter()
                    .enumerate()
                    .map(|(w, write)| {
                        guard_for(&mut key_guards[g], index.key_shard(&write.pk))
                            .exists(&write.pk, indexed)
                            .or_else(|| stored[g].as_ref().map(|s| s[w]))
                            .unwrap_or(false)
                    })
                    .collect::<Vec<bool>>(),
            );
            check_unique(
                index,
                &group.name,
                group.spec.defs,
                &mut value_guards[g],
                &group.writes,
            )?;
        }
        let mut seqs = Vec::with_capacity(groups.len());
        for (g, group) in groups.iter().enumerate() {
            let index = &indexes[g];
            let seq = index.next_seq.fetch_add(1, Ordering::SeqCst) + 1;
            for write in &group.writes {
                let keys = guard_for(&mut key_guards[g], index.key_shard(&write.pk));
                let data = write.next.as_ref().map(|n| n.data.clone());
                match keys.pending.get_mut(&write.pk) {
                    Some(pending) => {
                        priors.push(std::mem::replace(&mut pending.submitted, submitted.clone()));
                        pending.seq = seq;
                        pending.data = data;
                        pending.count += 1;
                    }
                    None => {
                        keys.pending.insert(
                            write.pk.clone(),
                            Pending {
                                seq,
                                data,
                                submitted: submitted.clone(),
                                count: 1,
                            },
                        );
                    }
                }
                for (field, value) in unique_values(group.spec.defs, write) {
                    guard_for(&mut value_guards[g], index.value_shard(field, value))
                        .claim(field, value, &write.pk);
                }
            }
            index.in_flight.fetch_add(1, Ordering::SeqCst);
            seqs.push(seq);
        }
        break (existed, seqs);
    };
    // Registered: a read-modify-write's hold ends here, before the write is submitted.
    drop(held);

    let mut prepared = Vec::with_capacity(groups.len());
    for (((group, index), existed), seq) in groups.into_iter().zip(indexes).zip(existed).zip(seqs) {
        prepared.push(Prepared {
            index,
            name: group.name,
            defs: group.spec.defs,
            writes: group.writes,
            existed,
            seq,
        });
    }
    let mut ops = Vec::new();
    for p in &prepared {
        for (write, existed) in p.writes.iter().zip(&p.existed) {
            // Deleting a key that holds nothing writes nothing.
            if write.next.is_none() && *existed {
                ops.push(WriteOp::Delete {
                    key: write.pk.clone(),
                });
            }
        }
    }
    for p in &prepared {
        for write in &p.writes {
            if let Some(next) = &write.next {
                ops.push(WriteOp::Put {
                    key: write.pk.clone(),
                    value: next.data.to_vec(),
                });
            }
        }
    }

    // Only an earlier write to one of the same keys must reach the log first.
    let signal = SetOnDrop(submitted);
    for prior in priors {
        prior.wait().await;
    }
    let submit = storage.submit_batch(ops).await;
    drop(signal);
    let acked = match submit {
        Ok(ack) => ack.await,
        Err(e) => Err(e),
    };
    for p in &mut prepared {
        p.index.finish(p.seq, p.defs, &mut p.writes, acked.is_ok());
    }
    acked?;

    let mut done = Vec::new();
    for p in prepared {
        for (write, existed) in p.writes.into_iter().zip(p.existed) {
            done.push(Committed {
                collection: p.name.clone(),
                pk: write.pk,
                existed,
                data: write.next.map(|n| n.data),
            });
        }
    }
    Ok(done)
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
            .map(|(field, value)| (*field, value))
    })
}

fn last_write_per_key(writes: Vec<PendingWrite>) -> Vec<PendingWrite> {
    let mut slot: HashMap<Vec<u8>, usize> = HashMap::with_capacity(writes.len());
    let mut out: Vec<PendingWrite> = Vec::with_capacity(writes.len());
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
/// a value that a record outside the write holds or that an in-flight write claims. A
/// value an in-flight write releases is still held until it is acknowledged: that write
/// may fail. `values` holds the shards of every unique value of `writes`.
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
                        .is_some_and(|other| other != write.pk)
                    {
                        return Err(violation(def.field));
                    }
                }
            }
        }
        writes.iter().map(|w| w.pk.as_slice()).collect()
    } else {
        HashSet::new()
    };
    let is_rewritten = |pk: &[u8]| rewritten.contains(pk);
    for write in writes {
        for (field, value) in unique_values(defs, write) {
            if guard_for(values, index.value_shard(field, value)).held_by_other(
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
            assert_eq!(
                encode_simple_json(json),
                Some(encode_value(&value)),
                "{json:?}"
            );
        }
        for json in ["1.5", r#""a\nb""#, "true", "null", "[1]", "-0"] {
            let json = json.as_bytes();
            assert_eq!(encode_simple_json(json), None, "{json:?}");
        }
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

    #[test]
    fn ranges_respect_bounds_and_never_panic_when_inverted() {
        let index = CollectionIndex::new("c");
        index.install(
            &[],
            (0u8..5).map(|v| (vec![v], vec![("f", vec![v])])).collect(),
        );
        let range = |lo, hi| index.read(|fields| fields.range("f", lo, hi));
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
