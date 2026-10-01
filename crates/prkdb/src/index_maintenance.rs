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
//! # The write lock covers ordering, not durability
//!
//! Every write takes the collection's write lock, makes sure its indexes are loaded, works
//! out which keys hold a record (in-flight writes first, then the indexes), checks the
//! unique fields of the records it is about to store against the indexes **and the unique
//! values in-flight writes claim** (spec §8: fail before mutation), records its own claims
//! and its keys' pending bytes, and submits the write
//! ([`StorageAdapter::submit_batch`]): one WAL frame whose place in the log is fixed when
//! the call returns. It then releases the lock and waits for the acknowledgement outside
//! it, so concurrent writers to one collection share WAL syncs (group commit). On the
//! acknowledgement the index entries move from the prior values to the new ones and the
//! claims are released; until then the write is invisible to index queries. A write that
//! fails after it was submitted may or may not be in the log: its claims are released and
//! the collection's indexes are rebuilt from storage once no write is in flight. A
//! read-modify-write (`update`, `update_where`) reads the pending bytes of an in-flight
//! write to the same key before storage, which does not have them yet.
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
use prkdb_types::error::StorageError;
use prkdb_types::index::{IndexDef, Indexed};
use prkdb_types::storage::{StorageAdapter, WriteOp};
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::ops::Bound;
use std::sync::{Arc, OnceLock, PoisonError, RwLock, Weak};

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
    let value: serde_json::Value = serde_json::from_slice(json)
        .map_err(|e| StorageError::Serialization(format!("index value is not JSON: {e}")))?;
    Ok(encode_value(&value))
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

/// The index entries a write removes (the prior record's) and adds (the new record's).
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct IndexDelta {
    pub(crate) remove: IndexValues,
    pub(crate) add: IndexValues,
}

/// The delta from `prior`'s index values to `next`'s; unchanged entries are in neither.
pub(crate) fn delta(
    prior: &[(&'static str, Vec<u8>)],
    next: &[(&'static str, Vec<u8>)],
) -> IndexDelta {
    IndexDelta {
        remove: prior
            .iter()
            .filter(|e| !next.contains(e))
            .cloned()
            .collect(),
        add: next
            .iter()
            .filter(|e| !prior.contains(e))
            .cloned()
            .collect(),
    }
}

/// Unique fields of `next` (to be stored under `pk`) whose value `lookup` finds indexed to
/// a different primary key.
pub(crate) fn unique_conflicts(
    defs: &[IndexDef],
    next: &[(&'static str, Vec<u8>)],
    pk: &[u8],
    lookup: impl Fn(&str, &[u8]) -> Vec<Vec<u8>>,
) -> Vec<&'static str> {
    defs.iter()
        .filter(|def| def.unique)
        .filter(|def| {
            next.iter()
                .filter(|(field, _)| *field == def.field)
                .any(|(field, value)| lookup(field, value).iter().any(|holder| holder != pk))
        })
        .map(|def| def.field)
        .collect()
}

// ---------------------------------------------------------------------------
// In-memory field indexes
// ---------------------------------------------------------------------------

/// value -> primary keys, both in byte order.
type Postings = BTreeMap<Vec<u8>, BTreeSet<Vec<u8>>>;

/// One collection's field indexes: field -> value -> primary keys, and each indexed key's
/// current values with the sequence number of the write that set them.
#[derive(Debug, Default)]
pub(crate) struct FieldIndexes {
    fields: HashMap<String, Postings>,
    /// pk -> (write sequence, values; `None` = deleted, kept only while a write to the key
    /// is in flight so an older write acknowledged later cannot resurrect it).
    records: HashMap<Vec<u8>, (u64, Option<IndexValues>)>,
}

impl FieldIndexes {
    fn add(&mut self, field: &str, value: &[u8], pk: &[u8]) {
        self.fields
            .entry(field.to_owned())
            .or_default()
            .entry(value.to_vec())
            .or_default()
            .insert(pk.to_vec());
    }

    fn remove(&mut self, field: &str, value: &[u8], pk: &[u8]) {
        if let Some(postings) = self.fields.get_mut(field) {
            if let Some(pks) = postings.get_mut(value) {
                pks.remove(pk);
                if pks.is_empty() {
                    postings.remove(value);
                }
            }
        }
    }

    /// Indexes a record read from storage (a rebuild): sequence 0, older than any write.
    fn insert_stored(&mut self, pk: Vec<u8>, values: IndexValues) {
        for (field, value) in &values {
            self.add(field, value, &pk);
        }
        self.records.insert(pk, (0, Some(values)));
    }

    /// Sets `pk`'s values to `next` as of write `seq`, unless a later write to `pk` was
    /// applied already (acknowledgements can be processed out of order).
    fn set(&mut self, pk: &[u8], seq: u64, next: Option<&IndexValues>) {
        let prior = match self.records.get(pk) {
            Some((applied, _)) if *applied > seq => return,
            Some((_, values)) => values.clone().unwrap_or_default(),
            None => Vec::new(),
        };
        let change = delta(&prior, next.map(Vec::as_slice).unwrap_or_default());
        for (field, value) in &change.remove {
            self.remove(field, value, pk);
        }
        for (field, value) in &change.add {
            self.add(field, value, pk);
        }
        self.records.insert(pk.to_vec(), (seq, next.cloned()));
    }

    /// Drops `pk`'s deletion marker once no write to it is in flight.
    fn forget_tombstone(&mut self, pk: &[u8]) {
        if matches!(self.records.get(pk), Some((_, None))) {
            self.records.remove(pk);
        }
    }

    fn exists(&self, pk: &[u8]) -> bool {
        matches!(self.records.get(pk), Some((_, Some(_))))
    }

    /// Primary keys whose `field` is `value`, in key order.
    pub(crate) fn lookup(&self, field: &str, value: &[u8]) -> Vec<Vec<u8>> {
        self.fields
            .get(field)
            .and_then(|postings| postings.get(value))
            .map(|pks| pks.iter().cloned().collect())
            .unwrap_or_default()
    }

    /// Primary keys whose `field` is within the bounds, in value order.
    pub(crate) fn range(&self, field: &str, lo: Bound<&[u8]>, hi: Bound<&[u8]>) -> Vec<Vec<u8>> {
        let empty = match (lo, hi) {
            (Bound::Included(l), Bound::Included(h)) => l > h,
            (Bound::Included(l) | Bound::Excluded(l), Bound::Excluded(h))
            | (Bound::Excluded(l), Bound::Included(h)) => l >= h,
            _ => false,
        };
        let Some(postings) = self.fields.get(field).filter(|_| !empty) else {
            return Vec::new();
        };
        postings
            .range::<[u8], _>((lo, hi))
            .flat_map(|(_, pks)| pks.iter().cloned())
            .collect()
    }

    /// Primary keys whose `field`'s encoded value starts with `prefix`, in value order.
    pub(crate) fn prefix(&self, field: &str, prefix: &[u8]) -> Vec<Vec<u8>> {
        let Some(postings) = self.fields.get(field) else {
            return Vec::new();
        };
        postings
            .range::<[u8], _>((Bound::Included(prefix), Bound::Unbounded))
            .take_while(|(value, _)| value.starts_with(prefix))
            .flat_map(|(_, pks)| pks.iter().cloned())
            .collect()
    }

    /// Indexed records.
    pub(crate) fn record_count(&self) -> usize {
        self.records.values().filter(|(_, v)| v.is_some()).count()
    }

    /// `(fields, distinct values, entries)`.
    pub(crate) fn counts(&self) -> (usize, usize, usize) {
        let values = self.fields.values().map(BTreeMap::len).sum();
        let entries = self
            .fields
            .values()
            .flat_map(|postings| postings.values().map(BTreeSet::len))
            .sum();
        (self.fields.len(), values, entries)
    }

    /// A copy in the saved-index-file shape.
    pub(crate) fn export(&self) -> BTreeMap<String, BTreeMap<Vec<u8>, Vec<Vec<u8>>>> {
        self.fields
            .iter()
            .map(|(field, postings)| {
                let postings = postings
                    .iter()
                    .map(|(value, pks)| (value.clone(), pks.iter().cloned().collect()))
                    .collect();
                (field.clone(), postings)
            })
            .collect()
    }
}

/// The in-flight (submitted, not yet acknowledged) writes to one key.
#[derive(Debug)]
struct Pending {
    /// The latest of them: its sequence number and the bytes it stores (`None`: delete).
    seq: u64,
    data: Option<Vec<u8>>,
    count: usize,
}

#[derive(Debug, Default)]
struct IndexState {
    loaded: bool,
    fields: FieldIndexes,
    next_seq: u64,
    pending: HashMap<Vec<u8>, Pending>,
    /// Unique values claimed by in-flight writes -> the claiming keys (one per write).
    claims: HashMap<&'static str, HashMap<Vec<u8>, Vec<Vec<u8>>>>,
    in_flight: usize,
}

/// One collection's indexes, its in-flight writes and its write lock.
#[derive(Debug)]
pub(crate) struct CollectionIndex {
    pub(crate) name: String,
    write: Arc<tokio::sync::Mutex<()>>,
    state: RwLock<IndexState>,
    /// Signalled when the last in-flight write finishes (a rebuild waits for it).
    drained: tokio::sync::Notify,
}

impl CollectionIndex {
    fn new(name: &str) -> Self {
        Self {
            name: name.to_owned(),
            write: Arc::new(tokio::sync::Mutex::new(())),
            state: RwLock::new(IndexState::default()),
            drained: tokio::sync::Notify::new(),
        }
    }

    /// Runs `f` over the field indexes (empty until loaded). They show only acknowledged
    /// writes.
    pub(crate) fn read<R>(&self, f: impl FnOnce(&FieldIndexes) -> R) -> R {
        f(&self
            .state
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .fields)
    }

    fn with_state<R>(&self, f: impl FnOnce(&IndexState) -> R) -> R {
        f(&self.state.read().unwrap_or_else(PoisonError::into_inner))
    }

    fn update<R>(&self, f: impl FnOnce(&mut IndexState) -> R) -> R {
        f(&mut self.state.write().unwrap_or_else(PoisonError::into_inner))
    }

    pub(crate) fn is_loaded(&self) -> bool {
        self.with_state(|state| state.loaded)
    }

    /// The bytes the latest in-flight write to `pk` stores: `Some(None)` for a delete,
    /// `None` if no write to `pk` is in flight. A read-modify-write under the collection's
    /// lock reads this before storage, which does not have the write yet.
    pub(crate) fn pending_record(&self, pk: &[u8]) -> Option<Option<Vec<u8>>> {
        self.with_state(|state| state.pending.get(pk).map(|p| p.data.clone()))
    }

    /// Every key with a write in flight and the bytes its latest one stores.
    pub(crate) fn pending_records(&self) -> Vec<(Vec<u8>, Option<Vec<u8>>)> {
        self.with_state(|state| {
            state
                .pending
                .iter()
                .map(|(pk, p)| (pk.clone(), p.data.clone()))
                .collect()
        })
    }

    /// Waits until no write to this collection is in flight. The caller holds the write
    /// lock, so none can start meanwhile.
    async fn drain(&self) {
        loop {
            let drained = self.drained.notified();
            if self.with_state(|state| state.in_flight == 0) {
                return;
            }
            drained.await;
        }
    }

    /// Records a submitted write: its sequence number, its keys' pending bytes, and the
    /// unique values it claims until it is acknowledged or fails.
    fn register(&self, defs: &[IndexDef], writes: &[PendingWrite]) -> u64 {
        self.update(|state| {
            state.next_seq += 1;
            let seq = state.next_seq;
            for write in writes {
                let data = write.next.as_ref().map(|n| n.data.clone());
                let pending = state.pending.entry(write.pk.clone()).or_insert(Pending {
                    seq,
                    data: None,
                    count: 0,
                });
                pending.seq = seq;
                pending.data = data;
                pending.count += 1;
                for (field, value) in unique_values(defs, write) {
                    state
                        .claims
                        .entry(field)
                        .or_default()
                        .entry(value.clone())
                        .or_default()
                        .push(write.pk.clone());
                }
            }
            state.in_flight += 1;
            seq
        })
    }

    /// Ends write `seq`: on success its values become visible in the indexes; on failure
    /// (its frame may or may not be in the log) the indexes are dropped, to be rebuilt
    /// from storage once no write is in flight. Either way its claims are released.
    fn finish(&self, seq: u64, defs: &[IndexDef], writes: &[PendingWrite], acked: bool) {
        let drained = self.update(|state| {
            if !acked {
                state.loaded = false;
                state.fields = FieldIndexes::default();
            }
            for write in writes {
                if acked {
                    let next = write.next.as_ref().map(|n| &n.values);
                    state.fields.set(&write.pk, seq, next);
                }
                if let Some(pending) = state.pending.get_mut(&write.pk) {
                    pending.count -= 1;
                    if pending.count == 0 {
                        state.pending.remove(&write.pk);
                        state.fields.forget_tombstone(&write.pk);
                    }
                }
                for (field, value) in unique_values(defs, write) {
                    let Some(values) = state.claims.get_mut(field) else {
                        continue;
                    };
                    if let Some(holders) = values.get_mut(value) {
                        if let Some(i) = holders.iter().position(|pk| *pk == write.pk) {
                            holders.swap_remove(i);
                        }
                        if holders.is_empty() {
                            values.remove(value);
                        }
                    }
                }
            }
            state.in_flight -= 1;
            state.in_flight == 0
        });
        if drained {
            self.drained.notify_waiters();
        }
    }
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

/// The indexes of every collection over one storage.
#[derive(Debug, Default)]
pub(crate) struct IndexRegistry {
    collections: DashMap<CollectionId, Arc<CollectionIndex>>,
}

impl IndexRegistry {
    pub(crate) fn collection(&self, coll: CollectionId, name: &str) -> Arc<CollectionIndex> {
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
/// record API). Under the collection's write lock it runs `refuse` (which fails if the
/// catalog marks the collection as managed by `IndexedStorage`) and submits `ops`; the
/// write counts as in flight until acknowledged, so an `IndexedStorage` that loads the
/// collection's indexes meanwhile rebuilds them only after the write landed. The lock is
/// released before the acknowledgement is awaited.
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
    let seq = index.register(&[], &[]);
    let ack = match storage.submit_batch(ops).await {
        Ok(ack) => ack,
        Err(e) => {
            index.finish(seq, &[], &[], true);
            return Err(e);
        }
    };
    drop(guard);
    let acked = ack.await;
    index.finish(seq, &[], &[], true);
    acked
}

// ---------------------------------------------------------------------------
// Loading and writing
// ---------------------------------------------------------------------------

/// Builds the indexes of `coll` from its stored records unless they are loaded. The
/// caller holds the collection's write lock; a rebuild first waits for in-flight writes,
/// so the scan sees every write that will ever be acknowledged before it.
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
    let mut fields = FieldIndexes::default();
    let prefix = collection_prefix(&[], coll);
    // Key-only count first: an empty collection (every first use) needs no scan.
    if !spec.defs.is_empty() && storage.count_prefix(&prefix).await? > 0 {
        for (pk, bytes) in storage.scan_prefix(&prefix).await? {
            let values = spec.stored_values(&bytes)?;
            fields.insert_stored(pk, values);
        }
    }
    index.update(|state| {
        state.fields = fields;
        state.loaded = true;
    });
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

/// Write locks held on one or more collections, their indexes loaded.
pub(crate) struct Locked {
    held: Vec<(
        CollectionId,
        Arc<CollectionIndex>,
        tokio::sync::OwnedMutexGuard<()>,
    )>,
}

impl Locked {
    /// The locked index of `coll`.
    pub(crate) fn index(&self, coll: CollectionId) -> Option<&Arc<CollectionIndex>> {
        self.held
            .iter()
            .find(|(c, _, _)| *c == coll)
            .map(|(_, index, _)| index)
    }
}

/// Takes the write locks of `colls` in collection-id order (so two multi-collection
/// writers cannot deadlock) and loads their indexes.
pub(crate) async fn lock<S: StorageAdapter + ?Sized>(
    storage: &S,
    registry: &IndexRegistry,
    mut colls: Vec<(CollectionId, String, IndexSpec)>,
) -> Result<Locked, StorageError> {
    colls.sort_by_key(|(coll, _, _)| *coll);
    colls.dedup_by_key(|(coll, _, _)| *coll);
    let mut held = Vec::with_capacity(colls.len());
    for (coll, name, spec) in colls {
        let index = registry.collection(coll, &name);
        let guard = index.write.clone().lock_owned().await;
        load_locked(storage, coll, spec, &index).await?;
        held.push((coll, index, guard));
    }
    Ok(Locked { held })
}

/// A new record: its stored bytes and index values.
pub(crate) struct NextRecord {
    pub(crate) data: Vec<u8>,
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
    pub(crate) data: Option<Vec<u8>>,
}

struct Prepared {
    index: Arc<CollectionIndex>,
    name: String,
    defs: &'static [IndexDef],
    writes: Vec<PendingWrite>,
    existed: Vec<bool>,
    seq: u64,
}

/// Writes `groups`, whose collections `locked` holds.
///
/// Under the locks: works out which keys hold a record (in-flight writes first, then the
/// indexes, or storage for a collection without indexes), refuses the whole write with
/// [`StorageError::UniqueViolation`] if a unique value would be held twice (counting the
/// values in-flight writes claim), registers the write's claims and pending bytes, and
/// submits it ([`StorageAdapter::submit_batch`]: one WAL frame, its order fixed). Then it
/// **releases the locks** and waits for the acknowledgement outside them, so writers to
/// one collection share WAL syncs. Index entries change only once the write is
/// acknowledged. A key written twice keeps its last write.
pub(crate) async fn commit<S: StorageAdapter + ?Sized>(
    storage: &S,
    locked: Locked,
    groups: Vec<CollectionWrites>,
) -> Result<Vec<Committed>, StorageError> {
    let mut prepared = Vec::with_capacity(groups.len());
    for group in groups {
        let index = locked.index(group.coll).cloned().ok_or_else(|| {
            StorageError::Internal(format!(
                "collection {} written without its lock",
                group.name
            ))
        })?;
        let writes = last_write_per_key(group.writes);
        let existed = existence(storage, group.spec, &index, &writes).await?;
        check_unique(&group.name, group.spec.defs, &index, &writes)?;
        prepared.push(Prepared {
            index,
            name: group.name,
            defs: group.spec.defs,
            writes,
            existed,
            seq: 0,
        });
    }

    let mut deletes = Vec::new();
    let mut puts = Vec::new();
    for p in &prepared {
        for (write, existed) in p.writes.iter().zip(&p.existed) {
            match &write.next {
                Some(next) => puts.push(WriteOp::Put {
                    key: write.pk.clone(),
                    value: next.data.clone(),
                }),
                // Deleting a key that holds nothing writes nothing.
                None if *existed => deletes.push(WriteOp::Delete {
                    key: write.pk.clone(),
                }),
                None => {}
            }
        }
    }
    for p in &mut prepared {
        p.seq = p.index.register(p.defs, &p.writes);
    }
    deletes.append(&mut puts);
    let ack = match storage.submit_batch(deletes).await {
        Ok(ack) => ack,
        Err(e) => {
            finish_all(&prepared, false);
            return Err(e);
        }
    };
    drop(locked);
    let acked = ack.await;
    finish_all(&prepared, acked.is_ok());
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

fn finish_all(prepared: &[Prepared], acked: bool) {
    for p in prepared {
        p.index.finish(p.seq, p.defs, &p.writes, acked);
    }
}

/// Whether each key holds a record now, counting in-flight writes.
async fn existence<S: StorageAdapter + ?Sized>(
    storage: &S,
    spec: IndexSpec,
    index: &CollectionIndex,
    writes: &[PendingWrite],
) -> Result<Vec<bool>, StorageError> {
    let mut known: Vec<Option<bool>> = index.with_state(|state| {
        writes
            .iter()
            .map(|w| match state.pending.get(&w.pk) {
                Some(pending) => Some(pending.data.is_some()),
                // Every record of an indexed collection is in its indexes.
                None if !spec.defs.is_empty() => Some(state.fields.exists(&w.pk)),
                None => None,
            })
            .collect()
    });
    let unknown: Vec<usize> = (0..writes.len()).filter(|&i| known[i].is_none()).collect();
    if !unknown.is_empty() {
        let stored = storage
            .get_many(unknown.iter().map(|&i| writes[i].pk.clone()).collect())
            .await?;
        for (i, value) in unknown.into_iter().zip(stored) {
            known[i] = Some(value.is_some());
        }
    }
    Ok(known.into_iter().map(|k| k.unwrap_or(false)).collect())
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
/// may fail.
fn check_unique(
    collection: &str,
    defs: &[IndexDef],
    index: &CollectionIndex,
    writes: &[PendingWrite],
) -> Result<(), StorageError> {
    let violation = |field: &str| StorageError::UniqueViolation {
        collection: collection.to_owned(),
        field: field.to_owned(),
    };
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
    // Keys this write rewrites give up their values (it is ordered after every write
    // already in flight), so they do not count as holders.
    let rewritten: HashSet<&[u8]> = writes.iter().map(|w| w.pk.as_slice()).collect();
    index.with_state(|state| {
        for write in writes {
            let Some(next) = &write.next else { continue };
            let conflicts = unique_conflicts(defs, &next.values, &write.pk, |field, value| {
                let in_flight = state
                    .claims
                    .get(field)
                    .and_then(|values| values.get(value))
                    .into_iter()
                    .flatten()
                    .cloned();
                state
                    .fields
                    .lookup(field, value)
                    .into_iter()
                    .chain(in_flight)
                    .filter(|holder| !rewritten.contains(holder.as_slice()))
                    .collect()
            });
            if let Some(field) = conflicts.first() {
                return Err(violation(field));
            }
        }
        Ok(())
    })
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
    fn json_and_query_values_encode_alike() {
        assert_eq!(encode_json_value(b"30").unwrap(), key(30u32));
        assert_eq!(encode_json_value(b"\"x\"").unwrap(), key("x"));
        assert_eq!(
            encode_json_value(&serde_json::to_vec(&1.5f32).unwrap()).unwrap(),
            key(1.5f64)
        );
    }

    #[test]
    fn delta_moves_only_changed_values() {
        let prior = vec![("a", vec![1]), ("b", vec![2])];
        let next = vec![("a", vec![1]), ("b", vec![3])];
        assert_eq!(
            delta(&prior, &next),
            IndexDelta {
                remove: vec![("b", vec![2])],
                add: vec![("b", vec![3])],
            }
        );
        assert_eq!(delta(&[], &next).add, next);
        assert_eq!(delta(&prior, &[]).remove, prior);
    }

    #[test]
    fn unique_conflicts_ignore_the_record_itself_and_non_unique_fields() {
        let defs: &[IndexDef] = &[
            IndexDef {
                field: "role",
                unique: false,
            },
            IndexDef {
                field: "email",
                unique: true,
            },
        ];
        let next = vec![("role", vec![1]), ("email", vec![2])];
        let held_by = |pk: &'static [u8]| move |_: &str, _: &[u8]| vec![pk.to_vec()];
        assert!(unique_conflicts(defs, &next, b"me", held_by(b"me")).is_empty());
        assert_eq!(
            unique_conflicts(defs, &next, b"me", held_by(b"other")),
            vec!["email"]
        );
    }

    #[test]
    fn ranges_respect_bounds_and_never_panic_when_inverted() {
        let mut fields = FieldIndexes::default();
        for v in 0u8..5 {
            fields.add("f", &[v], &[v]);
        }
        let range = |lo, hi| fields.range("f", lo, hi);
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
