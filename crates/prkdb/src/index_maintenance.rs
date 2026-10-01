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
//! # One writer per collection
//!
//! Every write takes the collection's write lock, makes sure its indexes are loaded, reads
//! the **prior** stored record of every key it writes, checks the unique fields of the
//! records it is about to store (spec §8: fail before mutation), writes the records, and
//! only then moves the index entries from the prior values to the new ones. The lock is
//! held across the storage write, so no two writers can both see a unique value free.
//!
//! The locks and indexes are shared by every `IndexedStorage` over one storage (keyed by
//! the storage's [`allocation_lock`](StorageAdapter::allocation_lock), as the catalog's
//! type registry is), so two wrappers over one storage enforce one unique index. An
//! adapter without an allocation lock gets indexes per `IndexedStorage`.
//!
//! # Atomicity on the WAL
//!
//! A write of one record is one `put` or `delete`: one WAL frame. A batch of puts is one
//! `put_batch` and a batch of deletes one `delete_many`, each one frame. A write that both
//! deletes and puts (only `Transaction::commit`) issues the deletes first: a crash between
//! the two frames leaves a subset of the old records, which cannot hold a duplicate. (The
//! transaction as a whole is still not atomic: TXN-02, Phase 3.)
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
use prkdb_types::storage::StorageAdapter;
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

/// One collection's field indexes: field -> value -> primary keys.
#[derive(Debug, Default)]
pub(crate) struct FieldIndexes {
    fields: HashMap<String, Postings>,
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

    fn apply(&mut self, pk: &[u8], delta: &IndexDelta) {
        for (field, value) in &delta.remove {
            self.remove(field, value, pk);
        }
        for (field, value) in &delta.add {
            self.add(field, value, pk);
        }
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

    /// Distinct primary keys in any field index.
    pub(crate) fn record_count(&self) -> usize {
        self.fields
            .values()
            .flat_map(|postings| postings.values().flatten())
            .collect::<HashSet<_>>()
            .len()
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

#[derive(Debug, Default)]
struct IndexState {
    loaded: bool,
    fields: FieldIndexes,
}

/// One collection's indexes and its write lock.
#[derive(Debug)]
pub(crate) struct CollectionIndex {
    pub(crate) name: String,
    write: Arc<tokio::sync::Mutex<()>>,
    state: RwLock<IndexState>,
}

impl CollectionIndex {
    fn new(name: &str) -> Self {
        Self {
            name: name.to_owned(),
            write: Arc::new(tokio::sync::Mutex::new(())),
            state: RwLock::new(IndexState::default()),
        }
    }

    /// Runs `f` over the field indexes (empty until loaded).
    pub(crate) fn read<R>(&self, f: impl FnOnce(&FieldIndexes) -> R) -> R {
        f(&self
            .state
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .fields)
    }

    pub(crate) fn is_loaded(&self) -> bool {
        self.state
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .loaded
    }

    fn update<R>(&self, f: impl FnOnce(&mut IndexState) -> R) -> R {
        f(&mut self.state.write().unwrap_or_else(PoisonError::into_inner))
    }

    /// Forces a rebuild on next use: after a failed write, whose frame may or may not have
    /// reached the log.
    fn unload(&self) {
        self.update(|state| *state = IndexState::default());
    }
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

// ---------------------------------------------------------------------------
// Loading and writing
// ---------------------------------------------------------------------------

/// Builds the indexes of `coll` from its stored records unless they are loaded. The
/// caller holds the collection's write lock.
async fn load_locked<S: StorageAdapter + ?Sized>(
    storage: &S,
    coll: CollectionId,
    spec: IndexSpec,
    index: &CollectionIndex,
) -> Result<(), StorageError> {
    if index.is_loaded() {
        return Ok(());
    }
    let mut fields = FieldIndexes::default();
    let prefix = collection_prefix(&[], coll);
    // Key-only count first: an empty collection (every first use) needs no scan.
    if !spec.defs.is_empty() && storage.count_prefix(&prefix).await? > 0 {
        for (pk, bytes) in storage.scan_prefix(&prefix).await? {
            for (field, value) in spec.stored_values(&bytes)? {
                fields.add(field, &value, &pk);
            }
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
    writes: Vec<(PendingWrite, Option<IndexValues>)>,
}

/// Writes `groups` under `locked`: reads every prior record, refuses the whole write with
/// [`StorageError::UniqueViolation`] before writing anything if a unique value would be
/// held twice, writes (deletes as one frame, then puts as one frame), then moves the index
/// entries. A key written twice keeps its last write.
pub(crate) async fn commit<S: StorageAdapter + ?Sized>(
    storage: &S,
    locked: &Locked,
    groups: Vec<CollectionWrites>,
) -> Result<Vec<Committed>, StorageError> {
    let mut prepared = Vec::with_capacity(groups.len());
    for group in groups {
        let index = locked
            .held
            .iter()
            .find(|(coll, _, _)| *coll == group.coll)
            .map(|(_, index, _)| index.clone())
            .ok_or_else(|| {
                StorageError::Internal(format!(
                    "collection {} written without its lock",
                    group.name
                ))
            })?;
        let writes = last_write_per_key(group.writes);
        let priors = storage
            .get_many(writes.iter().map(|w| w.pk.clone()).collect())
            .await?;
        let mut with_priors = Vec::with_capacity(writes.len());
        for (write, prior) in writes.into_iter().zip(priors) {
            let prior = prior
                .map(|bytes| group.spec.stored_values(&bytes))
                .transpose()?;
            with_priors.push((write, prior));
        }
        check_unique(&group.name, group.spec.defs, &index, &with_priors)?;
        prepared.push(Prepared {
            index,
            name: group.name,
            writes: with_priors,
        });
    }

    persist(storage, &prepared).await.inspect_err(|_| {
        for p in &prepared {
            p.index.unload();
        }
    })?;

    let mut done = Vec::new();
    for p in prepared {
        p.index.update(|state| {
            for (write, prior) in &p.writes {
                let prior = prior.as_deref().unwrap_or_default();
                let next = write
                    .next
                    .as_ref()
                    .map(|n| n.values.as_slice())
                    .unwrap_or_default();
                state.fields.apply(&write.pk, &delta(prior, next));
            }
        });
        for (write, prior) in p.writes {
            done.push(Committed {
                collection: p.name.clone(),
                pk: write.pk,
                existed: prior.is_some(),
                data: write.next.map(|n| n.data),
            });
        }
    }
    Ok(done)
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
/// a value a record outside the write holds.
fn check_unique(
    collection: &str,
    defs: &[IndexDef],
    index: &CollectionIndex,
    writes: &[(PendingWrite, Option<IndexValues>)],
) -> Result<(), StorageError> {
    let violation = |field: &str| StorageError::UniqueViolation {
        collection: collection.to_owned(),
        field: field.to_owned(),
    };
    for def in defs.iter().filter(|def| def.unique) {
        let mut claimed: HashMap<&[u8], &[u8]> = HashMap::new();
        for (write, _) in writes {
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
    // Keys this write rewrites release their old values, so they do not count as holders.
    let rewritten: HashSet<&[u8]> = writes.iter().map(|(w, _)| w.pk.as_slice()).collect();
    index.read(|fields| {
        for (write, _) in writes {
            let Some(next) = &write.next else { continue };
            let conflicts = unique_conflicts(defs, &next.values, &write.pk, |field, value| {
                fields
                    .lookup(field, value)
                    .into_iter()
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

async fn persist<S: StorageAdapter + ?Sized>(
    storage: &S,
    prepared: &[Prepared],
) -> Result<(), StorageError> {
    let mut deletes = Vec::new();
    let mut puts = Vec::new();
    for (write, prior) in prepared.iter().flat_map(|p| &p.writes) {
        match &write.next {
            Some(next) => puts.push((write.pk.clone(), next.data.clone())),
            // Deleting a key that holds nothing writes nothing.
            None if prior.is_some() => deletes.push(write.pk.clone()),
            None => {}
        }
    }
    match deletes.len() {
        0 => {}
        1 => storage.delete(&deletes[0]).await?,
        _ => storage.delete_many(deletes).await?,
    }
    match puts.len() {
        0 => {}
        1 => storage.put(&puts[0].0, &puts[0].1).await?,
        _ => storage.put_batch(puts).await?,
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
