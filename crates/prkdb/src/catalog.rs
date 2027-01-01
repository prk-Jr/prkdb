//! The collection catalog (spec §7 2c, KEY-01): a persisted map from a collection's
//! persisted name to the [`CollectionId`] its keys carry (see [`crate::keys`]).
//!
//! # Layout
//!
//! All entries live under [`SYSTEM_COLLECTION`] in the catalog's namespace:
//!
//! - `catalog/name/{name}` → id, `u32` big-endian, then one byte naming the value
//!   encoding of the API that allocated it ([`ValueEncoding`]), then the Rust type name
//!   that allocated it (empty when a name-based API did) — the forward entry; it is what
//!   makes a name allocated;
//! - `catalog/id/{id BE}` → name (the reverse entry);
//! - `catalog/next` → the next id to hand out, `u32` big-endian, starting at 1;
//! - A JSON forward entry with a nonempty type name already identifies `IndexedStorage`.
//!   For collections it adopts from another API, `catalog/indexed/{name}` → empty
//!   records the same ownership without rewriting the original allocation.
//!
//! # Allocation
//!
//! First use of a name takes the storage's allocation lock
//! ([`StorageAdapter::allocation_lock`]), **re-reads the forward entry** (another `Catalog`
//! over the same storage may have allocated it while this one waited), then writes the
//! bumped counter, the reverse entry and the forward entry, in that order, as plain `put`s.
//! A crash between them wastes an id and never reuses one; a reverse entry without its
//! forward entry is ignored. An adapter without an allocation lock gets a per-`Catalog`
//! lock instead, so it must be used through a single `Catalog`.
//!
//! # One type per name (review H1)
//!
//! A persisted name is the collection's identity, so two Rust types resolving the same
//! name in one namespace would silently share records. Every typed resolution
//! ([`Catalog::id_for`], [`Catalog::lookup_for`]) claims the name for its `TypeId` in a
//! registry shared by every catalog over the same storage (keyed by the storage's
//! allocation lock), and a second, different type is refused with
//! [`StorageError::Validation`]. Across restarts the forward entry's recorded type name
//! is compared instead, and a mismatch is only **logged**: a type moved to another module
//! keeps its name and its data.

use crate::index_maintenance::{
    admit_unindexed, registry_for as indexes_for, CollectionIndex, IndexRegistry, PerGroup, RawIds,
    Registered, StoredIds,
};
use crate::keys::{encode_key, CollectionId, SYSTEM_COLLECTION};
use dashmap::DashMap;
use prkdb_types::collection::Collection;
use prkdb_types::error::StorageError;
use prkdb_types::storage::StorageAdapter;
use std::any::TypeId;
use std::sync::{Arc, OnceLock, Weak};

const NAME_ENTRY: &[u8] = b"catalog/name/";
const ID_ENTRY: &[u8] = b"catalog/id/";
const NEXT_ENTRY: &[u8] = b"catalog/next";
const INDEXED_ENTRY: &[u8] = b"catalog/indexed/";

/// Longest persisted name.
pub const MAX_NAME_LEN: usize = 64;

type AllocationLock = Arc<tokio::sync::Mutex<()>>;

/// `(namespace, persisted name)` → the type that claimed it, for one storage.
type TypeRegistry = DashMap<(Vec<u8>, String), (TypeId, &'static str)>;

/// How the API that allocated a collection encodes its values, recorded in the forward
/// entry so another API can refuse to write values the owner cannot read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum ValueEncoding {
    /// Allocated by an API that does not say (the routing API, `Catalog::id_for`).
    Unspecified = 0,
    /// JSON: `IndexedStorage`, the HTTP API and the CLI.
    Json = 1,
    /// bincode: `CollectionHandle`.
    Bincode = 2,
}

impl ValueEncoding {
    fn describe(self) -> &'static str {
        match self {
            Self::Unspecified => "unspecified",
            Self::Json => "JSON (IndexedStorage, HTTP, CLI)",
            Self::Bincode => "bincode (CollectionHandle)",
        }
    }

    fn from_byte(byte: u8) -> Result<Self, StorageError> {
        match byte {
            0 => Ok(Self::Unspecified),
            1 => Ok(Self::Json),
            2 => Ok(Self::Bincode),
            other => Err(StorageError::Corruption(format!(
                "catalog/name/ value encoding {other} is unknown"
            ))),
        }
    }
}

/// What a forward entry records about a collection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CollectionRecord {
    pub id: CollectionId,
    pub encoding: ValueEncoding,
    /// The Rust type name that allocated it; empty for a name-based API.
    pub type_name: String,
}

/// The Rust type a typed API resolves a collection for, and its value encoding.
#[derive(Debug, Clone, Copy)]
pub(crate) struct CollectionType {
    id: TypeId,
    name: &'static str,
    encoding: ValueEncoding,
}

impl CollectionType {
    pub(crate) fn of<C: Collection>() -> Self {
        Self {
            id: TypeId::of::<C>(),
            name: std::any::type_name::<C>(),
            encoding: ValueEncoding::Unspecified,
        }
    }

    pub(crate) fn with_encoding(self, encoding: ValueEncoding) -> Self {
        Self { encoding, ..self }
    }
}

/// Every live storage's registry, with a weak handle on the storage's allocation lock.
type Registries = std::sync::Mutex<Vec<(Weak<tokio::sync::Mutex<()>>, Arc<TypeRegistry>)>>;

/// The registry for the storage whose allocation lock is `lock`: one per storage, shared
/// by every catalog over it, dropped with it (entries for dropped storages are pruned, so
/// a new storage at a reused address starts empty).
fn registry_for(lock: &AllocationLock) -> Arc<TypeRegistry> {
    static REGISTRIES: OnceLock<Registries> = OnceLock::new();
    let mut all = REGISTRIES
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    all.retain(|(owner, _)| owner.strong_count() > 0);
    if let Some((_, registry)) = all
        .iter()
        .find(|(owner, _)| owner.upgrade().is_some_and(|l| Arc::ptr_eq(&l, lock)))
    {
        return registry.clone();
    }
    let registry = Arc::new(TypeRegistry::new());
    all.push((Arc::downgrade(lock), registry.clone()));
    registry
}

/// A resolved collection id, and whether this call allocated it.
pub(crate) struct Allocation {
    pub(crate) id: CollectionId,
    pub(crate) created: bool,
}

/// A typed collection, and whether `IndexedStorage` could also write it.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Resolved {
    pub(crate) id: CollectionId,
    /// False if the forward entry records bincode values, which `IndexedStorage` refuses:
    /// such a collection never has indexes to bypass. An entry never changes.
    pub(crate) indexable: bool,
}

/// The first bytes of every catalog entry's key suffix.
const CATALOG_ENTRIES: &[u8] = b"catalog/";

/// Maps collection names to ids, persisting each allocation in the storage it describes.
pub struct Catalog {
    storage: Arc<dyn StorageAdapter>,
    ns: Vec<u8>,
    names: DashMap<CollectionId, String>,
    /// Ids already resolved for a type in this catalog: the typed hot path (one
    /// `TypeId` hash, no name hashing, no registry check after the first use).
    typed: DashMap<(TypeId, ValueEncoding), Resolved>,
    /// Forward entries already read (they never change once written).
    records: DashMap<String, CollectionRecord>,
    /// Positive ownership only. A different catalog can adopt an unmarked collection.
    indexed: DashMap<String, ()>,
    /// `storage.allocation_lock()`, or a per-`Catalog` lock when it has none.
    lock: AllocationLock,
    types: Arc<TypeRegistry>,
    /// The index state `IndexedStorage` shares for this storage and namespace.
    indexes: OnceLock<Arc<IndexRegistry>>,
}

impl Catalog {
    /// A catalog for namespace `ns` over `storage`. Reads nothing until first use.
    pub fn new(storage: Arc<dyn StorageAdapter>, ns: Vec<u8>) -> Self {
        let lock = storage
            .allocation_lock()
            .unwrap_or_else(|| Arc::new(tokio::sync::Mutex::new(())));
        let types = registry_for(&lock);
        Self {
            storage,
            ns,
            names: DashMap::new(),
            typed: DashMap::new(),
            records: DashMap::new(),
            indexed: DashMap::new(),
            lock,
            types,
            indexes: OnceLock::new(),
        }
    }

    /// A persisted name must match `^[a-z][a-z0-9_]{0,63}$`.
    pub fn validate_name(name: &str) -> Result<(), StorageError> {
        let mut bytes = name.bytes();
        let valid = name.len() <= MAX_NAME_LEN
            && bytes.next().is_some_and(|b| b.is_ascii_lowercase())
            && bytes.all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_');
        if valid {
            Ok(())
        } else {
            Err(StorageError::Validation(format!(
                "invalid collection name {name:?}: a persisted name must match \
                 ^[a-z][a-z0-9_]{{0,63}}$ (pin one with #[collection(name = \"...\")])"
            )))
        }
    }

    /// The id for `name`, allocating and persisting one on first use. For name-based
    /// callers; typed callers use [`Self::id_for`], which also checks the type.
    ///
    /// The id is for building keys to write, so this refuses (`Validation`) a collection
    /// managed by `IndexedStorage`: a write to such a key would bypass its indexes and
    /// unique constraints. Use [`Self::lookup`] to read one.
    pub async fn id_for_name(&self, name: &str) -> Result<CollectionId, StorageError> {
        if self.lookup(name).await?.is_some() && self.is_indexed(name).await? {
            return Err(StorageError::Validation(format!(
                "collection {name} is managed by IndexedStorage; keys built from its id would \
                 bypass its indexes and unique constraints. Write it through IndexedStorage, \
                 or use Catalog::lookup to read it"
            )));
        }
        self.id_for_name_with(name, ValueEncoding::Unspecified)
            .await
    }

    /// Admits a write to collection `coll`, persisted as `name`, that does not go through
    /// `IndexedStorage`, or refuses it if that manages the collection (KEY-02). See
    /// [`admit_unindexed`]; `api` names the caller in the refusal.
    pub(crate) async fn admit(
        &self,
        coll: CollectionId,
        name: &str,
        api: &str,
    ) -> Result<Registered<dyn StorageAdapter>, StorageError> {
        self.admit_all([self.indexes().collection(coll, name)].into(), api)
            .await
    }

    async fn admit_all(
        &self,
        collections: PerGroup<Arc<CollectionIndex>>,
        api: &str,
    ) -> Result<Registered<dyn StorageAdapter>, StorageError> {
        admit_unindexed(self.storage.clone(), collections, api, |name| async move {
            self.is_indexed(&name).await
        })
        .await
    }

    /// [`Self::admit`] for a write to raw stored keys in the empty namespace, the one
    /// `IndexedStorage` uses. `None` if none of them belongs to a collection, which for
    /// a key that does not start with a zero byte costs one comparison.
    ///
    /// Also refuses the catalog's own entries: rewriting one could unmark a managed
    /// collection or hand its id to another.
    ///
    /// Ask [`Self::may_be_record_key`] first where most keys are ordinary ones.
    pub(crate) async fn admit_raw(
        storage: &Arc<dyn StorageAdapter>,
        keys: impl Iterator<Item = &[u8]>,
        api: &str,
    ) -> Result<Option<Registered<dyn StorageAdapter>>, StorageError> {
        let mut ids: PerGroup<CollectionId> = PerGroup::new();
        for key in keys.filter(|key| Self::may_be_record_key(key)) {
            let Ok((_, coll, rest)) = crate::keys::decode_key(key) else {
                continue;
            };
            if coll != SYSTEM_COLLECTION {
                ids.push(coll);
            } else if rest.starts_with(CATALOG_ENTRIES) {
                return Err(StorageError::Validation(format!(
                    "{api} may not write the collection catalog's own entries; nothing was \
                     written"
                )));
            }
        }
        if ids.is_empty() {
            return Ok(None);
        }
        ids.sort_unstable();
        ids.dedup();
        let catalog = Self::new(storage.clone(), Vec::new());
        let mut collections = PerGroup::new();
        for id in ids {
            let name = match catalog.name_for(id).await? {
                Some(name) => Some(name),
                None => catalog.claim_raw_id(id).await?,
            };
            if let Some(name) = name {
                collections.push(catalog.indexes().collection(id, &name));
            }
        }
        if collections.is_empty() {
            return Ok(None);
        }
        catalog.admit_all(collections, api).await.map(Some)
    }

    /// Whether `key` can be a record or catalog key of the empty namespace.
    pub(crate) fn may_be_record_key(key: &[u8]) -> bool {
        key.first() == Some(&0)
    }

    /// Keeps `id`, which nobody has allocated, from ever being allocated while this storage
    /// is open ([`RawIds`]). Returns its collection's name if it
    /// has been allocated meanwhile.
    async fn claim_raw_id(&self, id: CollectionId) -> Result<Option<String>, StorageError> {
        let raw = &self.indexes().raw_ids;
        if raw.ids.contains_key(&id) {
            return Ok(None);
        }
        let _deciding = raw.deciding.lock().await;
        if id.0 < self.next_id().await? {
            // A cancelled allocation of it may still have its entry on the way to storage.
            self.storage.barrier().await?;
        }
        let name = self.name_for(id).await?;
        if name.is_none() {
            raw.ids.insert(id, ());
        }
        Ok(name)
    }

    /// The id the next allocation tries first.
    async fn next_id(&self) -> Result<u32, StorageError> {
        match self.storage.get(&self.key(NEXT_ENTRY)?).await? {
            Some(bytes) => decode_u32(&bytes, "catalog/next"),
            None => Ok(1),
        }
    }

    /// An id from `next` on that no stored key looks like a record of (KEY-23). `raw` knows
    /// the ids of keys written since the storage was opened, `stored` those of older keys.
    async fn unused_id(
        &self,
        mut next: u32,
        raw: &RawIds,
        stored: &mut StoredIds,
    ) -> Result<u32, StorageError> {
        // Without a shared lock, another catalog's raw writers are not in `raw`.
        if stored.is_none() && self.storage.allocation_lock().is_some() {
            *stored = self.stored_ids(next).await?;
        }
        let Some(stored) = stored else {
            return self.count_unused_id(next, raw).await;
        };
        while raw.ids.contains_key(&CollectionId(next)) || stored.binary_search(&next).is_ok() {
            next = next.checked_add(1).ok_or_else(exhausted)?;
        }
        Ok(next)
    }

    /// The ids from `next` on, so of no collection, that stored keys look like records of.
    /// On the WAL and in-memory backends this looks at every key, but at no value. `None` if
    /// the adapter cannot tell.
    async fn stored_ids(&self, next: u32) -> Result<StoredIds, StorageError> {
        let first = crate::keys::collection_prefix(&[], CollectionId(next));
        let id_at = first.len() - size_of::<u32>();
        let heads = self
            .storage
            .distinct_prefixes(&first[..id_at], first.len())
            .await;
        let heads = match heads {
            Ok(heads) => heads,
            Err(StorageError::UnsupportedCapability(_)) => return Ok(None),
            Err(e) => return Err(e),
        };
        let mut ids = Vec::new();
        for head in heads {
            let id = decode_u32(head.get(id_at..).unwrap_or_default(), "id of a stored key")?;
            if id >= next {
                ids.push(id);
            }
        }
        ids.sort_unstable();
        Ok(Some(ids.into()))
    }

    /// [`Self::unused_id`] for an adapter that can only count the keys of one id: once if
    /// `first` is free, and once more for every used id it tries.
    async fn count_unused_id(&self, first: u32, raw: &RawIds) -> Result<u32, StorageError> {
        // Steps that double pass a long run of used ids in few counts. They stay short,
        // because the allocations after this one never go back to the ids passed over.
        const LONGEST_STEP: u32 = 1024;
        let (mut next, mut step, mut longest) = (first, 1, LONGEST_STEP);
        while next < u32::MAX {
            let id = CollectionId(next);
            if raw.ids.contains_key(&id) {
                next += 1;
            } else if self.has_stored_keys(id).await? {
                next = next.saturating_add(step);
                step = (step * 2).min(longest);
            } else {
                return Ok(next);
            }
            #[cfg(debug_assertions)]
            let previous_limit = longest;
            if next == u32::MAX && longest > 1 {
                // Out of ids, unless one that was passed over is free: try each of them.
                (next, step, longest) = (first, 1, 1);
            }
            // Only the switch to a linear scan may rewind the search.
            #[cfg(debug_assertions)]
            debug_assert!(
                longest < previous_limit || next > id.0,
                "catalog ID search did not advance"
            );
        }
        Err(exhausted())
    }

    /// Whether a stored key looks like a record of `id`. An adapter without prefix scans
    /// cannot say. Refusing would leave it without collections, so KEY-23 stays open there
    /// for keys written before the open.
    async fn has_stored_keys(&self, id: CollectionId) -> Result<bool, StorageError> {
        let range = crate::keys::collection_prefix(&[], id);
        match self.storage.count_prefix(&range).await {
            Ok(keys) => Ok(keys > 0),
            Err(StorageError::UnsupportedCapability(_)) => Ok(false),
            Err(e) => Err(e),
        }
    }

    fn indexes(&self) -> &IndexRegistry {
        self.indexes
            .get_or_init(|| indexes_for(self.storage.allocation_lock(), &self.ns))
    }

    /// As [`Self::id_for_name`], recording `encoding` if it allocates.
    pub(crate) async fn id_for_name_with(
        &self,
        name: &str,
        encoding: ValueEncoding,
    ) -> Result<CollectionId, StorageError> {
        self.allocate(name, "", encoding).await
    }

    /// As [`Self::id_for`], recording `encoding` if it allocates.
    pub(crate) async fn id_for_encoded<C: Collection>(
        &self,
        encoding: ValueEncoding,
    ) -> Result<Resolved, StorageError> {
        if let Some(found) = self.typed.get(&(TypeId::of::<C>(), encoding)) {
            return Ok(*found);
        }
        let name = C::persisted_name();
        let ty = CollectionType::of::<C>().with_encoding(encoding);
        let id = self.resolve_uncached_type(ty, &name).await?.id;
        Ok(self.resolved(&name, id))
    }

    /// As [`Self::lookup_for`], refusing a collection whose recorded value encoding is not
    /// `encoding` (as [`Self::id_for_encoded`] does).
    pub(crate) async fn lookup_for_encoded<C: Collection>(
        &self,
        encoding: ValueEncoding,
    ) -> Result<Option<Resolved>, StorageError> {
        if let Some(found) = self.typed.get(&(TypeId::of::<C>(), encoding)) {
            return Ok(Some(*found));
        }
        let name = C::persisted_name();
        let ty = CollectionType::of::<C>().with_encoding(encoding);
        let id = self.lookup_type(ty, &name).await?;
        Ok(id.map(|id| self.resolved(&name, id)))
    }

    /// `id`, resolved from the cached forward entry of `name`.
    fn resolved(&self, name: &str, id: CollectionId) -> Resolved {
        Resolved {
            id,
            indexable: self
                .records
                .get(name)
                .is_none_or(|entry| entry.encoding != ValueEncoding::Bincode),
        }
    }

    /// The id of collection `C`, by its persisted name, allocated on first use. Refuses a
    /// name another type already resolved over this storage (module docs).
    pub async fn id_for<C: Collection>(&self) -> Result<CollectionId, StorageError> {
        // Hot path first: no persisted-name computation (an allocation for manual impls).
        if let Some(id) = self
            .typed
            .get(&(TypeId::of::<C>(), ValueEncoding::Unspecified))
        {
            return Ok(id.id);
        }
        self.resolve_uncached_type(CollectionType::of::<C>(), &C::persisted_name())
            .await
            .map(|allocation| allocation.id)
    }

    /// As [`Self::id_for`], without allocating: `None` if `C` was never written.
    pub async fn lookup_for<C: Collection>(&self) -> Result<Option<CollectionId>, StorageError> {
        if let Some(id) = self
            .typed
            .get(&(TypeId::of::<C>(), ValueEncoding::Unspecified))
        {
            return Ok(Some(id.id));
        }
        self.lookup_type(CollectionType::of::<C>(), &C::persisted_name())
            .await
    }

    pub(crate) async fn id_for_type(
        &self,
        ty: CollectionType,
        name: &str,
    ) -> Result<Allocation, StorageError> {
        if let Some(id) = self.typed.get(&(ty.id, ty.encoding)) {
            return Ok(Allocation {
                id: id.id,
                created: false,
            });
        }
        self.resolve_uncached_type(ty, name).await
    }

    // The caller already missed the typed cache. Concurrent cold lookups
    // still claim the name and recheck the forward entry under the lock.
    async fn resolve_uncached_type(
        &self,
        ty: CollectionType,
        name: &str,
    ) -> Result<Allocation, StorageError> {
        self.claim(ty, name)?;
        let Allocation { id, created } = self.allocate_record(name, ty.name, ty.encoding).await?;
        // Only our own successful publication proves the recorded type.
        if !created {
            self.check_recorded_type(ty, name)?;
            self.check_encoding(name, ty.encoding).await?;
        }
        self.typed
            .insert((ty.id, ty.encoding), self.resolved(name, id));
        Ok(Allocation { id, created })
    }

    pub(crate) async fn lookup_type(
        &self,
        ty: CollectionType,
        name: &str,
    ) -> Result<Option<CollectionId>, StorageError> {
        if let Some(id) = self.typed.get(&(ty.id, ty.encoding)) {
            return Ok(Some(id.id));
        }
        self.claim(ty, name)?;
        let Some(id) = self.lookup(name).await? else {
            return Ok(None);
        };
        self.check_recorded_type(ty, name)?;
        self.check_encoding(name, ty.encoding).await?;
        self.typed
            .insert((ty.id, ty.encoding), self.resolved(name, id));
        Ok(Some(id))
    }

    /// Refuses `requested` if the collection's persisted entry records a different value
    /// encoding (KEY-06): the entry is authoritative, across catalogs, APIs and reopens, so
    /// `CollectionHandle` (bincode) and `IndexedStorage` (JSON) of one type cannot both
    /// write its records. An unspecified side (a name-based allocation, or a caller that
    /// does not say) is not checked.
    async fn check_encoding(
        &self,
        name: &str,
        requested: ValueEncoding,
    ) -> Result<(), StorageError> {
        if requested == ValueEncoding::Unspecified {
            return Ok(());
        }
        let Some(record) = self.recorded(name).await? else {
            return Ok(());
        };
        if record.encoding == ValueEncoding::Unspecified || record.encoding == requested {
            return Ok(());
        }
        let owner = if record.type_name.is_empty() {
            "the name-based API".to_string()
        } else {
            format!("type {}", record.type_name)
        };
        Err(StorageError::Validation(format!(
            "collection {name} stores {} values (allocated by {owner}); this API writes {} \
             values, which the owner could not read. Use one API per collection, or pin a \
             different name with #[collection(name = \"...\")]",
            record.encoding.describe(),
            requested.describe()
        )))
    }

    /// Claims `name` (in this namespace, over this storage) for `ty`, or refuses if a
    /// different type holds it.
    fn claim(&self, ty: CollectionType, name: &str) -> Result<(), StorageError> {
        let entry = self
            .types
            .entry((self.ns.clone(), name.to_string()))
            .or_insert((ty.id, ty.name));
        let (held_id, held_name) = *entry;
        if held_id == ty.id {
            return Ok(());
        }
        Err(StorageError::Validation(format!(
            "types {held_name} and {} share persisted name {name}; pin one with \
             #[collection(name = \"...\")]",
            ty.name
        )))
    }

    /// Logs (never refuses) a forward entry recorded by a different type name: after a
    /// restart the registry is empty, and a type moved to another module must keep its
    /// data.
    fn check_recorded_type(&self, ty: CollectionType, name: &str) -> Result<(), StorageError> {
        // Both lookup and allocation cache the complete immutable entry.
        // Release the map guard before invoking a subscriber.
        let entry = self.records.get(name).ok_or_else(|| {
            StorageError::Internal("resolved collection missing from catalog cache".into())
        })?;
        if entry.type_name.is_empty() || entry.type_name == ty.name {
            return Ok(());
        }
        let recorded = entry.type_name.clone();
        drop(entry);
        tracing::warn!(
            collection = name,
            recorded = %recorded,
            current = ty.name,
            "collection {name} was created by type {recorded} and is now used by \
             {}; if these are different types they share records (pin a name with \
             #[collection(name = \"...\")])",
            ty.name
        );
        Ok(())
    }

    /// The id for `name`, allocating it (recording `type_name` and `encoding`) on first use.
    async fn allocate(
        &self,
        name: &str,
        type_name: &str,
        encoding: ValueEncoding,
    ) -> Result<CollectionId, StorageError> {
        Ok(self.allocate_record(name, type_name, encoding).await?.id)
    }

    async fn allocate_record(
        &self,
        name: &str,
        type_name: &str,
        encoding: ValueEncoding,
    ) -> Result<Allocation, StorageError> {
        Self::validate_name(name)?;
        if let Some(entry) = self.records.get(name) {
            return Ok(Allocation {
                id: entry.id,
                created: false,
            });
        }
        // The key is stable across the allocation lock. Read the entry again
        // under the lock, reusing the encoding even when another writer won.
        let forward_key = self.forward_key(name)?;
        if let Some(entry) = self.read_forward_at(name, &forward_key).await? {
            let id = entry.id;
            self.remember_reverse(name, id);
            return Ok(Allocation { id, created: false });
        }

        let _guard = self.lock.lock().await;

        // Another `Catalog` over this storage may have allocated it while this one waited.
        if let Some(entry) = self.read_forward_at(name, &forward_key).await? {
            let id = entry.id;
            self.remember_reverse(name, id);
            return Ok(Allocation { id, created: false });
        }

        let next_key = self.key(NEXT_ENTRY)?;
        let mut next = self.next_id().await?;
        if next == 0 {
            return Err(StorageError::Corruption(
                "catalog/next is 0, an id reserved for the catalog".to_string(),
            ));
        }
        // Raw writes look like records of the empty namespace only, `IndexedStorage`'s.
        let raw = self.ns.is_empty().then(|| &self.indexes().raw_ids);
        let mut deciding = match raw {
            Some(raw) => Some((raw, raw.deciding.lock().await)),
            None => None,
        };
        if let Some((raw, stored)) = &mut deciding {
            next = self.unused_id(next, raw, stored).await?;
        }
        let after = next.checked_add(1).ok_or_else(exhausted)?;
        let id = CollectionId(next);

        // Counter first: a crash after it wastes `id`, never hands it out twice.
        self.storage.put(&next_key, &after.to_be_bytes()).await?;
        // An earlier allocation of `name`, cancelled or unconfirmed, may have left its entry
        // queued. A log applies puts in order, so by now it is visible: keep its id.
        if let Some(entry) = self.read_forward_at(name, &forward_key).await? {
            let id = entry.id;
            self.remember_reverse(name, id);
            return Ok(Allocation { id, created: false });
        }
        self.storage
            .put(&self.reverse_key(id)?, name.as_bytes())
            .await?;
        let forward = [
            &id.0.to_be_bytes()[..],
            &[encoding as u8],
            type_name.as_bytes(),
        ]
        .concat();
        self.storage.put(&forward_key, &forward).await?;
        // The forward entry is immutable. Publish to the same cache as
        // read_forward_at only after the last storage write succeeds.
        self.records.insert(
            name.to_owned(),
            CollectionRecord {
                id,
                encoding,
                type_name: type_name.to_owned(),
            },
        );
        self.remember_reverse(name, id);
        Ok(Allocation { id, created: true })
    }

    /// The id for `name` if one was ever allocated; never allocates (admin and read
    /// paths). A name that is not a valid persisted name was never allocated.
    pub async fn lookup(&self, name: &str) -> Result<Option<CollectionId>, StorageError> {
        if Self::validate_name(name).is_err() {
            return Ok(None);
        }
        if let Some(entry) = self.records.get(name) {
            return Ok(Some(entry.id));
        }
        let found = self.read_forward(name).await?;
        if let Some(id) = found {
            self.remember_reverse(name, id);
        }
        Ok(found)
    }

    /// The Rust type name recorded when `name` was allocated (empty if a name-based API
    /// allocated it); `None` if it never was.
    pub async fn recorded_type(&self, name: &str) -> Result<Option<String>, StorageError> {
        Ok(self.recorded(name).await?.map(|entry| entry.type_name))
    }

    /// Everything the forward entry records about `name`; `None` if it was never
    /// allocated. Cached after the first read: an entry never changes once written.
    pub async fn recorded(&self, name: &str) -> Result<Option<CollectionRecord>, StorageError> {
        if Self::validate_name(name).is_err() {
            return Ok(None);
        }
        if let Some(entry) = self.records.get(name) {
            return Ok(Some(entry.clone()));
        }
        self.read_forward_entry(name).await
    }

    /// Record adoption before writing, so name-based mutations cannot bypass
    /// secondary indexes and unique checks (KEY-02).
    pub(crate) async fn mark_indexed(&self, name: &str) -> Result<(), StorageError> {
        if !self.is_indexed(name).await? {
            let key = self.key(&[INDEXED_ENTRY, name.as_bytes()].concat())?;
            self.storage.put(&key, &[]).await?;
            self.indexed.insert(name.to_string(), ());
        }
        Ok(())
    }

    /// Only IndexedStorage allocates typed JSON. The routing API leaves the
    /// type empty, and a generic typed allocation leaves encoding unspecified.
    /// Check explicit markers too, including those written by earlier builds.
    pub(crate) async fn is_indexed(&self, name: &str) -> Result<bool, StorageError> {
        if self.indexed.contains_key(name) {
            return Ok(true);
        }
        let typed_json = self.recorded(name).await?.is_some_and(|entry| {
            entry.encoding == ValueEncoding::Json && !entry.type_name.is_empty()
        });
        if !typed_json {
            let key = self.key(&[INDEXED_ENTRY, name.as_bytes()].concat())?;
            if self.storage.get(&key).await?.is_none() {
                return Ok(false);
            }
        }
        self.indexed.insert(name.to_string(), ());
        Ok(true)
    }

    /// Reverse lookup for ids this storage has allocated (cached; reads the entry on a
    /// miss). A reverse entry whose forward entry does not point back is ignored.
    pub async fn name_for(&self, id: CollectionId) -> Result<Option<String>, StorageError> {
        if let Some(name) = self.names.get(&id) {
            return Ok(Some(name.clone()));
        }
        let Some(bytes) = self.storage.get(&self.reverse_key(id)?).await? else {
            return Ok(None);
        };
        let name = String::from_utf8(bytes)
            .map_err(|_| StorageError::Corruption(format!("catalog/id/{} is not UTF-8", id.0)))?;
        if Self::validate_name(&name).is_err() || self.read_forward(&name).await? != Some(id) {
            return Ok(None);
        }
        self.remember_reverse(&name, id);
        Ok(Some(name))
    }

    /// Every allocated name with its id, sorted by name.
    pub async fn list(&self) -> Result<Vec<(String, CollectionId)>, StorageError> {
        let prefix = self.key(NAME_ENTRY)?;
        let mut out = Vec::new();
        for (key, value) in self.storage.scan_prefix(&prefix).await? {
            let Ok(name) = String::from_utf8(key[prefix.len()..].to_vec()) else {
                continue;
            };
            let entry = decode_forward(&value)?;
            let id = entry.id;
            self.records.insert(name.clone(), entry);
            self.remember_reverse(&name, id);
            out.push((name, id));
        }
        out.sort();
        Ok(out)
    }

    fn remember_reverse(&self, name: &str, id: CollectionId) {
        self.names.insert(id, name.to_string());
    }

    async fn read_forward(&self, name: &str) -> Result<Option<CollectionId>, StorageError> {
        Ok(self.read_forward_entry(name).await?.map(|entry| entry.id))
    }

    async fn read_forward_entry(
        &self,
        name: &str,
    ) -> Result<Option<CollectionRecord>, StorageError> {
        self.read_forward_at(name, &self.forward_key(name)?).await
    }

    async fn read_forward_at(
        &self,
        name: &str,
        key: &[u8],
    ) -> Result<Option<CollectionRecord>, StorageError> {
        match self.storage.get(key).await? {
            Some(bytes) => {
                let entry = decode_forward(&bytes)?;
                self.records.insert(name.to_string(), entry.clone());
                Ok(Some(entry))
            }
            None => Ok(None),
        }
    }

    fn key(&self, suffix: &[u8]) -> Result<Vec<u8>, StorageError> {
        encode_key(&self.ns, SYSTEM_COLLECTION, suffix)
    }

    fn forward_key(&self, name: &str) -> Result<Vec<u8>, StorageError> {
        self.key(&[NAME_ENTRY, name.as_bytes()].concat())
    }

    fn reverse_key(&self, id: CollectionId) -> Result<Vec<u8>, StorageError> {
        self.key(&[ID_ENTRY, &id.0.to_be_bytes()[..]].concat())
    }
}

/// A forward entry: the id, the value-encoding byte, then the allocating type's name
/// (possibly empty).
fn decode_forward(bytes: &[u8]) -> Result<CollectionRecord, StorageError> {
    if bytes.len() < 5 {
        return Err(StorageError::Corruption(format!(
            "catalog entry catalog/name/ holds {} bytes, expected at least 5",
            bytes.len()
        )));
    }
    let (id, rest) = bytes.split_at(4);
    let type_name = String::from_utf8(rest[1..].to_vec()).map_err(|_| {
        StorageError::Corruption("catalog/name/ type name is not UTF-8".to_string())
    })?;
    Ok(CollectionRecord {
        id: CollectionId(decode_u32(id, "catalog/name/")?),
        encoding: ValueEncoding::from_byte(rest[0])?,
        type_name,
    })
}

fn exhausted() -> StorageError {
    StorageError::Internal("collection ids exhausted (u32::MAX allocated)".to_string())
}

fn decode_u32(bytes: &[u8], what: &str) -> Result<u32, StorageError> {
    let array: [u8; 4] = bytes.try_into().map_err(|_| {
        StorageError::Corruption(format!(
            "catalog entry {what} holds {} bytes, expected 4",
            bytes.len()
        ))
    })?;
    Ok(u32::from_be_bytes(array))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::InMemoryAdapter;

    #[test]
    fn stored_id_prefix_layout() {
        for id in [0_u32, 1, 0x0102_0304, u32::MAX] {
            let prefix = crate::keys::collection_prefix(&[], CollectionId(id));
            assert_eq!(prefix.len(), 5);
            assert_eq!(prefix[0], 0);
            assert_eq!(&prefix[1..], &id.to_be_bytes());
            assert_eq!(
                prefix.len() - size_of::<u32>(),
                prefix.len() / size_of::<u32>()
            );
        }
    }

    #[tokio::test]
    async fn counting_skips_reserved_ids_and_rechecks_gaps_before_exhaustion() {
        let storage = Arc::new(InMemoryAdapter::new());
        let cat = Catalog::new(storage.clone(), vec![]);
        let raw = &cat.indexes().raw_ids;
        let first = u32::MAX - 5;
        raw.ids.insert(CollectionId(first), ());
        raw.ids.insert(CollectionId(first + 1), ());
        assert_eq!(cat.count_unused_id(first, raw).await.unwrap(), first + 2);

        // Two stored keys make the next step jump over the last usable ID.
        for id in [first + 2, first + 3] {
            let key = encode_key(&[], CollectionId(id), b"x").unwrap();
            storage.put(&key, b"old").await.unwrap();
        }
        let last = u32::MAX - 1;
        assert_eq!(cat.count_unused_id(first, raw).await.unwrap(), last);
        raw.ids.insert(CollectionId(last), ());
        let err = cat.count_unused_id(first, raw).await.unwrap_err();
        assert_eq!(err.to_string(), exhausted().to_string());
    }

    /// KEY-23: near the last id, the search by counts still finds the free ids that its
    /// steps passed over, and reports exhaustion only when there are none.
    #[tokio::test]
    async fn counting_finds_every_free_id_up_to_the_last() {
        let first = u32::MAX - 12;
        let used = |ids: &[u32]| {
            let ids = ids.to_vec();
            async move {
                let storage = Arc::new(InMemoryAdapter::new());
                let cat = Catalog::new(storage.clone(), vec![]);
                for id in ids {
                    let stray = encode_key(&[], CollectionId(id), b"x").unwrap();
                    storage.put(&stray, b"old").await.unwrap();
                }
                cat.count_unused_id(first, &cat.indexes().raw_ids).await
            }
        };
        assert_eq!(used(&[]).await.unwrap(), first);
        // Before exhaustion the second step doubles, skipping a free slot.
        assert_eq!(used(&[first, first + 1]).await.unwrap(), first + 3);
        let stepped_on = [0, 1, 3, 7].map(|offset| first + offset);
        assert_eq!(used(&stepped_on).await.unwrap(), first + 2);
        let last = u32::MAX - 1;
        let all_but_last: Vec<u32> = (first..last).collect();
        assert_eq!(used(&all_but_last).await.unwrap(), last);
        let all: Vec<u32> = (first..=last).collect();
        let err = used(&all).await.unwrap_err();
        assert_eq!(err.to_string(), exhausted().to_string());
    }

    #[tokio::test]
    async fn typed_registration_does_not_read_back_its_own_publication() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        #[derive(Default)]
        struct Store {
            inner: InMemoryAdapter,
            reads: AtomicUsize,
        }
        #[async_trait::async_trait]
        impl StorageAdapter for Store {
            async fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, StorageError> {
                self.reads.fetch_add(1, Ordering::Relaxed);
                self.inner.get(key).await
            }
            async fn put(&self, key: &[u8], value: &[u8]) -> Result<(), StorageError> {
                self.inner.put(key, value).await
            }
            async fn scan_prefix(
                &self,
                prefix: &[u8],
            ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, StorageError> {
                self.inner.scan_prefix(prefix).await
            }
            async fn delete(&self, key: &[u8]) -> Result<(), StorageError> {
                self.inner.delete(key).await
            }
        }
        let store = Arc::new(Store::default());
        let ty = CollectionType {
            id: TypeId::of::<Store>(),
            name: "Store",
            encoding: ValueEncoding::Json,
        };
        let cat = Catalog::new(store.clone(), vec![]);
        let id = cat.id_for_type(ty, "orders").await.unwrap().id;
        let expected = CollectionRecord {
            id,
            type_name: "Store".to_owned(),
            encoding: ValueEncoding::Json,
        };
        assert_eq!(
            cat.recorded("orders").await.unwrap().as_ref(),
            Some(&expected)
        );
        // Forward lookups before and under the allocation lock, one counter read, and a
        // last lookup once the counter is written.
        assert_eq!(store.reads.swap(0, Ordering::Relaxed), 4);
        let reopened = Catalog::new(store.clone(), vec![]);
        assert_eq!(reopened.id_for_type(ty, "orders").await.unwrap().id, id);
        assert_eq!(
            reopened.recorded("orders").await.unwrap().as_ref(),
            Some(&expected)
        );
        assert_eq!(store.reads.swap(0, Ordering::Relaxed), 1);
        let listed = Catalog::new(store.clone(), vec![]);
        assert_eq!(
            listed.list().await.unwrap(),
            vec![("orders".to_owned(), id)]
        );
        assert_eq!(listed.lookup_type(ty, "orders").await.unwrap(), Some(id));
        assert_eq!(
            listed.recorded("orders").await.unwrap().as_ref(),
            Some(&expected)
        );
        // Allocation, reopen and listing all learn the reverse mapping.
        // None should need another storage lookup to resolve that id.
        for catalog in [&cat, &reopened, &listed] {
            assert_eq!(
                catalog.name_for(id).await.unwrap().as_deref(),
                Some("orders")
            );
        }
        assert_eq!(store.reads.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn typed_reopen_warns_only_for_a_different_recorded_type() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tracing_subscriber::prelude::*;
        struct Warnings(Arc<AtomicUsize>);
        impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Warnings {
            fn on_event(
                &self,
                event: &tracing::Event<'_>,
                _: tracing_subscriber::layer::Context<'_, S>,
            ) {
                if event.metadata().level() == &tracing::Level::WARN
                    && event.metadata().target() == "prkdb::catalog"
                {
                    self.0.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
        let warnings = Arc::new(AtomicUsize::new(0));
        let subscriber = tracing_subscriber::registry().with(Warnings(warnings.clone()));
        let _guard = tracing::subscriber::set_default(subscriber);
        let storage = Arc::new(InMemoryAdapter::new());
        let original = Catalog::new(storage.clone(), vec![]);
        let ty = CollectionType {
            id: TypeId::of::<u64>(),
            name: "current::Orders",
            encoding: ValueEncoding::Json,
        };
        // Simulate immutable forward records from before this process opened.
        for (name, recorded, expected) in [
            ("untyped", "", 0),
            ("same", ty.name, 0),
            ("moved", "old::Orders", 1),
        ] {
            let id = original
                .allocate(name, recorded, ty.encoding)
                .await
                .unwrap();
            let reopened = Catalog::new(storage.clone(), vec![]);
            assert_eq!(reopened.id_for_type(ty, name).await.unwrap().id, id);
            assert_eq!(warnings.swap(0, Ordering::Relaxed), expected, "{name}");
        }

        // A competing allocator may publish after the first lookup. Stop
        // this caller at the lock, then publish the other writer's entry.
        let waiting = Catalog::new(storage.clone(), vec![]);
        let guard = original.lock.lock().await;
        let allocate = original.allocate("raced", "old::Orders", ty.encoding);
        tokio::pin!(allocate);
        assert!(futures::poll!(&mut allocate).is_pending());
        let resolve = waiting.id_for_type(ty, "raced");
        tokio::pin!(resolve);
        assert!(futures::poll!(&mut resolve).is_pending());
        drop(guard);
        let id = allocate.await.unwrap();
        assert_eq!(resolve.await.unwrap().id, id);
        assert_eq!(warnings.swap(0, Ordering::Relaxed), 1);
        assert_eq!(waiting.id_for_type(ty, "raced").await.unwrap().id, id);
        assert_eq!(warnings.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn registries_live_only_as_long_as_their_storage_owner() {
        let owner = AllocationLock::default();
        let registry = registry_for(&owner);
        let weak = Arc::downgrade(&registry);
        drop(registry);
        let next = registry_for(&owner);
        assert!(weak.ptr_eq(&Arc::downgrade(&next)));
        drop(next);
        drop(owner);

        // A subsequent registration prunes the expired owner, even when
        // no address is reused. Other live owners keep their registries.
        let other = AllocationLock::default();
        let live = registry_for(&other);
        assert!(weak.upgrade().is_none());
        assert!(Arc::ptr_eq(&live, &registry_for(&other)));
    }

    #[test]
    fn forward_entry_requires_an_id_encoding_and_valid_utf8() {
        let bare = [0, 0, 1, 2, 1];
        for end in 0..bare.len() {
            assert!(matches!(
                decode_forward(&bare[..end]),
                Err(StorageError::Corruption(_))
            ));
        }
        assert_eq!(
            decode_forward(&bare).unwrap(),
            CollectionRecord {
                id: CollectionId(258),
                encoding: ValueEncoding::Json,
                type_name: String::new(),
            }
        );
        for bad in [&[0, 0, 1, 2, 3][..], &[0, 0, 1, 2, 1, 255]] {
            assert!(matches!(
                decode_forward(bad),
                Err(StorageError::Corruption(_))
            ));
        }
    }

    #[tokio::test]
    async fn reverse_lookup_requires_a_matching_forward_id_after_reopen() {
        let storage = Arc::new(InMemoryAdapter::new());
        let original = Catalog::new(storage.clone(), vec![]);
        let id = original
            .allocate("orders", "app::Orders", ValueEncoding::Json)
            .await
            .unwrap();
        let wrong = CollectionId(id.0 + 1);
        storage
            .put(&original.reverse_key(wrong).unwrap(), b"orders")
            .await
            .unwrap();
        let reopened = Catalog::new(storage, vec![]);
        assert_eq!(reopened.name_for(wrong).await.unwrap(), None);
        assert_eq!(
            reopened.name_for(id).await.unwrap().as_deref(),
            Some("orders")
        );
        assert_eq!(
            reopened.recorded_type("orders").await.unwrap().as_deref(),
            Some("app::Orders")
        );
        assert_eq!(reopened.recorded_type("missing").await.unwrap(), None);
    }

    #[tokio::test]
    async fn only_typed_json_implies_ownership_without_a_marker() {
        for (encoding, owner, managed) in [
            (ValueEncoding::Json, "legacy::Item", true),
            (ValueEncoding::Json, "", false),
            (ValueEncoding::Bincode, "legacy::Item", false),
            (ValueEncoding::Unspecified, "legacy::Item", false),
            (ValueEncoding::Unspecified, "", false),
        ] {
            let storage = Arc::new(InMemoryAdapter::new());
            let cat = Catalog::new(storage.clone(), Vec::new());
            cat.allocate("items", owner, encoding).await.unwrap();
            assert_eq!(cat.is_indexed("items").await.unwrap(), managed);
            let key = cat.key(b"catalog/indexed/items").unwrap();
            assert_eq!(storage.get(&key).await.unwrap(), None);
            if encoding != ValueEncoding::Bincode {
                Catalog::new(storage.clone(), Vec::new())
                    .mark_indexed("items")
                    .await
                    .unwrap();
                assert_eq!(storage.get(&key).await.unwrap(), (!managed).then(Vec::new));
                assert!(cat.is_indexed("items").await.unwrap());
                assert!(Catalog::new(storage, Vec::new())
                    .is_indexed("items")
                    .await
                    .unwrap());
            }
        }
    }

    #[test]
    fn names_are_validated() {
        for ok in ["a", "users", "user_profile", "v2_items", &"a".repeat(64)] {
            assert!(Catalog::validate_name(ok).is_ok(), "{ok}");
        }
        for bad in [
            "",
            "Users",
            "1users",
            "_users",
            "user-profile",
            "a b",
            &"a".repeat(65),
        ] {
            assert!(Catalog::validate_name(bad).is_err(), "{bad}");
        }
    }

    #[tokio::test]
    async fn lookup_and_name_for_never_allocate() {
        let cat = Catalog::new(Arc::new(InMemoryAdapter::new()), b"ns".to_vec());
        assert_eq!(cat.lookup("users").await.unwrap(), None);
        assert_eq!(cat.lookup("Not Valid").await.unwrap(), None);
        assert_eq!(cat.name_for(CollectionId(1)).await.unwrap(), None);
        assert!(cat.list().await.unwrap().is_empty());

        let id = cat.id_for_name("users").await.unwrap();
        assert_eq!(id, CollectionId(1), "ids start at 1; 0 is the catalog's");
        assert_eq!(cat.lookup("users").await.unwrap(), Some(id));
        assert_eq!(cat.list().await.unwrap(), vec![("users".to_string(), id)]);
    }

    #[tokio::test]
    async fn a_reverse_entry_without_its_forward_entry_is_ignored() {
        let storage = Arc::new(InMemoryAdapter::new());
        let cat = Catalog::new(storage.clone(), Vec::new());
        // What a crash between the reverse and the forward write leaves.
        storage
            .put(&cat.reverse_key(CollectionId(1)).unwrap(), b"ghost")
            .await
            .unwrap();
        storage
            .put(&cat.key(NEXT_ENTRY).unwrap(), &2u32.to_be_bytes())
            .await
            .unwrap();

        assert_eq!(cat.name_for(CollectionId(1)).await.unwrap(), None);
        assert!(cat.list().await.unwrap().is_empty());
        assert_eq!(
            cat.id_for_name("ghost").await.unwrap(),
            CollectionId(2),
            "the wasted id is not reused"
        );
    }

    #[tokio::test]
    async fn catalogs_in_different_namespaces_are_independent() {
        let storage: Arc<dyn StorageAdapter> = Arc::new(InMemoryAdapter::new());
        let a = Catalog::new(storage.clone(), b"a".to_vec());
        let b = Catalog::new(storage, b"b".to_vec());
        a.id_for_name("x").await.unwrap();
        assert_eq!(b.lookup("x").await.unwrap(), None);
        assert_eq!(b.id_for_name("y").await.unwrap(), CollectionId(1));
    }

    /// A log applies queued puts in order even when their caller has gone. An allocation
    /// abandoned with its entry queued still lands, so the next one must return its id: two
    /// ids for one name would strand the records written under the first.
    #[tokio::test]
    async fn an_abandoned_allocation_that_lands_keeps_the_name() {
        use tokio::sync::{mpsc, oneshot, Semaphore};
        type Queued = (Vec<u8>, Vec<u8>, oneshot::Sender<()>);
        struct Log {
            inner: InMemoryAdapter,
            queue: mpsc::UnboundedSender<Queued>,
            barriers: Arc<Semaphore>,
        }
        #[async_trait::async_trait]
        impl StorageAdapter for Log {
            async fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, StorageError> {
                self.inner.get(key).await
            }
            async fn put(&self, key: &[u8], value: &[u8]) -> Result<(), StorageError> {
                let (done, applied) = oneshot::channel();
                self.queue
                    .send((key.to_vec(), value.to_vec(), done))
                    .unwrap();
                applied.await.unwrap();
                Ok(())
            }
            async fn delete(&self, key: &[u8]) -> Result<(), StorageError> {
                self.inner.delete(key).await
            }
            async fn barrier(&self) -> Result<(), StorageError> {
                self.barriers.add_permits(1);
                self.put(b"barrier", b"").await
            }
            fn allocation_lock(&self) -> Option<Arc<tokio::sync::Mutex<()>>> {
                self.inner.allocation_lock()
            }
        }
        let (queue, mut queued) = mpsc::unbounded_channel::<Queued>();
        let inner = InMemoryAdapter::new();
        let (reached, release) = (Arc::new(Semaphore::new(0)), Arc::new(Semaphore::new(0)));
        let writer = (inner.clone(), reached.clone(), release.clone());
        let mut writer_task = tokio::spawn(async move {
            let (inner, reached, release) = writer;
            let mut held = false;
            while let Some((key, value, done)) = queued.recv().await {
                if !held && key.ends_with(b"members") {
                    held = true;
                    reached.add_permits(1);
                    release.acquire().await.unwrap().forget();
                }
                inner.put(&key, &value).await.unwrap();
                done.send(()).ok(); // the caller may have gone
            }
        });
        let barriers = Arc::new(Semaphore::new(0));
        let log: Arc<dyn StorageAdapter> = Arc::new(Log {
            inner,
            queue,
            barriers: barriers.clone(),
        });
        let cat = Arc::new(Catalog::new(log.clone(), vec![]));
        // The queued write below requires ID 1. If every ID looks occupied,
        // the fallback search can scan the entire u32 range before queuing it.
        assert!(
            !cat.has_stored_keys(CollectionId(1)).await.unwrap(),
            "first collection ID must be free"
        );
        let allocate = || {
            let cat = cat.clone();
            tokio::spawn(async move { cat.id_for_name("members").await })
        };
        let mut abandoned = allocate();
        // A rejected operation can never signal its checkpoint. Observe the
        // tasks that must stay alive while we wait for each signal.
        tokio::select! {
            permit = reached.acquire() => permit.unwrap().forget(),
            result = &mut abandoned => panic!("allocation ended before the queued write: {result:?}"),
            result = &mut writer_task => panic!("writer ended before the queued write: {result:?}"),
        }
        abandoned.abort();
        assert!(abandoned.await.unwrap_err().is_cancelled());
        // A raw write to the abandoned id must not take it for one nobody will have (KEY-23).
        let mut raw = tokio::spawn(async move {
            let record = crate::keys::encode_key(&[], CollectionId(1), b"k").unwrap();
            let admitted = Catalog::admit_raw(&log, std::iter::once(&record[..]), "a test").await;
            admitted.map(|write| write.map(|write| write.finish(None, 1)))
        });
        tokio::select! {
            permit = barriers.acquire() => permit.unwrap().forget(),
            _ = &mut raw => panic!("raw admission ended before the allocation barrier"),
            result = &mut writer_task => panic!("writer ended before the allocation barrier: {result:?}"),
        }
        assert!(!raw.is_finished());
        let next = allocate();
        for _ in 0..100 {
            tokio::task::yield_now().await; // past its own checks, onto its first put
        }
        release.add_permits(1);
        assert_eq!(next.await.unwrap().unwrap(), CollectionId(1));
        let admitted_to_members = raw.await.unwrap().unwrap().is_some();
        assert!(admitted_to_members);

        // The next unallocated ID has no pending publication to wait for.
        let unallocated = CollectionId(cat.next_id().await.unwrap());
        let before = barriers.available_permits();
        assert_eq!(cat.claim_raw_id(unallocated).await.unwrap(), None);
        assert_eq!(barriers.available_permits(), before);
    }
}
