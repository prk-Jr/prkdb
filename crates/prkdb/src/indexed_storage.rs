#![allow(
    clippy::let_underscore_must_use,
    clippy::let_underscore_future,
    reason = "not yet audited for spec §8: phase 3 TXN-02"
)]
#![allow(clippy::type_complexity)]
//! # IndexedStorage - High-Performance Storage with Secondary Indexes
//!
//! This module provides a generic storage adapter with secondary index support,
//! enabling fast queries by any indexed field. Field indexes are derived from the stored
//! records and maintained under a per-collection write lock
//! ([`crate::index_maintenance`], KEY-02/KEY-04); it previously claimed **878K batch
//! writes/sec** and **894K indexed queries/sec** (see Performance below).
//!
//! ## Features
//!
//! - **Secondary indexes** - Query by any `#[index]` field, rebuilt from the records on
//!   first use after a restart; `#[index(unique)]` enforced on every write (`None` counts
//!   as a value: one record may hold it)
//! - **Full-text search** - Tokenized text search with ranking
//! - **Batch operations** - Optimized `insert_batch`, `delete_batch`, `upsert_batch`
//! - **Change notifications** - Subscribe to insert/delete events
//! - **Auto-sync** - Periodic index persistence to disk
//!
//! ## Storage backends
//!
//! A write of several records to a collection with a unique field needs a backend that
//! applies it completely or not at all ([`StorageAdapter::atomic_batches`]): the WAL,
//! in-memory, sled and SQLite adapters do. On any other it is refused with
//! [`StorageError::UnsupportedCapability`] before it changes anything.
//!
//! Once `IndexedStorage` has written a collection, the other write APIs (`CollectionHandle`,
//! the name-based record API, raw `PrkDb` writes) refuse it: they would bypass its indexes.
//!
//! ## Quick Start
//!
//! ```no_run
//! use prkdb::indexed_storage::IndexedStorage;
//! use prkdb::storage::InMemoryAdapter;
//! use prkdb_macros::Collection;
//! use serde::{Serialize, Deserialize};
//! use std::sync::Arc;
//!
//! #[derive(Collection, Serialize, Deserialize, Clone, Debug)]
//! struct User {
//!     #[id]
//!     id: String,
//!     #[index]
//!     email: String,
//!     #[index]
//!     role: String,
//! }
//!
//! #[tokio::main]
//! async fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     let storage = Arc::new(InMemoryAdapter::new());
//!     let db = IndexedStorage::new(storage);
//!
//!     // Insert a user
//!     let user = User {
//!         id: "1".into(),
//!         email: "alice@example.com".into(),
//!         role: "admin".into(),
//!     };
//!     db.insert(&user).await?;
//!
//!     // Query by index
//!     let admins: Vec<User> = db.query_by("role", &"admin").await?;
//!     println!("Found {} admins", admins.len());
//!
//!     // Batch insert (much faster than a loop; ratio unverified — see
//!     // docs/benchmarks/methodology.md)
//!     let users: Vec<User> = (0..1000).map(|i| User {
//!         id: i.to_string(),
//!         email: format!("user{}@example.com", i),
//!         role: "user".into(),
//!     }).collect();
//!     db.insert_batch(&users).await?;
//!
//!     Ok(())
//! }
//! ```
//!
//! ## Performance
//!
//! This table previously published four throughput figures (878K, 894K, 13K and 61K
//! ops/sec) that no benchmark in the repository produces, so there was no way to tell
//! whether they were still true — or ever were.
//!
//! Reproducible numbers live in `docs/benchmarks/methodology.md`, alongside the exact
//! command and hardware. Run `cargo bench -p prkdb --bench query_bench` for this module's
//! own figures on your machine, which is the only hardware whose numbers describe your
//! deployment.

use crate::catalog::{Allocation, Catalog, CollectionType};
use crate::index_maintenance::{
    self as im, encode_query_value, encode_string_prefix, index_values_of, CollectionIndex,
    CollectionWrites, IndexRegistry, IndexSpec, IndexValues, NextRecord, PendingWrite,
};
use crate::keys::{collection_prefix, encode_id, encode_key, encode_record_key, CollectionId};
use crate::storage::WalStorageAdapter;
use prkdb_types::collection::Collection;
use prkdb_types::error::StorageError;
use prkdb_types::index::Indexed;
use prkdb_types::storage::StorageAdapter;
use serde::{de::DeserializeOwned, Serialize};
use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::sync::Arc;
use tokio::sync::RwLock;

/// Type alias for backwards compatibility
pub type IndexedWalStorage = IndexedStorage<WalStorageAdapter>;

/// Persisted index file format
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct PersistedIndexes {
    /// Version for future migrations
    version: u32,
    /// Collection name -> index data
    collections: BTreeMap<String, MemoryIndex>,
}

impl Default for PersistedIndexes {
    fn default() -> Self {
        Self {
            version: 1,
            collections: BTreeMap::new(),
        }
    }
}

/// Index statistics for monitoring
#[derive(Debug, Clone, Default)]
pub struct IndexStats {
    /// Number of indexed fields
    pub field_count: usize,
    /// Total unique values across all fields
    pub unique_values: usize,
    /// Total entries (may have duplicates across indexes)
    pub total_entries: usize,
    /// Number of compound indexes
    pub compound_indexes: usize,
    /// Number of text/full-text indexes
    pub text_indexes: usize,
}

impl std::fmt::Display for IndexStats {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Fields: {} | Values: {} | Entries: {} | Compound: {} | Text: {}",
            self.field_count,
            self.unique_values,
            self.total_entries,
            self.compound_indexes,
            self.text_indexes
        )
    }
}

/// Compound and full-text indexes, and the saved-index-file shape. Field indexes live in
/// [`crate::index_maintenance`]; `indexes` here is only what `save_indexes` writes.
#[derive(Debug, Default, Clone, serde::Serialize, serde::Deserialize)]
struct MemoryIndex {
    /// field_name -> (indexed_value -> primary_keys)
    indexes: BTreeMap<String, BTreeMap<Vec<u8>, Vec<Vec<u8>>>>,
    /// compound_index_name -> (composite_value -> primary_keys)
    compound_indexes: BTreeMap<String, BTreeMap<Vec<u8>, Vec<Vec<u8>>>>,
    /// Full-text indexes: field_name -> (token -> primary_keys)
    text_indexes: BTreeMap<String, BTreeMap<String, Vec<Vec<u8>>>>,
}

impl MemoryIndex {
    fn new() -> Self {
        Self::default()
    }

    /// Add to compound index
    fn add_compound(&mut self, index_name: &str, composite_value: Vec<u8>, primary_key: Vec<u8>) {
        self.compound_indexes
            .entry(index_name.to_string())
            .or_default()
            .entry(composite_value)
            .or_default()
            .push(primary_key);
    }

    /// Remove from compound index
    #[allow(dead_code)]
    fn remove_compound(&mut self, index_name: &str, composite_value: &[u8], primary_key: &[u8]) {
        if let Some(idx) = self.compound_indexes.get_mut(index_name) {
            if let Some(keys) = idx.get_mut(composite_value) {
                keys.retain(|k| k != primary_key);
                if keys.is_empty() {
                    idx.remove(composite_value);
                }
            }
        }
    }

    /// Query compound index
    fn query_compound(&self, index_name: &str, composite_value: &[u8]) -> Vec<Vec<u8>> {
        self.compound_indexes
            .get(index_name)
            .and_then(|idx| idx.get(composite_value))
            .cloned()
            .unwrap_or_default()
    }

    /// Tokenize text into searchable tokens
    fn tokenize(text: &str) -> Vec<String> {
        text.to_lowercase()
            .split(|c: char| !c.is_alphanumeric())
            .filter(|s| !s.is_empty() && s.len() > 1)
            .map(|s| s.to_string())
            .collect()
    }

    /// Add text to full-text index
    fn add_text(&mut self, field: &str, text: &str, primary_key: &[u8]) {
        let tokens = Self::tokenize(text);
        let idx = self.text_indexes.entry(field.to_string()).or_default();
        for token in tokens {
            idx.entry(token).or_default().push(primary_key.to_vec());
        }
    }

    /// Remove text from full-text index
    #[allow(dead_code)]
    fn remove_text(&mut self, field: &str, text: &str, primary_key: &[u8]) {
        let tokens = Self::tokenize(text);
        if let Some(idx) = self.text_indexes.get_mut(field) {
            for token in tokens {
                if let Some(keys) = idx.get_mut(&token) {
                    keys.retain(|k| k != primary_key);
                    if keys.is_empty() {
                        idx.remove(&token);
                    }
                }
            }
        }
    }

    /// Search full-text index, returns primary keys ranked by match count
    fn search_text(&self, field: &str, query: &str) -> Vec<(Vec<u8>, usize)> {
        let tokens = Self::tokenize(query);
        let mut scores: std::collections::HashMap<Vec<u8>, usize> =
            std::collections::HashMap::new();

        if let Some(idx) = self.text_indexes.get(field) {
            for token in &tokens {
                if let Some(keys) = idx.get(token) {
                    for key in keys {
                        *scores.entry(key.clone()).or_default() += 1;
                    }
                }
            }
        }

        let mut results: Vec<_> = scores.into_iter().collect();
        results.sort_by_key(|(_, score)| Reverse(*score)); // Sort by score descending
        results
    }
}

/// Change event types for watch/subscribe
#[derive(Debug, Clone)]
pub enum ChangeEvent {
    /// Record inserted. `collection` is the persisted name, `id` the record's id as
    /// [`encode_id`](crate::keys::encode_id) writes it.
    Inserted {
        collection: String,
        id: Vec<u8>,
        data: Vec<u8>,
    },
    /// Record deleted (fields as for `Inserted`).
    Deleted { collection: String, id: Vec<u8> },
}

// =========================================================================
// QUERY BUILDER
// =========================================================================

/// Query execution plan for debugging and optimization
#[derive(Debug, Clone)]
pub struct QueryPlan {
    /// Type name being queried
    pub collection: String,
    /// Number of filters to apply
    pub filter_count: usize,
    /// Whether results are preloaded from index
    pub uses_preload: bool,
    /// Whether sorting is enabled
    pub has_ordering: bool,
    /// Limit on number of results
    pub limit: Option<usize>,
    /// Number of records to skip
    pub offset: usize,
    /// Human-readable execution plan
    pub description: String,
}

impl std::fmt::Display for QueryPlan {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        writeln!(f, "Query Plan for {}", self.collection)?;
        writeln!(f, "├─ Filters: {}", self.filter_count)?;
        writeln!(
            f,
            "├─ Uses Index: {}",
            if self.uses_preload {
                "Yes"
            } else {
                "No (full scan)"
            }
        )?;
        writeln!(
            f,
            "├─ Ordering: {}",
            if self.has_ordering { "Yes" } else { "No" }
        )?;
        writeln!(
            f,
            "├─ Limit: {}",
            self.limit
                .map(|n| n.to_string())
                .unwrap_or("None".to_string())
        )?;
        writeln!(f, "├─ Offset: {}", self.offset)?;
        writeln!(f, "└─ {}", self.description)?;
        Ok(())
    }
}

/// Query builder for fluent query construction
///
/// # Example
/// ```no_run
/// # use prkdb::indexed_storage::IndexedStorage;
/// # use prkdb::prelude::*;
/// # use prkdb::storage::InMemoryAdapter;
/// # use prkdb_types::collection::{Hooks, SoftDeletable, Timestamped, Validatable, ValidationError};
/// # use serde::{Deserialize, Serialize};
/// # use std::collections::HashMap;
/// # use std::sync::Arc;
/// # use std::time::Duration;
/// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
/// # struct User {
/// #     #[id]
/// #     id: u64,
/// #     #[index]
/// #     age: u32,
/// #     #[index]
/// #     name: String,
/// #     #[index]
/// #     role: String,
/// #     active: bool,
/// #     email_verified: bool,
/// #     deleted: bool,
/// #     salary: f64,
/// #     bio: String,
/// #     birth_date: u64,
/// #     created_at: u64,
/// #     updated_at: u64,
/// # }
/// # impl SoftDeletable for User {
/// #     fn is_deleted(&self) -> bool { self.deleted }
/// #     fn mark_deleted(&mut self) { self.deleted = true; }
/// #     fn restore(&mut self) { self.deleted = false; }
/// # }
/// # impl Timestamped for User {
/// #     fn created_at(&self) -> u64 { self.created_at }
/// #     fn updated_at(&self) -> u64 { self.updated_at }
/// #     fn set_created_at(&mut self, t: u64) { self.created_at = t; }
/// #     fn set_updated_at(&mut self, t: u64) { self.updated_at = t; }
/// # }
/// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
/// # struct Order {
/// #     #[id]
/// #     id: u64,
/// #     #[index]
/// #     user_id: u64,
/// #     total: f64,
/// # }
/// # fn sample_user() -> User {
/// #     User {
/// #         id: 1, age: 30, name: "Alice".into(), role: "admin".into(),
/// #         active: true, email_verified: true, deleted: false, salary: 100.0,
/// #         bio: "bio".into(), birth_date: 0, created_at: 0, updated_at: 0,
/// #     }
/// # }
/// # async fn demo(db: &mut IndexedStorage<InMemoryAdapter>)
/// #     -> Result<(), Box<dyn std::error::Error>> {
/// # let storage = Arc::new(InMemoryAdapter::new());
/// # let backup_storage = Arc::new(InMemoryAdapter::new());
/// # let user_id: u64 = 1;
/// # let now: u64 = 0;
/// # let user = sample_user();
/// # let new_user = sample_user();
/// # let old_user = sample_user();
/// # let updated_user = sample_user();
/// # let user1 = sample_user();
/// # let user2 = sample_user();
/// # let _ = (&storage, &backup_storage, &user_id, &now, &user, &new_user,
/// #          &old_user, &updated_user, &user1, &user2);
/// let users = db.query::<User>()
///     .filter(|u| u.age > 18)
///     .order_by(|u| u.created_at)
///     .take(10)
///     .collect().await?;
/// # Ok(())
/// # }
/// ```
pub struct QueryBuilder<'a, S: StorageAdapter, T> {
    storage: &'a IndexedStorage<S>,
    filters: Vec<Box<dyn Fn(&T) -> bool + 'a>>,
    order_fn: Option<Box<dyn Fn(&T, &T) -> std::cmp::Ordering + 'a>>,
    limit: Option<usize>,
    offset: usize,
    /// Pre-loaded records from indexed query (optional)
    preloaded: Option<Vec<T>>,
    _marker: std::marker::PhantomData<T>,
}

impl<'a, S: StorageAdapter + 'static, T> QueryBuilder<'a, S, T>
where
    T: prkdb_types::index::Indexed
        + prkdb_types::collection::Collection
        + serde::de::DeserializeOwned
        + Clone,
{
    /// Create a new query builder
    pub fn new(storage: &'a IndexedStorage<S>) -> Self {
        Self {
            storage,
            filters: Vec::new(),
            order_fn: None,
            limit: None,
            offset: 0,
            preloaded: None,
            _marker: std::marker::PhantomData,
        }
    }

    /// Filter records using a closure
    ///
    /// Can be chained multiple times. All filters are ANDed together.
    pub fn filter<F: Fn(&T) -> bool + 'a>(mut self, predicate: F) -> Self {
        self.filters.push(Box::new(predicate));
        self
    }

    /// Sort results by a key
    pub fn order_by<K: Ord, F: Fn(&T) -> K + 'a + Clone>(mut self, key_fn: F) -> Self {
        let key_fn_clone = key_fn.clone();
        self.order_fn = Some(Box::new(move |a, b| key_fn(a).cmp(&key_fn_clone(b))));
        self
    }

    /// Sort results by a key in descending order
    pub fn order_by_desc<K: Ord, F: Fn(&T) -> K + 'a + Clone>(mut self, key_fn: F) -> Self {
        let key_fn_clone = key_fn.clone();
        self.order_fn = Some(Box::new(move |a, b| key_fn_clone(b).cmp(&key_fn(a))));
        self
    }

    /// Limit the number of results
    pub fn take(mut self, n: usize) -> Self {
        self.limit = Some(n);
        self
    }

    /// Skip the first N results
    pub fn skip(mut self, n: usize) -> Self {
        self.offset = n;
        self
    }

    /// Cursor-based pagination: skip records until after the given ID
    ///
    /// More efficient than offset-based pagination for large datasets.
    /// Works by filtering out records with IDs <= the cursor.
    ///
    /// # Example
    /// ```no_run
    /// # use prkdb::indexed_storage::IndexedStorage;
    /// # use prkdb::prelude::*;
    /// # use prkdb::storage::InMemoryAdapter;
    /// # use prkdb_types::collection::{Hooks, SoftDeletable, Timestamped, Validatable, ValidationError};
    /// # use serde::{Deserialize, Serialize};
    /// # use std::collections::HashMap;
    /// # use std::sync::Arc;
    /// # use std::time::Duration;
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct User {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     age: u32,
    /// #     #[index]
    /// #     name: String,
    /// #     #[index]
    /// #     role: String,
    /// #     active: bool,
    /// #     email_verified: bool,
    /// #     deleted: bool,
    /// #     salary: f64,
    /// #     bio: String,
    /// #     birth_date: u64,
    /// #     created_at: u64,
    /// #     updated_at: u64,
    /// # }
    /// # impl SoftDeletable for User {
    /// #     fn is_deleted(&self) -> bool { self.deleted }
    /// #     fn mark_deleted(&mut self) { self.deleted = true; }
    /// #     fn restore(&mut self) { self.deleted = false; }
    /// # }
    /// # impl Timestamped for User {
    /// #     fn created_at(&self) -> u64 { self.created_at }
    /// #     fn updated_at(&self) -> u64 { self.updated_at }
    /// #     fn set_created_at(&mut self, t: u64) { self.created_at = t; }
    /// #     fn set_updated_at(&mut self, t: u64) { self.updated_at = t; }
    /// # }
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct Order {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     user_id: u64,
    /// #     total: f64,
    /// # }
    /// # fn sample_user() -> User {
    /// #     User {
    /// #         id: 1, age: 30, name: "Alice".into(), role: "admin".into(),
    /// #         active: true, email_verified: true, deleted: false, salary: 100.0,
    /// #         bio: "bio".into(), birth_date: 0, created_at: 0, updated_at: 0,
    /// #     }
    /// # }
    /// # async fn demo(db: &mut IndexedStorage<InMemoryAdapter>)
    /// #     -> Result<(), Box<dyn std::error::Error>> {
    /// # let storage = Arc::new(InMemoryAdapter::new());
    /// # let backup_storage = Arc::new(InMemoryAdapter::new());
    /// # let user_id: u64 = 1;
    /// # let now: u64 = 0;
    /// # let user = sample_user();
    /// # let new_user = sample_user();
    /// # let old_user = sample_user();
    /// # let updated_user = sample_user();
    /// # let user1 = sample_user();
    /// # let user2 = sample_user();
    /// # let _ = (&storage, &backup_storage, &user_id, &now, &user, &new_user,
    /// #          &old_user, &updated_user, &user1, &user2);
    /// // First page
    /// let page1 = db.query::<User>()
    ///     .order_by(|u| u.id)
    ///     .take(10)
    ///     .collect().await?;
    ///
    /// // Next page (using last item's ID as cursor)
    /// let last_id = page1.last().map(|u| u.id);
    /// let page2 = db.query::<User>()
    ///     .after(&last_id.unwrap())
    ///     .order_by(|u| u.id)
    ///     .take(10)
    ///     .collect().await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn after(self, cursor: &<T as Collection>::Id) -> Self
    where
        <T as Collection>::Id: Clone + PartialOrd + 'a,
    {
        let cursor_clone = cursor.clone();
        self.filter(move |r| r.id() > &cursor_clone)
    }

    /// Get a page of results with cursor-based pagination info
    ///
    /// Returns results along with the cursor for the next page.
    ///
    /// # Example
    /// ```no_run
    /// # use prkdb::indexed_storage::IndexedStorage;
    /// # use prkdb::prelude::*;
    /// # use prkdb::storage::InMemoryAdapter;
    /// # use prkdb_types::collection::{Hooks, SoftDeletable, Timestamped, Validatable, ValidationError};
    /// # use serde::{Deserialize, Serialize};
    /// # use std::collections::HashMap;
    /// # use std::sync::Arc;
    /// # use std::time::Duration;
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct User {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     age: u32,
    /// #     #[index]
    /// #     name: String,
    /// #     #[index]
    /// #     role: String,
    /// #     active: bool,
    /// #     email_verified: bool,
    /// #     deleted: bool,
    /// #     salary: f64,
    /// #     bio: String,
    /// #     birth_date: u64,
    /// #     created_at: u64,
    /// #     updated_at: u64,
    /// # }
    /// # impl SoftDeletable for User {
    /// #     fn is_deleted(&self) -> bool { self.deleted }
    /// #     fn mark_deleted(&mut self) { self.deleted = true; }
    /// #     fn restore(&mut self) { self.deleted = false; }
    /// # }
    /// # impl Timestamped for User {
    /// #     fn created_at(&self) -> u64 { self.created_at }
    /// #     fn updated_at(&self) -> u64 { self.updated_at }
    /// #     fn set_created_at(&mut self, t: u64) { self.created_at = t; }
    /// #     fn set_updated_at(&mut self, t: u64) { self.updated_at = t; }
    /// # }
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct Order {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     user_id: u64,
    /// #     total: f64,
    /// # }
    /// # fn sample_user() -> User {
    /// #     User {
    /// #         id: 1, age: 30, name: "Alice".into(), role: "admin".into(),
    /// #         active: true, email_verified: true, deleted: false, salary: 100.0,
    /// #         bio: "bio".into(), birth_date: 0, created_at: 0, updated_at: 0,
    /// #     }
    /// # }
    /// # async fn demo(db: &mut IndexedStorage<InMemoryAdapter>)
    /// #     -> Result<(), Box<dyn std::error::Error>> {
    /// # let storage = Arc::new(InMemoryAdapter::new());
    /// # let backup_storage = Arc::new(InMemoryAdapter::new());
    /// # let user_id: u64 = 1;
    /// # let now: u64 = 0;
    /// # let user = sample_user();
    /// # let new_user = sample_user();
    /// # let old_user = sample_user();
    /// # let updated_user = sample_user();
    /// # let user1 = sample_user();
    /// # let user2 = sample_user();
    /// # let _ = (&storage, &backup_storage, &user_id, &now, &user, &new_user,
    /// #          &old_user, &updated_user, &user1, &user2);
    /// let (users, next_cursor) = db.query::<User>()
    ///     .order_by(|u| u.id)
    ///     .paginate(10, None).await?;
    ///
    /// // Get next page
    /// if let Some(cursor) = next_cursor {
    ///     let (more, _) = db.query::<User>()
    ///         .order_by(|u| u.id)
    ///         .paginate(10, Some(cursor)).await?;
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn paginate(
        self,
        page_size: usize,
        cursor: Option<<T as Collection>::Id>,
    ) -> Result<(Vec<T>, Option<<T as Collection>::Id>), StorageError>
    where
        <T as Collection>::Id: Clone + PartialOrd + 'a,
    {
        // Apply cursor filter if provided
        let builder = if let Some(c) = cursor {
            self.after(&c)
        } else {
            self
        };

        // Fetch page_size + 1 to detect if there are more
        let results = builder.take(page_size + 1).collect().await?;

        // Check if there are more results
        let has_more = results.len() > page_size;
        let page: Vec<T> = results.into_iter().take(page_size).collect();

        // Get cursor for next page
        let next_cursor = if has_more {
            page.last().map(|r| r.id().clone())
        } else {
            None
        };

        Ok((page, next_cursor))
    }

    /// Explain the query execution plan without executing it
    ///
    /// # Example
    /// ```no_run
    /// # use prkdb::indexed_storage::IndexedStorage;
    /// # use prkdb::prelude::*;
    /// # use prkdb::storage::InMemoryAdapter;
    /// # use prkdb_types::collection::{Hooks, SoftDeletable, Timestamped, Validatable, ValidationError};
    /// # use serde::{Deserialize, Serialize};
    /// # use std::collections::HashMap;
    /// # use std::sync::Arc;
    /// # use std::time::Duration;
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct User {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     age: u32,
    /// #     #[index]
    /// #     name: String,
    /// #     #[index]
    /// #     role: String,
    /// #     active: bool,
    /// #     email_verified: bool,
    /// #     deleted: bool,
    /// #     salary: f64,
    /// #     bio: String,
    /// #     birth_date: u64,
    /// #     created_at: u64,
    /// #     updated_at: u64,
    /// # }
    /// # impl SoftDeletable for User {
    /// #     fn is_deleted(&self) -> bool { self.deleted }
    /// #     fn mark_deleted(&mut self) { self.deleted = true; }
    /// #     fn restore(&mut self) { self.deleted = false; }
    /// # }
    /// # impl Timestamped for User {
    /// #     fn created_at(&self) -> u64 { self.created_at }
    /// #     fn updated_at(&self) -> u64 { self.updated_at }
    /// #     fn set_created_at(&mut self, t: u64) { self.created_at = t; }
    /// #     fn set_updated_at(&mut self, t: u64) { self.updated_at = t; }
    /// # }
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct Order {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     user_id: u64,
    /// #     total: f64,
    /// # }
    /// # fn sample_user() -> User {
    /// #     User {
    /// #         id: 1, age: 30, name: "Alice".into(), role: "admin".into(),
    /// #         active: true, email_verified: true, deleted: false, salary: 100.0,
    /// #         bio: "bio".into(), birth_date: 0, created_at: 0, updated_at: 0,
    /// #     }
    /// # }
    /// # async fn demo(db: &mut IndexedStorage<InMemoryAdapter>)
    /// #     -> Result<(), Box<dyn std::error::Error>> {
    /// # let storage = Arc::new(InMemoryAdapter::new());
    /// # let backup_storage = Arc::new(InMemoryAdapter::new());
    /// # let user_id: u64 = 1;
    /// # let now: u64 = 0;
    /// # let user = sample_user();
    /// # let new_user = sample_user();
    /// # let old_user = sample_user();
    /// # let updated_user = sample_user();
    /// # let user1 = sample_user();
    /// # let user2 = sample_user();
    /// # let _ = (&storage, &backup_storage, &user_id, &now, &user, &new_user,
    /// #          &old_user, &updated_user, &user1, &user2);
    /// let plan = db.query::<User>()
    ///     .filter(|u| u.age > 18)
    ///     .take(10)
    ///     .explain();
    /// println!("{}", plan);  // Pretty-printed query plan
    /// # Ok(())
    /// # }
    /// ```
    pub fn explain(&self) -> QueryPlan {
        let collection = T::persisted_name().into_owned();
        let uses_preload = self.preloaded.is_some();

        let description = if uses_preload {
            format!(
                "Load {} preloaded records → Apply {} filters → {}",
                self.preloaded.as_ref().map(|v| v.len()).unwrap_or(0),
                self.filters.len(),
                if self.order_fn.is_some() {
                    "Sort → "
                } else {
                    ""
                },
            )
        } else {
            format!(
                "Full scan → Apply {} filters → {}Return results",
                self.filters.len(),
                if self.order_fn.is_some() {
                    "Sort → "
                } else {
                    ""
                },
            )
        };

        QueryPlan {
            collection,
            filter_count: self.filters.len(),
            uses_preload,
            has_ordering: self.order_fn.is_some(),
            limit: self.limit,
            offset: self.offset,
            description,
        }
    }

    /// Execute query and collect results
    pub async fn collect(self) -> Result<Vec<T>, StorageError> {
        // Get all records (or use preloaded if available)
        let mut records = match self.preloaded {
            Some(r) => r,
            None => self.storage.all::<T>().await?,
        };

        // Apply filters
        for filter in &self.filters {
            records.retain(|r| filter(r));
        }

        // Apply ordering
        if let Some(order_fn) = &self.order_fn {
            records.sort_by(|a, b| order_fn(a, b));
        }

        // Apply offset and limit
        let results: Vec<T> = records
            .into_iter()
            .skip(self.offset)
            .take(self.limit.unwrap_or(usize::MAX))
            .collect();

        Ok(results)
    }

    /// Execute query and get first result
    pub async fn first(mut self) -> Result<Option<T>, StorageError> {
        self.limit = Some(1);
        let results = self.collect().await?;
        Ok(results.into_iter().next())
    }

    /// Execute query and count results
    pub async fn count(self) -> Result<usize, StorageError> {
        let results = self.collect().await?;
        Ok(results.len())
    }

    /// Transform results into a different type (projection)
    pub fn select<U, F: Fn(T) -> U + 'a>(self, map_fn: F) -> MappedQueryBuilder<'a, S, T, U, F> {
        MappedQueryBuilder {
            inner: self,
            map_fn,
        }
    }

    /// Add computed fields to results
    ///
    /// # Example
    /// ```no_run
    /// # use prkdb::indexed_storage::IndexedStorage;
    /// # use prkdb::prelude::*;
    /// # use prkdb::storage::InMemoryAdapter;
    /// # use prkdb_types::collection::{Hooks, SoftDeletable, Timestamped, Validatable, ValidationError};
    /// # use serde::{Deserialize, Serialize};
    /// # use std::collections::HashMap;
    /// # use std::sync::Arc;
    /// # use std::time::Duration;
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct User {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     age: u32,
    /// #     #[index]
    /// #     name: String,
    /// #     #[index]
    /// #     role: String,
    /// #     active: bool,
    /// #     email_verified: bool,
    /// #     deleted: bool,
    /// #     salary: f64,
    /// #     bio: String,
    /// #     birth_date: u64,
    /// #     created_at: u64,
    /// #     updated_at: u64,
    /// # }
    /// # impl SoftDeletable for User {
    /// #     fn is_deleted(&self) -> bool { self.deleted }
    /// #     fn mark_deleted(&mut self) { self.deleted = true; }
    /// #     fn restore(&mut self) { self.deleted = false; }
    /// # }
    /// # impl Timestamped for User {
    /// #     fn created_at(&self) -> u64 { self.created_at }
    /// #     fn updated_at(&self) -> u64 { self.updated_at }
    /// #     fn set_created_at(&mut self, t: u64) { self.created_at = t; }
    /// #     fn set_updated_at(&mut self, t: u64) { self.updated_at = t; }
    /// # }
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct Order {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     user_id: u64,
    /// #     total: f64,
    /// # }
    /// # fn sample_user() -> User {
    /// #     User {
    /// #         id: 1, age: 30, name: "Alice".into(), role: "admin".into(),
    /// #         active: true, email_verified: true, deleted: false, salary: 100.0,
    /// #         bio: "bio".into(), birth_date: 0, created_at: 0, updated_at: 0,
    /// #     }
    /// # }
    /// # async fn demo(db: &mut IndexedStorage<InMemoryAdapter>)
    /// #     -> Result<(), Box<dyn std::error::Error>> {
    /// # let storage = Arc::new(InMemoryAdapter::new());
    /// # let backup_storage = Arc::new(InMemoryAdapter::new());
    /// # let user_id: u64 = 1;
    /// # let now: u64 = 0;
    /// # let user = sample_user();
    /// # let new_user = sample_user();
    /// # let old_user = sample_user();
    /// # let updated_user = sample_user();
    /// # let user1 = sample_user();
    /// # let user2 = sample_user();
    /// # let _ = (&storage, &backup_storage, &user_id, &now, &user, &new_user,
    /// #          &old_user, &updated_user, &user1, &user2);
    /// let users_with_age = db.query::<User>()
    ///     .with_computed(|user| {
    ///         let age_days = (now - user.birth_date) / 86400;
    ///         age_days
    ///     })
    ///     .await?;  // Vec<WithComputed<User, u64>>
    /// # Ok(())
    /// # }
    /// ```
    pub async fn with_computed<C, F>(
        self,
        compute_fn: F,
    ) -> Result<Vec<prkdb_types::collection::WithComputed<T, C>>, StorageError>
    where
        F: Fn(&T) -> C,
    {
        let records = self.collect().await?;
        Ok(records
            .into_iter()
            .map(|record| {
                let computed = compute_fn(&record);
                prkdb_types::collection::WithComputed::new(record, computed)
            })
            .collect())
    }

    /// Extract a single field from all records (like SQL SELECT column)
    ///
    /// # Example
    /// ```no_run
    /// # use prkdb::indexed_storage::IndexedStorage;
    /// # use prkdb::prelude::*;
    /// # use prkdb::storage::InMemoryAdapter;
    /// # use prkdb_types::collection::{Hooks, SoftDeletable, Timestamped, Validatable, ValidationError};
    /// # use serde::{Deserialize, Serialize};
    /// # use std::collections::HashMap;
    /// # use std::sync::Arc;
    /// # use std::time::Duration;
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct User {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     age: u32,
    /// #     #[index]
    /// #     name: String,
    /// #     #[index]
    /// #     role: String,
    /// #     active: bool,
    /// #     email_verified: bool,
    /// #     deleted: bool,
    /// #     salary: f64,
    /// #     bio: String,
    /// #     birth_date: u64,
    /// #     created_at: u64,
    /// #     updated_at: u64,
    /// # }
    /// # impl SoftDeletable for User {
    /// #     fn is_deleted(&self) -> bool { self.deleted }
    /// #     fn mark_deleted(&mut self) { self.deleted = true; }
    /// #     fn restore(&mut self) { self.deleted = false; }
    /// # }
    /// # impl Timestamped for User {
    /// #     fn created_at(&self) -> u64 { self.created_at }
    /// #     fn updated_at(&self) -> u64 { self.updated_at }
    /// #     fn set_created_at(&mut self, t: u64) { self.created_at = t; }
    /// #     fn set_updated_at(&mut self, t: u64) { self.updated_at = t; }
    /// # }
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct Order {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     user_id: u64,
    /// #     total: f64,
    /// # }
    /// # fn sample_user() -> User {
    /// #     User {
    /// #         id: 1, age: 30, name: "Alice".into(), role: "admin".into(),
    /// #         active: true, email_verified: true, deleted: false, salary: 100.0,
    /// #         bio: "bio".into(), birth_date: 0, created_at: 0, updated_at: 0,
    /// #     }
    /// # }
    /// # async fn demo(db: &mut IndexedStorage<InMemoryAdapter>)
    /// #     -> Result<(), Box<dyn std::error::Error>> {
    /// # let storage = Arc::new(InMemoryAdapter::new());
    /// # let backup_storage = Arc::new(InMemoryAdapter::new());
    /// # let user_id: u64 = 1;
    /// # let now: u64 = 0;
    /// # let user = sample_user();
    /// # let new_user = sample_user();
    /// # let old_user = sample_user();
    /// # let updated_user = sample_user();
    /// # let user1 = sample_user();
    /// # let user2 = sample_user();
    /// # let _ = (&storage, &backup_storage, &user_id, &now, &user, &new_user,
    /// #          &old_user, &updated_user, &user1, &user2);
    /// let names: Vec<String> = db.query::<User>()
    ///     .pluck(|u| u.name.clone())
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn pluck<V, F>(self, field_fn: F) -> Result<Vec<V>, StorageError>
    where
        F: Fn(&T) -> V,
    {
        let records = self.collect().await?;
        Ok(records.iter().map(field_fn).collect())
    }

    /// Partition records by a predicate
    ///
    /// Returns (matching, not_matching)
    ///
    /// # Example
    /// ```no_run
    /// # use prkdb::indexed_storage::IndexedStorage;
    /// # use prkdb::prelude::*;
    /// # use prkdb::storage::InMemoryAdapter;
    /// # use prkdb_types::collection::{Hooks, SoftDeletable, Timestamped, Validatable, ValidationError};
    /// # use serde::{Deserialize, Serialize};
    /// # use std::collections::HashMap;
    /// # use std::sync::Arc;
    /// # use std::time::Duration;
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct User {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     age: u32,
    /// #     #[index]
    /// #     name: String,
    /// #     #[index]
    /// #     role: String,
    /// #     active: bool,
    /// #     email_verified: bool,
    /// #     deleted: bool,
    /// #     salary: f64,
    /// #     bio: String,
    /// #     birth_date: u64,
    /// #     created_at: u64,
    /// #     updated_at: u64,
    /// # }
    /// # impl SoftDeletable for User {
    /// #     fn is_deleted(&self) -> bool { self.deleted }
    /// #     fn mark_deleted(&mut self) { self.deleted = true; }
    /// #     fn restore(&mut self) { self.deleted = false; }
    /// # }
    /// # impl Timestamped for User {
    /// #     fn created_at(&self) -> u64 { self.created_at }
    /// #     fn updated_at(&self) -> u64 { self.updated_at }
    /// #     fn set_created_at(&mut self, t: u64) { self.created_at = t; }
    /// #     fn set_updated_at(&mut self, t: u64) { self.updated_at = t; }
    /// # }
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct Order {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     user_id: u64,
    /// #     total: f64,
    /// # }
    /// # fn sample_user() -> User {
    /// #     User {
    /// #         id: 1, age: 30, name: "Alice".into(), role: "admin".into(),
    /// #         active: true, email_verified: true, deleted: false, salary: 100.0,
    /// #         bio: "bio".into(), birth_date: 0, created_at: 0, updated_at: 0,
    /// #     }
    /// # }
    /// # async fn demo(db: &mut IndexedStorage<InMemoryAdapter>)
    /// #     -> Result<(), Box<dyn std::error::Error>> {
    /// # let storage = Arc::new(InMemoryAdapter::new());
    /// # let backup_storage = Arc::new(InMemoryAdapter::new());
    /// # let user_id: u64 = 1;
    /// # let now: u64 = 0;
    /// # let user = sample_user();
    /// # let new_user = sample_user();
    /// # let old_user = sample_user();
    /// # let updated_user = sample_user();
    /// # let user1 = sample_user();
    /// # let user2 = sample_user();
    /// # let _ = (&storage, &backup_storage, &user_id, &now, &user, &new_user,
    /// #          &old_user, &updated_user, &user1, &user2);
    /// let (active, inactive) = db.query::<User>()
    ///     .partition(|u| u.active)
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn partition<F>(self, predicate: F) -> Result<(Vec<T>, Vec<T>), StorageError>
    where
        F: Fn(&T) -> bool,
    {
        let records = self.collect().await?;
        let (matching, not_matching): (Vec<T>, Vec<T>) = records.into_iter().partition(predicate);
        Ok((matching, not_matching))
    }

    /// Take records while predicate is true
    ///
    /// # Example
    /// ```no_run
    /// # use prkdb::indexed_storage::IndexedStorage;
    /// # use prkdb::prelude::*;
    /// # use prkdb::storage::InMemoryAdapter;
    /// # use prkdb_types::collection::{Hooks, SoftDeletable, Timestamped, Validatable, ValidationError};
    /// # use serde::{Deserialize, Serialize};
    /// # use std::collections::HashMap;
    /// # use std::sync::Arc;
    /// # use std::time::Duration;
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct User {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     age: u32,
    /// #     #[index]
    /// #     name: String,
    /// #     #[index]
    /// #     role: String,
    /// #     active: bool,
    /// #     email_verified: bool,
    /// #     deleted: bool,
    /// #     salary: f64,
    /// #     bio: String,
    /// #     birth_date: u64,
    /// #     created_at: u64,
    /// #     updated_at: u64,
    /// # }
    /// # impl SoftDeletable for User {
    /// #     fn is_deleted(&self) -> bool { self.deleted }
    /// #     fn mark_deleted(&mut self) { self.deleted = true; }
    /// #     fn restore(&mut self) { self.deleted = false; }
    /// # }
    /// # impl Timestamped for User {
    /// #     fn created_at(&self) -> u64 { self.created_at }
    /// #     fn updated_at(&self) -> u64 { self.updated_at }
    /// #     fn set_created_at(&mut self, t: u64) { self.created_at = t; }
    /// #     fn set_updated_at(&mut self, t: u64) { self.updated_at = t; }
    /// # }
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct Order {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     user_id: u64,
    /// #     total: f64,
    /// # }
    /// # fn sample_user() -> User {
    /// #     User {
    /// #         id: 1, age: 30, name: "Alice".into(), role: "admin".into(),
    /// #         active: true, email_verified: true, deleted: false, salary: 100.0,
    /// #         bio: "bio".into(), birth_date: 0, created_at: 0, updated_at: 0,
    /// #     }
    /// # }
    /// # async fn demo(db: &mut IndexedStorage<InMemoryAdapter>)
    /// #     -> Result<(), Box<dyn std::error::Error>> {
    /// # let storage = Arc::new(InMemoryAdapter::new());
    /// # let backup_storage = Arc::new(InMemoryAdapter::new());
    /// # let user_id: u64 = 1;
    /// # let now: u64 = 0;
    /// # let user = sample_user();
    /// # let new_user = sample_user();
    /// # let old_user = sample_user();
    /// # let updated_user = sample_user();
    /// # let user1 = sample_user();
    /// # let user2 = sample_user();
    /// # let _ = (&storage, &backup_storage, &user_id, &now, &user, &new_user,
    /// #          &old_user, &updated_user, &user1, &user2);
    /// let early_users = db.query::<User>()
    ///     .order_by(|u| u.id as i64)
    ///     .take_while(|u| u.id < 100)
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn take_while<F>(self, predicate: F) -> Result<Vec<T>, StorageError>
    where
        F: Fn(&T) -> bool,
    {
        let records = self.collect().await?;
        Ok(records.into_iter().take_while(predicate).collect())
    }

    /// Skip records while predicate is true
    ///
    /// # Example
    /// ```no_run
    /// # use prkdb::indexed_storage::IndexedStorage;
    /// # use prkdb::prelude::*;
    /// # use prkdb::storage::InMemoryAdapter;
    /// # use prkdb_types::collection::{Hooks, SoftDeletable, Timestamped, Validatable, ValidationError};
    /// # use serde::{Deserialize, Serialize};
    /// # use std::collections::HashMap;
    /// # use std::sync::Arc;
    /// # use std::time::Duration;
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct User {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     age: u32,
    /// #     #[index]
    /// #     name: String,
    /// #     #[index]
    /// #     role: String,
    /// #     active: bool,
    /// #     email_verified: bool,
    /// #     deleted: bool,
    /// #     salary: f64,
    /// #     bio: String,
    /// #     birth_date: u64,
    /// #     created_at: u64,
    /// #     updated_at: u64,
    /// # }
    /// # impl SoftDeletable for User {
    /// #     fn is_deleted(&self) -> bool { self.deleted }
    /// #     fn mark_deleted(&mut self) { self.deleted = true; }
    /// #     fn restore(&mut self) { self.deleted = false; }
    /// # }
    /// # impl Timestamped for User {
    /// #     fn created_at(&self) -> u64 { self.created_at }
    /// #     fn updated_at(&self) -> u64 { self.updated_at }
    /// #     fn set_created_at(&mut self, t: u64) { self.created_at = t; }
    /// #     fn set_updated_at(&mut self, t: u64) { self.updated_at = t; }
    /// # }
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct Order {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     user_id: u64,
    /// #     total: f64,
    /// # }
    /// # fn sample_user() -> User {
    /// #     User {
    /// #         id: 1, age: 30, name: "Alice".into(), role: "admin".into(),
    /// #         active: true, email_verified: true, deleted: false, salary: 100.0,
    /// #         bio: "bio".into(), birth_date: 0, created_at: 0, updated_at: 0,
    /// #     }
    /// # }
    /// # async fn demo(db: &mut IndexedStorage<InMemoryAdapter>)
    /// #     -> Result<(), Box<dyn std::error::Error>> {
    /// # let storage = Arc::new(InMemoryAdapter::new());
    /// # let backup_storage = Arc::new(InMemoryAdapter::new());
    /// # let user_id: u64 = 1;
    /// # let now: u64 = 0;
    /// # let user = sample_user();
    /// # let new_user = sample_user();
    /// # let old_user = sample_user();
    /// # let updated_user = sample_user();
    /// # let user1 = sample_user();
    /// # let user2 = sample_user();
    /// # let _ = (&storage, &backup_storage, &user_id, &now, &user, &new_user,
    /// #          &old_user, &updated_user, &user1, &user2);
    /// let later_users = db.query::<User>()
    ///     .order_by(|u| u.id as i64)
    ///     .skip_while(|u| u.id < 100)
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn skip_while<F>(self, predicate: F) -> Result<Vec<T>, StorageError>
    where
        F: Fn(&T) -> bool,
    {
        let records = self.collect().await?;
        Ok(records.into_iter().skip_while(predicate).collect())
    }

    /// Get distinct values by a key function
    ///
    /// # Example
    /// ```no_run
    /// # use prkdb::indexed_storage::IndexedStorage;
    /// # use prkdb::prelude::*;
    /// # use prkdb::storage::InMemoryAdapter;
    /// # use prkdb_types::collection::{Hooks, SoftDeletable, Timestamped, Validatable, ValidationError};
    /// # use serde::{Deserialize, Serialize};
    /// # use std::collections::HashMap;
    /// # use std::sync::Arc;
    /// # use std::time::Duration;
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct User {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     age: u32,
    /// #     #[index]
    /// #     name: String,
    /// #     #[index]
    /// #     role: String,
    /// #     active: bool,
    /// #     email_verified: bool,
    /// #     deleted: bool,
    /// #     salary: f64,
    /// #     bio: String,
    /// #     birth_date: u64,
    /// #     created_at: u64,
    /// #     updated_at: u64,
    /// # }
    /// # impl SoftDeletable for User {
    /// #     fn is_deleted(&self) -> bool { self.deleted }
    /// #     fn mark_deleted(&mut self) { self.deleted = true; }
    /// #     fn restore(&mut self) { self.deleted = false; }
    /// # }
    /// # impl Timestamped for User {
    /// #     fn created_at(&self) -> u64 { self.created_at }
    /// #     fn updated_at(&self) -> u64 { self.updated_at }
    /// #     fn set_created_at(&mut self, t: u64) { self.created_at = t; }
    /// #     fn set_updated_at(&mut self, t: u64) { self.updated_at = t; }
    /// # }
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct Order {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     user_id: u64,
    /// #     total: f64,
    /// # }
    /// # fn sample_user() -> User {
    /// #     User {
    /// #         id: 1, age: 30, name: "Alice".into(), role: "admin".into(),
    /// #         active: true, email_verified: true, deleted: false, salary: 100.0,
    /// #         bio: "bio".into(), birth_date: 0, created_at: 0, updated_at: 0,
    /// #     }
    /// # }
    /// # async fn demo(db: &mut IndexedStorage<InMemoryAdapter>)
    /// #     -> Result<(), Box<dyn std::error::Error>> {
    /// # let storage = Arc::new(InMemoryAdapter::new());
    /// # let backup_storage = Arc::new(InMemoryAdapter::new());
    /// # let user_id: u64 = 1;
    /// # let now: u64 = 0;
    /// # let user = sample_user();
    /// # let new_user = sample_user();
    /// # let old_user = sample_user();
    /// # let updated_user = sample_user();
    /// # let user1 = sample_user();
    /// # let user2 = sample_user();
    /// # let _ = (&storage, &backup_storage, &user_id, &now, &user, &new_user,
    /// #          &old_user, &updated_user, &user1, &user2);
    /// let unique_roles = db.query::<User>()
    ///     .distinct(|u| u.role.clone())
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn distinct<K, F>(self, key_fn: F) -> Result<Vec<K>, StorageError>
    where
        K: Eq + std::hash::Hash,
        F: Fn(&T) -> K,
    {
        let records = self.collect().await?;
        let mut seen = std::collections::HashSet::new();
        let mut result = Vec::new();
        for record in records {
            let key = key_fn(&record);
            if seen.insert(key) {
                result.push(key_fn(&record));
            }
        }
        Ok(result)
    }

    /// Group results by a key function
    ///
    /// # Example
    /// ```no_run
    /// # use prkdb::indexed_storage::IndexedStorage;
    /// # use prkdb::prelude::*;
    /// # use prkdb::storage::InMemoryAdapter;
    /// # use prkdb_types::collection::{Hooks, SoftDeletable, Timestamped, Validatable, ValidationError};
    /// # use serde::{Deserialize, Serialize};
    /// # use std::collections::HashMap;
    /// # use std::sync::Arc;
    /// # use std::time::Duration;
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct User {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     age: u32,
    /// #     #[index]
    /// #     name: String,
    /// #     #[index]
    /// #     role: String,
    /// #     active: bool,
    /// #     email_verified: bool,
    /// #     deleted: bool,
    /// #     salary: f64,
    /// #     bio: String,
    /// #     birth_date: u64,
    /// #     created_at: u64,
    /// #     updated_at: u64,
    /// # }
    /// # impl SoftDeletable for User {
    /// #     fn is_deleted(&self) -> bool { self.deleted }
    /// #     fn mark_deleted(&mut self) { self.deleted = true; }
    /// #     fn restore(&mut self) { self.deleted = false; }
    /// # }
    /// # impl Timestamped for User {
    /// #     fn created_at(&self) -> u64 { self.created_at }
    /// #     fn updated_at(&self) -> u64 { self.updated_at }
    /// #     fn set_created_at(&mut self, t: u64) { self.created_at = t; }
    /// #     fn set_updated_at(&mut self, t: u64) { self.updated_at = t; }
    /// # }
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct Order {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     user_id: u64,
    /// #     total: f64,
    /// # }
    /// # fn sample_user() -> User {
    /// #     User {
    /// #         id: 1, age: 30, name: "Alice".into(), role: "admin".into(),
    /// #         active: true, email_verified: true, deleted: false, salary: 100.0,
    /// #         bio: "bio".into(), birth_date: 0, created_at: 0, updated_at: 0,
    /// #     }
    /// # }
    /// # async fn demo(db: &mut IndexedStorage<InMemoryAdapter>)
    /// #     -> Result<(), Box<dyn std::error::Error>> {
    /// # let storage = Arc::new(InMemoryAdapter::new());
    /// # let backup_storage = Arc::new(InMemoryAdapter::new());
    /// # let user_id: u64 = 1;
    /// # let now: u64 = 0;
    /// # let user = sample_user();
    /// # let new_user = sample_user();
    /// # let old_user = sample_user();
    /// # let updated_user = sample_user();
    /// # let user1 = sample_user();
    /// # let user2 = sample_user();
    /// # let _ = (&storage, &backup_storage, &user_id, &now, &user, &new_user,
    /// #          &old_user, &updated_user, &user1, &user2);
    /// let by_role = db.query::<User>()
    ///     .group_by(|u| u.role.clone())
    ///     .await?;  // HashMap<String, Vec<User>>
    /// # Ok(())
    /// # }
    /// ```
    pub async fn group_by<K, F>(
        self,
        key_fn: F,
    ) -> Result<std::collections::HashMap<K, Vec<T>>, StorageError>
    where
        K: Eq + std::hash::Hash,
        F: Fn(&T) -> K,
    {
        let records = self.collect().await?;
        let mut groups: std::collections::HashMap<K, Vec<T>> = std::collections::HashMap::new();
        for record in records {
            let key = key_fn(&record);
            groups.entry(key).or_default().push(record);
        }
        Ok(groups)
    }

    /// Sum values by a key function (grouped aggregation)
    ///
    /// # Example
    /// ```no_run
    /// # use prkdb::indexed_storage::IndexedStorage;
    /// # use prkdb::prelude::*;
    /// # use prkdb::storage::InMemoryAdapter;
    /// # use prkdb_types::collection::{Hooks, SoftDeletable, Timestamped, Validatable, ValidationError};
    /// # use serde::{Deserialize, Serialize};
    /// # use std::collections::HashMap;
    /// # use std::sync::Arc;
    /// # use std::time::Duration;
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct User {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     age: u32,
    /// #     #[index]
    /// #     name: String,
    /// #     #[index]
    /// #     role: String,
    /// #     active: bool,
    /// #     email_verified: bool,
    /// #     deleted: bool,
    /// #     salary: f64,
    /// #     bio: String,
    /// #     birth_date: u64,
    /// #     created_at: u64,
    /// #     updated_at: u64,
    /// # }
    /// # impl SoftDeletable for User {
    /// #     fn is_deleted(&self) -> bool { self.deleted }
    /// #     fn mark_deleted(&mut self) { self.deleted = true; }
    /// #     fn restore(&mut self) { self.deleted = false; }
    /// # }
    /// # impl Timestamped for User {
    /// #     fn created_at(&self) -> u64 { self.created_at }
    /// #     fn updated_at(&self) -> u64 { self.updated_at }
    /// #     fn set_created_at(&mut self, t: u64) { self.created_at = t; }
    /// #     fn set_updated_at(&mut self, t: u64) { self.updated_at = t; }
    /// # }
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct Order {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     user_id: u64,
    /// #     total: f64,
    /// # }
    /// # fn sample_user() -> User {
    /// #     User {
    /// #         id: 1, age: 30, name: "Alice".into(), role: "admin".into(),
    /// #         active: true, email_verified: true, deleted: false, salary: 100.0,
    /// #         bio: "bio".into(), birth_date: 0, created_at: 0, updated_at: 0,
    /// #     }
    /// # }
    /// # async fn demo(db: &mut IndexedStorage<InMemoryAdapter>)
    /// #     -> Result<(), Box<dyn std::error::Error>> {
    /// # let storage = Arc::new(InMemoryAdapter::new());
    /// # let backup_storage = Arc::new(InMemoryAdapter::new());
    /// # let user_id: u64 = 1;
    /// # let now: u64 = 0;
    /// # let user = sample_user();
    /// # let new_user = sample_user();
    /// # let old_user = sample_user();
    /// # let updated_user = sample_user();
    /// # let user1 = sample_user();
    /// # let user2 = sample_user();
    /// # let _ = (&storage, &backup_storage, &user_id, &now, &user, &new_user,
    /// #          &old_user, &updated_user, &user1, &user2);
    /// let salaries_by_role = db.query::<User>()
    ///     .sum_by(|u| u.role.clone(), |u| u.salary)
    ///     .await?;  // HashMap<String, f64>
    /// # Ok(())
    /// # }
    /// ```
    pub async fn sum_by<K, V, KF, VF>(
        self,
        key_fn: KF,
        value_fn: VF,
    ) -> Result<std::collections::HashMap<K, V>, StorageError>
    where
        K: Eq + std::hash::Hash,
        V: std::ops::Add<Output = V> + Default + Copy,
        KF: Fn(&T) -> K,
        VF: Fn(&T) -> V,
    {
        let records = self.collect().await?;
        let mut sums: std::collections::HashMap<K, V> = std::collections::HashMap::new();
        for record in records {
            let key = key_fn(&record);
            let value = value_fn(&record);
            let entry = sums.entry(key).or_default();
            *entry = *entry + value;
        }
        Ok(sums)
    }

    /// Count records by a key function (grouped count)
    ///
    /// # Example
    /// ```no_run
    /// # use prkdb::indexed_storage::IndexedStorage;
    /// # use prkdb::prelude::*;
    /// # use prkdb::storage::InMemoryAdapter;
    /// # use prkdb_types::collection::{Hooks, SoftDeletable, Timestamped, Validatable, ValidationError};
    /// # use serde::{Deserialize, Serialize};
    /// # use std::collections::HashMap;
    /// # use std::sync::Arc;
    /// # use std::time::Duration;
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct User {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     age: u32,
    /// #     #[index]
    /// #     name: String,
    /// #     #[index]
    /// #     role: String,
    /// #     active: bool,
    /// #     email_verified: bool,
    /// #     deleted: bool,
    /// #     salary: f64,
    /// #     bio: String,
    /// #     birth_date: u64,
    /// #     created_at: u64,
    /// #     updated_at: u64,
    /// # }
    /// # impl SoftDeletable for User {
    /// #     fn is_deleted(&self) -> bool { self.deleted }
    /// #     fn mark_deleted(&mut self) { self.deleted = true; }
    /// #     fn restore(&mut self) { self.deleted = false; }
    /// # }
    /// # impl Timestamped for User {
    /// #     fn created_at(&self) -> u64 { self.created_at }
    /// #     fn updated_at(&self) -> u64 { self.updated_at }
    /// #     fn set_created_at(&mut self, t: u64) { self.created_at = t; }
    /// #     fn set_updated_at(&mut self, t: u64) { self.updated_at = t; }
    /// # }
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct Order {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     user_id: u64,
    /// #     total: f64,
    /// # }
    /// # fn sample_user() -> User {
    /// #     User {
    /// #         id: 1, age: 30, name: "Alice".into(), role: "admin".into(),
    /// #         active: true, email_verified: true, deleted: false, salary: 100.0,
    /// #         bio: "bio".into(), birth_date: 0, created_at: 0, updated_at: 0,
    /// #     }
    /// # }
    /// # async fn demo(db: &mut IndexedStorage<InMemoryAdapter>)
    /// #     -> Result<(), Box<dyn std::error::Error>> {
    /// # let storage = Arc::new(InMemoryAdapter::new());
    /// # let backup_storage = Arc::new(InMemoryAdapter::new());
    /// # let user_id: u64 = 1;
    /// # let now: u64 = 0;
    /// # let user = sample_user();
    /// # let new_user = sample_user();
    /// # let old_user = sample_user();
    /// # let updated_user = sample_user();
    /// # let user1 = sample_user();
    /// # let user2 = sample_user();
    /// # let _ = (&storage, &backup_storage, &user_id, &now, &user, &new_user,
    /// #          &old_user, &updated_user, &user1, &user2);
    /// let users_by_role = db.query::<User>()
    ///     .count_by(|u| u.role.clone())
    ///     .await?;  // HashMap<String, usize>
    /// # Ok(())
    /// # }
    /// ```
    pub async fn count_by<K, F>(
        self,
        key_fn: F,
    ) -> Result<std::collections::HashMap<K, usize>, StorageError>
    where
        K: Eq + std::hash::Hash,
        F: Fn(&T) -> K,
    {
        let records = self.collect().await?;
        let mut counts: std::collections::HashMap<K, usize> = std::collections::HashMap::new();
        for record in records {
            let key = key_fn(&record);
            *counts.entry(key).or_default() += 1;
        }
        Ok(counts)
    }

    /// Find minimum value by a field
    ///
    /// # Example
    /// ```no_run
    /// # use prkdb::indexed_storage::IndexedStorage;
    /// # use prkdb::prelude::*;
    /// # use prkdb::storage::InMemoryAdapter;
    /// # use prkdb_types::collection::{Hooks, SoftDeletable, Timestamped, Validatable, ValidationError};
    /// # use serde::{Deserialize, Serialize};
    /// # use std::collections::HashMap;
    /// # use std::sync::Arc;
    /// # use std::time::Duration;
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct User {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     age: u32,
    /// #     #[index]
    /// #     name: String,
    /// #     #[index]
    /// #     role: String,
    /// #     active: bool,
    /// #     email_verified: bool,
    /// #     deleted: bool,
    /// #     salary: f64,
    /// #     bio: String,
    /// #     birth_date: u64,
    /// #     created_at: u64,
    /// #     updated_at: u64,
    /// # }
    /// # impl SoftDeletable for User {
    /// #     fn is_deleted(&self) -> bool { self.deleted }
    /// #     fn mark_deleted(&mut self) { self.deleted = true; }
    /// #     fn restore(&mut self) { self.deleted = false; }
    /// # }
    /// # impl Timestamped for User {
    /// #     fn created_at(&self) -> u64 { self.created_at }
    /// #     fn updated_at(&self) -> u64 { self.updated_at }
    /// #     fn set_created_at(&mut self, t: u64) { self.created_at = t; }
    /// #     fn set_updated_at(&mut self, t: u64) { self.updated_at = t; }
    /// # }
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct Order {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     user_id: u64,
    /// #     total: f64,
    /// # }
    /// # fn sample_user() -> User {
    /// #     User {
    /// #         id: 1, age: 30, name: "Alice".into(), role: "admin".into(),
    /// #         active: true, email_verified: true, deleted: false, salary: 100.0,
    /// #         bio: "bio".into(), birth_date: 0, created_at: 0, updated_at: 0,
    /// #     }
    /// # }
    /// # async fn demo(db: &mut IndexedStorage<InMemoryAdapter>)
    /// #     -> Result<(), Box<dyn std::error::Error>> {
    /// # let storage = Arc::new(InMemoryAdapter::new());
    /// # let backup_storage = Arc::new(InMemoryAdapter::new());
    /// # let user_id: u64 = 1;
    /// # let now: u64 = 0;
    /// # let user = sample_user();
    /// # let new_user = sample_user();
    /// # let old_user = sample_user();
    /// # let updated_user = sample_user();
    /// # let user1 = sample_user();
    /// # let user2 = sample_user();
    /// # let _ = (&storage, &backup_storage, &user_id, &now, &user, &new_user,
    /// #          &old_user, &updated_user, &user1, &user2);
    /// let youngest = db.query::<User>()
    ///     .min_by(|u| u.age)
    ///     .await?;  // Option<User>
    /// # Ok(())
    /// # }
    /// ```
    pub async fn min_by<K, F>(self, key_fn: F) -> Result<Option<T>, StorageError>
    where
        K: Ord,
        F: Fn(&T) -> K,
    {
        let records = self.collect().await?;
        Ok(records.into_iter().min_by_key(|r| key_fn(r)))
    }

    /// Find maximum value by a field
    ///
    /// # Example
    /// ```no_run
    /// # use prkdb::indexed_storage::IndexedStorage;
    /// # use prkdb::prelude::*;
    /// # use prkdb::storage::InMemoryAdapter;
    /// # use prkdb_types::collection::{Hooks, SoftDeletable, Timestamped, Validatable, ValidationError};
    /// # use serde::{Deserialize, Serialize};
    /// # use std::collections::HashMap;
    /// # use std::sync::Arc;
    /// # use std::time::Duration;
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct User {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     age: u32,
    /// #     #[index]
    /// #     name: String,
    /// #     #[index]
    /// #     role: String,
    /// #     active: bool,
    /// #     email_verified: bool,
    /// #     deleted: bool,
    /// #     salary: f64,
    /// #     bio: String,
    /// #     birth_date: u64,
    /// #     created_at: u64,
    /// #     updated_at: u64,
    /// # }
    /// # impl SoftDeletable for User {
    /// #     fn is_deleted(&self) -> bool { self.deleted }
    /// #     fn mark_deleted(&mut self) { self.deleted = true; }
    /// #     fn restore(&mut self) { self.deleted = false; }
    /// # }
    /// # impl Timestamped for User {
    /// #     fn created_at(&self) -> u64 { self.created_at }
    /// #     fn updated_at(&self) -> u64 { self.updated_at }
    /// #     fn set_created_at(&mut self, t: u64) { self.created_at = t; }
    /// #     fn set_updated_at(&mut self, t: u64) { self.updated_at = t; }
    /// # }
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct Order {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     user_id: u64,
    /// #     total: f64,
    /// # }
    /// # fn sample_user() -> User {
    /// #     User {
    /// #         id: 1, age: 30, name: "Alice".into(), role: "admin".into(),
    /// #         active: true, email_verified: true, deleted: false, salary: 100.0,
    /// #         bio: "bio".into(), birth_date: 0, created_at: 0, updated_at: 0,
    /// #     }
    /// # }
    /// # async fn demo(db: &mut IndexedStorage<InMemoryAdapter>)
    /// #     -> Result<(), Box<dyn std::error::Error>> {
    /// # let storage = Arc::new(InMemoryAdapter::new());
    /// # let backup_storage = Arc::new(InMemoryAdapter::new());
    /// # let user_id: u64 = 1;
    /// # let now: u64 = 0;
    /// # let user = sample_user();
    /// # let new_user = sample_user();
    /// # let old_user = sample_user();
    /// # let updated_user = sample_user();
    /// # let user1 = sample_user();
    /// # let user2 = sample_user();
    /// # let _ = (&storage, &backup_storage, &user_id, &now, &user, &new_user,
    /// #          &old_user, &updated_user, &user1, &user2);
    /// let oldest = db.query::<User>()
    ///     .max_by(|u| u.age)
    ///     .await?;  // Option<User>
    /// # Ok(())
    /// # }
    /// ```
    pub async fn max_by<K, F>(self, key_fn: F) -> Result<Option<T>, StorageError>
    where
        K: Ord,
        F: Fn(&T) -> K,
    {
        let records = self.collect().await?;
        Ok(records.into_iter().max_by_key(|r| key_fn(r)))
    }

    /// Calculate average of a numeric field
    ///
    /// # Example
    /// ```no_run
    /// # use prkdb::indexed_storage::IndexedStorage;
    /// # use prkdb::prelude::*;
    /// # use prkdb::storage::InMemoryAdapter;
    /// # use prkdb_types::collection::{Hooks, SoftDeletable, Timestamped, Validatable, ValidationError};
    /// # use serde::{Deserialize, Serialize};
    /// # use std::collections::HashMap;
    /// # use std::sync::Arc;
    /// # use std::time::Duration;
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct User {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     age: u32,
    /// #     #[index]
    /// #     name: String,
    /// #     #[index]
    /// #     role: String,
    /// #     active: bool,
    /// #     email_verified: bool,
    /// #     deleted: bool,
    /// #     salary: f64,
    /// #     bio: String,
    /// #     birth_date: u64,
    /// #     created_at: u64,
    /// #     updated_at: u64,
    /// # }
    /// # impl SoftDeletable for User {
    /// #     fn is_deleted(&self) -> bool { self.deleted }
    /// #     fn mark_deleted(&mut self) { self.deleted = true; }
    /// #     fn restore(&mut self) { self.deleted = false; }
    /// # }
    /// # impl Timestamped for User {
    /// #     fn created_at(&self) -> u64 { self.created_at }
    /// #     fn updated_at(&self) -> u64 { self.updated_at }
    /// #     fn set_created_at(&mut self, t: u64) { self.created_at = t; }
    /// #     fn set_updated_at(&mut self, t: u64) { self.updated_at = t; }
    /// # }
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct Order {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     user_id: u64,
    /// #     total: f64,
    /// # }
    /// # fn sample_user() -> User {
    /// #     User {
    /// #         id: 1, age: 30, name: "Alice".into(), role: "admin".into(),
    /// #         active: true, email_verified: true, deleted: false, salary: 100.0,
    /// #         bio: "bio".into(), birth_date: 0, created_at: 0, updated_at: 0,
    /// #     }
    /// # }
    /// # async fn demo(db: &mut IndexedStorage<InMemoryAdapter>)
    /// #     -> Result<(), Box<dyn std::error::Error>> {
    /// # let storage = Arc::new(InMemoryAdapter::new());
    /// # let backup_storage = Arc::new(InMemoryAdapter::new());
    /// # let user_id: u64 = 1;
    /// # let now: u64 = 0;
    /// # let user = sample_user();
    /// # let new_user = sample_user();
    /// # let old_user = sample_user();
    /// # let updated_user = sample_user();
    /// # let user1 = sample_user();
    /// # let user2 = sample_user();
    /// # let _ = (&storage, &backup_storage, &user_id, &now, &user, &new_user,
    /// #          &old_user, &updated_user, &user1, &user2);
    /// let avg_age = db.query::<User>()
    ///     .avg_by(|u| u.age as f64)
    ///     .await?;  // Option<f64>
    /// # Ok(())
    /// # }
    /// ```
    pub async fn avg_by<F>(self, field_fn: F) -> Result<Option<f64>, StorageError>
    where
        F: Fn(&T) -> f64,
    {
        let records = self.collect().await?;
        if records.is_empty() {
            return Ok(None);
        }
        let sum: f64 = records.iter().map(&field_fn).sum();
        Ok(Some(sum / records.len() as f64))
    }

    /// Check if any record matches a predicate
    ///
    /// # Example
    /// ```no_run
    /// # use prkdb::indexed_storage::IndexedStorage;
    /// # use prkdb::prelude::*;
    /// # use prkdb::storage::InMemoryAdapter;
    /// # use prkdb_types::collection::{Hooks, SoftDeletable, Timestamped, Validatable, ValidationError};
    /// # use serde::{Deserialize, Serialize};
    /// # use std::collections::HashMap;
    /// # use std::sync::Arc;
    /// # use std::time::Duration;
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct User {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     age: u32,
    /// #     #[index]
    /// #     name: String,
    /// #     #[index]
    /// #     role: String,
    /// #     active: bool,
    /// #     email_verified: bool,
    /// #     deleted: bool,
    /// #     salary: f64,
    /// #     bio: String,
    /// #     birth_date: u64,
    /// #     created_at: u64,
    /// #     updated_at: u64,
    /// # }
    /// # impl SoftDeletable for User {
    /// #     fn is_deleted(&self) -> bool { self.deleted }
    /// #     fn mark_deleted(&mut self) { self.deleted = true; }
    /// #     fn restore(&mut self) { self.deleted = false; }
    /// # }
    /// # impl Timestamped for User {
    /// #     fn created_at(&self) -> u64 { self.created_at }
    /// #     fn updated_at(&self) -> u64 { self.updated_at }
    /// #     fn set_created_at(&mut self, t: u64) { self.created_at = t; }
    /// #     fn set_updated_at(&mut self, t: u64) { self.updated_at = t; }
    /// # }
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct Order {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     user_id: u64,
    /// #     total: f64,
    /// # }
    /// # fn sample_user() -> User {
    /// #     User {
    /// #         id: 1, age: 30, name: "Alice".into(), role: "admin".into(),
    /// #         active: true, email_verified: true, deleted: false, salary: 100.0,
    /// #         bio: "bio".into(), birth_date: 0, created_at: 0, updated_at: 0,
    /// #     }
    /// # }
    /// # async fn demo(db: &mut IndexedStorage<InMemoryAdapter>)
    /// #     -> Result<(), Box<dyn std::error::Error>> {
    /// # let storage = Arc::new(InMemoryAdapter::new());
    /// # let backup_storage = Arc::new(InMemoryAdapter::new());
    /// # let user_id: u64 = 1;
    /// # let now: u64 = 0;
    /// # let user = sample_user();
    /// # let new_user = sample_user();
    /// # let old_user = sample_user();
    /// # let updated_user = sample_user();
    /// # let user1 = sample_user();
    /// # let user2 = sample_user();
    /// # let _ = (&storage, &backup_storage, &user_id, &now, &user, &new_user,
    /// #          &old_user, &updated_user, &user1, &user2);
    /// let has_admin = db.query::<User>()
    ///     .any(|u| u.role == "admin")
    ///     .await?;  // bool
    /// # Ok(())
    /// # }
    /// ```
    pub async fn any<F>(self, predicate: F) -> Result<bool, StorageError>
    where
        F: Fn(&T) -> bool,
    {
        let records = self.collect().await?;
        Ok(records.iter().any(predicate))
    }

    /// Check if all records match a predicate
    ///
    /// # Example
    /// ```no_run
    /// # use prkdb::indexed_storage::IndexedStorage;
    /// # use prkdb::prelude::*;
    /// # use prkdb::storage::InMemoryAdapter;
    /// # use prkdb_types::collection::{Hooks, SoftDeletable, Timestamped, Validatable, ValidationError};
    /// # use serde::{Deserialize, Serialize};
    /// # use std::collections::HashMap;
    /// # use std::sync::Arc;
    /// # use std::time::Duration;
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct User {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     age: u32,
    /// #     #[index]
    /// #     name: String,
    /// #     #[index]
    /// #     role: String,
    /// #     active: bool,
    /// #     email_verified: bool,
    /// #     deleted: bool,
    /// #     salary: f64,
    /// #     bio: String,
    /// #     birth_date: u64,
    /// #     created_at: u64,
    /// #     updated_at: u64,
    /// # }
    /// # impl SoftDeletable for User {
    /// #     fn is_deleted(&self) -> bool { self.deleted }
    /// #     fn mark_deleted(&mut self) { self.deleted = true; }
    /// #     fn restore(&mut self) { self.deleted = false; }
    /// # }
    /// # impl Timestamped for User {
    /// #     fn created_at(&self) -> u64 { self.created_at }
    /// #     fn updated_at(&self) -> u64 { self.updated_at }
    /// #     fn set_created_at(&mut self, t: u64) { self.created_at = t; }
    /// #     fn set_updated_at(&mut self, t: u64) { self.updated_at = t; }
    /// # }
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct Order {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     user_id: u64,
    /// #     total: f64,
    /// # }
    /// # fn sample_user() -> User {
    /// #     User {
    /// #         id: 1, age: 30, name: "Alice".into(), role: "admin".into(),
    /// #         active: true, email_verified: true, deleted: false, salary: 100.0,
    /// #         bio: "bio".into(), birth_date: 0, created_at: 0, updated_at: 0,
    /// #     }
    /// # }
    /// # async fn demo(db: &mut IndexedStorage<InMemoryAdapter>)
    /// #     -> Result<(), Box<dyn std::error::Error>> {
    /// # let storage = Arc::new(InMemoryAdapter::new());
    /// # let backup_storage = Arc::new(InMemoryAdapter::new());
    /// # let user_id: u64 = 1;
    /// # let now: u64 = 0;
    /// # let user = sample_user();
    /// # let new_user = sample_user();
    /// # let old_user = sample_user();
    /// # let updated_user = sample_user();
    /// # let user1 = sample_user();
    /// # let user2 = sample_user();
    /// # let _ = (&storage, &backup_storage, &user_id, &now, &user, &new_user,
    /// #          &old_user, &updated_user, &user1, &user2);
    /// let all_active = db.query::<User>()
    ///     .all(|u| u.active)
    ///     .await?;  // bool
    /// # Ok(())
    /// # }
    /// ```
    pub async fn all<F>(self, predicate: F) -> Result<bool, StorageError>
    where
        F: Fn(&T) -> bool,
    {
        let records = self.collect().await?;
        Ok(records.iter().all(predicate))
    }

    /// Fold/reduce over records with initial value
    ///
    /// # Example
    /// ```no_run
    /// # use prkdb::indexed_storage::IndexedStorage;
    /// # use prkdb::prelude::*;
    /// # use prkdb::storage::InMemoryAdapter;
    /// # use prkdb_types::collection::{Hooks, SoftDeletable, Timestamped, Validatable, ValidationError};
    /// # use serde::{Deserialize, Serialize};
    /// # use std::collections::HashMap;
    /// # use std::sync::Arc;
    /// # use std::time::Duration;
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct User {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     age: u32,
    /// #     #[index]
    /// #     name: String,
    /// #     #[index]
    /// #     role: String,
    /// #     active: bool,
    /// #     email_verified: bool,
    /// #     deleted: bool,
    /// #     salary: f64,
    /// #     bio: String,
    /// #     birth_date: u64,
    /// #     created_at: u64,
    /// #     updated_at: u64,
    /// # }
    /// # impl SoftDeletable for User {
    /// #     fn is_deleted(&self) -> bool { self.deleted }
    /// #     fn mark_deleted(&mut self) { self.deleted = true; }
    /// #     fn restore(&mut self) { self.deleted = false; }
    /// # }
    /// # impl Timestamped for User {
    /// #     fn created_at(&self) -> u64 { self.created_at }
    /// #     fn updated_at(&self) -> u64 { self.updated_at }
    /// #     fn set_created_at(&mut self, t: u64) { self.created_at = t; }
    /// #     fn set_updated_at(&mut self, t: u64) { self.updated_at = t; }
    /// # }
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct Order {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     user_id: u64,
    /// #     total: f64,
    /// # }
    /// # fn sample_user() -> User {
    /// #     User {
    /// #         id: 1, age: 30, name: "Alice".into(), role: "admin".into(),
    /// #         active: true, email_verified: true, deleted: false, salary: 100.0,
    /// #         bio: "bio".into(), birth_date: 0, created_at: 0, updated_at: 0,
    /// #     }
    /// # }
    /// # async fn demo(db: &mut IndexedStorage<InMemoryAdapter>)
    /// #     -> Result<(), Box<dyn std::error::Error>> {
    /// # let storage = Arc::new(InMemoryAdapter::new());
    /// # let backup_storage = Arc::new(InMemoryAdapter::new());
    /// # let user_id: u64 = 1;
    /// # let now: u64 = 0;
    /// # let user = sample_user();
    /// # let new_user = sample_user();
    /// # let old_user = sample_user();
    /// # let updated_user = sample_user();
    /// # let user1 = sample_user();
    /// # let user2 = sample_user();
    /// # let _ = (&storage, &backup_storage, &user_id, &now, &user, &new_user,
    /// #          &old_user, &updated_user, &user1, &user2);
    /// let total_salary = db.query::<User>()
    ///     .fold(0.0, |acc, u| acc + u.salary)
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn fold<B, F>(self, init: B, fold_fn: F) -> Result<B, StorageError>
    where
        F: Fn(B, &T) -> B,
    {
        let records = self.collect().await?;
        Ok(records.iter().fold(init, fold_fn))
    }

    /// Get a random sample of records
    ///
    /// # Example
    /// ```no_run
    /// # use prkdb::indexed_storage::IndexedStorage;
    /// # use prkdb::prelude::*;
    /// # use prkdb::storage::InMemoryAdapter;
    /// # use prkdb_types::collection::{Hooks, SoftDeletable, Timestamped, Validatable, ValidationError};
    /// # use serde::{Deserialize, Serialize};
    /// # use std::collections::HashMap;
    /// # use std::sync::Arc;
    /// # use std::time::Duration;
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct User {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     age: u32,
    /// #     #[index]
    /// #     name: String,
    /// #     #[index]
    /// #     role: String,
    /// #     active: bool,
    /// #     email_verified: bool,
    /// #     deleted: bool,
    /// #     salary: f64,
    /// #     bio: String,
    /// #     birth_date: u64,
    /// #     created_at: u64,
    /// #     updated_at: u64,
    /// # }
    /// # impl SoftDeletable for User {
    /// #     fn is_deleted(&self) -> bool { self.deleted }
    /// #     fn mark_deleted(&mut self) { self.deleted = true; }
    /// #     fn restore(&mut self) { self.deleted = false; }
    /// # }
    /// # impl Timestamped for User {
    /// #     fn created_at(&self) -> u64 { self.created_at }
    /// #     fn updated_at(&self) -> u64 { self.updated_at }
    /// #     fn set_created_at(&mut self, t: u64) { self.created_at = t; }
    /// #     fn set_updated_at(&mut self, t: u64) { self.updated_at = t; }
    /// # }
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct Order {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     user_id: u64,
    /// #     total: f64,
    /// # }
    /// # fn sample_user() -> User {
    /// #     User {
    /// #         id: 1, age: 30, name: "Alice".into(), role: "admin".into(),
    /// #         active: true, email_verified: true, deleted: false, salary: 100.0,
    /// #         bio: "bio".into(), birth_date: 0, created_at: 0, updated_at: 0,
    /// #     }
    /// # }
    /// # async fn demo(db: &mut IndexedStorage<InMemoryAdapter>)
    /// #     -> Result<(), Box<dyn std::error::Error>> {
    /// # let storage = Arc::new(InMemoryAdapter::new());
    /// # let backup_storage = Arc::new(InMemoryAdapter::new());
    /// # let user_id: u64 = 1;
    /// # let now: u64 = 0;
    /// # let user = sample_user();
    /// # let new_user = sample_user();
    /// # let old_user = sample_user();
    /// # let updated_user = sample_user();
    /// # let user1 = sample_user();
    /// # let user2 = sample_user();
    /// # let _ = (&storage, &backup_storage, &user_id, &now, &user, &new_user,
    /// #          &old_user, &updated_user, &user1, &user2);
    /// let sample = db.query::<User>()
    ///     .sample(5)
    ///     .await?;  // 5 random users
    /// # Ok(())
    /// # }
    /// ```
    pub async fn sample(self, n: usize) -> Result<Vec<T>, StorageError> {
        use std::collections::hash_map::DefaultHasher;
        use std::hash::{Hash, Hasher};

        let mut records = self.collect().await?;

        // Simple shuffle using record index as seed
        let len = records.len();
        if len <= n {
            return Ok(records);
        }

        // Fisher-Yates shuffle (simplified)
        for i in (1..len).rev() {
            let mut hasher = DefaultHasher::new();
            i.hash(&mut hasher);
            let j = (hasher.finish() as usize) % (i + 1);
            records.swap(i, j);
        }

        records.truncate(n);
        Ok(records)
    }

    /// Get last matching record
    ///
    /// # Example
    /// ```no_run
    /// # use prkdb::indexed_storage::IndexedStorage;
    /// # use prkdb::prelude::*;
    /// # use prkdb::storage::InMemoryAdapter;
    /// # use prkdb_types::collection::{Hooks, SoftDeletable, Timestamped, Validatable, ValidationError};
    /// # use serde::{Deserialize, Serialize};
    /// # use std::collections::HashMap;
    /// # use std::sync::Arc;
    /// # use std::time::Duration;
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct User {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     age: u32,
    /// #     #[index]
    /// #     name: String,
    /// #     #[index]
    /// #     role: String,
    /// #     active: bool,
    /// #     email_verified: bool,
    /// #     deleted: bool,
    /// #     salary: f64,
    /// #     bio: String,
    /// #     birth_date: u64,
    /// #     created_at: u64,
    /// #     updated_at: u64,
    /// # }
    /// # impl SoftDeletable for User {
    /// #     fn is_deleted(&self) -> bool { self.deleted }
    /// #     fn mark_deleted(&mut self) { self.deleted = true; }
    /// #     fn restore(&mut self) { self.deleted = false; }
    /// # }
    /// # impl Timestamped for User {
    /// #     fn created_at(&self) -> u64 { self.created_at }
    /// #     fn updated_at(&self) -> u64 { self.updated_at }
    /// #     fn set_created_at(&mut self, t: u64) { self.created_at = t; }
    /// #     fn set_updated_at(&mut self, t: u64) { self.updated_at = t; }
    /// # }
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct Order {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     user_id: u64,
    /// #     total: f64,
    /// # }
    /// # fn sample_user() -> User {
    /// #     User {
    /// #         id: 1, age: 30, name: "Alice".into(), role: "admin".into(),
    /// #         active: true, email_verified: true, deleted: false, salary: 100.0,
    /// #         bio: "bio".into(), birth_date: 0, created_at: 0, updated_at: 0,
    /// #     }
    /// # }
    /// # async fn demo(db: &mut IndexedStorage<InMemoryAdapter>)
    /// #     -> Result<(), Box<dyn std::error::Error>> {
    /// # let storage = Arc::new(InMemoryAdapter::new());
    /// # let backup_storage = Arc::new(InMemoryAdapter::new());
    /// # let user_id: u64 = 1;
    /// # let now: u64 = 0;
    /// # let user = sample_user();
    /// # let new_user = sample_user();
    /// # let old_user = sample_user();
    /// # let updated_user = sample_user();
    /// # let user1 = sample_user();
    /// # let user2 = sample_user();
    /// # let _ = (&storage, &backup_storage, &user_id, &now, &user, &new_user,
    /// #          &old_user, &updated_user, &user1, &user2);
    /// let last_admin = db.query::<User>()
    ///     .filter(|u| u.role == "admin")
    ///     .last()
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn last(self) -> Result<Option<T>, StorageError> {
        let records = self.collect().await?;
        Ok(records.into_iter().last())
    }

    /// Process records in chunks/batches
    ///
    /// Returns Vec of Vec where each inner Vec has at most `size` elements.
    ///
    /// # Example
    /// ```no_run
    /// # use prkdb::indexed_storage::IndexedStorage;
    /// # use prkdb::prelude::*;
    /// # use prkdb::storage::InMemoryAdapter;
    /// # use prkdb_types::collection::{Hooks, SoftDeletable, Timestamped, Validatable, ValidationError};
    /// # use serde::{Deserialize, Serialize};
    /// # use std::collections::HashMap;
    /// # use std::sync::Arc;
    /// # use std::time::Duration;
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct User {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     age: u32,
    /// #     #[index]
    /// #     name: String,
    /// #     #[index]
    /// #     role: String,
    /// #     active: bool,
    /// #     email_verified: bool,
    /// #     deleted: bool,
    /// #     salary: f64,
    /// #     bio: String,
    /// #     birth_date: u64,
    /// #     created_at: u64,
    /// #     updated_at: u64,
    /// # }
    /// # impl SoftDeletable for User {
    /// #     fn is_deleted(&self) -> bool { self.deleted }
    /// #     fn mark_deleted(&mut self) { self.deleted = true; }
    /// #     fn restore(&mut self) { self.deleted = false; }
    /// # }
    /// # impl Timestamped for User {
    /// #     fn created_at(&self) -> u64 { self.created_at }
    /// #     fn updated_at(&self) -> u64 { self.updated_at }
    /// #     fn set_created_at(&mut self, t: u64) { self.created_at = t; }
    /// #     fn set_updated_at(&mut self, t: u64) { self.updated_at = t; }
    /// # }
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct Order {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     user_id: u64,
    /// #     total: f64,
    /// # }
    /// # fn sample_user() -> User {
    /// #     User {
    /// #         id: 1, age: 30, name: "Alice".into(), role: "admin".into(),
    /// #         active: true, email_verified: true, deleted: false, salary: 100.0,
    /// #         bio: "bio".into(), birth_date: 0, created_at: 0, updated_at: 0,
    /// #     }
    /// # }
    /// # async fn demo(db: &mut IndexedStorage<InMemoryAdapter>)
    /// #     -> Result<(), Box<dyn std::error::Error>> {
    /// # let storage = Arc::new(InMemoryAdapter::new());
    /// # let backup_storage = Arc::new(InMemoryAdapter::new());
    /// # let user_id: u64 = 1;
    /// # let now: u64 = 0;
    /// # let user = sample_user();
    /// # let new_user = sample_user();
    /// # let old_user = sample_user();
    /// # let updated_user = sample_user();
    /// # let user1 = sample_user();
    /// # let user2 = sample_user();
    /// # let _ = (&storage, &backup_storage, &user_id, &now, &user, &new_user,
    /// #          &old_user, &updated_user, &user1, &user2);
    /// let chunks = db.query::<User>()
    ///     .chunks(10)
    ///     .await?;  // Vec<Vec<User>>, each with up to 10 users
    /// # Ok(())
    /// # }
    /// ```
    pub async fn chunks(self, size: usize) -> Result<Vec<Vec<T>>, StorageError> {
        let records = self.collect().await?;
        Ok(records.chunks(size).map(|c| c.to_vec()).collect())
    }

    /// Add index to each record (like enumerate)
    ///
    /// # Example
    /// ```no_run
    /// # use prkdb::indexed_storage::IndexedStorage;
    /// # use prkdb::prelude::*;
    /// # use prkdb::storage::InMemoryAdapter;
    /// # use prkdb_types::collection::{Hooks, SoftDeletable, Timestamped, Validatable, ValidationError};
    /// # use serde::{Deserialize, Serialize};
    /// # use std::collections::HashMap;
    /// # use std::sync::Arc;
    /// # use std::time::Duration;
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct User {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     age: u32,
    /// #     #[index]
    /// #     name: String,
    /// #     #[index]
    /// #     role: String,
    /// #     active: bool,
    /// #     email_verified: bool,
    /// #     deleted: bool,
    /// #     salary: f64,
    /// #     bio: String,
    /// #     birth_date: u64,
    /// #     created_at: u64,
    /// #     updated_at: u64,
    /// # }
    /// # impl SoftDeletable for User {
    /// #     fn is_deleted(&self) -> bool { self.deleted }
    /// #     fn mark_deleted(&mut self) { self.deleted = true; }
    /// #     fn restore(&mut self) { self.deleted = false; }
    /// # }
    /// # impl Timestamped for User {
    /// #     fn created_at(&self) -> u64 { self.created_at }
    /// #     fn updated_at(&self) -> u64 { self.updated_at }
    /// #     fn set_created_at(&mut self, t: u64) { self.created_at = t; }
    /// #     fn set_updated_at(&mut self, t: u64) { self.updated_at = t; }
    /// # }
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct Order {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     user_id: u64,
    /// #     total: f64,
    /// # }
    /// # fn sample_user() -> User {
    /// #     User {
    /// #         id: 1, age: 30, name: "Alice".into(), role: "admin".into(),
    /// #         active: true, email_verified: true, deleted: false, salary: 100.0,
    /// #         bio: "bio".into(), birth_date: 0, created_at: 0, updated_at: 0,
    /// #     }
    /// # }
    /// # async fn demo(db: &mut IndexedStorage<InMemoryAdapter>)
    /// #     -> Result<(), Box<dyn std::error::Error>> {
    /// # let storage = Arc::new(InMemoryAdapter::new());
    /// # let backup_storage = Arc::new(InMemoryAdapter::new());
    /// # let user_id: u64 = 1;
    /// # let now: u64 = 0;
    /// # let user = sample_user();
    /// # let new_user = sample_user();
    /// # let old_user = sample_user();
    /// # let updated_user = sample_user();
    /// # let user1 = sample_user();
    /// # let user2 = sample_user();
    /// # let _ = (&storage, &backup_storage, &user_id, &now, &user, &new_user,
    /// #          &old_user, &updated_user, &user1, &user2);
    /// let indexed = db.query::<User>()
    ///     .enumerate()
    ///     .await?;  // Vec<(usize, User)>
    /// # Ok(())
    /// # }
    /// ```
    pub async fn enumerate(self) -> Result<Vec<(usize, T)>, StorageError> {
        let records = self.collect().await?;
        Ok(records.into_iter().enumerate().collect())
    }

    /// Remove consecutive duplicates by key
    ///
    /// # Example
    /// ```no_run
    /// # use prkdb::indexed_storage::IndexedStorage;
    /// # use prkdb::prelude::*;
    /// # use prkdb::storage::InMemoryAdapter;
    /// # use prkdb_types::collection::{Hooks, SoftDeletable, Timestamped, Validatable, ValidationError};
    /// # use serde::{Deserialize, Serialize};
    /// # use std::collections::HashMap;
    /// # use std::sync::Arc;
    /// # use std::time::Duration;
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct User {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     age: u32,
    /// #     #[index]
    /// #     name: String,
    /// #     #[index]
    /// #     role: String,
    /// #     active: bool,
    /// #     email_verified: bool,
    /// #     deleted: bool,
    /// #     salary: f64,
    /// #     bio: String,
    /// #     birth_date: u64,
    /// #     created_at: u64,
    /// #     updated_at: u64,
    /// # }
    /// # impl SoftDeletable for User {
    /// #     fn is_deleted(&self) -> bool { self.deleted }
    /// #     fn mark_deleted(&mut self) { self.deleted = true; }
    /// #     fn restore(&mut self) { self.deleted = false; }
    /// # }
    /// # impl Timestamped for User {
    /// #     fn created_at(&self) -> u64 { self.created_at }
    /// #     fn updated_at(&self) -> u64 { self.updated_at }
    /// #     fn set_created_at(&mut self, t: u64) { self.created_at = t; }
    /// #     fn set_updated_at(&mut self, t: u64) { self.updated_at = t; }
    /// # }
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct Order {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     user_id: u64,
    /// #     total: f64,
    /// # }
    /// # fn sample_user() -> User {
    /// #     User {
    /// #         id: 1, age: 30, name: "Alice".into(), role: "admin".into(),
    /// #         active: true, email_verified: true, deleted: false, salary: 100.0,
    /// #         bio: "bio".into(), birth_date: 0, created_at: 0, updated_at: 0,
    /// #     }
    /// # }
    /// # async fn demo(db: &mut IndexedStorage<InMemoryAdapter>)
    /// #     -> Result<(), Box<dyn std::error::Error>> {
    /// # let storage = Arc::new(InMemoryAdapter::new());
    /// # let backup_storage = Arc::new(InMemoryAdapter::new());
    /// # let user_id: u64 = 1;
    /// # let now: u64 = 0;
    /// # let user = sample_user();
    /// # let new_user = sample_user();
    /// # let old_user = sample_user();
    /// # let updated_user = sample_user();
    /// # let user1 = sample_user();
    /// # let user2 = sample_user();
    /// # let _ = (&storage, &backup_storage, &user_id, &now, &user, &new_user,
    /// #          &old_user, &updated_user, &user1, &user2);
    /// let unique_roles = db.query::<User>()
    ///     .order_by(|u| u.role.clone())
    ///     .dedup_by_key(|u| u.role.clone())
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn dedup_by_key<K, F>(self, key_fn: F) -> Result<Vec<T>, StorageError>
    where
        K: PartialEq,
        F: Fn(&T) -> K,
    {
        let records = self.collect().await?;
        let mut result: Vec<T> = Vec::new();
        let mut last_key: Option<K> = None;

        for record in records {
            let key = key_fn(&record);
            if last_key.as_ref() != Some(&key) {
                last_key = Some(key);
                result.push(record);
            }
        }

        Ok(result)
    }

    /// Join two record sets by a key
    ///
    /// # Example
    /// ```no_run
    /// # use prkdb::indexed_storage::IndexedStorage;
    /// # use prkdb::prelude::*;
    /// # use prkdb::storage::InMemoryAdapter;
    /// # use prkdb_types::collection::{Hooks, SoftDeletable, Timestamped, Validatable, ValidationError};
    /// # use serde::{Deserialize, Serialize};
    /// # use std::collections::HashMap;
    /// # use std::sync::Arc;
    /// # use std::time::Duration;
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct User {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     age: u32,
    /// #     #[index]
    /// #     name: String,
    /// #     #[index]
    /// #     role: String,
    /// #     active: bool,
    /// #     email_verified: bool,
    /// #     deleted: bool,
    /// #     salary: f64,
    /// #     bio: String,
    /// #     birth_date: u64,
    /// #     created_at: u64,
    /// #     updated_at: u64,
    /// # }
    /// # impl SoftDeletable for User {
    /// #     fn is_deleted(&self) -> bool { self.deleted }
    /// #     fn mark_deleted(&mut self) { self.deleted = true; }
    /// #     fn restore(&mut self) { self.deleted = false; }
    /// # }
    /// # impl Timestamped for User {
    /// #     fn created_at(&self) -> u64 { self.created_at }
    /// #     fn updated_at(&self) -> u64 { self.updated_at }
    /// #     fn set_created_at(&mut self, t: u64) { self.created_at = t; }
    /// #     fn set_updated_at(&mut self, t: u64) { self.updated_at = t; }
    /// # }
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct Order {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     user_id: u64,
    /// #     total: f64,
    /// # }
    /// # fn sample_user() -> User {
    /// #     User {
    /// #         id: 1, age: 30, name: "Alice".into(), role: "admin".into(),
    /// #         active: true, email_verified: true, deleted: false, salary: 100.0,
    /// #         bio: "bio".into(), birth_date: 0, created_at: 0, updated_at: 0,
    /// #     }
    /// # }
    /// # async fn demo(db: &mut IndexedStorage<InMemoryAdapter>)
    /// #     -> Result<(), Box<dyn std::error::Error>> {
    /// # let storage = Arc::new(InMemoryAdapter::new());
    /// # let backup_storage = Arc::new(InMemoryAdapter::new());
    /// # let user_id: u64 = 1;
    /// # let now: u64 = 0;
    /// # let user = sample_user();
    /// # let new_user = sample_user();
    /// # let old_user = sample_user();
    /// # let updated_user = sample_user();
    /// # let user1 = sample_user();
    /// # let user2 = sample_user();
    /// # let _ = (&storage, &backup_storage, &user_id, &now, &user, &new_user,
    /// #          &old_user, &updated_user, &user1, &user2);
    /// let users = vec![sample_user()];
    /// let joined = db.query::<Order>()
    ///     .join_with(&users, |order| order.user_id, |user| user.id)
    ///     .await?;  // Vec<(Order, Option<User>)>
    /// # Ok(())
    /// # }
    /// ```
    pub async fn join_with<R, FK, RK, K>(
        self,
        related: &[R],
        foreign_key_fn: FK,
        related_key_fn: RK,
    ) -> Result<Vec<(T, Option<R>)>, StorageError>
    where
        R: Clone,
        K: Eq + std::hash::Hash,
        FK: Fn(&T) -> K,
        RK: Fn(&R) -> K,
    {
        use std::collections::HashMap;

        // Build lookup map
        let lookup: HashMap<K, R> = related
            .iter()
            .map(|r| (related_key_fn(r), r.clone()))
            .collect();

        let records = self.collect().await?;
        Ok(records
            .into_iter()
            .map(|record| {
                let key = foreign_key_fn(&record);
                let related = lookup.get(&key).cloned();
                (record, related)
            })
            .collect())
    }

    /// Set preloaded records (used by indexed queries)
    pub fn with_preloaded(mut self, records: Vec<T>) -> Self {
        self.preloaded = Some(records);
        self
    }

    /// Eager load related records (has_many relationship)
    ///
    /// Fetches all related records for each primary record in a single query,
    /// avoiding N+1 query problem.
    ///
    /// # Example
    /// ```no_run
    /// # use prkdb::indexed_storage::IndexedStorage;
    /// # use prkdb::prelude::*;
    /// # use prkdb::storage::InMemoryAdapter;
    /// # use prkdb_types::collection::{Hooks, SoftDeletable, Timestamped, Validatable, ValidationError};
    /// # use serde::{Deserialize, Serialize};
    /// # use std::collections::HashMap;
    /// # use std::sync::Arc;
    /// # use std::time::Duration;
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct User {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     age: u32,
    /// #     #[index]
    /// #     name: String,
    /// #     #[index]
    /// #     role: String,
    /// #     active: bool,
    /// #     email_verified: bool,
    /// #     deleted: bool,
    /// #     salary: f64,
    /// #     bio: String,
    /// #     birth_date: u64,
    /// #     created_at: u64,
    /// #     updated_at: u64,
    /// # }
    /// # impl SoftDeletable for User {
    /// #     fn is_deleted(&self) -> bool { self.deleted }
    /// #     fn mark_deleted(&mut self) { self.deleted = true; }
    /// #     fn restore(&mut self) { self.deleted = false; }
    /// # }
    /// # impl Timestamped for User {
    /// #     fn created_at(&self) -> u64 { self.created_at }
    /// #     fn updated_at(&self) -> u64 { self.updated_at }
    /// #     fn set_created_at(&mut self, t: u64) { self.created_at = t; }
    /// #     fn set_updated_at(&mut self, t: u64) { self.updated_at = t; }
    /// # }
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct Order {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     user_id: u64,
    /// #     total: f64,
    /// # }
    /// # fn sample_user() -> User {
    /// #     User {
    /// #         id: 1, age: 30, name: "Alice".into(), role: "admin".into(),
    /// #         active: true, email_verified: true, deleted: false, salary: 100.0,
    /// #         bio: "bio".into(), birth_date: 0, created_at: 0, updated_at: 0,
    /// #     }
    /// # }
    /// # async fn demo(db: &mut IndexedStorage<InMemoryAdapter>)
    /// #     -> Result<(), Box<dyn std::error::Error>> {
    /// # let storage = Arc::new(InMemoryAdapter::new());
    /// # let backup_storage = Arc::new(InMemoryAdapter::new());
    /// # let user_id: u64 = 1;
    /// # let now: u64 = 0;
    /// # let user = sample_user();
    /// # let new_user = sample_user();
    /// # let old_user = sample_user();
    /// # let updated_user = sample_user();
    /// # let user1 = sample_user();
    /// # let user2 = sample_user();
    /// # let _ = (&storage, &backup_storage, &user_id, &now, &user, &new_user,
    /// #          &old_user, &updated_user, &user1, &user2);
    /// // User has many Orders
    /// let users_with_orders = db.query::<User>()
    ///     .filter(|u| u.active)
    ///     .collect_with::<Order, _, _>(|user| user.id.clone(), |order| order.user_id.clone())
    ///     .await?;
    ///
    /// // Returns Vec<(User, Vec<Order>)>
    /// for (user, orders) in users_with_orders {
    ///     println!("{} has {} orders", user.name, orders.len());
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn collect_with<R, FK, RK>(
        self,
        _foreign_key_fn: FK,
        related_key_fn: RK,
    ) -> Result<Vec<(T, Vec<R>)>, StorageError>
    where
        R: Indexed + Collection + DeserializeOwned + Clone,
        FK: Fn(&T) -> <R as Collection>::Id,
        RK: Fn(&R) -> <T as Collection>::Id,
        <T as Collection>::Id: Eq + std::hash::Hash + Clone,
        <R as Collection>::Id: Eq + std::hash::Hash + Clone,
    {
        // Save storage reference before consuming self
        let storage = self.storage;

        // Get primary records
        let primary_records = self.collect().await?;

        // Get all related records (single query)
        let all_related: Vec<R> = storage.all().await?;

        // Group related by foreign key
        let mut related_map: std::collections::HashMap<<T as Collection>::Id, Vec<R>> =
            std::collections::HashMap::new();

        for r in all_related {
            let fk = related_key_fn(&r);
            related_map.entry(fk).or_default().push(r);
        }

        // Join primary with related
        let result: Vec<(T, Vec<R>)> = primary_records
            .into_iter()
            .map(|p| {
                let related = related_map.get(p.id()).cloned().unwrap_or_default();
                (p, related)
            })
            .collect();

        Ok(result)
    }

    /// Eager load a single related record (has_one/belongs_to relationship)
    ///
    /// # Example
    /// ```no_run
    /// # use prkdb::indexed_storage::IndexedStorage;
    /// # use prkdb::prelude::*;
    /// # use prkdb::storage::InMemoryAdapter;
    /// # use prkdb_types::collection::{Hooks, SoftDeletable, Timestamped, Validatable, ValidationError};
    /// # use serde::{Deserialize, Serialize};
    /// # use std::collections::HashMap;
    /// # use std::sync::Arc;
    /// # use std::time::Duration;
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct User {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     age: u32,
    /// #     #[index]
    /// #     name: String,
    /// #     #[index]
    /// #     role: String,
    /// #     active: bool,
    /// #     email_verified: bool,
    /// #     deleted: bool,
    /// #     salary: f64,
    /// #     bio: String,
    /// #     birth_date: u64,
    /// #     created_at: u64,
    /// #     updated_at: u64,
    /// # }
    /// # impl SoftDeletable for User {
    /// #     fn is_deleted(&self) -> bool { self.deleted }
    /// #     fn mark_deleted(&mut self) { self.deleted = true; }
    /// #     fn restore(&mut self) { self.deleted = false; }
    /// # }
    /// # impl Timestamped for User {
    /// #     fn created_at(&self) -> u64 { self.created_at }
    /// #     fn updated_at(&self) -> u64 { self.updated_at }
    /// #     fn set_created_at(&mut self, t: u64) { self.created_at = t; }
    /// #     fn set_updated_at(&mut self, t: u64) { self.updated_at = t; }
    /// # }
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct Order {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     user_id: u64,
    /// #     total: f64,
    /// # }
    /// # fn sample_user() -> User {
    /// #     User {
    /// #         id: 1, age: 30, name: "Alice".into(), role: "admin".into(),
    /// #         active: true, email_verified: true, deleted: false, salary: 100.0,
    /// #         bio: "bio".into(), birth_date: 0, created_at: 0, updated_at: 0,
    /// #     }
    /// # }
    /// # async fn demo(db: &mut IndexedStorage<InMemoryAdapter>)
    /// #     -> Result<(), Box<dyn std::error::Error>> {
    /// # let storage = Arc::new(InMemoryAdapter::new());
    /// # let backup_storage = Arc::new(InMemoryAdapter::new());
    /// # let user_id: u64 = 1;
    /// # let now: u64 = 0;
    /// # let user = sample_user();
    /// # let new_user = sample_user();
    /// # let old_user = sample_user();
    /// # let updated_user = sample_user();
    /// # let user1 = sample_user();
    /// # let user2 = sample_user();
    /// # let _ = (&storage, &backup_storage, &user_id, &now, &user, &new_user,
    /// #          &old_user, &updated_user, &user1, &user2);
    /// // Order belongs to User
    /// let orders_with_user = db.query::<Order>()
    ///     .collect_with_one::<User, _>(|order| order.user_id.clone())
    ///     .await?;
    ///
    /// // Returns Vec<(Order, Option<User>)>
    /// # Ok(())
    /// # }
    /// ```
    pub async fn collect_with_one<R, FK>(
        self,
        foreign_key_fn: FK,
    ) -> Result<Vec<(T, Option<R>)>, StorageError>
    where
        R: Indexed + Collection + DeserializeOwned + Clone,
        FK: Fn(&T) -> <R as Collection>::Id,
        <R as Collection>::Id: Eq + std::hash::Hash + Clone,
    {
        // Save storage reference before consuming self
        let storage = self.storage;

        // Get primary records
        let primary_records = self.collect().await?;

        // Get all related records
        let all_related: Vec<R> = storage.all().await?;

        // Index related by their ID
        let related_map: std::collections::HashMap<<R as Collection>::Id, R> = all_related
            .into_iter()
            .map(|r| (r.id().clone(), r))
            .collect();

        // Join primary with related
        let result: Vec<(T, Option<R>)> = primary_records
            .into_iter()
            .map(|p| {
                let fk = foreign_key_fn(&p);
                let related = related_map.get(&fk).cloned();
                (p, related)
            })
            .collect();

        Ok(result)
    }
}

/// Query builder with projection (select)
pub struct MappedQueryBuilder<'a, S: StorageAdapter, T, U, F: Fn(T) -> U> {
    inner: QueryBuilder<'a, S, T>,
    map_fn: F,
}

impl<'a, S: StorageAdapter + 'static, T, U, F> MappedQueryBuilder<'a, S, T, U, F>
where
    T: prkdb_types::index::Indexed
        + prkdb_types::collection::Collection
        + serde::de::DeserializeOwned
        + Clone,
    F: Fn(T) -> U,
{
    /// Execute query with projection
    pub async fn collect(self) -> Result<Vec<U>, StorageError> {
        let results = self.inner.collect().await?;
        Ok(results.into_iter().map(self.map_fn).collect())
    }

    /// Execute query and get first projected result
    pub async fn first(self) -> Result<Option<U>, StorageError> {
        let result = self.inner.first().await?;
        Ok(result.map(self.map_fn))
    }
}

// =========================================================================
// TRANSACTIONS
// =========================================================================

/// Buffered operation for transaction
#[derive(Debug, Clone)]
enum TxOperation {
    /// `collection` is the persisted name and `id` the encoded id; the stored key is built
    /// at commit, where the catalog can be asked for the collection's id.
    Insert {
        collection: String,
        ty: crate::catalog::CollectionType,
        spec: IndexSpec,
        id: Vec<u8>,
        data: Vec<u8>,
        index_values: IndexValues,
    },
    /// Deletes whatever is stored under the id: its index entries are found from the
    /// stored record, not from the record passed to [`Transaction::delete`].
    Delete {
        collection: String,
        ty: crate::catalog::CollectionType,
        spec: IndexSpec,
        id: Vec<u8>,
    },
}

/// Transaction for atomic operations with rollback support
///
/// # Example
/// ```no_run
/// # use prkdb::indexed_storage::IndexedStorage;
/// # use prkdb::prelude::*;
/// # use prkdb::storage::InMemoryAdapter;
/// # use prkdb_types::collection::{Hooks, SoftDeletable, Timestamped, Validatable, ValidationError};
/// # use serde::{Deserialize, Serialize};
/// # use std::collections::HashMap;
/// # use std::sync::Arc;
/// # use std::time::Duration;
/// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
/// # struct User {
/// #     #[id]
/// #     id: u64,
/// #     #[index]
/// #     age: u32,
/// #     #[index]
/// #     name: String,
/// #     #[index]
/// #     role: String,
/// #     active: bool,
/// #     email_verified: bool,
/// #     deleted: bool,
/// #     salary: f64,
/// #     bio: String,
/// #     birth_date: u64,
/// #     created_at: u64,
/// #     updated_at: u64,
/// # }
/// # impl SoftDeletable for User {
/// #     fn is_deleted(&self) -> bool { self.deleted }
/// #     fn mark_deleted(&mut self) { self.deleted = true; }
/// #     fn restore(&mut self) { self.deleted = false; }
/// # }
/// # impl Timestamped for User {
/// #     fn created_at(&self) -> u64 { self.created_at }
/// #     fn updated_at(&self) -> u64 { self.updated_at }
/// #     fn set_created_at(&mut self, t: u64) { self.created_at = t; }
/// #     fn set_updated_at(&mut self, t: u64) { self.updated_at = t; }
/// # }
/// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
/// # struct Order {
/// #     #[id]
/// #     id: u64,
/// #     #[index]
/// #     user_id: u64,
/// #     total: f64,
/// # }
/// # fn sample_user() -> User {
/// #     User {
/// #         id: 1, age: 30, name: "Alice".into(), role: "admin".into(),
/// #         active: true, email_verified: true, deleted: false, salary: 100.0,
/// #         bio: "bio".into(), birth_date: 0, created_at: 0, updated_at: 0,
/// #     }
/// # }
/// # async fn demo(db: &mut IndexedStorage<InMemoryAdapter>)
/// #     -> Result<(), Box<dyn std::error::Error>> {
/// # let storage = Arc::new(InMemoryAdapter::new());
/// # let backup_storage = Arc::new(InMemoryAdapter::new());
/// # let user_id: u64 = 1;
/// # let now: u64 = 0;
/// # let user = sample_user();
/// # let new_user = sample_user();
/// # let old_user = sample_user();
/// # let updated_user = sample_user();
/// # let user1 = sample_user();
/// # let user2 = sample_user();
/// # let _ = (&storage, &backup_storage, &user_id, &now, &user, &new_user,
/// #          &old_user, &updated_user, &user1, &user2);
/// let mut tx = db.transaction();
/// tx.insert(&user1)?;
/// tx.savepoint("sp1");
/// tx.insert(&user2)?;
/// tx.rollback_to("sp1")?; // user2 insert removed
/// tx.commit().await?;     // Only user1 inserted
/// # Ok(())
/// # }
/// ```
pub struct Transaction<'a, S: StorageAdapter> {
    storage: &'a IndexedStorage<S>,
    operations: Vec<TxOperation>,
    savepoints: std::collections::HashMap<String, usize>,
    committed: bool,
}

impl<'a, S: StorageAdapter + 'static> Transaction<'a, S> {
    /// Create a new transaction
    fn new(storage: &'a IndexedStorage<S>) -> Self {
        Self {
            storage,
            operations: Vec::new(),
            savepoints: std::collections::HashMap::new(),
            committed: false,
        }
    }

    /// Buffer an insert operation
    pub fn insert<T: Indexed + Collection>(&mut self, record: &T) -> Result<(), StorageError> {
        let collection_name = T::persisted_name();
        let id = encode_id(record.id())?;
        let mut data = crate::record_json::to_vec(record).map_err(|e| {
            StorageError::Serialization(format!("Failed to serialize record: {}", e))
        })?;
        data.shrink_to_fit();

        self.operations.push(TxOperation::Insert {
            collection: collection_name.into_owned(),
            ty: crate::catalog::CollectionType::of::<T>()
                .with_encoding(crate::catalog::ValueEncoding::Json),
            spec: IndexSpec::of::<T>(),
            id,
            data,
            index_values: index_values_of(record)?,
        });

        Ok(())
    }

    /// Buffer a delete operation
    pub fn delete<T: Indexed + Collection>(&mut self, record: &T) -> Result<(), StorageError> {
        let collection_name = T::persisted_name();
        let id = encode_id(record.id())?;

        self.operations.push(TxOperation::Delete {
            collection: collection_name.into_owned(),
            ty: crate::catalog::CollectionType::of::<T>()
                .with_encoding(crate::catalog::ValueEncoding::Json),
            spec: IndexSpec::of::<T>(),
            id,
        });

        Ok(())
    }

    /// Number of pending operations
    pub fn len(&self) -> usize {
        self.operations.len()
    }

    /// Check if transaction has no pending operations
    pub fn is_empty(&self) -> bool {
        self.operations.is_empty()
    }

    /// Create a named savepoint
    ///
    /// Stores the current state of the transaction. Can be rolled back to later.
    pub fn savepoint(&mut self, name: &str) {
        self.savepoints
            .insert(name.to_string(), self.operations.len());
    }

    /// Rollback to a named savepoint
    ///
    /// Discards all operations buffered after the savepoint was created.
    /// Returns error if savepoint doesn't exist.
    pub fn rollback_to(&mut self, name: &str) -> Result<(), StorageError> {
        if let Some(&index) = self.savepoints.get(name) {
            if index <= self.operations.len() {
                self.operations.truncate(index);
                // Also remove any savepoints that were created after this one
                self.savepoints.retain(|_, &mut v| v <= index);
                Ok(())
            } else {
                Err(StorageError::Internal(
                    "Invalid savepoint index".to_string(),
                ))
            }
        } else {
            Err(StorageError::Internal(format!(
                "Savepoint '{}' not found",
                name
            )))
        }
    }

    /// Commit all buffered operations.
    ///
    /// Returns the number of accepted requested operations, including duplicate or absent
    /// delete requests. Every collection's unique index is checked
    /// against the transaction's final state before anything is written: a violation
    /// ([`StorageError::UniqueViolation`]) writes nothing. The writes then go to storage as
    /// one `submit_batch` (KEY-02): one WAL frame on `WalStorageAdapter`. Isolation from
    /// concurrent readers is still TXN-02's (Phase 3).
    pub async fn commit(mut self) -> Result<usize, StorageError> {
        self.committed = true; // Whatever comes of it, the caller did commit.
        self.check_first().await?;
        let count = self.operations.len();
        let mut groups: im::Groups = smallvec::SmallVec::new();
        for op in self.operations.drain(..) {
            let (collection, coll, spec, write) = match op {
                TxOperation::Insert {
                    collection,
                    ty,
                    spec,
                    id,
                    data,
                    index_values,
                } => {
                    let Allocation { id: coll, created } =
                        self.storage.catalog.id_for_type(ty, &collection).await?;
                    if created {
                        let index = self.storage.field_indexes.collection(coll, &collection);
                        im::adopt_new(&index, spec).await?;
                    }
                    let write = PendingWrite::new(
                        encode_key(&[], coll, &id)?,
                        Some(NextRecord {
                            data: bytes::Bytes::from(data),
                            values: index_values,
                        }),
                    );
                    (collection, coll, spec, write)
                }
                TxOperation::Delete {
                    collection,
                    ty,
                    spec,
                    id,
                } => {
                    // Like a non-transactional delete, never allocates: a collection that
                    // was never written has nothing to delete.
                    let Some(coll) = self.storage.catalog.lookup_type(ty, &collection).await?
                    else {
                        continue;
                    };
                    let write = PendingWrite::new(encode_key(&[], coll, &id)?, None);
                    (collection, coll, spec, write)
                }
            };
            match groups.iter_mut().find(|g| g.coll == coll) {
                Some(group) => group.writes.push(write),
                None => groups.push(CollectionWrites {
                    coll,
                    name: Arc::from(collection),
                    spec,
                    writes: smallvec::smallvec![write],
                    index: None,
                }),
            }
        }
        if groups.is_empty() {
            return Ok(count);
        }
        for group in &mut groups {
            let index = self
                .storage
                .field_indexes
                .collection(group.coll, &group.name);
            self.storage.manage(group.coll, &index, group.spec).await?;
            group.index = Some(index);
        }
        self.storage.commit_groups(groups, None, false).await?;
        Ok(count)
    }

    /// Refuses what the backend cannot apply safely ([`im::check_first`]) before
    /// [`Self::commit`] allocates or adopts any of its collections. Does nothing once all of
    /// them are managed: `im::commit` checks before it writes.
    async fn check_first(&self) -> Result<(), StorageError> {
        // By collection name: whether it exists (or an earlier operation creates it).
        let mut exists: smallvec::SmallVec<[(&str, bool); 2]> = Default::default();
        let mut managed = true;
        for op in &self.operations {
            let (TxOperation::Insert { collection, ty, .. }
            | TxOperation::Delete { collection, ty, .. }) = op;
            if exists.iter().any(|(name, _)| name == collection) {
                continue;
            }
            let coll = self.storage.catalog.lookup_type(*ty, collection).await?;
            managed &= coll.is_some_and(|coll| {
                let index = self.storage.field_indexes.collection(coll, collection);
                index.is_marked()
            });
            exists.push((collection, coll.is_some()));
        }
        if managed {
            return Ok(());
        }
        let mut groups: im::Groups = smallvec::SmallVec::new();
        for op in &self.operations {
            let (collection, spec, id, next) = match op {
                TxOperation::Insert {
                    collection,
                    spec,
                    id,
                    data,
                    index_values,
                    ..
                } => {
                    for (name, exists) in &mut exists {
                        *exists |= name == collection;
                    }
                    let next = NextRecord {
                        data: bytes::Bytes::copy_from_slice(data),
                        values: index_values.clone(),
                    };
                    (collection, *spec, id, Some(next))
                }
                TxOperation::Delete {
                    collection,
                    spec,
                    id,
                    ..
                } => {
                    if exists.contains(&(collection, false)) {
                        continue; // deletes nothing, as in `commit`
                    }
                    (collection, *spec, id, None)
                }
            };
            let write = PendingWrite::new(encode_key(&[], UNALLOCATED, id)?, next);
            match groups.iter_mut().find(|g| *g.name == **collection) {
                Some(group) => group.writes.push(write),
                None => groups.push(CollectionWrites {
                    coll: UNALLOCATED,
                    name: Arc::from(collection.as_str()),
                    spec,
                    writes: smallvec::smallvec![write],
                    index: None,
                }),
            }
        }
        im::check_first(&*self.storage.storage, groups).map(drop)
    }

    /// Rollback transaction, discarding all buffered operations
    pub fn rollback(mut self) {
        self.operations.clear();
        self.committed = true; // Prevent drop warning
    }
}

impl<'a, S: StorageAdapter> Drop for Transaction<'a, S> {
    fn drop(&mut self) {
        if !self.committed && !self.operations.is_empty() {
            // Transaction dropped without commit or rollback
            // This is a programming error - log warning in production
            eprintln!(
                "Warning: Transaction dropped with {} uncommitted operations",
                self.operations.len()
            );
        }
    }
}

/// Stands in for the id of a collection not allocated yet, in keys that are only measured.
const UNALLOCATED: CollectionId = CollectionId(u32::MAX);

/// The stored key `pk` with `prefix` (a [`crate::keys::collection_prefix`]) instead of its own
/// of the same length, in place unless something else still holds the key.
fn with_prefix(pk: bytes::Bytes, prefix: &[u8]) -> bytes::Bytes {
    match pk.try_into_mut() {
        Ok(mut pk) => {
            pk[..prefix.len()].copy_from_slice(prefix);
            pk.freeze()
        }
        Err(shared) => [prefix, &shared[prefix.len()..]].concat().into(),
    }
}

/// The encoded id inside a stored key built by this module (empty namespace), without
/// encoding it a second time.
fn id_of(primary_key: &[u8]) -> Vec<u8> {
    crate::keys::decode_key(primary_key)
        .map(|(_, _, id)| id.to_vec())
        .unwrap_or_default()
}

/// Generic storage adapter with secondary index support
/// Works with any StorageAdapter implementation (WAL, SQL, memory, etc.)
pub struct IndexedStorage<S: StorageAdapter> {
    /// Underlying storage
    storage: Arc<S>,
    /// Collection ids for the key codec (KEY-01), in the empty namespace.
    catalog: Arc<Catalog>,
    /// Compound and full-text indexes by collection (built on request, not maintained).
    indexes: Arc<RwLock<BTreeMap<String, MemoryIndex>>>,
    /// Secondary field indexes and per-collection write locks, shared by every
    /// `IndexedStorage` over this storage ([`crate::index_maintenance`]).
    field_indexes: Arc<IndexRegistry>,
    /// Per type: its collection id and indexes, once the collection exists and carries the
    /// catalog's "managed" mark. Read without locks on every write.
    resolved: papaya::HashMap<std::any::TypeId, (CollectionId, Arc<CollectionIndex>)>,
    /// Broadcast channel for change notifications
    change_tx: tokio::sync::broadcast::Sender<ChangeEvent>,
    /// Path for auto-sync (if enabled)
    sync_path: Option<std::path::PathBuf>,
    /// Shutdown signal for background sync
    shutdown_tx: Option<tokio::sync::oneshot::Sender<()>>,
}

impl<S: StorageAdapter + 'static> IndexedStorage<S> {
    /// Create a new indexed storage wrapper around any StorageAdapter
    pub fn new(storage: Arc<S>) -> Self {
        let (change_tx, _) = tokio::sync::broadcast::channel(1024);
        Self {
            catalog: Arc::new(Catalog::new(storage.clone(), Vec::new())),
            field_indexes: im::registry_for(storage.allocation_lock(), &[]),
            resolved: papaya::HashMap::new(),
            storage,
            indexes: Arc::new(RwLock::new(BTreeMap::new())),
            change_tx,
            sync_path: None,
            shutdown_tx: None,
        }
    }

    /// The stored key of `id` in `T`'s collection: the key codec over the catalog id of
    /// `T::persisted_name()` (KEY-01), without allocating: `None` if `T` was never
    /// written. Writes allocate in [`Self::put_records`].
    async fn existing_key<T: Collection>(
        &self,
        id: &T::Id,
    ) -> Result<Option<(Vec<u8>, Arc<CollectionIndex>)>, StorageError> {
        match self.catalog.lookup_for::<T>().await? {
            Some(coll) => Ok(Some((
                encode_record_key(&[], coll, id)?,
                self.field_indexes.collection(coll, &T::persisted_name()),
            ))),
            None => Ok(None),
        }
    }

    /// Every stored record of `T`, read by a prefix scan of its collection (not from the
    /// in-memory indexes, which miss records written by another process or before a
    /// restart), sorted by stored key, i.e. by encoded id.
    async fn scan_collection<T: Collection + DeserializeOwned>(
        &self,
    ) -> Result<Vec<(Vec<u8>, T)>, StorageError> {
        let Some(coll) = self.catalog.lookup_for::<T>().await? else {
            return Ok(Vec::new());
        };
        let index = self.field_indexes.collection(coll, &T::persisted_name());
        let prefix = collection_prefix(&[], coll);
        let mut rows = index
            .healthy_wait(self.storage.scan_prefix(&prefix))
            .await??;
        rows.sort_by(|a, b| a.0.cmp(&b.0));
        rows.into_iter()
            .map(|(key, data)| {
                let record = serde_json::from_slice(&data).map_err(|e| {
                    StorageError::Deserialization(format!("Failed to deserialize: {}", e))
                })?;
                Ok((key, record))
            })
            .collect()
    }

    /// `T`'s field indexes, loaded (rebuilt from the stored records on first use, KEY-04);
    /// `None` if `T` was never written.
    async fn field_index<T: Indexed + Collection>(
        &self,
    ) -> Result<Option<Arc<CollectionIndex>>, StorageError> {
        let Some(coll) = self.catalog.lookup_for::<T>().await? else {
            return Ok(None);
        };
        im::loaded(
            &*self.storage,
            &self.field_indexes,
            coll,
            &T::persisted_name(),
            IndexSpec::of::<T>(),
        )
        .await
        .map(Some)
    }

    /// Primary keys `f` picks from `T`'s field indexes; empty if `T` was never written.
    async fn index_keys<T: Indexed + Collection>(
        &self,
        f: impl FnOnce(&im::FieldIndexes<'_>) -> Vec<Vec<u8>>,
    ) -> Result<(Option<Arc<CollectionIndex>>, Vec<Vec<u8>>), StorageError> {
        let Some(index) = self.field_index::<T>().await? else {
            return Ok((None, Vec::new()));
        };
        let mut f = Some(f);
        loop {
            // `None`: a failed write dropped the indexes since they were loaded; load them
            // again rather than answer from an empty index.
            if let Some(keys) = index.read(|fields| {
                f.take()
                    .ok_or_else(|| {
                        StorageError::Internal("index query callback was already consumed".into())
                    })
                    .map(|f| f(fields))
            }) {
                return Ok((Some(index), keys?));
            }
            self.field_index::<T>().await?;
        }
    }

    /// The records stored under `primary_keys` whose `field` still satisfies `keep`. The
    /// index is read without the write lock, so a record may change between the lookup
    /// and the read; re-checking keeps a stale entry from returning it (KEY-02).
    async fn fetch_matching<T: Indexed + DeserializeOwned>(
        &self,
        index: Option<&CollectionIndex>,
        primary_keys: Vec<Vec<u8>>,
        field: &str,
        keep: impl Fn(&[u8]) -> bool,
    ) -> Result<Vec<T>, StorageError> {
        let Some(index) = index else {
            return Ok(Vec::new());
        };
        index.check_healthy()?;
        let mut results = Vec::with_capacity(primary_keys.len());
        for pk in primary_keys {
            let Some(data) = index.healthy_wait(self.storage.get(&pk)).await?? else {
                continue;
            };
            let record: T = serde_json::from_slice(&data).map_err(|e| {
                StorageError::Deserialization(format!("Failed to deserialize: {}", e))
            })?;
            if index_values_of(&record)?
                .iter()
                .any(|(f, v)| *f == field && keep(v))
            {
                results.push(record);
            }
        }
        index.check_healthy()?;
        Ok(results)
    }

    /// Takes `T`'s collection `coll` for a read-modify-write ([`im::Exclusive`]), managed
    /// by `IndexedStorage` first ([`Self::manage`]).
    async fn hold_collection<T: Indexed + Collection>(
        &self,
        coll: CollectionId,
    ) -> Result<im::Exclusive, StorageError> {
        let index = self.field_indexes.collection(coll, &T::persisted_name());
        self.manage(coll, &index, IndexSpec::of::<T>()).await?;
        im::exclusive(
            &*self.storage,
            &self.field_indexes,
            coll,
            &T::persisted_name(),
            IndexSpec::of::<T>(),
        )
        .await
    }

    /// Before a typed write to `coll`: marks it as managed by `IndexedStorage` in the
    /// catalog, once per collection and storage ([`im::adopt`]).
    async fn manage(
        &self,
        coll: CollectionId,
        index: &CollectionIndex,
        spec: IndexSpec,
    ) -> Result<(), StorageError> {
        if index.is_marked() {
            return Ok(());
        }
        // Not enough that the catalog has the mark: a cancelled or unconfirmed `adopt` may
        // have written it, with a name-based write admitted before it landed still out.
        let mark = self.catalog.mark_indexed(&index.name);
        im::adopt(&*self.storage, index, coll, spec, mark).await
    }

    /// Commits `writes` to `T`'s collection `coll`. `want_existed`: see [`im::commit`].
    async fn commit_one<T: Indexed + Collection>(
        &self,
        (coll, index): (CollectionId, Arc<CollectionIndex>),
        writes: im::Writes,
        want_existed: bool,
    ) -> Result<im::CommittedList, StorageError> {
        let group = CollectionWrites {
            coll,
            name: index.name.clone(),
            spec: IndexSpec::of::<T>(),
            writes,
            index: Some(index),
        };
        self.commit_groups(smallvec::smallvec![group], None, want_existed)
            .await
    }

    /// `T`'s collection id and indexes, the collection allocated if `allocate`, and the
    /// catalog's "managed" mark written; `None` if it does not exist and `allocate` is
    /// false. Cached per type after the first call.
    async fn resolve<T: Indexed + Collection>(
        &self,
        allocate: bool,
    ) -> Result<Option<(CollectionId, Arc<CollectionIndex>)>, StorageError> {
        let ty = std::any::TypeId::of::<T>();
        if let Some(hit) = self.resolved.pin().get(&ty) {
            return Ok(Some(hit.clone()));
        }
        let json = crate::catalog::ValueEncoding::Json;
        let Allocation { id: coll, created } = if allocate {
            let ty = CollectionType::of::<T>().with_encoding(json);
            self.catalog.id_for_type(ty, &T::persisted_name()).await?
        } else {
            match self.catalog.lookup_for_encoded::<T>(json).await? {
                Some(found) => Allocation {
                    id: found.id,
                    created: false,
                },
                None => return Ok(None),
            }
        };
        let index = self.field_indexes.collection(coll, &T::persisted_name());
        if created {
            im::adopt_new(&index, IndexSpec::of::<T>()).await?;
        } else {
            self.manage(coll, &index, IndexSpec::of::<T>()).await?;
        }
        self.resolved.pin().insert(ty, (coll, index.clone()));
        Ok(Some((coll, index)))
    }

    /// Canonical records after a bulk hold drained every prior registered mutation.
    async fn scan_held<T: Indexed + Collection + DeserializeOwned>(
        &self,
        held: &im::Exclusive,
        coll: CollectionId,
    ) -> Result<Vec<(Vec<u8>, T)>, StorageError> {
        let prefix = collection_prefix(&[], coll);
        let rows = held
            .index()
            .healthy_wait(self.storage.scan_prefix(&prefix))
            .await??;
        rows.into_iter()
            .map(|(key, data)| {
                let record = serde_json::from_slice(&data).map_err(|e| {
                    StorageError::Deserialization(format!("Failed to deserialize: {}", e))
                })?;
                Ok((key, record))
            })
            .collect()
    }

    fn group<T: Indexed + Collection>(coll: CollectionId, writes: im::Writes) -> CollectionWrites {
        CollectionWrites {
            coll,
            name: Arc::from(T::persisted_name()),
            spec: IndexSpec::of::<T>(),
            writes,
            index: None,
        }
    }

    /// The one write path (KEY-02, [`im::commit`]): unique indexes checked and the write
    /// registered in a short critical section, submitted and acknowledged outside every
    /// lock, index entries moved after the acknowledgement. Emits a change event per stored
    /// or deleted record.
    async fn commit_groups(
        &self,
        groups: im::Groups,
        held: Option<im::Exclusive>,
        want_existed: bool,
    ) -> Result<im::CommittedList, StorageError> {
        // Capture event eligibility before choosing an exact deletion-existence fence.
        // A new subscriber during an admission-only delete cannot get speculative effects.
        let emit_events = self.change_tx.receiver_count() > 0;
        let want_existed = want_existed
            || (emit_events
                && groups
                    .iter()
                    .any(|group| group.writes.iter().any(|write| write.next.is_none())));
        let done = im::commit(
            self.storage.clone(),
            &self.field_indexes,
            groups,
            held,
            want_existed,
            if emit_events {
                im::PayloadRetention::Retain
            } else {
                im::PayloadRetention::Transfer
            },
        )
        .await?;
        if emit_events {
            for c in &done {
                // Ignore send errors: a subscriber may have gone since the count.
                let _ = self.change_tx.send(match c.kind {
                    im::WriteKind::Put => ChangeEvent::Inserted {
                        collection: c.collection.to_string(),
                        id: id_of(&c.pk),
                        data: c
                            .data
                            .as_ref()
                            .ok_or_else(|| {
                                StorageError::Internal(
                                    "acknowledged insertion has no retained event payload".into(),
                                )
                            })?
                            .to_vec(),
                    },
                    im::WriteKind::Delete if c.existed => ChangeEvent::Deleted {
                        collection: c.collection.to_string(),
                        id: id_of(&c.pk),
                    },
                    im::WriteKind::Delete => continue,
                });
            }
        }
        Ok(done)
    }

    /// A put of `record` into collection `coll`.
    fn put_write<T: Indexed + Collection>(
        coll: CollectionId,
        record: &T,
    ) -> Result<PendingWrite, StorageError> {
        let mut data = crate::record_json::to_vec(record).map_err(|e| {
            StorageError::Serialization(format!("Failed to serialize record: {}", e))
        })?;
        // Normalize once before either Retain or Transfer owns serializer bytes.
        data.shrink_to_fit();
        Ok(PendingWrite::new(
            encode_record_key(&[], coll, record.id())?,
            Some(NextRecord {
                data: bytes::Bytes::from(data),
                values: index_values_of(record)?,
            }),
        ))
    }

    /// Stores `records` (replacing any stored under their ids) as one write; returns what
    /// each distinct key's write did. `want_existed`: see [`im::commit`].
    async fn put_records<'r, T: Indexed + Collection + 'r>(
        &self,
        records: impl IntoIterator<Item = &'r T>,
        want_existed: bool,
    ) -> Result<im::CommittedList, StorageError> {
        let hit = (self.resolved.pin())
            .get(&std::any::TypeId::of::<T>())
            .cloned();
        let coll = hit.as_ref().map_or(UNALLOCATED, |(coll, _)| *coll);
        let mut writes = records
            .into_iter()
            .map(|record| Self::put_write(coll, record))
            .collect::<Result<im::Writes, _>>()?;
        let resolved = match hit {
            Some(resolved) => resolved,
            None => {
                let group = Self::group::<T>(UNALLOCATED, writes);
                let checked = im::check_first(&*self.storage, smallvec::smallvec![group])?;
                let resolved = self.resolve::<T>(true).await?.ok_or_else(|| {
                    StorageError::Internal(
                        "allocating indexed collection lookup returned no collection".into(),
                    )
                })?;
                writes = checked.into_iter().flat_map(|g| g.writes).collect();
                let prefix = crate::keys::collection_prefix(&[], resolved.0);
                for write in &mut writes {
                    write.pk = with_prefix(std::mem::take(&mut write.pk), &prefix);
                }
                resolved
            }
        };
        self.commit_one::<T>(resolved, writes, want_existed).await
    }

    /// Deletes the records stored under `ids` as one write.
    async fn delete_ids<'r, T: Indexed + Collection + 'r>(
        &self,
        ids: impl IntoIterator<Item = &'r T::Id>,
    ) -> Result<im::CommittedList, StorageError> {
        let Some(resolved) = self.resolve::<T>(false).await? else {
            // The collection was never written, so neither was any record of it.
            return Ok(im::CommittedList::new());
        };
        let writes = ids
            .into_iter()
            .map(|id| {
                Ok(PendingWrite::new(
                    encode_record_key(&[], resolved.0, id)?,
                    None,
                ))
            })
            .collect::<Result<im::Writes, StorageError>>()?;
        self.commit_one::<T>(resolved, writes, false).await
    }

    /// Start a transaction for atomic operations
    ///
    /// # Example
    /// ```no_run
    /// # use prkdb::indexed_storage::IndexedStorage;
    /// # use prkdb::prelude::*;
    /// # use prkdb::storage::InMemoryAdapter;
    /// # use prkdb_types::collection::{Hooks, SoftDeletable, Timestamped, Validatable, ValidationError};
    /// # use serde::{Deserialize, Serialize};
    /// # use std::collections::HashMap;
    /// # use std::sync::Arc;
    /// # use std::time::Duration;
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct User {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     age: u32,
    /// #     #[index]
    /// #     name: String,
    /// #     #[index]
    /// #     role: String,
    /// #     active: bool,
    /// #     email_verified: bool,
    /// #     deleted: bool,
    /// #     salary: f64,
    /// #     bio: String,
    /// #     birth_date: u64,
    /// #     created_at: u64,
    /// #     updated_at: u64,
    /// # }
    /// # impl SoftDeletable for User {
    /// #     fn is_deleted(&self) -> bool { self.deleted }
    /// #     fn mark_deleted(&mut self) { self.deleted = true; }
    /// #     fn restore(&mut self) { self.deleted = false; }
    /// # }
    /// # impl Timestamped for User {
    /// #     fn created_at(&self) -> u64 { self.created_at }
    /// #     fn updated_at(&self) -> u64 { self.updated_at }
    /// #     fn set_created_at(&mut self, t: u64) { self.created_at = t; }
    /// #     fn set_updated_at(&mut self, t: u64) { self.updated_at = t; }
    /// # }
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct Order {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     user_id: u64,
    /// #     total: f64,
    /// # }
    /// # fn sample_user() -> User {
    /// #     User {
    /// #         id: 1, age: 30, name: "Alice".into(), role: "admin".into(),
    /// #         active: true, email_verified: true, deleted: false, salary: 100.0,
    /// #         bio: "bio".into(), birth_date: 0, created_at: 0, updated_at: 0,
    /// #     }
    /// # }
    /// # async fn demo(db: &mut IndexedStorage<InMemoryAdapter>)
    /// #     -> Result<(), Box<dyn std::error::Error>> {
    /// # let storage = Arc::new(InMemoryAdapter::new());
    /// # let backup_storage = Arc::new(InMemoryAdapter::new());
    /// # let user_id: u64 = 1;
    /// # let now: u64 = 0;
    /// # let user = sample_user();
    /// # let new_user = sample_user();
    /// # let old_user = sample_user();
    /// # let updated_user = sample_user();
    /// # let user1 = sample_user();
    /// # let user2 = sample_user();
    /// # let _ = (&storage, &backup_storage, &user_id, &now, &user, &new_user,
    /// #          &old_user, &updated_user, &user1, &user2);
    /// let mut tx = db.transaction();
    /// tx.insert(&user1)?;
    /// tx.insert(&user2)?;
    /// tx.delete(&old_user)?;
    /// tx.commit().await?;  // All applied atomically
    /// // OR: tx.rollback();  // Nothing changed
    /// # Ok(())
    /// # }
    /// ```
    pub fn transaction(&self) -> Transaction<'_, S> {
        Transaction::new(self)
    }

    /// Start building a query
    ///
    /// # Example
    /// ```rust
    /// use prkdb::indexed_storage::IndexedStorage;
    /// use prkdb::prelude::*;
    /// use prkdb::storage::InMemoryAdapter;
    /// use serde::{Deserialize, Serialize};
    /// use std::sync::Arc;
    ///
    /// #[derive(Collection, Serialize, Deserialize, Clone, Debug)]
    /// struct User {
    ///     #[id]
    ///     id: String,
    ///     #[index]
    ///     age: u32,
    ///     created_at: u64,
    /// }
    ///
    /// # tokio::runtime::Runtime::new().unwrap().block_on(async {
    /// let db = IndexedStorage::new(Arc::new(InMemoryAdapter::new()));
    ///
    /// let users = db
    ///     .query::<User>()
    ///     .filter(|u| u.age > 18)
    ///     .order_by(|u| u.created_at)
    ///     .take(10)
    ///     .collect()
    ///     .await
    ///     .unwrap();
    /// # });
    /// ```
    pub fn query<T>(&self) -> QueryBuilder<'_, S, T>
    where
        T: Indexed + Collection + DeserializeOwned + Clone,
    {
        QueryBuilder::new(self)
    }

    /// Create indexed storage with indexes loaded from disk
    ///
    /// # Example
    /// ```no_run
    /// # use prkdb::indexed_storage::IndexedStorage;
    /// # use prkdb::prelude::*;
    /// # use prkdb::storage::InMemoryAdapter;
    /// # use prkdb_types::collection::{Hooks, SoftDeletable, Timestamped, Validatable, ValidationError};
    /// # use serde::{Deserialize, Serialize};
    /// # use std::collections::HashMap;
    /// # use std::sync::Arc;
    /// # use std::time::Duration;
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct User {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     age: u32,
    /// #     #[index]
    /// #     name: String,
    /// #     #[index]
    /// #     role: String,
    /// #     active: bool,
    /// #     email_verified: bool,
    /// #     deleted: bool,
    /// #     salary: f64,
    /// #     bio: String,
    /// #     birth_date: u64,
    /// #     created_at: u64,
    /// #     updated_at: u64,
    /// # }
    /// # impl SoftDeletable for User {
    /// #     fn is_deleted(&self) -> bool { self.deleted }
    /// #     fn mark_deleted(&mut self) { self.deleted = true; }
    /// #     fn restore(&mut self) { self.deleted = false; }
    /// # }
    /// # impl Timestamped for User {
    /// #     fn created_at(&self) -> u64 { self.created_at }
    /// #     fn updated_at(&self) -> u64 { self.updated_at }
    /// #     fn set_created_at(&mut self, t: u64) { self.created_at = t; }
    /// #     fn set_updated_at(&mut self, t: u64) { self.updated_at = t; }
    /// # }
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct Order {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     user_id: u64,
    /// #     total: f64,
    /// # }
    /// # fn sample_user() -> User {
    /// #     User {
    /// #         id: 1, age: 30, name: "Alice".into(), role: "admin".into(),
    /// #         active: true, email_verified: true, deleted: false, salary: 100.0,
    /// #         bio: "bio".into(), birth_date: 0, created_at: 0, updated_at: 0,
    /// #     }
    /// # }
    /// # async fn demo(db: &mut IndexedStorage<InMemoryAdapter>)
    /// #     -> Result<(), Box<dyn std::error::Error>> {
    /// # let storage = Arc::new(InMemoryAdapter::new());
    /// # let backup_storage = Arc::new(InMemoryAdapter::new());
    /// # let user_id: u64 = 1;
    /// # let now: u64 = 0;
    /// # let user = sample_user();
    /// # let new_user = sample_user();
    /// # let old_user = sample_user();
    /// # let updated_user = sample_user();
    /// # let user1 = sample_user();
    /// # let user2 = sample_user();
    /// # let _ = (&storage, &backup_storage, &user_id, &now, &user, &new_user,
    /// #          &old_user, &updated_user, &user1, &user2);
    /// let db = IndexedStorage::load_from(storage, "./data/indexes.db").await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn load_from<P: AsRef<std::path::Path>>(
        storage: Arc<S>,
        index_path: P,
    ) -> Result<Self, StorageError> {
        let mut db = Self::new(storage);
        if let Some(persisted) = Self::read_index_file(index_path.as_ref()).await? {
            db.restore_unmaintained(persisted).await;
        }
        db.sync_path = Some(index_path.as_ref().to_path_buf());
        Ok(db)
    }

    /// Start background auto-sync of indexes to disk
    ///
    /// # Example
    /// ```no_run
    /// # use prkdb::indexed_storage::IndexedStorage;
    /// # use prkdb::prelude::*;
    /// # use prkdb::storage::InMemoryAdapter;
    /// # use prkdb_types::collection::{Hooks, SoftDeletable, Timestamped, Validatable, ValidationError};
    /// # use serde::{Deserialize, Serialize};
    /// # use std::collections::HashMap;
    /// # use std::sync::Arc;
    /// # use std::time::Duration;
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct User {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     age: u32,
    /// #     #[index]
    /// #     name: String,
    /// #     #[index]
    /// #     role: String,
    /// #     active: bool,
    /// #     email_verified: bool,
    /// #     deleted: bool,
    /// #     salary: f64,
    /// #     bio: String,
    /// #     birth_date: u64,
    /// #     created_at: u64,
    /// #     updated_at: u64,
    /// # }
    /// # impl SoftDeletable for User {
    /// #     fn is_deleted(&self) -> bool { self.deleted }
    /// #     fn mark_deleted(&mut self) { self.deleted = true; }
    /// #     fn restore(&mut self) { self.deleted = false; }
    /// # }
    /// # impl Timestamped for User {
    /// #     fn created_at(&self) -> u64 { self.created_at }
    /// #     fn updated_at(&self) -> u64 { self.updated_at }
    /// #     fn set_created_at(&mut self, t: u64) { self.created_at = t; }
    /// #     fn set_updated_at(&mut self, t: u64) { self.updated_at = t; }
    /// # }
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct Order {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     user_id: u64,
    /// #     total: f64,
    /// # }
    /// # fn sample_user() -> User {
    /// #     User {
    /// #         id: 1, age: 30, name: "Alice".into(), role: "admin".into(),
    /// #         active: true, email_verified: true, deleted: false, salary: 100.0,
    /// #         bio: "bio".into(), birth_date: 0, created_at: 0, updated_at: 0,
    /// #     }
    /// # }
    /// # async fn demo(db: &mut IndexedStorage<InMemoryAdapter>)
    /// #     -> Result<(), Box<dyn std::error::Error>> {
    /// # let storage = Arc::new(InMemoryAdapter::new());
    /// # let backup_storage = Arc::new(InMemoryAdapter::new());
    /// # let user_id: u64 = 1;
    /// # let now: u64 = 0;
    /// # let user = sample_user();
    /// # let new_user = sample_user();
    /// # let old_user = sample_user();
    /// # let updated_user = sample_user();
    /// # let user1 = sample_user();
    /// # let user2 = sample_user();
    /// # let _ = (&storage, &backup_storage, &user_id, &now, &user, &new_user,
    /// #          &old_user, &updated_user, &user1, &user2);
    /// let mut db = IndexedStorage::load_from(storage, "./indexes.db").await?;
    /// db.start_auto_sync(Duration::from_secs(30)).await;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn start_auto_sync(&mut self, interval: std::time::Duration) {
        // Stop any existing sync task
        self.stop_auto_sync();

        let sync_path = match &self.sync_path {
            Some(p) => p.clone(),
            None => return, // No path configured, can't auto-sync
        };

        let (shutdown_tx, mut shutdown_rx) = tokio::sync::oneshot::channel();
        self.shutdown_tx = Some(shutdown_tx);

        let indexes = Arc::clone(&self.indexes);
        let fields = Arc::clone(&self.field_indexes);

        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = tokio::time::sleep(interval) => {
                        // Save indexes
                        let persisted = Self::snapshot_indexes(&indexes, &fields).await;

                        if let Ok(data) = bincode::serde::encode_to_vec(&persisted, bincode::config::standard()) {
                            let temp_path = sync_path.with_extension("db.tmp");
                            if tokio::fs::write(&temp_path, &data).await.is_ok() {
                                let _ = tokio::fs::rename(&temp_path, &sync_path).await;
                            }
                        }
                    }
                    // Explicit stop and dropping the owner both end the task.
                    _ = &mut shutdown_rx => break,
                }
            }
        });
    }

    /// Stop background auto-sync
    pub fn stop_auto_sync(&mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
    }

    async fn snapshot_indexes(
        indexes: &RwLock<BTreeMap<String, MemoryIndex>>,
        fields: &IndexRegistry,
    ) -> PersistedIndexes {
        let mut collections = indexes.read().await.clone();
        // Field postings are for inspection. Load rebuilds them from canonical records.
        for index in fields.all() {
            collections
                .entry(index.name.to_string())
                .or_default()
                .indexes = index.read(|fields| fields.export()).unwrap_or_default();
        }
        PersistedIndexes {
            version: 1,
            collections,
        }
    }

    /// Save indexes to disk
    ///
    /// # Example
    /// ```no_run
    /// # use prkdb::indexed_storage::IndexedStorage;
    /// # use prkdb::prelude::*;
    /// # use prkdb::storage::InMemoryAdapter;
    /// # use prkdb_types::collection::{Hooks, SoftDeletable, Timestamped, Validatable, ValidationError};
    /// # use serde::{Deserialize, Serialize};
    /// # use std::collections::HashMap;
    /// # use std::sync::Arc;
    /// # use std::time::Duration;
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct User {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     age: u32,
    /// #     #[index]
    /// #     name: String,
    /// #     #[index]
    /// #     role: String,
    /// #     active: bool,
    /// #     email_verified: bool,
    /// #     deleted: bool,
    /// #     salary: f64,
    /// #     bio: String,
    /// #     birth_date: u64,
    /// #     created_at: u64,
    /// #     updated_at: u64,
    /// # }
    /// # impl SoftDeletable for User {
    /// #     fn is_deleted(&self) -> bool { self.deleted }
    /// #     fn mark_deleted(&mut self) { self.deleted = true; }
    /// #     fn restore(&mut self) { self.deleted = false; }
    /// # }
    /// # impl Timestamped for User {
    /// #     fn created_at(&self) -> u64 { self.created_at }
    /// #     fn updated_at(&self) -> u64 { self.updated_at }
    /// #     fn set_created_at(&mut self, t: u64) { self.created_at = t; }
    /// #     fn set_updated_at(&mut self, t: u64) { self.updated_at = t; }
    /// # }
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct Order {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     user_id: u64,
    /// #     total: f64,
    /// # }
    /// # fn sample_user() -> User {
    /// #     User {
    /// #         id: 1, age: 30, name: "Alice".into(), role: "admin".into(),
    /// #         active: true, email_verified: true, deleted: false, salary: 100.0,
    /// #         bio: "bio".into(), birth_date: 0, created_at: 0, updated_at: 0,
    /// #     }
    /// # }
    /// # async fn demo(db: &mut IndexedStorage<InMemoryAdapter>)
    /// #     -> Result<(), Box<dyn std::error::Error>> {
    /// # let storage = Arc::new(InMemoryAdapter::new());
    /// # let backup_storage = Arc::new(InMemoryAdapter::new());
    /// # let user_id: u64 = 1;
    /// # let now: u64 = 0;
    /// # let user = sample_user();
    /// # let new_user = sample_user();
    /// # let old_user = sample_user();
    /// # let updated_user = sample_user();
    /// # let user1 = sample_user();
    /// # let user2 = sample_user();
    /// # let _ = (&storage, &backup_storage, &user_id, &now, &user, &new_user,
    /// #          &old_user, &updated_user, &user1, &user2);
    /// db.save_indexes("./data/indexes.db").await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn save_indexes<P: AsRef<std::path::Path>>(
        &self,
        index_path: P,
    ) -> Result<(), StorageError> {
        let persisted = Self::snapshot_indexes(&self.indexes, &self.field_indexes).await;
        let data = bincode::serde::encode_to_vec(&persisted, bincode::config::standard())
            .map_err(|e| StorageError::Serialization(format!("Index serialization: {}", e)))?;

        // Write atomically using temp file + rename
        let path = index_path.as_ref();
        let temp_path = path.with_extension("db.tmp");

        tokio::fs::write(&temp_path, &data).await.map_err(|e| {
            StorageError::BackendError(format!("Failed to write index file: {}", e))
        })?;

        tokio::fs::rename(&temp_path, path).await.map_err(|e| {
            StorageError::BackendError(format!("Failed to rename index file: {}", e))
        })?;

        Ok(())
    }

    /// Restores the compound and full-text indexes saved by [`Self::save_indexes`].
    ///
    /// Field (`#[index]`) indexes in the file are **not** restored: they are always
    /// rebuilt from the stored records on a collection's first use (KEY-04), because a file
    /// older than the data would hide records from `query_by` and let a unique index admit
    /// a duplicate.
    pub async fn load_indexes<P: AsRef<std::path::Path>>(
        &self,
        index_path: P,
    ) -> Result<(), StorageError> {
        let persisted = Self::read_index_file(index_path.as_ref())
            .await?
            .ok_or_else(|| {
                StorageError::BackendError(format!(
                    "Failed to read index file: {} does not exist",
                    index_path.as_ref().display()
                ))
            })?;
        self.restore_unmaintained(persisted).await;
        Ok(())
    }

    /// A saved index file; `None` if there is none.
    async fn read_index_file(
        path: &std::path::Path,
    ) -> Result<Option<PersistedIndexes>, StorageError> {
        let data = match tokio::fs::read(path).await {
            Ok(data) => data,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => {
                return Err(StorageError::BackendError(format!(
                    "Failed to read index file: {}",
                    e
                )))
            }
        };
        // Bounded decode (Task 2.23): the file is read from disk, so untrusted.
        let (persisted, _): (PersistedIndexes, _) = prkdb_types::codec::decode_serde_file(&data)
            .map_err(|e| StorageError::Deserialization(format!("Index file: {}", e)))?;
        Ok(Some(persisted))
    }

    /// Installs a saved file's compound and full-text indexes; its field indexes are
    /// dropped (see [`Self::load_indexes`]).
    async fn restore_unmaintained(&self, persisted: PersistedIndexes) {
        let mut legacy = self.indexes.write().await;
        legacy.clear();
        for (name, mut mem_index) in persisted.collections {
            mem_index.indexes.clear();
            legacy.insert(name, mem_index);
        }
    }

    /// Number of indexed records per collection, for the collections used so far.
    pub async fn index_stats(&self) -> BTreeMap<String, usize> {
        self.field_indexes
            .all()
            .into_iter()
            .map(|index| {
                let count = index.read(|f| f.record_count()).unwrap_or(0);
                (index.name.to_string(), count)
            })
            .collect()
    }

    /// Subscribe to change events (insert, delete)
    /// Returns a broadcast receiver that receives all changes
    pub fn watch(&self) -> tokio::sync::broadcast::Receiver<ChangeEvent> {
        self.change_tx.subscribe()
    }

    /// Get underlying storage
    pub fn inner(&self) -> &Arc<S> {
        &self.storage
    }

    /// Create a full-text index on a field
    ///
    /// # Example
    /// ```no_run
    /// # use prkdb::indexed_storage::IndexedStorage;
    /// # use prkdb::prelude::*;
    /// # use prkdb::storage::InMemoryAdapter;
    /// # use prkdb_types::collection::{Hooks, SoftDeletable, Timestamped, Validatable, ValidationError};
    /// # use serde::{Deserialize, Serialize};
    /// # use std::collections::HashMap;
    /// # use std::sync::Arc;
    /// # use std::time::Duration;
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct User {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     age: u32,
    /// #     #[index]
    /// #     name: String,
    /// #     #[index]
    /// #     role: String,
    /// #     active: bool,
    /// #     email_verified: bool,
    /// #     deleted: bool,
    /// #     salary: f64,
    /// #     bio: String,
    /// #     birth_date: u64,
    /// #     created_at: u64,
    /// #     updated_at: u64,
    /// # }
    /// # impl SoftDeletable for User {
    /// #     fn is_deleted(&self) -> bool { self.deleted }
    /// #     fn mark_deleted(&mut self) { self.deleted = true; }
    /// #     fn restore(&mut self) { self.deleted = false; }
    /// # }
    /// # impl Timestamped for User {
    /// #     fn created_at(&self) -> u64 { self.created_at }
    /// #     fn updated_at(&self) -> u64 { self.updated_at }
    /// #     fn set_created_at(&mut self, t: u64) { self.created_at = t; }
    /// #     fn set_updated_at(&mut self, t: u64) { self.updated_at = t; }
    /// # }
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct Order {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     user_id: u64,
    /// #     total: f64,
    /// # }
    /// # fn sample_user() -> User {
    /// #     User {
    /// #         id: 1, age: 30, name: "Alice".into(), role: "admin".into(),
    /// #         active: true, email_verified: true, deleted: false, salary: 100.0,
    /// #         bio: "bio".into(), birth_date: 0, created_at: 0, updated_at: 0,
    /// #     }
    /// # }
    /// # async fn demo(db: &mut IndexedStorage<InMemoryAdapter>)
    /// #     -> Result<(), Box<dyn std::error::Error>> {
    /// # let storage = Arc::new(InMemoryAdapter::new());
    /// # let backup_storage = Arc::new(InMemoryAdapter::new());
    /// # let user_id: u64 = 1;
    /// # let now: u64 = 0;
    /// # let user = sample_user();
    /// # let new_user = sample_user();
    /// # let old_user = sample_user();
    /// # let updated_user = sample_user();
    /// # let user1 = sample_user();
    /// # let user2 = sample_user();
    /// # let _ = (&storage, &backup_storage, &user_id, &now, &user, &new_user,
    /// #          &old_user, &updated_user, &user1, &user2);
    /// // Index all existing records
    /// db.create_text_index::<User, _>("bio", |u| &u.bio).await?;
    ///
    /// // Later, search the index
    /// let results = db.search::<User>("bio", "rust developer").await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn create_text_index<T, F>(
        &self,
        field: &str,
        text_fn: F,
    ) -> Result<usize, StorageError>
    where
        T: Indexed + Collection + DeserializeOwned,
        F: Fn(&T) -> &str,
    {
        let collection_name = T::persisted_name();
        let all_records = self.scan_collection::<T>().await?;

        let mut indexes = self.indexes.write().await;
        let collection_index = indexes
            .entry(collection_name.into_owned())
            .or_insert_with(MemoryIndex::new);

        collection_index.text_indexes.remove(field);
        let mut count = 0;
        for (primary_key, record) in &all_records {
            let text = text_fn(record);
            collection_index.add_text(field, text, primary_key);
            count += 1;
        }

        Ok(count)
    }

    /// Search full-text index
    ///
    /// Returns records ranked by relevance (number of matching tokens)
    ///
    /// # Example
    /// ```no_run
    /// # use prkdb::indexed_storage::IndexedStorage;
    /// # use prkdb::prelude::*;
    /// # use prkdb::storage::InMemoryAdapter;
    /// # use prkdb_types::collection::{Hooks, SoftDeletable, Timestamped, Validatable, ValidationError};
    /// # use serde::{Deserialize, Serialize};
    /// # use std::collections::HashMap;
    /// # use std::sync::Arc;
    /// # use std::time::Duration;
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct User {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     age: u32,
    /// #     #[index]
    /// #     name: String,
    /// #     #[index]
    /// #     role: String,
    /// #     active: bool,
    /// #     email_verified: bool,
    /// #     deleted: bool,
    /// #     salary: f64,
    /// #     bio: String,
    /// #     birth_date: u64,
    /// #     created_at: u64,
    /// #     updated_at: u64,
    /// # }
    /// # impl SoftDeletable for User {
    /// #     fn is_deleted(&self) -> bool { self.deleted }
    /// #     fn mark_deleted(&mut self) { self.deleted = true; }
    /// #     fn restore(&mut self) { self.deleted = false; }
    /// # }
    /// # impl Timestamped for User {
    /// #     fn created_at(&self) -> u64 { self.created_at }
    /// #     fn updated_at(&self) -> u64 { self.updated_at }
    /// #     fn set_created_at(&mut self, t: u64) { self.created_at = t; }
    /// #     fn set_updated_at(&mut self, t: u64) { self.updated_at = t; }
    /// # }
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct Order {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     user_id: u64,
    /// #     total: f64,
    /// # }
    /// # fn sample_user() -> User {
    /// #     User {
    /// #         id: 1, age: 30, name: "Alice".into(), role: "admin".into(),
    /// #         active: true, email_verified: true, deleted: false, salary: 100.0,
    /// #         bio: "bio".into(), birth_date: 0, created_at: 0, updated_at: 0,
    /// #     }
    /// # }
    /// # async fn demo(db: &mut IndexedStorage<InMemoryAdapter>)
    /// #     -> Result<(), Box<dyn std::error::Error>> {
    /// # let storage = Arc::new(InMemoryAdapter::new());
    /// # let backup_storage = Arc::new(InMemoryAdapter::new());
    /// # let user_id: u64 = 1;
    /// # let now: u64 = 0;
    /// # let user = sample_user();
    /// # let new_user = sample_user();
    /// # let old_user = sample_user();
    /// # let updated_user = sample_user();
    /// # let user1 = sample_user();
    /// # let user2 = sample_user();
    /// # let _ = (&storage, &backup_storage, &user_id, &now, &user, &new_user,
    /// #          &old_user, &updated_user, &user1, &user2);
    /// let results = db.search::<User>("bio", "rust async").await?;
    /// // Returns users whose bio contains "rust" and/or "async", ranked by match count
    /// # Ok(())
    /// # }
    /// ```
    pub async fn search<T: Collection + DeserializeOwned>(
        &self,
        field: &str,
        query: &str,
    ) -> Result<Vec<T>, StorageError> {
        let collection_name = T::persisted_name();
        let Some(coll) = self.catalog.lookup_for::<T>().await? else {
            return Ok(Vec::new());
        };
        let index = self.field_indexes.collection(coll, &collection_name);
        index.check_healthy()?;

        let ranked = index
            .healthy_wait(self.indexes.read())
            .await?
            .get(collection_name.as_ref())
            .map(|idx| idx.search_text(field, query))
            .unwrap_or_default();
        self.fetch_records(&index, ranked.into_iter().map(|(key, _)| key).collect())
            .await
    }

    /// Insert a record with automatic index updates. Over an existing id the record is
    /// replaced. Fails with [`StorageError::UniqueViolation`], writing nothing, if a
    /// `#[index(unique)]` field's value is held by another record.
    pub async fn insert<T: Indexed + Collection>(&self, record: &T) -> Result<(), StorageError> {
        // Over an existing id this replaces the record, and its index entries with it.
        self.put_records([record], false).await.map(|_| ())
    }

    /// Insert a record with lifecycle hooks
    ///
    /// Calls before_insert before saving, after_insert after saving.
    ///
    /// # Example
    /// ```no_run
    /// # use prkdb::indexed_storage::IndexedStorage;
    /// # use prkdb::prelude::*;
    /// # use prkdb::storage::InMemoryAdapter;
    /// # use prkdb_types::collection::{Hooks, SoftDeletable, Timestamped, Validatable, ValidationError};
    /// # use serde::{Deserialize, Serialize};
    /// # use std::collections::HashMap;
    /// # use std::sync::Arc;
    /// # use std::time::Duration;
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct User {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     age: u32,
    /// #     #[index]
    /// #     name: String,
    /// #     #[index]
    /// #     role: String,
    /// #     active: bool,
    /// #     email_verified: bool,
    /// #     deleted: bool,
    /// #     salary: f64,
    /// #     bio: String,
    /// #     birth_date: u64,
    /// #     created_at: u64,
    /// #     updated_at: u64,
    /// # }
    /// # impl SoftDeletable for User {
    /// #     fn is_deleted(&self) -> bool { self.deleted }
    /// #     fn mark_deleted(&mut self) { self.deleted = true; }
    /// #     fn restore(&mut self) { self.deleted = false; }
    /// # }
    /// # impl Timestamped for User {
    /// #     fn created_at(&self) -> u64 { self.created_at }
    /// #     fn updated_at(&self) -> u64 { self.updated_at }
    /// #     fn set_created_at(&mut self, t: u64) { self.created_at = t; }
    /// #     fn set_updated_at(&mut self, t: u64) { self.updated_at = t; }
    /// # }
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct Order {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     user_id: u64,
    /// #     total: f64,
    /// # }
    /// # fn sample_user() -> User {
    /// #     User {
    /// #         id: 1, age: 30, name: "Alice".into(), role: "admin".into(),
    /// #         active: true, email_verified: true, deleted: false, salary: 100.0,
    /// #         bio: "bio".into(), birth_date: 0, created_at: 0, updated_at: 0,
    /// #     }
    /// # }
    /// # async fn demo(db: &mut IndexedStorage<InMemoryAdapter>)
    /// #     -> Result<(), Box<dyn std::error::Error>> {
    /// # let storage = Arc::new(InMemoryAdapter::new());
    /// # let backup_storage = Arc::new(InMemoryAdapter::new());
    /// # let user_id: u64 = 1;
    /// # let now: u64 = 0;
    /// # let user = sample_user();
    /// # let new_user = sample_user();
    /// # let old_user = sample_user();
    /// # let updated_user = sample_user();
    /// # let user1 = sample_user();
    /// # let user2 = sample_user();
    /// # let _ = (&storage, &backup_storage, &user_id, &now, &user, &new_user,
    /// #          &old_user, &updated_user, &user1, &user2);
    /// impl Hooks for User {
    ///     fn before_insert(&mut self) -> Result<(), String> {
    ///         self.name = self.name.trim().to_string();
    ///         Ok(())
    ///     }
    ///     fn after_insert(&self) {
    ///         println!("User {} created", self.id);
    ///     }
    /// }
    ///
    /// let mut user = sample_user();
    /// db.insert_with_hooks(&mut user).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn insert_with_hooks<T>(&self, record: &mut T) -> Result<(), StorageError>
    where
        T: Indexed + Collection + prkdb_types::Hooks,
    {
        // Call before_insert hook
        record.before_insert().map_err(StorageError::Validation)?;

        // Insert the record
        self.insert(record).await?;

        // Call after_insert hook
        record.after_insert();

        Ok(())
    }

    /// Delete a record with lifecycle hooks
    pub async fn delete_with_hooks<T>(&self, record: &T) -> Result<(), StorageError>
    where
        T: Indexed + Collection + prkdb_types::Hooks,
    {
        // Call before_delete hook
        record.before_delete().map_err(StorageError::Validation)?;

        // Delete the record
        self.delete(record).await?;

        // Call after_delete hook
        record.after_delete();

        Ok(())
    }

    /// Insert a record with validation
    ///
    /// # Example
    /// ```no_run
    /// # use prkdb::indexed_storage::IndexedStorage;
    /// # use prkdb::prelude::*;
    /// # use prkdb::storage::InMemoryAdapter;
    /// # use prkdb_types::collection::{Hooks, SoftDeletable, Timestamped, Validatable, ValidationError};
    /// # use serde::{Deserialize, Serialize};
    /// # use std::collections::HashMap;
    /// # use std::sync::Arc;
    /// # use std::time::Duration;
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct User {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     age: u32,
    /// #     #[index]
    /// #     name: String,
    /// #     #[index]
    /// #     role: String,
    /// #     active: bool,
    /// #     email_verified: bool,
    /// #     deleted: bool,
    /// #     salary: f64,
    /// #     bio: String,
    /// #     birth_date: u64,
    /// #     created_at: u64,
    /// #     updated_at: u64,
    /// # }
    /// # impl SoftDeletable for User {
    /// #     fn is_deleted(&self) -> bool { self.deleted }
    /// #     fn mark_deleted(&mut self) { self.deleted = true; }
    /// #     fn restore(&mut self) { self.deleted = false; }
    /// # }
    /// # impl Timestamped for User {
    /// #     fn created_at(&self) -> u64 { self.created_at }
    /// #     fn updated_at(&self) -> u64 { self.updated_at }
    /// #     fn set_created_at(&mut self, t: u64) { self.created_at = t; }
    /// #     fn set_updated_at(&mut self, t: u64) { self.updated_at = t; }
    /// # }
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct Order {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     user_id: u64,
    /// #     total: f64,
    /// # }
    /// # fn sample_user() -> User {
    /// #     User {
    /// #         id: 1, age: 30, name: "Alice".into(), role: "admin".into(),
    /// #         active: true, email_verified: true, deleted: false, salary: 100.0,
    /// #         bio: "bio".into(), birth_date: 0, created_at: 0, updated_at: 0,
    /// #     }
    /// # }
    /// # async fn demo(db: &mut IndexedStorage<InMemoryAdapter>)
    /// #     -> Result<(), Box<dyn std::error::Error>> {
    /// # let storage = Arc::new(InMemoryAdapter::new());
    /// # let backup_storage = Arc::new(InMemoryAdapter::new());
    /// # let user_id: u64 = 1;
    /// # let now: u64 = 0;
    /// # let user = sample_user();
    /// # let new_user = sample_user();
    /// # let old_user = sample_user();
    /// # let updated_user = sample_user();
    /// # let user1 = sample_user();
    /// # let user2 = sample_user();
    /// # let _ = (&storage, &backup_storage, &user_id, &now, &user, &new_user,
    /// #          &old_user, &updated_user, &user1, &user2);
    /// impl Validatable for User {
    ///     fn validate(&self) -> Result<(), Vec<ValidationError>> {
    ///         let mut errors = Vec::new();
    ///         if self.name.is_empty() {
    ///             errors.push(ValidationError::new("name", "cannot be empty"));
    ///         }
    ///         if errors.is_empty() { Ok(()) } else { Err(errors) }
    ///     }
    /// }
    ///
    /// // Will fail if validation fails
    /// db.insert_validated(&user).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn insert_validated<T>(&self, record: &T) -> Result<(), StorageError>
    where
        T: Indexed + Collection + prkdb_types::Validatable,
    {
        // Run validation first
        if let Err(errors) = record.validate() {
            let messages: Vec<String> = errors.iter().map(|e| e.to_string()).collect();
            return Err(StorageError::Validation(messages.join("; ")));
        }

        // Proceed with normal insert
        self.insert(record).await
    }

    /// Insert with automatic timestamp initialization
    ///
    /// Sets created_at and updated_at to current time before insert.
    ///
    /// # Example
    /// ```no_run
    /// # use prkdb::indexed_storage::IndexedStorage;
    /// # use prkdb::prelude::*;
    /// # use prkdb::storage::InMemoryAdapter;
    /// # use prkdb_types::collection::{Hooks, SoftDeletable, Timestamped, Validatable, ValidationError};
    /// # use serde::{Deserialize, Serialize};
    /// # use std::collections::HashMap;
    /// # use std::sync::Arc;
    /// # use std::time::Duration;
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct User {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     age: u32,
    /// #     #[index]
    /// #     name: String,
    /// #     #[index]
    /// #     role: String,
    /// #     active: bool,
    /// #     email_verified: bool,
    /// #     deleted: bool,
    /// #     salary: f64,
    /// #     bio: String,
    /// #     birth_date: u64,
    /// #     created_at: u64,
    /// #     updated_at: u64,
    /// # }
    /// # impl SoftDeletable for User {
    /// #     fn is_deleted(&self) -> bool { self.deleted }
    /// #     fn mark_deleted(&mut self) { self.deleted = true; }
    /// #     fn restore(&mut self) { self.deleted = false; }
    /// # }
    /// # impl Timestamped for User {
    /// #     fn created_at(&self) -> u64 { self.created_at }
    /// #     fn updated_at(&self) -> u64 { self.updated_at }
    /// #     fn set_created_at(&mut self, t: u64) { self.created_at = t; }
    /// #     fn set_updated_at(&mut self, t: u64) { self.updated_at = t; }
    /// # }
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct Order {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     user_id: u64,
    /// #     total: f64,
    /// # }
    /// # fn sample_user() -> User {
    /// #     User {
    /// #         id: 1, age: 30, name: "Alice".into(), role: "admin".into(),
    /// #         active: true, email_verified: true, deleted: false, salary: 100.0,
    /// #         bio: "bio".into(), birth_date: 0, created_at: 0, updated_at: 0,
    /// #     }
    /// # }
    /// # async fn demo(db: &mut IndexedStorage<InMemoryAdapter>)
    /// #     -> Result<(), Box<dyn std::error::Error>> {
    /// # let storage = Arc::new(InMemoryAdapter::new());
    /// # let backup_storage = Arc::new(InMemoryAdapter::new());
    /// # let user_id: u64 = 1;
    /// # let now: u64 = 0;
    /// # let user = sample_user();
    /// # let new_user = sample_user();
    /// # let old_user = sample_user();
    /// # let updated_user = sample_user();
    /// # let user1 = sample_user();
    /// # let user2 = sample_user();
    /// # let _ = (&storage, &backup_storage, &user_id, &now, &user, &new_user,
    /// #          &old_user, &updated_user, &user1, &user2);
    /// let mut user = User {
    ///     id: 1, name: "Alice".into(), created_at: 0, updated_at: 0,
    ///     ..sample_user()
    /// };
    /// db.insert_timestamped(&mut user).await?;
    /// println!("Created at: {}", user.created_at);
    /// # Ok(())
    /// # }
    /// ```
    pub async fn insert_timestamped<T>(&self, record: &mut T) -> Result<(), StorageError>
    where
        T: Indexed + Collection + prkdb_types::Timestamped,
    {
        record.init_timestamps();
        self.insert(record).await
    }

    /// Upsert with automatic timestamp update
    ///
    /// Sets updated_at to current time, sets created_at only if new record.
    pub async fn upsert_timestamped<T>(&self, record: &mut T) -> Result<bool, StorageError>
    where
        T: Indexed + Collection + prkdb_types::Timestamped,
    {
        let (coll, index) = self.resolve::<T>(true).await?.ok_or_else(|| {
            StorageError::Internal(
                "allocating indexed collection lookup returned no collection".into(),
            )
        })?;
        let pk = encode_record_key(&[], coll, record.id())?;
        let held = im::reserve(
            &*self.storage,
            &self.field_indexes,
            coll,
            &index.name,
            IndexSpec::of::<T>(),
            vec![pk.clone().into()],
        )
        .await
        .map_err(im::callback_not_run)?;
        let exists = held
            .index()
            .healthy_wait(self.storage.get(&pk))
            .await
            .map_err(im::callback_not_run)??
            .is_some();
        if exists {
            record.touch();
        } else {
            record.init_timestamps();
        }
        let write = Self::put_write(coll, record)?;
        if &*write.pk != pk.as_slice() {
            return Err(StorageError::Validation(
                "timestamp callbacks must preserve the primary key".into(),
            ));
        }
        // Carry the same reservation through registration; reacquiring it would deadlock.
        self.commit_groups(
            smallvec::smallvec![Self::group::<T>(coll, smallvec::smallvec![write])],
            Some(held),
            false,
        )
        .await?;
        Ok(exists)
    }

    /// Upsert a record (insert or update if exists)
    ///
    /// If a record with the same ID exists, it will be replaced.
    /// If not, a new record will be inserted.
    ///
    /// # Example
    /// ```no_run
    /// # use prkdb::indexed_storage::IndexedStorage;
    /// # use prkdb::prelude::*;
    /// # use prkdb::storage::InMemoryAdapter;
    /// # use prkdb_types::collection::{Hooks, SoftDeletable, Timestamped, Validatable, ValidationError};
    /// # use serde::{Deserialize, Serialize};
    /// # use std::collections::HashMap;
    /// # use std::sync::Arc;
    /// # use std::time::Duration;
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct User {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     age: u32,
    /// #     #[index]
    /// #     name: String,
    /// #     #[index]
    /// #     role: String,
    /// #     active: bool,
    /// #     email_verified: bool,
    /// #     deleted: bool,
    /// #     salary: f64,
    /// #     bio: String,
    /// #     birth_date: u64,
    /// #     created_at: u64,
    /// #     updated_at: u64,
    /// # }
    /// # impl SoftDeletable for User {
    /// #     fn is_deleted(&self) -> bool { self.deleted }
    /// #     fn mark_deleted(&mut self) { self.deleted = true; }
    /// #     fn restore(&mut self) { self.deleted = false; }
    /// # }
    /// # impl Timestamped for User {
    /// #     fn created_at(&self) -> u64 { self.created_at }
    /// #     fn updated_at(&self) -> u64 { self.updated_at }
    /// #     fn set_created_at(&mut self, t: u64) { self.created_at = t; }
    /// #     fn set_updated_at(&mut self, t: u64) { self.updated_at = t; }
    /// # }
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct Order {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     user_id: u64,
    /// #     total: f64,
    /// # }
    /// # fn sample_user() -> User {
    /// #     User {
    /// #         id: 1, age: 30, name: "Alice".into(), role: "admin".into(),
    /// #         active: true, email_verified: true, deleted: false, salary: 100.0,
    /// #         bio: "bio".into(), birth_date: 0, created_at: 0, updated_at: 0,
    /// #     }
    /// # }
    /// # async fn demo(db: &mut IndexedStorage<InMemoryAdapter>)
    /// #     -> Result<(), Box<dyn std::error::Error>> {
    /// # let storage = Arc::new(InMemoryAdapter::new());
    /// # let backup_storage = Arc::new(InMemoryAdapter::new());
    /// # let user_id: u64 = 1;
    /// # let now: u64 = 0;
    /// # let user = sample_user();
    /// # let new_user = sample_user();
    /// # let old_user = sample_user();
    /// # let updated_user = sample_user();
    /// # let user1 = sample_user();
    /// # let user2 = sample_user();
    /// # let _ = (&storage, &backup_storage, &user_id, &now, &user, &new_user,
    /// #          &old_user, &updated_user, &user1, &user2);
    /// // Always works, whether user exists or not
    /// db.upsert(&user).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn upsert<T: Indexed + Collection>(&self, record: &T) -> Result<bool, StorageError> {
        // The prior record is read under the collection's write lock and its index entries
        // replaced by the new record's (KEY-02).
        let done = self.put_records([record], true).await?;
        Ok(done.iter().any(|c| c.existed)) // true if updated, false if inserted
    }

    /// Check if a record exists by ID
    ///
    /// # Example
    /// ```no_run
    /// # use prkdb::indexed_storage::IndexedStorage;
    /// # use prkdb::prelude::*;
    /// # use prkdb::storage::InMemoryAdapter;
    /// # use prkdb_types::collection::{Hooks, SoftDeletable, Timestamped, Validatable, ValidationError};
    /// # use serde::{Deserialize, Serialize};
    /// # use std::collections::HashMap;
    /// # use std::sync::Arc;
    /// # use std::time::Duration;
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct User {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     age: u32,
    /// #     #[index]
    /// #     name: String,
    /// #     #[index]
    /// #     role: String,
    /// #     active: bool,
    /// #     email_verified: bool,
    /// #     deleted: bool,
    /// #     salary: f64,
    /// #     bio: String,
    /// #     birth_date: u64,
    /// #     created_at: u64,
    /// #     updated_at: u64,
    /// # }
    /// # impl SoftDeletable for User {
    /// #     fn is_deleted(&self) -> bool { self.deleted }
    /// #     fn mark_deleted(&mut self) { self.deleted = true; }
    /// #     fn restore(&mut self) { self.deleted = false; }
    /// # }
    /// # impl Timestamped for User {
    /// #     fn created_at(&self) -> u64 { self.created_at }
    /// #     fn updated_at(&self) -> u64 { self.updated_at }
    /// #     fn set_created_at(&mut self, t: u64) { self.created_at = t; }
    /// #     fn set_updated_at(&mut self, t: u64) { self.updated_at = t; }
    /// # }
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct Order {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     user_id: u64,
    /// #     total: f64,
    /// # }
    /// # fn sample_user() -> User {
    /// #     User {
    /// #         id: 1, age: 30, name: "Alice".into(), role: "admin".into(),
    /// #         active: true, email_verified: true, deleted: false, salary: 100.0,
    /// #         bio: "bio".into(), birth_date: 0, created_at: 0, updated_at: 0,
    /// #     }
    /// # }
    /// # async fn demo(db: &mut IndexedStorage<InMemoryAdapter>)
    /// #     -> Result<(), Box<dyn std::error::Error>> {
    /// # let storage = Arc::new(InMemoryAdapter::new());
    /// # let backup_storage = Arc::new(InMemoryAdapter::new());
    /// # let user_id: u64 = 1;
    /// # let now: u64 = 0;
    /// # let user = sample_user();
    /// # let new_user = sample_user();
    /// # let old_user = sample_user();
    /// # let updated_user = sample_user();
    /// # let user1 = sample_user();
    /// # let user2 = sample_user();
    /// # let _ = (&storage, &backup_storage, &user_id, &now, &user, &new_user,
    /// #          &old_user, &updated_user, &user1, &user2);
    /// if db.exists::<User>(&user_id).await? {
    ///     println!("User exists!");
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn exists<T: Collection>(&self, id: &T::Id) -> Result<bool, StorageError> {
        match self.existing_key::<T>(id).await? {
            Some((primary_key, index)) => Ok(index
                .healthy_wait(self.storage.get(&primary_key))
                .await??
                .is_some()),
            None => Ok(false),
        }
    }

    /// Update a record using a closure
    ///
    /// Loads the existing record, applies the update function, and saves it back.
    /// Returns None if the record doesn't exist.
    ///
    /// # Example
    /// ```no_run
    /// # use prkdb::indexed_storage::IndexedStorage;
    /// # use prkdb::prelude::*;
    /// # use prkdb::storage::InMemoryAdapter;
    /// # use prkdb_types::collection::{Hooks, SoftDeletable, Timestamped, Validatable, ValidationError};
    /// # use serde::{Deserialize, Serialize};
    /// # use std::collections::HashMap;
    /// # use std::sync::Arc;
    /// # use std::time::Duration;
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct User {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     age: u32,
    /// #     #[index]
    /// #     name: String,
    /// #     #[index]
    /// #     role: String,
    /// #     active: bool,
    /// #     email_verified: bool,
    /// #     deleted: bool,
    /// #     salary: f64,
    /// #     bio: String,
    /// #     birth_date: u64,
    /// #     created_at: u64,
    /// #     updated_at: u64,
    /// # }
    /// # impl SoftDeletable for User {
    /// #     fn is_deleted(&self) -> bool { self.deleted }
    /// #     fn mark_deleted(&mut self) { self.deleted = true; }
    /// #     fn restore(&mut self) { self.deleted = false; }
    /// # }
    /// # impl Timestamped for User {
    /// #     fn created_at(&self) -> u64 { self.created_at }
    /// #     fn updated_at(&self) -> u64 { self.updated_at }
    /// #     fn set_created_at(&mut self, t: u64) { self.created_at = t; }
    /// #     fn set_updated_at(&mut self, t: u64) { self.updated_at = t; }
    /// # }
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct Order {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     user_id: u64,
    /// #     total: f64,
    /// # }
    /// # fn sample_user() -> User {
    /// #     User {
    /// #         id: 1, age: 30, name: "Alice".into(), role: "admin".into(),
    /// #         active: true, email_verified: true, deleted: false, salary: 100.0,
    /// #         bio: "bio".into(), birth_date: 0, created_at: 0, updated_at: 0,
    /// #     }
    /// # }
    /// # async fn demo(db: &mut IndexedStorage<InMemoryAdapter>)
    /// #     -> Result<(), Box<dyn std::error::Error>> {
    /// # let storage = Arc::new(InMemoryAdapter::new());
    /// # let backup_storage = Arc::new(InMemoryAdapter::new());
    /// # let user_id: u64 = 1;
    /// # let now: u64 = 0;
    /// # let user = sample_user();
    /// # let new_user = sample_user();
    /// # let old_user = sample_user();
    /// # let updated_user = sample_user();
    /// # let user1 = sample_user();
    /// # let user2 = sample_user();
    /// # let _ = (&storage, &backup_storage, &user_id, &now, &user, &new_user,
    /// #          &old_user, &updated_user, &user1, &user2);
    /// let updated = db.update::<User, _>(&user_id, |user| {
    ///     user.name = "New Name".to_string();
    ///     user.age += 1;
    /// }).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn update<T, F>(&self, id: &T::Id, update_fn: F) -> Result<Option<T>, StorageError>
    where
        T: Indexed + Collection + DeserializeOwned,
        F: FnOnce(&mut T),
    {
        let Some((coll, _)) = self.resolve::<T>(false).await? else {
            return Ok(None);
        };
        let pk = encode_record_key(&[], coll, id)?;
        let held = im::reserve(
            &*self.storage,
            &self.field_indexes,
            coll,
            &T::persisted_name(),
            IndexSpec::of::<T>(),
            vec![pk.clone().into()],
        )
        .await
        .map_err(im::callback_not_run)?;
        let current = held
            .index()
            .healthy_wait(self.storage.get(&pk))
            .await
            .map_err(im::callback_not_run)??;
        let Some(data) = current else {
            return Ok(None);
        };
        let mut record: T = serde_json::from_slice(&data)
            .map_err(|e| StorageError::Deserialization(format!("Failed to deserialize: {}", e)))?;
        update_fn(&mut record);
        let write = Self::put_write(coll, &record)?;
        if &*write.pk != pk.as_slice() {
            return Err(StorageError::Validation(
                "update callbacks must preserve the primary key".into(),
            ));
        }
        self.commit_groups(
            smallvec::smallvec![Self::group::<T>(coll, smallvec::smallvec![write])],
            Some(held),
            false,
        )
        .await?;
        Ok(Some(record))
    }

    /// Soft delete a record (mark as deleted instead of removing)
    ///
    /// # Example
    /// ```no_run
    /// # use prkdb::indexed_storage::IndexedStorage;
    /// # use prkdb::prelude::*;
    /// # use prkdb::storage::InMemoryAdapter;
    /// # use prkdb_types::collection::{Hooks, SoftDeletable, Timestamped, Validatable, ValidationError};
    /// # use serde::{Deserialize, Serialize};
    /// # use std::collections::HashMap;
    /// # use std::sync::Arc;
    /// # use std::time::Duration;
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct User {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     age: u32,
    /// #     #[index]
    /// #     name: String,
    /// #     #[index]
    /// #     role: String,
    /// #     active: bool,
    /// #     email_verified: bool,
    /// #     deleted: bool,
    /// #     salary: f64,
    /// #     bio: String,
    /// #     birth_date: u64,
    /// #     created_at: u64,
    /// #     updated_at: u64,
    /// # }
    /// # impl SoftDeletable for User {
    /// #     fn is_deleted(&self) -> bool { self.deleted }
    /// #     fn mark_deleted(&mut self) { self.deleted = true; }
    /// #     fn restore(&mut self) { self.deleted = false; }
    /// # }
    /// # impl Timestamped for User {
    /// #     fn created_at(&self) -> u64 { self.created_at }
    /// #     fn updated_at(&self) -> u64 { self.updated_at }
    /// #     fn set_created_at(&mut self, t: u64) { self.created_at = t; }
    /// #     fn set_updated_at(&mut self, t: u64) { self.updated_at = t; }
    /// # }
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct Order {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     user_id: u64,
    /// #     total: f64,
    /// # }
    /// # fn sample_user() -> User {
    /// #     User {
    /// #         id: 1, age: 30, name: "Alice".into(), role: "admin".into(),
    /// #         active: true, email_verified: true, deleted: false, salary: 100.0,
    /// #         bio: "bio".into(), birth_date: 0, created_at: 0, updated_at: 0,
    /// #     }
    /// # }
    /// # async fn demo(db: &mut IndexedStorage<InMemoryAdapter>)
    /// #     -> Result<(), Box<dyn std::error::Error>> {
    /// # let storage = Arc::new(InMemoryAdapter::new());
    /// # let backup_storage = Arc::new(InMemoryAdapter::new());
    /// # let user_id: u64 = 1;
    /// # let now: u64 = 0;
    /// # let user = sample_user();
    /// # let new_user = sample_user();
    /// # let old_user = sample_user();
    /// # let updated_user = sample_user();
    /// # let user1 = sample_user();
    /// # let user2 = sample_user();
    /// # let _ = (&storage, &backup_storage, &user_id, &now, &user, &new_user,
    /// #          &old_user, &updated_user, &user1, &user2);
    /// // Mark user as deleted (keeps data)
    /// db.soft_delete::<User>(&user_id).await?;
    ///
    /// // Query only active records
    /// let active = db.query::<User>()
    ///     .filter(|u| u.is_active())
    ///     .collect().await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn soft_delete<T>(&self, id: &T::Id) -> Result<bool, StorageError>
    where
        T: Indexed + Collection + DeserializeOwned + prkdb_types::SoftDeletable,
    {
        Ok(self
            .update::<T, _>(id, |record| record.mark_deleted())
            .await?
            .is_some())
    }

    /// Restore a soft-deleted record
    ///
    /// # Example
    /// ```no_run
    /// # use prkdb::indexed_storage::IndexedStorage;
    /// # use prkdb::prelude::*;
    /// # use prkdb::storage::InMemoryAdapter;
    /// # use prkdb_types::collection::{Hooks, SoftDeletable, Timestamped, Validatable, ValidationError};
    /// # use serde::{Deserialize, Serialize};
    /// # use std::collections::HashMap;
    /// # use std::sync::Arc;
    /// # use std::time::Duration;
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct User {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     age: u32,
    /// #     #[index]
    /// #     name: String,
    /// #     #[index]
    /// #     role: String,
    /// #     active: bool,
    /// #     email_verified: bool,
    /// #     deleted: bool,
    /// #     salary: f64,
    /// #     bio: String,
    /// #     birth_date: u64,
    /// #     created_at: u64,
    /// #     updated_at: u64,
    /// # }
    /// # impl SoftDeletable for User {
    /// #     fn is_deleted(&self) -> bool { self.deleted }
    /// #     fn mark_deleted(&mut self) { self.deleted = true; }
    /// #     fn restore(&mut self) { self.deleted = false; }
    /// # }
    /// # impl Timestamped for User {
    /// #     fn created_at(&self) -> u64 { self.created_at }
    /// #     fn updated_at(&self) -> u64 { self.updated_at }
    /// #     fn set_created_at(&mut self, t: u64) { self.created_at = t; }
    /// #     fn set_updated_at(&mut self, t: u64) { self.updated_at = t; }
    /// # }
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct Order {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     user_id: u64,
    /// #     total: f64,
    /// # }
    /// # fn sample_user() -> User {
    /// #     User {
    /// #         id: 1, age: 30, name: "Alice".into(), role: "admin".into(),
    /// #         active: true, email_verified: true, deleted: false, salary: 100.0,
    /// #         bio: "bio".into(), birth_date: 0, created_at: 0, updated_at: 0,
    /// #     }
    /// # }
    /// # async fn demo(db: &mut IndexedStorage<InMemoryAdapter>)
    /// #     -> Result<(), Box<dyn std::error::Error>> {
    /// # let storage = Arc::new(InMemoryAdapter::new());
    /// # let backup_storage = Arc::new(InMemoryAdapter::new());
    /// # let user_id: u64 = 1;
    /// # let now: u64 = 0;
    /// # let user = sample_user();
    /// # let new_user = sample_user();
    /// # let old_user = sample_user();
    /// # let updated_user = sample_user();
    /// # let user1 = sample_user();
    /// # let user2 = sample_user();
    /// # let _ = (&storage, &backup_storage, &user_id, &now, &user, &new_user,
    /// #          &old_user, &updated_user, &user1, &user2);
    /// // Undo soft delete
    /// db.restore::<User>(&user_id).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn restore<T>(&self, id: &T::Id) -> Result<bool, StorageError>
    where
        T: Indexed + Collection + DeserializeOwned + prkdb_types::SoftDeletable,
    {
        Ok(self
            .update::<T, _>(id, |record| record.restore())
            .await?
            .is_some())
    }

    /// Query only active (non-deleted) records
    ///
    /// # Example
    /// ```no_run
    /// # use prkdb::indexed_storage::IndexedStorage;
    /// # use prkdb::prelude::*;
    /// # use prkdb::storage::InMemoryAdapter;
    /// # use prkdb_types::collection::{Hooks, SoftDeletable, Timestamped, Validatable, ValidationError};
    /// # use serde::{Deserialize, Serialize};
    /// # use std::collections::HashMap;
    /// # use std::sync::Arc;
    /// # use std::time::Duration;
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct User {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     age: u32,
    /// #     #[index]
    /// #     name: String,
    /// #     #[index]
    /// #     role: String,
    /// #     active: bool,
    /// #     email_verified: bool,
    /// #     deleted: bool,
    /// #     salary: f64,
    /// #     bio: String,
    /// #     birth_date: u64,
    /// #     created_at: u64,
    /// #     updated_at: u64,
    /// # }
    /// # impl SoftDeletable for User {
    /// #     fn is_deleted(&self) -> bool { self.deleted }
    /// #     fn mark_deleted(&mut self) { self.deleted = true; }
    /// #     fn restore(&mut self) { self.deleted = false; }
    /// # }
    /// # impl Timestamped for User {
    /// #     fn created_at(&self) -> u64 { self.created_at }
    /// #     fn updated_at(&self) -> u64 { self.updated_at }
    /// #     fn set_created_at(&mut self, t: u64) { self.created_at = t; }
    /// #     fn set_updated_at(&mut self, t: u64) { self.updated_at = t; }
    /// # }
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct Order {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     user_id: u64,
    /// #     total: f64,
    /// # }
    /// # fn sample_user() -> User {
    /// #     User {
    /// #         id: 1, age: 30, name: "Alice".into(), role: "admin".into(),
    /// #         active: true, email_verified: true, deleted: false, salary: 100.0,
    /// #         bio: "bio".into(), birth_date: 0, created_at: 0, updated_at: 0,
    /// #     }
    /// # }
    /// # async fn demo(db: &mut IndexedStorage<InMemoryAdapter>)
    /// #     -> Result<(), Box<dyn std::error::Error>> {
    /// # let storage = Arc::new(InMemoryAdapter::new());
    /// # let backup_storage = Arc::new(InMemoryAdapter::new());
    /// # let user_id: u64 = 1;
    /// # let now: u64 = 0;
    /// # let user = sample_user();
    /// # let new_user = sample_user();
    /// # let old_user = sample_user();
    /// # let updated_user = sample_user();
    /// # let user1 = sample_user();
    /// # let user2 = sample_user();
    /// # let _ = (&storage, &backup_storage, &user_id, &now, &user, &new_user,
    /// #          &old_user, &updated_user, &user1, &user2);
    /// let active_users = db.query_active::<User>().await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn query_active<T>(&self) -> Result<Vec<T>, StorageError>
    where
        T: Indexed + Collection + DeserializeOwned + prkdb_types::SoftDeletable,
    {
        let all: Vec<T> = self.all().await?;
        Ok(all.into_iter().filter(|r| r.is_active()).collect())
    }

    /// Query by indexed field. Every returned record is re-checked against `value`.
    pub async fn query_by<T: Indexed + Collection + DeserializeOwned>(
        &self,
        field: &str,
        value: &impl Serialize,
    ) -> Result<Vec<T>, StorageError> {
        let value = encode_query_value(value)?;
        let (index, primary_keys) = self
            .index_keys::<T>(|fields| fields.lookup(field, &value))
            .await?;
        self.fetch_matching(index.as_deref(), primary_keys, field, |v| {
            v == value.as_slice()
        })
        .await
    }

    /// Query for unique index (returns Option)
    pub async fn query_unique_by<T: Indexed + Collection + DeserializeOwned>(
        &self,
        field: &str,
        value: &impl Serialize,
    ) -> Result<Option<T>, StorageError> {
        let results = self.query_by::<T>(field, value).await?;
        Ok(results.into_iter().next())
    }

    /// Delete the record stored under `record`'s id and its index entries.
    pub async fn delete<T: Indexed + Collection>(&self, record: &T) -> Result<(), StorageError> {
        // Deletes by id; the index entries removed are the stored record's, whatever
        // `record`'s other fields say (KEY-02).
        self.delete_ids::<T>([record.id()]).await.map(|_| ())
    }

    /// Get by primary key
    pub async fn get<T: Collection + DeserializeOwned>(
        &self,
        id: &T::Id,
    ) -> Result<Option<T>, StorageError>
    where
        T::Id: Serialize,
    {
        let Some((primary_key, index)) = self.existing_key::<T>(id).await? else {
            return Ok(None);
        };
        match index.healthy_wait(self.storage.get(&primary_key)).await?? {
            Some(data) => {
                let record: T = serde_json::from_slice(&data).map_err(|e| {
                    StorageError::Deserialization(format!("Failed to deserialize: {}", e))
                })?;
                Ok(Some(record))
            }
            None => Ok(None),
        }
    }

    /// Query by range on indexed field: from `start` up to, not including, `end`
    /// ([`Self::query_range_lockfree`] includes both).
    /// Uses BTreeMap's efficient range iteration - O(log n + k) where k = results
    pub async fn query_range<T: Indexed + Collection + DeserializeOwned>(
        &self,
        field: &str,
        start: &impl Serialize,
        end: &impl Serialize,
    ) -> Result<Vec<T>, StorageError> {
        let start = encode_query_value(start)?;
        let end = encode_query_value(end)?;
        let (index, primary_keys) = self
            .index_keys::<T>(|fields| {
                fields.range(
                    field,
                    std::ops::Bound::Included(&start),
                    std::ops::Bound::Excluded(&end),
                )
            })
            .await?;
        self.fetch_matching(index.as_deref(), primary_keys, field, |v| {
            v >= start.as_slice() && v < end.as_slice()
        })
        .await
    }

    /// Range query on an indexed field, both bounds inclusive. Results are in value order;
    /// values sort as values (numbers numerically), not as their JSON text.
    ///
    /// # Example
    /// ```no_run
    /// # use prkdb::indexed_storage::IndexedStorage;
    /// # use prkdb::prelude::*;
    /// # use prkdb::storage::InMemoryAdapter;
    /// # use prkdb_types::collection::{Hooks, SoftDeletable, Timestamped, Validatable, ValidationError};
    /// # use serde::{Deserialize, Serialize};
    /// # use std::collections::HashMap;
    /// # use std::sync::Arc;
    /// # use std::time::Duration;
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct User {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     age: u32,
    /// #     #[index]
    /// #     name: String,
    /// #     #[index]
    /// #     role: String,
    /// #     active: bool,
    /// #     email_verified: bool,
    /// #     deleted: bool,
    /// #     salary: f64,
    /// #     bio: String,
    /// #     birth_date: u64,
    /// #     created_at: u64,
    /// #     updated_at: u64,
    /// # }
    /// # impl SoftDeletable for User {
    /// #     fn is_deleted(&self) -> bool { self.deleted }
    /// #     fn mark_deleted(&mut self) { self.deleted = true; }
    /// #     fn restore(&mut self) { self.deleted = false; }
    /// # }
    /// # impl Timestamped for User {
    /// #     fn created_at(&self) -> u64 { self.created_at }
    /// #     fn updated_at(&self) -> u64 { self.updated_at }
    /// #     fn set_created_at(&mut self, t: u64) { self.created_at = t; }
    /// #     fn set_updated_at(&mut self, t: u64) { self.updated_at = t; }
    /// # }
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct Order {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     user_id: u64,
    /// #     total: f64,
    /// # }
    /// # fn sample_user() -> User {
    /// #     User {
    /// #         id: 1, age: 30, name: "Alice".into(), role: "admin".into(),
    /// #         active: true, email_verified: true, deleted: false, salary: 100.0,
    /// #         bio: "bio".into(), birth_date: 0, created_at: 0, updated_at: 0,
    /// #     }
    /// # }
    /// # async fn demo(db: &mut IndexedStorage<InMemoryAdapter>)
    /// #     -> Result<(), Box<dyn std::error::Error>> {
    /// # let storage = Arc::new(InMemoryAdapter::new());
    /// # let backup_storage = Arc::new(InMemoryAdapter::new());
    /// # let user_id: u64 = 1;
    /// # let now: u64 = 0;
    /// # let user = sample_user();
    /// # let new_user = sample_user();
    /// # let old_user = sample_user();
    /// # let updated_user = sample_user();
    /// # let user1 = sample_user();
    /// # let user2 = sample_user();
    /// # let _ = (&storage, &backup_storage, &user_id, &now, &user, &new_user,
    /// #          &old_user, &updated_user, &user1, &user2);
    /// // Find users with scores between 50 and 100
    /// let users: Vec<User> = db.query_range_lockfree("score", &50, &100).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn query_range_lockfree<T: Indexed + Collection + DeserializeOwned>(
        &self,
        field: &str,
        start: &impl Serialize,
        end: &impl Serialize,
    ) -> Result<Vec<T>, StorageError> {
        let start = encode_query_value(start)?;
        let end = encode_query_value(end)?;
        let (index, primary_keys) = self
            .index_keys::<T>(|fields| {
                fields.range(
                    field,
                    std::ops::Bound::Included(&start),
                    std::ops::Bound::Included(&end),
                )
            })
            .await?;
        self.fetch_matching(index.as_deref(), primary_keys, field, |v| {
            v >= start.as_slice() && v <= end.as_slice()
        })
        .await
    }

    /// Query with cursor-based pagination
    ///
    /// Efficient for large datasets - only fetches `limit` records.
    /// Returns records and next cursor for continuation.
    ///
    /// # Example
    /// ```no_run
    /// # use prkdb::indexed_storage::IndexedStorage;
    /// # use prkdb::prelude::*;
    /// # use prkdb::storage::InMemoryAdapter;
    /// # use prkdb_types::collection::{Hooks, SoftDeletable, Timestamped, Validatable, ValidationError};
    /// # use serde::{Deserialize, Serialize};
    /// # use std::collections::HashMap;
    /// # use std::sync::Arc;
    /// # use std::time::Duration;
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct User {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     age: u32,
    /// #     #[index]
    /// #     name: String,
    /// #     #[index]
    /// #     role: String,
    /// #     active: bool,
    /// #     email_verified: bool,
    /// #     deleted: bool,
    /// #     salary: f64,
    /// #     bio: String,
    /// #     birth_date: u64,
    /// #     created_at: u64,
    /// #     updated_at: u64,
    /// # }
    /// # impl SoftDeletable for User {
    /// #     fn is_deleted(&self) -> bool { self.deleted }
    /// #     fn mark_deleted(&mut self) { self.deleted = true; }
    /// #     fn restore(&mut self) { self.deleted = false; }
    /// # }
    /// # impl Timestamped for User {
    /// #     fn created_at(&self) -> u64 { self.created_at }
    /// #     fn updated_at(&self) -> u64 { self.updated_at }
    /// #     fn set_created_at(&mut self, t: u64) { self.created_at = t; }
    /// #     fn set_updated_at(&mut self, t: u64) { self.updated_at = t; }
    /// # }
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct Order {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     user_id: u64,
    /// #     total: f64,
    /// # }
    /// # fn sample_user() -> User {
    /// #     User {
    /// #         id: 1, age: 30, name: "Alice".into(), role: "admin".into(),
    /// #         active: true, email_verified: true, deleted: false, salary: 100.0,
    /// #         bio: "bio".into(), birth_date: 0, created_at: 0, updated_at: 0,
    /// #     }
    /// # }
    /// # async fn demo(db: &mut IndexedStorage<InMemoryAdapter>)
    /// #     -> Result<(), Box<dyn std::error::Error>> {
    /// # let storage = Arc::new(InMemoryAdapter::new());
    /// # let backup_storage = Arc::new(InMemoryAdapter::new());
    /// # let user_id: u64 = 1;
    /// # let now: u64 = 0;
    /// # let user = sample_user();
    /// # let new_user = sample_user();
    /// # let old_user = sample_user();
    /// # let updated_user = sample_user();
    /// # let user1 = sample_user();
    /// # let user2 = sample_user();
    /// # let _ = (&storage, &backup_storage, &user_id, &now, &user, &new_user,
    /// #          &old_user, &updated_user, &user1, &user2);
    /// // First page
    /// let (users, cursor) = db.query_with_cursor::<User>("role", &"admin", None, 100).await?;
    ///
    /// // Next page
    /// if let Some(cursor) = cursor {
    ///     let (more_users, _) = db.query_with_cursor::<User>("role", &"admin", Some(&cursor), 100).await?;
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn query_with_cursor<T: Indexed + Collection + DeserializeOwned>(
        &self,
        field: &str,
        value: &impl Serialize,
        cursor: Option<&[u8]>,
        limit: usize,
    ) -> Result<(Vec<T>, Option<Vec<u8>>), StorageError> {
        let value = encode_query_value(value)?;

        // Primary keys in key order, after the cursor.
        let (index, primary_keys) = self
            .index_keys::<T>(|fields| fields.lookup(field, &value))
            .await?;
        let mut keys_to_fetch = primary_keys;
        if let Some(last_key) = cursor {
            keys_to_fetch.retain(|key| key.as_slice() > last_key);
        }
        let has_more = keys_to_fetch.len() > limit;
        keys_to_fetch.truncate(limit);

        // Get next cursor (last key of current page)
        let next_cursor = if has_more {
            keys_to_fetch.last().cloned()
        } else {
            None
        };

        let records = self
            .fetch_matching(index.as_deref(), keys_to_fetch, field, |v| {
                v == value.as_slice()
            })
            .await?;

        Ok((records, next_cursor))
    }

    /// Query by prefix on indexed field (for string fields)
    /// Finds all records where the field starts with the given prefix
    pub async fn query_prefix<T: Indexed + Collection + DeserializeOwned>(
        &self,
        field: &str,
        prefix: &str,
    ) -> Result<Vec<T>, StorageError> {
        let prefix = encode_string_prefix(prefix);
        let (index, primary_keys) = self
            .index_keys::<T>(|fields| fields.prefix(field, &prefix))
            .await?;
        self.fetch_matching(index.as_deref(), primary_keys, field, |v| {
            v.starts_with(&prefix)
        })
        .await
    }

    /// Filter all records using a predicate
    /// Note: This is O(n) - scans all records. Use indexed queries when possible.
    ///
    pub async fn filter<T, F>(&self, predicate: F) -> Result<Vec<T>, StorageError>
    where
        T: Indexed + Collection + DeserializeOwned,
        F: Fn(&T) -> bool,
    {
        Ok(self
            .scan_collection::<T>()
            .await?
            .into_iter()
            .map(|(_, record)| record)
            .filter(|record| predicate(record))
            .collect())
    }

    /// Helper to fetch records by primary keys
    async fn fetch_records<T: DeserializeOwned>(
        &self,
        index: &CollectionIndex,
        primary_keys: Vec<Vec<u8>>,
    ) -> Result<Vec<T>, StorageError> {
        let mut results = Vec::new();
        for pk in primary_keys {
            if let Some(data) = index.healthy_wait(self.storage.get(&pk)).await?? {
                let record: T = serde_json::from_slice(&data).map_err(|e| {
                    StorageError::Deserialization(format!("Failed to deserialize: {}", e))
                })?;
                results.push(record);
            }
        }
        index.check_healthy()?;
        Ok(results)
    }

    // =========================================================================
    // COMPOUND INDEXES
    // =========================================================================

    /// Create a compound index on existing records
    ///
    /// # Example
    /// ```no_run
    /// # use prkdb::indexed_storage::IndexedStorage;
    /// # use prkdb::prelude::*;
    /// # use prkdb::storage::InMemoryAdapter;
    /// # use prkdb_types::collection::{Hooks, SoftDeletable, Timestamped, Validatable, ValidationError};
    /// # use serde::{Deserialize, Serialize};
    /// # use std::collections::HashMap;
    /// # use std::sync::Arc;
    /// # use std::time::Duration;
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct User {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     age: u32,
    /// #     #[index]
    /// #     name: String,
    /// #     #[index]
    /// #     role: String,
    /// #     active: bool,
    /// #     email_verified: bool,
    /// #     deleted: bool,
    /// #     salary: f64,
    /// #     bio: String,
    /// #     birth_date: u64,
    /// #     created_at: u64,
    /// #     updated_at: u64,
    /// # }
    /// # impl SoftDeletable for User {
    /// #     fn is_deleted(&self) -> bool { self.deleted }
    /// #     fn mark_deleted(&mut self) { self.deleted = true; }
    /// #     fn restore(&mut self) { self.deleted = false; }
    /// # }
    /// # impl Timestamped for User {
    /// #     fn created_at(&self) -> u64 { self.created_at }
    /// #     fn updated_at(&self) -> u64 { self.updated_at }
    /// #     fn set_created_at(&mut self, t: u64) { self.created_at = t; }
    /// #     fn set_updated_at(&mut self, t: u64) { self.updated_at = t; }
    /// # }
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct Order {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     user_id: u64,
    /// #     total: f64,
    /// # }
    /// # fn sample_user() -> User {
    /// #     User {
    /// #         id: 1, age: 30, name: "Alice".into(), role: "admin".into(),
    /// #         active: true, email_verified: true, deleted: false, salary: 100.0,
    /// #         bio: "bio".into(), birth_date: 0, created_at: 0, updated_at: 0,
    /// #     }
    /// # }
    /// # async fn demo(db: &mut IndexedStorage<InMemoryAdapter>)
    /// #     -> Result<(), Box<dyn std::error::Error>> {
    /// # let storage = Arc::new(InMemoryAdapter::new());
    /// # let backup_storage = Arc::new(InMemoryAdapter::new());
    /// # let user_id: u64 = 1;
    /// # let now: u64 = 0;
    /// # let user = sample_user();
    /// # let new_user = sample_user();
    /// # let old_user = sample_user();
    /// # let updated_user = sample_user();
    /// # let user1 = sample_user();
    /// # let user2 = sample_user();
    /// # let _ = (&storage, &backup_storage, &user_id, &now, &user, &new_user,
    /// #          &old_user, &updated_user, &user1, &user2);
    /// db.create_compound_index("role_age", |u: &User| {
    ///     vec![u.role.clone(), u.age.to_string()]
    /// }).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn create_compound_index<T, F>(
        &self,
        index_name: &str,
        key_fn: F,
    ) -> Result<usize, StorageError>
    where
        T: Indexed + Collection + DeserializeOwned,
        F: Fn(&T) -> Vec<String>,
    {
        let collection_name = T::persisted_name();
        let records = self.scan_collection::<T>().await?;
        let count = records.len();

        let mut indexes = self.indexes.write().await;
        let collection_index = indexes
            .entry(collection_name.into_owned())
            .or_insert_with(MemoryIndex::new);
        // Rebuilt from the stored records: entries of an earlier build may be stale.
        collection_index.compound_indexes.remove(index_name);

        for (primary_key, record) in records {
            let record = &record;

            // Create composite key from multiple field values
            let fields = key_fn(record);
            let composite_key = serde_json::to_vec(&fields).map_err(|e| {
                StorageError::Serialization(format!("Failed to serialize compound key: {}", e))
            })?;

            collection_index.add_compound(index_name, composite_key, primary_key);
        }

        Ok(count)
    }

    /// Query by compound index
    ///
    /// # Example
    /// ```no_run
    /// # use prkdb::indexed_storage::IndexedStorage;
    /// # use prkdb::prelude::*;
    /// # use prkdb::storage::InMemoryAdapter;
    /// # use prkdb_types::collection::{Hooks, SoftDeletable, Timestamped, Validatable, ValidationError};
    /// # use serde::{Deserialize, Serialize};
    /// # use std::collections::HashMap;
    /// # use std::sync::Arc;
    /// # use std::time::Duration;
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct User {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     age: u32,
    /// #     #[index]
    /// #     name: String,
    /// #     #[index]
    /// #     role: String,
    /// #     active: bool,
    /// #     email_verified: bool,
    /// #     deleted: bool,
    /// #     salary: f64,
    /// #     bio: String,
    /// #     birth_date: u64,
    /// #     created_at: u64,
    /// #     updated_at: u64,
    /// # }
    /// # impl SoftDeletable for User {
    /// #     fn is_deleted(&self) -> bool { self.deleted }
    /// #     fn mark_deleted(&mut self) { self.deleted = true; }
    /// #     fn restore(&mut self) { self.deleted = false; }
    /// # }
    /// # impl Timestamped for User {
    /// #     fn created_at(&self) -> u64 { self.created_at }
    /// #     fn updated_at(&self) -> u64 { self.updated_at }
    /// #     fn set_created_at(&mut self, t: u64) { self.created_at = t; }
    /// #     fn set_updated_at(&mut self, t: u64) { self.updated_at = t; }
    /// # }
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct Order {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     user_id: u64,
    /// #     total: f64,
    /// # }
    /// # fn sample_user() -> User {
    /// #     User {
    /// #         id: 1, age: 30, name: "Alice".into(), role: "admin".into(),
    /// #         active: true, email_verified: true, deleted: false, salary: 100.0,
    /// #         bio: "bio".into(), birth_date: 0, created_at: 0, updated_at: 0,
    /// #     }
    /// # }
    /// # async fn demo(db: &mut IndexedStorage<InMemoryAdapter>)
    /// #     -> Result<(), Box<dyn std::error::Error>> {
    /// # let storage = Arc::new(InMemoryAdapter::new());
    /// # let backup_storage = Arc::new(InMemoryAdapter::new());
    /// # let user_id: u64 = 1;
    /// # let now: u64 = 0;
    /// # let user = sample_user();
    /// # let new_user = sample_user();
    /// # let old_user = sample_user();
    /// # let updated_user = sample_user();
    /// # let user1 = sample_user();
    /// # let user2 = sample_user();
    /// # let _ = (&storage, &backup_storage, &user_id, &now, &user, &new_user,
    /// #          &old_user, &updated_user, &user1, &user2);
    /// let users = db.query_compound::<User>("role_age", vec!["Admin".into(), "30".into()]).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn query_compound<T: Indexed + Collection + DeserializeOwned>(
        &self,
        index_name: &str,
        values: Vec<String>,
    ) -> Result<Vec<T>, StorageError> {
        let collection_name = T::persisted_name();
        let Some(coll) = self.catalog.lookup_for::<T>().await? else {
            return Ok(Vec::new());
        };
        let index = self.field_indexes.collection(coll, &collection_name);
        let composite_key = serde_json::to_vec(&values).map_err(|e| {
            StorageError::Serialization(format!("Failed to serialize compound key: {}", e))
        })?;

        let primary_keys = {
            let indexes = index.healthy_wait(self.indexes.read()).await?;
            indexes
                .get(collection_name.as_ref())
                .map(|idx| idx.query_compound(index_name, &composite_key))
                .unwrap_or_default()
        };

        self.fetch_records(&index, primary_keys).await
    }

    // =========================================================================
    // BATCH OPERATIONS
    // =========================================================================

    /// Insert multiple records in a batch with automatic index updates
    ///
    /// This method is optimized for high throughput:
    /// - Bulk WAL write (single I/O operation for all records)
    /// - Unique values checked against the store and within the batch before the write
    /// - No RwLock contention - multiple threads can insert simultaneously
    ///
    /// # Performance
    /// - ~600k+ ops/sec on WAL storage
    /// - Throughput figure removed: unverified, see `docs/benchmarks/methodology.md`
    ///
    /// # Example
    /// ```no_run
    /// # use prkdb::indexed_storage::IndexedStorage;
    /// # use prkdb::prelude::*;
    /// # use prkdb::storage::InMemoryAdapter;
    /// # use prkdb_types::collection::{Hooks, SoftDeletable, Timestamped, Validatable, ValidationError};
    /// # use serde::{Deserialize, Serialize};
    /// # use std::collections::HashMap;
    /// # use std::sync::Arc;
    /// # use std::time::Duration;
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct User {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     age: u32,
    /// #     #[index]
    /// #     name: String,
    /// #     #[index]
    /// #     role: String,
    /// #     active: bool,
    /// #     email_verified: bool,
    /// #     deleted: bool,
    /// #     salary: f64,
    /// #     bio: String,
    /// #     birth_date: u64,
    /// #     created_at: u64,
    /// #     updated_at: u64,
    /// # }
    /// # impl SoftDeletable for User {
    /// #     fn is_deleted(&self) -> bool { self.deleted }
    /// #     fn mark_deleted(&mut self) { self.deleted = true; }
    /// #     fn restore(&mut self) { self.deleted = false; }
    /// # }
    /// # impl Timestamped for User {
    /// #     fn created_at(&self) -> u64 { self.created_at }
    /// #     fn updated_at(&self) -> u64 { self.updated_at }
    /// #     fn set_created_at(&mut self, t: u64) { self.created_at = t; }
    /// #     fn set_updated_at(&mut self, t: u64) { self.updated_at = t; }
    /// # }
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct Order {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     user_id: u64,
    /// #     total: f64,
    /// # }
    /// # fn sample_user() -> User {
    /// #     User {
    /// #         id: 1, age: 30, name: "Alice".into(), role: "admin".into(),
    /// #         active: true, email_verified: true, deleted: false, salary: 100.0,
    /// #         bio: "bio".into(), birth_date: 0, created_at: 0, updated_at: 0,
    /// #     }
    /// # }
    /// # async fn demo(db: &mut IndexedStorage<InMemoryAdapter>)
    /// #     -> Result<(), Box<dyn std::error::Error>> {
    /// # let storage = Arc::new(InMemoryAdapter::new());
    /// # let backup_storage = Arc::new(InMemoryAdapter::new());
    /// # let user_id: u64 = 1;
    /// # let now: u64 = 0;
    /// # let user = sample_user();
    /// # let new_user = sample_user();
    /// # let old_user = sample_user();
    /// # let updated_user = sample_user();
    /// # let user1 = sample_user();
    /// # let user2 = sample_user();
    /// # let _ = (&storage, &backup_storage, &user_id, &now, &user, &new_user,
    /// #          &old_user, &updated_user, &user1, &user2);
    /// let users = vec![
    ///     User { id: 1, name: "Alice".into(), ..sample_user() },
    ///     User { id: 2, name: "Bob".into(), ..sample_user() },
    /// ];
    /// db.insert_batch(&users).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn insert_batch<T: Indexed + Collection + Send + Sync>(
        &self,
        records: &[T],
    ) -> Result<usize, StorageError> {
        if records.is_empty() {
            return Ok(0);
        }
        // One `submit_batch` (one WAL frame); unique values are checked against the
        // indexes, in-flight writes and the rest of the batch before it is written.
        self.put_records(records, false).await?;
        Ok(records.len())
    }

    /// Delete multiple records in a batch with automatic index updates
    ///
    /// Returns the number of accepted requested records, including duplicates and absent
    /// ids. One `submit_batch` (one WAL frame) removes the stored records' index values.
    pub async fn delete_batch<T: Indexed + Collection + Send + Sync>(
        &self,
        records: &[T],
    ) -> Result<usize, StorageError> {
        if records.is_empty() {
            return Ok(0);
        }
        // One `submit_batch` (one WAL frame).
        self.delete_ids::<T>(records.iter().map(|record| record.id()))
            .await?;
        Ok(records.len())
    }

    /// Upsert multiple records in a batch (optimized)
    ///
    /// Checks unique values against the indexes, in-flight writes and the rest of the batch
    /// (records may trade unique values among themselves), then writes every record as one
    /// `submit_batch` (one WAL frame).
    ///
    /// Returns the count of distinct existing keys updated. Prior existence is read
    /// from canonical storage after all earlier writes to those keys have settled.
    pub async fn upsert_batch<T: Indexed + Collection + Clone>(
        &self,
        records: &[T],
    ) -> Result<usize, StorageError> {
        if records.is_empty() {
            return Ok(0);
        }
        let done = self.put_records(records, true).await?;
        Ok(done.iter().filter(|c| c.existed).count())
    }

    /// Delete all records matching a predicate
    ///
    /// # Example
    /// ```no_run
    /// # use prkdb::indexed_storage::IndexedStorage;
    /// # use prkdb::prelude::*;
    /// # use prkdb::storage::InMemoryAdapter;
    /// # use prkdb_types::collection::{Hooks, SoftDeletable, Timestamped, Validatable, ValidationError};
    /// # use serde::{Deserialize, Serialize};
    /// # use std::collections::HashMap;
    /// # use std::sync::Arc;
    /// # use std::time::Duration;
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct User {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     age: u32,
    /// #     #[index]
    /// #     name: String,
    /// #     #[index]
    /// #     role: String,
    /// #     active: bool,
    /// #     email_verified: bool,
    /// #     deleted: bool,
    /// #     salary: f64,
    /// #     bio: String,
    /// #     birth_date: u64,
    /// #     created_at: u64,
    /// #     updated_at: u64,
    /// # }
    /// # impl SoftDeletable for User {
    /// #     fn is_deleted(&self) -> bool { self.deleted }
    /// #     fn mark_deleted(&mut self) { self.deleted = true; }
    /// #     fn restore(&mut self) { self.deleted = false; }
    /// # }
    /// # impl Timestamped for User {
    /// #     fn created_at(&self) -> u64 { self.created_at }
    /// #     fn updated_at(&self) -> u64 { self.updated_at }
    /// #     fn set_created_at(&mut self, t: u64) { self.created_at = t; }
    /// #     fn set_updated_at(&mut self, t: u64) { self.updated_at = t; }
    /// # }
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct Order {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     user_id: u64,
    /// #     total: f64,
    /// # }
    /// # fn sample_user() -> User {
    /// #     User {
    /// #         id: 1, age: 30, name: "Alice".into(), role: "admin".into(),
    /// #         active: true, email_verified: true, deleted: false, salary: 100.0,
    /// #         bio: "bio".into(), birth_date: 0, created_at: 0, updated_at: 0,
    /// #     }
    /// # }
    /// # async fn demo(db: &mut IndexedStorage<InMemoryAdapter>)
    /// #     -> Result<(), Box<dyn std::error::Error>> {
    /// # let storage = Arc::new(InMemoryAdapter::new());
    /// # let backup_storage = Arc::new(InMemoryAdapter::new());
    /// # let user_id: u64 = 1;
    /// # let now: u64 = 0;
    /// # let user = sample_user();
    /// # let new_user = sample_user();
    /// # let old_user = sample_user();
    /// # let updated_user = sample_user();
    /// # let user1 = sample_user();
    /// # let user2 = sample_user();
    /// # let _ = (&storage, &backup_storage, &user_id, &now, &user, &new_user,
    /// #          &old_user, &updated_user, &user1, &user2);
    /// // Delete all inactive users
    /// let deleted = db.delete_where::<User, _>(|u| !u.active).await?;
    /// println!("Deleted {} inactive users", deleted);
    /// # Ok(())
    /// # }
    /// ```
    pub async fn delete_where<T, F>(&self, predicate: F) -> Result<usize, StorageError>
    where
        T: Indexed + Collection + DeserializeOwned,
        F: Fn(&T) -> bool,
    {
        let Some((coll, _)) = self.resolve::<T>(false).await? else {
            return Ok(0);
        };
        // Select and delete as one write, with no other write registering in between.
        let held = self
            .hold_collection::<T>(coll)
            .await
            .map_err(im::callback_not_run)?;
        let writes: im::Writes = self
            .scan_held::<T>(&held, coll)
            .await
            .map_err(im::callback_not_run)?
            .into_iter()
            .filter(|(_, record)| predicate(record))
            .map(|(pk, _)| PendingWrite::new(pk, None))
            .collect();
        let count = writes.len();
        if count > 0 {
            self.commit_groups(
                smallvec::smallvec![Self::group::<T>(coll, writes)],
                Some(held),
                false,
            )
            .await?;
        }
        Ok(count)
    }

    /// Update all records matching a predicate
    ///
    /// # Example
    /// ```no_run
    /// # use prkdb::indexed_storage::IndexedStorage;
    /// # use prkdb::prelude::*;
    /// # use prkdb::storage::InMemoryAdapter;
    /// # use prkdb_types::collection::{Hooks, SoftDeletable, Timestamped, Validatable, ValidationError};
    /// # use serde::{Deserialize, Serialize};
    /// # use std::collections::HashMap;
    /// # use std::sync::Arc;
    /// # use std::time::Duration;
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct User {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     age: u32,
    /// #     #[index]
    /// #     name: String,
    /// #     #[index]
    /// #     role: String,
    /// #     active: bool,
    /// #     email_verified: bool,
    /// #     deleted: bool,
    /// #     salary: f64,
    /// #     bio: String,
    /// #     birth_date: u64,
    /// #     created_at: u64,
    /// #     updated_at: u64,
    /// # }
    /// # impl SoftDeletable for User {
    /// #     fn is_deleted(&self) -> bool { self.deleted }
    /// #     fn mark_deleted(&mut self) { self.deleted = true; }
    /// #     fn restore(&mut self) { self.deleted = false; }
    /// # }
    /// # impl Timestamped for User {
    /// #     fn created_at(&self) -> u64 { self.created_at }
    /// #     fn updated_at(&self) -> u64 { self.updated_at }
    /// #     fn set_created_at(&mut self, t: u64) { self.created_at = t; }
    /// #     fn set_updated_at(&mut self, t: u64) { self.updated_at = t; }
    /// # }
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct Order {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     user_id: u64,
    /// #     total: f64,
    /// # }
    /// # fn sample_user() -> User {
    /// #     User {
    /// #         id: 1, age: 30, name: "Alice".into(), role: "admin".into(),
    /// #         active: true, email_verified: true, deleted: false, salary: 100.0,
    /// #         bio: "bio".into(), birth_date: 0, created_at: 0, updated_at: 0,
    /// #     }
    /// # }
    /// # async fn demo(db: &mut IndexedStorage<InMemoryAdapter>)
    /// #     -> Result<(), Box<dyn std::error::Error>> {
    /// # let storage = Arc::new(InMemoryAdapter::new());
    /// # let backup_storage = Arc::new(InMemoryAdapter::new());
    /// # let user_id: u64 = 1;
    /// # let now: u64 = 0;
    /// # let user = sample_user();
    /// # let new_user = sample_user();
    /// # let old_user = sample_user();
    /// # let updated_user = sample_user();
    /// # let user1 = sample_user();
    /// # let user2 = sample_user();
    /// # let _ = (&storage, &backup_storage, &user_id, &now, &user, &new_user,
    /// #          &old_user, &updated_user, &user1, &user2);
    /// // Mark all users as verified
    /// let updated = db.update_where::<User, _, _>(
    ///     |u| u.email_verified == false,
    ///     |u| u.email_verified = true
    /// ).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn update_where<T, P, U>(
        &self,
        predicate: P,
        update_fn: U,
    ) -> Result<usize, StorageError>
    where
        T: Indexed + Collection + DeserializeOwned,
        P: Fn(&T) -> bool,
        U: Fn(&mut T),
    {
        let Some((coll, _)) = self.resolve::<T>(false).await? else {
            return Ok(0);
        };
        // Select, change and write as one write, with no other write registering between.
        let held = self
            .hold_collection::<T>(coll)
            .await
            .map_err(im::callback_not_run)?;
        let mut writes = im::Writes::new();
        for (pk, mut record) in self
            .scan_held::<T>(&held, coll)
            .await
            .map_err(im::callback_not_run)?
        {
            if predicate(&record) {
                update_fn(&mut record);
                let write = Self::put_write(coll, &record)?;
                if &*write.pk != pk.as_slice() {
                    return Err(StorageError::Validation(
                        "update callbacks must preserve the primary key".into(),
                    ));
                }
                writes.push(write);
            }
        }
        let count = writes.len();
        if count > 0 {
            self.commit_groups(
                smallvec::smallvec![Self::group::<T>(coll, writes)],
                Some(held),
                false,
            )
            .await?;
        }
        Ok(count)
    }

    // =========================================================================
    // AGGREGATIONS
    // =========================================================================

    /// Count all records of a collection
    ///
    pub async fn count<T: Indexed + Collection>(&self) -> Result<usize, StorageError> {
        // A key-only count of the collection's prefix: the in-memory indexes miss records
        // that have no indexed field, and everything written before a restart; reading
        // every value just to count them would make `count` a full scan.
        let Some(coll) = self.catalog.lookup_for::<T>().await? else {
            return Ok(0);
        };
        let index = self.field_indexes.collection(coll, &T::persisted_name());
        let prefix = collection_prefix(&[], coll);
        index
            .healthy_wait(self.storage.count_prefix(&prefix))
            .await?
    }

    /// Get detailed index statistics for a collection
    ///
    /// # Example
    /// ```no_run
    /// # use prkdb::indexed_storage::IndexedStorage;
    /// # use prkdb::prelude::*;
    /// # use prkdb::storage::InMemoryAdapter;
    /// # use prkdb_types::collection::{Hooks, SoftDeletable, Timestamped, Validatable, ValidationError};
    /// # use serde::{Deserialize, Serialize};
    /// # use std::collections::HashMap;
    /// # use std::sync::Arc;
    /// # use std::time::Duration;
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct User {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     age: u32,
    /// #     #[index]
    /// #     name: String,
    /// #     #[index]
    /// #     role: String,
    /// #     active: bool,
    /// #     email_verified: bool,
    /// #     deleted: bool,
    /// #     salary: f64,
    /// #     bio: String,
    /// #     birth_date: u64,
    /// #     created_at: u64,
    /// #     updated_at: u64,
    /// # }
    /// # impl SoftDeletable for User {
    /// #     fn is_deleted(&self) -> bool { self.deleted }
    /// #     fn mark_deleted(&mut self) { self.deleted = true; }
    /// #     fn restore(&mut self) { self.deleted = false; }
    /// # }
    /// # impl Timestamped for User {
    /// #     fn created_at(&self) -> u64 { self.created_at }
    /// #     fn updated_at(&self) -> u64 { self.updated_at }
    /// #     fn set_created_at(&mut self, t: u64) { self.created_at = t; }
    /// #     fn set_updated_at(&mut self, t: u64) { self.updated_at = t; }
    /// # }
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct Order {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     user_id: u64,
    /// #     total: f64,
    /// # }
    /// # fn sample_user() -> User {
    /// #     User {
    /// #         id: 1, age: 30, name: "Alice".into(), role: "admin".into(),
    /// #         active: true, email_verified: true, deleted: false, salary: 100.0,
    /// #         bio: "bio".into(), birth_date: 0, created_at: 0, updated_at: 0,
    /// #     }
    /// # }
    /// # async fn demo(db: &mut IndexedStorage<InMemoryAdapter>)
    /// #     -> Result<(), Box<dyn std::error::Error>> {
    /// # let storage = Arc::new(InMemoryAdapter::new());
    /// # let backup_storage = Arc::new(InMemoryAdapter::new());
    /// # let user_id: u64 = 1;
    /// # let now: u64 = 0;
    /// # let user = sample_user();
    /// # let new_user = sample_user();
    /// # let old_user = sample_user();
    /// # let updated_user = sample_user();
    /// # let user1 = sample_user();
    /// # let user2 = sample_user();
    /// # let _ = (&storage, &backup_storage, &user_id, &now, &user, &new_user,
    /// #          &old_user, &updated_user, &user1, &user2);
    /// let stats = db.collection_stats::<User>().await;
    /// println!("User Index Stats: {}", stats);
    /// # Ok(())
    /// # }
    /// ```
    pub async fn collection_stats<T: Collection>(&self) -> IndexStats {
        let name = T::persisted_name();
        self.stats_of(&name, self.indexes.read().await.get(name.as_ref()))
    }

    /// Field-index counts from the maintained indexes, compound and text counts from the
    /// on-request ones.
    fn stats_of(&self, name: &str, unmaintained: Option<&MemoryIndex>) -> IndexStats {
        let (field_count, unique_values, total_entries) = self
            .field_indexes
            .by_name(name)
            .and_then(|index| index.read(|fields| fields.counts()))
            .unwrap_or_default();
        IndexStats {
            field_count,
            unique_values,
            total_entries,
            compound_indexes: unmaintained.map_or(0, |idx| idx.compound_indexes.len()),
            text_indexes: unmaintained.map_or(0, |idx| idx.text_indexes.len()),
        }
    }

    /// Get detailed statistics for all collections
    pub async fn all_collection_stats(&self) -> std::collections::HashMap<String, IndexStats> {
        let unmaintained = self.indexes.read().await;
        let names: std::collections::BTreeSet<String> = self
            .field_indexes
            .all()
            .into_iter()
            .map(|index| index.name.to_string())
            .chain(unmaintained.keys().cloned())
            .collect();
        names
            .into_iter()
            .map(|name| {
                let stats = self.stats_of(&name, unmaintained.get(&name));
                (name, stats)
            })
            .collect()
    }

    /// Create a snapshot of a collection (returns all records)
    ///
    /// # Example
    /// ```no_run
    /// # use prkdb::indexed_storage::IndexedStorage;
    /// # use prkdb::prelude::*;
    /// # use prkdb::storage::InMemoryAdapter;
    /// # use prkdb_types::collection::{Hooks, SoftDeletable, Timestamped, Validatable, ValidationError};
    /// # use serde::{Deserialize, Serialize};
    /// # use std::collections::HashMap;
    /// # use std::sync::Arc;
    /// # use std::time::Duration;
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct User {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     age: u32,
    /// #     #[index]
    /// #     name: String,
    /// #     #[index]
    /// #     role: String,
    /// #     active: bool,
    /// #     email_verified: bool,
    /// #     deleted: bool,
    /// #     salary: f64,
    /// #     bio: String,
    /// #     birth_date: u64,
    /// #     created_at: u64,
    /// #     updated_at: u64,
    /// # }
    /// # impl SoftDeletable for User {
    /// #     fn is_deleted(&self) -> bool { self.deleted }
    /// #     fn mark_deleted(&mut self) { self.deleted = true; }
    /// #     fn restore(&mut self) { self.deleted = false; }
    /// # }
    /// # impl Timestamped for User {
    /// #     fn created_at(&self) -> u64 { self.created_at }
    /// #     fn updated_at(&self) -> u64 { self.updated_at }
    /// #     fn set_created_at(&mut self, t: u64) { self.created_at = t; }
    /// #     fn set_updated_at(&mut self, t: u64) { self.updated_at = t; }
    /// # }
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct Order {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     user_id: u64,
    /// #     total: f64,
    /// # }
    /// # fn sample_user() -> User {
    /// #     User {
    /// #         id: 1, age: 30, name: "Alice".into(), role: "admin".into(),
    /// #         active: true, email_verified: true, deleted: false, salary: 100.0,
    /// #         bio: "bio".into(), birth_date: 0, created_at: 0, updated_at: 0,
    /// #     }
    /// # }
    /// # async fn demo(db: &mut IndexedStorage<InMemoryAdapter>)
    /// #     -> Result<(), Box<dyn std::error::Error>> {
    /// # let storage = Arc::new(InMemoryAdapter::new());
    /// # let backup_storage = Arc::new(InMemoryAdapter::new());
    /// # let user_id: u64 = 1;
    /// # let now: u64 = 0;
    /// # let user = sample_user();
    /// # let new_user = sample_user();
    /// # let old_user = sample_user();
    /// # let updated_user = sample_user();
    /// # let user1 = sample_user();
    /// # let user2 = sample_user();
    /// # let _ = (&storage, &backup_storage, &user_id, &now, &user, &new_user,
    /// #          &old_user, &updated_user, &user1, &user2);
    /// let snapshot: Vec<User> = db.snapshot::<User>().await?;
    /// // snapshot can be used for backup, migration, or testing
    /// # Ok(())
    /// # }
    /// ```
    pub async fn snapshot<T: Indexed + Collection + DeserializeOwned + Clone>(
        &self,
    ) -> Result<Vec<T>, StorageError> {
        self.all().await
    }

    /// Clone collection to another storage
    ///
    /// Copies all records from this storage to another.
    ///
    /// # Example
    /// ```no_run
    /// # use prkdb::indexed_storage::IndexedStorage;
    /// # use prkdb::prelude::*;
    /// # use prkdb::storage::InMemoryAdapter;
    /// # use prkdb_types::collection::{Hooks, SoftDeletable, Timestamped, Validatable, ValidationError};
    /// # use serde::{Deserialize, Serialize};
    /// # use std::collections::HashMap;
    /// # use std::sync::Arc;
    /// # use std::time::Duration;
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct User {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     age: u32,
    /// #     #[index]
    /// #     name: String,
    /// #     #[index]
    /// #     role: String,
    /// #     active: bool,
    /// #     email_verified: bool,
    /// #     deleted: bool,
    /// #     salary: f64,
    /// #     bio: String,
    /// #     birth_date: u64,
    /// #     created_at: u64,
    /// #     updated_at: u64,
    /// # }
    /// # impl SoftDeletable for User {
    /// #     fn is_deleted(&self) -> bool { self.deleted }
    /// #     fn mark_deleted(&mut self) { self.deleted = true; }
    /// #     fn restore(&mut self) { self.deleted = false; }
    /// # }
    /// # impl Timestamped for User {
    /// #     fn created_at(&self) -> u64 { self.created_at }
    /// #     fn updated_at(&self) -> u64 { self.updated_at }
    /// #     fn set_created_at(&mut self, t: u64) { self.created_at = t; }
    /// #     fn set_updated_at(&mut self, t: u64) { self.updated_at = t; }
    /// # }
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct Order {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     user_id: u64,
    /// #     total: f64,
    /// # }
    /// # fn sample_user() -> User {
    /// #     User {
    /// #         id: 1, age: 30, name: "Alice".into(), role: "admin".into(),
    /// #         active: true, email_verified: true, deleted: false, salary: 100.0,
    /// #         bio: "bio".into(), birth_date: 0, created_at: 0, updated_at: 0,
    /// #     }
    /// # }
    /// # async fn demo(db: &mut IndexedStorage<InMemoryAdapter>)
    /// #     -> Result<(), Box<dyn std::error::Error>> {
    /// # let storage = Arc::new(InMemoryAdapter::new());
    /// # let backup_storage = Arc::new(InMemoryAdapter::new());
    /// # let user_id: u64 = 1;
    /// # let now: u64 = 0;
    /// # let user = sample_user();
    /// # let new_user = sample_user();
    /// # let old_user = sample_user();
    /// # let updated_user = sample_user();
    /// # let user1 = sample_user();
    /// # let user2 = sample_user();
    /// # let _ = (&storage, &backup_storage, &user_id, &now, &user, &new_user,
    /// #          &old_user, &updated_user, &user1, &user2);
    /// let backup_db = IndexedStorage::new(backup_storage);
    /// db.clone_to::<User>(&backup_db).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn clone_to<T: Indexed + Collection + DeserializeOwned + Clone>(
        &self,
        target: &IndexedStorage<S>,
    ) -> Result<usize, StorageError> {
        let records: Vec<T> = self.all().await?;
        let count = records.len();
        for record in &records {
            target.insert(record).await?;
        }
        Ok(count)
    }

    /// Find first record matching a predicate
    ///
    /// More efficient than filter().first() for large collections
    /// as it stops at the first match.
    ///
    /// # Example
    /// ```no_run
    /// # use prkdb::indexed_storage::IndexedStorage;
    /// # use prkdb::prelude::*;
    /// # use prkdb::storage::InMemoryAdapter;
    /// # use prkdb_types::collection::{Hooks, SoftDeletable, Timestamped, Validatable, ValidationError};
    /// # use serde::{Deserialize, Serialize};
    /// # use std::collections::HashMap;
    /// # use std::sync::Arc;
    /// # use std::time::Duration;
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct User {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     age: u32,
    /// #     #[index]
    /// #     name: String,
    /// #     #[index]
    /// #     role: String,
    /// #     active: bool,
    /// #     email_verified: bool,
    /// #     deleted: bool,
    /// #     salary: f64,
    /// #     bio: String,
    /// #     birth_date: u64,
    /// #     created_at: u64,
    /// #     updated_at: u64,
    /// # }
    /// # impl SoftDeletable for User {
    /// #     fn is_deleted(&self) -> bool { self.deleted }
    /// #     fn mark_deleted(&mut self) { self.deleted = true; }
    /// #     fn restore(&mut self) { self.deleted = false; }
    /// # }
    /// # impl Timestamped for User {
    /// #     fn created_at(&self) -> u64 { self.created_at }
    /// #     fn updated_at(&self) -> u64 { self.updated_at }
    /// #     fn set_created_at(&mut self, t: u64) { self.created_at = t; }
    /// #     fn set_updated_at(&mut self, t: u64) { self.updated_at = t; }
    /// # }
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct Order {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     user_id: u64,
    /// #     total: f64,
    /// # }
    /// # fn sample_user() -> User {
    /// #     User {
    /// #         id: 1, age: 30, name: "Alice".into(), role: "admin".into(),
    /// #         active: true, email_verified: true, deleted: false, salary: 100.0,
    /// #         bio: "bio".into(), birth_date: 0, created_at: 0, updated_at: 0,
    /// #     }
    /// # }
    /// # async fn demo(db: &mut IndexedStorage<InMemoryAdapter>)
    /// #     -> Result<(), Box<dyn std::error::Error>> {
    /// # let storage = Arc::new(InMemoryAdapter::new());
    /// # let backup_storage = Arc::new(InMemoryAdapter::new());
    /// # let user_id: u64 = 1;
    /// # let now: u64 = 0;
    /// # let user = sample_user();
    /// # let new_user = sample_user();
    /// # let old_user = sample_user();
    /// # let updated_user = sample_user();
    /// # let user1 = sample_user();
    /// # let user2 = sample_user();
    /// # let _ = (&storage, &backup_storage, &user_id, &now, &user, &new_user,
    /// #          &old_user, &updated_user, &user1, &user2);
    /// let admin = db.find_one::<User, _>(|u| u.role == "admin").await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn find_one<T, F>(&self, predicate: F) -> Result<Option<T>, StorageError>
    where
        T: Indexed + Collection + DeserializeOwned,
        F: Fn(&T) -> bool,
    {
        let all: Vec<T> = self.all().await?;
        Ok(all.into_iter().find(|r| predicate(r)))
    }

    /// Find all records matching a predicate
    ///
    /// # Example
    /// ```no_run
    /// # use prkdb::indexed_storage::IndexedStorage;
    /// # use prkdb::prelude::*;
    /// # use prkdb::storage::InMemoryAdapter;
    /// # use prkdb_types::collection::{Hooks, SoftDeletable, Timestamped, Validatable, ValidationError};
    /// # use serde::{Deserialize, Serialize};
    /// # use std::collections::HashMap;
    /// # use std::sync::Arc;
    /// # use std::time::Duration;
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct User {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     age: u32,
    /// #     #[index]
    /// #     name: String,
    /// #     #[index]
    /// #     role: String,
    /// #     active: bool,
    /// #     email_verified: bool,
    /// #     deleted: bool,
    /// #     salary: f64,
    /// #     bio: String,
    /// #     birth_date: u64,
    /// #     created_at: u64,
    /// #     updated_at: u64,
    /// # }
    /// # impl SoftDeletable for User {
    /// #     fn is_deleted(&self) -> bool { self.deleted }
    /// #     fn mark_deleted(&mut self) { self.deleted = true; }
    /// #     fn restore(&mut self) { self.deleted = false; }
    /// # }
    /// # impl Timestamped for User {
    /// #     fn created_at(&self) -> u64 { self.created_at }
    /// #     fn updated_at(&self) -> u64 { self.updated_at }
    /// #     fn set_created_at(&mut self, t: u64) { self.created_at = t; }
    /// #     fn set_updated_at(&mut self, t: u64) { self.updated_at = t; }
    /// # }
    /// # #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
    /// # struct Order {
    /// #     #[id]
    /// #     id: u64,
    /// #     #[index]
    /// #     user_id: u64,
    /// #     total: f64,
    /// # }
    /// # fn sample_user() -> User {
    /// #     User {
    /// #         id: 1, age: 30, name: "Alice".into(), role: "admin".into(),
    /// #         active: true, email_verified: true, deleted: false, salary: 100.0,
    /// #         bio: "bio".into(), birth_date: 0, created_at: 0, updated_at: 0,
    /// #     }
    /// # }
    /// # async fn demo(db: &mut IndexedStorage<InMemoryAdapter>)
    /// #     -> Result<(), Box<dyn std::error::Error>> {
    /// # let storage = Arc::new(InMemoryAdapter::new());
    /// # let backup_storage = Arc::new(InMemoryAdapter::new());
    /// # let user_id: u64 = 1;
    /// # let now: u64 = 0;
    /// # let user = sample_user();
    /// # let new_user = sample_user();
    /// # let old_user = sample_user();
    /// # let updated_user = sample_user();
    /// # let user1 = sample_user();
    /// # let user2 = sample_user();
    /// # let _ = (&storage, &backup_storage, &user_id, &now, &user, &new_user,
    /// #          &old_user, &updated_user, &user1, &user2);
    /// let admins = db.find_all::<User, _>(|u| u.role == "admin").await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn find_all<T, F>(&self, predicate: F) -> Result<Vec<T>, StorageError>
    where
        T: Indexed + Collection + DeserializeOwned,
        F: Fn(&T) -> bool,
    {
        let all: Vec<T> = self.all().await?;
        Ok(all.into_iter().filter(|r| predicate(r)).collect())
    }

    /// Get all records of a collection
    ///
    pub async fn all<T: Indexed + Collection + DeserializeOwned>(
        &self,
    ) -> Result<Vec<T>, StorageError> {
        Ok(self
            .scan_collection::<T>()
            .await?
            .into_iter()
            .map(|(_, record)| record)
            .collect())
    }

    /// Sum a numeric field across all records
    pub async fn sum<T, F, N>(&self, field_fn: F) -> Result<N, StorageError>
    where
        T: Indexed + Collection + DeserializeOwned,
        F: Fn(&T) -> N,
        N: std::iter::Sum + Default,
    {
        let records: Vec<T> = self.all().await?;
        Ok(records.iter().map(field_fn).sum())
    }

    /// Average a numeric field across all records
    pub async fn avg<T, F>(&self, field_fn: F) -> Result<f64, StorageError>
    where
        T: Indexed + Collection + DeserializeOwned,
        F: Fn(&T) -> f64,
    {
        let records: Vec<T> = self.all().await?;
        if records.is_empty() {
            return Ok(0.0);
        }
        let sum: f64 = records.iter().map(&field_fn).sum();
        Ok(sum / records.len() as f64)
    }

    /// Find minimum value of a field
    pub async fn min<T, F, V>(&self, field_fn: F) -> Result<Option<V>, StorageError>
    where
        T: Indexed + Collection + DeserializeOwned,
        F: Fn(&T) -> V,
        V: Ord + Clone,
    {
        let records: Vec<T> = self.all().await?;
        Ok(records.iter().map(field_fn).min())
    }

    /// Find maximum value of a field
    pub async fn max<T, F, V>(&self, field_fn: F) -> Result<Option<V>, StorageError>
    where
        T: Indexed + Collection + DeserializeOwned,
        F: Fn(&T) -> V,
        V: Ord + Clone,
    {
        let records: Vec<T> = self.all().await?;
        Ok(records.iter().map(field_fn).max())
    }

    /// Count records matching a predicate
    pub async fn count_where<T, F>(&self, predicate: F) -> Result<usize, StorageError>
    where
        T: Indexed + Collection + DeserializeOwned,
        F: Fn(&T) -> bool,
    {
        let records: Vec<T> = self.all().await?;
        Ok(records.iter().filter(|r| predicate(r)).count())
    }

    // =========================================================================
    // PAGINATION
    // =========================================================================

    /// Get all records with pagination (limit and offset)
    ///
    pub async fn paginate<T: Indexed + Collection + DeserializeOwned>(
        &self,
        limit: usize,
        offset: usize,
    ) -> Result<Vec<T>, StorageError> {
        // Pages in stored-key order (by encoded id), so they are stable between calls.
        Ok(self
            .scan_collection::<T>()
            .await?
            .into_iter()
            .skip(offset)
            .take(limit)
            .map(|(_, record)| record)
            .collect())
    }

    /// Filter with pagination
    pub async fn filter_paginated<T, F>(
        &self,
        predicate: F,
        limit: usize,
        offset: usize,
    ) -> Result<Vec<T>, StorageError>
    where
        T: Indexed + Collection + DeserializeOwned,
        F: Fn(&T) -> bool,
    {
        Ok(self
            .scan_collection::<T>()
            .await?
            .into_iter()
            .map(|(_, record)| record)
            .filter(|record| predicate(record))
            .skip(offset)
            .take(limit)
            .collect())
    }

    /// Query by field with pagination
    pub async fn query_by_paginated<T: Indexed + Collection + DeserializeOwned>(
        &self,
        field: &str,
        value: &impl Serialize,
        limit: usize,
        offset: usize,
    ) -> Result<Vec<T>, StorageError> {
        let value = encode_query_value(value)?;
        let (index, primary_keys) = self
            .index_keys::<T>(|fields| {
                fields
                    .lookup(field, &value)
                    .into_iter()
                    .skip(offset)
                    .take(limit)
                    .collect()
            })
            .await?;
        self.fetch_matching(index.as_deref(), primary_keys, field, |v| {
            v == value.as_slice()
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prkdb_core::wal::WalConfig;
    use prkdb_macros::Collection;
    use serde::{Deserialize, Serialize};

    #[test]
    fn search_counts_matching_tokens_in_descending_order() {
        let mut index = MemoryIndex::new();
        index.add_text("body", "blue", b"a");
        index.add_text("body", "blue sky", b"b");
        assert_eq!(
            index.search_text("body", "SKY, blue"),
            vec![(b"b".to_vec(), 2), (b"a".to_vec(), 1)]
        );
    }

    #[tokio::test]
    async fn explicit_auto_sync_stop_releases_indexes_while_owner_lives() {
        let dir = tempfile::tempdir().unwrap();
        let storage = Arc::new(crate::storage::InMemoryAdapter::new());
        let mut db = IndexedStorage::load_from(storage, dir.path().join("indexes"))
            .await
            .unwrap();
        let owners = Arc::strong_count(&db.indexes);
        db.start_auto_sync(std::time::Duration::from_secs(60)).await;
        assert_eq!(Arc::strong_count(&db.indexes), owners + 1);
        db.stop_auto_sync();
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            while Arc::strong_count(&db.indexes) != owners {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("explicit stop must release the worker's indexes before owner drop");
    }

    #[tokio::test]
    async fn dropping_auto_sync_releases_the_collection_indexes() {
        let dir = tempfile::tempdir().unwrap();
        let storage = Arc::new(crate::storage::InMemoryAdapter::new());
        let mut db = IndexedStorage::load_from(storage, dir.path().join("indexes"))
            .await
            .unwrap();
        let weak = Arc::downgrade(&db.indexes);
        db.start_auto_sync(std::time::Duration::from_secs(60)).await;
        drop(db);
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            while weak.upgrade().is_some() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("auto-sync must release the indexes after owner drop");
    }

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    enum Role {
        Admin,
        User,
    }

    #[derive(Collection, Clone, Debug, PartialEq, Serialize, Deserialize)]
    struct TestUser {
        #[id]
        pub id: String,
        #[index]
        pub role: Role,
        #[index(unique)]
        pub email: String,
    }

    #[test]
    fn put_write_compacts_payload_capacity_before_retention_policy_selection() {
        for len in [0, 128, 1024, 8192] {
            let record = TestUser {
                id: "1".into(),
                role: Role::User,
                email: "x".repeat(len),
            };
            let write = IndexedStorage::<crate::storage::InMemoryAdapter>::put_write(
                CollectionId(1),
                &record,
            )
            .unwrap();
            let data: Vec<u8> = write.next.unwrap().data.into();
            assert_eq!(data, serde_json::to_vec(&record).unwrap());
            assert_eq!(
                data.capacity(),
                data.len(),
                "input payload must be compact before Retain/Transfer selection"
            );
        }
    }

    async fn create_test_storage() -> (tempfile::TempDir, Arc<WalStorageAdapter>) {
        let dir = tempfile::tempdir().unwrap();
        let storage = Arc::new(
            WalStorageAdapter::new(WalConfig {
                log_dir: dir.path().to_path_buf(),
                ..WalConfig::test_config()
            })
            .unwrap(),
        );
        // Callers bind the directory before the adapter and keep it for the test's
        // whole scope, so the WAL closes before TempDir removes its live files.
        (dir, storage)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_test_directory_outlives_its_open_adapter() {
        let (dir, storage) = create_test_storage().await;
        let path = storage.get_log_dir();
        assert!(path.is_dir(), "test helper removed a live WAL directory");
        drop(storage);
        assert!(
            path.is_dir(),
            "fixture directory must remain owned until cleanup"
        );
        drop(dir);
        assert!(!path.exists(), "test fixture must clean up its directory");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_insert_and_query_by_index() {
        let (_dir, storage) = create_test_storage().await;
        let indexed = IndexedWalStorage::new(storage);

        // Insert users
        indexed
            .insert(&TestUser {
                id: "1".into(),
                role: Role::Admin,
                email: "alice@example.com".into(),
            })
            .await
            .unwrap();

        indexed
            .insert(&TestUser {
                id: "2".into(),
                role: Role::User,
                email: "bob@example.com".into(),
            })
            .await
            .unwrap();

        indexed
            .insert(&TestUser {
                id: "3".into(),
                role: Role::Admin,
                email: "charlie@example.com".into(),
            })
            .await
            .unwrap();

        // Query by role
        let admins: Vec<TestUser> = indexed.query_by("role", &Role::Admin).await.unwrap();
        assert_eq!(admins.len(), 2);

        let users: Vec<TestUser> = indexed.query_by("role", &Role::User).await.unwrap();
        assert_eq!(users.len(), 1);
        assert_eq!(users[0].email, "bob@example.com");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_query_unique() {
        let (_dir, storage) = create_test_storage().await;
        let indexed = IndexedWalStorage::new(storage);

        indexed
            .insert(&TestUser {
                id: "1".into(),
                role: Role::Admin,
                email: "alice@example.com".into(),
            })
            .await
            .unwrap();

        // Query by unique email
        let alice: Option<TestUser> = indexed
            .query_unique_by("email", &"alice@example.com")
            .await
            .unwrap();
        assert!(alice.is_some());
        assert_eq!(alice.unwrap().id, "1");

        // Non-existent email
        let nobody: Option<TestUser> = indexed
            .query_unique_by("email", &"nobody@example.com")
            .await
            .unwrap();
        assert!(nobody.is_none());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_delete_updates_index() {
        let (_dir, storage) = create_test_storage().await;
        let indexed = IndexedWalStorage::new(storage);

        let user = TestUser {
            id: "1".into(),
            role: Role::Admin,
            email: "alice@example.com".into(),
        };

        indexed.insert(&user).await.unwrap();

        // Verify exists
        let admins: Vec<TestUser> = indexed.query_by("role", &Role::Admin).await.unwrap();
        assert_eq!(admins.len(), 1);

        // Delete
        indexed.delete(&user).await.unwrap();

        // Verify gone from index
        let admins: Vec<TestUser> = indexed.query_by("role", &Role::Admin).await.unwrap();
        assert_eq!(admins.len(), 0);
    }

    // Test struct with numeric field for range queries
    #[derive(Collection, Clone, Debug, PartialEq, Serialize, Deserialize)]
    struct Person {
        #[id]
        pub id: String,
        #[index]
        pub age: u32,
        #[index]
        pub name: String,
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_filter() {
        let (_dir, storage) = create_test_storage().await;
        let indexed = IndexedWalStorage::new(storage);

        // Insert people with various ages
        for (id, name, age) in [
            ("1", "Alice", 25),
            ("2", "Bob", 30),
            ("3", "Charlie", 35),
            ("4", "Diana", 40),
            ("5", "Eve", 20),
        ] {
            indexed
                .insert(&Person {
                    id: id.into(),
                    age,
                    name: name.into(),
                })
                .await
                .unwrap();
        }

        // Filter: age > 25
        let older: Vec<Person> = indexed.filter(|p: &Person| p.age > 25).await.unwrap();
        assert_eq!(older.len(), 3); // Bob, Charlie, Diana

        // Filter: name starts with 'A' or 'B'
        let ab_people: Vec<Person> = indexed
            .filter(|p: &Person| p.name.starts_with('A') || p.name.starts_with('B'))
            .await
            .unwrap();
        assert_eq!(ab_people.len(), 2); // Alice, Bob

        // Complex filter
        let complex: Vec<Person> = indexed
            .filter(|p: &Person| p.age >= 25 && p.age <= 35)
            .await
            .unwrap();
        assert_eq!(complex.len(), 3); // Alice, Bob, Charlie
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_batch_operations() {
        let (_dir, storage) = create_test_storage().await;
        let indexed = IndexedStorage::new(storage);

        let users = vec![
            TestUser {
                id: "1".into(),
                role: Role::Admin,
                email: "a@b.com".into(),
            },
            TestUser {
                id: "2".into(),
                role: Role::User,
                email: "c@d.com".into(),
            },
            TestUser {
                id: "3".into(),
                role: Role::Admin,
                email: "e@f.com".into(),
            },
        ];

        // Insert batch
        let count = indexed.insert_batch(&users).await.unwrap();
        assert_eq!(count, 3);

        // Verify count
        let total = indexed.count::<TestUser>().await.unwrap();
        assert_eq!(total, 3);

        // Delete batch
        let deleted = indexed.delete_batch(&users[0..2]).await.unwrap();
        assert_eq!(deleted, 2);

        // Verify count after delete
        let remaining = indexed.count::<TestUser>().await.unwrap();
        assert_eq!(remaining, 1);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_pagination() {
        let (_dir, storage) = create_test_storage().await;
        let indexed = IndexedStorage::new(storage);

        // Insert 10 people
        for i in 0..10 {
            indexed
                .insert(&Person {
                    id: format!("{}", i),
                    age: 20 + i,
                    name: format!("Person{}", i),
                })
                .await
                .unwrap();
        }

        // Test all()
        let all: Vec<Person> = indexed.all().await.unwrap();
        assert_eq!(all.len(), 10);

        // Test paginate - first page
        let page1: Vec<Person> = indexed.paginate(3, 0).await.unwrap();
        assert_eq!(page1.len(), 3);

        // Test paginate - second page
        let page2: Vec<Person> = indexed.paginate(3, 3).await.unwrap();
        assert_eq!(page2.len(), 3);

        // Test paginate - last page (partial)
        let page4: Vec<Person> = indexed.paginate(3, 9).await.unwrap();
        assert_eq!(page4.len(), 1);

        // Test filter_paginated
        let filtered: Vec<Person> = indexed
            .filter_paginated(|p: &Person| p.age >= 25, 2, 0)
            .await
            .unwrap();
        assert_eq!(filtered.len(), 2);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_aggregations() {
        let (_dir, storage) = create_test_storage().await;
        let indexed = IndexedStorage::new(storage);

        // Insert people with ages: 20, 25, 30, 35, 40
        for (i, age) in [20u32, 25, 30, 35, 40].iter().enumerate() {
            indexed
                .insert(&Person {
                    id: format!("{}", i),
                    age: *age,
                    name: format!("Person{}", i),
                })
                .await
                .unwrap();
        }

        // Test sum
        let total_age: u32 = indexed.sum(|p: &Person| p.age).await.unwrap();
        assert_eq!(total_age, 150); // 20+25+30+35+40

        // Test avg
        let avg_age: f64 = indexed.avg(|p: &Person| p.age as f64).await.unwrap();
        assert!((avg_age - 30.0).abs() < 0.01); // Average is 30

        // Test min
        let min_age: Option<u32> = indexed.min(|p: &Person| p.age).await.unwrap();
        assert_eq!(min_age, Some(20));

        // Test max
        let max_age: Option<u32> = indexed.max(|p: &Person| p.age).await.unwrap();
        assert_eq!(max_age, Some(40));

        // Test count_where
        let adults = indexed.count_where(|p: &Person| p.age >= 25).await.unwrap();
        assert_eq!(adults, 4); // 25, 30, 35, 40
    }

    // =========================================================================
    // LOCK-FREE INSERT_BATCH TESTS
    // =========================================================================

    #[tokio::test(flavor = "multi_thread")]
    async fn test_insert_batch_basic() {
        let (_dir, storage) = create_test_storage().await;
        let indexed = IndexedStorage::new(storage);

        // Create batch of users
        let users: Vec<TestUser> = (0..100)
            .map(|i| TestUser {
                id: format!("{}", i),
                role: if i % 2 == 0 { Role::Admin } else { Role::User },
                email: format!("user{}@example.com", i),
            })
            .collect();

        // Insert batch
        let count = indexed.insert_batch(&users).await.unwrap();
        assert_eq!(count, 100);

        // Verify records exist via get (not count - count uses different index)
        let user0: Option<TestUser> = indexed.get(&"0".to_string()).await.unwrap();
        assert!(user0.is_some());
        assert_eq!(user0.unwrap().email, "user0@example.com");

        let user99: Option<TestUser> = indexed.get(&"99".to_string()).await.unwrap();
        assert!(user99.is_some());
        assert_eq!(user99.unwrap().email, "user99@example.com");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_insert_batch_empty() {
        let (_dir, storage) = create_test_storage().await;
        let indexed = IndexedStorage::new(storage);

        // Empty batch should return 0
        let users: Vec<TestUser> = vec![];
        let count = indexed.insert_batch(&users).await.unwrap();
        assert_eq!(count, 0);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_insert_batch_large() {
        let (_dir, storage) = create_test_storage().await;
        let indexed = IndexedStorage::new(storage);

        // Create large batch (1000 records)
        let users: Vec<TestUser> = (0..1000)
            .map(|i| TestUser {
                id: format!("{}", i),
                role: if i % 3 == 0 { Role::Admin } else { Role::User },
                email: format!("user{}@example.com", i),
            })
            .collect();

        // Insert should complete quickly
        let start = std::time::Instant::now();
        let count = indexed.insert_batch(&users).await.unwrap();
        let elapsed = start.elapsed();

        assert_eq!(count, 1000);
        // Should complete in under 1 second (typically ~10-20ms)
        assert!(
            elapsed.as_secs() < 1,
            "insert_batch took too long: {:?}",
            elapsed
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_concurrent_inserts() {
        let (_dir, storage) = create_test_storage().await;
        let indexed = Arc::new(IndexedStorage::new(storage));

        // Spawn multiple concurrent writers
        let handles: Vec<_> = (0..4)
            .map(|worker| {
                let db = indexed.clone();
                tokio::spawn(async move {
                    let users: Vec<TestUser> = (0..100)
                        .map(|i| TestUser {
                            id: format!("w{}_u{}", worker, i),
                            role: Role::User,
                            email: format!("worker{}user{}@example.com", worker, i),
                        })
                        .collect();
                    db.insert_batch(&users).await.unwrap()
                })
            })
            .collect();

        // Wait for all writers
        let mut total = 0;
        for h in handles {
            total += h.await.unwrap();
        }

        assert_eq!(total, 400); // 4 workers * 100 records

        // Verify some records exist via get (not count - count uses different index)
        let user: Option<TestUser> = indexed.get(&"w0_u0".to_string()).await.unwrap();
        assert!(user.is_some());

        let user: Option<TestUser> = indexed.get(&"w3_u99".to_string()).await.unwrap();
        assert!(user.is_some());
    }

    // =========================================================================
    // UPSERT/DELETE BATCH TESTS
    // =========================================================================

    #[tokio::test(flavor = "multi_thread")]
    async fn test_upsert_batch() {
        let (_dir, storage) = create_test_storage().await;
        let indexed = IndexedStorage::new(storage);

        // Insert some initial records
        let users: Vec<TestUser> = (0..50)
            .map(|i| TestUser {
                id: format!("{}", i),
                role: Role::User,
                email: format!("user{}@example.com", i),
            })
            .collect();
        indexed.insert_batch(&users).await.unwrap();

        // Upsert: 25 existing + 25 new
        let upsert_users: Vec<TestUser> = (25..75)
            .map(|i| TestUser {
                id: format!("{}", i),
                role: Role::Admin, // Changed role
                email: format!("updated{}@example.com", i),
            })
            .collect();

        let updated_count = indexed.upsert_batch(&upsert_users).await.unwrap();
        assert_eq!(updated_count, 25); // 25 existing records updated

        // Verify updated record
        let user: Option<TestUser> = indexed.get(&"30".to_string()).await.unwrap();
        assert!(user.is_some());
        let user = user.unwrap();
        assert_eq!(user.role, Role::Admin); // Should be updated
        assert_eq!(user.email, "updated30@example.com");

        // Verify new record
        let user: Option<TestUser> = indexed.get(&"60".to_string()).await.unwrap();
        assert!(user.is_some());
        assert_eq!(user.unwrap().email, "updated60@example.com");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_delete_batch_bulk() {
        let (_dir, storage) = create_test_storage().await;
        let indexed = IndexedStorage::new(storage);

        // Insert records
        let users: Vec<TestUser> = (0..100)
            .map(|i| TestUser {
                id: format!("{}", i),
                role: Role::User,
                email: format!("user{}@example.com", i),
            })
            .collect();
        indexed.insert_batch(&users).await.unwrap();

        // Delete half of them
        let to_delete: Vec<TestUser> = (0..50)
            .map(|i| TestUser {
                id: format!("{}", i),
                role: Role::User,
                email: format!("user{}@example.com", i),
            })
            .collect();

        let deleted = indexed.delete_batch(&to_delete).await.unwrap();
        assert_eq!(deleted, 50);

        // Verify deleted records are gone
        let user: Option<TestUser> = indexed.get(&"25".to_string()).await.unwrap();
        assert!(user.is_none());

        // Verify remaining records still exist
        let user: Option<TestUser> = indexed.get(&"75".to_string()).await.unwrap();
        assert!(user.is_some());
    }

    // =========================================================================
    // STRESS TESTS
    // =========================================================================

    #[tokio::test(flavor = "multi_thread")]
    async fn test_concurrent_read_write() {
        let (_dir, storage) = create_test_storage().await;
        let indexed = Arc::new(IndexedStorage::new(storage));

        // Insert initial data
        let initial_users: Vec<TestUser> = (0..100)
            .map(|i| TestUser {
                id: format!("{}", i),
                role: Role::User,
                email: format!("user{}@example.com", i),
            })
            .collect();
        indexed.insert_batch(&initial_users).await.unwrap();

        // Spawn concurrent readers and writers
        let mut handles = Vec::new();

        // 4 writers
        for w in 0..4 {
            let db = Arc::clone(&indexed);
            handles.push(tokio::spawn(async move {
                let users: Vec<TestUser> = (0..25)
                    .map(|i| TestUser {
                        id: format!("new_w{}_u{}", w, i),
                        role: Role::Admin,
                        email: format!("new_w{}u{}@example.com", w, i),
                    })
                    .collect();
                db.insert_batch(&users).await.unwrap();
                25usize
            }));
        }

        // 4 readers
        for r in 0..4 {
            let db = Arc::clone(&indexed);
            handles.push(tokio::spawn(async move {
                let mut found = 0usize;
                for i in 0..25 {
                    let id = format!("{}", (r * 25 + i) % 100);
                    if db.get::<TestUser>(&id).await.unwrap().is_some() {
                        found += 1;
                    }
                }
                found
            }));
        }

        // All operations should complete without deadlock
        for h in handles {
            let _ = h.await.unwrap();
        }
    }

    // =========================================================================
    // CURSOR PAGINATION TESTS
    // =========================================================================

    #[tokio::test(flavor = "multi_thread")]
    async fn test_cursor_pagination() {
        let (_dir, storage) = create_test_storage().await;
        let indexed = IndexedStorage::new(storage);

        // Insert 50 users with same role
        let users: Vec<TestUser> = (0..50)
            .map(|i| TestUser {
                id: format!("{:03}", i), // Zero-padded for consistent ordering
                role: Role::User,
                email: format!("user{}@example.com", i),
            })
            .collect();
        indexed.insert_batch(&users).await.unwrap();

        // First page (10 records)
        let (page1, cursor1) = indexed
            .query_with_cursor::<TestUser>("role", &Role::User, None, 10)
            .await
            .unwrap();
        assert_eq!(page1.len(), 10);
        assert!(cursor1.is_some());

        // Second page
        let (page2, cursor2) = indexed
            .query_with_cursor::<TestUser>("role", &Role::User, cursor1.as_deref(), 10)
            .await
            .unwrap();
        assert_eq!(page2.len(), 10);
        assert!(cursor2.is_some());

        // Verify no duplicates between pages
        let page1_ids: Vec<_> = page1.iter().map(|u| &u.id).collect();
        let page2_ids: Vec<_> = page2.iter().map(|u| &u.id).collect();
        for id in &page2_ids {
            assert!(!page1_ids.contains(id), "Duplicate found: {}", id);
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_transaction_savepoints() {
        let (_dir, storage) = create_test_storage().await;
        let db = IndexedStorage::new(storage);

        let user1 = TestUser {
            id: "u1".to_string(),
            role: Role::User,
            email: "u1@example.com".to_string(),
        };

        let user2 = TestUser {
            id: "u2".to_string(),
            role: Role::Admin,
            email: "u2@example.com".to_string(),
        };

        let mut tx = db.transaction();

        // 1. Insert user1
        tx.insert(&user1).unwrap();

        // 2. Create savepoint
        tx.savepoint("sp1");

        // 3. Insert user2
        tx.insert(&user2).unwrap();
        assert_eq!(tx.len(), 2);

        // 4. Rollback to savepoint (should remove user2 insert)
        tx.rollback_to("sp1").unwrap();
        assert_eq!(tx.len(), 1);

        // 5. Commit
        tx.commit().await.unwrap();

        // 6. Verify
        assert!(db
            .get::<TestUser>(&"u1".to_string())
            .await
            .unwrap()
            .is_some());
        assert!(db
            .get::<TestUser>(&"u2".to_string())
            .await
            .unwrap()
            .is_none());
    }

    /// An adapter that can count keys but refuses to read values by prefix.
    struct CountOnly(crate::storage::InMemoryAdapter);

    #[async_trait::async_trait]
    impl StorageAdapter for CountOnly {
        async fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, StorageError> {
            self.0.get(key).await
        }
        async fn put(&self, key: &[u8], value: &[u8]) -> Result<(), StorageError> {
            self.0.put(key, value).await
        }
        async fn delete(&self, key: &[u8]) -> Result<(), StorageError> {
            self.0.delete(key).await
        }
        async fn scan_prefix(&self, _: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>, StorageError> {
            Err(StorageError::Internal("count must not read values".into()))
        }
        async fn count_prefix(&self, prefix: &[u8]) -> Result<usize, StorageError> {
            self.0.count_prefix(prefix).await
        }
    }

    /// Review M2: `count` counts keys (`count_prefix`) and never reads the collection's
    /// values, and counts records with no indexed field too.
    #[tokio::test(flavor = "multi_thread")]
    async fn count_is_key_only() {
        let indexed =
            IndexedStorage::new(Arc::new(CountOnly(crate::storage::InMemoryAdapter::new())));
        assert_eq!(indexed.count::<Person>().await.unwrap(), 0);
        for i in 0..5 {
            indexed
                .insert(&Person {
                    id: i.to_string(),
                    age: i,
                    name: format!("p{i}"),
                })
                .await
                .unwrap();
        }
        assert_eq!(indexed.count::<Person>().await.unwrap(), 5);
        assert_eq!(indexed.count::<TestUser>().await.unwrap(), 0);
    }
}
