# Secondary Indexes

While key-value stores excel at fetching records by their primary ID, real-world application schemas often require lookup by entirely different fields (like finding a user by email, or fetching all orders within a specific date range).

PrkDB bridges the gap between raw bytes and high-level Query Engines by enabling declarative **Secondary Indexes** directly into your Rust struct definitions.

## The `#[index]` Macro

When defining your schema, simply attach the `#[index]` attribute to any struct fields you wish to query against later.

```rust
use prkdb::prelude::*;

#[derive(Collection, Clone, Serialize, Deserialize)]
struct User {
    #[key] // Primary Lookup ID
    pub id: String,
    
    #[index] // Range-Queryable Standard Index
    pub age: u32,
    
    #[index(unique)] // Strict Unique Constraints
    pub email: String,
}
```

Behind the scenes, PrkDB's `IndexedStorage` engine seamlessly intercepts insertions and maintains synchronized B-Tree lookup tables for these flagged fields.

## Querying Fields

Once indexed, you can leverage type-safe fluent builders or native query lookups across your collection. 

```rust
// Requires importing IndexedStorage extensions
let db = IndexedStorage::new(storage);

// Fetch a single unique record
let alice: Option<User> = db.query_unique_by("email", &"alice@example.com").await?;

// Perform range scans directly on the indexed tree
let adults: Vec<User> = db.query_range("age", &18, &65).await?;

// Utilize prefix scans for robust searching
let al_names: Vec<User> = db.query_prefix("name", "Al").await?;
```

Because these queries map directly to internal native trees, they are strictly `O(log N)` complexity, preventing costly linear scans across your dataset.

## Compound & Custom Indexes

If you need queries that check multiple fields simultaneously, you can generate Compound Indexes programmatically at runtime. 

```rust
// Declare a persistent compound index bridging 'role' and 'age'
db.create_compound_index::<User>("role_age", |u| {
    vec![u.role.clone(), u.age.to_string()]
}).await?;

// Fetch Users who are Admins AND aged precisely 30
let thirty_admins = db.query_compound::<User>("role_age", 
    vec!["Admin".into(), "30".into()]
).await?;
```

## Index Rebuilds

Indexes live in memory and are never written to disk. PrkDB rebuilds a collection's indexes from its stored records the first time the collection is used after a restart, so an index can never disagree with the records a crash left behind. The first use of a large collection takes longer for this reason.

## Unique Fields

A write that would give a `#[index(unique)]` value to a second record fails with `UniqueViolation` and changes nothing. Batches and transactions are checked as a whole, so two records can swap values in one write.

- **Optional fields:** `None` counts as a value, so only one record in the collection may hold it.
- **Storage backends:** single-record writes are checked on every backend. Batches and transactions on a collection with a unique field need a backend that applies them all or not at all: the write-ahead log, in-memory, sled and SQLite backends do. The segmented backends refuse them with `UnsupportedCapability`.
- **Batch size:** on the write-ahead log, one batch or transaction can hold up to 64 MiB. A larger one is refused as a whole, never split.

## Use One API per Collection

Once `IndexedStorage` has written to a collection, write to it only through `IndexedStorage`. Other write paths, such as `CollectionHandle`, the HTTP API and raw `PrkDb` puts, refuse it, because they would leave its indexes out of date. Reads work through any of them.
