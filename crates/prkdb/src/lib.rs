// Spec §8. Discarded results on durability and commit paths must be justified.
#![deny(clippy::let_underscore_must_use, clippy::let_underscore_future)]

// PERFORMANCE OPTIMIZATION: Use mimalloc for 10-15% faster allocations
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

// So `#[derive(Collection)]` works inside this crate as well as outside it.
//
// The derive emits `impl ... for prkdb::indexed_storage::QueryBuilder<..>`, which is how
// every consumer refers to the type — but inside `prkdb` itself the name `prkdb` is not in
// scope, and the derive is used by unit tests in `consumer.rs` and `indexed_storage.rs`.
// This alias makes the one path resolve in both places, the same way serde uses it.
extern crate self as prkdb;

pub mod authz; // Principals, roles and grants (spec R12)
mod batch_accumulator;
pub mod builder;
pub mod cache; // LRU cache layer
pub mod catalog; // Collection catalog: persisted name -> collection id (KEY-01)
pub mod collection_handle;
pub mod compute; // Stub module
pub mod consumer;
pub mod dashboard;
pub mod db;
pub mod dlq; // Dead Letter Queue support
mod error;
mod index_maintenance; // Secondary-index maintenance and unique enforcement (KEY-02, KEY-04)
pub mod indexed_storage; // Secondary index support
pub mod joins;
pub mod keys; // Key codec: [ns_len][ns][collection id][key] (KEY-01)
mod metrics;
pub mod observability;
pub mod outbox;
pub mod partitioning;
pub mod pipeline;
pub mod prometheus_metrics; // Prometheus metrics for Raft and system health
pub mod raft;
pub mod rate_limit; // Rate limiting for operations
mod record_json;
pub mod replication;
pub mod scheduler;
pub mod storage;
pub mod stream_log;
pub mod streaming;
pub mod transaction;
pub mod ttl;
pub mod windowing;

pub use db::PrkDb;
pub use error::DbError;

pub mod prelude {
    pub use crate::builder::Builder;
    pub use crate::compute::{ComputeHandler, StatefulCompute};
    pub use crate::consumer::*;
    pub use crate::db::PrkDb;
    pub use crate::indexed_storage::{ChangeEvent, IndexedStorage, IndexedWalStorage};
    pub use crate::partitioning::{DefaultPartitioner, Partitioner};
    pub use crate::pipeline::{Pipeline, PipelineMetrics, Sink, Source};
    pub use crate::transaction::{
        IsolationLevel, Transaction, TransactionConfig, TransactionError, TransactionExt,
        TransactionStatus,
    };
    pub use crate::ttl::TtlStorage;
    // Dead Letter Queue support
    pub use crate::dlq::{MessageHandler, ProcessingStats};
    // Use prkdb-types directly for domain types
    pub use prkdb_macros::Collection;
    pub use prkdb_types::collection::Collection;
    pub use prkdb_types::consumer::{DlqRecord, ProcessResult};
    pub use prkdb_types::index::{IndexDef, Indexed};
    pub use prkdb_types::storage::StorageAdapter;
}

/// Doc example: stateful compute with replay
///
/// ```rust
/// use prkdb::prelude::*;
/// use prkdb::outbox::replay_collection;
/// use prkdb::compute::{Context, StatefulCompute};
/// use serde::{Serialize, Deserialize};
///
/// #[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
/// struct E { #[id] id: u64, v: i32 }
///
/// #[derive(Serialize, Deserialize, Default)]
/// struct S { sum: i32 }
///
/// struct H;
///
/// #[async_trait::async_trait]
/// impl StatefulCompute<E, PrkDb> for H {
///   type State = S;
///   fn state_key(&self) -> String { "ex:sum".to_string() }
///   fn init_state(&self) -> Self::State { S::default() }
///   async fn on_put(&self, e: &E, s: &mut S, _ctx: &Context<PrkDb>) -> Result<(), prkdb_types::error::ComputeError> { s.sum += e.v; Ok(()) }
///   async fn on_delete(&self, _id: &u64, _s: &mut S, _ctx: &Context<PrkDb>) -> Result<(), prkdb_types::error::ComputeError> { Ok(()) }
/// }
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// let db = PrkDb::builder().with_storage(prkdb::storage::InMemoryAdapter::new()).register_collection::<E>().build().unwrap();
/// let c = db.collection::<E>();
/// c.put(E { id: 1, v: 2 }).await.unwrap();
/// c.put(E { id: 2, v: 3 }).await.unwrap();
/// let h = H;
/// replay_collection::<E, _>(&db, &h).await.unwrap();
/// // state persisted under key; this is just a compilation example
/// # }
/// ```
pub use crate::storage::InMemoryAdapter;

#[cfg(test)]
mod tests {
    use crate::storage::InMemoryAdapter;
    use prkdb_types::storage::StorageAdapter;

    #[tokio::test]
    async fn in_memory_adapter_put_get() {
        let adapter = InMemoryAdapter::new();
        adapter.put(b"key1", b"value1").await.unwrap();
        let val = adapter.get(b"key1").await.unwrap().unwrap();
        assert_eq!(val, b"value1");
    }
}
