pub mod cache;
pub mod checkpoint; // Index snapshots that let recovery replay only the tail (Task 2.14)
pub mod collection_partitioned_adapter; // Per-collection routing over the one WAL (D11)
pub mod compaction; // Rewrites sealed WAL segments keeping only live records (Task 2.15)
pub mod config;
pub mod format; // FORMAT marker and open rules (D3)
mod key_hash; // SipHash for the key index
pub mod lock; // Data-directory lock (STO-10)
pub mod migrations; // Migration registry (D4)
pub mod recovery;
pub mod snapshot;
pub mod wal_adapter;
pub mod writer_liveness; // Client-side time bounds for the WAL write path

mod in_memory;
pub use in_memory::InMemoryAdapter;

pub use compaction::CompactionReport;
pub use config::CompactionConfig;

// Export WAL adapters
pub use collection_partitioned_adapter::CollectionPartitionedAdapter;
pub use recovery::RecoveryStats;
pub use wal_adapter::WalStorageAdapter;
