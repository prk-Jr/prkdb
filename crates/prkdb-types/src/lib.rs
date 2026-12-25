//! # prkdb-types
//!
//! Core domain types and traits for PrkDB.
//!
//! This crate provides the foundational types that are shared across all PrkDB crates:
//! - Collection traits and types
//! - Storage adapter traits
//! - Error types
//! - Index abstractions
//! - Consumer/replication protocol types
//! - Schema types for cross-language SDK support
//!
//! ## Design Philosophy
//!
//! This crate intentionally has minimal dependencies to:
//! 1. Enable lightweight client libraries
//! 2. Allow mock implementations for testing
//! 3. Provide clear separation between domain types and implementation

pub mod codec; // Bounded bincode decoding of untrusted bytes
pub mod collection;
pub mod consumer;
pub mod error;
pub mod event; // `EventSeq`: event ids and stream offsets
pub mod index;
pub mod replication;
pub mod schema;
pub mod snapshot;
pub mod storage;
pub mod timestamp;

// Re-exports for convenience
pub use collection::{
    Auditable, ChangeEvent, Collection, Hooks, SoftDeletable, Timestamped, Validatable,
    ValidationError, Versioned, VersionedRecord, WithComputed,
};
pub use consumer::{
    AutoOffsetReset, CommitResult, Consumer, ConsumerConfig, ConsumerGroupId, ConsumerRecord,
    Offset, OffsetStore,
};
pub use error::{ComputeError, ConsumerError, Error, StorageError};
pub use event::EventSeq;
pub use index::{IndexDef, Indexed, IndexedStorage};
pub use replication::{AckLevel, Change, ReplicationConfig};
pub use schema::{FieldDef, ProtoSchema, ProtoType};
pub use storage::{StorageAdapter, TransactionalStorageAdapter, WritePathHealth};
