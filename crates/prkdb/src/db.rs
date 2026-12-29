#![allow(
    clippy::type_complexity,
    clippy::unnecessary_cast,
    clippy::useless_format,
    clippy::unwrap_or_default
)]

use crate::collection_handle::CollectionHandle;
use crate::consumer::ConsumerGroupCoordinator;
use crate::partitioning::Partitioner;
use crate::raft::node::RaftError;
use dashmap::DashMap;
use prkdb_types::collection::Collection;
use prkdb_types::consumer::OffsetStore;
use prkdb_types::error::{Error, StorageError};
use prkdb_types::storage::StorageAdapter;
use std::any::{Any, TypeId};
use std::hash::Hash;
// use std::collections::HashMap;
use std::sync::Arc;

pub type EventBusMap = DashMap<TypeId, Box<dyn Any + Send + Sync>>;
pub type ComputeHandlerMap = DashMap<TypeId, Vec<Box<dyn Any + Send + Sync>>>;

/// Global partitioning configuration for collections
pub struct PartitioningConfig {
    pub num_partitions: u32,
    pub partitioner: Arc<dyn Any + Send + Sync>, // Type-erased partitioner
}

pub type PartitioningRegistry = DashMap<TypeId, PartitioningConfig>;

/// Collection registry to track registered collection names
pub type CollectionRegistry = DashMap<TypeId, String>;

fn partition_not_found_error(partition_id: u64) -> Error {
    Error::Storage(StorageError::Internal(format!(
        "Partition {} not found",
        partition_id
    )))
}

fn raft_error_to_error(error: RaftError) -> Error {
    match error {
        RaftError::NotLeader(leader_id) => Error::Storage(StorageError::NotLeader { leader_id }),
        other => Error::Storage(StorageError::Internal(other.to_string())),
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Phase 17: Replication Registry
// ─────────────────────────────────────────────────────────────────────────────

/// Represents a replication target in the cluster
#[derive(Clone, Debug)]
pub struct ReplicationTarget {
    /// Network address of the target node
    pub address: String,
    /// Assigned node ID (generated from address hash)
    pub node_id: String,
    /// Whether replication is currently active
    pub active: bool,
    /// Timestamp when replication was started
    pub started_at: std::time::Instant,
    /// Last successful sync timestamp
    pub last_sync: Option<std::time::Instant>,
}

/// Registry type for replication targets
pub type ReplicationRegistry =
    std::sync::RwLock<std::collections::HashMap<String, ReplicationTarget>>;

/// One record of a collection addressed by name ([`PrkDb::scan_collection_records`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NamedRecord {
    /// The stored key.
    pub key: Vec<u8>,
    /// The record's id as stored in the key (encoded, or raw on multi-raft).
    pub id: Vec<u8>,
    /// A printable id when it can be decoded (a string or 8-byte integer id).
    pub id_hint: Option<String>,
    /// The stored value.
    pub value: Vec<u8>,
}

#[derive(Clone)]
pub struct PrkDb {
    pub(crate) storage: Arc<dyn StorageAdapter>,
    pub(crate) event_bus: Arc<EventBusMap>,
    pub(crate) compute_handlers: Arc<ComputeHandlerMap>,
    pub(crate) namespace: Option<Vec<u8>>,
    /// Collection ids for the key codec (KEY-01), in this database's namespace.
    pub(crate) catalog: Arc<crate::catalog::Catalog>,
    pub(crate) metrics: crate::metrics::DbMetrics,
    pub(crate) consumer_coordinator: Arc<ConsumerGroupCoordinator>,
    pub(crate) partitioning_registry: Arc<PartitioningRegistry>,
    pub(crate) collection_registry: Arc<CollectionRegistry>,
    pub partition_manager: Option<Arc<crate::raft::PartitionManager>>, // Made public for gRPC service
    /// Phase 17: Runtime registry of replication targets
    pub(crate) replication_targets: Arc<ReplicationRegistry>,
}

impl PrkDb {
    pub fn builder() -> crate::builder::Builder {
        crate::builder::Builder::new()
    }

    /// The collection catalog (persisted name to collection id) for this database's
    /// namespace.
    pub(crate) fn catalog(&self) -> &crate::catalog::Catalog {
        &self.catalog
    }

    /// Access the underlying storage adapter (Read-Only access recommended)
    pub fn storage(&self) -> &Arc<dyn StorageAdapter> {
        &self.storage
    }

    /// Create a new PrkDb instance with Multi-Raft partitioning
    pub fn new_multi_raft(
        num_partitions: usize,
        config: crate::raft::ClusterConfig,
        storage_path: std::path::PathBuf,
    ) -> Result<Self, Error> {
        Self::new_multi_raft_with_authz(num_partitions, config, storage_path, None)
    }

    /// As [`new_multi_raft`](Self::new_multi_raft), handing partition 0 the authorization
    /// cache so replicated principal changes reach every node's `resolve`, not just its
    /// storage. See [`propose_authz`](Self::propose_authz) for why partition 0.
    pub fn new_multi_raft_with_authz(
        num_partitions: usize,
        config: crate::raft::ClusterConfig,
        storage_path: std::path::PathBuf,
        authz: Option<crate::authz::PrincipalStore>,
    ) -> Result<Self, Error> {
        use crate::raft::PartitionManager;
        use crate::raft::PrkDbStateMachine;
        use crate::storage::wal_adapter::WalStorageAdapter;
        use prkdb_core::wal::WalConfig;

        // Create partition manager
        // We need a factory for state machines. For now, we'll use PrkDbStateMachine.
        // But PrkDbStateMachine needs a DB instance? No, it needs storage.
        // Wait, PrkDbStateMachine in current implementation might need to be checked.

        let partition_manager = PartitionManager::new(
            num_partitions,
            config,
            storage_path.clone(),
            move |partition_id, storage| {
                let machine = PrkDbStateMachine::new(storage);
                // Only partition 0 owns the authz keyspace (E1), so only it needs the
                // cache. Giving it to every partition would have each one apply the same
                // upsert N times.
                let machine = match (partition_id, authz.clone()) {
                    (0, Some(store)) => machine.with_authz(store),
                    _ => machine,
                };
                Arc::new(machine)
            },
        )
        .map_err(|e| Error::Storage(prkdb_types::error::StorageError::Internal(e.to_string())))?;

        // We need a base storage for the PrkDb instance itself (for metadata etc)
        // or we can just use the first partition's storage?
        // For now, let's create a separate storage for the facade
        let wal_config = WalConfig {
            log_dir: storage_path.join("meta"),
            ..WalConfig::default()
        };
        let storage = Arc::new(WalStorageAdapter::new(wal_config).map_err(Error::Storage)?);

        // Create consumer coordinator
        let offset_store = Arc::new(crate::consumer::StorageOffsetStore::new(storage.clone()));
        let consumer_coordinator = Arc::new(ConsumerGroupCoordinator::new(
            offset_store,
            crate::partitioning::AssignmentStrategy::RoundRobin,
        ));

        Ok(Self {
            catalog: Arc::new(crate::catalog::Catalog::new(storage.clone(), Vec::new())),
            storage,
            event_bus: Arc::new(DashMap::new()),
            compute_handlers: Arc::new(DashMap::new()),
            namespace: None,
            metrics: crate::metrics::DbMetrics::default(),
            consumer_coordinator,
            partitioning_registry: Arc::new(DashMap::new()),
            collection_registry: Arc::new(DashMap::new()),
            partition_manager: Some(Arc::new(partition_manager)),
            replication_targets: Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
        })
    }

    /// Whether authorization writes must go through Raft on this instance.
    ///
    /// False for embedded use and for `serve` without `--peers`, where no partition
    /// manager is built at all and the local write is the only path there is.
    pub fn replicates_authz(&self) -> bool {
        self.partition_manager.is_some()
    }

    /// Propose an authorization change and wait for it to commit.
    ///
    /// # Partition 0 owns the authz keyspace (decision E1)
    ///
    /// Ordinary keys route by `seahash(key) % num_partitions`, which would scatter
    /// principals across partitions — each consistently, but with availability that
    /// depends on which partition a *name* happens to hash to. "Can I revoke this
    /// credential right now?" would have a different answer per principal, which is the
    /// worst property to discover during an incident.
    ///
    /// Partition 0 by convention instead: one predictable availability domain, and a
    /// sentence an operator can hold — authorization lives in partition 0.
    ///
    /// # Refusing when there is no leader (decision E2)
    ///
    /// `propose` returns `NotLeader` immediately, carrying the known leader's id. That
    /// error is surfaced rather than falling back to a local write: a local write is
    /// exactly the bug this replaces, because it succeeds on one node and silently leaves
    /// every other node disagreeing about who may do what.
    pub async fn propose_authz(&self, command: crate::raft::command::Command) -> Result<(), Error> {
        let pm = self.partition_manager.as_ref().ok_or_else(|| {
            Error::Storage(prkdb_types::error::StorageError::Internal(
                "propose_authz called on an instance with no partition manager; callers must \
                 check replicates_authz() and take the local path"
                    .into(),
            ))
        })?;

        const AUTHZ_PARTITION: u64 = 0;
        let raft = pm
            .get_partition(AUTHZ_PARTITION)
            .ok_or_else(|| partition_not_found_error(AUTHZ_PARTITION))?;

        raft.propose(command.serialize())
            .await
            .map_err(raft_error_to_error)?
            .wait_commit()
            .await
            .map_err(raft_error_to_error)?;
        Ok(())
    }

    /// Start Multi-Raft partitions
    pub fn start_multi_raft(
        &self,
        rpc_pool: std::sync::Arc<crate::raft::RpcClientPool>,
        skip_server_partitions: &[u64],
    ) {
        if let Some(pm) = &self.partition_manager {
            pm.start_all(rpc_pool, skip_server_partitions);
        }
    }

    /// Wait for Multi-Raft leaders
    pub async fn wait_for_leaders(&self, timeout: std::time::Duration) -> Result<(), Error> {
        if let Some(pm) = &self.partition_manager {
            pm.wait_for_leaders(timeout).await.map_err(|e| {
                Error::Storage(prkdb_types::error::StorageError::Internal(e.to_string()))
            })?;
        }
        Ok(())
    }

    async fn admit_raw(
        &self,
        key: &[u8],
    ) -> Result<Option<crate::index_maintenance::Registered<dyn StorageAdapter>>, Error> {
        crate::catalog::Catalog::admit_raw(
            &self.storage,
            std::iter::once(key),
            "a raw write (PrkDb::put, PrkDb::delete)",
        )
        .await
        .map_err(Error::Storage)
    }

    /// Put a key-value pair into the database.
    ///
    /// On a single node, a key that belongs to a collection managed by `IndexedStorage`, or
    /// to the collection catalog, is refused (`Validation`) before anything is written: it
    /// would bypass the collection's indexes and unique constraints. Every other key is
    /// stored as given. [`Self::storage`] writes below that check, for restoring a backup.
    pub async fn put(&self, key: &[u8], value: &[u8]) -> Result<(), Error> {
        if let Some(pm) = &self.partition_manager {
            // Distributed write with Multi-Raft partitioning
            use crate::raft::command::Command;
            let cmd = Command::Put {
                key: key.to_vec(),
                value: value.to_vec(),
            };

            // Route to correct partition
            let partition_id = pm.get_partition_for_key(key);
            let raft = pm
                .get_raft_for_key(key)
                .ok_or_else(|| partition_not_found_error(partition_id))?;

            // Propose and wait for commit
            let handle = raft
                .propose(cmd.serialize())
                .await
                .map_err(raft_error_to_error)?;

            handle.wait_commit().await.map_err(raft_error_to_error)?;
        } else {
            // Local write (legacy/single-node). (On multi-raft the partitions' storages hold
            // the data, and `IndexedStorage` works over none of them.)
            let admitted = self.admit_raw(key).await?;
            let written = self.storage.put(key, value).await;
            if let Some(admitted) = admitted {
                admitted.finish(written.as_ref().err(), 1);
            }
            written?;
        }
        Ok(())
    }

    /// Delete a key from the database. Refuses the keys [`Self::put`] refuses.
    pub async fn delete(&self, key: &[u8]) -> Result<(), Error> {
        if let Some(pm) = &self.partition_manager {
            // Distributed delete with Multi-Raft partitioning
            use crate::raft::command::Command;
            let cmd = Command::Delete { key: key.to_vec() };

            // Route to correct partition
            let partition_id = pm.get_partition_for_key(key);
            let raft = pm
                .get_raft_for_key(key)
                .ok_or_else(|| partition_not_found_error(partition_id))?;

            // Propose and wait for commit
            let handle = raft
                .propose(cmd.serialize())
                .await
                .map_err(raft_error_to_error)?;

            handle.wait_commit().await.map_err(raft_error_to_error)?;
        } else {
            // Local delete
            let admitted = self.admit_raw(key).await?;
            let deleted = self.storage.delete(key).await;
            if let Some(admitted) = admitted {
                admitted.finish(deleted.as_ref().err(), 1);
            }
            deleted?;
        }
        Ok(())
    }

    /// Get a value by key from the database
    ///
    /// Routes to the correct partition and reads from leader's storage
    /// This provides linearizable reads (read-your-writes guarantee)
    pub async fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, Error> {
        if let Some(pm) = &self.partition_manager {
            // Distributed read with Multi-Raft partitioning
            // Route to correct partition
            // Read directly from the partition's storage
            // Note: Reading from leader's storage provides linearizability
            // Future: Implement ReadIndex or lease-based reads for follower reads
            let partition_id = pm.get_partition_for_key(key);

            // Get Raft node for this partition
            if let Some(raft) = pm.get_partition(partition_id) {
                // Ensure linearizability using ReadIndex
                // This checks if we are the leader and waits for commit index to be applied
                match raft.read_index().await {
                    Ok(read_index) => {
                        // Wait for state machine to catch up to read_index
                        if let Err(e) = raft.wait_for_apply(read_index).await {
                            return Err(Error::Storage(
                                prkdb_types::error::StorageError::Internal(format!(
                                    "ReadIndex wait failed: {}",
                                    e
                                )),
                            ));
                        }
                    }
                    Err(e) => {
                        // If not leader, we should forward or fail
                        // For now, fail so client can retry with correct leader
                        return Err(raft_error_to_error(e));
                    }
                }
            }

            if let Some(storage) = pm.get_partition_storage(partition_id) {
                storage.get(key).await.map_err(Error::Storage)
            } else {
                Err(Error::Storage(prkdb_types::error::StorageError::Internal(
                    format!("Partition {} storage not found", partition_id),
                )))
            }
        } else {
            // Local read
            self.storage.get(key).await.map_err(Error::Storage)
        }
    }

    /// Get a value by key with stale read (no linearizability guarantee)
    ///
    /// This is the fastest read option - reads directly from local storage
    /// without checking leader status or waiting for replication.
    /// The data may be stale if this node is behind.
    pub async fn get_local(&self, key: &[u8]) -> Result<Option<Vec<u8>>, Error> {
        if let Some(pm) = &self.partition_manager {
            let partition_id = pm.get_partition_for_key(key);

            if let Some(storage) = pm.get_partition_storage(partition_id) {
                // Direct read without ReadIndex - may be stale
                storage.get(key).await.map_err(Error::Storage)
            } else {
                Err(Error::Storage(prkdb_types::error::StorageError::Internal(
                    format!("Partition {} storage not found", partition_id),
                )))
            }
        } else {
            // Local single-node mode - same as regular get
            self.storage.get(key).await.map_err(Error::Storage)
        }
    }

    /// Get a value by key with follower read (linearizable but reads from follower)
    ///
    /// This performs a ReadIndex call to the leader to get the current commit index,
    /// waits for the local state machine to apply up to that index, then reads locally.
    /// This is faster than leader reads for geographically distributed clusters.
    pub async fn get_follower_read(&self, key: &[u8]) -> Result<Option<Vec<u8>>, Error> {
        if let Some(pm) = &self.partition_manager {
            let partition_id = pm.get_partition_for_key(key);

            let raft = pm.get_partition(partition_id).ok_or_else(|| {
                Error::Storage(StorageError::Internal(format!(
                    "Raft partition {partition_id} not found"
                )))
            })?;
            raft.follower_read_barrier()
                .await
                .map_err(raft_error_to_error)?;

            if let Some(storage) = pm.get_partition_storage(partition_id) {
                storage.get(key).await.map_err(Error::Storage)
            } else {
                Err(Error::Storage(prkdb_types::error::StorageError::Internal(
                    format!("Partition {} storage not found", partition_id),
                )))
            }
        } else {
            // Local single-node mode - same as regular get
            self.storage.get(key).await.map_err(Error::Storage)
        }
    }

    pub fn collection<C: Collection>(&self) -> CollectionHandle<C> {
        CollectionHandle::new(self.clone())
    }

    pub fn metrics(&self) -> &crate::metrics::DbMetrics {
        &self.metrics
    }

    pub fn consumer_coordinator(&self) -> &ConsumerGroupCoordinator {
        &self.consumer_coordinator
    }

    /// Register partitioning configuration for a collection type
    pub fn register_partitioning<C>(
        &self,
        num_partitions: u32,
        partitioner: Arc<dyn Partitioner<C::Id>>,
    ) where
        C: Collection + 'static,
        C::Id: 'static,
    {
        let config = PartitioningConfig {
            num_partitions,
            partitioner: Arc::new(partitioner) as Arc<dyn Any + Send + Sync>,
        };
        self.partitioning_registry.insert(TypeId::of::<C>(), config);
    }

    /// Get partitioning configuration for a collection type
    pub fn get_partitioning<C>(&self) -> Option<(u32, Arc<dyn Partitioner<C::Id>>)>
    where
        C: Collection + 'static,
        C::Id: 'static,
    {
        self.partitioning_registry
            .get(&TypeId::of::<C>())
            .and_then(|config| {
                config
                    .partitioner
                    .downcast_ref::<Arc<dyn Partitioner<C::Id>>>()
                    .map(|p| (config.num_partitions, p.clone()))
            })
    }

    /// Get partition for a specific key using registered partitioner
    pub fn get_partition<C>(&self, key: &C::Id) -> Option<u32>
    where
        C: Collection,
        C::Id: Hash,
    {
        self.get_partitioning::<C>()
            .map(|(num_partitions, partitioner)| partitioner.partition(key, num_partitions))
    }

    /// Get active consumers in a consumer group
    pub fn get_active_consumers(&self, group_id: &str) -> Vec<String> {
        self.consumer_coordinator.get_active_consumers(group_id)
    }

    /// Get current partition assignment for a consumer group
    pub fn get_consumer_group_assignment(
        &self,
        group_id: &str,
    ) -> Option<crate::partitioning::PartitionAssignment> {
        self.consumer_coordinator.get_assignment(group_id)
    }

    /// Force rebalancing for a consumer group (manual triggering)
    pub fn force_consumer_group_rebalance<C>(
        &self,
        group_id: &str,
        consumer_ids: Vec<String>,
    ) -> Option<crate::partitioning::PartitionAssignment>
    where
        C: Collection,
    {
        if let Some((num_partitions, _)) = self.get_partitioning::<C>() {
            Some(self.consumer_coordinator.force_rebalance(
                group_id,
                consumer_ids,
                num_partitions,
                Some(&self.metrics),
            ))
        } else {
            None
        }
    }

    /// List all consumer groups
    pub async fn list_consumer_groups(&self) -> Result<Vec<String>, Error> {
        // Create offset store to access consumer group data
        let offset_store = crate::consumer::StorageOffsetStore::new(self.storage.clone());
        let groups = offset_store.list_groups().await?;
        Ok(groups.into_iter().map(|g| g.0).collect())
    }

    /// Get collection names from registered collections
    /// Get collection statistics (count and size)
    async fn scan_prefix_across_data_stores(
        &self,
        prefix: &[u8],
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, Error> {
        if let Some(pm) = &self.partition_manager {
            let mut entries = Vec::new();
            for partition_id in 0..pm.partition_count() {
                if let Some(storage) = pm.get_partition_storage(partition_id as u64) {
                    let mut partition_entries =
                        storage.scan_prefix(prefix).await.map_err(Error::Storage)?;
                    entries.append(&mut partition_entries);
                }
            }
            Ok(entries)
        } else {
            self.storage
                .scan_prefix(prefix)
                .await
                .map_err(Error::Storage)
        }
    }

    /// Every stored record of the collection persisted as `collection_name`: a scan of its
    /// key-codec prefix (KEY-01). An unknown name is an empty collection; nothing is
    /// allocated.
    async fn collection_records(
        &self,
        collection_name: &str,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, Error> {
        // One scan for every caller, multi-raft included (raw `name:` keys there).
        Ok(self
            .scan_collection_records(collection_name)
            .await?
            .into_iter()
            .map(|record| (record.key, record.value))
            .collect())
    }

    /// The collection's event stream, `(partition, seq, bytes)` per event, from the outbox
    /// ids `{name}:{partition}:{seq}` its writes record. Record keys no longer carry the
    /// partition (D12), so per-partition figures come from here (Task 2.20 makes the event
    /// stream durable; until then this is the events not yet drained).
    async fn collection_events(
        &self,
        collection_name: &str,
    ) -> Result<Vec<(u32, u64, u64)>, Error> {
        let prefix = format!("{}:", collection_name);
        let mut events = Vec::new();
        for (id, payload) in self.storage.outbox_list().await? {
            let Some(rest) = id.strip_prefix(&prefix) else {
                continue;
            };
            let mut parts = rest.split(':');
            let (Some(partition), Some(seq), None) = (parts.next(), parts.next(), parts.next())
            else {
                continue;
            };
            if let (Ok(partition), Ok(seq)) = (partition.parse::<u32>(), seq.parse::<u64>()) {
                events.push((partition, seq, (id.len() + payload.len()) as u64));
            }
        }
        Ok(events)
    }

    /// The changes after `offset` (a position in the storage's change log) whose keys
    /// belong to the collection persisted as `collection` **in this database's
    /// namespace**: those under its key-codec prefix. An unknown collection has none; an
    /// empty name is the bare cursor (every change). This is what `FetchSegment` serves;
    /// `StorageAdapter::changes_in_collection` knows no namespace, so a
    /// `with_namespace` database would get an empty stream from it.
    ///
    /// Cursors follow `StorageAdapter::get_changes_since` on the WAL adapter (Task 2.15):
    /// offset 0 means "rebuild from an empty state" (the compacted stream replayed onto
    /// nothing is the current state); a non-zero offset below the compaction floor fails
    /// with `StorageError::CompactedCursor`, and the consumer must then clear its local
    /// state (and replay from 0) or load a snapshot and resume from its offset, never keep
    /// its state and continue.
    pub async fn changes_in_collection(
        &self,
        collection: &str,
        offset: u64,
    ) -> Result<Vec<prkdb_types::replication::Change>, Error> {
        let changes = self
            .storage
            .get_changes_since(offset)
            .await
            .map_err(Error::Storage)?;
        self.filter_collection_changes(collection, changes).await
    }

    /// Checked resume on a namespace-aware feed. The cursor covers the
    /// whole scan, including changes filtered out for other collections.
    pub async fn changes_in_collection_checked(
        &self,
        collection: &str,
        cursor: prkdb_types::storage::ChangeCursor,
    ) -> Result<
        (
            Vec<prkdb_types::replication::Change>,
            prkdb_types::storage::ChangeCursor,
        ),
        Error,
    > {
        let (changes, next) = self
            .storage
            .get_changes_checked(cursor)
            .await
            .map_err(Error::Storage)?;
        Ok((
            self.filter_collection_changes(collection, changes).await?,
            next,
        ))
    }

    async fn filter_collection_changes(
        &self,
        collection: &str,
        changes: Vec<prkdb_types::replication::Change>,
    ) -> Result<Vec<prkdb_types::replication::Change>, Error> {
        use prkdb_types::replication::Change;
        if collection.is_empty() {
            return Ok(changes);
        }
        let Some(coll) = self
            .catalog
            .lookup(collection)
            .await
            .map_err(Error::Storage)?
        else {
            return Ok(Vec::new());
        };
        let prefix =
            crate::keys::collection_prefix(self.namespace.as_deref().unwrap_or_default(), coll);
        Ok(changes
            .into_iter()
            .filter(|change| match change {
                Change::Put { key, .. } | Change::Delete { key, .. } => key.starts_with(&prefix),
            })
            .collect())
    }

    // ── Collections by name (the CLI and HTTP server; review H2) ─────────────────────

    /// The stored key of record `id` in the collection persisted as `name`, for callers
    /// that address collections by name and ids as strings (the CLI and HTTP server).
    ///
    /// Single-node: the key codec in this database's namespace with the catalog's id for
    /// `name` and the id encoded as a `String` id, the same key a typed API whose `Id` is
    /// `String` writes, so both see the same records. `allocate` allocates the
    /// collection's id on first use (writes); otherwise an unknown collection is `None`.
    ///
    /// Multi-raft: the raw `name:id`, because the catalog is per node and not replicated
    /// (Phase 4), so a codec key's collection id would differ between nodes.
    pub async fn collection_record_key(
        &self,
        name: &str,
        id: &str,
        allocate: bool,
    ) -> Result<Option<Vec<u8>>, Error> {
        if self.partition_manager.is_some() {
            // A persisted name has no ':', so `name:id` splits one way only: without the
            // check, `a:b` + `c` and `a` + `b:c` would be one key.
            if let Err(e) = crate::catalog::Catalog::validate_name(name) {
                return if allocate {
                    Err(Error::Storage(e))
                } else {
                    Ok(None)
                };
            }
            return Ok(Some(format!("{name}:{id}").into_bytes()));
        }
        let coll = if allocate {
            self.catalog
                .id_for_name_with(name, crate::catalog::ValueEncoding::Json)
                .await
                .map_err(Error::Storage)?
        } else {
            match self.catalog.lookup(name).await.map_err(Error::Storage)? {
                Some(coll) => coll,
                None => return Ok(None),
            }
        };
        let ns = self.namespace.as_deref().unwrap_or_default();
        crate::keys::encode_record_key(ns, coll, &id)
            .map(Some)
            .map_err(Error::Storage)
    }

    /// Writes record `id` of collection `name` (see [`Self::collection_record_key`]).
    pub async fn put_collection_record(
        &self,
        name: &str,
        id: &str,
        value: &[u8],
    ) -> Result<(), Error> {
        let key = self
            .collection_record_key(name, id, true)
            .await?
            .ok_or_else(|| Error::Internal("an allocating key lookup found no key".into()))?;
        if self.partition_manager.is_some() {
            return self.put(&key, value).await;
        }
        let op = prkdb_types::storage::WriteOp::Put {
            key: key.into(),
            value: bytes::Bytes::copy_from_slice(value),
        };
        self.unindexed_collection_write(name, op, true).await
    }

    /// A name-API write to collection `name` on a single node. (On multi-raft the name API
    /// writes raw `name:id` keys that no typed API reads, so there is nothing to refuse:
    /// see KEY-05.) Refused if `IndexedStorage`
    /// manages the collection (the write would bypass its secondary indexes and unique
    /// constraints, KEY-02) or, for a put, if a `CollectionHandle` type owns it (bincode).
    /// Ordered against `IndexedStorage`'s index rebuilds
    /// ([`crate::index_maintenance::admit_unindexed`]).
    async fn unindexed_collection_write(
        &self,
        name: &str,
        op: prkdb_types::storage::WriteOp,
        is_put: bool,
    ) -> Result<(), Error> {
        let Some(coll) = self.catalog.lookup(name).await.map_err(Error::Storage)? else {
            return Ok(());
        };
        // The name API writes JSON; a collection a `CollectionHandle` type owns stores
        // bincode, which that type could not read back. Refuse rather than corrupt it.
        if is_put {
            let record = self.catalog.recorded(name).await.map_err(Error::Storage)?;
            if let Some(record) =
                record.filter(|r| r.encoding == crate::catalog::ValueEncoding::Bincode)
            {
                return Err(Error::Storage(StorageError::Validation(format!(
                    "collection {name} belongs to type {} through CollectionHandle, which \
                     stores bincode values; the name-based API (HTTP, CLI) writes JSON. Write \
                     it through CollectionHandle, or keep collections shared with HTTP/CLI on \
                     IndexedStorage (JSON)",
                    record.type_name
                ))));
            }
        }
        let admitted = self
            .catalog
            .admit(coll, name, "the name-based API (HTTP, CLI)")
            .await
            .map_err(Error::Storage)?;
        let written = match self.storage.submit_batch(vec![op]).await {
            Ok(ack) => ack.await,
            Err(e) => Err(e),
        };
        admitted.finish(written.as_ref().err(), 1);
        written.map_err(Error::Storage)
    }

    /// Deletes record `id` of collection `name`; a collection never written has nothing to
    /// delete.
    pub async fn delete_collection_record(&self, name: &str, id: &str) -> Result<(), Error> {
        let Some(key) = self.collection_record_key(name, id, false).await? else {
            return Ok(());
        };
        if self.partition_manager.is_some() {
            return self.delete(&key).await;
        }
        let op = prkdb_types::storage::WriteOp::Delete { key: key.into() };
        self.unindexed_collection_write(name, op, false).await
    }

    /// Reads record `id` of collection `name` from this node's storage.
    pub async fn get_collection_record(
        &self,
        name: &str,
        id: &str,
    ) -> Result<Option<Vec<u8>>, Error> {
        match self.collection_record_key(name, id, false).await? {
            Some(key) => self.get_local(&key).await,
            None => Ok(None),
        }
    }

    /// Every record of collection `name`, sorted by stored key: by a key-codec prefix
    /// scan on a single node, by the raw `name:` prefix across partitions on multi-raft.
    pub async fn scan_collection_records(&self, name: &str) -> Result<Vec<NamedRecord>, Error> {
        let (prefix, raw) = if self.partition_manager.is_some() {
            (format!("{name}:").into_bytes(), true)
        } else {
            let Some(coll) = self.catalog.lookup(name).await.map_err(Error::Storage)? else {
                return Ok(Vec::new());
            };
            let ns = self.namespace.as_deref().unwrap_or_default();
            (crate::keys::collection_prefix(ns, coll), false)
        };
        let mut rows = self.scan_prefix_across_data_stores(&prefix).await?;
        rows.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(rows
            .into_iter()
            .map(|(key, value)| {
                let id = key[prefix.len()..].to_vec();
                let id_hint = if raw {
                    String::from_utf8(id.clone()).ok()
                } else {
                    crate::keys::decode_id_hint(&id)
                };
                NamedRecord {
                    key,
                    id,
                    id_hint,
                    value,
                }
            })
            .collect())
    }

    /// Names of every collection with records or metadata: the catalog's allocated
    /// names (single node) and the `meta:col:` entries [`Self::create_collection`]
    /// writes, sorted and deduplicated.
    pub async fn collection_names(&self) -> Result<Vec<String>, Error> {
        let mut names: std::collections::BTreeSet<String> =
            self.list_collections().await?.into_iter().collect();
        if self.partition_manager.is_none() {
            for (name, _) in self.catalog.list().await.map_err(Error::Storage)? {
                names.insert(name);
            }
        } else {
            // Multi-raft records are raw `name:id` keys (the catalog is node-local). The
            // name API only writes persisted names, which contain no ':', so the text
            // before the first ':' of a key is its collection when that text is a valid
            // persisted name. System keyspaces never are (`__…`), except `meta:col:`,
            // the collection metadata `list_collections` already reports, which is
            // skipped.
            for (key, _) in self.scan_prefix_across_data_stores(b"").await? {
                let Some(split) = key.iter().position(|b| *b == b':') else {
                    continue;
                };
                let Ok(name) = std::str::from_utf8(&key[..split]) else {
                    continue;
                };
                if name != "meta" && crate::catalog::Catalog::validate_name(name).is_ok() {
                    names.insert(name.to_string());
                }
            }
        }
        Ok(names.into_iter().collect())
    }

    /// `(partition, events, bytes)` per partition, sorted by partition.
    async fn partition_totals(&self, collection_name: &str) -> Result<Vec<(u32, u64, u64)>, Error> {
        let mut by_partition: std::collections::BTreeMap<u32, (u64, u64)> =
            std::collections::BTreeMap::new();
        for (partition, _seq, bytes) in self.collection_events(collection_name).await? {
            let entry = by_partition.entry(partition).or_insert((0, 0));
            entry.0 += 1;
            entry.1 += bytes;
        }
        Ok(by_partition
            .into_iter()
            .map(|(partition, (items, bytes))| (partition, items, bytes))
            .collect())
    }

    pub async fn get_collection_stats(&self, collection_name: &str) -> Result<(u64, u64), Error> {
        // Every record of this collection, by its key-codec prefix
        let entries = self.collection_records(collection_name).await?;

        let item_count = entries.len() as u64;
        let total_size: u64 = entries
            .iter()
            .map(|(key, value)| key.len() + value.len())
            .sum::<usize>() as u64;

        Ok((item_count, total_size))
    }

    /// Get total items across all collections
    pub async fn get_total_items(&self) -> Result<u64, Error> {
        let mut total = 0u64;
        let collections = self.list_collections().await?;

        for collection in collections {
            let (count, _) = self.get_collection_stats(&collection).await?;
            total += count;
        }

        Ok(total)
    }

    /// Get consumer lag for a specific group and collection partition
    pub async fn get_consumer_lag(
        &self,
        group_id: &str,
        collection: &str,
        partition: u32,
    ) -> Result<u64, Error> {
        let offset_store = crate::consumer::StorageOffsetStore::new(self.storage.clone());

        // Get current offset from offset store
        let current_offset = offset_store
            .get_offset(group_id, collection, partition)
            .await?
            .unwrap_or(prkdb_types::consumer::Offset(0));

        // Get latest offset by counting items in the collection partition
        let latest_offset = self
            .get_collection_latest_offset(collection, partition)
            .await?;

        Ok(latest_offset.saturating_sub(current_offset.0))
    }

    /// Get latest offset for a collection partition
    pub async fn get_collection_latest_offset(
        &self,
        collection: &str,
        partition: u32,
    ) -> Result<u64, Error> {
        // The next offset after the partition's newest event, as a consumer counts offsets
        // (`PrkConsumer::get_latest_offset`); 0 for a partition with no events.
        Ok(self
            .collection_events(collection)
            .await?
            .into_iter()
            .filter(|(p, _, _)| *p == partition)
            .map(|(_, seq, _)| seq.saturating_add(1))
            .max()
            .unwrap_or(0))
    }

    /// Get all lag information for a consumer group
    pub async fn get_group_lag_info(
        &self,
        group_id: &str,
    ) -> Result<Vec<(String, u32, u64, u64, u64)>, Error> {
        let offset_store = crate::consumer::StorageOffsetStore::new(self.storage.clone());
        let group_offsets = offset_store.get_group_offsets(group_id).await?;

        let mut lag_info = Vec::new();

        // For each offset tracked by this group
        for entry in group_offsets.iter() {
            // Parse collection and partition from key (format: "collection:partition")
            let key_parts: Vec<&str> = entry.key().split(':').collect();
            if key_parts.len() >= 2 {
                let collection = key_parts[0];
                if let Ok(partition) = key_parts[1].parse::<u32>() {
                    let current_offset = entry.value().0; // Extract u64 from Offset struct
                    let latest_offset = self
                        .get_collection_latest_offset(collection, partition)
                        .await?;
                    let lag = latest_offset.saturating_sub(current_offset);

                    lag_info.push((
                        collection.to_string(),
                        partition,
                        current_offset,
                        latest_offset,
                        lag,
                    ));
                }
            }
        }

        Ok(lag_info)
    }

    /// Sample data from a collection
    pub async fn sample_collection(
        &self,
        collection_name: &str,
        limit: usize,
    ) -> Result<Vec<serde_json::Value>, Error> {
        // Every record of this collection, by its key-codec prefix
        let entries = self.collection_records(collection_name).await?;

        let mut samples = Vec::new();
        for (key, value) in entries.into_iter().take(limit) {
            // Show the record's encoded id, not the codec's binary prefix.
            let key = crate::keys::decode_key(&key)
                .map(|(_, _, id)| id.to_vec())
                .unwrap_or(key);
            // Try to deserialize the value as JSON
            match serde_json::from_slice::<serde_json::Value>(&value) {
                Ok(json_value) => {
                    // Include key information in the sample
                    let key_str = String::from_utf8_lossy(&key);
                    let sample = serde_json::json!({
                        "key": key_str,
                        "value": json_value
                    });
                    samples.push(sample);
                }
                Err(_) => {
                    // If JSON parsing fails, show raw data
                    let key_str = String::from_utf8_lossy(&key);
                    let value_str = String::from_utf8_lossy(&value);
                    let sample = serde_json::json!({
                        "key": key_str,
                        "value": value_str,
                        "note": "Raw data (not JSON)"
                    });
                    samples.push(sample);
                }
            }
        }

        Ok(samples)
    }

    /// Take a snapshot of the database
    pub async fn take_snapshot(
        &self,
        path: &std::path::Path,
        compression: prkdb_types::snapshot::CompressionType,
    ) -> Result<u64, Error> {
        self.storage
            .take_snapshot(path.to_path_buf(), compression)
            .await
            .map_err(Error::Storage)
    }

    /// Backup database to a file path (legacy/simple wrapper)
    pub async fn backup_database(&self, backup_path: &str) -> Result<(), Error> {
        let path = std::path::Path::new(backup_path);
        // Default to Gzip compression
        let compression = prkdb_types::snapshot::CompressionType::Gzip;
        self.take_snapshot(path, compression).await.map(|_| ())
    }

    /// Compact database storage
    pub async fn compact_database(&self) -> Result<u64, Error> {
        // Similar to backup, this would need storage-specific implementation
        // We'll flush all pending operations as a form of compaction

        // Get collections and force storage operations
        let collections = self.list_collections().await?;
        let mut total_savings = 0u64;

        for collection in collections {
            // This triggers compaction by ensuring data is flushed
            let (_count, size) = self.get_collection_stats(&collection).await?;

            // In a real implementation, this would:
            // 1. Merge sorted string tables
            // 2. Remove deleted entries
            // 3. Optimize storage layout

            // Just report that we "processed" the data
            total_savings += (size / 10).min(1024); // Approximate 10% space savings
        }

        Ok(total_savings)
    }

    /// Get system-wide metrics
    pub async fn get_system_metrics(&self) -> Result<(u64, u64, u64, u64, u32, u32, u32), Error> {
        let collections = self.list_collections().await?;
        let consumer_groups = self.list_consumer_groups().await?;

        let mut total_items = 0u64;
        let mut total_bytes = 0u64;

        // Calculate total items and bytes across all collections
        for collection in &collections {
            let (items, bytes) = self.get_collection_stats(collection).await?;
            total_items += items;
            total_bytes += bytes;
        }

        // Count active consumers across all groups
        let mut total_active_consumers = 0u32;
        for group in &consumer_groups {
            let active_consumers = self.get_active_consumers(group);
            total_active_consumers += active_consumers.len() as u32;
        }

        // For events_produced/consumed, we're using items as a proxy since we don't track these separately yet
        let events_produced = total_items;
        let events_consumed = total_items; // Simplified assumption
        let bytes_produced = total_bytes;
        let bytes_consumed = total_bytes; // Simplified assumption

        Ok((
            events_produced,
            events_consumed,
            bytes_produced,
            bytes_consumed,
            collections.len() as u32,
            consumer_groups.len() as u32,
            total_active_consumers,
        ))
    }

    /// Get partition-specific metrics for a collection
    pub async fn get_partition_metrics(
        &self,
        collection_name: &str,
    ) -> Result<Vec<(u32, u64, u64, u64, u64, u64)>, Error> {
        // Per partition, from the collection's event stream (record keys carry no partition)
        Ok(self
            .partition_totals(collection_name)
            .await?
            .into_iter()
            .map(|(partition, items, bytes)| {
                (
                    partition, items, // events_produced
                    items, // events_consumed (simplified)
                    bytes, // bytes_produced
                    bytes, // bytes_consumed (simplified)
                    0,     // consumer_lag (would need offset comparison)
                )
            })
            .collect())
    }

    /// Get consumer-specific metrics for a group
    pub async fn get_consumer_metrics(
        &self,
        group_id: &str,
    ) -> Result<Vec<(String, u64, u64, u64)>, Error> {
        let active_consumers = self.get_active_consumers(group_id);
        let lag_infos = self.get_group_lag_info(group_id).await?;

        let mut result = Vec::new();

        for consumer_id in active_consumers {
            // Calculate metrics for this consumer
            let consumer_lag: u64 = lag_infos.iter().map(|(_, _, _, _, lag)| lag).sum();

            // For events/bytes consumed, we're using lag as a proxy measure
            // In a real system, you'd track these metrics separately
            let events_consumed = consumer_lag.saturating_sub(consumer_lag); // Simplified: 0
            let bytes_consumed = consumer_lag.saturating_sub(consumer_lag); // Simplified: 0

            result.push((consumer_id, events_consumed, bytes_consumed, consumer_lag));
        }

        Ok(result)
    }

    /// Get partition information for a collection
    pub async fn get_partitions(
        &self,
        collection_name: &str,
    ) -> Result<Vec<(u32, u64, u64)>, Error> {
        // Per partition, from the collection's event stream (record keys carry no partition)
        self.partition_totals(collection_name).await
    }

    /// Get detailed partition information
    pub async fn get_partition_details(
        &self,
        collection_name: &str,
        partition: u32,
    ) -> Result<Option<(u64, u64, u64, u64)>, Error> {
        // This partition's events (record keys carry no partition)
        let events: Vec<(u64, u64)> = self
            .collection_events(collection_name)
            .await?
            .into_iter()
            .filter(|(p, _, _)| *p == partition)
            .map(|(_, seq, bytes)| (seq, bytes))
            .collect();

        let (Some(first_offset), Some(last_offset)) = (
            events.iter().map(|(seq, _)| *seq).min(),
            events.iter().map(|(seq, _)| *seq).max(),
        ) else {
            return Ok(None);
        };
        let items = events.len() as u64;
        let bytes: u64 = events.iter().map(|(_, bytes)| bytes).sum();

        Ok(Some((items, bytes, first_offset, last_offset)))
    }

    /// Get partition assignments for consumer groups
    pub async fn get_partition_assignments(
        &self,
        group_id: Option<&str>,
    ) -> Result<Vec<(String, String, String, u32, u64, u64)>, Error> {
        let groups = match group_id {
            Some(group) => vec![group.to_string()],
            None => self.list_consumer_groups().await?,
        };

        let mut assignments = Vec::new();

        for group in groups {
            let active_consumers = self.get_active_consumers(&group);
            let lag_infos = self.get_group_lag_info(&group).await?;

            for (collection, partition, current_offset, _latest_offset, lag) in lag_infos {
                // Assign partition to first available consumer (simplified assignment)
                let assigned_consumer = active_consumers
                    .first()
                    .unwrap_or(&"no-consumer".to_string())
                    .clone();

                assignments.push((
                    group.clone(),
                    assigned_consumer,
                    collection,
                    partition,
                    current_offset,
                    lag,
                ));
            }
        }

        Ok(assignments)
    }

    /// Get replication status
    pub async fn get_replication_status(
        &self,
    ) -> Result<
        (
            String,
            String,
            Option<String>,
            Vec<String>,
            String,
            String,
            u64,
            u64,
        ),
        Error,
    > {
        // Check if replication is configured by looking for replication-related data in storage
        let repl_prefix = b"__replication:";
        let repl_entries = self.storage.scan_prefix(repl_prefix).await?;

        // Default to standalone mode if no replication configuration found
        if repl_entries.is_empty() {
            return Ok((
                "standalone-node".to_string(), // node_id
                "Standalone".to_string(),      // role
                None,                          // leader_address
                vec![],                        // followers
                "Not configured".to_string(),  // state
                "N/A".to_string(),             // last_sync
                0,                             // total_changes
                0,                             // changes_applied
            ));
        }

        // Parse replication configuration from storage
        let mut node_id = "unknown".to_string();
        let mut role = "Unknown".to_string();
        let mut leader_address: Option<String> = None;
        let mut followers = Vec::new();
        let mut state = "Unknown".to_string();
        let mut last_sync = "N/A".to_string();
        let mut total_changes = 0u64;
        let mut changes_applied = 0u64;

        for (key, value) in repl_entries {
            let key_str = String::from_utf8_lossy(&key);
            let value_str = String::from_utf8_lossy(&value);

            match key_str.strip_prefix("__replication:") {
                Some("node_id") => node_id = value_str.to_string(),
                Some("role") => role = value_str.to_string(),
                Some("leader_address") => leader_address = Some(value_str.to_string()),
                Some("state") => state = value_str.to_string(),
                Some("last_sync") => last_sync = value_str.to_string(),
                Some("total_changes") => total_changes = value_str.parse().unwrap_or(0),
                Some("changes_applied") => changes_applied = value_str.parse().unwrap_or(0),
                Some(key) if key.starts_with("follower:") => {
                    followers.push(value_str.to_string());
                }
                _ => {}
            }
        }

        Ok((
            node_id,
            role,
            leader_address,
            followers,
            state,
            last_sync,
            total_changes,
            changes_applied,
        ))
    }

    /// Get replication nodes
    pub async fn get_replication_nodes(
        &self,
    ) -> Result<Vec<(String, String, String, String, u64, String)>, Error> {
        let nodes_prefix = b"__replication_nodes:";
        let node_entries = self.storage.scan_prefix(nodes_prefix).await?;

        let mut nodes = Vec::new();
        let mut node_data: std::collections::HashMap<
            String,
            std::collections::HashMap<String, String>,
        > = std::collections::HashMap::new();

        // Parse node data from storage
        for (key, value) in node_entries {
            let key_str = String::from_utf8_lossy(&key);
            let value_str = String::from_utf8_lossy(&value);

            if let Some(remaining) = key_str.strip_prefix("__replication_nodes:") {
                let parts: Vec<&str> = remaining.split(':').collect();
                if parts.len() == 2 {
                    let node_id = parts[0];
                    let field = parts[1];

                    node_data
                        .entry(node_id.to_string())
                        .or_default()
                        .insert(field.to_string(), value_str.to_string());
                }
            }
        }

        // Convert to result format
        for (node_id, data) in node_data {
            let address = data
                .get("address")
                .unwrap_or(&"unknown".to_string())
                .clone();
            let role = data.get("role").unwrap_or(&"unknown".to_string()).clone();
            let status = data.get("status").unwrap_or(&"unknown".to_string()).clone();
            let lag_ms: u64 = data.get("lag_ms").and_then(|s| s.parse().ok()).unwrap_or(0);
            let last_seen = data
                .get("last_seen")
                .unwrap_or(&"unknown".to_string())
                .clone();

            nodes.push((node_id, address, role, status, lag_ms, last_seen));
        }

        nodes.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(nodes)
    }

    /// Get replication lag information
    pub async fn get_replication_lag(
        &self,
    ) -> Result<Vec<(String, u64, u64, u64, u64, String)>, Error> {
        let lag_prefix = b"__replication_lag:";
        let lag_entries = self.storage.scan_prefix(lag_prefix).await?;

        let mut lag_data = Vec::new();
        let mut node_lag: std::collections::HashMap<
            String,
            std::collections::HashMap<String, String>,
        > = std::collections::HashMap::new();

        // Parse lag data from storage
        for (key, value) in lag_entries {
            let key_str = String::from_utf8_lossy(&key);
            let value_str = String::from_utf8_lossy(&value);

            if let Some(remaining) = key_str.strip_prefix("__replication_lag:") {
                let parts: Vec<&str> = remaining.split(':').collect();
                if parts.len() == 2 {
                    let node_id = parts[0];
                    let field = parts[1];

                    node_lag
                        .entry(node_id.to_string())
                        .or_default()
                        .insert(field.to_string(), value_str.to_string());
                }
            }
        }

        // Convert to result format
        for (follower_node, data) in node_lag {
            let leader_offset: u64 = data
                .get("leader_offset")
                .and_then(|s| s.parse().ok())
                .unwrap_or(0);
            let follower_offset: u64 = data
                .get("follower_offset")
                .and_then(|s| s.parse().ok())
                .unwrap_or(0);
            let lag_records = leader_offset.saturating_sub(follower_offset);
            let lag_ms: u64 = data.get("lag_ms").and_then(|s| s.parse().ok()).unwrap_or(0);
            let status = data.get("status").unwrap_or(&"unknown".to_string()).clone();

            lag_data.push((
                follower_node,
                leader_offset,
                follower_offset,
                lag_records,
                lag_ms,
                status,
            ));
        }

        lag_data.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(lag_data)
    }

    /// Initialize replication configuration
    pub async fn initialize_replication(&self, node_id: &str, role: &str) -> Result<(), Error> {
        let repl_data = vec![
            (format!("__replication:node_id"), node_id.to_string()),
            (format!("__replication:role"), role.to_string()),
            (format!("__replication:state"), "Configured".to_string()),
            (
                format!("__replication:last_sync"),
                time::OffsetDateTime::now_utc()
                    .format(&time::format_description::well_known::Rfc3339)
                    .expect("current UTC time is RFC 3339"),
            ),
            (format!("__replication:total_changes"), "0".to_string()),
            (format!("__replication:changes_applied"), "0".to_string()),
        ];

        // Store replication configuration in storage
        for (key, value) in repl_data {
            self.storage.put(key.as_bytes(), value.as_bytes()).await?;
        }

        Ok(())
    }

    /// Create a collection (admin op)
    /// In a distributed setup, this should propagate via Raft.
    /// Create a collection (admin op)
    /// In a distributed setup, this propagates via Raft to Partition 0 (Metadata Partition).
    pub async fn create_collection(
        &self,
        name: &str,
        num_partitions: u32,
        replication_factor: u32,
    ) -> Result<(), Error> {
        if let Some(pm) = &self.partition_manager {
            // Distributed mode: Propose to Partition 0 (Metadata Partition)
            // Convention: Partition 0 stores cluster metadata including collections
            use crate::raft::command::Command;

            // Get Raft node for Partition 0
            let partition_id = 0;
            let raft = pm.get_partition(partition_id).ok_or_else(|| {
                Error::Storage(prkdb_types::error::StorageError::Internal(
                    "Metadata partition (0) not found".to_string(),
                ))
            })?;

            let cmd = Command::CreateCollection {
                name: name.to_string(),
                num_partitions,
                replication_factor,
            };

            // Propose and wait for commit
            let handle = raft
                .propose(cmd.serialize())
                .await
                .map_err(raft_error_to_error)?;

            handle.wait_commit().await.map_err(raft_error_to_error)?;
        } else {
            // Local/Single-node mode: Write directly to storage with metadata key
            // This ensures behavior is consistent with Raft state machine application
            let metadata_key = format!("meta:col:{}", name).into_bytes();

            // Store configuration as JSON
            let metadata = serde_json::json!({
                "num_partitions": num_partitions,
                "replication_factor": replication_factor,
                "created_at": time::OffsetDateTime::now_utc().format(&time::format_description::well_known::Rfc3339).expect("current UTC time is RFC 3339")
            });

            let metadata_value = metadata.to_string().into_bytes();
            self.storage.put(&metadata_key, &metadata_value).await?;
        }

        Ok(())
    }

    /// List all collections
    pub async fn list_collections(&self) -> Result<Vec<String>, Error> {
        let mut collections = Vec::new();

        if let Some(pm) = &self.partition_manager {
            // Distributed mode: Read from Partition 0 (Metadata Partition)
            let partition_id = 0;
            if let Some(storage) = pm.get_partition_storage(partition_id) {
                // Scan keys starting with "meta:col:"
                let prefix = b"meta:col:";
                // scan_prefix is async, so await it!
                let keys = storage.scan_prefix(prefix).await.map_err(Error::Storage)?;

                for (key, _) in keys {
                    if let Ok(key_str) = String::from_utf8(key) {
                        if let Some(name) = key_str.strip_prefix("meta:col:") {
                            collections.push(name.to_string());
                        }
                    }
                }
            } else {
                return Err(Error::Storage(prkdb_types::error::StorageError::Internal(
                    "Metadata partition (0) storage not found".to_string(),
                )));
            }
        } else {
            // Local mode: Scan local storage
            let prefix = b"meta:col:";
            let keys = self
                .storage
                .scan_prefix(prefix)
                .await
                .map_err(Error::Storage)?;
            for (key, _) in keys {
                if let Ok(key_str) = String::from_utf8(key) {
                    if let Some(name) = key_str.strip_prefix("meta:col:") {
                        collections.push(name.to_string());
                    }
                }
            }
        }

        Ok(collections)
    }

    /// Drop a collection (admin op)
    pub async fn drop_collection(&self, name: &str) -> Result<(), Error> {
        if let Some(pm) = &self.partition_manager {
            // Distributed mode: Propose to Partition 0
            use crate::raft::command::Command;

            let partition_id = 0;
            let raft = pm.get_partition(partition_id).ok_or_else(|| {
                Error::Storage(prkdb_types::error::StorageError::Internal(
                    "Metadata partition (0) not found".to_string(),
                ))
            })?;

            let cmd = Command::DropCollection {
                name: name.to_string(),
            };

            let handle = raft
                .propose(cmd.serialize())
                .await
                .map_err(raft_error_to_error)?;

            handle.wait_commit().await.map_err(raft_error_to_error)?;
        } else {
            // Local mode
            let metadata_key = format!("meta:col:{}", name).into_bytes();
            self.storage.delete(&metadata_key).await?;
        }
        Ok(())
    }

    // ─────────────────────────────────────────────────────────────────────────────
    // Remote Admin Operations (Phase 14)
    // ─────────────────────────────────────────────────────────────────────────────

    /// Reset consumer group offsets to a specific position
    ///
    /// # Arguments
    /// * `group_id` - Consumer group to reset
    /// * `collection_filter` - Optional collection name (None = all collections)
    /// * `target_offset` - Target offset (None = latest, Some(0) = earliest)
    ///
    /// Returns the number of partitions that were reset.
    pub async fn reset_consumer_offset(
        &self,
        group_id: &str,
        collection_filter: Option<&str>,
        target_offset: Option<u64>,
    ) -> Result<u32, Error> {
        tracing::info!(
            "Resetting consumer group '{}' offsets (collection={:?}, target={:?})",
            group_id,
            collection_filter,
            target_offset
        );

        let offset_store = crate::consumer::StorageOffsetStore::new(self.storage.clone());
        let group_offsets = offset_store.get_group_offsets(group_id).await?;

        let mut partitions_reset = 0u32;

        for entry in group_offsets.iter() {
            let key = entry.key();
            let key_parts: Vec<&str> = key.split(':').collect();

            if key_parts.len() < 2 {
                continue;
            }

            let collection = key_parts[0];
            let partition: u32 = match key_parts[1].parse() {
                Ok(p) => p,
                Err(_) => continue,
            };

            // Apply collection filter
            if let Some(filter) = collection_filter {
                if collection != filter {
                    continue;
                }
            }

            // Determine target offset
            let new_offset = match target_offset {
                Some(o) => o,
                None => {
                    // Latest: get current end of log
                    self.get_collection_latest_offset(collection, partition)
                        .await
                        .unwrap_or(0)
                }
            };

            // Update offset in storage
            let offset_key = format!("offset:{}:{}:{}", group_id, collection, partition);
            let offset_bytes = new_offset.to_le_bytes().to_vec();
            self.storage
                .put(offset_key.as_bytes(), &offset_bytes)
                .await?;

            partitions_reset += 1;
        }

        tracing::info!(
            "Reset {} partitions for consumer group '{}'",
            partitions_reset,
            group_id
        );

        Ok(partitions_reset)
    }

    /// Start replication to a target follower address
    ///
    /// Phase 17: Registry-based implementation
    /// - Validates target address format
    /// - Adds to replication_targets registry
    /// - Returns generated node_id
    pub async fn start_replication(&self, target_address: &str) -> Result<String, Error> {
        tracing::info!("Start replication requested for target: {}", target_address);

        // Validate address format
        if target_address.is_empty() {
            return Err(Error::Storage(prkdb_types::error::StorageError::Internal(
                "Empty target address".to_string(),
            )));
        }

        // Generate node ID from address hash
        let node_id = format!("node-{:x}", seahash::hash(target_address.as_bytes()));

        // Add to registry
        let target = ReplicationTarget {
            address: target_address.to_string(),
            node_id: node_id.clone(),
            active: true,
            started_at: std::time::Instant::now(),
            last_sync: None,
        };

        {
            let mut registry = self.replication_targets.write().map_err(|e| {
                Error::Storage(prkdb_types::error::StorageError::Internal(format!(
                    "Lock error: {}",
                    e
                )))
            })?;
            registry.insert(target_address.to_string(), target);
        }

        tracing::info!(
            "Replication target registered: {} -> {}",
            target_address,
            node_id
        );

        Ok(node_id)
    }

    /// Stop replication to a target follower address
    ///
    /// Phase 17: Registry-based implementation
    /// - Marks target as inactive in registry
    pub async fn stop_replication(&self, target_address: &str) -> Result<(), Error> {
        tracing::info!("Stop replication requested for target: {}", target_address);

        {
            let mut registry = self.replication_targets.write().map_err(|e| {
                Error::Storage(prkdb_types::error::StorageError::Internal(format!(
                    "Lock error: {}",
                    e
                )))
            })?;

            if let Some(target) = registry.get_mut(target_address) {
                target.active = false;
                tracing::info!("Replication stopped for target: {}", target_address);
            } else {
                tracing::warn!("Replication target not found: {}", target_address);
            }
        }

        Ok(())
    }

    /// Get status of all replication targets
    ///
    /// Phase 17: Returns list of active and inactive targets
    pub fn get_replication_targets(&self) -> Vec<ReplicationTarget> {
        match self.replication_targets.read() {
            Ok(registry) => registry.values().cloned().collect(),
            Err(_) => Vec::new(),
        }
    }
}

#[cfg(test)]
#[tokio::test]
async fn standalone_follower_read_returns_the_stored_value() {
    let db = PrkDb::builder()
        .with_storage(crate::InMemoryAdapter::new())
        .build()
        .unwrap();
    assert_eq!(db.get_follower_read(b"k").await.unwrap(), None);
    db.put(b"k", b"committed").await.unwrap();
    assert_eq!(
        db.get_follower_read(b"k").await.unwrap().as_deref(),
        Some(b"committed".as_slice())
    );
}

#[cfg(test)]
mod replication_time_tests {
    use super::*;

    #[tokio::test]
    async fn initializing_replication_persists_configuration_and_a_utc_timestamp() {
        let db = PrkDb::builder()
            .with_storage(crate::InMemoryAdapter::new())
            .build()
            .unwrap();
        let before = time::OffsetDateTime::now_utc();
        db.initialize_replication("clock-node", "leader")
            .await
            .unwrap();
        let after = time::OffsetDateTime::now_utc();
        for (key, expected) in [
            ("node_id", "clock-node"),
            ("role", "leader"),
            ("state", "Configured"),
            ("total_changes", "0"),
            ("changes_applied", "0"),
        ] {
            let stored = db
                .storage
                .get(format!("__replication:{key}").as_bytes())
                .await
                .unwrap();
            assert_eq!(stored, Some(expected.as_bytes().to_vec()), "{key}");
        }
        let stored = db
            .storage
            .get(b"__replication:last_sync")
            .await
            .unwrap()
            .unwrap();
        let timestamp = time::OffsetDateTime::parse(
            std::str::from_utf8(&stored).unwrap(),
            &time::format_description::well_known::Rfc3339,
        )
        .unwrap();
        assert_eq!(timestamp.offset(), time::UtcOffset::UTC);
        assert!((before..=after).contains(&timestamp));
    }
}

#[cfg(test)]
mod partition_report_tests {
    use super::*;

    #[tokio::test]
    async fn partition_reports_count_only_matching_outbox_events() {
        let db = PrkDb::builder()
            .with_storage(crate::InMemoryAdapter::new())
            .build()
            .unwrap();
        for id in ["jobs:7:42", "jobs:7:15", "other:7:31", "jobs:7:invalid"] {
            db.storage.outbox_save(id, b"abc").await.unwrap();
        }
        let bytes = 2 * ("jobs:7:42".len() as u64 + 3);
        assert_eq!(
            db.get_partitions("jobs").await.unwrap(),
            vec![(7, 2, bytes)]
        );
        assert_eq!(
            db.get_partition_metrics("jobs").await.unwrap(),
            vec![(7, 2, 2, bytes, bytes, 0)]
        );
        assert_eq!(
            db.get_partition_details("jobs", 7).await.unwrap(),
            Some((2, bytes, 15, 42))
        );
        assert_eq!(db.get_partition_details("jobs", 8).await.unwrap(), None);
    }
}
