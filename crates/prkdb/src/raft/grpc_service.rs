#![allow(
    clippy::let_underscore_must_use,
    clippy::let_underscore_future,
    reason = "not yet audited for spec §8: phase 4 Raft"
)]
use crate::db::PrkDb;
use crate::raft::rpc::prk_db_service_server::{
    PrkDbService as PrkDbServiceTrait, PrkDbServiceServer,
};
use crate::raft::rpc::{
    watch_event::EventType as WatchEventType,
    // Schema Registry types
    CheckCompatibilityRequest,
    CheckCompatibilityResponse,
    DeleteRequest,
    DeleteResponse,
    FetchSegmentRequest,
    GetRequest,
    GetResponse,
    GetSchemaRequest,
    GetSchemaResponse,
    HealthRequest,
    HealthResponse,
    ListSchemasRequest,
    ListSchemasResponse,
    PutRecordRequest,
    PutRequest,
    PutResponse,
    RawChunk,
    RegisterSchemaRequest,
    RegisterSchemaResponse,
    SchemaInfo as ProtoSchemaInfo,
    WatchEvent,
    WatchRequest,
};
use prkdb_schema::{
    CompatibilityMode, FileSchemaStorage, InMemorySchemaStorage, SchemaError, SchemaRegistry,
};
use std::collections::HashMap;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tokio::sync::broadcast;
use tokio_stream::{wrappers::BroadcastStream, StreamExt};
use tonic::{Request, Response, Status};

// Phase 19: Type alias for watch broadcast channel
pub type WatchBroadcast = broadcast::Sender<WatchEvent>;
const DEFAULT_WATCH_CHANNEL_CAPACITY: usize = 1024;

/// gRPC service implementation for client data operations
/// This is the binary protocol equivalent to Kafka's producer/consumer API
pub struct PrkDbGrpcService<S: prkdb_schema::SchemaStorage = InMemorySchemaStorage> {
    db: Arc<PrkDb>,
    admin_token: String,
    public_address: Option<String>,
    local_node_id: u64,
    advertised_node_addresses: HashMap<u64, String>,
    watch_tx: WatchBroadcast,
    watch_sequence: AtomicU64,
    /// Schema registry for cross-language SDK support
    schema_registry: Arc<SchemaRegistry<S>>,
    /// Whether `AuthzGrpcLayer` is installed in front of this service.
    ///
    /// Only then may an absent `admin_token` be treated as already-authorized — see
    /// [`validate_admin_token`](Self::validate_admin_token).
    authz_enforced: bool,
    /// The operator passed --allow-anonymous. See [`Self::with_anonymous_access`].
    allow_anonymous: bool,
}

impl PrkDbGrpcService<InMemorySchemaStorage> {
    pub fn new(db: Arc<PrkDb>, admin_token: String) -> Self {
        // Initialize schema registry with in-memory storage
        // TODO: In production, use FileSchemaStorage with a configurable path
        let storage = Arc::new(InMemorySchemaStorage::new());
        let schema_registry = Arc::new(SchemaRegistry::new(storage));
        let (watch_tx, _) = broadcast::channel(DEFAULT_WATCH_CHANNEL_CAPACITY);

        Self {
            db,
            admin_token,
            public_address: None,
            local_node_id: 1,
            advertised_node_addresses: HashMap::new(),
            watch_tx,
            watch_sequence: AtomicU64::new(0),
            schema_registry,
            authz_enforced: false,
            allow_anonymous: false,
        }
    }
}

impl PrkDbGrpcService<FileSchemaStorage> {
    /// Create a new gRPC service with file-backed schema storage.
    ///
    /// Fails if the schema directory cannot be created or the registry on disk cannot
    /// be loaded. Starting with an empty registry instead would report no schemas and
    /// let clients re-register versions over the ones that failed to load (SCH-02).
    pub async fn with_schema_storage_path(
        db: Arc<PrkDb>,
        admin_token: String,
        schema_path: PathBuf,
    ) -> Result<Self, SchemaError> {
        let mut storage = FileSchemaStorage::new(schema_path);
        storage.create_base_dir()?;
        storage.load().await?;
        let schema_registry = Arc::new(SchemaRegistry::new(Arc::new(storage)));
        let (watch_tx, _) = broadcast::channel(DEFAULT_WATCH_CHANNEL_CAPACITY);

        Ok(Self {
            db,
            admin_token,
            public_address: None,
            local_node_id: 1,
            advertised_node_addresses: HashMap::new(),
            watch_tx,
            watch_sequence: AtomicU64::new(0),
            schema_registry,
            authz_enforced: false,
            allow_anonymous: false,
        })
    }
}

impl<S: prkdb_schema::SchemaStorage> PrkDbGrpcService<S> {
    /// Declare that `AuthzGrpcLayer` guards this service.
    ///
    /// Set by the binaries when a principal store is active. Without it the service keeps
    /// its old behaviour of refusing admin RPCs when no `admin_token` is configured, so a
    /// deployment that removes authorization cannot silently open the admin surface.
    pub fn with_authz_enforced(mut self, enforced: bool) -> Self {
        self.authz_enforced = enforced;
        self
    }

    /// Declare that the operator asked to serve without authorization.
    ///
    /// # Why this is not the same as `!authz_enforced`
    ///
    /// `authz_enforced == false` has two causes that call for opposite answers:
    ///
    /// 1. `--allow-anonymous`, an explicit operator decision.
    /// 2. The layer is simply absent — a refactor dropped it, or a binary forgot to
    ///    install it.
    ///
    /// Case 2 must keep denying admin RPCs, which is what [`Self::with_authz_enforced`]
    /// protects. But applying the same denial to case 1 produces a server nobody can
    /// administer: `--allow-anonymous` leaves every collection readable and writable by
    /// anyone who can reach the port, while `ListSchemas` answers every caller with
    /// `Unauthenticated: "Server has no admin token configured and no authorization is
    /// enforced"`. Refusing to list schemas on a server that will accept arbitrary writes
    /// protects nothing; it only breaks the tooling.
    ///
    /// So the deprecated-token check passes when authorization is enforced (the layer
    /// already required `Admin`) **or** when it was explicitly waived — and still denies
    /// when it went missing by accident.
    pub fn with_anonymous_access(mut self, allowed: bool) -> Self {
        self.allow_anonymous = allowed;
        self
    }

    pub fn with_public_address(mut self, address: String) -> Self {
        self.public_address = Some(address);
        self
    }

    pub fn with_local_node_id(mut self, node_id: u64) -> Self {
        self.local_node_id = node_id;
        self
    }

    pub fn with_advertised_node_addresses(
        mut self,
        advertised_node_addresses: HashMap<u64, String>,
    ) -> Self {
        self.advertised_node_addresses = advertised_node_addresses;
        self
    }

    pub fn into_server(self) -> PrkDbServiceServer<Self> {
        PrkDbServiceServer::new(self)
    }

    fn configured_node_addresses(
        &self,
        cluster_config: Option<&crate::raft::ClusterConfig>,
    ) -> HashMap<u64, String> {
        let mut node_addresses: HashMap<u64, String> = cluster_config
            .map(|config| {
                config
                    .nodes
                    .iter()
                    .filter(|(_, address)| !address.ip().is_unspecified())
                    .map(|(node_id, address)| (*node_id, format!("http://{}", address)))
                    .collect()
            })
            .unwrap_or_default();

        node_addresses.extend(self.advertised_node_addresses.clone());

        let local_node_id = cluster_config
            .map(|config| config.local_node_id)
            .unwrap_or(self.local_node_id);
        if let Some(public_address) = &self.public_address {
            node_addresses.insert(local_node_id, public_address.clone());
        }

        node_addresses
    }

    #[allow(clippy::result_large_err)]
    fn advertised_address_for_node(
        &self,
        node_id: u64,
        node_addresses: &HashMap<u64, String>,
    ) -> Result<String, Status> {
        node_addresses.get(&node_id).cloned().ok_or_else(|| {
            Status::failed_precondition(format!(
                "No advertised client address configured for node {}",
                node_id
            ))
        })
    }
}

async fn execute_read_mode<
    T,
    E,
    StaleRead,
    StaleFuture,
    FollowerRead,
    FollowerFuture,
    LeaderRead,
    LeaderFuture,
>(
    read_mode: crate::raft::rpc::ReadMode,
    stale_read: StaleRead,
    follower_read: FollowerRead,
    leader_read: LeaderRead,
) -> Result<T, E>
where
    StaleRead: FnOnce() -> StaleFuture,
    StaleFuture: std::future::Future<Output = Result<T, E>>,
    FollowerRead: FnOnce() -> FollowerFuture,
    FollowerFuture: std::future::Future<Output = Result<T, E>>,
    LeaderRead: FnOnce() -> LeaderFuture,
    LeaderFuture: std::future::Future<Output = Result<T, E>>,
{
    match read_mode {
        crate::raft::rpc::ReadMode::Stale => stale_read().await,
        crate::raft::rpc::ReadMode::Follower => follower_read().await,
        crate::raft::rpc::ReadMode::Linearizable => leader_read().await,
    }
}

#[cfg(test)]
#[allow(clippy::items_after_test_module)]
mod tests {
    use super::*;
    use crate::raft::rpc::ReadMode;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;

    #[tokio::test]
    async fn follower_reads_do_not_fallback_to_leader_reads() {
        let leader_called = Arc::new(AtomicBool::new(false));
        let leader_called_clone = leader_called.clone();

        let result = execute_read_mode(
            ReadMode::Follower,
            || async { Ok::<Option<Vec<u8>>, &'static str>(Some(b"stale".to_vec())) },
            || async { Err::<Option<Vec<u8>>, &'static str>("follower failed") },
            move || {
                leader_called_clone.store(true, Ordering::SeqCst);
                async { Ok::<Option<Vec<u8>>, &'static str>(Some(b"leader".to_vec())) }
            },
        )
        .await;

        assert!(result.is_err());
        assert!(
            !leader_called.load(Ordering::SeqCst),
            "leader fallback should not be invoked for follower reads"
        );
    }
}

#[tonic::async_trait]
impl<S: prkdb_schema::SchemaStorage + 'static> PrkDbServiceTrait for PrkDbGrpcService<S> {
    async fn put(&self, request: Request<PutRequest>) -> Result<Response<PutResponse>, Status> {
        let req = request.into_inner();

        match self.db.put(&req.key, &req.value).await {
            Ok(_) => {
                // Determine which partition this went to
                let partition = if let Some(pm) = &self.db.partition_manager {
                    pm.get_partition_for_key(&req.key)
                } else {
                    0
                };
                self.publish_watch_event(WatchEventType::Put, &req.key, req.value);

                Ok(Response::new(PutResponse {
                    success: true,
                    partition,
                }))
            }
            Err(e) => Err(Status::internal(format!("Put failed: {}", e))),
        }
    }

    async fn put_record(
        &self,
        request: Request<PutRecordRequest>,
    ) -> Result<Response<PutResponse>, Status> {
        let req = request.into_inner();
        // A bad collection name or a collection whose owner cannot read JSON is the
        // caller's mistake, not the server's.
        let status = |e: prkdb_types::error::Error| match e {
            prkdb_types::error::Error::Storage(prkdb_types::error::StorageError::Validation(
                message,
            )) => Status::invalid_argument(message),
            other => Status::internal(format!("PutRecord failed: {other}")),
        };
        self.db
            .put_collection_record(&req.collection, &req.id, &req.value)
            .await
            .map_err(status)?;
        let key = self
            .db
            .collection_record_key(&req.collection, &req.id, false)
            .await
            .map_err(status)?
            .unwrap_or_default();
        let partition = match &self.db.partition_manager {
            Some(pm) => pm.get_partition_for_key(&key),
            None => 0,
        };
        self.publish_watch_event(WatchEventType::Put, &key, req.value);
        Ok(Response::new(PutResponse {
            success: true,
            partition,
        }))
    }

    async fn get(&self, request: Request<GetRequest>) -> Result<Response<GetResponse>, Status> {
        let req = request.into_inner();

        let read_mode = req.read_mode();

        let result = execute_read_mode(
            read_mode,
            || self.db.get_local(&req.key),
            || self.db.get_follower_read(&req.key),
            || self.db.get(&req.key),
        )
        .await;

        match result {
            Ok(Some(value)) => Ok(Response::new(GetResponse {
                success: true,
                value,
                found: true,
            })),
            Ok(None) => Ok(Response::new(GetResponse {
                success: true,
                value: vec![],
                found: false,
            })),
            Err(e) => Err(Status::internal(format!("Get failed: {}", e))),
        }
    }

    async fn delete(
        &self,
        request: Request<DeleteRequest>,
    ) -> Result<Response<DeleteResponse>, Status> {
        let key = &request.into_inner().key;

        self.db
            .delete(key)
            .await
            .map_err(|e| Status::internal(format!("Delete failed: {}", e)))?;
        self.publish_watch_event(WatchEventType::Delete, key, Vec::new());

        Ok(Response::new(DeleteResponse { success: true }))
    }

    async fn health(
        &self,
        _request: Request<HealthRequest>,
    ) -> Result<Response<HealthResponse>, Status> {
        let (num_partitions, leaders_ready) = if let Some(pm) = &self.db.partition_manager {
            let num = pm.num_partitions as u32;
            // For now, assume all are ready
            (num, num)
        } else {
            (1, 1)
        };

        Ok(Response::new(HealthResponse {
            healthy: true,
            num_partitions,
            leaders_ready,
        }))
    }

    async fn metadata(
        &self,
        _request: Request<crate::raft::rpc::MetadataRequest>,
    ) -> Result<Response<crate::raft::rpc::MetadataResponse>, Status> {
        tracing::info!("Received Metadata request");
        use crate::raft::rpc::{NodeInfo, PartitionInfo};

        // Pre-allocate with reasonable default for typical partition counts
        let mut partitions = Vec::with_capacity(16);
        let mut nodes = Vec::with_capacity(16);
        let mut seen_nodes = std::collections::HashSet::new();

        if let Some(pm) = &self.db.partition_manager {
            let topology = pm.get_topology().await;
            let cluster_config = pm.get_cluster_config().await;
            let node_addresses = self.configured_node_addresses(cluster_config.as_ref());

            for (partition_id, leader_id, replicas) in topology {
                partitions.push(PartitionInfo {
                    partition_id,
                    leader_id: leader_id.unwrap_or(0), // 0 means no leader
                    replicas: replicas.clone(),
                });

                // Collect unique nodes
                for node_id in replicas {
                    if seen_nodes.insert(node_id) {
                        let address = self.advertised_address_for_node(node_id, &node_addresses)?;

                        nodes.push(NodeInfo { node_id, address });
                    }
                }
            }
        } else {
            let address = self.advertised_address_for_node(
                self.local_node_id,
                &self.configured_node_addresses(None),
            )?;

            nodes.push(NodeInfo {
                node_id: self.local_node_id,
                address,
            });
            // We can also return a default partition 0 that this node leads
            partitions.push(PartitionInfo {
                partition_id: 0,
                leader_id: self.local_node_id,
                replicas: vec![self.local_node_id],
            });
        }

        Ok(Response::new(crate::raft::rpc::MetadataResponse {
            nodes,
            partitions,
        }))
    }

    async fn batch_put(
        &self,
        request: Request<crate::raft::rpc::BatchPutRequest>,
    ) -> Result<Response<crate::raft::rpc::BatchPutResponse>, Status> {
        let req = request.into_inner();

        let mut successful_count = 0;
        let mut failed_count = 0;
        // Optimization: Pre-size for batch count
        let mut errors = Vec::with_capacity(req.pairs.len());

        // Sequential processing is fastest - Raft serializes anyway
        for pair in req.pairs {
            match self.db.put(&pair.key, &pair.value).await {
                Ok(_) => {
                    successful_count += 1;
                    self.publish_watch_event(WatchEventType::Put, &pair.key, pair.value);
                }
                Err(e) => {
                    failed_count += 1;
                    errors.push(format!("Put failed: {}", e));
                }
            }
        }

        Ok(Response::new(crate::raft::rpc::BatchPutResponse {
            successful_count,
            failed_count,
            errors,
        }))
    }
    async fn create_collection(
        &self,
        request: Request<crate::raft::rpc::CreateCollectionRequest>,
    ) -> Result<Response<crate::raft::rpc::CreateCollectionResponse>, Status> {
        let req = request.into_inner();

        // Security check
        self.validate_admin_token(&req.admin_token)?;

        tracing::info!("Admin: CreateCollection '{}'", req.name);

        // Delegate to PrkDb, which handles distributed proposal (via Raft to Partition 0)
        // or local execution depending on configuration.

        let result = self
            .db
            .create_collection(&req.name, req.num_partitions, req.replication_factor)
            .await;

        match result {
            Ok(_) => Ok(Response::new(crate::raft::rpc::CreateCollectionResponse {
                success: true,
                error: "".to_string(),
            })),
            Err(e) => Ok(Response::new(crate::raft::rpc::CreateCollectionResponse {
                success: false,
                error: e.to_string(),
            })),
        }
    }

    async fn list_collections(
        &self,
        request: Request<crate::raft::rpc::ListCollectionsRequest>,
    ) -> Result<Response<crate::raft::rpc::ListCollectionsResponse>, Status> {
        let req = request.into_inner();
        self.validate_admin_token(&req.admin_token)?;

        let collections = self
            .db
            .list_collections()
            .await
            .map_err(|e| Status::internal(e.to_string()))?;

        Ok(Response::new(crate::raft::rpc::ListCollectionsResponse {
            success: true,
            collections,
            error: "".to_string(),
        }))
    }

    async fn drop_collection(
        &self,
        request: Request<crate::raft::rpc::DropCollectionRequest>,
    ) -> Result<Response<crate::raft::rpc::DropCollectionResponse>, Status> {
        let req = request.into_inner();
        self.validate_admin_token(&req.admin_token)?;

        tracing::info!("Admin: DropCollection '{}'", req.name);

        match self.db.drop_collection(&req.name).await {
            Ok(_) => Ok(Response::new(crate::raft::rpc::DropCollectionResponse {
                success: true,
                error: "".to_string(),
            })),
            Err(e) => Ok(Response::new(crate::raft::rpc::DropCollectionResponse {
                success: false,
                error: e.to_string(),
            })),
        }
    }

    async fn list_consumer_groups(
        &self,
        request: Request<crate::raft::rpc::ListConsumerGroupsRequest>,
    ) -> Result<Response<crate::raft::rpc::ListConsumerGroupsResponse>, Status> {
        let req = request.into_inner();
        self.validate_admin_token(&req.admin_token)?;

        let group_ids = self
            .db
            .list_consumer_groups()
            .await
            .map_err(|e| Status::internal(e.to_string()))?;

        let mut groups = Vec::new();
        for group_id in group_ids {
            let active_consumers = self.db.get_active_consumers(&group_id);
            let members = active_consumers.len() as u32;
            let state = if members > 0 { "Stable" } else { "Empty" };
            let lag = self
                .db
                .get_group_lag_info(&group_id)
                .await
                .map(|infos| infos.iter().map(|(_, _, _, _, l)| l).sum())
                .unwrap_or(0);

            groups.push(crate::raft::rpc::ConsumerGroupSummary {
                group_id,
                members,
                state: state.to_string(),
                lag,
                assignment_strategy: "Range".to_string(),
            });
        }

        Ok(Response::new(
            crate::raft::rpc::ListConsumerGroupsResponse {
                success: true,
                groups,
                error: "".to_string(),
            },
        ))
    }

    async fn describe_consumer_group(
        &self,
        request: Request<crate::raft::rpc::DescribeConsumerGroupRequest>,
    ) -> Result<Response<crate::raft::rpc::DescribeConsumerGroupResponse>, Status> {
        let req = request.into_inner();
        self.validate_admin_token(&req.admin_token)?;

        let group_id = req.group_id;

        // Check if group exists
        let group_ids = self
            .db
            .list_consumer_groups()
            .await
            .map_err(|e| Status::internal(e.to_string()))?;

        if !group_ids.contains(&group_id) {
            return Ok(Response::new(
                crate::raft::rpc::DescribeConsumerGroupResponse {
                    success: false,
                    group_id: group_id.clone(),
                    state: "".to_string(),
                    members: vec![],
                    partitions: vec![],
                    total_lag: 0,
                    error: format!("Consumer group '{}' not found", group_id),
                },
            ));
        }

        let active_consumer_ids = self.db.get_active_consumers(&group_id);
        let assignment = self.db.get_consumer_group_assignment(&group_id);

        let members: Vec<crate::raft::rpc::ConsumerMemberInfo> = active_consumer_ids
            .into_iter()
            .map(|consumer_id| {
                let partitions = assignment
                    .as_ref()
                    .map(|a| a.get_partitions(&consumer_id))
                    .unwrap_or_default();
                crate::raft::rpc::ConsumerMemberInfo {
                    consumer_id,
                    host: "unknown".to_string(),
                    partitions,
                }
            })
            .collect();

        let is_empty = members.is_empty();
        let state = if is_empty { "Empty" } else { "Stable" };

        let lag_infos = self
            .db
            .get_group_lag_info(&group_id)
            .await
            .unwrap_or_default();

        let partitions: Vec<crate::raft::rpc::PartitionLagInfo> = lag_infos
            .iter()
            .map(
                |(collection, partition, current_offset, latest_offset, lag)| {
                    crate::raft::rpc::PartitionLagInfo {
                        collection: collection.clone(),
                        partition: *partition,
                        current_offset: *current_offset,
                        latest_offset: *latest_offset,
                        lag: *lag,
                    }
                },
            )
            .collect();

        let total_lag: u64 = lag_infos.iter().map(|(_, _, _, _, lag)| lag).sum();

        Ok(Response::new(
            crate::raft::rpc::DescribeConsumerGroupResponse {
                success: true,
                group_id,
                state: state.to_string(),
                members,
                partitions,
                total_lag,
                error: "".to_string(),
            },
        ))
    }

    async fn list_partitions(
        &self,
        request: Request<crate::raft::rpc::ListPartitionsRequest>,
    ) -> Result<Response<crate::raft::rpc::ListPartitionsResponse>, Status> {
        let req = request.into_inner();
        self.validate_admin_token(&req.admin_token)?;

        let collection_filter = if req.collection.is_empty() {
            None
        } else {
            Some(req.collection.as_str())
        };

        let collections = self
            .db
            .list_collections()
            .await
            .map_err(|e| Status::internal(e.to_string()))?;

        let target_collections: Vec<String> = match collection_filter {
            Some(name) => {
                if collections.contains(&name.to_string()) {
                    vec![name.to_string()]
                } else {
                    vec![]
                }
            }
            None => collections,
        };

        let mut partitions = Vec::new();
        for collection_name in target_collections {
            if let Ok(partition_data) = self.db.get_partitions(&collection_name).await {
                for (partition, items, size_bytes) in partition_data {
                    partitions.push(crate::raft::rpc::PartitionSummary {
                        collection: collection_name.clone(),
                        partition,
                        size_bytes,
                        items,
                        assigned_to: "default-consumer".to_string(),
                        status: "active".to_string(),
                    });
                }
            }
        }

        Ok(Response::new(crate::raft::rpc::ListPartitionsResponse {
            success: true,
            partitions,
            error: "".to_string(),
        }))
    }

    async fn get_partition_assignments(
        &self,
        request: Request<crate::raft::rpc::GetPartitionAssignmentsRequest>,
    ) -> Result<Response<crate::raft::rpc::GetPartitionAssignmentsResponse>, Status> {
        let req = request.into_inner();
        self.validate_admin_token(&req.admin_token)?;

        let group_filter = if req.group_id.is_empty() {
            None
        } else {
            Some(req.group_id.as_str())
        };

        let assignment_data = self
            .db
            .get_partition_assignments(group_filter)
            .await
            .map_err(|e| Status::internal(e.to_string()))?;

        let assignments: Vec<crate::raft::rpc::PartitionAssignmentSummary> = assignment_data
            .into_iter()
            .map(
                |(group_id, consumer_id, collection, partition, current_offset, lag)| {
                    crate::raft::rpc::PartitionAssignmentSummary {
                        group_id,
                        consumer_id,
                        collection,
                        partition,
                        current_offset,
                        lag,
                    }
                },
            )
            .collect();

        Ok(Response::new(
            crate::raft::rpc::GetPartitionAssignmentsResponse {
                success: true,
                assignments,
                error: "".to_string(),
            },
        ))
    }

    async fn get_replication_status(
        &self,
        request: Request<crate::raft::rpc::GetReplicationStatusRequest>,
    ) -> Result<Response<crate::raft::rpc::GetReplicationStatusResponse>, Status> {
        let req = request.into_inner();
        self.validate_admin_token(&req.admin_token)?;

        let (
            node_id,
            role,
            leader_address,
            followers,
            state,
            last_sync,
            total_changes,
            changes_applied,
        ) = self
            .db
            .get_replication_status()
            .await
            .map_err(|e| Status::internal(e.to_string()))?;

        Ok(Response::new(
            crate::raft::rpc::GetReplicationStatusResponse {
                success: true,
                node_id,
                role,
                leader_address: leader_address.unwrap_or_default(),
                followers,
                state,
                last_sync,
                total_changes,
                changes_applied,
                error: "".to_string(),
            },
        ))
    }

    async fn get_replication_nodes(
        &self,
        request: Request<crate::raft::rpc::GetReplicationNodesRequest>,
    ) -> Result<Response<crate::raft::rpc::GetReplicationNodesResponse>, Status> {
        let req = request.into_inner();
        self.validate_admin_token(&req.admin_token)?;

        let node_data = self
            .db
            .get_replication_nodes()
            .await
            .map_err(|e| Status::internal(e.to_string()))?;

        let nodes: Vec<crate::raft::rpc::ReplicationNodeInfo> = node_data
            .into_iter()
            .map(|(node_id, address, role, status, lag_ms, last_seen)| {
                crate::raft::rpc::ReplicationNodeInfo {
                    node_id,
                    address,
                    role,
                    status,
                    lag_ms,
                    last_seen,
                }
            })
            .collect();

        Ok(Response::new(
            crate::raft::rpc::GetReplicationNodesResponse {
                success: true,
                nodes,
                error: "".to_string(),
            },
        ))
    }

    async fn get_replication_lag(
        &self,
        request: Request<crate::raft::rpc::GetReplicationLagRequest>,
    ) -> Result<Response<crate::raft::rpc::GetReplicationLagResponse>, Status> {
        let req = request.into_inner();
        self.validate_admin_token(&req.admin_token)?;

        let lag_data = self
            .db
            .get_replication_lag()
            .await
            .map_err(|e| Status::internal(e.to_string()))?;

        let lags: Vec<crate::raft::rpc::ReplicationLagInfo> = lag_data
            .into_iter()
            .map(
                |(follower_node, leader_offset, follower_offset, lag_records, lag_ms, status)| {
                    crate::raft::rpc::ReplicationLagInfo {
                        follower_node,
                        leader_offset,
                        follower_offset,
                        lag_records,
                        lag_ms,
                        status,
                    }
                },
            )
            .collect();

        Ok(Response::new(crate::raft::rpc::GetReplicationLagResponse {
            success: true,
            lags,
            error: "".to_string(),
        }))
    }

    async fn reset_consumer_offset(
        &self,
        request: Request<crate::raft::rpc::ResetConsumerOffsetRequest>,
    ) -> Result<Response<crate::raft::rpc::ResetConsumerOffsetResponse>, Status> {
        let req = request.into_inner();
        self.validate_admin_token(&req.admin_token)?;

        tracing::info!(
            "Admin: ResetConsumerOffset group='{}' collection='{}'",
            req.group_id,
            req.collection
        );

        // Determine target offset
        let target_offset = match req.target {
            Some(crate::raft::rpc::reset_consumer_offset_request::Target::Offset(o)) => Some(o),
            Some(crate::raft::rpc::reset_consumer_offset_request::Target::Earliest(true)) => {
                // Get earliest offset (0 for simplicity, or query storage)
                Some(0)
            }
            Some(crate::raft::rpc::reset_consumer_offset_request::Target::Latest(true)) => {
                // Get latest offset from storage
                None // Will be resolved by PrkDb
            }
            _ => None,
        };

        let collection_filter = if req.collection.is_empty() {
            None
        } else {
            Some(req.collection.as_str())
        };

        match self
            .db
            .reset_consumer_offset(&req.group_id, collection_filter, target_offset)
            .await
        {
            Ok(partitions_reset) => Ok(Response::new(
                crate::raft::rpc::ResetConsumerOffsetResponse {
                    success: true,
                    partitions_reset,
                    error: "".to_string(),
                },
            )),
            Err(e) => Ok(Response::new(
                crate::raft::rpc::ResetConsumerOffsetResponse {
                    success: false,
                    partitions_reset: 0,
                    error: e.to_string(),
                },
            )),
        }
    }

    async fn start_replication(
        &self,
        request: Request<crate::raft::rpc::StartReplicationRequest>,
    ) -> Result<Response<crate::raft::rpc::StartReplicationResponse>, Status> {
        let req = request.into_inner();
        self.validate_admin_token(&req.admin_token)?;

        tracing::info!("Admin: StartReplication target='{}'", req.target_address);

        match self.db.start_replication(&req.target_address).await {
            Ok(node_id) => Ok(Response::new(crate::raft::rpc::StartReplicationResponse {
                success: true,
                node_id,
                error: "".to_string(),
            })),
            Err(e) => Ok(Response::new(crate::raft::rpc::StartReplicationResponse {
                success: false,
                node_id: "".to_string(),
                error: e.to_string(),
            })),
        }
    }

    async fn stop_replication(
        &self,
        request: Request<crate::raft::rpc::StopReplicationRequest>,
    ) -> Result<Response<crate::raft::rpc::StopReplicationResponse>, Status> {
        let req = request.into_inner();
        self.validate_admin_token(&req.admin_token)?;

        tracing::info!("Admin: StopReplication target='{}'", req.target_address);

        match self.db.stop_replication(&req.target_address).await {
            Ok(_) => Ok(Response::new(crate::raft::rpc::StopReplicationResponse {
                success: true,
                error: "".to_string(),
            })),
            Err(e) => Ok(Response::new(crate::raft::rpc::StopReplicationResponse {
                success: false,
                error: e.to_string(),
            })),
        }
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Phase 19: Watch/Subscribe API
    // ─────────────────────────────────────────────────────────────────────────

    type WatchStream = Pin<Box<dyn tokio_stream::Stream<Item = Result<WatchEvent, Status>> + Send>>;

    async fn watch(
        &self,
        request: Request<WatchRequest>,
    ) -> Result<Response<Self::WatchStream>, Status> {
        let req = request.into_inner();
        let prefix = req.key_prefix;

        tracing::info!("Watch: Client subscribed with prefix len={}", prefix.len());
        let rx = self.watch_tx.subscribe();

        let stream = BroadcastStream::new(rx).filter_map(move |result| {
            match result {
                Ok(event) => {
                    // Filter by prefix
                    if prefix.is_empty() || event.key.starts_with(&prefix) {
                        Some(Ok(event))
                    } else {
                        None
                    }
                }
                Err(_) => None, // Channel lagged, skip
            }
        });

        Ok(Response::new(Box::pin(stream)))
    }

    // Phase 22: Type alias for FetchSegment stream
    type FetchSegmentStream =
        Pin<Box<dyn tokio_stream::Stream<Item = Result<RawChunk, Status>> + Send>>;

    /// Fetch raw WAL segment data for zero-copy streaming
    ///
    /// This bypasses Protobuf serialization for the payload data,
    /// streaming raw WAL bytes directly to the client for high throughput.
    async fn fetch_segment(
        &self,
        request: Request<FetchSegmentRequest>,
    ) -> Result<Response<Self::FetchSegmentStream>, Status> {
        let req = request.into_inner();

        tracing::info!(
            "FetchSegment: start_offset={}, max_bytes={}, segment_id={}",
            req.start_offset,
            req.max_bytes,
            req.segment_id
        );

        // Get WAL data from the database
        // For now, we'll read from the storage adapter's scan_from method
        let start_offset = req.start_offset;
        let max_bytes = if req.max_bytes == 0 {
            u64::MAX
        } else {
            req.max_bytes
        };

        // Stream chunks of 64KB each
        const CHUNK_SIZE: usize = 64 * 1024;

        // Create an async stream that reads data
        let db = self.db.clone();
        let collection = req.collection.clone();
        let stream = async_stream::try_stream! {
            let mut current_offset = start_offset;
            let mut bytes_sent: u64 = 0;

            // Use the (collection, offset) pair as the cursor: the offset is a position in
            // the data directory's one WAL (D11), and the collection (a persisted name, in
            // this database's namespace) selects its changes. `segment_id` was logged and
            // otherwise ignored (S-09). An empty collection means every collection.
            match db.changes_in_collection(&collection, current_offset).await
            {
                Ok(changes) => {
                    let mut chunk_data: Vec<u8> = Vec::with_capacity(CHUNK_SIZE);
                    let mut chunk_start = current_offset;

                    for change in changes {
                        // Encode change as simple length-prefixed format
                        // [op: u8][key_len: u32][key][value_len: u32][value][version: u64]
                        let mut record_bytes: Vec<u8> = Vec::new();

                        match &change {
                            prkdb_types::replication::Change::Put { key, value, version } => {
                                record_bytes.push(0u8); // op = PUT
                                record_bytes.extend_from_slice(&(key.len() as u32).to_le_bytes());
                                record_bytes.extend_from_slice(key);
                                record_bytes.extend_from_slice(&(value.len() as u32).to_le_bytes());
                                record_bytes.extend_from_slice(value);
                                record_bytes.extend_from_slice(&version.to_le_bytes());
                            }
                            prkdb_types::replication::Change::Delete { key, version } => {
                                record_bytes.push(1u8); // op = DELETE
                                record_bytes.extend_from_slice(&(key.len() as u32).to_le_bytes());
                                record_bytes.extend_from_slice(key);
                                record_bytes.extend_from_slice(&0u32.to_le_bytes()); // empty value
                                record_bytes.extend_from_slice(&version.to_le_bytes());
                            }
                        }

                        // Check if we've exceeded max_bytes
                        if bytes_sent + record_bytes.len() as u64 > max_bytes {
                            // Send remaining chunk if any
                            if !chunk_data.is_empty() {
                                yield RawChunk {
                                    data: chunk_data.clone(),
                                    start_offset: chunk_start,
                                    end_offset: current_offset,
                                    has_more: false,
                                };
                            }
                            return;
                        }

                        // Add to current chunk
                        chunk_data.extend_from_slice(&record_bytes);
                        current_offset = change.version(); // Use version as offset proxy
                        bytes_sent += record_bytes.len() as u64;

                        // If chunk is full, yield it
                        if chunk_data.len() >= CHUNK_SIZE {
                            yield RawChunk {
                                data: std::mem::take(&mut chunk_data),
                                start_offset: chunk_start,
                                end_offset: current_offset,
                                has_more: true,
                            };
                            chunk_start = current_offset + 1;
                        }
                    }

                    // Yield any remaining data
                    if !chunk_data.is_empty() {
                        yield RawChunk {
                            data: chunk_data,
                            start_offset: chunk_start,
                            end_offset: current_offset,
                            has_more: false,
                        };
                    }
                }
                Err(e) => {
                    // Surface it. Logging and ending the stream produced a *successful*
                    // RPC carrying no data, so a caller replicating from this segment
                    // concluded there was nothing to replicate. Before D11, on any
                    // database opened with `--database`, that was the guaranteed outcome:
                    // `CollectionPartitionedAdapter` held one WAL per collection and
                    // refused `get_changes_since`, and the refusal was swallowed (spec
                    // S-09). It no longer refuses, but a log that cannot be read still
                    // must not look empty.
                    //
                    // An empty stream and an unreadable log must not look the same.
                    tracing::error!("FetchSegment scan error: {}", e);
                    Err(Status::internal(format!("FetchSegment scan failed: {e}")))?;
                }
            }
        };

        Ok(Response::new(Box::pin(stream)))
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Schema Registry API
    // ─────────────────────────────────────────────────────────────────────────

    /// Register a new schema version for a collection
    async fn register_schema(
        &self,
        request: Request<RegisterSchemaRequest>,
    ) -> Result<Response<RegisterSchemaResponse>, Status> {
        let req = request.into_inner();
        self.validate_admin_token(&req.admin_token)?;

        // `req.collection` is untrusted and not yet validated: log only its
        // length and a bounded prefix so an oversized/adversarial name can't
        // blow up the log line.
        let collection_prefix: String = req.collection.chars().take(64).collect();
        tracing::info!(
            "RegisterSchema: collection_len={}, collection_prefix={:?}, compatibility={:?}",
            req.collection.chars().count(),
            collection_prefix,
            req.compatibility
        );

        // Convert proto compatibility mode to internal type
        use crate::raft::rpc::CompatibilityMode as ProtoCompat;
        let compatibility = match ProtoCompat::try_from(req.compatibility) {
            Ok(ProtoCompat::CompatibilityNone) => CompatibilityMode::None,
            Ok(ProtoCompat::CompatibilityBackward) => CompatibilityMode::Backward,
            Ok(ProtoCompat::CompatibilityForward) => CompatibilityMode::Forward,
            Ok(ProtoCompat::CompatibilityFull) => CompatibilityMode::Full,
            Err(_) => CompatibilityMode::Backward, // Default
        };

        // migration_id is Option<String> from proto
        let migration_id = req.migration_id;

        match self
            .schema_registry
            .register(
                &req.collection,
                req.schema_proto,
                compatibility,
                migration_id,
            )
            .await
        {
            Ok(schema) => Ok(Response::new(RegisterSchemaResponse {
                success: true,
                schema_id: schema.schema_id,
                version: schema.version,
                is_breaking: schema.is_breaking,
                error: String::new(),
            })),
            Err(e) => Ok(Response::new(RegisterSchemaResponse {
                success: false,
                schema_id: 0,
                version: 0,
                is_breaking: false,
                error: e.to_string(),
            })),
        }
    }

    /// Get a schema for a collection
    async fn get_schema(
        &self,
        request: Request<GetSchemaRequest>,
    ) -> Result<Response<GetSchemaResponse>, Status> {
        let req = request.into_inner();

        let version = if req.version == 0 {
            None
        } else {
            Some(req.version)
        };

        tracing::debug!(
            "GetSchema: collection='{}', version={:?}",
            req.collection,
            version
        );

        use crate::raft::rpc::CompatibilityMode as ProtoCompat;
        match self.schema_registry.get(&req.collection, version).await {
            Ok(schema) => Ok(Response::new(GetSchemaResponse {
                success: true,
                schema_proto: schema.descriptor,
                version: schema.version,
                schema_id: schema.schema_id,
                compatibility: match schema.compatibility {
                    CompatibilityMode::None => ProtoCompat::CompatibilityNone as i32,
                    CompatibilityMode::Backward => ProtoCompat::CompatibilityBackward as i32,
                    CompatibilityMode::Forward => ProtoCompat::CompatibilityForward as i32,
                    CompatibilityMode::Full => ProtoCompat::CompatibilityFull as i32,
                },
                created_at: schema.created_at,
                error: String::new(),
            })),
            Err(e) => Ok(Response::new(GetSchemaResponse {
                success: false,
                schema_proto: vec![],
                version: 0,
                schema_id: 0,
                compatibility: 0,
                created_at: 0,
                error: e.to_string(),
            })),
        }
    }

    /// List all registered schemas
    async fn list_schemas(
        &self,
        request: Request<ListSchemasRequest>,
    ) -> Result<Response<ListSchemasResponse>, Status> {
        let req = request.into_inner();
        self.validate_admin_token(&req.admin_token)?;

        tracing::debug!("ListSchemas: listing all schemas");

        use crate::raft::rpc::CompatibilityMode as ProtoCompat;
        match self.schema_registry.list().await {
            Ok(schemas) => {
                let proto_schemas: Vec<ProtoSchemaInfo> = schemas
                    .into_iter()
                    .map(|s| ProtoSchemaInfo {
                        collection: s.collection,
                        schema_id: s.schema_id,
                        latest_version: s.latest_version,
                        compatibility: match s.compatibility {
                            CompatibilityMode::None => ProtoCompat::CompatibilityNone as i32,
                            CompatibilityMode::Backward => {
                                ProtoCompat::CompatibilityBackward as i32
                            }
                            CompatibilityMode::Forward => ProtoCompat::CompatibilityForward as i32,
                            CompatibilityMode::Full => ProtoCompat::CompatibilityFull as i32,
                        },
                        created_at: s.created_at,
                        updated_at: s.updated_at,
                    })
                    .collect();

                Ok(Response::new(ListSchemasResponse {
                    success: true,
                    schemas: proto_schemas,
                    error: String::new(),
                }))
            }
            Err(e) => Ok(Response::new(ListSchemasResponse {
                success: false,
                schemas: vec![],
                error: e.to_string(),
            })),
        }
    }

    /// Check if a new schema is compatible with the existing schema
    async fn check_compatibility(
        &self,
        request: Request<CheckCompatibilityRequest>,
    ) -> Result<Response<CheckCompatibilityResponse>, Status> {
        let req = request.into_inner();

        tracing::debug!(
            "CheckCompatibility: collection='{}' new_schema_size={}",
            req.collection,
            req.schema_proto.len()
        );

        match self
            .schema_registry
            .check_compatibility(&req.collection, &req.schema_proto)
            .await
        {
            Ok(result) => Ok(Response::new(CheckCompatibilityResponse {
                compatible: result.compatible,
                is_breaking: result.is_breaking,
                errors: result.errors,
                warnings: result.warnings,
            })),
            Err(e) => Ok(Response::new(CheckCompatibilityResponse {
                compatible: false,
                is_breaking: false,
                errors: vec![e.to_string()],
                warnings: vec![],
            })),
        }
    }
}

impl<S: prkdb_schema::SchemaStorage> PrkDbGrpcService<S> {
    fn publish_watch_event(&self, event_type: WatchEventType, key: &[u8], value: Vec<u8>) {
        let offset = self.watch_sequence.fetch_add(1, Ordering::Relaxed) + 1;
        let event = WatchEvent {
            event_type: event_type as i32,
            key: key.to_vec(),
            value,
            offset,
            timestamp: jiff::Timestamp::now().as_millisecond() as u64,
        };
        let _ = self.watch_tx.send(event);
    }

    #[allow(clippy::result_large_err)]
    /// Validate the deprecated `admin_token` message field.
    ///
    /// # Deprecation
    ///
    /// `admin_token` predates the authorization model. It is a single shared secret
    /// carried as a *field* on fifteen of the twenty-five RPCs — which is why the other
    /// ten were unprotected for so long (spec S-01): there was no one place to add a
    /// check, so each RPC had to remember, and ten did not.
    ///
    /// `AuthzGrpcLayer` now requires `Admin` for these RPCs before the handler runs, from
    /// the `authorization` metadata, uniformly and with no per-RPC opt-in. The field is
    /// accepted for one release so existing callers keep working.
    ///
    /// # Why an unconfigured token is no longer a blanket denial
    ///
    /// It used to deny every admin operation when the server had no `PRKDB_ADMIN_TOKEN`.
    /// With the layer installed that is wrong in a way that matters: a principal holding
    /// `Admin` has already been authorized, and refusing it for lacking a deprecated field
    /// makes the new model unusable for administration.
    ///
    /// The relaxation is gated on `authz_enforced`, set only when a principal store is
    /// active. A server with neither the layer nor a token still denies, so removing
    /// authorization cannot silently open the admin surface.
    fn validate_admin_token(&self, token: &str) -> Result<(), Status> {
        if self.admin_token.is_empty() {
            if self.authz_enforced {
                // AuthzGrpcLayer already required Admin to reach this handler.
                return Ok(());
            }
            if self.allow_anonymous {
                // Authorization was waived deliberately; see `with_anonymous_access`.
                return Ok(());
            }
            return Err(Status::unauthenticated(
                "Server has no admin token configured and no authorization is enforced",
            ));
        }

        // Constant-time: `!=` leaks the token's prefix through response timing, one byte
        // at a time. Every other credential comparison in the workspace uses `subtle`;
        // this one was missed because it predates them.
        use subtle::ConstantTimeEq;
        let matches = token.len() == self.admin_token.len()
            && bool::from(token.as_bytes().ct_eq(self.admin_token.as_bytes()));

        if !matches {
            // A caller that cleared the authorization layer holds Admin already; the
            // deprecated field being absent or wrong should not override that.
            if self.authz_enforced && token.is_empty() {
                return Ok(());
            }
            return Err(Status::unauthenticated("Invalid admin token"));
        }

        Ok(())
    }
}
