use crate::compute::ComputeHandler;
use crate::consumer::{ConsumerGroupCoordinator, StorageOffsetStore};
use crate::db::{ComputeHandlerMap, EventBusMap, PrkDb};
use crate::error::DbError;
use crate::partitioning::AssignmentStrategy;
use dashmap::DashMap;
use prkdb_orm::dialect::{DefaultDialect, SqlDialect};
use prkdb_orm::schema::Table;
use prkdb_types::collection::{ChangeEvent, Collection};
use prkdb_types::storage::StorageAdapter;
use std::any::TypeId;
use std::marker::PhantomData;
use std::sync::Arc;
use tokio::runtime::{Handle, Runtime};
use tokio::sync::broadcast;

/// Performance optimization level for storage
#[derive(Debug, Clone, Copy)]
pub enum OptimizationLevel {
    /// Balanced performance
    ///
    /// Throughput figures for the presets are **unverified** — no benchmark separates
    /// them. See `docs/benchmarks/methodology.md`.
    Balanced,
    /// Maximum throughput (figure unverified; see `docs/benchmarks/methodology.md`)
    Throughput,
    /// Highest-throughput preset
    ///
    /// The throughput this used to claim was unverified — no benchmark in the repository
    /// produces it. See `docs/benchmarks/methodology.md`.
    Legendary,
}

/// Non-generic builder — we accept any adapter implementing the async `StorageAdapter` port.
pub struct Builder {
    storage: Option<Arc<dyn StorageAdapter>>,
    event_bus: EventBusMap,
    compute_handlers: ComputeHandlerMap,
    collection_registry: crate::db::CollectionRegistry,
    namespace: Option<Vec<u8>>,
    data_dir: Option<std::path::PathBuf>,
    optimized_storage_level: Option<OptimizationLevel>,
    sync_mode: prkdb_core::wal::SyncMode,
    event_capacity: usize,
    schema_dialect: SqlDialect,
    schema_migrations: Vec<String>,
    _marker: PhantomData<()>,
}

impl Default for Builder {
    fn default() -> Self {
        Self {
            storage: None,
            event_bus: Default::default(),
            compute_handlers: Default::default(),
            collection_registry: Default::default(),
            namespace: None,
            data_dir: None,
            optimized_storage_level: None,
            // Durable is the default everywhere (spec §6.2); `with_sync_mode` opts out.
            sync_mode: prkdb_core::wal::SyncMode::Durable,
            event_capacity: 16,
            schema_dialect: DefaultDialect::current(),
            schema_migrations: Vec::new(),
            _marker: PhantomData,
        }
    }
}

impl Builder {
    pub fn new() -> Self {
        Self::default()
    }

    /// Accept any concrete adapter that implements the StorageAdapter trait.
    pub fn with_storage<T>(mut self, storage: T) -> Self
    where
        T: StorageAdapter + 'static,
    {
        self.storage = Some(Arc::new(storage));
        self
    }

    pub fn register_collection<C: Collection>(mut self) -> Self {
        self.add_collection::<C>();
        self
    }

    /// Register a collection that also provides ORM schema metadata. This will schedule a migration
    /// using the configured SQL dialect when the builder is constructed.
    pub fn register_table_collection<C>(mut self) -> Self
    where
        C: Collection + Table,
    {
        self.add_collection::<C>();
        let ddl = C::create_table_sql(self.schema_dialect);
        self.schema_migrations.push(ddl);
        self
    }

    /// Namespace every collection record key (KEY-01) with `ns`, at most
    /// [`MAX_NAMESPACE_LEN`](crate::keys::MAX_NAMESPACE_LEN) bytes (checked by `build`).
    pub fn with_namespace(mut self, ns: impl AsRef<[u8]>) -> Self {
        self.namespace = Some(ns.as_ref().to_vec());
        self
    }

    pub fn with_data_dir(mut self, path: impl AsRef<std::path::Path>) -> Self {
        self.storage = None;
        self.data_dir = Some(path.as_ref().to_path_buf());
        self.optimized_storage_level = Some(OptimizationLevel::Legendary);
        self
    }

    /// When a write is acknowledged, for the WAL a `with_data_dir` or
    /// `with_optimized_storage` database builds. Default [`SyncMode::Durable`]; `Fast`
    /// acknowledges once the write reaches the OS, and a power cut can lose any write
    /// acknowledged since the last completed sync. Syncs start about every
    /// `sync_interval_ms`, but that is a target, not a bound: see [`SyncMode::Fast`].
    ///
    /// [`SyncMode::Durable`]: prkdb_core::wal::SyncMode::Durable
    /// [`SyncMode::Fast`]: prkdb_core::wal::SyncMode::Fast
    pub fn with_sync_mode(mut self, mode: prkdb_core::wal::SyncMode) -> Self {
        self.sync_mode = mode;
        self
    }

    pub fn with_event_capacity(mut self, capacity: usize) -> Self {
        self.event_capacity = capacity;
        self
    }

    pub fn with_schema_dialect(mut self, dialect: SqlDialect) -> Self {
        self.schema_dialect = dialect;
        self
    }

    pub fn with_compute_handler<C, H>(self, handler: H) -> Self
    where
        C: Collection,
        H: ComputeHandler<C, PrkDb> + 'static,
    {
        let arc_handler: Arc<dyn ComputeHandler<C, PrkDb>> = Arc::new(handler);
        self.compute_handlers
            .entry(TypeId::of::<C>())
            .or_default()
            .push(Box::new(arc_handler));
        self
    }

    /// Use optimized storage with configurable performance level
    ///
    /// Most users should just use `.with_data_dir()` which gives legendary performance.
    /// Only use this if you want to customize the optimization level.
    ///
    /// # Optimization Levels
    /// - `Balanced`: lower memory usage
    /// - `Throughput`: tuned for write-heavy workloads
    /// - `Legendary`: maximum throughput
    ///
    /// Throughput figures are deliberately absent: the numbers previously given here were
    /// unverified, with no benchmark behind them. See `docs/benchmarks/methodology.md`.
    pub fn with_optimized_storage(
        mut self,
        data_dir: impl AsRef<std::path::Path>,
        level: OptimizationLevel,
    ) -> Self {
        self.storage = None;
        self.data_dir = Some(data_dir.as_ref().to_path_buf());
        self.optimized_storage_level = Some(level);
        self
    }

    pub async fn build_async(self) -> Result<PrkDb, DbError> {
        self.build_internal().await
    }

    pub fn build(self) -> Result<PrkDb, DbError> {
        let Builder {
            storage,
            event_bus,
            compute_handlers,
            collection_registry,
            namespace,
            schema_migrations,
            data_dir,
            optimized_storage_level,
            sync_mode,
            ..
        } = self;

        let has_migrations = !schema_migrations.is_empty();
        let ddls = schema_migrations;

        let storage = Self::build_storage(storage, data_dir, optimized_storage_level, sync_mode)?;

        let db = Self::finish(
            storage,
            event_bus,
            compute_handlers,
            namespace,
            collection_registry,
        )?;

        if has_migrations {
            // Avoid blocking inside an existing runtime.
            if Handle::try_current().is_ok() {
                return Err(DbError::Internal(anyhow::anyhow!(
                    "Schema migrations require async context; use build_async() when registering table collections"
                )));
            }
            let rt = Runtime::new()
                .map_err(|e| DbError::Internal(anyhow::anyhow!("Runtime init failed: {}", e)))?;
            rt.block_on(Self::run_migrations(&db, ddls))?;
        }

        Ok(db)
    }

    async fn build_internal(self) -> Result<PrkDb, DbError> {
        let Builder {
            storage,
            event_bus,
            compute_handlers,
            collection_registry,
            namespace,
            schema_migrations,
            data_dir,
            optimized_storage_level,
            sync_mode,
            ..
        } = self;

        let storage = Self::build_storage(storage, data_dir, optimized_storage_level, sync_mode)?;

        let ddls = schema_migrations;
        let db = Self::finish(
            storage,
            event_bus,
            compute_handlers,
            namespace,
            collection_registry,
        )?;
        Self::run_migrations(&db, ddls).await?;
        Ok(db)
    }

    fn finish(
        storage: Arc<dyn StorageAdapter>,
        event_bus: EventBusMap,
        compute_handlers: ComputeHandlerMap,
        namespace: Option<Vec<u8>>,
        collection_registry: crate::db::CollectionRegistry,
    ) -> Result<PrkDb, DbError> {
        // The key codec carries the namespace behind a one-byte length (KEY-01): refuse a
        // longer one here rather than on every first write.
        if let Some(ns) = &namespace {
            if ns.len() > crate::keys::MAX_NAMESPACE_LEN {
                return Err(DbError::Storage(
                    prkdb_types::error::StorageError::Validation(format!(
                        "namespace of {} bytes exceeds the {}-byte limit",
                        ns.len(),
                        crate::keys::MAX_NAMESPACE_LEN
                    )),
                ));
            }
        }

        // Create consumer group coordinator with storage-based offset store
        let offset_store = Arc::new(StorageOffsetStore::new(storage.clone()));
        let consumer_coordinator = Arc::new(ConsumerGroupCoordinator::new(
            offset_store,
            AssignmentStrategy::RoundRobin,
        ));

        let catalog = Arc::new(crate::catalog::Catalog::new(
            storage.clone(),
            namespace.clone().unwrap_or_default(),
        ));

        Ok(PrkDb {
            catalog,
            storage,
            event_bus: Arc::new(event_bus),
            compute_handlers: Arc::new(compute_handlers),
            namespace,
            metrics: crate::metrics::DbMetrics::default(),
            consumer_coordinator,
            partitioning_registry: Arc::new(DashMap::new()),
            collection_registry: Arc::new(collection_registry),
            partition_manager: None,
            replication_targets: Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
        })
    }

    fn build_storage(
        storage: Option<Arc<dyn StorageAdapter>>,
        data_dir: Option<std::path::PathBuf>,
        optimized_storage_level: Option<OptimizationLevel>,
        sync_mode: prkdb_core::wal::SyncMode,
    ) -> Result<Arc<dyn StorageAdapter>, DbError> {
        if let Some(storage) = storage {
            return Ok(storage);
        }

        if let Some(path) = data_dir {
            if let Some(level) = optimized_storage_level {
                let adapter = crate::storage::CollectionPartitionedAdapter::new(
                    Self::optimized_wal_config(path, level, sync_mode),
                )?;
                return Ok(Arc::new(adapter) as Arc<dyn StorageAdapter>);
            }

            let adapter =
                crate::storage::WalStorageAdapter::new(Self::default_wal_config(path, sync_mode))?;
            return Ok(Arc::new(adapter) as Arc<dyn StorageAdapter>);
        }

        Ok(Arc::new(crate::storage::InMemoryAdapter::new()) as Arc<dyn StorageAdapter>)
    }

    fn default_wal_config(
        path: std::path::PathBuf,
        sync_mode: prkdb_core::wal::SyncMode,
    ) -> prkdb_core::wal::WalConfig {
        prkdb_core::wal::WalConfig {
            log_dir: path,
            segment_bytes: 64 * 1024 * 1024,
            index_interval_bytes: 4096,
            retention_ms: None,
            compaction: prkdb_core::wal::CompactionPolicy::None,
            compression: prkdb_core::wal::CompressionConfig::default(),
            batch_size: 100,
            flush_interval_ms: 10,
            workload_profile: prkdb_core::wal::adaptive::WorkloadProfile::Balanced,
            adaptive_config: prkdb_core::wal::adaptive::AdaptiveBatchConfig::default(),
            // Explicit so a later change to a preset cannot silently weaken this
            // builder path (controller decision: Durable is the default everywhere,
            // unless the caller chose otherwise with `with_sync_mode`).
            sync_mode,
            sync_interval_ms: 10,
            max_batch_bytes: 16 * 1024 * 1024,
            max_queued_bytes: 64 * 1024 * 1024,
        }
    }

    fn optimized_wal_config(
        path: std::path::PathBuf,
        level: OptimizationLevel,
        sync_mode: prkdb_core::wal::SyncMode,
    ) -> prkdb_core::wal::WalConfig {
        let (segment_bytes, batch_size) = match level {
            OptimizationLevel::Balanced => (256 * 1024 * 1024, 300),
            OptimizationLevel::Throughput | OptimizationLevel::Legendary => {
                (512 * 1024 * 1024, 500)
            }
        };

        prkdb_core::wal::WalConfig {
            log_dir: path,
            segment_bytes,
            batch_size,
            compression: prkdb_core::wal::CompressionConfig::none(),
            // Explicit so a later change to a preset cannot silently weaken this
            // builder path (controller decision: Durable is the default everywhere,
            // unless the caller chose otherwise with `with_sync_mode`).
            sync_mode,
            ..prkdb_core::wal::WalConfig::benchmark_config()
        }
    }

    fn add_collection<C: Collection>(&mut self) {
        let (sender, _) = broadcast::channel::<ChangeEvent<C>>(self.event_capacity);
        self.event_bus.insert(TypeId::of::<C>(), Box::new(sender));

        // Register the collection's persisted name: the dashboard and the admin calls look
        // collections up by it in the catalog.
        let collection_name = C::persisted_name().into_owned();
        self.collection_registry
            .insert(TypeId::of::<C>(), collection_name);
    }

    async fn run_migrations(db: &PrkDb, ddls: Vec<String>) -> Result<(), DbError> {
        for ddl in ddls {
            db.storage.migrate_table(&ddl).await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prkdb_core::wal::SyncMode;

    #[test]
    fn sync_mode_changes_preserve_the_configured_database() {
        let builder = Builder::default()
            .with_data_dir("records")
            .with_namespace(b"tenant");
        assert_eq!(builder.sync_mode, SyncMode::Durable);
        let fast = builder.with_sync_mode(SyncMode::Fast);
        assert_eq!(fast.sync_mode, SyncMode::Fast);
        let durable = fast.with_sync_mode(SyncMode::Durable);
        assert_eq!(durable.sync_mode, SyncMode::Durable);
        assert_eq!(
            durable.data_dir.as_deref(),
            Some(std::path::Path::new("records"))
        );
        assert_eq!(durable.namespace.as_deref(), Some(b"tenant".as_slice()));
        assert!(matches!(
            durable.optimized_storage_level,
            Some(OptimizationLevel::Legendary)
        ));
    }

    #[test]
    fn wal_presets_preserve_the_selected_mode_and_byte_limits() {
        let dir = std::path::PathBuf::from("records");
        for mode in [SyncMode::Durable, SyncMode::Fast] {
            let config = Builder::default_wal_config(dir.clone(), mode);
            assert_eq!(config.log_dir, dir);
            assert_eq!(config.sync_mode, mode);
            assert_eq!(config.max_batch_bytes, 16 << 20);
            assert_eq!(config.max_queued_bytes, 64 << 20);
            for level in [
                OptimizationLevel::Balanced,
                OptimizationLevel::Throughput,
                OptimizationLevel::Legendary,
            ] {
                let config = Builder::optimized_wal_config(dir.clone(), level, mode);
                assert_eq!(config.log_dir, dir);
                assert_eq!(config.sync_mode, mode);
            }
        }
    }

    #[test]
    fn builder_accepts_the_longest_encodable_namespace() {
        Builder::default()
            .with_namespace([1; crate::keys::MAX_NAMESPACE_LEN])
            .build()
            .unwrap();
    }
}
