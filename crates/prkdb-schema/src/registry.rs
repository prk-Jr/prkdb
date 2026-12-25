//! Schema Registry - the main interface for schema operations.

use crate::compatibility::CompatibilityChecker;
use crate::error::{SchemaError, SchemaResult};
use crate::storage::SchemaStorage;
use crate::types::{CompatibilityMode, CompatibilityResult, Schema, SchemaInfo};
use std::sync::Arc;
use tracing::{info, warn};

/// Schema Registry for PrkDB.
///
/// Stores and validates collection schemas for cross-language SDK support.
pub struct SchemaRegistry<S: SchemaStorage> {
    storage: Arc<S>,
    /// Held across the whole read-check-allocate-put sequence in `register`, so two
    /// concurrent registrations cannot read the same latest version and allocate the
    /// same next one (SCH-02).
    register_lock: Arc<tokio::sync::Mutex<()>>,
}

impl<S: SchemaStorage> SchemaRegistry<S> {
    /// Create a new schema registry with the given storage backend.
    pub fn new(storage: Arc<S>) -> Self {
        Self {
            storage,
            register_lock: Arc::new(tokio::sync::Mutex::new(())),
        }
    }

    /// Register a new schema for a collection.
    ///
    /// If the collection already has a schema, this will create a new version
    /// after checking compatibility.
    ///
    /// The registration runs on a spawned task that owns the registration lock, so
    /// dropping this future (a cancelled request) does not release the lock while
    /// the write is still in flight: the next registration waits for it and
    /// allocates the following version.
    ///
    /// # Arguments
    /// * `collection` - Collection name
    /// * `schema_proto` - Serialized FileDescriptorProto bytes
    /// * `compatibility` - Compatibility mode to enforce
    /// * `migration_id` - Required if the change is breaking
    ///
    /// # Returns
    /// The registered schema with version info.
    pub async fn register(
        &self,
        collection: &str,
        schema_proto: Vec<u8>,
        compatibility: CompatibilityMode,
        migration_id: Option<String>,
    ) -> SchemaResult<Schema> {
        crate::names::validate_collection_name(collection)?;
        crate::names::validate_descriptor(&schema_proto)?;

        let allocation = self.register_lock.clone().lock_owned().await;
        let storage = self.storage.clone();
        let collection = collection.to_string();
        tokio::spawn(async move {
            let _allocation = allocation;
            Self::register_locked(
                &storage,
                collection,
                schema_proto,
                compatibility,
                migration_id,
            )
            .await
        })
        .await
        .map_err(|e| SchemaError::Storage(format!("schema registration task failed: {e}")))?
    }

    /// The body of [`Self::register`], run while the registration lock is held.
    async fn register_locked(
        storage: &S,
        collection: String,
        schema_proto: Vec<u8>,
        compatibility: CompatibilityMode,
        migration_id: Option<String>,
    ) -> SchemaResult<Schema> {
        let collection = collection.as_str();

        // SCH-01 continuation: on case-insensitive filesystems, "users" and
        // "Users" would map to the same `descriptors/` directory, so a new
        // (i.e. not exactly-matching) collection whose name case-folds to an
        // existing one is rejected before any write.
        if let Some(conflict) = storage.list().await?.into_iter().find(|info| {
            info.collection.eq_ignore_ascii_case(collection) && info.collection != collection
        }) {
            return Err(SchemaError::CollectionNameConflict {
                name: crate::names::truncate_for_error(collection),
                existing: crate::names::truncate_for_error(&conflict.collection),
            });
        }

        info!("Registering schema for collection '{}'", collection);

        // Check if there's an existing schema
        let existing = storage.get_latest(collection).await?;

        let (is_breaking, version) = if let Some(ref existing_schema) = existing {
            // Check compatibility with existing schema
            let compat_result = CompatibilityChecker::check(
                &existing_schema.descriptor,
                &schema_proto,
                compatibility,
            );

            if !compat_result.compatible {
                if compat_result.is_breaking && migration_id.is_none() {
                    return Err(SchemaError::BreakingChangeWithoutMigration {
                        collection: collection.to_string(),
                        reason: compat_result.errors.join("; "),
                    });
                }

                if !compat_result.is_breaking {
                    return Err(SchemaError::IncompatibleSchema {
                        collection: collection.to_string(),
                        errors: compat_result.errors,
                    });
                }
            }

            // Log warnings
            for warning in &compat_result.warnings {
                warn!("Schema warning for '{}': {}", collection, warning);
            }

            let next_version = storage.next_version(collection).await?;
            (compat_result.is_breaking, next_version)
        } else {
            // First schema for this collection
            (false, 1)
        };

        // Get next schema ID
        let schema_id = storage.next_schema_id().await?;

        // Create schema record
        let now = jiff::Timestamp::now().as_millisecond() as u64;
        let schema = Schema {
            schema_id,
            collection: collection.to_string(),
            version,
            descriptor_crc32: Some(crc32fast::hash(&schema_proto)),
            descriptor: schema_proto,
            compatibility,
            is_breaking,
            migration_id,
            created_at: now,
        };

        // Store it
        storage.put(&schema).await?;

        info!(
            "Registered schema for '{}' version {} (id={}, breaking={})",
            collection, version, schema_id, is_breaking
        );

        Ok(schema)
    }

    /// Get a schema for a collection.
    ///
    /// # Arguments
    /// * `collection` - Collection name
    /// * `version` - Specific version, or None for latest
    pub async fn get(&self, collection: &str, version: Option<u32>) -> SchemaResult<Schema> {
        let schema = if let Some(v) = version {
            self.storage.get(collection, v).await?
        } else {
            self.storage.get_latest(collection).await?
        };

        schema.ok_or_else(|| {
            if let Some(v) = version {
                SchemaError::VersionNotFound {
                    collection: collection.to_string(),
                    version: v,
                }
            } else {
                SchemaError::NotFound {
                    collection: collection.to_string(),
                }
            }
        })
    }

    /// List all registered schemas.
    pub async fn list(&self) -> SchemaResult<Vec<SchemaInfo>> {
        self.storage.list().await
    }

    /// Check if a new schema is compatible with existing versions.
    pub async fn check_compatibility(
        &self,
        collection: &str,
        new_schema: &[u8],
    ) -> SchemaResult<CompatibilityResult> {
        let existing = self.storage.get_latest(collection).await?;

        match existing {
            Some(schema) => {
                let result = CompatibilityChecker::check(
                    &schema.descriptor,
                    new_schema,
                    schema.compatibility,
                );
                Ok(result)
            }
            None => {
                // No existing schema, new schema is always compatible
                Ok(CompatibilityResult::default())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::InMemorySchemaStorage;
    use prost::Message;
    use prost_types::FileDescriptorProto;

    fn create_test_registry() -> SchemaRegistry<InMemorySchemaStorage> {
        SchemaRegistry::new(Arc::new(InMemorySchemaStorage::new()))
    }

    fn create_empty_proto() -> Vec<u8> {
        FileDescriptorProto {
            name: Some("test.proto".into()),
            ..Default::default()
        }
        .encode_to_vec()
    }

    #[tokio::test]
    async fn test_register_first_schema() {
        let registry = create_test_registry();
        let proto = create_empty_proto();

        let schema = registry
            .register("users", proto, CompatibilityMode::Backward, None)
            .await
            .unwrap();

        assert_eq!(schema.collection, "users");
        assert_eq!(schema.version, 1);
        assert!(!schema.is_breaking);
    }

    #[tokio::test]
    async fn test_get_schema() {
        let registry = create_test_registry();
        let proto = create_empty_proto();

        registry
            .register("users", proto.clone(), CompatibilityMode::Backward, None)
            .await
            .unwrap();

        let schema = registry.get("users", None).await.unwrap();
        assert_eq!(schema.version, 1);

        let schema_v1 = registry.get("users", Some(1)).await.unwrap();
        assert_eq!(schema_v1.version, 1);
    }

    #[tokio::test]
    async fn test_schema_not_found() {
        let registry = create_test_registry();

        let result = registry.get("nonexistent", None).await;
        assert!(matches!(result, Err(SchemaError::NotFound { .. })));
    }

    #[tokio::test]
    async fn test_list_schemas() {
        let registry = create_test_registry();
        let proto = create_empty_proto();

        registry
            .register("users", proto.clone(), CompatibilityMode::Backward, None)
            .await
            .unwrap();
        registry
            .register("orders", proto, CompatibilityMode::Backward, None)
            .await
            .unwrap();

        let schemas = registry.list().await.unwrap();
        assert_eq!(schemas.len(), 2);
    }

    #[tokio::test]
    async fn test_case_insensitive_name_collision_is_rejected() {
        let registry = create_test_registry();

        registry
            .register(
                "users",
                create_empty_proto(),
                CompatibilityMode::Backward,
                None,
            )
            .await
            .unwrap();

        let err = registry
            .register(
                "Users",
                create_empty_proto(),
                CompatibilityMode::Backward,
                None,
            )
            .await
            .unwrap_err();
        assert!(
            matches!(err, SchemaError::CollectionNameConflict { .. }),
            "{err:?}"
        );

        // Exact re-registration of the original name is unaffected.
        let v2 = registry
            .register(
                "users",
                create_empty_proto(),
                CompatibilityMode::Backward,
                None,
            )
            .await
            .unwrap();
        assert_eq!(v2.version, 2);
    }
}
