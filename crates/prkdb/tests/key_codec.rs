//! KEY-01: the key codec and the collection catalog (spec §7 2c, plan Task 2.12).

use prkdb::catalog::Catalog;
use prkdb::keys::{collection_prefix, decode_key, encode_key, CollectionId, SYSTEM_COLLECTION};
use prkdb::storage::{InMemoryAdapter, WalStorageAdapter};
use prkdb_core::wal::WalConfig;
use prkdb_types::collection::{default_persisted_name, Collection};
use std::sync::Arc;

#[test]
fn the_codec_is_the_documented_layout() {
    let k = encode_key(b"ns", CollectionId(7), b"id").unwrap();
    assert_eq!(k, [&[2u8][..], b"ns", &[0, 0, 0, 7], b"id"].concat());
    assert_eq!(
        decode_key(&k).unwrap(),
        (&b"ns"[..], CollectionId(7), &b"id"[..])
    );
    assert!(k.starts_with(&collection_prefix(b"ns", CollectionId(7))));
    assert!(!encode_key(b"ns", CollectionId(70), b"")
        .unwrap()
        .starts_with(&collection_prefix(b"ns", CollectionId(7))));
    assert!(
        encode_key(&[0u8; 256], CollectionId(1), b"x").is_err(),
        "namespace longer than 255 bytes"
    );
}

#[tokio::test]
async fn catalog_ids_are_stable_and_distinct() {
    let cat = Catalog::new(Arc::new(InMemoryAdapter::new()), Vec::new());
    let users = cat.id_for_name("users").await.unwrap();
    let orders = cat.id_for_name("orders").await.unwrap();
    assert_ne!(users, orders);
    assert_ne!(users, SYSTEM_COLLECTION);
    assert_eq!(cat.id_for_name("users").await.unwrap(), users);
}

#[tokio::test(flavor = "multi_thread")]
async fn catalog_ids_survive_restart() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = || WalConfig {
        log_dir: dir.path().to_path_buf(),
        ..WalConfig::test_config()
    };
    let (a, b) = {
        let cat = Catalog::new(Arc::new(WalStorageAdapter::new(cfg()).unwrap()), Vec::new());
        (
            cat.id_for_name("alpha").await.unwrap(),
            cat.id_for_name("beta").await.unwrap(),
        )
    };
    let cat = Catalog::new(
        Arc::new(WalStorageAdapter::open_async(cfg()).await.unwrap()),
        Vec::new(),
    );
    assert_eq!(cat.id_for_name("beta").await.unwrap(), b);
    assert_eq!(cat.id_for_name("alpha").await.unwrap(), a);
    let gamma = cat.id_for_name("gamma").await.unwrap();
    assert!(gamma != a && gamma != b, "an id was reused after restart");
}

/// Two catalogs over one storage (PrkDb's and IndexedStorage's) race on first use: every
/// name gets exactly one id, and no id is handed to two names.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn concurrent_first_use_from_two_catalogs_allocates_each_name_once() {
    let dir = tempfile::tempdir().unwrap();
    let storage: Arc<dyn prkdb_types::storage::StorageAdapter> = Arc::new(
        WalStorageAdapter::new(WalConfig {
            log_dir: dir.path().to_path_buf(),
            ..WalConfig::test_config()
        })
        .unwrap(),
    );
    let (a, b) = (
        Arc::new(Catalog::new(storage.clone(), Vec::new())),
        Arc::new(Catalog::new(storage.clone(), Vec::new())),
    );
    let mut tasks = Vec::new();
    for i in 0..64u32 {
        let cat = if i % 2 == 0 { a.clone() } else { b.clone() };
        let name = format!("c{}", i % 16); // every name requested by both catalogs, concurrently
        tasks.push(tokio::spawn(async move {
            (name.clone(), cat.id_for_name(&name).await.unwrap())
        }));
    }
    let mut by_name = std::collections::BTreeMap::new();
    for t in tasks {
        let (name, id) = t.await.unwrap();
        assert_eq!(
            *by_name.entry(name.clone()).or_insert(id),
            id,
            "{name} got two ids"
        );
    }
    let ids: std::collections::BTreeSet<_> = by_name.values().copied().collect();
    assert_eq!(ids.len(), 16, "an id was handed to two names: {by_name:?}");
    let fresh = Catalog::new(storage, Vec::new());
    for (name, id) in &by_name {
        assert_eq!(
            fresh.id_for_name(name).await.unwrap(),
            *id,
            "{name} persisted differently"
        );
    }
}

#[test]
fn persisted_names_are_snake_case_and_pinnable() {
    #[derive(prkdb_macros::Collection, serde::Serialize, serde::Deserialize, Clone, Debug)]
    struct UserProfile {
        #[id]
        id: u64,
    }
    #[derive(prkdb_macros::Collection, serde::Serialize, serde::Deserialize, Clone, Debug)]
    #[collection(name = "people")]
    struct Person {
        #[id]
        id: u64,
    }
    assert_eq!(UserProfile::persisted_name(), "user_profile");
    assert_eq!(Person::persisted_name(), "people");
    assert!(Catalog::validate_name("Bad Name").is_err());
}

/// The derive and the default for manual impls agree, so switching a type between them
/// does not move its data.
#[test]
fn the_derive_and_the_manual_default_name_alike() {
    #[derive(prkdb_macros::Collection, serde::Serialize, serde::Deserialize, Clone, Debug)]
    struct HTTPServer2Log {
        #[id]
        id: u64,
    }
    #[derive(serde::Serialize, serde::Deserialize, Clone, Debug)]
    struct ManualItem {
        id: u64,
    }
    impl Collection for ManualItem {
        type Id = u64;
        fn id(&self) -> &u64 {
            &self.id
        }
    }
    assert_eq!(
        HTTPServer2Log::persisted_name(),
        default_persisted_name(std::any::type_name::<HTTPServer2Log>())
    );
    assert_eq!(ManualItem::persisted_name(), "manual_item");
    assert_eq!(
        default_persisted_name("a::b::Wrapper<c::Inner>"),
        "wrapper",
        "generics are stripped"
    );
}

// ── Order-preserving ids (review M1) ─────────────────────────────────────────

mod ordering {
    use prkdb::keys::{encode_id, encode_record_key, CollectionId};
    use proptest::prelude::*;

    /// Key byte order equals id order, for every pair, within one collection's keys.
    fn same_order<T: serde::Serialize + Ord + std::fmt::Debug>(a: &T, b: &T) {
        let (ka, kb) = (encode_id(a).unwrap(), encode_id(b).unwrap());
        assert_eq!(ka.cmp(&kb), a.cmp(b), "{a:?} vs {b:?}");
        let ns = b"tenant";
        let (ra, rb) = (
            encode_record_key(ns, CollectionId(3), a).unwrap(),
            encode_record_key(ns, CollectionId(3), b).unwrap(),
        );
        assert_eq!(ra.cmp(&rb), a.cmp(b), "record keys of {a:?} vs {b:?}");
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(512))]

        #[test]
        fn u64_ids_keep_their_order(a: u64, b: u64) { same_order(&a, &b); }

        #[test]
        fn i64_ids_keep_their_order(a: i64, b: i64) { same_order(&a, &b); }

        #[test]
        fn u32_and_i32_ids_keep_their_order(a: u32, b: u32, c: i32, d: i32) {
            same_order(&a, &b);
            same_order(&c, &d);
        }

        #[test]
        fn string_ids_keep_their_order(a in ".{0,40}", b in ".{0,40}") { same_order(&a, &b); }

        /// Strings sharing a long prefix, around the 8-byte group boundary.
        #[test]
        fn strings_with_a_shared_prefix_keep_their_order(
            p in "[a-z]{0,17}", a in "[\\x00-\\x7f]{0,10}", b in "[\\x00-\\x7f]{0,10}"
        ) {
            same_order(&format!("{p}{a}"), &format!("{p}{b}"));
        }

        #[test]
        fn byte_ids_keep_their_order(a in proptest::collection::vec(any::<u8>(), 0..24),
                                     b in proptest::collection::vec(any::<u8>(), 0..24)) {
            same_order(&a, &b);
        }

        #[test]
        fn tuple_ids_keep_their_order(a: (u32, String), b: (u32, String)) { same_order(&a, &b); }

        #[test]
        fn string_first_tuples_keep_their_order(a: (String, i64), b: (String, i64)) {
            same_order(&a, &b);
        }
    }
}

#[derive(
    prkdb_macros::Collection, serde::Serialize, serde::Deserialize, Clone, Debug, PartialEq,
)]
struct RangeItem {
    #[id]
    id: u64,
}

/// Review M1 regression: with bincode's varint ids, 251 encoded as `[251, 251, 0]` and
/// sorted after 300 (`[251, 44, 1]`), and 256 (`[251, 0, 1]`) before 251, so a 100..300
/// range scan dropped 251..=255 and returned the rest out of order. Order-preserving ids
/// make it exactly 100..=299, in order.
#[tokio::test(flavor = "multi_thread")]
async fn a_range_scan_returns_exactly_the_id_range_in_order() {
    let dir = tempfile::tempdir().unwrap();
    let db = prkdb::PrkDb::builder()
        .with_storage(
            WalStorageAdapter::new(WalConfig {
                log_dir: dir.path().to_path_buf(),
                ..WalConfig::test_config()
            })
            .unwrap(),
        )
        .register_collection::<RangeItem>()
        .build()
        .unwrap();
    let items = db.collection::<RangeItem>();
    for id in (50u64..350).rev() {
        items.put(RangeItem { id }).await.unwrap();
    }
    let got: Vec<u64> = items
        .scan_range_by_id_bytes(&100, &300)
        .await
        .unwrap()
        .into_iter()
        .map(|r| r.id)
        .collect();
    assert_eq!(got, (100u64..300).collect::<Vec<_>>());
}

// ── Namespaced change streams (review M3) ────────────────────────────────────

#[derive(
    prkdb_macros::Collection, serde::Serialize, serde::Deserialize, Clone, Debug, PartialEq,
)]
struct NsItem {
    #[id]
    id: u64,
}

/// Bytes `FetchSegment` streams for `collection`, through the gRPC service itself.
async fn fetch_segment_bytes(db: Arc<prkdb::PrkDb>, collection: &str) -> usize {
    use futures::StreamExt;
    use prkdb::raft::rpc::prk_db_service_server::PrkDbService;
    use prkdb::raft::rpc::FetchSegmentRequest;

    let svc = prkdb::raft::PrkDbGrpcService::new(db, String::new());
    let mut stream = svc
        .fetch_segment(tonic::Request::new(FetchSegmentRequest {
            collection: collection.to_string(),
            ..Default::default()
        }))
        .await
        .expect("FetchSegment starts")
        .into_inner();
    let mut bytes = 0;
    while let Some(chunk) = stream.next().await {
        bytes += chunk.expect("FetchSegment chunk").data.len();
    }
    bytes
}

/// Review M3: a `with_namespace` database's collection change stream is its own, not
/// empty. The adapter's namespace-less `changes_in_collection` cannot see it; the
/// database's, which `FetchSegment` serves, does.
#[tokio::test(flavor = "multi_thread")]
async fn a_namespaced_collection_has_a_change_stream() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(
        prkdb::PrkDb::builder()
            .with_data_dir(dir.path())
            .with_namespace("tenant")
            .register_collection::<NsItem>()
            .build()
            .unwrap(),
    );
    for id in [1, 2] {
        db.collection::<NsItem>().put(NsItem { id }).await.unwrap();
    }

    assert_eq!(
        db.changes_in_collection("ns_item", 0).await.unwrap().len(),
        2
    );
    assert!(db
        .changes_in_collection("missing", 0)
        .await
        .unwrap()
        .is_empty());
    assert!(
        db.storage()
            .changes_in_collection("ns_item", 0)
            .await
            .unwrap()
            .is_empty(),
        "the adapter's routing API is the empty namespace"
    );
    assert!(fetch_segment_bytes(db, "ns_item").await > 0);
}

// ── One type per persisted name (review H1) ──────────────────────────────────

mod one_type_per_name {
    use prkdb::indexed_storage::IndexedStorage;
    use prkdb::storage::{InMemoryAdapter, WalStorageAdapter};
    use prkdb_core::wal::WalConfig;
    use prkdb_types::collection::Collection;
    use prkdb_types::error::StorageError;
    use std::sync::Arc;

    #[derive(prkdb_macros::Collection, serde::Serialize, serde::Deserialize, Clone, Debug)]
    #[collection(name = "shared")]
    struct First {
        #[id]
        id: u64,
    }

    #[derive(prkdb_macros::Collection, serde::Serialize, serde::Deserialize, Clone, Debug)]
    #[collection(name = "shared")]
    struct Second {
        #[id]
        id: u64,
    }

    /// A generic manual impl: the default name strips generics, so every instantiation
    /// resolves "wrapper".
    #[derive(serde::Serialize, serde::Deserialize, Clone, Debug)]
    struct Wrapper<T> {
        id: u64,
        inner: T,
    }

    impl<T> Collection for Wrapper<T>
    where
        T: serde::Serialize
            + serde::de::DeserializeOwned
            + Clone
            + Send
            + Sync
            + std::fmt::Debug
            + 'static,
    {
        type Id = u64;
        fn id(&self) -> &u64 {
            &self.id
        }
    }

    impl<T> prkdb_types::index::Indexed for Wrapper<T>
    where
        T: serde::Serialize
            + serde::de::DeserializeOwned
            + Clone
            + Send
            + Sync
            + std::fmt::Debug
            + 'static,
    {
        fn indexes() -> &'static [prkdb_types::index::IndexDef] {
            &[]
        }
        fn index_values(&self) -> Vec<(&'static str, Vec<u8>)> {
            Vec::new()
        }
    }

    fn refused(err: StorageError, a: &str, b: &str) {
        let text = err.to_string();
        assert!(matches!(err, StorageError::Validation(_)), "{text}");
        assert!(
            text.contains(a) && text.contains(b) && text.contains("#[collection(name"),
            "the refusal names both types and the fix: {text}"
        );
    }

    #[tokio::test]
    async fn a_second_type_for_a_pinned_name_is_refused() {
        let db = IndexedStorage::new(Arc::new(InMemoryAdapter::new()));
        db.insert(&First { id: 1 }).await.unwrap();
        let err = db.insert(&Second { id: 1 }).await.unwrap_err();
        refused(err, "First", "Second");
        // Reads are typed resolutions too: they must not see the other type's records.
        refused(db.get::<Second>(&1).await.unwrap_err(), "First", "Second");
        assert_eq!(db.get::<First>(&1).await.unwrap().unwrap().id, 1);
    }

    #[tokio::test]
    async fn generic_instantiations_sharing_a_default_name_are_refused() {
        assert_eq!(Wrapper::<u8>::persisted_name(), "wrapper");
        let db = IndexedStorage::new(Arc::new(InMemoryAdapter::new()));
        db.insert(&Wrapper { id: 1, inner: 1u8 }).await.unwrap();
        let err = db
            .insert(&Wrapper {
                id: 1,
                inner: "a".to_string(),
            })
            .await
            .unwrap_err();
        refused(err, "Wrapper<u8>", "Wrapper<alloc::string::String>");
    }

    /// Two catalogs over one storage (a `PrkDb`'s and an `IndexedStorage`'s) share the
    /// registry, so the check holds across APIs.
    #[tokio::test]
    async fn the_check_spans_every_catalog_over_one_storage() {
        let storage = InMemoryAdapter::new();
        let db = prkdb::PrkDb::builder()
            .with_storage(storage.clone())
            .build()
            .unwrap();
        db.collection::<First>().put(First { id: 1 }).await.unwrap();
        let indexed = IndexedStorage::new(Arc::new(storage));
        refused(
            indexed.insert(&Second { id: 2 }).await.unwrap_err(),
            "First",
            "Second",
        );
    }

    #[tokio::test]
    async fn separate_storages_may_reuse_a_name() {
        let a = IndexedStorage::new(Arc::new(InMemoryAdapter::new()));
        let b = IndexedStorage::new(Arc::new(InMemoryAdapter::new()));
        a.insert(&First { id: 1 }).await.unwrap();
        b.insert(&Second { id: 1 }).await.unwrap();
    }

    /// A shared, clonable log buffer for capturing `tracing` output.
    #[derive(Clone, Default)]
    struct Logs(Arc<std::sync::Mutex<Vec<u8>>>);

    impl std::io::Write for Logs {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// After a restart the in-process registry is empty, so a different type reopening a
    /// name is compared with the type name recorded at allocation, and only logged: a
    /// type moved to another module keeps its data.
    #[tokio::test]
    async fn a_type_mismatch_after_reopen_is_logged_not_refused() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = || WalConfig {
            log_dir: dir.path().to_path_buf(),
            ..WalConfig::test_config()
        };
        {
            let db = IndexedStorage::new(Arc::new(WalStorageAdapter::new(cfg()).unwrap()));
            db.insert(&First { id: 7 }).await.unwrap();
            db.inner().flush().await.unwrap();
        }

        let logs = Logs::default();
        let subscriber = tracing_subscriber::fmt()
            .with_writer({
                let logs = logs.clone();
                move || logs.clone()
            })
            .with_ansi(false)
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);

        let storage = Arc::new(WalStorageAdapter::new(cfg()).unwrap());
        let catalog = prkdb::catalog::Catalog::new(storage.clone(), Vec::new());
        assert!(catalog
            .recorded_type("shared")
            .await
            .unwrap()
            .unwrap()
            .ends_with("one_type_per_name::First"));
        let db = IndexedStorage::new(storage);
        assert_eq!(db.get::<Second>(&7).await.unwrap().unwrap().id, 7);

        let text = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
        assert!(
            text.contains("WARN") && text.contains("First") && text.contains("Second"),
            "expected a warning naming both types, got: {text}"
        );
    }
}

// ── Name-based (CLI / HTTP) and typed APIs see one collection (review H2) ────

mod by_name_and_by_type {
    use prkdb::indexed_storage::IndexedStorage;
    use prkdb::storage::WalStorageAdapter;
    use prkdb_core::wal::WalConfig;
    use prkdb_types::error::StorageError;
    use prkdb_types::replication::Change;
    use prkdb_types::storage::StorageAdapter;
    use std::sync::Arc;

    /// One WAL shared by a `PrkDb` (the server's name-based API) and an
    /// `IndexedStorage` (a typed API), as one data directory is in a deployment.
    struct Shared(Arc<WalStorageAdapter>);

    #[async_trait::async_trait]
    impl StorageAdapter for Shared {
        async fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, StorageError> {
            self.0.get(key).await
        }
        async fn put(&self, key: &[u8], value: &[u8]) -> Result<(), StorageError> {
            self.0.put(key, value).await
        }
        async fn delete(&self, key: &[u8]) -> Result<(), StorageError> {
            self.0.delete(key).await
        }
        async fn scan_prefix(&self, p: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>, StorageError> {
            self.0.scan_prefix(p).await
        }
        async fn count_prefix(&self, p: &[u8]) -> Result<usize, StorageError> {
            self.0.count_prefix(p).await
        }
        async fn outbox_list(&self) -> Result<Vec<(String, Vec<u8>)>, StorageError> {
            self.0.outbox_list().await
        }
        async fn get_changes_since(&self, offset: u64) -> Result<Vec<Change>, StorageError> {
            self.0.get_changes_since(offset).await
        }
        fn allocation_lock(&self) -> Option<Arc<tokio::sync::Mutex<()>>> {
            self.0.allocation_lock()
        }
    }

    #[derive(prkdb_macros::Collection, serde::Serialize, serde::Deserialize, Clone, Debug)]
    #[collection(name = "people")]
    struct Person {
        #[id]
        id: String,
        name: String,
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn ownership_survives_reopen_before_any_index_access() {
        for name_first in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let config = WalConfig {
                log_dir: dir.path().to_owned(),
                ..WalConfig::test_config()
            };
            let marker = b"\0\0\0\0\0catalog/indexed/people";
            {
                let wal = Arc::new(WalStorageAdapter::new(config.clone()).unwrap());
                let db = prkdb::PrkDb::builder()
                    .with_storage(Shared(wal.clone()))
                    .build()
                    .unwrap();
                if name_first {
                    db.put_collection_record("people", "1", br#"{"id":"1","name":"Ada"}"#)
                        .await
                        .unwrap();
                    assert_eq!(wal.get(marker).await.unwrap(), None);
                }
                let typed = IndexedStorage::new(wal.clone());
                typed
                    .insert(&Person {
                        id: "2".into(),
                        name: "Grace".into(),
                    })
                    .await
                    .unwrap();
                assert_eq!(wal.get(marker).await.unwrap(), name_first.then(Vec::new));
                assert!(db
                    .delete_collection_record("people", "2")
                    .await
                    .unwrap_err()
                    .to_string()
                    .contains("managed by IndexedStorage"));
                wal.flush().await.unwrap();
            }
            let wal = Arc::new(WalStorageAdapter::open_async(config).await.unwrap());
            let db = prkdb::PrkDb::builder()
                .with_storage(Shared(wal.clone()))
                .build()
                .unwrap();
            let before = wal.max_offset();
            for error in [
                db.put_collection_record("people", "2", br#"{"id":"2","name":"wrong"}"#)
                    .await
                    .unwrap_err(),
                db.delete_collection_record("people", "2")
                    .await
                    .unwrap_err(),
            ] {
                assert!(
                    error.to_string().contains("managed by IndexedStorage"),
                    "{error}"
                );
            }
            assert_eq!(wal.max_offset(), before);
            assert_eq!(
                db.get_collection_record("people", "2")
                    .await
                    .unwrap()
                    .unwrap(),
                br#"{"id":"2","name":"Grace"}"#
            );
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_record_written_by_name_is_read_by_type_and_vice_versa() {
        let dir = tempfile::tempdir().unwrap();
        let wal = Arc::new(
            WalStorageAdapter::new(WalConfig {
                log_dir: dir.path().to_path_buf(),
                ..WalConfig::test_config()
            })
            .unwrap(),
        );
        let db = Arc::new(
            prkdb::PrkDb::builder()
                .with_storage(Shared(wal.clone()))
                .build()
                .unwrap(),
        );
        let typed = IndexedStorage::new(Arc::new(Shared(wal)));

        // By name, as `PUT /collections/people/data` and `prkdb collection put` do.
        let ada = serde_json::json!({"id": "1", "name": "Ada"});
        db.put_collection_record("people", "1", &serde_json::to_vec(&ada).unwrap())
            .await
            .unwrap();
        assert_eq!(
            typed
                .get::<Person>(&"1".to_string())
                .await
                .unwrap()
                .unwrap()
                .name,
            "Ada"
        );

        // By type, read back by name.
        typed
            .insert(&Person {
                id: "2".into(),
                name: "Grace".into(),
            })
            .await
            .unwrap();
        let grace: serde_json::Value = serde_json::from_slice(
            &db.get_collection_record("people", "2")
                .await
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(grace["name"], "Grace");
        let hints: Vec<_> = db
            .scan_collection_records("people")
            .await
            .unwrap()
            .into_iter()
            .map(|r| r.id_hint.unwrap())
            .collect();
        assert_eq!(hints, ["1", "2"]);

        // Stats, the listing and the change stream all see both.
        assert_eq!(db.get_collection_stats("people").await.unwrap().0, 2);
        assert!(db
            .collection_names()
            .await
            .unwrap()
            .contains(&"people".to_string()));
        assert_eq!(typed.count::<Person>().await.unwrap(), 2);
        assert_eq!(
            db.changes_in_collection("people", 0).await.unwrap().len(),
            2
        );
        assert!(super::fetch_segment_bytes(db.clone(), "people").await > 0);

        // Once IndexedStorage has written the collection it manages its indexes and
        // unique constraints, so the name API may read it but not write it (KEY-02).
        let err = db
            .delete_collection_record("people", "1")
            .await
            .expect_err("IndexedStorage-managed");
        assert!(
            err.to_string().contains("managed by IndexedStorage"),
            "{err}"
        );
        let err = db
            .put_collection_record("people", "3", br#"{"id":"3","name":"Lin"}"#)
            .await
            .expect_err("IndexedStorage-managed");
        assert!(
            err.to_string().contains("managed by IndexedStorage"),
            "{err}"
        );
        assert!(typed
            .get::<Person>(&"1".to_string())
            .await
            .unwrap()
            .is_some());
        assert!(db
            .get_collection_record("people", "3")
            .await
            .unwrap()
            .is_none());
        typed
            .delete(&Person {
                id: "1".into(),
                name: String::new(),
            })
            .await
            .unwrap();
        assert!(db
            .get_collection_record("people", "1")
            .await
            .unwrap()
            .is_none());
        // A name never written has nothing, and nothing is allocated for it.
        assert!(db
            .scan_collection_records("ghosts")
            .await
            .unwrap()
            .is_empty());
        assert!(!db
            .collection_names()
            .await
            .unwrap()
            .contains(&"ghosts".to_string()));
    }
}

/// Review LOW: a namespace longer than the codec's one-byte length is refused when the
/// database is built, not on its first write.
#[test]
fn a_namespace_longer_than_255_bytes_is_refused_at_build() {
    let err = prkdb::PrkDb::builder()
        .with_namespace([b'n'; 256])
        .build()
        .err()
        .expect("must refuse");
    assert!(err.to_string().contains("255"), "{err}");
    assert!(prkdb::PrkDb::builder()
        .with_namespace([b'n'; 255])
        .build()
        .is_ok());
}

// ── Re-review follow-ups ─────────────────────────────────────────────────────

mod follow_ups {
    use prkdb_types::error::{Error, StorageError};
    use prkdb_types::storage::StorageAdapter;
    use std::sync::Arc;

    #[derive(prkdb_macros::Collection, serde::Serialize, serde::Deserialize, Clone, Debug)]
    #[collection(name = "owned")]
    struct Owned {
        #[id]
        id: String,
    }

    /// The name API writes JSON; a collection a `CollectionHandle` type allocated stores
    /// bincode. Writing JSON into it is refused, naming the type and the fix.
    #[tokio::test]
    async fn the_name_api_refuses_a_bincode_collection() {
        let db = prkdb::PrkDb::builder().build().unwrap();
        db.collection::<Owned>()
            .put(Owned { id: "1".into() })
            .await
            .unwrap();
        let err = db
            .put_collection_record("owned", "2", br#"{"id":"2"}"#)
            .await
            .unwrap_err();
        let text = err.to_string();
        assert!(
            matches!(err, Error::Storage(StorageError::Validation(_)))
                && text.contains("follow_ups::Owned")
                && text.contains("CollectionHandle"),
            "{text}"
        );
        // A collection the name API owns stays writable by it.
        db.put_collection_record("notes", "1", br#"{"id":"1"}"#)
            .await
            .unwrap();
    }

    /// `PutRecord` reports a caller's mistake as `InvalidArgument`, not `Internal`.
    #[tokio::test]
    async fn put_record_validation_errors_are_invalid_argument() {
        use prkdb::raft::rpc::prk_db_service_server::PrkDbService;
        use prkdb::raft::rpc::PutRecordRequest;

        let db = Arc::new(prkdb::PrkDb::builder().build().unwrap());
        let svc = prkdb::raft::PrkDbGrpcService::new(db, String::new());
        let status = svc
            .put_record(tonic::Request::new(PutRecordRequest {
                collection: "Not A Name".into(),
                id: "1".into(),
                value: b"{}".to_vec(),
            }))
            .await
            .unwrap_err();
        assert_eq!(status.code(), tonic::Code::InvalidArgument, "{status}");
    }

    /// Multi-raft: name-addressed records are raw `name:id` keys in the partitions. Stats,
    /// samples and the collection listing find them; a name that could split a key two
    /// ways (`a:b` + `c` vs `a` + `b:c`) is refused.
    #[tokio::test(flavor = "multi_thread")]
    async fn multi_raft_names_scans_and_validation() {
        let root = tempfile::tempdir().unwrap();
        let db = prkdb::PrkDb::new_multi_raft(
            2,
            prkdb::raft::ClusterConfig::default(),
            root.path().to_path_buf(),
        )
        .unwrap();
        let pm = db.partition_manager.clone().unwrap();
        // What a committed PUT /collections/orders/data leaves in a partition, written
        // directly so the test needs no elected leader.
        let partition = pm.get_partition_storage(1).unwrap();
        partition.put(b"orders:1", br#"{"id":"1"}"#).await.unwrap();
        partition
            .put(b"__prkdb_metadata:internal", b"x")
            .await
            .unwrap();

        let names = db.collection_names().await.unwrap();
        assert!(names.contains(&"orders".to_string()), "{names:?}");
        assert!(!names.iter().any(|n| n.starts_with("__")), "{names:?}");
        assert_eq!(db.get_collection_stats("orders").await.unwrap().0, 1);
        let records = db.scan_collection_records("orders").await.unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].id_hint.as_deref(), Some("1"));
        assert_eq!(db.sample_collection("orders", 5).await.unwrap().len(), 1);

        assert!(db.collection_record_key("a:b", "c", true).await.is_err());
        assert_eq!(
            db.collection_record_key("a:b", "c", false).await.unwrap(),
            None
        );
        assert_eq!(
            db.collection_record_key("orders", "b:c", true)
                .await
                .unwrap(),
            Some(b"orders:b:c".to_vec())
        );
    }
}

#[tokio::test]
async fn batch_delete_removes_each_requested_record_and_reports_each_result() {
    let db = prkdb::PrkDb::builder()
        .with_storage(InMemoryAdapter::new())
        .register_collection::<RangeItem>()
        .build()
        .unwrap();
    let items = db.collection::<RangeItem>();
    for id in 1..=3 {
        items.put(RangeItem { id }).await.unwrap();
        assert!(items.get(&id).await.unwrap().is_some());
    }
    let results = items.delete_batch(vec![3, 1]).await.unwrap();
    assert_eq!(results.len(), 2);
    for result in results {
        result.unwrap();
    }
    assert!(items.get(&1).await.unwrap().is_none());
    assert!(items.get(&3).await.unwrap().is_none());
    assert!(items.get(&2).await.unwrap().is_some());
}

#[tokio::test]
async fn batch_get_preserves_misses_duplicates_and_request_order() {
    let db = prkdb::PrkDb::builder()
        .with_storage(InMemoryAdapter::new())
        .build()
        .unwrap();
    let items = db.collection::<RangeItem>();
    assert!(items.get_batch(vec![]).await.unwrap().is_empty());
    assert_eq!(items.get_batch(vec![1, 2]).await.unwrap(), vec![None, None]);
    for id in [1, 3] {
        items.put(RangeItem { id }).await.unwrap();
    }
    assert_eq!(
        items.get_batch(vec![3, 2, 1, 3]).await.unwrap(),
        vec![
            Some(RangeItem { id: 3 }),
            None,
            Some(RangeItem { id: 1 }),
            Some(RangeItem { id: 3 })
        ]
    );
}

#[tokio::test]
async fn latest_offset_tracks_the_next_sequence_in_each_partition() {
    let db = prkdb::PrkDb::builder().build().unwrap();
    let store = db.storage();
    store.event_append("orders:2", b"old").await.unwrap();
    let last = store.event_append("orders:2", b"new").await.unwrap();
    let other = store.event_append("orders:1", b"other").await.unwrap();
    store
        .event_append("customers:2", b"unrelated")
        .await
        .unwrap();
    for (partition, expected) in [(2, last.raw() + 1), (1, other.raw() + 1), (0, 0)] {
        assert_eq!(
            db.get_collection_latest_offset("orders", partition)
                .await
                .unwrap(),
            expected
        );
    }
}

#[tokio::test]
async fn collection_samples_return_the_selected_records_and_respect_the_limit() {
    let db = prkdb::PrkDb::builder()
        .with_namespace("shop")
        .build()
        .unwrap();
    db.put_collection_record("orders", "2", br#"{"id":"2"}"#)
        .await
        .unwrap();
    db.put_collection_record("orders", "1", br#"{"id":"1"}"#)
        .await
        .unwrap();
    db.put_collection_record("people", "1", br#"{"id":"other"}"#)
        .await
        .unwrap();
    assert!(db.sample_collection("orders", 0).await.unwrap().is_empty());
    let one = db.sample_collection("orders", 1).await.unwrap();
    assert_eq!(one.len(), 1);
    assert_eq!(one[0]["value"], serde_json::json!({"id":"1"}));
    let both = db.sample_collection("orders", 3).await.unwrap();
    assert_eq!(both.len(), 2);
    assert_eq!(both[0], one[0]);
    assert_eq!(both[1]["value"], serde_json::json!({"id":"2"}));
}

#[tokio::test]
async fn partition_reports_count_event_keys_and_payloads_in_each_stream() {
    let db = prkdb::PrkDb::builder().build().unwrap();
    let store = db.storage();
    let first = store.event_append("orders:4", b"first").await.unwrap();
    let other = store.event_append("orders:2", b"x").await.unwrap();
    let last = store.event_append("orders:4", b"last").await.unwrap();
    store.event_append("other:4", b"ignore").await.unwrap();
    let bytes2 = (format!("orders:2:{other}").len() + 1) as u64;
    let bytes4 =
        (format!("orders:4:{first}").len() + 5 + format!("orders:4:{last}").len() + 4) as u64;
    let expected = vec![(2, 1, bytes2), (4, 2, bytes4)];
    assert_eq!(db.get_partitions("orders").await.unwrap(), expected);
    // Only produced counts and bytes are measured by this API.
    let produced: Vec<_> = db
        .get_partition_metrics("orders")
        .await
        .unwrap()
        .into_iter()
        .map(|(partition, count, _, bytes, _, _)| (partition, count, bytes))
        .collect();
    assert_eq!(produced, expected);
    assert_eq!(
        db.get_partition_details("orders", 4).await.unwrap(),
        Some((2, bytes4, first.raw(), last.raw()))
    );
    assert_eq!(db.get_partition_details("orders", 3).await.unwrap(), None);
}

#[derive(
    prkdb_macros::Collection, serde::Serialize, serde::Deserialize, Clone, Debug, PartialEq,
)]
#[collection(name = "indexed_rows")]
struct IndexedRow {
    #[id]
    id: u64,
    #[index]
    label: String,
}

fn row(id: u64) -> IndexedRow {
    IndexedRow {
        id,
        label: "same".to_owned(),
    }
}

#[tokio::test]
async fn indexed_changes_report_the_encoded_id_without_its_catalog_prefix() {
    use prkdb::indexed_storage::{ChangeEvent, IndexedStorage};
    let db = IndexedStorage::new(Arc::new(InMemoryAdapter::new()));
    let mut changes = db.watch();
    let item = row(65537);
    let encoded = prkdb::keys::encode_id(&item.id).unwrap();
    db.insert(&item).await.unwrap();
    let ChangeEvent::Inserted {
        collection,
        id,
        data,
    } = changes.try_recv().unwrap()
    else {
        panic!("missing insert")
    };
    assert_eq!(collection, "indexed_rows");
    assert_eq!(id, encoded);
    assert_eq!(serde_json::from_slice::<IndexedRow>(&data).unwrap(), item);
    db.delete(&item).await.unwrap();
    let ChangeEvent::Deleted { collection, id } = changes.try_recv().unwrap() else {
        panic!("missing deletion")
    };
    assert_eq!(collection, "indexed_rows");
    assert_eq!(id, encoded);
}

#[tokio::test]
async fn indexed_transaction_counts_and_applies_every_buffered_key() {
    use prkdb::indexed_storage::IndexedStorage;
    let db = IndexedStorage::new(Arc::new(InMemoryAdapter::new()));
    db.insert(&row(7)).await.unwrap();
    let mut tx = db.transaction();
    tx.insert(&row(251)).unwrap();
    tx.insert(&row(256)).unwrap();
    tx.delete(&row(7)).unwrap();
    assert_eq!(tx.len(), 3);
    assert_eq!(tx.commit().await.unwrap(), 3);
    assert_eq!(db.get::<IndexedRow>(&7).await.unwrap(), None);
    for id in [251, 256] {
        assert_eq!(db.get::<IndexedRow>(&id).await.unwrap(), Some(row(id)));
    }
}

#[tokio::test]
async fn indexed_cursor_resumes_after_the_last_encoded_key() {
    use prkdb::indexed_storage::IndexedStorage;
    let db = IndexedStorage::new(Arc::new(InMemoryAdapter::new()));
    assert_eq!(
        db.insert_batch(&[row(256), row(1), row(251)])
            .await
            .unwrap(),
        3
    );
    let (first, next) = db
        .query_with_cursor::<IndexedRow>("label", &"same", None, 2)
        .await
        .unwrap();
    assert_eq!(first, vec![row(1), row(251)]);
    let cursor = next.unwrap();
    assert_eq!(
        decode_key(&cursor).unwrap().2,
        prkdb::keys::encode_id(&251u64).unwrap()
    );
    let (last, end) = db
        .query_with_cursor::<IndexedRow>("label", &"same", Some(&cursor), 2)
        .await
        .unwrap();
    assert_eq!(last, vec![row(256)]);
    assert!(end.is_none());
}

#[tokio::test]
async fn indexed_cursor_handles_the_maximum_page_size() {
    use prkdb::indexed_storage::IndexedStorage;
    let db = IndexedStorage::new(Arc::new(InMemoryAdapter::new()));
    db.insert(&row(42)).await.unwrap();
    let (exact, end) = db
        .query_with_cursor::<IndexedRow>("label", &"same", None, 1)
        .await
        .unwrap();
    assert_eq!(exact, vec![row(42)]);
    assert!(end.is_none());
    let (records, next) = db
        .query_with_cursor::<IndexedRow>("label", &"same", None, usize::MAX)
        .await
        .unwrap();
    assert_eq!(records, vec![row(42)]);
    assert!(next.is_none());
}

async fn populated_index() -> prkdb::indexed_storage::IndexedStorage<InMemoryAdapter> {
    let db = prkdb::indexed_storage::IndexedStorage::new(Arc::new(InMemoryAdapter::new()));
    for (id, label) in [(1, "alpine blue"), (2, "alpha"), (3, "blue")] {
        db.insert(&IndexedRow {
            id,
            label: label.into(),
        })
        .await
        .unwrap();
    }
    db
}

fn ids(rows: Vec<IndexedRow>) -> Vec<u64> {
    let mut ids: Vec<_> = rows.into_iter().map(|r| r.id).collect();
    ids.sort();
    ids
}

#[tokio::test]
async fn indexed_text_creation_and_search_share_postings() {
    let db = populated_index().await;
    for _ in 0..2 {
        assert_eq!(
            db.create_text_index::<IndexedRow, _>("label", |item| &item.label)
                .await
                .unwrap(),
            3
        );
        assert_eq!(
            ids(db.search::<IndexedRow>("label", "BLUE").await.unwrap()),
            [1, 3]
        );
        assert_eq!(
            ids(db.search::<IndexedRow>("label", "alpha").await.unwrap()),
            [2]
        );
    }
}

#[tokio::test]
async fn indexed_range_finds_ordinary_inserts() {
    let db = populated_index().await;
    let expected = vec![1, 2];
    assert_eq!(
        ids(db
            .query_range_lockfree::<IndexedRow>("label", &"alpha", &"alpine blue")
            .await
            .unwrap()),
        expected
    );
    assert_eq!(
        ids(db
            .query_range::<IndexedRow>("label", &"alpha", &"alpine blue")
            .await
            .unwrap()),
        [2]
    );
    let ordered = db
        .query_range::<IndexedRow>("label", &"alpha", &"b")
        .await
        .unwrap();
    assert_eq!(
        ordered.into_iter().map(|r| r.id).collect::<Vec<_>>(),
        [2, 1]
    );
}

#[tokio::test]
async fn indexed_prefix_uses_the_string_prefix_without_a_closing_json_quote() {
    let db = populated_index().await;
    assert_eq!(
        ids(db.query_prefix::<IndexedRow>("label", "alp").await.unwrap()),
        [1, 2]
    );
    assert_eq!(
        ids(db
            .query_prefix::<IndexedRow>("label", "alpha")
            .await
            .unwrap()),
        [2]
    );
    assert_eq!(
        ids(db.query_prefix::<IndexedRow>("label", "").await.unwrap()),
        [1, 2, 3]
    );
}

#[tokio::test]
async fn indexed_compound_lookup_and_filtered_pages_return_matching_rows() {
    let db = populated_index().await;
    assert_eq!(db.count::<IndexedRow>().await.unwrap(), 3);
    assert!(db.exists::<IndexedRow>(&2).await.unwrap());
    assert!(!db.exists::<IndexedRow>(&4).await.unwrap());
    assert_eq!(
        db.create_compound_index::<IndexedRow, _>("pair", |r| vec![
            r.label.clone(),
            r.id.to_string()
        ])
        .await
        .unwrap(),
        3
    );
    assert_eq!(
        ids(db
            .query_compound::<IndexedRow>("pair", vec!["blue".into(), "3".into()])
            .await
            .unwrap()),
        [3]
    );
    assert_eq!(
        ids(db.filter::<IndexedRow, _>(|r| r.id != 2).await.unwrap()),
        [1, 3]
    );
    assert_eq!(ids(db.paginate::<IndexedRow>(1, 1).await.unwrap()), [2]);
    assert_eq!(
        ids(db
            .filter_paginated::<IndexedRow, _>(|r| r.id != 2, 1, 1)
            .await
            .unwrap()),
        [3]
    );
}

#[tokio::test]
async fn indexed_pages_use_live_postings() {
    let db = populated_index().await;
    db.insert(&IndexedRow {
        id: 4,
        label: "blue".into(),
    })
    .await
    .unwrap();
    assert_eq!(
        ids(db
            .query_by_paginated::<IndexedRow>("label", &"blue", 1, 1)
            .await
            .unwrap()),
        [4]
    );
}

#[tokio::test]
async fn indexed_reopen_restores_query_indexes() {
    use prkdb::indexed_storage::IndexedStorage;
    let db = populated_index().await;
    db.create_text_index::<IndexedRow, _>("label", |r| &r.label)
        .await
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("indexes");
    db.save_indexes(&path).await.unwrap();
    let reopened = IndexedStorage::load_from(db.inner().clone(), &path)
        .await
        .unwrap();
    assert_eq!(
        ids(reopened
            .query_by::<IndexedRow>("label", &"blue")
            .await
            .unwrap()),
        [3]
    );
    assert_eq!(
        ids(reopened
            .search::<IndexedRow>("label", "blue!")
            .await
            .unwrap()),
        [1, 3]
    );
}

#[tokio::test]
async fn indexed_batch_writes_and_removals_share_one_ordered_view() {
    use prkdb::indexed_storage::IndexedStorage;
    let db = IndexedStorage::new(Arc::new(InMemoryAdapter::new()));
    let rows = [row(10), row(11), row(12)];
    assert_eq!(db.insert_batch(&rows).await.unwrap(), 3);
    assert_eq!(
        ids(db.query_prefix::<IndexedRow>("label", "sa").await.unwrap()),
        [10, 11, 12]
    );
    assert_eq!(
        db.upsert_batch(&[row(10), row(11), row(13)]).await.unwrap(),
        2
    );
    assert_eq!(db.delete_batch(&rows[1..]).await.unwrap(), 2);
    db.delete(&rows[0]).await.unwrap();
    assert_eq!(db.index_stats().await["indexed_rows"], 1);
    assert_eq!(db.collection_stats::<IndexedRow>().await.total_entries, 1);
    assert_eq!(
        db.all_collection_stats().await["indexed_rows"].unique_values,
        1
    );
    assert_eq!(db.all::<IndexedRow>().await.unwrap(), [row(13)]);
    assert_eq!(
        db.query_range::<IndexedRow>("label", &"s", &"t")
            .await
            .unwrap(),
        [row(13)]
    );
}

#[tokio::test]
async fn indexed_boundaries_and_escaped_prefixes() {
    let db = populated_index().await;
    let special = IndexedRow {
        id: 4,
        label: "東京\n\"\\street".into(),
    };
    db.insert(&special).await.unwrap();
    assert_eq!(
        ids(db
            .query_prefix::<IndexedRow>("label", "東京\n\"\\")
            .await
            .unwrap()),
        [4]
    );
    assert!(db
        .query_range::<IndexedRow>("label", &"blue", &"alpha")
        .await
        .unwrap()
        .is_empty());
    assert!(db
        .query_range_lockfree::<IndexedRow>("label", &"blue", &"alpha")
        .await
        .unwrap()
        .is_empty());
    assert_eq!(
        ids(db
            .query_range_lockfree::<IndexedRow>("label", &"blue", &"blue")
            .await
            .unwrap()),
        [3]
    );
    assert!(db
        .query_range::<IndexedRow>("label", &"blue", &"blue")
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn indexed_rebuild_replaces_prior_postings_and_preserves_other_fields() {
    use prkdb::indexed_storage::IndexedStorage;
    let db = populated_index().await;
    db.create_text_index::<IndexedRow, _>("body", |r| &r.label)
        .await
        .unwrap();
    let ranked = db
        .search::<IndexedRow>("body", "blue,alpine")
        .await
        .unwrap();
    assert_eq!(ranked[0].id, 1);
    assert_eq!(ids(ranked), [1, 3]);
    db.create_text_index::<IndexedRow, _>("body", |_| "updated")
        .await
        .unwrap();
    assert!(db
        .search::<IndexedRow>("body", "blue")
        .await
        .unwrap()
        .is_empty());
    db.create_compound_index::<IndexedRow, _>("pair", |r| vec![r.label.clone(), r.id.to_string()])
        .await
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("manual");
    db.save_indexes(&path).await.unwrap();
    let restored = IndexedStorage::new(db.inner().clone());
    restored.load_indexes(&path).await.unwrap();
    assert_eq!(
        ids(restored
            .query_compound::<IndexedRow>("pair", vec!["blue".into(), "3".into()])
            .await
            .unwrap()),
        [3]
    );
    assert_eq!(
        ids(restored
            .search::<IndexedRow>("body", "updated")
            .await
            .unwrap()),
        [1, 2, 3]
    );
    assert_eq!(
        ids(restored
            .query_prefix::<IndexedRow>("label", "al")
            .await
            .unwrap()),
        [1, 2]
    );
}

#[tokio::test]
async fn indexed_v1_snapshot_preserves_the_existing_byte_layout() {
    use prkdb::indexed_storage::IndexedStorage;
    use prkdb_types::storage::StorageAdapter;
    use std::collections::BTreeMap;
    let storage = Arc::new(InMemoryAdapter::new());
    let db = IndexedStorage::new(storage.clone());
    db.insert(&row(7)).await.unwrap();
    let encoded = serde_json::to_vec(&row(7)).unwrap();
    let key = storage
        .scan_prefix(&[])
        .await
        .unwrap()
        .into_iter()
        .find(|(_, data)| *data == encoded)
        .unwrap()
        .0;
    let values = BTreeMap::from([(serde_json::to_vec("same").unwrap(), vec![key])]);
    let fields = BTreeMap::from([("label", values)]);
    // v1 stores the version and collection map, then field, compound and text maps.
    let empty = BTreeMap::<String, Vec<u8>>::new();
    let snapshot = (
        1u32,
        BTreeMap::from([("indexed_rows", (fields, &empty, &empty))]),
    );
    let bytes = bincode::serde::encode_to_vec(snapshot, bincode::config::standard()).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("v1");
    std::fs::write(&path, &bytes).unwrap();
    let reopened = IndexedStorage::load_from(storage, &path).await.unwrap();
    assert_eq!(
        reopened
            .query_by::<IndexedRow>("label", &"same")
            .await
            .unwrap(),
        [row(7)]
    );
    reopened.save_indexes(&path).await.unwrap();
    assert_eq!(std::fs::read(path).unwrap(), bytes);
}

#[test]
fn id_hints_distinguish_an_empty_string_from_missing_or_trailing_bytes() {
    use prkdb::keys::{decode_id_hint, encode_id};
    let empty = encode_id(&"").unwrap();
    assert_eq!(empty, [0]);
    assert_eq!(decode_id_hint(&empty).as_deref(), Some(""));
    assert_eq!(decode_id_hint(&[]), None);
    assert_eq!(decode_id_hint(&[0, 1]), None);
}

// ── KEY-06: one value encoding per collection ───────────────────────────────

mod one_encoding_per_collection {
    use prkdb::indexed_storage::IndexedStorage;
    use prkdb::storage::WalStorageAdapter;
    use prkdb_core::wal::WalConfig;
    use prkdb_types::error::StorageError;
    use prkdb_types::storage::StorageAdapter;
    use std::sync::Arc;

    /// One WAL shared by a `PrkDb` (whose `CollectionHandle` writes bincode) and an
    /// `IndexedStorage` (JSON).
    struct Shared(Arc<WalStorageAdapter>);

    #[async_trait::async_trait]
    impl StorageAdapter for Shared {
        async fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, StorageError> {
            self.0.get(key).await
        }
        async fn put(&self, key: &[u8], value: &[u8]) -> Result<(), StorageError> {
            self.0.put(key, value).await
        }
        async fn delete(&self, key: &[u8]) -> Result<(), StorageError> {
            self.0.delete(key).await
        }
        async fn scan_prefix(&self, p: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>, StorageError> {
            self.0.scan_prefix(p).await
        }
        async fn count_prefix(&self, p: &[u8]) -> Result<usize, StorageError> {
            self.0.count_prefix(p).await
        }
        fn allocation_lock(&self) -> Option<Arc<tokio::sync::Mutex<()>>> {
            self.0.allocation_lock()
        }
        async fn flush(&self) -> Result<(), StorageError> {
            self.0.flush().await
        }
        async fn event_append(
            &self,
            stream: &str,
            payload: &[u8],
        ) -> Result<prkdb_types::event::EventSeq, StorageError> {
            self.0.event_append(stream, payload).await
        }
        async fn put_with_event(
            &self,
            key: &[u8],
            value: &[u8],
            stream: &str,
            payload: &[u8],
        ) -> Result<prkdb_types::event::EventSeq, StorageError> {
            self.0.put_with_event(key, value, stream, payload).await
        }
        async fn delete_with_event(
            &self,
            key: &[u8],
            stream: &str,
            payload: &[u8],
        ) -> Result<prkdb_types::event::EventSeq, StorageError> {
            self.0.delete_with_event(key, stream, payload).await
        }
        async fn outbox_save(&self, id: &str, payload: &[u8]) -> Result<(), StorageError> {
            self.0.outbox_save(id, payload).await
        }
        async fn outbox_list(&self) -> Result<Vec<(String, Vec<u8>)>, StorageError> {
            self.0.outbox_list().await
        }
        async fn outbox_remove(&self, id: &str) -> Result<(), StorageError> {
            self.0.outbox_remove(id).await
        }
        async fn put_with_outbox(
            &self,
            key: &[u8],
            value: &[u8],
            id: &str,
            payload: &[u8],
        ) -> Result<(), StorageError> {
            self.0.put_with_outbox(key, value, id, payload).await
        }
        async fn delete_with_outbox(
            &self,
            key: &[u8],
            id: &str,
            payload: &[u8],
        ) -> Result<(), StorageError> {
            self.0.delete_with_outbox(key, id, payload).await
        }
    }

    #[derive(
        prkdb_macros::Collection, serde::Serialize, serde::Deserialize, Clone, Debug, PartialEq,
    )]
    #[collection(name = "enc_item")]
    struct Item {
        #[id]
        id: u64,
        #[index]
        tag: String,
    }

    fn item(id: u64) -> Item {
        Item {
            id,
            tag: "t".into(),
        }
    }

    fn wal(dir: &std::path::Path) -> WalConfig {
        WalConfig {
            log_dir: dir.to_path_buf(),
            ..WalConfig::test_config()
        }
    }

    fn apis(adapter: Arc<WalStorageAdapter>) -> (prkdb::PrkDb, IndexedStorage<Shared>) {
        let db = prkdb::PrkDb::builder()
            .with_storage(Shared(adapter.clone()))
            .build()
            .unwrap();
        (db, IndexedStorage::new(Arc::new(Shared(adapter))))
    }

    fn refused(err: impl std::fmt::Display) {
        let text = err.to_string();
        assert!(
            text.contains("enc_item") && text.contains("bincode") && text.contains("JSON"),
            "{text}"
        );
    }

    /// A collection `CollectionHandle` allocated (bincode) refuses `IndexedStorage` (JSON)
    /// writes, on the first write and with the type's id cached, and after a reopen.
    #[tokio::test(flavor = "multi_thread")]
    async fn indexed_storage_cannot_write_a_collection_handle_collection() {
        let dir = tempfile::tempdir().unwrap();
        {
            let (db, indexed) = apis(Arc::new(WalStorageAdapter::new(wal(dir.path())).unwrap()));
            db.collection::<Item>().put(item(1)).await.unwrap();
            refused(indexed.insert(&item(2)).await.unwrap_err());
            refused(indexed.insert(&item(2)).await.unwrap_err());
            refused(indexed.delete(&item(1)).await.unwrap_err());
            db.collection::<Item>().put(item(3)).await.unwrap();
            db.storage().flush().await.unwrap();
        }
        let adapter = Arc::new(
            WalStorageAdapter::open_async(wal(dir.path()))
                .await
                .unwrap(),
        );
        let (db, indexed) = apis(adapter);
        refused(indexed.insert(&item(4)).await.unwrap_err());
        assert_eq!(
            db.collection::<Item>().get(&3).await.unwrap(),
            Some(item(3))
        );
    }

    /// And the other way: a collection `IndexedStorage` allocated (JSON) refuses
    /// `CollectionHandle` (bincode) writes, warm and after a reopen.
    #[tokio::test(flavor = "multi_thread")]
    async fn collection_handle_cannot_write_an_indexed_storage_collection() {
        let dir = tempfile::tempdir().unwrap();
        {
            let (db, indexed) = apis(Arc::new(WalStorageAdapter::new(wal(dir.path())).unwrap()));
            indexed.insert(&item(1)).await.unwrap();
            refused(db.collection::<Item>().put(item(2)).await.unwrap_err());
            refused(db.collection::<Item>().put(item(2)).await.unwrap_err());
            indexed.insert(&item(3)).await.unwrap();
            // A delete would leave the index entries of the record behind.
            refused(db.collection::<Item>().delete(&1).await.unwrap_err());
            refused(
                db.collection::<Item>()
                    .delete_batch(vec![1])
                    .await
                    .unwrap_err(),
            );
            assert_eq!(indexed.get::<Item>(&1).await.unwrap(), Some(item(1)));
            indexed.inner().flush().await.unwrap();
        }
        let adapter = Arc::new(
            WalStorageAdapter::open_async(wal(dir.path()))
                .await
                .unwrap(),
        );
        let (db, indexed) = apis(adapter);
        refused(db.collection::<Item>().put(item(4)).await.unwrap_err());
        assert_eq!(indexed.get::<Item>(&3).await.unwrap(), Some(item(3)));
    }
}
