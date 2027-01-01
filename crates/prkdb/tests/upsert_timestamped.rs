use prkdb::{indexed_storage::IndexedStorage, storage::InMemoryAdapter};
use prkdb_macros::Collection;
use prkdb_types::Timestamped;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

#[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
struct Document {
    #[id]
    id: u64,
    #[index]
    owner: u64,
    revision: u64,
    created: u64,
    updated: u64,
}

impl Timestamped for Document {
    fn created_at(&self) -> u64 {
        self.created
    }
    fn updated_at(&self) -> u64 {
        self.updated
    }
    fn set_created_at(&mut self, timestamp: u64) {
        self.created = timestamp;
    }
    fn set_updated_at(&mut self, timestamp: u64) {
        self.updated = timestamp;
    }

    // Distinct deterministic times let the test distinguish both callbacks
    // even when the two writes finish in the same second.
    fn init_timestamps(&mut self) {
        self.set_created_at(10);
        self.set_updated_at(10);
    }

    fn touch(&mut self) {
        self.set_updated_at(20);
    }
}

#[tokio::test]
async fn timestamped_upsert_reports_and_persists_insert_then_update() {
    let db = IndexedStorage::new(Arc::new(InMemoryAdapter::new()));
    let mut doc = Document {
        id: 7,
        owner: 3,
        revision: 1,
        created: 0,
        updated: 0,
    };

    assert!(!db.upsert_timestamped(&mut doc).await.unwrap());
    assert_eq!((doc.created, doc.updated), (10, 10));
    assert_eq!(db.get::<Document>(&7).await.unwrap(), Some(doc.clone()));

    doc.revision = 2;
    assert!(db.upsert_timestamped(&mut doc).await.unwrap());
    assert_eq!((doc.created, doc.updated), (10, 20));
    assert_eq!(db.get::<Document>(&7).await.unwrap(), Some(doc));
}
