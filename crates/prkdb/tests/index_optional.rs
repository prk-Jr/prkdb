//! KEY-02: `#[index(unique)]` on an `Option` field. `None` is a value like any other, so
//! **at most one record of a collection may hold `None`** (decision record
//! `docs/remediation/decisions/2026-12-29-index-guarantees.md`).

use prkdb::indexed_storage::IndexedStorage;
use prkdb::storage::{InMemoryAdapter, WalStorageAdapter};
use prkdb_core::wal::WalConfig;
use prkdb_macros::Collection;
use prkdb_types::error::StorageError;
use prkdb_types::storage::StorageAdapter;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

#[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
struct Account {
    #[id]
    id: u64,
    #[index(unique)]
    phone: Option<String>,
    note: u32,
}

fn account(id: u64, phone: Option<&str>) -> Account {
    Account {
        id,
        phone: phone.map(Into::into),
        note: 0,
    }
}

fn memory() -> IndexedStorage<InMemoryAdapter> {
    IndexedStorage::new(Arc::new(InMemoryAdapter::new()))
}

fn assert_duplicate<T: std::fmt::Debug>(result: Result<T, StorageError>) {
    let err = result.unwrap_err();
    assert!(matches!(err, StorageError::UniqueViolation { .. }), "{err}");
}

/// The id holding `phone`, read through the index.
async fn holder<S: StorageAdapter>(db: &IndexedStorage<S>, phone: Option<&str>) -> Option<u64> {
    let found = db
        .query_by::<Account>("phone", &phone.map(String::from))
        .await
        .unwrap();
    assert!(found.len() <= 1, "two holders of {phone:?}: {found:?}");
    found.first().map(|a| a.id)
}

#[tokio::test]
async fn one_record_may_hold_none() {
    let db = memory();
    db.insert(&account(1, None)).await.unwrap();
    assert_duplicate(db.insert(&account(2, None)).await);
    assert_duplicate(db.upsert(&account(2, None)).await);
    assert_eq!(db.get::<Account>(&2).await.unwrap(), None);
    assert_eq!(holder(&db, None).await, Some(1));
}

#[tokio::test]
async fn none_to_none_keeps_the_record_and_its_claim() {
    let db = memory();
    db.insert(&account(1, None)).await.unwrap();
    let edited = Account {
        note: 7,
        ..account(1, None)
    };
    db.upsert(&edited).await.unwrap();
    assert_eq!(db.get::<Account>(&1).await.unwrap(), Some(edited));
    assert_duplicate(db.upsert(&account(2, None)).await);
    assert_eq!(holder(&db, None).await, Some(1));
}

#[tokio::test]
async fn none_to_some_frees_none_and_takes_the_value() {
    let db = memory();
    db.insert(&account(1, None)).await.unwrap();
    db.upsert(&account(1, Some("a"))).await.unwrap();
    assert_eq!(holder(&db, None).await, None);
    assert_eq!(holder(&db, Some("a")).await, Some(1));
    db.insert(&account(2, None)).await.unwrap();
    assert_duplicate(db.upsert(&account(2, Some("a"))).await);
    assert_eq!(
        holder(&db, None).await,
        Some(2),
        "the refused write changed nothing"
    );
}

#[tokio::test]
async fn some_to_none_frees_the_value_and_takes_none() {
    let db = memory();
    db.insert(&account(1, Some("a"))).await.unwrap();
    db.insert(&account(2, Some("b"))).await.unwrap();
    db.upsert(&account(1, None)).await.unwrap();
    assert_eq!(holder(&db, Some("a")).await, None);
    assert_eq!(holder(&db, None).await, Some(1));
    assert_duplicate(db.upsert(&account(2, None)).await);
    assert_eq!(holder(&db, Some("b")).await, Some(2));
    db.insert(&account(3, Some("a"))).await.unwrap();
}

#[tokio::test]
async fn some_values_are_unique_and_a_record_may_keep_its_own() {
    let db = memory();
    db.insert(&account(1, Some("a"))).await.unwrap();
    assert_duplicate(db.insert(&account(2, Some("a"))).await);
    let edited = Account {
        note: 9,
        ..account(1, Some("a"))
    };
    db.upsert(&edited).await.unwrap();
    assert_eq!(db.get::<Account>(&1).await.unwrap(), Some(edited));
    // The text "null" and the empty string are values of their own, not `None`.
    db.insert(&account(2, Some("null"))).await.unwrap();
    db.insert(&account(3, Some(""))).await.unwrap();
    db.insert(&account(4, None)).await.unwrap();
    assert_eq!(holder(&db, None).await, Some(4));
}

#[tokio::test]
async fn deleting_the_holder_of_none_frees_it() {
    let db = memory();
    db.insert(&account(1, None)).await.unwrap();
    db.delete(&account(1, None)).await.unwrap();
    db.insert(&account(2, None)).await.unwrap();
    assert_eq!(holder(&db, None).await, Some(2));
}

/// Writers racing for `None`, and for one `Some`, each have exactly one winner.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_writers_of_one_optional_value_have_one_winner() {
    for phone in [None, Some("a")] {
        let db = Arc::new(memory());
        let start = Arc::new(tokio::sync::Barrier::new(16));
        let writers: Vec<_> = (0..16)
            .map(|id| {
                let (db, start) = (db.clone(), start.clone());
                tokio::spawn(async move {
                    start.wait().await;
                    (id, db.upsert(&account(id, phone)).await)
                })
            })
            .collect();
        let mut winners = Vec::new();
        for writer in writers {
            match writer.await.unwrap() {
                (id, Ok(_)) => winners.push(id),
                (_, refused) => assert_duplicate(refused),
            }
        }
        assert_eq!(winners.len(), 1, "{phone:?}: {winners:?}");
        assert_eq!(holder(&db, phone).await, Some(winners[0]));
        assert_eq!(db.all::<Account>().await.unwrap().len(), 1);
    }
}

/// Batches check `None` between their own records and against stored ones, may hand it
/// over, and a log reopened afterwards enforces the same rule.
#[tokio::test(flavor = "multi_thread")]
async fn batches_and_reopen_keep_one_none() {
    let dir = tempfile::tempdir().unwrap();
    let open = || {
        let config = WalConfig {
            log_dir: dir.path().to_path_buf(),
            ..WalConfig::test_config()
        };
        IndexedStorage::new(Arc::new(WalStorageAdapter::new(config).unwrap()))
    };
    {
        let db = open();
        assert_duplicate(db.insert_batch(&[account(1, None), account(2, None)]).await);
        assert!(db.all::<Account>().await.unwrap().is_empty());
        db.insert_batch(&[account(1, None), account(2, Some("b"))])
            .await
            .unwrap();
        assert_duplicate(
            db.upsert_batch(&[account(3, Some("c")), account(4, None)])
                .await,
        );
        // `None` moves from 1 to 2 and "b" from 2 to 1 in one write.
        let mut swap = db.transaction();
        swap.insert(&account(1, Some("b"))).unwrap();
        swap.insert(&account(2, None)).unwrap();
        swap.commit().await.unwrap();
        assert_eq!(db.all::<Account>().await.unwrap().len(), 2);
    }
    let db = open();
    assert_eq!(holder(&db, None).await, Some(2));
    assert_eq!(holder(&db, Some("b")).await, Some(1));
    assert_duplicate(db.insert(&account(3, None)).await);
    db.upsert(&account(2, Some("d"))).await.unwrap();
    db.insert(&account(3, None)).await.unwrap();
    assert_eq!(holder(&db, None).await, Some(3));
}
