use async_trait::async_trait;
use prkdb_types::{
    codec::{decode, MAX_RECORD_BYTES},
    collection::default_persisted_name,
    error::StorageError,
    storage::{ChangeCursor, StorageAdapter},
};

struct ReadOnly;

#[async_trait]
impl StorageAdapter for ReadOnly {
    async fn get(&self, _: &[u8]) -> Result<Option<Vec<u8>>, StorageError> {
        unreachable!()
    }
    async fn put(&self, _: &[u8], _: &[u8]) -> Result<(), StorageError> {
        unreachable!()
    }
    async fn delete(&self, _: &[u8]) -> Result<(), StorageError> {
        unreachable!()
    }
    async fn scan_prefix(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>, StorageError> {
        Ok([b"a1", b"a2", b"b1"]
            .into_iter()
            .filter(|key| key.starts_with(prefix))
            .map(|key| (key.to_vec(), vec![]))
            .collect())
    }
}

#[tokio::test]
async fn contract_default_count_uses_matching_rows() {
    assert_eq!(ReadOnly.count_prefix(b"a").await.unwrap(), 2);
    assert_eq!(ReadOnly.count_prefix(b"z").await.unwrap(), 0);
}

#[tokio::test]
async fn contract_unsupported_checked_feeds_fail_closed() {
    let cursor = ChangeCursor::default();
    for result in [
        ReadOnly.get_changes_checked(cursor).await,
        ReadOnly.changes_in_collection_checked("a", cursor).await,
    ] {
        assert!(matches!(result, Err(StorageError::BackendError(_))));
    }
}

#[test]
fn contract_existing_separator_after_acronym_is_preserved_once() {
    assert_eq!(
        default_persisted_name("example::HTTP_Server"),
        "http_server"
    );
}

#[test]
fn contract_record_limit_includes_exact_ceiling() {
    let bytes = vec![0; MAX_RECORD_BYTES + 1];
    assert_eq!(decode::<u8>(&bytes[..MAX_RECORD_BYTES]).unwrap(), (0, 1));
    assert!(matches!(
        decode::<u8>(&bytes),
        Err(bincode::error::DecodeError::LimitExceeded)
    ));
}
