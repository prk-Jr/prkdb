use prkdb::indexed_storage::IndexedStorage;
use prkdb::storage::{config::StorageConfig, WalStorageAdapter};
use prkdb_core::probe::{self, Event::*};
use prkdb_core::wal::{SyncMode, WalConfig};
use prkdb_macros::Collection;
use prkdb_types::storage::StorageAdapter;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

#[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
struct Row {
    #[id]
    id: u64,
    #[index]
    name: String,
    data: Vec<u8>,
}

fn open(dir: &std::path::Path, mode: SyncMode, capacity: usize) -> Arc<WalStorageAdapter> {
    let wal = WalConfig {
        log_dir: dir.into(),
        sync_mode: mode,
        ..WalConfig::test_config()
    };
    let config = StorageConfig {
        wal,
        cache_capacity: capacity,
        ..StorageConfig::new(dir.to_path_buf())
    };
    Arc::new(WalStorageAdapter::new_with_config(config).unwrap())
}

fn main() {
    for mode in ["fast", "durable"] {
        for len in [100, 1024] {
            check(mode, len);
        }
    }
}
fn check(label: &str, len: usize) {
    let mode = match label {
        "fast" => SyncMode::Fast,
        "durable" => SyncMode::Durable,
        _ => panic!(),
    };
    let n = 16u64;
    let mut traces = Vec::with_capacity(n as usize);
    let warm = 1000u64;
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let snap = tempfile::tempdir().unwrap();
    let adapter = open(dir.path(), mode, 4096);
    let store = IndexedStorage::new(adapter.clone());
    let make = |id| Row {
        id,
        name: format!("name-{}", id % 1000),
        data: (0..len).map(|i| i as u8).collect(),
    };
    let mut row = make(0u64);
    for i in 1..=warm {
        rt.block_on(store.insert(&make(i))).unwrap();
    }
    probe::reset();
    for id in warm + 1..=warm + n {
        probe::mark(Start);
        row.id = id;
        row.name = format!("name-{}", id % 1000);
        rt.block_on(store.insert(&row)).unwrap();
        probe::mark(Returned);
        probe::validate(prkdb_core::CANDIDATE).unwrap();
        if probe::TIMED {
            traces.push((id, probe::snapshot()));
        }
        probe::reset();
    }

    rt.block_on(verify_postings(&store, &make, warm + n));
    rt.block_on(adapter.flush()).unwrap();
    rt.block_on(store.save_indexes(snap.path().join("idx")))
        .unwrap();
    let before = rt.block_on(adapter.scan_prefix(b"")).unwrap();
    drop(store);
    drop(adapter);
    let adapter = open(dir.path(), mode, 4096);
    let store = IndexedStorage::new(adapter.clone());
    rt.block_on(async {
        store.load_indexes(snap.path().join("idx")).await.unwrap();
        let raw = adapter.scan_prefix(b"").await.unwrap();
        let collect = |v: Vec<(Vec<u8>, Vec<u8>)>| {
            v.into_iter().collect::<std::collections::BTreeMap<_, _>>()
        };
        assert_eq!(collect(before), collect(raw.clone()));
        let bytes = raw
            .into_iter()
            .filter(|(_, v)| serde_json::from_slice::<Row>(v).is_ok())
            .map(|(_, v)| v)
            .collect::<std::collections::BTreeSet<_>>();
        assert_eq!(bytes.len(), (warm + n) as usize);
        for id in 1..=warm + n {
            assert!(bytes.contains(&serde_json::to_vec(&make(id)).unwrap()));
            assert_eq!(store.get::<Row>(&id).await.unwrap(), Some(make(id)));
        }
        verify_postings(&store, &make, warm + n).await;
    });
    for (id, times) in traces {
        println!("sample {label} {len} {id} {times:?}");
    }
    println!("validated {label} {len} {n}");
}

async fn verify_postings(
    store: &IndexedStorage<WalStorageAdapter>,
    make: &impl Fn(u64) -> Row,
    count: u64,
) {
    for k in 0..1000 {
        let mut rows = store
            .query_by::<Row>("name", &format!("name-{k}"))
            .await
            .unwrap();
        rows.sort_by_key(|r| r.id);
        let want = (1..=count)
            .filter(|i| i % 1000 == k)
            .map(make)
            .collect::<Vec<_>>();
        assert_eq!(rows, want);
    }
}
