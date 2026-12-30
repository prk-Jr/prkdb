//! Diagnostic only: one indexed insert under Callgrind, the gate's record shape.
//! `insert_cost CASE` checks the result. `insert_cost CASE measure` exits right after the
//! insert, for `--toggle-collect='*measured_insert*'`: on arm64 Callgrind misses the
//! function's return and would go on to count the checks and the teardown.
use prkdb::{indexed_storage::IndexedStorage, storage::InMemoryAdapter};
use prkdb_macros::Collection;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

#[derive(Collection, Serialize, Deserialize, Clone, Debug, PartialEq)]
struct IaiIndexedRecord {
    #[id]
    id: u64,
    #[index]
    name: String,
    data: Vec<u8>,
}

#[inline(never)]
fn measured_insert(
    rt: &tokio::runtime::Runtime,
    db: &IndexedStorage<InMemoryAdapter>,
    row: &IaiIndexedRecord,
) {
    rt.block_on(db.insert(std::hint::black_box(row))).unwrap();
}

fn main() {
    let case = std::env::args().nth(1).unwrap();
    // Records already stored; the payload is the gate's 1 KiB or none.
    let (prior, len) = match case.as_str() {
        "cold" => (0, 1024),
        "cold-empty" => (0, 0),
        "second" => (1, 1024),
        "warm" => (5_000, 1024),
        "warm-empty" => (5_000, 0),
        _ => panic!("unknown case"),
    };
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let db = IndexedStorage::new(Arc::new(InMemoryAdapter::new()));
    let record = |id: u64| IaiIndexedRecord {
        id,
        name: if id == 1 { "bench-record".into() } else { format!("n{id}") },
        data: vec![b'x'; len],
    };
    for id in 2..2 + prior {
        rt.block_on(db.insert(&record(id))).unwrap();
    }
    let row = record(1);
    measured_insert(&rt, &db, &row);
    if std::env::args().nth(2).as_deref() == Some("measure") {
        std::process::exit(0);
    }
    assert_eq!(rt.block_on(db.get::<IaiIndexedRecord>(&1)).unwrap().as_ref(), Some(&row));
    assert_eq!(rt.block_on(db.query_by::<IaiIndexedRecord>("name", &row.name)).unwrap(), [row]);
}
