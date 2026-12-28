//! Include the original modules without linking the production global allocator.
//! The production crate runs their own tests with its original module paths.
mod count;
#[cfg(not(test))]
mod phase;

#[cfg(not(test))]
#[path = "../../../crates/prkdb/src/catalog.rs"]
pub mod catalog;
#[cfg(not(test))]
#[path = "../../../crates/prkdb/src/keys.rs"]
pub mod keys;
#[cfg(not(test))]
#[path = "../../../crates/prkdb/src/storage/in_memory.rs"]
pub mod storage;

#[cfg(not(test))]
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct Orders(u64);
#[cfg(not(test))]
impl prkdb_types::collection::Collection for Orders {
    type Id = u64;
    fn id(&self) -> &u64 {
        &self.0
    }
}

#[cfg(not(test))]
fn main() {
    use catalog::{Catalog, ValueEncoding};
    use std::sync::Arc;
    let mut args = std::env::args().skip(1);
    let n: usize = args.next().unwrap().parse().unwrap();
    let catalogs: usize = args.next().map_or(1, |arg| arg.parse().unwrap());
    assert!(args.next().is_none());
    assert!(catalogs == 1 || (n == 0 && catalogs == 64));
    assert!(matches!(n, 0 | 1 | 2 | 64));
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let names: Vec<_> = (0..n)
        .map(|i| {
            if i == 0 {
                "orders".to_owned()
            } else {
                format!("orders_{i}")
            }
        })
        .collect();
    // Reserve reporting space before starting. Run one cell per process so
    // an earlier registration cannot pay for registry initialization.
    let mut rows = Vec::with_capacity(12);
    rt.block_on(async {
        let mut stores = Vec::with_capacity(if catalogs > 1 { catalogs } else { 0 });
        let mut empty = Vec::with_capacity(stores.capacity());
        count::reset_peak();
        rows.push(("start", count::snapshot()));
        let mut record = |name, label: &std::ffi::CStr| {
            phase::end(label);
            rows.push((name, count::snapshot()));
            phase::begin();
        };
        phase::begin();
        if catalogs > 1 {
            stores.extend((0..catalogs).map(|_| Arc::new(storage::InMemoryAdapter::new())));
            record("storage", c"prkdb-storage");
            empty.extend(
                stores
                    .iter()
                    .map(|store| Catalog::new(store.clone(), vec![])),
            );
            assert_eq!(empty.len(), catalogs);
            record("catalog", c"prkdb-catalog");
            empty.clear();
            record("drop_catalog", c"prkdb-drop_catalog");
            stores.clear();
            record("drop_storage", c"prkdb-drop_storage");
            return;
        }
        let store = Arc::new(storage::InMemoryAdapter::new());
        record("storage", c"prkdb-storage");
        let cat = Catalog::new(store.clone(), vec![]);
        record("catalog", c"prkdb-catalog");
        if n > 0 {
            let first = cat
                .id_for_encoded::<Orders>(ValueEncoding::Json)
                .await
                .unwrap();
            record("first", c"prkdb-first");
            assert_eq!(cat.id_for::<Orders>().await.unwrap(), first);
            record("typed_hit", c"prkdb-typed_hit");
        }
        if n > 1 {
            cat.id_for_name_with(&names[1], ValueEncoding::Unspecified)
                .await
                .unwrap();
            record("second", c"prkdb-second");
        }
        for name in names.iter().skip(2) {
            cat.id_for_name(name).await.unwrap();
        }
        record("grown", c"prkdb-grown");
        drop(cat);
        record("drop_catalog", c"prkdb-drop_catalog");
        let reopened = Catalog::new(store.clone(), vec![]);
        record("reopened", c"prkdb-reopened");
        if n > 0 {
            let id = reopened.lookup_for::<Orders>().await.unwrap().unwrap();
            assert_eq!(id.0, 1);
            assert_eq!(
                reopened
                    .id_for_type(catalog::CollectionType::of::<Orders>(), "orders")
                    .await
                    .unwrap(),
                id
            );
        }
        record("reopened_lookup", c"prkdb-reopened_lookup");
        assert_eq!(reopened.list().await.unwrap().len(), n);
        for (i, name) in names.iter().enumerate() {
            let id = reopened.lookup(name).await.unwrap().unwrap();
            assert_eq!(id.0 as usize, i + 1);
            assert_eq!(reopened.name_for(id).await.unwrap().as_ref(), Some(name));
        }
        record("verified", c"prkdb-verified");
        drop(reopened);
        drop(store);
        record("drop_storage", c"prkdb-drop_storage");
    });
    let start = rows[0].1;
    let mut previous = start;
    for (phase, s) in rows {
        let allocated = s.allocated - previous.allocated;
        let freed = s.freed - previous.freed;
        assert_eq!(
            s.live - previous.live,
            i128::from(allocated) - i128::from(freed)
        );
        println!(
            "{}",
            serde_json::json!({
                "catalogs":catalogs,"names":n,"phase":phase,"allocations":s.allocations-previous.allocations,
                "releases":s.releases-previous.releases,"allocated":allocated,"freed":freed,
                "live_delta":s.live-start.live,"lifetime_peak_delta":s.peak-start.live
            })
        );
        previous = s;
    }
}
#[test]
fn count_alloc_and_free() {
    count::reset_peak();
    let before = count::snapshot();
    let buf = std::hint::black_box(vec![1u8; 8192]);
    let during = count::snapshot();
    drop(buf);
    let after = count::snapshot();
    assert!(during.live >= before.live + 8192);
    assert!(after.freed >= during.freed + 8192);
    assert!(after.peak >= during.live);
}
