#[path = "../benches/support/stream_recovery.rs"]
mod stream_recovery;

use stream_recovery::{measure, verdict, GIB_RECORDS};

#[tokio::test]
async fn reopen_pair_includes_the_partial_last_batch_and_alternates_order() {
    let rows = measure(1001, 2).await;
    assert_eq!(rows.len(), 2);
    assert!(rows[0].keyed_first);
    assert!(!rows[1].keyed_first);
    for row in rows {
        assert_eq!(row.records, 1001);
        assert!(row.keyed_ns > 0 && row.stream_ns > 0);
    }
}

#[test]
fn only_complete_gib_pairs_can_decide_t5() {
    assert_eq!(GIB_RECORDS * 1024, 1 << 30);
    assert_eq!(verdict(1001, 10, 5), "UNJUDGEABLE");
    assert_eq!(verdict(GIB_RECORDS, 0, 0), "UNJUDGEABLE");
    assert_eq!(verdict(GIB_RECORDS, 10, 10), "PASS");
    assert_eq!(verdict(GIB_RECORDS, 10, 11), "MISS");
}
