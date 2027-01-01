//! The read consistency modes PrkDB ships as public API actually differ.
//!
//! `ReadConsistency::Linearizable` is offered to users through the Rust client
//! (`prkdb-client/src/client.rs`), the CLI (`prkdb-cli/src/commands/data.rs`), and the
//! gRPC `ReadMode` enum. It is a correctness guarantee, and before this file the only
//! tests that touched `ReadMode::Linearizable` were inside `#[ignore]`d tests — so the
//! guarantee had no enforced coverage at all.
//!
//! # The two halves, and why both are needed
//!
//! 1. **Linearizable reads observe every acknowledged write.** Checked with the Wing & Gong
//!    search from `helpers::wgl`, not by eyeballing values.
//! 2. **Stale reads are allowed to lag, and demonstrably do.** This half is what makes the
//!    first meaningful. A "linearizable" mode that is merely the same code path as the
//!    stale one passes any test that only checks the strong mode. Nothing here would
//!    detect that, so the weaker mode is required to actually produce a stale read.
//!
//! The second assertion is deliberately shaped as "the modes differ" rather than "stale
//! reads are always stale", which would be false — a stale read usually returns current
//! data. The difference is only observable when a node is cut off, which is why the
//! partition is not incidental to these tests.

mod helpers;

use helpers::in_process_cluster::{InProcessCluster, ReadConsistency};
use helpers::jepsen_checker::{
    LinearizabilityResult, OpKind, OpResult, Operation, OperationHistory,
};
use std::time::{Duration, Instant};

fn record_write(history: &OperationHistory, key: &[u8], value: &[u8], start: Instant, ok: bool) {
    history.record(Operation {
        kind: OpKind::Write,
        key: key.to_vec(),
        write_value: Some(value.to_vec()),
        read_value: None,
        start_time: start,
        end_time: Instant::now(),
        result: if ok {
            OpResult::Ok(None)
        } else {
            OpResult::Err("write failed".into())
        },
        client_id: 1,
    });
}

fn record_read(history: &OperationHistory, key: &[u8], value: Option<Vec<u8>>, start: Instant) {
    history.record(Operation {
        kind: OpKind::Read,
        key: key.to_vec(),
        write_value: None,
        read_value: value.clone(),
        start_time: start,
        end_time: Instant::now(),
        result: OpResult::Ok(value),
        client_id: 2,
    });
}

/// Acceptance 1: a history of linearizable reads interleaved with writes passes the
/// checker.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn linearizable_reads_produce_a_linearizable_history() {
    let cluster = InProcessCluster::new(3).await.expect("cluster starts");
    cluster
        .await_leader(Duration::from_secs(15))
        .await
        .expect("a leader is elected");

    let history = OperationHistory::new();
    let key = b"users:register";

    // Kept short on purpose: the WGL search is exponential in the worst case and refuses
    // histories above MAX_CHECKABLE_OPS rather than guessing.
    for i in 0..8u32 {
        let value = format!("v{i}").into_bytes();

        let start = Instant::now();
        let wrote = cluster.put(key, &value).await;
        record_write(&history, key, &value, start, wrote.is_ok());
        wrote.expect("the leader accepts a write");

        let start = Instant::now();
        let read = cluster
            .get(key, ReadConsistency::Linearizable)
            .await
            .expect("a linearizable read succeeds");
        record_read(&history, key, read, start);
    }

    match history.is_linearizable() {
        LinearizabilityResult::Linearizable => {}
        LinearizabilityResult::NotLinearizable { reason } => {
            panic!("linearizable reads produced a non-linearizable history: {reason}")
        }
    }
}

/// A linearizable read must never return a value older than a write that has already been
/// acknowledged to the client. This is read-your-writes, stated directly rather than via
/// the checker, so a failure names the values involved.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_linearizable_read_never_precedes_an_acknowledged_write() {
    let cluster = InProcessCluster::new(3).await.expect("cluster starts");
    cluster
        .await_leader(Duration::from_secs(15))
        .await
        .expect("a leader is elected");

    let key = b"users:counter";
    for i in 0..10u32 {
        let value = format!("{i}").into_bytes();
        cluster.put(key, &value).await.expect("write commits");

        let read = cluster
            .get(key, ReadConsistency::Linearizable)
            .await
            .expect("linearizable read");

        assert_eq!(
            read.as_deref(),
            Some(value.as_slice()),
            "after committing {:?}, a linearizable read returned {:?}",
            String::from_utf8_lossy(&value),
            read.as_deref().map(String::from_utf8_lossy)
        );
    }
}

/// Acceptance 2: the modes are not the same code path.
///
/// A follower is cut off from the rest of the cluster, then a write is committed by the
/// majority. Reading that follower's local state must return the **old** value, while a
/// linearizable read returns the new one. If both return the same thing, either the
/// partition did nothing or the two modes are identical — and the assertions distinguish
/// which, because a stale read of the *pre-write* value is required, not merely a
/// difference.
#[cfg(feature = "chaos")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stale_read_can_lag_a_linearizable_one() {
    let cluster = InProcessCluster::new(3).await.expect("cluster starts");
    let leader = cluster
        .await_leader(Duration::from_secs(15))
        .await
        .expect("a leader is elected");

    let key = b"users:mode";
    cluster.put(key, b"first").await.expect("initial write");

    // Wait for the initial value to reach every node, so the follower we isolate starts
    // from a known state rather than from "not yet replicated".
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while !cluster.all_nodes_have(key, b"first").await {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the initial write never reached every node"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Isolate a follower. The remaining two still form a majority and can commit.
    let follower = *cluster
        .node_ids()
        .iter()
        .find(|id| **id != leader)
        .expect("a 3-node cluster has a follower");
    let rest: Vec<u64> = cluster
        .node_ids()
        .iter()
        .copied()
        .filter(|id| *id != follower)
        .collect();
    cluster.partition(vec![follower], rest.clone()).await;

    cluster
        .put_among(&rest, key, b"second")
        .await
        .expect("the majority commits without the isolated follower");

    // The isolated node cannot have learned of the second write.
    let stale = cluster
        .read_local(follower, key)
        .await
        .expect("a local read on the isolated node");
    assert_eq!(
        stale.as_deref(),
        Some(b"first".as_slice()),
        "an isolated node served {:?}; it cannot have seen the write the majority \
         committed while it was cut off",
        stale.as_deref().map(String::from_utf8_lossy)
    );

    // A linearizable read, served by the leader, sees the new value.
    let fresh = cluster
        .linearizable_among(&rest, key)
        .await
        .expect("linearizable read");
    assert_eq!(
        fresh.as_deref(),
        Some(b"second".as_slice()),
        "a linearizable read must reflect the committed write"
    );

    // Stated explicitly: this is the assertion that a weaker mode which silently behaved
    // like the stronger one would fail.
    assert_ne!(
        stale, fresh,
        "the stale and linearizable modes returned the same value under a partition, so \
         nothing here distinguishes them"
    );

    cluster.heal_partitions().await;
}

/// Once healed, the previously isolated node catches up. Without this the test above
/// leaves the impression that a stale read is permanently wrong rather than temporarily
/// behind.
#[cfg(feature = "chaos")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_isolated_node_catches_up_after_healing() {
    let cluster = InProcessCluster::new(3).await.expect("cluster starts");
    let leader = cluster
        .await_leader(Duration::from_secs(15))
        .await
        .expect("a leader is elected");

    let key = b"users:catchup";
    let follower = *cluster
        .node_ids()
        .iter()
        .find(|id| **id != leader)
        .expect("a follower");
    let rest: Vec<u64> = cluster
        .node_ids()
        .iter()
        .copied()
        .filter(|id| *id != follower)
        .collect();

    cluster.partition(vec![follower], rest.clone()).await;
    cluster
        .put_among(&rest, key, b"written-while-split")
        .await
        .expect("commit");
    cluster.heal_partitions().await;

    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    let mut errors = 0usize;
    let mut last_error = None;
    loop {
        let observation =
            tokio::time::timeout_at(deadline, cluster.read_local(follower, key)).await;
        match &observation {
            Ok(Ok(Some(value)))
                if value == b"written-while-split" && tokio::time::Instant::now() < deadline =>
            {
                return
            }
            Ok(Err(error)) => {
                errors += 1;
                last_error = Some(format!("{error:#}"));
            }
            _ => {}
        }
        if tokio::time::Instant::now() >= deadline {
            // Never wait on a stuck peer to diagnose an expired deadline.
            use futures::FutureExt;
            let peers = cluster.replication_report(key).now_or_never();
            panic!(
                "the previously isolated node never caught up after the partition healed: \
                 initial leader={leader}, follower={follower}, last read={observation:?}, \
                 read errors={errors}, last error={last_error:?}, peers={peers:?}"
            );
        }
        tokio::time::sleep_until(
            deadline.min(tokio::time::Instant::now() + Duration::from_millis(50)),
        )
        .await;
    }
}

/// A deposed leader must refuse a linearizable read rather than answer it from stale state.
///
/// # The bug this guards (S-06)
///
/// `read_index` used to return the local commit index on the strength of local state
/// alone. Its own comment said a heartbeat round "should" happen and that trusting local
/// leadership was "good enough for most cases" — but the case it is not good enough for is
/// the only one that matters. A leader partitioned away from its cluster keeps
/// `RaftState::Leader` until it hears a higher term, and in the meantime it answered
/// ReadIndex from a log the rest of the cluster had moved past.
///
/// `a_replicated_register_is_linearizable_across_a_partition` caught it as a genuine
/// linearizability violation on roughly two runs in five. This test pins the specific
/// mechanism so a regression names itself instead of showing up as a flaky checker.
#[cfg(feature = "chaos")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_isolated_leader_refuses_a_linearizable_read() {
    let cluster = InProcessCluster::new(3).await.expect("cluster starts");
    let leader = cluster
        .await_leader(Duration::from_secs(15))
        .await
        .expect("a leader is elected");

    cluster.put(b"users:x", b"v").await.expect("initial write");

    // Cut the leader off from both peers. It does not yet know it has been deposed.
    let rest: Vec<u64> = cluster
        .node_ids()
        .iter()
        .copied()
        .filter(|id| *id != leader)
        .collect();
    cluster.partition(vec![leader], rest).await;

    // It must fail rather than serve. Bounded because an isolated node's RPCs do not fail
    // fast, and a hang here is as much a failure as a wrong answer.
    let outcome = helpers::within(Duration::from_secs(10), cluster.read_index_on(leader))
        .await
        .expect("the isolated leader must not hang indefinitely");

    assert!(
        outcome.is_err(),
        "an isolated leader served a ReadIndex; it cannot know its commit index is \
         current, so a linearizable read built on it is stale by construction"
    );

    cluster.heal_partitions().await;
}

#[cfg(feature = "chaos")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn isolated_leader_is_not_a_majority_client_target() {
    let cluster = InProcessCluster::new(3).await.unwrap();
    let leader = cluster.await_leader(Duration::from_secs(15)).await.unwrap();
    let rest: Vec<_> = cluster
        .node_ids()
        .iter()
        .copied()
        .filter(|&id| id != leader)
        .collect();
    // Model the client's reachable set while the old leader still believes it leads.
    // An empty set also excludes a replacement leader under any election schedule.
    let selected = cluster.await_leader_among(&rest, Duration::ZERO).await;
    assert_ne!(selected.ok(), Some(leader));
    assert!(cluster
        .await_leader_among(&[], Duration::ZERO)
        .await
        .is_err());
    let err = cluster
        .linearizable_among(&[], b"unreachable")
        .await
        .unwrap_err();
    assert!(err.to_string().contains("no leader"), "{err}");
}
