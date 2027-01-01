//! Distributed writes across a real multi-node Raft cluster.
//!
//! # These assertions used to be vacuous
//!
//! `test_raft_leader_election` computed `nodeN_is_leader` as
//! `nodeN.get_leader().await.is_some()` and asserted that at least one was true.
//! `get_leader()` returns `Some(local_id)` when the node leads **and the known leader's id
//! otherwise**, so it is `Some` on every follower as well. The assertion therefore held as
//! soon as any node learned of any leader — and would have held against an implementation
//! that elected three leaders at once.
//!
//! `test_raft_propose` was weaker still: it matched on `propose()` and printed the error on
//! failure without failing the test, so a cluster that accepted nothing still passed.
//!
//! Both now use [`InProcessCluster`], which asks each node whether *it* leads and pairs the
//! answer with the node's term.

mod helpers;

use helpers::in_process_cluster::InProcessCluster;
use std::time::Duration;

/// Exactly one leader, in exactly one term.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_three_node_cluster_elects_exactly_one_leader() {
    let cluster = InProcessCluster::new(3).await.expect("cluster starts");

    let mut seen = std::collections::BTreeMap::new();
    let mut sample = Vec::new();
    // Observe safety throughout the original election window. An older term's
    // leader does not establish liveness in the current term.
    let (leader, leaders) = tokio::time::timeout(Duration::from_secs(15), async {
        let mut ticks = tokio::time::interval(Duration::from_millis(25));
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            ticks.tick().await;
            sample = cluster.election_observations().await;
            if let Some(result) = election_result(&sample, &mut seen).expect("election safety") {
                break result;
            }
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!("no current-term leader in 15s, last sample {sample:?}, leaders by term {seen:?}")
    });
    assert_eq!(
        leaders.len(),
        1,
        "expected exactly one leader in the current term, found {leaders:?}"
    );
    assert_eq!(
        leaders[0], leader,
        "the self-reported leader must match its node id, sample {sample:?}"
    );
}

/// A proposal commits and its effect is visible on every node.
///
/// The previous version treated a failed `propose` as acceptable and printed it. Commit is
/// the property that matters: a proposal that is appended locally and never replicated is
/// indistinguishable from a lost write.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_proposal_commits_and_replicates() {
    let cluster = InProcessCluster::new(3).await.expect("cluster starts");
    cluster
        .await_leader(Duration::from_secs(15))
        .await
        .expect("a leader is elected");

    cluster
        .put(b"users:proposed", b"value")
        .await
        .expect("the leader must accept and commit a proposal");

    // Commit acknowledges a majority; the last node applies shortly after.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while tokio::time::Instant::now() < deadline {
        if cluster.all_nodes_have(b"users:proposed", b"value").await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!(
        "a committed proposal did not reach every node within 10s: {:?}",
        cluster.replication_report(b"users:proposed").await
    );
}

/// Writes to different keys all commit and are all visible. Guards against a routing bug
/// that would silently drop everything but the first key.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn many_keys_all_commit() {
    let cluster = InProcessCluster::new(3).await.expect("cluster starts");
    cluster
        .await_leader(Duration::from_secs(15))
        .await
        .expect("a leader is elected");

    let pairs: Vec<(Vec<u8>, Vec<u8>)> = (0..10)
        .map(|i| {
            (
                format!("users:k{i}").into_bytes(),
                format!("v{i}").into_bytes(),
            )
        })
        .collect();

    for (key, value) in &pairs {
        cluster
            .put(key, value)
            .await
            .unwrap_or_else(|e| panic!("committing {}: {e}", String::from_utf8_lossy(key)));
    }

    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    wait_for_committed_keys(&cluster, &pairs, deadline)
        .await
        .unwrap_or_else(|message| panic!("{message}"));
}

async fn wait_for_committed_keys(
    cluster: &InProcessCluster,
    pairs: &[(Vec<u8>, Vec<u8>)],
    deadline: tokio::time::Instant,
) -> Result<(), String> {
    loop {
        let mut missing = None;
        for (key, value) in pairs {
            if !cluster.all_nodes_have(key, value).await {
                missing = Some((key, value));
                break;
            }
        }
        let Some((key, expected)) = missing else {
            return Ok(());
        };
        if tokio::time::Instant::now() >= deadline {
            return Err(format!(
                "not every committed key reached every node within 15s; key={}, expected={expected:?}, replicas after deadline: {:?}",
                String::from_utf8_lossy(key),
                cluster.replication_report(key).await
            ));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn missing_key_reports_every_replica_at_the_deadline() {
    let cluster = InProcessCluster::new(3).await.expect("cluster starts");
    let pairs = [(b"users:missing".to_vec(), b"expected".to_vec())];
    let error = wait_for_committed_keys(&cluster, &pairs, tokio::time::Instant::now())
        .await
        .expect_err("an unwritten key cannot have replicated");
    assert!(error.contains("users:missing"), "{error}");
    for id in cluster.node_ids() {
        assert!(error.contains(&format!("node {id} ")), "{error}");
    }
    for field in ["term=", "commit=", "applied=", "value="] {
        assert_eq!(error.matches(field).count(), 3, "{error}");
    }
}

#[cfg(feature = "chaos")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restart_reports_an_occupied_peer_address_before_replacing_the_node() {
    let cluster = InProcessCluster::new(3).await.unwrap();
    let id = cluster.await_leader(Duration::from_secs(15)).await.unwrap();
    let addr = cluster.peer_address(id).unwrap();
    // Hold this exact address through the restart.
    cluster.stop_node(id).await;
    let _occupied = tokio::net::TcpListener::bind(addr).await.unwrap();
    let err = cluster.restart_node(id).await.unwrap_err();
    assert_eq!(
        err.downcast_ref::<std::io::Error>().unwrap().kind(),
        std::io::ErrorKind::AddrInUse
    );
    assert!(cluster.read_local(id, b"missing").await.is_err());
}

use prkdb::raft::RaftState;

// Node, term before role, role, reported leader, term after role.
type Observation = (u64, u64, RaftState, Option<u64>, u64);

fn election_result(
    sample: &[Observation],
    seen: &mut std::collections::BTreeMap<u64, u64>,
) -> anyhow::Result<Option<(u64, Vec<u64>)>> {
    let current = sample.iter().map(|o| o.4).max();
    let mut leaders = Vec::new();
    let mut reported = None;
    let mut changed = false;
    for &(id, before, role, leader, after) in sample {
        if before != after {
            changed = true;
            continue;
        }
        if role != RaftState::Leader {
            continue;
        }
        if let Some(previous) = seen.insert(after, id) {
            anyhow::ensure!(
                previous == id,
                "term {after} has leaders {previous} and {id}, sample {sample:?}"
            );
        }
        if Some(after) == current {
            leaders.push(id);
            reported = leader;
        }
    }
    if changed || leaders.is_empty() {
        return Ok(None);
    }
    let id = reported
        .ok_or_else(|| anyhow::anyhow!("leader did not identify itself, sample {sample:?}"))?;
    Ok(Some((id, leaders)))
}

#[test]
fn election_needs_a_leader_in_the_highest_observed_term() {
    use RaftState::*;
    let mut seen = std::collections::BTreeMap::new();
    let mut sample = [
        (1, 7, Leader, Some(1), 7),
        (2, 8, Candidate, None, 8),
        (3, 8, Follower, Some(2), 8),
    ];
    assert_eq!(election_result(&sample, &mut seen).unwrap(), None);
    sample[1] = (2, 8, Leader, Some(2), 8);
    assert_eq!(
        election_result(&sample, &mut seen).unwrap(),
        Some((2, vec![2]))
    );
    // A second leader in the same term is unsafe even across observations.
    sample[1] = (2, 8, Follower, Some(3), 8);
    sample[2] = (3, 8, Leader, Some(3), 8);
    assert!(election_result(&sample, &mut seen).is_err());
}

#[test]
fn election_rejects_competing_leaders_and_discards_torn_observations() {
    use RaftState::*;
    let mut seen = std::collections::BTreeMap::new();
    let mut sample = [(1, 7, Leader, Some(1), 8), (2, 8, Leader, Some(2), 8)];
    assert_eq!(election_result(&sample, &mut seen).unwrap(), None);
    sample[0] = (1, 8, Leader, Some(1), 8);
    assert!(election_result(&sample, &mut seen).is_err());
}
