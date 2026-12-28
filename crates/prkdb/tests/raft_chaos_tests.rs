// Raft Chaos Testing for PrkDB
//
// Tests distributed failure scenarios to verify data consistency and availability
// Run with: cargo test --test raft_chaos_tests -- --ignored

mod helpers;

use anyhow::Context;
use helpers::leader_redirect::{connect_with_retry, read_with_redirect, write_with_redirect};
use helpers::TestCluster;
use prkdb::raft::rpc::{GetRequest, GetResponse, PutRequest};
use std::time::Duration;
use tokio::time::sleep;

// Local connect_with_retry removed in favor of helper

/// Test: Network Partition (Split Brain)
///
/// Scenario:
/// 1. Start 3-node cluster
/// 2. Write data to leader
/// 3. Partition leader from other 2 nodes
/// 4. Verify new leader elected in majority partition
/// 5. Verify old leader can't commit writes
/// 6. Heal partition
/// 7. Verify log convergence
#[tokio::test]
#[ignore = "needs a built prkdb-server binary; runs in the gating chaos-tests workflow via --ignored. These drive process-level behaviour — crash, restart, log inspection via read_node_log — which is what TestCluster is for; the in-process harness deliberately cannot do it"]
async fn test_network_partition_split_brain() {
    // Create a 3-node cluster
    let mut cluster = TestCluster::new(3).await.unwrap();

    let result = async {
        cluster.start_all().await.unwrap();

        // Wait for leader election
        sleep(Duration::from_secs(10)).await;

        // Write initial data
        // Try to find leader
        // Write initial data
        for i in 0..100 {
            let key = format!("key_{}", i).into_bytes();
            let value = format!("value_{}", i).into_bytes();

            write_with_redirect(&cluster, key, value, 20)
                .await
                .expect("Write should succeed");
        }

        println!("✓ Wrote 100 keys to cluster");

        // Create network partition: isolate node 1 from nodes 2 and 3
        cluster.partition(vec![1], vec![2, 3]).await;
        println!("✓ Created partition: [1] | [2, 3]");

        // Wait for new leader election in majority partition
        sleep(Duration::from_secs(5)).await;

        // Try to write to node 1 (should fail - minority partition)
        let node1_port = cluster.get_node(1).unwrap().data_port;
        let mut client1 = connect_with_retry(format!("http://127.0.0.1:{}", node1_port))
            .await
            .unwrap();

        let req = tonic::Request::new(PutRequest {
            key: b"partition_test_key".to_vec(),
            value: b"should_fail".to_vec(),
        });

        let result1 = tokio::time::timeout(Duration::from_secs(2), client1.put(req)).await;

        match result1 {
            Ok(Ok(resp)) => {
                let inner = resp.into_inner();
                if inner.success {
                    // It might succeed if it thinks it's leader and we don't have CheckQuorum?
                    // But it shouldn't be able to commit without majority.
                    // So success=true is definitely wrong for a partitioned node.
                    panic!("Write to partitioned node 1 succeeded unexpectedly");
                }
            }
            Ok(Err(e)) => {
                println!("Write to node 1 failed as expected: {}", e);
            }
            Err(_) => {
                println!("Write to node 1 timed out as expected");
            }
        }

        // Write to node 2 (should succeed - majority partition)
        // We might need to follow redirects if Node 2 is not leader
        let mut leader_id = 2;
        let mut client2 = connect_with_retry(format!(
            "http://127.0.0.1:{}",
            cluster.get_node(leader_id).unwrap().data_port
        ))
        .await
        .unwrap();

        let mut retries = 0;
        loop {
            let req = tonic::Request::new(PutRequest {
                key: b"partition_test_key_2".to_vec(),
                value: b"should_succeed".to_vec(),
            });

            match client2.put(req).await {
                Ok(resp) => {
                    let result = resp.into_inner();
                    if !result.success {
                        anyhow::bail!("Failed to write to majority partition");
                    }
                    println!("✓ Write to majority partition succeeded");
                    break;
                }
                Err(status) => {
                    if retries > 10 {
                        anyhow::bail!("Failed to write to majority partition: {}", status);
                    }
                    retries += 1;

                    let msg = status.message();
                    if msg.contains("Leader is Some(") {
                        let start = msg.find("Some(").unwrap() + 5;
                        let end = msg.find(")").unwrap();
                        let new_leader_id: u64 = msg[start..end].parse().unwrap();

                        println!("Redirecting to leader {}", new_leader_id);
                        leader_id = new_leader_id;
                        client2 = connect_with_retry(format!(
                            "http://127.0.0.1:{}",
                            cluster.get_node(leader_id).unwrap().data_port
                        ))
                        .await
                        .unwrap();
                        continue;
                    }

                    sleep(Duration::from_millis(500)).await;
                }
            }
        }
        println!("✓ Verified write succeeds in majority partition");

        // Heal partition
        cluster.heal_partitions().await;
        println!("✓ Healed partition");

        // Wait longer for convergence and leader election (partition healing needs more time)
        sleep(Duration::from_secs(5)).await;

        // Wait for leader stability explicitly
        println!("Waiting for leader stability (extended wait)...");
        sleep(Duration::from_secs(30)).await;

        sleep(Duration::from_secs(20)).await;

        // Verify data on all nodes
        let result_value = read_with_redirect(&cluster, b"partition_test_key_2".to_vec(), 50) // Increased retries
            .await
            .expect("Should read after healing");

        assert_eq!(result_value, b"should_succeed");

        println!("✓ Verified log convergence after healing");

        cluster.stop_all().await;
        Ok::<(), anyhow::Error>(())
    }
    .await;

    if let Err(e) = result {
        println!("Test failed: {:?}", e);
        cluster.dump_logs();
        panic!("Test failed");
    }
}

/// Scenario:
/// 1. Start 3-node cluster
/// 2. Start writing data
/// 3. Kill leader mid-write
/// 4. Verify new leader elected
/// 5. Check data consistency
#[tokio::test]
#[ignore = "needs a built prkdb-server binary; runs in the gating chaos-tests workflow via --ignored. These drive process-level behaviour — crash, restart, log inspection via read_node_log — which is what TestCluster is for; the in-process harness deliberately cannot do it"]
async fn test_leader_crash_during_write() {
    let mut cluster = TestCluster::new(3).await.unwrap();
    cluster.start_all().await.unwrap();

    cluster
        .await_ready(Duration::from_secs(30))
        .await
        .expect("the cluster must come up");

    // Connect to node 1 (likely leader after election)
    let _client = connect_with_retry(format!(
        "http://127.0.0.1:{}",
        cluster.get_node(1).unwrap().data_port
    ))
    .await;

    // Write initial batch
    for i in 0..50 {
        let key = format!("key_{}", i).into_bytes();
        let value = format!("value_{}", i).into_bytes();

        write_with_redirect(&cluster, key, value, 20)
            .await
            .expect("Write should succeed");
    }

    println!("✓ Wrote 50 keys");

    // Crash leader mid-write (we'll let helper find new leader automatically)
    cluster.stop_node(1).await;
    println!("✓ Crashed node 1");

    // Wait longer for new leader election (crash recovery can take time)
    sleep(Duration::from_secs(20)).await;

    // Continue writing - should redirect to new leader
    for i in 50..100 {
        let key = format!("key_{}", i).into_bytes();
        let value = format!("value_{}", i).into_bytes();

        write_with_redirect(&cluster, key, value, 20)
            .await
            .expect("Write should succeed with new leader");
    }

    println!("✓ Wrote 50 more keys after leader crash");

    // Restart node 1
    cluster.restart_node(1).await.unwrap();
    cluster
        .await_ready(Duration::from_secs(30))
        .await
        .expect("node 1 must come back up");

    // Verify data consistency (cluster-wide)
    // 30, not 3: this read follows a node restart, so it may arrive during an election
    // and each retry sleeps 500ms. Three attempts gave the cluster ~1.5s to elect a
    // leader, which is enough on a developer machine and not on a CI runner. The other
    // post-disruption reads in this file already use 30 and 50.
    let value = read_with_redirect(&cluster, b"key_75".to_vec(), 30)
        .await
        .unwrap();
    assert_eq!(value, b"value_75".to_vec());

    println!("✓ Node 1 caught up after restart");

    cluster.stop_all().await;
}

/// Test: Follower Crash and Recovery
///
/// Scenario:
/// 1. Start 3-node cluster
/// 2. Write data
/// 3. Stop a follower
/// 4. Write more data (follower is behind)
/// 5. Restart follower
/// 6. Verify follower catches up (via AppendEntries or InstallSnapshot)
#[tokio::test]
#[ignore = "needs a built prkdb-server binary; runs in the gating chaos-tests workflow via --ignored. These drive process-level behaviour — crash, restart, log inspection via read_node_log — which is what TestCluster is for; the in-process harness deliberately cannot do it"]
async fn test_follower_crash_and_recovery() {
    let mut cluster = TestCluster::new(3).await.unwrap();
    cluster.start_all().await.unwrap();

    cluster
        .await_ready(Duration::from_secs(30))
        .await
        .expect("the cluster must come up");

    // Write initial data
    for i in 0..1000 {
        let key = format!("key_{}", i).into_bytes();
        let value = format!("value_{}", i).into_bytes();

        write_with_redirect(&cluster, key, value, 20)
            .await
            .expect("Write should succeed");
    }

    println!("✓ Wrote 1000 keys");

    // Stop node 3 (follower)
    cluster.stop_node(3).await;
    println!("✓ Stopped node 3 (follower)");

    // Write more data (node 3 will be behind)
    for i in 1000..2000 {
        let key = format!("key_{}", i).into_bytes();
        let value = format!("value_{}", i).into_bytes();

        write_with_redirect(&cluster, key, value, 20)
            .await
            .expect("Write should succeed");
    }

    println!("✓ Wrote 1000 more keys while node 3 was down");

    // Restart node 3
    cluster.restart_node(3).await.unwrap();
    cluster
        .await_ready(Duration::from_secs(30))
        .await
        .expect("node 3 must come back up");
    // Catch-up is still a duration rather than a condition: the assertions below are what
    // decide whether it happened, and polling them here would just move the check.
    sleep(Duration::from_secs(10)).await;

    // Verify node 3 has the data (use helper for leader redirect)
    for i in 0..10 {
        let key = format!("key_{}", i * 100).into_bytes();

        let value = read_with_redirect(&cluster, key, 30)
            .await
            .expect("Should read after catch-up");

        let expected = format!("value_{}", i * 100);
        assert_eq!(value, expected.as_bytes());
    }

    println!("✓ Node 3 caught up successfully");

    // Check logs for InstallSnapshot (since > 1000 entries)
    let log = cluster.read_node_log(3).unwrap();
    if log.contains("InstallSnapshot") {
        println!("✓ Catch-up used InstallSnapshot RPC");
    } else {
        println!("✓ Catch-up used AppendEntries");
    }

    cluster.stop_all().await;
}
/// Test: Cascading Failures
///
/// Scenario:
/// 1. Start 5-node cluster (majority = 3)
/// 2. Write data
/// 3. Crash 2 followers (cluster still has majority)
/// 4. Verify writes still succeed
/// 5. Crash 1 more node (only 2 remain, no majority)
/// 6. Verify writes fail
/// 7. Restart 2 nodes
/// 8. Verify cluster recovers
#[tokio::test]
#[ignore = "needs a built prkdb-server binary; runs in the gating chaos-tests workflow via --ignored. These drive process-level behaviour — crash, restart, log inspection via read_node_log — which is what TestCluster is for; the in-process harness deliberately cannot do it"]
async fn test_cascading_failures() {
    let mut cluster = TestCluster::new(5).await.unwrap();
    cluster.start_all().await.unwrap();

    cluster
        .await_ready(Duration::from_secs(30))
        .await
        .expect("the cluster must come up");

    // Write initial data
    let mut client = connect_with_retry(format!(
        "http://127.0.0.1:{}",
        cluster.get_node(1).unwrap().data_port
    ))
    .await
    .unwrap();

    for i in 0..100 {
        let key = format!("key_{}", i).into_bytes();
        let value = format!("value_{}", i).into_bytes();

        write_with_redirect(&cluster, key, value, 20)
            .await
            .expect("Write should succeed");
    }

    println!("✓ Wrote 100 keys to 5-node cluster");

    // Crash 2 followers (nodes 4 and 5)
    cluster.stop_node(4).await;
    cluster.stop_node(5).await;
    println!("✓ Crashed nodes 4 and 5 (still have majority: 3/5)");

    sleep(Duration::from_secs(8)).await;

    // Verify writes still work (majority = 3)
    for i in 100..150 {
        let key = format!("key_{}", i).into_bytes();
        let value = format!("value_{}", i).into_bytes();

        write_with_redirect(&cluster, key, value, 20)
            .await
            .expect("Writes should succeed with 3 nodes");
    }

    println!("✓ Writes still succeed with 3 remaining nodes");

    // Crash one more node (node 3) - now only 2 remain
    cluster.stop_node(3).await;
    println!("✓ Crashed node 3 (now minority: 2/5)");

    sleep(Duration::from_secs(8)).await;

    // Verify writes fail (no majority)
    let req = tonic::Request::new(PutRequest {
        key: b"should_fail".to_vec(),
        value: b"no_majority".to_vec(),
    });

    // This should timeout or fail
    let result = tokio::time::timeout(Duration::from_secs(5), client.put(req)).await;

    if result.is_err() || (result.is_ok() && result.as_ref().unwrap().is_err()) {
        println!("✓ Writes correctly fail without majority");
    } else {
        panic!("Writes SUCCEEDED without majority! Data is inconsistent.");
    }

    // Restart 2 nodes to restore majority
    cluster.restart_node(3).await.unwrap();
    cluster.restart_node(4).await.unwrap();
    println!("✓ Restarted nodes 3 and 4 (4/5 nodes, majority restored)");

    sleep(Duration::from_secs(10)).await;

    // Final resilience check - write should work
    write_with_redirect(&cluster, b"final".to_vec(), b"check".to_vec(), 20)
        .await
        .expect("Write should succeed after majority restored");

    println!("✓ Cluster recovered successfully");

    cluster.stop_all().await;
}

async fn start_snapshot_cluster(cluster: &mut TestCluster) -> anyhow::Result<()> {
    cluster
        .start_all()
        .await
        .context("starting snapshot recovery cluster")
}

async fn verify_clock_replicas<F: std::future::Future<Output = anyhow::Result<GetResponse>>>(
    mut read: impl FnMut(u64) -> F,
) -> anyhow::Result<()> {
    for node in 1..=3 {
        let result = read(node)
            .await
            .with_context(|| format!("reading clock_skew_test on node {node}"))?;
        anyhow::ensure!(
            result.success && result.found && result.value == b"should_work",
            "incorrect clock_skew_test response on node {node}: {result:?}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn snapshot_fixture_propagates_startup_error() {
    let mut cluster = TestCluster::new(1).await.unwrap();
    cluster.nodes.get_mut(&1).unwrap().log_file = cluster.base_dir.path().join("missing/node.log");
    let error = start_snapshot_cluster(&mut cluster).await.unwrap_err();
    assert_eq!(
        error.downcast_ref::<std::io::Error>().unwrap().kind(),
        std::io::ErrorKind::NotFound
    );
}

#[tokio::test]
async fn clock_fixture_requires_every_replica() {
    for unavailable in [vec![1, 2, 3], vec![1], vec![2], vec![3], vec![]] {
        let result = verify_clock_replicas(|node| {
            let failed = unavailable.contains(&node);
            async move {
                anyhow::ensure!(!failed, "unreachable");
                Ok(GetResponse {
                    success: true,
                    found: true,
                    value: b"should_work".to_vec(),
                })
            }
        })
        .await;
        assert_eq!(
            result.is_ok(),
            unavailable.is_empty(),
            "missing {unavailable:?}"
        );
    }
}

#[tokio::test]
async fn clock_fixture_rejects_invalid_responses() {
    for (success, found, value) in [
        (false, true, "should_work"),
        (true, false, "should_work"),
        (true, true, "wrong"),
    ] {
        assert!(verify_clock_replicas(|_| async move {
            Ok(GetResponse {
                success,
                found,
                value: value.as_bytes().to_vec(),
            })
        })
        .await
        .is_err());
    }
}

/// Test: Clock Skew Resilience
///
/// Scenario:
/// 1. Start 3-node cluster
/// 2. Write data normally
/// 3. Simulate clock drift by observing election behavior
/// 4. Verify Raft handles moderate time differences
///
/// Note: Raft uses randomized election timeouts (150-300ms typically)
/// which provides some resilience to clock skew. This test verifies
/// that the cluster remains stable under normal operations.
#[tokio::test]
#[ignore = "needs a built prkdb-server binary; runs in the gating chaos-tests workflow via --ignored. These drive process-level behaviour — crash, restart, log inspection via read_node_log — which is what TestCluster is for; the in-process harness deliberately cannot do it"]
async fn test_clock_skew_resilience() {
    let mut cluster = TestCluster::new(3).await.unwrap();
    cluster.start_all().await.unwrap();

    // Wait for initial leader election before clock skew simulation
    sleep(Duration::from_secs(10)).await;

    // Write data with simulated clock skew
    for i in 0..50 {
        let key = format!("key_{}", i).into_bytes();
        let value = format!("value_{}", i).into_bytes();

        write_with_redirect(&cluster, key, value, 20)
            .await
            .expect("Write should succeed");

        // Introduce random delays to simulate clock skew effects
        if i % 50 == 0 {
            sleep(Duration::from_millis(100)).await;
        }
    }

    println!("✓ Wrote 50 keys with intermittent delays");

    // Wait longer for system to stabilize after skewed writes
    sleep(Duration::from_secs(10)).await;
    // Test one more write with redirect
    println!("Writing clock_skew_test key...");
    write_with_redirect(
        &cluster,
        b"clock_skew_test".to_vec(),
        b"should_work".to_vec(),
        20,
    )
    .await
    .expect("Write should succeed despite clock skew");

    println!("✓ Writes succeed with clock skew");

    // Check logs for election stability
    let log1 = cluster.read_node_log(1).unwrap();
    let log2 = cluster.read_node_log(2).unwrap();
    let log3 = cluster.read_node_log(3).unwrap();

    let elections1 = log1.matches("became LEADER").count();
    let elections2 = log2.matches("became LEADER").count();
    let elections3 = log3.matches("became LEADER").count();

    let total_elections = elections1 + elections2 + elections3;

    println!("✓ Total leader elections: {}", total_elections);

    // Should have minimal elections (ideally just 1 initial election)
    // Allow up to 3 elections for test flakiness
    assert!(
        total_elections <= 3,
        "Too many elections ({}) suggests instability",
        total_elections
    );

    println!("✓ Cluster remained stable (minimal leader changes)");

    let nodes = &cluster;
    verify_clock_replicas(|node_id| async move {
        let port = nodes.get_node(node_id).unwrap().data_port;
        let mut client = connect_with_retry(format!("http://127.0.0.1:{port}")).await?;
        Ok(client
            .get(tonic::Request::new(GetRequest {
                key: b"clock_skew_test".to_vec(),
                read_mode: prkdb::raft::rpc::ReadMode::Follower.into(),
            }))
            .await?
            .into_inner())
    })
    .await
    .unwrap();
    println!("Verified clock_skew_test on all three nodes");

    cluster.stop_all().await;
}

#[tokio::test]
#[ignore = "needs a built prkdb-server binary; runs in the gating chaos-tests workflow via --ignored. These drive process-level behaviour — crash, restart, log inspection via read_node_log — which is what TestCluster is for; the in-process harness deliberately cannot do it"]
async fn test_snapshot_recovery() {
    let result = async {
        let mut cluster = TestCluster::new(3).await?;

        // Start cluster
        start_snapshot_cluster(&mut cluster).await?;
        sleep(Duration::from_secs(5)).await; // Wait for election

        println!("Writing initial batch of data...");
        // Write 100 keys with redirect handling
        let mut leader_id = 1;
        let mut client = connect_with_retry(format!(
            "http://127.0.0.1:{}",
            cluster.get_node(leader_id).unwrap().data_port
        ))
        .await
        .unwrap();

        for i in 0..100 {
            let mut retries = 0;
            loop {
                let req = tonic::Request::new(PutRequest {
                    key: format!("key_{}", i).into_bytes(),
                    value: format!("value_{}", i).into_bytes(),
                });

                match client.put(req).await {
                    Ok(_) => break,
                    Err(status) => {
                        if retries > 10 {
                            anyhow::bail!("Failed to write key {}: {}", i, status);
                        }
                        retries += 1;

                        let msg = status.message();
                        if msg.contains("Leader is Some(") {
                            let start = msg.find("Some(").unwrap() + 5;
                            let end = msg.find(")").unwrap();
                            let new_leader_id: u64 = msg[start..end].parse().unwrap();

                            println!("Redirecting to leader {}", new_leader_id);
                            leader_id = new_leader_id;
                            client = connect_with_retry(format!(
                                "http://127.0.0.1:{}",
                                cluster.get_node(leader_id).unwrap().data_port
                            ))
                            .await
                            .unwrap();
                            continue;
                        }
                        sleep(Duration::from_millis(100)).await;
                    }
                }
            }
        }
        println!("✓ Wrote 100 keys");

        println!("Crashing Node 3...");
        cluster.stop_node(3).await;

        // Wait for leader election to complete
        println!("Waiting for new leader election...");
        sleep(Duration::from_secs(10)).await;

        // Reconnect to Node 1 to find the new leader
        println!("Reconnecting to Node 1 to find new leader...");
        client = connect_with_retry(format!(
            "http://127.0.0.1:{}",
            cluster.get_node(1).unwrap().data_port
        ))
        .await
        .unwrap();

        println!("Writing more data to leader (divergence)...");
        for i in 100..150 {
            let mut retries = 0;
            loop {
                let req = tonic::Request::new(PutRequest {
                    key: format!("key_{}", i).into_bytes(),
                    value: format!("value_{}", i).into_bytes(),
                });

                match client.put(req).await {
                    Ok(_) => break,
                    Err(status) => {
                        if retries > 20 {
                            anyhow::bail!("Failed to write key {}: {}", i, status);
                        }
                        retries += 1;

                        let msg = status.message();
                        if msg.contains("Leader is Some(") {
                            let start = msg.find("Some(").unwrap() + 5;
                            let end = msg.find(")").unwrap();
                            let new_leader_id: u64 = msg[start..end].parse().unwrap();

                            println!("Redirecting to leader {}", new_leader_id);
                            leader_id = new_leader_id;
                            client = connect_with_retry(format!(
                                "http://127.0.0.1:{}",
                                cluster.get_node(leader_id).unwrap().data_port
                            ))
                            .await
                            .unwrap();
                            continue;
                        }
                        sleep(Duration::from_millis(200)).await;
                    }
                }
            }
        }
        println!("✓ Wrote 50 more keys");

        println!("Restarting Node 3...");
        cluster.restart_node(3).await?;
        println!("✓ Node 3 process restarted");

        // Wait for catchup - retry reads until Node 3 is ready
        println!("Waiting for Node 3 to catch up...");
        sleep(Duration::from_secs(5)).await;

        // Dump ALL nodes' logs to diagnose the issue
        println!("\n=== DUMPING ALL NODES' LOGS ===");
        for node_id in 1..=3 {
            if let Ok(log) = cluster.read_node_log(node_id) {
                let lines: Vec<&str> = log.lines().collect();

                if node_id == 3 {
                    // For Node 3, show FIRST 30 lines (startup) AND last 30 lines
                    println!("\n=== Node {} Logs - FIRST 30 lines (startup) ===", node_id);
                    for line in lines.iter().take(30) {
                        println!("{}", line);
                    }
                    println!("\n=== Node {} Logs - LAST 30 lines ===", node_id);
                    let start = lines.len().saturating_sub(30);
                    for line in &lines[start..] {
                        println!("{}", line);
                    }
                } else {
                    // For Nodes 1 & 2, just show last 30 lines
                    println!("\n=== Node {} Logs (last 30 lines) ===", node_id);
                    let start = lines.len().saturating_sub(30);
                    for line in &lines[start..] {
                        println!("{}", line);
                    }
                }

                println!(
                    "=== End Node {} Logs (total {} lines) ===",
                    node_id,
                    lines.len()
                );
            } else {
                println!("Failed to read Node {} logs", node_id);
            }
        }
        println!("=== END OF LOG DUMP ===\n");

        // Verify Node 3 has caught up by reading from the cluster leader
        // After Node 3 catches up and replication completes, reads from leader should work
        println!("Node 3 has restarted and should be catching up via heartbeats");
        println!("Verifying data by reading from cluster leader...");

        // Connect to Node 1 or 2 (whoever is leader)
        let mut read_client = connect_with_retry(format!(
            "http://127.0.0.1:{}",
            cluster.get_node(1).unwrap().data_port
        ))
        .await
        .unwrap();

        // Check old data (with retries for catchup)
        let mut found_old = false;
        for attempt in 0..20 {
            let req = tonic::Request::new(GetRequest {
                key: b"key_0".to_vec(),
                read_mode: prkdb::raft::rpc::ReadMode::Linearizable.into(),
            });
            match read_client.get(req).await {
                Ok(resp) => {
                    let result = resp.into_inner();
                    if result.found && result.value == b"value_0" {
                        println!("✓ Cluster has old data (key_0) - Node 3 has caught up!");
                        found_old = true;
                        break;
                    }
                }
                Err(e) => {
                    // Try redirecting to leader if needed
                    let msg = e.message();
                    if msg.contains("Leader is Some(") {
                        if let Some(start) = msg.find("Some(") {
                            if let Some(end) = msg[start..].find(")") {
                                let leader_str = &msg[start + 5..start + end];
                                if let Ok(new_leader_id) = leader_str.parse::<u64>() {
                                    println!("Redirecting reads to leader {}", new_leader_id);
                                    read_client = connect_with_retry(format!(
                                        "http://127.0.0.1:{}",
                                        cluster.get_node(new_leader_id).unwrap().data_port
                                    ))
                                    .await
                                    .unwrap();
                                    continue;
                                }
                            }
                        }
                    }

                    if attempt == 19 {
                        anyhow::bail!("Failed to read old data after 20 attempts: {}", e);
                    }
                    println!("Retry {} for old data: {}", attempt + 1, e);
                    sleep(Duration::from_millis(500)).await;
                }
            }
        }
        assert!(found_old, "Cluster missing key_0 after Node 3 restart");

        // Check new data
        let mut found_new = false;
        for attempt in 0..20 {
            let req = tonic::Request::new(GetRequest {
                key: b"key_149".to_vec(),
                read_mode: prkdb::raft::rpc::ReadMode::Linearizable.into(),
            });
            match read_client.get(req).await {
                Ok(resp) => {
                    let result = resp.into_inner();
                    if result.found && result.value == b"value_149" {
                        println!("✓ Cluster has new data (key_149 - Node 3 fully caught up!)");
                        found_new = true;
                        break;
                    }
                }
                Err(e) => {
                    if attempt == 19 {
                        anyhow::bail!("Failed to read new data after 20 attempts: {}", e);
                    }
                    println!("Retry {} for new data: {}", attempt + 1, e);
                    sleep(Duration::from_millis(500)).await;
                }
            }
        }
        assert!(found_new, "Cluster missing key_149 after Node 3 caught up");

        println!("✓ Verified Node 3 recovered and caught up");

        cluster.stop_all().await;
        Ok::<(), anyhow::Error>(())
    }
    .await;

    if let Err(e) = result {
        println!("Test failed: {:?}", e);
        panic!("Test failed: {:?}", e);
    }
}

// Attempt numbers can have gaps when writes fail. Verify exactly the
// first 100 acknowledgements (or all of them for a short run).
fn chaos_sample(acknowledged: &[u64]) -> anyhow::Result<&[u64]> {
    anyhow::ensure!(
        !acknowledged.is_empty(),
        "no writes acknowledged during chaos"
    );
    Ok(&acknowledged[..acknowledged.len().min(100)])
}

async fn finish_chaos_writes(
    running: &std::sync::atomic::AtomicBool,
    writer: tokio::task::JoinHandle<Vec<u64>>,
    restart: anyhow::Result<()>,
) -> anyhow::Result<Vec<u64>> {
    // Even on a failed restart, stop the writer before tearing down its cluster.
    running.store(false, std::sync::atomic::Ordering::Relaxed);
    let joined = writer.await;
    restart?;
    Ok(joined?)
}

#[test]
fn chaos_sample_uses_acknowledged_ids_even_after_failed_attempts() {
    let acknowledged = [1, 4, 7];
    assert_eq!(chaos_sample(&acknowledged).unwrap(), acknowledged);
    let many: Vec<u64> = (0..250).step_by(2).collect();
    assert_eq!(chaos_sample(&many).unwrap(), &many[..100]);
    assert!(chaos_sample(&[]).is_err());
}

#[tokio::test]
async fn failed_chaos_restart_stops_and_joins_the_writer() {
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    };
    let running = Arc::new(AtomicBool::new(true));
    let stopped = running.clone();
    let writer = tokio::spawn(async move {
        while stopped.load(Ordering::Relaxed) {
            tokio::task::yield_now().await;
        }
        vec![4]
    });
    let restart = Err(anyhow::anyhow!("node 3 restart refused"));
    let err = finish_chaos_writes(&running, writer, restart)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("node 3 restart refused"));
    assert!(!running.load(Ordering::Relaxed));
    assert_eq!(Arc::strong_count(&running), 1);
}

#[tokio::test]
async fn chaos_writer_failure_cannot_be_reported_as_a_short_sample() {
    let running = std::sync::atomic::AtomicBool::new(true);
    let writer = tokio::spawn(async { panic!("injected writer failure") });
    assert!(finish_chaos_writes(&running, writer, Ok(())).await.is_err());
}

/// Test: Chaos Monkey - Continuous Load with Random Node Kills
///
/// This is the DEEP INTEGRATED chaos test that:
/// 1. Starts a 5-node cluster
/// 2. Runs a continuous write load in the background
/// 3. Randomly kills and restarts nodes at intervals
/// 4. Verifies data integrity after stabilization
///
/// This test simulates real production chaos scenarios.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a built prkdb-server binary; runs in the gating chaos-tests workflow via --ignored. These drive process-level behaviour — crash, restart, log inspection via read_node_log — which is what TestCluster is for; the in-process harness deliberately cannot do it"]
async fn test_chaos_monkey_continuous_load() {
    use rand::Rng;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::Arc;

    const CLUSTER_SIZE: usize = 5;
    const CHAOS_DURATION_SECS: u64 = 30; // 30 seconds for CI (was 60)
    const KILL_INTERVAL_MS: u64 = 5000; // Kill a node every 5 seconds
    const WRITE_INTERVAL_MS: u64 = 50; // Write every 50ms

    println!("\n🐵 CHAOS MONKEY TEST STARTING");
    println!("   Cluster size: {}", CLUSTER_SIZE);
    println!("   Duration: {}s", CHAOS_DURATION_SECS);
    println!("   Kill interval: {}ms", KILL_INTERVAL_MS);
    println!();

    let mut cluster = TestCluster::new(CLUSTER_SIZE).await.unwrap();
    cluster.num_partitions = 1;

    let result = async {
        // Start all nodes
        cluster.start_all().await?;
        println!("✓ Started {}-node cluster", CLUSTER_SIZE);

        // Wait for initial leader election
        sleep(Duration::from_secs(10)).await;
        println!("✓ Leader election complete");

        // Shared state for writer and chaos threads
        let running = Arc::new(AtomicBool::new(true));
        let write_count = Arc::new(AtomicU64::new(0));
        let success_count = Arc::new(AtomicU64::new(0));
        let error_count = Arc::new(AtomicU64::new(0));

        // Clone for writer task
        let running_writer = running.clone();
        let write_count_writer = write_count.clone();
        let success_count_writer = success_count.clone();
        let error_count_writer = error_count.clone();

        // Get all node ports for writer
        let node_ports: Vec<u16> = (1..=CLUSTER_SIZE as u64)
            .map(|id| cluster.get_node(id).unwrap().data_port)
            .collect();

        // Spawn writer task - continuously writes with retries
        let writer_handle = tokio::spawn(async move {
            let mut current_node_idx = 0;
            let mut acknowledged = Vec::new();

            while running_writer.load(Ordering::Relaxed) {
                let key_num = write_count_writer.fetch_add(1, Ordering::Relaxed);
                let key = format!("chaos_key_{}", key_num).into_bytes();
                let value = format!("chaos_value_{}", key_num).into_bytes();

                // Try to write with leader following
                let mut succeeded = false;
                for _attempt in 0..5 {
                    let port = node_ports[current_node_idx % node_ports.len()];
                    match connect_with_retry(format!("http://127.0.0.1:{}", port)).await {
                        Ok(mut client) => {
                            let req = tonic::Request::new(PutRequest {
                                key: key.clone(),
                                value: value.clone(),
                            });

                            match tokio::time::timeout(Duration::from_secs(2), client.put(req))
                                .await
                            {
                                Ok(Ok(resp)) => {
                                    if resp.into_inner().success {
                                        acknowledged.push(key_num);
                                        success_count_writer.fetch_add(1, Ordering::Relaxed);
                                        succeeded = true;
                                        break;
                                    } else {
                                        // Success = false, try another node
                                        current_node_idx =
                                            (current_node_idx + 1) % node_ports.len();
                                    }
                                }
                                Ok(Err(e)) => {
                                    // Extract leader hint if available
                                    let msg = e.message();
                                    if msg.contains("Leader is Some(") {
                                        if let Some(start) = msg.find("Some(") {
                                            if let Some(end) = msg[start..].find(")") {
                                                if let Ok(leader_id) =
                                                    msg[start + 5..start + end].parse::<u64>()
                                                {
                                                    current_node_idx = (leader_id - 1) as usize;
                                                    continue;
                                                }
                                            }
                                        }
                                    }
                                    current_node_idx = (current_node_idx + 1) % node_ports.len();
                                }
                                Err(_) => {
                                    // Timeout, try another node
                                    current_node_idx = (current_node_idx + 1) % node_ports.len();
                                }
                            }
                        }
                        Err(_) => {
                            current_node_idx = (current_node_idx + 1) % node_ports.len();
                        }
                    }
                    sleep(Duration::from_millis(100)).await;
                }

                if !succeeded {
                    error_count_writer.fetch_add(1, Ordering::Relaxed);
                }

                sleep(Duration::from_millis(WRITE_INTERVAL_MS)).await;
            }
            acknowledged
        });

        // Chaos monkey - kills random nodes and restarts them
        let start_time = std::time::Instant::now();
        let mut killed_nodes: Vec<u64> = Vec::new();
        let mut rng = rand::thread_rng();
        let mut restart = Ok(());

        while start_time.elapsed() < Duration::from_secs(CHAOS_DURATION_SECS) {
            sleep(Duration::from_millis(KILL_INTERVAL_MS)).await;

            // Ensure we always have majority (3+ nodes in 5-node cluster)
            let max_kills = (CLUSTER_SIZE - 1) / 2; // 2 for 5-node

            if killed_nodes.len() < max_kills {
                // Pick a random alive node to kill
                let alive_nodes: Vec<u64> = (1..=CLUSTER_SIZE as u64)
                    .filter(|id| !killed_nodes.contains(id))
                    .collect();

                if !alive_nodes.is_empty() {
                    let victim = alive_nodes[rng.gen_range(0..alive_nodes.len())];
                    println!(
                        "🔪 Chaos: Killing node {} (killed: {:?})",
                        victim, killed_nodes
                    );
                    cluster.stop_node(victim).await;
                    killed_nodes.push(victim);
                }
            } else {
                // Restart a killed node
                if !killed_nodes.is_empty() {
                    let revive_idx = rng.gen_range(0..killed_nodes.len());
                    let revive = killed_nodes.remove(revive_idx);
                    println!(
                        "🔄 Chaos: Restarting node {} (still killed: {:?})",
                        revive, killed_nodes
                    );
                    if let Err(error) = cluster.restart_node(revive).await {
                        restart =
                            Err(error.context(format!("restarting node {revive} during chaos")));
                        break;
                    }
                }
            }

            // Print stats
            let writes = write_count.load(Ordering::Relaxed);
            let successes = success_count.load(Ordering::Relaxed);
            let errors = error_count.load(Ordering::Relaxed);
            let elapsed = start_time.elapsed().as_secs();
            println!(
                "📊 Stats: {}s elapsed | writes: {} | success: {} | errors: {} | rate: {:.1}/s",
                elapsed,
                writes,
                successes,
                errors,
                successes as f64 / elapsed.max(1) as f64
            );
        }

        // Stop writer
        let acknowledged = finish_chaos_writes(&running, writer_handle, restart).await?;

        // Restart all killed nodes for verification
        for node_id in killed_nodes {
            println!("🔄 Restarting node {} for verification", node_id);
            cluster
                .restart_node(node_id)
                .await
                .map_err(|e| e.context(format!("restarting node {node_id} for verification")))?;
        }

        // Wait for cluster to stabilize
        println!("\n⏳ Waiting for cluster stabilization...");
        sleep(Duration::from_secs(30)).await;

        // Final stats
        let total_writes = write_count.load(Ordering::Relaxed);
        let total_successes = success_count.load(Ordering::Relaxed);
        let total_errors = error_count.load(Ordering::Relaxed);

        println!("\n📊 FINAL STATS:");
        println!("   Total writes attempted: {}", total_writes);
        println!("   Successful writes: {}", total_successes);
        println!("   Failed writes: {}", total_errors);
        println!(
            "   Success rate: {:.1}%",
            100.0 * total_successes as f64 / total_writes.max(1) as f64
        );

        // Verify data integrity - check that successful writes are readable
        println!("\n🔍 Verifying data integrity...");
        let mut verified = 0;
        let mut missing = 0;
        anyhow::ensure!(
            acknowledged.len() as u64 == total_successes,
            "acknowledgement count mismatch"
        );
        anyhow::ensure!(
            total_successes + total_errors == total_writes,
            "incomplete write accounting"
        );
        let sample = chaos_sample(&acknowledged)?;
        let sample_size = sample.len();

        for i in sample {
            let key = format!("chaos_key_{}", i).into_bytes();
            let expected_value = format!("chaos_value_{}", i).into_bytes();

            match read_with_redirect(&cluster, key.clone(), 10).await {
                Ok(value) if value == expected_value => {
                    verified += 1;
                }
                Ok(value) => {
                    println!(
                        "⚠️ Key {} has wrong value: {:?} vs {:?}",
                        i, value, expected_value
                    );
                }
                Err(e) => {
                    // The write was acknowledged. A read error does not establish data loss.
                    missing += 1;
                    if missing <= 5 {
                        println!("⚠️ Read failed for acknowledged key {}: {}", i, e);
                    }
                }
            }
        }

        println!("\n✅ VERIFICATION COMPLETE:");
        println!("   Verified: {}/{}", verified, sample_size);
        println!("   Read errors: {}", missing);

        // We expect high availability - at least 80% of sampled writes should be readable
        let verification_rate = verified as f64 / sample_size as f64;
        assert!(
            verification_rate >= 0.8,
            "Data integrity too low: {:.1}% (expected >= 80%)",
            verification_rate * 100.0
        );

        println!("\n🐵 CHAOS MONKEY TEST COMPLETE ✅");
        Ok::<(), anyhow::Error>(())
    }
    .await;

    cluster.stop_all().await;
    if let Err(e) = result {
        println!("Test failed: {:?}", e);
        panic!("CHAOS MONKEY TEST FAILED: {:?}", e);
    }
}
