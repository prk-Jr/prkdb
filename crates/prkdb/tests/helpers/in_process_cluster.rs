//! A Raft cluster running inside the test process.
//!
//! # Which harness to reach for
//!
//! - **`InProcessCluster` (this file)** — Raft behaviour: elections, replication,
//!   partitions, read consistency. Needs no prebuilt binary and no `cargo build` step.
//! - **[`TestCluster`](super::test_cluster::TestCluster)** — behaviour that only exists at
//!   the binary boundary: startup, environment parsing, signal handling, graceful
//!   shutdown. It spawns real `prkdb-server` processes and is the right tool for those.
//!
//! # Why this exists
//!
//! `TestCluster` panics with *"Binary not found … Run 'cargo build --bin prkdb-server
//! --release' first"* when the binary is absent. Every Raft-level test therefore either
//! carried a build step or, more often, `#[ignore] // Requires server binary` — which is
//! how a consensus implementation ends up with its consensus tests switched off.
//!
//! `distributed_writes.rs` already proved in-process nodes work; it just built them inline
//! rather than behind a reusable type.
//!
//! # Node identifiers are unique per cluster, deliberately
//!
//! Partitioning is injected through the `chaos` feature, which reads its rules from the
//! file named by `CHAOS_CONFIG_PATH` — one path for the whole process. Test binaries run
//! their tests concurrently, so two clusters both numbering their nodes 1..3 would read
//! each other's partition rules and fail in ways that look like Raft bugs.
//!
//! Each cluster therefore takes a disjoint block of node ids from a process-wide counter,
//! and all clusters share one rules file that each filters by its own ids. `RpcClientPool`
//! matches rules against its own `local_node_id`, so the sharing is safe.
//!
//! # Thread pressure
//!
//! Cluster tests run `#[tokio::test(worker_threads = 4)]`, not 8. A test binary runs its
//! tests concurrently, so sixteen cluster tests at eight workers each asks one process for
//! well over a hundred threads to drive forty-eight Raft nodes. Commits then miss
//! `wait_commit`'s ten-second deadline and the test reports "write did not commit after 3
//! attempts" — a resource failure wearing the costume of a consensus bug.
//!
//! Measured on `read_consistency_modes` (sixteen tests):
//!
//! | configuration | failures |
//! |---|---|
//! | 8 workers, default parallelism | 2 / 12 |
//! | 8 workers, `--test-threads=4` | 0 / 18 |
//! | 4 workers, default parallelism | 0 / 12 |
//!
//! Four is chosen over capping `--test-threads` because it is a property of the tests
//! rather than of how they happen to be invoked, so it holds locally too. A three-node
//! in-process cluster does not need eight.

#![allow(dead_code)]

use prkdb::raft::command::Command;
use prkdb::raft::{rpc::raft_service_server::RaftServiceServer, service::RaftServiceImpl};
use prkdb::raft::{
    ClusterConfig, PartitionManager, PrkDbStateMachine, RaftNode, RaftState, RpcClientPool,
};
use prkdb_types::storage::StorageAdapter;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;
use tempfile::TempDir;
use tokio::net::TcpListener;
use tonic::transport::{Certificate, Identity, Server, ServerTlsConfig};

/// How a read is served. Mirrors the three modes the database actually offers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadConsistency {
    /// Served by the leader, reflecting every acknowledged write.
    Linearizable,
    /// Served from local state with no coordination. May be arbitrarily stale.
    Stale,
    /// Served locally after a ReadIndex round-trip confirms the leader's commit index.
    Follower,
}

// ── Chaos rule plumbing ──────────────────────────────────────────────────────

/// One shared rules file for the whole process, because `CHAOS_CONFIG_PATH` is one
/// environment variable. Clusters coexist in it by owning disjoint node ids.
struct ChaosControl {
    _dir: TempDir,
    path: std::path::PathBuf,
    rules: Mutex<HashMap<u64, Vec<serde_json::Value>>>,
}

static CHAOS: OnceLock<ChaosControl> = OnceLock::new();
static NEXT_ID_BLOCK: AtomicU64 = AtomicU64::new(0);

fn chaos() -> &'static ChaosControl {
    CHAOS.get_or_init(|| {
        let dir = TempDir::new().expect("tempdir for chaos rules");
        let path = dir.path().join("chaos.json");
        std::fs::write(&path, "[]").expect("seed the chaos rules file");
        // Safe here: set once, before any cluster starts issuing RPCs.
        std::env::set_var("CHAOS_CONFIG_PATH", &path);
        ChaosControl {
            _dir: dir,
            path,
            rules: Mutex::new(HashMap::new()),
        }
    })
}

impl ChaosControl {
    /// Replace the rules owned by one cluster, leaving other clusters' rules alone.
    fn replace_for(&self, cluster: u64, rules: Vec<serde_json::Value>) {
        let mut guard = self.rules.lock().expect("chaos rules mutex");
        if rules.is_empty() {
            guard.remove(&cluster);
        } else {
            guard.insert(cluster, rules);
        }
        let flat: Vec<&serde_json::Value> = guard.values().flatten().collect();
        let json = serde_json::to_vec(&flat).expect("chaos rules serialize");

        // Write-then-rename, because `fs::write` truncates before it writes and
        // `check_chaos` reads this file on **every** peer RPC.
        //
        // A reader landing inside that window saw an empty or partial file,
        // `serde_json::from_str` failed, and `check_chaos`'s `if let Ok(..)` swallowed the
        // error — so no rules applied and the partition silently ceased to exist for that
        // RPC. An isolated leader then collected a majority of heartbeat acks, confirmed
        // leadership, and served a ReadIndex it had no right to serve.
        //
        // That is how a *harness* bug presents as a linearizability violation. It failed
        // roughly one run in six with this file's sixteen tests running concurrently, and
        // zero times in twenty runs of the single test alone — concurrency is required,
        // because it needs one thread writing while another reads.
        //
        // `rename` within a directory is atomic on POSIX, so a reader now sees either the
        // complete old file or the complete new one.
        let tmp = self.path.with_extension("json.tmp");
        std::fs::write(&tmp, json).expect("write chaos rules");
        std::fs::rename(&tmp, &self.path).expect("publish chaos rules atomically");
    }
}

/// A CA and one certificate, written to disk because `start_raft_server_tls` takes paths.
///
/// Generated per cluster rather than shared: two clusters signed by the same CA could
/// authenticate to each other, which would make a test that thinks it is isolated pass
/// for the wrong reason.
pub struct ClusterPki {
    _dir: TempDir,
    pub ca_path: String,
    pub cert_path: String,
    pub key_path: String,
    pub ca_pem: Vec<u8>,
    pub cert_pem: Vec<u8>,
    pub key_pem: Vec<u8>,
}

impl ClusterPki {
    /// One CA, one certificate valid for `localhost`, shared by every node.
    ///
    /// A per-node certificate would be more faithful to a real deployment, but the
    /// property under test is that peers authenticate *at all* — the interceptor checks
    /// that a verified certificate exists, not which node it names.
    fn generate() -> anyhow::Result<Self> {
        use rcgen::{BasicConstraints, CertificateParams, IsCa, KeyPair};

        let mut ca_params = CertificateParams::new(vec![])?;
        ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let ca_key = KeyPair::generate()?;
        let ca = ca_params.self_signed(&ca_key)?;

        let params = CertificateParams::new(vec!["localhost".to_string()])?;
        let key = KeyPair::generate()?;
        let cert = params.signed_by(&key, &ca, &ca_key)?;

        let dir = TempDir::new()?;
        let write = |name: &str, contents: &str| -> anyhow::Result<String> {
            let path = dir.path().join(name);
            std::fs::write(&path, contents)?;
            Ok(path.to_string_lossy().into_owned())
        };

        let ca_pem = ca.pem();
        let cert_pem = cert.pem();
        let key_pem = key.serialize_pem();

        Ok(Self {
            ca_path: write("ca.pem", &ca_pem)?,
            cert_path: write("cert.pem", &cert_pem)?,
            key_path: write("key.pem", &key_pem)?,
            ca_pem: ca_pem.into_bytes(),
            cert_pem: cert_pem.into_bytes(),
            key_pem: key_pem.into_bytes(),
            _dir: dir,
        })
    }
}

// ── The harness ──────────────────────────────────────────────────────────────

struct Node {
    id: u64,
    addr: SocketAddr,
    manager: Arc<PartitionManager>,
    raft: Arc<RaftNode>,
    /// Held so the data directory outlives the node.
    _dir: TempDir,
    /// Aborting this closes the node's gRPC listener. That alone stops only inbound
    /// traffic — see `stop_node` for why that is not enough to simulate a crash.
    server: tokio::task::JoinHandle<()>,
}

pub struct InProcessCluster {
    cluster_id: u64,
    /// `Some` when peers authenticate by mTLS. Held for the lifetime of the cluster
    /// because the certificate files must outlive the servers reading them.
    pki: Option<Arc<ClusterPki>>,
    nodes: Mutex<HashMap<u64, Node>>,
    /// Every id in the cluster, including stopped ones, in ascending order.
    ids: Vec<u64>,
    peers: Vec<(u64, SocketAddr)>,
}

impl InProcessCluster {
    /// Start an `n`-node cluster. Ports are OS-assigned; ids come from a private block.
    pub async fn new(n: usize) -> anyhow::Result<Self> {
        Self::build(n, None).await
    }

    /// Start an `n`-node cluster whose peers authenticate by mTLS.
    ///
    /// Servers require a client certificate and peers present one, which is the
    /// configuration `--tls-client-ca` produces. Before S-10 this could not work at all:
    /// `RpcClientPool` dialled `http://` unconditionally, so the handshake failed and no
    /// cluster using it could elect a leader.
    pub async fn new_with_mtls(n: usize) -> anyhow::Result<Self> {
        Self::build(n, Some(Arc::new(ClusterPki::generate()?))).await
    }

    async fn build(n: usize, pki: Option<Arc<ClusterPki>>) -> anyhow::Result<Self> {
        assert!(n > 0, "a cluster needs at least one node");

        let cluster_id = NEXT_ID_BLOCK.fetch_add(1, Ordering::SeqCst);
        let base = cluster_id * 1_000 + 1;
        let ids: Vec<u64> = (0..n as u64).map(|i| base + i).collect();

        // Keep every endpoint bound from discovery through serving. A
        // quorum can otherwise hide a third server that failed to bind.
        let mut peers = Vec::with_capacity(n);
        let mut listeners = Vec::with_capacity(n);
        for &id in &ids {
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            peers.push((id, listener.local_addr()?));
            listeners.push((id, listener));
        }

        let mut nodes = HashMap::new();
        for (id, listener) in listeners {
            nodes.insert(
                id,
                Self::spawn_node(id, listener, peers.clone(), pki.clone())?,
            );
        }

        Ok(Self {
            cluster_id,
            pki,
            nodes: Mutex::new(nodes),
            ids,
            peers,
        })
    }

    fn spawn_node(
        id: u64,
        listener: TcpListener,
        peers: Vec<(u64, SocketAddr)>,
        pki: Option<Arc<ClusterPki>>,
    ) -> anyhow::Result<Node> {
        let addr = listener.local_addr()?;
        let dir = TempDir::new()?;
        let config = ClusterConfig {
            local_node_id: id,
            listen_addr: addr,
            nodes: peers,
            // Short timeouts keep tests quick. The spread must stay wide enough that
            // candidates do not repeatedly split the vote.
            election_timeout_min_ms: 200,
            election_timeout_max_ms: 400,
            heartbeat_interval_ms: 50,
            partition_id: 0,
        };

        let manager = Arc::new(
            PartitionManager::new(1, config, dir.path().to_path_buf(), |_part, storage| {
                Arc::new(PrkDbStateMachine::new(storage))
            })
            .map_err(|e| anyhow::anyhow!("building partition manager for node {id}: {e}"))?,
        );

        // The pool must dial the way the servers listen. Giving one TLS and not the
        // other is the S-10 failure: the node starts and the cluster never forms.
        let pool = match &pki {
            None => RpcClientPool::new(id),
            Some(pki) => RpcClientPool::new(id).with_tls(prkdb::raft::rpc_client::PeerTls {
                cert_pem: pki.cert_pem.clone(),
                key_pem: pki.key_pem.clone(),
                ca_pem: pki.ca_pem.clone(),
                domain: "localhost".to_string(),
            }),
        };
        let mut builder = Server::builder();
        if let Some(pki) = &pki {
            let tls = ServerTlsConfig::new()
                .identity(Identity::from_pem(&pki.cert_pem, &pki.key_pem))
                .client_ca_root(Certificate::from_pem(&pki.ca_pem));
            builder = builder.tls_config(tls)?;
        }
        let router = builder.add_service(RaftServiceServer::new(RaftServiceImpl::new(
            manager.clone(),
        )));
        let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
        let server = tokio::spawn(async move {
            if let Err(error) = router.serve_with_incoming(incoming).await {
                eprintln!("Raft node {id} at {addr} stopped serving: {error}");
            }
        });
        manager.start_all(Arc::new(pool), &[]);

        let raft = manager
            .get_partition(0)
            .ok_or_else(|| anyhow::anyhow!("partition 0 missing on node {id}"))?;

        Ok(Node {
            id,
            addr,
            manager,
            raft,
            _dir: dir,
            server,
        })
    }

    pub fn peer_address(&self, id: u64) -> Option<SocketAddr> {
        self.peers
            .iter()
            .find(|(peer, _)| *peer == id)
            .map(|(_, addr)| *addr)
    }

    /// Node ids in this cluster.
    pub fn node_ids(&self) -> &[u64] {
        &self.ids
    }

    fn raft_of(&self, id: u64) -> Option<Arc<RaftNode>> {
        self.nodes
            .lock()
            .expect("nodes mutex")
            .get(&id)
            .map(|n| n.raft.clone())
    }

    fn running(&self) -> Vec<(u64, Arc<RaftNode>)> {
        let guard = self.nodes.lock().expect("nodes mutex");
        let mut out: Vec<(u64, Arc<RaftNode>)> =
            guard.iter().map(|(id, n)| (*id, n.raft.clone())).collect();
        out.sort_by_key(|(id, _)| *id);
        out
    }

    /// The id of a node that currently believes it is the leader, if any.
    ///
    /// Asks each node whether *it* leads rather than who it thinks leads: a follower's
    /// `leader_id` can name a node that has already been deposed.
    pub async fn leader(&self) -> Option<u64> {
        for (id, raft) in self.running() {
            if raft.get_state().await == RaftState::Leader {
                return Some(id);
            }
        }
        None
    }

    /// As [`leader`](Self::leader), restricted to `ids`. Used to assert that the majority
    /// side of a partition, specifically, has a leader.
    pub async fn leader_among(&self, ids: &[u64]) -> Option<u64> {
        for (id, raft) in self.running() {
            if ids.contains(&id) && raft.get_state().await == RaftState::Leader {
                return Some(id);
            }
        }
        None
    }

    /// Bracket the role and identity reads with term reads so a changing
    /// term cannot assign one term's leader to a different election.
    pub async fn election_observations(&self) -> Vec<(u64, u64, RaftState, Option<u64>, u64)> {
        let mut sample = Vec::new();
        for (id, raft) in self.running() {
            sample.push((
                id,
                raft.current_term().await,
                raft.get_state().await,
                raft.get_leader().await,
                raft.current_term().await,
            ));
        }
        sample
    }

    /// Leaders in the highest term any node currently reports.
    ///
    /// Election safety is a per-term property: two nodes both claiming leadership is
    /// legal while a partition heals, provided their terms differ. Comparing states
    /// without terms therefore produces an assertion that is either wrong or vacuous.
    pub async fn leaders_in_current_term(&self) -> Vec<u64> {
        let mut observations = Vec::new();
        for (id, raft) in self.running() {
            observations.push((id, raft.current_term().await, raft.get_state().await));
        }

        let Some(max_term) = observations.iter().map(|(_, t, _)| *t).max() else {
            return Vec::new();
        };

        observations
            .into_iter()
            .filter(|(_, term, state)| *term == max_term && *state == RaftState::Leader)
            .map(|(id, _, _)| id)
            .collect()
    }

    /// Every `(node, term)` pair where that node believes it leads, across all terms.
    pub async fn leaders_by_term(&self) -> Vec<(u64, u64)> {
        let mut out = Vec::new();
        for (id, raft) in self.running() {
            // Term and role have separate locks. A demotion between two
            // reads must not assign the old leadership to a newer term.
            let term = raft.current_term().await;
            if raft.get_state().await == RaftState::Leader && raft.current_term().await == term {
                out.push((id, term));
            }
        }
        out
    }

    /// Sever traffic between the two groups in both directions.
    ///
    /// Requires the `chaos` feature; without it `RpcClientPool` never consults the rules
    /// and this call has no effect, so tests using it must be gated on that feature.
    pub async fn partition(&self, group1: Vec<u64>, group2: Vec<u64>) {
        self.isolate(&group1, &group2).await;
    }

    /// Remove only this cluster's rules.
    pub async fn heal_partitions(&self) {
        chaos().replace_for(self.cluster_id, Vec::new());
    }

    /// Take a node out of the cluster, as a crash would.
    ///
    /// # This cuts the network rather than halting the node
    ///
    /// Aborting the node's gRPC server closes its listener, which stops *inbound* RPCs
    /// only. `RaftNode::start` spawns its election and heartbeat loops detached, with no
    /// handle and no shutdown channel, so those keep running — a "stopped" leader goes on
    /// heartbeating its peers successfully and never loses leadership. The first version
    /// of this method did exactly that, and the survivors sat as followers of a node the
    /// test believed was gone.
    ///
    /// So the node is also isolated in both directions through the chaos rules. From
    /// every other node's perspective that is indistinguishable from a crash, which is
    /// what these tests need.
    ///
    /// **Requires the `chaos` feature.** Without it only the listener closes, and the
    /// node keeps leading. Tests that stop a node must be gated accordingly.
    pub async fn stop_node(&self, id: u64) {
        let others: Vec<u64> = self.ids.iter().copied().filter(|n| *n != id).collect();
        self.isolate(&[id], &others).await;

        let stopped = self.nodes.lock().expect("nodes mutex").remove(&id);
        if let Some(node) = stopped {
            node.server.abort();
            if let Err(err) = node.server.await {
                assert!(err.is_cancelled(), "Raft server {id} failed: {err}");
            }
        }
    }

    /// Add partition rules between two sets without discarding this cluster's existing
    /// rules, so a stop and a partition can be in force at once.
    async fn isolate(&self, group1: &[u64], group2: &[u64]) {
        let mut rules = self.current_rules();
        for a in group1 {
            for b in group2 {
                let rule = serde_json::json!({ "Partition": { "node1": a, "node2": b } });
                if !rules.contains(&rule) {
                    rules.push(rule);
                }
            }
        }
        chaos().replace_for(self.cluster_id, rules);
    }

    fn current_rules(&self) -> Vec<serde_json::Value> {
        chaos()
            .rules
            .lock()
            .expect("chaos rules mutex")
            .get(&self.cluster_id)
            .cloned()
            .unwrap_or_default()
    }

    /// Bring a stopped node back on its original address.
    pub async fn restart_node(&self, id: u64) -> anyhow::Result<()> {
        let addr = self
            .peers
            .iter()
            .find(|(peer, _)| *peer == id)
            .map(|(_, addr)| *addr)
            .ok_or_else(|| anyhow::anyhow!("node {id} is not part of this cluster"))?;

        let listener = TcpListener::bind(addr).await?;
        let node = Self::spawn_node(id, listener, self.peers.clone(), self.pki.clone())?;
        self.nodes.lock().expect("nodes mutex").insert(id, node);
        Ok(())
    }

    /// Propose a write through the current leader and wait for it to commit.
    ///
    /// # Why this retries
    ///
    /// A proposal accepted by a node that then loses leadership never commits: the entry
    /// is replaced by the next leader's, and `wait_commit` returns `Timeout` after ten
    /// seconds. That is a transient outcome, not a broken cluster, and re-proposing to the
    /// new leader is exactly what a real client does.
    ///
    /// Without this, `a_stale_read_needs_no_leader` failed the mutation-testing baseline
    /// with "commit failed: Timeout waiting for commit". It writes immediately after
    /// `await_leader` returns, which is the window where a freshly elected leader is most
    /// likely to be superseded, and it is asserting something about *stale reads* — so
    /// failing in its setup reports a problem it does not test.
    ///
    /// The retry is bounded and re-resolves the leader each time, so a cluster that
    /// genuinely cannot commit still fails rather than looping.
    pub async fn put(&self, key: &[u8], value: &[u8]) -> anyhow::Result<()> {
        self.put_among(self.node_ids(), key, value).await
    }

    /// A client on one side of a split can submit only to that side.
    pub async fn put_among(&self, ids: &[u64], key: &[u8], value: &[u8]) -> anyhow::Result<()> {
        const ATTEMPTS: usize = 3;
        let mut last_error = None;

        for attempt in 1..=ATTEMPTS {
            // Waited for, not read once. A leader can be absent for a moment at any
            // point in a test — an election timeout fires, the old leader steps down —
            // and reading `leader()` a single time turns that ordinary gap into a failed
            // write. The retry loop below already tolerates a *rejected* proposal; this
            // makes it tolerate a *missing* leader too, which is the same transient
            // condition one step earlier.
            //
            // `many_keys_all_commit` failed as "no leader to accept a write" on a loaded
            // machine for exactly this reason, twice taking a mutation baseline with it.
            let leader_id = match self.await_leader_among(ids, Duration::from_secs(10)).await {
                Ok(id) => id,
                Err(e) => {
                    last_error = Some(format!("attempt {attempt}: {e}"));
                    continue;
                }
            };
            let raft = self
                .raft_of(leader_id)
                .ok_or_else(|| anyhow::anyhow!("leader {leader_id} vanished"))?;

            let command = Command::Put {
                key: key.to_vec(),
                value: value.to_vec(),
            };
            let outcome = match raft.propose(command.serialize()).await {
                Ok(pending) => pending.wait_commit().await.map(|_| ()),
                Err(e) => Err(e),
            };

            match outcome {
                Ok(()) => return Ok(()),
                Err(e) => {
                    last_error = Some(format!("attempt {attempt} via node {leader_id}: {e}"));
                    // Let the next election settle before re-resolving the leader.
                    tokio::time::sleep(Duration::from_millis(250)).await;
                }
            }
        }

        Err(anyhow::anyhow!(
            "write did not commit after {ATTEMPTS} attempts; last error: {}",
            last_error.unwrap_or_else(|| "none recorded".into())
        ))
    }

    pub async fn linearizable_among(
        &self,
        ids: &[u64],
        key: &[u8],
    ) -> anyhow::Result<Option<Vec<u8>>> {
        let leader_id = self
            .leader_among(ids)
            .await
            .ok_or_else(|| anyhow::anyhow!("no leader to serve a linearizable read"))?;
        // A ReadIndex round-trip confirms this node still leads and that its
        // commit index is applied; without it the "leader" may be deposed and
        // serving stale state, which is precisely what R14 asks us to prove.
        let raft = self
            .raft_of(leader_id)
            .ok_or_else(|| anyhow::anyhow!("leader {leader_id} vanished"))?;
        let index = raft
            .read_index()
            .await
            .map_err(|e| anyhow::anyhow!("read_index failed: {e}"))?;
        raft.wait_for_apply(index)
            .await
            .map_err(|e| anyhow::anyhow!("wait_for_apply failed: {e}"))?;
        self.read_local(leader_id, key).await
    }

    /// Read a key under the requested consistency.
    pub async fn get(
        &self,
        key: &[u8],
        consistency: ReadConsistency,
    ) -> anyhow::Result<Option<Vec<u8>>> {
        match consistency {
            ReadConsistency::Linearizable => self.linearizable_among(self.node_ids(), key).await,
            ReadConsistency::Stale => {
                let (id, _) = self
                    .running()
                    .into_iter()
                    .next()
                    .ok_or_else(|| anyhow::anyhow!("no running node"))?;
                self.read_local(id, key).await
            }
            ReadConsistency::Follower => {
                let leader = self.leader().await;
                let follower = self
                    .running()
                    .into_iter()
                    .map(|(id, _)| id)
                    .find(|id| Some(*id) != leader)
                    .ok_or_else(|| anyhow::anyhow!("no follower available"))?;

                // ReadIndex from the leader, then read locally once applied.
                if let Some(leader_id) = leader {
                    let leader_raft = self
                        .raft_of(leader_id)
                        .ok_or_else(|| anyhow::anyhow!("leader {leader_id} vanished"))?;
                    let index = leader_raft
                        .read_index()
                        .await
                        .map_err(|e| anyhow::anyhow!("read_index failed: {e}"))?;
                    if let Some(raft) = self.raft_of(follower) {
                        raft.wait_for_apply(index)
                            .await
                            .map_err(|e| anyhow::anyhow!("follower apply failed: {e}"))?;
                    }
                }
                self.read_local(follower, key).await
            }
        }
    }

    /// Ask one specific node for a ReadIndex.
    ///
    /// Exists so a test can aim the call at a node it has deliberately isolated, which
    /// `get(Linearizable)` cannot do — that resolves the leader itself.
    pub async fn read_index_on(&self, id: u64) -> anyhow::Result<u64> {
        let raft = self
            .raft_of(id)
            .ok_or_else(|| anyhow::anyhow!("node {id} is not running"))?;
        raft.read_index()
            .await
            .map_err(|e| anyhow::anyhow!("read_index on node {id}: {e}"))
    }

    /// Read straight from one node's storage, with no coordination at all.
    pub async fn read_local(&self, id: u64, key: &[u8]) -> anyhow::Result<Option<Vec<u8>>> {
        let storage = {
            let guard = self.nodes.lock().expect("nodes mutex");
            guard
                .get(&id)
                .and_then(|n| n.manager.get_partition_storage(0))
                .ok_or_else(|| anyhow::anyhow!("node {id} has no storage for partition 0"))?
        };
        storage
            .get(key)
            .await
            .map_err(|e| anyhow::anyhow!("local read on node {id}: {e}"))
    }

    /// Whether every running node has applied `key = value`.
    pub async fn all_nodes_have(&self, key: &[u8], value: &[u8]) -> bool {
        for (id, _) in self.running() {
            match self.read_local(id, key).await {
                Ok(Some(found)) if found == value => {}
                _ => return false,
            }
        }
        true
    }

    /// Failure diagnostics only. Each field is sampled independently.
    pub async fn replication_report(&self, key: &[u8]) -> Vec<String> {
        let mut report = Vec::new();
        for &id in &self.ids {
            let Some(raft) = self.raft_of(id) else {
                report.push(format!("node {id} stopped"));
                continue;
            };
            let finished = self
                .nodes
                .lock()
                .expect("nodes mutex")
                .get(&id)
                .map(|node| node.server.is_finished());
            // The retained log length is not an absolute index after compaction.
            // Sample the term on both sides to expose an election during collection.
            let term = raft.current_term().await;
            let role = raft.get_state().await;
            let leader = raft.get_leader().await;
            let log_entries = raft.log_size().await;
            let commit = raft.commit_index().await;
            let applied = raft.last_applied().await;
            let value = self.read_local(id, key).await;
            let term_after = raft.current_term().await;
            report.push(format!(
                "node {id} server_finished={finished:?} term={term} role={role:?} leader={leader:?} \
                 log_entries={log_entries} commit={commit} applied={applied} value={value:?} term_after={term_after}"
            ));
        }
        report
    }

    /// Block until a leader exists, or fail with a message naming what was waited for.
    pub async fn await_leader(&self, within: Duration) -> anyhow::Result<u64> {
        self.await_leader_among(self.node_ids(), within).await
    }

    pub async fn await_leader_among(&self, ids: &[u64], within: Duration) -> anyhow::Result<u64> {
        let deadline = tokio::time::Instant::now() + within;
        loop {
            if let Some(id) = self.leader_among(ids).await {
                return Ok(id);
            }
            if tokio::time::Instant::now() >= deadline {
                anyhow::bail!("no leader elected within {within:?}");
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }
}

impl Drop for InProcessCluster {
    fn drop(&mut self) {
        // Leave no rules behind for the next cluster that reuses this process.
        chaos().replace_for(self.cluster_id, Vec::new());
        if let Ok(guard) = self.nodes.lock() {
            for node in guard.values() {
                node.server.abort();
            }
        }
    }
}
