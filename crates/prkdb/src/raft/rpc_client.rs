use crate::raft::config::NodeId;
use crate::raft::rpc::raft_service_client::RaftServiceClient;
use crate::raft::rpc::*;
use std::collections::HashMap;
use std::sync::Arc;
use thiserror::Error;
use tokio::sync::RwLock;
use tonic::transport::Channel;

pub(super) const QUORUM_HEADER: &str = "x-prkdb-read-quorum";

fn confirmed_index(response: tonic::Response<ReadIndexResponse>, term: u64) -> Option<u64> {
    // Older leaders can report success without checking a quorum. Accept
    // exactly one marker from a peer implementing the confirmed read contract.
    let mut markers = response.metadata().get_all(QUORUM_HEADER).iter();
    if markers.next()?.as_bytes() != b"v1" || markers.next().is_some() {
        return None;
    }
    let body = response.get_ref();
    (body.success && body.term == term && body.read_index > 0).then_some(body.read_index)
}

#[derive(Error, Debug)]
pub enum RpcError {
    #[error("Transport error: {0}")]
    Transport(#[from] tonic::transport::Error),

    #[error("RPC error: {0}")]
    Rpc(#[source] Box<tonic::Status>),

    #[error("Invalid URI: {0}")]
    InvalidUri(String),
}

impl From<tonic::Status> for RpcError {
    fn from(status: tonic::Status) -> Self {
        Self::Rpc(Box::new(status))
    }
}

/// Fault-injection rules, read from the file named by `CHAOS_CONFIG_PATH`.
///
/// Compiled only under the `chaos` feature. Before that gate existed this shipped in
/// release builds, where the check read an environment variable, then read and JSON-parsed
/// a file, on every `get_client` call — and gave anyone who could write that file the
/// ability to partition a live cluster.
#[cfg(feature = "chaos")]
#[derive(Debug, serde::Deserialize)]
pub enum ChaosRule {
    Partition { node1: u64, node2: u64 },
    Delay { src: u64, dst: u64, ms: u64 },
    Drop { src: u64, dst: u64, rate: f64 },
}

/// How this pool dials peers.
///
/// Without it, `get_client` built `http://{addr}` unconditionally — so a cluster whose
/// servers required client certificates could not form at all: every peer dialled
/// plaintext at a TLS listener and the handshake failed. `PeerIdentity::MutualTls` was
/// therefore selectable and unusable, which is worse than unavailable, because the node
/// starts and only replication is broken (spec S-10).
#[derive(Clone, Default)]
pub struct PeerTls {
    /// PEM client certificate this node presents to its peers.
    pub cert_pem: Vec<u8>,
    /// PEM private key for `cert_pem`.
    pub key_pem: Vec<u8>,
    /// PEM CA that peers' server certificates must chain to.
    pub ca_pem: Vec<u8>,
    /// Name to verify against the peer's certificate.
    pub domain: String,
}

/// Manages gRPC connections to peer Raft nodes
pub struct RpcClientPool {
    /// This pool's own node id. Currently read only by the chaos fault injector, so it
    /// is dead code without that feature — kept because it identifies the pool and the
    /// peer-authentication work in the production-security plan will need it.
    #[cfg_attr(not(feature = "chaos"), allow(dead_code))]
    local_node_id: NodeId,
    clients: Arc<RwLock<HashMap<NodeId, RaftServiceClient<Channel>>>>,
    /// `None` dials plaintext, which is what a cluster without peer certificates wants.
    tls: Option<PeerTls>,
}

impl RpcClientPool {
    pub fn new(local_node_id: NodeId) -> Self {
        Self {
            local_node_id,
            clients: Arc::new(RwLock::new(HashMap::new())),
            tls: None,
        }
    }

    /// Dial peers over TLS, presenting this node's certificate.
    ///
    /// Required whenever the servers are configured with a client CA: they will demand a
    /// certificate, and a plaintext dial never gets far enough to present one.
    pub fn with_tls(mut self, tls: PeerTls) -> Self {
        self.tls = Some(tls);
        self
    }

    /// Check if we should block or delay traffic to the target node based on chaos rules
    #[cfg(feature = "chaos")]
    async fn check_chaos(&self, target_node: NodeId) -> Result<(), RpcError> {
        if let Ok(config_path) = std::env::var("CHAOS_CONFIG_PATH") {
            if let Ok(content) = tokio::fs::read_to_string(config_path).await {
                if let Ok(rules) = serde_json::from_str::<Vec<ChaosRule>>(&content) {
                    for rule in rules {
                        match rule {
                            ChaosRule::Partition { node1, node2 } => {
                                if (self.local_node_id == node1 && target_node == node2)
                                    || (self.local_node_id == node2 && target_node == node1)
                                {
                                    return Err(
                                        tonic::Status::unavailable("Chaos partition").into()
                                    );
                                }
                            }
                            ChaosRule::Delay { src, dst, ms } => {
                                if self.local_node_id == src && target_node == dst {
                                    tokio::time::sleep(std::time::Duration::from_millis(ms)).await;
                                }
                            }
                            ChaosRule::Drop { src, dst, rate } => {
                                if self.local_node_id == src
                                    && target_node == dst
                                    && rand::random::<f64>() < rate
                                {
                                    return Err(tonic::Status::unavailable("Chaos drop").into());
                                }
                            }
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// Get or create a client for the given node
    async fn get_client(
        &self,
        node_id: NodeId,
        addr: &str,
    ) -> Result<RaftServiceClient<Channel>, RpcError> {
        // Cache hit first. The chaos check below used to run ahead of this, putting a
        // file read and a JSON parse in front of every cached connection.
        {
            let clients = self.clients.read().await;
            if let Some(client) = clients.get(&node_id) {
                #[cfg(feature = "chaos")]
                self.check_chaos(node_id).await?;
                return Ok(client.clone());
            }
        }

        #[cfg(feature = "chaos")]
        self.check_chaos(node_id).await?;

        // Create new client. The scheme must match how the peer is listening: dialling
        // http:// at a TLS listener fails the handshake, which is what made mTLS peer
        // authentication unusable in a real cluster.
        let channel = match &self.tls {
            None => {
                Channel::from_shared(format!("http://{}", addr))
                    .map_err(|e| RpcError::InvalidUri(e.to_string()))?
                    .connect()
                    .await?
            }
            Some(tls) => {
                let client_tls = tonic::transport::ClientTlsConfig::new()
                    .domain_name(tls.domain.clone())
                    .ca_certificate(tonic::transport::Certificate::from_pem(&tls.ca_pem))
                    .identity(tonic::transport::Identity::from_pem(
                        &tls.cert_pem,
                        &tls.key_pem,
                    ));
                Channel::from_shared(format!("https://{}", addr))
                    .map_err(|e| RpcError::InvalidUri(e.to_string()))?
                    .tls_config(client_tls)?
                    .connect()
                    .await?
            }
        };

        let client = RaftServiceClient::new(channel);

        // Cache it
        {
            let mut clients = self.clients.write().await;
            clients.insert(node_id, client.clone());
        }

        tracing::debug!("Created new RPC client for node {} at {}", node_id, addr);
        Ok(client)
    }

    pub(super) async fn send_read_index(
        &self,
        leader_id: NodeId,
        addr: &str,
        term: u64,
        partition_id: u64,
    ) -> Result<Option<u64>, RpcError> {
        let mut client = self.get_client(leader_id, addr).await?;
        let mut request = tonic::Request::new(ReadIndexRequest {
            term,
            leader_id,
            uuid: String::new(),
        });
        request.metadata_mut().insert(
            "x-prkdb-partition-id",
            partition_id.to_string().parse().unwrap(),
        );
        match client.read_index(request).await {
            Ok(reply) => Ok(confirmed_index(reply, term)),
            Err(error) => {
                self.remove_client(leader_id).await;
                Err(error.into())
            }
        }
    }

    /// Send RequestVote RPC to a peer
    pub async fn send_request_vote(
        &self,
        node_id: NodeId,
        addr: &str,
        request: RequestVoteRequest,
        partition_id: u64,
    ) -> Result<RequestVoteResponse, RpcError> {
        let mut client = self.get_client(node_id, addr).await?;
        let mut req = tonic::Request::new(request);
        req.metadata_mut().insert(
            "x-prkdb-partition-id",
            partition_id.to_string().parse().unwrap(),
        );

        match client.request_vote(req).await {
            Ok(response) => Ok(response.into_inner()),
            Err(e) => {
                // Remove client from cache on failure to force reconnection
                self.remove_client(node_id).await;
                Err(e.into())
            }
        }
    }

    /// Send PreVote RPC to a peer (§9.6 Pre-Vote protocol)
    pub async fn send_pre_vote(
        &self,
        node_id: NodeId,
        addr: &str,
        request: PreVoteRequest,
        partition_id: u64,
    ) -> Result<PreVoteResponse, RpcError> {
        let mut client = self.get_client(node_id, addr).await?;
        let mut req = tonic::Request::new(request);
        req.metadata_mut().insert(
            "x-prkdb-partition-id",
            partition_id.to_string().parse().unwrap(),
        );

        match client.pre_vote(req).await {
            Ok(response) => Ok(response.into_inner()),
            Err(e) => {
                // Remove client from cache on failure to force reconnection
                self.remove_client(node_id).await;
                Err(e.into())
            }
        }
    }

    /// Send AppendEntries RPC to a peer
    pub async fn send_append_entries(
        &self,
        node_id: NodeId,
        addr: &str,
        request: AppendEntriesRequest,
        partition_id: u64,
    ) -> Result<AppendEntriesResponse, RpcError> {
        let mut client = self.get_client(node_id, addr).await?;
        let mut req = tonic::Request::new(request);
        req.metadata_mut().insert(
            "x-prkdb-partition-id",
            partition_id.to_string().parse().unwrap(),
        );

        match client.append_entries(req).await {
            Ok(response) => Ok(response.into_inner()),
            Err(e) => {
                // Remove client from cache on failure to force reconnection
                self.remove_client(node_id).await;
                Err(e.into())
            }
        }
    }

    /// Send InstallSnapshot RPC to a peer
    pub async fn send_install_snapshot(
        &self,
        node_id: NodeId,
        addr: &str,
        request: InstallSnapshotRequest,
        partition_id: u64,
    ) -> Result<InstallSnapshotResponse, RpcError> {
        let mut client = self.get_client(node_id, addr).await?;
        let mut req = tonic::Request::new(request);
        req.metadata_mut().insert(
            "x-prkdb-partition-id",
            partition_id.to_string().parse().unwrap(),
        );

        match client.install_snapshot(req).await {
            Ok(response) => Ok(response.into_inner()),
            Err(e) => {
                // Remove client from cache on failure to force reconnection
                self.remove_client(node_id).await;
                Err(e.into())
            }
        }
    }

    /// Remove a client from the pool (useful for reconnection)
    pub async fn remove_client(&self, node_id: NodeId) {
        let mut clients = self.clients.write().await;
        clients.remove(&node_id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn follower_barrier_rejects_unconfirmed_responses() {
        for (marker, term, success, read_index, expected) in [
            (None, 4, true, 9, None),
            (Some("v0"), 4, true, 9, None),
            (Some("v1"), 3, true, 9, None),
            (Some("v1"), 5, true, 9, None),
            (Some("v1"), 4, false, 9, None),
            (Some("v1"), 4, true, 0, None),
            (Some("v1"), 4, true, 9, Some(9)),
        ] {
            let mut reply = tonic::Response::new(ReadIndexResponse {
                term,
                success,
                read_index,
            });
            if let Some(value) = marker {
                reply
                    .metadata_mut()
                    .insert(QUORUM_HEADER, value.parse().unwrap());
            }
            assert_eq!(confirmed_index(reply, 4), expected);
        }
    }

    #[test]
    fn rpc_error_stays_small_for_result_callers() {
        assert!(std::mem::size_of::<RpcError>() <= 32);
    }

    /// A peer that is not listening must surface as an error rather than a default
    /// response. Returning `Ok(InstallSnapshotResponse::default())` would tell the leader
    /// the follower accepted the snapshot at term 0 — it would advance its match index
    /// for a follower that received nothing, and the snapshot would never be retried.
    #[tokio::test]
    async fn send_install_snapshot_reports_an_unreachable_peer() {
        // Bind then drop, so the address is one nothing is listening on rather than a
        // hard-coded guess that could collide with something real on the runner.
        let addr = {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("reserve a port");
            listener.local_addr().expect("reserved address")
        };

        let pool = RpcClientPool::new(1);
        let result = pool
            .send_install_snapshot(2, &addr.to_string(), InstallSnapshotRequest::default(), 0)
            .await;

        assert!(
            matches!(result, Err(RpcError::Transport(_))),
            "expected a transport error, got {result:?}"
        );
    }

    #[cfg(feature = "chaos")]
    #[tokio::test]
    async fn chaos_partition_rule_refuses_matching_peer() {
        const CHILD: &str = "PRKDB_TEST_CHAOS_PARTITION_CHILD";
        const CHECKED: &str = "matching peer refused by chaos partition";
        if std::env::var_os(CHILD).is_some() {
            let result = RpcClientPool::new(1).check_chaos(2).await;
            assert!(
                matches!(result, Err(RpcError::Rpc(status)) if status.code() == tonic::Code::Unavailable)
            );
            println!("{CHECKED}");
            return;
        }

        // A process-wide rule would also partition concurrent RPC tests.
        let dir = tempfile::tempdir().expect("chaos rules directory");
        let rules_path = dir.path().join("chaos.json");
        std::fs::write(&rules_path, r#"[{"Partition":{"node1":1,"node2":2}}]"#)
            .expect("write chaos rules");

        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "raft::rpc_client::tests::chaos_partition_rule_refuses_matching_peer",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .env("CHAOS_CONFIG_PATH", &rules_path)
            .output()
            .expect("run isolated chaos test");
        // A stale exact filter also exits successfully with zero tests.
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains(CHECKED),
            "isolated chaos test exited with {}\n{stdout}\n{}",
            output.status,
            String::from_utf8_lossy(&output.stderr)
        );
    }
}
