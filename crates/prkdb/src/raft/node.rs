#![allow(
    clippy::let_underscore_must_use,
    clippy::let_underscore_future,
    reason = "not yet audited for spec §8: phase 4 Raft"
)]
#![allow(clippy::type_complexity)]
use super::config::{ClusterConfig, NodeId};
use dashmap::DashMap;
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::{mpsc, oneshot, Notify, RwLock};

/// State of the Raft node
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RaftState {
    Follower,
    Candidate,
    Leader,
}

use crate::storage::WalStorageAdapter;
use thiserror::Error;

#[derive(Error, Debug)]
pub enum RaftError {
    #[error("Not leader. Leader is {0:?}")]
    NotLeader(Option<NodeId>),
    #[error("Storage error: {0}")]
    Storage(#[from] prkdb_types::error::StorageError),
    #[error("Timeout waiting for commit")]
    Timeout,
}

/// Handle for an async proposal
/// Allows caller to await commit without blocking the proposal path
pub struct ProposeHandle {
    /// Receiver for the commit notification
    commit_rx: oneshot::Receiver<Result<u64, RaftError>>,
    /// Index of the proposed entry
    index: u64,
}

impl ProposeHandle {
    /// Wait for the proposal to be committed (with timeout)
    pub async fn wait_commit(self) -> Result<u64, RaftError> {
        match tokio::time::timeout(std::time::Duration::from_secs(10), self.commit_rx).await {
            Ok(Ok(result)) => result,
            Ok(Err(_)) => Err(RaftError::Storage(
                prkdb_types::error::StorageError::Internal("Commit notification dropped".into()),
            )),
            Err(_) => Err(RaftError::Timeout),
        }
    }

    /// Get the log index (available immediately)
    pub fn index(&self) -> u64 {
        self.index
    }
}

#[derive(Debug, Clone, Copy)]
pub struct AppendEntriesResult {
    pub term: u64,
    pub success: bool,
    pub conflict_index: u64,
    pub conflict_term: u64,
}

/// Log entry in the Raft log
#[derive(Debug, Clone)]
pub struct LogEntry {
    pub term: u64,
    pub index: u64,
    pub data: Vec<u8>,
}

/// Tracks an in-flight AppendEntries RPC
#[derive(Debug, Clone)]
#[allow(dead_code)]
struct InFlightRpc {
    start_index: u64,
    end_index: u64,
    sent_at: Instant,
}

/// Per-follower state for pipelined replication
#[derive(Debug)]
struct FollowerState {
    next_index: u64,
    match_index: u64,
    in_flight: VecDeque<InFlightRpc>,
    max_in_flight: usize, // Window size (e.g., 5)
}

impl FollowerState {
    fn new(log_len: u64) -> Self {
        Self {
            next_index: log_len.saturating_add(1),
            match_index: 0,
            in_flight: VecDeque::new(),
            max_in_flight: 50, // MAXIMUM pipelining - absolute limit
        }
    }

    fn can_send_more(&self) -> bool {
        self.in_flight.len() < self.max_in_flight
    }

    fn add_in_flight(&mut self, start: u64, end: u64) {
        self.in_flight.push_back(InFlightRpc {
            start_index: start,
            end_index: end,
            sent_at: Instant::now(),
        });
    }

    fn handle_success(&mut self, match_index: u64) -> bool {
        // Find and remove the corresponding in-flight RPC
        let mut found = false;
        self.in_flight.retain(|rpc| {
            if rpc.end_index == match_index {
                found = true;
                false // Remove this one
            } else {
                true // Keep others
            }
        });

        if found {
            self.match_index = self.match_index.max(match_index);
            self.next_index = self.match_index.saturating_add(1);
        }
        found
    }

    fn handle_failure(&mut self, conflicting_index: u64) {
        // Clear in-flight queue and retry from conflict point
        self.in_flight.clear();
        self.next_index = conflicting_index.max(1);
    }
}

use super::state_machine::StateMachine;

/// The highest index reached by strictly more than half the voters.
/// The leader always contributes one index.
fn majority_match_index(indices: &mut [u64]) -> u64 {
    indices.sort_unstable();
    indices[(indices.len() - 1) / 2]
}

type Reply = oneshot::Sender<Result<u64, RaftError>>;
struct Proposal {
    term: u64,
    data: Vec<u8>,
    reply: Reply,
}

/// Core Raft node structure
pub struct RaftNode {
    /// Membership is fixed for the lifetime of this node. Only a unique
    /// voter set containing this node can count its implicit self vote.
    majority: Option<usize>,
    config: ClusterConfig,

    /// Persistent storage for Raft log
    storage: Arc<WalStorageAdapter>,

    /// State machine for applying committed entries
    state_machine: Arc<dyn StateMachine>,

    /// RPC pool, captured when `start` runs.
    ///
    /// ReadIndex needs to talk to peers, and previously only the background loops held a
    /// pool. Without it `read_index` could do nothing but trust local state — which is
    /// exactly the bug it now exists to prevent.
    rpc_pool: Arc<RwLock<Option<Arc<super::rpc_client::RpcClientPool>>>>,

    /// Current state (Follower, Candidate, Leader)
    state: Arc<RwLock<RaftState>>,

    /// Current term
    current_term: Arc<RwLock<u64>>,

    /// ID of the candidate voted for in current term
    voted_for: Arc<RwLock<Option<NodeId>>>,

    /// ID of the current leader (if known)
    leader_id: Arc<RwLock<Option<NodeId>>>,

    /// Index of highest log entry known to be committed
    commit_index: Arc<RwLock<u64>>,

    /// Index of highest log entry applied to state machine
    last_applied: Arc<RwLock<u64>>,

    // Leader state (volatile, reinitialized after election)
    /// Follower replication state (includes next_index, match_index, in-flight RPCs)
    followers: Arc<RwLock<HashMap<NodeId, FollowerState>>>,

    /// In-memory log (for simplicity in Phase 6.7)
    log: Arc<RwLock<Vec<LogEntry>>>,

    /// Logical index of the first entry in the log vector (handles truncation)
    log_start_index: Arc<RwLock<u64>>,

    /// Trigger for immediate replication
    replication_trigger: Arc<Notify>,

    /// Channel for sending proposals to the batching loop
    proposal_tx: mpsc::Sender<Proposal>,

    /// Receiver for proposals (moved out during start)
    proposal_rx: Arc<tokio::sync::Mutex<Option<mpsc::Receiver<Proposal>>>>,

    /// Notify to reset election timer
    heartbeat_notify: Arc<Notify>,

    /// Notify when commit_index advances (for event-driven apply loop)
    commit_notify: Arc<Notify>,

    /// Indexed by log position, scoped to one leadership term.
    commit_waiters: Arc<DashMap<u64, Vec<Reply>>>,
    apply_failed: std::sync::atomic::AtomicBool,

    // A blocking file write can outlive a cancelled caller.
    snapshot_writer: Arc<tokio::sync::Mutex<()>>,

    // Snapshot state
    /// Index of last entry included in snapshot
    snapshot_index: Arc<RwLock<u64>>,

    /// Term of last entry included in snapshot
    snapshot_term: Arc<RwLock<u64>>,

    /// The actual snapshot data (or None if no snapshot yet)
    snapshot_data: Arc<RwLock<Option<Vec<u8>>>>,

    /// Last time a valid heartbeat was received (for Pre-Vote leader lease)
    last_heartbeat_time: Arc<RwLock<Instant>>,

    /// Minimum election timeout (for Pre-Vote leader lease check)
    election_timeout_min: std::time::Duration,
}

impl RaftNode {
    pub fn new(
        config: ClusterConfig,
        storage: Arc<WalStorageAdapter>,
        state_machine: Arc<dyn StateMachine>,
    ) -> Self {
        let (tx, rx) = mpsc::channel(10000);

        // Try to load snapshot
        let mut snapshot_index_val = 0;
        let mut snapshot_term_val = 0;
        let mut snapshot_data_val = None;
        let mut log_start_index_val = 1;

        let snapshot_path = storage.get_log_dir().join("snapshot.bin");
        if snapshot_path.exists() {
            if let Ok(encoded) = std::fs::read(&snapshot_path) {
                // A whole snapshot can be far larger than one record, so the decode limit
                // scales with the file (`prkdb_types::codec::decode_file`).
                let decoded = prkdb_types::codec::decode_file::<(u64, u64, Vec<u8>)>(&encoded)
                    .ok()
                    // An index of u64::MAX leaves no next index: not a snapshot this node
                    // could have written.
                    .filter(|(state, _)| state.0 != u64::MAX);
                if let Some((state, _)) = decoded {
                    tracing::info!(
                        "Loaded snapshot from disk: index {}, term {}",
                        state.0,
                        state.1
                    );
                    snapshot_index_val = state.0;
                    snapshot_term_val = state.1;
                    snapshot_data_val = Some(state.2);
                    log_start_index_val = snapshot_index_val + 1;
                } else {
                    tracing::warn!("Failed to decode snapshot file");
                }
            } else {
                tracing::warn!("Failed to read snapshot file");
            }
        }

        tracing::info!(
            "[RAFTNODE-NEW] Creating node with listen_addr: {}, local_node_id: {}",
            config.listen_addr,
            config.local_node_id
        );

        Self {
            majority: {
                let ids: std::collections::HashSet<_> =
                    config.nodes.iter().map(|(id, _)| *id).collect();
                (ids.len() == config.nodes.len() && ids.contains(&config.local_node_id))
                    .then_some(ids.len() / 2 + 1)
            },
            config: config.clone(),
            storage,
            state_machine,
            state: Arc::new(RwLock::new(RaftState::Follower)),
            rpc_pool: Arc::new(RwLock::new(None)),
            current_term: Arc::new(RwLock::new(0)),
            voted_for: Arc::new(RwLock::new(None)),
            leader_id: Arc::new(RwLock::new(None)),
            commit_index: Arc::new(RwLock::new(snapshot_index_val)),
            last_applied: Arc::new(RwLock::new(snapshot_index_val)),
            followers: Arc::new(RwLock::new(HashMap::new())),
            log: Arc::new(RwLock::new(Vec::new())),
            log_start_index: Arc::new(RwLock::new(log_start_index_val)),
            replication_trigger: Arc::new(Notify::new()),
            proposal_tx: tx,
            proposal_rx: Arc::new(tokio::sync::Mutex::new(Some(rx))),
            heartbeat_notify: Arc::new(Notify::new()),
            commit_notify: Arc::new(Notify::new()),
            commit_waiters: Arc::new(DashMap::new()),
            apply_failed: Default::default(),
            snapshot_writer: Default::default(),
            snapshot_index: Arc::new(RwLock::new(snapshot_index_val)),
            snapshot_term: Arc::new(RwLock::new(snapshot_term_val)),
            snapshot_data: Arc::new(RwLock::new(snapshot_data_val)),
            last_heartbeat_time: Arc::new(RwLock::new(Instant::now())),
            election_timeout_min: std::time::Duration::from_millis(config.election_timeout_min_ms),
        }
    }

    async fn find_last_index_of_term(&self, term: u64) -> Option<u64> {
        let log = self.log.read().await;
        if let Some(entry) = log.iter().rev().find(|entry| entry.term == term) {
            return Some(entry.index);
        }
        drop(log);

        let snapshot_index = *self.snapshot_index.read().await;
        let snapshot_term = *self.snapshot_term.read().await;
        if snapshot_term == term && snapshot_index > 0 {
            Some(snapshot_index)
        } else {
            None
        }
    }

    /// Propose a new command to the cluster (async, non-blocking)
    /// Returns a ProposeHandle that can be awaited for commit
    pub async fn propose(&self, data: Vec<u8>) -> Result<ProposeHandle, RaftError> {
        self.ensure_applying()?;
        let term_guard = self.current_term.read().await;
        if *self.state.read().await != RaftState::Leader {
            return Err(RaftError::NotLeader(self.get_leader().await));
        }

        let term = *term_guard;
        drop(term_guard);
        // 2. Append to local log (via batching channel)
        let (tx, rx) = oneshot::channel();
        self.proposal_tx
            .send(Proposal {
                term,
                data,
                reply: tx,
            })
            .await
            .map_err(|_| {
                RaftError::Storage(prkdb_types::error::StorageError::Internal(
                    "Proposal channel closed".into(),
                ))
            })?;

        let index = rx.await.map_err(|_| {
            RaftError::Storage(prkdb_types::error::StorageError::Internal(
                "Proposal dropped".into(),
            ))
        })??;

        // 3. Create a commit notification channel
        let (commit_tx, commit_rx) = oneshot::channel();

        // 4. Register for commit notification
        self.register_commit_waiter(term, index, commit_tx).await;

        // 5. Return handle immediately (non-blocking!)
        Ok(ProposeHandle { commit_rx, index })
    }

    fn ensure_applying(&self) -> Result<(), RaftError> {
        if self.apply_failed.load(std::sync::atomic::Ordering::Acquire) {
            return Err(prkdb_types::error::StorageError::Replication(
                "Raft state machine halted at a missing or failed entry".into(),
            )
            .into());
        }
        Ok(())
    }

    fn unconfirmed() -> RaftError {
        RaftError::Storage(prkdb_types::error::StorageError::WriteNotConfirmed(
            "Leadership changed or application stopped before confirmation".into(),
        ))
    }

    // Called under the state or application write lock. Registration holds
    // both read locks until insertion, so it cannot miss this drain.
    fn fail_commit_waiters(&self) {
        self.commit_waiters.retain(|_, senders| {
            for tx in senders.drain(..) {
                let _ = tx.send(Err(Self::unconfirmed()));
            }
            false
        });
    }

    async fn register_commit_waiter(&self, term: u64, index: u64, tx: Reply) {
        let current = self.current_term.read().await;
        let state = self.state.read().await;
        let applied = self.last_applied.read().await;
        if *current != term || *state != RaftState::Leader || self.ensure_applying().is_err() {
            let _ = tx.send(Err(Self::unconfirmed()));
        } else if *applied >= index {
            let _ = tx.send(Ok(index));
        } else {
            self.commit_waiters.entry(index).or_default().push(tx);
        }
    }

    /// Notify all waiters for indices up to commit_index
    async fn notify_commit_waiters(&self, commit_index: u64) {
        let state = self.state.read().await;
        if *state != RaftState::Leader {
            return;
        }
        // Collect all indices that are now committed
        let committed_indices: Vec<u64> = self
            .commit_waiters
            .iter()
            .filter(|entry| *entry.key() <= commit_index)
            .map(|entry| *entry.key())
            .collect();

        // Notify and remove each index
        for index in committed_indices {
            if let Some((_, senders)) = self.commit_waiters.remove(&index) {
                for sender in senders {
                    // Ignore send errors (receiver may have been dropped)
                    let _ = sender.send(Ok(index));
                }
            }
        }
    }

    /// Get the current leader ID (if known)
    pub async fn get_leader(&self) -> Option<NodeId> {
        // If we are leader, return self
        if *self.state.read().await == RaftState::Leader {
            return Some(self.config.local_node_id);
        }

        // Otherwise return known leader
        *self.leader_id.read().await
    }

    /// Get the current state
    pub async fn get_state(&self) -> RaftState {
        *self.state.read().await
    }

    /// This node's current Raft term.
    ///
    /// Exposed because election safety — *at most one leader per term* — cannot be stated
    /// without it. Sampling only `get_state()` finds two nodes both believing they lead,
    /// which is legal during a partition provided their terms differ, so an assertion
    /// built on state alone is either wrong or vacuous.
    pub async fn current_term(&self) -> u64 {
        *self.current_term.read().await
    }

    /// Get the current size of the log
    pub async fn log_size(&self) -> usize {
        self.log.read().await.len()
    }

    /// Get the current commit index
    pub async fn commit_index(&self) -> u64 {
        *self.commit_index.read().await
    }

    /// Get the last applied index
    pub async fn last_applied(&self) -> u64 {
        *self.last_applied.read().await
    }

    /// Get the cluster configuration
    pub async fn get_config(&self) -> ClusterConfig {
        self.config.clone()
    }

    /// Handle ReadIndex RPC from a follower
    ///
    /// A stale caller term receives the current term and index zero, which
    /// the RPC reports as unsuccessful. For the current term, the same quorum
    /// and inherited-entry checks as [`Self::read_index`] apply. A read-only
    /// cluster can remain unable to serve these reads after an election until
    /// a current-term write commits the unresolved prefix.
    pub async fn handle_read_index(&self, term: u64) -> Result<(u64, u64), RaftError> {
        let current_term = *self.current_term.read().await;

        // The RPC encodes stale caller terms as success=false (index zero).
        // Local reads must never mistake that sentinel for a valid read.
        if term < current_term {
            return Ok((current_term, 0));
        }
        if term > current_term {
            return Err(RaftError::NotLeader(None));
        }
        Ok((term, self.confirmed_read_index(term).await?))
    }

    async fn confirmed_read_index(&self, term: u64) -> Result<u64, RaftError> {
        if *self.state.read().await != RaftState::Leader {
            return Err(RaftError::NotLeader(self.get_leader().await));
        }

        // The previous leader may have acknowledged an entry before its
        // commit watermark reached us. A quorum heartbeat proves leadership,
        // not whether that inherited suffix was committed. Until a write in
        // this term commits the prefix, refuse to serve an uncertain read.
        // Check the first pending entry: a newer proposal can hide an older
        // entry at the head of the suffix. No locks span the network round.
        let index = *self.commit_index.read().await;
        {
            let log = self.log.read().await;
            let pending = log.partition_point(|entry| entry.index <= index);
            if log.get(pending).is_some_and(|entry| entry.term != term) {
                return Err(prkdb_types::error::StorageError::Replication(
                    "ReadIndex unavailable until the inherited log prefix is committed".into(),
                )
                .into());
            }
        }
        self.confirm_leadership(term).await?;
        let current = self.current_term.read().await;
        if *current != term || *self.state.read().await != RaftState::Leader {
            return Err(RaftError::NotLeader(None));
        }
        self.ensure_applying()?;
        Ok(index)
    }

    /// ReadIndex: the commit index a linearizable read may be served at.
    ///
    /// # Why this contacts a quorum
    ///
    /// This used to return the local commit index on the strength of local state alone,
    /// with a comment saying a heartbeat round "should" happen and that trusting local
    /// leadership was "good enough for most cases". It is not good enough for the case
    /// that matters: **a leader partitioned away from its cluster does not know it has
    /// been deposed.** It keeps `RaftState::Leader` until it hears a higher term, and in
    /// the meantime it answered ReadIndex from a log the rest of the cluster had moved
    /// past — serving stale data through the API that advertises linearizability.
    ///
    /// `jepsen_consistency_tests::a_replicated_register_is_linearizable_across_a_partition`
    /// caught this: a read returned a value that no ordering of linearization points could
    /// explain. It reproduced on roughly two runs in five.
    ///
    /// Raft §6.4 requires the leader to confirm it is still leader by exchanging a round
    /// of heartbeats with a majority before serving a read. That is what happens here: the
    /// commit index is captured first, then a majority must acknowledge, then the index is
    /// returned. A leader that cannot reach a majority now fails the read instead of
    /// answering it wrongly.
    ///
    /// # Availability after an election
    ///
    /// A newly elected leader can have entries from a previous term without
    /// knowing whether the old leader acknowledged them. In that case this
    /// method returns a replication error. A quorum heartbeat alone cannot
    /// establish which writes committed. Committing a write in the new term
    /// establishes the prefix and allows reads again. No automatic no-op is
    /// appended, so a read-only workload can remain blocked indefinitely.
    /// Callers requiring linearizability must propagate the failure and must
    /// not silently fall back to a stale read.
    ///
    /// # Cost
    ///
    /// One round trip per linearizable read. That is the price of the guarantee; callers
    /// who do not want to pay it have `ReadConsistency::Stale`, which promises nothing and
    /// is honest about it.
    pub async fn read_index(&self) -> Result<u64, RaftError> {
        let current_term = *self.current_term.read().await;

        // Capture the index *before* confirming leadership. Doing it after would let a
        // commit that landed during the round leak into a read that is meant to reflect
        // the state as of the moment the read began.
        self.confirmed_read_index(current_term).await
    }

    /// Exchange a heartbeat round with a majority, proving this node still leads in `term`.
    ///
    /// A single-node cluster is its own majority and returns immediately; there is no one
    /// to ask and nothing a partition could hide.
    async fn confirm_leadership(&self, term: u64) -> Result<(), RaftError> {
        if *self.state.read().await != RaftState::Leader {
            return Err(RaftError::NotLeader(*self.leader_id.read().await));
        }

        let majority = self.majority.ok_or(RaftError::NotLeader(None))?;
        let peers: Vec<(NodeId, String)> = self
            .config
            .nodes
            .iter()
            .filter(|(id, _)| *id != self.config.local_node_id)
            .map(|(id, addr)| (*id, addr.to_string()))
            .collect();

        // Majority of the whole cluster, counting this node's own vote for itself.

        if 1 >= majority {
            return Ok(());
        }

        let Some(pool) = self.rpc_pool.read().await.clone() else {
            // start() has not run, so this node is not participating in a cluster and
            // cannot confirm anything. Refusing is the safe direction.
            return Err(RaftError::NotLeader(None));
        };

        let partition_id = self.config.partition_id;
        let leader_id = self.config.local_node_id;

        let mut round = futures::stream::FuturesUnordered::new();
        for (peer_id, addr) in peers {
            let pool = pool.clone();
            round.push(async move {
                // An empty AppendEntries is a heartbeat: it proves reachability and
                // current term without touching the log.
                let request = super::rpc::AppendEntriesRequest {
                    term,
                    leader_id,
                    prev_log_index: 0,
                    prev_log_term: 0,
                    // This probe proves no matching log prefix. Only ordinary
                    // replication may move the follower's commit watermark.
                    leader_commit: 0,
                    entries: vec![],
                };
                pool.send_append_entries(peer_id, &addr, request, partition_id)
                    .await
                    .map(|response| (response.term, response.success))
            });
        }

        use futures::StreamExt;
        let mut acks = 1usize; // this node
        while let Some(result) = round.next().await {
            match result {
                Ok((peer_term, _)) if peer_term > term => {
                    self.observe_term(peer_term).await;
                    // Someone has moved on; this node is not the leader any more, whatever
                    // its local state still says.
                    return Err(RaftError::NotLeader(None));
                }
                Ok((peer_term, true)) if peer_term == term => {
                    acks += 1;
                    if acks >= majority {
                        return Ok(());
                    }
                }
                // Unreachable peers are not failures in themselves — only failing to
                // reach a majority is.
                Ok(_) | Err(_) => {}
            }
        }

        Err(RaftError::NotLeader(None))
    }

    const APPLY_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

    /// Confirm the index at the leader, then serve only after applying it here.
    /// Include the peer RPC in the existing apply budget. Never redirect the
    /// actual data read or substitute a stale local read on failure.
    pub(crate) async fn follower_read_barrier(&self) -> Result<(), RaftError> {
        tokio::time::timeout(Self::APPLY_TIMEOUT, async {
            self.ensure_applying()?;
            let term = *self.current_term.read().await;
            let leader = self.get_leader().await.ok_or(RaftError::NotLeader(None))?;
            let index = if leader == self.config.local_node_id {
                self.confirmed_read_index(term).await?
            } else {
                let (_, addr) = self
                    .config
                    .nodes
                    .iter()
                    .find(|(id, _)| *id == leader)
                    .ok_or(RaftError::NotLeader(None))?;
                let pool = self
                    .rpc_pool
                    .read()
                    .await
                    .clone()
                    .ok_or(RaftError::NotLeader(None))?;
                let index = pool
                    .send_read_index(leader, &addr.to_string(), term, self.config.partition_id)
                    .await
                    .map_err(|e| {
                        RaftError::Storage(prkdb_types::error::StorageError::Replication(format!(
                            "ReadIndex from {leader} failed: {e}"
                        )))
                    })?
                    .ok_or(RaftError::NotLeader(None))?;
                if *self.current_term.read().await != term
                    || self.get_leader().await != Some(leader)
                {
                    return Err(RaftError::NotLeader(None));
                }
                index
            };
            self.wait_for_apply(index).await
        })
        .await
        .map_err(|_| RaftError::Timeout)?
    }

    fn within_apply_deadline(elapsed: std::time::Duration) -> bool {
        elapsed < Self::APPLY_TIMEOUT
    }

    /// Wait for last_applied to reach the given index
    ///
    /// Used by followers to wait before serving a read after ReadIndex.
    pub async fn wait_for_apply(&self, index: u64) -> Result<(), RaftError> {
        let start = std::time::Instant::now();

        while Self::within_apply_deadline(start.elapsed()) {
            let last_applied = *self.last_applied.read().await;
            self.ensure_applying()?;
            if last_applied >= index {
                return Ok(());
            }

            // Wait for apply loop notification
            tokio::select! {
                _ = self.commit_notify.notified() => continue,
                _ = tokio::time::sleep(std::time::Duration::from_millis(50)) => continue,
            }
        }

        Err(RaftError::Timeout)
    }

    // A failed directory sync can follow a successful rename, in which
    // case the temporary name is already gone.
    fn cleanup_snapshot_temp(path: &std::path::Path) -> std::io::Result<()> {
        match std::fs::remove_file(path) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            result => result,
        }
    }

    /// Persist the existing tuple format before advertising the new boundary.
    async fn save_snapshot(
        &self,
        index: u64,
        term: u64,
        data: Vec<u8>,
    ) -> Result<Vec<u8>, RaftError> {
        use prkdb_core::vfs::{StdVfs, Vfs};
        use std::io::Write;
        let dir = self.storage.get_log_dir().to_owned();
        let writer = self.snapshot_writer.clone().lock_owned().await;
        let failure =
            |msg: String| RaftError::Storage(prkdb_types::error::StorageError::Internal(msg));
        tokio::task::spawn_blocking(move || {
            let _writer = writer;
            let encoded = bincode::encode_to_vec((index, term, &data), bincode::config::standard())
                .map_err(|e| failure(e.to_string()))?;
            let tmp = dir.join(format!("snapshot-{}.tmp", uuid::Uuid::new_v4()));
            let mut file = std::fs::File::create_new(&tmp).map_err(|e| failure(e.to_string()))?;
            let result = (|| -> std::io::Result<()> {
                file.write_all(&encoded)?;
                file.sync_all()?;
                drop(file);
                std::fs::rename(&tmp, dir.join("snapshot.bin"))?;
                StdVfs.sync_dir(&dir)
            })();
            if let Err(error) = result {
                if let Err(cleanup) = Self::cleanup_snapshot_temp(&tmp) {
                    tracing::warn!("Failed to clean up snapshot: {cleanup}");
                }
                return Err(failure(error.to_string()));
            }
            Ok(data)
        })
        .await
        .map_err(|e| failure(e.to_string()))?
    }

    /// The application lock freezes the watermark and state together.
    /// Hold the log write lock only for publication and prefix removal.
    pub async fn compact_log(&self) -> Result<(), RaftError> {
        const LOG_SIZE_THRESHOLD: usize = 10000;
        const KEEP: u64 = 100;
        if self.log.read().await.len() < LOG_SIZE_THRESHOLD {
            return Ok(());
        }
        let applied = self.last_applied.write().await;
        self.ensure_applying()?;
        let index = *applied;
        if index <= *self.snapshot_index.read().await {
            return Ok(());
        }
        let term = {
            let log = self.log.read().await;
            if log.len() < LOG_SIZE_THRESHOLD {
                return Ok(());
            }
            let start = *self.log_start_index.read().await;
            index
                .checked_sub(start)
                .and_then(|n| log.get(n as usize))
                .filter(|e| e.index == index)
                .map(|e| e.term)
                .ok_or_else(|| {
                    RaftError::Storage(prkdb_types::error::StorageError::Internal(
                        "Missing applied entry at snapshot boundary".into(),
                    ))
                })?
        };
        let data = self.state_machine.snapshot().await.map_err(|e| {
            RaftError::Storage(prkdb_types::error::StorageError::Internal(format!(
                "Snapshot failed: {e}"
            )))
        })?;
        let data = self.save_snapshot(index, term, data).await?;
        let mut log = self.log.write().await;
        let mut start = self.log_start_index.write().await;
        let mut snapshot_index = self.snapshot_index.write().await;
        let mut snapshot_term = self.snapshot_term.write().await;
        let mut snapshot_data = self.snapshot_data.write().await;
        *snapshot_index = index;
        *snapshot_term = term;
        *snapshot_data = Some(data);
        let keep_from = index.saturating_sub(KEEP) + 1;
        let count = keep_from.saturating_sub(*start);
        if count != 0 {
            log.drain(..count as usize);
            *start = keep_from;
        }
        Ok(())
    }

    /// Get log entries starting from a specific index
    async fn get_entries_from(&self, start_index: u64) -> Vec<LogEntry> {
        let log = self.log.read().await;
        let log_start = *self.log_start_index.read().await;

        if start_index < log_start {
            // Entries have been compacted
            return Vec::new();
        }

        let vec_idx = (start_index - log_start) as usize;
        if vec_idx < log.len() {
            log[vec_idx..].to_vec()
        } else {
            Vec::new()
        }
    }

    /// Get previous log index and term for a follower
    async fn get_prev_log_info(&self, next_idx: u64) -> (u64, u64) {
        if next_idx <= 1 {
            return (0, 0);
        }

        let prev_index = next_idx - 1;
        let log_start = *self.log_start_index.read().await;

        // Check if prev_index is in the log
        if prev_index >= log_start {
            let log = self.log.read().await;
            let vec_idx = (prev_index - log_start) as usize;
            if vec_idx < log.len() {
                let prev_entry = &log[vec_idx];
                return (prev_entry.index, prev_entry.term);
            }
        }

        // Check if prev_index is the snapshot index
        let snapshot_index = *self.snapshot_index.read().await;
        if prev_index == snapshot_index {
            return (snapshot_index, *self.snapshot_term.read().await);
        }

        (0, 0)
    }

    /// Get the index and term of the last log entry
    async fn get_last_log_info(&self) -> (u64, u64) {
        let log = self.log.read().await;
        let log_start = *self.log_start_index.read().await;

        if log.is_empty() {
            // If log is empty, check snapshot
            let snapshot_index = *self.snapshot_index.read().await;
            let snapshot_term = *self.snapshot_term.read().await;
            return (snapshot_index, snapshot_term);
        }

        let last_idx = log_start + (log.len() as u64 - 1);
        let last_term = log.last().unwrap().term;
        (last_idx, last_term)
    }

    /// Update commit index based on match_index (called by leader)
    async fn update_commit_index(&self) {
        let term = self.current_term.read().await;
        let state = self.state.read().await;
        if *state != RaftState::Leader {
            return;
        }
        let mut commit = self.commit_index.write().await;
        let followers = self.followers.read().await;
        let log = self.log.read().await;
        let mut indices = Vec::with_capacity(self.config.nodes.len());
        if self.majority.is_none() {
            return;
        }
        for (id, _) in &self.config.nodes {
            indices.push(if *id == self.config.local_node_id {
                log.last().map_or(0, |e| e.index)
            } else {
                followers.get(id).map_or(0, |peer| peer.match_index)
            });
        }
        let candidate = majority_match_index(&mut indices);
        if candidate <= *commit {
            return;
        }
        let Ok(pos) = log.binary_search_by_key(&candidate, |entry| entry.index) else {
            return;
        };
        if log[pos].term != *term {
            return;
        }
        *commit = candidate;
        crate::prometheus_metrics::RAFT_COMMIT_INDEX
            .with_label_values(&[&self.config.local_node_id.to_string(), "0"])
            .set(candidate as f64);
        drop(commit);
        self.commit_notify.notify_waiters();
    }

    /// Handle RequestVote RPC
    pub async fn handle_request_vote(
        &self,
        term: u64,
        candidate_id: NodeId,
        candidate_last_log_index: u64,
        candidate_last_log_term: u64,
    ) -> (u64, bool) {
        let mut current_term = self.current_term.write().await;
        let mut voted_for = self.voted_for.write().await;
        let mut state = self.state.write().await;

        // 1. Reply false if term < currentTerm
        if term < *current_term {
            return (*current_term, false);
        }

        // If RPC request or response contains term > currentTerm:
        // set currentTerm = term, convert to follower
        if term > *current_term {
            *current_term = term;
            *state = RaftState::Follower;
            self.fail_commit_waiters();
            *voted_for = None;
        }

        // 2. If votedFor is null or candidateId, and candidate's log is at least
        // as up-to-date as receiver's log, grant vote
        let vote_granted = if voted_for.is_none() || *voted_for == Some(candidate_id) {
            // Check if candidate's log is at least as up-to-date
            // Drop locks before calling get_last_log_info (avoid deadlock)
            drop(current_term);
            drop(state);
            drop(voted_for);

            let (my_last_index, my_last_term) = self.get_last_log_info().await;

            // Candidate's log is up-to-date if:
            // - candidate's last term > my last term, OR
            // - same term and candidate's index >= my index
            let log_ok = candidate_last_log_term > my_last_term
                || (candidate_last_log_term == my_last_term
                    && candidate_last_log_index >= my_last_index);

            // Re-acquire locks
            current_term = self.current_term.write().await;
            voted_for = self.voted_for.write().await;
            // state = self.state.write().await; // Unused

            // The `voted_for.is_none()` test above was made before those locks were
            // released, so by itself it says nothing about now. A second candidate's
            // RequestVote for this same term runs this whole window concurrently and
            // reaches this point too: both saw no vote cast, and both would assign
            // `voted_for` and be told yes. One vote, two candidates — and in a three-node
            // cluster that is a majority each, so both lead the same term. At most one
            // vote per term is exactly what makes at most one leader per term possible.
            //
            // The term is re-checked for the same reason: it can advance while the locks
            // are down, and a vote cast for a term this node has already left is a vote
            // it never should have given.
            //
            // Re-testing here rather than holding the locks across `get_last_log_info`
            // keeps the existing lock order — every RPC handler takes `current_term`
            // first and the log after — so the two cannot deadlock against each other.
            log_ok
                && *current_term == term
                && (voted_for.is_none() || *voted_for == Some(candidate_id))
        } else {
            false
        };

        if vote_granted {
            *voted_for = Some(candidate_id);
            // Reset election timer
            self.heartbeat_notify.notify_waiters();
        }

        (*current_term, vote_granted)
    }

    /// Handle PreVote RPC (§9.6 Pre-Vote protocol)
    /// Unlike RequestVote, this does NOT change votedFor or term.
    /// Used to check if a candidate would win an election before incrementing term.
    pub async fn handle_pre_vote(
        &self,
        term: u64,
        candidate_id: NodeId,
        candidate_last_log_index: u64,
        candidate_last_log_term: u64,
    ) -> (u64, bool) {
        let current_term = *self.current_term.read().await;

        // Deny if candidate's term is less than ours
        if term < current_term {
            tracing::debug!(
                "PreVote denied: candidate {} term {} < current term {}",
                candidate_id,
                term,
                current_term
            );
            return (current_term, false);
        }

        // Leader lease check: deny if we recently received heartbeat from leader
        let since_heartbeat = self.last_heartbeat_time.read().await.elapsed();
        if since_heartbeat < self.election_timeout_min {
            tracing::debug!(
                "PreVote denied: received heartbeat {:?} ago (min timeout {:?})",
                since_heartbeat,
                self.election_timeout_min
            );
            return (current_term, false);
        }

        // Check if candidate's log is at least as up-to-date as ours
        let (my_last_index, my_last_term) = self.get_last_log_info().await;
        let log_ok = candidate_last_log_term > my_last_term
            || (candidate_last_log_term == my_last_term
                && candidate_last_log_index >= my_last_index);

        tracing::debug!(
            "PreVote from {}: term={}, log_ok={}, my_last=({},{}), candidate_last=({},{})",
            candidate_id,
            term,
            log_ok,
            my_last_index,
            my_last_term,
            candidate_last_log_index,
            candidate_last_log_term
        );

        (current_term, log_ok)
    }

    /// Handle InstallSnapshot RPC from leader
    pub async fn handle_install_snapshot(
        &self,
        term: u64,
        leader_id: NodeId,
        last_included_index: u64,
        last_included_term: u64,
        snapshot_data: Vec<u8>,
    ) -> (u64, bool) {
        let mut current_term = self.current_term.write().await;
        let mut state = self.state.write().await;
        let mut voted_for = self.voted_for.write().await;

        // 1. Reply false if term < currentTerm
        if term < *current_term {
            return (*current_term, false);
        }

        // Two leaders in one term violate election safety. Revoke local
        // authority and reject this RPC before it can replace a proposal.
        if term == *current_term && *state == RaftState::Leader {
            *state = RaftState::Follower;
            self.fail_commit_waiters();
            *self.leader_id.write().await = None;
            return (*current_term, false);
        }

        // The log restarts at `last_included_index + 1`, which must exist (RFT-11: the
        // index is peer-supplied).
        let Some(next_log_index) = last_included_index.checked_add(1) else {
            tracing::warn!(
                "Rejected InstallSnapshot from {leader_id}: last_included_index is u64::MAX"
            );
            return (*current_term, false);
        };

        // If RPC request or response contains term > currentTerm:
        // set currentTerm = term, convert to follower
        if term > *current_term {
            *current_term = term;
            *state = RaftState::Follower;
            self.fail_commit_waiters();
            *voted_for = None;
            *self.leader_id.write().await = Some(leader_id);
        }

        // If we receive InstallSnapshot from current leader, we are a follower
        if *state == RaftState::Candidate {
            *state = RaftState::Follower;
            self.fail_commit_waiters();
            *self.leader_id.write().await = Some(leader_id);
        }

        // Also update leader_id if it's None
        if self.leader_id.read().await.is_none() {
            *self.leader_id.write().await = Some(leader_id);
        }

        tracing::info!(
            "Received InstallSnapshot from leader {} at index {}/term {}, size {} bytes",
            leader_id,
            last_included_index,
            last_included_term,
            snapshot_data.len()
        );

        // Serialize installation with elections, appends, compaction and apply.
        // An older snapshot must not discard an already committed suffix.
        drop(voted_for);
        let mut commit = self.commit_index.write().await;
        let mut applied = self.last_applied.write().await;
        if last_included_index <= *commit
            || last_included_index <= *applied
            || last_included_term > term
            || self.ensure_applying().is_err()
        {
            return (*current_term, false);
        }
        // Cancellation or partial restore leaves the state uncertain. Refuse
        // service until all fields have been published as a single transition.
        self.apply_failed
            .store(true, std::sync::atomic::Ordering::Release);
        if let Err(error) = self.state_machine.restore(&snapshot_data).await {
            tracing::error!("Snapshot restore failed: {error}");
            return (*current_term, false);
        }
        if let Err(error) = self.storage.flush().await {
            tracing::error!("Snapshot flush failed: {error}");
            return (*current_term, false);
        }
        let data = match self
            .save_snapshot(last_included_index, last_included_term, snapshot_data)
            .await
        {
            Ok(data) => data,
            Err(error) => {
                tracing::error!("Snapshot save failed: {error}");
                return (*current_term, false);
            }
        };
        let mut log = self.log.write().await;
        let mut start = self.log_start_index.write().await;
        let mut index = self.snapshot_index.write().await;
        let mut saved_term = self.snapshot_term.write().await;
        let mut saved_data = self.snapshot_data.write().await;
        let mut contact = self.last_heartbeat_time.write().await;
        // Retain any suffix proven to extend this exact boundary.
        let retained = last_included_index
            .checked_sub(*start)
            .map(|offset| offset as usize)
            .filter(|&offset| {
                log.get(offset).is_some_and(|entry| {
                    entry.index == last_included_index && entry.term == last_included_term
                })
            });
        if let Some(offset) = retained {
            log.drain(..=offset);
        } else {
            log.clear();
        }
        *start = next_log_index;
        *index = last_included_index;
        *saved_term = last_included_term;
        *saved_data = Some(data);
        *applied = last_included_index;
        *commit = last_included_index;
        self.apply_failed
            .store(false, std::sync::atomic::Ordering::Release);
        *contact = Instant::now();
        self.heartbeat_notify.notify_waiters();
        self.commit_notify.notify_waiters();
        (*current_term, true)
    }

    // Each command retains its existing WAL framing and size limit. The
    // volatile Raft log must never be evidence of an unconfirmed write.
    async fn persist_entries<'a>(
        &self,
        entries: impl Iterator<Item = &'a [u8]>,
    ) -> Result<(), RaftError> {
        let writes = entries.map(|data| self.storage.append_raft_entry(data));
        for result in futures::future::join_all(writes).await {
            if let Err(error) = result {
                tracing::warn!("Raft append not confirmed: {error}");
                return Err(RaftError::Storage(error));
            }
        }
        self.storage.flush().await.map_err(|error| {
            tracing::warn!("Raft sync not confirmed: {error}");
            Self::unconfirmed()
        })
    }

    pub async fn handle_append_entries(
        &self,
        term: u64,
        leader_id: NodeId,
        prev_log_index: u64,
        prev_log_term: u64,
        leader_commit: u64,
        entries: Vec<super::rpc::LogEntry>,
    ) -> (u64, bool) {
        let response = self
            .handle_append_entries_detailed(
                term,
                leader_id,
                prev_log_index,
                prev_log_term,
                leader_commit,
                entries,
            )
            .await;
        (response.term, response.success)
    }

    pub async fn handle_append_entries_detailed(
        &self,
        term: u64,
        leader_id: NodeId,
        prev_log_index: u64,
        prev_log_term: u64,
        leader_commit: u64,
        entries: Vec<super::rpc::LogEntry>,
    ) -> AppendEntriesResult {
        let mut current_term = self.current_term.write().await;
        let mut state = self.state.write().await;
        let mut commit_index = self.commit_index.write().await;
        let mut voted_for = self.voted_for.write().await;

        // 1. Reply false if term < currentTerm
        if term < *current_term {
            return AppendEntriesResult {
                term: *current_term,
                success: false,
                conflict_index: 0,
                conflict_term: 0,
            };
        }

        // Two leaders in one term violate election safety. Revoke local
        // authority and reject this RPC before it can replace a proposal.
        if term == *current_term && *state == RaftState::Leader {
            *state = RaftState::Follower;
            self.fail_commit_waiters();
            *self.leader_id.write().await = None;
            return AppendEntriesResult {
                term: *current_term,
                success: false,
                conflict_index: 0,
                conflict_term: 0,
            };
        }

        // A stale sender cannot extend the lease. A current leader can be
        // repairing our prefix, so contact counts even on a log mismatch.
        *self.last_heartbeat_time.write().await = Instant::now();
        self.heartbeat_notify.notify_waiters();

        if term > *current_term {
            *current_term = term;
            *state = RaftState::Follower;
            self.fail_commit_waiters();
            *voted_for = None;

            // Update Prometheus metrics
            crate::prometheus_metrics::RAFT_STATE
                .with_label_values(&[&self.config.local_node_id.to_string(), "0"])
                .set(2.0); // Follower
            crate::prometheus_metrics::RAFT_TERM
                .with_label_values(&[&self.config.local_node_id.to_string(), "0"])
                .set(term as f64);
        }

        // If we receive AppendEntries from current leader, we are a follower
        if *state == RaftState::Candidate {
            *state = RaftState::Follower;
            self.fail_commit_waiters();

            // Update Prometheus metrics
            crate::prometheus_metrics::RAFT_STATE
                .with_label_values(&[&self.config.local_node_id.to_string(), "0"])
                .set(2.0); // Follower
        }

        if self.ensure_applying().is_err() {
            return AppendEntriesResult {
                term: *current_term,
                success: false,
                conflict_index: 0,
                conflict_term: 0,
            };
        }
        // Always update leader_id when receiving AppendEntries
        // This ensures we track leader changes correctly
        *self.leader_id.write().await = Some(leader_id);

        tracing::debug!(
            "Received AppendEntries from leader {} with {} entries",
            leader_id,
            entries.len()
        );

        // 2. Reply false if log doesn't contain an entry at prevLogIndex
        // whose term matches prevLogTerm
        let mut log = self.log.write().await;
        let log_start = *self.log_start_index.read().await;

        // A zero-prefix read probe remains valid. An append starting at
        // zero after purge cannot establish a match through the hidden
        // prefix. Have the leader probe our actual snapshot boundary.
        if prev_log_index == 0 && log_start > 1 && !entries.is_empty() {
            return AppendEntriesResult {
                term: *current_term,
                success: false,
                conflict_index: self.snapshot_index.read().await.saturating_add(1),
                conflict_term: 0,
            };
        }

        if prev_log_index > 0 {
            // Check if prev_log_index is in current log
            if prev_log_index >= log_start {
                let vec_idx = (prev_log_index - log_start) as usize;
                if vec_idx >= log.len() {
                    // Missing entries
                    return AppendEntriesResult {
                        term: *current_term,
                        success: false,
                        conflict_index: log_start + log.len() as u64,
                        conflict_term: 0,
                    };
                }

                let prev_entry = &log[vec_idx];
                if prev_entry.term != prev_log_term {
                    // Term mismatch
                    let conflict_term = prev_entry.term;
                    let mut conflict_index = prev_log_index;
                    while conflict_index > log_start {
                        let previous_vec_idx = (conflict_index - 1 - log_start) as usize;
                        if log[previous_vec_idx].term != conflict_term {
                            break;
                        }
                        conflict_index -= 1;
                    }
                    return AppendEntriesResult {
                        term: *current_term,
                        success: false,
                        conflict_index,
                        conflict_term,
                    };
                }
            } else {
                // prev_log_index has been compacted, check against snapshot
                let snapshot_index = *self.snapshot_index.read().await;
                let snapshot_term = *self.snapshot_term.read().await;

                if prev_log_index != snapshot_index || prev_log_term != snapshot_term {
                    // Mismatch - follower needs snapshot
                    tracing::warn!(
                        "prev_log_index {} is compacted, snapshot at {}/term {}",
                        prev_log_index,
                        snapshot_index,
                        snapshot_term
                    );
                    return AppendEntriesResult {
                        term: *current_term,
                        success: false,
                        conflict_index: snapshot_index.saturating_add(1),
                        conflict_term: snapshot_term,
                    };
                }
            }
        }

        // Only a contiguous extension of the verified prefix can establish
        // a match. Validate the whole range before modifying the local log.
        let mut matched = prev_log_index;
        for entry in &entries {
            let conflict = entry
                .index
                .checked_sub(log_start)
                .and_then(|offset| log.get(offset as usize))
                .is_some_and(|old| {
                    if old.term == entry.term {
                        old.data != entry.data
                    } else {
                        entry.index <= *commit_index
                    }
                });
            if conflict || matched.checked_add(1) != Some(entry.index) {
                return AppendEntriesResult {
                    term: *current_term,
                    success: false,
                    conflict_index: prev_log_index.saturating_add(1),
                    conflict_term: 0,
                };
            }
            matched = entry.index;
        }

        // Stage only the changed suffix. Until every append and the durability
        // barrier succeed, even a retransmission must see the original log.
        if let Some(first) = entries.iter().position(|entry| {
            entry.index >= log_start
                && log
                    .get((entry.index - log_start) as usize)
                    .is_none_or(|old| old.term != entry.term)
        }) {
            let offset = (entries[first].index - log_start) as usize;
            let changed = &entries[first..];
            if offset > log.len()
                || self
                    .persist_entries(changed.iter().map(|e| e.data.as_slice()))
                    .await
                    .is_err()
            {
                return AppendEntriesResult {
                    term: *current_term,
                    success: false,
                    conflict_index: 0,
                    conflict_term: 0,
                };
            }
            log.truncate(offset);
            log.extend(entries.into_iter().skip(first).map(|entry| LogEntry {
                index: entry.index,
                term: entry.term,
                data: entry.data,
            }));
        }

        drop(log); // Release log lock

        // A follower can have a longer, divergent suffix. Even an empty
        // heartbeat may advance commit only through its proven prev_log_index.
        let new_commit = leader_commit.min(matched);
        let should_notify = new_commit > *commit_index;
        if should_notify {
            *commit_index = new_commit;
            tracing::debug!("Updated commit_index to {}", new_commit);
        }

        let result = AppendEntriesResult {
            term: *current_term,
            success: true,
            conflict_index: 0,
            conflict_term: 0,
        };

        // Notify apply loop (event-driven!) AFTER dropping locks
        if should_notify {
            drop(commit_index);
            drop(voted_for);
            drop(state);
            drop(current_term);
            self.commit_notify.notify_waiters();
        }

        result
    }

    /// Start the Raft node (election timer + heartbeat loop + apply loop)
    #[tracing::instrument(skip(self, rpc_pool), fields(node_id = %self.config.local_node_id, addr = %self.config.listen_addr))]
    pub fn start(self: Arc<Self>, rpc_pool: Arc<super::rpc_client::RpcClientPool>) {
        // Keep a handle for ReadIndex, which must reach a quorum before serving a read.
        {
            let slot = self.rpc_pool.clone();
            let pool = rpc_pool.clone();
            tokio::spawn(async move {
                *slot.write().await = Some(pool);
            });
        }

        // Spawn election timer
        let election_node = self.clone();
        let election_pool = rpc_pool.clone();
        tokio::spawn(async move {
            election_node.run_election_timer(election_pool).await;
        });

        // Spawn heartbeat loop
        let heartbeat_node = self.clone();
        tokio::spawn(async move {
            heartbeat_node.run_heartbeat_loop(rpc_pool).await;
        });

        // Spawn apply loop
        let apply_node = self.clone();
        tokio::spawn(async move {
            apply_node.run_apply_loop().await;
        });

        // Spawn proposal loop
        let proposal_node = self.clone();
        tokio::spawn(async move {
            // Take receiver out of Mutex
            let rx = {
                let mut lock = proposal_node.proposal_rx.lock().await;
                lock.take()
            };

            if let Some(rx) = rx {
                proposal_node.run_proposal_loop(rx).await;
            }
        });

        tracing::info!("Raft node {} started", self.config.local_node_id);
    }

    /// Run the apply loop to apply committed entries to state machine
    async fn run_apply_loop(self: Arc<Self>) {
        loop {
            let commit_index = *self.commit_index.read().await;
            let mut last_applied = self.last_applied.write().await;

            if self.ensure_applying().is_err() {
                return;
            }
            if commit_index > *last_applied {
                // Apply entries from last_applied + 1 to commit_index
                for idx in (*last_applied + 1)..=commit_index {
                    let log = self.log.read().await;
                    let start = *self.log_start_index.read().await;
                    let data = idx
                        .checked_sub(start)
                        .and_then(|offset| log.get(offset as usize))
                        .filter(|entry| entry.index == idx)
                        .map(|entry| entry.data.clone());
                    drop(log);
                    if let Some(data) = data {
                        match self.state_machine.apply(&data).await {
                            Ok(()) => {
                                *last_applied = idx;
                                continue;
                            }
                            Err(error) => tracing::error!("Apply halted at entry {idx}: {error}"),
                        }
                    } else {
                        tracing::error!("Apply halted at missing entry {idx}");
                    }
                    self.apply_failed
                        .store(true, std::sync::atomic::Ordering::Release);
                    self.fail_commit_waiters();
                    self.commit_notify.notify_waiters();
                    return;
                }

                // Notify any waiting proposals that their indices are now committed
                drop(last_applied);
                self.notify_commit_waiters(commit_index).await;

                // Trigger log compaction if needed (non-blocking)
                let self_clone = self.clone();
                tokio::spawn(async move {
                    if let Err(e) = self_clone.compact_log().await {
                        tracing::debug!("Log compaction check: {}", e);
                    }
                });
            } else {
                drop(last_applied);
            }

            // Wait for commit_index to advance (event-driven!)
            // Use select! to also check periodically in case we miss a notification
            tokio::select! {
                _ = self.commit_notify.notified() => {
                    // New commits available, loop immediately
                }
                _ = tokio::time::sleep(std::time::Duration::from_millis(50)) => {
                    // Periodic check as fallback
                }
            }
        }
    }

    /// Get a random election timeout
    fn random_election_timeout(&self) -> std::time::Duration {
        use rand::Rng;
        let min = self.config.election_timeout_min_ms;
        let max = self.config.election_timeout_max_ms;
        let timeout_ms = rand::thread_rng().gen_range(min..=max);
        std::time::Duration::from_millis(timeout_ms)
    }

    /// Run the election timer loop
    async fn run_election_timer(self: Arc<Self>, rpc_pool: Arc<super::rpc_client::RpcClientPool>) {
        loop {
            let timeout = self.random_election_timeout();
            // Keep this notification alive through the RPCs and the wait
            // for the term lock. notify_waiters does not retain a permit
            // for a future created after a heartbeat or vote.
            let reset = self.heartbeat_notify.notified();
            tokio::pin!(reset);

            tokio::select! {
                _ = tokio::time::sleep(timeout) => {
                    // Timeout expired, check if we should elect
                    let state = self.state.read().await;
                    let should_elect = *state == RaftState::Follower || *state == RaftState::Candidate;
                    drop(state);

                    if should_elect {
                        // Pre-Vote phase: check if we would win before incrementing term
                        if let Some(term) = self.clone().start_pre_vote(rpc_pool.clone()).await {
                            self.clone().start_election(rpc_pool.clone(), term, reset.as_mut()).await;
                        } else {
                            tracing::debug!("Pre-vote failed, not starting election");
                        }
                    }
                }
                _ = &mut reset => {
                    // Received heartbeat, reset timer
                    continue;
                }
            }
        }
    }

    /// Start pre-vote phase before real election (§9.6 Pre-Vote protocol)
    /// Return the term observed before collecting a majority of pre-votes.
    async fn start_pre_vote(
        self: Arc<Self>,
        rpc_pool: Arc<super::rpc_client::RpcClientPool>,
    ) -> Option<u64> {
        let majority = self.majority?;
        let current_term = *self.current_term.read().await;
        let next_term = current_term.checked_add(1)?;
        let (last_log_index, last_log_term) = self.get_last_log_info().await;

        tracing::debug!(
            "Node {} starting pre-vote for term {} (would be {})",
            self.config.local_node_id,
            current_term,
            next_term
        );

        // Request pre-votes from all peers concurrently
        let mut vote_tasks = Vec::new();
        let partition_id = self.config.partition_id;

        for (node_id, addr) in &self.config.nodes {
            if *node_id == self.config.local_node_id {
                continue;
            }

            let pool = rpc_pool.clone();
            let node_id = *node_id;
            let addr = addr.to_string();
            let request = super::rpc::PreVoteRequest {
                term: next_term, // What term we WOULD have
                candidate_id: self.config.local_node_id,
                last_log_index,
                last_log_term,
            };

            let task = tokio::spawn(async move {
                pool.send_pre_vote(node_id, &addr, request, partition_id)
                    .await
            });
            vote_tasks.push(task);
        }

        // Count pre-votes (self-vote + responses)
        let mut votes = 1; // Vote for self
        for task in vote_tasks {
            if let Ok(Ok(response)) = task.await {
                if response.vote_granted {
                    votes += 1;
                }
            }
        }

        // Check if we have majority

        let success = votes >= majority;

        tracing::info!(
            "Node {} pre-vote result: {}/{} votes (need {}), success={}",
            self.config.local_node_id,
            votes,
            self.config.nodes.len(),
            majority,
            success
        );

        success.then_some(current_term)
    }

    /// Start a leader election
    /// Take leadership of `campaign_term`, unless this node has already moved on.
    ///
    /// Counting ballots in `start_election` spans a network round-trip per peer and holds
    /// no locks. A `RequestVote`, `AppendEntries`, or `InstallSnapshot` carrying a term at
    /// least as large arrives in that window, raises `current_term`, and returns this node
    /// to `Follower` — at which point Raft §5.2 says the election is over and lost. The
    /// ballots still arrive afterwards, and acting on them would install a *second* leader
    /// in a term this node never won.
    ///
    /// That is not a transient cosmetic disagreement. Having adopted the newer term, the
    /// stale leader's `AppendEntries` are no longer rejected on term grounds, so two nodes
    /// can drive the same term — election safety, which every other Raft guarantee is
    /// built on top of. `tests/election_safety.rs` caught it as "term N had leaders [A, B]".
    ///
    /// Returns whether leadership was taken. The two facts are re-checked together under
    /// the locks, acquired `current_term` before `state` to match the order every RPC
    /// handler uses, so the two paths cannot deadlock against each other.
    /// Recording the promotion here rather than at the call site is deliberate: a caller
    /// that branches on the return value to update the gauges can get the two out of step,
    /// and mutation testing demonstrated it — deleting one `!` produced a node that leads
    /// without ever reporting itself leader, and one that reports leadership it does not
    /// hold. The transition and the record of it are the same event, so they live together.
    async fn claim_leadership(&self, campaign_term: u64, votes: usize) -> bool {
        let current_term = self.current_term.read().await;
        let mut state = self.state.write().await;

        if self.ensure_applying().is_err()
            || self.majority.is_none_or(|required| votes < required)
            || *current_term != campaign_term
            || *state != RaftState::Candidate
        {
            tracing::info!(
                "Node {} won term {} but had already moved on; election abandoned",
                self.config.local_node_id,
                campaign_term
            );
            return false;
        }

        self.followers.write().await.clear();
        *state = RaftState::Leader;

        crate::prometheus_metrics::RAFT_STATE
            .with_label_values(&[&self.config.local_node_id.to_string(), "0"])
            .set(1.0); // Leader
        crate::prometheus_metrics::RAFT_LEADER_ELECTIONS_TOTAL
            .with_label_values(&[&self.config.local_node_id.to_string(), "0"])
            .inc();
        crate::prometheus_metrics::RAFT_TERM
            .with_label_values(&[&self.config.local_node_id.to_string(), "0"])
            .set(campaign_term as f64);
        tracing::info!(
            "Node {} became LEADER in term {} with {} votes",
            self.config.local_node_id,
            campaign_term,
            votes
        );

        true
    }

    async fn start_election(
        self: Arc<Self>,
        rpc_pool: Arc<super::rpc_client::RpcClientPool>,
        observed_term: u64,
        reset: std::pin::Pin<&mut tokio::sync::futures::Notified<'_>>,
    ) {
        let Some(majority) = self.majority else {
            return;
        };
        // Publish the term, role and self vote together. Otherwise another
        // candidate can claim this vote while the log lookup is blocked.
        let current_term = {
            let mut term = self.current_term.write().await;
            // RPC handlers reset the timer under this same lock. enable()
            // reports an already delivered notification without waiting.
            if *term != observed_term || reset.enable() {
                return;
            }
            let mut state = self.state.write().await;
            if *state == RaftState::Leader || self.ensure_applying().is_err() {
                return;
            }
            let Some(next) = term.checked_add(1) else {
                return;
            };
            let mut vote = self.voted_for.write().await;
            let mut leader = self.leader_id.write().await;
            self.fail_commit_waiters();
            *state = RaftState::Candidate;
            *term = next;
            *vote = Some(self.config.local_node_id);
            *leader = None;
            crate::prometheus_metrics::RAFT_STATE
                .with_label_values(&[&self.config.local_node_id.to_string(), "0"])
                .set(3.0);
            next
        };
        let (last_log_index, last_log_term) = self.get_last_log_info().await;

        tracing::info!(
            "Node {} starting election for term {}",
            self.config.local_node_id,
            current_term
        );

        // Request votes from all peers concurrently
        let mut vote_tasks = Vec::new();
        let partition_id = self.config.partition_id;

        for (node_id, addr) in &self.config.nodes {
            if *node_id == self.config.local_node_id {
                continue;
            }

            let pool = rpc_pool.clone();
            let node_id = *node_id;
            let addr = addr.to_string();
            let request = super::rpc::RequestVoteRequest {
                term: current_term,
                candidate_id: self.config.local_node_id,
                last_log_index,
                last_log_term,
            };

            let task = tokio::spawn(async move {
                pool.send_request_vote(node_id, &addr, request, partition_id)
                    .await
            });
            vote_tasks.push(task);
        }

        // Count votes (self-vote + responses)
        let mut votes = 1;
        for task in vote_tasks {
            if let Ok(Ok(response)) = task.await {
                if response.term > current_term {
                    self.observe_term(response.term).await;
                    return;
                }
                if response.term == current_term && response.vote_granted {
                    votes += 1;
                }
            }
        }

        // Check if we won

        if votes >= majority {
            self.claim_leadership(current_term, votes).await;
        } else {
            tracing::debug!(
                "Node {} failed election in term {} with {} votes (needed {})",
                self.config.local_node_id,
                current_term,
                votes,
                majority
            );
        }
    }

    /// Run heartbeat loop (only when leader)
    async fn run_proposal_loop(self: Arc<Self>, mut rx: mpsc::Receiver<Proposal>) {
        let max_batch_size = 10000; // MAXIMUM batch size
        let linger_time = std::time::Duration::from_micros(100); // Near-zero linger

        let mut batch = Vec::with_capacity(max_batch_size);

        loop {
            // Collect batch
            let size = batch.len();
            if size < max_batch_size {
                let timeout = if size > 0 {
                    linger_time
                } else {
                    std::time::Duration::from_secs(3600)
                };

                tokio::select! {
                    res = rx.recv() => {
                        match res {
                            Some(req) => batch.push(req),
                            None => return, // Channel closed
                        }
                    }
                    _ = tokio::time::sleep(timeout), if size > 0 => {
                        // Linger timeout, flush batch
                    }
                }

                // Drain channel up to max_batch_size
                while batch.len() < max_batch_size {
                    match rx.try_recv() {
                        Ok(req) => batch.push(req),
                        Err(mpsc::error::TryRecvError::Empty) => break,
                        Err(mpsc::error::TryRecvError::Disconnected) => return,
                    }
                }
            }

            if batch.is_empty() {
                continue;
            }

            // Process batch
            let current_batch = std::mem::take(&mut batch);
            let batch_size = current_batch.len();

            let term = *self.current_term.read().await;
            let Some(leader) = self.replication_guard(term).await else {
                for proposal in current_batch {
                    let _ = proposal.reply.send(Err(RaftError::NotLeader(None)));
                }
                continue;
            };
            let mut staged = Vec::with_capacity(batch_size);
            for proposal in current_batch {
                if proposal.term != term {
                    let _ = proposal.reply.send(Err(RaftError::NotLeader(None)));
                } else if let Err(error) = self.ensure_applying() {
                    let _ = proposal.reply.send(Err(error));
                } else {
                    staged.push(proposal);
                }
            }
            drop(leader);
            if staged.is_empty() {
                continue;
            }

            // Never hold leadership across disk I/O. This loop is the sole
            // local proposer, and a remote replacement revokes leadership.
            let persisted = self
                .persist_entries(staged.iter().map(|p| p.data.as_slice()))
                .await;
            let guard = self.replication_guard(term).await;
            if persisted.is_err() || guard.is_none() || self.ensure_applying().is_err() {
                let mut error = persisted.err();
                for proposal in staged {
                    let _ = proposal
                        .reply
                        .send(Err(error.take().unwrap_or_else(Self::unconfirmed)));
                }
                continue;
            }
            let mut log = self.log.write().await;
            let start = *self.log_start_index.read().await;
            for Proposal { data, reply, .. } in staged {
                let Some(index) = start.checked_add(log.len() as u64) else {
                    let _ = reply.send(Err(Self::unconfirmed()));
                    continue;
                };
                log.push(LogEntry { term, index, data });
                let _ = reply.send(Ok(index));
            }
            drop(log);
            drop(guard);
            self.replication_trigger.notify_waiters();
            if self.config.nodes.len() == 1 {
                self.update_commit_index().await;
            }
        }
    }

    // Observe a higher term even for a delayed reply. Never roll back
    // a newer election or let old progress enter its follower map.
    async fn observe_term(&self, received: u64) {
        let mut term = self.current_term.write().await;
        if received > *term {
            let mut state = self.state.write().await;
            *term = received;
            *state = RaftState::Follower;
            self.fail_commit_waiters();
            *self.voted_for.write().await = None;
            *self.leader_id.write().await = None;
        }
    }

    async fn replication_guard(
        &self,
        sent: u64,
    ) -> Option<tokio::sync::RwLockReadGuard<'_, RaftState>> {
        let term = self.current_term.read().await;
        let state = self.state.read().await;
        (*term == sent && *state == RaftState::Leader).then_some(state)
    }

    async fn run_heartbeat_loop(self: Arc<Self>, rpc_pool: Arc<super::rpc_client::RpcClientPool>) {
        let heartbeat_interval =
            std::time::Duration::from_millis(self.config.heartbeat_interval_ms);

        // Each follower may have one outstanding round. Reap tasks without
        // letting either a slow reply or a stream of completions delay the
        // heartbeat deadline for other followers.
        let mut rounds = tokio::task::JoinSet::new();
        let mut busy = HashMap::<NodeId, tokio::task::AbortHandle>::new();
        let mut active_term = None;
        loop {
            let tick = tokio::time::sleep(heartbeat_interval);
            tokio::pin!(tick);
            loop {
                tokio::select! {
                    _ = self.replication_trigger.notified() => break,
                    _ = &mut tick => break,
                    result = rounds.join_next(), if !rounds.is_empty() => {
                        if let Some(Err(error)) = result {
                            if !error.is_cancelled() {
                                tracing::warn!("Replication task failed: {error}");
                            }
                        }
                    }
                }
            }

            // Sample term and role together. A demotion must never let
            // this leader send a snapshot under the successor's term.
            let current_term = *self.current_term.read().await;
            let Some(leader) = self.replication_guard(current_term).await else {
                continue;
            };
            let commit_index = *self.commit_index.read().await;

            // Initialize next_index for new peers
            {
                let mut followers_map = self.followers.write().await;
                let log_len = self.log.read().await.last().map_or(0, |e| e.index);

                for (node_id, _) in &self.config.nodes {
                    if *node_id == self.config.local_node_id {
                        continue;
                    }
                    followers_map
                        .entry(*node_id)
                        .or_insert_with(|| FollowerState::new(log_len));
                }
            }

            drop(leader);
            // Send AppendEntries (heartbeats or with data) to all peers concurrently
            if active_term != Some(current_term) {
                // The election cleared the follower state. Do not let a
                // request from an old term pin a peer in the new term.
                rounds.abort_all();
                active_term = Some(current_term);
            }
            busy.retain(|_, task| !task.is_finished());

            // Log which peers we're replicating to
            let peer_ids: Vec<u64> = self
                .config
                .nodes
                .iter()
                .map(|(id, _)| *id)
                .filter(|id| *id != self.config.local_node_id)
                .collect();
            tracing::info!("[HEARTBEAT] Sending to peers: {:?}", peer_ids);

            for (node_id, addr) in &self.config.nodes {
                if *node_id == self.config.local_node_id || busy.contains_key(node_id) {
                    continue;
                }

                tracing::debug!("[HEARTBEAT] Preparing task for peer {}", node_id);

                let pool = rpc_pool.clone();
                let follower_id = *node_id;
                let addr = addr.to_string();
                let self_clone = self.clone();

                let task = rounds.spawn(async move {
                    tracing::debug!("[HEARTBEAT] Task started for peer {}", follower_id);
                    // Get follower state and check if we can send more (pipelining)
                    let (next_idx, can_send, in_flight_count) = {
                        let followers_map = self_clone.followers.read().await;
                        if let Some(state) = followers_map.get(&follower_id) {
                            (
                                state.next_index,
                                state.can_send_more(),
                                state.in_flight.len(),
                            )
                        } else {
                            (1, true, 0) // Default if not found
                        }
                    };

                    tracing::debug!(
                        "[HEARTBEAT] Peer {}: next_idx={}, can_send={}, in_flight={}",
                        follower_id,
                        next_idx,
                        can_send,
                        in_flight_count
                    );

                    // Skip if pipeline is full
                    if !can_send {
                        tracing::warn!("[HEARTBEAT] Peer {}: Pipeline full, skipping", follower_id);
                        return;
                    }

                    // Check if follower needs a snapshot
                    let log_start = *self_clone.log_start_index.read().await;
                    tracing::debug!(
                        "[HEARTBEAT] Peer {}: next_idx={}, log_start={}, needs_snapshot={}",
                        follower_id,
                        next_idx,
                        log_start,
                        next_idx < log_start
                    );
                    if next_idx < log_start {
                        // Follower is too far behind, send snapshot
                        tracing::info!(
                            "Follower {} needs snapshot (next_idx={}, log_start={})",
                            follower_id,
                            next_idx,
                            log_start
                        );

                        let boundary = self_clone.snapshot_index.read().await;
                        let snapshot_index = *boundary;
                        let snapshot_term = *self_clone.snapshot_term.read().await;
                        let snapshot_data_opt = self_clone.snapshot_data.read().await.clone();
                        drop(boundary);

                        if let Some(snapshot_data) = snapshot_data_opt {
                            let request = super::rpc::InstallSnapshotRequest {
                                term: current_term,
                                leader_id: self_clone.config.local_node_id,
                                last_included_index: snapshot_index,
                                last_included_term: snapshot_term,
                                offset: 0, // Send entire snapshot in one RPC for simplicity
                                data: snapshot_data,
                                done: true,
                            };

                            match pool
                                .send_install_snapshot(
                                    follower_id,
                                    &addr,
                                    request,
                                    self_clone.config.partition_id,
                                )
                                .await
                            {
                                Ok(response) => {
                                    if response.term != current_term {
                                        self_clone.observe_term(response.term).await;
                                        return;
                                    }
                                    let Some(_guard) =
                                        self_clone.replication_guard(current_term).await
                                    else {
                                        return;
                                    };
                                    // A term-only response cannot prove installation.
                                    // Probe the prefix with the next AppendEntries.
                                    if let Some(peer) =
                                        self_clone.followers.write().await.get_mut(&follower_id)
                                    {
                                        peer.next_index = snapshot_index.saturating_add(1);
                                    }
                                }
                                Err(e) => {
                                    tracing::warn!(
                                        "Failed to send snapshot to {}: {}",
                                        follower_id,
                                        e
                                    );
                                }
                            }
                        } else {
                            tracing::warn!(
                                "No snapshot available but follower {} needs one",
                                follower_id
                            );
                        }

                        return; // Don't send AppendEntries
                    }

                    // Get entries from next_idx onwards
                    let entries_to_send = self_clone.get_entries_from(next_idx).await;

                    // Get prev_log_index and prev_log_term
                    let (prev_log_index, prev_log_term) =
                        self_clone.get_prev_log_info(next_idx).await;

                    // Convert LogEntry to RPC format
                    let rpc_entries: Vec<super::rpc::LogEntry> = entries_to_send
                        .iter()
                        .map(|e| super::rpc::LogEntry {
                            term: e.term,
                            index: e.index,
                            data: e.data.clone(),
                        })
                        .collect();

                    let request = super::rpc::AppendEntriesRequest {
                        term: current_term,
                        leader_id: self_clone.config.local_node_id,
                        prev_log_index,
                        prev_log_term,
                        leader_commit: commit_index,
                        entries: rpc_entries,
                    };

                    let entries_count = request.entries.len();

                    // Track this RPC as in-flight (for pipelining)
                    let end_index = if !entries_to_send.is_empty() {
                        entries_to_send.last().unwrap().index
                    } else {
                        prev_log_index
                    };

                    {
                        let Some(_guard) = self_clone.replication_guard(current_term).await else {
                            return;
                        };
                        let mut followers_map = self_clone.followers.write().await;
                        if let Some(state) = followers_map.get_mut(&follower_id) {
                            state.add_in_flight(next_idx, end_index);
                        }
                    }

                    // Send RPC
                    tracing::debug!(
                        "[HEARTBEAT] Peer {}: Sending AppendEntries with {} entries",
                        follower_id,
                        entries_count
                    );
                    match pool
                        .send_append_entries(
                            follower_id,
                            &addr,
                            request,
                            self_clone.config.partition_id,
                        )
                        .await
                    {
                        Ok(response) => {
                            if response.term != current_term {
                                self_clone.observe_term(response.term).await;
                                return;
                            }
                            let Some(guard) = self_clone.replication_guard(current_term).await
                            else {
                                return;
                            };
                            // Update Prometheus metrics - heartbeat sent successfully
                            crate::prometheus_metrics::RAFT_HEARTBEATS_SENT_TOTAL
                                .with_label_values(&[
                                    &self_clone.config.local_node_id.to_string(),
                                    &follower_id.to_string(),
                                    "0",
                                ])
                                .inc();
                            crate::prometheus_metrics::RAFT_APPEND_ENTRIES_TOTAL
                                .with_label_values(&[
                                    &self_clone.config.local_node_id.to_string(),
                                    "0",
                                    "success",
                                ])
                                .inc();

                            if response.success {
                                // Calculate the index this RPC covered
                                let last_index = if !entries_to_send.is_empty() {
                                    entries_to_send.last().unwrap().index
                                } else {
                                    prev_log_index
                                };

                                // Update follower state (handle success, remove from in-flight)
                                {
                                    let mut followers_map = self_clone.followers.write().await;
                                    if let Some(state) = followers_map.get_mut(&follower_id) {
                                        state.handle_success(last_index);
                                    }
                                }

                                drop(guard);
                                // Recalculate commit_index
                                self_clone.update_commit_index().await;
                            } else {
                                // Follower rejected - use conflict hints to jump next_index back quickly
                                let mut target_next_index = response.conflict_index.max(1);
                                if response.conflict_term > 0 {
                                    if let Some(last_index_for_term) = self_clone
                                        .find_last_index_of_term(response.conflict_term)
                                        .await
                                    {
                                        target_next_index = last_index_for_term.saturating_add(1);
                                    }
                                }

                                let mut followers_map = self_clone.followers.write().await;
                                if let Some(state) = followers_map.get_mut(&follower_id) {
                                    let prev_next = state.next_index;
                                    let fallback_next_index = prev_next.saturating_sub(1).max(1);
                                    let new_next_index = if response.conflict_index > 0 {
                                        target_next_index.max(1)
                                    } else {
                                        fallback_next_index
                                    };
                                    state.handle_failure(new_next_index);

                                    tracing::debug!(
                                        "Follower {} rejected AppendEntries, adjusted next_index from {} to {} (conflict_index={}, conflict_term={})",
                                        follower_id,
                                        prev_next,
                                        state.next_index,
                                        response.conflict_index,
                                        response.conflict_term
                                    );
                                }
                            }
                        }
                        Err(e) => {
                            // Update Prometheus metrics - heartbeat failed
                            crate::prometheus_metrics::RAFT_HEARTBEATS_FAILED_TOTAL
                                .with_label_values(&[
                                    &self_clone.config.local_node_id.to_string(),
                                    &follower_id.to_string(),
                                    "0",
                                ])
                                .inc();
                            crate::prometheus_metrics::RAFT_APPEND_ENTRIES_TOTAL
                                .with_label_values(&[
                                    &self_clone.config.local_node_id.to_string(),
                                    "0",
                                    "failure",
                                ])
                                .inc();

                            let Some(_guard) = self_clone.replication_guard(current_term).await
                            else {
                                return;
                            };
                            // Remove this specific RPC from in-flight tracking
                            {
                                let mut followers_map = self_clone.followers.write().await;
                                if let Some(state) = followers_map.get_mut(&follower_id) {
                                    // Remove the RPC that just failed from in-flight queue
                                    state.in_flight.retain(|rpc| {
                                        !(rpc.start_index == next_idx && rpc.end_index == end_index)
                                    });
                                }
                            }

                            tracing::warn!(
                                "Failed to send AppendEntries to {}: {}",
                                follower_id,
                                e
                            );
                        }
                    }
                });
                busy.insert(follower_id, task);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::WalStorageAdapter;
    use prkdb_core::wal::WalConfig;
    use std::sync::Arc;
    use tempfile::TempDir;

    fn create_test_storage() -> (Arc<WalStorageAdapter>, TempDir) {
        let temp_dir = TempDir::new().unwrap();
        let mut config = WalConfig::test_config();
        config.log_dir = temp_dir.path().to_path_buf();
        let storage = Arc::new(WalStorageAdapter::new(config).unwrap());
        (storage, temp_dir)
    }

    struct MockStateMachine;
    #[async_trait::async_trait]
    impl StateMachine for MockStateMachine {
        async fn apply(
            &self,
            _data: &[u8],
        ) -> Result<(), super::super::state_machine::StateMachineError> {
            Ok(())
        }

        async fn snapshot(
            &self,
        ) -> Result<Vec<u8>, super::super::state_machine::StateMachineError> {
            Ok(Vec::new())
        }

        async fn restore(
            &self,
            _snapshot: &[u8],
        ) -> Result<(), super::super::state_machine::StateMachineError> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn follower_barrier_requires_quorum_and_local_application() {
        use crate::raft::{
            partition_manager::PartitionManager, rpc::raft_service_server::RaftServiceServer,
            rpc_client::RpcClientPool, service::RaftServiceImpl,
        };
        let a = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let b = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let nodes = vec![(1, a.local_addr().unwrap()), (2, b.local_addr().unwrap())];
        let dir = TempDir::new().unwrap();
        let mut peers = Vec::new();
        let mut servers = tokio::task::JoinSet::new();
        for (id, listener) in [(1, a), (2, b)] {
            let config = ClusterConfig {
                local_node_id: id,
                listen_addr: listener.local_addr().unwrap(),
                nodes: nodes.clone(),
                ..Default::default()
            };
            let manager = Arc::new(
                PartitionManager::new(2, config, dir.path().join(id.to_string()), |_, _| {
                    Arc::new(MockStateMachine)
                })
                .unwrap(),
            );
            let peer = manager.get_partition(1).unwrap();
            assert!(
                peer.handle_append_entries(
                    3,
                    1,
                    0,
                    0,
                    1,
                    vec![crate::raft::rpc::LogEntry {
                        term: 3,
                        index: 1,
                        data: vec![42],
                    }]
                )
                .await
                .1
            );
            peers.push(peer);
            servers.spawn(
                tonic::transport::Server::builder()
                    .add_service(RaftServiceServer::new(RaftServiceImpl::new(manager)))
                    .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
            );
        }
        let leader = &peers[0];
        let follower = &peers[1];
        *leader.state.write().await = RaftState::Leader;
        *follower.rpc_pool.write().await = Some(Arc::new(RpcClientPool::new(2)));
        *follower.last_applied.write().await = 1;
        // A stale request receives the current term with index zero. It
        // must never carry the marker reserved for a confirmed quorum.
        let mut client = crate::raft::rpc::raft_service_client::RaftServiceClient::connect(
            format!("http://{}", nodes[0].1),
        )
        .await
        .unwrap();
        let mut stale = tonic::Request::new(crate::raft::rpc::ReadIndexRequest {
            term: 2,
            leader_id: 1,
            uuid: String::new(),
        });
        stale
            .metadata_mut()
            .insert("x-prkdb-partition-id", "1".parse().unwrap());
        let refusal = client.read_index(stale).await.unwrap();
        assert_eq!(refusal.get_ref().term, 3);
        assert!(!refusal.get_ref().success);
        assert_eq!(refusal.get_ref().read_index, 0);
        assert!(refusal
            .metadata()
            .get(crate::raft::rpc_client::QUORUM_HEADER)
            .is_none());
        // Leader has no outbound pool, so it cannot yet confirm its quorum.
        assert!(follower.follower_read_barrier().await.is_err());
        *leader.rpc_pool.write().await = Some(Arc::new(RpcClientPool::new(1)));
        follower.follower_read_barrier().await.unwrap();
        *follower.last_applied.write().await = 0;
        assert!(matches!(
            follower.follower_read_barrier().await,
            Err(RaftError::Timeout)
        ));
        *follower.last_applied.write().await = 1;
        follower
            .apply_failed
            .store(true, std::sync::atomic::Ordering::Release);
        assert!(follower.follower_read_barrier().await.is_err());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn absent_voters_and_outsiders_cannot_supply_a_majority() {
        let mut config = ClusterConfig::default();
        config.nodes = (1..=4).map(|id| (id, config.listen_addr)).collect();
        let (storage, _temp) = create_test_storage();
        let node = RaftNode::new(config, storage, Arc::new(MockStateMachine));
        *node.current_term.write().await = 3;
        *node.state.write().await = RaftState::Leader;
        node.log.write().await.push(LogEntry {
            term: 3,
            index: 1,
            data: vec![1],
        });
        for id in [2, 99, 3] {
            let mut peer = FollowerState::new(1);
            peer.match_index = 1;
            node.followers.write().await.insert(id, peer);
            node.update_commit_index().await;
            assert_eq!(
                node.commit_index().await,
                u64::from(id == 3),
                "added peer {id}"
            );
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn commit_uses_absolute_index_after_a_prefix_is_purged() {
        let (storage, _temp) = create_test_storage();
        let node = RaftNode::new(
            ClusterConfig::default(),
            storage,
            Arc::new(MockStateMachine),
        );
        *node.current_term.write().await = 4;
        *node.state.write().await = RaftState::Leader;
        *node.log_start_index.write().await = 21;
        *node.commit_index.write().await = 20;
        node.log.write().await.push(LogEntry {
            term: 3,
            index: 21,
            data: vec![1],
        });
        node.update_commit_index().await;
        assert_eq!(node.commit_index().await, 20);
        node.log.write().await.push(LogEntry {
            term: 4,
            index: 22,
            data: vec![2],
        });
        node.update_commit_index().await;
        assert_eq!(node.commit_index().await, 22);
    }

    #[tokio::test]
    async fn new_leader_must_relearn_each_followers_match() {
        let (storage, _temp) = create_test_storage();
        let node = RaftNode::new(two_voter_config(), storage, Arc::new(MockStateMachine));
        let mut old = FollowerState::new(2);
        old.match_index = 2;
        old.add_in_flight(3, 3);
        node.followers.write().await.insert(2, old);
        *node.current_term.write().await = 3;
        *node.state.write().await = RaftState::Candidate;
        assert!(node.claim_leadership(3, 2).await);
        assert!(node.followers.read().await.is_empty());
    }

    #[tokio::test]
    async fn demoted_node_cannot_advance_leader_commit() {
        let (storage, _temp) = create_test_storage();
        let node = RaftNode::new(
            ClusterConfig::default(),
            storage,
            Arc::new(MockStateMachine),
        );
        assert!(
            node.handle_append_entries(
                1,
                2,
                0,
                0,
                0,
                vec![crate::raft::rpc::LogEntry {
                    term: 1,
                    index: 1,
                    data: vec![1]
                }]
            )
            .await
            .1
        );
        node.update_commit_index().await;
        assert_eq!(node.commit_index().await, 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn committed_entry_cannot_be_replaced() {
        let (storage, _temp) = create_test_storage();
        let node = RaftNode::new(two_voter_config(), storage, Arc::new(MockStateMachine));
        let entry = |term| crate::raft::rpc::LogEntry {
            index: 1,
            term,
            data: vec![term as u8],
        };
        assert!(
            node.handle_append_entries(1, 2, 0, 0, 1, vec![entry(1)])
                .await
                .1
        );
        assert_eq!(node.commit_index().await, 1);
        assert!(
            !node
                .handle_append_entries(2, 2, 0, 0, 1, vec![entry(2)])
                .await
                .1
        );
        assert_eq!(node.log.read().await[0].data, vec![1]);
    }

    #[tokio::test]
    async fn registration_after_commit_waits_for_application() {
        let (storage, _temp) = create_test_storage();
        let node = RaftNode::new(
            ClusterConfig::default(),
            storage,
            Arc::new(MockStateMachine),
        );
        *node.state.write().await = RaftState::Leader;
        *node.current_term.write().await = 1;
        node.log.write().await.push(LogEntry {
            index: 1,
            term: 1,
            data: vec![1],
        });
        *node.commit_index.write().await = 1;
        let (tx, mut rx) = oneshot::channel();
        node.register_commit_waiter(1, 1, tx).await;
        assert!(matches!(
            rx.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        *node.last_applied.write().await = 1;
        node.notify_commit_waiters(1).await;
        assert_eq!(rx.try_recv().unwrap().unwrap(), 1);
    }
    #[tokio::test]
    async fn delayed_replies_cannot_revive_old_progress_or_regress_the_term() {
        let (storage, _temp) = create_test_storage();
        let node = RaftNode::new(two_voter_config(), storage, Arc::new(MockStateMachine));
        *node.current_term.write().await = 4;
        *node.state.write().await = RaftState::Leader;
        node.observe_term(3).await;
        assert_eq!(node.current_term().await, 4);
        assert!(node.replication_guard(3).await.is_none());
        assert!(node.replication_guard(4).await.is_some());
        let (tx, mut rx) = oneshot::channel();
        node.register_commit_waiter(4, 1, tx).await;
        node.observe_term(4).await;
        assert!(node.replication_guard(4).await.is_some());
        assert!(matches!(
            rx.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        node.observe_term(5).await;
        assert!(node.replication_guard(4).await.is_none());
        assert!(node.replication_guard(5).await.is_none());
        assert!(matches!(
            rx.try_recv(),
            Ok(Err(RaftError::Storage(
                prkdb_types::error::StorageError::WriteNotConfirmed(_)
            )))
        ));
        // The old client may finish its local persistence after step-down.
        *node.last_applied.write().await = 1;
        let (tx, mut late) = oneshot::channel();
        node.register_commit_waiter(4, 1, tx).await;
        assert!(matches!(
            late.try_recv(),
            Ok(Err(RaftError::Storage(
                prkdb_types::error::StorageError::WriteNotConfirmed(_)
            )))
        ));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn same_term_competing_leader_cannot_confirm_a_replacement() {
        let (storage, _temp) = create_test_storage();
        let node = RaftNode::new(two_voter_config(), storage, Arc::new(MockStateMachine));
        *node.state.write().await = RaftState::Leader;
        *node.current_term.write().await = 4;
        node.log.write().await.push(LogEntry {
            index: 1,
            term: 4,
            data: vec![1],
        });
        let (tx, mut rx) = oneshot::channel();
        node.register_commit_waiter(4, 1, tx).await;
        let replacement = crate::raft::rpc::LogEntry {
            index: 1,
            term: 3,
            data: vec![2],
        };
        let (_, accepted) = node
            .handle_append_entries(4, 2, 0, 0, 1, vec![replacement])
            .await;
        node.notify_commit_waiters(1).await;
        assert!(
            !accepted,
            "a competing leader in this term rewrote a pending client entry"
        );
        assert_eq!(node.log.read().await[0].data, vec![1]);
        assert!(matches!(
            rx.try_recv(),
            Ok(Err(RaftError::Storage(
                prkdb_types::error::StorageError::WriteNotConfirmed(_)
            )))
        ));
    }

    #[tokio::test]
    async fn nonmember_cannot_authorize_reads_or_win_an_election() {
        for ids in [vec![], vec![2], vec![1, 1], vec![1, 2, 2]] {
            let mut config = ClusterConfig::default();
            config.nodes = ids.iter().map(|id| (*id, config.listen_addr)).collect();
            let (storage, _temp) = create_test_storage();
            let node = RaftNode::new(config, storage, Arc::new(MockStateMachine));
            *node.current_term.write().await = 1;
            *node.state.write().await = RaftState::Leader;
            assert!(node.read_index().await.is_err(), "read with voters {ids:?}");
            *node.state.write().await = RaftState::Candidate;
            assert!(
                !node.claim_leadership(1, 2).await,
                "election with voters {ids:?}"
            );
        }
    }

    #[tokio::test]
    async fn duplicate_remote_voter_cannot_supply_an_election() {
        let mut config = two_voter_config();
        config.nodes.push(config.nodes[1]);
        let (storage, _temp) = create_test_storage();
        let node = RaftNode::new(config, storage, Arc::new(MockStateMachine));
        *node.state.write().await = RaftState::Candidate;
        assert!(!node.claim_leadership(0, 2).await);
    }

    #[tokio::test]
    async fn election_requires_a_majority_at_promotion() {
        let (storage, _temp) = create_test_storage();
        let node = RaftNode::new(two_voter_config(), storage, Arc::new(MockStateMachine));
        *node.state.write().await = RaftState::Candidate;
        assert!(!node.claim_leadership(0, 1).await);
        assert!(node.claim_leadership(0, 2).await);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn failed_follower_append_is_not_a_match_on_retransmission() {
        use crate::storage::wal_adapter::fault_injection;
        let (storage, temp) = create_test_storage();
        let node = RaftNode::new(two_voter_config(), storage, Arc::new(MockStateMachine));
        let entry = crate::raft::rpc::LogEntry {
            index: 1,
            term: 1,
            data: vec![1],
        };
        fault_injection::fail_append_at(temp.path());
        let first = node
            .handle_append_entries(1, 2, 0, 0, 1, vec![entry.clone()])
            .await;
        let second = node.handle_append_entries(1, 2, 0, 0, 1, vec![entry]).await;
        fault_injection::clear_append_failure(temp.path());
        assert!(!first.1);
        assert!(!second.1, "volatile entry counted as persisted");
        assert_eq!(node.commit_index().await, 0);
        assert!(node.log.read().await.is_empty());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn failed_local_append_cannot_supply_the_leader_vote() {
        use crate::storage::wal_adapter::fault_injection;
        let (storage, temp) = create_test_storage();
        let node = Arc::new(RaftNode::new(
            ClusterConfig::default(),
            storage,
            Arc::new(MockStateMachine),
        ));
        *node.state.write().await = RaftState::Leader;
        *node.current_term.write().await = 1;
        let rx = node.proposal_rx.lock().await.take().unwrap();
        let writer = tokio::spawn(node.clone().run_proposal_loop(rx));
        fault_injection::fail_append_at(temp.path());
        let failed = node.propose(vec![1]).await;
        fault_injection::clear_append_failure(temp.path());
        writer.abort();
        let _ = writer.await;
        assert!(failed.is_err());
        node.update_commit_index().await;
        assert_eq!(node.commit_index().await, 0);
        assert!(node.log.read().await.is_empty());
    }

    #[tokio::test]
    async fn older_snapshot_cannot_erase_a_committed_suffix() {
        let (storage, _temp) = create_test_storage();
        let node = RaftNode::new(two_voter_config(), storage, Arc::new(MockStateMachine));
        *node.commit_index.write().await = 3;
        *node.last_applied.write().await = 2;
        *node.log.write().await = (1..=3)
            .map(|index| LogEntry {
                index,
                term: 1,
                data: vec![1],
            })
            .collect();
        for index in [1, 2, 3] {
            assert!(
                !node
                    .handle_install_snapshot(3, 2, index, 1, vec![1])
                    .await
                    .1
            );
            assert_eq!(node.last_applied().await, 2);
            assert_eq!(node.get_last_log_info().await, (3, 1));
        }
    }

    #[tokio::test]
    async fn snapshot_admission_checks_leader_conflicts_and_future_history() {
        let (storage, temp) = create_test_storage();
        let node = RaftNode::new(two_voter_config(), storage, Arc::new(MockStateMachine));
        *node.current_term.write().await = 3;
        *node.state.write().await = RaftState::Leader;
        *node.leader_id.write().await = Some(1);

        // A rival at the same term must revoke our authority without
        // replacing state, even when the proposed snapshot is newer.
        assert_eq!(
            node.handle_install_snapshot(3, 2, 4, 3, vec![1]).await,
            (3, false)
        );
        assert_eq!(*node.state.read().await, RaftState::Follower);
        assert_eq!(*node.leader_id.read().await, None);
        assert_eq!(node.last_applied().await, 0);

        // An included term cannot be newer than the sender's term.
        assert_eq!(
            node.handle_install_snapshot(3, 2, 4, 4, vec![1]).await,
            (3, false)
        );
        assert!(!temp.path().join("snapshot.bin").try_exists().unwrap());
        assert_eq!(node.commit_index().await, 0);
        // A follower may install the same boundary with a valid term.
        assert_eq!(
            node.handle_install_snapshot(3, 2, 4, 3, vec![1]).await,
            (3, true)
        );
        assert_eq!(node.last_applied().await, 4);
    }

    #[tokio::test]
    async fn failed_snapshot_save_cannot_publish_or_truncate() {
        let (storage, temp) = create_test_storage();
        let node = RaftNode::new(two_voter_config(), storage, Arc::new(MockStateMachine));
        std::fs::create_dir(temp.path().join("snapshot.bin")).unwrap();
        assert!(!node.handle_install_snapshot(3, 2, 10, 2, vec![1]).await.1);
        assert_eq!(node.commit_index().await, 0);
        assert_eq!(node.last_applied().await, 0);
        assert_eq!(*node.log_start_index.read().await, 1);
        assert_eq!(*node.snapshot_index.read().await, 0);
        assert!(node.snapshot_data.read().await.is_none());
    }

    async fn compactable_node() -> (RaftNode, TempDir) {
        let (storage, temp) = create_test_storage();
        let node = RaftNode::new(two_voter_config(), storage, Arc::new(MockStateMachine));
        *node.log_start_index.write().await = 101;
        *node.log.write().await = (101..=10100)
            .map(|index| LogEntry {
                index,
                term: 7,
                data: vec![1],
            })
            .collect();
        *node.last_applied.write().await = 10100;
        *node.commit_index.write().await = 10100;
        (node, temp)
    }

    #[test]
    fn apply_deadline_excludes_the_exact_timeout() {
        let limit = std::time::Duration::from_secs(5);
        let tick = std::time::Duration::from_nanos(1);
        assert!(RaftNode::within_apply_deadline(limit - tick));
        assert!(!RaftNode::within_apply_deadline(limit));
        assert!(!RaftNode::within_apply_deadline(limit + tick));
    }

    #[test]
    fn snapshot_cleanup_ignores_only_missing_files() {
        let temp = TempDir::new().unwrap();
        let path = temp.path().join("snapshot.tmp");
        std::fs::write(&path, b"partial").unwrap();
        RaftNode::cleanup_snapshot_temp(&path).unwrap();
        assert!(!path.try_exists().unwrap());
        RaftNode::cleanup_snapshot_temp(&path).unwrap();
        std::fs::create_dir(&path).unwrap();
        let error = RaftNode::cleanup_snapshot_temp(&path).unwrap_err();
        assert_ne!(error.kind(), std::io::ErrorKind::NotFound);
        assert!(path.is_dir());
    }

    #[tokio::test]
    async fn compaction_respects_an_existing_retained_prefix() {
        for (applied, first) in [(101, 101), (199, 101), (200, 101), (201, 102)] {
            let (node, _temp) = compactable_node().await;
            *node.last_applied.write().await = applied;
            node.compact_log().await.unwrap();
            assert_eq!(*node.snapshot_index.read().await, applied);
            assert_eq!(*node.log_start_index.read().await, first);
            let log = node.log.read().await;
            assert!(log.iter().map(|entry| entry.index).eq(first..=10100));
        }
    }

    #[tokio::test]
    async fn compaction_above_threshold_preserves_the_unapplied_suffix() {
        let (node, _temp) = compactable_node().await;
        node.log.write().await.push(LogEntry {
            index: 10101,
            term: 8,
            data: vec![2],
        });
        node.compact_log().await.unwrap();
        assert_eq!(*node.snapshot_index.read().await, 10100);
        assert_eq!(*node.snapshot_term.read().await, 7);
        assert_eq!(*node.log_start_index.read().await, 10001);
        let log = node.log.read().await;
        assert!(log.iter().map(|entry| entry.index).eq(10001..=10101));
        let last = log.last().unwrap();
        assert_eq!(last.term, 8);
        assert_eq!(last.data, [2]);
    }

    #[tokio::test]
    async fn compaction_requires_a_persisted_snapshot() {
        let (node, temp) = compactable_node().await;
        std::fs::create_dir(temp.path().join("snapshot.bin")).unwrap();
        assert!(node.compact_log().await.is_err());
        assert_eq!(node.log.read().await.len(), 10000);
        assert_eq!(*node.log_start_index.read().await, 101);
        assert_eq!(*node.snapshot_index.read().await, 0);
    }

    #[tokio::test]
    async fn compaction_uses_the_term_at_the_absolute_watermark() {
        let (node, temp) = compactable_node().await;
        node.compact_log().await.unwrap();
        assert_eq!(*node.snapshot_index.read().await, 10100);
        assert_eq!(*node.snapshot_term.read().await, 7);
        assert_eq!(*node.log_start_index.read().await, 10001);
        let retained: Vec<_> = node
            .log
            .read()
            .await
            .iter()
            .map(|entry| entry.index)
            .collect();
        assert_eq!(retained, (10001..=10100).collect::<Vec<_>>());
        let bytes = std::fs::read(temp.path().join("snapshot.bin")).unwrap();
        let ((index, term, _), used) =
            prkdb_types::codec::decode_file::<(u64, u64, Vec<u8>)>(&bytes).unwrap();
        assert_eq!((index, term, used), (10100, 7, bytes.len()));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn failed_sync_preserves_the_old_uncommitted_suffix() {
        use crate::storage::wal_adapter::fault_injection;
        let (storage, temp) = create_test_storage();
        let node = RaftNode::new(two_voter_config(), storage, Arc::new(MockStateMachine));
        node.log.write().await.push(LogEntry {
            index: 1,
            term: 1,
            data: vec![1],
        });
        let entry = crate::raft::rpc::LogEntry {
            index: 1,
            term: 2,
            data: vec![2],
        };
        fault_injection::fail_flush_at(temp.path());
        let response = node.handle_append_entries(2, 2, 0, 0, 1, vec![entry]).await;
        fault_injection::clear_flush_failure(temp.path());
        assert!(!response.1);
        assert_eq!(node.log.read().await[0].data, vec![1]);
        assert_eq!(node.commit_index().await, 0);
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn snapshot_cannot_silently_omit_an_unreadable_key() {
        use prkdb_core::wal::segment::{segment_file_name, SEGMENT_HEADER_LEN};
        use prkdb_types::storage::StorageAdapter;
        use std::io::{Seek, SeekFrom, Write};
        let temp = TempDir::new().unwrap();
        let config = WalConfig {
            log_dir: temp.path().to_owned(),
            segment_bytes: 4096,
            ..WalConfig::test_config()
        };
        {
            let store = WalStorageAdapter::new(config.clone()).unwrap();
            for n in 0..100u32 {
                store.put(&n.to_le_bytes(), &[7; 64]).await.unwrap();
            }
            store.flush().await.unwrap();
        }
        let store = Arc::new(WalStorageAdapter::new(config).unwrap());
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .open(temp.path().join(segment_file_name(1)))
            .unwrap();
        file.seek(SeekFrom::Start(SEGMENT_HEADER_LEN + 40)).unwrap();
        file.write_all(&[0xab; 8]).unwrap();
        file.sync_all().unwrap();
        assert!(store.get(&0u32.to_le_bytes()).await.is_err());
        let machine = crate::raft::state_machine::PrkDbStateMachine::new(store);
        assert!(
            machine.snapshot().await.is_err(),
            "incomplete snapshot accepted"
        );
    }

    #[tokio::test]
    async fn election_reset_exhausted_term_cannot_solicit_a_wrapped_pre_vote() {
        let (storage, _dir) = create_test_storage();
        let node = Arc::new(RaftNode::new(
            two_voter_config(),
            storage,
            Arc::new(MockStateMachine),
        ));
        *node.current_term.write().await = u64::MAX;
        let pool = Arc::new(crate::raft::rpc_client::RpcClientPool::new(1));
        assert_eq!(node.clone().start_pre_vote(pool).await, None);
        assert_eq!(node.current_term().await, u64::MAX);
    }

    #[tokio::test]
    async fn election_reset_rejects_stale_heartbeats_without_renewing_the_lease() {
        let (storage, _dir) = create_test_storage();
        let node = RaftNode::new(
            ClusterConfig::default(),
            storage,
            Arc::new(MockStateMachine),
        );
        *node.current_term.write().await = 4;
        let expired = Instant::now() - node.election_timeout_min;
        *node.last_heartbeat_time.write().await = expired;
        let reset = node.heartbeat_notify.notified();
        tokio::pin!(reset);
        assert_eq!(
            node.handle_append_entries(3, 2, 0, 0, 0, vec![]).await,
            (4, false)
        );
        assert_eq!(*node.last_heartbeat_time.read().await, expired);
        assert!(futures::poll!(&mut reset).is_pending());
        assert_eq!(node.handle_pre_vote(5, 3, 0, 0).await, (4, true));
        // A real leader trying to repair a missing prefix still counts.
        assert_eq!(
            node.handle_append_entries(4, 2, 10, 4, 0, vec![]).await,
            (4, false)
        );
        assert!(futures::poll!(&mut reset).is_ready());
        assert!(*node.last_heartbeat_time.read().await > expired);
    }

    #[tokio::test]
    async fn election_reset_invalidates_a_completed_pre_vote_before_term_publication() {
        use crate::raft::rpc_client::RpcClientPool;
        for event in ["heartbeat", "grant", "higher term", "snapshot"] {
            let (storage, _dir) = create_test_storage();
            let node = Arc::new(RaftNode::new(
                ClusterConfig::default(),
                storage,
                Arc::new(MockStateMachine),
            ));
            let pool = Arc::new(RpcClientPool::new(1));
            *node.current_term.write().await = 4;
            let reset = node.heartbeat_notify.notified();
            tokio::pin!(reset);
            assert!(futures::poll!(&mut reset).is_pending());
            let observed = node.clone().start_pre_vote(pool.clone()).await.unwrap();
            assert_eq!(observed, 4);
            // Queue the RPC before the election on the fair term lock.
            // The election must check for a reset after acquiring the lock.
            let held = node.current_term.read().await;
            let rpc = async {
                match event {
                    "heartbeat" => assert_eq!(
                        node.handle_append_entries(4, 2, 0, 0, 0, vec![]).await,
                        (4, true)
                    ),
                    "higher term" => node.observe_term(5).await,
                    "snapshot" => assert_eq!(
                        node.handle_install_snapshot(4, 2, 1, 4, vec![]).await,
                        (4, true)
                    ),
                    "grant" => assert_eq!(node.handle_request_vote(4, 2, 0, 0).await, (4, true)),
                    _ => unreachable!(),
                }
            };
            tokio::pin!(rpc);
            assert!(futures::poll!(&mut rpc).is_pending());
            let election = node.clone().start_election(pool, observed, reset.as_mut());
            tokio::pin!(election);
            // RequestVote drops and reacquires the term lock before granting.
            // Only a completed grant can invalidate the pre-vote.
            if event != "grant" {
                assert!(futures::poll!(&mut election).is_pending());
            }
            drop(held);
            rpc.await;
            election.await;
            assert_eq!(
                node.current_term().await,
                if event == "higher term" { 5 } else { 4 },
                "{event}"
            );
            assert_eq!(node.get_state().await, RaftState::Follower, "{event}");
            assert_eq!(
                *node.voted_for.read().await,
                (event == "grant").then_some(2),
                "{event}"
            );
        }
    }

    #[tokio::test]
    async fn self_vote_is_visible_before_election_log_lookup() {
        use crate::raft::rpc_client::RpcClientPool;
        let (storage, _temp) = create_test_storage();
        let node = Arc::new(RaftNode::new(
            ClusterConfig::default(),
            storage,
            Arc::new(MockStateMachine),
        ));
        let held = node.log.write().await;
        let reset = std::pin::pin!(node.heartbeat_notify.notified());
        let election = node
            .clone()
            .start_election(Arc::new(RpcClientPool::new(1)), 0, reset);
        tokio::pin!(election);
        assert!(futures::poll!(&mut election).is_pending());
        assert_eq!(*node.current_term.read().await, 1);
        assert_eq!(
            *node.voted_for.read().await,
            Some(1),
            "election exposed a term without its self vote"
        );
        drop(held);
        election.await;
        assert_eq!(node.get_state().await, RaftState::Leader);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn snapshot_install_keeps_only_a_matching_suffix() {
        for term in [1, 2] {
            let (storage, _temp) = create_test_storage();
            let node = RaftNode::new(two_voter_config(), storage, Arc::new(MockStateMachine));
            *node.log.write().await = (1..=3)
                .map(|index| LogEntry {
                    index,
                    term: 1,
                    data: vec![1],
                })
                .collect();
            assert!(node.handle_install_snapshot(3, 2, 2, term, vec![1]).await.1);
            assert_eq!(node.last_applied().await, 2);
            assert_eq!(node.commit_index().await, 2);
            assert_eq!(*node.log_start_index.read().await, 3);
            assert_eq!(
                node.get_last_log_info().await,
                if term == 1 { (3, 1) } else { (2, 2) }
            );
        }
    }

    #[tokio::test]
    async fn failed_snapshot_cannot_acknowledge_a_heartbeat() {
        use crate::storage::wal_adapter::fault_injection;
        let (storage, temp) = create_test_storage();
        let node = RaftNode::new(two_voter_config(), storage, Arc::new(MockStateMachine));
        fault_injection::fail_flush_at(temp.path());
        let installed = node.handle_install_snapshot(3, 2, 10, 2, vec![1]).await;
        fault_injection::clear_flush_failure(temp.path());
        assert!(!installed.1);
        assert!(node.wait_for_apply(0).await.is_err());
        assert!(!node.handle_append_entries(3, 2, 0, 0, 0, vec![]).await.1);
    }

    #[tokio::test]
    async fn demotion_between_heartbeat_checks_cannot_initialize_a_new_term() {
        use crate::raft::rpc_client::RpcClientPool;
        let (storage, _temp) = create_test_storage();
        let node = Arc::new(RaftNode::new(
            two_voter_config(),
            storage,
            Arc::new(MockStateMachine),
        ));
        *node.state.write().await = RaftState::Leader;
        let mut term = node.current_term.write().await;
        *term = 1;
        let heartbeat = node
            .clone()
            .run_heartbeat_loop(Arc::new(RpcClientPool::new(1)));
        tokio::pin!(heartbeat);
        node.replication_trigger.notify_one();
        assert!(futures::poll!(&mut heartbeat).is_pending());
        *node.state.write().await = RaftState::Follower;
        *term = 2;
        drop(term);
        assert!(futures::poll!(&mut heartbeat).is_pending());
        assert!(
            node.followers.read().await.is_empty(),
            "old leader prepared replication for the new term"
        );
    }

    #[tokio::test]
    async fn cannot_match_a_compacted_prefix_by_skipping_its_snapshot() {
        let (storage, _temp) = create_test_storage();
        let node = RaftNode::new(two_voter_config(), storage, Arc::new(MockStateMachine));
        *node.snapshot_index.write().await = 2;
        *node.snapshot_term.write().await = 1;
        *node.log_start_index.write().await = 3;
        *node.commit_index.write().await = 2;
        *node.last_applied.write().await = 2;
        let divergent = (1..=3)
            .map(|index| crate::raft::rpc::LogEntry {
                index,
                term: 2,
                data: vec![2],
            })
            .collect();
        let reply = node
            .handle_append_entries_detailed(2, 2, 0, 0, 3, divergent)
            .await;
        assert!(
            !reply.success,
            "the overlap disagreed with the saved boundary term"
        );
        assert_eq!(reply.conflict_index, 3);
        assert_eq!(node.commit_index().await, 2);
        assert!(node.log.read().await.is_empty());
        // ReadIndex probes with no entries provide no evidence and move nothing.
        assert!(node.handle_append_entries(2, 2, 0, 0, 0, vec![]).await.1);
    }

    fn two_voter_config() -> ClusterConfig {
        let mut config = ClusterConfig::default();
        config.nodes.push((2, "127.0.0.1:8081".parse().unwrap()));
        config
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn replaced_proposal_never_receives_the_successors_commit() {
        let (storage, _temp) = create_test_storage();
        let node = Arc::new(RaftNode::new(
            two_voter_config(),
            storage,
            Arc::new(MockStateMachine),
        ));
        *node.current_term.write().await = 1;
        *node.state.write().await = RaftState::Leader;
        let rx = node.proposal_rx.lock().await.take().unwrap();
        let writer = tokio::spawn(node.clone().run_proposal_loop(rx));
        let pending = node.propose(b"first".to_vec()).await.unwrap();
        assert_eq!(pending.index(), 1);
        let replacement = crate::raft::rpc::LogEntry {
            index: 1,
            term: 2,
            data: b"replacement".to_vec(),
        };
        assert!(
            node.handle_append_entries(2, 2, 0, 0, 1, vec![replacement])
                .await
                .1
        );
        assert_eq!(node.log.read().await[0].data, b"replacement");
        let detached = node.commit_waiters.is_empty();
        node.notify_commit_waiters(1).await;
        let outcome = pending.wait_commit().await;
        writer.abort();
        let _ = writer.await;
        assert!(
            matches!(
                outcome,
                Err(RaftError::Storage(
                    prkdb_types::error::StorageError::WriteNotConfirmed(_)
                ))
            ),
            "old proposal received {outcome:?}"
        );
        assert!(detached, "waiters must be discharged on step-down");
    }

    #[tokio::test]
    async fn a_heartbeat_without_commit_progress_does_not_wake_the_applier() {
        let (storage, _dir) = create_test_storage();
        let node = RaftNode::new(two_voter_config(), storage, Arc::new(MockStateMachine));
        let wake = node.commit_notify.notified();
        tokio::pin!(wake);
        assert!(futures::poll!(&mut wake).is_pending());
        assert!(node.handle_append_entries(1, 2, 0, 0, 0, vec![]).await.1);
        assert!(futures::poll!(&mut wake).is_pending());
        let entry = crate::raft::rpc::LogEntry {
            term: 1,
            index: 1,
            data: vec![1],
        };
        assert!(
            node.handle_append_entries(1, 2, 0, 0, 1, vec![entry])
                .await
                .1
        );
        assert!(futures::poll!(&mut wake).is_ready());
    }

    #[tokio::test]
    async fn an_applied_index_alone_cannot_confirm_a_waiter() {
        let (storage, _dir) = create_test_storage();
        let node = RaftNode::new(two_voter_config(), storage, Arc::new(MockStateMachine));
        *node.current_term.write().await = 2;
        *node.last_applied.write().await = 1;
        for (role, term) in [(RaftState::Follower, 2), (RaftState::Leader, 1)] {
            *node.state.write().await = role;
            let (tx, mut rx) = oneshot::channel();
            node.register_commit_waiter(term, 1, tx).await;
            assert!(rx.try_recv().unwrap().is_err());
        }
    }

    #[tokio::test]
    async fn future_read_terms_are_refused_before_consulting_local_leadership() {
        let (storage, _dir) = create_test_storage();
        let node = RaftNode::new(
            ClusterConfig::default(),
            storage,
            Arc::new(MockStateMachine),
        );
        *node.current_term.write().await = 3;
        // A future-term caller cannot start a quorum round in a term we haven't entered.
        let _state = node.state.write().await;
        let request = node.handle_read_index(4);
        tokio::pin!(request);
        assert!(matches!(
            futures::poll!(&mut request),
            std::task::Poll::Ready(Err(RaftError::NotLeader(None)))
        ));
    }

    #[tokio::test]
    async fn read_confirmation_rechecks_both_term_and_role_after_quorum() {
        let (storage, _dir) = create_test_storage();
        let node = RaftNode::new(
            ClusterConfig::default(),
            storage,
            Arc::new(MockStateMachine),
        );
        for (role, term) in [(RaftState::Follower, 3), (RaftState::Leader, 4)] {
            *node.state.write().await = RaftState::Leader;
            let mut current = node.current_term.write().await;
            *current = 3;
            // A single voter confirms immediately. Holding the term lock parks
            // the read at its final validation, after that confirmation.
            let read = node.confirmed_read_index(3);
            tokio::pin!(read);
            assert!(futures::poll!(&mut read).is_pending());
            *current = term;
            *node.state.write().await = role;
            drop(current);
            assert!(matches!(read.await, Err(RaftError::NotLeader(None))));
        }
    }

    #[tokio::test]
    async fn a_single_voter_commits_without_a_heartbeat() {
        let (storage, _dir) = create_test_storage();
        let node = Arc::new(RaftNode::new(
            ClusterConfig::default(),
            storage,
            Arc::new(MockStateMachine),
        ));
        *node.current_term.write().await = 1;
        *node.state.write().await = RaftState::Leader;
        let rx = node.proposal_rx.lock().await.take().unwrap();
        let writer = node.clone().run_proposal_loop(rx);
        tokio::pin!(writer);
        tokio::select! {
            _ = &mut writer => panic!("writer stopped"),
            result = node.propose(vec![1]) => { result.unwrap(); }
        }
        // Drive any remaining work in this batch up to the next receive.
        assert!(futures::poll!(&mut writer).is_pending());
        assert_eq!(node.commit_index().await, 1);
    }

    #[tokio::test]
    async fn losing_the_term_during_persistence_rejects_the_batch() {
        let (storage, _dir) = create_test_storage();
        let node = Arc::new(RaftNode::new(
            two_voter_config(),
            storage,
            Arc::new(MockStateMachine),
        ));
        *node.current_term.write().await = 1;
        *node.state.write().await = RaftState::Leader;
        let rx = node.proposal_rx.lock().await.take().unwrap();
        let (reply, result) = oneshot::channel();
        node.proposal_tx
            .send(Proposal {
                term: 1,
                data: vec![1],
                reply,
            })
            .await
            .unwrap();
        // Stall the first replication guard holding its term read lock.
        // Tokio's fair lock queues this term change ahead of the second guard.
        let state = node.state.write().await;
        let writer = node.clone().run_proposal_loop(rx);
        tokio::pin!(writer);
        assert!(futures::poll!(&mut writer).is_pending());
        let change = node.current_term.write();
        tokio::pin!(change);
        assert!(futures::poll!(&mut change).is_pending());
        drop(state);
        assert!(futures::poll!(&mut writer).is_pending());
        *change.await = 2;
        tokio::select! {
            _ = &mut writer => panic!("writer stopped"),
            response = result => assert!(response.unwrap().is_err()),
        }
        assert!(node.log.read().await.is_empty());
    }

    mod peer_replies {
        use super::*;
        use crate::raft::{
            rpc::{
                self,
                raft_service_server::{RaftService, RaftServiceServer},
            },
            rpc_client::RpcClientPool,
        };
        use tonic::{Request, Response, Status};

        struct Peer {
            term: u64,
            read_gate: Option<Arc<tokio::sync::Barrier>>,
            stall_older: Option<tokio::sync::mpsc::UnboundedSender<u64>>,
        }

        impl Peer {
            fn new(term: u64) -> Self {
                Self {
                    term,
                    stall_older: None,
                    read_gate: None,
                }
            }
        }

        #[tonic::async_trait]
        impl RaftService for Peer {
            async fn request_vote(
                &self,
                _: Request<rpc::RequestVoteRequest>,
            ) -> Result<Response<rpc::RequestVoteResponse>, Status> {
                Ok(Response::new(rpc::RequestVoteResponse {
                    term: self.term,
                    vote_granted: false,
                }))
            }
            async fn append_entries(
                &self,
                request: Request<rpc::AppendEntriesRequest>,
            ) -> Result<Response<rpc::AppendEntriesResponse>, Status> {
                if let Some(seen) = &self.stall_older {
                    let term = request.get_ref().term;
                    seen.send(term)
                        .map_err(|_| Status::cancelled("test finished"))?;
                    if term < self.term {
                        return std::future::pending().await;
                    }
                }
                Ok(Response::new(rpc::AppendEntriesResponse {
                    term: self.term,
                    success: true,
                    ..Default::default()
                }))
            }
            async fn pre_vote(
                &self,
                _: Request<rpc::PreVoteRequest>,
            ) -> Result<Response<rpc::PreVoteResponse>, Status> {
                Err(Status::unimplemented("pre_vote"))
            }
            async fn read_index(
                &self,
                _: Request<rpc::ReadIndexRequest>,
            ) -> Result<Response<rpc::ReadIndexResponse>, Status> {
                let Some(gate) = &self.read_gate else {
                    return Err(Status::unimplemented("read_index"));
                };
                gate.wait().await;
                gate.wait().await;
                let mut reply = Response::new(rpc::ReadIndexResponse {
                    term: self.term,
                    success: true,
                    read_index: 1,
                });
                reply.metadata_mut().insert(
                    crate::raft::rpc_client::QUORUM_HEADER,
                    "v1".parse().unwrap(),
                );
                Ok(reply)
            }
            async fn install_snapshot(
                &self,
                _: Request<rpc::InstallSnapshotRequest>,
            ) -> Result<Response<rpc::InstallSnapshotResponse>, Status> {
                Ok(Response::new(rpc::InstallSnapshotResponse {
                    term: self.term,
                }))
            }
        }

        #[tokio::test]
        async fn follower_read_rechecks_term_and_leader_independently() {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut config = ClusterConfig::default();
            config.nodes.push((2, listener.local_addr().unwrap()));
            let gate = Arc::new(tokio::sync::Barrier::new(2));
            let peer = Peer {
                read_gate: Some(gate.clone()),
                ..Peer::new(3)
            };
            let server = tokio::spawn(
                tonic::transport::Server::builder()
                    .add_service(RaftServiceServer::new(peer))
                    .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
            );
            let (storage, _dir) = create_test_storage();
            let node = RaftNode::new(config, storage, Arc::new(MockStateMachine));
            *node.rpc_pool.write().await = Some(Arc::new(RpcClientPool::new(1)));
            *node.last_applied.write().await = 1;

            for (term, leader, valid) in [(3, Some(2), true), (4, Some(2), false), (3, None, false)]
            {
                *node.current_term.write().await = 3;
                *node.leader_id.write().await = Some(2);
                let read = node.follower_read_barrier();
                tokio::pin!(read);
                // Hold the confirmed reply until the follower's view has changed.
                tokio::select! {
                    _ = gate.wait() => {}
                    result = &mut read => panic!("read ended before ReadIndex arrived: {result:?}"),
                }
                *node.current_term.write().await = term;
                *node.leader_id.write().await = leader;
                gate.wait().await;
                let result = read.await;
                if valid {
                    result.unwrap();
                } else {
                    assert!(
                        matches!(result, Err(RaftError::NotLeader(None))),
                        "term {term}, leader {leader:?}: {result:?}"
                    );
                }
            }
            server.abort();
        }

        #[tokio::test]
        async fn new_term_releases_a_peer_stalled_in_the_previous_term() {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut config = ClusterConfig::default();
            config.nodes.push((2, listener.local_addr().unwrap()));
            let (seen, mut requests) = tokio::sync::mpsc::unbounded_channel();
            let peer = Peer {
                stall_older: Some(seen),
                ..Peer::new(3)
            };
            let server = tokio::spawn(
                tonic::transport::Server::builder()
                    .add_service(RaftServiceServer::new(peer))
                    .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
            );
            let (storage, _dir) = create_test_storage();
            let node = Arc::new(RaftNode::new(config, storage, Arc::new(MockStateMachine)));
            *node.current_term.write().await = 2;
            *node.state.write().await = RaftState::Leader;
            let driver = tokio::spawn(
                node.clone()
                    .run_heartbeat_loop(Arc::new(RpcClientPool::new(1))),
            );
            let deadline = std::time::Duration::from_secs(3);
            node.replication_trigger.notify_one();
            // Wait for the RPC itself, not just the TCP connection. The peer
            // never replies to term two, so it cannot free its own slot.
            assert_eq!(
                tokio::time::timeout(deadline, requests.recv())
                    .await
                    .unwrap(),
                Some(2)
            );
            assert_eq!(node.followers.read().await[&2].in_flight.len(), 1);

            // Model re-election between ticks. The election resets follower
            // progress, but the running loop still owns the old task.
            {
                let mut term = node.current_term.write().await;
                *term = 3;
                node.followers.write().await.clear();
            }
            node.replication_trigger.notify_one();
            let next = tokio::time::timeout(deadline, requests.recv()).await;
            driver.abort();
            server.abort();
            assert_eq!(
                next.expect("old round pinned the peer after re-election"),
                Some(3)
            );
        }

        #[tokio::test]
        async fn stalled_peer_cannot_block_the_next_majority_commit() {
            // One peer accepts the connection but never answers an RPC.
            // Keep the socket open until the healthy majority commits twice.
            let stalled = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let healthy = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut config = ClusterConfig::default();
            config.nodes.push((2, stalled.local_addr().unwrap()));
            config.nodes.push((3, healthy.local_addr().unwrap()));
            let server = tokio::spawn(
                tonic::transport::Server::builder()
                    .add_service(RaftServiceServer::new(Peer::new(2)))
                    .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(healthy)),
            );
            let (storage, _dir) = create_test_storage();
            let node = Arc::new(RaftNode::new(config, storage, Arc::new(MockStateMachine)));
            *node.current_term.write().await = 2;
            *node.state.write().await = RaftState::Leader;
            for peer in [2, 3] {
                node.followers
                    .write()
                    .await
                    .insert(peer, FollowerState::new(0));
            }
            let driver = tokio::spawn(
                node.clone()
                    .run_heartbeat_loop(Arc::new(RpcClientPool::new(1))),
            );
            let mut blocked = None;
            for index in 1..=2 {
                let committed = node.commit_notify.notified();
                node.log.write().await.push(LogEntry {
                    index,
                    term: 2,
                    data: vec![1],
                });
                node.replication_trigger.notify_one();
                tokio::time::timeout(std::time::Duration::from_secs(3), async {
                    if index == 1 {
                        blocked = Some(stalled.accept().await.unwrap());
                    }
                    committed.await;
                })
                .await
                .unwrap_or_else(|_| panic!("healthy majority failed to commit index {index}"));
                assert_eq!(node.commit_index().await, index);
                let peers = node.followers.read().await;
                assert_eq!(peers[&2].match_index, 0);
                assert_eq!(peers[&2].in_flight.len(), 1);
                assert_eq!(peers[&3].match_index, index);
            }
            driver.abort();
            server.abort();
            drop(blocked);
        }

        #[tokio::test]
        async fn snapshot_reply_only_advances_the_probe_in_the_leaders_term() {
            use std::task::Poll;

            for peer_term in [1, 2, 3] {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let mut config = ClusterConfig::default();
                config.nodes.push((2, listener.local_addr().unwrap()));
                let server = tokio::spawn(
                    tonic::transport::Server::builder()
                        .add_service(RaftServiceServer::new(Peer::new(peer_term)))
                        .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(
                            listener,
                        )),
                );
                let (storage, _dir) = create_test_storage();
                let node = Arc::new(RaftNode::new(config, storage, Arc::new(MockStateMachine)));
                *node.current_term.write().await = 2;
                *node.state.write().await = RaftState::Leader;
                *node.log_start_index.write().await = 6;
                *node.snapshot_index.write().await = 5;
                *node.snapshot_term.write().await = 1;
                *node.snapshot_data.write().await = Some(vec![42]);

                // On this single-thread runtime the first poll spawns the only
                // peer task and registers the join waker before that task runs.
                // Leave the loop parked there so no second heartbeat can run.
                let heartbeat = node
                    .clone()
                    .run_heartbeat_loop(Arc::new(RpcClientPool::new(1)));
                tokio::pin!(heartbeat);
                let idle = Arc::strong_count(&node);
                node.replication_trigger.notify_one();
                assert!(futures::poll!(&mut heartbeat).is_pending());
                assert_eq!(Arc::strong_count(&node), idle + 1);
                std::future::poll_fn(|_| {
                    if Arc::strong_count(&node) == idle {
                        Poll::Ready(())
                    } else {
                        Poll::Pending
                    }
                })
                .await;
                server.abort();

                let followers = node.followers.read().await;
                let peer = &followers[&2];
                assert_eq!(peer.next_index, if peer_term == 2 { 6 } else { 1 });
                // A term-only response never proves the snapshot was applied.
                assert_eq!(peer.match_index, 0);
                assert_eq!(node.current_term().await, peer_term.max(2));
                assert_eq!(
                    node.get_state().await,
                    if peer_term > 2 {
                        RaftState::Follower
                    } else {
                        RaftState::Leader
                    }
                );
            }
        }

        #[tokio::test]
        async fn only_current_term_successes_can_form_a_quorum() {
            for peer_term in [1, 2, 3] {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let mut config = ClusterConfig::default();
                config.nodes.push((2, listener.local_addr().unwrap()));
                let server = tokio::spawn(
                    tonic::transport::Server::builder()
                        .add_service(RaftServiceServer::new(Peer::new(peer_term)))
                        .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(
                            listener,
                        )),
                );
                let (storage, _dir) = create_test_storage();
                let node = Arc::new(RaftNode::new(config, storage, Arc::new(MockStateMachine)));
                let pool = Arc::new(RpcClientPool::new(1));
                *node.rpc_pool.write().await = Some(pool.clone());
                *node.current_term.write().await = 1;
                assert_eq!(node.clone().start_pre_vote(pool.clone()).await, None);
                node.clone()
                    .start_election(
                        pool.clone(),
                        1,
                        std::pin::pin!(node.heartbeat_notify.notified()),
                    )
                    .await;
                assert_eq!(node.current_term().await, peer_term.max(2));
                assert_eq!(
                    node.get_state().await,
                    if peer_term > 2 {
                        RaftState::Follower
                    } else {
                        RaftState::Candidate
                    }
                );
                // Start an independent leadership check at term two.
                *node.current_term.write().await = 2;
                *node.state.write().await = RaftState::Leader;
                node.clone()
                    .start_election(pool, 2, std::pin::pin!(node.heartbeat_notify.notified()))
                    .await;
                assert_eq!(node.current_term().await, 2);
                assert_eq!(node.confirm_leadership(2).await.is_ok(), peer_term == 2);
                assert_eq!(node.current_term().await, peer_term.max(2));
                assert_eq!(
                    node.get_state().await,
                    if peer_term > 2 {
                        RaftState::Follower
                    } else {
                        RaftState::Leader
                    }
                );
                server.abort();
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_queued_proposal_cannot_cross_terms() {
        let (storage, _temp) = create_test_storage();
        let node = Arc::new(RaftNode::new(
            two_voter_config(),
            storage,
            Arc::new(MockStateMachine),
        ));
        *node.current_term.write().await = 1;
        *node.state.write().await = RaftState::Leader;
        let rx = node.proposal_rx.lock().await.take().unwrap();
        let client = node.propose(b"old".to_vec());
        tokio::pin!(client);
        assert!(futures::poll!(&mut client).is_pending());
        assert_eq!(rx.len(), 1);
        assert!(node.handle_append_entries(2, 2, 0, 0, 0, vec![]).await.1);
        *node.current_term.write().await = 3;
        *node.state.write().await = RaftState::Candidate;
        assert!(node.claim_leadership(3, 2).await);
        let writer = tokio::spawn(node.clone().run_proposal_loop(rx));
        let outcome = client.await;
        writer.abort();
        let _ = writer.await;
        assert!(outcome.is_err());
        assert!(node.log.read().await.is_empty());
    }

    struct ApplyRecorder(std::sync::Mutex<Vec<u8>>);
    #[async_trait::async_trait]
    impl StateMachine for ApplyRecorder {
        async fn apply(
            &self,
            data: &[u8],
        ) -> Result<(), super::super::state_machine::StateMachineError> {
            self.0.lock().unwrap().push(data[0]);
            if data[0] == 2 {
                return Err(
                    super::super::state_machine::StateMachineError::Serialization(
                        "injected".into(),
                    ),
                );
            }
            Ok(())
        }
        async fn snapshot(
            &self,
        ) -> Result<Vec<u8>, super::super::state_machine::StateMachineError> {
            unreachable!()
        }
        async fn restore(
            &self,
            _: &[u8],
        ) -> Result<(), super::super::state_machine::StateMachineError> {
            unreachable!()
        }
    }

    async fn apply_prefix(
        start: u64,
        entries: &[(u64, u8)],
        end: u64,
        expected: u64,
        calls: &[u8],
    ) {
        let (storage, _temp) = create_test_storage();
        let recorder = Arc::new(ApplyRecorder(std::sync::Mutex::new(vec![])));
        let node = Arc::new(RaftNode::new(
            ClusterConfig::default(),
            storage,
            recorder.clone(),
        ));
        *node.log_start_index.write().await = start;
        *node.last_applied.write().await = start - 1;
        *node.commit_index.write().await = end;
        *node.log.write().await = entries
            .iter()
            .map(|&(index, b)| LogEntry {
                index,
                term: 1,
                data: vec![b],
            })
            .collect();
        // With uncontended locks and a synchronous recorder the first poll
        // drives the entire ready prefix, stopping at the wait or an error.
        let apply = node.clone().run_apply_loop();
        tokio::pin!(apply);
        let stopped = futures::poll!(&mut apply).is_ready();
        assert_eq!(node.last_applied().await, expected);
        assert_eq!(*recorder.0.lock().unwrap(), calls);
        if expected < end {
            assert!(
                stopped,
                "a failed apply must stop rather than replay an uncertain operation"
            );
            assert!(node.wait_for_apply(end).await.is_err());
        } else {
            node.wait_for_apply(end).await.unwrap();
        }
    }

    #[tokio::test]
    async fn failed_application_cannot_publish_the_tail() {
        apply_prefix(1, &[(1, 1), (2, 2), (3, 3)], 3, 1, &[1, 2]).await;
    }

    #[tokio::test]
    async fn missing_entry_blocks_application_of_later_entries() {
        apply_prefix(1, &[(1, 1), (3, 3)], 3, 1, &[1]).await;
    }

    #[tokio::test]
    async fn application_uses_absolute_indices_after_purge() {
        apply_prefix(21, &[(21, 1), (22, 3)], 22, 22, &[1, 3]).await;
    }

    // Two votes are a quorum. Drive the leadership change explicitly so the
    // result cannot depend on election timers or losing a packet by chance.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn read_index_cannot_skip_an_inherited_majority_write() {
        use crate::raft::{
            partition_manager::PartitionManager, rpc::raft_service_server::RaftServiceServer,
            rpc_client::RpcClientPool, service::RaftServiceImpl,
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut config = ClusterConfig::default();
        config.nodes.push((2, addr));
        let (storage, _dir) = create_test_storage();
        let node = RaftNode::new(config.clone(), storage, Arc::new(MockStateMachine));
        config.local_node_id = 2;
        config.listen_addr = addr;
        let peer_dir = TempDir::new().unwrap();
        let manager = Arc::new(
            PartitionManager::new(1, config, peer_dir.path().to_owned(), |_, _| {
                Arc::new(MockStateMachine)
            })
            .unwrap(),
        );
        let peer = manager.get_partition(0).unwrap();
        let server = tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(RaftServiceServer::new(RaftServiceImpl::new(manager)))
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
        );
        *node.rpc_pool.write().await = Some(Arc::new(RpcClientPool::new(1)));

        // Both logs contain v21. Only the old leader has learned that it
        // committed before the election. The new leader knows just v20.
        let entries: Vec<_> = [b"v20", b"v21"]
            .into_iter()
            .enumerate()
            .map(|(i, v)| crate::raft::rpc::LogEntry {
                term: 1,
                index: i as u64 + 1,
                data: v.to_vec(),
            })
            .collect();
        assert!(
            peer.handle_append_entries(1, 2, 0, 0, 2, entries.clone())
                .await
                .1
        );
        assert!(node.handle_append_entries(1, 2, 0, 0, 1, entries).await.1);
        assert_eq!(peer.commit_index().await, 2);
        assert_eq!(node.commit_index().await, 1);
        *node.current_term.write().await = 2;
        *node.state.write().await = RaftState::Candidate;
        assert!(node.claim_leadership(2, 2).await);
        let early = node.read_index().await;
        let remote = node.handle_read_index(2).await;
        // Reproduce the read-only part of the chaos test. No later client
        // proposal may be used to make these 100 reads appear safe.
        for _ in 0..100 {
            assert!(matches!(
                node.read_index().await,
                Err(RaftError::Storage(
                    prkdb_types::error::StorageError::Replication(_)
                ))
            ));
        }
        assert_eq!(node.commit_index().await, 1);
        assert_eq!(node.get_last_log_info().await, (2, 1));

        // After a current-term entry commits, the same quorum must serve reads.
        node.log.write().await.push(LogEntry {
            term: 2,
            index: 3,
            data: b"v22".to_vec(),
        });
        let current = crate::raft::rpc::LogEntry {
            term: 2,
            index: 3,
            data: b"v22".to_vec(),
        };
        assert!(
            peer.handle_append_entries(2, 1, 2, 1, 2, vec![current])
                .await
                .1
        );
        // Appending a current-term proposal locally is not a commit.
        let pending = node.read_index().await;
        let mut matched = FollowerState::new(3);
        matched.match_index = 3;
        node.followers.write().await.insert(2, matched);
        node.update_commit_index().await;
        assert_eq!(node.read_index().await.unwrap(), 3);
        assert_eq!(node.handle_read_index(2).await.unwrap(), (2, 3));
        assert_eq!(node.handle_read_index(1).await.unwrap(), (2, 0));
        *node.rpc_pool.write().await = None;
        assert!(node.handle_read_index(2).await.is_err());
        server.abort();
        let _ = server.await;
        assert!(
            !matches!(early, Ok(index) if index < 2),
            "stale read barrier {early:?}"
        );
        assert!(matches!(
            early,
            Err(RaftError::Storage(
                prkdb_types::error::StorageError::Replication(_)
            ))
        ));
        assert!(remote.is_err(), "follower RPC returned {remote:?}");
        assert!(
            pending.is_err(),
            "uncommitted proposal authorized {pending:?}"
        );
        // ReadIndex probes carry no log prefix proof. They cannot commit
        // the peer's local suffix, even when the leader is farther ahead.
        assert_eq!(peer.commit_index().await, 2);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn empty_probe_does_not_commit_a_divergent_suffix() {
        let (storage, _dir) = create_test_storage();
        let node = RaftNode::new(
            ClusterConfig::default(),
            storage,
            Arc::new(MockStateMachine),
        );
        let entry = crate::raft::rpc::LogEntry {
            term: 1,
            index: 1,
            data: b"old".to_vec(),
        };
        assert!(
            node.handle_append_entries(1, 2, 0, 0, 0, vec![entry])
                .await
                .1
        );
        assert!(node.handle_append_entries(2, 3, 0, 0, 1, vec![]).await.1);
        assert_eq!(node.commit_index().await, 0);
        // A heartbeat proving the last index and term can advance it.
        assert!(node.handle_append_entries(2, 3, 1, 1, 1, vec![]).await.1);
        assert_eq!(node.commit_index().await, 1);
    }

    #[tokio::test]
    async fn retransmitting_a_prefix_preserves_the_committed_next_term() {
        let (storage, _dir) = create_test_storage();
        let node = RaftNode::new(
            ClusterConfig::default(),
            storage,
            Arc::new(MockStateMachine),
        );
        let first = crate::raft::rpc::LogEntry {
            term: 1,
            index: 1,
            data: b"first".to_vec(),
        };
        let second = crate::raft::rpc::LogEntry {
            term: 2,
            index: 2,
            data: b"second".to_vec(),
        };
        assert!(
            node.handle_append_entries(2, 3, 0, 0, 2, vec![first.clone(), second])
                .await
                .1
        );
        assert_eq!(node.commit_index().await, 2);

        // A delayed shorter RPC from this leader matches index one. The
        // different term at index two is outside the retransmitted prefix.
        assert!(
            node.handle_append_entries(2, 3, 0, 0, 0, vec![first])
                .await
                .1
        );
        assert_eq!(node.get_last_log_info().await, (2, 2));
        assert_eq!(node.commit_index().await, 2);
        assert!(node.handle_append_entries(2, 3, 2, 2, 2, vec![]).await.1);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn partial_replication_can_only_commit_its_matched_prefix() {
        let (storage, _dir) = create_test_storage();
        let node = RaftNode::new(
            ClusterConfig::default(),
            storage,
            Arc::new(MockStateMachine),
        );
        let entry = |index| crate::raft::rpc::LogEntry {
            term: 1,
            index,
            data: vec![42],
        };
        assert!(
            node.handle_append_entries(1, 2, 0, 0, 0, vec![entry(1), entry(2)])
                .await
                .1
        );
        assert!(
            node.handle_append_entries(2, 3, 0, 0, 2, vec![entry(1)])
                .await
                .1
        );
        assert_eq!(node.commit_index().await, 1);
        assert!(
            !node
                .handle_append_entries(2, 3, 1, 1, 3, vec![entry(3)])
                .await
                .1
        );
        assert_eq!(node.commit_index().await, 1);
        assert_eq!(node.get_last_log_info().await, (2, 1));
    }

    /// RFT-11: a peer-supplied `last_included_index` of u64::MAX is refused before the
    /// state machine is touched, instead of overflowing `last_included_index + 1`.
    #[tokio::test(flavor = "multi_thread")]
    async fn rft11_install_snapshot_at_u64_max_is_refused() {
        let config = ClusterConfig::default();
        let (storage, _temp) = create_test_storage();
        let node = RaftNode::new(config, storage, Arc::new(MockStateMachine));
        let (_, accepted) = node
            .handle_install_snapshot(1, 2, u64::MAX, 1, 0u64.to_le_bytes().to_vec())
            .await;
        assert!(!accepted);
        assert_eq!(*node.log_start_index.read().await, 1);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_request_vote_grants_vote() {
        let config = ClusterConfig::default();
        let (storage, _temp) = create_test_storage();
        let node = RaftNode::new(config, storage, Arc::new(MockStateMachine));

        // Request vote with term 1
        let (response_term, vote_granted) = node.handle_request_vote(1, 2, 0, 0).await;

        assert_eq!(response_term, 1);
        assert!(vote_granted, "Node should grant vote to candidate 2");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_request_vote_rejects_lower_term() {
        let config = ClusterConfig::default();
        let (storage, _temp) = create_test_storage();
        let node = RaftNode::new(config, storage, Arc::new(MockStateMachine));

        // First vote updates term to 2
        node.handle_request_vote(2, 3, 0, 0).await;

        // Request with lower term should be rejected
        let (response_term, vote_granted) = node.handle_request_vote(1, 4, 0, 0).await;

        assert_eq!(response_term, 2);
        assert!(!vote_granted, "Node should reject vote with lower term");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_request_vote_only_grants_once_per_term() {
        let config = ClusterConfig::default();
        let (storage, _temp) = create_test_storage();
        let node = RaftNode::new(config, storage, Arc::new(MockStateMachine));

        // Grant vote to candidate 2
        let (_, granted1) = node.handle_request_vote(1, 2, 0, 0).await;
        assert!(granted1);

        // Try to vote for different candidate in same term
        let (_, granted2) = node.handle_request_vote(1, 3, 0, 0).await;
        assert!(
            !granted2,
            "Node should not grant vote to different candidate in same term"
        );

        // But should grant to same candidate again
        let (_, granted3) = node.handle_request_vote(1, 2, 0, 0).await;
        assert!(granted3, "Node can vote for same candidate again");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_append_entries_updates_term() {
        let config = ClusterConfig::default();
        let (storage, _temp) = create_test_storage();
        let node = RaftNode::new(config, storage, Arc::new(MockStateMachine));

        // Heartbeat with term 5
        let (response_term, success) = node.handle_append_entries(5, 1, 0, 0, 0, vec![]).await;

        assert_eq!(response_term, 5);
        assert!(success);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_append_entries_rejects_lower_term() {
        let config = ClusterConfig::default();
        let (storage, _temp) = create_test_storage();
        let node = RaftNode::new(config, storage, Arc::new(MockStateMachine));

        // Update to term 5
        node.handle_append_entries(5, 1, 0, 0, 0, vec![]).await;

        // Heartbeat with lower term should be rejected
        let (response_term, success) = node.handle_append_entries(3, 2, 0, 0, 0, vec![]).await;

        assert_eq!(response_term, 5);
        assert!(!success);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_append_entries_persists_log() {
        let config = ClusterConfig::default();
        let (storage, _temp) = create_test_storage();
        let node = RaftNode::new(config, storage, Arc::new(MockStateMachine));

        use crate::raft::rpc::LogEntry;

        let entries = vec![
            LogEntry {
                index: 1,
                term: 1,
                data: b"command1".to_vec(),
            },
            LogEntry {
                index: 2,
                term: 1,
                data: b"command2".to_vec(),
            },
        ];

        let (_, success) = node.handle_append_entries(1, 1, 0, 0, 0, entries).await;

        assert!(success, "AppendEntries should succeed");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_append_entries_reports_conflict_index_when_prev_log_is_missing() {
        let config = ClusterConfig::default();
        let (storage, _temp) = create_test_storage();
        let node = RaftNode::new(config, storage, Arc::new(MockStateMachine));

        let response = node
            .handle_append_entries_detailed(1, 1, 2, 1, 0, vec![])
            .await;

        assert!(!response.success);
        assert_eq!(response.conflict_index, 1);
        assert_eq!(response.conflict_term, 0);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_append_entries_reports_conflict_term_for_term_mismatch() {
        let config = ClusterConfig::default();
        let (storage, _temp) = create_test_storage();
        let node = RaftNode::new(config, storage, Arc::new(MockStateMachine));

        let (_, success) = node
            .handle_append_entries(
                1,
                1,
                0,
                0,
                0,
                vec![crate::raft::rpc::LogEntry {
                    index: 1,
                    term: 1,
                    data: b"entry".to_vec(),
                }],
            )
            .await;
        assert!(success);

        let response = node
            .handle_append_entries_detailed(1, 1, 1, 2, 0, vec![])
            .await;

        assert!(!response.success);
        assert_eq!(response.conflict_index, 1);
        assert_eq!(response.conflict_term, 1);
    }

    /// A candidate whose term moved on must not claim the election it was running.
    ///
    /// `start_election` counts ballots across network round-trips holding no locks. In
    /// that window a `RequestVote`, `AppendEntries`, or `InstallSnapshot` from a node in a
    /// later term raises this node's term and returns it to `Follower`. Raft §5.2 says the
    /// election is then abandoned: the candidate lost its claim the moment it learned of a
    /// term at least as large as its own.
    ///
    /// Claiming it anyway installs a *second* leader in a term this node never won, and
    /// because it has adopted that term, its `AppendEntries` are not rejected on term
    /// grounds — the two leaders can both drive the same term. Election safety is the
    /// property every other Raft guarantee rests on.
    ///
    /// Found by `tests/election_safety.rs`, which caught it roughly once in thirty runs
    /// as "term N had leaders [A, B]".
    #[tokio::test(flavor = "multi_thread")]
    async fn a_candidate_whose_term_moved_on_does_not_claim_its_election() {
        let (storage, _temp) = create_test_storage();
        let node = RaftNode::new(
            ClusterConfig::default(),
            storage,
            Arc::new(MockStateMachine),
        );

        *node.state.write().await = RaftState::Candidate;
        *node.current_term.write().await = 1;

        // A leader for term 2 reaches this node while its term-1 ballots are in flight.
        node.handle_append_entries(2, 99, 0, 0, 0, vec![]).await;
        assert_eq!(
            node.get_state().await,
            RaftState::Follower,
            "a higher term must have stepped this node down"
        );

        assert!(
            !node.claim_leadership(1, 2).await,
            "the term-1 election was abandoned when term 2 arrived; claiming it now puts \
             a second leader in a term this node never won"
        );
        assert_eq!(node.get_state().await, RaftState::Follower);
        assert_eq!(node.current_term().await, 2);
    }

    /// The same guard must still let a legitimate win through.
    ///
    /// Asserted because a guard that rejects everything satisfies the test above and
    /// leaves the cluster leaderless, which is the failure mode of over-correcting here.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_candidate_still_in_its_own_term_claims_the_election() {
        let (storage, _temp) = create_test_storage();
        let node = RaftNode::new(
            ClusterConfig::default(),
            storage,
            Arc::new(MockStateMachine),
        );

        *node.state.write().await = RaftState::Candidate;
        *node.current_term.write().await = 4;

        assert!(
            node.claim_leadership(4, 2).await,
            "a candidate that is still in the term it campaigned for won that election"
        );
        assert_eq!(node.get_state().await, RaftState::Leader);
    }

    /// One vote per term, however the requests interleave.
    ///
    /// Raft grants at most one vote per term; that is what makes at most one leader per
    /// term possible. `handle_request_vote` decided `voted_for.is_none()`, released the
    /// locks to read the log, then re-took them and assigned `voted_for` without
    /// re-checking. Two candidates arriving together in the same term both passed the
    /// check and both were granted — enough for each to reach a majority in a three-node
    /// cluster and lead the same term.
    ///
    /// Concurrency, so the assertion needs repetition to hit the window rather than a
    /// single pass. `tests/election_safety.rs` sees the consequence roughly once in
    /// thirty runs; this reaches the same defect directly.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_node_grants_at_most_one_vote_per_term() {
        for attempt in 0..50 {
            let (storage, _temp) = create_test_storage();
            let node = Arc::new(RaftNode::new(
                ClusterConfig::default(),
                storage,
                Arc::new(MockStateMachine),
            ));

            let to_two = {
                let node = node.clone();
                tokio::spawn(async move { node.handle_request_vote(1, 2, 0, 0).await })
            };
            let to_three = {
                let node = node.clone();
                tokio::spawn(async move { node.handle_request_vote(1, 3, 0, 0).await })
            };

            let (_, granted_two) = to_two.await.expect("vote task joins");
            let (_, granted_three) = to_three.await.expect("vote task joins");

            assert!(
                !(granted_two && granted_three),
                "attempt {attempt}: granted the term-1 vote to candidate 2 and candidate 3 \
                 both; each then reaches a majority and leads term 1"
            );
        }
    }

    /// A candidate that learned of a leader *in its own term* does not claim the election.
    ///
    /// The guard rejects on either fact — wrong term, or no longer a candidate — and this
    /// is the case where only the second holds. `AppendEntries` from a leader of the same
    /// term steps a candidate down without moving the term, so a guard that required both
    /// would promote this node on ballots that arrive afterwards, putting it alongside the
    /// leader whose message just deposed it. Mutation found the gap: `|| with &&` survived
    /// because both existing tests moved the term and the state together.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_candidate_that_learned_of_a_leader_in_its_term_does_not_claim_it() {
        let (storage, _temp) = create_test_storage();
        let node = RaftNode::new(
            ClusterConfig::default(),
            storage,
            Arc::new(MockStateMachine),
        );

        *node.state.write().await = RaftState::Candidate;
        *node.current_term.write().await = 4;

        // A leader for term 4 — this node's own term — announces itself.
        node.handle_append_entries(4, 99, 0, 0, 0, vec![]).await;
        assert_eq!(node.get_state().await, RaftState::Follower);
        assert_eq!(
            node.current_term().await,
            4,
            "a same-term leader steps a candidate down without advancing the term, which \
             is what makes this case distinct from the higher-term one"
        );

        assert!(
            !node.claim_leadership(4, 2).await,
            "term 4 already has a leader; claiming it here seats a second one"
        );
        assert_eq!(node.get_state().await, RaftState::Follower);
    }

    /// A candidate that has moved on to a later election does not claim the earlier one.
    ///
    /// The other single-fact case: still a candidate, but campaigning in a newer term.
    /// Ballots for the abandoned term must not seat it as leader of a term it has left.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_candidate_in_a_later_election_does_not_claim_the_earlier_one() {
        let (storage, _temp) = create_test_storage();
        let node = RaftNode::new(
            ClusterConfig::default(),
            storage,
            Arc::new(MockStateMachine),
        );

        // Campaigning in term 5; the ballots arriving are from the term-4 election.
        *node.state.write().await = RaftState::Candidate;
        *node.current_term.write().await = 5;

        assert!(
            !node.claim_leadership(4, 2).await,
            "these votes elected it in term 4, a term it has already left"
        );
        assert_eq!(node.get_state().await, RaftState::Candidate);
        assert_eq!(node.current_term().await, 5);
    }
}

#[cfg(test)]
mod quorum_tests {
    use super::majority_match_index;

    #[test]
    fn follower_accepts_only_outstanding_replies_and_never_regresses() {
        let mut peer = super::FollowerState::new(0);
        peer.add_in_flight(1, 3);
        peer.add_in_flight(4, 6);
        assert!(!peer.handle_success(5));
        assert_eq!(
            (peer.match_index, peer.next_index, peer.in_flight.len()),
            (0, 1, 2)
        );
        assert!(peer.handle_success(6));
        assert_eq!(
            (peer.match_index, peer.next_index, peer.in_flight.len()),
            (6, 7, 1)
        );
        assert!(!peer.handle_success(6));
        assert!(peer.handle_success(3));
        assert_eq!(
            (peer.match_index, peer.next_index, peer.in_flight.len()),
            (6, 7, 0)
        );
    }

    #[test]
    fn rft03_even_cluster_requires_a_strict_majority() {
        assert_eq!(majority_match_index(&mut [1, 1, 5, 5]), 1);
        assert_eq!(majority_match_index(&mut [0, 7]), 0);
        assert_eq!(majority_match_index(&mut [5, 1, 5, 5]), 5);
        assert_eq!(majority_match_index(&mut [7, 7]), 7);
    }

    #[test]
    fn quorum_boundary_matches_distinct_vote_count() {
        for n in 1..=9 {
            for mask in 0..(1usize << n) {
                let mut matched: Vec<u64> = (0..n)
                    .map(|i| if mask & (1 << i) != 0 { 9 } else { 2 })
                    .collect();
                let expected = if mask.count_ones() as usize > n / 2 {
                    9
                } else {
                    2
                };
                assert_eq!(
                    majority_match_index(&mut matched),
                    expected,
                    "n={n} mask={mask}"
                );
            }
        }
    }
}
