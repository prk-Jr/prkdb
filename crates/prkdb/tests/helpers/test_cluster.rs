use std::collections::HashMap;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use tempfile::TempDir;
use tokio::time::{sleep, Duration};

use super::NetworkSimulator;

/// Test cluster manager for chaos testing
///
/// Manages a multi-node PrkDB cluster for testing:
/// - Spawns server processes
/// - Manages data directories
/// - Controls node lifecycle
/// - Integrates with NetworkSimulator
pub struct TestCluster {
    pub nodes: HashMap<u64, TestNode>,
    pub network: Arc<NetworkSimulator>,
    pub base_dir: TempDir,
    pub num_partitions: usize,
}

pub struct TestNode {
    pub node_id: u64,
    pub process: Option<Child>,
    pub data_port: u16,
    pub raft_port: u16,
    pub data_dir: PathBuf,
    pub log_file: PathBuf,
}

impl TestNode {
    fn new_log(&mut self) -> std::io::Result<std::fs::File> {
        // read_node_log always follows the current process. Older generations
        // remain separate so their leadership messages cannot affect assertions.
        let file = tempfile::Builder::new()
            .prefix(&format!("node{}-", self.node_id))
            .suffix(".log")
            .tempfile_in(self.log_file.parent().expect("cluster log directory"))?;
        let (file, path) = file.keep()?;
        self.log_file = path;
        Ok(file)
    }
}

impl TestCluster {
    /// Create a new test cluster with N nodes
    pub async fn new(num_nodes: usize) -> anyhow::Result<Self> {
        let base_dir = TempDir::new()?;
        let config_path = base_dir.path().join("chaos_rules.json");
        let network = Arc::new(NetworkSimulator::new(Some(config_path)));
        let mut nodes = HashMap::new();

        // Reserve ports for each node.
        //
        // This previously used `19000 + atomic_offset`, which avoids collisions between
        // clusters inside a single test binary but not between binaries — cargo runs
        // those concurrently, and every one of them started counting at 19000. It also
        // gave no protection against a process orphaned by a killed run still holding
        // the port. Let the OS assign instead.
        let ports = super::free_ports(num_nodes).await;
        for (i, &data_port) in ports.iter().enumerate() {
            let node_id = (i + 1) as u64;
            // With multiplexing, Raft traffic uses the same port as data traffic
            let raft_port = data_port;
            let data_dir = base_dir.path().join(format!("node{}", node_id));
            let log_file = base_dir.path().join(format!("node{}.log", node_id));

            std::fs::create_dir_all(&data_dir)?;

            nodes.insert(
                node_id,
                TestNode {
                    node_id,
                    process: None,
                    data_port,
                    raft_port,
                    data_dir,
                    log_file,
                },
            );
        }

        Ok(Self {
            nodes,
            network,
            base_dir,
            num_partitions: 1,
        })
    }

    /// Start all nodes in the cluster
    pub async fn start_all(&mut self) -> anyhow::Result<()> {
        // Build cluster_nodes string: "1@127.0.0.1:<port>,2@127.0.0.1:<port>,..."
        let cluster_nodes: Vec<String> = self
            .nodes
            .values()
            .map(|n| format!("{}@127.0.0.1:{}", n.node_id, n.raft_port))
            .collect();
        let cluster_nodes_str = cluster_nodes.join(",");
        let num_partitions = self.num_partitions;
        let chaos_config_path = self.base_dir.path().join("chaos_rules.json");

        for node in self.nodes.values_mut() {
            Self::start_node_internal(node, &cluster_nodes_str, num_partitions, &chaos_config_path)
                .await?;
        }

        // Wait for leader election
        sleep(Duration::from_secs(3)).await;

        Ok(())
    }

    /// Start a specific node
    pub async fn start_node(&mut self, node_id: u64) -> anyhow::Result<()> {
        let cluster_nodes: Vec<String> = self
            .nodes
            .values()
            .map(|n| format!("{}@127.0.0.1:{}", n.node_id, n.raft_port))
            .collect();
        let cluster_nodes_str = cluster_nodes.join(",");
        let num_partitions = self.num_partitions;
        let chaos_config_path = self.base_dir.path().join("chaos_rules.json");

        if let Some(node) = self.nodes.get_mut(&node_id) {
            Self::start_node_internal(node, &cluster_nodes_str, num_partitions, &chaos_config_path)
                .await?;
        }

        Ok(())
    }

    async fn start_node_internal(
        node: &mut TestNode,
        cluster_nodes: &str,
        num_partitions: usize,
        chaos_config_path: &std::path::Path,
    ) -> anyhow::Result<()> {
        let log_file = node.new_log()?;

        // Find the binary by checking current dir and parent dirs
        // Find the binary by checking likely locations
        let mut binary_path = PathBuf::new();
        let profiles = ["debug", "release"];
        let locations = ["target", "../target", "../../target"];

        let found = false;
        'outer: for profile in profiles {
            for loc in locations {
                if let Ok(cwd) = std::env::current_dir() {
                    let path = cwd.join(loc).join(profile).join("prkdb-server");
                    if path.exists() {
                        binary_path = path;
                        break 'outer;
                    }
                }
            }
        }

        if !found {
            // Try explicit workspace root search as fallback
            let cwd = std::env::current_dir()?;
            if let Some(workspace_root) = cwd.parent().and_then(|p| p.parent()) {
                for profile in profiles {
                    let path = workspace_root
                        .join("target")
                        .join(profile)
                        .join("prkdb-server");
                    if path.exists() {
                        binary_path = path;
                        break;
                    }
                }
            }
        }

        if !binary_path.exists() {
            // Fallback: try to find it relative to where we might be
            if let Ok(cwd) = std::env::current_dir() {
                println!("Current directory: {:?}", cwd);
            }
            anyhow::bail!(
                "Binary not found at {:?}. Run 'cargo build --bin prkdb-server --release' first.",
                binary_path
            );
        }

        let child = Command::new(binary_path)
            .env("NODE_ID", node.node_id.to_string())
            .env("CLUSTER_NODES", cluster_nodes)
            .env("NUM_PARTITIONS", num_partitions.to_string())
            .env("STORAGE_PATH", node.data_dir.to_str().unwrap())
            .env("GRPC_PORT", node.data_port.to_string())
            .env("PRKDB_DISABLE_METRICS", "1")
            // prkdb-server refuses to start unconfigured, so say so explicitly rather
            // than relying on a default. A test cluster that silently served without
            // authorization is what let S-01 live as long as it did.
            .env("PRKDB_ALLOW_ANONYMOUS", "1")
            // Likewise explicit: these nodes are a real multi-node cluster, so
            // prkdb-server refuses to start without peer authentication unless told.
            .env("PRKDB_ALLOW_UNAUTHENTICATED_PEERS", "1")
            .env("RUST_LOG", "prkdb::raft=debug,info")
            .env("CHAOS_CONFIG_PATH", chaos_config_path)
            .stdout(Stdio::from(log_file.try_clone()?))
            .stderr(Stdio::from(log_file))
            .spawn()?;

        node.process = Some(child);

        Ok(())
    }

    /// Stop a specific node
    pub async fn stop_node(&mut self, node_id: u64) {
        if let Some(node) = self.nodes.get_mut(&node_id) {
            if let Some(mut process) = node.process.take() {
                let _ = process.kill();
                let _ = process.wait();
            }
        }
    }

    /// Stop all nodes
    pub async fn stop_all(&mut self) {
        for node in self.nodes.values_mut() {
            if let Some(mut process) = node.process.take() {
                let _ = process.kill();
                let _ = process.wait();
            }
        }
    }

    /// Restart a node (stop then start)
    pub async fn restart_node(&mut self, node_id: u64) -> anyhow::Result<()> {
        self.stop_node(node_id).await;
        sleep(Duration::from_millis(500)).await;
        self.start_node(node_id).await
    }

    /// Create a network partition
    pub async fn partition(&self, group1: Vec<u64>, group2: Vec<u64>) {
        self.network.partition(group1, group2).await;
    }

    /// Heal all network partitions
    pub async fn heal_partitions(&self) {
        self.network.heal_partitions().await;
    }

    /// Dump logs of all nodes to stdout
    pub fn dump_logs(&self) {
        println!("\n=== DUMPING CLUSTER LOGS ===");
        for (id, node) in &self.nodes {
            println!("\n--- Node {} Log ---", id);
            if let Ok(content) = std::fs::read_to_string(&node.log_file) {
                println!("{}", content);
            } else {
                println!("(Failed to read log file)");
            }
            println!("-------------------");
        }
        println!("==========================\n");
    }

    /// Get a node by ID
    /// Block until every running node answers gRPC, or fail saying which did not.
    ///
    /// Replaces `sleep(Duration::from_secs(5))` after `start_all`. A fixed sleep is wrong
    /// in both directions: too short on a loaded CI runner, so the test fails for reasons
    /// unrelated to what it tests; and pure waste on a fast one. It also reports the
    /// eventual assertion failure rather than "node 2 never came up", which is the
    /// sentence someone reading CI output needs.
    pub async fn await_ready(&self, within: std::time::Duration) -> anyhow::Result<()> {
        let deadline = std::time::Instant::now() + within;
        loop {
            let mut pending = Vec::new();
            for node in self.nodes.values() {
                if !self.is_node_running(node.node_id) {
                    continue;
                }
                let url = format!("http://127.0.0.1:{}", node.data_port);
                let reachable = match tonic::transport::Channel::from_shared(url) {
                    Ok(channel) => channel.connect().await.is_ok(),
                    Err(_) => false,
                };
                if !reachable {
                    pending.push(node.node_id);
                }
            }
            if pending.is_empty() {
                return Ok(());
            }
            if std::time::Instant::now() >= deadline {
                anyhow::bail!("nodes {pending:?} did not accept connections within {within:?}");
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    }

    pub fn get_node(&self, node_id: u64) -> Option<&TestNode> {
        self.nodes.get(&node_id)
    }

    /// Get node count
    pub fn node_count(&self) -> usize {
        self.nodes.len()
    }

    /// Read node log file
    pub fn read_node_log(&self, node_id: u64) -> anyhow::Result<String> {
        if let Some(node) = self.nodes.get(&node_id) {
            Ok(std::fs::read_to_string(&node.log_file)?)
        } else {
            anyhow::bail!("Node {} not found", node_id)
        }
    }

    /// Check if node is running
    pub fn is_node_running(&self, node_id: u64) -> bool {
        if let Some(node) = self.nodes.get(&node_id) {
            node.process.is_some()
        } else {
            false
        }
    }
}

/// The workflow uploads this tree recursively. Use a visible, unique directory
/// per cluster so that parallel tests and subsequent clusters cannot overwrite it.
fn save_logs(src: &std::path::Path, root: &std::path::Path) -> std::io::Result<Option<PathBuf>> {
    let mut destination = None;
    for entry in std::fs::read_dir(src)? {
        let entry = entry?;
        if !entry.file_type()?.is_file() || entry.path().extension().is_none_or(|e| e != "log") {
            continue;
        }
        if destination.is_none() {
            std::fs::create_dir_all(root)?;
            destination = Some(
                tempfile::Builder::new()
                    .prefix("cluster-")
                    .tempdir_in(root)?
                    .keep(),
            );
        }
        if let Some(dir) = &destination {
            std::fs::copy(entry.path(), dir.join(entry.file_name()))?;
        }
    }
    Ok(destination)
}

impl Drop for TestCluster {
    fn drop(&mut self) {
        // Reap first so the archived logs include the final lines.
        for node in self.nodes.values_mut() {
            if let Some(mut process) = node.process.take() {
                let _ = process.kill();
                let _ = process.wait();
            }
        }

        let source = self.base_dir.path();
        match save_logs(source, std::path::Path::new("/tmp/prkdb_test_logs")) {
            Ok(Some(path)) => println!(
                "Cluster {} logs saved to {}",
                source.display(),
                path.display()
            ),
            Ok(None) => {}
            Err(err) => eprintln!("Could not archive logs from {}: {err}", source.display()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cluster_archives_preserve_every_node_without_overwriting_other_runs() {
        let root = TempDir::new().unwrap();
        let source = TempDir::new().unwrap();
        let src = source.path();
        assert!(save_logs(src, root.path()).unwrap().is_none());
        std::fs::write(src.join("node1.log"), "first").unwrap();
        std::fs::write(src.join("node5.log"), "fifth").unwrap();
        std::fs::write(src.join("chaos_rules.json"), "private").unwrap();
        let first = save_logs(src, root.path()).unwrap().unwrap();
        std::fs::write(src.join("node1.log"), "later").unwrap();
        let second = save_logs(src, root.path()).unwrap().unwrap();
        assert_ne!(first, second);
        assert_eq!(std::fs::read(first.join("node1.log")).unwrap(), b"first");
        assert_eq!(std::fs::read(first.join("node5.log")).unwrap(), b"fifth");
        assert_eq!(std::fs::read(second.join("node1.log")).unwrap(), b"later");
        assert!(!first.join("chaos_rules.json").exists());
    }

    #[tokio::test]
    async fn restart_keeps_the_previous_node_log() {
        use std::io::Write;
        let mut cluster = TestCluster::new(5).await.unwrap();
        let node = cluster.nodes.get_mut(&5).unwrap();
        node.new_log().unwrap().write_all(b"before").unwrap();
        let previous = node.log_file.clone();
        node.new_log().unwrap().write_all(b"after").unwrap();
        assert_eq!(std::fs::read(previous).unwrap(), b"before");
        assert_eq!(cluster.read_node_log(5).unwrap(), "after");
    }

    #[tokio::test]
    async fn test_cluster_creation() {
        let cluster = TestCluster::new(3).await.unwrap();
        assert_eq!(cluster.node_count(), 3);
        assert!(cluster.get_node(1).is_some());
        assert!(cluster.get_node(4).is_none());
    }

    #[tokio::test]
    async fn test_cluster_lifecycle() {
        let cluster = TestCluster::new(3).await.unwrap();

        // Initially no nodes running
        assert!(!cluster.is_node_running(1));

        // Note: We can't actually start nodes in a unit test without the binary
        // These would be integration tests
    }
}
