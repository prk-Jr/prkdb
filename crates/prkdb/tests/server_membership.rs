#[test]
fn server_rejects_a_node_outside_the_configured_cluster() {
    let dir = tempfile::tempdir().unwrap();
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_prkdb-server"))
        .current_dir(dir.path())
        .env("NODE_ID", "7")
        .env("NUM_PARTITIONS", "1")
        .env("CLUSTER_NODES", "1@127.0.0.1:0")
        .output()
        .unwrap();
    assert!(!output.status.success());
    let err = String::from_utf8_lossy(&output.stderr);
    assert!(
        err.contains("NODE_ID 7 is not present in CLUSTER_NODES"),
        "{err}"
    );
}
