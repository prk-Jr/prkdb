//! Exercise the CLI against a real local catalog in a fresh process per command.
use prkdb::PrkDb;
use prkdb_storage_sled::SledAdapter;
use serde_json::Value;
use std::{path::Path, process::Command};

fn run(root: &Path, format: &str, args: &[&str]) -> String {
    let output = Command::new(env!("CARGO_BIN_EXE_prkdb-cli"))
        .arg("--database")
        .arg(root)
        .args(["--format", format])
        .args(args)
        .env_remove("RUST_LOG")
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    String::from_utf8(output.stdout).unwrap()
}

fn json(root: &Path, args: &[&str]) -> Value {
    let text = run(root, "json", args);
    // Some commands print a status line before their JSON document.
    let start = text
        .find('{')
        .unwrap_or_else(|| panic!("{args:?} gave {text:?}"));
    serde_json::from_str(&text[start..]).unwrap_or_else(|e| panic!("{args:?} gave {text:?}: {e}"))
}

#[tokio::test]
async fn catalog_commands_agree_on_records_keys_and_totals() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let (orders, other) = {
        let db = PrkDb::builder()
            .with_storage(SledAdapter::open(root).unwrap())
            .build()
            .unwrap();
        for (name, id) in [("orders", "alpha"), ("orders", "beta"), ("other", "gamma")] {
            let value = serde_json::to_vec(&serde_json::json!({"id":id,"kind":name})).unwrap();
            db.put_collection_record(name, id, &value).await.unwrap();
        }
        (
            db.get_collection_stats("orders").await.unwrap(),
            db.get_collection_stats("other").await.unwrap(),
        )
    };
    assert_eq!((orders.0, other.0), (2, 1));
    let desc = json(root, &["collection", "describe", "orders"]);
    assert_eq!(desc["items"], 2);
    assert_eq!(desc["size_bytes"], orders.1);
    assert_eq!(json(root, &["collection", "count", "orders"])["count"], 2);
    let sample = json(root, &["collection", "sample", "orders", "--limit", "1"]);
    let items = sample["samples"].as_array().unwrap();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0]["kind"], "orders");
    let text = run(root, "table", &["collection", "data", "orders"]);
    for id in ["alpha", "beta"] {
        assert!(text.contains(&format!("Key: {id}")), "{text}");
        assert!(text.contains(&format!("orders:{id}")), "{text}");
    }
    assert!(!text.contains("gamma"));
    for action in ["count", "describe", "sample"] {
        let missing = run(root, "table", &["collection", action, "absent"]);
        assert!(missing.contains("'absent' not found"), "{missing}");
    }
    let info = json(root, &["database", "info"]);
    assert_eq!(info["total_items"], 3);
    assert_eq!(info["collections"], 2);
    let metrics = json(root, &["metrics", "show"]);
    assert_eq!(metrics["events_produced"], 3);
    assert_eq!(metrics["bytes_produced"], orders.1 + other.1);
    assert_eq!(metrics["collections"], 2);
}

#[test]
fn catalog_commands_reject_nonstring_ids_before_connecting() {
    let output = Command::new(env!("CARGO_BIN_EXE_prkdb-cli"))
        .args(["collection", "put", "orders", r#"{"id":42}"#])
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("must have an 'id' field (string)"),
        "{output:?}"
    );
}
