use serde_json::Value;
use std::process::Command;

#[test]
fn separate_processes_account_for_every_phase() {
    for names in [0, 1, 2, 64] {
        let output = Command::new(env!("CARGO_BIN_EXE_catalog_probe"))
            .arg(names.to_string())
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let mut phases = vec!["start", "storage", "catalog"];
        if names > 0 {
            phases.extend(["first", "typed_hit"]);
        }
        if names > 1 {
            phases.push("second");
        }
        phases.extend([
            "grown",
            "drop_catalog",
            "reopened",
            "reopened_lookup",
            "verified",
            "drop_storage",
        ]);
        let rows = String::from_utf8(output.stdout).unwrap();
        assert_eq!(rows.lines().count(), phases.len());
        let mut live = 0;
        let mut peak = 0;
        for (line, phase) in rows.lines().zip(phases) {
            let row: Value = serde_json::from_str(line).unwrap();
            assert_eq!(row["names"], names);
            assert_eq!(row["phase"], phase);
            let allocated = row["allocated"].as_i64().unwrap();
            let freed = row["freed"].as_i64().unwrap();
            live += allocated - freed;
            assert_eq!(row["live_delta"], live);
            let next = row["lifetime_peak_delta"].as_i64().unwrap();
            assert!(next >= peak && next >= live);
            peak = next;
            match phase {
                "catalog" | "first" | "second" => assert!(allocated > 0),
                "drop_catalog" | "drop_storage" => assert!(freed > 0),
                _ => {}
            }
        }
    }
}

#[test]
fn empty_catalogs_are_live_together_before_drop() {
    let output = Command::new(env!("CARGO_BIN_EXE_catalog_probe"))
        .args(["0", "64"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let rows: Vec<Value> = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(rows.len(), 5);
    for (row, phase) in rows.iter().zip([
        "start",
        "storage",
        "catalog",
        "drop_catalog",
        "drop_storage",
    ]) {
        assert_eq!(row["catalogs"], 64);
        assert_eq!(row["phase"], phase);
    }
    let live = |i: usize| rows[i]["live_delta"].as_i64().unwrap();
    assert!(live(2) > live(1));
    assert!(rows[2]["lifetime_peak_delta"].as_i64().unwrap() >= live(2));
    assert!(live(3) < live(2) && live(4) < live(3));
}
