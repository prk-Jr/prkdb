//! Never open the committed trees in place. Recovery may write to them.
use anyhow::Result;
use prkdb::{storage::WalStorageAdapter, PrkDb};
use prkdb_core::wal::WalConfig;
use prkdb_verify::golden::{
    check_builder_expectations, check_data_expectations, stream_expectations, write_golden_v2,
};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    sync::Arc,
};

fn fixture() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/format-v2")
}

fn expected(file: &str) -> Result<Value> {
    Ok(serde_json::from_slice(&fs::read(fixture().join(file))?)?)
}

fn files(root: &Path) -> Result<BTreeMap<PathBuf, Vec<u8>>> {
    let mut result = BTreeMap::new();
    let mut stack = vec![root.to_owned()];
    while let Some(dir) = stack.pop() {
        for entry in fs::read_dir(dir)? {
            let path = entry?.path();
            if path.is_dir() {
                stack.push(path);
            } else {
                result.insert(path.strip_prefix(root)?.to_owned(), fs::read(path)?);
            }
        }
    }
    Ok(result)
}

fn copy_tree(name: &str) -> Result<tempfile::TempDir> {
    let tmp = tempfile::tempdir()?;
    for (path, bytes) in files(&fixture().join(name))? {
        let dest = tmp.path().join(name).join(path);
        fs::create_dir_all(dest.parent().unwrap())?;
        fs::write(dest, bytes)?;
    }
    Ok(tmp)
}

#[tokio::test(flavor = "multi_thread")]
async fn golden_v2_directory_reads_back() -> Result<()> {
    let tmp = copy_tree("data")?;
    let db = WalStorageAdapter::open_async(WalConfig {
        log_dir: tmp.path().join("data"),
        ..WalConfig::test_config()
    })
    .await?;
    let expected = expected("expected.json")?;
    let recovery = db.last_recovery();
    assert!(recovery.checkpoint_lsn.is_some(), "{recovery:?}");
    assert_eq!(recovery.frames_replayed, 5);
    check_data_expectations(Arc::new(db), &expected).await?;

    // A checkpoint bypasses decoding older batches, including OutboxRemove.
    // Replay a separate copy from the beginning against the same expectations.
    let replay = copy_tree("data")?;
    let log_dir = replay.path().join("data");
    fs::remove_dir_all(prkdb::storage::checkpoint::checkpoint_dir(&log_dir))?;
    let db = WalStorageAdapter::open_async(WalConfig {
        log_dir,
        ..WalConfig::test_config()
    })
    .await?;
    let recovery = db.last_recovery();
    assert_eq!(recovery.checkpoint_lsn, None);
    assert_eq!(recovery.frames_replayed, recovery.frames_scanned);
    assert!(recovery.frames_replayed > 5);
    check_data_expectations(Arc::new(db), &expected).await
}

#[tokio::test(flavor = "multi_thread")]
async fn golden_v2_builder_directory_reads_back() -> Result<()> {
    let tmp = copy_tree("builder")?;
    let db = PrkDb::builder()
        .with_data_dir(tmp.path().join("builder"))
        .build()?;
    check_builder_expectations(&db, &expected("expected-builder.json")?).await
}

#[tokio::test(flavor = "multi_thread")]
async fn golden_v2_stream_directory_reads_back() -> Result<()> {
    let tmp = copy_tree("stream")?;
    assert_eq!(
        stream_expectations(&tmp.path().join("stream")).await?,
        expected("expected-stream.json")?
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn regenerating_golden_v2_is_byte_identical() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    write_golden_v2(tmp.path()).await?;
    let actual = files(tmp.path())?;
    let mut committed = files(&fixture())?;
    // The README is handwritten. Every generated file, including locks and JSON, is frozen.
    committed
        .remove(Path::new("README.md"))
        .expect("fixture documentation");
    assert_eq!(
        actual.keys().collect::<Vec<_>>(),
        committed.keys().collect::<Vec<_>>()
    );
    for (path, want) in committed {
        let got = &actual[&path];
        if got != &want {
            let offset = got
                .iter()
                .zip(&want)
                .position(|(a, b)| a != b)
                .unwrap_or(got.len().min(want.len()));
            panic!(
                "format 2 output changed at {} byte {offset} ({} bytes, expected {})",
                path.display(),
                got.len(),
                want.len()
            );
        }
    }
    Ok(())
}
