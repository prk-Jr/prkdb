//! Backups must survive loss of both the page cache and the source.
#[path = "../../prkdb-verify/src/faultfs.rs"]
mod faultfs;
use faultfs::{FaultFs, Tear};
use prkdb::storage::{config::StorageConfig, recovery::RecoveryManager, WalStorageAdapter};
use prkdb_core::{
    vfs::{LockGuard, OpenMode, Vfs, VfsFile},
    wal::{SyncMode, WalConfig},
};
use prkdb_types::{error::StorageError, storage::StorageAdapter};
use rand::SeedableRng;
use std::{
    io,
    path::{Path, PathBuf},
    sync::Arc,
};

fn open(fs: Arc<FaultFs>, dir: &Path) -> WalStorageAdapter {
    let cfg = StorageConfig {
        wal: WalConfig {
            log_dir: dir.into(),
            sync_mode: SyncMode::Durable,
            ..WalConfig::test_config()
        },
        ..StorageConfig::new(dir.into())
    };
    WalStorageAdapter::open_with_vfs(cfg, fs).unwrap()
}

#[tokio::test]
async fn a_completed_backup_survives_power_loss_after_source_removal() {
    let tmp = tempfile::tempdir().unwrap();
    let src = tmp.path().join("source");
    let dest = tmp.path().join("cold/nested/backup");
    let fs = Arc::new(FaultFs::new());
    let db = open(fs.clone(), &src);
    db.put(b"first", &vec![7; 150000]).await.unwrap();
    db.save_checkpoint_async().await.unwrap();
    db.put(b"tail", b"after checkpoint").await.unwrap();
    drop(db);
    RecoveryManager::new(fs.clone(), src.clone())
        .create_backup(dest.clone())
        .await
        .unwrap();
    let snapshots = src.join("checkpoints");
    let copied = dest.join("checkpoints");
    assert!(!fs.read_dir(&snapshots).unwrap().is_empty());
    for path in fs.read_dir(&snapshots).unwrap() {
        fs.remove(&path).unwrap();
    }
    fs.sync_dir(&snapshots).unwrap();
    for path in fs.read_dir(&src).unwrap() {
        fs.remove(&path).unwrap();
    }
    fs.sync_dir(&src).unwrap();
    fs.power_loss(&mut rand_chacha::ChaCha8Rng::seed_from_u64(42), Tear::None);
    assert!(fs.exists(&dest.join("FORMAT")).unwrap());
    assert!(!fs.read_dir(&copied).unwrap().is_empty());
    let restored = open(fs, &dest);
    assert!(restored.last_recovery().checkpoint_lsn.is_some());
    assert_eq!(restored.last_recovery().checkpoint_entries, 1);
    assert_eq!(restored.last_recovery().frames_replayed, 1);
    assert_eq!(restored.get(b"first").await.unwrap(), Some(vec![7; 150000]));
    assert_eq!(
        restored.get(b"tail").await.unwrap(),
        Some(b"after checkpoint".to_vec())
    );
}

struct FailSync(Arc<dyn Vfs>, PathBuf);
impl Vfs for FailSync {
    fn directory_identity(&self, path: &Path) -> io::Result<PathBuf> {
        self.0.directory_identity(path)
    }
    fn open(&self, p: &Path, m: OpenMode) -> io::Result<Arc<dyn VfsFile>> {
        self.0.open(p, m)
    }
    fn create(&self, p: &Path) -> io::Result<Arc<dyn VfsFile>> {
        self.0.create(p)
    }
    fn rename(&self, a: &Path, b: &Path) -> io::Result<()> {
        self.0.rename(a, b)
    }
    fn remove(&self, p: &Path) -> io::Result<()> {
        self.0.remove(p)
    }
    fn create_dir_all(&self, p: &Path) -> io::Result<()> {
        self.0.create_dir_all(p)
    }
    fn read_dir(&self, p: &Path) -> io::Result<Vec<PathBuf>> {
        self.0.read_dir(p)
    }
    fn exists(&self, p: &Path) -> io::Result<bool> {
        self.0.exists(p)
    }
    fn sync_dir(&self, p: &Path) -> io::Result<()> {
        if p == self.1 {
            return Err(io::Error::other("injected backup barrier failure"));
        }
        self.0.sync_dir(p)
    }
    fn lock_exclusive(&self, p: &Path) -> io::Result<Box<dyn LockGuard>> {
        self.0.lock_exclusive(p)
    }
}

#[tokio::test]
async fn a_backup_durability_failure_is_reported() {
    let tmp = tempfile::tempdir().unwrap();
    let src = tmp.path().join("source");
    let fs = Arc::new(FaultFs::new());
    drop(open(fs.clone(), &src));
    for (i, component) in ["archive", "archive/backup"].iter().enumerate() {
        let parent = tmp.path().join(i.to_string());
        let dest = parent.join("archive/backup");
        let broken = Arc::new(FailSync(fs.clone(), parent.join(component)));
        let err = RecoveryManager::new(broken, src.clone())
            .create_backup(dest)
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("injected backup barrier failure"),
            "{err}"
        );
    }
}

#[tokio::test]
async fn backup_refuses_live_writer_and_nonempty_destination() {
    let tmp = tempfile::tempdir().unwrap();
    let src = tmp.path().join("source");
    let dest = tmp.path().join("backup");
    let fs = Arc::new(FaultFs::new());
    let db = open(fs.clone(), &src);
    let manager = RecoveryManager::new(fs.clone(), src);
    db.put(b"k", b"live").await.unwrap();
    assert!(matches!(
        manager.create_backup(dest.clone()).await,
        Err(StorageError::Locked(_))
    ));
    assert!(!fs.exists(&dest).unwrap());
    db.compact().await.unwrap();
    drop(db);
    manager.create_backup(dest.clone()).await.unwrap();
    assert!(manager.create_backup(dest).await.is_err());
}

#[cfg(unix)]
#[tokio::test]
async fn backup_cannot_be_nested_under_a_source_alias() {
    use prkdb_core::vfs::StdVfs;
    let temp = tempfile::tempdir().unwrap();
    let src = temp.path().join("db");
    let alias = temp.path().join("alias");
    let cfg = StorageConfig::new(src.clone());
    drop(WalStorageAdapter::open_with_vfs(cfg, Arc::new(StdVfs)).unwrap());
    std::os::unix::fs::symlink(&src, &alias).unwrap();
    let manager = RecoveryManager::new(Arc::new(StdVfs), src.clone());
    assert!(manager.create_backup(alias.join("backup")).await.is_err());
    assert!(!src.join("backup").exists());
}

#[tokio::test]
async fn backup_refuses_a_compaction_between_sync_and_publication() {
    use prkdb::storage::compaction::CompactionStep;
    let tmp = tempfile::tempdir().unwrap();
    let src = tmp.path().join("source");
    let dest = tmp.path().join("backup");
    let fs = Arc::new(FaultFs::new());
    let mut cfg = StorageConfig::new(src.clone());
    cfg.wal = WalConfig {
        log_dir: src.clone(),
        segment_bytes: 4096,
        ..WalConfig::test_config()
    };
    let db = WalStorageAdapter::open_with_vfs(cfg, fs.clone()).unwrap();
    for n in 0..20u8 {
        db.put(b"key", &[n; 1024]).await.unwrap();
    }
    let manager = RecoveryManager::new(fs.clone(), src);
    let (send, recv) = tokio::sync::oneshot::channel();
    let mut send = Some(send);
    let (release, wait) = std::sync::mpsc::channel();
    let task = tokio::spawn(async move {
        db.compact_with_hook(move |step| {
            if matches!(step, CompactionStep::LogSynced) {
                if let Some(tx) = send.take() {
                    tx.send(()).unwrap();
                    wait.recv().unwrap();
                }
            }
            Ok(())
        })
        .await
    });
    recv.await.expect("compaction must reach the sync boundary");
    let result = manager.create_backup(dest.clone()).await;
    release.send(()).unwrap();
    task.await.unwrap().unwrap();
    assert!(matches!(result, Err(StorageError::Locked(_))));
    assert!(!fs.exists(&dest).unwrap());
}

#[tokio::test]
async fn backup_requires_segments_even_with_a_valid_format() {
    let tmp = tempfile::tempdir().unwrap();
    let src = tmp.path().join("source");
    let dest = tmp.path().join("backup");
    let fs = Arc::new(FaultFs::new());
    drop(open(fs.clone(), &src));
    for file in fs.read_dir(&src).unwrap() {
        if file
            .file_name()
            .and_then(|n| n.to_str())
            .and_then(prkdb_core::wal::segment::parse_segment_file_name)
            .is_some()
        {
            fs.remove(&file).unwrap();
        }
    }
    let err = RecoveryManager::new(fs.clone(), src)
        .create_backup(dest.clone())
        .await
        .unwrap_err();
    assert!(
        matches!(err, StorageError::Validation(ref msg) if msg.contains("formatted single WAL")),
        "{err}"
    );
    assert!(!fs.exists(&dest).unwrap());
}

#[cfg(unix)]
#[tokio::test]
async fn backup_syncs_the_real_parent_behind_an_alias() {
    use prkdb_core::vfs::StdVfs;
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let src = root.join("source");
    drop(
        WalStorageAdapter::open_with_vfs(StorageConfig::new(src.clone()), Arc::new(StdVfs))
            .unwrap(),
    );
    let archive = root.join("archive");
    let target = archive.join("target");
    std::fs::create_dir_all(&target).unwrap();
    let alias = root.join("alias");
    std::os::unix::fs::symlink(&target, &alias).unwrap();
    // Only the resolved path visits archive. A sync through alias misses it.
    let broken = Arc::new(FailSync(Arc::new(StdVfs), archive));
    let err = RecoveryManager::new(broken, src)
        .create_backup(alias.join("backup"))
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("injected backup barrier failure"),
        "{err}"
    );
    assert!(!target.join("backup/FORMAT").exists());
}
