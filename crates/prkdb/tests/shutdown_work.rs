//! What a shutdown may do, counted in file system operations rather than time.
//! `shutdown_barriers.rs` shows which syncs a close has to wait for; these tests show it
//! waits for nothing else, however long the log is and wherever it stops a compaction.

use prkdb::storage::compaction::CompactionStep;
use prkdb::storage::config::StorageConfig;
use prkdb::storage::{CompactionConfig, WalStorageAdapter};
use prkdb_core::vfs::{LockGuard, OpenMode, StdVfs, Vfs, VfsFile};
use prkdb_core::wal::{SyncMode, WalConfig};
use prkdb_types::storage::StorageAdapter;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

/// StdVfs that lists every operation that changes or syncs something, as `verb file`.
#[derive(Clone, Default)]
struct Recorder(Arc<Mutex<Vec<String>>>);

impl Recorder {
    fn note(&self, verb: &str, path: &Path) {
        // Creating the directory syncs its ancestors up to the root, which has no name.
        let name = path.file_name().map_or("/", |n| n.to_str().unwrap());
        self.0.lock().unwrap().push(format!("{verb} {name}"));
    }
    fn take(&self) -> Vec<String> {
        std::mem::take(&mut *self.0.lock().unwrap())
    }
}

struct RecordedFile(Arc<dyn VfsFile>, Recorder, PathBuf);

impl VfsFile for RecordedFile {
    fn write_at(&self, offset: u64, buf: &[u8]) -> io::Result<()> {
        self.1.note("write", &self.2);
        self.0.write_at(offset, buf)
    }
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<usize> {
        self.0.read_at(offset, buf)
    }
    fn set_len(&self, len: u64) -> io::Result<()> {
        self.1.note("truncate", &self.2);
        self.0.set_len(len)
    }
    fn len(&self) -> io::Result<u64> {
        self.0.len()
    }
    fn sync_data(&self) -> io::Result<()> {
        self.1.note("sync", &self.2);
        self.0.sync_data()
    }
}

impl Vfs for Recorder {
    fn directory_identity(&self, p: &Path) -> io::Result<PathBuf> {
        StdVfs.directory_identity(p)
    }
    fn open(&self, p: &Path, m: OpenMode) -> io::Result<Arc<dyn VfsFile>> {
        let file = StdVfs.open(p, m)?;
        Ok(Arc::new(RecordedFile(file, self.clone(), p.into())))
    }
    fn create(&self, p: &Path) -> io::Result<Arc<dyn VfsFile>> {
        self.note("create", p);
        let file = StdVfs.create(p)?;
        Ok(Arc::new(RecordedFile(file, self.clone(), p.into())))
    }
    fn rename(&self, a: &Path, b: &Path) -> io::Result<()> {
        self.note("rename", b);
        StdVfs.rename(a, b)
    }
    fn remove(&self, p: &Path) -> io::Result<()> {
        self.note("remove", p);
        StdVfs.remove(p)
    }
    fn create_dir_all(&self, p: &Path) -> io::Result<()> {
        StdVfs.create_dir_all(p)
    }
    fn read_dir(&self, p: &Path) -> io::Result<Vec<PathBuf>> {
        StdVfs.read_dir(p)
    }
    fn exists(&self, p: &Path) -> io::Result<bool> {
        StdVfs.exists(p)
    }
    fn sync_dir(&self, p: &Path) -> io::Result<()> {
        self.note("syncdir", p);
        StdVfs.sync_dir(p)
    }
    fn lock_exclusive(&self, p: &Path) -> io::Result<Box<dyn LockGuard>> {
        StdVfs.lock_exclusive(p)
    }
}

fn config(dir: &Path, mode: SyncMode) -> StorageConfig {
    StorageConfig {
        wal: WalConfig {
            log_dir: dir.to_path_buf(),
            segment_bytes: 4 * 1024,
            sync_mode: mode,
            // No periodic sync, so every recorded one belongs to the operation under test.
            sync_interval_ms: 3_600_000,
            ..WalConfig::test_config()
        },
        compaction: CompactionConfig {
            tombstone_retention_lsns: 0,
            ..CompactionConfig::default()
        },
        ..StorageConfig::default()
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_close_does_the_same_required_operations_however_long_the_log_is() {
    for (mode, puts) in [
        (SyncMode::Fast, 1u32),
        (SyncMode::Fast, 400),
        (SyncMode::Durable, 100),
    ] {
        let parent = tempfile::tempdir().unwrap();
        let dir = parent.path().join("log");
        let fs = Recorder::default();
        let db = WalStorageAdapter::open_with_vfs(config(&dir, mode), Arc::new(fs.clone()));
        let db = db.unwrap();
        for i in 0..puts {
            db.put(&i.to_le_bytes(), &[7; 100]).await.unwrap();
        }
        fs.take();
        drop(db);
        let mut done = fs.take();
        if mode == SyncMode::Durable {
            // Every acknowledged write is already synced and there is no marker to clear.
            assert_eq!(done, [""; 0]);
            continue;
        }
        let first = done.remove(0);
        assert!(
            first.starts_with("sync ") && first.ends_with(".wal"),
            "{first}"
        );
        assert_eq!(
            done,
            [
                "create LOG_STATE.tmp",
                "write LOG_STATE.tmp",
                "sync LOG_STATE.tmp",
                "rename LOG_STATE",
                "syncdir log",
            ],
            "{puts} puts"
        );
    }
}

/// Stops a compaction at every step in turn. Before the log start moves, the only thing
/// left to do is to unlink scratch files. After it, the release in progress is finished:
/// the unlinks and the directory sync that lets its record go.
#[tokio::test(flavor = "multi_thread")]
async fn a_stopped_compaction_starts_no_new_sync() {
    let mut steps = Vec::new();
    for stop_at in 0.. {
        let parent = tempfile::tempdir().unwrap();
        let dir = parent.path().join("log");
        let fs = Recorder::default();
        let cfg = config(&dir, SyncMode::Fast);
        let db = WalStorageAdapter::open_with_vfs(cfg, Arc::new(fs.clone())).unwrap();
        // Dead segments at the front, including a dropped delete, then segments that keep
        // a record and need a rewrite.
        db.put(b"gone", b"x").await.unwrap();
        db.delete(b"gone").await.unwrap();
        for i in 0..60u32 {
            if i == 30 {
                // Deletes in both halves, so that both raise the floor.
                db.put(b"live", b"kept").await.unwrap();
                db.put(b"gone", b"y").await.unwrap();
                db.delete(b"gone").await.unwrap();
            }
            db.put(b"k", &[i as u8; 350]).await.unwrap();
        }
        db.save_checkpoint_async().await.unwrap();
        // Not synced, so the run has to sync the log before it drops what this supersedes.
        db.put(b"k", b"last").await.unwrap();

        let stop = Arc::new(AtomicBool::new(false));
        let stopped_at = Arc::new(Mutex::new(None));
        let (flag, at, log) = (stop.clone(), stopped_at.clone(), fs.clone());
        let mut n = 0;
        let report = db
            .compact_with_hook_until(
                move |step| {
                    if n == stop_at {
                        log.take();
                        *at.lock().unwrap() = Some(step);
                        flag.store(true, Ordering::Release);
                    }
                    n += 1;
                    Ok(())
                },
                stop,
            )
            .await
            .unwrap();
        let after = fs.take();
        let Some(step) = stopped_at.lock().unwrap().take() else {
            break;
        };
        let syncs: Vec<_> = after
            .iter()
            .filter(|op| !op.starts_with("remove "))
            .collect();
        match step {
            CompactionStep::LogStartRaised { .. } => {
                assert_eq!(syncs, ["syncdir log"], "{step:?}: {after:?}");
                assert!(report.segments_removed > 0);
            }
            _ => assert!(syncs.is_empty(), "stopped at {step:?}, then: {after:?}"),
        }
        let left = std::fs::read_dir(&dir).unwrap();
        for entry in left {
            let name = entry.unwrap().file_name().into_string().unwrap();
            assert!(!name.ends_with(".compact"), "{step:?} left {name}");
        }
        drop(db);
        let db = WalStorageAdapter::new_with_config(config(&dir, SyncMode::Fast)).unwrap();
        assert_eq!(db.get(b"k").await.unwrap().as_deref(), Some(&b"last"[..]));
        assert_eq!(
            db.get(b"live").await.unwrap().as_deref(),
            Some(&b"kept"[..])
        );
        assert_eq!(db.get(b"gone").await.unwrap(), None);
        let name = format!("{step:?}");
        steps.push(name.split_whitespace().next().unwrap().to_string());
    }
    // Both halves of the run were stopped at each of their steps.
    let count = |name: &str| steps.iter().filter(|s| *s == name).count();
    for (name, at_least) in [
        ("LogSynced", 2),
        ("FloorRaised", 2),
        ("CheckpointsDeleted", 1),
        ("ReleaseRecorded", 1),
        ("LogStartRaised", 1),
        ("SegmentsRemoved", 1),
        ("CompactFileWritten", 2),
        ("SegmentReplaced", 2),
        ("SegmentsDone", 1),
        ("CheckpointWritten", 1),
    ] {
        assert!(count(name) >= at_least, "{name}: {steps:?}");
    }
}
