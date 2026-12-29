//! A compaction that releases dead segments and rewrites others, interrupted before every
//! file system operation it makes (STO-34). Whatever is interrupted, by a power cut or by
//! the death of the process, the next open has every acknowledged write that was durable,
//! no dropped delete or outbox removal undone, and nothing left over.

use prkdb::storage::config::StorageConfig;
use prkdb::storage::{CompactionConfig, WalStorageAdapter};
use prkdb_core::vfs::{LockGuard, OpenMode, Vfs, VfsFile};
use prkdb_core::wal::{SyncMode, WalConfig};
use prkdb_types::error::StorageError;
use prkdb_types::storage::StorageAdapter;
use prkdb_verify::faultfs::{FaultFs, Tear};
use rand::SeedableRng;
use rand_chacha::ChaCha8Rng;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

const DIR: &str = "/db/wal";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fault {
    PowerLoss(Tear),
    /// The process dies: nothing more reaches the file system, and the page cache stays.
    Kill,
    /// The same, then the power goes once the next open has finished.
    KillThenPowerLoss,
    /// One operation fails and the process carries on.
    Once,
}

const FAULTS: [Fault; 7] = [
    Fault::PowerLoss(Tear::None),
    Fault::PowerLoss(Tear::Prefix),
    Fault::PowerLoss(Tear::ZeroTail),
    Fault::PowerLoss(Tear::Garbage),
    Fault::Kill,
    Fault::KillThenPowerLoss,
    Fault::Once,
];

/// Counts every change to the file system once armed, and fails at the nth and after
/// (only the nth for [`Fault::Once`]).
#[derive(Clone)]
struct Interrupted {
    fs: FaultFs,
    armed: Arc<AtomicBool>,
    ops: Arc<AtomicUsize>,
    at: usize,
    fault: Fault,
}

impl Interrupted {
    fn op(&self) -> io::Result<()> {
        if !self.armed.load(Ordering::SeqCst) {
            return Ok(());
        }
        let op = self.ops.fetch_add(1, Ordering::SeqCst);
        if op == self.at {
            if let Fault::PowerLoss(tear) = self.fault {
                self.fs
                    .power_loss(&mut ChaCha8Rng::seed_from_u64(op as u64), tear);
            }
        }
        if op == self.at || (op > self.at && self.fault != Fault::Once) {
            return Err(io::Error::other("interrupted"));
        }
        Ok(())
    }
}

struct File(Arc<dyn VfsFile>, Interrupted);

impl VfsFile for File {
    fn write_at(&self, offset: u64, buf: &[u8]) -> io::Result<()> {
        self.1.op()?;
        self.0.write_at(offset, buf)
    }
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<usize> {
        self.0.read_at(offset, buf)
    }
    fn set_len(&self, len: u64) -> io::Result<()> {
        self.1.op()?;
        self.0.set_len(len)
    }
    fn len(&self) -> io::Result<u64> {
        self.0.len()
    }
    fn sync_data(&self) -> io::Result<()> {
        self.1.op()?;
        self.0.sync_data()
    }
}

impl Vfs for Interrupted {
    fn open(&self, p: &Path, m: OpenMode) -> io::Result<Arc<dyn VfsFile>> {
        Ok(Arc::new(File(self.fs.open(p, m)?, self.clone())))
    }
    fn create(&self, p: &Path) -> io::Result<Arc<dyn VfsFile>> {
        self.op()?;
        Ok(Arc::new(File(self.fs.create(p)?, self.clone())))
    }
    fn rename(&self, a: &Path, b: &Path) -> io::Result<()> {
        self.op()?;
        self.fs.rename(a, b)
    }
    fn remove(&self, p: &Path) -> io::Result<()> {
        self.op()?;
        self.fs.remove(p)
    }
    fn create_dir_all(&self, p: &Path) -> io::Result<()> {
        self.op()?;
        self.fs.create_dir_all(p)
    }
    fn read_dir(&self, p: &Path) -> io::Result<Vec<PathBuf>> {
        self.fs.read_dir(p)
    }
    fn exists(&self, p: &Path) -> io::Result<bool> {
        self.fs.exists(p)
    }
    fn sync_dir(&self, d: &Path) -> io::Result<()> {
        self.op()?;
        self.fs.sync_dir(d)
    }
    fn lock_exclusive(&self, p: &Path) -> io::Result<Box<dyn LockGuard>> {
        self.fs.lock_exclusive(p)
    }
}

fn open(vfs: Arc<dyn Vfs>, mode: SyncMode) -> Result<WalStorageAdapter, StorageError> {
    let config = StorageConfig {
        wal: WalConfig {
            log_dir: DIR.into(),
            sync_mode: mode,
            sync_interval_ms: 3_600_000, // Fast syncs only when asked
            segment_bytes: 2048,
            ..WalConfig::test_config()
        },
        compaction: CompactionConfig {
            tombstone_retention_lsns: 0,
            ..CompactionConfig::default()
        },
        ..StorageConfig::new(DIR.into())
    };
    WalStorageAdapter::open_with_vfs(config, vfs)
}

/// The keys and the outbox.
#[derive(Debug, Clone, PartialEq)]
struct State {
    keys: Vec<Option<Vec<u8>>>,
    outbox: Vec<(String, Vec<u8>)>,
}

const KEYS: [&str; 7] = ["a", "b", "c", "deleted", "live", "late-1", "late-2"];

async fn state(db: &WalStorageAdapter) -> State {
    let mut keys = Vec::new();
    for key in KEYS {
        keys.push(db.get(key.as_bytes()).await.unwrap());
    }
    let mut outbox = db.outbox_list().await.unwrap();
    outbox.sort();
    State { keys, outbox }
}

/// Dead segments holding overwritten keys, a deleted key and its delete, and a removed
/// outbox entry; then segments with live records and entries among dead ones; then writes
/// that a Fast log has not synced and that supersede synced ones. A checkpoint covers all
/// but the last writes. Returns the state at the
/// last sync and after each write since: a crash may leave any of them, and nothing else.
async fn fill(db: &WalStorageAdapter, mode: SyncMode) -> Vec<State> {
    db.put(b"deleted", &[1; 100]).await.unwrap();
    db.outbox_save("gone", b"entry").await.unwrap();
    for round in 0..24u8 {
        for key in ["a", "b", "c"] {
            db.put(key.as_bytes(), &[round; 100]).await.unwrap();
        }
        if round == 6 {
            db.delete(b"deleted").await.unwrap();
            db.outbox_remove("gone").await.unwrap();
        }
    }
    db.put(b"live", &[7; 100]).await.unwrap();
    db.outbox_save("kept", b"entry").await.unwrap();
    for round in 100..112u8 {
        for key in ["a", "b", "c"] {
            db.put(key.as_bytes(), &[round; 100]).await.unwrap();
        }
    }
    // Its entries point into segments this compaction removes and rewrites.
    db.save_checkpoint_async().await.unwrap();
    db.flush().await.unwrap();
    let mut states = vec![state(db).await];
    for (key, value) in [
        ("a", 201u8),
        ("late-1", 202),
        ("b", 203),
        ("late-2", 204),
        ("c", 205),
    ] {
        db.put(key.as_bytes(), &[value; 700]).await.unwrap();
        states.push(state(db).await);
    }
    if mode == SyncMode::Durable {
        states.drain(..states.len() - 1);
    }
    states
}

fn leftovers(fs: &FaultFs) -> Vec<PathBuf> {
    let mut files = fs.read_dir(Path::new(DIR)).unwrap();
    files.retain(|p| p.to_str().unwrap().contains(".compact"));
    files
}

/// Runs one interrupted compaction; returns whether it was interrupted at all.
async fn interrupt(mode: SyncMode, at: usize, fault: Fault) -> bool {
    let what = format!("{mode:?}, operation {at}, {fault:?}");
    let fs = FaultFs::new();
    fs.mkdir_durable(Path::new("/db")).unwrap();
    let vfs = Interrupted {
        fs: fs.clone(),
        armed: Arc::new(AtomicBool::new(false)),
        ops: Arc::new(AtomicUsize::new(0)),
        at,
        fault,
    };
    let db = open(Arc::new(vfs.clone()), mode).unwrap();
    let states = fill(&db, mode).await;
    let end = db.max_offset();
    vfs.armed.store(true, Ordering::SeqCst);
    let report = db.compact().await;
    let interrupted = vfs.ops.load(Ordering::SeqCst) > at;
    if !interrupted {
        let report = report.unwrap();
        assert!(
            report.segments_removed > 2 && report.segments_rewritten > 1,
            "the workload must release and rewrite: {report:?}"
        );
    }
    if fault == Fault::Once {
        vfs.armed.store(false, Ordering::SeqCst);
        assert_eq!(&state(&db).await, states.last().unwrap(), "{what}, live");
        // A failed sync of the log stops the writer until the next open. After any other
        // failure the same process writes on and finishes the compaction.
        if db.put(b"live", &[7; 100]).await.is_ok() {
            db.compact().await.unwrap_or_else(|e| panic!("{what}: {e}"));
            assert_eq!(&state(&db).await, states.last().unwrap(), "{what}, retried");
            assert_eq!(leftovers(&fs), Vec::<PathBuf>::new(), "{what}, retried");
        }
    }
    drop(db);

    // A process that only died leaves everything it wrote.
    let allowed = match fault {
        Fault::PowerLoss(_) if interrupted => &states[..],
        _ => &states[states.len() - 1..],
    };
    let db = open(Arc::new(fs.clone()), mode).unwrap_or_else(|e| panic!("{what}: {e}"));
    let recovered = state(&db).await;
    assert!(
        allowed.contains(&recovered),
        "{what}: recovered {recovered:?}"
    );
    // Rewrites of a dead process wait for the next compaction; release records do not.
    assert!(
        !leftovers(&fs)
            .iter()
            .any(|p| p.to_str().unwrap().contains("released")),
        "{what}: {:?}",
        leftovers(&fs)
    );
    if fault == Fault::KillThenPowerLoss {
        fs.power_loss(&mut ChaCha8Rng::seed_from_u64(at as u64), Tear::Garbage);
        drop(db);
    } else {
        db.flush().await.unwrap();
        drop(db);
    }

    // The next compaction finishes the job, whatever was left.
    let db = open(Arc::new(fs.clone()), mode).unwrap_or_else(|e| panic!("{what}, again: {e}"));
    assert_eq!(state(&db).await, recovered, "{what}, again");
    db.compact().await.unwrap_or_else(|e| panic!("{what}: {e}"));
    assert_eq!(state(&db).await, recovered, "{what}, compacted");
    assert_eq!(leftovers(&fs), Vec::<PathBuf>::new(), "{what}");
    // The delete is dropped by now, so a consumer that may have missed it is refused.
    assert!(
        matches!(
            db.get_changes_since(1).await,
            Err(StorageError::CompactedCursor { .. })
        ),
        "{what}"
    );
    db.put(b"late-1", b"again").await.unwrap();
    assert!(db.max_offset() > end - 5, "{what}");
    let expected = state(&db).await;
    drop(db);
    let db = open(Arc::new(fs.clone()), mode).unwrap_or_else(|e| panic!("{what}, last: {e}"));
    assert_eq!(state(&db).await, expected, "{what}, last");
    interrupted
}

async fn every_operation(mode: SyncMode) {
    for fault in FAULTS {
        let mut at = 0;
        while interrupt(mode, at, fault).await {
            at += 1;
        }
        assert!(at > 20, "only {at} operations to interrupt");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_fast_compaction_interrupted_at_any_operation_is_recovered() {
    every_operation(SyncMode::Fast).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_durable_compaction_interrupted_at_any_operation_is_recovered() {
    every_operation(SyncMode::Durable).await;
}
