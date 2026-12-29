//! What bounds a Fast shutdown from below. Closing a Fast log must sync the active
//! segment, sync the new `LOG_STATE`, and sync the directory after renaming it, in that
//! order, before the drop returns and the directory lock is released. The clean-close
//! marker names the final LSN, so none of the three can be issued before the last write.
//!
//! So a drop takes at least as long as the filesystem takes over those three calls. No
//! wall-clock limit on it can hold for a filesystem whose syncs are unbounded. These tests
//! show the dependency by holding each barrier, without measuring time.

use prkdb::storage::config::StorageConfig;
use prkdb::storage::WalStorageAdapter;
use prkdb_core::vfs::{LockGuard, OpenMode, StdVfs, Vfs, VfsFile};
use prkdb_core::wal::log_state::LOG_STATE_TMP_FILE;
use prkdb_core::wal::{SyncMode, WalConfig};
use prkdb_types::storage::StorageAdapter;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{mpsc, Arc, Mutex};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Barrier {
    Wal,
    State,
    Directory,
}

struct Hold {
    at: Barrier,
    entered: mpsc::Sender<()>,
    release: mpsc::Receiver<()>,
}

/// StdVfs that parks the next call of one barrier until told to continue.
#[derive(Clone, Default)]
struct GatedVfs(Arc<Mutex<Option<Hold>>>);

impl GatedVfs {
    fn pass(&self, barrier: Barrier) {
        let hold = {
            let mut armed = self.0.lock().unwrap();
            match &*armed {
                Some(hold) if hold.at == barrier => armed.take(),
                _ => None,
            }
        };
        if let Some(hold) = hold {
            hold.entered.send(()).unwrap();
            hold.release.recv().unwrap();
        }
    }
    fn wrap(&self, path: &Path, file: Arc<dyn VfsFile>) -> Arc<dyn VfsFile> {
        let barrier = if path.ends_with(LOG_STATE_TMP_FILE) {
            Barrier::State
        } else if path.extension().is_some_and(|e| e == "wal") {
            Barrier::Wal
        } else {
            return file;
        };
        Arc::new(GatedFile(file, self.clone(), barrier))
    }
}

struct GatedFile(Arc<dyn VfsFile>, GatedVfs, Barrier);

impl VfsFile for GatedFile {
    fn write_at(&self, offset: u64, buf: &[u8]) -> io::Result<()> {
        self.0.write_at(offset, buf)
    }
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<usize> {
        self.0.read_at(offset, buf)
    }
    fn set_len(&self, len: u64) -> io::Result<()> {
        self.0.set_len(len)
    }
    fn len(&self) -> io::Result<u64> {
        self.0.len()
    }
    fn sync_data(&self) -> io::Result<()> {
        self.1.pass(self.2);
        self.0.sync_data()
    }
}

impl Vfs for GatedVfs {
    fn directory_identity(&self, p: &Path) -> io::Result<PathBuf> {
        StdVfs.directory_identity(p)
    }
    fn open(&self, p: &Path, m: OpenMode) -> io::Result<Arc<dyn VfsFile>> {
        Ok(self.wrap(p, StdVfs.open(p, m)?))
    }
    fn create(&self, p: &Path) -> io::Result<Arc<dyn VfsFile>> {
        Ok(self.wrap(p, StdVfs.create(p)?))
    }
    fn rename(&self, a: &Path, b: &Path) -> io::Result<()> {
        StdVfs.rename(a, b)
    }
    fn remove(&self, p: &Path) -> io::Result<()> {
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
        self.pass(Barrier::Directory);
        StdVfs.sync_dir(p)
    }
    fn lock_exclusive(&self, p: &Path) -> io::Result<Box<dyn LockGuard>> {
        StdVfs.lock_exclusive(p)
    }
}

/// Holds one barrier of a drop. The drop has not returned and the directory is still
/// locked for as long as it is held; once released, the drop returns and an immediate
/// reopen finds the acknowledged write.
fn a_drop_waits_for(barrier: Barrier) {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let config = || StorageConfig {
        wal: WalConfig {
            log_dir: dir.path().to_path_buf(),
            sync_mode: SyncMode::Fast,
            // Leave the final sync to the close: no periodic one can meet the gate first.
            sync_interval_ms: 3_600_000,
            ..WalConfig::test_config()
        },
        ..StorageConfig::default()
    };
    let vfs = GatedVfs::default();
    let db = WalStorageAdapter::open_with_vfs(config(), Arc::new(vfs.clone())).unwrap();
    runtime.block_on(db.put(b"k", b"acknowledged")).unwrap();

    let (entered, at_barrier) = mpsc::channel();
    let (release, held) = mpsc::channel();
    *vfs.0.lock().unwrap() = Some(Hold {
        at: barrier,
        entered,
        release: held,
    });
    let (returned, drop_returned) = mpsc::channel();
    let dropping = std::thread::spawn(move || {
        drop(db);
        // A barrier the close skipped is still armed. Disarm it, so that the wait below
        // fails instead of hanging.
        vfs.0.lock().unwrap().take();
        returned.send(()).unwrap();
    });
    at_barrier
        .recv()
        .unwrap_or_else(|_| panic!("the close never reached {barrier:?}"));
    let early = drop_returned.try_recv();
    let locked = WalStorageAdapter::new_with_config(config()).err();
    // Let the close finish before asserting, so a failure cannot leave it parked.
    release.send(()).unwrap();
    dropping.join().unwrap();
    assert_eq!(early, Err(mpsc::TryRecvError::Empty), "{barrier:?}");
    assert!(
        matches!(
            locked,
            Some(prkdb_types::error::StorageError::Locked { .. })
        ),
        "{barrier:?}: {locked:?}"
    );
    drop_returned.recv().unwrap();
    let db = WalStorageAdapter::new_with_config(config()).expect("reopen after the drop");
    assert_eq!(
        runtime.block_on(db.get(b"k")).unwrap().as_deref(),
        Some(&b"acknowledged"[..])
    );
}

#[test]
fn a_drop_cannot_return_before_the_final_log_sync() {
    a_drop_waits_for(Barrier::Wal);
}

#[test]
fn a_drop_cannot_return_before_the_clean_close_marker_is_synced() {
    a_drop_waits_for(Barrier::State);
}

#[test]
fn a_drop_cannot_return_before_the_marker_rename_is_durable() {
    a_drop_waits_for(Barrier::Directory);
}
