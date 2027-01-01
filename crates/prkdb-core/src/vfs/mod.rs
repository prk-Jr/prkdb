//! Synchronous filesystem seam (spec §7 Phase 1). Production uses `StdVfs`; the
//! harness uses a fault-injecting implementation to model power loss. The WAL is
//! routed through this trait in Phase 2a.

use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

mod std_vfs;
pub use std_vfs::StdVfs;

/// Access mode for [`Vfs::open`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpenMode {
    /// Read-only. Any write on the returned handle must fail.
    Read,
    /// Read and write.
    ReadWrite,
}

pub trait VfsFile: Send + Sync {
    /// Writes are not durable until `sync_data` is called.
    fn write_at(&self, offset: u64, buf: &[u8]) -> io::Result<()>;
    /// Reads may observe writes that have not yet been synced.
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<usize>;
    /// Not durable until `sync_data` is called.
    fn set_len(&self, len: u64) -> io::Result<()>;
    fn len(&self) -> io::Result<u64>;
    fn is_empty(&self) -> io::Result<bool> {
        Ok(self.len()? == 0)
    }
    /// Durably persists file data written so far, plus any metadata needed to read
    /// it back (e.g. the length after `set_len`): `fdatasync` on Linux,
    /// `F_FULLFSYNC` on macOS (both via `std`'s `File::sync_data`).
    fn sync_data(&self) -> io::Result<()>;
}

pub trait Vfs: Send + Sync {
    #[cfg(feature = "shutdown-trace")]
    /// Diagnostic build only. No production path should depend on this hook.
    fn shutdown_event(&self, _label: &'static str) {}

    /// Directory identity for disjoint backup paths. The default models an
    /// alias-free virtual namespace. Filesystems with aliases must resolve
    /// existing ancestors, including a relative working directory.
    fn directory_identity(&self, path: &Path) -> io::Result<PathBuf> {
        Ok(path.components().collect())
    }

    /// Opens an existing file. A `Read`-mode handle must reject writes.
    fn open(&self, path: &Path, mode: OpenMode) -> io::Result<Arc<dyn VfsFile>>;
    /// Create or truncate, for read-write access. The new directory entry is not
    /// durable until `sync_dir` is called on the parent directory.
    fn create(&self, path: &Path) -> io::Result<Arc<dyn VfsFile>>;
    /// Not durable until `sync_dir` is called on the affected parent directory(ies).
    /// A rename across directories requires syncing both the source and
    /// destination parents.
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()>;
    /// Not durable until `sync_dir` is called on the parent directory.
    fn remove(&self, path: &Path) -> io::Result<()>;
    /// Not durable until `sync_dir` is called on the parent (and any newly
    /// created ancestor directories).
    fn create_dir_all(&self, path: &Path) -> io::Result<()>;
    /// Returns the files and subdirectories directly under `path`, sorted.
    fn read_dir(&self, path: &Path) -> io::Result<Vec<PathBuf>>;
    fn exists(&self, path: &Path) -> io::Result<bool>;
    /// Durably persists directory entry changes (creates, renames, removes) in
    /// `dir`. An empty path denotes the VFS working directory (the parent of a
    /// relative single-component path). Best-effort no-op on non-Unix platforms.
    fn sync_dir(&self, dir: &Path) -> io::Result<()>;
    /// Takes an exclusive advisory lock on `path`, creating the file if it is missing
    /// (its parent must exist), without blocking. The lock excludes every other
    /// `lock_exclusive` on the same path, from this process or another, until the
    /// returned guard drops or the holding process dies.
    ///
    /// A lock held elsewhere is `Err` with [`io::ErrorKind::WouldBlock`]. The file's
    /// contents are the implementation's business (`StdVfs` writes the holder's pid).
    ///
    /// For `StdVfs` this holds across processes only on a local filesystem. On Linux NFS
    /// `flock` is emulated with per-process `fcntl` locks, and SMB/CIFS semantics vary
    /// with the server and mount options, so another process may be let in. Within one
    /// process `StdVfs` still refuses a second lock, through a process-wide registry.
    fn lock_exclusive(&self, path: &Path) -> io::Result<Box<dyn LockGuard>>;
}

/// Holds a [`Vfs::lock_exclusive`] lock; dropping it releases the lock.
pub trait LockGuard: Send + Sync {}

/// Creates `dir` and missing ancestors, then persists every ancestor entry.
///
/// Existence is not proof of durability: an earlier open may have failed after mkdir
/// but before its parent sync, or a concurrent opener may still be between those steps.
/// Therefore existing entries need the same parent barriers as newly created ones
/// (STO-16). Absolute paths are anchored at the filesystem root; relative paths at the
/// VFS working directory, represented by the empty parent path. All errors propagate,
/// including errors syncing an existing ancestor. This may require readable ancestors
/// on `StdVfs`. No append is acknowledged by an opener before these barriers succeed.
pub fn create_dir_all_durable(vfs: &dyn Vfs, dir: &Path) -> io::Result<()> {
    let ancestors: Vec<_> = dir
        .ancestors()
        .filter(|p| !p.as_os_str().is_empty())
        .collect();
    for entry in ancestors.into_iter().rev() {
        if !vfs.exists(entry)? {
            vfs.create_dir_all(entry)?;
        }
        if let Some(parent) = entry.parent() {
            vfs.sync_dir(parent)?;
        }
    }
    Ok(())
}

/// Shared conformance tests; every `Vfs` implementation must pass them.
///
/// The crate denies `clippy::unwrap_used` outside `cfg(test)`, but this module is
/// also compiled under `feature = "vfs-conformance"` (for reuse by the fault-injection
/// harness crate) independent of `cfg(test)`, so it needs an explicit allow below.
#[cfg(any(test, feature = "vfs-conformance"))]
#[allow(clippy::unwrap_used)]
pub mod conformance {
    use super::*;

    pub fn run(vfs: &dyn Vfs, root: &Path) {
        let dir = root.join("d");
        vfs.create_dir_all(&dir).unwrap();
        let p = dir.join("a.log");
        let f = vfs.create(&p).unwrap();
        f.write_at(0, b"hello").unwrap();
        f.write_at(5, b" world").unwrap();
        f.sync_data().unwrap();
        vfs.sync_dir(&dir).unwrap();

        let mut buf = [0u8; 11];
        let ro = vfs.open(&p, OpenMode::Read).unwrap();
        assert_eq!(ro.read_at(0, &mut buf).unwrap(), 11);
        assert_eq!(&buf, b"hello world");
        // A read-only handle must not allow writes.
        assert!(ro.write_at(0, b"x").is_err());

        let rw = vfs.open(&p, OpenMode::ReadWrite).unwrap();
        rw.set_len(5).unwrap();
        assert_eq!(rw.len().unwrap(), 5);

        // Short read at EOF: fewer bytes than the buffer size, not an error.
        let mut short = [0u8; 11];
        assert_eq!(rw.read_at(0, &mut short).unwrap(), 5);

        let q = dir.join("b.log");
        vfs.rename(&p, &q).unwrap();
        assert!(!vfs.exists(&p).unwrap() && vfs.exists(&q).unwrap());
        assert_eq!(vfs.read_dir(&dir).unwrap(), vec![q.clone()]);
        vfs.remove(&q).unwrap();
        assert!(!vfs.exists(&q).unwrap());

        // An exclusive lock excludes a second one until it is dropped.
        let lock = dir.join("LOCK");
        let held = vfs.lock_exclusive(&lock).unwrap();
        assert!(vfs.exists(&lock).unwrap(), "the lock file is created");
        let refused = vfs.lock_exclusive(&lock).err().expect("held elsewhere");
        assert_eq!(refused.kind(), io::ErrorKind::WouldBlock);
        drop(held);
        drop(vfs.lock_exclusive(&lock).unwrap());
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn std_vfs_conformance() {
        let tmp = tempfile::tempdir().unwrap();
        super::conformance::run(&super::StdVfs, tmp.path());
        assert!(tmp.path().join("d/LOCK").is_file());
        assert!(!tmp.path().join("d/b.log").exists());
    }
}
