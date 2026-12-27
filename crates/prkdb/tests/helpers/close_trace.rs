// Measure the actual filesystem barriers on a slow shutdown. Keep formatting
// and all checks outside the measured interval. All calls go to StdVfs.
use prkdb_core::vfs::{LockGuard, OpenMode, StdVfs, Vfs, VfsFile};
use prkdb_core::wal::log_state::{LOG_STATE_FILE, LOG_STATE_TMP_FILE};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

#[derive(Clone, Default)]
pub struct CloseTrace(Arc<Mutex<Vec<Span>>>);

struct Span {
    operation: &'static str,
    start: Instant,
    end: Instant,
    ok: bool,
}

impl CloseTrace {
    fn record(
        &self,
        operation: &'static str,
        f: impl FnOnce() -> io::Result<()>,
    ) -> io::Result<()> {
        let start = Instant::now();
        let result = f();
        let end = Instant::now();
        self.0.lock().unwrap().push(Span {
            operation,
            start,
            end,
            ok: result.is_ok(),
        });
        result
    }

    pub fn report(&self, since: Instant) -> Vec<(&'static str, Duration, Duration, bool)> {
        self.0
            .lock()
            .unwrap()
            .iter()
            // A periodic sync already in progress at drop cannot attest
            // to the final barrier issued by the close request.
            .filter(|span| span.start >= since)
            .map(|s| {
                (
                    s.operation,
                    s.start.duration_since(since),
                    s.end.duration_since(s.start),
                    s.ok,
                )
            })
            .collect()
    }

    fn wrap(&self, path: &Path, file: Arc<dyn VfsFile>) -> Arc<dyn VfsFile> {
        let operation = if path.ends_with(LOG_STATE_TMP_FILE) {
            "state sync"
        } else if path.extension().is_some_and(|ext| ext == "wal") {
            "WAL sync"
        } else {
            return file;
        };
        Arc::new(TimedFile {
            file,
            trace: self.clone(),
            operation,
        })
    }
}

struct TimedFile {
    file: Arc<dyn VfsFile>,
    trace: CloseTrace,
    operation: &'static str,
}

impl VfsFile for TimedFile {
    fn write_at(&self, offset: u64, buf: &[u8]) -> io::Result<()> {
        self.file.write_at(offset, buf)
    }
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<usize> {
        self.file.read_at(offset, buf)
    }
    fn set_len(&self, len: u64) -> io::Result<()> {
        self.file.set_len(len)
    }
    fn len(&self) -> io::Result<u64> {
        self.file.len()
    }
    fn sync_data(&self) -> io::Result<()> {
        self.trace.record(self.operation, || self.file.sync_data())
    }
}

impl Vfs for CloseTrace {
    fn directory_identity(&self, p: &Path) -> io::Result<PathBuf> {
        StdVfs.directory_identity(p)
    }
    fn open(&self, p: &Path, m: OpenMode) -> io::Result<Arc<dyn VfsFile>> {
        Ok(self.wrap(p, StdVfs.open(p, m)?))
    }
    fn create(&self, p: &Path) -> io::Result<Arc<dyn VfsFile>> {
        Ok(self.wrap(p, StdVfs.create(p)?))
    }
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        if to.ends_with(LOG_STATE_FILE) {
            self.record("state rename", || StdVfs.rename(from, to))
        } else {
            StdVfs.rename(from, to)
        }
    }
    fn remove(&self, p: &Path) -> io::Result<()> {
        if p.extension().is_some_and(|ext| ext == "compact") {
            self.record("scratch removal", || StdVfs.remove(p))
        } else {
            StdVfs.remove(p)
        }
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
        self.record("directory sync", || StdVfs.sync_dir(p))
    }
    fn lock_exclusive(&self, p: &Path) -> io::Result<Box<dyn LockGuard>> {
        StdVfs.lock_exclusive(p)
    }
}
