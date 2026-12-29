//! Shutdown must make acknowledged Fast writes durable and expose final-sync failures.

use prkdb_core::vfs::{LockGuard, OpenMode, StdVfs, Vfs, VfsFile};
use prkdb_core::wal::frame::FrameKind;
use prkdb_core::wal::{FrontRelease, SyncMode, Wal, WalError, WalOptions};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

#[derive(Debug, PartialEq, Eq)]
enum Event {
    SyncEntered,
    SyncCompleted,
    MarkerSynced,
    ShutdownReturned,
}

struct SyncGate {
    events: mpsc::Sender<Event>,
    release: mpsc::Receiver<()>,
}

#[derive(Default)]
struct Probe {
    syncs: AtomicU64,
    marker_syncs: AtomicU64,
    fail_sync: AtomicBool,
    gate: Mutex<Option<SyncGate>>,
    marker_events: Mutex<Option<mpsc::Sender<Event>>>,
    marker_gate: Mutex<Option<SyncGate>>,
}

struct ProbeFile {
    inner: Arc<dyn VfsFile>,
    marker: bool,
    probe: Arc<Probe>,
}

impl VfsFile for ProbeFile {
    fn write_at(&self, offset: u64, buf: &[u8]) -> io::Result<()> {
        self.inner.write_at(offset, buf)
    }
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<usize> {
        self.inner.read_at(offset, buf)
    }
    fn set_len(&self, len: u64) -> io::Result<()> {
        self.inner.set_len(len)
    }
    fn len(&self) -> io::Result<u64> {
        self.inner.len()
    }
    fn sync_data(&self) -> io::Result<()> {
        if self.marker {
            let gate = self.probe.marker_gate.lock().unwrap().take();
            if let Some(gate) = gate {
                gate.events.send(Event::SyncEntered).unwrap();
                gate.release.recv().unwrap();
            }
            self.inner.sync_data()?;
            self.probe.marker_syncs.fetch_add(1, Ordering::SeqCst);
            if let Some(events) = self.probe.marker_events.lock().unwrap().as_ref() {
                events.send(Event::MarkerSynced).unwrap();
            }
            return Ok(());
        }
        self.probe.syncs.fetch_add(1, Ordering::SeqCst);
        if self.probe.fail_sync.load(Ordering::SeqCst) {
            return Err(io::Error::other("injected shutdown sync failure"));
        }
        let gate = self.probe.gate.lock().unwrap().take();
        if let Some(gate) = gate {
            gate.events.send(Event::SyncEntered).unwrap();
            gate.release.recv().unwrap();
            self.inner.sync_data()?;
            gate.events.send(Event::SyncCompleted).unwrap();
            Ok(())
        } else {
            self.inner.sync_data()
        }
    }
}

struct ProbeVfs(Arc<Probe>);

impl ProbeVfs {
    fn wrap(&self, path: &Path, inner: Arc<dyn VfsFile>) -> Arc<dyn VfsFile> {
        Arc::new(ProbeFile {
            inner,
            marker: path.ends_with(prkdb_core::wal::log_state::LOG_STATE_TMP_FILE),
            probe: self.0.clone(),
        })
    }
}

impl Vfs for ProbeVfs {
    fn open(&self, path: &Path, mode: OpenMode) -> io::Result<Arc<dyn VfsFile>> {
        Ok(self.wrap(path, StdVfs.open(path, mode)?))
    }
    fn create(&self, path: &Path) -> io::Result<Arc<dyn VfsFile>> {
        Ok(self.wrap(path, StdVfs.create(path)?))
    }
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        StdVfs.rename(from, to)
    }
    fn remove(&self, path: &Path) -> io::Result<()> {
        StdVfs.remove(path)
    }
    fn create_dir_all(&self, path: &Path) -> io::Result<()> {
        StdVfs.create_dir_all(path)
    }
    fn read_dir(&self, path: &Path) -> io::Result<Vec<PathBuf>> {
        StdVfs.read_dir(path)
    }
    fn exists(&self, path: &Path) -> io::Result<bool> {
        StdVfs.exists(path)
    }
    fn sync_dir(&self, path: &Path) -> io::Result<()> {
        StdVfs.sync_dir(path)
    }
    fn lock_exclusive(&self, path: &Path) -> io::Result<Box<dyn LockGuard>> {
        StdVfs.lock_exclusive(path)
    }
}

fn acknowledged_unsynced_wal(dir: &Path, probe: &Arc<Probe>) -> Wal {
    let opts = WalOptions {
        sync_mode: SyncMode::Fast,
        // Keep periodic syncing outside this scenario: shutdown itself must sync the
        // acknowledged write. This is a writer policy, not a test wait/timeout.
        sync_interval: Duration::from_secs(3600),
        segment_bytes: 1 << 20,
        max_batch_bytes: 1 << 20,
        max_queued_bytes: 1 << 20,
        front_release: FrontRelease::ElidedOnly,
        append_kind: FrameKind::Batch,
        lsn_limit: None,
    };
    let (wal, _) = Wal::open(
        Arc::new(ProbeVfs(probe.clone())),
        dir,
        opts,
        1,
        &mut |_, _, _| Ok(()),
    )
    .unwrap();
    assert_eq!(
        probe.marker_syncs.load(Ordering::SeqCst),
        1,
        "dirty marker must be synced once"
    );
    let before = probe.syncs.load(Ordering::SeqCst);
    let loc = wal
        .append_blocking(b"acknowledged Fast write".to_vec(), None)
        .unwrap();
    assert_eq!(probe.syncs.load(Ordering::SeqCst), before);
    assert!(
        wal.durable_lsn() < loc.lsn,
        "fixture must still be unsynced"
    );
    wal
}

fn assert_shutdown_waits_for_final_sync(explicit_close: bool) {
    // Keep the directory alive until shutdown and the final-sync writer both finish.
    let dir = tempfile::tempdir().unwrap();
    let probe = Arc::new(Probe::default());
    let wal = acknowledged_unsynced_wal(dir.path(), &probe);
    assert_eq!(
        probe.marker_syncs.load(Ordering::SeqCst),
        1,
        "dirty marker must be synced once"
    );
    let before = probe.syncs.load(Ordering::SeqCst);
    let (events_tx, events_rx) = mpsc::channel();
    *probe.marker_events.lock().unwrap() = Some(events_tx.clone());
    let (release_tx, release_rx) = mpsc::channel();
    *probe.gate.lock().unwrap() = Some(SyncGate {
        events: events_tx.clone(),
        release: release_rx,
    });
    let shutdown = std::thread::spawn(move || {
        let result = if explicit_close {
            wal.close()
        } else {
            drop(wal);
            Ok(())
        };
        events_tx.send(Event::ShutdownReturned).unwrap();
        result
    });
    let first = events_rx.recv().unwrap();
    let premature_return = events_rx.try_recv();
    // Release before assertions/join, including when a mutant skipped the sync.
    // A skipped sync leaves the receiver in the probe, so this send still completes.
    release_tx.send(()).unwrap();
    shutdown.join().unwrap().unwrap();
    let remaining: Vec<_> = events_rx.try_iter().collect();
    assert_eq!(first, Event::SyncEntered, "shutdown skipped its final sync");
    assert!(matches!(premature_return, Err(mpsc::TryRecvError::Empty)));
    assert_eq!(
        remaining,
        [
            Event::SyncCompleted,
            Event::MarkerSynced,
            Event::ShutdownReturned
        ]
    );
    assert_eq!(probe.marker_syncs.load(Ordering::SeqCst), 2);
    assert_eq!(probe.syncs.load(Ordering::SeqCst), before + 1);
}

#[test]
fn close_syncs_acknowledged_fast_write_before_returning() {
    assert_shutdown_waits_for_final_sync(true);
}

#[test]
fn drop_waits_for_final_sync_of_acknowledged_fast_write() {
    assert_shutdown_waits_for_final_sync(false);
}

#[test]
fn close_returns_final_fast_sync_failure() {
    let dir = tempfile::tempdir().unwrap();
    let probe = Arc::new(Probe::default());
    let wal = acknowledged_unsynced_wal(dir.path(), &probe);
    assert_eq!(
        probe.marker_syncs.load(Ordering::SeqCst),
        1,
        "dirty marker must be synced once"
    );
    let before = probe.syncs.load(Ordering::SeqCst);
    probe.fail_sync.store(true, Ordering::SeqCst);
    let err = wal
        .close()
        .expect_err("explicit close must expose the final sync failure");
    match err {
        WalError::Io(error) => {
            assert_eq!(error.kind(), io::ErrorKind::Other);
            assert_eq!(error.to_string(), "injected shutdown sync failure");
        }
        other => panic!("expected the injected final-sync I/O error, got {other:?}"),
    }
    assert_eq!(
        probe.marker_syncs.load(Ordering::SeqCst),
        1,
        "failed data sync must leave the dirty marker"
    );
    assert_eq!(probe.syncs.load(Ordering::SeqCst), before + 1);
}

/// A Fast log whose every batch is due a catch-up sync.
fn catch_up_every_batch(dir: &Path, probe: &Arc<Probe>) -> Wal {
    let opts = WalOptions {
        sync_mode: SyncMode::Fast,
        sync_interval: Duration::ZERO,
        segment_bytes: 1 << 20,
        max_batch_bytes: 1 << 20,
        max_queued_bytes: 1 << 20,
        front_release: FrontRelease::ElidedOnly,
        append_kind: FrameKind::Batch,
        lsn_limit: None,
    };
    let vfs = Arc::new(ProbeVfs(probe.clone()));
    let (wal, _) = Wal::open(vfs, dir, opts, 1, &mut |_, _, _| Ok(())).unwrap();
    wal
}

/// Fast acknowledges after the write. The sync a batch happens to trigger is for the
/// writes before it too, and its callers must not wait for it.
#[test]
fn a_held_catch_up_sync_does_not_delay_the_fast_reply() {
    let dir = tempfile::tempdir().unwrap();
    let probe = Arc::new(Probe::default());
    let wal = Arc::new(catch_up_every_batch(dir.path(), &probe));
    let (events_tx, events_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    *probe.gate.lock().unwrap() = Some(SyncGate {
        events: events_tx,
        release: release_rx,
    });
    let (acked_tx, acked_rx) = mpsc::channel();
    let writer = wal.clone();
    let append = std::thread::spawn(move || {
        acked_tx
            .send(writer.append_blocking(b"put".to_vec(), None))
            .unwrap();
    });
    assert_eq!(events_rx.recv().unwrap(), Event::SyncEntered);
    // The limit only ends a failing run. The sync is held until after this returns.
    let acked = acked_rx.recv_timeout(Duration::from_secs(10));
    let durable_while_held = wal.durable_lsn();
    release_tx.send(()).unwrap();
    append.join().unwrap();
    let loc = acked
        .expect("the reply waited for the catch-up sync")
        .unwrap();
    assert!(
        durable_while_held < loc.lsn,
        "durable_lsn moved before the sync"
    );
    assert_eq!(wal.sync_blocking().unwrap(), loc.lsn);
    Arc::into_inner(wal).unwrap().close().unwrap();
}

/// A failed catch-up sync does not take back the acknowledgement of the batch that
/// triggered it, and refuses every write after it.
#[test]
fn a_failed_catch_up_sync_keeps_the_ack_and_poisons_the_next_write() {
    let dir = tempfile::tempdir().unwrap();
    let probe = Arc::new(Probe::default());
    let wal = catch_up_every_batch(dir.path(), &probe);
    probe.fail_sync.store(true, Ordering::SeqCst);
    wal.append_blocking(b"acked".to_vec(), None).unwrap();
    let next = wal.append_blocking(b"refused".to_vec(), None);
    assert!(matches!(next, Err(WalError::Poisoned(_))), "{next:?}");
    assert!(wal.close().is_err());
}

/// STO-32: reading the restart session, a cursor's validity or the log state takes no lock
/// that a `LOG_STATE` update holds across its syncs. Until the update is durable, readers
/// see the state before it; once the call returns, they see the new one.
#[test]
fn session_reads_do_not_wait_for_a_state_sync() {
    let dir = tempfile::tempdir().unwrap();
    let probe = Arc::new(Probe::default());
    let wal = Arc::new(acknowledged_unsynced_wal(dir.path(), &probe));
    let before = wal.log_state();
    let (events_tx, events_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    *probe.marker_gate.lock().unwrap() = Some(SyncGate {
        events: events_tx,
        release: release_rx,
    });
    let updating = wal.clone();
    let update = std::thread::spawn(move || updating.raise_deletes_compacted_through(1));
    assert_eq!(events_rx.recv().unwrap(), Event::SyncEntered);

    let (read_tx, read_rx) = mpsc::channel();
    let reading = wal.clone();
    let reader = std::thread::spawn(move || {
        read_tx
            .send((
                reading.session(),
                reading.cursor_diverged(1, 0),
                reading.cursor_diverged(1, 1),
                reading.log_state(),
            ))
            .unwrap();
    });
    // The limit only ends a failing run. The sync is held until after this returns.
    let read = read_rx.recv_timeout(Duration::from_secs(10));
    release_tx.send(()).unwrap();
    update.join().unwrap().unwrap();
    reader.join().unwrap();
    assert_eq!(
        read.expect("a reader waited for the LOG_STATE sync"),
        (0, false, true, before),
        "an update that is not durable yet must not be visible"
    );
    assert_eq!(before.deletes_compacted_through, 0);
    assert_eq!(wal.log_state().deletes_compacted_through, 1);
    Arc::into_inner(wal).unwrap().close().unwrap();
}
