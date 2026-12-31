// Measure the actual filesystem barriers on a slow shutdown. Keep formatting
// and all checks outside the measured interval. All calls go to StdVfs.
use prkdb_core::vfs::{LockGuard, OpenMode, StdVfs, Vfs, VfsFile};
use prkdb_core::wal::log_state::{LOG_STATE_FILE, LOG_STATE_TMP_FILE};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const CLEANUP: &[&str] = &[
    "WAL file drop",
    "state file drop",
    "other file drop",
    "directory unlock",
];
/// A sync of a rewrite, a release record or a checkpoint: not part of a close.
const OTHER_SYNC: &str = "other sync";

#[derive(Clone, Default)]
pub struct CloseTrace(Arc<Mutex<Vec<Span>>>, Arc<Mutex<Option<ReplacementFault>>>);

#[derive(Clone, Copy)]
pub enum ReplacementFault {
    Rename,
    AfterRename,
    SyncPending,
}

impl CloseTrace {
    pub fn fail_next_replacement(&self, fault: ReplacementFault) {
        *self.1.lock().unwrap() = Some(fault);
    }
}

struct Span {
    #[cfg(feature = "chaos")]
    thread: std::thread::ThreadId,
    timeline_only: bool,
    operation: &'static str,
    start: Instant,
    end: Instant,
    ok: bool,
}

/// The kernel's view of pending and competing I/O, for telling a slow barrier in
/// this process apart from a device busy with someone else's writes. Diagnostic
/// only: take it outside the timed interval. Unavailable sources are named, so
/// an absent reading cannot be mistaken for an idle device.
pub fn kernel_io() -> String {
    let read = |path: &str, keep: &dyn Fn(&str) -> bool| match std::fs::read_to_string(path) {
        Ok(text) => {
            let kept: Vec<_> = text
                .lines()
                .filter(|line| keep(line))
                .map(|line| line.split_whitespace().collect::<Vec<_>>().join(" "))
                .collect();
            format!("{path}: {}", kept.join("; "))
        }
        Err(error) => format!("{path}: unavailable ({:?})", error.kind()),
    };
    [
        read("/proc/meminfo", &|l| {
            l.starts_with("Dirty:") || l.starts_with("Writeback:")
        }),
        read("/proc/pressure/io", &|_| true),
        read("/proc/pressure/cpu", &|_| true),
        read("/proc/diskstats", &|l| {
            // Skip devices that never completed a write (field 8).
            l.split_whitespace().nth(7).is_some_and(|n| n != "0")
        }),
    ]
    .join(" | ")
}

#[test]
fn kernel_io_names_every_source_whether_or_not_it_can_be_read() {
    let _workload = crate::WORKLOADS.blocking_read();
    let state = kernel_io();
    for source in ["meminfo", "pressure/io", "pressure/cpu", "diskstats"] {
        assert!(state.contains(&format!("/proc/{source}: ")), "{state}");
    }
    #[cfg(target_os = "linux")]
    assert!(
        state.contains("Dirty: ") && state.contains("Writeback: "),
        "{state}"
    );
}

pub struct HookRelease(pub Arc<std::sync::OnceLock<Instant>>);

impl Drop for HookRelease {
    fn drop(&mut self) {
        self.0.set(Instant::now()).expect("single compaction hook");
    }
}

impl CloseTrace {
    fn record<T>(
        &self,
        operation: &'static str,
        f: impl FnOnce() -> io::Result<T>,
    ) -> io::Result<T> {
        let start = Instant::now();
        let result = f();
        self.add(operation, start, Instant::now(), result.is_ok());
        result
    }

    pub fn add(&self, operation: &'static str, start: Instant, end: Instant, ok: bool) {
        self.0.lock().unwrap().push(Span {
            #[cfg(feature = "chaos")]
            thread: std::thread::current().id(),
            // Keep the original barrier report independent of diagnostic detail.
            timeline_only: CLEANUP.contains(&operation)
                || matches!(operation, "state create" | "state write" | OTHER_SYNC),
            operation,
            start,
            end,
            ok,
        });
    }

    pub fn cleanup(
        &self,
        since: Instant,
        returned: Instant,
    ) -> Vec<(&'static str, Duration, Duration)> {
        self.0
            .lock()
            .unwrap()
            .iter()
            .filter(|s| CLEANUP.contains(&s.operation) && s.start >= since && s.end <= returned)
            .map(|s| {
                (
                    s.operation,
                    s.start.duration_since(since),
                    s.end.duration_since(s.start),
                )
            })
            .collect()
    }

    pub fn report(&self, since: Instant) -> Vec<(&'static str, Duration, Duration, bool)> {
        self.0
            .lock()
            .unwrap()
            .iter()
            // A periodic sync already in progress at drop cannot attest
            // to the final barrier issued by the close request.
            .filter(|span| !span.timeline_only && span.start >= since)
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

    /// How long between `since` and `returned` no sync was running, on any file or
    /// thread, including one that had started before. Creating, writing, renaming and
    /// unlinking files count as outside, and so does a sync that has not finished when this
    /// is called. Reported next to the total, never in place of it.
    pub fn outside_syncs(&self, since: Instant, returned: Instant) -> Duration {
        let mut syncs: Vec<_> = self
            .0
            .lock()
            .unwrap()
            .iter()
            .filter(|span| span.operation.ends_with(" sync"))
            .map(|span| (span.start, span.end.min(returned)))
            .collect();
        syncs.sort_unstable();
        let (mut outside, mut end) = (Duration::ZERO, since);
        for (start, stop) in syncs {
            outside += start.min(returned).saturating_duration_since(end);
            end = end.max(stop);
        }
        outside + returned.saturating_duration_since(end)
    }

    // Report only after stopping the original timer. The tail includes task
    // scheduling and caller overhead, so it cannot isolate scheduler latency.
    pub fn check_stop(&self, start: Instant, total: Duration, released: Instant, written: usize) {
        let removals: Vec<_> = self
            .report(start)
            .into_iter()
            .filter(|s| s.0 == "scratch removal")
            .collect();
        let hook = released.duration_since(start);
        let tail = total.checked_sub(hook);
        let outside = self.outside_syncs(start, start + total);
        println!("compaction stop total={total:?} outside syncs={outside:?} hook released at={hook:?} remaining={tail:?} written={written} removals (operation, offset, duration, success)={removals:?}");
        assert!(
            released >= start && hook <= total,
            "hook release outside stop interval"
        );
        assert!(!removals.is_empty(), "no scratch files removed after stop");
        assert_eq!(removals.len() + 1, written, "one rewrite was renamed");
        let mut end = Duration::ZERO;
        for (_, offset, duration, ok) in removals {
            assert!(ok && offset >= end, "failed or overlapping scratch removal");
            end = offset + duration;
        }
        assert!(end <= hook, "cleanup outlived the blocking hook");
    }

    #[cfg(feature = "chaos")]
    pub fn timeline(&self, since: Instant, returned: Instant) -> Vec<Step> {
        let mut steps: Vec<_> = self
            .0
            .lock()
            .unwrap()
            .iter()
            .filter(|s| s.start >= since && s.end <= returned && s.operation != OTHER_SYNC)
            .map(|s| Step {
                label: s.operation,
                thread: s.thread,
                offset: s.start.duration_since(since),
                elapsed: s.end.duration_since(s.start),
            })
            .collect();
        steps.push(Step {
            label: "drop returned",
            thread: std::thread::current().id(),
            offset: returned.duration_since(since),
            elapsed: Duration::ZERO,
        });
        steps.sort_by_key(|s| s.offset);
        steps
    }

    fn wrap(&self, path: &Path, file: Arc<dyn VfsFile>) -> Arc<dyn VfsFile> {
        let operation = if path.ends_with(LOG_STATE_TMP_FILE) {
            "state sync"
        } else if path.extension().is_some_and(|ext| ext == "wal") {
            "WAL sync"
        } else {
            OTHER_SYNC
        };
        Arc::new(TimedFile {
            file: Some(file),
            trace: self.clone(),
            operation,
        })
    }
}

struct TimedFile {
    file: Option<Arc<dyn VfsFile>>,
    trace: CloseTrace,
    operation: &'static str,
}

impl TimedFile {
    fn file(&self) -> &dyn VfsFile {
        self.file.as_deref().expect("file held until drop")
    }
}

impl Drop for TimedFile {
    fn drop(&mut self) {
        let label = match self.operation {
            "WAL sync" => "WAL file drop",
            "state sync" => "state file drop",
            _ => "other file drop",
        };
        let start = Instant::now();
        drop(self.file.take());
        self.trace.add(label, start, Instant::now(), true);
    }
}

impl VfsFile for TimedFile {
    fn write_at(&self, offset: u64, buf: &[u8]) -> io::Result<()> {
        #[cfg(feature = "chaos")]
        if self.operation == "state sync" {
            return self
                .trace
                .record("state write", || self.file().write_at(offset, buf));
        }
        self.file().write_at(offset, buf)
    }
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<usize> {
        self.file().read_at(offset, buf)
    }
    fn set_len(&self, len: u64) -> io::Result<()> {
        self.file().set_len(len)
    }
    fn len(&self) -> io::Result<u64> {
        self.file().len()
    }
    fn sync_data(&self) -> io::Result<()> {
        self.trace
            .record(self.operation, || self.file().sync_data())
    }
}

struct TracedLock(Option<Box<dyn LockGuard>>, CloseTrace);
impl LockGuard for TracedLock {}
impl Drop for TracedLock {
    fn drop(&mut self) {
        #[cfg(feature = "chaos")]
        self.1.shutdown_event("unlock started");
        let start = Instant::now();
        drop(self.0.take());
        let end = Instant::now();
        #[cfg(feature = "chaos")]
        self.1.shutdown_event("unlock completed");
        self.1.add("directory unlock", start, end, true);
    }
}

impl Vfs for CloseTrace {
    #[cfg(feature = "chaos")]
    fn shutdown_event(&self, label: &'static str) {
        let now = Instant::now();
        self.0.lock().unwrap().push(Span {
            operation: label,
            thread: std::thread::current().id(),
            start: now,
            end: now,
            ok: true,
            timeline_only: true,
        });
    }

    fn directory_identity(&self, p: &Path) -> io::Result<PathBuf> {
        StdVfs.directory_identity(p)
    }
    fn open(&self, p: &Path, m: OpenMode) -> io::Result<Arc<dyn VfsFile>> {
        Ok(self.wrap(p, StdVfs.open(p, m)?))
    }
    fn create(&self, p: &Path) -> io::Result<Arc<dyn VfsFile>> {
        #[cfg(feature = "chaos")]
        if p.ends_with(LOG_STATE_TMP_FILE) {
            return Ok(self.wrap(p, self.record("state create", || StdVfs.create(p))?));
        }
        Ok(self.wrap(p, StdVfs.create(p)?))
    }
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        if from.extension().is_some_and(|ext| ext == "compact") {
            let mut fault = self.1.lock().unwrap();
            match *fault {
                Some(ReplacementFault::Rename) => {
                    *fault = None;
                    return Err(io::Error::other("injected segment rename failure"));
                }
                Some(ReplacementFault::AfterRename) => {
                    StdVfs.rename(from, to)?;
                    *fault = Some(ReplacementFault::SyncPending);
                    return Ok(());
                }
                _ => {}
            }
        }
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
        {
            let mut fault = self.1.lock().unwrap();
            if matches!(*fault, Some(ReplacementFault::SyncPending)) {
                *fault = None;
                return Err(io::Error::other("injected segment sync failure"));
            }
        }
        self.record("directory sync", || StdVfs.sync_dir(p))
    }
    fn lock_exclusive(&self, p: &Path) -> io::Result<Box<dyn LockGuard>> {
        Ok(Box::new(TracedLock(
            Some(StdVfs.lock_exclusive(p)?),
            self.clone(),
        )))
    }
}

#[cfg(feature = "chaos")]
pub use timeline::{validate, Step};
#[cfg(feature = "chaos")]
mod timeline {
    use super::*;
    #[derive(Debug, Clone)]
    pub struct Step {
        pub(super) label: &'static str,
        pub(super) thread: std::thread::ThreadId,
        pub(super) offset: Duration,
        pub(super) elapsed: Duration,
    }

    // A receiver can resume before the sender returns from send. Do not assume
    // a total order between the two threads after the send begins.
    const CALLER: &[&str] = &[
        "last handle",
        "pass released",
        "enqueue close",
        "reply received",
        "join started",
        "writer joined",
        "unlock started",
        "unlock completed",
        "drop returned",
    ];
    const WRITER: &[&str] = &[
        "dequeue close",
        "drain complete",
        "reply sending",
        "reply sent",
        "writer exiting",
    ];

    pub fn validate(steps: &[Step]) -> Result<(), &'static str> {
        let unique = |label: &'static str| {
            let mut matches = steps.iter().filter(|s| s.label == label);
            let step = matches.next().ok_or(label)?;
            if matches.next().is_some() {
                return Err(label);
            }
            Ok(step)
        };
        let caller = unique("last handle")?.thread;
        let writer = unique("dequeue close")?.thread;
        if caller == writer {
            return Err("writer identity");
        }
        for (labels, id) in [(CALLER, caller), (WRITER, writer)] {
            let mut previous = Duration::ZERO;
            for label in labels {
                let step = unique(label)?;
                if step.thread != id || step.offset < previous {
                    return Err(label);
                }
                previous = step.offset;
            }
        }
        for (before, after) in [
            ("enqueue close", "dequeue close"),
            ("reply sending", "reply received"),
            ("writer exiting", "writer joined"),
        ] {
            if unique(before)?.offset > unique(after)?.offset {
                return Err(after);
            }
        }
        // Count only the writer's final sync sequence, excluding periodic I/O.
        let mut end = unique("drain complete")?.offset;
        let send = unique("reply sending")?.offset;
        for label in [
            "WAL sync",
            "state create",
            "state write",
            "state sync",
            "state rename",
            "directory sync",
        ] {
            let step = steps
                .iter()
                .find(|s| s.label == label && s.thread == writer && s.offset >= end)
                .ok_or(label)?;
            end = step.offset + step.elapsed;
            if end > send {
                return Err(label);
            }
        }
        Ok(())
    }

    #[test]
    fn shutdown_trace_checks_causal_edges_without_requiring_a_send_return_first() {
        let _workload = crate::WORKLOADS.blocking_read();
        let caller = std::thread::current().id();
        let writer = std::thread::spawn(|| std::thread::current().id())
            .join()
            .unwrap();
        let labels = [
            "last handle",
            "pass released",
            "enqueue close",
            "dequeue close",
            "drain complete",
            "WAL sync",
            "state create",
            "state write",
            "state sync",
            "state rename",
            "directory sync",
            "reply sending",
            "reply received",
            "join started",
            "reply sent",
            "writer exiting",
            "writer joined",
            "unlock started",
            "unlock completed",
            "drop returned",
        ];
        let steps: Vec<_> = labels
            .into_iter()
            .enumerate()
            .map(|(i, label)| Step {
                label,
                thread: if CALLER.contains(&label) {
                    caller
                } else {
                    writer
                },
                offset: Duration::from_millis(i as u64),
                elapsed: Duration::ZERO,
            })
            .collect();
        validate(&steps).unwrap();
        for i in 0..steps.len() {
            let mut incomplete = steps.clone();
            incomplete.remove(i);
            assert!(validate(&incomplete).is_err(), "missing {}", steps[i].label);
            let mut wrong = steps.clone();
            wrong[i].thread = if wrong[i].thread == caller {
                writer
            } else {
                caller
            };
            assert!(validate(&wrong).is_err(), "wrong thread {}", steps[i].label);
        }
        let mut incorrect = steps.clone();
        incorrect
            .iter_mut()
            .find(|s| s.label == "directory sync")
            .unwrap()
            .elapsed = Duration::from_millis(2);
        assert!(validate(&incorrect).is_err());
        let mut early = steps.clone();
        early
            .iter_mut()
            .find(|s| s.label == "writer joined")
            .unwrap()
            .offset = steps
            .iter()
            .find(|s| s.label == "reply sent")
            .unwrap()
            .offset;
        assert!(validate(&early).is_err());
        let mut duplicate = steps.clone();
        duplicate.push(steps[3].clone());
        assert!(validate(&duplicate).is_err());
    }
}

#[test]
fn final_file_and_lock_drops_are_diagnostics_only() {
    let _workload = crate::WORKLOADS.blocking_read();
    let dir = tempfile::tempdir().unwrap();
    let trace = CloseTrace::default();
    let lock_path = dir.path().join("LOCK");
    let lock = trace.lock_exclusive(&lock_path).unwrap();
    let file = trace.create(&dir.path().join("1.wal")).unwrap();
    let other = file.clone();
    let start = Instant::now();
    drop(file);
    assert!(trace.cleanup(start, Instant::now()).is_empty());
    drop(other);
    drop(lock);
    let end = Instant::now();
    let labels: Vec<_> = trace.cleanup(start, end).into_iter().map(|s| s.0).collect();
    assert_eq!(labels, ["WAL file drop", "directory unlock"]);
    assert!(trace.report(start).is_empty());
    assert_eq!(trace.outside_syncs(start, end), end.duration_since(start));
    drop(StdVfs.lock_exclusive(&lock_path).unwrap());
}
