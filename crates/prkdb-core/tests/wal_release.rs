//! Releasing dead segments without rewriting them (STO-34): the release record is durable
//! before the log start moves, outlives every segment it covers, and is the only thing
//! that lets recovery remove a segment with live frames.

use prkdb_core::vfs::{LockGuard, OpenMode, StdVfs, Vfs, VfsFile};
use prkdb_core::wal::frame::{encode_frame, FrameKind, Lsn};
use prkdb_core::wal::segment::{
    parse_segment_file_name, segment_file_name, write_segment_header, SEGMENT_HEADER_LEN,
};
use prkdb_core::wal::{FrontRelease, LogState, SealedSegment, SyncMode, Wal, WalError, WalOptions};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

fn opts() -> WalOptions {
    WalOptions {
        sync_mode: SyncMode::Durable,
        sync_interval: Duration::from_millis(20),
        segment_bytes: 512,
        max_batch_bytes: 1 << 20,
        max_queued_bytes: 8 << 20,
        front_release: FrontRelease::ElidedOnly,
        append_kind: FrameKind::Batch,
        lsn_limit: None,
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Step {
    /// A segment is unlinked.
    Unlink(Lsn),
    /// A release record is unlinked.
    Forget,
    SyncRecord,
    SyncState,
    RenameState,
    SyncDir,
}

/// StdVfs that records the steps of a release once armed, and can fail the nth. While the
/// flag is set, records and `LOG_STATE.tmp` cannot be written, as on a full disk, and
/// records cannot be read.
#[derive(Clone, Default)]
struct StepVfs(Arc<Mutex<Option<Armed>>>, Arc<AtomicBool>);

/// The steps so far, and the one to fail.
type Armed = (Vec<Step>, Option<usize>);

impl StepVfs {
    fn arm(&self, fail_at: Option<usize>) {
        *self.0.lock().unwrap() = Some((Vec::new(), fail_at));
    }
    fn steps(&self) -> Vec<Step> {
        self.0.lock().unwrap().take().unwrap().0
    }
    fn at(&self, step: Step) -> io::Result<()> {
        if let Some((steps, fail_at)) = &mut *self.0.lock().unwrap() {
            steps.push(step);
            if *fail_at == Some(steps.len() - 1) {
                return Err(io::Error::other("injected release failure"));
            }
        }
        Ok(())
    }
}

fn is_record(p: &Path) -> bool {
    p.to_str().unwrap().ends_with(".released.wal.compact")
}

struct StepFile(Arc<dyn VfsFile>, StepVfs, Step);

impl VfsFile for StepFile {
    fn write_at(&self, offset: u64, buf: &[u8]) -> io::Result<()> {
        if self.1 .1.load(Ordering::SeqCst) {
            return Err(io::ErrorKind::StorageFull.into());
        }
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
        self.1.at(self.2.clone())?;
        self.0.sync_data()
    }
}

impl Vfs for StepVfs {
    fn open(&self, p: &Path, m: OpenMode) -> io::Result<Arc<dyn VfsFile>> {
        if is_record(p) && self.1.load(Ordering::SeqCst) {
            return Err(io::Error::other("injected read failure"));
        }
        StdVfs.open(p, m)
    }
    fn create(&self, p: &Path) -> io::Result<Arc<dyn VfsFile>> {
        let file = StdVfs.create(p)?;
        Ok(if is_record(p) {
            Arc::new(StepFile(file, self.clone(), Step::SyncRecord))
        } else if p.ends_with("LOG_STATE.tmp") {
            Arc::new(StepFile(file, self.clone(), Step::SyncState))
        } else {
            file
        })
    }
    fn rename(&self, a: &Path, b: &Path) -> io::Result<()> {
        self.at(Step::RenameState)?;
        StdVfs.rename(a, b)
    }
    fn remove(&self, p: &Path) -> io::Result<()> {
        let name = p.file_name().unwrap().to_str().unwrap();
        if let Some(lsn) = parse_segment_file_name(name) {
            self.at(Step::Unlink(lsn))?;
        } else if is_record(p) {
            self.at(Step::Forget)?;
        }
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
    fn sync_dir(&self, d: &Path) -> io::Result<()> {
        self.at(Step::SyncDir)?;
        StdVfs.sync_dir(d)
    }
    fn lock_exclusive(&self, p: &Path) -> io::Result<Box<dyn LockGuard>> {
        StdVfs.lock_exclusive(p)
    }
}

const RECORDS: u8 = 60;
const DEAD: usize = 4;

/// Every LSN the log replays, or the refusal.
fn reopen(vfs: &StepVfs, dir: &Path) -> Result<(Wal, Vec<Lsn>), WalError> {
    let mut seen = Vec::new();
    let (wal, _) = Wal::open(Arc::new(vfs.clone()), dir, opts(), 1, &mut |loc, _, _| {
        seen.push(loc.lsn);
        Ok(())
    })?;
    Ok((wal, seen))
}

/// A log of live records and its sealed segments; the first `DEAD` play the dead ones.
fn filled(dir: &Path, vfs: &StepVfs) -> (Wal, Vec<SealedSegment>) {
    let (wal, _) = reopen(vfs, dir).unwrap();
    for i in 0..RECORDS {
        wal.append_blocking(vec![i; 40], None).unwrap();
    }
    let sealed = wal.sealed_segments().unwrap();
    assert!(sealed.len() > DEAD + 1, "{sealed:?}");
    (wal, sealed)
}

/// `filled`, with the dead segments released but none removed: what a crash right after
/// the log start moved leaves.
fn released(dir: &Path) -> (Vec<SealedSegment>, Lsn) {
    let (wal, sealed) = filled(dir, &StepVfs::default());
    let upto = wal.record_release(&sealed[..DEAD]).unwrap();
    assert_eq!(upto, sealed[DEAD].first_lsn);
    wal.set_log_start(upto).unwrap();
    wal.close().unwrap();
    (sealed, upto)
}

fn segment(dir: &Path, seg: &SealedSegment) -> PathBuf {
    dir.join(segment_file_name(seg.first_lsn))
}

fn record(dir: &Path, log_start: Lsn) -> PathBuf {
    dir.join(format!("{log_start:020}.released.wal.compact"))
}

/// Writes a segment-format file of `frames`.
fn write_file(path: &Path, first: Lsn, frames: impl Iterator<Item = (Lsn, FrameKind)>) {
    let file = StdVfs.create(path).unwrap();
    write_segment_header(&*file, first).unwrap();
    let mut buf = Vec::new();
    for (lsn, kind) in frames {
        encode_frame(
            &mut buf,
            lsn,
            kind,
            if kind == FrameKind::Elided { b"" } else { b"x" },
        );
    }
    file.write_at(SEGMENT_HEADER_LEN, &buf).unwrap();
}

fn elided(range: std::ops::Range<Lsn>) -> impl Iterator<Item = (Lsn, FrameKind)> {
    range.map(|lsn| (lsn, FrameKind::Elided))
}

fn assert_released(dir: &Path, upto: Lsn, at: &str) {
    let mut names: Vec<_> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    assert!(
        !names.iter().any(|n| n.contains(".compact")),
        "{at}: {names:?}"
    );
    let first = names.iter().find_map(|n| parse_segment_file_name(n));
    assert_eq!(first, Some(upto), "{at}: {names:?}");
}

/// The whole release: a fixed number of syncs, however many segments go, in the order that
/// makes each step safe.
#[test]
fn a_release_syncs_the_same_few_times_however_many_segments_it_removes() {
    for dead in [1, DEAD] {
        let dir = tempfile::tempdir().unwrap();
        let vfs = StepVfs::default();
        let (wal, sealed) = filled(dir.path(), &vfs);
        vfs.arm(None);
        let upto = wal.record_release(&sealed[..dead]).unwrap();
        wal.set_log_start(upto).unwrap();
        assert_eq!(wal.finish_release().unwrap(), dead);
        let mut expected = vec![
            Step::SyncRecord,
            Step::SyncDir,
            Step::SyncState,
            Step::RenameState,
            Step::SyncDir,
        ];
        expected.extend(sealed[..dead].iter().map(|s| Step::Unlink(s.first_lsn)));
        expected.extend([Step::SyncDir, Step::Forget]);
        assert_eq!(vfs.steps(), expected);
        assert_released(dir.path(), upto, "released");
        // Nothing left to finish.
        vfs.arm(None);
        assert_eq!(wal.finish_release().unwrap(), 0);
        assert_eq!(vfs.steps(), []);
        wal.close().unwrap();
        let (_wal, seen) = reopen(&vfs, dir.path()).unwrap();
        assert_eq!(seen, (upto..=u64::from(RECORDS)).collect::<Vec<_>>());
    }
}

/// Unsynced unlinks persist in any combination. Recovery finishes each, and removes the
/// record only after a sync that covers every removal, its own or a killed process's.
#[test]
fn every_subset_of_recorded_segments_is_recovered() {
    for kept in 0..1u32 << DEAD {
        let dir = tempfile::tempdir().unwrap();
        let (sealed, upto) = released(dir.path());
        for (i, seg) in sealed[..DEAD].iter().enumerate() {
            if kept & (1 << i) == 0 {
                std::fs::remove_file(segment(dir.path(), seg)).unwrap();
            }
        }
        let vfs = StepVfs::default();
        vfs.arm(None);
        let (_wal, seen) =
            reopen(&vfs, dir.path()).unwrap_or_else(|e| panic!("kept {kept:04b}: {e}"));
        let steps = vfs.steps();
        assert_eq!(
            seen,
            (upto..=u64::from(RECORDS)).collect::<Vec<_>>(),
            "kept {kept:04b}"
        );
        assert_released(dir.path(), upto, &format!("kept {kept:04b}"));
        let forget = steps.iter().position(|s| *s == Step::Forget).unwrap();
        assert_eq!(steps[forget - 1], Step::SyncDir, "{steps:?}");
        let unlinked = steps[..forget]
            .iter()
            .filter(|s| matches!(s, Step::Unlink(_)))
            .count();
        assert_eq!(unlinked, kept.count_ones() as usize, "{steps:?}");
        // The directory sync before the record goes is the open's own, not one of the
        // ancestors': one more than an open that finds nothing to do.
        let clean = tempfile::tempdir().unwrap();
        filled(clean.path(), &vfs).0.close().unwrap();
        let sync_dirs = |steps: &[Step]| steps.iter().filter(|s| **s == Step::SyncDir).count();
        vfs.arm(None);
        reopen(&vfs, clean.path()).unwrap();
        let clean_syncs = sync_dirs(&vfs.steps());
        let extra = if kept == 0 { 1 } else { 2 };
        assert_eq!(sync_dirs(&steps), clean_syncs + extra, "kept {kept:04b}");
    }
}

/// An error at any step leaves a log that reopens with every record at or above its log
/// start, and a live log that finishes or abandons the release by itself.
#[test]
fn a_release_that_fails_at_any_step_is_recovered() {
    let total = 5 + DEAD + 2;
    for crash in [false, true] {
        for fail_at in 0..total {
            let at = format!("fail_at {fail_at}, crash {crash}");
            let dir = tempfile::tempdir().unwrap();
            let vfs = StepVfs::default();
            let (wal, sealed) = filled(dir.path(), &vfs);
            vfs.arm(Some(fail_at));
            let result = wal
                .record_release(&sealed[..DEAD])
                .and_then(|upto| wal.set_log_start(upto))
                .and_then(|()| wal.finish_release());
            assert!(result.is_err(), "{at}: {result:?}");
            vfs.steps();
            let upto = sealed[DEAD].first_lsn;
            if crash {
                // The process dies here: nothing after the failure reaches the disk.
                let copy = tempfile::tempdir().unwrap();
                for e in std::fs::read_dir(dir.path()).unwrap() {
                    let e = e.unwrap();
                    std::fs::copy(e.path(), copy.path().join(e.file_name())).unwrap();
                }
                let (wal, seen) = reopen(&vfs, copy.path()).unwrap_or_else(|e| panic!("{at}: {e}"));
                let start = wal.log_state().log_start;
                // The rename is step 3: from its sync on, the new log start is visible.
                assert_eq!(start, if fail_at <= 3 { 1 } else { upto }, "{at}");
                assert_eq!(
                    seen,
                    (start..=u64::from(RECORDS)).collect::<Vec<_>>(),
                    "{at}"
                );
                assert_released(copy.path(), start, &at);
                continue;
            }
            // The log lives on, and the next compaction starts by finishing this one.
            wal.finish_release().unwrap_or_else(|e| panic!("{at}: {e}"));
            let start = wal.log_state().log_start;
            assert_eq!(start, if fail_at <= 4 { 1 } else { upto }, "{at}");
            assert_released(dir.path(), start, &at);
            assert_eq!(
                LogState::read(&StdVfs, dir.path()).unwrap().log_start,
                start
            );
            let last = wal.append_blocking(vec![9; 40], None).unwrap().lsn;
            wal.close().unwrap();
            let (_wal, seen) = reopen(&vfs, dir.path()).unwrap_or_else(|e| panic!("{at}: {e}"));
            assert_eq!(seen, (start..=last).collect::<Vec<_>>(), "{at}");
        }
    }
}

/// A disk too full for the record is left as it was. Were the partial record kept, the
/// next compaction would have to write LOG_STATE before removing it, which needs space.
#[test]
fn a_record_that_cannot_be_written_is_not_left_behind() {
    let dir = tempfile::tempdir().unwrap();
    let vfs = StepVfs::default();
    let (wal, sealed) = filled(dir.path(), &vfs);
    vfs.1.store(true, Ordering::SeqCst);
    assert!(matches!(
        wal.record_release(&sealed[..DEAD]),
        Err(WalError::Io(e)) if e.kind() == io::ErrorKind::StorageFull
    ));
    let upto = sealed[DEAD].first_lsn;
    assert!(!record(dir.path(), upto).exists());
    assert_eq!(wal.finish_release().unwrap(), 0, "nothing to clean up");
    vfs.1.store(false, Ordering::SeqCst);
    assert_eq!(wal.record_release(&sealed[..DEAD]).unwrap(), upto);
}

/// The disk fills between the record and the log start. The record goes without another
/// write, because LOG_STATE still names the current log start.
#[test]
fn a_record_is_removed_from_a_full_disk_when_the_log_start_never_moved() {
    let dir = tempfile::tempdir().unwrap();
    let vfs = StepVfs::default();
    let (wal, sealed) = filled(dir.path(), &vfs);
    let upto = wal.record_release(&sealed[..DEAD]).unwrap();
    vfs.arm(Some(0)); // LOG_STATE.tmp's sync
    assert!(wal.set_log_start(upto).is_err());
    vfs.arm(None);
    vfs.1.store(true, Ordering::SeqCst);
    assert_eq!(wal.finish_release().unwrap(), 0);
    assert_eq!(vfs.steps(), [Step::SyncDir, Step::Forget]);
    assert_released(dir.path(), 1, "full disk");
}

/// Failing to read the record is not damage: the open fails with the I/O error. Once the
/// segments it covers are gone nothing needs it, and it is removed unread.
#[test]
fn an_unreadable_record_is_an_io_error_only_while_a_segment_needs_it() {
    let dir = tempfile::tempdir().unwrap();
    let (sealed, upto) = released(dir.path());
    let vfs = StepVfs::default();
    vfs.1.store(true, Ordering::SeqCst);
    let result = reopen(&vfs, dir.path());
    assert!(matches!(result, Err(WalError::Io(_))), "{:?}", result.err());
    drop(result);
    for seg in &sealed[..DEAD] {
        std::fs::remove_file(segment(dir.path(), seg)).unwrap();
    }
    let (_wal, seen) = reopen(&vfs, dir.path()).unwrap();
    assert_eq!(seen, (upto..=u64::from(RECORDS)).collect::<Vec<_>>());
    assert_released(dir.path(), upto, "unread");
}

/// The same in a live log: the segments went, their directory sync failed, and the record
/// can no longer be read. Nothing needs it, so the next compaction is not refused.
#[test]
fn an_unreadable_record_does_not_block_a_live_log_whose_segments_are_gone() {
    let dir = tempfile::tempdir().unwrap();
    let vfs = StepVfs::default();
    let (wal, sealed) = filled(dir.path(), &vfs);
    let upto = wal.record_release(&sealed[..DEAD]).unwrap();
    wal.set_log_start(upto).unwrap();
    vfs.1.store(true, Ordering::SeqCst);
    assert!(matches!(wal.finish_release(), Err(WalError::Io(_))));
    assert!(segment(dir.path(), &sealed[0]).exists(), "still needed");
    vfs.1.store(false, Ordering::SeqCst);
    vfs.arm(Some(DEAD)); // The sync after the unlinks.
    assert!(wal.finish_release().is_err());
    vfs.1.store(true, Ordering::SeqCst);
    vfs.arm(None);
    assert_eq!(wal.finish_release().unwrap(), 0);
    assert_eq!(vfs.steps(), [Step::SyncDir, Step::Forget]);
    assert_released(dir.path(), upto, "live");
}

/// An open that refuses because segments are missing keeps the record: with LOG_STATE
/// restored, it proves that they were released.
#[test]
fn a_refused_open_keeps_the_release_record() {
    let dir = tempfile::tempdir().unwrap();
    let (sealed, upto) = released(dir.path());
    std::fs::remove_file(segment(dir.path(), &sealed[0])).unwrap();
    let state = dir.path().join("LOG_STATE");
    let bytes = std::fs::read(&state).unwrap();
    std::fs::remove_file(&state).unwrap();
    let vfs = StepVfs::default();
    let err = reopen(&vfs, dir.path()).err().expect("must refuse");
    assert!(err.to_string().contains("are missing"), "{err}");
    assert!(record(dir.path(), upto).exists());
    std::fs::write(&state, bytes).unwrap();
    let (_wal, seen) = reopen(&vfs, dir.path()).unwrap();
    assert_eq!(seen, (upto..=u64::from(RECORDS)).collect::<Vec<_>>());
    assert_released(dir.path(), upto, "restored");
}

/// LOG_STATE may already name the new log start although moving it failed. Its record can
/// then be neither discarded nor written again, only finished.
#[test]
fn a_record_that_log_state_may_need_cannot_be_discarded_or_replaced() {
    let dir = tempfile::tempdir().unwrap();
    let vfs = StepVfs::default();
    let (wal, sealed) = filled(dir.path(), &vfs);
    let upto = wal.record_release(&sealed[..DEAD]).unwrap();
    vfs.arm(Some(2)); // SyncState, RenameState, then the directory sync.
    assert!(wal.set_log_start(upto).is_err());
    let before = std::fs::read(record(dir.path(), upto)).unwrap();
    for result in [
        wal.discard_release(upto),
        wal.record_release(&sealed[..DEAD]).map(|_| ()),
    ] {
        assert!(matches!(result, Err(WalError::CompactionRefused(_))));
        assert_eq!(std::fs::read(record(dir.path(), upto)).unwrap(), before);
    }
    wal.finish_release().unwrap();
    assert_eq!(wal.record_release(&sealed[..DEAD]).unwrap(), upto);
    wal.discard_release(upto).unwrap();
}

/// Putting the current log start back can fail at its directory sync too. LOG_STATE then
/// names the right log start, but the disk may not, so the next attempt syncs the
/// directory before the record goes.
#[test]
fn a_record_waits_for_a_directory_sync_after_the_log_start_was_put_back() {
    let dir = tempfile::tempdir().unwrap();
    let vfs = StepVfs::default();
    let (wal, sealed) = filled(dir.path(), &vfs);
    let upto = wal.record_release(&sealed[..DEAD]).unwrap();
    vfs.arm(Some(2)); // SyncState, RenameState, then the directory sync.
    assert!(wal.set_log_start(upto).is_err());
    vfs.arm(Some(2));
    assert!(wal.finish_release().is_err());
    assert!(record(dir.path(), upto).exists());
    assert_eq!(LogState::read(&StdVfs, dir.path()).unwrap().log_start, 1);
    vfs.arm(None);
    assert_eq!(wal.finish_release().unwrap(), 0);
    assert_eq!(vfs.steps(), [Step::SyncDir, Step::Forget]);
    assert_released(dir.path(), 1, "put back");
}

/// LOG_STATE's rename succeeded but its sync did not, so the disk may name either log
/// start. The record proving the new one goes only after the old one is durable again.
#[test]
fn an_abandoned_record_goes_only_after_the_current_log_start_is_durable() {
    let dir = tempfile::tempdir().unwrap();
    let vfs = StepVfs::default();
    let (wal, sealed) = filled(dir.path(), &vfs);
    let upto = wal.record_release(&sealed[..DEAD]).unwrap();
    vfs.arm(Some(2)); // SyncState, RenameState, then the directory sync.
    assert!(wal.set_log_start(upto).is_err());
    assert_eq!(LogState::read(&StdVfs, dir.path()).unwrap().log_start, upto);
    vfs.arm(None);
    assert_eq!(wal.finish_release().unwrap(), 0);
    assert_eq!(
        vfs.steps(),
        [
            Step::SyncState,
            Step::RenameState,
            Step::SyncDir,
            Step::Forget
        ]
    );
    assert_eq!(wal.log_state().log_start, 1);
    assert_released(dir.path(), 1, "abandoned");
}

/// A release that never moved the log start can be undone; one that did cannot.
#[test]
fn only_an_uncommitted_release_can_be_discarded() {
    let dir = tempfile::tempdir().unwrap();
    let vfs = StepVfs::default();
    let (wal, sealed) = filled(dir.path(), &vfs);
    let upto = wal.record_release(&sealed[..DEAD]).unwrap();
    wal.discard_release(upto).unwrap();
    assert_released(dir.path(), 1, "discarded");
    // Without its record, a segment with live frames is not released.
    let err = wal.set_log_start(upto).unwrap_err();
    assert!(err.to_string().contains("live frame"), "{err}");
    let upto = wal.record_release(&sealed[..DEAD]).unwrap();
    wal.set_log_start(upto).unwrap();
    assert!(matches!(
        wal.discard_release(upto),
        Err(WalError::CompactionRefused(_))
    ));
    assert!(record(dir.path(), upto).exists());
}

/// Only the oldest sealed segments, exactly as listed, can be recorded.
#[test]
fn a_release_of_anything_but_the_oldest_sealed_segments_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let (wal, sealed) = filled(dir.path(), &StepVfs::default());
    let last = *sealed.last().unwrap();
    let active = SealedSegment {
        first_lsn: last.next_lsn,
        next_lsn: u64::from(RECORDS) + 1,
        len: 0,
    };
    let mut with_active = sealed.clone();
    with_active.push(active);
    let mut short = sealed[0];
    short.next_lsn -= 1;
    let mut resized = sealed[0];
    resized.len += 1;
    for (what, dead) in [
        ("nothing", vec![]),
        ("not the oldest", vec![sealed[1]]),
        ("a gap", vec![sealed[0], sealed[2]]),
        ("the active segment", with_active),
        ("part of a segment", vec![short]),
        ("a changed segment", vec![resized]),
    ] {
        let result = wal.record_release(&dead);
        assert!(
            matches!(result, Err(WalError::CompactionRefused(_))),
            "{what}: {result:?}"
        );
    }
    assert_released(dir.path(), 1, "refused");
    let stream = tempfile::tempdir().unwrap();
    let mut o = opts();
    o.front_release = FrontRelease::Retention;
    let (wal, _) = Wal::open(Arc::new(StdVfs), stream.path(), o, 1, &mut |_, _, _| Ok(())).unwrap();
    for i in 0..RECORDS {
        wal.append_blocking(vec![i; 40], None).unwrap();
    }
    let sealed = wal.sealed_segments().unwrap();
    assert!(matches!(
        wal.record_release(&sealed[..1]),
        Err(WalError::CompactionRefused(_))
    ));
}

/// A segment with live frames below the log start is refused unless a valid record covers
/// all of it, and a covered one is still checked for damage. A refusal removes nothing.
#[test]
fn recovery_refuses_live_segments_without_a_valid_record() {
    type Damage = fn(&Path, &[SealedSegment], Lsn);
    let cases: [(&str, Damage); 9] = [
        ("it has no release record", |dir, _, upto| {
            std::fs::remove_file(record(dir, upto)).unwrap();
        }),
        // Proves another release, not this one.
        ("it has no release record", |dir, sealed, upto| {
            std::fs::rename(record(dir, upto), record(dir, sealed[DEAD + 1].first_lsn)).unwrap();
        }),
        ("release record starts at LSN", |dir, sealed, upto| {
            let from = sealed[1].first_lsn;
            write_file(&record(dir, upto), from, elided(from..upto));
        }),
        ("record is not valid", |dir, _, upto| {
            write_file(&record(dir, upto), 1, elided(1..upto - 1));
        }),
        ("record is not valid", |dir, _, upto| {
            write_file(&record(dir, upto), 1, elided(1..upto + 1));
        }),
        ("record holds a live frame", |dir, _, upto| {
            let live = elided(1..upto).map(|(l, k)| (l, if l == 2 { FrameKind::Batch } else { k }));
            write_file(&record(dir, upto), 1, live);
        }),
        ("record is not valid", |dir, _, upto| {
            let path = record(dir, upto);
            let mut bytes = std::fs::read(&path).unwrap();
            let last = bytes.len() - 1;
            bytes[last] ^= 1;
            std::fs::write(&path, bytes).unwrap();
        }),
        ("record is not valid", |dir, _, upto| {
            std::fs::write(record(dir, upto), b"").unwrap();
        }),
        // The record is good; a segment it covers is damaged.
        ("in a sealed segment", |dir, sealed, _| {
            let path = segment(dir, &sealed[1]);
            let mut bytes = std::fs::read(&path).unwrap();
            let last = bytes.len() - 1;
            bytes[last] ^= 1;
            std::fs::write(&path, bytes).unwrap();
        }),
    ];
    for (i, (reason, damage)) in cases.into_iter().enumerate() {
        let dir = tempfile::tempdir().unwrap();
        let (sealed, upto) = released(dir.path());
        damage(dir.path(), &sealed, upto);
        let files = || {
            let mut f: Vec<_> = std::fs::read_dir(dir.path())
                .unwrap()
                .map(|e| e.unwrap().file_name())
                .collect();
            f.sort();
            f
        };
        let before = files();
        let err = reopen(&StepVfs::default(), dir.path())
            .err()
            .unwrap_or_else(|| panic!("case {i}: must refuse"));
        assert!(
            matches!(&err, WalError::CorruptSegment { reason: why, .. } if why.contains(reason)),
            "case {i}: {err}"
        );
        assert_eq!(files(), before, "case {i}");
    }
}
