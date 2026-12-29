//! The `Wal` side of compaction (Task 2.15): replacing a sealed segment, removing fully
//! elided ones from the front, stale locations (`Moved`), and a log that starts after
//! LSN 1. The storage-level behaviour is in `crates/prkdb/tests/compaction_test.rs` and
//! `crates/prkdb-verify/tests/power_loss.rs`.

use prkdb_core::vfs::{LockGuard, OpenMode, StdVfs, Vfs, VfsFile};
use prkdb_core::wal::frame::{encode_frame, FrameKind};
use prkdb_core::wal::segment::{parse_segment_file_name, write_segment_header, SEGMENT_HEADER_LEN};
use prkdb_core::wal::{
    FrontRelease, Lsn, RecordLoc, SealedSegment, SyncMode, Wal, WalError, WalOptions,
};
use std::io;
use std::path::{Path, PathBuf};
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
        append_kind: prkdb_core::wal::frame::FrameKind::Batch,
        lsn_limit: None,
    }
}

fn open(dir: &Path) -> (Wal, Vec<(RecordLoc, FrameKind)>) {
    let mut seen = Vec::new();
    let (wal, _) = Wal::open(Arc::new(StdVfs), dir, opts(), 1, &mut |loc, kind, _| {
        seen.push((loc, kind));
        Ok(())
    })
    .unwrap();
    (wal, seen)
}

/// A log of `n` 40-byte records over 512-byte segments; returns every record's location.
fn filled(dir: &Path, n: u8) -> (Wal, Vec<RecordLoc>) {
    let (wal, _) = open(dir);
    let locs = (0..n)
        .map(|i| wal.append_blocking(vec![i; 40], None).unwrap())
        .collect();
    (wal, locs)
}

/// Writes a replacement for `seg` next to it: `keep(lsn)` frames copied, the rest elided.
fn rewrite(wal: &Wal, seg: &SealedSegment, keep: impl Fn(Lsn) -> bool) -> PathBuf {
    let mut frames: Vec<(Lsn, Vec<u8>)> = Vec::new();
    wal.scan_sealed(seg.first_lsn, &mut |loc, _, payload| {
        frames.push((loc.lsn, payload.to_vec()));
        Ok(())
    })
    .unwrap();
    let path = wal
        .segment_path(seg.first_lsn)
        .with_extension("wal.compact");
    let file = StdVfs.create(&path).unwrap();
    write_segment_header(&*file, seg.first_lsn).unwrap();
    let mut buf = Vec::new();
    for (lsn, payload) in frames {
        if keep(lsn) {
            encode_frame(&mut buf, lsn, FrameKind::Batch, &payload);
        } else {
            encode_frame(&mut buf, lsn, FrameKind::Elided, &[]);
        }
    }
    file.write_at(SEGMENT_HEADER_LEN, &buf).unwrap();
    file.sync_data().unwrap();
    path
}

/// A replaced segment keeps its LSN range; a location from before the swap is `Moved`
/// (not corruption), the new one reads; a wrong location in a segment compaction never
/// touched is still `CorruptSegment`.
#[test]
fn a_replaced_segment_reads_at_new_locations_and_old_ones_are_moved() {
    let dir = tempfile::tempdir().unwrap();
    let (wal, locs) = filled(dir.path(), 40);
    let sealed = wal.sealed_segments().unwrap();
    assert!(sealed.len() >= 3, "{sealed:?}");
    let seg = sealed[0];
    let last_in_seg = seg.next_lsn - 1;
    let path = rewrite(&wal, &seg, |lsn| lsn == last_in_seg);

    let old = locs[(last_in_seg - 1) as usize];
    let new = RecordLoc {
        offset: SEGMENT_HEADER_LEN + 17 * (last_in_seg - seg.first_lsn),
        ..old
    };
    wal.replace_segment(seg.first_lsn, &path).unwrap();
    assert!(!path.exists(), "the rewrite was renamed into place");
    assert_eq!(wal.segment_generation(seg.first_lsn), Some(1));
    assert_eq!(wal.read(new).unwrap(), vec![(last_in_seg - 1) as u8; 40]);
    // Until the caller's index has moved, a location from before the swap reads the
    // replaced file (the index update runs outside the segments lock).
    assert_eq!(wal.read(old).unwrap(), vec![(last_in_seg - 1) as u8; 40]);
    assert_eq!(wal.read(locs[0]).unwrap(), vec![0u8; 40]);
    wal.release_replaced(seg.first_lsn);
    assert!(
        matches!(wal.read(old), Err(WalError::Moved { .. })),
        "{:?}",
        wal.read(old)
    );
    // An elided record's old location is stale too.
    assert!(matches!(wal.read(locs[0]), Err(WalError::Moved { .. })));

    let untouched = locs[(sealed[1].first_lsn - 1) as usize];
    let wrong = RecordLoc {
        offset: untouched.offset + 1,
        ..untouched
    };
    assert_eq!(wal.segment_generation(sealed[1].first_lsn), Some(0));
    assert!(
        matches!(wal.read(wrong), Err(WalError::CorruptSegment { .. })),
        "{:?}",
        wal.read(wrong)
    );
    // Same LSN and offset, wrong length: not the frame asked for.
    let short = RecordLoc {
        payload_len: 39,
        ..untouched
    };
    assert!(matches!(
        wal.read(short),
        Err(WalError::CorruptSegment { .. })
    ));
    wal.close().unwrap();

    // Reopen: the rewritten segment is an ordinary segment, frames and all.
    let (wal, seen) = open(dir.path());
    assert_eq!(seen.len(), 40, "every LSN is still there");
    let elided = seen
        .iter()
        .filter(|(_, kind)| *kind == FrameKind::Elided)
        .count() as u64;
    assert_eq!(elided, seg.next_lsn - seg.first_lsn - 1);
    assert_eq!(wal.read(new).unwrap(), vec![(last_in_seg - 1) as u8; 40]);
    assert_eq!(wal.next_lsn(), 41);
}

/// Fully elided leading segments are removed; the log then starts later, reopens, keeps
/// its LSNs, and never reuses one. Removing a segment with a live frame, or the active
/// one, is refused.
#[test]
fn fully_elided_leading_segments_are_removed_and_the_log_starts_later() {
    let dir = tempfile::tempdir().unwrap();
    let (wal, locs) = filled(dir.path(), 40);
    let sealed = wal.sealed_segments().unwrap();
    let (first, second) = (sealed[0], sealed[1]);

    let refused = wal.set_log_start(first.next_lsn);
    assert!(
        matches!(refused, Err(WalError::CompactionRefused(_))),
        "a segment with live frames: {refused:?}"
    );

    for seg in [first, second] {
        let path = rewrite(&wal, &seg, |_| false);
        wal.replace_segment(seg.first_lsn, &path).unwrap();
    }
    let early = wal.remove_leading_segments(second.next_lsn);
    assert!(
        matches!(early, Err(WalError::CompactionRefused(_))),
        "removal needs the durable log start moved first: {early:?}"
    );
    wal.set_log_start(second.next_lsn).unwrap();
    assert_eq!(wal.log_state().log_start, second.next_lsn);
    assert_eq!(wal.remove_leading_segments(second.next_lsn).unwrap(), 2);
    assert_eq!(wal.segments()[0], second.next_lsn);
    assert!(!wal.segment_path(first.first_lsn).exists());
    assert!(
        matches!(wal.read(locs[0]), Err(WalError::Moved { .. })),
        "a location in a removed segment is stale"
    );
    let active = *wal.segments().last().unwrap();
    let refused = wal.set_log_start(active + 1);
    assert!(
        matches!(refused, Err(WalError::CompactionRefused(_))),
        "the active segment is never removed: {refused:?}"
    );
    wal.close().unwrap();

    let (wal, seen) = open(dir.path());
    assert_eq!(seen.first().unwrap().0.lsn, second.next_lsn);
    assert_eq!(seen.last().unwrap().0.lsn, 40);
    assert_eq!(wal.append_blocking(b"next".to_vec(), None).unwrap().lsn, 41);
}

/// A replacement whose LSN range differs from the segment's, or the active segment, is
/// refused and changes nothing.
#[test]
fn a_mismatched_replacement_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let (wal, locs) = filled(dir.path(), 40);
    let seg = wal.sealed_segments().unwrap()[0];

    // One frame short.
    let path = wal
        .segment_path(seg.first_lsn)
        .with_extension("wal.compact");
    let file = StdVfs.create(&path).unwrap();
    write_segment_header(&*file, seg.first_lsn).unwrap();
    let mut buf = Vec::new();
    for lsn in seg.first_lsn..seg.next_lsn - 1 {
        encode_frame(&mut buf, lsn, FrameKind::Elided, &[]);
    }
    file.write_at(SEGMENT_HEADER_LEN, &buf).unwrap();
    let refused = wal.replace_segment(seg.first_lsn, &path);
    assert!(
        matches!(refused, Err(WalError::CompactionRefused(_))),
        "{refused:?}"
    );
    assert_eq!(wal.segment_generation(seg.first_lsn), Some(0));
    assert_eq!(wal.read(locs[0]).unwrap(), vec![0u8; 40]);

    let active = *wal.segments().last().unwrap();
    let refused = wal.replace_segment(active, &path);
    assert!(
        matches!(refused, Err(WalError::CompactionRefused(_))),
        "{refused:?}"
    );
}

/// A log that starts after LSN 1 still refuses a gap between later segments.
#[test]
fn a_gap_after_the_first_segment_is_still_corruption() {
    let dir = tempfile::tempdir().unwrap();
    let (wal, _) = filled(dir.path(), 40);
    let sealed = wal.sealed_segments().unwrap();
    wal.close().unwrap();
    std::fs::remove_file(dir.path().join(format!("{:020}.wal", sealed[1].first_lsn))).unwrap();
    let err = Wal::open(Arc::new(StdVfs), dir.path(), opts(), 1, &mut |_, _, _| {
        Ok(())
    })
    .err()
    .expect("a missing middle segment must refuse to open");
    assert!(
        matches!(err, WalError::CorruptSegment { ref reason, .. } if reason.contains("does not continue")),
        "{err}"
    );
}

/// A crash between moving the log start and removing the released segments leaves them on
/// disk: the next open recognises them (fully elided, before the log start), removes them,
/// and opens.
#[test]
fn released_segments_left_by_a_crash_are_removed_on_open() {
    let dir = tempfile::tempdir().unwrap();
    let (wal, _) = filled(dir.path(), 40);
    let first = wal.sealed_segments().unwrap()[0];
    let path = rewrite(&wal, &first, |_| false);
    wal.replace_segment(first.first_lsn, &path).unwrap();
    wal.set_log_start(first.next_lsn).unwrap();
    wal.close().unwrap(); // "crash" before remove_leading_segments
    assert!(wal_path(dir.path(), first.first_lsn).exists());

    let (wal, seen) = open(dir.path());
    assert!(!wal_path(dir.path(), first.first_lsn).exists());
    assert_eq!(seen.first().unwrap().0.lsn, first.next_lsn);
    assert_eq!(wal.log_state().log_start, first.next_lsn);
}

/// A segment before the log start that still holds a live frame is not something
/// compaction released: corruption, refused.
#[test]
fn a_live_segment_before_the_log_start_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let (wal, _) = filled(dir.path(), 40);
    let second = wal.sealed_segments().unwrap()[1];
    wal.close().unwrap();
    prkdb_core::wal::LogState {
        log_start: second.first_lsn,
        deletes_compacted_through: 0,
    }
    .write(&StdVfs, dir.path())
    .unwrap();
    let err = Wal::open(Arc::new(StdVfs), dir.path(), opts(), 1, &mut |_, _, _| {
        Ok(())
    })
    .err()
    .expect("refused");
    assert!(matches!(err, WalError::CorruptSegment { .. }), "{err}");
}

fn wal_path(dir: &Path, first: Lsn) -> PathBuf {
    dir.join(format!("{first:020}.wal"))
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Step {
    Remove(Lsn),
    SyncDir,
}

/// Records `remove` and `sync_dir` once armed, and can fail the nth one.
#[derive(Clone, Default)]
struct StepVfs(Arc<Mutex<StepState>>);

#[derive(Default)]
struct StepState {
    armed: bool,
    steps: Vec<Step>,
    fail_at: Option<usize>,
}

impl StepVfs {
    fn arm(&self, fail_at: Option<usize>) {
        *self.0.lock().unwrap() = StepState {
            armed: true,
            steps: Vec::new(),
            fail_at,
        };
    }
    fn steps(&self) -> Vec<Step> {
        self.0.lock().unwrap().steps.clone()
    }
    fn record(&self, step: Step) -> io::Result<()> {
        let mut state = self.0.lock().unwrap();
        if !state.armed {
            return Ok(());
        }
        let at = state.steps.len();
        state.steps.push(step);
        if state.fail_at == Some(at) {
            return Err(io::Error::other("injected release failure"));
        }
        Ok(())
    }
}

impl Vfs for StepVfs {
    fn open(&self, p: &Path, m: OpenMode) -> io::Result<Arc<dyn VfsFile>> {
        StdVfs.open(p, m)
    }
    fn create(&self, p: &Path) -> io::Result<Arc<dyn VfsFile>> {
        StdVfs.create(p)
    }
    fn rename(&self, a: &Path, b: &Path) -> io::Result<()> {
        StdVfs.rename(a, b)
    }
    fn remove(&self, p: &Path) -> io::Result<()> {
        if let Some(lsn) = p
            .file_name()
            .and_then(|n| n.to_str())
            .and_then(parse_segment_file_name)
        {
            self.record(Step::Remove(lsn))?;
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
        self.record(Step::SyncDir)?;
        StdVfs.sync_dir(d)
    }
    fn lock_exclusive(&self, p: &Path) -> io::Result<Box<dyn LockGuard>> {
        StdVfs.lock_exclusive(p)
    }
}

/// A log whose first `released` segments are fully elided and below the durable log
/// start, but still on disk. Returns their first LSNs and the log start.
fn released_prefix(dir: &Path, vfs: &StepVfs, released: usize) -> (Wal, Vec<Lsn>, Lsn) {
    released_prefix_with(dir, vfs, released, opts())
}

fn released_prefix_with(
    dir: &Path,
    vfs: &StepVfs,
    released: usize,
    opts: WalOptions,
) -> (Wal, Vec<Lsn>, Lsn) {
    let (wal, _) = Wal::open(Arc::new(vfs.clone()), dir, opts, 1, &mut |_, _, _| Ok(())).unwrap();
    for i in 0..60u8 {
        wal.append_blocking(vec![i; 40], None).unwrap();
    }
    let sealed = wal.sealed_segments().unwrap();
    assert!(sealed.len() > released, "{sealed:?}");
    for seg in &sealed[..released] {
        let path = rewrite(&wal, seg, |_| false);
        wal.replace_segment(seg.first_lsn, &path).unwrap();
    }
    let upto = sealed[released].first_lsn;
    wal.set_log_start(upto).unwrap();
    let firsts = sealed[..released].iter().map(|s| s.first_lsn).collect();
    (wal, firsts, upto)
}

/// The log start is durable before any removal, so the removals only reclaim space. One
/// directory sync covers them all: a sync per segment made every compaction compete with
/// the writer's own syncs once per released segment, and held a shutdown for as long.
#[test]
fn releasing_segments_syncs_the_directory_once_after_the_last_removal() {
    let dir = tempfile::tempdir().unwrap();
    let vfs = StepVfs::default();
    let (wal, firsts, upto) = released_prefix(dir.path(), &vfs, 4);
    vfs.arm(None);
    assert_eq!(wal.remove_leading_segments(upto).unwrap(), 4);
    let mut expected: Vec<_> = firsts.iter().copied().map(Step::Remove).collect();
    expected.push(Step::SyncDir);
    assert_eq!(vfs.steps(), expected);
    assert_eq!(wal.segments().first(), Some(&upto));
    // Nothing left to release: no removal, so no sync either.
    vfs.arm(None);
    assert_eq!(wal.remove_leading_segments(upto).unwrap(), 0);
    assert_eq!(vfs.steps(), []);
}

/// A failed removal still syncs the ones before it and reports the failure; a failed
/// sync is reported. Either way the log keeps working and a reopen finishes the release.
#[test]
fn a_failed_release_reports_the_error_and_a_reopen_finishes_it() {
    for (fail_at, removed) in [(0, 0), (2, 2), (4, 4)] {
        let dir = tempfile::tempdir().unwrap();
        let vfs = StepVfs::default();
        let (wal, firsts, upto) = released_prefix(dir.path(), &vfs, 4);
        vfs.arm(Some(fail_at));
        let err = wal.remove_leading_segments(upto).unwrap_err();
        assert!(
            err.to_string().contains("injected release failure"),
            "{err}"
        );
        let mut expected: Vec<_> = firsts.iter().copied().map(Step::Remove).collect();
        expected.truncate(fail_at + 1);
        if removed > 0 {
            expected.push(Step::SyncDir);
        }
        assert_eq!(vfs.steps(), expected, "fail_at {fail_at}");
        assert_eq!(
            wal.segments().first(),
            Some(firsts.get(removed).unwrap_or(&upto)),
            "fail_at {fail_at}"
        );
        let last = wal.append_blocking(vec![9; 40], None).unwrap();
        wal.close().unwrap();
        let (wal, seen) = open(dir.path());
        assert_eq!(wal.segments().first(), Some(&upto));
        assert_eq!(seen.first().unwrap().0.lsn, upto);
        assert_eq!(seen.last().unwrap().0.lsn, last.lsn);
    }
}

/// Unlinks that were not yet synced can persist in any combination, so a crash during a
/// release may leave any subset of the released segments, gaps included.
#[test]
fn every_subset_of_released_segments_is_recovered() {
    for front_release in [FrontRelease::ElidedOnly, FrontRelease::Retention] {
        every_subset_is_recovered(front_release);
    }
}

fn every_subset_is_recovered(front_release: FrontRelease) {
    let opts = || WalOptions {
        front_release,
        ..opts()
    };
    let mut clean_open = 0;
    for kept in 0..1u32 << 4 {
        let dir = tempfile::tempdir().unwrap();
        let vfs = StepVfs::default();
        let (wal, firsts, upto) = released_prefix_with(dir.path(), &vfs, 4, opts());
        wal.close().unwrap();
        for (i, first) in firsts.iter().enumerate() {
            if kept & (1 << i) == 0 {
                std::fs::remove_file(wal_path(dir.path(), *first)).unwrap();
            }
        }
        vfs.arm(None);
        let mut seen = Vec::new();
        let (wal, _) = Wal::open(
            Arc::new(vfs.clone()),
            dir.path(),
            opts(),
            1,
            &mut |loc, _, _| {
                seen.push(loc.lsn);
                Ok(())
            },
        )
        .unwrap_or_else(|e| panic!("kept {kept:04b}: {e}"));
        assert_eq!(seen, (upto..=60).collect::<Vec<_>>(), "kept {kept:04b}");
        assert_eq!(wal.segments().first(), Some(&upto), "kept {kept:04b}");
        assert!(firsts.iter().all(|f| !wal_path(dir.path(), *f).exists()));
        // The log start may have been read from a rename no sync covers yet, so the
        // directory is synced before the first unlink. One more sync covers them all.
        // Without a leftover, the open costs nothing extra.
        let steps = vfs.steps();
        if kept == 0 {
            clean_open = steps.len();
            continue;
        }
        let leftovers = kept.count_ones() as usize;
        assert_eq!(steps.len(), clean_open + leftovers + 2, "{steps:?}");
        let start = steps
            .iter()
            .position(|s| matches!(s, Step::Remove(_)))
            .expect("a leftover was removed");
        assert_eq!(steps[start - 1], Step::SyncDir, "{steps:?}");
        assert!(steps[start..start + leftovers]
            .iter()
            .all(|s| matches!(s, Step::Remove(_))));
        assert_eq!(steps[start + leftovers], Step::SyncDir, "{steps:?}");
    }
}

/// Accepting a gap must not accept a leftover that compaction never released: a live
/// frame, a damaged file, or LSNs that run into the next segment or past the log start.
/// Every refusal leaves all the files alone.
#[test]
fn a_gap_does_not_excuse_an_unreleased_leftover() {
    let elided = |lsns: std::ops::Range<Lsn>| {
        let mut buf = Vec::new();
        for lsn in lsns {
            encode_frame(&mut buf, lsn, FrameKind::Elided, &[]);
        }
        buf
    };
    type Damage<'a> = Box<dyn Fn(Lsn, Lsn, Lsn) -> Vec<u8> + 'a>;
    let cases: [(&str, bool, Damage<'_>); 4] = [
        (
            "live frame",
            false,
            Box::new(|first, _, _| {
                let mut buf = Vec::new();
                encode_frame(&mut buf, first, FrameKind::Batch, b"live");
                buf
            }),
        ),
        (
            "sealed segment",
            false,
            Box::new(|first, next, _| {
                let mut buf = elided(first..next);
                buf.pop();
                buf
            }),
        ),
        (
            "next segment",
            false,
            Box::new(|first, next, _| elided(first..next + 1)),
        ),
        (
            "next segment",
            true,
            Box::new(|first, _, upto| elided(first..upto + 1)),
        ),
    ];
    for (reason, to_log_start, frames) in cases {
        let dir = tempfile::tempdir().unwrap();
        let (wal, firsts, upto) = released_prefix(dir.path(), &StepVfs::default(), 4);
        wal.close().unwrap();
        // Segment 1 is gone; segment 2 was never released as it stands.
        std::fs::remove_file(wal_path(dir.path(), firsts[1])).unwrap();
        if to_log_start {
            // Nothing but the log start itself follows segment 2.
            std::fs::remove_file(wal_path(dir.path(), firsts[3])).unwrap();
        }
        let path = wal_path(dir.path(), firsts[2]);
        let file = StdVfs.create(&path).unwrap();
        write_segment_header(&*file, firsts[2]).unwrap();
        file.write_at(SEGMENT_HEADER_LEN, &frames(firsts[2], firsts[3], upto))
            .unwrap();
        let err = Wal::open(Arc::new(StdVfs), dir.path(), opts(), 1, &mut |_, _, _| {
            Ok(())
        })
        .err()
        .unwrap_or_else(|| panic!("{reason}: must refuse"));
        assert!(
            matches!(&err, WalError::CorruptSegment { path: at, reason: why, .. }
                if *at == path && why.contains(reason)),
            "{reason}: {err}"
        );
        assert!(wal_path(dir.path(), firsts[0]).exists(), "{reason}");
        assert!(path.exists(), "{reason}");
    }
}
