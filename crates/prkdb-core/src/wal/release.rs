//! Release records: proof that compaction released a run of dead segments it did not
//! rewrite (STO-34).
//!
//! Compaction used to replace each fully dead segment with an all-elided copy before
//! removing it, so that recovery could tell a released segment from one that a wrong log
//! start would lose: only an elided one may be removed. That costs two syncs per segment.
//! A release record gives recovery the same proof for the whole run with one file.
//!
//! The record is a segment file in the ordinary format, holding one `Elided` frame for
//! every LSN from the first released segment up to the new log start. It is named
//! `{log_start:020}.released.wal.compact`, so `Wal::open` never reads it as a segment, and
//! a build that does not know it removes it as an unused compaction rewrite.
//!
//! Order: the record is durable before `LOG_STATE.log_start` moves, and it is removed only
//! once the removal of every segment it covers is durable. A segment with live frames
//! below the log start is therefore either covered by a valid record, or not released.

use crate::vfs::{OpenMode, Vfs};
use crate::wal::frame::{encode_frame, FrameKind, Lsn};
use crate::wal::segment::{
    scan_segment, stored_first_lsn, write_segment_header, SEGMENT_HEADER_LEN,
};
use crate::wal::WalError;
use std::path::{Path, PathBuf};

const SUFFIX: &str = ".released.wal.compact";
/// Records are written in chunks of about this many bytes.
const WRITE_CHUNK: usize = 1 << 20;

/// Where the record of the release that moved the log start to `log_start` lives.
pub(super) fn record_path(dir: &Path, log_start: Lsn) -> PathBuf {
    dir.join(format!("{log_start:020}{SUFFIX}"))
}

pub(super) fn is_record(path: &Path) -> bool {
    path.file_name()
        .and_then(|n| n.to_str())
        .is_some_and(|n| n.ends_with(SUFFIX))
}

/// Writes the record that `first..log_start` is released and makes it durable, name
/// included.
pub(super) fn write(vfs: &dyn Vfs, dir: &Path, first: Lsn, log_start: Lsn) -> Result<(), WalError> {
    let file = vfs.create(&record_path(dir, log_start))?;
    write_segment_header(&*file, first)?;
    let mut at = SEGMENT_HEADER_LEN;
    let mut buf = Vec::new();
    for lsn in first..log_start {
        encode_frame(&mut buf, lsn, FrameKind::Elided, &[]);
        if buf.len() >= WRITE_CHUNK {
            file.write_at(at, &buf)?;
            at += buf.len() as u64;
            buf.clear();
        }
    }
    file.write_at(at, &buf)?;
    file.sync_data()?;
    vfs.sync_dir(dir)?;
    Ok(())
}

/// The first LSN covered by the record of the release that moved the log start to
/// `log_start`; `None` without one. A record that is damaged, holds anything but elided
/// frames, or does not end exactly at `log_start` proves nothing: `CorruptSegment`.
pub(super) fn read(vfs: &dyn Vfs, dir: &Path, log_start: Lsn) -> Result<Option<Lsn>, WalError> {
    let path = record_path(dir, log_start);
    if !vfs.exists(&path)? {
        return Ok(None);
    }
    let file = vfs.open(&path, OpenMode::Read)?;
    let first = stored_first_lsn(&*file, &path)?;
    let scan = scan_segment(&*file, &path, first, &mut |loc, kind, _| {
        if kind == FrameKind::Elided {
            Ok(())
        } else {
            Err(WalError::CorruptSegment {
                path: path.clone(),
                offset: loc.offset,
                reason: format!("release record holds a live frame (lsn {})", loc.lsn),
            })
        }
    })?;
    super::log::check_whole(&path, &scan, log_start)?;
    Ok(Some(first))
}
