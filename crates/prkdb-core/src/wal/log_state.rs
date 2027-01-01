//! `LOG_STATE`: where the log starts and how far compaction has dropped deletes
//! (Task 2.15).
//!
//! Compaction removes fully elided segments from the front of the log, so the log may
//! start after LSN 1. Without a durable record of that start, a first segment deleted by
//! accident would be indistinguishable from one compaction removed, and the open would
//! silently lose its records. `LOG_STATE` records it, together with the change-stream
//! compaction floor (`deletes_compacted_through`): the highest LSN of a `Delete` op a
//! compaction dropped. A change-stream cursor below it may have missed that delete and must
//! resynchronise from a snapshot. Dropped puts need no floor: a consumer that misses an
//! overwritten put still sees the last write to its key, or a dropped delete the floor
//! covers.
//!
//! An absent file means `log_start = 1, deletes_compacted_through = 0` (a log never
//! compacted). It is not part of `FORMAT` or of the index checkpoints.
//!
//! # Layout (little-endian)
//!
//! ```text
//! magic                      b"PRKDBLGS"
//! version                    u32   2 (also reads 1)
//! log_start                  u64   first LSN of the log; every earlier segment was removed
//! deletes_compacted_through  u64   highest LSN of a delete compaction dropped; 0 = none
//! reserved                   u64   written 0; a reader refuses any other value
//! clean_close_lsn            u64   v2 only, exclusive synced prefix or 0 for active Fast
//! boundary_base              u32   v2 only, first session represented
//! count                      u32   v2 only
//! boundaries                 u64[] v2 only, recovered next LSN after each unclean Fast session
//! crc                        u32   CRC-32 (crc32fast) of every preceding byte
//! ```
//!
//! A reader checks the magic and the version first and then the length that version
//! has, so a later version's file is refused by its version number, never misread. The
//! reserved field lets version 1 grow a value whose zero means "absent" without a new
//! version.
//!
//! Written atomically through `Vfs`: `LOG_STATE.tmp` create → write → `sync_data` →
//! rename → `sync_dir`.

use crate::vfs::{OpenMode, Vfs};
use crate::wal::frame::Lsn;
use crate::wal::WalError;
use std::path::Path;

/// The file's name, in the log directory.
pub const LOG_STATE_FILE: &str = "LOG_STATE";
/// Its temp file while being replaced.
pub const LOG_STATE_TMP_FILE: &str = "LOG_STATE.tmp";

const MAGIC: [u8; 8] = *b"PRKDBLGS";
/// The version this build writes and reads.
pub const LOG_STATE_VERSION: u32 = 2;
/// `magic + version`: what a reader needs before it knows the rest of the layout.
const PREFIX_LEN: usize = 8 + 4;
/// The whole version-1 file.
const V1_LEN: usize = PREFIX_LEN + 8 + 8 + 8 + 4;
/// A file longer than this is not a `LOG_STATE` of any version; never read further.
const MAX_LEN: u64 = 4096;

/// The durable log state (see the module docs).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LogState {
    pub log_start: Lsn,
    pub deletes_compacted_through: Lsn,
}

impl Default for LogState {
    fn default() -> Self {
        LogState {
            log_start: 1,
            deletes_compacted_through: 0,
        }
    }
}

fn u64_at(bytes: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(bytes[at..at + 8].try_into().expect("8-byte slice"))
}

// Keep the public Copy projection inexpensive for the retention read path.
// Every on-disk update preserves the full restart history.
impl LogState {
    pub fn encode(&self) -> Vec<u8> {
        StateFile::clean(*self).encode()
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, String> {
        StateFile::decode(bytes).map(|state| state.log)
    }

    pub fn read(vfs: &dyn Vfs, dir: &Path) -> Result<Self, WalError> {
        StateFile::read(vfs, dir).map(|state| state.log)
    }

    pub fn write(&self, vfs: &dyn Vfs, dir: &Path) -> Result<(), WalError> {
        let mut state = StateFile::read(vfs, dir)?;
        state.log = *self;
        state.write(vfs, dir)
    }
}

const V2_LEN: usize = V1_LEN + 8 + 4 + 4;
const MAX_BOUNDARIES: usize = (MAX_LEN as usize - V2_LEN) / 8;

#[derive(Debug, PartialEq, Eq)]
pub(super) struct StateFile {
    pub log: LogState,
    clean_close_lsn: Lsn,
    restarts: Restarts,
}

/// Where each unclean Fast session ended. Only [`StateFile::begin`] adds to it, so it is
/// fixed once a log is open and its readers need no lock.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Restarts {
    boundary_base: u32,
    boundaries: Vec<Lsn>,
}

impl Restarts {
    pub fn session(&self) -> u64 {
        u64::from(self.boundary_base) + self.boundaries.len() as u64
    }

    pub fn diverged(&self, lsn: Lsn, session: u64) -> bool {
        if session > self.session() || session < u64::from(self.boundary_base) {
            return true;
        }
        // Recovery syncs the entire surviving prefix before publishing a new
        // session. Only the first subsequent boundary can be the lowest one.
        let index = (session - u64::from(self.boundary_base)) as usize;
        self.boundaries
            .get(index)
            .is_some_and(|&first| lsn >= first)
    }
}

impl StateFile {
    fn clean(log: LogState) -> Self {
        Self {
            log,
            clean_close_lsn: 1,
            restarts: Restarts {
                boundary_base: 0,
                boundaries: Vec::new(),
            },
        }
    }

    pub fn restarts(&self) -> &Restarts {
        &self.restarts
    }

    /// Check before repairing a torn tail. Damage to a known synced
    /// prefix must leave the original segment intact for recovery.
    pub fn check_recovery(&self, dir: &Path, next: Lsn) -> Result<(), WalError> {
        if self.restarts.boundaries.last().is_some_and(|&n| n > next) || self.clean_close_lsn > next
        {
            return Err(WalError::CorruptSegment {
                path: dir.join(LOG_STATE_FILE),
                offset: 0,
                reason: "recovered tail precedes a synced restart prefix".into(),
            });
        }
        Ok(())
    }

    pub fn begin(
        &mut self,
        vfs: &dyn Vfs,
        dir: &Path,
        next: Lsn,
        fast: bool,
    ) -> Result<(), WalError> {
        self.check_recovery(dir, next)?;
        if self.clean_close_lsn == 0 {
            self.restarts.boundaries.push(next);
        } else if !fast {
            // A previous recovery may have died between renaming its clean
            // boundary file and syncing the directory. Make the visible
            // history durable before allowing any refill of the recovered tail.
            if !self.restarts.boundaries.is_empty() {
                vfs.sync_dir(dir)?;
            }
            return Ok(());
        }
        // Reserve one boundary before admitting Fast writes. Never discard
        // old evidence to fit the file or prevent a final Durable recovery.
        if self.restarts.boundaries.len() > MAX_BOUNDARIES
            || (fast && self.restarts.boundaries.len() == MAX_BOUNDARIES)
        {
            return Err(WalError::Recovery(
                "LOG_STATE restart history full, Fast writes refused".into(),
            ));
        }
        self.clean_close_lsn = if fast { 0 } else { next };
        self.write(vfs, dir)
    }

    pub fn update_log(
        &mut self,
        next: LogState,
        vfs: &dyn Vfs,
        dir: &Path,
    ) -> Result<(), WalError> {
        let old = std::mem::replace(&mut self.log, next);
        if let Err(error) = self.write(vfs, dir) {
            self.log = old;
            return Err(error);
        }
        Ok(())
    }

    pub fn finish(&mut self, vfs: &dyn Vfs, dir: &Path, next: Lsn) -> Result<(), WalError> {
        self.clean_close_lsn = next;
        self.write(vfs, dir)
    }

    fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(V2_LEN + self.restarts.boundaries.len() * 8);
        out.extend_from_slice(&MAGIC);
        out.extend_from_slice(&LOG_STATE_VERSION.to_le_bytes());
        out.extend_from_slice(&self.log.log_start.to_le_bytes());
        out.extend_from_slice(&self.log.deletes_compacted_through.to_le_bytes());
        out.extend_from_slice(&0u64.to_le_bytes());
        out.extend_from_slice(&self.clean_close_lsn.to_le_bytes());
        out.extend_from_slice(&self.restarts.boundary_base.to_le_bytes());
        out.extend_from_slice(&(self.restarts.boundaries.len() as u32).to_le_bytes());
        for boundary in &self.restarts.boundaries {
            out.extend_from_slice(&boundary.to_le_bytes());
        }
        out.extend_from_slice(&crc32fast::hash(&out).to_le_bytes());
        out
    }

    fn decode(bytes: &[u8]) -> Result<Self, String> {
        if bytes.len() < PREFIX_LEN || bytes[..8] != MAGIC {
            return Err("missing LOG_STATE header or bad magic".into());
        }
        let version =
            u32::from_le_bytes(bytes[8..12].try_into().expect("version in checked header"));
        match version {
            1 if bytes.len() == V1_LEN => (),
            LOG_STATE_VERSION if (V2_LEN..=MAX_LEN as usize).contains(&bytes.len()) => (),
            1 | LOG_STATE_VERSION => {
                return Err(format!("invalid version-{version} length {}", bytes.len()))
            }
            _ => {
                return Err(format!(
                    "version {version}; this build reads 1 and {LOG_STATE_VERSION}"
                ))
            }
        }
        let (body, crc) = bytes.split_at(bytes.len() - 4);
        if crc32fast::hash(body).to_le_bytes() != crc {
            return Err("checksum mismatch".into());
        }
        if u64_at(body, 28) != 0 {
            return Err("nonzero reserved field".into());
        }
        let log = LogState {
            log_start: u64_at(body, 12),
            deletes_compacted_through: u64_at(body, 20),
        };
        if log.log_start == 0 {
            return Err("log_start 0: LSNs start at 1".into());
        }
        if version == 1 {
            return Ok(Self::clean(log));
        }
        let count = u32::from_le_bytes(body[48..52].try_into().expect("count in checked v2 header"))
            as usize;
        if count > MAX_BOUNDARIES || bytes.len() != V2_LEN + count * 8 {
            return Err("invalid boundary count".into());
        }
        let clean_close_lsn = u64_at(body, 36);
        let boundary_base =
            u32::from_le_bytes(body[44..48].try_into().expect("base in checked v2 header"));
        let mut boundaries = Vec::with_capacity(count);
        for i in 0..count {
            let next = u64_at(body, 52 + i * 8);
            if next == 0
                || boundaries.last().is_some_and(|&prev| prev > next)
                || (clean_close_lsn != 0 && next > clean_close_lsn)
            {
                return Err("invalid restart boundary".into());
            }
            boundaries.push(next);
        }
        Ok(Self {
            log,
            clean_close_lsn,
            restarts: Restarts {
                boundary_base,
                boundaries,
            },
        })
    }

    /// Reads `dir/LOG_STATE`; the default when it does not exist. A file that exists but
    /// does not decode is `CorruptSegment` naming it: guessing a log start could hide lost
    /// segments, which is what the file exists to prevent.
    pub fn read(vfs: &dyn Vfs, dir: &Path) -> Result<Self, WalError> {
        let path = dir.join(LOG_STATE_FILE);
        if !vfs.exists(&path)? {
            return Ok(Self::clean(LogState::default()));
        }
        let file = vfs.open(&path, OpenMode::Read)?;
        let len = file.len()?;
        if len > MAX_LEN {
            return Err(WalError::CorruptSegment {
                path,
                offset: 0,
                reason: "oversized LOG_STATE".into(),
            });
        }
        let len = len as usize;
        let mut buf = vec![0u8; len];
        let mut read = 0;
        while read < len {
            let n = file.read_at(read as u64, &mut buf[read..])?;
            if n == 0 {
                break;
            }
            read += n;
            #[cfg(any(test, debug_assertions))]
            assert!(read >= n, "state file read did not advance");
        }
        if read != len {
            return Err(WalError::CorruptSegment {
                path,
                offset: 0,
                reason: "short LOG_STATE read".into(),
            });
        }
        Self::decode(&buf).map_err(|reason| WalError::CorruptSegment {
            path,
            offset: 0,
            reason,
        })
    }

    /// Replaces `dir/LOG_STATE` atomically (see the module docs).
    pub fn write(&self, vfs: &dyn Vfs, dir: &Path) -> Result<(), WalError> {
        let tmp = dir.join(LOG_STATE_TMP_FILE);
        let file = vfs.create(&tmp)?;
        file.write_at(0, &self.encode())?;
        file.sync_data()?;
        drop(file);
        vfs.rename(&tmp, &dir.join(LOG_STATE_FILE))?;
        vfs.sync_dir(dir)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> LogState {
        LogState {
            log_start: 70,
            deletes_compacted_through: 312,
        }
    }

    /// Re-seals `bytes` (everything but the trailing CRC) with a fresh CRC.
    fn reseal(mut bytes: Vec<u8>) -> Vec<u8> {
        bytes.truncate(bytes.len() - 4);
        let crc = crc32fast::hash(&bytes);
        bytes.extend_from_slice(&crc.to_le_bytes());
        bytes
    }

    #[test]
    fn the_layout_is_the_documented_one() {
        let bytes = sample().encode();
        assert_eq!(bytes.len(), V2_LEN);
        assert_eq!(&bytes[0..8], b"PRKDBLGS");
        assert_eq!(&bytes[8..12], &2u32.to_le_bytes());
        assert_eq!(&bytes[12..20], &70u64.to_le_bytes());
        assert_eq!(&bytes[20..28], &312u64.to_le_bytes());
        assert_eq!(&bytes[28..36], &0u64.to_le_bytes(), "reserved is written 0");
    }

    #[test]
    fn round_trips_and_refuses_every_bit_flip_and_truncation() {
        let bytes = sample().encode();
        assert_eq!(LogState::decode(&bytes), Ok(sample()));
        for i in 0..bytes.len() {
            for bit in 0..8 {
                let mut bad = bytes.clone();
                bad[i] ^= 1 << bit;
                assert!(LogState::decode(&bad).is_err(), "byte {i} bit {bit}");
            }
        }
        for len in 0..bytes.len() {
            assert!(LogState::decode(&bytes[..len]).is_err());
        }
    }

    /// A later version's file is refused by its version number, whatever its length.
    #[test]
    fn a_version_3_file_is_refused_by_version() {
        for extra in [0usize, 8, 64] {
            let mut bytes = sample().encode();
            bytes[8..12].copy_from_slice(&3u32.to_le_bytes());
            bytes.splice(V1_LEN - 4..V1_LEN - 4, vec![0u8; extra]);
            let bytes = reseal(bytes);
            assert_eq!(
                LogState::decode(&bytes),
                Err("version 3; this build reads 1 and 2".to_string()),
                "{extra} extra bytes"
            );
        }
    }

    /// A well-checksummed file with a non-zero reserved field is refused.
    #[test]
    fn an_unknown_reserved_value_is_refused() {
        let mut bytes = sample().encode();
        bytes[28..36].copy_from_slice(&1u64.to_le_bytes());
        let err = LogState::decode(&reseal(bytes)).unwrap_err();
        assert!(err.contains("reserved"), "{err}");
    }

    #[test]
    fn an_absent_file_is_a_log_never_compacted() {
        let dir = tempfile::tempdir().unwrap();
        let vfs = crate::vfs::StdVfs;
        assert_eq!(
            LogState::read(&vfs, dir.path()).unwrap(),
            LogState::default()
        );
        sample().write(&vfs, dir.path()).unwrap();
        assert_eq!(LogState::read(&vfs, dir.path()).unwrap(), sample());
        assert!(!dir.path().join(LOG_STATE_TMP_FILE).exists());
    }
    #[test]
    fn log_state_v2_accepts_checked_history_and_rejects_damage() {
        use super::LogState;
        fn sealed(mut b: Vec<u8>) -> Vec<u8> {
            b.extend_from_slice(&crc32fast::hash(&b).to_le_bytes());
            b
        }
        let mut legacy = b"PRKDBLGS".to_vec();
        legacy.extend_from_slice(&1u32.to_le_bytes());
        for x in [1u64, 0, 0] {
            legacy.extend_from_slice(&x.to_le_bytes());
        }
        assert_eq!(
            LogState::decode(&sealed(legacy.clone())).unwrap(),
            LogState::default()
        );
        legacy[8..12].copy_from_slice(&2u32.to_le_bytes());
        legacy.extend_from_slice(&0u64.to_le_bytes());
        legacy.extend_from_slice(&0u32.to_le_bytes());
        legacy.extend_from_slice(&2u32.to_le_bytes());
        legacy.extend_from_slice(&7u64.to_le_bytes());
        legacy.extend_from_slice(&12u64.to_le_bytes());
        let encoded = sealed(legacy.clone());
        assert_eq!(LogState::decode(&encoded).unwrap(), LogState::default());
        for i in 0..encoded.len() {
            assert!(LogState::decode(&encoded[..i]).is_err());
            for bit in 0..8 {
                let mut flipped = encoded.clone();
                flipped[i] ^= 1 << bit;
                assert!(LogState::decode(&flipped).is_err());
            }
        }
        for end in [0u64, 6] {
            let mut bad = legacy.clone();
            bad[60..68].copy_from_slice(&end.to_le_bytes());
            assert!(LogState::decode(&sealed(bad)).is_err());
        }
        legacy[48..52].copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(LogState::decode(&sealed(legacy)).is_err());
    }

    #[test]
    fn fast_open_marks_the_session_before_accepting_writes() {
        use crate::vfs::StdVfs;
        use crate::wal::{SyncMode, Wal, WalConfig, WalOptions};
        use std::sync::Arc;
        let dir = tempfile::tempdir().unwrap();
        let opts = WalOptions::from_config(&WalConfig {
            sync_mode: SyncMode::Fast,
            ..WalConfig::test_config()
        });
        let (wal, _) =
            Wal::open(Arc::new(StdVfs), dir.path(), opts, 1, &mut |_, _, _| Ok(())).unwrap();
        let path = dir.path().join(LOG_STATE_FILE);
        let state =
            std::fs::read(&path).expect("dirty Fast session must be durable before admission");
        assert_eq!(u64_at(&state, 36), 0);
        let loc = wal.append_blocking(vec![1], None).unwrap();
        wal.close().unwrap();
        let state = std::fs::read(&path).unwrap();
        assert_eq!(u64_at(&state, 36), loc.lsn + 1);
        assert_eq!(&state[48..52], &0u32.to_le_bytes());
    }

    #[test]
    fn history_exhaustion_reserves_a_final_durable_recovery() {
        let dir = tempfile::tempdir().unwrap();
        let fs = crate::vfs::StdVfs;
        let mut state = StateFile::clean(LogState::default());
        state.restarts.boundaries = vec![1; MAX_BOUNDARIES - 1];
        state.begin(&fs, dir.path(), 1, true).unwrap();
        assert!(state.begin(&fs, dir.path(), 2, true).is_err());
        let mut recovered = StateFile::read(&fs, dir.path()).unwrap();
        recovered.begin(&fs, dir.path(), 2, false).unwrap();
        let mut again = StateFile::read(&fs, dir.path()).unwrap();
        assert_eq!(again.restarts.session(), MAX_BOUNDARIES as u64);
        assert!(again.restarts.diverged(1, 0));
        assert!(!again.restarts.diverged(1, again.restarts.session() - 1));
        assert!(again.begin(&fs, dir.path(), 2, true).is_err());
        assert_eq!(StateFile::read(&fs, dir.path()).unwrap(), recovered);
    }

    #[test]
    fn known_synced_tail_is_never_repaired_as_an_incomplete_write() {
        use crate::vfs::StdVfs;
        use crate::wal::{SyncMode, Wal, WalConfig, WalOptions};
        use std::sync::Arc;
        for empty in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let open = || {
                let opts = WalOptions::from_config(&WalConfig {
                    sync_mode: SyncMode::Fast,
                    ..WalConfig::test_config()
                });
                Wal::open(Arc::new(StdVfs), dir.path(), opts, 1, &mut |_, _, _| Ok(()))
            };
            let (wal, _) = open().unwrap();
            let first = wal.append_blocking(vec![1], None).unwrap();
            wal.append_blocking(vec![2], None).unwrap();
            let path = wal.segment_path(first.segment);
            wal.close().unwrap();
            let mut damaged = std::fs::read(&path).unwrap();
            if empty {
                damaged.clear();
            } else {
                damaged[first.offset as usize + 4] ^= 1;
            }
            std::fs::write(&path, &damaged).unwrap();
            assert!(matches!(open(), Err(WalError::CorruptSegment { .. })));
            assert_eq!(std::fs::read(&path).unwrap(), damaged);
        }
    }
}

#[cfg(test)]
mod restart_tests {
    use super::*;
    use crate::vfs::{LockGuard, StdVfs, VfsFile};
    use std::{io, path::PathBuf, sync::Arc};

    #[test]
    fn sessions_use_the_first_boundary_after_their_own_restart() {
        let mut state = StateFile::clean(LogState::default());
        state.restarts.boundary_base = 3;
        state.restarts.boundaries = vec![10, 17];
        state.clean_close_lsn = 17;
        let state = StateFile::decode(&state.encode()).unwrap();
        assert!(state.restarts.diverged(1, 2));
        assert!(state.restarts.diverged(1, 6));
        assert!(!state.restarts.diverged(17, 5));
        for (session, first) in [(3, 10), (4, 17)] {
            assert!(!state.restarts.diverged(first - 1, session));
            assert!(state.restarts.diverged(first, session));
        }
    }

    #[test]
    fn version_length_is_checked_before_checksum_and_count() {
        let mut bytes = LogState::default().encode();
        for (version, size) in [(1u32, PREFIX_LEN), (1, V2_LEN), (2, V1_LEN)] {
            bytes[8..12].copy_from_slice(&version.to_le_bytes());
            assert_eq!(
                StateFile::decode(&bytes[..size]).unwrap_err(),
                format!("invalid version-{version} length {size}")
            );
        }
        // A valid CRC cannot make a record with a missing boundary valid.
        bytes[48..52].copy_from_slice(&1u32.to_le_bytes());
        let crc = crc32fast::hash(&bytes[..V2_LEN - 4]);
        bytes[V2_LEN - 4..].copy_from_slice(&crc.to_le_bytes());
        assert_eq!(
            StateFile::decode(&bytes).unwrap_err(),
            "invalid boundary count"
        );
    }

    #[test]
    fn restart_capacity_fills_one_page_exactly() {
        let mut state = StateFile::clean(LogState::default());
        state.restarts.boundaries = vec![1; MAX_BOUNDARIES];
        assert_eq!(state.encode().len(), 4096);
    }

    // Simulate a VFS that returns short reads and fails directory sync.
    struct StrictFs;
    struct ShortReader(Arc<dyn VfsFile>);
    impl VfsFile for ShortReader {
        fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<usize> {
            assert!(!buf.is_empty(), "read after declared length");
            let count = buf.len().min(7);
            self.0.read_at(offset, &mut buf[..count])
        }
        fn len(&self) -> io::Result<u64> {
            self.0.len()
        }
        fn write_at(&self, offset: u64, buf: &[u8]) -> io::Result<()> {
            self.0.write_at(offset, buf)
        }
        fn set_len(&self, n: u64) -> io::Result<()> {
            self.0.set_len(n)
        }
        fn sync_data(&self) -> io::Result<()> {
            self.0.sync_data()
        }
    }
    impl Vfs for StrictFs {
        fn open(&self, p: &Path, m: OpenMode) -> io::Result<Arc<dyn VfsFile>> {
            Ok(Arc::new(ShortReader(StdVfs.open(p, m)?)))
        }
        fn create(&self, p: &Path) -> io::Result<Arc<dyn VfsFile>> {
            StdVfs.create(p)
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
        fn lock_exclusive(&self, p: &Path) -> io::Result<Box<dyn LockGuard>> {
            StdVfs.lock_exclusive(p)
        }
        fn sync_dir(&self, _: &Path) -> io::Result<()> {
            Err(io::Error::other("injected directory sync failure"))
        }
    }

    #[test]
    fn clean_durable_reopen_syncs_existing_restart_history_before_admission() {
        let dir = tempfile::tempdir().unwrap();
        let mut state = StateFile::clean(LogState::default());
        state.begin(&StrictFs, dir.path(), 1, false).unwrap();
        state.restarts.boundaries.push(1);
        state.write(&StdVfs, dir.path()).unwrap();
        let mut recovered = StateFile::read(&StrictFs, dir.path()).unwrap();
        assert_eq!(recovered, state);
        let err = recovered
            .begin(&StrictFs, dir.path(), 1, false)
            .unwrap_err();
        assert!(err.to_string().contains("injected directory sync failure"));
    }
}
