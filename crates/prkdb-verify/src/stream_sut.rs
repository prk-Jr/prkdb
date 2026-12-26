//! Two stream partitions sharing a simulated device and a deterministic clock.
//! A power cut affects both logs. Recovery must match one prefix *per partition*.
use crate::faultfs::{FaultFs, Tear};
use crate::model::Mode;
use crate::ops::Op;
use crate::runner::{OpCounts, Outcome};
use anyhow::{ensure, Result};
use prkdb::consumer::StorageOffsetStore;
use prkdb::storage::InMemoryAdapter;
use prkdb::stream_log::*;
use prkdb_core::vfs::Vfs;
use prkdb_core::wal::records::RecordBatch;
use prkdb_core::wal::{segment::parse_segment_file_name, SyncMode};
use prkdb_types::consumer::OffsetStore;
use prkdb_types::error::StorageError;
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use std::path::Path;
use std::sync::{
    atomic::{AtomicI64, Ordering},
    Arc,
};
use std::time::Duration;

const ROOT: &str = "/events";
const AGE: i64 = 50;
const PARTITIONS: u32 = 2;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Size {
    Small,
    Large,
    Mixed,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StreamOp {
    Append {
        partition: u32,
        n: u16,
        size: Size,
        tag: u64,
        keys: bool,
        headers: bool,
    },
    Read {
        partition: u32,
        choice: u8,
    },
    AdvanceClock(u32),
    Roll,
    Retain,
    Reopen,
    Crash,
    PowerLoss {
        tear: Tear,
        fault_seed: u64,
    },
    ChangeFeed(u64),
}

pub const KINDS: &[&str] = &[
    "StreamAppend",
    "StreamRead",
    "AdvanceClock",
    "Roll",
    "Retain",
    "Reopen",
    "Crash",
    "PowerLoss",
    "ChangeFeed",
];
/// In a combined run, a stream restart must never satisfy keyed coverage.
pub(crate) fn combined_name(name: &'static str) -> &'static str {
    match name {
        "Reopen" => "StreamReopen",
        "Crash" => "StreamCrash",
        "PowerLoss" => "StreamPowerLoss",
        other => other,
    }
}
impl StreamOp {
    pub fn name(&self) -> &'static str {
        match self {
            Self::Append { .. } => "StreamAppend",
            Self::Read { .. } => "StreamRead",
            Self::AdvanceClock(_) => "AdvanceClock",
            Self::Roll => "Roll",
            Self::Retain => "Retain",
            Self::Reopen => "Reopen",
            Self::Crash => "Crash",
            Self::PowerLoss { .. } => "PowerLoss",
            Self::ChangeFeed(_) => "ChangeFeed",
        }
    }
}

pub fn generate(seed: u64, len: usize) -> Vec<StreamOp> {
    let mut rng = ChaCha8Rng::seed_from_u64(seed ^ 0x5354_524d);
    let mut fault = ChaCha8Rng::seed_from_u64(seed ^ 0x4641_554c_5400);
    (0..len)
        .map(|_| {
            let partition = rng.gen_range(0..PARTITIONS);
            match rng.gen_range(0..100) {
                0..=32 => {
                    // Include large batches without making every restart scan 13 MiB.
                    let size = match rng.gen_range(0..10) {
                        0 => Size::Large,
                        1..=2 => Size::Mixed,
                        _ => Size::Small,
                    };
                    let n = if rng.gen_ratio(1, 32) {
                        rng.gen_range(1..=200)
                    } else {
                        rng.gen_range(1..=4)
                    };
                    StreamOp::Append {
                        partition,
                        n,
                        size,
                        tag: rng.gen(),
                        keys: rng.gen(),
                        headers: rng.gen(),
                    }
                }
                33..=50 => StreamOp::Read {
                    partition,
                    choice: rng.gen(),
                },
                51..=63 => StreamOp::AdvanceClock(rng.gen_range(1..=100)),
                64..=72 => StreamOp::Retain,
                73..=79 => StreamOp::Roll,
                80..=84 => StreamOp::Reopen,
                85..=89 => StreamOp::Crash,
                90..=97 => StreamOp::PowerLoss {
                    tear: Tear::random(&mut fault),
                    fault_seed: fault.gen(),
                },
                _ => StreamOp::ChangeFeed(fault.gen()),
            }
        })
        .collect()
}

#[derive(Default)]
struct TestClock(AtomicI64);
impl Clock for TestClock {
    fn now_ms(&self) -> i64 {
        self.0.load(Ordering::Relaxed)
    }
}

pub struct StreamSut {
    fs: Arc<FaultFs>,
    cfg: StreamConfig,
    clock: Arc<TestClock>,
    stream: Option<Arc<PartitionedStream>>,
    // Simulate an independently durable group store, outside the failed device.
    offsets: Arc<dyn OffsetStore>,
    restarts: usize,
}
impl StreamSut {
    pub async fn new(mode: Mode) -> Result<Self> {
        let mut cfg = StreamConfig::new(ROOT);
        cfg.wal.sync_mode = match mode {
            Mode::Fast => SyncMode::Fast,
            Mode::Durable => SyncMode::Durable,
        };
        cfg.wal.sync_interval_ms = 3_600_000;
        cfg.wal.segment_bytes = 16 * 1024;
        cfg.retention_interval = Duration::ZERO;
        cfg.segment_max_age = Some(Duration::ZERO);
        cfg.retention.max_age = Some(Duration::from_millis(AGE as u64));
        let clock = Arc::new(TestClock::default());
        cfg.clock = clock.clone();
        let mut sut = Self {
            fs: Arc::new(FaultFs::new()),
            clock,
            cfg,
            stream: None,
            offsets: Arc::new(StorageOffsetStore::new(Arc::new(InMemoryAdapter::new()))),
            restarts: 0,
        };
        sut.open().await?;
        Ok(sut)
    }
    async fn open(&mut self) -> Result<()> {
        self.stream = Some(Arc::new(
            PartitionedStream::open_with_vfs(
                self.fs.clone(),
                Path::new(ROOT),
                PARTITIONS,
                self.cfg.clone(),
            )
            .await?,
        ));
        Ok(())
    }
    /// Install one complete WAL frame on a fresh device. Recovery must accept
    /// the header before the verifier can exercise decoding of the body.
    pub async fn from_frame(frame: &[u8]) -> Result<Self> {
        use prkdb_core::vfs::OpenMode;
        use prkdb_core::wal::segment::{segment_file_name, SEGMENT_HEADER_LEN};
        let mut sut = Self::new(Mode::Durable).await?;
        Arc::into_inner(sut.stream.take().unwrap())
            .unwrap()
            .close()?;
        let path = Path::new(ROOT)
            .join("partition_0")
            .join(segment_file_name(1));
        let file = sut.fs.open(&path, OpenMode::ReadWrite)?;
        file.write_at(SEGMENT_HEADER_LEN, frame)?;
        file.sync_data()?;
        drop(file);
        sut.open().await?;
        ensure!(
            sut.log(0).next_offset() == pos(2),
            "did not recover the fixture frame"
        );
        Ok(sut)
    }

    /// Apply the same whole-prefix check as a generated restart.
    pub async fn check_frame(&self, expected: RecordBatch) -> Result<usize> {
        let mut model = Partition::new();
        model.frames.push(expected);
        model.check(self, 0, StartAt::Earliest).await
    }

    pub fn restarts(&self) -> usize {
        self.restarts
    }
    pub fn log(&self, p: u32) -> &StreamLog {
        self.stream.as_ref().unwrap().partition(p).unwrap()
    }
    fn segments(&self, p: u32) -> Result<Vec<u64>> {
        let mut starts: Vec<_> = self
            .fs
            .read_dir(&Path::new(ROOT).join(format!("partition_{p}")))?
            .iter()
            .filter_map(|f| parse_segment_file_name(f.file_name()?.to_str()?))
            .collect();
        starts.sort_unstable();
        ensure!(!starts.is_empty(), "missing stream segments");
        Ok(starts)
    }
    async fn consumer(&self, p: u32) -> Result<StreamConsumer> {
        let mut cfg = StreamConsumerConfig::new("checker");
        cfg.max_poll_records = 200;
        cfg.max_poll_bytes = usize::MAX;
        Ok(StreamConsumer::new(
            self.stream.as_ref().unwrap().clone(),
            "events",
            vec![p],
            self.offsets.clone(),
            cfg,
        )
        .await?)
    }
    async fn restart(&mut self, op: StreamOp) -> Result<()> {
        let stream = self.stream.take().unwrap();
        match op {
            StreamOp::Reopen => Arc::into_inner(stream)
                .expect("no poll outstanding")
                .close()?,
            StreamOp::Crash => drop(stream),
            StreamOp::PowerLoss { tear, fault_seed } => {
                self.fs
                    .power_loss(&mut ChaCha8Rng::seed_from_u64(fault_seed), tear);
                drop(stream);
            }
            _ => unreachable!(),
        }
        self.restarts += 1;
        self.open().await
    }
}

/// Wrappers can change the observed results without touching the model.
#[async_trait::async_trait]
pub trait StreamIo: Send + Sync {
    fn inner(&self) -> &StreamSut;
    fn inner_mut(&mut self) -> &mut StreamSut;
    async fn append(&mut self, p: u32, rows: Vec<Record>) -> Result<AppendAck, StorageError> {
        self.inner().log(p).append(rows).await
    }
    async fn read(&self, p: u32, from: StartAt) -> Result<ReadBatch, StorageError> {
        self.inner()
            .log(p)
            .read_from(
                from,
                ReadLimits {
                    max_records: usize::MAX,
                    max_bytes: usize::MAX,
                },
            )
            .await
    }
}
#[async_trait::async_trait]
impl StreamIo for StreamSut {
    fn inner(&self) -> &StreamSut {
        self
    }
    fn inner_mut(&mut self) -> &mut StreamSut {
        self
    }
}

fn pos(lsn: u64) -> EventSeq {
    EventSeq::from_wal(lsn, 0)
}

/// Acknowledged frames occupy [floor, end). The stable prefix ends
/// just before stable. Each partition has its
/// own persistence frontier even though both share the same power cut.
struct Partition {
    floor: u64,
    stable: u64,
    frames: Vec<RecordBatch>,
    lost_cursor: Option<u64>,
}
impl Partition {
    fn new() -> Self {
        Self {
            floor: 1,
            stable: 1,
            frames: vec![],
            lost_cursor: None,
        }
    }
    fn end(&self) -> u64 {
        self.floor + self.frames.len() as u64
    }
    fn choice(&self, c: u8) -> StartAt {
        let raw = match c % 6 {
            0 => return StartAt::Earliest,
            1 => pos(self.floor).raw() - 1,
            2 => pos(self.end()).raw() + 1,
            3 => pos(self.end()).raw(),
            _ if self.frames.is_empty() => pos(self.floor).raw(),
            _ => {
                let i = (c as usize / 6) % self.frames.len();
                let index = if c % 6 == 4 {
                    self.frames[i].records.len() / 2
                } else {
                    self.frames[i].records.len()
                };
                pos(self.floor + i as u64).raw() + index as u64
            }
        };
        StartAt::Offset(EventSeq::from_raw(raw))
    }
    async fn check(&self, io: &impl StreamIo, p: u32, from: StartAt) -> Result<usize> {
        let start = match from {
            StartAt::Earliest => pos(self.floor),
            StartAt::Offset(x) => x,
            StartAt::Latest => pos(self.end()),
            StartAt::Timestamp(_) => anyhow::bail!("unsupported model timestamp seek"),
        };
        let result = io.read(p, from).await;
        if start < pos(self.floor) || start > pos(self.end()) {
            ensure!(
                matches!(result,Err(StorageError::OffsetOutOfRange{requested,floor,end}) if requested==start.raw() && floor==pos(self.floor).raw() && end==pos(self.end()).raw()),
                "wrong range check {} p={p}: from={start:?}",
                if start < pos(self.floor) {
                    "below floor"
                } else {
                    "past end"
                }
            );
            return Ok(1);
        }
        let batch = result?;
        ensure!(
            batch.high_watermark == pos(self.end()),
            "wrong watermark p={p}:"
        );
        let mut actual = batch.records.iter();
        let mut next = start;
        for (i, f) in self.frames.iter().enumerate() {
            for (j, row) in f.records.iter().enumerate() {
                let offset = EventSeq::from_wal(self.floor + i as u64, j as u16);
                if offset < start {
                    continue;
                }
                let got = actual
                    .next()
                    .ok_or_else(|| anyhow::anyhow!("missing record p={p}: offset={offset:?}"))?;
                ensure!(
                    got.offset == offset,
                    "wrong offset p={p}: expected {offset:?}, got {:?}",
                    got.offset
                );
                ensure!(
                    got.append_time_ms == f.append_time_ms
                        && got.value == row.value
                        && got.key == row.key
                        && got.headers == row.headers,
                    "changed record p={p}: offset={offset:?}"
                );
                next = EventSeq::from_raw(offset.raw() + 1);
            }
        }
        ensure!(actual.next().is_none(), "extra record p={p}:");
        ensure!(batch.next == next, "wrong next offset p={p}:");
        Ok(1 + batch.records.len())
    }

    fn retain(&mut self, sut: &StreamSut, p: u32, now: i64, counts: &mut OpCounts) -> Result<()> {
        let mut starts = sut.segments(p)?;
        ensure!(starts[0] == self.floor, "unexpected first segment p={p}:");
        let active = *starts.last().unwrap();
        ensure!(active <= self.end(), "segment beyond end p={p}:");
        let roll =
            active < self.end() && self.frames[(active - self.floor) as usize].append_time_ms < now;
        if roll {
            starts.push(self.end());
        }
        // With a monotone clock the last frame determines the segment's maximum time.
        let mut floor = self.floor;
        let mut removed = 0;
        for &end in &starts[1..] {
            if self.frames[(end - self.floor - 1) as usize].append_time_ms >= now - AGE {
                break;
            }
            floor = end;
            removed += 1;
        }
        let report = sut.log(p).apply_retention()?;
        ensure!(
            report.rolled == roll
                && report.segments_removed == removed
                && report.earliest_before == pos(self.floor)
                && report.earliest_after == pos(floor),
            "wrong retention p={p}: {report:?}, expected floor {floor} roll {roll}"
        );
        self.frames.drain(..(floor - self.floor) as usize);
        self.floor = floor;
        if roll {
            self.stable = self.end();
            *counts.entry("StreamRolled").or_default() += 1;
        }
        *counts.entry("StreamRetained").or_default() += removed as u64;
        Ok(())
    }

    async fn save_cursor(&self, sut: &StreamSut, p: u32) -> Result<Option<u64>> {
        if self.lost_cursor.is_some() || self.frames.is_empty() {
            return Ok(None);
        }
        let mut c = sut.consumer(p).await?;
        let last = self.end() - 1;
        c.seek(p, StartAt::Offset(pos(last)))?;
        let got = c.poll(Duration::ZERO).await?;
        let n = self.frames.last().unwrap().records.len();
        ensure!(got.len() == n, "incomplete consumer read p={p}:");
        c.commit().await?;
        let raw = pos(last).raw() + n as u64;
        ensure!(
            c.committed(p).await? == Some(EventSeq::from_raw(raw)),
            "wrong committed offset p={p}:"
        );
        Ok(Some(raw))
    }
    async fn resume(&mut self, sut: &StreamSut, p: u32, counts: &mut OpCounts) -> Result<()> {
        let Some(raw) = self.lost_cursor else {
            return Ok(());
        };
        let result = sut.consumer(p).await?.poll(Duration::ZERO).await;
        ensure!(
            matches!(result,Err(StorageError::OffsetDiverged{committed,..}) if committed==raw),
            "expected OffsetDiverged p={p}: committed={raw}"
        );
        if self.end() > (raw - 1) >> 16 {
            *counts.entry("StreamRefill").or_default() += 1;
            self.lost_cursor = None;
        }
        Ok(())
    }
}

fn rows(n: u16, size: Size, tag: u64, keys: bool, headers: bool) -> Vec<Record> {
    (0..n)
        .map(|i| {
            let large = size == Size::Large || (size == Size::Mixed && i % 2 == 1);
            let mut value = vec![tag as u8; if large { 65536 } else { 1024 }];
            value[..8].copy_from_slice(&tag.to_le_bytes());
            value[8..10].copy_from_slice(&i.to_le_bytes());
            Record {
                key: keys.then(|| value[..10].to_vec()),
                headers: if headers {
                    vec![("tag".into(), value[..10].to_vec())]
                } else {
                    vec![]
                },
                value,
            }
        })
        .collect()
}

fn frontier(p: u32, kind: &str, actual: EventSeq, lower: u64, end: u64) -> Result<u64> {
    // The minimizer retains the signature before the colon, including
    // the partition and direction, while offsets can change as ops shrink.
    ensure!(
        actual == pos(actual.raw() >> 16),
        "unaligned {kind} end p={p}: {actual:?}"
    );
    ensure!(
        actual >= pos(lower),
        "{kind} end too low p={p}: {actual:?} below {lower}"
    );
    ensure!(
        actual <= pos(end),
        "{kind} end too high p={p}: {actual:?} above {end}"
    );
    Ok(actual.raw() >> 16)
}

async fn step(
    io: &mut impl StreamIo,
    parts: &mut [Partition],
    op: StreamOp,
    mode: Mode,
    counts: &mut OpCounts,
) -> Result<usize> {
    let mut checks = 0;
    let clock = io.inner().clock.clone();
    let mut scan = false;
    match op {
        StreamOp::Append {
            partition: p,
            n,
            size,
            tag,
            keys,
            headers,
        } => {
            let part = &mut parts[p as usize];
            let records = rows(n, size, tag, keys, headers);
            let before = io.inner().segments(p)?.len();
            let ack = io.append(p, records.clone()).await?;
            ensure!(
                io.inner().log(p).next_offset() == pos(part.end() + 1),
                "wrong end after append p={p}:"
            );
            ensure!(
                ack.lsn == part.end() && ack.count == n as u32,
                "wrong append ack p={p}: {ack:?}"
            );
            if io.inner().segments(p)?.len() > before {
                part.stable = part.end();
                *counts.entry("StreamRolled").or_default() += 1;
            }
            part.frames.push(RecordBatch {
                records,
                append_time_ms: clock.now_ms(),
            });
            part.resume(io.inner(), p, counts).await?;
            // Check the newly written frame before a subsequent cut can erase it.
            checks += part.check(io, p, StartAt::Offset(pos(ack.lsn))).await?;
        }
        StreamOp::Read {
            partition: p,
            choice,
        } => {
            let part = &parts[p as usize];
            checks += part.check(io, p, part.choice(choice)).await?;
        }
        StreamOp::AdvanceClock(ms) => {
            clock.0.fetch_add(ms.into(), Ordering::Relaxed);
        }
        StreamOp::Roll | StreamOp::Retain => {
            if op == StreamOp::Roll {
                clock.0.fetch_add(1, Ordering::Relaxed);
            }
            for (p, part) in parts.iter_mut().enumerate() {
                part.retain(io.inner(), p as u32, clock.now_ms(), counts)?;
            }
            scan = true;
        }
        StreamOp::Reopen | StreamOp::Crash | StreamOp::PowerLoss { .. } => {
            let cut = matches!(op, StreamOp::PowerLoss { .. });
            let mut cursors = [None; PARTITIONS as usize];
            if cut {
                for (p, part) in parts.iter().enumerate() {
                    cursors[p] = part.save_cursor(io.inner(), p as u32).await?;
                }
            }
            io.inner_mut().restart(op).await?;
            for (i, part) in parts.iter_mut().enumerate() {
                let p = i as u32;
                let lower = if cut && mode == Mode::Fast {
                    part.stable
                } else {
                    part.end()
                };
                let recovered = frontier(
                    p,
                    "recovered",
                    io.inner().log(p).next_offset(),
                    lower,
                    part.end(),
                )?;
                if recovered < part.end() {
                    part.frames.truncate((recovered - part.floor) as usize);
                    if let Some(raw) = cursors[i] {
                        part.lost_cursor = Some(raw);
                    }
                } else if cursors[i].is_some() {
                    ensure!(
                        io.inner()
                            .consumer(p)
                            .await?
                            .poll(Duration::ZERO)
                            .await?
                            .is_empty(),
                        "surviving cursor replayed p={p}:"
                    );
                }
                part.resume(io.inner(), p, counts).await?;
                part.stable = recovered;
            }
            scan = true;
        }
        StreamOp::ChangeFeed(seed) => {
            crate::sut::check_change_feed(mode, seed).await?;
            checks += 1;
        }
    }
    for (i, part) in parts.iter_mut().enumerate() {
        let p = i as u32;
        let log = io.inner().log(p);
        ensure!(log.earliest() == pos(part.floor), "wrong floor p={p}:");
        ensure!(log.next_offset() == pos(part.end()), "wrong end p={p}:");
        if mode == Mode::Durable {
            part.stable = part.end();
        }
        part.stable = frontier(p, "durable", log.durable_end(), part.stable, part.end())?;
        if scan {
            checks += part.check(io, p, StartAt::Earliest).await?;
            checks += part.check(io, p, part.choice(1)).await?;
        }
    }
    Ok(checks)
}

pub async fn exercise(
    io: &mut impl StreamIo,
    ops: &[StreamOp],
    mode: Mode,
    counts: &mut OpCounts,
) -> Outcome {
    let mut parts = [Partition::new(), Partition::new()];
    let mut checks = 0;
    for (at, op) in ops.iter().copied().chain([StreamOp::Reopen]).enumerate() {
        let name = if at == ops.len() {
            "StreamReopen(final)"
        } else {
            op.name()
        };
        *counts.entry(name).or_default() += 1;
        match step(io, &mut parts, op, mode, counts).await {
            Ok(n) => checks += n,
            Err(e) => {
                return Outcome::SutError {
                    at,
                    op: Op::Stream(op),
                    error: format!("{e:#}"),
                }
            }
        }
    }
    Outcome::Pass { checks }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn durability_frontier_cannot_split_a_frame() {
        assert!(frontier(0, "durable", EventSeq::from_wal(2, 1), 1, 3).is_err());
    }

    #[test]
    fn minimizer_preserves_partition_and_loss_direction() {
        let failure = |p, lsn| Outcome::SutError {
            at: 0,
            op: Op::Stream(StreamOp::Reopen),
            error: frontier(p, "recovered", pos(lsn), 3, 4)
                .unwrap_err()
                .to_string(),
        };
        let lost = failure(0, 1);
        assert!(lost.same_kind(&failure(0, 2)));
        assert!(!lost.same_kind(&failure(1, 1)));
        assert!(!lost.same_kind(&failure(0, 5)));
    }
}
