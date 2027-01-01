//! Explicit partition assignments, including assignments issued by ConsumerGroupCoordinator.
//! Stop the previous owners before transferring partitions to another consumer.
use super::{EventSeq, PartitionedStream, ReadLimits, StartAt, StoredRecord, StreamLog};
use prkdb_types::consumer::{AutoOffsetReset, Offset, OffsetStore, StreamPosition};
use prkdb_types::error::{Error, StorageError};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::Instant;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OnOutOfRange {
    Error,
    ResetToEarliest,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadBound {
    Acked,
    Durable,
}

#[derive(Clone, Debug)]
pub struct StreamConsumerConfig {
    pub group_id: String,
    pub auto_offset_reset: AutoOffsetReset,
    pub on_out_of_range: OnOutOfRange,
    pub read_bound: ReadBound,
    pub max_poll_records: usize,
    pub max_poll_bytes: usize,
    /// When enabled, poll commits previously delivered records before fetching more.
    pub auto_commit_interval: Option<Duration>,
}

impl StreamConsumerConfig {
    pub fn new(group_id: impl Into<String>) -> Self {
        let limits = ReadLimits::default();
        Self {
            group_id: group_id.into(),
            auto_offset_reset: AutoOffsetReset::Latest,
            on_out_of_range: OnOutOfRange::Error,
            read_bound: ReadBound::Acked,
            max_poll_records: limits.max_records,
            max_poll_bytes: limits.max_bytes,
            auto_commit_interval: None,
        }
    }
}

fn store_error(error: Error) -> StorageError {
    match error {
        Error::Storage(e) => e,
        other => StorageError::Internal(format!("stream offset store: {other}")),
    }
}
fn invalid(reason: &str) -> StorageError {
    StorageError::Validation(reason.into())
}

#[derive(Clone)]
struct Cursor {
    next: EventSeq,
    // Only an actual delivery can mint a session check.
    delivered: Option<Delivery>,
    pending: bool,
}

#[derive(Clone)]
struct Delivery {
    session: u64,
    // Sparse positions cannot be validated with a min/max range alone.
    positions: Arc<[u64]>,
}

impl Cursor {
    fn at(next: EventSeq) -> Self {
        Self {
            next,
            delivered: None,
            pending: false,
        }
    }
}

pub struct StreamConsumer {
    stream: Arc<PartitionedStream>,
    config: StreamConsumerConfig,
    store: Arc<dyn OffsetStore>,
    cursors: BTreeMap<u32, Cursor>,
    initial_ends: BTreeMap<u32, EventSeq>,
    partitions: Vec<u32>,
    start: usize,
    last_commit: Instant,
}

impl StreamConsumer {
    /// Pass the stream root name and the partitions assigned to this member.
    /// Use PartitionedStream::default_offset_store for the built-in Durable store.
    /// A custom store must preserve session checks for delivery commits.
    pub async fn new(
        stream: Arc<PartitionedStream>,
        name: &str,
        partitions: Vec<u32>,
        store: Arc<dyn OffsetStore>,
        config: StreamConsumerConfig,
    ) -> Result<Self, StorageError> {
        if name != stream.topic() {
            return Err(invalid("consumer topic differs from stream name"));
        }
        if config.group_id.is_empty() || config.group_id.contains(':') {
            return Err(invalid("expected a nonempty group without ':'"));
        }
        if config.max_poll_records == 0 || config.max_poll_bytes == 0 {
            return Err(invalid("poll limits must be positive"));
        }
        let mut assigned = std::collections::BTreeSet::new();
        for &p in &partitions {
            if p >= stream.partitions() || !assigned.insert(p) {
                return Err(invalid("invalid or duplicate partition assignment"));
            }
        }
        // Freeze Latest before poll limits can defer a partition.
        let initial_ends = partitions
            .iter()
            .map(|&p| {
                let log = stream.partition(p).expect("validated partition");
                (p, Self::end(config.read_bound, log))
            })
            .collect();
        Ok(Self {
            initial_ends,
            stream,
            partitions,
            config,
            store,
            cursors: BTreeMap::new(),
            start: 0,
            last_commit: Instant::now(),
        })
    }

    fn log(&self, p: u32) -> Result<&StreamLog, StorageError> {
        if !self.initial_ends.contains_key(&p) {
            return Err(invalid("partition is not assigned"));
        }
        self.stream
            .partition(p)
            .ok_or_else(|| invalid("unknown partition"))
    }
    fn range(log: &StreamLog, next: EventSeq) -> Result<(), StorageError> {
        let floor = log.earliest();
        let end = log.next_offset();
        if next < floor || next > end {
            return Err(StorageError::OffsetOutOfRange {
                requested: next.raw(),
                floor: floor.raw(),
                end: end.raw(),
            });
        }
        Ok(())
    }
    async fn load(&self, p: u32) -> Result<Option<StreamPosition>, StorageError> {
        self.store
            .get_stream_position(&self.config.group_id, self.stream.topic(), p)
            .await
            .map_err(store_error)
    }
    /// The stored next position, before applying any resume policy.
    pub async fn committed(&self, p: u32) -> Result<Option<EventSeq>, StorageError> {
        self.log(p)?;
        Ok(self.load(p).await?.map(|v| EventSeq::from_raw(v.offset.0)))
    }
    pub fn position(&self, p: u32) -> Option<EventSeq> {
        self.cursors.get(&p).map(|c| c.next)
    }
    pub fn seek(&mut self, p: u32, to: StartAt) -> Result<(), StorageError> {
        let log = self.log(p)?;
        let next = match to {
            StartAt::Earliest => log.earliest(),
            StartAt::Latest => Self::end(self.config.read_bound, log),
            StartAt::Offset(next) => next,
            StartAt::Timestamp(t) => {
                // An append after the lookup must remain visible on a miss.
                let end = log.next_offset();
                log.offset_for_timestamp(t)?.unwrap_or(end)
            }
        };
        Self::range(log, next)?;
        self.cursors.insert(p, Cursor::at(next));
        Ok(())
    }

    fn end(bound: ReadBound, log: &StreamLog) -> EventSeq {
        match bound {
            ReadBound::Acked => log.next_offset(),
            ReadBound::Durable => log.durable_end().min(log.next_offset()),
        }
    }

    async fn resume(&self, p: u32, log: &StreamLog) -> Result<Cursor, StorageError> {
        let next = match self.load(p).await? {
            Some(pos) => {
                let raw = pos.offset.0;
                if let Some(session) = pos.session {
                    // Sparse offsets pack the frame in the high bits. Subtract
                    // first so index 65535 carries into the correct frame.
                    let last = raw
                        .checked_sub(1)
                        .ok_or_else(|| invalid("checked position has no predecessor"))?
                        >> 16;
                    if last == 0 {
                        return Err(invalid("checked position precedes the first WAL frame"));
                    }
                    if log.inner.wal.cursor_diverged(last, u64::from(session)) {
                        return Err(StorageError::OffsetDiverged {
                            committed: raw,
                            reason: "committed stream frame did not survive recovery".into(),
                        });
                    }
                }
                EventSeq::from_raw(raw)
            }
            None => match self.config.auto_offset_reset {
                AutoOffsetReset::Earliest => log.earliest(),
                AutoOffsetReset::Latest => self.initial_ends[&p],
                AutoOffsetReset::None => return Err(invalid("no committed stream offset")),
            },
        };
        Ok(Cursor::at(next))
    }

    async fn read_partition(
        &self,
        p: u32,
        limits: ReadLimits,
    ) -> Result<(Cursor, Vec<StoredRecord>), StorageError> {
        let log = self.log(p)?;
        let cursor = match self.cursors.get(&p) {
            Some(c) => c.clone(),
            None => self.resume(p, log).await?,
        };
        self.read_cursor(log, cursor, limits).await
    }

    async fn read_cursor(
        &self,
        log: &StreamLog,
        cursor: Cursor,
        limits: ReadLimits,
    ) -> Result<(Cursor, Vec<StoredRecord>), StorageError> {
        let from = StartAt::Offset(cursor.next);
        let batch = match self.config.read_bound {
            ReadBound::Acked => log.read_from(from, limits).await?,
            ReadBound::Durable => log.read_durable_from(from, limits).await?,
        };
        let after = if batch.records.is_empty() {
            cursor
        } else {
            Cursor {
                next: batch.next,
                delivered: Some(Delivery {
                    session: log.inner.wal.session(),
                    positions: batch.records.iter().map(|r| r.offset.raw() + 1).collect(),
                }),
                pending: true,
            }
        };
        Ok((after, batch.records))
    }

    /// Wait up to the supplied interval for an append when the first scan
    /// is empty. A background sync need not notify append waiters, so check
    /// the Durable watermark again even if the wait expires.
    pub async fn poll(
        &mut self,
        timeout: Duration,
    ) -> Result<Vec<(u32, StoredRecord)>, StorageError> {
        if self
            .config
            .auto_commit_interval
            .is_some_and(|i| self.last_commit.elapsed() >= i)
        {
            self.commit_delivered(true).await?;
        }
        if timeout.is_zero() || self.partitions.is_empty() {
            return self.scan().await;
        }
        let before: Vec<_> = self
            .partitions
            .iter()
            .map(|&p| self.log(p).map(StreamLog::next_offset))
            .collect::<Result<_, _>>()?;
        let records = self.scan().await?;
        if !records.is_empty() {
            return Ok(records);
        }
        {
            use futures::{stream::FuturesUnordered, StreamExt};
            let mut waits = FuturesUnordered::new();
            for (&p, end) in self.partitions.iter().zip(before) {
                waits.push(self.log(p)?.wait_for(end, timeout));
            }
            waits.next().await.transpose()?;
        }
        self.scan().await
    }

    // A single oversized first record may exceed the byte limit to make progress.
    async fn scan(&mut self) -> Result<Vec<(u32, StoredRecord)>, StorageError> {
        let mut pending = Vec::new();
        let mut out = Vec::new();
        let mut bytes = self.config.max_poll_bytes;
        let n = self.partitions.len();
        let mut start = self.start;
        for _ in 0..n {
            let p = self.partitions[start];
            let limits = ReadLimits {
                max_records: self.config.max_poll_records - out.len(),
                max_bytes: bytes,
            };
            let (cursor, records) = match self.read_partition(p, limits).await {
                Err(
                    StorageError::OffsetOutOfRange { requested: old, .. }
                    | StorageError::OffsetDiverged { committed: old, .. },
                ) if self.config.on_out_of_range == OnOutOfRange::ResetToEarliest => {
                    let log = self.log(p)?;
                    let floor = log.earliest();
                    tracing::warn!(
                        partition = p,
                        previous = old,
                        earliest = floor.raw(),
                        skipped_lsns = (floor.raw() >> 16).saturating_sub(old >> 16),
                        "resetting stream consumer"
                    );
                    self.read_cursor(log, Cursor::at(floor), limits).await?
                }
                other => other?,
            };
            let used = records
                .iter()
                .map(|r| {
                    r.value.len()
                        + r.key.as_ref().map_or(0, Vec::len)
                        + r.headers
                            .iter()
                            .map(|(k, v)| k.len() + v.len())
                            .sum::<usize>()
                })
                .sum::<usize>();
            if used > bytes && !out.is_empty() {
                break;
            }
            bytes = bytes.saturating_sub(used);
            pending.push((p, cursor));
            out.extend(records.into_iter().map(|r| (p, r)));
            start = (start + 1) % n;
            if bytes == 0 || out.len() == self.config.max_poll_records {
                break;
            }
        }
        // Never advance part of a failed or cancelled poll.
        self.cursors.extend(pending);
        self.start = start;
        Ok(out)
    }

    /// Persist only delivered next positions. A seek without a delivery
    /// does not acknowledge data. Commits are independent per partition.
    pub async fn commit(&mut self) -> Result<(), StorageError> {
        self.commit_delivered(false).await
    }

    async fn commit_delivered(&mut self, automatic: bool) -> Result<(), StorageError> {
        let positions: Vec<_> = self
            .cursors
            .iter()
            .filter(|(_, c)| c.pending)
            .map(|(&p, c)| (p, c.next))
            .collect();
        self.persist(&positions, automatic).await?;
        self.last_commit = Instant::now();
        Ok(())
    }

    /// Acknowledge a prefix of the most recently delivered batch on each partition.
    /// Use OffsetStore::save_offset for caller-managed unchecked positions.
    /// A successful explicit commit supersedes automatic commit for that batch.
    pub async fn commit_offsets(
        &mut self,
        positions: &[(u32, EventSeq)],
    ) -> Result<(), StorageError> {
        self.persist(positions, false).await
    }

    async fn persist(
        &mut self,
        positions: &[(u32, EventSeq)],
        automatic: bool,
    ) -> Result<(), StorageError> {
        let mut writes = BTreeMap::new();
        for &(p, next) in positions {
            if let Err(e) = Self::range(self.log(p)?, next) {
                // The next scan must surface the out-of-range error or apply
                // the configured reset. Never save a stale automatic offset.
                if automatic && self.config.on_out_of_range == OnOutOfRange::ResetToEarliest {
                    continue;
                }
                return Err(e);
            }
            let delivery = self
                .cursors
                .get(&p)
                .and_then(|c| c.delivered.as_ref())
                .filter(|d| d.positions.binary_search(&next.raw()).is_ok())
                .ok_or_else(|| invalid("commit must follow a record in the last delivery"))?;
            let session = Some(
                u32::try_from(delivery.session)
                    .map_err(|_| invalid("stream session exceeds position width"))?,
            );
            if writes
                .insert(
                    p,
                    StreamPosition {
                        offset: Offset(next.raw()),
                        session,
                    },
                )
                .is_some()
            {
                return Err(invalid("duplicate commit partition"));
            }
        }
        for (p, pos) in writes {
            self.store
                .save_stream_position(&self.config.group_id, self.stream.topic(), p, pos)
                .await
                .map_err(store_error)?;
            self.cursors
                .get_mut(&p)
                .expect("validated delivery")
                .pending = false;
        }
        Ok(())
    }
}
