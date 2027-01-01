//! Versioned payload of one atomic write batch (Task 2.5), carried as the payload of a
//! `FrameKind::Batch` frame.
//!
//! Layout, little-endian: `version u8 (=1) | codec u8 | raw_len u32 | body`, where `codec`
//! is the existing `CompressionType` discriminant and `body` is the op list, compressed
//! when `codec != 0`. `raw_len` is the length of the *uncompressed* op list, checked
//! against what decompression actually produces.
//!
//! **Deviation 2 (from the decision record, which had no compression):**
//! `WalConfig::compression` defaults to LZ4 today; dropping it silently would add another
//! knob that does nothing (root cause 4). So the batch codec compresses when the caller's
//! `CompressionConfig` says to and the payload clears its `min_compress_bytes` threshold —
//! the same rule `compress()` already applies — and records the codec actually used, not
//! the one requested, so a small payload that `compress()` left alone is never handed to
//! the wrong decompressor.
//!
//! Ops: `u32 count`, then per op a tag byte: `1 Put: u32 klen | key | u32 vlen | value`,
//! `2 Delete: u32 klen | key`. Tags 3 and 4 carry an outbox put and remove
//! respectively with the same layouts and a UTF-8 id in place of the key.
//! Tag 5 stores an event index (u16), UTF-8 stream and payload. The explicit
//! index survives removal of earlier operations by compaction.
//! The two namespaces are independent even when their bytes match.

use super::frame::MAX_PAYLOAD_LEN;
use super::{compress, decompress_bounded, CompressionConfig, CompressionType, WalError};

const BATCH_VERSION: u8 = 1;
const TAG_PUT: u8 = 1;
const TAG_DELETE: u8 = 2;
const TAG_OUTBOX_PUT: u8 = 3;
const TAG_OUTBOX_REMOVE: u8 = 4;
const TAG_EVENT: u8 = 5;
/// Smallest possible encoded op: a `Delete` with a zero-length key (tag byte + 4-byte
/// length prefix). Used only to cap a preallocation, not to reject anything.
const MIN_OP_LEN: usize = 5;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BatchOp {
    Put {
        key: Vec<u8>,
        value: Vec<u8>,
    },
    Delete {
        key: Vec<u8>,
    },
    OutboxPut {
        id: String,
        payload: Vec<u8>,
    },
    OutboxRemove {
        id: String,
    },
    Event {
        idx: u16,
        stream: String,
        payload: Vec<u8>,
    },
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Batch {
    pub ops: Vec<BatchOp>,
}

fn encode_ops(ops: &[BatchOp]) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend_from_slice(&(ops.len() as u32).to_le_bytes());
    for op in ops {
        match op {
            BatchOp::Put { key, value } => {
                buf.push(TAG_PUT);
                buf.extend_from_slice(&(key.len() as u32).to_le_bytes());
                buf.extend_from_slice(key);
                buf.extend_from_slice(&(value.len() as u32).to_le_bytes());
                buf.extend_from_slice(value);
            }
            BatchOp::Delete { key } => {
                buf.push(TAG_DELETE);
                buf.extend_from_slice(&(key.len() as u32).to_le_bytes());
                buf.extend_from_slice(key);
            }
            BatchOp::OutboxPut { id, payload } => {
                buf.push(TAG_OUTBOX_PUT);
                buf.extend_from_slice(&(id.len() as u32).to_le_bytes());
                buf.extend_from_slice(id.as_bytes());
                buf.extend_from_slice(&(payload.len() as u32).to_le_bytes());
                buf.extend_from_slice(payload);
            }
            BatchOp::Event {
                idx,
                stream,
                payload,
            } => {
                buf.push(TAG_EVENT);
                buf.extend_from_slice(&idx.to_le_bytes());
                buf.extend_from_slice(&(stream.len() as u32).to_le_bytes());
                buf.extend_from_slice(stream.as_bytes());
                buf.extend_from_slice(&(payload.len() as u32).to_le_bytes());
                buf.extend_from_slice(payload);
            }
            BatchOp::OutboxRemove { id } => {
                buf.push(TAG_OUTBOX_REMOVE);
                buf.extend_from_slice(&(id.len() as u32).to_le_bytes());
                buf.extend_from_slice(id.as_bytes());
            }
        }
    }
    buf
}

/// Reads a `u32` length-prefixed slice starting at `*pos`, advancing `*pos` past it.
/// Rejects a length that would read past the end of `raw`.
fn take_bytes<'a>(raw: &'a [u8], pos: &mut usize) -> Result<&'a [u8], WalError> {
    let len_bytes = raw
        .get(*pos..*pos + 4)
        .ok_or_else(|| WalError::Serialization("batch op: missing length prefix".to_string()))?;
    let len = u32::from_le_bytes(len_bytes.try_into().expect("4-byte slice")) as usize;
    *pos += 4;
    let bytes = raw
        .get(*pos..*pos + len)
        .ok_or_else(|| WalError::Serialization("batch op: length runs past the end".to_string()))?;
    *pos += len;
    Ok(bytes)
}

// A duplicate index would alias an existing event. Uniqueness of the u16
// indices also bounds the number of events in a frame to 65,536.
fn check_event_indices(ops: &[BatchOp]) -> Result<(), WalError> {
    let mut indices = ops.iter().filter_map(|op| match op {
        BatchOp::Event { idx, .. } => Some(*idx),
        _ => None,
    });
    let Some(first) = indices.next() else {
        return Ok(());
    };
    let mut seen = std::collections::HashSet::new();
    for idx in indices {
        if idx == first || !seen.insert(idx) {
            return Err(WalError::InvalidRecords(
                "duplicate event index in batch".into(),
            ));
        }
    }
    Ok(())
}

fn decode_ops(raw: &[u8]) -> Result<Batch, WalError> {
    let count_bytes = raw
        .get(0..4)
        .ok_or_else(|| WalError::Serialization("batch ops: missing count".to_string()))?;
    let count = u32::from_le_bytes(count_bytes.try_into().expect("4-byte slice")) as usize;
    let mut pos = 4;
    // Cap the preallocation at what the remaining bytes could actually encode, so a
    // bogus `count` (e.g. u32::MAX) on a small input can't force a huge allocation
    // before the loop below ever reads a byte past the real data.
    let max_ops_by_size = raw.len().saturating_sub(4) / MIN_OP_LEN;
    let mut ops = Vec::with_capacity(count.min(max_ops_by_size));

    for _ in 0..count {
        let tag = *raw
            .get(pos)
            .ok_or_else(|| WalError::Serialization("batch op: missing tag byte".to_string()))?;
        pos += 1;
        match tag {
            TAG_PUT => {
                let key = take_bytes(raw, &mut pos)?.to_vec();
                let value = take_bytes(raw, &mut pos)?.to_vec();
                ops.push(BatchOp::Put { key, value });
            }
            TAG_DELETE => {
                let key = take_bytes(raw, &mut pos)?.to_vec();
                ops.push(BatchOp::Delete { key });
            }
            TAG_EVENT => {
                let bytes = raw
                    .get(pos..pos + 2)
                    .ok_or_else(|| WalError::Serialization("missing event index".into()))?;
                pos += 2;
                let idx = u16::from_le_bytes([bytes[0], bytes[1]]);
                let stream = std::str::from_utf8(take_bytes(raw, &mut pos)?)
                    .map_err(|_| WalError::Serialization("invalid UTF-8 event stream".into()))?
                    .to_owned();
                let payload = take_bytes(raw, &mut pos)?.to_vec();
                ops.push(BatchOp::Event {
                    idx,
                    stream,
                    payload,
                });
            }
            TAG_OUTBOX_PUT | TAG_OUTBOX_REMOVE => {
                let id = std::str::from_utf8(take_bytes(raw, &mut pos)?)
                    .map_err(|_| WalError::Serialization("invalid UTF-8 outbox id".into()))?
                    .to_owned();
                ops.push(if tag == TAG_OUTBOX_PUT {
                    BatchOp::OutboxPut {
                        id,
                        payload: take_bytes(raw, &mut pos)?.to_vec(),
                    }
                } else {
                    BatchOp::OutboxRemove { id }
                });
            }
            other => {
                return Err(WalError::Serialization(format!(
                    "batch op: unknown tag {other}"
                )))
            }
        }
    }

    if pos != raw.len() {
        return Err(WalError::Serialization(
            "batch ops: trailing bytes after the last op".to_string(),
        ));
    }

    if ops.len() > 1 {
        check_event_indices(&ops)?;
    }
    Ok(Batch { ops })
}

impl Batch {
    /// Bytes an encoded batch adds before its (possibly compressed) ops.
    pub const HEADER_LEN: usize = 6;

    /// The uncompressed encoded length of `puts` puts and `deletes` deletes whose keys and
    /// values total `bytes`; [`Self::encode`] refuses more than [`MAX_PAYLOAD_LEN`].
    pub fn raw_len(puts: usize, deletes: usize, bytes: usize) -> usize {
        // Op count; a tag and key length per op; a value length per put.
        4 + 5 * (puts + deletes) + 4 * puts + bytes
    }

    pub fn encode(&self, compression: &CompressionConfig) -> Result<Vec<u8>, WalError> {
        if self.ops.len() > 1 {
            check_event_indices(&self.ops)?;
        }
        let raw = encode_ops(&self.ops);
        // `decode` refuses `raw_len > MAX_PAYLOAD_LEN` before decompressing (the bomb
        // bound), so a batch over it must never be written, however small it compresses:
        // it would be acknowledged and then fail recovery (STO-12). `Wal::reserve` checks
        // only the encoded size.
        if raw.len() > MAX_PAYLOAD_LEN {
            return Err(WalError::RecordTooLarge {
                path: std::path::PathBuf::new(),
                len: raw.len(),
                max: MAX_PAYLOAD_LEN,
            });
        }
        let raw_len = raw.len() as u32;

        // `compress()` itself skips compression below `min_compress_bytes`, returning the
        // input unchanged. Mirror that check here so the codec byte we write always
        // matches what actually ended up in `body` — writing the requested codec for data
        // `compress()` left alone would make `decode` hand it to the wrong decompressor.
        let should_compress = compression.compression_type != CompressionType::None
            && raw.len() >= compression.min_compress_bytes;

        let (codec, body) = if should_compress {
            let compressed = compress(&raw, compression)
                .map_err(|e| WalError::Serialization(format!("batch compress: {e}")))?;
            (compression.compression_type, compressed)
        } else {
            (CompressionType::None, raw)
        };

        let mut out = Vec::with_capacity(Self::HEADER_LEN + body.len());
        out.push(BATCH_VERSION);
        out.push(codec as u8);
        out.extend_from_slice(&raw_len.to_le_bytes());
        out.extend_from_slice(&body);
        Ok(out)
    }

    /// Rejects unknown versions, codecs and tags, lengths past the end, and trailing
    /// bytes.
    pub fn decode(bytes: &[u8]) -> Result<Batch, WalError> {
        let header = bytes.get(0..6).ok_or_else(|| {
            WalError::Serialization("batch payload shorter than its header".to_string())
        })?;
        let version = header[0];
        if version != BATCH_VERSION {
            return Err(WalError::Serialization(format!(
                "unsupported batch version {version}"
            )));
        }
        let codec_byte = header[1];
        let raw_len = u32::from_le_bytes(header[2..6].try_into().expect("4-byte slice")) as usize;
        let body = &bytes[6..];

        // Reject an oversized claimed size *before* decompressing anything: `raw_len` is
        // attacker-controlled (it comes from the frame we're decoding), and bounding it
        // here means the bounded decompress below never has to trust more than
        // MAX_PAYLOAD_LEN worth of output, regardless of what the compressed body
        // itself could be coaxed into producing.
        if raw_len > MAX_PAYLOAD_LEN {
            return Err(WalError::Serialization(format!(
                "batch raw_len {raw_len} exceeds the {MAX_PAYLOAD_LEN}-byte limit"
            )));
        }

        let codec = CompressionType::from_u8(codec_byte)
            .ok_or_else(|| WalError::Serialization(format!("unknown batch codec {codec_byte}")))?;

        // Bounded to `raw_len`: a compressed `body` that decompresses to more than the
        // batch itself claims is a decompression bomb, and this must not be allowed to
        // allocate past that claim before noticing.
        // Only compressed payloads need a temporary buffer. The op decoder
        // copies each owned field directly from the validated slice.
        let decompressed;
        let raw = if codec == CompressionType::None {
            body
        } else {
            decompressed = decompress_bounded(body, codec, raw_len)
                .map_err(|e| WalError::Serialization(format!("batch decompress: {e}")))?;
            decompressed.as_slice()
        };

        if raw.len() != raw_len {
            return Err(WalError::Serialization(format!(
                "batch raw_len {raw_len} does not match decoded length {}",
                raw.len()
            )));
        }

        decode_ops(raw)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn raw_len_is_the_encoded_length_of_the_ops() {
        for (puts, deletes) in [(0, 0), (1, 0), (0, 1), (3, 2)] {
            let mut ops = Vec::new();
            for i in 0..puts {
                ops.push(BatchOp::Put {
                    key: vec![1; i],
                    value: vec![2; 10 * i],
                });
            }
            for i in 0..deletes {
                ops.push(BatchOp::Delete { key: vec![3; i] });
            }
            let bytes = (0..puts).map(|i| 11 * i).sum::<usize>() + (0..deletes).sum::<usize>();
            assert_eq!(
                encode_ops(&ops).len(),
                Batch::raw_len(puts, deletes, bytes),
                "{puts} puts, {deletes} deletes"
            );
        }
    }

    #[test]
    fn outbox_codec_checks_ids_and_lengths() {
        let batch = Batch {
            ops: vec![
                BatchOp::OutboxPut {
                    id: "é".into(),
                    payload: vec![0xff, 0, 1],
                },
                BatchOp::OutboxRemove {
                    id: "removed".into(),
                },
            ],
        };
        for cfg in [CompressionConfig::none(), lz4()] {
            let bytes = batch.encode(&cfg).unwrap();
            assert_eq!(Batch::decode(&bytes).unwrap(), batch);
        }
        let raw = encode_ops(&batch.ops);
        assert_eq!(raw[4], 3);
        assert_eq!(raw[18], 4);
        for end in 0..raw.len() {
            assert!(decode_ops(&raw[..end]).is_err());
        }
        for offset in [9, 23] {
            let mut broken = raw.clone();
            broken[offset] = 0xff;
            assert!(decode_ops(&broken).is_err());
        }
    }

    #[test]
    fn event_idx_is_stored_not_positional() {
        let event = |idx| BatchOp::Event {
            idx,
            stream: "users:0".into(),
            payload: vec![1],
        };
        let batch = Batch {
            ops: vec![event(0), event(2)],
        };
        for config in [CompressionConfig::none(), lz4()] {
            assert_eq!(
                Batch::decode(&batch.encode(&config).unwrap()).unwrap(),
                batch
            );
        }
        let raw = encode_ops(&[event(2), event(2)]);
        assert!(decode_ops(&raw).is_err());
        let mut bytes = batch.encode(&CompressionConfig::none()).unwrap();
        bytes[6..].copy_from_slice(&raw);
        assert!(Batch::decode(&bytes).is_err());
        assert!(Batch {
            ops: vec![event(2), event(2)]
        }
        .encode(&CompressionConfig::none())
        .is_err());
    }
    fn lz4() -> CompressionConfig {
        CompressionConfig {
            compression_type: CompressionType::Lz4,
            min_compress_bytes: 0,
            compression_level: 3,
        }
    }

    /// One put whose op list is `raw_len` bytes: `count | tag | klen | "k" | vlen | value`.
    fn one_put_of_raw_len(raw_len: usize) -> Batch {
        Batch {
            ops: vec![BatchOp::Put {
                key: b"k".to_vec(),
                value: vec![b'x'; raw_len - (4 + 1 + 4 + 1 + 4)],
            }],
        }
    }

    #[test]
    fn codec_matches_body_on_both_sides_of_compression_threshold() {
        let config = CompressionConfig {
            min_compress_bytes: 256,
            ..lz4()
        };
        for (len, codec) in [(255, CompressionType::None), (256, CompressionType::Lz4)] {
            let batch = one_put_of_raw_len(len);
            let bytes = batch.encode(&config).unwrap();
            assert_eq!(bytes[1], codec as u8);
            assert_eq!(Batch::decode(&bytes).unwrap(), batch);
        }
    }

    /// STO-12: `decode` refuses `raw_len > MAX_PAYLOAD_LEN`, so `encode` refuses it too
    /// (`RecordTooLarge`), however small it compresses, and in every codec.
    #[test]
    fn encode_refuses_a_raw_batch_the_decoder_would_refuse() {
        let batch = one_put_of_raw_len(MAX_PAYLOAD_LEN + 1);
        for cfg in [CompressionConfig::none(), lz4()] {
            let err = batch.encode(&cfg).unwrap_err();
            assert!(
                matches!(err, WalError::RecordTooLarge { len, max, .. }
                    if len == MAX_PAYLOAD_LEN + 1 && max == MAX_PAYLOAD_LEN),
                "{cfg:?}: {err}"
            );
        }
    }

    /// The limit is inclusive: a raw batch of exactly `MAX_PAYLOAD_LEN` round-trips.
    #[test]
    fn a_raw_batch_of_exactly_the_limit_round_trips() {
        let batch = one_put_of_raw_len(MAX_PAYLOAD_LEN);
        let bytes = batch.encode(&lz4()).unwrap();
        assert!(bytes.len() < MAX_PAYLOAD_LEN / 100, "{} bytes", bytes.len());
        assert!(Batch::decode(&bytes).unwrap() == batch);
    }
}
