//! The allocation bounds on malformed batches and long scans are part of the
//! reader contract. Keep the allocator local to this integration test binary.
use prkdb_core::{
    vfs::{StdVfs, Vfs},
    wal::{
        batch::{Batch, BatchOp},
        frame::{encode_frame, FrameKind, FRAME_HEADER_LEN},
        segment::{scan_segment, write_segment_header, SEGMENT_HEADER_LEN},
        CompressionConfig,
    },
};
use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
};

struct Recorder;
#[global_allocator]
static ALLOCATOR: Recorder = Recorder;

thread_local! {
    // Neither the initializer nor the update allocates or runs a destructor.
    static PEAK: Cell<usize> = const { Cell::new(0) };
}

fn observe(bytes: usize) {
    PEAK.with(|peak| peak.set(peak.get().max(bytes)));
}

// SAFETY: forward the caller's exact pointer and layout to System. The recorder
// never reads the allocation and never changes the returned pointer.
unsafe impl GlobalAlloc for Recorder {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        observe(layout.size());
        // SAFETY: same contract and layout as the caller.
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: all allocations in this binary are from System.
        unsafe { System.dealloc(ptr, layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        observe(new_size);
        // SAFETY: all three arguments are unchanged.
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[test]
fn truncated_batch_never_reserves_space_for_impossible_operations() {
    let batch = Batch {
        ops: vec![BatchOp::Delete { key: vec![] }; 64],
    };
    let mut bytes = batch.encode(&CompressionConfig::none()).unwrap();
    // The raw body begins after version, codec and raw length. It has room
    // for exactly 64 minimum-size deletes, regardless of the declared count.
    bytes[6..10].copy_from_slice(&2048u32.to_le_bytes());
    PEAK.set(0);
    let result = Batch::decode(&bytes);
    let peak = PEAK.get();
    assert!(result.is_err());
    assert!(
        peak <= 64 * size_of::<BatchOp>(),
        "largest request was {peak} bytes"
    );
}

#[test]
fn a_scan_reuses_consumed_windows_instead_of_buffering_the_segment() {
    const CHUNK: usize = 1024 * 1024;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("test.wal");
    let file = StdVfs.create(&path).unwrap();
    write_segment_header(&*file, 1).unwrap();
    let mut frame = Vec::new();
    let payload = vec![3; CHUNK - FRAME_HEADER_LEN];
    for lsn in 1..=8 {
        frame.clear();
        encode_frame(&mut frame, lsn, FrameKind::Batch, &payload);
        file.write_at(SEGMENT_HEADER_LEN + (lsn - 1) * CHUNK as u64, &frame)
            .unwrap();
    }
    PEAK.set(0);
    let scan = scan_segment(&*file, &path, 1, &mut |_, _, _| Ok(())).unwrap();
    let peak = PEAK.get();
    assert_eq!(scan.next_lsn, 9);
    assert!(peak <= 2 * CHUNK, "largest request was {peak} bytes");
}

#[test]
fn compact_deletes_fit_without_growing_the_operation_vector() {
    let batch = Batch {
        ops: vec![BatchOp::Delete { key: vec![] }; 65],
    };
    let bytes = batch.encode(&CompressionConfig::none()).unwrap();
    PEAK.set(0);
    let decoded = Batch::decode(&bytes).unwrap();
    let peak = PEAK.get();
    assert_eq!(decoded.ops, batch.ops);
    assert!(
        peak <= 65 * size_of::<BatchOp>(),
        "largest request was {peak} bytes"
    );
}

#[test]
fn truncated_single_operations_validate_fields_before_allocating_them() {
    use prkdb_core::serialization::zerocopy::ZeroCopyLogHeader;
    use prkdb_core::wal::log_record::{LogOperation, LogRecord};
    use zerocopy::AsBytes;

    // Include the exact upper edge of the small-record claim tier. Leave
    // the field length intact and truncate the final byte in a valid frame.
    for put in [true, false] {
        for len in [4096, 131072] {
            let prefix = if len > 65535 { 5 } else { 3 };
            let field = vec![9; len + 1 - prefix - if put { 3 } else { 2 }];
            let operation = if put {
                LogOperation::Put {
                    collection: String::new(),
                    id: vec![],
                    data: field,
                }
            } else {
                LogOperation::Delete {
                    collection: String::new(),
                    id: field,
                }
            };
            let mut payload =
                bincode::encode_to_vec(operation, bincode::config::standard()).unwrap();
            assert_eq!(payload.len(), len + 1);
            payload.pop();
            let header = ZeroCopyLogHeader {
                offset: 1,
                timestamp: 0,
                checksum: crc32fast::hash(&payload),
                payload_len: len as u32,
                compression_type: 0,
                _padding: [0; 7],
            };
            let bytes = [header.as_bytes(), &payload].concat();
            PEAK.set(0);
            let result = LogRecord::deserialize(&bytes);
            let peak = PEAK.get();
            assert!(result.is_err(), "put={put} len={len}");
            assert!(peak < 1024, "put={put} len={len} reserved {peak} bytes");
        }
    }
}

#[test]
fn large_single_writes_keep_the_scaled_claim_limit() {
    use prkdb_core::wal::log_record::{LogOperation, LogRecord};
    let bytes = LogRecord::new(LogOperation::Put {
        collection: String::new(),
        id: vec![1],
        data: vec![2; 1 << 20],
    })
    .serialize();
    let record = LogRecord::deserialize(&bytes).unwrap();
    assert_eq!(record.serialize(), bytes);
}
