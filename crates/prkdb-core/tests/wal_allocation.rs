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
