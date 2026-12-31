// Only compiled in a disposable archive. The driver appends the pinned record
// generator and open helpers from iai_hot_paths.rs to this source.
#[allow(dead_code)]
#[path = "support/stream_measurement.rs"]
mod stream_measurement;

use prkdb::stream_log::{ReadLimits, StartAt, StreamLog};
use prkdb_core::wal::records::Record;
use std::hint::black_box;
use stream_measurement::stream_config;
use tokio::runtime::{Builder, Runtime};

fn main() {
    let args: Vec<_> = std::env::args().collect();
    let [_, opener, writer] = args.as_slice() else {
        panic!("expected opener and writer controls")
    };
    let dir = tempfile::tempdir().unwrap();
    let rt = current_thread_runtime();
    let log = match opener.as_str() {
        "shared" => open_stream(&rt, dir.path()),
        "joined" => {
            let (tx, rx) = std::sync::mpsc::channel();
            let setup = Builder::new_current_thread()
                .enable_all()
                .on_thread_stop(move || tx.send(()).unwrap())
                .build()
                .unwrap();
            let log = open_stream(&setup, dir.path());
            drop(setup);
            // Requiring a stop notification also detects a missing setup worker.
            assert!(rx.try_recv().is_ok(), "opener did not exit");
            log
        }
        _ => panic!("invalid opener"),
    };
    let first = log.next_offset();
    assert_eq!(first.raw(), 1 << 16);
    match writer.as_str() {
        "cold" => {}
        "sync" => assert_eq!(rt.block_on(log.sync()).unwrap(), first),
        _ => panic!("invalid writer"),
    }
    assert_eq!(log.next_offset(), first);
    let records = stream_records();
    let ack = black_box(rt.block_on(log.append(black_box(records))).unwrap());
    assert_eq!(ack.first(), first);
    assert_eq!(ack.count as usize, STREAM_RECORDS);
    let end = log.next_offset();
    assert_eq!(rt.block_on(log.sync()).unwrap(), end);
    drop(log);

    let reopened = open_stream(&rt, dir.path());
    assert_eq!(reopened.next_offset(), end);
    let batch = rt
        .block_on(reopened.read_from(StartAt::Earliest, ReadLimits::default()))
        .unwrap();
    assert_eq!(batch.high_watermark, end);
    // Resume follows the last record. The high watermark starts the next frame.
    assert_eq!(batch.next.raw(), ack.last().raw() + 1);
    let rest = rt
        .block_on(reopened.read_from(StartAt::Offset(batch.next), ReadLimits::default()))
        .unwrap();
    assert!(rest.records.is_empty());
    assert_eq!(rest.high_watermark, end);
    assert_eq!(batch.records.len(), STREAM_RECORDS);
    let mut bytes = 0;
    for (i, (stored, expected)) in batch.records.iter().zip(stream_records()).enumerate() {
        assert_eq!(stored.offset, ack.offset(i as u32));
        assert_eq!(stored.key, expected.key);
        assert_eq!(stored.value, expected.value);
        assert_eq!(stored.headers, expected.headers);
        bytes += stored.value.len();
    }
    println!("ok {opener} {writer} {} {bytes}", batch.records.len());
}
