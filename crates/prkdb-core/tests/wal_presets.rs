//! Admission limits and durability must hold for each public configuration preset.
use prkdb_core::wal::{compression::CompressionType, SyncMode, WalConfig};
use std::path::Path;

#[test]
fn presets_keep_durable_limits_and_distinct_workload_settings() {
    let cases = [
        (
            WalConfig::default(),
            "./wal",
            1 << 30,
            100,
            CompressionType::Lz4,
        ),
        (
            WalConfig::production_config(),
            "./wal",
            1 << 30,
            100,
            CompressionType::Lz4,
        ),
        (
            WalConfig::test_config(),
            "./test_wal",
            1 << 20,
            10,
            CompressionType::None,
        ),
        (
            WalConfig::benchmark_config(),
            "./bench_wal",
            1 << 30,
            1000,
            CompressionType::None,
        ),
        (
            WalConfig::compression_optimized("archive".into()),
            "archive",
            1 << 30,
            100,
            CompressionType::Zstd,
        ),
    ];
    for (preset, directory, segment, batch, codec) in cases {
        assert_eq!(preset.log_dir, Path::new(directory));
        assert_eq!(preset.segment_bytes, segment);
        assert_eq!(preset.batch_size, batch);
        assert_eq!(preset.compression.compression_type, codec);
        assert_eq!(preset.sync_mode, SyncMode::Durable);
        assert_eq!(preset.sync_interval_ms, 10);
        assert_eq!(preset.max_batch_bytes, 16 << 20);
        assert_eq!(preset.max_queued_bytes, 64 << 20);
    }
}
