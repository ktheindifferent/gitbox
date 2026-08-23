use std::path::Path;

use gitbox::{archive, parquet_export, parquet_shard, research};

#[test]
fn curated_export_modules_are_available_to_external_users() {
    let _archive_writer = archive::write_archive;
    let _parquet_writer = parquet_export::write_parquet;
    let _snapshot_reader = parquet_export::read_parquet_snapshot_identity;

    let options = parquet_shard::ShardOptions::default();
    assert_eq!(options.target_bytes, parquet_shard::DEFAULT_TARGET_BYTES);
    assert_eq!(
        parquet_shard::shard_output_directory(Path::new("dataset/parquet")),
        Path::new("dataset/parquet-shards")
    );

    let policy = research::ResearchPolicy::default();
    assert!(policy.is_disabled());
}
