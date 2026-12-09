//! Reusable export primitives and the implementation backing the `gitbox` CLI.

mod app;
mod mcp;

pub mod research;

#[path = "archive.rs"]
mod archive_impl;
#[path = "filter_receipt.rs"]
mod filter_receipt_impl;
#[path = "parquet_export.rs"]
mod parquet_export_impl;
#[path = "parquet_shard.rs"]
mod parquet_shard_impl;

/// Deterministic repository archive creation.
pub mod archive {
    pub use crate::archive_impl::{ArchiveStats, write_archive};
}

/// Durable proof that a repository snapshot was intentionally excluded from
/// the active Parquet training dataset by a research policy.
pub mod filter_receipt {
    pub use crate::filter_receipt_impl::{
        FILTERED_RECEIPT_SCHEMA_VERSION, FilteredFinding, FilteredOutcome, FilteredReceipt,
        FilteredReceiptIdentity, load_verified_filtered_receipt, read_filtered_receipt,
        write_filtered_receipt_create_new, write_filtered_receipt_replace,
    };
}

/// Per-repository Parquet export and snapshot inspection.
pub mod parquet_export {
    pub use crate::parquet_export_impl::{
        ParquetFilterReason, ParquetFiltered, ParquetMetadata, ParquetOptions,
        ParquetSnapshotIdentity, ParquetStats, ParquetWriteOutcome, document_capability_summary,
        export_profile, export_profile_with_policy, read_parquet_snapshot_identity, write_parquet,
        write_parquet_with_options, write_parquet_with_policy,
    };
}

/// Combining loose repository Parquet exports into immutable shards.
pub mod parquet_shard {
    pub use crate::parquet_shard_impl::{
        DEFAULT_TARGET_BYTES, ShardOptions, ShardRepositoryKey, ShardRetireStats, ShardStats,
        VerifiedShardIndex, has_loose_parquet_files, load_verified_shard_index,
        retire_repository_rows, shard_output_directory, shard_parquet_directory,
    };
}

/// Runs the command-line application and returns its process exit status.
///
/// Library users normally use the export modules above. This entry point keeps
/// the binary adapter intentionally small while CLI orchestration is migrated
/// into reusable library APIs.
pub fn cli_main() -> std::process::ExitCode {
    app::cli_main()
}
