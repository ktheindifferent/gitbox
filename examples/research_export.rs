//! Minimal programmatic repository-to-Parquet export.

use std::path::PathBuf;

use gitbox::parquet_export::{
    ParquetMetadata, ParquetOptions, ParquetWriteOutcome, write_parquet_with_options,
};
use gitbox::research::ResearchPolicy;

fn main() -> Result<(), String> {
    let mut arguments = std::env::args_os().skip(1);
    let repository = PathBuf::from(
        arguments
            .next()
            .ok_or_else(|| "usage: research_export <checkout> <output.parquet>".to_string())?,
    );
    let output = PathBuf::from(
        arguments
            .next()
            .ok_or_else(|| "usage: research_export <checkout> <output.parquet>".to_string())?,
    );

    let outcome = write_parquet_with_options(
        &repository,
        &output,
        ParquetMetadata {
            source: "local",
            provider: "gitea",
            source_name: "library-example",
            repo_path: "local/repository",
            api_metadata_json: r#"{"source":"local-example"}"#,
        },
        ParquetOptions {
            compress: true,
            extract_documents: false,
            extract_binaries: false,
            research_policy: ResearchPolicy {
                minimum_retained_bytes: 4096,
                filter_dangerous_repositories: true,
            },
        },
    )?;

    match outcome {
        ParquetWriteOutcome::Written(stats) => {
            println!("wrote {} retained UTF-8 bytes", stats.bytes);
        }
        ParquetWriteOutcome::Filtered(filtered) => {
            println!("filtered repository: {:?}", filtered.reason);
        }
    }
    Ok(())
}
