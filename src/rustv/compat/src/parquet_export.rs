// SPDX-License-Identifier: GPL-3.0-only
use crate::archive::ArchiveStats;
use crate::research::{DangerousFinding, ResearchPolicy};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{collections::BTreeMap, path::Path};

#[derive(Serialize)]
pub struct ParquetMetadata<'a> {
    pub source: &'a str,
    pub provider: &'a str,
    pub source_name: &'a str,
    pub repo_path: &'a str,
    pub api_metadata_json: &'a str,
}
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct ParquetSnapshotIdentity {
    pub schema_version: String,
    pub source: String,
    pub provider: String,
    pub source_name: String,
    pub repo_path: String,
    pub commit_id: String,
    pub export_profile: String,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParquetStats {
    pub commit_id: String,
    pub included_files: usize,
    pub excluded_files: usize,
    pub documents_converted: usize,
    pub document_failures: usize,
    pub document_failure_reasons: Vec<(String, usize)>,
    pub binaries_summarized: usize,
    pub bytes: u64,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParquetWriteOutcome {
    Written(ParquetStats),
    Filtered(ParquetFiltered),
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParquetFiltered {
    pub stats: ParquetStats,
    pub effective_profile: String,
    pub reason: ParquetFilterReason,
}
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub enum ParquetFilterReason {
    Dangerous {
        findings: Vec<DangerousFinding>,
    },
    TooSmall {
        retained_bytes: u64,
        minimum_bytes: u64,
    },
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ParquetOptions {
    pub compress: bool,
    pub extract_documents: bool,
    pub extract_binaries: bool,
    pub research_policy: ResearchPolicy,
}
impl ParquetOptions {
    fn wire(self) -> Value {
        json!({"compress": self.compress, "extract_documents": self.extract_documents,
            "extract_binaries": self.extract_binaries,
            "research": {"minimum": self.research_policy.minimum_retained_bytes,
                         "dangerous": self.research_policy.filter_dangerous_repositories}})
    }
}
pub fn read_parquet_snapshot_identity(path: &Path) -> Result<ParquetSnapshotIdentity, String> {
    crate::worker::call("identity", &[path], Value::Null)
}
pub fn document_capability_summary() -> String {
    crate::worker::call("document-capabilities", &[], Value::Null)
        .expect("query RustV document engines")
}
pub fn export_profile(compress: bool, extract_documents: bool, extract_binaries: bool) -> String {
    export_profile_with_policy(
        compress,
        extract_documents,
        extract_binaries,
        ResearchPolicy::default(),
    )
}
pub fn export_profile_with_policy(
    compress: bool,
    extract_documents: bool,
    extract_binaries: bool,
    policy: ResearchPolicy,
) -> String {
    let options = ParquetOptions {
        compress,
        extract_documents,
        extract_binaries,
        research_policy: policy,
    };
    crate::worker::call("profile", &[], options.wire()).expect("query the RustV export profile")
}
pub fn write_parquet(
    repo_path: &Path,
    output_path: &Path,
    metadata: ParquetMetadata<'_>,
    compress: bool,
    extract_documents: bool,
    extract_binaries: bool,
) -> Result<ParquetStats, String> {
    match write_parquet_with_policy(
        repo_path,
        output_path,
        metadata,
        compress,
        extract_documents,
        extract_binaries,
        ResearchPolicy::default(),
    )? {
        ParquetWriteOutcome::Written(stats) => Ok(stats),
        ParquetWriteOutcome::Filtered(_) => {
            Err("disabled research policy unexpectedly filtered a repository".into())
        }
    }
}
pub fn write_parquet_with_policy(
    repo_path: &Path,
    output_path: &Path,
    metadata: ParquetMetadata<'_>,
    compress: bool,
    extract_documents: bool,
    extract_binaries: bool,
    research_policy: ResearchPolicy,
) -> Result<ParquetWriteOutcome, String> {
    write_parquet_with_options(
        repo_path,
        output_path,
        metadata,
        ParquetOptions {
            compress,
            extract_documents,
            extract_binaries,
            research_policy,
        },
    )
}
pub fn write_parquet_with_options(
    repo_path: &Path,
    output_path: &Path,
    metadata: ParquetMetadata<'_>,
    options: ParquetOptions,
) -> Result<ParquetWriteOutcome, String> {
    #[derive(Deserialize)]
    struct Response {
        stats: ArchiveStats,
        conversions: Conversions,
        filter: Option<Filter>,
    }
    #[derive(Deserialize)]
    struct Conversions {
        documents: usize,
        failures: usize,
        reasons: BTreeMap<String, usize>,
        binaries: usize,
    }
    #[derive(Deserialize)]
    struct Filter {
        effective_profile: String,
        reason: ParquetFilterReason,
    }
    let result: Response = crate::worker::call(
        "parquet",
        &[repo_path, output_path],
        json!({"metadata": metadata, "options": options.wire()}),
    )?;
    let stats = ParquetStats {
        commit_id: result.stats.commit_id,
        included_files: result.stats.included_files,
        excluded_files: result.stats.excluded_files,
        bytes: result.stats.bytes,
        documents_converted: result.conversions.documents,
        document_failures: result.conversions.failures,
        document_failure_reasons: result.conversions.reasons.into_iter().collect(),
        binaries_summarized: result.conversions.binaries,
    };
    Ok(match result.filter {
        None => ParquetWriteOutcome::Written(stats),
        Some(filter) => ParquetWriteOutcome::Filtered(ParquetFiltered {
            stats,
            effective_profile: filter.effective_profile,
            reason: filter.reason,
        }),
    })
}
