// SPDX-License-Identifier: GPL-3.0-only
use serde::Deserialize;
use serde_json::json;
use std::path::Path;

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct ArchiveStats {
    pub commit_id: String,
    pub included_files: usize,
    pub excluded_files: usize,
    pub bytes: u64,
}
pub fn write_archive(
    repo_path: &Path,
    output_path: &Path,
    archive_prefix: &str,
    compress: bool,
) -> Result<ArchiveStats, String> {
    crate::worker::call(
        "archive",
        &[repo_path, output_path],
        json!({"prefix": archive_prefix, "compress": compress}),
    )
}
