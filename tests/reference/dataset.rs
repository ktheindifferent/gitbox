// SPDX-License-Identifier: GPL-3.0-only
//! Drive the pinned Rust library with Gitbox's dataset arguments.
use gitbox::parquet_export::{ParquetMetadata, write_parquet};
use std::{env, fs, path::Path};

fn main() -> Result<(), String> {
    let args: Vec<String> = env::args().skip(1).collect();
    let [
        repo,
        output,
        source,
        provider,
        source_name,
        repo_path,
        metadata,
        flags @ ..,
    ] = &args[..]
    else {
        return Err("expected REPOSITORY OUTPUT API_URL PROVIDER SOURCE_NAME REPO_PATH METADATA_JSON_FILE [OPTIONS]".into());
    };
    let raw = fs::read_to_string(metadata).map_err(|e| e.to_string())?;
    let mut compress = false;
    let mut documents = false;
    let mut binaries = false;
    for flag in flags {
        match flag.as_str() {
            "--compress" => compress = true,
            "--extract-documents" => documents = true,
            "--extract-binaries" => binaries = true,
            _ => return Err(format!("unknown dataset option {flag}")),
        }
    }
    let stats = write_parquet(
        Path::new(repo),
        Path::new(output),
        ParquetMetadata {
            source,
            provider,
            source_name,
            repo_path,
            api_metadata_json: &raw,
        },
        compress,
        documents,
        binaries,
    )?;
    println!(
        "{},{},{},{}",
        stats.commit_id, stats.included_files, stats.excluded_files, stats.bytes
    );
    Ok(())
}
