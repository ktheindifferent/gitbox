use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet};
use std::ffi::{OsStr, OsString};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use arrow_array::{Array, RecordBatch, StringArray};
use arrow_schema::Schema;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::{ArrowWriter, ProjectionMask};
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::metadata::KeyValue;
use parquet::file::properties::WriterProperties;
use parquet::file::reader::{FileReader, SerializedFileReader};
use serde_json::{Value, json};
use sha1::{Digest, Sha1};

pub const DEFAULT_TARGET_BYTES: u64 = 512 * 1024 * 1024;

const EMBEDDED_MANIFEST_KEY: &str = "gitbox.parquet-shard.manifest.v1";
const EMBEDDED_MANIFEST_VERSION: &str = "gitbox.parquet-shard.v1";
const SIDECAR_MANIFEST_VERSION: &str = "gitbox.parquet-shard-manifest.v1";
const SHARDS_DIRECTORY: &str = "parquet-shards";
const SHARD_LOCK_FILE: &str = ".gitbox-shard.lock";
const PART_PREFIX: &str = "part-";
const PART_SUFFIX: &str = ".parquet";
const REWRITE_TRANSACTION_PREFIX: &str = ".gitbox-shard-rewrite-";
const REWRITE_JOURNAL_FILE: &str = "journal.json";
const REWRITE_STAGED_DIRECTORY: &str = "new";
const REWRITE_RETIRED_DIRECTORY: &str = "old";
const REWRITE_JOURNAL_VERSION: &str = "gitbox.parquet-shard-rewrite.v1";

#[derive(Debug, Clone, Copy)]
pub struct ShardOptions {
    /// Approximate target based on the sum of the compressed per-repository inputs.
    pub target_bytes: u64,
    /// Remove per-repository Parquet files after their part is durably verified.
    pub remove_inputs: bool,
}

impl Default for ShardOptions {
    fn default() -> Self {
        Self {
            target_bytes: DEFAULT_TARGET_BYTES,
            remove_inputs: true,
        }
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ShardStats {
    pub shards_written: usize,
    pub rows_written: usize,
    pub existing_shards: usize,
    pub existing_rows: usize,
    pub existing_bytes: u64,
    pub duplicate_inputs: usize,
    pub input_files_removed: usize,
    /// Older physical repository rows removed from the active shard dataset.
    pub rows_superseded: usize,
    /// Existing parts copied forward because one or more rows were superseded.
    pub parts_rewritten: usize,
    /// Bytes in parts written by this call, excluding existing immutable parts.
    pub output_bytes: u64,
}

/// Stable repository identity used to retire previously packed training rows
/// after a later revision is intentionally filtered out.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ShardRepositoryKey {
    pub source: String,
    pub provider: String,
    pub source_name: String,
    pub repo_path: String,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ShardRetireStats {
    pub rows_superseded: usize,
    pub parts_rewritten: usize,
    pub shards_written: usize,
    pub output_bytes: u64,
}

/// A checksum-verified lookup of exports already packed into immutable shards.
/// Load this once per sync; lookups are then constant-time and do not rehash a
/// 512 MiB part for every repository.
#[derive(Debug, Default)]
pub struct VerifiedShardIndex {
    exports: HashMap<String, VerifiedShardReference>,
    #[allow(dead_code)]
    logical_repositories: HashSet<LogicalRepositoryKey>,
    stable_candidates: HashSet<StableResumeCandidateKey>,
    stable_exports: HashMap<StableResumeExportKey, VerifiedStableReference>,
}

impl VerifiedShardIndex {
    pub fn shard_for_export(&self, export_fingerprint: &str) -> Option<&Path> {
        self.exports
            .get(export_fingerprint)
            .map(|entry| entry.path.as_path())
    }

    /// Revalidates the cheap filesystem identity captured during the initial
    /// checksum pass. This detects replacement and in-place mutation before a
    /// packed export is used to authorize checkout deletion without rehashing a
    /// 512 MiB part once for every repository row.
    pub fn revalidate_export(&self, export_fingerprint: &str) -> Result<Option<&Path>, String> {
        let Some(entry) = self.exports.get(export_fingerprint) else {
            return Ok(None);
        };
        revalidate_reference(entry).map(Some)
    }

    /// Returns whether a verified shard contains a metadata-independent
    /// candidate for this source, repository, and export profile. This is only
    /// a pre-probe hint; callers must resolve the remote commit and finish with
    /// [`Self::revalidate_stable_export`] before reusing the record.
    pub fn has_stable_export_candidate(
        &self,
        source: &str,
        provider: &str,
        source_name: &str,
        repo_path: &str,
        profile: &str,
    ) -> bool {
        stable_resume_candidate_key(source, provider, source_name, repo_path, profile)
            .is_some_and(|key| self.stable_candidates.contains(&key))
    }

    /// Returns whether this verified index snapshot contains any active row for
    /// the logical repository, independent of its commit and export profile.
    /// Reload the index after a successful [`retire_repository_rows`] call;
    /// previously loaded indexes intentionally remain immutable snapshots.
    #[allow(dead_code)]
    pub fn has_logical_repository(
        &self,
        source: &str,
        provider: &str,
        source_name: &str,
        repo_path: &str,
    ) -> bool {
        stable_resume_candidate_key(source, provider, source_name, repo_path, "source-v1")
            .is_some_and(|candidate| {
                self.logical_repositories
                    .contains(&candidate.logical_repository_key())
            })
    }

    /// Finds an export by immutable snapshot identity while deliberately
    /// ignoring mutable provider API metadata. The selected shard and checksum
    /// sidecar are revalidated before the path is returned. When the same
    /// snapshot was exported with multiple metadata revisions, the record from
    /// the highest-numbered verified shard is selected deterministically.
    pub fn revalidate_stable_export(
        &self,
        source: &str,
        provider: &str,
        source_name: &str,
        repo_path: &str,
        profile: &str,
        commit_id: &str,
    ) -> Result<Option<&Path>, String> {
        let Some(candidate) =
            stable_resume_candidate_key(source, provider, source_name, repo_path, profile)
        else {
            return Ok(None);
        };
        if !valid_sha1_hex(commit_id) {
            return Ok(None);
        }
        let key = StableResumeExportKey {
            candidate,
            commit_id: commit_id.to_ascii_lowercase(),
        };
        let Some(entry) = self.stable_exports.get(&key) else {
            return Ok(None);
        };
        revalidate_reference(&entry.reference).map(Some)
    }

    pub fn len(&self) -> usize {
        self.exports.len()
    }

    pub fn is_empty(&self) -> bool {
        self.exports.is_empty()
    }
}

fn revalidate_reference(entry: &VerifiedShardReference) -> Result<&Path, String> {
    if path_identity(&entry.path, "Parquet shard")? != entry.part_identity {
        return Err(format!(
            "Parquet shard {} changed after its checksum was verified",
            entry.path.display()
        ));
    }
    let sidecar = part_sidecar_path(&entry.path);
    if path_identity(&sidecar, "Parquet shard manifest")? != entry.sidecar_identity {
        return Err(format!(
            "Parquet shard manifest {} changed after its checksum was verified",
            sidecar.display()
        ));
    }
    Ok(entry.path.as_path())
}

#[derive(Debug, Clone)]
struct VerifiedShardReference {
    path: PathBuf,
    part_identity: PathIdentity,
    sidecar_identity: PathIdentity,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct StableResumeCandidateKey {
    source: String,
    provider: String,
    source_name: String,
    repo_path: String,
    profile: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct StableResumeExportKey {
    candidate: StableResumeCandidateKey,
    commit_id: String,
}

#[derive(Debug, Clone)]
struct VerifiedStableReference {
    reference: VerifiedShardReference,
}

#[derive(Debug)]
struct StablePartExport {
    row_index: usize,
    candidate: StableResumeCandidateKey,
    commit_id: String,
}

#[derive(Debug, Clone)]
struct StableSnapshotIdentity {
    candidate: StableResumeCandidateKey,
    commit_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct LogicalRepositoryKey {
    source: String,
    provider: String,
    source_name: String,
    repo_path: String,
}

impl StableResumeCandidateKey {
    fn logical_repository_key(&self) -> LogicalRepositoryKey {
        LogicalRepositoryKey {
            source: self.source.clone(),
            provider: self.provider.clone(),
            source_name: self.source_name.clone(),
            repo_path: self.repo_path.clone(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct PathIdentity {
    size: u64,
    #[cfg(unix)]
    device: u64,
    #[cfg(unix)]
    inode: u64,
    #[cfg(unix)]
    modified_seconds: i64,
    #[cfg(unix)]
    modified_nanoseconds: i64,
    #[cfg(unix)]
    changed_seconds: i64,
    #[cfg(unix)]
    changed_nanoseconds: i64,
    #[cfg(not(unix))]
    modified: Option<SystemTime>,
}

impl PathIdentity {
    fn same_file_object(&self, other: &Self) -> bool {
        if self.size != other.size {
            return false;
        }
        #[cfg(unix)]
        {
            self.device == other.device && self.inode == other.inode
        }
        #[cfg(not(unix))]
        {
            true
        }
    }
}

#[derive(Debug, Clone)]
struct InputFile {
    path: PathBuf,
    relative_path: String,
    sidecar_path: PathBuf,
    size: u64,
    sha1: String,
    logical_id: String,
    export_fingerprint: Option<String>,
    stable_snapshot: Option<StableSnapshotIdentity>,
    schema: Arc<Schema>,
}

#[derive(Debug, Clone)]
struct InputManifest {
    fingerprint: String,
    commit_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ManifestInput {
    logical_id: String,
    export_fingerprint: Option<String>,
    source_path: String,
    source_size: u64,
    source_sha1: String,
}

pub fn shard_output_directory(parquet_root: &Path) -> PathBuf {
    parquet_root.with_file_name(SHARDS_DIRECTORY)
}

/// Physically removes every active row for the requested repositories using
/// the same copy-on-write transaction as changed-revision supersession. Parts
/// containing unrelated rows are rewritten before the originals are retired.
pub fn retire_repository_rows(
    parquet_root: &Path,
    repositories: &[ShardRepositoryKey],
) -> Result<ShardRetireStats, String> {
    if repositories.is_empty() {
        return Ok(ShardRetireStats::default());
    }
    let shards_root = shard_output_directory(parquet_root);
    match fs::symlink_metadata(&shards_root) {
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            return Ok(ShardRetireStats::default());
        }
        Err(err) => {
            return Err(format!(
                "cannot inspect Parquet shard directory {}: {err}",
                shards_root.display()
            ));
        }
        Ok(metadata) if !metadata.file_type().is_dir() => {
            return Err(format!(
                "Parquet shard path {} is not a safe directory",
                shards_root.display()
            ));
        }
        Ok(_) => {}
    }
    let requested = repositories
        .iter()
        .map(|repository| {
            stable_resume_candidate_key(
                &repository.source,
                &repository.provider,
                &repository.source_name,
                &repository.repo_path,
                "source-v1",
            )
            .map(|candidate| candidate.logical_repository_key())
            .ok_or_else(|| {
                format!(
                    "invalid Parquet shard repository identity {:?}",
                    repository.repo_path
                )
            })
        })
        .collect::<Result<HashSet<_>, _>>()?;
    let _lock = acquire_shard_lock(&shards_root)?;
    recover_rewrite_transactions(&shards_root)?;
    let existing_parts = load_existing_parts(&shards_root)?;
    let stable_rows = collect_existing_stable_rows(&existing_parts)?;
    let loser_rows = stable_rows
        .iter()
        .filter(|row| requested.contains(&row.candidate.logical_repository_key()))
        .map(|row| (row.part_position, row.row_index))
        .collect::<HashSet<_>>();
    if loser_rows.is_empty() {
        return Ok(ShardRetireStats::default());
    }
    let mut affected_part_positions = loser_rows
        .iter()
        .map(|(part_position, _)| *part_position)
        .collect::<HashSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();
    affected_part_positions.sort_unstable();
    let mut kept_rows = HashMap::new();
    for part_position in &affected_part_positions {
        let retained = (0..existing_parts[*part_position].inputs.len())
            .filter(|row_index| !loser_rows.contains(&(*part_position, *row_index)))
            .collect::<HashSet<_>>();
        kept_rows.insert(*part_position, retained);
    }
    let mut plan = RewritePlan {
        affected_part_positions,
        kept_rows,
        publish_inputs: Vec::new(),
        duplicate_inputs: Vec::new(),
        rows_superseded: loser_rows.len(),
    };
    let mut next_index = existing_parts
        .iter()
        .map(|part| part.index)
        .max()
        .map_or(0, |index| index.saturating_add(1));
    let mut stats = ShardStats {
        rows_superseded: plan.rows_superseded,
        parts_rewritten: plan.affected_part_positions.len(),
        ..ShardStats::default()
    };
    execute_rewrite_plan(
        parquet_root,
        &shards_root,
        &existing_parts,
        &mut next_index,
        &mut plan,
        ShardOptions {
            target_bytes: DEFAULT_TARGET_BYTES,
            remove_inputs: false,
        },
        &mut stats,
    )?;
    for part in load_existing_parts(&shards_root)? {
        if read_stable_part_exports(&part.path, &part.inputs)?
            .iter()
            .any(|row| requested.contains(&row.candidate.logical_repository_key()))
        {
            return Err(format!(
                "Parquet shard rewrite left a retired repository row in {}",
                part.path.display()
            ));
        }
    }
    Ok(ShardRetireStats {
        rows_superseded: stats.rows_superseded,
        parts_rewritten: stats.parts_rewritten,
        shards_written: stats.shards_written,
        output_bytes: stats.output_bytes,
    })
}

#[derive(Debug)]
struct ExistingPart {
    index: u64,
    path: PathBuf,
    inputs: Vec<ManifestInput>,
    schema: Arc<Schema>,
    size: u64,
}

#[derive(Debug, Clone)]
struct ExistingStableRow {
    part_position: usize,
    part_index: u64,
    row_index: usize,
    candidate: StableResumeCandidateKey,
    commit_id: String,
}

#[derive(Debug)]
struct RewritePlan {
    affected_part_positions: Vec<usize>,
    kept_rows: HashMap<usize, HashSet<usize>>,
    publish_inputs: Vec<InputFile>,
    duplicate_inputs: Vec<InputFile>,
    rows_superseded: usize,
}

#[derive(Debug)]
struct RewriteJournal {
    phase: RewritePhase,
    old_parts: Vec<String>,
    new_parts: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RewritePhase {
    Preparing,
    Ready,
}

/// Combines all per-repository Parquet files below `parquet_root` into immutable
/// sibling `parquet-shards/part-xxxxx.parquet` files. Existing parts are verified
/// and used as an idempotency index. A final part smaller than the target is
/// intentional.
pub fn shard_parquet_directory(
    parquet_root: &Path,
    options: ShardOptions,
) -> Result<ShardStats, String> {
    if options.target_bytes == 0 {
        return Err("Parquet shard target must be greater than zero bytes".to_string());
    }
    ensure_directory(parquet_root)?;
    let shards_root = shard_output_directory(parquet_root);
    ensure_directory(&shards_root)?;
    let _lock = acquire_shard_lock(&shards_root)?;
    recover_rewrite_transactions(&shards_root)?;
    cleanup_stale_partial_files(&shards_root)?;

    let existing_parts = load_existing_parts(&shards_root)?;
    let mut next_index = existing_parts
        .iter()
        .map(|part| part.index)
        .max()
        .map_or(0, |index| index.saturating_add(1));
    let mut dataset_schema: Option<Arc<Schema>> = None;
    let mut stats = ShardStats::default();

    for part in &existing_parts {
        match &dataset_schema {
            Some(schema) if schema.fields() != part.schema.fields() => {
                return Err(format!(
                    "Parquet shard {} has a schema incompatible with the existing dataset",
                    part.path.display()
                ));
            }
            None => dataset_schema = Some(Arc::clone(&part.schema)),
            _ => {}
        }
        stats.existing_shards += 1;
        stats.existing_rows += part.inputs.len();
        stats.existing_bytes = stats.existing_bytes.saturating_add(part.size);
    }
    let existing_stable_rows = collect_existing_stable_rows(&existing_parts)?;

    let mut input_paths = Vec::new();
    collect_input_paths(parquet_root, &mut input_paths)?;
    input_paths.sort();

    let mut inputs = Vec::with_capacity(input_paths.len());
    for input_path in input_paths {
        let input = inspect_input(parquet_root, &input_path)?;
        if options.remove_inputs && input.export_fingerprint.is_none() {
            return Err(format!(
                "refusing to remove Parquet input {} because it lacks a verified Gitbox export manifest",
                input.path.display()
            ));
        }
        match &dataset_schema {
            Some(schema) if schema.fields() != input.schema.fields() => {
                return Err(format!(
                    "per-repository Parquet file {} has a schema incompatible with the shard dataset",
                    input.path.display()
                ));
            }
            None => dataset_schema = Some(Arc::clone(&input.schema)),
            _ => {}
        }
        inputs.push(input);
    }

    let mut plan = build_rewrite_plan(&existing_parts, &existing_stable_rows, inputs)?;
    stats.duplicate_inputs = plan.duplicate_inputs.len();
    stats.rows_superseded = plan.rows_superseded;

    if plan.affected_part_positions.is_empty() {
        append_inputs(
            parquet_root,
            &shards_root,
            &mut next_index,
            std::mem::take(&mut plan.publish_inputs),
            options,
            &mut stats,
        )?;
    } else {
        stats.parts_rewritten = plan.affected_part_positions.len();
        execute_rewrite_plan(
            parquet_root,
            &shards_root,
            &existing_parts,
            &mut next_index,
            &mut plan,
            options,
            &mut stats,
        )?;
    }

    if options.remove_inputs {
        for input in plan.duplicate_inputs {
            remove_verified_input(parquet_root, &input)?;
            stats.input_files_removed += 1;
        }
    }

    Ok(stats)
}

fn collect_existing_stable_rows(parts: &[ExistingPart]) -> Result<Vec<ExistingStableRow>, String> {
    let mut rows = Vec::new();
    for (part_position, part) in parts.iter().enumerate() {
        for stable in read_stable_part_exports(&part.path, &part.inputs)? {
            if part.inputs[stable.row_index].export_fingerprint.is_none() {
                return Err(format!(
                    "Parquet shard {} stable row {} lacks an export fingerprint",
                    part.path.display(),
                    stable.row_index + 1
                ));
            }
            rows.push(ExistingStableRow {
                part_position,
                part_index: part.index,
                row_index: stable.row_index,
                candidate: stable.candidate,
                commit_id: stable.commit_id,
            });
        }
    }
    Ok(rows)
}

fn build_rewrite_plan(
    parts: &[ExistingPart],
    stable_rows: &[ExistingStableRow],
    inputs: Vec<InputFile>,
) -> Result<RewritePlan, String> {
    let mut existing_by_fingerprint = HashMap::new();
    for part in parts {
        for input in &part.inputs {
            let identity = manifest_dedupe_id(input);
            if existing_by_fingerprint
                .insert(identity.clone(), input)
                .is_some()
            {
                return Err(format!(
                    "duplicate export identity {identity} found in existing Parquet shards"
                ));
            }
        }
    }

    let mut rows_by_repository: HashMap<LogicalRepositoryKey, Vec<&ExistingStableRow>> =
        HashMap::new();
    for row in stable_rows {
        rows_by_repository
            .entry(row.candidate.logical_repository_key())
            .or_default()
            .push(row);
    }

    let mut input_by_repository = HashMap::new();
    let mut input_identities = HashSet::new();
    for (index, input) in inputs.iter().enumerate() {
        let identity = input_dedupe_id(input);
        if !input_identities.insert(identity.clone()) {
            return Err(format!(
                "multiple per-repository Parquet files contain export identity {identity}"
            ));
        }
        if let Some(existing) = existing_by_fingerprint.get(&identity) {
            let incoming = manifest_input(input);
            if *existing != &incoming {
                return Err(format!(
                    "Parquet input {} reuses export identity {identity} but does not exactly match the packed source record",
                    input.path.display()
                ));
            }
        }
        if let Some(snapshot) = &input.stable_snapshot {
            let key = snapshot.candidate.logical_repository_key();
            if input_by_repository.insert(key, index).is_some() {
                return Err(
                    "multiple per-repository Parquet files contain the same stable repository identity"
                        .to_string(),
                );
            }
        }
    }

    let mut duplicate_indices = HashSet::new();
    let mut publish_indices = HashSet::new();
    let mut loser_rows = HashSet::new();
    let mut affected_parts = HashSet::new();

    for (key, rows) in &rows_by_repository {
        let incoming = input_by_repository
            .get(key)
            .and_then(|index| inputs.get(*index));
        let winner = if let Some(input) = incoming {
            let snapshot = input
                .stable_snapshot
                .as_ref()
                .expect("stable input map contains only stable snapshots");
            rows.iter()
                .copied()
                .filter(|row| {
                    row.commit_id.eq_ignore_ascii_case(&snapshot.commit_id)
                        && row.candidate.profile == snapshot.candidate.profile
                })
                .max_by_key(|row| (row.part_index, row.row_index))
        } else {
            rows.iter()
                .copied()
                .max_by_key(|row| (row.part_index, row.row_index))
        };

        if let Some(input_index) = input_by_repository.get(key).copied() {
            if winner.is_some() {
                duplicate_indices.insert(input_index);
            } else {
                publish_indices.insert(input_index);
            }
        }

        for row in rows {
            let retained = winner.is_some_and(|winner| {
                winner.part_position == row.part_position && winner.row_index == row.row_index
            });
            if !retained {
                loser_rows.insert((row.part_position, row.row_index));
            }
        }
        if rows.len() > usize::from(winner.is_some()) {
            for row in rows {
                affected_parts.insert(row.part_position);
            }
        }
    }

    for (index, input) in inputs.iter().enumerate() {
        if duplicate_indices.contains(&index) || publish_indices.contains(&index) {
            continue;
        }
        if input.stable_snapshot.is_some() {
            publish_indices.insert(index);
            continue;
        }
        let dedupe_id = input_dedupe_id(input);
        if let Some(existing) = existing_by_fingerprint.get(&dedupe_id) {
            let incoming = manifest_input(input);
            if *existing != &incoming {
                return Err(format!(
                    "Parquet input {} reuses export identity {dedupe_id} but does not exactly match the packed source record",
                    input.path.display()
                ));
            }
            duplicate_indices.insert(index);
        } else {
            publish_indices.insert(index);
        }
    }

    let mut affected_part_positions = affected_parts.into_iter().collect::<Vec<_>>();
    affected_part_positions.sort_unstable();
    let mut kept_rows = HashMap::new();
    for part_position in &affected_part_positions {
        let mut retained = (0..parts[*part_position].inputs.len()).collect::<HashSet<_>>();
        retained.retain(|row_index| !loser_rows.contains(&(*part_position, *row_index)));
        kept_rows.insert(*part_position, retained);
    }

    let mut publish_inputs = Vec::new();
    let mut duplicate_inputs = Vec::new();
    for (index, input) in inputs.into_iter().enumerate() {
        if duplicate_indices.contains(&index) {
            duplicate_inputs.push(input);
        } else if publish_indices.contains(&index) {
            publish_inputs.push(input);
        }
    }

    Ok(RewritePlan {
        affected_part_positions,
        kept_rows,
        publish_inputs,
        duplicate_inputs,
        rows_superseded: loser_rows.len(),
    })
}

fn append_inputs(
    parquet_root: &Path,
    output_root: &Path,
    next_index: &mut u64,
    inputs: Vec<InputFile>,
    options: ShardOptions,
    stats: &mut ShardStats,
) -> Result<(), String> {
    let mut pending = Vec::new();
    let mut pending_bytes = 0_u64;
    for input in inputs {
        if !pending.is_empty() && pending_bytes.saturating_add(input.size) > options.target_bytes {
            publish_input_batch(
                parquet_root,
                output_root,
                next_index,
                &mut pending,
                options,
                stats,
            )?;
            pending_bytes = 0;
        }
        pending_bytes = pending_bytes.saturating_add(input.size);
        pending.push(input);
        if pending_bytes >= options.target_bytes {
            publish_input_batch(
                parquet_root,
                output_root,
                next_index,
                &mut pending,
                options,
                stats,
            )?;
            pending_bytes = 0;
        }
    }
    if !pending.is_empty() {
        publish_input_batch(
            parquet_root,
            output_root,
            next_index,
            &mut pending,
            options,
            stats,
        )?;
    }
    Ok(())
}

fn publish_input_batch(
    parquet_root: &Path,
    output_root: &Path,
    next_index: &mut u64,
    pending: &mut Vec<InputFile>,
    options: ShardOptions,
    stats: &mut ShardStats,
) -> Result<(), String> {
    let published = publish_part(parquet_root, output_root, *next_index, pending, options)?;
    stats.shards_written += 1;
    stats.rows_written += pending.len();
    stats.output_bytes = stats.output_bytes.saturating_add(published.size);
    if published.inputs_removed {
        stats.input_files_removed += pending.len();
    }
    *next_index = next_index.saturating_add(1);
    pending.clear();
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn execute_rewrite_plan(
    parquet_root: &Path,
    shards_root: &Path,
    existing_parts: &[ExistingPart],
    next_index: &mut u64,
    plan: &mut RewritePlan,
    options: ShardOptions,
    stats: &mut ShardStats,
) -> Result<(), String> {
    let input_chunks = chunk_inputs(
        std::mem::take(&mut plan.publish_inputs),
        options.target_bytes,
    );
    let rewritten_parts = plan
        .affected_part_positions
        .iter()
        .copied()
        .filter(|position| {
            plan.kept_rows
                .get(position)
                .is_some_and(|rows| !rows.is_empty())
        })
        .collect::<Vec<_>>();
    let new_part_count = rewritten_parts.len().saturating_add(input_chunks.len());
    let new_indices = (0..new_part_count)
        .map(|offset| next_index.saturating_add(offset as u64))
        .collect::<Vec<_>>();
    let old_parts = plan
        .affected_part_positions
        .iter()
        .map(|position| part_file_name(&existing_parts[*position].path))
        .collect::<Result<Vec<_>, _>>()?;
    let new_parts = new_indices
        .iter()
        .map(|index| format!("{PART_PREFIX}{index:05}{PART_SUFFIX}"))
        .collect::<Vec<_>>();
    let transaction = claim_rewrite_transaction(shards_root)?;
    let staged_root = transaction.join(REWRITE_STAGED_DIRECTORY);
    let journal = RewriteJournal {
        phase: RewritePhase::Preparing,
        old_parts,
        new_parts,
    };
    write_rewrite_journal(&transaction, &journal)?;

    let mut new_index_position = 0usize;
    for part_position in rewritten_parts {
        let part = &existing_parts[part_position];
        let kept = plan.kept_rows.get(&part_position).ok_or_else(|| {
            format!(
                "rewrite plan lost retained rows for {}",
                part.path.display()
            )
        })?;
        let published = publish_rewritten_part(
            &staged_root,
            new_indices[new_index_position],
            part,
            kept,
            options.target_bytes,
        )?;
        stats.shards_written += 1;
        stats.output_bytes = stats.output_bytes.saturating_add(published.size);
        new_index_position += 1;
    }

    for inputs in &input_chunks {
        let published = publish_part(
            parquet_root,
            &staged_root,
            new_indices[new_index_position],
            inputs,
            ShardOptions {
                target_bytes: options.target_bytes,
                remove_inputs: false,
            },
        )?;
        stats.shards_written += 1;
        stats.rows_written += inputs.len();
        stats.output_bytes = stats.output_bytes.saturating_add(published.size);
        new_index_position += 1;
    }
    debug_assert_eq!(new_index_position, new_indices.len());

    write_rewrite_journal(
        &transaction,
        &RewriteJournal {
            phase: RewritePhase::Ready,
            old_parts: journal.old_parts.clone(),
            new_parts: journal.new_parts.clone(),
        },
    )?;
    finish_rewrite_transaction(shards_root, &transaction)?;
    *next_index = next_index.saturating_add(new_part_count as u64);

    if options.remove_inputs {
        for inputs in input_chunks {
            for input in inputs {
                remove_verified_input(parquet_root, &input)?;
                stats.input_files_removed += 1;
            }
        }
    }
    Ok(())
}

fn chunk_inputs(inputs: Vec<InputFile>, target_bytes: u64) -> Vec<Vec<InputFile>> {
    let mut chunks = Vec::new();
    let mut pending = Vec::new();
    let mut pending_bytes = 0_u64;
    for input in inputs {
        if !pending.is_empty() && pending_bytes.saturating_add(input.size) > target_bytes {
            chunks.push(std::mem::take(&mut pending));
            pending_bytes = 0;
        }
        pending_bytes = pending_bytes.saturating_add(input.size);
        pending.push(input);
        if pending_bytes >= target_bytes {
            chunks.push(std::mem::take(&mut pending));
            pending_bytes = 0;
        }
    }
    if !pending.is_empty() {
        chunks.push(pending);
    }
    chunks
}

fn publish_rewritten_part(
    output_root: &Path,
    index: u64,
    source: &ExistingPart,
    kept_rows: &HashSet<usize>,
    target_bytes: u64,
) -> Result<PublishedPart, String> {
    if kept_rows.is_empty() {
        return Err(format!(
            "refusing to publish an empty replacement for {}",
            source.path.display()
        ));
    }
    verify_existing_part_unchanged(source)?;
    let retained_inputs = source
        .inputs
        .iter()
        .enumerate()
        .filter(|(row, _)| kept_rows.contains(row))
        .map(|(_, input)| input.clone())
        .collect::<Vec<_>>();
    let part_path = output_root.join(format!("{PART_PREFIX}{index:05}{PART_SUFFIX}"));
    ensure_new_part_destination(&part_path)?;
    let embedded = embedded_manifest_from_records(&retained_inputs, target_bytes)?;
    let partial_path = unique_partial_path(&part_path)?;
    let partial_file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&partial_path)
        .map_err(|err| {
            format!(
                "cannot create rewritten Parquet shard {}: {err}",
                partial_path.display()
            )
        })?;
    let mut partial = PartialFile::new(partial_path);
    let properties = shard_writer_properties(&embedded)?;
    let mut writer =
        ArrowWriter::try_new(partial_file, Arc::clone(&source.schema), Some(properties))
            .map_err(|err| format!("cannot initialize rewritten Parquet shard: {err}"))?;
    let mut reader =
        ParquetRecordBatchReaderBuilder::try_new(File::open(&source.path).map_err(|err| {
            format!(
                "cannot open source Parquet shard {}: {err}",
                source.path.display()
            )
        })?)
        .map_err(|err| {
            format!(
                "cannot inspect source Parquet shard {}: {err}",
                source.path.display()
            )
        })?
        .build()
        .map_err(|err| {
            format!(
                "cannot read source Parquet shard {}: {err}",
                source.path.display()
            )
        })?;
    let mut row_index = 0usize;
    let mut written = 0usize;
    for batch in &mut reader {
        let batch = batch.map_err(|err| {
            format!(
                "cannot decode source Parquet shard {}: {err}",
                source.path.display()
            )
        })?;
        for row in 0..batch.num_rows() {
            if kept_rows.contains(&row_index) {
                writer.write(&batch.slice(row, 1)).map_err(|err| {
                    format!(
                        "cannot copy row {} from {}: {err}",
                        row_index + 1,
                        source.path.display()
                    )
                })?;
                written += 1;
            }
            row_index += 1;
        }
    }
    if row_index != source.inputs.len() || written != retained_inputs.len() {
        return Err(format!(
            "source Parquet shard {} changed row count while it was rewritten",
            source.path.display()
        ));
    }
    finish_staged_part(output_root, &part_path, &mut partial, writer, &embedded)?;
    verify_existing_part_unchanged(source)?;
    Ok(PublishedPart {
        size: fs::metadata(&part_path)
            .map_err(|err| format!("cannot inspect shard {}: {err}", part_path.display()))?
            .len(),
        inputs_removed: false,
    })
}

fn shard_writer_properties(embedded: &str) -> Result<WriterProperties, String> {
    let level = ZstdLevel::try_new(3)
        .map_err(|err| format!("cannot configure Parquet shard compression: {err}"))?;
    Ok(WriterProperties::builder()
        .set_compression(Compression::ZSTD(level))
        .set_dictionary_enabled(false)
        .set_max_row_group_row_count(Some(1))
        .set_key_value_metadata(Some(vec![KeyValue::new(
            EMBEDDED_MANIFEST_KEY.to_string(),
            embedded.to_string(),
        )]))
        .build())
}

fn finish_staged_part(
    output_root: &Path,
    part_path: &Path,
    partial: &mut PartialFile,
    mut writer: ArrowWriter<File>,
    embedded: &str,
) -> Result<(), String> {
    writer
        .finish()
        .map_err(|err| format!("cannot finish Parquet shard: {err}"))?;
    writer
        .inner()
        .sync_all()
        .map_err(|err| format!("cannot sync partial Parquet shard: {err}"))?;
    drop(writer);
    fs::hard_link(partial.path(), part_path).map_err(|err| {
        format!(
            "cannot publish immutable Parquet shard {}: {err}",
            part_path.display()
        )
    })?;
    fs::remove_file(partial.path()).map_err(|err| {
        format!(
            "published Parquet shard but cannot remove partial link {}: {err}",
            partial.path().display()
        )
    })?;
    sync_directory(output_root)?;
    partial.disarm();
    let mut permissions = fs::metadata(part_path)
        .map_err(|err| format!("cannot inspect shard {}: {err}", part_path.display()))?
        .permissions();
    permissions.set_readonly(true);
    fs::set_permissions(part_path, permissions).map_err(|err| {
        format!(
            "cannot mark immutable Parquet shard {} read-only: {err}",
            part_path.display()
        )
    })?;
    sync_directory(output_root)?;
    let size = fs::metadata(part_path)
        .map_err(|err| format!("cannot inspect shard {}: {err}", part_path.display()))?
        .len();
    let sha1 = file_sha1(part_path)?;
    write_part_sidecar(part_path, embedded, size, &sha1)?;
    verify_part_sidecar(part_path, embedded)
}

fn ensure_new_part_destination(path: &Path) -> Result<(), String> {
    match fs::symlink_metadata(path) {
        Ok(_) => Err(format!(
            "refusing to replace immutable Parquet shard {}",
            path.display()
        )),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(format!(
            "cannot inspect Parquet shard destination {}: {err}",
            path.display()
        )),
    }
}

fn verify_existing_part_unchanged(part: &ExistingPart) -> Result<(), String> {
    let loaded = load_existing_part(part.path.clone())?;
    if loaded.index != part.index
        || loaded.inputs != part.inputs
        || loaded.schema.fields() != part.schema.fields()
        || loaded.size != part.size
    {
        return Err(format!(
            "Parquet shard {} changed while planning its replacement",
            part.path.display()
        ));
    }
    Ok(())
}

fn claim_rewrite_transaction(shards_root: &Path) -> Result<PathBuf, String> {
    for attempt in 0..32_u32 {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let path = shards_root.join(format!(
            "{REWRITE_TRANSACTION_PREFIX}{}-{nonce}-{attempt}",
            std::process::id()
        ));
        match fs::create_dir(&path) {
            Ok(()) => {
                fs::create_dir(path.join(REWRITE_STAGED_DIRECTORY)).map_err(|err| {
                    format!(
                        "cannot create Parquet rewrite staging directory {}: {err}",
                        path.display()
                    )
                })?;
                fs::create_dir(path.join(REWRITE_RETIRED_DIRECTORY)).map_err(|err| {
                    format!(
                        "cannot create Parquet rewrite retirement directory {}: {err}",
                        path.display()
                    )
                })?;
                sync_directory(&path)?;
                sync_directory(shards_root)?;
                return Ok(path);
            }
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(err) => {
                return Err(format!(
                    "cannot create Parquet rewrite transaction {}: {err}",
                    path.display()
                ));
            }
        }
    }
    Err(format!(
        "cannot claim a Parquet rewrite transaction in {}",
        shards_root.display()
    ))
}

fn write_rewrite_journal(path: &Path, journal: &RewriteJournal) -> Result<(), String> {
    let phase = match journal.phase {
        RewritePhase::Preparing => "preparing",
        RewritePhase::Ready => "ready",
    };
    let contents = serde_json::to_vec_pretty(&json!({
        "schema_version": REWRITE_JOURNAL_VERSION,
        "phase": phase,
        "old_parts": journal.old_parts,
        "new_parts": journal.new_parts,
    }))
    .map_err(|err| format!("cannot encode Parquet rewrite journal: {err}"))?;
    write_atomic(&path.join(REWRITE_JOURNAL_FILE), &contents)?;
    sync_directory(path)
}

fn read_rewrite_journal(path: &Path) -> Result<RewriteJournal, String> {
    require_normal_directory(path, "Parquet rewrite transaction")?;
    let journal_path = path.join(REWRITE_JOURNAL_FILE);
    require_regular_file(&journal_path, "Parquet rewrite journal")?;
    let value: Value = serde_json::from_slice(&fs::read(&journal_path).map_err(|err| {
        format!(
            "cannot read Parquet rewrite journal {}: {err}",
            journal_path.display()
        )
    })?)
    .map_err(|err| {
        format!(
            "invalid Parquet rewrite journal {}: {err}",
            journal_path.display()
        )
    })?;
    if value.get("schema_version").and_then(Value::as_str) != Some(REWRITE_JOURNAL_VERSION) {
        return Err(format!(
            "unsupported Parquet rewrite journal {}",
            journal_path.display()
        ));
    }
    let phase = match value.get("phase").and_then(Value::as_str) {
        Some("preparing") => RewritePhase::Preparing,
        Some("ready") => RewritePhase::Ready,
        _ => {
            return Err(format!(
                "Parquet rewrite journal {} has an invalid phase",
                journal_path.display()
            ));
        }
    };
    let old_parts = rewrite_journal_part_names(&value, "old_parts", &journal_path)?;
    let new_parts = rewrite_journal_part_names(&value, "new_parts", &journal_path)?;
    if old_parts.is_empty() {
        return Err(format!(
            "Parquet rewrite journal {} must name at least one old part",
            journal_path.display()
        ));
    }
    let old_set = old_parts.iter().collect::<HashSet<_>>();
    if new_parts.iter().any(|name| old_set.contains(name)) {
        return Err(format!(
            "Parquet rewrite journal {} reuses a part name",
            journal_path.display()
        ));
    }
    Ok(RewriteJournal {
        phase,
        old_parts,
        new_parts,
    })
}

fn rewrite_journal_part_names(
    value: &Value,
    key: &str,
    path: &Path,
) -> Result<Vec<String>, String> {
    let values = value
        .get(key)
        .and_then(Value::as_array)
        .ok_or_else(|| format!("Parquet rewrite journal {} lacks {key}", path.display()))?;
    let mut names = Vec::with_capacity(values.len());
    let mut seen = HashSet::new();
    for value in values {
        let name = value.as_str().ok_or_else(|| {
            format!(
                "Parquet rewrite journal {} has a non-string {key} entry",
                path.display()
            )
        })?;
        if parse_part_index(OsStr::new(name)).is_none() || !seen.insert(name.to_string()) {
            return Err(format!(
                "Parquet rewrite journal {} has an invalid or duplicate part name {name:?}",
                path.display()
            ));
        }
        names.push(name.to_string());
    }
    Ok(names)
}

fn recover_rewrite_transactions(shards_root: &Path) -> Result<(), String> {
    let mut transactions = fs::read_dir(shards_root)
        .map_err(|err| {
            format!(
                "cannot inspect Parquet shard directory {} for rewrite recovery: {err}",
                shards_root.display()
            )
        })?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|err| {
            format!(
                "cannot inspect a Parquet rewrite transaction in {}: {err}",
                shards_root.display()
            )
        })?;
    transactions.sort_by_key(|entry| entry.file_name());
    for entry in transactions {
        let Some(name) = entry.file_name().to_str().map(str::to_string) else {
            continue;
        };
        if !name.starts_with(REWRITE_TRANSACTION_PREFIX) {
            continue;
        }
        let path = entry.path();
        let journal_path = path.join(REWRITE_JOURNAL_FILE);
        match fs::symlink_metadata(&journal_path) {
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                recover_journal_less_transaction(shards_root, &path)?;
                continue;
            }
            Err(err) => {
                return Err(format!(
                    "cannot inspect Parquet rewrite journal {}: {err}",
                    journal_path.display()
                ));
            }
            Ok(_) => {}
        }
        let journal = read_rewrite_journal(&path)?;
        match journal.phase {
            RewritePhase::Preparing => {
                rollback_preparing_transaction(shards_root, &path, &journal)?
            }
            RewritePhase::Ready => finish_rewrite_transaction(shards_root, &path)?,
        }
    }
    Ok(())
}

/// Removes a rewrite claim that was interrupted before its initial preparing
/// journal became durable. Publication never begins before that journal is
/// written, but keep recovery deliberately conservative: staged/retired data,
/// symlinks, and unrecognized transaction entries make the state ambiguous and
/// must be inspected by an operator instead of being deleted automatically.
fn recover_journal_less_transaction(shards_root: &Path, transaction: &Path) -> Result<(), String> {
    require_normal_directory(transaction, "Parquet rewrite transaction")?;
    let mut entries = fs::read_dir(transaction)
        .map_err(|err| {
            format!(
                "cannot inspect journal-less Parquet rewrite {}: {err}",
                transaction.display()
            )
        })?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|err| {
            format!(
                "cannot inspect an entry in journal-less Parquet rewrite {}: {err}",
                transaction.display()
            )
        })?;
    entries.sort_by_key(|entry| entry.file_name());
    let mut empty_directories = Vec::new();
    let mut journal_partials = Vec::new();

    for entry in entries {
        let name = entry.file_name();
        let path = entry.path();
        if name == OsStr::new(REWRITE_STAGED_DIRECTORY)
            || name == OsStr::new(REWRITE_RETIRED_DIRECTORY)
        {
            require_normal_directory(&path, "journal-less Parquet rewrite directory")?;
            let mut contents = fs::read_dir(&path).map_err(|err| {
                format!(
                    "cannot inspect journal-less Parquet rewrite directory {}: {err}",
                    path.display()
                )
            })?;
            if contents.next().transpose().map_err(|err| {
                format!(
                    "cannot inspect an entry in journal-less Parquet rewrite directory {}: {err}",
                    path.display()
                )
            })?.is_some()
            {
                return Err(format!(
                    "journal-less Parquet rewrite {} contains staged or retired data",
                    transaction.display()
                ));
            }
            empty_directories.push(path);
            continue;
        }

        if rewrite_journal_partial_name(&name) {
            require_regular_file(&path, "partial Parquet rewrite journal")?;
            journal_partials.push(path);
            continue;
        }

        return Err(format!(
            "journal-less Parquet rewrite {} contains unrecognized entry {:?}",
            transaction.display(),
            name
        ));
    }

    for partial in journal_partials {
        require_regular_file(&partial, "partial Parquet rewrite journal")?;
        fs::remove_file(&partial).map_err(|err| {
            format!(
                "cannot remove partial Parquet rewrite journal {}: {err}",
                partial.display()
            )
        })?;
    }
    for directory in empty_directories {
        require_normal_directory(&directory, "journal-less Parquet rewrite directory")?;
        fs::remove_dir(&directory).map_err(|err| {
            format!(
                "cannot remove empty journal-less Parquet rewrite directory {}: {err}",
                directory.display()
            )
        })?;
    }
    fs::remove_dir(transaction).map_err(|err| {
        format!(
            "cannot remove incomplete journal-less Parquet rewrite {}: {err}",
            transaction.display()
        )
    })?;
    sync_directory(shards_root)
}

fn rewrite_journal_partial_name(name: &OsStr) -> bool {
    let Some(name) = name.to_str() else {
        return false;
    };
    let prefix = format!(".{REWRITE_JOURNAL_FILE}.");
    let Some(identity) = name
        .strip_prefix(&prefix)
        .and_then(|tail| tail.strip_suffix(".partial"))
    else {
        return false;
    };
    let Some((process_id, nonce)) = identity.split_once('.') else {
        return false;
    };
    !process_id.is_empty()
        && process_id.bytes().all(|byte| byte.is_ascii_digit())
        && !nonce.is_empty()
        && nonce.bytes().all(|byte| byte.is_ascii_digit())
}

fn rollback_preparing_transaction(
    shards_root: &Path,
    transaction: &Path,
    journal: &RewriteJournal,
) -> Result<(), String> {
    for name in &journal.new_parts {
        let part = shards_root.join(name);
        let sidecar = part_sidecar_path(&part);
        if fs::symlink_metadata(&part).is_ok() || fs::symlink_metadata(&sidecar).is_ok() {
            return Err(format!(
                "preparing Parquet rewrite {} unexpectedly published {name}",
                transaction.display()
            ));
        }
    }
    require_normal_directory(transaction, "Parquet rewrite transaction")?;
    fs::remove_dir_all(transaction).map_err(|err| {
        format!(
            "cannot roll back interrupted Parquet rewrite {}: {err}",
            transaction.display()
        )
    })?;
    sync_directory(shards_root)
}

fn finish_rewrite_transaction(shards_root: &Path, transaction: &Path) -> Result<(), String> {
    let journal = read_rewrite_journal(transaction)?;
    if journal.phase != RewritePhase::Ready {
        return Err(format!(
            "Parquet rewrite {} is not ready to publish",
            transaction.display()
        ));
    }
    let staged_root = transaction.join(REWRITE_STAGED_DIRECTORY);
    let retired_root = transaction.join(REWRITE_RETIRED_DIRECTORY);
    require_normal_directory(&staged_root, "Parquet rewrite staging directory")?;
    require_normal_directory(&retired_root, "Parquet rewrite retirement directory")?;

    let staged_parts = journal
        .new_parts
        .iter()
        .map(|name| {
            let staged = staged_root.join(name);
            load_existing_part(staged)
        })
        .collect::<Result<Vec<_>, _>>()?;

    // Validate every replacement before publishing even one of them. A broken
    // multi-part staging set therefore cannot become partially visible.
    for (name, staged_part) in journal.new_parts.iter().zip(&staged_parts) {
        let staged = staged_part.path.as_path();
        let destination = shards_root.join(name);
        publish_transaction_file(&part_sidecar_path(staged), &part_sidecar_path(&destination))?;
        sync_directory(shards_root)?;
        publish_transaction_file(staged, &destination)?;
        sync_directory(shards_root)?;
        let published = load_existing_part(destination.clone())?;
        if published.inputs != staged_part.inputs
            || published.schema.fields() != staged_part.schema.fields()
            || published.size != staged_part.size
        {
            return Err(format!(
                "published Parquet rewrite part {} does not match its verified staging file",
                destination.display()
            ));
        }
    }

    for name in &journal.old_parts {
        retire_transaction_part(shards_root, &retired_root, name)?;
    }
    sync_directory(shards_root)?;
    fs::remove_dir_all(transaction).map_err(|err| {
        format!(
            "Parquet rewrite committed, but retired data in {} could not be removed: {err}",
            transaction.display()
        )
    })?;
    sync_directory(shards_root)
}

fn publish_transaction_file(staged: &Path, destination: &Path) -> Result<(), String> {
    require_regular_file(staged, "staged Parquet rewrite file")?;
    match fs::symlink_metadata(destination) {
        Ok(metadata) if !metadata.file_type().is_file() => Err(format!(
            "Parquet rewrite destination {} is not a regular file",
            destination.display()
        )),
        Ok(_) => {
            let staged_size = fs::metadata(staged)
                .map_err(|err| format!("cannot inspect {}: {err}", staged.display()))?
                .len();
            let destination_size = fs::metadata(destination)
                .map_err(|err| format!("cannot inspect {}: {err}", destination.display()))?
                .len();
            if staged_size != destination_size || file_sha1(staged)? != file_sha1(destination)? {
                return Err(format!(
                    "Parquet rewrite destination {} conflicts with the verified transaction",
                    destination.display()
                ));
            }
            Ok(())
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            fs::hard_link(staged, destination).map_err(|err| {
                format!(
                    "cannot publish Parquet rewrite file {}: {err}",
                    destination.display()
                )
            })
        }
        Err(err) => Err(format!(
            "cannot inspect Parquet rewrite destination {}: {err}",
            destination.display()
        )),
    }
}

fn retire_transaction_part(
    shards_root: &Path,
    retired_root: &Path,
    name: &str,
) -> Result<(), String> {
    let active = shards_root.join(name);
    let retired = retired_root.join(name);
    let active_exists = fs::symlink_metadata(&active).is_ok();
    let retired_exists = fs::symlink_metadata(&retired).is_ok();
    match (active_exists, retired_exists) {
        (true, false) => {
            load_existing_part(active.clone())?;
            fs::rename(&active, &retired).map_err(|err| {
                format!(
                    "cannot retire superseded Parquet shard {}: {err}",
                    active.display()
                )
            })?;
            sync_directory(shards_root)?;
            sync_directory(retired_root)?;
        }
        (false, true) => {}
        (true, true) => {
            return Err(format!(
                "superseded Parquet shard {name} exists in both active and retired locations"
            ));
        }
        (false, false) => {
            return Err(format!(
                "superseded Parquet shard {name} is missing from its rewrite transaction"
            ));
        }
    }

    let active_sidecar = part_sidecar_path(&active);
    let retired_sidecar = part_sidecar_path(&retired);
    let active_sidecar_exists = fs::symlink_metadata(&active_sidecar).is_ok();
    let retired_sidecar_exists = fs::symlink_metadata(&retired_sidecar).is_ok();
    match (active_sidecar_exists, retired_sidecar_exists) {
        (true, false) => {
            require_regular_file(&active_sidecar, "superseded Parquet shard manifest")?;
            fs::rename(&active_sidecar, &retired_sidecar).map_err(|err| {
                format!(
                    "cannot retire superseded Parquet shard manifest {}: {err}",
                    active_sidecar.display()
                )
            })?;
            sync_directory(shards_root)?;
            sync_directory(retired_root)?;
        }
        (false, true) => {}
        (true, true) => {
            return Err(format!(
                "superseded Parquet shard manifest {name} exists in both active and retired locations"
            ));
        }
        (false, false) => {
            return Err(format!(
                "superseded Parquet shard manifest {name} is missing from its rewrite transaction"
            ));
        }
    }
    load_existing_part(retired).map(|_| ())
}

fn part_file_name(path: &Path) -> Result<String, String> {
    path.file_name()
        .and_then(OsStr::to_str)
        .filter(|name| parse_part_index(OsStr::new(name)).is_some())
        .map(str::to_string)
        .ok_or_else(|| format!("invalid Parquet shard filename {}", path.display()))
}

/// Loads and strongly verifies every existing shard and returns an efficient
/// export-fingerprint lookup for sync reruns after loose files were removed.
pub fn load_verified_shard_index(parquet_root: &Path) -> Result<VerifiedShardIndex, String> {
    let shards_root = shard_output_directory(parquet_root);
    match fs::symlink_metadata(&shards_root) {
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            return Ok(VerifiedShardIndex::default());
        }
        Err(err) => {
            return Err(format!(
                "cannot inspect Parquet shard directory {}: {err}",
                shards_root.display()
            ));
        }
        Ok(metadata) if !metadata.is_dir() || metadata.file_type().is_symlink() => {
            return Err(format!(
                "Parquet shard path {} is not a safe directory",
                shards_root.display()
            ));
        }
        Ok(_) => {}
    }
    let _lock = acquire_shard_lock(&shards_root)?;
    recover_rewrite_transactions(&shards_root)?;
    let mut exports = HashMap::new();
    let mut logical_repositories = HashSet::new();
    let mut stable_candidates = HashSet::new();
    let mut stable_exports = HashMap::new();
    let mut indexed_parts = Vec::new();
    let mut active_rows: HashMap<LogicalRepositoryKey, (u64, usize)> = HashMap::new();
    let mut exact_fingerprints = HashSet::new();
    for part in load_existing_parts(&shards_root)? {
        let reference = VerifiedShardReference {
            part_identity: path_identity(&part.path, "Parquet shard")?,
            sidecar_identity: path_identity(
                &part_sidecar_path(&part.path),
                "Parquet shard manifest",
            )?,
            path: part.path.clone(),
        };
        let stable_part_exports = read_stable_part_exports(&part.path, &part.inputs)?;
        // Ensure the projected identity read did not race a shard or sidecar
        // replacement after the initial checksum pass.
        revalidate_reference(&reference)?;
        for stable in &stable_part_exports {
            let key = stable.candidate.logical_repository_key();
            let order = (part.index, stable.row_index);
            match active_rows.entry(key) {
                Entry::Vacant(entry) => {
                    entry.insert(order);
                }
                Entry::Occupied(mut entry) if *entry.get() <= order => {
                    entry.insert(order);
                }
                Entry::Occupied(_) => {}
            }
        }
        for input in &part.inputs {
            let Some(fingerprint) = input.export_fingerprint.as_deref() else {
                continue;
            };
            if !exact_fingerprints.insert(fingerprint.to_string()) {
                return Err(format!(
                    "export fingerprint {fingerprint} occurs in more than one Parquet shard"
                ));
            }
        }
        indexed_parts.push((part, reference, stable_part_exports));
    }

    for (part, reference, stable_part_exports) in indexed_parts {
        let stable_by_row = stable_part_exports
            .into_iter()
            .map(|stable| (stable.row_index, stable))
            .collect::<HashMap<_, _>>();
        for (row_index, input) in part.inputs.into_iter().enumerate() {
            let stable = stable_by_row.get(&row_index);
            if let Some(stable) = stable
                && active_rows.get(&stable.candidate.logical_repository_key())
                    != Some(&(part.index, row_index))
            {
                continue;
            }
            if let Some(stable) = stable {
                logical_repositories.insert(stable.candidate.logical_repository_key());
                stable_candidates.insert(stable.candidate.clone());
                let key = StableResumeExportKey {
                    candidate: stable.candidate.clone(),
                    commit_id: stable.commit_id.clone(),
                };
                stable_exports.insert(
                    key,
                    VerifiedStableReference {
                        reference: reference.clone(),
                    },
                );
            }
            let Some(fingerprint) = input.export_fingerprint else {
                continue;
            };
            exports.insert(fingerprint, reference.clone());
        }
    }
    Ok(VerifiedShardIndex {
        exports,
        logical_repositories,
        stable_candidates,
        stable_exports,
    })
}

/// Returns whether the dataset has any per-repository Parquet files waiting to
/// be packed. This only walks directory entries; it does not open or hash parts.
pub fn has_loose_parquet_files(parquet_root: &Path) -> Result<bool, String> {
    match fs::symlink_metadata(parquet_root) {
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(err) => {
            return Err(format!(
                "cannot inspect Parquet dataset root {}: {err}",
                parquet_root.display()
            ));
        }
        Ok(metadata) if metadata.file_type().is_symlink() || !metadata.is_dir() => {
            return Err(format!(
                "Parquet dataset root {} is not a safe directory",
                parquet_root.display()
            ));
        }
        Ok(_) => {}
    }
    let mut inputs = Vec::new();
    collect_input_paths(parquet_root, &mut inputs)?;
    Ok(!inputs.is_empty())
}

fn manifest_input(input: &InputFile) -> ManifestInput {
    ManifestInput {
        logical_id: input.logical_id.clone(),
        export_fingerprint: input.export_fingerprint.clone(),
        source_path: input.relative_path.clone(),
        source_size: input.size,
        source_sha1: input.sha1.clone(),
    }
}

fn input_dedupe_id(input: &InputFile) -> String {
    input.export_fingerprint.as_ref().map_or_else(
        || format!("row:{}", input.logical_id),
        |value| format!("export:{value}"),
    )
}

fn manifest_dedupe_id(input: &ManifestInput) -> String {
    input.export_fingerprint.as_ref().map_or_else(
        || format!("row:{}", input.logical_id),
        |value| format!("export:{value}"),
    )
}

struct PublishedPart {
    size: u64,
    inputs_removed: bool,
}

fn publish_part(
    loose_root: &Path,
    shards_root: &Path,
    index: u64,
    inputs: &[InputFile],
    options: ShardOptions,
) -> Result<PublishedPart, String> {
    let part_path = shards_root.join(format!("{PART_PREFIX}{index:05}{PART_SUFFIX}"));
    match fs::symlink_metadata(&part_path) {
        Ok(_) => {
            return Err(format!(
                "refusing to replace immutable Parquet shard {}",
                part_path.display()
            ));
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(err) => {
            return Err(format!(
                "cannot inspect Parquet shard destination {}: {err}",
                part_path.display()
            ));
        }
    }
    let embedded = embedded_manifest(inputs, options.target_bytes)?;
    let partial_path = unique_partial_path(&part_path)?;
    let partial_file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&partial_path)
        .map_err(|err| {
            format!(
                "cannot create partial Parquet shard {}: {err}",
                partial_path.display()
            )
        })?;
    let mut partial = PartialFile::new(partial_path);
    let level = ZstdLevel::try_new(3)
        .map_err(|err| format!("cannot configure Parquet shard compression: {err}"))?;
    let properties = WriterProperties::builder()
        .set_compression(Compression::ZSTD(level))
        .set_dictionary_enabled(false)
        // A repository row can contain 256 MiB of text. Flush each row so a
        // 512 MiB shard does not also require 512 MiB of writer buffers.
        .set_max_row_group_row_count(Some(1))
        .set_key_value_metadata(Some(vec![KeyValue::new(
            EMBEDDED_MANIFEST_KEY.to_string(),
            embedded.clone(),
        )]))
        .build();
    let mut writer = ArrowWriter::try_new(
        partial_file,
        Arc::clone(&inputs[0].schema),
        Some(properties),
    )
    .map_err(|err| format!("cannot initialize Parquet shard writer: {err}"))?;

    for input in inputs {
        if file_sha1(&input.path)? != input.sha1 {
            return Err(format!(
                "per-repository Parquet file changed while sharding: {}",
                input.path.display()
            ));
        }
        let mut reader =
            ParquetRecordBatchReaderBuilder::try_new(File::open(&input.path).map_err(|err| {
                format!("cannot open Parquet input {}: {err}", input.path.display())
            })?)
            .map_err(|err| {
                format!(
                    "cannot inspect Parquet input {}: {err}",
                    input.path.display()
                )
            })?
            .build()
            .map_err(|err| format!("cannot read Parquet input {}: {err}", input.path.display()))?;
        let mut rows = 0_usize;
        for batch in &mut reader {
            let batch = batch.map_err(|err| {
                format!(
                    "cannot decode Parquet input {}: {err}",
                    input.path.display()
                )
            })?;
            rows = rows.saturating_add(batch.num_rows());
            writer.write(&batch).map_err(|err| {
                format!(
                    "cannot append {} to Parquet shard: {err}",
                    input.path.display()
                )
            })?;
        }
        if rows != 1 {
            return Err(format!(
                "per-repository Parquet file {} contains {rows} rows instead of one",
                input.path.display()
            ));
        }
        if file_sha1(&input.path)? != input.sha1 {
            return Err(format!(
                "per-repository Parquet file changed while sharding: {}",
                input.path.display()
            ));
        }
    }

    writer
        .finish()
        .map_err(|err| format!("cannot finish Parquet shard: {err}"))?;
    writer
        .inner()
        .sync_all()
        .map_err(|err| format!("cannot sync partial Parquet shard: {err}"))?;
    drop(writer);
    // A hard-link publication is atomic and, unlike rename, cannot overwrite a
    // part claimed by another process between discovery and publication.
    fs::hard_link(partial.path(), &part_path).map_err(|err| {
        format!(
            "cannot publish immutable Parquet shard {}: {err}",
            part_path.display()
        )
    })?;
    fs::remove_file(partial.path()).map_err(|err| {
        format!(
            "published Parquet shard but cannot remove partial link {}: {err}",
            partial.path().display()
        )
    })?;
    sync_directory(shards_root)?;
    partial.disarm();

    let mut permissions = fs::metadata(&part_path)
        .map_err(|err| format!("cannot inspect shard {}: {err}", part_path.display()))?
        .permissions();
    permissions.set_readonly(true);
    fs::set_permissions(&part_path, permissions).map_err(|err| {
        format!(
            "cannot mark immutable Parquet shard {} read-only: {err}",
            part_path.display()
        )
    })?;
    sync_directory(shards_root)?;

    let size = fs::metadata(&part_path)
        .map_err(|err| format!("cannot inspect shard {}: {err}", part_path.display()))?
        .len();
    let sha1 = file_sha1(&part_path)?;
    write_part_sidecar(&part_path, &embedded, size, &sha1)?;
    verify_part_sidecar(&part_path, &embedded)?;

    if options.remove_inputs {
        for input in inputs {
            remove_verified_input(loose_root, input)?;
        }
    }
    Ok(PublishedPart {
        size,
        inputs_removed: options.remove_inputs,
    })
}

fn embedded_manifest(inputs: &[InputFile], target_bytes: u64) -> Result<String, String> {
    let records = inputs.iter().map(manifest_input).collect::<Vec<_>>();
    embedded_manifest_from_records(&records, target_bytes)
}

fn embedded_manifest_from_records(
    inputs: &[ManifestInput],
    target_bytes: u64,
) -> Result<String, String> {
    let inputs = inputs
        .iter()
        .map(|input| {
            json!({
                "logical_id": input.logical_id,
                "source_sha1": input.source_sha1,
                "source_size": input.source_size,
                "source_path": input.source_path,
                "export_fingerprint": input.export_fingerprint,
            })
        })
        .collect::<Vec<_>>();
    serde_json::to_string(&json!({
        "schema_version": EMBEDDED_MANIFEST_VERSION,
        "target_bytes": target_bytes,
        "inputs": inputs,
    }))
    .map_err(|err| format!("cannot encode embedded Parquet shard manifest: {err}"))
}

fn load_existing_parts(parquet_root: &Path) -> Result<Vec<ExistingPart>, String> {
    let mut paths = Vec::new();
    for entry in fs::read_dir(parquet_root).map_err(|err| {
        format!(
            "cannot read Parquet directory {}: {err}",
            parquet_root.display()
        )
    })? {
        let entry = entry.map_err(|err| {
            format!(
                "cannot read an entry in Parquet directory {}: {err}",
                parquet_root.display()
            )
        })?;
        let name = entry.file_name();
        if parse_part_index(&name).is_some() {
            paths.push(entry.path());
        }
    }
    paths.sort();
    paths.into_iter().map(load_existing_part).collect()
}

fn load_existing_part(path: PathBuf) -> Result<ExistingPart, String> {
    require_regular_file(&path, "Parquet shard")?;
    let index = parse_part_index(path.file_name().unwrap_or_default())
        .ok_or_else(|| format!("invalid Parquet shard filename {}", path.display()))?;
    let reader = SerializedFileReader::new(
        File::open(&path)
            .map_err(|err| format!("cannot open Parquet shard {}: {err}", path.display()))?,
    )
    .map_err(|err| format!("cannot read Parquet shard {}: {err}", path.display()))?;
    let embedded = reader
        .metadata()
        .file_metadata()
        .key_value_metadata()
        .and_then(|values| {
            values
                .iter()
                .find(|value| value.key == EMBEDDED_MANIFEST_KEY)
        })
        .and_then(|value| value.value.as_deref())
        .ok_or_else(|| {
            format!(
                "Parquet shard {} lacks its embedded gitbox manifest",
                path.display()
            )
        })?;
    let inputs = parse_embedded_manifest(embedded, &path)?;
    if reader.metadata().file_metadata().num_rows() != inputs.len() as i64 {
        return Err(format!(
            "Parquet shard {} row count does not match its embedded manifest",
            path.display()
        ));
    }
    let schema = ParquetRecordBatchReaderBuilder::try_new(
        File::open(&path)
            .map_err(|err| format!("cannot open Parquet shard {}: {err}", path.display()))?,
    )
    .map_err(|err| format!("cannot inspect Parquet shard {}: {err}", path.display()))?
    .schema()
    .clone();
    let size = fs::metadata(&path)
        .map_err(|err| format!("cannot inspect Parquet shard {}: {err}", path.display()))?
        .len();

    let sidecar = part_sidecar_path(&path);
    match fs::symlink_metadata(&sidecar) {
        Ok(metadata) if !metadata.file_type().is_file() => {
            return Err(format!(
                "Parquet shard manifest {} is not a regular file",
                sidecar.display()
            ));
        }
        Ok(_) => verify_part_sidecar(&path, embedded)?,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            validate_recovery_inputs(&path, &inputs)?;
            validate_part_rows(&path, &inputs)?;
            let sha1 = file_sha1(&path)?;
            write_part_sidecar(&path, embedded, size, &sha1)?;
        }
        Err(err) => {
            return Err(format!(
                "cannot inspect Parquet shard manifest {}: {err}",
                sidecar.display()
            ));
        }
    }
    Ok(ExistingPart {
        index,
        path,
        inputs,
        schema,
        size,
    })
}

fn parse_embedded_manifest(raw: &str, path: &Path) -> Result<Vec<ManifestInput>, String> {
    let value: Value = serde_json::from_str(raw).map_err(|err| {
        format!(
            "invalid embedded manifest in Parquet shard {}: {err}",
            path.display()
        )
    })?;
    if value.get("schema_version").and_then(Value::as_str) != Some(EMBEDDED_MANIFEST_VERSION) {
        return Err(format!(
            "unsupported embedded manifest in Parquet shard {}",
            path.display()
        ));
    }
    let values = value
        .get("inputs")
        .and_then(Value::as_array)
        .ok_or_else(|| format!("missing input list in Parquet shard {}", path.display()))?;
    if values.is_empty() {
        return Err(format!(
            "Parquet shard {} contains no inputs",
            path.display()
        ));
    }
    values
        .iter()
        .map(|value| {
            let source_sha1 = required_json_string(value, "source_sha1", path)?;
            if source_sha1.len() != 40 || !source_sha1.bytes().all(|byte| byte.is_ascii_hexdigit())
            {
                return Err(format!(
                    "invalid source_sha1 in Parquet shard manifest {}",
                    path.display()
                ));
            }
            let source_size = value
                .get("source_size")
                .and_then(Value::as_u64)
                .ok_or_else(|| {
                    format!(
                        "invalid source_size in Parquet shard manifest {}",
                        path.display()
                    )
                })?;
            let source_path = required_json_string(value, "source_path", path)?;
            let relative_path = Path::new(source_path);
            if relative_path.components().next().is_none()
                || relative_path
                    .components()
                    .any(|component| !matches!(component, std::path::Component::Normal(_)))
            {
                return Err(format!(
                    "unsafe source_path in Parquet shard manifest {}",
                    path.display()
                ));
            }
            Ok(ManifestInput {
                logical_id: required_json_string(value, "logical_id", path)?.to_string(),
                export_fingerprint: value
                    .get("export_fingerprint")
                    .and_then(Value::as_str)
                    .map(str::to_string),
                source_path: source_path.to_string(),
                source_size,
                source_sha1: source_sha1.to_string(),
            })
        })
        .collect()
}

fn validate_recovery_inputs(part_path: &Path, expected: &[ManifestInput]) -> Result<(), String> {
    let dataset_root = part_path
        .parent()
        .and_then(Path::parent)
        .map(|metadata_root| metadata_root.join("parquet"))
        .ok_or_else(|| format!("invalid Parquet shard path {}", part_path.display()))?;
    let mut expected_batches = Vec::with_capacity(expected.len());
    for input in expected {
        let source = dataset_root.join(&input.source_path);
        let inspected = inspect_input(&dataset_root, &source).map_err(|err| {
            format!(
                "cannot recover checksum manifest for {} without its original verified input: {err}",
                part_path.display()
            )
        })?;
        if manifest_input(&inspected) != *input {
            return Err(format!(
                "cannot recover checksum manifest for {} because source input {} changed",
                part_path.display(),
                source.display()
            ));
        }
        expected_batches.push(read_single_record(&source)?);
    }

    let actual_batches = read_record_rows(part_path)?;
    if actual_batches != expected_batches {
        return Err(format!(
            "cannot recover checksum manifest for {} because its complete row data does not match the verified source inputs",
            part_path.display()
        ));
    }
    Ok(())
}

fn required_json_string<'a>(value: &'a Value, key: &str, path: &Path) -> Result<&'a str, String> {
    value
        .get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| format!("missing {key} in Parquet shard manifest {}", path.display()))
}

fn validate_part_rows(path: &Path, expected: &[ManifestInput]) -> Result<(), String> {
    let rows = read_record_rows(path)?;
    let logical_ids = rows
        .iter()
        .map(|batch| logical_row_id(batch, 0, path))
        .collect::<Result<Vec<_>, _>>()?;
    if logical_ids.len() != expected.len()
        || logical_ids
            .iter()
            .zip(expected)
            .any(|(actual, expected)| actual != &expected.logical_id)
    {
        return Err(format!(
            "Parquet shard {} rows do not match its embedded manifest",
            path.display()
        ));
    }
    Ok(())
}

fn read_single_record(path: &Path) -> Result<RecordBatch, String> {
    let mut rows = read_record_rows(path)?;
    if rows.len() != 1 {
        return Err(format!(
            "Parquet file {} contains {} rows instead of one",
            path.display(),
            rows.len()
        ));
    }
    Ok(rows.remove(0))
}

fn read_record_rows(path: &Path) -> Result<Vec<RecordBatch>, String> {
    let mut reader = ParquetRecordBatchReaderBuilder::try_new(
        File::open(path)
            .map_err(|err| format!("cannot open Parquet shard {}: {err}", path.display()))?,
    )
    .map_err(|err| format!("cannot inspect Parquet shard {}: {err}", path.display()))?
    .build()
    .map_err(|err| format!("cannot decode Parquet shard {}: {err}", path.display()))?;
    let mut rows = Vec::new();
    for batch in &mut reader {
        let batch = batch
            .map_err(|err| format!("cannot validate Parquet shard {}: {err}", path.display()))?;
        for row in 0..batch.num_rows() {
            rows.push(batch.slice(row, 1));
        }
    }
    Ok(rows)
}

/// Reads only the scalar snapshot-identity columns needed by resume. In
/// particular, this avoids materializing the potentially very large `files`
/// and `api_metadata_json` columns while indexing legacy immutable shards.
fn read_stable_part_exports(
    path: &Path,
    expected: &[ManifestInput],
) -> Result<Vec<StablePartExport>, String> {
    const IDENTITY_COLUMNS: &[&str] = &[
        "schema_version",
        "source",
        "provider",
        "source_name",
        "repo_path",
        "commit_id",
        "filter_profile",
    ];

    let builder = ParquetRecordBatchReaderBuilder::try_new(
        File::open(path)
            .map_err(|err| format!("cannot open Parquet shard {}: {err}", path.display()))?,
    )
    .map_err(|err| format!("cannot inspect Parquet shard {}: {err}", path.display()))?;
    let root_indices = IDENTITY_COLUMNS
        .iter()
        .map(|name| {
            builder.schema().index_of(name).map_err(|_| {
                format!(
                    "Parquet shard {} lacks stable identity column {name}",
                    path.display()
                )
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    let projection = ProjectionMask::roots(builder.parquet_schema(), root_indices);
    let mut reader = builder
        .with_projection(projection)
        .build()
        .map_err(|err| format!("cannot read Parquet shard {}: {err}", path.display()))?;

    let mut stable = Vec::new();
    let mut row_index = 0_usize;
    for batch in &mut reader {
        let batch = batch
            .map_err(|err| format!("cannot decode Parquet shard {}: {err}", path.display()))?;
        for row in 0..batch.num_rows() {
            let input = expected.get(row_index).ok_or_else(|| {
                format!(
                    "Parquet shard {} has more rows than its embedded manifest",
                    path.display()
                )
            })?;
            row_index += 1;
            let expected_repo_path =
                input.source_path.strip_suffix(".parquet").ok_or_else(|| {
                    format!(
                        "Parquet shard {} has an invalid embedded source path {:?}",
                        path.display(),
                        input.source_path
                    )
                })?;
            let repo_path = string_column_value(&batch, "repo_path", row, path)?;
            if repo_path != expected_repo_path {
                return Err(format!(
                    "Parquet shard {} row {row_index} repository {repo_path:?} does not match embedded source {:?}",
                    path.display(),
                    input.source_path
                ));
            }

            let Some(fingerprint) = input.export_fingerprint.as_deref() else {
                continue;
            };
            let Some(fingerprint_tail) = parquet_export_fingerprint_tail(fingerprint) else {
                continue;
            };
            let Some((stored_profile, _)) = fingerprint_tail.rsplit_once(':') else {
                continue;
            };
            let Some((stored_commit, _)) = fingerprint
                .strip_prefix("gitbox-parquet-v1:")
                .and_then(|value| value.split_once(':'))
            else {
                continue;
            };
            let schema_version = string_column_value(&batch, "schema_version", row, path)?;
            if schema_version != "gitbox.parquet.v1" {
                continue;
            }
            let commit_id = string_column_value(&batch, "commit_id", row, path)?;
            let filter_profile = string_column_value(&batch, "filter_profile", row, path)?;
            let Some(row_profile) = stable_export_profile(filter_profile) else {
                continue;
            };
            if stored_commit != commit_id || stored_profile != row_profile {
                return Err(format!(
                    "Parquet shard {} row {row_index} is not bound to its embedded export fingerprint",
                    path.display()
                ));
            }

            let source = string_column_value(&batch, "source", row, path)?;
            let provider = string_column_value(&batch, "provider", row, path)?;
            let source_name = string_column_value(&batch, "source_name", row, path)?;
            let Some(candidate) =
                stable_resume_candidate_key(source, provider, source_name, repo_path, &row_profile)
            else {
                continue;
            };
            stable.push(StablePartExport {
                row_index: row_index - 1,
                candidate,
                commit_id: commit_id.to_ascii_lowercase(),
            });
        }
    }
    if row_index != expected.len() {
        return Err(format!(
            "Parquet shard {} has {row_index} rows but its embedded manifest has {} entries",
            path.display(),
            expected.len()
        ));
    }
    Ok(stable)
}

fn inspect_input(parquet_root: &Path, path: &Path) -> Result<InputFile, String> {
    require_regular_file(path, "per-repository Parquet input")?;
    let relative_path = path
        .strip_prefix(parquet_root)
        .map_err(|_| format!("Parquet input escaped dataset root: {}", path.display()))?
        .to_str()
        .ok_or_else(|| format!("Parquet input path is not UTF-8: {}", path.display()))?
        .replace('\\', "/");
    let expected_repo_path = relative_path
        .strip_suffix(".parquet")
        .ok_or_else(|| format!("invalid Parquet input filename {}", path.display()))?;
    let size = fs::metadata(path)
        .map_err(|err| format!("cannot inspect Parquet input {}: {err}", path.display()))?
        .len();
    let sha1 = file_sha1(path)?;
    let input_manifest = verify_input_sidecar_if_present(path, size, &sha1)?;

    let builder = ParquetRecordBatchReaderBuilder::try_new(
        File::open(path)
            .map_err(|err| format!("cannot open Parquet input {}: {err}", path.display()))?,
    )
    .map_err(|err| format!("cannot inspect Parquet input {}: {err}", path.display()))?;
    let schema = builder.schema().clone();
    let mut reader = builder
        .build()
        .map_err(|err| format!("cannot read Parquet input {}: {err}", path.display()))?;
    let mut logical_id = None;
    let mut export_fingerprint = None;
    let mut stable_snapshot = None;
    let mut rows = 0_usize;
    for batch in &mut reader {
        let batch = batch
            .map_err(|err| format!("cannot decode Parquet input {}: {err}", path.display()))?;
        for row in 0..batch.num_rows() {
            rows += 1;
            if rows == 1 {
                logical_id = Some(logical_row_id(&batch, row, path)?);
                if let Some(manifest) = &input_manifest {
                    validate_input_manifest_against_row(
                        manifest,
                        &batch,
                        row,
                        path,
                        expected_repo_path,
                    )?;
                    export_fingerprint = Some(manifest.fingerprint.clone());
                    stable_snapshot = Some(stable_snapshot_identity(manifest, &batch, row, path)?);
                }
            }
        }
    }
    if rows != 1 {
        return Err(format!(
            "per-repository Parquet file {} contains {rows} rows instead of one",
            path.display()
        ));
    }
    Ok(InputFile {
        path: path.to_path_buf(),
        relative_path,
        sidecar_path: input_sidecar_path(path),
        size,
        sha1,
        logical_id: logical_id.unwrap(),
        export_fingerprint,
        stable_snapshot,
        schema,
    })
}

fn stable_snapshot_identity(
    manifest: &InputManifest,
    batch: &RecordBatch,
    row: usize,
    path: &Path,
) -> Result<StableSnapshotIdentity, String> {
    let source = string_column_value(batch, "source", row, path)?;
    let provider = string_column_value(batch, "provider", row, path)?;
    let source_name = string_column_value(batch, "source_name", row, path)?;
    let repo_path = string_column_value(batch, "repo_path", row, path)?;
    let commit_id = string_column_value(batch, "commit_id", row, path)?;
    let filter_profile = string_column_value(batch, "filter_profile", row, path)?;
    let profile = stable_export_profile(filter_profile).ok_or_else(|| {
        format!(
            "Parquet input {} has unsupported filter profile {filter_profile:?}",
            path.display()
        )
    })?;
    let candidate = stable_resume_candidate_key(source, provider, source_name, repo_path, &profile)
        .ok_or_else(|| {
            format!(
                "Parquet input {} has an invalid stable repository identity",
                path.display()
            )
        })?;
    if manifest.commit_id != commit_id || !valid_sha1_hex(commit_id) {
        return Err(format!(
            "Parquet input {} export manifest has an invalid commit binding",
            path.display()
        ));
    }
    Ok(StableSnapshotIdentity {
        candidate,
        commit_id: commit_id.to_ascii_lowercase(),
    })
}

fn logical_row_id(batch: &RecordBatch, row: usize, path: &Path) -> Result<String, String> {
    const IDENTITY_COLUMNS: &[&str] = &[
        "schema_version",
        "source",
        "provider",
        "source_name",
        "repo_path",
        "commit_id",
        "api_metadata_json",
        "filter_profile",
    ];
    let mut hasher = Sha1::new();
    hasher.update(b"gitbox.parquet-logical-row.v1\0");
    for name in IDENTITY_COLUMNS {
        let array = batch
            .column_by_name(name)
            .ok_or_else(|| format!("Parquet file {} lacks column {name}", path.display()))?
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| {
                format!(
                    "Parquet file {} column {name} is not a UTF-8 string",
                    path.display()
                )
            })?;
        if array.is_null(row) {
            return Err(format!(
                "Parquet file {} column {name} is null",
                path.display()
            ));
        }
        let value = array.value(row).as_bytes();
        hasher.update((*name).len().to_be_bytes());
        hasher.update(name.as_bytes());
        hasher.update(value.len().to_be_bytes());
        hasher.update(value);
    }
    Ok(format!("{:x}", hasher.finalize()))
}

fn validate_input_manifest_against_row(
    manifest: &InputManifest,
    batch: &RecordBatch,
    row: usize,
    path: &Path,
    expected_repo_path: &str,
) -> Result<(), String> {
    let row_schema = string_column_value(batch, "schema_version", row, path)?;
    if row_schema != "gitbox.parquet.v1" {
        return Err(format!(
            "Parquet input {} has unsupported row schema {row_schema:?}",
            path.display()
        ));
    }
    let source = string_column_value(batch, "source", row, path)?;
    let source_name = string_column_value(batch, "source_name", row, path)?;
    let repo_path = string_column_value(batch, "repo_path", row, path)?;
    let commit_id = string_column_value(batch, "commit_id", row, path)?;
    let _api_metadata = string_column_value(batch, "api_metadata_json", row, path)?;
    let filter_profile = string_column_value(batch, "filter_profile", row, path)?;
    let fingerprint_profile = stable_export_profile(filter_profile).ok_or_else(|| {
        format!(
            "Parquet input {} has unsupported filter profile {filter_profile:?}",
            path.display()
        )
    })?;
    if source.is_empty() || source_name.is_empty() || repo_path != expected_repo_path {
        return Err(format!(
            "Parquet input {} repository row does not match its dataset path",
            path.display()
        ));
    }
    let fingerprint_tail = manifest
        .fingerprint
        .strip_prefix("gitbox-parquet-v1:")
        .and_then(|value| value.split_once(':'))
        .and_then(|(stored_commit, value)| {
            value
                .split_once(':')
                .map(|(profile, metadata_hash)| (stored_commit, profile, metadata_hash))
        });
    let fingerprint_matches =
        fingerprint_tail.is_some_and(|(stored_commit, stored_profile, metadata_hash)| {
            stored_commit == commit_id
                && stored_profile == fingerprint_profile
                && metadata_hash.len() == 40
                && metadata_hash.bytes().all(|byte| byte.is_ascii_hexdigit())
        });
    if manifest.commit_id != commit_id || !fingerprint_matches {
        return Err(format!(
            "Parquet input {} export manifest is not bound to its repository row",
            path.display()
        ));
    }
    Ok(())
}

fn valid_extraction_filter_profile(profile: &str) -> bool {
    if matches!(
        profile,
        "code-binary-synopsis-v1" | "text-binary-synopsis-v1"
    ) {
        return true;
    }

    valid_document_filter_profile(profile)
        || valid_document_capability_profile(
            profile,
            &["code-documents-binary-v1-", "text-documents-binary-v1-"],
        )
}

fn parquet_export_fingerprint_tail(fingerprint: &str) -> Option<&str> {
    let value = fingerprint.strip_prefix("gitbox-parquet-v1:")?;
    let (commit_id, tail) = value.split_once(':')?;
    if !valid_sha1_hex(commit_id) || !valid_parquet_fingerprint_tail(tail) {
        return None;
    }
    Some(tail)
}

fn valid_parquet_fingerprint_tail(tail: &str) -> bool {
    let Some((profile, metadata_hash)) = tail.rsplit_once(':') else {
        return false;
    };
    valid_stable_export_profile(profile)
        && metadata_hash.len() == 40
        && metadata_hash.bytes().all(|byte| byte.is_ascii_hexdigit())
}

fn stable_export_profile(filter_profile: &str) -> Option<String> {
    if filter_profile == "all-text-v1" {
        return Some("source-v1".to_string());
    }
    if let Some((base, digest)) = research_profile_parts(filter_profile)
        && base == "all-text-v1"
    {
        return Some(format!("source-v1-research-v1-{digest}"));
    }
    valid_stable_export_profile(filter_profile).then(|| filter_profile.to_string())
}

fn valid_stable_export_profile(profile: &str) -> bool {
    let base = research_profile_parts(profile).map_or(profile, |(base, _)| base);
    matches!(base, "code-only-v1" | "source-v1") || valid_extraction_filter_profile(base)
}

fn research_profile_parts(profile: &str) -> Option<(&str, &str)> {
    let (base, digest) = profile.rsplit_once("-research-v1-")?;
    (!base.is_empty() && digest.len() == 12 && digest.bytes().all(|byte| byte.is_ascii_hexdigit()))
        .then_some((base, digest))
}

fn valid_sha1_hex(value: &str) -> bool {
    value.len() == 40 && value.bytes().all(|byte| byte.is_ascii_hexdigit())
}

fn stable_resume_candidate_key(
    source: &str,
    provider: &str,
    source_name: &str,
    repo_path: &str,
    profile: &str,
) -> Option<StableResumeCandidateKey> {
    let relative_repo_path = Path::new(repo_path);
    if source.is_empty()
        || provider.is_empty()
        || source_name.is_empty()
        || relative_repo_path.components().next().is_none()
        || relative_repo_path
            .components()
            .any(|component| !matches!(component, std::path::Component::Normal(_)))
        || !valid_stable_export_profile(profile)
    {
        return None;
    }
    Some(StableResumeCandidateKey {
        source: source.to_string(),
        provider: provider.to_string(),
        source_name: source_name.to_string(),
        repo_path: repo_path.to_string(),
        profile: profile.to_string(),
    })
}

fn valid_document_filter_profile(profile: &str) -> bool {
    valid_document_capability_profile(profile, &["code-documents-v1-", "text-documents-v1-"])
}

fn valid_document_capability_profile(profile: &str, prefixes: &[&str]) -> bool {
    const CAPABILITY_SUFFIXES: &[&str] = &[
        "none",
        "pdf",
        "office",
        "ebook",
        "pdf-office",
        "pdf-ebook",
        "office-ebook",
        "pdf-office-ebook",
    ];
    prefixes
        .iter()
        .find_map(|prefix| profile.strip_prefix(prefix))
        .is_some_and(|suffix| {
            CAPABILITY_SUFFIXES.contains(&suffix)
                || suffix
                    .rsplit_once('-')
                    .is_some_and(|(capabilities, digest)| {
                        CAPABILITY_SUFFIXES.contains(&capabilities)
                            && capabilities != "none"
                            && digest.len() == 12
                            && digest.bytes().all(|byte| byte.is_ascii_hexdigit())
                    })
        })
}

fn string_column_value<'a>(
    batch: &'a RecordBatch,
    name: &str,
    row: usize,
    path: &Path,
) -> Result<&'a str, String> {
    let array = batch
        .column_by_name(name)
        .ok_or_else(|| format!("Parquet file {} lacks column {name}", path.display()))?
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| {
            format!(
                "Parquet file {} column {name} is not a UTF-8 string",
                path.display()
            )
        })?;
    if row >= array.len() || array.is_null(row) {
        return Err(format!(
            "Parquet file {} column {name} is null or out of bounds",
            path.display()
        ));
    }
    Ok(array.value(row))
}

fn collect_input_paths(directory: &Path, output: &mut Vec<PathBuf>) -> Result<(), String> {
    let mut entries = fs::read_dir(directory)
        .map_err(|err| {
            format!(
                "cannot read Parquet directory {}: {err}",
                directory.display()
            )
        })?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|err| {
            format!(
                "cannot read Parquet directory {}: {err}",
                directory.display()
            )
        })?;
    entries.sort_by_key(|entry| entry.file_name());
    for entry in entries {
        let path = entry.path();
        let name = entry.file_name();
        let metadata = fs::symlink_metadata(&path)
            .map_err(|err| format!("cannot inspect Parquet path {}: {err}", path.display()))?;
        if metadata.file_type().is_symlink() {
            return Err(format!(
                "symbolic links are not allowed in the Parquet dataset: {}",
                path.display()
            ));
        }
        if metadata.is_dir() {
            if !hidden_name(&name) {
                collect_input_paths(&path, output)?;
            }
        } else if metadata.is_file() && path.extension() == Some(OsStr::new("parquet")) {
            output.push(path);
        }
    }
    Ok(())
}

fn hidden_name(name: &OsStr) -> bool {
    name.as_encoded_bytes().first() == Some(&b'.')
}

fn verify_input_sidecar_if_present(
    path: &Path,
    size: u64,
    sha1: &str,
) -> Result<Option<InputManifest>, String> {
    let sidecar = input_sidecar_path(path);
    match fs::symlink_metadata(&sidecar) {
        Ok(metadata) if !metadata.file_type().is_file() => Err(format!(
            "Parquet input manifest {} is not a regular file",
            sidecar.display()
        )),
        Ok(_) => {
            let value: Value = serde_json::from_slice(&fs::read(&sidecar).map_err(|err| {
                format!(
                    "cannot read Parquet input manifest {}: {err}",
                    sidecar.display()
                )
            })?)
            .map_err(|err| {
                format!(
                    "invalid Parquet input manifest {}: {err}",
                    sidecar.display()
                )
            })?;
            let size_matches = value.get("output_size").and_then(Value::as_u64) == Some(size);
            let digest_matches = value.get("output_sha1").and_then(Value::as_str) == Some(sha1);
            let version_matches = value.get("schema_version").and_then(Value::as_str)
                == Some("gitbox.export-manifest.v2");
            if !version_matches || !size_matches || !digest_matches {
                return Err(format!(
                    "Parquet input {} does not match its export manifest",
                    path.display()
                ));
            }
            let fingerprint = value
                .get("fingerprint")
                .and_then(Value::as_str)
                .filter(|value| !value.is_empty())
                .ok_or_else(|| {
                    format!(
                        "Parquet input manifest {} lacks a valid fingerprint",
                        sidecar.display()
                    )
                })?;
            let commit_id = value
                .get("commit_id")
                .and_then(Value::as_str)
                .filter(|value| !value.is_empty())
                .ok_or_else(|| {
                    format!(
                        "Parquet input manifest {} lacks a valid commit_id",
                        sidecar.display()
                    )
                })?;
            Ok(Some(InputManifest {
                fingerprint: fingerprint.to_string(),
                commit_id: commit_id.to_string(),
            }))
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(format!(
            "cannot inspect Parquet input manifest {}: {err}",
            sidecar.display()
        )),
    }
}

fn remove_verified_input(parquet_root: &Path, input: &InputFile) -> Result<(), String> {
    validate_input_containment(parquet_root, input)?;
    let input_identity = path_identity(&input.path, "per-repository Parquet input")?;
    if input_identity.size != input.size || file_sha1(&input.path)? != input.sha1 {
        return Err(format!(
            "refusing to remove changed Parquet input {}",
            input.path.display()
        ));
    }
    let sidecar_identity = path_identity(&input.sidecar_path, "Parquet input manifest")?;
    let sidecar_sha1 = file_sha1(&input.sidecar_path)?;
    let parent = input
        .path
        .parent()
        .ok_or_else(|| format!("invalid Parquet input path {}", input.path.display()))?;
    let parent_identity = directory_identity(parent, "Parquet input parent")?;
    let quarantine = claim_input_quarantine(parent)?;
    if directory_identity(parent, "Parquet input parent")? != parent_identity {
        let _ = fs::remove_dir(&quarantine);
        return Err(format!(
            "refusing to remove {} because its parent directory changed",
            input.path.display()
        ));
    }
    let quarantined_input = quarantine.join("record.parquet");
    let quarantined_sidecar = quarantine.join("manifest.json");

    if let Err(err) = fs::rename(&input.path, &quarantined_input) {
        let _ = fs::remove_dir(&quarantine);
        return Err(format!(
            "cannot quarantine sharded Parquet input {}: {err}",
            input.path.display()
        ));
    }
    if let Err(err) = fs::rename(&input.sidecar_path, &quarantined_sidecar) {
        return Err(restore_input_quarantine(
            input,
            &quarantine,
            &quarantined_input,
            &quarantined_sidecar,
            &format!("cannot quarantine its export manifest: {err}"),
        ));
    }

    let validation = (|| {
        if directory_identity(parent, "Parquet input parent")? != parent_identity {
            return Err("input parent directory changed during quarantine".to_string());
        }
        require_normal_directory(&quarantine, "Parquet input deletion quarantine")?;
        if !path_identity(&quarantined_input, "quarantined Parquet input")?
            .same_file_object(&input_identity)
            || file_sha1(&quarantined_input)? != input.sha1
        {
            return Err("Parquet input identity changed during quarantine".to_string());
        }
        if !path_identity(&quarantined_sidecar, "quarantined input manifest")?
            .same_file_object(&sidecar_identity)
            || file_sha1(&quarantined_sidecar)? != sidecar_sha1
        {
            return Err("Parquet input manifest changed during quarantine".to_string());
        }
        Ok(())
    })();
    if let Err(reason) = validation {
        return Err(restore_input_quarantine(
            input,
            &quarantine,
            &quarantined_input,
            &quarantined_sidecar,
            &reason,
        ));
    }

    fs::remove_file(&quarantined_input).map_err(|err| {
        format!(
            "verified input remains in deletion quarantine {} because it could not be removed: {err}",
            quarantine.display()
        )
    })?;
    fs::remove_file(&quarantined_sidecar).map_err(|err| {
        format!(
            "verified input manifest remains in deletion quarantine {} because it could not be removed: {err}",
            quarantine.display()
        )
    })?;
    fs::remove_dir(&quarantine).map_err(|err| {
        format!(
            "cannot remove empty Parquet input deletion quarantine {}: {err}",
            quarantine.display()
        )
    })?;
    sync_directory(parent)
}

fn validate_input_containment(parquet_root: &Path, input: &InputFile) -> Result<(), String> {
    require_normal_directory(parquet_root, "Parquet dataset root")?;
    let relative = Path::new(&input.relative_path);
    if relative.components().next().is_none()
        || relative
            .components()
            .any(|component| !matches!(component, std::path::Component::Normal(_)))
        || parquet_root.join(relative) != input.path
        || input_sidecar_path(&input.path) != input.sidecar_path
    {
        return Err(format!(
            "refusing to remove Parquet input outside its dataset root: {}",
            input.path.display()
        ));
    }
    let mut current = parquet_root.to_path_buf();
    let component_count = relative.components().count();
    for (index, component) in relative.components().enumerate() {
        current.push(component.as_os_str());
        if index + 1 == component_count {
            require_regular_file(&current, "per-repository Parquet input")?;
        } else {
            require_normal_directory(&current, "Parquet input ancestor")?;
        }
    }
    require_regular_file(&input.sidecar_path, "Parquet input manifest")
}

fn claim_input_quarantine(parent: &Path) -> Result<PathBuf, String> {
    for attempt in 0..32_u32 {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let path = parent.join(format!(
            ".gitbox-shard-delete-{}-{nonce}-{attempt}.partial",
            std::process::id()
        ));
        match fs::create_dir(&path) {
            Ok(()) => return Ok(path),
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(err) => {
                return Err(format!(
                    "cannot create Parquet input deletion quarantine {}: {err}",
                    path.display()
                ));
            }
        }
    }
    Err(format!(
        "cannot claim a unique Parquet input deletion quarantine in {}",
        parent.display()
    ))
}

fn restore_input_quarantine(
    input: &InputFile,
    quarantine: &Path,
    quarantined_input: &Path,
    quarantined_sidecar: &Path,
    reason: &str,
) -> String {
    let mut restore_errors = Vec::new();
    if quarantined_input.exists()
        && !input.path.exists()
        && let Err(err) = fs::rename(quarantined_input, &input.path)
    {
        restore_errors.push(format!("record restore failed: {err}"));
    }
    if quarantined_sidecar.exists()
        && !input.sidecar_path.exists()
        && let Err(err) = fs::rename(quarantined_sidecar, &input.sidecar_path)
    {
        restore_errors.push(format!("manifest restore failed: {err}"));
    }
    if let Err(err) = fs::remove_dir(quarantine)
        && err.kind() != std::io::ErrorKind::NotFound
    {
        restore_errors.push(format!("quarantine cleanup failed: {err}"));
    }
    if restore_errors.is_empty() {
        format!(
            "refusing to remove Parquet input {} because {reason}; the input was restored",
            input.path.display()
        )
    } else {
        format!(
            "refusing to remove Parquet input {} because {reason}; retained data remains at {} ({})",
            input.path.display(),
            quarantine.display(),
            restore_errors.join("; ")
        )
    }
}

fn write_part_sidecar(path: &Path, embedded: &str, size: u64, sha1: &str) -> Result<(), String> {
    let sidecar = part_sidecar_path(path);
    let embedded_sha1 = sha1_bytes(embedded.as_bytes());
    let contents = serde_json::to_vec_pretty(&json!({
        "schema_version": SIDECAR_MANIFEST_VERSION,
        "part_name": path.file_name().and_then(OsStr::to_str).unwrap_or_default(),
        "rows": parse_embedded_manifest(embedded, path)?.len(),
        "output_size": size,
        "output_sha1": sha1,
        "embedded_manifest_sha1": embedded_sha1,
    }))
    .map_err(|err| format!("cannot encode Parquet shard manifest: {err}"))?;
    write_atomic(&sidecar, &contents)
}

fn verify_part_sidecar(path: &Path, embedded: &str) -> Result<(), String> {
    let sidecar = part_sidecar_path(path);
    require_regular_file(&sidecar, "Parquet shard manifest")?;
    let contents = fs::read(&sidecar)
        .map_err(|err| format!("cannot read shard manifest {}: {err}", sidecar.display()))?;
    let value: Value = serde_json::from_slice(&contents)
        .map_err(|err| format!("invalid shard manifest {}: {err}", sidecar.display()))?;
    let size = fs::metadata(path)
        .map_err(|err| format!("cannot inspect Parquet shard {}: {err}", path.display()))?
        .len();
    let expected_rows = parse_embedded_manifest(embedded, path)?.len() as u64;
    let valid = value.get("schema_version").and_then(Value::as_str)
        == Some(SIDECAR_MANIFEST_VERSION)
        && value.get("part_name").and_then(Value::as_str)
            == path.file_name().and_then(OsStr::to_str)
        && value.get("rows").and_then(Value::as_u64) == Some(expected_rows)
        && value.get("output_size").and_then(Value::as_u64) == Some(size)
        && value.get("embedded_manifest_sha1").and_then(Value::as_str)
            == Some(sha1_bytes(embedded.as_bytes()).as_str());
    if !valid {
        return Err(format!(
            "Parquet shard {} does not match its manifest metadata",
            path.display()
        ));
    }
    let expected_sha1 = value
        .get("output_sha1")
        .and_then(Value::as_str)
        .ok_or_else(|| format!("shard manifest {} lacks output_sha1", sidecar.display()))?;
    if file_sha1(path)? != expected_sha1 {
        return Err(format!(
            "Parquet shard {} does not match its manifest checksum",
            path.display()
        ));
    }
    Ok(())
}

fn ensure_directory(path: &Path) -> Result<(), String> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.file_type().is_symlink() => Err(format!(
            "Parquet dataset root {} is a symbolic link",
            path.display()
        )),
        Ok(metadata) if !metadata.is_dir() => Err(format!(
            "Parquet dataset root {} is not a directory",
            path.display()
        )),
        Ok(_) => Ok(()),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => fs::create_dir_all(path)
            .map_err(|err| format!("cannot create Parquet directory {}: {err}", path.display())),
        Err(err) => Err(format!(
            "cannot inspect Parquet dataset root {}: {err}",
            path.display()
        )),
    }
}

fn require_normal_directory(path: &Path, description: &str) -> Result<(), String> {
    let metadata = fs::symlink_metadata(path)
        .map_err(|err| format!("cannot inspect {description} {}: {err}", path.display()))?;
    if !metadata.file_type().is_dir() {
        return Err(format!(
            "{description} {} is not a normal directory",
            path.display()
        ));
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct DirectoryIdentity {
    #[cfg(unix)]
    device: u64,
    #[cfg(unix)]
    inode: u64,
}

fn directory_identity(path: &Path, description: &str) -> Result<DirectoryIdentity, String> {
    let metadata = fs::symlink_metadata(path)
        .map_err(|err| format!("cannot inspect {description} {}: {err}", path.display()))?;
    if !metadata.file_type().is_dir() {
        return Err(format!(
            "{description} {} is not a normal directory",
            path.display()
        ));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        Ok(DirectoryIdentity {
            device: metadata.dev(),
            inode: metadata.ino(),
        })
    }
    #[cfg(not(unix))]
    {
        Ok(DirectoryIdentity {})
    }
}

fn path_identity(path: &Path, description: &str) -> Result<PathIdentity, String> {
    let metadata = fs::symlink_metadata(path)
        .map_err(|err| format!("cannot inspect {description} {}: {err}", path.display()))?;
    if !metadata.file_type().is_file() {
        return Err(format!(
            "{description} {} is not a regular file",
            path.display()
        ));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        Ok(PathIdentity {
            size: metadata.len(),
            device: metadata.dev(),
            inode: metadata.ino(),
            modified_seconds: metadata.mtime(),
            modified_nanoseconds: metadata.mtime_nsec(),
            changed_seconds: metadata.ctime(),
            changed_nanoseconds: metadata.ctime_nsec(),
        })
    }
    #[cfg(not(unix))]
    {
        Ok(PathIdentity {
            size: metadata.len(),
            modified: metadata.modified().ok(),
        })
    }
}

struct ShardLock {
    _file: File,
}

impl Drop for ShardLock {
    fn drop(&mut self) {
        // Release explicitly. Some platforms/process-local lock
        // implementations do not make a close-and-immediate-reopen sequence
        // reliably observable soon enough for the next shard phase.
        let _ = File::unlock(&self._file);
    }
}

fn acquire_shard_lock(shards_root: &Path) -> Result<ShardLock, String> {
    let path = shards_root.join(SHARD_LOCK_FILE);
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&path)
        .map_err(|err| format!("cannot open Parquet shard lock {}: {err}", path.display()))?;
    file.try_lock().map_err(|err| {
        format!(
            "another Gitbox process is already writing Parquet shards in {}: {err}",
            shards_root.display()
        )
    })?;
    Ok(ShardLock { _file: file })
}

fn cleanup_stale_partial_files(shards_root: &Path) -> Result<(), String> {
    let mut removed = false;
    for entry in fs::read_dir(shards_root).map_err(|err| {
        format!(
            "cannot inspect Parquet shard directory {} for interrupted writes: {err}",
            shards_root.display()
        )
    })? {
        let entry = entry.map_err(|err| {
            format!(
                "cannot inspect interrupted Parquet shard write in {}: {err}",
                shards_root.display()
            )
        })?;
        if !stale_partial_name(&entry.file_name()) {
            continue;
        }
        let path = entry.path();
        require_regular_file(&path, "interrupted Parquet shard partial")?;
        fs::remove_file(&path).map_err(|err| {
            format!(
                "cannot remove interrupted Parquet shard partial {}: {err}",
                path.display()
            )
        })?;
        removed = true;
    }
    if removed {
        sync_directory(shards_root)?;
    }
    Ok(())
}

fn stale_partial_name(name: &OsStr) -> bool {
    let Some(name) = name.to_str() else {
        return false;
    };
    let normalized = name.trim_start_matches('.');
    let Some((part, tail)) = normalized.split_once(".parquet") else {
        return false;
    };
    parse_part_index(OsStr::new(&format!("{part}.parquet"))).is_some()
        && tail.ends_with(".partial")
        && tail
            .trim_end_matches(".partial")
            .bytes()
            .any(|byte| byte.is_ascii_digit())
}

fn require_regular_file(path: &Path, description: &str) -> Result<(), String> {
    let metadata = fs::symlink_metadata(path)
        .map_err(|err| format!("cannot inspect {description} {}: {err}", path.display()))?;
    if !metadata.file_type().is_file() {
        return Err(format!(
            "{description} {} is not a regular file",
            path.display()
        ));
    }
    Ok(())
}

fn parse_part_index(name: &OsStr) -> Option<u64> {
    let name = name.to_str()?;
    let digits = name.strip_prefix(PART_PREFIX)?.strip_suffix(PART_SUFFIX)?;
    (digits.len() >= 5 && digits.bytes().all(|byte| byte.is_ascii_digit()))
        .then(|| digits.parse().ok())
        .flatten()
}

fn input_sidecar_path(path: &Path) -> PathBuf {
    let mut name = OsString::from(".");
    name.push(path.file_name().unwrap_or_default());
    name.push(".manifest.json");
    path.with_file_name(name)
}

fn part_sidecar_path(path: &Path) -> PathBuf {
    input_sidecar_path(path)
}

fn unique_partial_path(path: &Path) -> Result<PathBuf, String> {
    let file_name = path
        .file_name()
        .ok_or_else(|| format!("Parquet shard output must name a file: {}", path.display()))?;
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let mut name = OsString::from(".");
    name.push(file_name);
    name.push(format!(".{}.{nonce}.partial", std::process::id()));
    Ok(path.with_file_name(name))
}

fn write_atomic(path: &Path, contents: &[u8]) -> Result<(), String> {
    let partial_path = unique_partial_path(path)?;
    let mut partial_file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&partial_path)
        .map_err(|err| {
            format!(
                "cannot create partial file {}: {err}",
                partial_path.display()
            )
        })?;
    let mut partial = PartialFile::new(partial_path);
    partial_file
        .write_all(contents)
        .and_then(|()| partial_file.sync_all())
        .map_err(|err| {
            format!(
                "cannot write partial file {}: {err}",
                partial.path().display()
            )
        })?;
    drop(partial_file);
    fs::rename(partial.path(), path)
        .map_err(|err| format!("cannot publish file {}: {err}", path.display()))?;
    if let Some(parent) = path.parent() {
        sync_directory(parent)?;
    }
    partial.disarm();
    Ok(())
}

fn file_sha1(path: &Path) -> Result<String, String> {
    let mut file = File::open(path)
        .map_err(|err| format!("cannot open {} for checksum: {err}", path.display()))?;
    let mut hasher = Sha1::new();
    let mut buffer = [0_u8; 128 * 1024];
    loop {
        let count = file
            .read(&mut buffer)
            .map_err(|err| format!("cannot checksum {}: {err}", path.display()))?;
        if count == 0 {
            break;
        }
        hasher.update(&buffer[..count]);
    }
    Ok(format!("{:x}", hasher.finalize()))
}

fn sha1_bytes(bytes: &[u8]) -> String {
    let mut hasher = Sha1::new();
    hasher.update(bytes);
    format!("{:x}", hasher.finalize())
}

#[cfg(unix)]
fn sync_directory(path: &Path) -> Result<(), String> {
    File::open(path)
        .and_then(|directory| directory.sync_all())
        .map_err(|err| format!("cannot sync directory {}: {err}", path.display()))
}

#[cfg(not(unix))]
fn sync_directory(_path: &Path) -> Result<(), String> {
    Ok(())
}

struct PartialFile {
    path: PathBuf,
    armed: bool,
}

impl PartialFile {
    fn new(path: PathBuf) -> Self {
        Self { path, armed: true }
    }

    fn path(&self) -> &Path {
        &self.path
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for PartialFile {
    fn drop(&mut self) {
        if self.armed {
            let _ = fs::remove_file(&self.path);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parquet_export::{ParquetMetadata, export_profile, write_parquet};
    use git2::{Repository, Signature};

    struct TestDirectory(PathBuf);

    impl TestDirectory {
        fn new(label: &str) -> Self {
            let nonce = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos();
            let path = std::env::temp_dir().join(format!(
                "gitbox-shard-{label}-{}-{nonce}",
                std::process::id()
            ));
            fs::create_dir_all(&path).unwrap();
            Self(path)
        }

        fn path(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for TestDirectory {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn accepts_only_known_document_export_profiles() {
        for profile in [
            "code-documents-v1-none",
            "text-documents-v1-pdf",
            "code-documents-v1-office-ebook",
            "text-documents-v1-pdf-office-ebook",
            "code-documents-v1-pdf-office-ebook-0123456789ab",
        ] {
            assert!(valid_document_filter_profile(profile), "{profile}");
        }
        for profile in [
            "source-v1",
            "code-documents-v1-",
            "code-documents-v1-shell",
            "code-documents-v2-pdf",
            "documents-v1-pdf",
            "code-documents-v1-pdf-pdf",
            "code-documents-v1-none-0123456789ab",
            "code-documents-v1-pdf-0123456789",
            "code-documents-v1-pdf-0123456789xz",
        ] {
            assert!(!valid_document_filter_profile(profile), "{profile}");
        }
    }

    #[test]
    fn accepts_only_known_binary_export_profiles() {
        for profile in [
            "code-binary-synopsis-v1",
            "text-binary-synopsis-v1",
            "code-documents-binary-v1-none",
            "text-documents-binary-v1-pdf-office-ebook",
            "code-documents-binary-v1-pdf-0123456789ab",
        ] {
            assert!(valid_extraction_filter_profile(profile), "{profile}");
        }
        for profile in [
            "binary-synopsis-v1",
            "code-binary-synopsis-v2",
            "code-binary-synopsis-v1-extra",
            "code-documents-binary-v1-",
            "code-documents-binary-v1-none-0123456789ab",
            "code-documents-binary-v1-pdf-0123456789xz",
        ] {
            assert!(!valid_extraction_filter_profile(profile), "{profile}");
        }
    }

    #[test]
    fn accepts_only_well_formed_research_profile_suffixes() {
        for profile in [
            "source-v1-research-v1-0123456789ab",
            "code-only-v1-research-v1-ABCDEF012345",
            "text-documents-v1-pdf-office-research-v1-deadbeef0123",
        ] {
            assert!(valid_stable_export_profile(profile), "{profile}");
        }
        for profile in [
            "all-text-v1-research-v1-0123456789ab",
            "source-v1-research-v1-0123456789a",
            "source-v1-research-v1-0123456789az",
            "source-v1-research-v2-0123456789ab",
            "unknown-v1-research-v1-0123456789ab",
            "source-v1-research-v1-0123456789ab-extra",
        ] {
            assert!(!valid_stable_export_profile(profile), "{profile}");
        }
        assert_eq!(
            stable_export_profile("all-text-v1-research-v1-0123456789ab"),
            Some("source-v1-research-v1-0123456789ab".to_string())
        );
    }

    fn write_repo_export(
        root: &Path,
        parquet_root: &Path,
        repo_path: &str,
        fingerprint_seed: &str,
        content: &str,
    ) -> PathBuf {
        write_repo_export_with_documents(
            root,
            parquet_root,
            repo_path,
            fingerprint_seed,
            content,
            false,
        )
    }

    fn write_repo_export_with_documents(
        root: &Path,
        parquet_root: &Path,
        repo_path: &str,
        fingerprint_seed: &str,
        content: &str,
        extract_documents: bool,
    ) -> PathBuf {
        let repository_path = root.join("repositories").join(repo_path.replace('/', "-"));
        fs::create_dir_all(repository_path.join("src")).unwrap();
        let repository = Repository::init(&repository_path).unwrap();
        fs::write(repository_path.join("src/lib.rs"), content).unwrap();
        let mut index = repository.index().unwrap();
        index.add_path(Path::new("src/lib.rs")).unwrap();
        index.write().unwrap();
        let tree_id = index.write_tree().unwrap();
        let tree = repository.find_tree(tree_id).unwrap();
        let signature = Signature::now("Shard Test", "shard@example.test").unwrap();
        repository
            .commit(Some("HEAD"), &signature, &signature, "snapshot", &tree, &[])
            .unwrap();
        drop(tree);

        let api_metadata_json = format!(
            r#"{{"id":{},"full_name":"{repo_path}"}}"#,
            fingerprint_seed.len()
        );
        write_existing_repo_export_with_metadata(
            &repository_path,
            parquet_root,
            repo_path,
            &api_metadata_json,
            extract_documents,
        )
    }

    fn write_existing_repo_export_with_metadata(
        repository_path: &Path,
        parquet_root: &Path,
        repo_path: &str,
        api_metadata_json: &str,
        extract_documents: bool,
    ) -> PathBuf {
        let output = parquet_root.join(format!("{repo_path}.parquet"));
        let stats = write_parquet(
            repository_path,
            &output,
            ParquetMetadata {
                source: "https://gitea.example.test",
                provider: "gitea",
                source_name: "test",
                repo_path,
                api_metadata_json,
            },
            true,
            extract_documents,
            false,
        )
        .unwrap();
        let mut fingerprint_hash = Sha1::new();
        fingerprint_hash.update(b"https://gitea.example.test");
        fingerprint_hash.update(b"test");
        fingerprint_hash.update(api_metadata_json.as_bytes());
        let profile = export_profile(true, extract_documents, false);
        let fingerprint = format!(
            "gitbox-parquet-v1:{}:{profile}:{:x}",
            stats.commit_id,
            fingerprint_hash.finalize()
        );
        let size = fs::metadata(&output).unwrap().len();
        let digest = file_sha1(&output).unwrap();
        fs::write(
            input_sidecar_path(&output),
            serde_json::to_vec_pretty(&json!({
                "schema_version": "gitbox.export-manifest.v2",
                "fingerprint": fingerprint,
                "commit_id": stats.commit_id,
                "output_size": size,
                "output_sha1": digest,
            }))
            .unwrap(),
        )
        .unwrap();
        output
    }

    #[test]
    fn shards_rows_with_a_versioned_document_toolchain_profile() {
        let root = TestDirectory::new("document-profile");
        let parquet_root = root.path().join("parquet");
        let input = write_repo_export_with_documents(
            root.path(),
            &parquet_root,
            "books/manuals",
            "document-profile",
            "# Manual index\n",
            true,
        );
        let stats = shard_parquet_directory(&parquet_root, ShardOptions::default()).unwrap();
        assert_eq!(stats.rows_written, 1);
        assert_eq!(stats.shards_written, 1);
        assert!(!input.exists());
        assert_eq!(part_paths(&parquet_root).len(), 1);
    }

    fn input_fingerprint(path: &Path) -> String {
        serde_json::from_slice::<Value>(&fs::read(input_sidecar_path(path)).unwrap())
            .unwrap()
            .get("fingerprint")
            .and_then(Value::as_str)
            .unwrap()
            .to_string()
    }

    fn part_paths(parquet_root: &Path) -> Vec<PathBuf> {
        let mut paths = fs::read_dir(shard_output_directory(parquet_root))
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| parse_part_index(path.file_name().unwrap_or_default()).is_some())
            .collect::<Vec<_>>();
        paths.sort();
        paths
    }

    fn total_part_rows(parquet_root: &Path) -> i64 {
        part_paths(parquet_root)
            .iter()
            .map(|path| {
                SerializedFileReader::new(File::open(path).unwrap())
                    .unwrap()
                    .metadata()
                    .file_metadata()
                    .num_rows()
            })
            .sum()
    }

    fn repository_key(repo_path: &str) -> ShardRepositoryKey {
        ShardRepositoryKey {
            source: "https://gitea.example.test".to_string(),
            provider: "gitea".to_string(),
            source_name: "test".to_string(),
            repo_path: repo_path.to_string(),
        }
    }

    struct PreparedRewrite {
        shards_root: PathBuf,
        transaction: PathBuf,
        old_part: PathBuf,
        new_part_name: String,
        old_fingerprint: String,
        new_fingerprint: String,
        loose_input: PathBuf,
    }

    fn prepare_changed_revision_rewrite(
        root: &TestDirectory,
        phase: RewritePhase,
    ) -> PreparedRewrite {
        let parquet_root = root.path().join("parquet");
        let first = write_repo_export(
            root.path(),
            &parquet_root,
            "acme/alpha",
            "stable-metadata",
            "pub fn alpha() -> u8 { 1 }\n",
        );
        let old_fingerprint = input_fingerprint(&first);
        shard_parquet_directory(&parquet_root, ShardOptions::default()).unwrap();
        let old_part = part_paths(&parquet_root).pop().unwrap();
        let old_index = load_existing_part(old_part.clone()).unwrap().index;
        fs::remove_dir_all(root.path().join("repositories/acme-alpha")).unwrap();

        let loose_input = write_repo_export(
            root.path(),
            &parquet_root,
            "acme/alpha",
            "stable-metadata",
            "pub fn alpha() -> u8 { 2 }\n",
        );
        let new_fingerprint = input_fingerprint(&loose_input);
        let input = inspect_input(&parquet_root, &loose_input).unwrap();
        let shards_root = shard_output_directory(&parquet_root);
        let transaction = claim_rewrite_transaction(&shards_root).unwrap();
        let new_index = old_index + 1;
        let new_part_name = format!("{PART_PREFIX}{new_index:05}{PART_SUFFIX}");
        let journal = RewriteJournal {
            phase: RewritePhase::Preparing,
            old_parts: vec![part_file_name(&old_part).unwrap()],
            new_parts: vec![new_part_name.clone()],
        };
        write_rewrite_journal(&transaction, &journal).unwrap();
        publish_part(
            &parquet_root,
            &transaction.join(REWRITE_STAGED_DIRECTORY),
            new_index,
            &[input],
            ShardOptions {
                target_bytes: DEFAULT_TARGET_BYTES,
                remove_inputs: false,
            },
        )
        .unwrap();
        if phase == RewritePhase::Ready {
            write_rewrite_journal(
                &transaction,
                &RewriteJournal {
                    phase,
                    old_parts: journal.old_parts,
                    new_parts: journal.new_parts,
                },
            )
            .unwrap();
        }
        PreparedRewrite {
            shards_root,
            transaction,
            old_part,
            new_part_name,
            old_fingerprint,
            new_fingerprint,
            loose_input,
        }
    }

    fn rewrite_input_with_different_encoding(path: &Path) {
        let batch = read_single_record(path).unwrap();
        let temporary = path.with_extension("rewrite.partial");
        let file = File::create(&temporary).unwrap();
        let mut writer = ArrowWriter::try_new(file, batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.finish().unwrap();
        fs::rename(&temporary, path).unwrap();
        let sidecar = input_sidecar_path(path);
        let mut manifest: Value = serde_json::from_slice(&fs::read(&sidecar).unwrap()).unwrap();
        manifest["output_size"] = Value::from(fs::metadata(path).unwrap().len());
        manifest["output_sha1"] = Value::String(file_sha1(path).unwrap());
        fs::write(&sidecar, serde_json::to_vec_pretty(&manifest).unwrap()).unwrap();
    }

    #[test]
    fn combines_rows_and_uses_embedded_fingerprints_for_idempotency() {
        let root = TestDirectory::new("combine");
        let parquet_root = root.path().join("parquet");
        let first = write_repo_export(
            root.path(),
            &parquet_root,
            "acme/alpha",
            "fingerprint-alpha",
            "pub fn alpha() {}\n",
        );
        let second = write_repo_export(
            root.path(),
            &parquet_root,
            "acme/beta",
            "fingerprint-beta",
            "pub fn beta() {}\n",
        );

        let first_fingerprint = input_fingerprint(&first);
        let second_fingerprint = input_fingerprint(&second);
        let stats = shard_parquet_directory(
            &parquet_root,
            ShardOptions {
                target_bytes: u64::MAX,
                remove_inputs: false,
            },
        )
        .unwrap();
        assert_eq!(stats.shards_written, 1);
        assert_eq!(stats.rows_written, 2);
        assert!(first.is_file());
        assert!(second.is_file());
        let parts = part_paths(&parquet_root);
        assert_eq!(parts.len(), 1);
        let reader = SerializedFileReader::new(File::open(&parts[0]).unwrap()).unwrap();
        assert_eq!(reader.metadata().file_metadata().num_rows(), 2);

        let index = load_verified_shard_index(&parquet_root).unwrap();
        assert_eq!(index.len(), 2);
        assert!(index.shard_for_export(&first_fingerprint).is_some());
        assert_eq!(
            index.shard_for_export(&second_fingerprint),
            Some(parts[0].as_path())
        );

        let rerun = shard_parquet_directory(
            &parquet_root,
            ShardOptions {
                target_bytes: u64::MAX,
                remove_inputs: false,
            },
        )
        .unwrap();
        assert_eq!(rerun.shards_written, 0);
        assert_eq!(rerun.existing_shards, 1);
        assert_eq!(rerun.existing_rows, 2);
        assert_eq!(rerun.duplicate_inputs, 2);
        assert_eq!(part_paths(&parquet_root), parts);
    }

    #[test]
    fn legacy_shard_rows_support_stable_snapshot_lookup() {
        let root = TestDirectory::new("legacy-stable-snapshot");
        let parquet_root = root.path().join("parquet");
        let input = write_repo_export(
            root.path(),
            &parquet_root,
            "acme/alpha",
            "legacy-metadata",
            "pub fn alpha() {}\n",
        );
        let fingerprint = input_fingerprint(&input);
        let commit_id = fingerprint
            .strip_prefix("gitbox-parquet-v1:")
            .unwrap()
            .split_once(':')
            .unwrap()
            .0
            .to_string();
        let profile = export_profile(true, false, false);
        shard_parquet_directory(&parquet_root, ShardOptions::default()).unwrap();
        let part = part_paths(&parquet_root).pop().unwrap();
        let index = load_verified_shard_index(&parquet_root).unwrap();

        assert!(index.has_stable_export_candidate(
            "https://gitea.example.test",
            "gitea",
            "test",
            "acme/alpha",
            &profile,
        ));
        assert_eq!(
            index
                .revalidate_stable_export(
                    "https://gitea.example.test",
                    "gitea",
                    "test",
                    "acme/alpha",
                    &profile,
                    &commit_id,
                )
                .unwrap(),
            Some(part.as_path())
        );
        for (source, provider, source_name, repo_path, candidate_profile) in [
            (
                "https://other.example.test",
                "gitea",
                "test",
                "acme/alpha",
                profile.as_str(),
            ),
            (
                "https://gitea.example.test",
                "github",
                "test",
                "acme/alpha",
                profile.as_str(),
            ),
            (
                "https://gitea.example.test",
                "gitea",
                "other",
                "acme/alpha",
                profile.as_str(),
            ),
            (
                "https://gitea.example.test",
                "gitea",
                "test",
                "acme/beta",
                profile.as_str(),
            ),
            (
                "https://gitea.example.test",
                "gitea",
                "test",
                "acme/alpha",
                "source-v1",
            ),
        ] {
            assert!(!index.has_stable_export_candidate(
                source,
                provider,
                source_name,
                repo_path,
                candidate_profile,
            ));
        }
        assert_eq!(
            index
                .revalidate_stable_export(
                    "https://gitea.example.test",
                    "gitea",
                    "test",
                    "acme/alpha",
                    &profile,
                    &"0".repeat(40),
                )
                .unwrap(),
            None
        );
    }

    #[test]
    fn stable_snapshot_lookup_ignores_mutable_api_metadata_hash() {
        let root = TestDirectory::new("stable-snapshot-metadata");
        let parquet_root = root.path().join("parquet");
        let input = write_repo_export(
            root.path(),
            &parquet_root,
            "acme/alpha",
            "old-metadata",
            "pub fn alpha() {}\n",
        );
        let stored_fingerprint = input_fingerprint(&input);
        let commit_id = stored_fingerprint
            .strip_prefix("gitbox-parquet-v1:")
            .unwrap()
            .split_once(':')
            .unwrap()
            .0
            .to_string();
        let profile = export_profile(true, false, false);
        shard_parquet_directory(&parquet_root, ShardOptions::default()).unwrap();
        let part = part_paths(&parquet_root).pop().unwrap();
        let index = load_verified_shard_index(&parquet_root).unwrap();

        let changed_metadata = r#"{"id":12,"full_name":"acme/alpha","stars_count":99}"#;
        let mut changed_hash = Sha1::new();
        changed_hash.update(b"https://gitea.example.test");
        changed_hash.update(b"test");
        changed_hash.update(changed_metadata.as_bytes());
        let changed_fingerprint = format!(
            "gitbox-parquet-v1:{commit_id}:{profile}:{:x}",
            changed_hash.finalize()
        );
        assert_ne!(stored_fingerprint, changed_fingerprint);
        assert_eq!(index.revalidate_export(&changed_fingerprint).unwrap(), None);
        assert!(index.has_stable_export_candidate(
            "https://gitea.example.test",
            "gitea",
            "test",
            "acme/alpha",
            &profile,
        ));
        assert_eq!(
            index
                .revalidate_stable_export(
                    "https://gitea.example.test",
                    "gitea",
                    "test",
                    "acme/alpha",
                    &profile,
                    &commit_id,
                )
                .unwrap(),
            Some(part.as_path())
        );
    }

    #[test]
    fn mutable_metadata_for_the_same_snapshot_is_a_duplicate_no_op() {
        let root = TestDirectory::new("duplicate-stable-snapshot");
        let parquet_root = root.path().join("parquet");
        let first = write_repo_export(
            root.path(),
            &parquet_root,
            "acme/alpha",
            "first-metadata",
            "pub fn alpha() {}\n",
        );
        let first_fingerprint = input_fingerprint(&first);
        let commit_id = first_fingerprint
            .strip_prefix("gitbox-parquet-v1:")
            .unwrap()
            .split_once(':')
            .unwrap()
            .0
            .to_string();
        shard_parquet_directory(&parquet_root, ShardOptions::default()).unwrap();

        let repository_path = root.path().join("repositories/acme-alpha");
        let second = write_existing_repo_export_with_metadata(
            &repository_path,
            &parquet_root,
            "acme/alpha",
            r#"{"id":14,"full_name":"acme/alpha","watchers_count":7}"#,
            false,
        );
        let second_fingerprint = input_fingerprint(&second);
        assert_ne!(first_fingerprint, second_fingerprint);
        assert!(second_fingerprint.contains(&commit_id));
        let stats = shard_parquet_directory(&parquet_root, ShardOptions::default()).unwrap();

        let parts = part_paths(&parquet_root);
        assert_eq!(parts.len(), 1);
        assert_eq!(stats.duplicate_inputs, 1);
        assert_eq!(stats.rows_superseded, 0);
        assert_eq!(stats.parts_rewritten, 0);
        assert_eq!(stats.shards_written, 0);
        assert!(!second.exists());
        assert!(!input_sidecar_path(&second).exists());
        let index = load_verified_shard_index(&parquet_root).unwrap();
        assert_eq!(
            index.shard_for_export(&first_fingerprint),
            Some(parts[0].as_path())
        );
        assert_eq!(index.shard_for_export(&second_fingerprint), None);
        let profile = export_profile(true, false, false);
        assert!(index.has_stable_export_candidate(
            "https://gitea.example.test",
            "gitea",
            "test",
            "acme/alpha",
            &profile,
        ));
        assert_eq!(
            index
                .revalidate_stable_export(
                    "https://gitea.example.test",
                    "gitea",
                    "test",
                    "acme/alpha",
                    &profile,
                    &commit_id,
                )
                .unwrap(),
            Some(parts[0].as_path())
        );
    }

    #[test]
    fn stable_snapshot_projection_rejects_embedded_row_reordering() {
        let root = TestDirectory::new("stable-snapshot-row-order");
        let parquet_root = root.path().join("parquet");
        write_repo_export(
            root.path(),
            &parquet_root,
            "acme/alpha",
            "alpha-metadata",
            "pub fn alpha() {}\n",
        );
        write_repo_export(
            root.path(),
            &parquet_root,
            "acme/beta",
            "beta-metadata",
            "pub fn beta() {}\n",
        );
        shard_parquet_directory(&parquet_root, ShardOptions::default()).unwrap();
        let part = part_paths(&parquet_root).pop().unwrap();
        let mut expected = load_existing_part(part.clone()).unwrap().inputs;
        assert_eq!(expected.len(), 2);
        expected.swap(0, 1);

        let error = read_stable_part_exports(&part, &expected).unwrap_err();
        assert!(error.contains("does not match embedded source"));
    }

    #[test]
    fn changed_revision_physically_supersedes_the_old_snapshot() {
        let root = TestDirectory::new("stable-snapshot-history");
        let parquet_root = root.path().join("parquet");
        let first = write_repo_export(
            root.path(),
            &parquet_root,
            "acme/alpha",
            "stable-metadata",
            "pub fn alpha() -> u8 { 1 }\n",
        );
        let first_fingerprint = input_fingerprint(&first);
        let first_commit = first_fingerprint
            .strip_prefix("gitbox-parquet-v1:")
            .unwrap()
            .split_once(':')
            .unwrap()
            .0
            .to_string();
        shard_parquet_directory(&parquet_root, ShardOptions::default()).unwrap();
        fs::remove_dir_all(root.path().join("repositories/acme-alpha")).unwrap();

        let second = write_repo_export(
            root.path(),
            &parquet_root,
            "acme/alpha",
            "stable-metadata",
            "pub fn alpha() -> u8 { 2 }\n",
        );
        let second_fingerprint = input_fingerprint(&second);
        let second_commit = second_fingerprint
            .strip_prefix("gitbox-parquet-v1:")
            .unwrap()
            .split_once(':')
            .unwrap()
            .0
            .to_string();
        assert_ne!(first_fingerprint, second_fingerprint);
        assert_ne!(first_commit, second_commit);
        let stats = shard_parquet_directory(&parquet_root, ShardOptions::default()).unwrap();

        let parts = part_paths(&parquet_root);
        assert_eq!(parts.len(), 1);
        assert_eq!(stats.rows_superseded, 1);
        assert_eq!(stats.parts_rewritten, 1);
        assert_eq!(stats.rows_written, 1);
        assert_eq!(stats.shards_written, 1);
        let index = load_verified_shard_index(&parquet_root).unwrap();
        assert_eq!(index.len(), 1);
        assert_eq!(index.shard_for_export(&first_fingerprint), None);
        assert_eq!(
            index.shard_for_export(&second_fingerprint),
            Some(parts[0].as_path())
        );
        assert_eq!(
            index
                .revalidate_stable_export(
                    "https://gitea.example.test",
                    "gitea",
                    "test",
                    "acme/alpha",
                    &export_profile(true, false, false),
                    &first_commit,
                )
                .unwrap(),
            None
        );
        assert_eq!(
            index
                .revalidate_stable_export(
                    "https://gitea.example.test",
                    "gitea",
                    "test",
                    "acme/alpha",
                    &export_profile(true, false, false),
                    &second_commit,
                )
                .unwrap(),
            Some(parts[0].as_path())
        );
    }

    #[test]
    fn changed_revision_preserves_unrelated_rows_from_the_affected_part() {
        let root = TestDirectory::new("mixed-part-supersession");
        let parquet_root = root.path().join("parquet");
        let old_alpha = write_repo_export(
            root.path(),
            &parquet_root,
            "acme/alpha",
            "alpha-metadata",
            "pub fn alpha() -> u8 { 1 }\n",
        );
        let beta = write_repo_export(
            root.path(),
            &parquet_root,
            "acme/beta",
            "beta-metadata",
            "pub fn beta() {}\n",
        );
        let old_alpha_fingerprint = input_fingerprint(&old_alpha);
        let beta_fingerprint = input_fingerprint(&beta);
        shard_parquet_directory(
            &parquet_root,
            ShardOptions {
                target_bytes: u64::MAX,
                remove_inputs: true,
            },
        )
        .unwrap();
        assert_eq!(part_paths(&parquet_root).len(), 1);
        assert_eq!(total_part_rows(&parquet_root), 2);

        fs::remove_dir_all(root.path().join("repositories/acme-alpha")).unwrap();
        let new_alpha = write_repo_export(
            root.path(),
            &parquet_root,
            "acme/alpha",
            "alpha-metadata",
            "pub fn alpha() -> u8 { 2 }\n",
        );
        let new_alpha_fingerprint = input_fingerprint(&new_alpha);
        let stats = shard_parquet_directory(
            &parquet_root,
            ShardOptions {
                target_bytes: u64::MAX,
                remove_inputs: true,
            },
        )
        .unwrap();

        assert_eq!(stats.rows_superseded, 1);
        assert_eq!(stats.parts_rewritten, 1);
        assert_eq!(stats.shards_written, 2);
        assert_eq!(stats.rows_written, 1);
        assert_eq!(total_part_rows(&parquet_root), 2);
        let index = load_verified_shard_index(&parquet_root).unwrap();
        assert_eq!(index.len(), 2);
        assert_eq!(index.shard_for_export(&old_alpha_fingerprint), None);
        assert!(index.shard_for_export(&new_alpha_fingerprint).is_some());
        assert!(index.shard_for_export(&beta_fingerprint).is_some());
        assert!(index.has_logical_repository(
            "https://gitea.example.test",
            "gitea",
            "test",
            "acme/alpha",
        ));
        assert!(index.has_logical_repository(
            "https://gitea.example.test",
            "gitea",
            "test",
            "acme/beta",
        ));
    }

    #[test]
    fn legacy_physical_history_is_compacted_to_its_latest_row() {
        let root = TestDirectory::new("legacy-history-compaction");
        let parquet_root = root.path().join("parquet");
        let shards_root = shard_output_directory(&parquet_root);
        ensure_directory(&parquet_root).unwrap();
        ensure_directory(&shards_root).unwrap();

        let first = write_repo_export(
            root.path(),
            &parquet_root,
            "acme/alpha",
            "stable-metadata",
            "pub fn alpha() -> u8 { 1 }\n",
        );
        let first_fingerprint = input_fingerprint(&first);
        let first_input = inspect_input(&parquet_root, &first).unwrap();
        publish_part(
            &parquet_root,
            &shards_root,
            0,
            &[first_input],
            ShardOptions {
                target_bytes: DEFAULT_TARGET_BYTES,
                remove_inputs: true,
            },
        )
        .unwrap();
        fs::remove_dir_all(root.path().join("repositories/acme-alpha")).unwrap();

        let second = write_repo_export(
            root.path(),
            &parquet_root,
            "acme/alpha",
            "stable-metadata",
            "pub fn alpha() -> u8 { 2 }\n",
        );
        let second_fingerprint = input_fingerprint(&second);
        let second_input = inspect_input(&parquet_root, &second).unwrap();
        publish_part(
            &parquet_root,
            &shards_root,
            1,
            &[second_input],
            ShardOptions {
                target_bytes: DEFAULT_TARGET_BYTES,
                remove_inputs: true,
            },
        )
        .unwrap();
        assert_eq!(part_paths(&parquet_root).len(), 2);

        let stats = shard_parquet_directory(&parquet_root, ShardOptions::default()).unwrap();
        assert_eq!(stats.rows_superseded, 1);
        assert_eq!(stats.parts_rewritten, 2);
        assert_eq!(stats.shards_written, 1);
        assert_eq!(stats.rows_written, 0);
        assert_eq!(part_paths(&parquet_root).len(), 1);
        assert_eq!(total_part_rows(&parquet_root), 1);
        let index = load_verified_shard_index(&parquet_root).unwrap();
        assert_eq!(index.len(), 1);
        assert_eq!(index.shard_for_export(&first_fingerprint), None);
        assert!(index.shard_for_export(&second_fingerprint).is_some());
    }

    #[test]
    fn batch_retirement_rewrites_mixed_parts_and_is_idempotent() {
        let root = TestDirectory::new("batch-retirement");
        let parquet_root = root.path().join("parquet");
        let alpha = write_repo_export(
            root.path(),
            &parquet_root,
            "acme/alpha",
            "alpha-metadata",
            "pub fn alpha() {}\n",
        );
        let beta = write_repo_export(
            root.path(),
            &parquet_root,
            "acme/beta",
            "beta-metadata",
            "pub fn beta() {}\n",
        );
        let alpha_fingerprint = input_fingerprint(&alpha);
        let beta_fingerprint = input_fingerprint(&beta);
        shard_parquet_directory(
            &parquet_root,
            ShardOptions {
                target_bytes: u64::MAX,
                remove_inputs: true,
            },
        )
        .unwrap();
        let stale_index = load_verified_shard_index(&parquet_root).unwrap();

        let retired_alpha =
            retire_repository_rows(&parquet_root, &[repository_key("acme/alpha")]).unwrap();
        assert_eq!(retired_alpha.rows_superseded, 1);
        assert_eq!(retired_alpha.parts_rewritten, 1);
        assert_eq!(retired_alpha.shards_written, 1);
        assert_eq!(total_part_rows(&parquet_root), 1);
        // An index is an immutable snapshot; callers reload after retirement.
        assert!(stale_index.has_logical_repository(
            "https://gitea.example.test",
            "gitea",
            "test",
            "acme/alpha",
        ));
        let index = load_verified_shard_index(&parquet_root).unwrap();
        assert!(!index.has_logical_repository(
            "https://gitea.example.test",
            "gitea",
            "test",
            "acme/alpha",
        ));
        assert!(index.has_logical_repository(
            "https://gitea.example.test",
            "gitea",
            "test",
            "acme/beta",
        ));
        assert_eq!(index.shard_for_export(&alpha_fingerprint), None);
        assert!(index.shard_for_export(&beta_fingerprint).is_some());

        let repeated =
            retire_repository_rows(&parquet_root, &[repository_key("acme/alpha")]).unwrap();
        assert_eq!(repeated, ShardRetireStats::default());

        let retired_beta =
            retire_repository_rows(&parquet_root, &[repository_key("acme/beta")]).unwrap();
        assert_eq!(retired_beta.rows_superseded, 1);
        assert_eq!(retired_beta.parts_rewritten, 1);
        assert_eq!(retired_beta.shards_written, 0);
        assert!(part_paths(&parquet_root).is_empty());
        let empty = load_verified_shard_index(&parquet_root).unwrap();
        assert_eq!(empty.len(), 0);
        assert!(!empty.has_logical_repository(
            "https://gitea.example.test",
            "gitea",
            "test",
            "acme/beta",
        ));
    }

    #[test]
    fn preparing_rewrite_is_rolled_back_without_touching_the_old_part() {
        let root = TestDirectory::new("preparing-rewrite-recovery");
        let prepared = prepare_changed_revision_rewrite(&root, RewritePhase::Preparing);
        let staged_part = prepared
            .transaction
            .join(REWRITE_STAGED_DIRECTORY)
            .join(&prepared.new_part_name);
        assert!(staged_part.is_file());

        recover_rewrite_transactions(&prepared.shards_root).unwrap();

        assert!(!prepared.transaction.exists());
        assert!(prepared.old_part.is_file());
        assert!(prepared.loose_input.is_file());
        assert!(!prepared.shards_root.join(&prepared.new_part_name).exists());
        let index = load_verified_shard_index(&root.path().join("parquet")).unwrap();
        assert!(index.shard_for_export(&prepared.old_fingerprint).is_some());
        assert_eq!(index.shard_for_export(&prepared.new_fingerprint), None);
    }

    #[test]
    fn journal_less_prepublication_claim_is_safely_removed() {
        let root = TestDirectory::new("journal-less-prepublication-recovery");
        let parquet_root = root.path().join("parquet");
        let input = write_repo_export(
            root.path(),
            &parquet_root,
            "acme/alpha",
            "stable-metadata",
            "pub fn alpha() {}\n",
        );
        let fingerprint = input_fingerprint(&input);
        shard_parquet_directory(&parquet_root, ShardOptions::default()).unwrap();
        let old_part = part_paths(&parquet_root).pop().unwrap();
        let shards_root = shard_output_directory(&parquet_root);
        let transaction = claim_rewrite_transaction(&shards_root).unwrap();
        let journal_partial = transaction.join(format!(
            ".{REWRITE_JOURNAL_FILE}.{}.1.partial",
            std::process::id()
        ));
        fs::write(&journal_partial, b"interrupted journal write").unwrap();

        recover_rewrite_transactions(&shards_root).unwrap();

        assert!(!transaction.exists());
        assert!(old_part.is_file());
        let index = load_verified_shard_index(&parquet_root).unwrap();
        assert_eq!(
            index.shard_for_export(&fingerprint),
            Some(old_part.as_path())
        );
    }

    #[test]
    fn journal_less_claim_with_staged_data_requires_operator_recovery() {
        let root = TestDirectory::new("journal-less-staged-recovery");
        let parquet_root = root.path().join("parquet");
        ensure_directory(&parquet_root).unwrap();
        let shards_root = shard_output_directory(&parquet_root);
        ensure_directory(&shards_root).unwrap();
        let transaction = claim_rewrite_transaction(&shards_root).unwrap();
        let staged = transaction
            .join(REWRITE_STAGED_DIRECTORY)
            .join("part-99999.parquet");
        fs::write(&staged, b"ambiguous staged data").unwrap();

        let error = recover_rewrite_transactions(&shards_root).unwrap_err();

        assert!(error.contains("contains staged or retired data"), "{error}");
        assert!(transaction.is_dir());
        assert!(staged.is_file());
    }

    #[test]
    fn ready_rewrite_is_rolled_forward_after_interruption() {
        let root = TestDirectory::new("ready-rewrite-recovery");
        let prepared = prepare_changed_revision_rewrite(&root, RewritePhase::Ready);

        recover_rewrite_transactions(&prepared.shards_root).unwrap();

        assert!(!prepared.transaction.exists());
        assert!(!prepared.old_part.exists());
        assert!(prepared.loose_input.is_file());
        let new_part = prepared.shards_root.join(&prepared.new_part_name);
        assert!(new_part.is_file());
        let index = load_verified_shard_index(&root.path().join("parquet")).unwrap();
        assert_eq!(index.len(), 1);
        assert_eq!(index.shard_for_export(&prepared.old_fingerprint), None);
        assert_eq!(
            index.shard_for_export(&prepared.new_fingerprint),
            Some(new_part.as_path())
        );
    }

    #[test]
    fn ready_recovery_finishes_a_partially_retired_old_part() {
        let root = TestDirectory::new("partial-retirement-recovery");
        let prepared = prepare_changed_revision_rewrite(&root, RewritePhase::Ready);
        let staged_part = prepared
            .transaction
            .join(REWRITE_STAGED_DIRECTORY)
            .join(&prepared.new_part_name);
        let new_part = prepared.shards_root.join(&prepared.new_part_name);
        publish_transaction_file(
            &part_sidecar_path(&staged_part),
            &part_sidecar_path(&new_part),
        )
        .unwrap();
        publish_transaction_file(&staged_part, &new_part).unwrap();
        let retired_root = prepared.transaction.join(REWRITE_RETIRED_DIRECTORY);
        let retired_part = retired_root.join(prepared.old_part.file_name().unwrap());
        fs::rename(&prepared.old_part, &retired_part).unwrap();
        assert!(part_sidecar_path(&prepared.old_part).is_file());
        assert!(!part_sidecar_path(&retired_part).exists());

        recover_rewrite_transactions(&prepared.shards_root).unwrap();

        assert!(!prepared.transaction.exists());
        assert!(!prepared.old_part.exists());
        assert!(!part_sidecar_path(&prepared.old_part).exists());
        let index = load_verified_shard_index(&root.path().join("parquet")).unwrap();
        assert_eq!(index.len(), 1);
        assert_eq!(
            index.shard_for_export(&prepared.new_fingerprint),
            Some(new_part.as_path())
        );
    }

    #[test]
    fn corrupt_ready_replacement_never_retires_the_old_part() {
        use std::io::{Seek, SeekFrom};

        let root = TestDirectory::new("corrupt-ready-rewrite");
        let prepared = prepare_changed_revision_rewrite(&root, RewritePhase::Ready);
        let staged_part = prepared
            .transaction
            .join(REWRITE_STAGED_DIRECTORY)
            .join(&prepared.new_part_name);
        let mut permissions = fs::metadata(&staged_part).unwrap().permissions();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            permissions.set_mode(permissions.mode() | 0o200);
        }
        #[cfg(not(unix))]
        permissions.set_readonly(false);
        fs::set_permissions(&staged_part, permissions).unwrap();
        let mut staged = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&staged_part)
            .unwrap();
        staged.seek(SeekFrom::Start(16)).unwrap();
        let mut byte = [0_u8; 1];
        staged.read_exact(&mut byte).unwrap();
        staged.seek(SeekFrom::Start(16)).unwrap();
        staged.write_all(&[byte[0] ^ 0xff]).unwrap();
        staged.sync_all().unwrap();

        let error = recover_rewrite_transactions(&prepared.shards_root).unwrap_err();
        assert!(
            error.contains("checksum") || error.contains("Parquet error"),
            "{error}"
        );
        assert!(prepared.transaction.is_dir());
        assert!(prepared.old_part.is_file());
        assert!(part_sidecar_path(&prepared.old_part).is_file());
        assert!(!prepared.shards_root.join(&prepared.new_part_name).exists());
        assert!(prepared.loose_input.is_file());
    }

    #[test]
    fn chunks_inputs_and_removes_them_only_after_parts_verify() {
        let root = TestDirectory::new("chunks");
        let parquet_root = root.path().join("parquet");
        let inputs = [
            write_repo_export(
                root.path(),
                &parquet_root,
                "acme/alpha",
                "fingerprint-alpha",
                "pub fn alpha() {}\n",
            ),
            write_repo_export(
                root.path(),
                &parquet_root,
                "acme/beta",
                "fingerprint-beta",
                "pub fn beta() {}\n",
            ),
            write_repo_export(
                root.path(),
                &parquet_root,
                "acme/gamma",
                "fingerprint-gamma",
                "pub fn gamma() {}\n",
            ),
        ];
        let stats = shard_parquet_directory(
            &parquet_root,
            ShardOptions {
                target_bytes: 1,
                remove_inputs: true,
            },
        )
        .unwrap();
        assert_eq!(stats.shards_written, 3);
        assert_eq!(stats.rows_written, 3);
        assert_eq!(stats.input_files_removed, 3);
        assert_eq!(part_paths(&parquet_root).len(), 3);
        for input in inputs {
            assert!(!input.exists());
            assert!(!input_sidecar_path(&input).exists());
        }
        let index = load_verified_shard_index(&parquet_root).unwrap();
        assert_eq!(index.len(), 3);

        let rerun = shard_parquet_directory(&parquet_root, ShardOptions::default()).unwrap();
        assert_eq!(rerun.shards_written, 0);
        assert_eq!(rerun.existing_shards, 3);
    }

    #[test]
    fn recovers_a_missing_sidecar_after_atomic_part_publication() {
        let root = TestDirectory::new("recovery");
        let parquet_root = root.path().join("parquet");
        let input = write_repo_export(
            root.path(),
            &parquet_root,
            "acme/alpha",
            "fingerprint-alpha",
            "pub fn alpha() {}\n",
        );
        let fingerprint = input_fingerprint(&input);
        shard_parquet_directory(
            &parquet_root,
            ShardOptions {
                target_bytes: DEFAULT_TARGET_BYTES,
                remove_inputs: false,
            },
        )
        .unwrap();
        let part = part_paths(&parquet_root).pop().unwrap();
        let sidecar = part_sidecar_path(&part);
        fs::remove_file(&sidecar).unwrap();

        let index = load_verified_shard_index(&parquet_root).unwrap();
        assert!(index.shard_for_export(&fingerprint).is_some());
        assert!(sidecar.is_file());
        verify_part_sidecar(
            &part,
            SerializedFileReader::new(File::open(&part).unwrap())
                .unwrap()
                .metadata()
                .file_metadata()
                .key_value_metadata()
                .unwrap()
                .iter()
                .find(|entry| entry.key == EMBEDDED_MANIFEST_KEY)
                .unwrap()
                .value
                .as_deref()
                .unwrap(),
        )
        .unwrap();
    }

    #[test]
    fn corrupted_part_is_not_trusted_for_export_lookup_or_cleanup() {
        let root = TestDirectory::new("corruption");
        let parquet_root = root.path().join("parquet");
        let input = write_repo_export(
            root.path(),
            &parquet_root,
            "acme/alpha",
            "fingerprint-alpha",
            "pub fn alpha() {}\n",
        );
        shard_parquet_directory(
            &parquet_root,
            ShardOptions {
                target_bytes: DEFAULT_TARGET_BYTES,
                remove_inputs: false,
            },
        )
        .unwrap();
        let part = part_paths(&parquet_root).pop().unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&part, fs::Permissions::from_mode(0o600)).unwrap();
        }
        #[cfg(not(unix))]
        {
            let mut permissions = fs::metadata(&part).unwrap().permissions();
            permissions.set_readonly(false);
            fs::set_permissions(&part, permissions).unwrap();
        }
        let mut bytes = fs::read(&part).unwrap();
        let offset = bytes.len() / 2;
        bytes[offset] ^= 0x01;
        fs::write(&part, bytes).unwrap();

        let error = load_verified_shard_index(&parquet_root).unwrap_err();
        assert!(error.contains("checksum"));
        assert!(input.is_file());
    }

    #[test]
    fn invalid_loose_manifest_prevents_publication_and_deletion() {
        let root = TestDirectory::new("input-manifest");
        let parquet_root = root.path().join("parquet");
        let input = write_repo_export(
            root.path(),
            &parquet_root,
            "acme/alpha",
            "fingerprint-alpha",
            "pub fn alpha() {}\n",
        );
        let mut manifest: Value =
            serde_json::from_slice(&fs::read(input_sidecar_path(&input)).unwrap()).unwrap();
        manifest["output_sha1"] = Value::String("0".repeat(40));
        fs::write(
            input_sidecar_path(&input),
            serde_json::to_vec_pretty(&manifest).unwrap(),
        )
        .unwrap();

        let error = shard_parquet_directory(&parquet_root, ShardOptions::default()).unwrap_err();
        assert!(error.contains("does not match its export manifest"));
        assert!(input.is_file());
        assert!(part_paths(&parquet_root).is_empty());
    }

    #[test]
    fn cheaply_detects_only_loose_parquet_files() {
        let root = TestDirectory::new("loose-detection");
        let parquet_root = root.path().join("parquet");
        assert!(!has_loose_parquet_files(&parquet_root).unwrap());
        let input = write_repo_export(
            root.path(),
            &parquet_root,
            "acme/alpha",
            "fingerprint-alpha",
            "pub fn alpha() {}\n",
        );
        assert!(has_loose_parquet_files(&parquet_root).unwrap());
        shard_parquet_directory(&parquet_root, ShardOptions::default()).unwrap();
        assert!(!input.exists());
        assert!(!has_loose_parquet_files(&parquet_root).unwrap());
    }

    #[test]
    fn forged_export_fingerprint_is_rejected_and_input_is_retained() {
        let root = TestDirectory::new("fingerprint-change");
        let parquet_root = root.path().join("parquet");
        let input = write_repo_export(
            root.path(),
            &parquet_root,
            "acme/alpha",
            "fingerprint-v1",
            "pub fn alpha() {}\n",
        );
        let keep_inputs = ShardOptions {
            target_bytes: DEFAULT_TARGET_BYTES,
            remove_inputs: false,
        };
        shard_parquet_directory(&parquet_root, keep_inputs).unwrap();
        let sidecar = input_sidecar_path(&input);
        let mut manifest: Value = serde_json::from_slice(&fs::read(&sidecar).unwrap()).unwrap();
        manifest["fingerprint"] = Value::String("fingerprint-v2".to_string());
        fs::write(&sidecar, serde_json::to_vec_pretty(&manifest).unwrap()).unwrap();

        let error = shard_parquet_directory(&parquet_root, keep_inputs).unwrap_err();
        assert!(error.contains("not bound to its repository row"));
        assert!(input.is_file());
        assert_eq!(part_paths(&parquet_root).len(), 1);
    }

    #[test]
    fn missing_shard_sidecar_is_recovered_only_from_unchanged_inputs() {
        let root = TestDirectory::new("recovery-input-change");
        let parquet_root = root.path().join("parquet");
        let input = write_repo_export(
            root.path(),
            &parquet_root,
            "acme/alpha",
            "fingerprint-alpha",
            "pub fn alpha() {}\n",
        );
        shard_parquet_directory(
            &parquet_root,
            ShardOptions {
                target_bytes: DEFAULT_TARGET_BYTES,
                remove_inputs: false,
            },
        )
        .unwrap();
        let part = part_paths(&parquet_root).pop().unwrap();
        fs::remove_file(part_sidecar_path(&part)).unwrap();

        let replacement = write_repo_export(
            root.path(),
            &parquet_root,
            "acme/replacement",
            "fingerprint-replacement",
            "pub fn replacement() {}\n",
        );
        fs::copy(replacement, &input).unwrap();
        let error = load_verified_shard_index(&parquet_root).unwrap_err();
        assert!(error.contains("original verified input"));
        assert!(!part_sidecar_path(&part).exists());
    }

    #[test]
    fn input_without_gitbox_manifest_is_never_removed() {
        let root = TestDirectory::new("unmanaged-input");
        let parquet_root = root.path().join("parquet");
        let input = write_repo_export(
            root.path(),
            &parquet_root,
            "acme/alpha",
            "fingerprint-alpha",
            "pub fn alpha() {}\n",
        );
        fs::remove_file(input_sidecar_path(&input)).unwrap();

        let error = shard_parquet_directory(&parquet_root, ShardOptions::default()).unwrap_err();
        assert!(error.contains("lacks a verified Gitbox export manifest"));
        assert!(input.is_file());
        assert!(part_paths(&parquet_root).is_empty());
    }

    #[test]
    fn repository_owner_named_shards_does_not_collide_with_shard_output() {
        let root = TestDirectory::new("owner-shards");
        let parquet_root = root.path().join("parquet");
        let input = write_repo_export(
            root.path(),
            &parquet_root,
            "shards/project",
            "owner-shards",
            "pub fn project() {}\n",
        );

        let stats = shard_parquet_directory(&parquet_root, ShardOptions::default()).unwrap();
        assert_eq!(stats.rows_written, 1);
        assert!(!input.exists());
        assert_eq!(part_paths(&parquet_root).len(), 1);
        assert_eq!(
            part_paths(&parquet_root)[0].parent(),
            Some(shard_output_directory(&parquet_root).as_path())
        );
    }

    #[test]
    fn duplicate_fingerprint_with_different_source_artifact_is_retained() {
        let root = TestDirectory::new("duplicate-source-mismatch");
        let parquet_root = root.path().join("parquet");
        let input = write_repo_export(
            root.path(),
            &parquet_root,
            "acme/alpha",
            "duplicate",
            "pub fn alpha() {}\n",
        );
        let keep_inputs = ShardOptions {
            target_bytes: DEFAULT_TARGET_BYTES,
            remove_inputs: false,
        };
        shard_parquet_directory(&parquet_root, keep_inputs).unwrap();
        let old_digest = file_sha1(&input).unwrap();
        rewrite_input_with_different_encoding(&input);
        assert_ne!(file_sha1(&input).unwrap(), old_digest);

        let error = shard_parquet_directory(&parquet_root, ShardOptions::default()).unwrap_err();
        assert!(error.contains("does not exactly match"));
        assert!(input.is_file());
        assert_eq!(part_paths(&parquet_root).len(), 1);
    }

    #[cfg(unix)]
    #[test]
    fn deletion_rejects_a_symlinked_input_ancestor() {
        use std::os::unix::fs::symlink;

        let root = TestDirectory::new("delete-symlink-swap");
        let parquet_root = root.path().join("parquet");
        let input = write_repo_export(
            root.path(),
            &parquet_root,
            "acme/alpha",
            "symlink-swap",
            "pub fn alpha() {}\n",
        );
        let inspected = inspect_input(&parquet_root, &input).unwrap();
        let original_owner = parquet_root.join("acme");
        let saved_owner = parquet_root.join("acme-saved");
        fs::rename(&original_owner, &saved_owner).unwrap();
        let outside_owner = root.path().join("outside-acme");
        fs::create_dir(&outside_owner).unwrap();
        fs::copy(
            saved_owner.join("alpha.parquet"),
            outside_owner.join("alpha.parquet"),
        )
        .unwrap();
        fs::copy(
            input_sidecar_path(&saved_owner.join("alpha.parquet")),
            input_sidecar_path(&outside_owner.join("alpha.parquet")),
        )
        .unwrap();
        symlink(&outside_owner, &original_owner).unwrap();

        let error = remove_verified_input(&parquet_root, &inspected).unwrap_err();
        assert!(error.contains("not a normal directory"));
        assert!(outside_owner.join("alpha.parquet").is_file());
        assert!(saved_owner.join("alpha.parquet").is_file());
    }

    #[test]
    fn packed_index_detects_part_replacement_before_cleanup() {
        let root = TestDirectory::new("index-revalidation");
        let parquet_root = root.path().join("parquet");
        let input = write_repo_export(
            root.path(),
            &parquet_root,
            "acme/alpha",
            "revalidation",
            "pub fn alpha() {}\n",
        );
        let fingerprint = input_fingerprint(&input);
        let commit_id = fingerprint
            .strip_prefix("gitbox-parquet-v1:")
            .unwrap()
            .split_once(':')
            .unwrap()
            .0
            .to_string();
        shard_parquet_directory(
            &parquet_root,
            ShardOptions {
                target_bytes: DEFAULT_TARGET_BYTES,
                remove_inputs: false,
            },
        )
        .unwrap();
        let index = load_verified_shard_index(&parquet_root).unwrap();
        let part = part_paths(&parquet_root).pop().unwrap();
        let replacement = part.with_extension("replacement");
        fs::copy(&part, &replacement).unwrap();
        fs::rename(&replacement, &part).unwrap();

        let error = index.revalidate_export(&fingerprint).unwrap_err();
        assert!(error.contains("changed after its checksum was verified"));
        let error = index
            .revalidate_stable_export(
                "https://gitea.example.test",
                "gitea",
                "test",
                "acme/alpha",
                &export_profile(true, false, false),
                &commit_id,
            )
            .unwrap_err();
        assert!(error.contains("changed after its checksum was verified"));
        assert!(input.is_file());
    }

    #[test]
    fn interrupted_partials_are_removed_under_an_exclusive_shard_lock() {
        let root = TestDirectory::new("stale-partial");
        let parquet_root = root.path().join("parquet");
        fs::create_dir_all(&parquet_root).unwrap();
        let shards_root = shard_output_directory(&parquet_root);
        fs::create_dir_all(&shards_root).unwrap();
        let partial = shards_root.join(".part-00000.parquet.123.456.partial");
        fs::write(&partial, b"interrupted").unwrap();

        shard_parquet_directory(&parquet_root, ShardOptions::default()).unwrap();
        assert!(!partial.exists());
        assert!(shards_root.join(SHARD_LOCK_FILE).is_file());
    }

    #[test]
    fn missing_sidecar_recovery_compares_nested_file_content() {
        let root = TestDirectory::new("recovery-nested-content");
        let parquet_root = root.path().join("parquet");
        let input = write_repo_export(
            root.path(),
            &parquet_root,
            "acme/alpha",
            "nested-original",
            "pub fn original() {}\n",
        );
        let alternate = write_repo_export(
            root.path(),
            &root.path().join("alternate-parquet"),
            "acme/alternate",
            "nested-alternate",
            "pub fn changed() {}\n",
        );
        shard_parquet_directory(
            &parquet_root,
            ShardOptions {
                target_bytes: DEFAULT_TARGET_BYTES,
                remove_inputs: false,
            },
        )
        .unwrap();
        let part = part_paths(&parquet_root).pop().unwrap();
        let embedded = SerializedFileReader::new(File::open(&part).unwrap())
            .unwrap()
            .metadata()
            .file_metadata()
            .key_value_metadata()
            .unwrap()
            .iter()
            .find(|entry| entry.key == EMBEDDED_MANIFEST_KEY)
            .unwrap()
            .value
            .clone()
            .unwrap();
        fs::remove_file(part_sidecar_path(&part)).unwrap();
        let original_batch = read_single_record(&input).unwrap();
        let alternate_batch = read_single_record(&alternate).unwrap();
        let mut columns = original_batch.columns().to_vec();
        let files_index = original_batch.schema().index_of("files").unwrap();
        columns[files_index] = alternate_batch.column(files_index).clone();
        let changed_batch = RecordBatch::try_new(original_batch.schema(), columns).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&part, fs::Permissions::from_mode(0o600)).unwrap();
        }
        #[cfg(not(unix))]
        {
            let mut permissions = fs::metadata(&part).unwrap().permissions();
            permissions.set_readonly(false);
            fs::set_permissions(&part, permissions).unwrap();
        }
        let properties = WriterProperties::builder()
            .set_key_value_metadata(Some(vec![KeyValue::new(
                EMBEDDED_MANIFEST_KEY.to_string(),
                embedded,
            )]))
            .build();
        let mut writer = ArrowWriter::try_new(
            File::create(&part).unwrap(),
            changed_batch.schema(),
            Some(properties),
        )
        .unwrap();
        writer.write(&changed_batch).unwrap();
        writer.finish().unwrap();

        let error = load_verified_shard_index(&parquet_root).unwrap_err();
        assert!(error.contains("complete row data"));
        assert!(input.is_file());
        assert!(!part_sidecar_path(&part).exists());
    }
}
