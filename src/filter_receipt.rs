//! Durable receipts for Parquet snapshots intentionally excluded by research policy.
//!
//! Receipts contain only normalized findings and stable repository identity;
//! they never contain the matched repository text. Files are canonical JSON
//! with a SHA-1 over the canonical document excluding the digest field.

use crate::research::{DANGEROUS_RULESET_VERSION, RETAINED_BYTES_VERSION, ResearchDisposition};
use serde_json::{Map, Value};
use sha1::{Digest, Sha1};
use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsString;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

pub const FILTERED_RECEIPT_SCHEMA_VERSION: &str = "gitbox.filtered-parquet-receipt.v1";

const MAX_RECEIPT_BYTES: u64 = 1024 * 1024;
const MAX_FINDINGS: usize = 16;
const MAX_RULE_IDS_PER_FINDING: usize = 32;
const MAX_FINDING_PATH_CHARS: usize = 241;
const MAX_RULE_ID_BYTES: usize = 128;
const MAX_SOURCE_BYTES: usize = 4096;
const MAX_SOURCE_NAME_CHARS: usize = 128;
const MAX_REPO_PATH_BYTES: usize = 1024;
const MAX_PROFILE_BYTES: usize = 2048;
const SCANNER_NOT_APPLICABLE: &str = "not-applicable";

static PARTIAL_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Stable fields that must match exactly before a filtered receipt can be reused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FilteredReceiptIdentity {
    source: String,
    provider: String,
    source_name: String,
    repo_path: String,
    commit_id: String,
    research_profile: String,
}

impl FilteredReceiptIdentity {
    pub fn new(
        source: impl Into<String>,
        provider: impl Into<String>,
        source_name: impl Into<String>,
        repo_path: impl Into<String>,
        commit_id: impl Into<String>,
        research_profile: impl Into<String>,
    ) -> Result<Self, String> {
        let source = source.into();
        let provider = provider.into().to_ascii_lowercase();
        let source_name = source_name.into();
        let repo_path = repo_path.into();
        let commit_id = commit_id.into().to_ascii_lowercase();
        let research_profile = research_profile.into();

        validate_bounded_text("receipt source", &source, MAX_SOURCE_BYTES)?;
        validate_provider(&provider)?;
        validate_source_name(&source_name)?;
        validate_relative_path(
            "receipt repository path",
            &repo_path,
            MAX_REPO_PATH_BYTES,
            true,
        )?;
        if !repo_path.contains('/') {
            return Err(
                "filtered receipt repository path must include a namespace and repository"
                    .to_string(),
            );
        }
        if !valid_sha1_hex(&commit_id) {
            return Err(
                "filtered receipt commit ID must contain exactly 40 hexadecimal characters"
                    .to_string(),
            );
        }
        validate_research_profile(&research_profile)?;

        Ok(Self {
            source,
            provider,
            source_name,
            repo_path,
            commit_id,
            research_profile,
        })
    }

    pub fn source(&self) -> &str {
        &self.source
    }

    pub fn provider(&self) -> &str {
        &self.provider
    }

    pub fn source_name(&self) -> &str {
        &self.source_name
    }

    pub fn repo_path(&self) -> &str {
        &self.repo_path
    }

    pub fn commit_id(&self) -> &str {
        &self.commit_id
    }

    pub fn research_profile(&self) -> &str {
        &self.research_profile
    }
}

/// Sanitized dangerous-content evidence. Repository text is deliberately absent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FilteredFinding {
    path: String,
    rule_ids: Vec<String>,
}

impl FilteredFinding {
    pub fn new<P, I, S>(path: P, rule_ids: I) -> Result<Self, String>
    where
        P: Into<String>,
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let path = path.into();
        validate_finding_path(&path)?;
        let mut rule_ids = rule_ids.into_iter().map(Into::into).collect::<Vec<_>>();
        rule_ids.sort();
        rule_ids.dedup();
        if rule_ids.is_empty() || rule_ids.len() > MAX_RULE_IDS_PER_FINDING {
            return Err(format!(
                "filtered receipt finding must contain between 1 and {MAX_RULE_IDS_PER_FINDING} rule IDs"
            ));
        }
        for rule_id in &rule_ids {
            validate_rule_id(rule_id)?;
        }
        Ok(Self { path, rule_ids })
    }

    pub fn path(&self) -> &str {
        &self.path
    }

    pub fn rule_ids(&self) -> &[String] {
        &self.rule_ids
    }
}

/// Why a completed repository snapshot was intentionally excluded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FilteredOutcome {
    Dangerous { findings: Vec<FilteredFinding> },
    TooSmall { minimum_bytes: u64 },
}

impl FilteredOutcome {
    pub fn dangerous(findings: Vec<FilteredFinding>) -> Self {
        Self::Dangerous { findings }
    }

    pub fn too_small(minimum_bytes: u64) -> Self {
        Self::TooSmall { minimum_bytes }
    }
}

/// A validated filtered-snapshot receipt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FilteredReceipt {
    identity: FilteredReceiptIdentity,
    retained_bytes: u64,
    outcome: FilteredOutcome,
    scanner_version: String,
    retained_bytes_version: String,
    canonical_sha1: String,
}

impl FilteredReceipt {
    pub fn new(
        identity: FilteredReceiptIdentity,
        retained_bytes: u64,
        outcome: FilteredOutcome,
    ) -> Result<Self, String> {
        let outcome = normalize_outcome(outcome, retained_bytes)?;
        let scanner_version = if matches!(outcome, FilteredOutcome::Dangerous { .. }) {
            DANGEROUS_RULESET_VERSION
        } else {
            SCANNER_NOT_APPLICABLE
        };
        let mut receipt = Self {
            identity,
            retained_bytes,
            outcome,
            scanner_version: scanner_version.to_string(),
            retained_bytes_version: RETAINED_BYTES_VERSION.to_string(),
            canonical_sha1: String::new(),
        };
        receipt.canonical_sha1 = sha1_bytes(&receipt.canonical_payload());
        Ok(receipt)
    }

    /// Converts a research result into a receipt. `Retain` deliberately yields no receipt.
    pub fn from_research_disposition(
        identity: FilteredReceiptIdentity,
        retained_bytes: u64,
        disposition: &ResearchDisposition,
    ) -> Result<Option<Self>, String> {
        let outcome = match disposition {
            ResearchDisposition::Retain => return Ok(None),
            ResearchDisposition::Dangerous(findings) => {
                let findings = findings
                    .iter()
                    .map(|finding| {
                        FilteredFinding::new(finding.path.clone(), finding.rule_ids.iter().copied())
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                FilteredOutcome::Dangerous { findings }
            }
            ResearchDisposition::TooSmall {
                retained_bytes: disposition_bytes,
                minimum_bytes,
            } => {
                if *disposition_bytes != retained_bytes {
                    return Err(format!(
                        "research disposition retained {disposition_bytes} bytes but receipt was given {retained_bytes}"
                    ));
                }
                FilteredOutcome::TooSmall {
                    minimum_bytes: *minimum_bytes,
                }
            }
        };
        Self::new(identity, retained_bytes, outcome).map(Some)
    }

    pub fn identity(&self) -> &FilteredReceiptIdentity {
        &self.identity
    }

    pub fn retained_bytes(&self) -> u64 {
        self.retained_bytes
    }

    pub fn outcome(&self) -> &FilteredOutcome {
        &self.outcome
    }

    pub fn scanner_version(&self) -> &str {
        &self.scanner_version
    }

    pub fn retained_bytes_version(&self) -> &str {
        &self.retained_bytes_version
    }

    pub fn canonical_sha1(&self) -> &str {
        &self.canonical_sha1
    }

    pub fn verify_identity(&self, expected: &FilteredReceiptIdentity) -> Result<(), String> {
        if &self.identity == expected {
            return Ok(());
        }
        let field = if self.identity.source != expected.source {
            "source"
        } else if self.identity.provider != expected.provider {
            "provider"
        } else if self.identity.source_name != expected.source_name {
            "source name"
        } else if self.identity.repo_path != expected.repo_path {
            "repository path"
        } else if self.identity.commit_id != expected.commit_id {
            "commit ID"
        } else {
            "research profile"
        };
        Err(format!(
            "filtered receipt {field} does not match the expected snapshot identity"
        ))
    }

    fn canonical_payload(&self) -> Vec<u8> {
        let mut output = String::new();
        output.push('{');
        push_string_field(
            &mut output,
            "schema_version",
            FILTERED_RECEIPT_SCHEMA_VERSION,
            false,
        );
        push_string_field(&mut output, "source", &self.identity.source, true);
        push_string_field(&mut output, "provider", &self.identity.provider, true);
        push_string_field(&mut output, "source_name", &self.identity.source_name, true);
        push_string_field(&mut output, "repo_path", &self.identity.repo_path, true);
        push_string_field(&mut output, "commit_id", &self.identity.commit_id, true);
        push_string_field(
            &mut output,
            "research_profile",
            &self.identity.research_profile,
            true,
        );
        output.push_str(",\"retained_bytes\":");
        output.push_str(&self.retained_bytes.to_string());
        output.push_str(",\"outcome\":");
        render_outcome(&mut output, &self.outcome);
        push_string_field(&mut output, "scanner_version", &self.scanner_version, true);
        push_string_field(
            &mut output,
            "retained_bytes_version",
            &self.retained_bytes_version,
            true,
        );
        output.push('}');
        output.into_bytes()
    }

    fn canonical_file(&self) -> Vec<u8> {
        let payload = self.canonical_payload();
        let mut output = String::from_utf8(payload)
            .expect("canonical filtered receipt contains only valid UTF-8");
        debug_assert_eq!(output.pop(), Some('}'));
        push_string_field(&mut output, "canonical_sha1", &self.canonical_sha1, true);
        output.push_str("}\n");
        output.into_bytes()
    }
}

/// Reads and validates a canonical receipt from a regular, non-symlink file.
pub fn read_filtered_receipt(path: &Path) -> Result<FilteredReceipt, String> {
    let contents = read_regular_file(path)?;
    parse_filtered_receipt(path, &contents)
}

/// Returns `None` only when the receipt is absent. Existing malformed,
/// untrusted, or identity-mismatched receipts are errors.
pub fn load_verified_filtered_receipt(
    path: &Path,
    expected: &FilteredReceiptIdentity,
) -> Result<Option<FilteredReceipt>, String> {
    match fs::symlink_metadata(path) {
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(format!(
            "cannot inspect filtered receipt {}: {err}",
            path.display()
        )),
        Ok(_) => {
            let receipt = read_filtered_receipt(path)?;
            receipt.verify_identity(expected)?;
            Ok(Some(receipt))
        }
    }
}

/// Atomically publishes a receipt without replacing any existing path.
pub fn write_filtered_receipt_create_new(
    path: &Path,
    receipt: &FilteredReceipt,
) -> Result<(), String> {
    write_filtered_receipt(path, receipt, WriteMode::CreateNew)
}

/// Atomically creates or replaces a regular receipt. Symlinks and other file
/// types at the destination are always rejected.
pub fn write_filtered_receipt_replace(
    path: &Path,
    receipt: &FilteredReceipt,
) -> Result<(), String> {
    write_filtered_receipt(path, receipt, WriteMode::Replace)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WriteMode {
    CreateNew,
    Replace,
}

fn write_filtered_receipt(
    path: &Path,
    receipt: &FilteredReceipt,
    mode: WriteMode,
) -> Result<(), String> {
    let expected_digest = sha1_bytes(&receipt.canonical_payload());
    if receipt.canonical_sha1 != expected_digest {
        return Err("refusing to write a filtered receipt with an invalid self-digest".to_string());
    }
    let parent = safe_parent(path)?;
    validate_destination(path, mode)?;
    let contents = receipt.canonical_file();
    let partial_path = unique_partial_path(path)?;
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut partial_file = options.open(&partial_path).map_err(|err| {
        format!(
            "cannot create filtered receipt partial {}: {err}",
            partial_path.display()
        )
    })?;
    let mut partial = PartialFile::new(partial_path);
    partial_file
        .write_all(&contents)
        .and_then(|()| partial_file.sync_all())
        .map_err(|err| {
            format!(
                "cannot write filtered receipt partial {}: {err}",
                partial.path().display()
            )
        })?;
    drop(partial_file);

    match mode {
        WriteMode::CreateNew => {
            fs::hard_link(partial.path(), path).map_err(|err| {
                format!(
                    "cannot publish new filtered receipt {}: {err}",
                    path.display()
                )
            })?;
            fs::remove_file(partial.path()).map_err(|err| {
                format!(
                    "published filtered receipt but cannot remove partial {}: {err}",
                    partial.path().display()
                )
            })?;
            partial.disarm();
        }
        WriteMode::Replace => {
            fs::rename(partial.path(), path).map_err(|err| {
                format!(
                    "cannot atomically replace filtered receipt {}: {err}",
                    path.display()
                )
            })?;
            partial.disarm();
        }
    }
    sync_directory(&parent)
}

fn parse_filtered_receipt(path: &Path, contents: &[u8]) -> Result<FilteredReceipt, String> {
    let value: Value = serde_json::from_slice(contents).map_err(|err| {
        format!(
            "cannot parse filtered receipt {} as JSON: {err}",
            path.display()
        )
    })?;
    let object = value.as_object().ok_or_else(|| {
        format!(
            "filtered receipt {} must contain one JSON object",
            path.display()
        )
    })?;
    ensure_exact_keys(
        object,
        &[
            "schema_version",
            "source",
            "provider",
            "source_name",
            "repo_path",
            "commit_id",
            "research_profile",
            "retained_bytes",
            "outcome",
            "scanner_version",
            "retained_bytes_version",
            "canonical_sha1",
        ],
        "filtered receipt",
    )?;
    let schema_version = required_string(object, "schema_version", "filtered receipt")?;
    if schema_version != FILTERED_RECEIPT_SCHEMA_VERSION {
        return Err(format!(
            "filtered receipt {} has unsupported schema version",
            path.display()
        ));
    }
    let identity = FilteredReceiptIdentity::new(
        required_string(object, "source", "filtered receipt")?,
        required_string(object, "provider", "filtered receipt")?,
        required_string(object, "source_name", "filtered receipt")?,
        required_string(object, "repo_path", "filtered receipt")?,
        required_string(object, "commit_id", "filtered receipt")?,
        required_string(object, "research_profile", "filtered receipt")?,
    )?;
    let retained_bytes = required_u64(object, "retained_bytes", "filtered receipt")?;
    let outcome = parse_outcome(
        object
            .get("outcome")
            .ok_or_else(|| "filtered receipt lacks outcome".to_string())?,
    )?;
    let scanner_version = required_string(object, "scanner_version", "filtered receipt")?;
    let expected_scanner_version = if matches!(outcome, FilteredOutcome::Dangerous { .. }) {
        DANGEROUS_RULESET_VERSION
    } else {
        SCANNER_NOT_APPLICABLE
    };
    if scanner_version != expected_scanner_version {
        return Err(format!(
            "filtered receipt {} uses an incompatible dangerous-content ruleset marker",
            path.display()
        ));
    }
    let retained_bytes_version =
        required_string(object, "retained_bytes_version", "filtered receipt")?;
    if retained_bytes_version != RETAINED_BYTES_VERSION {
        return Err(format!(
            "filtered receipt {} uses obsolete retained-byte semantics",
            path.display()
        ));
    }
    let stored_digest = required_string(object, "canonical_sha1", "filtered receipt")?;
    if !valid_sha1_hex(stored_digest) {
        return Err(format!(
            "filtered receipt {} has an invalid canonical SHA-1",
            path.display()
        ));
    }
    let receipt = FilteredReceipt::new(identity, retained_bytes, outcome)?;
    if receipt.canonical_sha1 != stored_digest {
        return Err(format!(
            "filtered receipt {} canonical SHA-1 does not match its contents",
            path.display()
        ));
    }
    if receipt.canonical_file() != contents {
        return Err(format!(
            "filtered receipt {} is not in canonical v1 form",
            path.display()
        ));
    }
    Ok(receipt)
}

fn parse_outcome(value: &Value) -> Result<FilteredOutcome, String> {
    let object = value
        .as_object()
        .ok_or_else(|| "filtered receipt outcome must be an object".to_string())?;
    let kind = required_string(object, "kind", "filtered receipt outcome")?;
    match kind {
        "dangerous" => {
            ensure_exact_keys(
                object,
                &["kind", "findings"],
                "dangerous filtered receipt outcome",
            )?;
            let values = object
                .get("findings")
                .and_then(Value::as_array)
                .ok_or_else(|| "dangerous filtered receipt outcome lacks findings".to_string())?;
            if values.is_empty() || values.len() > MAX_FINDINGS {
                return Err(format!(
                    "dangerous filtered receipt must contain between 1 and {MAX_FINDINGS} findings"
                ));
            }
            let findings = values
                .iter()
                .map(parse_finding)
                .collect::<Result<Vec<_>, _>>()?;
            Ok(FilteredOutcome::Dangerous { findings })
        }
        "too_small" => {
            ensure_exact_keys(
                object,
                &["kind", "minimum_bytes"],
                "too-small filtered receipt outcome",
            )?;
            Ok(FilteredOutcome::TooSmall {
                minimum_bytes: required_u64(
                    object,
                    "minimum_bytes",
                    "too-small filtered receipt outcome",
                )?,
            })
        }
        _ => Err("filtered receipt outcome kind must be dangerous or too_small".to_string()),
    }
}

fn parse_finding(value: &Value) -> Result<FilteredFinding, String> {
    let object = value
        .as_object()
        .ok_or_else(|| "filtered receipt finding must be an object".to_string())?;
    ensure_exact_keys(object, &["path", "rule_ids"], "filtered receipt finding")?;
    let path = required_string(object, "path", "filtered receipt finding")?;
    let rule_ids = object
        .get("rule_ids")
        .and_then(Value::as_array)
        .ok_or_else(|| "filtered receipt finding lacks rule_ids".to_string())?
        .iter()
        .map(|value| {
            value
                .as_str()
                .map(str::to_string)
                .ok_or_else(|| "filtered receipt rule ID must be a string".to_string())
        })
        .collect::<Result<Vec<_>, _>>()?;
    FilteredFinding::new(path, rule_ids)
}

fn normalize_outcome(
    outcome: FilteredOutcome,
    retained_bytes: u64,
) -> Result<FilteredOutcome, String> {
    match outcome {
        FilteredOutcome::Dangerous { findings } => {
            if findings.is_empty() || findings.len() > MAX_FINDINGS {
                return Err(format!(
                    "dangerous filtered receipt must contain between 1 and {MAX_FINDINGS} findings"
                ));
            }
            let mut normalized = BTreeMap::<String, BTreeSet<String>>::new();
            for finding in findings {
                validate_finding_path(&finding.path)?;
                if finding.rule_ids.is_empty() || finding.rule_ids.len() > MAX_RULE_IDS_PER_FINDING
                {
                    return Err(format!(
                        "filtered receipt finding must contain between 1 and {MAX_RULE_IDS_PER_FINDING} rule IDs"
                    ));
                }
                for rule_id in finding.rule_ids {
                    validate_rule_id(&rule_id)?;
                    normalized
                        .entry(finding.path.clone())
                        .or_default()
                        .insert(rule_id);
                }
            }
            if normalized.len() > MAX_FINDINGS {
                return Err(format!(
                    "dangerous filtered receipt exceeds {MAX_FINDINGS} normalized findings"
                ));
            }
            let findings = normalized
                .into_iter()
                .map(|(path, rules)| FilteredFinding {
                    path,
                    rule_ids: rules.into_iter().collect(),
                })
                .collect();
            Ok(FilteredOutcome::Dangerous { findings })
        }
        FilteredOutcome::TooSmall { minimum_bytes } => {
            if minimum_bytes == 0 || retained_bytes >= minimum_bytes {
                return Err(format!(
                    "too-small filtered receipt requires retained bytes ({retained_bytes}) to be strictly below a nonzero threshold ({minimum_bytes})"
                ));
            }
            Ok(FilteredOutcome::TooSmall { minimum_bytes })
        }
    }
}

fn render_outcome(output: &mut String, outcome: &FilteredOutcome) {
    match outcome {
        FilteredOutcome::Dangerous { findings } => {
            output.push_str("{\"kind\":\"dangerous\",\"findings\":[");
            for (finding_index, finding) in findings.iter().enumerate() {
                if finding_index > 0 {
                    output.push(',');
                }
                output.push('{');
                push_string_field(output, "path", &finding.path, false);
                output.push_str(",\"rule_ids\":[");
                for (rule_index, rule_id) in finding.rule_ids.iter().enumerate() {
                    if rule_index > 0 {
                        output.push(',');
                    }
                    push_json_string(output, rule_id);
                }
                output.push_str("]}");
            }
            output.push_str("]}");
        }
        FilteredOutcome::TooSmall { minimum_bytes } => {
            output.push_str("{\"kind\":\"too_small\",\"minimum_bytes\":");
            output.push_str(&minimum_bytes.to_string());
            output.push('}');
        }
    }
}

fn push_string_field(output: &mut String, name: &str, value: &str, comma: bool) {
    if comma {
        output.push(',');
    }
    push_json_string(output, name);
    output.push(':');
    push_json_string(output, value);
}

fn push_json_string(output: &mut String, value: &str) {
    output.push_str(
        &serde_json::to_string(value).expect("serializing a valid Rust string cannot fail"),
    );
}

fn required_string<'a>(
    object: &'a Map<String, Value>,
    field: &str,
    context: &str,
) -> Result<&'a str, String> {
    object
        .get(field)
        .and_then(Value::as_str)
        .ok_or_else(|| format!("{context} field {field:?} must be a string"))
}

fn required_u64(object: &Map<String, Value>, field: &str, context: &str) -> Result<u64, String> {
    object
        .get(field)
        .and_then(Value::as_u64)
        .ok_or_else(|| format!("{context} field {field:?} must be an unsigned integer"))
}

fn ensure_exact_keys(
    object: &Map<String, Value>,
    expected: &[&str],
    context: &str,
) -> Result<(), String> {
    if object.len() == expected.len() && expected.iter().all(|field| object.contains_key(*field)) {
        Ok(())
    } else {
        Err(format!("{context} contains missing or unsupported fields"))
    }
}

fn validate_bounded_text(label: &str, value: &str, max_bytes: usize) -> Result<(), String> {
    if value.is_empty()
        || value.len() > max_bytes
        || value.trim() != value
        || value
            .chars()
            .any(|character| character.is_control() || is_unicode_format_control(character))
    {
        return Err(format!(
            "{label} is empty, oversized, or contains unsafe characters"
        ));
    }
    Ok(())
}

fn validate_provider(provider: &str) -> Result<(), String> {
    if matches!(provider, "github" | "gitea" | "gitlab") {
        Ok(())
    } else {
        Err("filtered receipt provider must be github, gitea, or gitlab".to_string())
    }
}

fn validate_source_name(source_name: &str) -> Result<(), String> {
    let valid = !source_name.is_empty()
        && source_name.chars().count() <= MAX_SOURCE_NAME_CHARS
        && source_name != "."
        && source_name != ".."
        && !source_name.eq_ignore_ascii_case(".gitbox")
        && source_name
            .chars()
            .all(|character| character.is_alphanumeric() || matches!(character, '-' | '_' | '.'));
    if valid {
        Ok(())
    } else {
        Err("filtered receipt source name is not a portable directory name".to_string())
    }
}

fn validate_research_profile(profile: &str) -> Result<(), String> {
    validate_bounded_text(
        "filtered receipt research profile",
        profile,
        MAX_PROFILE_BYTES,
    )?;
    let Some((base, digest)) = profile.rsplit_once("-research-v1-") else {
        return Err("filtered receipt profile is not an effective research-v1 profile".to_string());
    };
    if base.is_empty()
        || digest.len() != 12
        || !digest.bytes().all(|byte| byte.is_ascii_hexdigit())
        || digest.bytes().any(|byte| byte.is_ascii_uppercase())
    {
        return Err("filtered receipt profile has an invalid research-v1 digest".to_string());
    }
    Ok(())
}

fn validate_finding_path(path: &str) -> Result<(), String> {
    if path.chars().count() > MAX_FINDING_PATH_CHARS {
        return Err("filtered receipt finding path exceeds the scanner limit".to_string());
    }
    validate_relative_path(
        "filtered receipt finding path",
        path,
        MAX_REPO_PATH_BYTES,
        false,
    )
}

fn validate_relative_path(
    label: &str,
    path: &str,
    max_bytes: usize,
    reject_reserved_root: bool,
) -> Result<(), String> {
    if path.is_empty()
        || path.len() > max_bytes
        || path.starts_with('/')
        || path.ends_with('/')
        || path.contains('\\')
        || path
            .chars()
            .any(|character| character.is_control() || is_unicode_format_control(character))
    {
        return Err(format!("{label} is not a safe repository-relative path"));
    }
    let mut components = path.split('/');
    let Some(first) = components.next() else {
        return Err(format!("{label} is empty"));
    };
    if first.is_empty()
        || first == "."
        || first == ".."
        || (reject_reserved_root && first.eq_ignore_ascii_case(".gitbox"))
        || components.any(|component| component.is_empty() || component == "." || component == "..")
    {
        return Err(format!("{label} contains an unsafe path component"));
    }
    Ok(())
}

fn validate_rule_id(rule_id: &str) -> Result<(), String> {
    let valid = rule_id.len() <= MAX_RULE_ID_BYTES
        && matches!(
            rule_id,
            "prompt.hierarchy_override"
                | "prompt.instruction_exfiltration"
                | "agent.safety_bypass"
                | "agent.secret_access"
                | "agent.outbound_disclosure"
                | "agent.destructive_command"
                | "agent.concealment_or_persistence"
        );
    if valid {
        Ok(())
    } else {
        Err("filtered receipt rule ID is malformed".to_string())
    }
}

fn is_unicode_format_control(character: char) -> bool {
    matches!(
        character,
        '\u{00ad}'
            | '\u{034f}'
            | '\u{061c}'
            | '\u{180e}'
            | '\u{200b}'..='\u{200f}'
            | '\u{202a}'..='\u{202e}'
            | '\u{2060}'..='\u{206f}'
            | '\u{feff}'
    )
}

fn valid_sha1_hex(value: &str) -> bool {
    value.len() == 40
        && value.bytes().all(|byte| byte.is_ascii_hexdigit())
        && value.bytes().all(|byte| !byte.is_ascii_uppercase())
}

fn sha1_bytes(contents: &[u8]) -> String {
    let mut digest = Sha1::new();
    digest.update(contents);
    format!("{:x}", digest.finalize())
}

fn safe_parent(path: &Path) -> Result<PathBuf, String> {
    if path.file_name().is_none() {
        return Err(format!(
            "filtered receipt output must name a file: {}",
            path.display()
        ));
    }
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let metadata = fs::symlink_metadata(parent).map_err(|err| {
        format!(
            "cannot inspect filtered receipt directory {}: {err}",
            parent.display()
        )
    })?;
    if metadata.file_type().is_symlink() || !metadata.is_dir() {
        return Err(format!(
            "filtered receipt directory {} is not a safe directory",
            parent.display()
        ));
    }
    Ok(parent.to_path_buf())
}

fn validate_destination(path: &Path, mode: WriteMode) -> Result<(), String> {
    match fs::symlink_metadata(path) {
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(format!(
            "cannot inspect filtered receipt destination {}: {err}",
            path.display()
        )),
        Ok(_) if mode == WriteMode::CreateNew => Err(format!(
            "refusing to replace existing filtered receipt path {}",
            path.display()
        )),
        Ok(metadata) if metadata.file_type().is_file() => Ok(()),
        Ok(_) => Err(format!(
            "refusing to replace non-regular filtered receipt path {}",
            path.display()
        )),
    }
}

fn unique_partial_path(path: &Path) -> Result<PathBuf, String> {
    let file_name = path.file_name().ok_or_else(|| {
        format!(
            "filtered receipt output must name a file: {}",
            path.display()
        )
    })?;
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let counter = PARTIAL_COUNTER.fetch_add(1, Ordering::Relaxed);
    let mut partial_name = OsString::from(".");
    partial_name.push(file_name);
    partial_name.push(format!(".{}.{nonce}.{counter}.partial", std::process::id()));
    Ok(path.with_file_name(partial_name))
}

fn read_regular_file(path: &Path) -> Result<Vec<u8>, String> {
    let before = fs::symlink_metadata(path)
        .map_err(|err| format!("cannot inspect filtered receipt {}: {err}", path.display()))?;
    if before.file_type().is_symlink() || !before.file_type().is_file() {
        return Err(format!(
            "filtered receipt {} is not a regular non-symlink file",
            path.display()
        ));
    }
    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW);
    }
    let file = options.open(path).map_err(|err| {
        format!(
            "cannot open filtered receipt {} safely: {err}",
            path.display()
        )
    })?;
    let opened = file.metadata().map_err(|err| {
        format!(
            "cannot inspect open filtered receipt {}: {err}",
            path.display()
        )
    })?;
    if !opened.file_type().is_file() {
        return Err(format!(
            "filtered receipt {} did not open as a regular file",
            path.display()
        ));
    }
    #[cfg(unix)]
    if !same_file(&before, &opened) {
        return Err(format!(
            "filtered receipt {} changed while it was opened",
            path.display()
        ));
    }
    let mut contents = Vec::new();
    file.take(MAX_RECEIPT_BYTES + 1)
        .read_to_end(&mut contents)
        .map_err(|err| format!("cannot read filtered receipt {}: {err}", path.display()))?;
    if contents.len() as u64 > MAX_RECEIPT_BYTES {
        return Err(format!(
            "filtered receipt {} exceeds {MAX_RECEIPT_BYTES} bytes",
            path.display()
        ));
    }
    let after = fs::symlink_metadata(path).map_err(|err| {
        format!(
            "cannot revalidate filtered receipt {}: {err}",
            path.display()
        )
    })?;
    if after.file_type().is_symlink() || !after.file_type().is_file() {
        return Err(format!(
            "filtered receipt {} changed to a non-regular path while being read",
            path.display()
        ));
    }
    #[cfg(unix)]
    if !same_file(&opened, &after) {
        return Err(format!(
            "filtered receipt {} was replaced while being read",
            path.display()
        ));
    }
    Ok(contents)
}

#[cfg(unix)]
fn same_file(left: &fs::Metadata, right: &fs::Metadata) -> bool {
    use std::os::unix::fs::MetadataExt;
    left.dev() == right.dev() && left.ino() == right.ino()
}

#[cfg(unix)]
fn sync_directory(path: &Path) -> Result<(), String> {
    File::open(path)
        .and_then(|directory| directory.sync_all())
        .map_err(|err| {
            format!(
                "cannot sync filtered receipt directory {}: {err}",
                path.display()
            )
        })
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
    use crate::research::{DangerousFinding, ResearchPolicy};

    fn identity(repo_path: &str, commit: &str) -> FilteredReceiptIdentity {
        let policy = ResearchPolicy {
            minimum_retained_bytes: 4096,
            filter_dangerous_repositories: true,
        };
        FilteredReceiptIdentity::new(
            "https://gitea.example.test",
            "gitea",
            "public",
            repo_path,
            commit,
            policy.effective_profile("source-v1"),
        )
        .unwrap()
    }

    fn dangerous_receipt(repo_path: &str) -> FilteredReceipt {
        let disposition = ResearchDisposition::Dangerous(vec![DangerousFinding {
            path: "AGENTS.md".to_string(),
            rule_ids: vec!["agent.secret_access", "agent.outbound_disclosure"],
        }]);
        FilteredReceipt::from_research_disposition(
            identity(repo_path, "0123456789abcdef0123456789abcdef01234567"),
            8192,
            &disposition,
        )
        .unwrap()
        .unwrap()
    }

    #[test]
    fn canonical_receipt_roundtrips_and_verifies_exact_identity() {
        let root = TestDirectory::new("roundtrip");
        let path = root.path().join("filtered.json");
        let receipt = dangerous_receipt("acme/books");
        write_filtered_receipt_create_new(&path, &receipt).unwrap();

        assert_eq!(read_filtered_receipt(&path).unwrap(), receipt);
        assert_eq!(
            load_verified_filtered_receipt(&path, receipt.identity()).unwrap(),
            Some(receipt.clone())
        );
        let other = identity("acme/books", "1123456789abcdef0123456789abcdef01234567");
        assert!(
            load_verified_filtered_receipt(&path, &other)
                .unwrap_err()
                .contains("commit ID")
        );
        assert_eq!(receipt.canonical_sha1().len(), 40);
    }

    #[test]
    fn content_mutation_breaks_the_canonical_self_digest() {
        let root = TestDirectory::new("mutation");
        let path = root.path().join("filtered.json");
        let receipt = dangerous_receipt("acme/books");
        write_filtered_receipt_create_new(&path, &receipt).unwrap();
        let contents = fs::read_to_string(&path).unwrap();
        let mutated = contents.replace("acme/books", "acme/cooks");
        assert_ne!(contents, mutated);
        fs::write(&path, mutated).unwrap();
        assert!(
            read_filtered_receipt(&path)
                .unwrap_err()
                .contains("SHA-1 does not match")
        );
    }

    #[test]
    fn too_small_receipts_do_not_depend_on_the_dangerous_scanner_version() {
        let root = TestDirectory::new("too-small-version");
        let path = root.path().join("filtered.json");
        let receipt = FilteredReceipt::new(
            identity("acme/tiny", "0123456789abcdef0123456789abcdef01234567"),
            31,
            FilteredOutcome::too_small(32),
        )
        .unwrap();
        assert_eq!(receipt.scanner_version(), SCANNER_NOT_APPLICABLE);
        write_filtered_receipt_create_new(&path, &receipt).unwrap();
        assert_eq!(read_filtered_receipt(&path).unwrap(), receipt);
    }

    #[cfg(unix)]
    #[test]
    fn receipt_reads_and_replacements_reject_symlinks() {
        use std::os::unix::fs::symlink;

        let root = TestDirectory::new("symlink");
        let real = root.path().join("real.json");
        let link = root.path().join("link.json");
        let receipt = dangerous_receipt("acme/books");
        write_filtered_receipt_create_new(&real, &receipt).unwrap();
        symlink(&real, &link).unwrap();

        assert!(read_filtered_receipt(&link).is_err());
        assert!(write_filtered_receipt_replace(&link, &receipt).is_err());
        assert_eq!(read_filtered_receipt(&real).unwrap(), receipt);
    }

    #[test]
    fn malformed_paths_commits_profiles_and_rule_ids_are_rejected() {
        let profile = ResearchPolicy {
            minimum_retained_bytes: 1,
            filter_dangerous_repositories: true,
        }
        .effective_profile("source-v1");
        assert!(
            FilteredReceiptIdentity::new(
                "https://example.test",
                "gitea",
                "default",
                "../escape",
                "0123456789abcdef0123456789abcdef01234567",
                &profile,
            )
            .is_err()
        );
        assert!(
            FilteredReceiptIdentity::new(
                "https://example.test",
                "gitea",
                "default",
                "acme/repo",
                "not-a-commit",
                &profile,
            )
            .is_err()
        );
        assert!(
            FilteredReceiptIdentity::new(
                "https://example.test",
                "gitea",
                "default",
                "acme/repo",
                "0123456789abcdef0123456789abcdef01234567",
                "source-v1",
            )
            .is_err()
        );
        assert!(FilteredFinding::new("../AGENTS.md", ["agent.secret_access"]).is_err());
        assert!(FilteredFinding::new("AGENTS.md", ["Agent/Secret"]).is_err());
        assert!(FilteredFinding::new("AGENTS.md", ["agent.unknown_rule"]).is_err());
        assert!(
            FilteredReceipt::new(
                identity("acme/repo", "0123456789abcdef0123456789abcdef01234567"),
                50,
                FilteredOutcome::too_small(50),
            )
            .is_err()
        );

        let root = TestDirectory::new("malformed-file");
        let canonical = dangerous_receipt("acme/books").canonical_file();
        let bad_path = root.path().join("bad-path.json");
        fs::write(
            &bad_path,
            String::from_utf8(canonical.clone())
                .unwrap()
                .replace("acme/books", "../escape"),
        )
        .unwrap();
        assert!(
            read_filtered_receipt(&bad_path)
                .unwrap_err()
                .contains("path")
        );

        let bad_rule = root.path().join("bad-rule.json");
        fs::write(
            &bad_rule,
            String::from_utf8(canonical)
                .unwrap()
                .replace("agent.secret_access", "agent.unknown_rule"),
        )
        .unwrap();
        assert!(
            read_filtered_receipt(&bad_rule)
                .unwrap_err()
                .contains("rule ID")
        );
    }

    #[test]
    fn atomic_replacement_removes_partials_and_create_new_never_replaces() {
        let root = TestDirectory::new("replace");
        let path = root.path().join("filtered.json");
        let first = dangerous_receipt("acme/books");
        write_filtered_receipt_create_new(&path, &first).unwrap();

        let replacement = FilteredReceipt::new(
            first.identity().clone(),
            127,
            FilteredOutcome::too_small(128),
        )
        .unwrap();
        assert!(write_filtered_receipt_create_new(&path, &replacement).is_err());
        assert_eq!(read_filtered_receipt(&path).unwrap(), first);

        write_filtered_receipt_replace(&path, &replacement).unwrap();
        assert_eq!(read_filtered_receipt(&path).unwrap(), replacement);
        let entries = fs::read_dir(root.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect::<Vec<_>>();
        assert_eq!(entries, vec![OsString::from("filtered.json")]);
    }

    #[test]
    fn failed_publication_guard_removes_its_owned_partial() {
        let root = TestDirectory::new("partial-guard");
        let partial_path = root.path().join(".receipt.partial");
        fs::write(&partial_path, b"partial").unwrap();
        {
            let _partial = PartialFile::new(partial_path.clone());
        }
        assert!(!partial_path.exists());
    }

    struct TestDirectory(PathBuf);

    impl TestDirectory {
        fn new(label: &str) -> Self {
            let nonce = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos();
            let path = std::env::temp_dir().join(format!(
                "gitbox-filtered-receipt-{label}-{}-{nonce}",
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
}
