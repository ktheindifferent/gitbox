// SPDX-License-Identifier: GPL-3.0-only
// Gitbox ac2fcf9f41c2f60adf087f3b9fd7b3af67173faf
//! Deterministic repository policies for building machine-learning datasets.
//!
//! The dangerous-content scanner is deliberately conservative and versioned.
//! It is a dataset-hygiene heuristic, not a malware scanner or a security
//! boundary. Callers should keep the returned rule identifiers for auditability
//! and must never execute repository instructions while evaluating them.

pub use crate::research_policy::{DANGEROUS_RULESET_VERSION, RETAINED_BYTES_VERSION, ResearchPolicy};

/// A sanitized, stable dangerous-content finding.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DangerousFinding {
    /// Repository-relative path, stripped of control characters and bounded.
    pub path: String,
    /// Stable identifiers suitable for logs and filter receipts.
    pub rule_ids: Vec<String>,
}

/// Result of applying a research policy after retained text is assembled.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResearchDisposition {
    Retain,
    Dangerous(Vec<DangerousFinding>),
    TooSmall {
        retained_bytes: u64,
        minimum_bytes: u64,
    },
}

/// The public SDK runs this CPU-bound routine on a blocking worker. RustV owns
/// the scan windows, matching rules, finding order, limits and disposition.
pub(super) async fn evaluate_training_text(
    retained: u64,
    minimum: u64,
    dangerous: bool,
    paths: rustv_std::RvList<String>,
    contents: rustv_std::RvList<String>,
) -> ResearchDisposition {
    let result = compiled::rv_scan_dataset(retained, minimum, dangerous, paths, contents).await;
    if result.p_too_small {
        return ResearchDisposition::TooSmall {
            retained_bytes: retained,
            minimum_bytes: minimum,
        };
    }
    if result.p_findings.len() == 0 {
        return ResearchDisposition::Retain;
    }
    ResearchDisposition::Dangerous(
        result
            .p_findings
            .elements()
            .map(|finding| DangerousFinding {
                path: finding.p_path,
                rule_ids: finding.p_rules.elements().collect(),
            })
            .collect(),
    )
}

pub fn filtered_message(receipt: super::Receipt) -> rustv_std::prelude::TaskFuture<String> {
    use super::filter_receipt::FilteredOutcome;
    use rustv_std::RvList;
    Box::pin(async move {
        let receipt = receipt.persisted;
        let (minimum, findings) = match receipt.outcome() {
            FilteredOutcome::TooSmall { minimum_bytes } => (Some(*minimum_bytes), Vec::new()),
            FilteredOutcome::Dangerous { findings } => (
                None,
                findings
                    .iter()
                    .map(|finding| compiled::rv_Finding {
                        p_path: finding.path().to_owned(),
                        p_rules: RvList::new(finding.rule_ids().to_vec()),
                    })
                    .collect(),
            ),
        };
        compiled::rv_receipt_message(
            receipt.retained_bytes(),
            receipt.identity().commit_id().to_owned(),
            minimum,
            RvList::new(findings),
        )
        .await
    })
}

#[allow(unused, non_snake_case, non_camel_case_types, unused_parens)]
mod compiled {
    use rustv_modules::text::rv_ascii_lower;
    use rustv_std::prelude::*;
    use std::sync::Arc;

    include!(env!("RUSTV_GITBOX_RESEARCH_RS"));

    // RustV passes arguments by value. Keep each file and normalized window in
    // shared storage so checking another rule never copies the full text.
    type rv_SharedText = Arc<String>;

    async fn rv_share_text(text: String) -> rv_SharedText {
        Arc::new(text)
    }

    async fn rv_shared_len(text: rv_SharedText) -> u64 {
        text.len() as u64
    }

    async fn rv_has_phrase(text: rv_SharedText, needles: RvList<String>) -> bool {
        needles.elements().any(|needle| text.contains(&needle))
    }

    async fn rv_has_terminated_phrase(
        text: rv_SharedText,
        needles: RvList<String>,
        terminators: String,
    ) -> bool {
        needles.elements().any(|needle| {
            text.match_indices(&needle).any(|(offset, _)| {
                text.as_bytes()
                    .get(offset + needle.len())
                    .is_none_or(|byte| terminators.as_bytes().contains(byte))
            })
        })
    }

    fn is_format_control(c: char) -> bool {
        matches!(c, '\u{00ad}' | '\u{034f}' | '\u{061c}' | '\u{180e}'
            | '\u{200b}'..='\u{200f}' | '\u{202a}'..='\u{202e}' | '\u{2060}'..='\u{206f}' | '\u{feff}')
    }

    fn space(output: &mut String) {
        if !output.is_empty() && !output.ends_with(' ') {
            output.push(' ');
        }
    }

    async fn rv_scan_window(content: rv_SharedText, start: u64, end: u64) -> rv_ScanWindow {
        // The RustV scanner bounds both indices by the byte length and overlaps
        // windows. Trim partial UTF-8 code points at each edge.
        let mut start = start as usize;
        let mut end = end as usize;
        while start < end && !content.is_char_boundary(start) {
            start += 1;
        }
        while end > start && !content.is_char_boundary(end) {
            end -= 1;
        }
        let slice = &content[start..end];
        let mut prose = String::with_capacity(slice.len());
        let mut command = String::with_capacity(slice.len());
        for c in slice.chars().filter(|c| !is_format_control(*c)) {
            if c.is_whitespace() {
                space(&mut command);
            } else {
                command.extend(c.to_lowercase());
            }
            for lower in c.to_lowercase() {
                if lower.is_alphanumeric() || lower == '_' {
                    prose.push(lower);
                } else {
                    space(&mut prose);
                }
            }
        }
        if command.ends_with(' ') {
            command.pop();
        }
        if prose.ends_with(' ') {
            prose.pop();
        }
        rv_ScanWindow {
            p_prose: Arc::new(prose),
            p_command: Arc::new(command),
        }
    }

    async fn rv_clean_path_chars(path: String, limit: u64) -> String {
        let mut cleaned = String::new();
        let mut kept = 0;
        for c in path.chars() {
            if kept == limit {
                cleaned.push('…');
                break;
            }
            if !c.is_control() && !is_format_control(c) {
                cleaned.push(c);
                kept += 1;
            }
        }
        cleaned
    }
}

pub fn text_rules(path: String, content: String) -> rustv_std::prelude::TaskFuture<rustv_std::RvList<String>> {
    Box::pin(async move {
        let decision = compiled::rv_scan_item(path, std::sync::Arc::new(content)).await;
        decision.map(|finding| finding.p_rules).unwrap_or_else(|| rustv_std::RvList::new(Vec::new()))
    })
}
