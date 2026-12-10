// SPDX-License-Identifier: GPL-3.0-only
pub use crate::research_policy::{
    DANGEROUS_RULESET_VERSION, RETAINED_BYTES_VERSION, ResearchPolicy,
};
use serde::{Deserialize, Deserializer};
use serde_json::json;

#[derive(Debug, Clone, Copy)]
pub struct TrainingText<'a> {
    pub path: &'a str,
    pub content: &'a str,
}
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct DangerousFinding {
    pub path: String,
    #[serde(deserialize_with = "rule_ids")]
    pub rule_ids: Vec<&'static str>,
}
// Preserve the upstream 'static identifiers without leaking decoded strings.
fn rule_ids<'de, D: Deserializer<'de>>(de: D) -> Result<Vec<&'static str>, D::Error> {
    const KNOWN: &[&str] = &[
        "agent.concealment_or_persistence",
        "agent.destructive_command",
        "agent.outbound_disclosure",
        "agent.safety_bypass",
        "agent.secret_access",
        "prompt.hierarchy_override",
        "prompt.instruction_exfiltration",
    ];
    Vec::<String>::deserialize(de)?
        .into_iter()
        .map(|id| {
            KNOWN
                .iter()
                .copied()
                .find(|known| *known == id)
                .ok_or_else(|| {
                    serde::de::Error::custom(format!("unknown Gitbox research rule {id:?}"))
                })
        })
        .collect()
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResearchDisposition {
    Retain,
    Dangerous(Vec<DangerousFinding>),
    TooSmall {
        retained_bytes: u64,
        minimum_bytes: u64,
    },
}
pub fn evaluate_training_text<'a, I>(
    policy: ResearchPolicy,
    retained_bytes: u64,
    files: I,
) -> ResearchDisposition
where
    I: IntoIterator<Item = TrainingText<'a>>,
{
    if policy.filter_dangerous_repositories {
        let findings = scan_dangerous_training_text(files);
        if !findings.is_empty() {
            return ResearchDisposition::Dangerous(findings);
        }
    }
    if retained_bytes < policy.minimum_retained_bytes {
        return ResearchDisposition::TooSmall {
            retained_bytes,
            minimum_bytes: policy.minimum_retained_bytes,
        };
    }
    ResearchDisposition::Retain
}

pub fn scan_dangerous_training_text<'a, I>(files: I) -> Vec<DangerousFinding>
where
    I: IntoIterator<Item = TrainingText<'a>>,
{
    #[derive(Deserialize)]
    enum Decision {
        Retain,
        Dangerous { findings: Vec<DangerousFinding> },
    }
    let mut iter = files.into_iter();
    let mut findings = Vec::new();
    while findings.len() < 16 {
        let mut paths = Vec::new();
        let mut contents = Vec::new();
        let mut bytes = 0usize;
        for file in iter.by_ref().take(16 - findings.len()) {
            paths.push(file.path);
            contents.push(file.content);
            bytes = bytes.saturating_add(file.content.len());
            if bytes >= 8 << 20 {
                break;
            }
        }
        if paths.is_empty() {
            break;
        }
        let decision =
            crate::worker::call("scan", &[], json!({"paths": paths, "contents": contents}))
                .expect("run the embedded RustV Gitbox research scanner");
        if let Decision::Dangerous { findings: next } = decision {
            findings.extend(next);
        }
    }
    findings
}
