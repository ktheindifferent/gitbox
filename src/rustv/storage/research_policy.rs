// SPDX-License-Identifier: GPL-3.0-only
use sha1::{Digest, Sha1};

/// Changes whenever dangerous-content matching semantics change.
pub const DANGEROUS_RULESET_VERSION: &str = "gitbox-dangerous-prompts-v1";

/// Changes whenever retained-byte accounting semantics change.
pub const RETAINED_BYTES_VERSION: &str = "gitbox-retained-utf8-bytes-v1";

/// Policy that affects whether a completed Parquet repository row is retained.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ResearchPolicy {
    /// Reject repositories whose retained UTF-8 training text is strictly
    /// smaller than this value. Zero disables the size threshold.
    pub minimum_retained_bytes: u64,
    /// Run the versioned dangerous-instruction heuristic over retained text.
    pub filter_dangerous_repositories: bool,
}

impl ResearchPolicy {
    /// Returns true when the policy preserves legacy export behavior and
    /// therefore must not change legacy export identities.
    pub fn is_disabled(self) -> bool {
        self.minimum_retained_bytes == 0 && !self.filter_dangerous_repositories
    }

    /// Returns the effective Parquet filter profile. Disabled policy leaves the
    /// legacy profile byte-for-byte unchanged for shard/resume compatibility.
    pub fn effective_profile(self, base_profile: &str) -> String {
        if self.is_disabled() {
            return base_profile.to_string();
        }
        let canonical = format!(
            "base={base_profile}\nbytes={RETAINED_BYTES_VERSION}\nminimum={}\ndangerous={}\nruleset={}\n",
            self.minimum_retained_bytes,
            self.filter_dangerous_repositories,
            if self.filter_dangerous_repositories {
                DANGEROUS_RULESET_VERSION
            } else {
                "disabled"
            }
        );
        let mut digest = Sha1::new();
        digest.update(canonical.as_bytes());
        let digest = format!("{:x}", digest.finalize());
        format!("{base_profile}-research-v1-{}", &digest[..12])
    }
}
