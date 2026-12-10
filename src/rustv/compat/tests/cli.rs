// SPDX-License-Identifier: GPL-3.0-only
use std::process::Command;

#[test]
fn rust_binary_adapter_forwards_output_arguments_and_status() {
    let binary = env!("CARGO_BIN_EXE_gitbox");
    let ok = Command::new(binary)
        .env_remove("HOME")
        .env_remove("XDG_CACHE_HOME")
        .env_remove("LOCALAPPDATA")
        .env("GITBOX_DONATE_URL", "https://example.test/project")
        .arg("donate")
        .output()
        .unwrap();
    assert!(ok.status.success());
    assert!(
        String::from_utf8(ok.stdout)
            .unwrap()
            .contains("https://example.test/project")
    );
    let bad = Command::new(binary)
        .args(["mcp", "invalid-command"])
        .output()
        .unwrap();
    assert!(!bad.status.success());
    assert!(!bad.stderr.is_empty());
}
