// SPDX-License-Identifier: GPL-3.0-only
//! Drive the pinned Rust library with Gitbox's snapshot arguments.
use gitbox::archive::write_archive;
use std::{env, path::Path};

fn main() -> Result<(), String> {
    let args: Vec<String> = env::args().skip(1).collect();
    let [source, destination, prefix, flags @ ..] = &args[..] else {
        return Err("expected REPOSITORY OUTPUT PREFIX [--compress]".into());
    };
    if flags.iter().any(|arg| arg != "--compress") {
        return Err("unknown snapshot option".into());
    }
    let stats = write_archive(
        Path::new(source),
        Path::new(destination),
        prefix,
        !flags.is_empty(),
    )?;
    println!(
        "{},{},{},{}",
        stats.commit_id, stats.included_files, stats.excluded_files, stats.bytes
    );
    Ok(())
}
