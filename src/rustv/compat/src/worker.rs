// SPDX-License-Identifier: GPL-3.0-only
use serde::de::DeserializeOwned;
use serde_json::Value;
use std::{
    env, fs,
    io::{self, Read, Write},
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::OnceLock,
};

static WORKER: &[u8] = include_bytes!(concat!(env!("OUT_DIR"), "/gitbox-worker"));

fn verify(path: &Path) -> io::Result<()> {
    let metadata = fs::symlink_metadata(path)?;
    if !metadata.is_file() || metadata.len() != WORKER.len() as u64 {
        return Err(io::Error::other("invalid cached Gitbox worker"));
    }
    let mut file = fs::File::open(path)?;
    let mut buf = [0u8; 65536];
    for expected in WORKER.chunks(buf.len()) {
        let block = &mut buf[..expected.len()];
        file.read_exact(block)?;
        if block != expected {
            return Err(io::Error::other(
                "cached Gitbox worker contents differ from the embedded executable",
            ));
        }
    }
    Ok(())
}

fn cache_worker() -> io::Result<PathBuf> {
    #[cfg(unix)]
    // SAFETY: geteuid takes no arguments and always returns the effective uid.
    let uid = unsafe { libc::geteuid() };
    let base = env::var_os("XDG_CACHE_HOME")
        .filter(|p| Path::new(p).is_absolute())
        .map(PathBuf::from)
        .or_else(|| {
            env::var_os("LOCALAPPDATA")
                .filter(|p| Path::new(p).is_absolute())
                .map(PathBuf::from)
        })
        .or_else(|| {
            env::var_os("HOME")
                .filter(|p| Path::new(p).is_absolute())
                .map(|p| Path::new(&p).join(".cache"))
        });
    let dir = match base {
        Some(cache) => cache.join("gitbox").join("rust-consumer"),
        None => {
            #[cfg(unix)]
            {
                env::temp_dir().join(format!("gitbox-rust-consumer-{uid}"))
            }
            #[cfg(not(unix))]
            {
                env::temp_dir().join("gitbox-rust-consumer")
            }
        }
    };
    let mut builder = fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.create(&dir)?;
    let metadata = fs::symlink_metadata(&dir)?;
    if !metadata.is_dir() {
        return Err(io::Error::other("invalid Gitbox worker cache directory"));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if metadata.mode() & 0o077 != 0 || metadata.uid() != uid {
            return Err(io::Error::other(
                "Gitbox worker cache must be owned by this user with private permissions",
            ));
        }
    }
    let filename = format!(
        "gitbox-{}{}",
        env!("GITBOX_WORKER_SHA256"),
        env::consts::EXE_SUFFIX
    );
    let path = dir.join(filename);
    match verify(&path) {
        Ok(()) => return Ok(path),
        Err(error) if error.kind() == io::ErrorKind::NotFound => (),
        Err(error) => return Err(error),
    }
    let mut file = tempfile::NamedTempFile::new_in(dir)?;
    file.write_all(WORKER)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        file.as_file()
            .set_permissions(fs::Permissions::from_mode(0o500))?;
    }
    file.as_file().sync_all()?;
    // Close the write handle before another process can execute the published inode.
    match file.into_temp_path().persist_noclobber(&path) {
        Ok(_) => (),
        Err(e) if e.error.kind() == io::ErrorKind::AlreadyExists => verify(&path)?,
        Err(e) => return Err(e.error),
    }
    Ok(path)
}

fn binary() -> Result<PathBuf, String> {
    static PATH: OnceLock<PathBuf> = OnceLock::new();
    if let Some(path) = PATH.get() {
        return Ok(path.clone());
    }
    let path = cache_worker().map_err(|e| e.to_string())?;
    let _ = PATH.set(path.clone());
    Ok(path)
}
pub(crate) fn call<T: DeserializeOwned>(
    operation: &str,
    paths: &[&Path],
    request: Value,
) -> Result<T, String> {
    let mut child = Command::new(binary()?)
        .arg("--rustv-library")
        .arg(operation)
        .args(paths)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| e.to_string())?;
    let input = child.stdin.take().unwrap();
    let (written, output) = std::thread::scope(|scope| {
        let writer = scope.spawn(move || serde_json::to_writer(input, &request));
        let output = child.wait_with_output();
        (writer.join().unwrap(), output)
    });
    let output = output.map_err(|e| e.to_string())?;
    if !output.status.success() {
        let error = String::from_utf8_lossy(&output.stderr);
        if error.trim().is_empty() {
            return Err(format!("Gitbox worker exited with {}", output.status));
        }
        return Err(error
            .trim()
            .strip_prefix("gitbox: ")
            .unwrap_or(error.trim())
            .to_owned());
    }
    written.map_err(|e| e.to_string())?;
    serde_json::from_slice(&output.stdout)
        .map_err(|e| format!("invalid RustV Gitbox response: {e}"))
}
pub(crate) fn cli() -> Result<u8, String> {
    let status = Command::new(binary()?)
        .args(env::args_os().skip(1))
        .status()
        .map_err(|e| e.to_string())?;
    Ok(status
        .code()
        .and_then(|code| u8::try_from(code).ok())
        .unwrap_or(1))
}
