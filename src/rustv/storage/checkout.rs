// SPDX-License-Identifier: GPL-3.0-only
//! Discover local checkouts without descending through repositories or links.
use rustv_std::{RvList, prelude::TaskFuture, worker};
use std::{
    fs,
    path::{Path, PathBuf},
};

#[derive(Clone)]
pub struct Checkout {
    pub p_name: String,
    root: PathBuf,
    #[cfg(target_os = "linux")]
    identity: [(u64, u64); 2],
}
fn marker(path: &Path) -> Result<Option<fs::Metadata>, String> {
    match fs::symlink_metadata(path.join(".git")) {
        Ok(meta) if meta.is_file() || meta.is_dir() => Ok(Some(meta)),
        Ok(_) => Err(format!("invalid Git marker in {}", path.display())),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e.to_string()),
    }
}
#[cfg(target_os = "linux")]
fn id(meta: &fs::Metadata) -> (u64, u64) {
    use std::os::unix::fs::MetadataExt;
    (meta.dev(), meta.ino())
}
fn scan(root: PathBuf) -> Result<RvList<Checkout>, String> {
    let mut repos = Vec::new();
    match fs::symlink_metadata(&root) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(RvList::new(repos)),
        Ok(meta) if meta.is_dir() => {}
        Ok(_) => return Err("checkout root must be a directory".into()),
        Err(e) => return Err(e.to_string()),
    }
    let mut stack = vec![(PathBuf::new(), 0usize)];
    let mut count = 0usize;
    while let Some((relative, depth)) = stack.pop() {
        for entry in fs::read_dir(root.join(&relative)).map_err(|e| e.to_string())? {
            let entry = entry.map_err(|e| e.to_string())?;
            if !entry.file_type().map_err(|e| e.to_string())?.is_dir() {
                continue;
            }
            let name = entry
                .file_name()
                .into_string()
                .map_err(|_| "non-UTF-8 directory name")?;
            if name.eq_ignore_ascii_case(".git")
                || (depth == 0 && name.eq_ignore_ascii_case(".gitbox"))
                || (name.starts_with(".gitbox-clone-") && name.ends_with(".partial"))
                || name.starts_with(".gitbox-prune-")
            {
                continue;
            }
            count += 1;
            if count > 1_000_000 {
                return Err("local checkout directory limit exceeded".into());
            }
            let child = relative.join(&name);
            if let Some(_marker) = marker(&entry.path())? {
                repos.push(Checkout {
                    p_name: child
                        .to_str()
                        .ok_or("invalid repository name")?
                        .replace(std::path::MAIN_SEPARATOR, "/"),
                    root: root.clone(),
                    #[cfg(target_os = "linux")]
                    identity: [
                        id(&entry.metadata().map_err(|e| e.to_string())?),
                        id(&_marker),
                    ],
                });
            } else if depth + 1 >= 128 {
                return Err("local checkout depth limit exceeded".into());
            } else {
                stack.push((child, depth + 1));
            }
        }
    }
    repos.sort_by(|a, b| a.p_name.cmp(&b.p_name));
    Ok(RvList::new(repos))
}
pub fn checkouts(root: PathBuf) -> TaskFuture<Result<RvList<Checkout>, String>> {
    Box::pin(worker(move || scan(root)))
}
pub fn remove_checkout(checkout: Checkout) -> TaskFuture<Result<(), String>> {
    Box::pin(worker(move || remove(&checkout, None)))
}
#[cfg(not(target_os = "linux"))]
fn remove(_: &Checkout, _: Option<&ExportedCheckout>) -> Result<(), String> {
    Err("checkout removal currently requires Linux".into())
}

#[cfg(target_os = "linux")]
fn remove(checkout: &Checkout, exported: Option<&ExportedCheckout>) -> Result<(), String> {
    use rustix::fs::{self as at, Mode, OFlags, RenameFlags};
    use std::os::fd::AsRawFd;
    let flags = OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::RDONLY | OFlags::CLOEXEC;
    let mut parent = at::open(&checkout.root, flags, Mode::empty()).map_err(|e| e.to_string())?;
    let mut names = checkout.p_name.split('/').peekable();
    while let Some(name) = names.next() {
        if name.is_empty() || name == "." || name == ".." {
            return Err("invalid checkout path".into());
        }
        if names.peek().is_some() {
            parent = at::openat(&parent, name, flags, Mode::empty()).map_err(|e| e.to_string())?;
            continue;
        }
        let stable_parent = PathBuf::from(format!("/proc/self/fd/{}", parent.as_raw_fd()));
        let candidate = stable_parent.join(name);
        let matches = |path: &Path| -> Result<bool, String> {
            let dir = fs::symlink_metadata(path).map_err(|e| e.to_string())?;
            if !dir.is_dir() || id(&dir) != checkout.identity[0] {
                return Ok(false);
            }
            if !marker(path)?.is_some_and(|git| id(&git) == checkout.identity[1]) {
                return Ok(false);
            }
            if let Some(export) = exported {
                export.verify(path)?;
            }
            Ok(true)
        };
        if !matches(&candidate)? {
            return Err("checkout changed after discovery".into());
        }
        let quarantine = tempfile::Builder::new()
            .prefix(".gitbox-prune-")
            .tempdir_in(&stable_parent)
            .map_err(|e| e.to_string())?;
        // Disable automatic cleanup before moving anything into quarantine.
        let quarantine = quarantine.keep();
        let staged = quarantine.join("checkout");
        if let Err(e) = at::renameat_with(&parent, name, at::CWD, &staged, RenameFlags::NOREPLACE) {
            let _ = fs::remove_dir(&quarantine);
            return Err(e.to_string());
        }
        if !matches(&staged).unwrap_or(false) {
            if at::renameat_with(at::CWD, &staged, &parent, name, RenameFlags::NOREPLACE).is_err() {
                return Err(format!(
                    "checkout changed; recovery directory {} beside {name}",
                    quarantine.file_name().unwrap().to_string_lossy()
                ));
            }
            let _ = fs::remove_dir(quarantine);
            return Err("checkout changed during quarantine".into());
        }
        fs::remove_dir_all(&staged)
            .and_then(|()| fs::remove_dir(quarantine))
            .map_err(|e| e.to_string())?;
        return at::fsync(&parent).map_err(|e| e.to_string());
    }
    Err("missing checkout path".into())
}

struct ExportedCheckout {
    origin: String,
    other_origin: String,
    commit: Option<String>,
}
impl ExportedCheckout {
    fn verify(&self, path: &Path) -> Result<(), String> {
        if !fs::symlink_metadata(path.join(".git"))
            .map_err(|e| e.to_string())?
            .is_dir()
        {
            return Err("checkout has no private Git directory".into());
        }
        let repo = rustv_modules::git::open_repository(path).map_err(|e| e.to_string())?;
        let verify = || -> Result<(), git2::Error> {
            let origin = repo.find_remote("origin")?;
            let addr = origin.url()?;
            if addr.is_empty() || (addr != self.origin && addr != self.other_origin) {
                return Err(git2::Error::from_str(
                    "checkout origin differs from the selected repository",
                ));
            }
            let mut status = git2::StatusOptions::new();
            status
                .include_untracked(true)
                .include_ignored(true)
                .recurse_untracked_dirs(true)
                .exclude_submodules(false);
            if !repo.statuses(Some(&mut status))?.is_empty() {
                return Err(git2::Error::from_str(&format!(
                    "refusing to delete {} because it has modified, untracked, or ignored files",
                    path.display()
                )));
            }
            if repo.state() != git2::RepositoryState::Clean {
                return Err(git2::Error::from_str(
                    "refusing cleanup because a Git operation is in progress",
                ));
            }
            if repo.head_detached()? {
                return Err(git2::Error::from_str(
                    "refusing cleanup because the checkout has a detached HEAD",
                ));
            }
            if repo.is_worktree() || !repo.worktrees()?.is_empty() {
                return Err(git2::Error::from_str(
                    "refusing cleanup because linked worktrees depend on this checkout",
                ));
            }
            let head = repo.head()?;
            if !head.is_branch()
                || self.commit.as_ref().is_some_and(|expected| {
                    head.target().is_none_or(|id| id.to_string() != *expected)
                })
            {
                return Err(git2::Error::from_str(
                    "checkout HEAD differs from the verified export",
                ));
            }

            // Protect all locally held history. A branch or annotated tag
            // can safely point to an ancestor of any recorded remote tip.
            let mut walk = repo.revwalk()?;
            for reference in repo.references()? {
                let reference = reference?;
                let name = reference.name_bytes();
                if name == b"refs/stash" {
                    return Err(git2::Error::from_str(
                        "refusing cleanup because the checkout contains stashed work",
                    ));
                }
                let remote = name.starts_with(b"refs/remotes/");
                if !remote && !name.starts_with(b"refs/heads/") && !name.starts_with(b"refs/tags/")
                {
                    return Err(git2::Error::from_str(
                        "refusing cleanup because the checkout contains additional local Git references",
                    ));
                }
                let tip = reference.peel_to_commit().map_err(|err| git2::Error::from_str(&format!(
                    "refusing cleanup because a Git reference cannot be verified as a commit: {err}"
                )))?.id();
                if remote {
                    walk.hide(tip)?;
                } else {
                    walk.push(tip)?;
                }
            }
            if let Some(commit) = walk.next() {
                commit?;
                return Err(git2::Error::from_str(
                    "refusing cleanup because local commits are not reachable from any remote-tracking reference",
                ));
            }
            Ok(())
        };
        verify().map_err(|e| e.to_string())
    }
}
pub fn check_export_cleanup(
    path: PathBuf,
    origin: String,
    other_origin: String,
) -> TaskFuture<Result<(), String>> {
    Box::pin(worker(move || {
        ExportedCheckout {
            origin,
            other_origin,
            commit: None,
        }
        .verify(&path)
    }))
}
pub fn remove_exported(
    root: PathBuf,
    name: String,
    origin: String,
    other_origin: String,
    commit: String,
) -> TaskFuture<Result<(), String>> {
    Box::pin(worker(move || {
        if !name.split('/').all(|part| {
            !part.is_empty()
                && part != "."
                && part != ".."
                && !part.eq_ignore_ascii_case(".git")
                && !part.eq_ignore_ascii_case(".gitbox")
                && !part.contains('\\')
        }) {
            return Err("invalid checkout name".into());
        }
        let path = root.join(&name);
        let exported = ExportedCheckout {
            origin,
            other_origin,
            commit: Some(commit),
        };
        exported.verify(&path)?;
        let checkout = Checkout {
            p_name: name,
            root,
            #[cfg(target_os = "linux")]
            identity: [
                id(&fs::symlink_metadata(&path).map_err(|e| e.to_string())?),
                id(&marker(&path)?.ok_or("missing Git marker")?),
            ],
        };
        remove(&checkout, Some(&exported))
    }))
}
