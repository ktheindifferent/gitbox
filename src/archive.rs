use std::ffi::OsString;
use std::fs::{self, OpenOptions};
use std::io::Cursor;
use std::path::{Path, PathBuf};

use git2::{ObjectType, Oid, Repository, Tree};
use tar::{Builder, EntryType, Header};

const MAX_COMPRESSED_SOURCE_BYTES: usize = 5 * 1024 * 1024;

const EXCLUDED_DIRECTORIES: &[&str] = &[
    ".cache",
    ".dart_tool",
    ".git",
    ".gradle",
    ".idea",
    ".mypy_cache",
    ".next",
    ".nuxt",
    ".pytest_cache",
    ".ruff_cache",
    ".terraform",
    ".tox",
    ".venv",
    "__pycache__",
    "bin",
    "bower_components",
    "build",
    "cache",
    "coverage",
    "dist",
    "generated",
    "node_modules",
    "obj",
    "out",
    "target",
    "third-party",
    "third_party",
    "vendor",
    "vendors",
    "venv",
];

const EXCLUDED_EXTENSIONS: &[&str] = &[
    // Images and design assets. SVG remains because it is text/source-like.
    "png",
    "jpg",
    "jpeg",
    "gif",
    "bmp",
    "tif",
    "tiff",
    "webp",
    "ico",
    "icns",
    "psd",
    "avif",
    "heic",
    "heif",
    "jxl",
    // Audio and video.
    "mp3",
    "wav",
    "flac",
    "ogg",
    "oga",
    "m4a",
    "aac",
    "mp4",
    "mov",
    "avi",
    "mkv",
    "webm",
    "mpeg",
    "mpg",
    "3gp",
    "opus",
    "ogv",
    "m4v",
    "flv",
    "wmv",
    // Fonts.
    "ttf",
    "otf",
    "woff",
    "woff2",
    "eot",
    "fon",
    "fnt",
    // Archives and packages.
    "zip",
    "tar",
    "gz",
    "bz2",
    "xz",
    "zst",
    "7z",
    "rar",
    "tgz",
    "tbz",
    "tbz2",
    "txz",
    "jar",
    "war",
    "cab",
    "cpio",
    "lz",
    "lz4",
    "br",
    "whl",
    "egg",
    "gem",
    // Compiled output and installers.
    "exe",
    "dll",
    "so",
    "dylib",
    "a",
    "lib",
    "o",
    "obj",
    "class",
    "pyc",
    "pyo",
    "wasm",
    "beam",
    "elc",
    "deb",
    "rpm",
    "apk",
    "msi",
    "dmg",
    "iso",
    "pdb",
    "rlib",
    "rmeta",
    "dex",
    "aar",
    "node",
    // Binary documents, databases, column stores, and model/data weights.
    "pdf",
    "doc",
    "docx",
    "xls",
    "xlsx",
    "ppt",
    "pptx",
    "db",
    "sqlite",
    "sqlite3",
    "mdb",
    "accdb",
    "parquet",
    "arrow",
    "feather",
    "duckdb",
    "dbf",
    "realm",
    "bin",
    "pt",
    "pth",
    "onnx",
    "safetensors",
    "ckpt",
    "pkl",
    "pickle",
    "h5",
    "hdf5",
    "pb",
    "tflite",
    "gguf",
    "npy",
    "npz",
    "ggml",
    "joblib",
    "keras",
];

const EXCLUDED_LOCK_FILES: &[&str] = &[
    "bun.lockb",
    "cargo.lock",
    "composer.lock",
    "flake.lock",
    "gemfile.lock",
    "go.sum",
    "package-lock.json",
    "pipfile.lock",
    "pnpm-lock.yaml",
    "poetry.lock",
    "uv.lock",
    "yarn.lock",
];

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArchiveStats {
    pub commit_id: String,
    pub included_files: usize,
    pub excluded_files: usize,
    /// Sum of the uncompressed Git blob sizes represented in the archive.
    pub bytes: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TrackedEntryKind {
    Regular,
    Symlink,
    Unsupported,
}

#[derive(Debug, Clone)]
struct TrackedEntry {
    path: Option<String>,
    oid: Oid,
    mode: u32,
    kind: TrackedEntryKind,
}

/// Write a deterministic `.tar.zst` snapshot of the repository's committed HEAD.
///
/// The archive is built next to `output_path`, then atomically renamed into place.
/// Only objects reachable through HEAD's tree are considered, so `.git`, worktree
/// changes, and untracked files cannot enter the snapshot.
pub fn write_archive(
    repo_path: &Path,
    output_path: &Path,
    archive_prefix: &str,
    compress: bool,
) -> Result<ArchiveStats, String> {
    let prefix = normalize_archive_prefix(archive_prefix)?;
    let repository = Repository::open(repo_path)
        .map_err(|err| format!("cannot open repository {}: {err}", repo_path.display()))?;
    let commit = repository
        .head()
        .and_then(|head| head.peel_to_commit())
        .map_err(|err| {
            format!(
                "cannot resolve committed HEAD in {}: {err}",
                repo_path.display()
            )
        })?;
    let tree = commit
        .tree()
        .map_err(|err| format!("cannot read HEAD tree in {}: {err}", repo_path.display()))?;

    let mut entries = Vec::new();
    collect_tree_entries(&repository, &tree, Some(String::new()), &mut entries)?;
    entries.sort_by(|left, right| left.path.cmp(&right.path));

    let parent = usable_parent(output_path)?;
    fs::create_dir_all(&parent).map_err(|err| {
        format!(
            "cannot create archive directory {}: {err}",
            parent.display()
        )
    })?;
    let partial_path = partial_path_for(output_path)?;
    let partial_file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&partial_path)
        .map_err(|err| {
            format!(
                "cannot create partial archive {}: {err}",
                partial_path.display()
            )
        })?;
    let mut partial = PartialArchive::new(partial_path);

    let encoder = zstd::stream::write::Encoder::new(partial_file, 3)
        .map_err(|err| format!("cannot initialize zstd archive encoder: {err}"))?;
    let mut archive = Builder::new(encoder);
    let mut stats = ArchiveStats {
        commit_id: commit.id().to_string(),
        included_files: 0,
        excluded_files: 0,
        bytes: 0,
    };

    for entry in entries {
        let Some(relative_path) = entry.path else {
            stats.excluded_files += 1;
            continue;
        };
        if entry.kind == TrackedEntryKind::Unsupported
            || (compress && excluded_source_path(&relative_path))
        {
            stats.excluded_files += 1;
            continue;
        }

        let blob = repository.find_blob(entry.oid).map_err(|err| {
            format!(
                "cannot read Git blob {} for {}: {err}",
                entry.oid, relative_path
            )
        })?;
        let content = blob.content();
        if compress && (content.len() > MAX_COMPRESSED_SOURCE_BYTES || !is_probably_text(content)) {
            stats.excluded_files += 1;
            continue;
        }

        let member_path = archive_member_path(&prefix, &relative_path);
        match entry.kind {
            TrackedEntryKind::Regular => {
                append_regular_file(&mut archive, &member_path, content, entry.mode)?;
            }
            TrackedEntryKind::Symlink => {
                let Ok(target) = std::str::from_utf8(content) else {
                    stats.excluded_files += 1;
                    continue;
                };
                if !safe_symlink_target(&relative_path, target) {
                    stats.excluded_files += 1;
                    continue;
                }
                append_symlink(&mut archive, &member_path, target)?;
            }
            TrackedEntryKind::Unsupported => unreachable!(),
        }

        stats.included_files += 1;
        stats.bytes = stats
            .bytes
            .checked_add(content.len() as u64)
            .ok_or_else(|| "archive source byte count overflowed u64".to_string())?;
    }

    let encoder = archive
        .into_inner()
        .map_err(|err| format!("cannot finish tar archive: {err}"))?;
    let output_file = encoder
        .finish()
        .map_err(|err| format!("cannot finish zstd archive: {err}"))?;
    output_file
        .sync_all()
        .map_err(|err| format!("cannot sync partial archive to disk: {err}"))?;
    drop(output_file);

    fs::rename(partial.path(), output_path).map_err(|err| {
        format!(
            "cannot atomically replace {} with {}: {err}",
            output_path.display(),
            partial.path().display()
        )
    })?;
    sync_directory(&parent)?;
    partial.disarm();

    Ok(stats)
}

#[cfg(unix)]
fn sync_directory(path: &Path) -> Result<(), String> {
    fs::File::open(path)
        .and_then(|directory| directory.sync_all())
        .map_err(|err| format!("cannot sync archive directory {}: {err}", path.display()))
}

#[cfg(not(unix))]
fn sync_directory(_path: &Path) -> Result<(), String> {
    Ok(())
}

fn collect_tree_entries(
    repository: &Repository,
    tree: &Tree<'_>,
    base: Option<String>,
    output: &mut Vec<TrackedEntry>,
) -> Result<(), String> {
    for tree_entry in tree.iter() {
        let path = match (base.as_deref(), tree_entry.name()) {
            (Some(base), Ok(name)) if safe_path_component(name) => {
                if base.is_empty() {
                    Some(name.to_string())
                } else {
                    Some(format!("{base}/{name}"))
                }
            }
            _ => {
                return Err(format!(
                    "cannot safely represent tracked path component {:?} from Git object {}; archive creation stopped instead of silently omitting it",
                    tree_entry.name_bytes(),
                    tree_entry.id()
                ));
            }
        };

        if tree_entry.kind() == Some(ObjectType::Tree) {
            let child = repository
                .find_tree(tree_entry.id())
                .map_err(|err| format!("cannot read Git tree object {}: {err}", tree_entry.id()))?;
            collect_tree_entries(repository, &child, path, output)?;
            continue;
        }

        let mode = tree_entry.filemode() as u32;
        let kind = match mode & 0o170000 {
            0o100000 if tree_entry.kind() == Some(ObjectType::Blob) => TrackedEntryKind::Regular,
            0o120000 if tree_entry.kind() == Some(ObjectType::Blob) => TrackedEntryKind::Symlink,
            _ => TrackedEntryKind::Unsupported,
        };
        output.push(TrackedEntry {
            path,
            oid: tree_entry.id(),
            mode,
            kind,
        });
    }
    Ok(())
}

fn append_regular_file<W: std::io::Write>(
    archive: &mut Builder<W>,
    path: &Path,
    content: &[u8],
    git_mode: u32,
) -> Result<(), String> {
    let mut header = deterministic_header();
    header.set_entry_type(EntryType::Regular);
    header.set_mode(if git_mode & 0o111 != 0 { 0o755 } else { 0o644 });
    header.set_size(content.len() as u64);
    archive
        .append_data(&mut header, path, Cursor::new(content))
        .map_err(|err| format!("cannot append {} to archive: {err}", path.display()))
}

fn append_symlink<W: std::io::Write>(
    archive: &mut Builder<W>,
    path: &Path,
    target: &str,
) -> Result<(), String> {
    let mut header = deterministic_header();
    header.set_entry_type(EntryType::Symlink);
    header.set_mode(0o777);
    header.set_size(0);
    archive
        .append_link(&mut header, path, Path::new(target))
        .map_err(|err| format!("cannot append symlink {} to archive: {err}", path.display()))
}

fn deterministic_header() -> Header {
    let mut header = Header::new_gnu();
    header.set_uid(0);
    header.set_gid(0);
    header.set_mtime(0);
    let _ = header.set_username("");
    let _ = header.set_groupname("");
    header
}

fn normalize_archive_prefix(prefix: &str) -> Result<String, String> {
    if prefix.is_empty() {
        return Ok(String::new());
    }
    if prefix.starts_with('/') || prefix.ends_with('/') || prefix.contains('\\') {
        return Err(format!("unsafe archive prefix: {prefix:?}"));
    }
    if prefix.split('/').all(safe_path_component) {
        Ok(prefix.to_string())
    } else {
        Err(format!("unsafe archive prefix: {prefix:?}"))
    }
}

fn safe_path_component(component: &str) -> bool {
    let bytes = component.as_bytes();
    !component.is_empty()
        && component != "."
        && component != ".."
        && !component.contains('/')
        && !component.contains('\\')
        && !component.contains('\0')
        && !(bytes.len() >= 2 && bytes[1] == b':' && bytes[0].is_ascii_alphabetic())
}

fn archive_member_path(prefix: &str, relative_path: &str) -> PathBuf {
    let mut path = PathBuf::new();
    if !prefix.is_empty() {
        for component in prefix.split('/') {
            path.push(component);
        }
    }
    for component in relative_path.split('/') {
        path.push(component);
    }
    path
}

fn safe_symlink_target(link_path: &str, target: &str) -> bool {
    if target.is_empty()
        || target.starts_with('/')
        || target.starts_with('\\')
        || target.contains('\\')
        || target.contains('\0')
    {
        return false;
    }

    let first = target.split('/').next().unwrap_or_default().as_bytes();
    if first.len() >= 2 && first[1] == b':' && first[0].is_ascii_alphabetic() {
        return false;
    }

    let mut depth = link_path.split('/').count().saturating_sub(1);
    for component in target.split('/') {
        match component {
            "" | "." => {}
            ".." if depth == 0 => return false,
            ".." => depth -= 1,
            _ => depth += 1,
        }
    }
    true
}

fn excluded_source_path(path: &str) -> bool {
    let mut components = path.split('/');
    let Some(filename) = components.next_back() else {
        return true;
    };
    if components.any(|component| {
        EXCLUDED_DIRECTORIES
            .iter()
            .any(|excluded| component.eq_ignore_ascii_case(excluded))
    }) {
        return true;
    }

    let filename = filename.to_ascii_lowercase();
    if EXCLUDED_LOCK_FILES.contains(&filename.as_str())
        || filename.ends_with(".lock")
        || filename.ends_with(".map")
    {
        return true;
    }
    if filename
        .rsplit_once('.')
        .is_some_and(|(stem, _)| stem.ends_with(".min"))
    {
        return true;
    }
    filename
        .rsplit_once('.')
        .is_some_and(|(_, extension)| EXCLUDED_EXTENSIONS.contains(&extension))
}

fn is_probably_text(content: &[u8]) -> bool {
    std::str::from_utf8(content).is_ok()
        && !content.iter().any(|byte| {
            *byte == 0 || *byte < b'\t' || (*byte > b'\r' && *byte < b' ') || *byte == 0x7f
        })
}

fn usable_parent(output_path: &Path) -> Result<PathBuf, String> {
    output_path
        .file_name()
        .ok_or_else(|| format!("archive output must name a file: {}", output_path.display()))?;
    match output_path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => Ok(parent.to_path_buf()),
        _ => Ok(PathBuf::from(".")),
    }
}

fn partial_path_for(output_path: &Path) -> Result<PathBuf, String> {
    let file_name = output_path
        .file_name()
        .ok_or_else(|| format!("archive output must name a file: {}", output_path.display()))?;
    let mut partial_name = OsString::from(file_name);
    partial_name.push(format!(".{}.partial", std::process::id()));
    Ok(output_path.with_file_name(partial_name))
}

struct PartialArchive {
    path: PathBuf,
    armed: bool,
}

impl PartialArchive {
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

impl Drop for PartialArchive {
    fn drop(&mut self) {
        if self.armed {
            let _ = fs::remove_file(&self.path);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs::File;
    use std::io::Read;
    use std::sync::atomic::{AtomicU64, Ordering};

    static NEXT_TEST_DIRECTORY: AtomicU64 = AtomicU64::new(0);

    struct TestDirectory(PathBuf);

    impl TestDirectory {
        fn new() -> Self {
            let sequence = NEXT_TEST_DIRECTORY.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "gitbox-archive-test-{}-{sequence}",
                std::process::id()
            ));
            let _ = fs::remove_dir_all(&path);
            fs::create_dir(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for TestDirectory {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn compress_filter_rejects_artifacts_but_keeps_source_like_svg() {
        assert!(excluded_source_path("assets/photo.PNG"));
        assert!(excluded_source_path("node_modules/pkg/index.js"));
        assert!(excluded_source_path("dist/app.min.js"));
        assert!(excluded_source_path("src/app.js.map"));
        assert!(excluded_source_path("Cargo.lock"));
        assert!(!excluded_source_path("src/main.rs"));
        assert!(!excluded_source_path("assets/icon.svg"));
    }

    #[test]
    fn text_filter_rejects_invalid_utf8_nuls_and_binary_controls() {
        assert!(is_probably_text(b"fn main() {\n}\n"));
        assert!(is_probably_text("snowman: ☃".as_bytes()));
        assert!(!is_probably_text(b"abc\0def"));
        assert!(!is_probably_text(&[0xff, 0xfe]));
        assert!(!is_probably_text(b"abc\x1bdef"));
    }

    #[test]
    fn symlinks_may_walk_within_but_not_outside_repository() {
        assert!(safe_symlink_target("docs/link", "../README.md"));
        assert!(safe_symlink_target("a/b/link", "../../README.md"));
        assert!(!safe_symlink_target("link", "../outside"));
        assert!(!safe_symlink_target("a/link", "../../outside"));
        assert!(!safe_symlink_target("link", "/etc/passwd"));
        assert!(!safe_symlink_target("link", "C:/Windows/system.ini"));
    }

    #[test]
    fn writes_deterministic_compressed_head_snapshot() {
        let directory = TestDirectory::new();
        let repository = Repository::init(&directory.0).unwrap();
        fs::create_dir_all(directory.0.join("src")).unwrap();
        fs::create_dir_all(directory.0.join("assets")).unwrap();
        fs::write(
            directory.0.join("src/lib.rs"),
            b"pub fn answer() -> u8 { 42 }\n",
        )
        .unwrap();
        fs::write(directory.0.join("assets/logo.png"), b"not really an image").unwrap();
        fs::write(directory.0.join("untracked.txt"), b"must not be archived").unwrap();

        let mut index = repository.index().unwrap();
        index.add_path(Path::new("src/lib.rs")).unwrap();
        index.add_path(Path::new("assets/logo.png")).unwrap();
        index.write().unwrap();
        let tree_id = index.write_tree().unwrap();
        let tree = repository.find_tree(tree_id).unwrap();
        let when = git2::Time::new(0, 0);
        let signature = git2::Signature::new("Test", "test@example.com", &when).unwrap();
        repository
            .commit(Some("HEAD"), &signature, &signature, "snapshot", &tree, &[])
            .unwrap();
        drop(tree);

        let first = directory.0.join("first.tar.zst");
        let second = directory.0.join("second.tar.zst");
        let first_stats = write_archive(&directory.0, &first, "owner/repo", true).unwrap();
        let second_stats = write_archive(&directory.0, &second, "owner/repo", true).unwrap();
        assert_eq!(first_stats, second_stats);
        assert_eq!(first_stats.included_files, 1);
        assert_eq!(first_stats.excluded_files, 1);
        assert_eq!(first_stats.bytes, 29);
        assert_eq!(fs::read(&first).unwrap(), fs::read(&second).unwrap());

        let decoder = zstd::stream::read::Decoder::new(File::open(first).unwrap()).unwrap();
        let mut archive = tar::Archive::new(decoder);
        let mut paths = Vec::new();
        for entry in archive.entries().unwrap() {
            let mut entry = entry.unwrap();
            paths.push(entry.path().unwrap().to_string_lossy().into_owned());
            let mut contents = Vec::new();
            entry.read_to_end(&mut contents).unwrap();
            assert_eq!(contents, b"pub fn answer() -> u8 { 42 }\n");
        }
        assert_eq!(paths, vec!["owner/repo/src/lib.rs".to_string()]);
    }
}
