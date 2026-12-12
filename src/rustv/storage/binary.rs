// SPDX-License-Identifier: GPL-3.0-only
// Gitbox ac2fcf9f41c2f60adf087f3b9fd7b3af67173faf, src/parquet_export.rs
const BINARY_SYNOPSIS_SKIP_EXTENSIONS: &[&str] = &[
    // Raster/media payloads need OCR or media-specific parsing to contribute
    // useful tokens; generic strings/hexdumps are usually noise.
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
    "ttf",
    "otf",
    "woff",
    "woff2",
    "eot",
    "fon",
    "fnt",
    // Compressed/package containers and disk images need bounded recursive
    // unpacking rather than a binary synopsis.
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
    "deb",
    "rpm",
    "apk",
    "msi",
    "dmg",
    "iso",
    // These have dedicated document converters or are bulk numeric/model
    // formats whose byte samples are not useful language-model text.
    "pdf",
    "doc",
    "docx",
    "odt",
    "rtf",
    "epub",
    "mobi",
    "azw",
    "azw3",
    "fb2",
    "chm",
    "parquet",
    "arrow",
    "feather",
    "duckdb",
    "dbf",
    "realm",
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
#[allow(unused, nonstandard_style)]
pub(super) mod training_text {
    use rustv_std::prelude::*;
    include!(env!("RUSTV_GITBOX_TRAINING_TEXT_RS"));
}

pub(super) fn decode_utf16_training_text(content: std::sync::Arc<[u8]>) -> Option<(String, String)> {
    let text = rustv_std::block_on(training_text::rv_decode_training_text(content))?;
    Some((text.p_content, text.p_encoding_name))
}

#[allow(unused, nonstandard_style, unused_parens)]
pub(super) mod synopsis {
    use rustv_std::prelude::*;
    include!(env!("RUSTV_GITBOX_BINARY_RS"));
}

pub(super) fn binary_synopsis_allowed_path(path: &str) -> bool {
    let filename = path.rsplit('/').next().unwrap_or(path).to_ascii_lowercase();
    !filename
        .rsplit_once('.')
        .is_some_and(|(_, extension)| BINARY_SYNOPSIS_SKIP_EXTENSIONS.contains(&extension))
}

pub(super) fn is_git_lfs_pointer(content: &[u8]) -> bool {
    content.starts_with(b"version https://git-lfs.github.com/spec/v1\n")
        && content
            .windows(b"oid sha256:".len())
            .any(|window| window == b"oid sha256:")
}
