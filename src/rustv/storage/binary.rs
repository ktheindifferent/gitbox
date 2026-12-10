// SPDX-License-Identifier: GPL-3.0-only
// Gitbox ac2fcf9f41c2f60adf087f3b9fd7b3af67173faf, src/parquet_export.rs
use sha1::{Digest, Sha1};
use std::collections::{BTreeMap, HashMap};
const MAX_DOCUMENT_TEXT_BYTES: usize = 32 * 1024 * 1024;
const MAX_BINARY_SYNOPSIS_BYTES: usize = 1024 * 1024;
const MAX_BINARY_STRINGS: usize = 8192;
const MAX_BINARY_STRING_CHARS: usize = 4096;
const MAX_SPARSE_NONZERO_BYTES: usize = 64 * 1024;
const MAX_SPARSE_RUNS: usize = 16 * 1024;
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
pub(super) fn decode_utf16_training_text(content: &[u8]) -> Option<(String, &'static str)> {
    if content.len() < 16 || !content.len().is_multiple_of(2) {
        return None;
    }
    let (bytes, little_endian, encoding) = if let Some(bytes) = content.strip_prefix(&[0xff, 0xfe])
    {
        (bytes, true, "UTF-16LE")
    } else if let Some(bytes) = content.strip_prefix(&[0xfe, 0xff]) {
        (bytes, false, "UTF-16BE")
    } else {
        let sample = &content[..content.len().min(16 * 1024)];
        let pairs = sample.len() / 2;
        if pairs < 8 {
            return None;
        }
        let sample_pairs = sample.as_chunks::<2>().0;
        let even_zeroes = sample_pairs.iter().filter(|pair| pair[0] == 0).count();
        let odd_zeroes = sample_pairs.iter().filter(|pair| pair[1] == 0).count();
        if odd_zeroes * 10 >= pairs * 6 && even_zeroes * 10 <= pairs * 2 {
            (content, true, "UTF-16LE")
        } else if even_zeroes * 10 >= pairs * 6 && odd_zeroes * 10 <= pairs * 2 {
            (content, false, "UTF-16BE")
        } else {
            return None;
        }
    };
    if !bytes.len().is_multiple_of(2) {
        return None;
    }
    let units = bytes.as_chunks::<2>().0.iter().map(|pair| {
        if little_endian {
            u16::from_le_bytes([pair[0], pair[1]])
        } else {
            u16::from_be_bytes([pair[0], pair[1]])
        }
    });
    let mut decoded = char::decode_utf16(units)
        .collect::<Result<String, _>>()
        .ok()?;
    if decoded.starts_with('\u{feff}') {
        decoded.remove(0);
    }
    if decoded.len() > MAX_DOCUMENT_TEXT_BYTES
        || decoded.chars().any(|character| {
            character == '\0'
                || (character.is_control() && !matches!(character, '\n' | '\r' | '\t'))
        })
    {
        return None;
    }
    let non_whitespace = decoded
        .chars()
        .filter(|character| !character.is_whitespace())
        .count();
    let alphanumeric = decoded
        .chars()
        .filter(|character| character.is_alphanumeric())
        .count();
    (non_whitespace >= 32 && alphanumeric >= 8).then_some((decoded, encoding))
}

#[derive(Debug, Clone)]
struct BinaryString {
    offset: usize,
    byte_len: usize,
    encoding: &'static str,
    value: String,
    original_chars: usize,
    occurrences: usize,
}

#[derive(Debug)]
struct BinaryStrings {
    entries: Vec<BinaryString>,
    total_runs: usize,
}

pub(super) fn binary_synopsis(path: &str, oid: &str, content: &[u8]) -> String {
    let nonzero_bytes = content.iter().filter(|byte| **byte != 0).count();
    let zero_bytes = content.len().saturating_sub(nonzero_bytes);
    let printable_ascii_bytes = content
        .iter()
        .filter(|byte| matches!(**byte, b'\t' | b' '..=b'~'))
        .count();
    let strings = extract_binary_strings(content);
    let sparse_map = sparse_nonzero_map(content, nonzero_bytes);
    let representation = if nonzero_bytes == 0 {
        "exact_zero_fill"
    } else if sparse_map.is_some() {
        "exact_sparse_nonzero_map"
    } else {
        "bounded_synopsis_not_reconstructable"
    };
    let mut raw_hasher = Sha1::new();
    raw_hasher.update(content);
    let path_json = serde_json::to_string(path).unwrap_or_else(|_| "\"<invalid>\"".to_string());
    let mut output = format!(
        "# Gitbox binary artifact synopsis v1\n\
path: {path_json}\n\
format: {}\n\
representation: {representation}\n\
original_size_bytes: {}\n\
git_blob_oid: {oid}\n\
raw_sha1: {:x}\n\
zero_bytes: {zero_bytes}\n\
nonzero_bytes: {nonzero_bytes}\n\
printable_ascii_bytes: {printable_ascii_bytes}\n\
entropy_bits_per_byte: {:.3}\n\
extracted_string_runs: {}\n\n",
        binary_format_hint(path, content),
        content.len(),
        raw_hasher.finalize(),
        binary_entropy(content),
        strings.total_runs,
    );

    if nonzero_bytes == 0 {
        output.push_str(
            "## Exact binary representation\nAll bytes from offset 0 through original_size_bytes are zero.\n\n",
        );
    } else if let Some(sparse_map) = sparse_map.as_deref() {
        output.push_str(
            "## Exact sparse binary representation\nUnlisted byte offsets are zero; listed runs contain the complete nonzero payload.\n",
        );
        output.push_str(sparse_map);
        output.push('\n');
    }

    output.push_str("## Extracted strings\n");
    if strings.entries.is_empty() {
        output.push_str("(none)\n");
    } else {
        let mut truncated = false;
        for entry in &strings.entries {
            let value_json =
                serde_json::to_string(&entry.value).unwrap_or_else(|_| "\"<invalid>\"".to_string());
            let truncation = if entry.original_chars > entry.value.chars().count() {
                format!(" original_chars={}", entry.original_chars)
            } else {
                String::new()
            };
            let line = format!(
                "- offset=0x{:x} encoding={} bytes={} occurrences={}{} value={}\n",
                entry.offset,
                entry.encoding,
                entry.byte_len,
                entry.occurrences,
                truncation,
                value_json
            );
            if !push_binary_synopsis_text(&mut output, &line) {
                truncated = true;
                break;
            }
        }
        if truncated || strings.total_runs > strings.entries.len() {
            let _ = push_binary_synopsis_text(
                &mut output,
                "[additional or overlapping string interpretations omitted]\n",
            );
        }
    }

    if sparse_map.is_none() && output.len() < MAX_BINARY_SYNOPSIS_BYTES {
        let _ = push_binary_synopsis_text(&mut output, "\n## Representative hexdump\n");
        append_representative_hexdump(&mut output, content, &strings.entries);
    }
    if output.len() > MAX_BINARY_SYNOPSIS_BYTES {
        let mut end = MAX_BINARY_SYNOPSIS_BYTES;
        while !output.is_char_boundary(end) {
            end -= 1;
        }
        output.truncate(end);
    }
    output
}

fn push_binary_synopsis_text(output: &mut String, text: &str) -> bool {
    if output.len().saturating_add(text.len()) > MAX_BINARY_SYNOPSIS_BYTES {
        return false;
    }
    output.push_str(text);
    true
}

fn binary_entropy(content: &[u8]) -> f64 {
    if content.is_empty() {
        return 0.0;
    }
    let mut counts = [0_u64; 256];
    for byte in content {
        counts[usize::from(*byte)] += 1;
    }
    let length = content.len() as f64;
    counts
        .into_iter()
        .filter(|count| *count != 0)
        .map(|count| {
            let probability = count as f64 / length;
            -probability * probability.log2()
        })
        .sum()
}

fn extract_binary_strings(content: &[u8]) -> BinaryStrings {
    let mut candidates = Vec::new();
    let mut total_runs = 0usize;
    collect_ascii_binary_strings(content, &mut candidates, &mut total_runs);
    collect_utf16_ascii_binary_strings(content, true, &mut candidates, &mut total_runs);
    collect_utf16_ascii_binary_strings(content, false, &mut candidates, &mut total_runs);

    // A UTF-16 run can also appear shifted by one byte as the opposite
    // endianness. Prefer the longest overlapping interpretation.
    candidates.sort_by(|left, right| {
        right
            .byte_len
            .cmp(&left.byte_len)
            // Structured binary formats normally align UTF-16 code units on
            // an even byte boundary. Prefer that alignment when zero fill
            // makes both endian interpretations otherwise identical.
            .then_with(|| (left.offset % 2).cmp(&(right.offset % 2)))
            .then_with(|| left.offset.cmp(&right.offset))
    });
    let mut non_overlapping: Vec<BinaryString> = Vec::new();
    let mut utf16_intervals = BTreeMap::<usize, usize>::new();
    for candidate in candidates {
        let candidate_end = candidate.offset.saturating_add(candidate.byte_len);
        let overlaps_utf16 = candidate.encoding.starts_with("utf-16")
            && utf16_intervals
                .range(..candidate_end)
                .next_back()
                .is_some_and(|(_, existing_end)| *existing_end > candidate.offset);
        if !overlaps_utf16 {
            if candidate.encoding.starts_with("utf-16") {
                utf16_intervals.insert(candidate.offset, candidate_end);
            }
            non_overlapping.push(candidate);
        }
    }
    non_overlapping.sort_by_key(|entry| entry.offset);

    let mut unique = Vec::<BinaryString>::new();
    let mut indexes = HashMap::<(&'static str, String), usize>::new();
    for entry in non_overlapping {
        let key = (entry.encoding, entry.value.clone());
        if let Some(index) = indexes.get(&key).copied() {
            unique[index].occurrences = unique[index].occurrences.saturating_add(1);
            continue;
        }
        if unique.len() >= MAX_BINARY_STRINGS {
            continue;
        }
        indexes.insert(key, unique.len());
        unique.push(entry);
    }
    unique.sort_by_key(|entry| entry.offset);
    BinaryStrings {
        entries: unique,
        total_runs,
    }
}

fn collect_ascii_binary_strings(
    content: &[u8],
    output: &mut Vec<BinaryString>,
    total_runs: &mut usize,
) {
    let mut offset = 0usize;
    while offset < content.len() {
        if !matches!(content[offset], b'\t' | b' '..=b'~') {
            offset += 1;
            continue;
        }
        let start = offset;
        while offset < content.len() && matches!(content[offset], b'\t' | b' '..=b'~') {
            offset += 1;
        }
        let value = String::from_utf8_lossy(&content[start..offset]);
        record_binary_string(output, total_runs, start, offset - start, "ascii", &value);
    }
}

fn collect_utf16_ascii_binary_strings(
    content: &[u8],
    little_endian: bool,
    output: &mut Vec<BinaryString>,
    total_runs: &mut usize,
) {
    for alignment in 0..=1 {
        let mut offset = alignment;
        while offset + 1 < content.len() {
            let value = utf16_ascii_pair(content[offset], content[offset + 1], little_endian);
            let Some(mut character) = value else {
                offset += 2;
                continue;
            };
            let start = offset;
            let mut text = String::with_capacity(MAX_BINARY_STRING_CHARS);
            let mut original_chars = 0usize;
            let mut alphanumeric = 0usize;
            loop {
                original_chars = original_chars.saturating_add(1);
                alphanumeric =
                    alphanumeric.saturating_add(usize::from(character.is_alphanumeric()));
                if text.len() < MAX_BINARY_STRING_CHARS {
                    text.push(character);
                }
                offset += 2;
                if offset + 1 >= content.len() {
                    break;
                }
                let Some(next) =
                    utf16_ascii_pair(content[offset], content[offset + 1], little_endian)
                else {
                    break;
                };
                character = next;
            }
            if original_chars >= 6 && alphanumeric >= 3 && !text.trim().is_empty() {
                *total_runs = total_runs.saturating_add(1);
                if output.len() < MAX_BINARY_STRINGS.saturating_mul(4) {
                    output.push(BinaryString {
                        offset: start,
                        byte_len: offset - start,
                        encoding: if little_endian {
                            "utf-16le"
                        } else {
                            "utf-16be"
                        },
                        value: text,
                        original_chars,
                        occurrences: 1,
                    });
                }
            }
        }
    }
}

fn utf16_ascii_pair(first: u8, second: u8, little_endian: bool) -> Option<char> {
    let value = if little_endian {
        (second == 0).then_some(first)?
    } else {
        (first == 0).then_some(second)?
    };
    matches!(value, b'\t' | b' '..=b'~').then_some(char::from(value))
}

fn record_binary_string(
    output: &mut Vec<BinaryString>,
    total_runs: &mut usize,
    offset: usize,
    byte_len: usize,
    encoding: &'static str,
    value: &str,
) {
    let original_chars = value.chars().count();
    let alphanumeric = value
        .chars()
        .filter(|character| character.is_alphanumeric())
        .count();
    if original_chars < 6 || alphanumeric < 3 || value.trim().is_empty() {
        return;
    }
    *total_runs = total_runs.saturating_add(1);
    if output.len() >= MAX_BINARY_STRINGS.saturating_mul(4) {
        return;
    }
    output.push(BinaryString {
        offset,
        byte_len,
        encoding,
        value: value.chars().take(MAX_BINARY_STRING_CHARS).collect(),
        original_chars,
        occurrences: 1,
    });
}

fn sparse_nonzero_map(content: &[u8], nonzero_bytes: usize) -> Option<String> {
    if content.is_empty() || nonzero_bytes == 0 {
        return None;
    }
    if nonzero_bytes > MAX_SPARSE_NONZERO_BYTES
        || (nonzero_bytes as u128).saturating_mul(100) > (content.len() as u128).saturating_mul(2)
    {
        return None;
    }
    let mut ranges = Vec::new();
    let mut offset = 0usize;
    let mut estimated_bytes = 0usize;
    while offset < content.len() {
        if content[offset] == 0 {
            offset += 1;
            continue;
        }
        let start = offset;
        while offset < content.len() && content[offset] != 0 {
            offset += 1;
        }
        estimated_bytes = estimated_bytes
            .saturating_add((offset - start).saturating_mul(2))
            .saturating_add(48);
        if ranges.len() >= MAX_SPARSE_RUNS || estimated_bytes > MAX_BINARY_SYNOPSIS_BYTES / 2 {
            return None;
        }
        ranges.push((start, offset));
    }
    let mut map = String::with_capacity(estimated_bytes);
    for (start, end) in ranges {
        map.push_str(&format!("@0x{start:08x} +{}: ", end - start));
        for byte in &content[start..end] {
            map.push_str(&format!("{byte:02x}"));
        }
        map.push('\n');
    }
    Some(map)
}

fn append_representative_hexdump(output: &mut String, content: &[u8], strings: &[BinaryString]) {
    if content.is_empty() {
        let _ = push_binary_synopsis_text(output, "(empty)\n");
        return;
    }
    let mut offsets = vec![0usize];
    for entry in strings.iter().take(32) {
        offsets.push(entry.offset.saturating_sub(32) / 16 * 16);
    }
    for bucket in 0..16usize {
        let start = content.len().saturating_mul(bucket) / 16;
        let end = content.len().saturating_mul(bucket + 1) / 16;
        if let Some(relative) = content[start..end].iter().position(|byte| *byte != 0) {
            offsets.push(start.saturating_add(relative) / 16 * 16);
        }
    }
    if content.len() > 128 && content[content.len() - 128..].iter().any(|byte| *byte != 0) {
        offsets.push((content.len() - 128) / 16 * 16);
    }
    offsets.sort_unstable();
    offsets.dedup();
    let mut sampled_bytes = 0usize;
    for (index, offset) in offsets.into_iter().enumerate() {
        let requested = if index == 0 { 256 } else { 64 };
        let length = requested
            .min(content.len().saturating_sub(offset))
            .min(4096usize.saturating_sub(sampled_bytes));
        if length == 0 {
            break;
        }
        let mut window = format!("\n### bytes 0x{offset:x}..0x{:x}\n", offset + length);
        append_hexdump(&mut window, content, offset, length);
        if !push_binary_synopsis_text(output, &window) {
            break;
        }
        sampled_bytes += length;
    }
}

fn append_hexdump(output: &mut String, content: &[u8], start: usize, length: usize) {
    let end = start.saturating_add(length).min(content.len());
    for line_start in (start..end).step_by(16) {
        let line_end = line_start.saturating_add(16).min(end);
        output.push_str(&format!("{line_start:08x}  "));
        for index in 0..16 {
            if line_start + index < line_end {
                output.push_str(&format!("{:02x} ", content[line_start + index]));
            } else {
                output.push_str("   ");
            }
        }
        output.push_str(" |");
        for byte in &content[line_start..line_end] {
            output.push(if matches!(*byte, b' '..=b'~') {
                char::from(*byte)
            } else {
                '.'
            });
        }
        output.push_str("|\n");
    }
}

fn binary_format_hint(path: &str, content: &[u8]) -> &'static str {
    let filename = path.rsplit('/').next().unwrap_or(path).to_ascii_lowercase();
    if content
        .get(0x78..0x80)
        .is_some_and(|magic| magic == [0x1c, 0x5f, 0x00, 0x00, 0xf5, 0xc1, 0xf5, 0xc1])
    {
        "Windows Common Log File System (CLFS) base log"
    } else if (filename.contains("fstxlogcontainer") || filename.contains("fstxktmlogcontainer"))
        && content.starts_with(&[0x15, 0x00, 0x01, 0x00])
    {
        "Windows Common Log File System (CLFS) container"
    } else if content.starts_with(b"LOGG") && filename.ends_with(".blf") {
        "Vector Binary Logging Format (BLF)"
    } else if content.starts_with(b"\x7fELF") {
        "ELF executable/object"
    } else if content.starts_with(b"MZ") {
        "DOS/Windows executable"
    } else if content.starts_with(b"\0asm") {
        "WebAssembly module"
    } else if content.starts_with(b"\xca\xfe\xba\xbe") {
        "Java class"
    } else if content.starts_with(b"SQLite format 3\0") {
        "SQLite database"
    } else if content.iter().all(|byte| *byte == 0) {
        "zero-filled binary artifact"
    } else {
        "unknown binary artifact"
    }
}

pub(super) fn binary_synopsis_language(path: &str, content: &[u8]) -> &'static str {
    if binary_format_hint(path, content).contains("CLFS") {
        "Windows CLFS binary synopsis"
    } else {
        "Binary artifact synopsis"
    }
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
