// SPDX-License-Identifier: GPL-3.0-only
// Gitbox ac2fcf9f41c2f60adf087f3b9fd7b3af67173faf, src/app.rs
const MAX_REMOTE_HEAD_ADVERTISEMENT_BYTES: usize = 16 * 1024 * 1024;
const MAX_GIT_PKT_LINE_BYTES: usize = 65520;
pub fn advertised_head(raw: String) -> Result<Option<String>, String> {
    parse_head(raw.as_bytes())
}
pub fn advertised_head_bytes(raw: std::sync::Arc<[u8]>) -> Result<Option<String>, String> {
    parse_head(&raw)
}
fn parse_head(body: &[u8]) -> Result<Option<String>, String> {
    #[derive(Clone, Copy)]
    enum Phase {
        ServiceAnnouncement,
        References,
    }

    if body.len() > MAX_REMOTE_HEAD_ADVERTISEMENT_BYTES {
        return Err(format!(
            "response exceeds the {} byte limit",
            MAX_REMOTE_HEAD_ADVERTISEMENT_BYTES
        ));
    }

    let mut offset = 0usize;
    let mut phase = Phase::ServiceAnnouncement;
    let mut saw_service_announcement = false;
    let mut saw_terminal_flush = false;
    let mut head = None;
    while offset < body.len() {
        if body.len().saturating_sub(offset) < 4 {
            return Err("truncated packet length".to_string());
        }
        let length_text = std::str::from_utf8(&body[offset..offset + 4])
            .map_err(|_| "packet length is not ASCII".to_string())?;
        let length = usize::from_str_radix(length_text, 16)
            .map_err(|_| "packet length is not hexadecimal".to_string())?;
        offset += 4;
        if length == 0 {
            match phase {
                Phase::ServiceAnnouncement if saw_service_announcement => {
                    phase = Phase::References;
                }
                Phase::ServiceAnnouncement => {
                    return Err("missing git-upload-pack service announcement".to_string());
                }
                Phase::References => {
                    saw_terminal_flush = true;
                    if offset != body.len() {
                        return Err("data follows the terminal flush packet".to_string());
                    }
                }
            }
            continue;
        }
        if length < 4 {
            return Err(format!(
                "unexpected special packet {length:04x} in protocol v0 advertisement"
            ));
        }
        if length > MAX_GIT_PKT_LINE_BYTES {
            return Err(format!(
                "packet length {length} exceeds the Git protocol limit"
            ));
        }
        let payload_length = length - 4;
        let end = offset
            .checked_add(payload_length)
            .filter(|end| *end <= body.len())
            .ok_or_else(|| "packet payload exceeds response length".to_string())?;
        let payload = &body[offset..end];
        offset = end;

        if saw_terminal_flush {
            return Err("data follows the terminal flush packet".to_string());
        }
        if matches!(phase, Phase::ServiceAnnouncement) {
            if saw_service_announcement {
                return Err("multiple service announcement packets".to_string());
            }
            let service = payload.strip_suffix(b"\n").unwrap_or(payload);
            if service != b"# service=git-upload-pack" {
                return Err("unexpected git-upload-pack service announcement".to_string());
            }
            saw_service_announcement = true;
            continue;
        }

        let Some(space) = payload.iter().position(|byte| *byte == b' ') else {
            return Err("reference packet has no object ID separator".to_string());
        };
        let oid = &payload[..space];
        let reference = &payload[space + 1..];
        let reference_end = reference
            .iter()
            .position(|byte| matches!(*byte, b'\0' | b'\n' | b'\r'))
            .unwrap_or(reference.len());
        if reference_end == 0 {
            return Err("reference packet has an empty reference name".to_string());
        }
        if !matches!(oid.len(), 40 | 64) || !oid.iter().all(u8::is_ascii_hexdigit) {
            return Err("reference packet has an invalid object ID".to_string());
        }
        if &reference[..reference_end] != b"HEAD" {
            continue;
        }
        if oid.len() == 64 {
            return Err("remote HEAD uses unsupported SHA-256 object IDs".to_string());
        }
        if oid.iter().all(|byte| *byte == b'0') {
            return Err("remote HEAD has the all-zero object ID".to_string());
        }
        let oid = std::str::from_utf8(oid)
            .ok()
            .ok_or_else(|| "remote HEAD is not a SHA-1 object ID".to_string())?;
        let oid = oid.to_ascii_lowercase();
        if let Some(previous) = head.replace(oid.clone()) {
            return Err(if previous == oid {
                "duplicate HEAD reference".to_string()
            } else {
                "conflicting HEAD references".to_string()
            });
        }
    }
    if !saw_service_announcement {
        return Err("missing git-upload-pack service announcement".to_string());
    }
    if !saw_terminal_flush {
        return Err("advertisement is missing its terminal flush packet".to_string());
    }
    Ok(head)
}
