//! OneBot v11 CQ code escaping, unescaping, parsing, and formatting.
//!
//! Unescaping is strictly single-pass so `&amp;#91;` unescapes once to `&#91;`
//! and is never double-unescaped to `[`.

use crate::types::Ob11Segment;
use serde_json::{Map, Value};

/// Escape plain text content outside CQ tags (`&`, `[`, `]`).
pub fn escape_cq_text(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '[' => out.push_str("&#91;"),
            ']' => out.push_str("&#93;"),
            _ => out.push(ch),
        }
    }
    out
}

/// Escape a CQ tag parameter value (`&`, `[`, `]`, `,`).
pub fn escape_cq_param(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '[' => out.push_str("&#91;"),
            ']' => out.push_str("&#93;"),
            ',' => out.push_str("&#44;"),
            _ => out.push(ch),
        }
    }
    out
}

/// Single-pass unescape for CQ code text and parameter values.
///
/// Unescapes `&amp;`, `&#91;`, `&#93;`, and `&#44;` in one scan so that
/// `&amp;#91;` becomes `&#91;` rather than `[`.
pub fn unescape_cq(s: &str) -> String {
    unescape_cq_inner(s, true)
}

/// Single-pass unescape for plain text outside CQ tags (`&amp;`, `&#91;`, `&#93;`).
pub fn unescape_cq_text(s: &str) -> String {
    unescape_cq_inner(s, false)
}

fn unescape_cq_inner(s: &str, include_comma: bool) -> String {
    let mut out = String::with_capacity(s.len());
    let bytes = s.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'&' {
            let rest = &s[i..];
            if rest.starts_with("&amp;") {
                out.push('&');
                i += 5;
                continue;
            }
            if rest.starts_with("&#91;") {
                out.push('[');
                i += 5;
                continue;
            }
            if rest.starts_with("&#93;") {
                out.push(']');
                i += 5;
                continue;
            }
            if include_comma && rest.starts_with("&#44;") {
                out.push(',');
                i += 5;
                continue;
            }
        }
        let ch = s[i..].chars().next().expect("valid utf-8 boundary");
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

fn is_valid_cq_type_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'.' || b == b'_' || b == b'-'
}

/// Attempt to parse a `[CQ:type,k=v,...]` tag starting at index `0` of `input`.
/// Returns `(segment, byte_len)` if a valid tag starts here.
fn parse_tag_at(input: &str) -> Option<(Ob11Segment, usize)> {
    if !input.starts_with("[CQ:") {
        return None;
    }
    let after_prefix = &input[4..];
    let bytes = after_prefix.as_bytes();
    let mut type_end = 0;
    while type_end < bytes.len() && is_valid_cq_type_byte(bytes[type_end]) {
        type_end += 1;
    }
    if type_end == 0 || type_end >= bytes.len() {
        return None;
    }
    let seg_type = &after_prefix[..type_end];
    let close_offset = match bytes[type_end] {
        b']' => type_end,
        b',' => {
            let mut idx = type_end;
            loop {
                match bytes.get(idx) {
                    Some(b']') => break idx,
                    Some(_) => idx += 1,
                    None => return None,
                }
            }
        }
        _ => return None,
    };

    let raw_params = &after_prefix[type_end..close_offset];
    let mut data = Map::new();
    if let Some(stripped) = raw_params.strip_prefix(',') {
        for pair in stripped.split(',') {
            if let Some(eq_idx) = pair.find('=') {
                let key = pair[..eq_idx].trim();
                let value = unescape_cq_inner(&pair[eq_idx + 1..], true);
                if !key.is_empty() {
                    data.insert(key.to_string(), Value::String(value));
                }
            }
        }
    }

    let consumed = 4 + close_offset + 1;
    Some((
        Ob11Segment {
            seg_type: seg_type.to_string(),
            data: Value::Object(data),
        },
        consumed,
    ))
}

/// Parse an OneBot v11 CQ code string into a list of segments.
///
/// Plain text segments are unescaped once (without re-matching CQ tags),
/// literal brackets without valid CQ syntax stay as text, and empty text
/// segments are omitted.
pub fn parse_cq_code(raw: &str) -> Vec<Ob11Segment> {
    let mut segments = Vec::new();
    let mut text_start = 0;
    let mut i = 0;
    let bytes = raw.as_bytes();

    while i < bytes.len() {
        if bytes[i] == b'['
            && let Some((seg, consumed)) = parse_tag_at(&raw[i..])
        {
            if i > text_start {
                let text = unescape_cq_inner(&raw[text_start..i], false);
                if !text.is_empty() {
                    segments.push(Ob11Segment::text(text));
                }
            }
            segments.push(seg);
            i += consumed;
            text_start = i;
            continue;
        }
        let ch = raw[i..].chars().next().expect("valid utf-8 boundary");
        i += ch.len_utf8();
    }

    if text_start < raw.len() {
        let text = unescape_cq_inner(&raw[text_start..], false);
        if !text.is_empty() {
            segments.push(Ob11Segment::text(text));
        }
    }

    segments
}

/// Format a slice of OneBot v11 segments back into a CQ code string.
pub fn format_cq_code(segments: &[Ob11Segment]) -> String {
    let mut out = String::new();
    for seg in segments {
        if seg.seg_type == "text" {
            if let Some(text) = seg.data.get("text").and_then(Value::as_str) {
                out.push_str(&escape_cq_text(text));
            }
            continue;
        }
        out.push_str("[CQ:");
        out.push_str(&seg.seg_type);
        if let Some(obj) = seg.data.as_object() {
            let mut keys: Vec<&String> = obj.keys().collect();
            keys.sort();
            for key in keys {
                let val = match &obj[key] {
                    Value::String(s) => s.clone(),
                    Value::Null => continue,
                    other => other.to_string(),
                };
                out.push(',');
                out.push_str(key);
                out.push('=');
                out.push_str(&escape_cq_param(&val));
            }
        }
        out.push(']');
    }
    out
}
