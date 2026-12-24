use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use serde_json::Value;

use crate::{PhiliaError, Result};

/// Returns the first element of `a` that is also present in `b`, preserving `a`'s priority order.
pub fn find_arrays<'a, T: PartialEq>(a: &'a [T], b: &[T]) -> Option<&'a T> {
    a.iter().find(|item| b.contains(item))
}

/// Strictly decodes `bytes` as UTF-8, returning an error if the byte slice is invalid UTF-8.
pub fn string_or_buffer(bytes: &[u8]) -> Result<String> {
    std::str::from_utf8(bytes)
        .map(|s| s.to_string())
        .map_err(|e| PhiliaError::new("DecodeError", format!("Invalid UTF-8 bytes: {e}")))
}

/// Decodes `bytes` as UTF-8, replacing invalid byte sequences with the Unicode replacement character.
pub fn string_or_buffer_lossy(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

/// Decodes `bytes` as UTF-8 if valid; otherwise encodes them as a `base64://...` string.
///
/// Mirrors `StringOrBuffer(data, true)` from `src/util/index.ts`.
pub fn string_or_buffer_or_base64(bytes: &[u8]) -> String {
    match std::str::from_utf8(bytes) {
        Ok(s) => s.to_string(),
        Err(_) => format!("base64://{}", BASE64_STANDARD.encode(bytes)),
    }
}

/// Loads raw bytes from `base64://...`, `http://...`, `https://...`, `file://...`, or a local path.
pub async fn to_bytes(source: &str) -> Result<Vec<u8>> {
    if let Some(encoded) = source.strip_prefix("base64://") {
        let cleaned: String = encoded.chars().filter(|c| !c.is_whitespace()).collect();
        return BASE64_STANDARD
            .decode(cleaned)
            .map_err(|e| PhiliaError::new("DecodeError", format!("Invalid base64 data: {e}")));
    }

    if source.starts_with("http://") || source.starts_with("https://") {
        let response = reqwest::get(source)
            .await
            .map_err(|e| PhiliaError::new("NetworkError", format!("HTTP request failed: {e}")))?;
        let response = response
            .error_for_status()
            .map_err(|e| PhiliaError::new("NetworkError", format!("HTTP error status: {e}")))?;
        let bytes = response.bytes().await.map_err(|e| {
            PhiliaError::new("NetworkError", format!("Failed to read HTTP body: {e}"))
        })?;
        return Ok(bytes.to_vec());
    }

    let file_path = file_uri_to_path(source);

    tokio::fs::read(&file_path).await.map_err(|e| {
        PhiliaError::new(
            "IoError",
            format!("Failed to read file {}: {e}", file_path.display()),
        )
    })
}

/// Returns `true` if `sub` is a subset of `full` (matching `isSubObj` semantics in `src/util/index.ts`).
///
/// Uses a default recursion depth of `1` for nested objects, matching the TypeScript default;
/// use [`is_sub_value_with_depth`] to specify a deeper recursion limit.
pub fn is_sub_value(sub: &Value, full: &Value) -> bool {
    is_sub_value_with_depth(sub, full, 1)
}

/// Returns `true` if `sub` is a subset of `full` up to `max_depth` nested levels.
pub fn is_sub_value_with_depth(sub: &Value, full: &Value, max_depth: usize) -> bool {
    if max_depth == 0 {
        return false;
    }
    match (sub, full) {
        (Value::Object(sub_map), Value::Object(full_map)) => {
            for (k, v) in sub_map {
                if v.is_null() {
                    continue;
                }
                match full_map.get(k) {
                    Some(other) if v == other => continue,
                    Some(other) if v.is_object() && other.is_object() => {
                        if !is_sub_value_with_depth(v, other, max_depth - 1) {
                            return false;
                        }
                    }
                    _ => return false,
                }
            }
            true
        }
        (a, b) => a == b,
    }
}

/// Returns `true` if `a` and `b` are structurally equal JSON values (matching `isEqualObj`).
pub fn is_equal_value(a: &Value, b: &Value) -> bool {
    a == b
}

/// Returns `true` if `a` and `b` are equal up to `max_depth` nested object levels.
pub fn is_equal_value_with_depth(a: &Value, b: &Value, max_depth: usize) -> bool {
    if max_depth == 0 {
        return false;
    }
    match (a, b) {
        (Value::Object(a_map), Value::Object(b_map)) => {
            if a_map.len() != b_map.len() {
                return false;
            }
            for (k, v) in a_map {
                match b_map.get(k) {
                    Some(other) if v == other => continue,
                    Some(other) if v.is_object() && other.is_object() => {
                        if !is_equal_value_with_depth(v, other, max_depth - 1) {
                            return false;
                        }
                    }
                    _ => return false,
                }
            }
            true
        }
        (x, y) => x == y,
    }
}

/// Returns the current Unix timestamp in whole seconds.
pub fn unix_timestamp_sec() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

/// Returns the current Unix timestamp in milliseconds.
pub fn unix_timestamp_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// Formats a UTC Unix timestamp in milliseconds as `YYYY-MM-DD`.
pub fn format_date(timestamp_ms: i64) -> String {
    let days = timestamp_ms.div_euclid(86_400_000);
    let (year, month, day) = civil_from_days(days);
    format!("{year:04}-{month:02}-{day:02}")
}

/// Formats a UTC Unix timestamp in milliseconds as `HH:MM:SS.SSS`.
pub fn format_time(timestamp_ms: i64) -> String {
    let day_ms = timestamp_ms.rem_euclid(86_400_000);
    let hour = day_ms / 3_600_000;
    let minute = (day_ms % 3_600_000) / 60_000;
    let second = (day_ms % 60_000) / 1_000;
    let millis = day_ms % 1_000;
    format!("{hour:02}:{minute:02}:{second:02}.{millis:03}")
}

/// Formats a UTC Unix timestamp in milliseconds as `YYYY-MM-DD HH:MM:SS.SSS`.
pub fn format_datetime(timestamp_ms: i64) -> String {
    format!(
        "{} {}",
        format_date(timestamp_ms),
        format_time(timestamp_ms)
    )
}

/// Converts days since 1970-01-01 to `(year, month, day)` in the proleptic Gregorian calendar.
///
/// Algorithm adapted from Howard Hinnant's `civil_from_days`.
fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64; // [0, 146096]
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365; // [0, 399]
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100); // [0, 365]
    let mp = (5 * doy + 2) / 153; // [0, 11]
    let d = doy - (153 * mp + 2) / 5 + 1; // [1, 31]
    let m = if mp < 10 { mp + 3 } else { mp - 9 }; // [1, 12]
    let y = if m <= 2 { y + 1 } else { y };
    (y, m as u32, d as u32)
}

/// Converts a `file://` URI (RFC 8089 `file:///C:/...`, `file://localhost/...`,
/// percent-encoded paths, or informal `file://C:\...` / `file:///tmp/...`) or a
/// plain filesystem path string into a [`PathBuf`].
pub fn file_uri_to_path(uri_or_path: &str) -> PathBuf {
    let Some(rest) = uri_or_path.strip_prefix("file://") else {
        return PathBuf::from(uri_or_path);
    };

    if let Ok(url) = url::Url::parse(uri_or_path)
        && let Ok(path) = url.to_file_path()
    {
        return path;
    }

    #[cfg(windows)]
    {
        let rest = if let Some(stripped) = rest.strip_prefix('/') {
            let b = stripped.as_bytes();
            if b.len() >= 2 && b[0].is_ascii_alphabetic() && b[1] == b':' {
                stripped
            } else {
                rest
            }
        } else {
            rest
        };
        PathBuf::from(rest)
    }

    #[cfg(not(windows))]
    {
        PathBuf::from(rest)
    }
}

/// Converts an absolute filesystem [`Path`] into an RFC 8089 `file://` URI string.
pub fn path_to_file_uri(path: &Path) -> Option<String> {
    url::Url::from_file_path(path).ok().map(|u| u.into())
}

/// Resolves a project subdirectory path `<root>/Project/<kind>`.
pub fn get_project_dir(root: &Path, kind: &str) -> PathBuf {
    root.join("Project").join(kind)
}

/// Truncates `s` to at most `max_chars` Unicode scalar values, appending a summary of remaining characters.
pub fn truncate_log(s: &str, max_chars: usize) -> String {
    let total = s.chars().count();
    if total <= max_chars {
        return s.to_string();
    }
    let prefix: String = s.chars().take(max_chars).collect();
    let remaining = total - max_chars;
    format!("{prefix}... {remaining} more characters")
}
