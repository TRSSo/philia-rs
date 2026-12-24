use std::path::{Component, Path, PathBuf};

use philia_util::{PhiliaError, Result};

/// Parse a Philia TCP address (`tcp://host:port`, `tcp://[::1]:port`, `tcp://:port`).
pub fn parse_tcp_address(path: &str) -> Result<(String, u16)> {
  let rest = path
    .strip_prefix("tcp://")
    .ok_or_else(|| PhiliaError::new("AddressError", format!("Invalid TCP address: {path}")))?;

  if rest.is_empty() || rest.contains('/') || rest.contains('?') || rest.contains('#') {
    return Err(PhiliaError::new(
      "AddressError",
      format!("Invalid TCP address: {path}"),
    ));
  }

  let (host, port_str) = if let Some(after_open) = rest.strip_prefix('[') {
    let (h, tail) = after_open
      .split_once(']')
      .ok_or_else(|| PhiliaError::new("AddressError", format!("Invalid TCP address: {path}")))?;
    let p = tail
      .strip_prefix(':')
      .ok_or_else(|| PhiliaError::new("AddressError", format!("Invalid TCP address: {path}")))?;
    (h.to_string(), p)
  } else {
    let (h, p) = rest
      .split_once(':')
      .ok_or_else(|| PhiliaError::new("AddressError", format!("Invalid TCP address: {path}")))?;
    if h.contains('[') || h.contains(']') || h.contains(':') {
      return Err(PhiliaError::new(
        "AddressError",
        format!("Invalid TCP address: {path}"),
      ));
    }
    (h.to_string(), p)
  };

  if port_str.is_empty() || !port_str.bytes().all(|b| b.is_ascii_digit()) {
    return Err(PhiliaError::new(
      "AddressError",
      format!("Invalid TCP port: {port_str}"),
    ));
  }
  let port: u16 = port_str
    .parse()
    .map_err(|_| PhiliaError::new("AddressError", format!("Invalid TCP port: {port_str}")))?;
  Ok((host, port))
}

/// Pure string-based Windows lexical path normalizer (`path.win32.resolve` semantics),
/// handling drive letters (`C:\` / `c:/`), UNC paths (`\\server\share\...`), mixed `/` and `\`
/// separators, `.` / `..` segments, and trailing slashes identically across all host platforms.
pub fn normalize_windows_lexical_str(raw: &str) -> String {
  let replaced = raw.replace('/', "\\");
  let bytes = replaced.as_bytes();

  let (prefix, rest, rooted) = if let Some(after_unc) = replaced.strip_prefix(r"\\") {
    if after_unc.starts_with(r"?\") || after_unc.starts_with(r".\") {
      return replaced;
    }
    let mut parts = after_unc.splitn(3, '\\');
    let server = parts.next().unwrap_or("");
    let share = parts.next().unwrap_or("");
    let tail = parts.next().unwrap_or("");
    if !server.is_empty() && !share.is_empty() {
      (format!(r"\\{server}\{share}"), tail, true)
    } else if !server.is_empty() {
      (format!(r"\\{server}"), "", true)
    } else {
      (String::new(), after_unc, true)
    }
  } else if bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' {
    let drive = format!("{}:", bytes[0] as char);
    let after_drive = &replaced[2..];
    if let Some(stripped) = after_drive.strip_prefix('\\') {
      (drive, stripped, true)
    } else {
      (drive, after_drive, false)
    }
  } else if let Some(stripped) = replaced.strip_prefix('\\') {
    (String::new(), stripped, true)
  } else {
    (String::new(), replaced.as_str(), false)
  };

  let mut segments: Vec<&str> = Vec::new();
  for seg in rest.split('\\') {
    if seg.is_empty() || seg == "." {
      continue;
    }
    if seg == ".." {
      if let Some(last) = segments.last().copied()
        && last != ".."
      {
        segments.pop();
        continue;
      }
      if !rooted {
        segments.push("..");
      }
    } else {
      segments.push(seg);
    }
  }

  let joined = segments.join("\\");
  if rooted {
    if prefix.starts_with(r"\\") {
      if joined.is_empty() {
        format!(r"{prefix}\")
      } else {
        format!(r"{prefix}\{joined}")
      }
    } else if joined.is_empty() {
      format!(r"{prefix}\")
    } else {
      format!(r"{prefix}\{joined}")
    }
  } else if !prefix.is_empty() {
    if joined.is_empty() {
      prefix
    } else {
      format!("{prefix}{joined}")
    }
  } else if joined.is_empty() {
    ".".to_string()
  } else {
    joined
  }
}

/// Format an already-resolved or raw path into a Windows Named Pipe address matching
/// Node.js `Philia` (`\\?\pipe\<Path.resolve(path)>`).
pub fn format_windows_named_pipe(resolved_win_path: &str) -> String {
  if resolved_win_path.starts_with(r"\\?\pipe\") || resolved_win_path.starts_with(r"\\.\pipe\") {
    return resolved_win_path.to_string();
  }
  let normalized = normalize_windows_lexical_str(resolved_win_path);
  let trimmed = if let Some(unc_body) = normalized.strip_prefix(r"\\") {
    unc_body.trim_end_matches('\\')
  } else {
    let bytes = normalized.as_bytes();
    if bytes.len() == 3 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' && bytes[2] == b'\\' {
      normalized.as_str()
    } else {
      normalized.trim_end_matches('\\')
    }
  };
  format!(r"\\?\pipe\{trimmed}")
}

/// Returns `true` if `raw` (ignoring an optional leading `\0`) begins with `unix://` (ASCII case-insensitive).
pub fn has_unix_uri_scheme(raw: &str) -> bool {
  let no_nul = raw.strip_prefix('\0').unwrap_or(raw);
  no_nul
    .get(..7)
    .is_some_and(|head| head.eq_ignore_ascii_case("unix://"))
}

fn format_drive_uri_body(drive: &str, windows_style: bool) -> String {
  if drive.len() == 2 {
    if windows_style {
      format!(r"{drive}\")
    } else {
      format!("{drive}/")
    }
  } else if windows_style {
    drive.replace('/', "\\")
  } else {
    drive.replace('\\', "/")
  }
}

/// Strip `unix://` or `file://` URI scheme (and optional leading `\0`) from an IPC target string
/// with UTF-8 percent-decoding, formatting Windows drive (`C:\...`) and UNC (`\\server\share\...`)
/// paths according to `windows_style`.
pub fn decode_ipc_uri_str(raw: &str, windows_style: bool) -> String {
  let no_nul = raw.strip_prefix('\0').unwrap_or(raw);
  if has_unix_uri_scheme(no_nul) {
    let rest = &no_nul[7..];
    if rest.is_empty() {
      return String::new();
    }
    if (rest.starts_with("//") && !rest.starts_with("///")) || rest.starts_with(r"\\") {
      let decoded = philia_util::percent_decode_utf8(&rest[2..]);
      let trimmed = decoded.trim_start_matches(['/', '\\']);
      if trimmed.is_empty() {
        return "/".to_string();
      }
      return if windows_style {
        format!(r"\\{}", trimmed.replace('/', "\\"))
      } else {
        format!("//{}", trimmed.replace('\\', "/"))
      };
    }

    let after_host = if rest
      .get(..9)
      .is_some_and(|head| head.eq_ignore_ascii_case("localhost"))
    {
      let after_local = &rest[9..];
      if after_local.is_empty() {
        return "/".to_string();
      }
      if after_local.starts_with('/') || after_local.starts_with('\\') {
        after_local
      } else {
        rest
      }
    } else {
      rest
    };

    let decoded = philia_util::percent_decode_utf8(after_host);
    if (decoded.starts_with('/') || decoded.starts_with('\\'))
      && philia_util::has_windows_drive_prefix(&decoded[1..])
    {
      return format_drive_uri_body(&decoded[1..], windows_style);
    }
    if philia_util::has_windows_drive_prefix(&decoded) {
      return format_drive_uri_body(&decoded, windows_style);
    }
    return decoded;
  }

  if no_nul
    .get(..7)
    .is_some_and(|head| head.eq_ignore_ascii_case("file://"))
  {
    return philia_util::decode_file_uri_str(no_nul, windows_style);
  }

  no_nul.to_string()
}

/// Strip `unix://` or `file://` URI scheme from an IPC target string, properly decoding
/// percent-encoded UTF-8 sequences, RFC 8089 `file:///C:/...` and `unix:///C:/...` drive-letter
/// paths, UNC paths (`file://server/share/...`), and drive-less POSIX paths (`file:///tmp/...`).
pub fn strip_ipc_uri_prefix(raw: &str) -> PathBuf {
  PathBuf::from(decode_ipc_uri_str(raw, cfg!(windows)))
}

/// Lexically normalize `.` and `..` components without requiring filesystem existence,
/// matching Node.js `Path.resolve(path)` semantics for cross-TS/RS abstract UDS and Named Pipes.
pub fn normalize_lexical_path(path: &Path) -> PathBuf {
  #[cfg(windows)]
  {
    if let Some(s) = path.to_str() {
      return PathBuf::from(normalize_windows_lexical_str(s));
    }
  }

  let mut out = PathBuf::new();
  for comp in path.components() {
    match comp {
      Component::Prefix(p) => out.push(p.as_os_str()),
      Component::RootDir => out.push(comp.as_os_str()),
      Component::CurDir => {}
      Component::ParentDir => match out.components().next_back() {
        Some(Component::Normal(_)) => {
          out.pop();
        }
        Some(Component::RootDir | Component::Prefix(_)) => {}
        _ => out.push(".."),
      },
      Component::Normal(seg) => out.push(seg),
    }
  }
  if out.as_os_str().is_empty() {
    PathBuf::from(".")
  } else {
    out
  }
}

/// Resolve a local IPC path (stripping optional `file://`, `unix://`, or leading `\0`) against
/// `current_dir()` with full lexical normalization matching TypeScript `Path.resolve(path)`.
pub fn resolve_ipc_path(path: &str) -> PathBuf {
  #[cfg(windows)]
  {
    if path.starts_with(r"\\?\pipe\") || path.starts_with(r"\\.\pipe\") {
      return PathBuf::from(path);
    }
  }
  let p = strip_ipc_uri_prefix(path);
  let joined = if p.is_absolute() {
    p
  } else {
    std::env::current_dir().unwrap_or_default().join(p)
  };
  normalize_lexical_path(&joined)
}

#[cfg(unix)]
pub fn resolve_unix_socket_path(path: &str) -> PathBuf {
  resolve_ipc_path(path)
}

/// Remove an existing Unix socket file at `socket_path` only if it is an actual `S_IFSOCK` socket
/// (never unlinking regular files or symlinks), matching TypeScript `lstatSync(path)?.isSocket()`.
#[cfg(unix)]
pub fn remove_stale_unix_socket(socket_path: &Path) {
  use std::os::unix::fs::FileTypeExt;
  if let Ok(meta) = std::fs::symlink_metadata(socket_path)
    && meta.file_type().is_socket()
  {
    let _ = std::fs::remove_file(socket_path);
  }
}

#[cfg(target_os = "linux")]
pub fn make_linux_abstract_addr(resolved: &Path) -> Result<std::os::unix::net::SocketAddr> {
  use std::os::linux::net::SocketAddrExt;
  use std::os::unix::ffi::OsStrExt;
  std::os::unix::net::SocketAddr::from_abstract_name(resolved.as_os_str().as_bytes()).map_err(|e| {
    PhiliaError::new(
      "AddressError",
      format!(
        "Invalid Linux abstract socket address {}: {e}",
        resolved.display()
      ),
    )
  })
}

pub fn resolve_windows_pipe_path(path: &str) -> String {
  if path.starts_with(r"\\?\pipe\") || path.starts_with(r"\\.\pipe\") {
    return path.to_string();
  }
  let resolved = resolve_ipc_path(path);
  format_windows_named_pipe(&resolved.to_string_lossy())
}
