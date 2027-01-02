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

#[cfg(any(
  target_vendor = "apple",
  target_os = "freebsd",
  target_os = "openbsd",
  target_os = "netbsd",
  target_os = "dragonfly"
))]
pub const MAX_UNIX_SOCKET_PATH_LEN: usize = 103;

#[cfg(all(
  unix,
  not(any(
    target_vendor = "apple",
    target_os = "freebsd",
    target_os = "openbsd",
    target_os = "netbsd",
    target_os = "dragonfly"
  ))
))]
pub const MAX_UNIX_SOCKET_PATH_LEN: usize = 107;

/// Canonicalize the deepest existing ancestor directory of `path` while preserving any
/// non-existent trailing components (normalizing e.g. `/var/folders/...` to
/// `/private/var/folders/...` on macOS so parent and child processes agree on the exact path).
#[cfg(unix)]
pub fn canonicalize_existing_ancestor(path: &Path) -> PathBuf {
  let mut tail = Vec::new();
  let mut cur = path;
  loop {
    if let Ok(canon) = std::fs::canonicalize(cur) {
      let mut out = canon;
      for part in tail.into_iter().rev() {
        out.push(part);
      }
      return out;
    }
    let Some(name) = cur.file_name() else {
      return path.to_path_buf();
    };
    tail.push(name.to_os_string());
    let Some(parent) = cur.parent() else {
      return path.to_path_buf();
    };
    cur = parent;
  }
}

#[cfg(unix)]
pub fn resolve_unix_socket_path(path: &str) -> PathBuf {
  let resolved = resolve_ipc_path(path);
  #[cfg(not(target_os = "linux"))]
  {
    canonicalize_existing_ancestor(&resolved)
  }
  #[cfg(target_os = "linux")]
  {
    resolved
  }
}

/// Return the filesystem path to bind or connect for a Unix domain socket.
///
/// Paths within `MAX_UNIX_SOCKET_PATH_LEN` (`103` on Apple/BSD, `107` on Linux) are used
/// directly for full compatibility with `TRSSo/Philia`. Overlong paths deterministically map
/// to `/tmp/philia-ipc-<sha256_hex_24>.sock` (`45` bytes) so `bind`/`connect` never fail with `SUN_LEN`.
#[cfg(unix)]
pub fn unix_socket_bind_path(resolved: &Path) -> PathBuf {
  use sha2::{Digest, Sha256};
  use std::os::unix::ffi::OsStrExt;

  let canonical = canonicalize_existing_ancestor(resolved);
  if resolved.as_os_str().as_bytes().len() <= MAX_UNIX_SOCKET_PATH_LEN
    && canonical.as_os_str().as_bytes().len() <= MAX_UNIX_SOCKET_PATH_LEN
  {
    return canonical;
  }
  let digest = Sha256::digest(canonical.as_os_str().as_bytes());
  let mut hex = String::with_capacity(24);
  for b in &digest[..12] {
    use std::fmt::Write as _;
    let _ = write!(hex, "{b:02x}");
  }
  let tmp_base = canonicalize_existing_ancestor(Path::new("/tmp"));
  let candidate = tmp_base.join(format!("philia-ipc-{hex}.sock"));
  if candidate.as_os_str().as_bytes().len() <= MAX_UNIX_SOCKET_PATH_LEN {
    candidate
  } else {
    PathBuf::from(format!("/tmp/philia-ipc-{hex}.sock"))
  }
}

#[cfg(unix)]
#[derive(Debug, Clone)]
pub struct BoundUnixSocket {
  pub path: PathBuf,
  pub dev: u64,
  pub ino: u64,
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

/// Probe an existing Unix socket path before binding.
///
/// Refuses to unlink non-socket files or sockets owned by a live listener (`AddrInUse`).
/// Only unlinks genuinely stale (`ConnectionRefused` / `NotFound`) socket files.
#[cfg(unix)]
pub async fn prepare_unix_socket_bind(socket_path: &Path) -> Result<()> {
  use std::io::ErrorKind;
  use std::os::unix::fs::FileTypeExt;
  use std::time::Duration;

  let meta = match std::fs::symlink_metadata(socket_path) {
    Ok(m) => m,
    Err(err) if err.kind() == ErrorKind::NotFound => return Ok(()),
    Err(err) => {
      return Err(PhiliaError::new(
        "BindError",
        format!("Failed to stat {}: {err}", socket_path.display()),
      ));
    }
  };
  if !meta.file_type().is_socket() {
    return Err(PhiliaError::new(
      "BindError",
      format!(
        "Refusing to unlink non-socket file: {}",
        socket_path.display()
      ),
    ));
  }

  match tokio::time::timeout(
    Duration::from_millis(150),
    tokio::net::UnixStream::connect(socket_path),
  )
  .await
  {
    Ok(Ok(_stream)) => Err(PhiliaError::new(
      "BindError",
      format!(
        "Unix socket already in use (AddrInUse): {}",
        socket_path.display()
      ),
    )),
    Err(_elapsed) => Err(PhiliaError::new(
      "BindError",
      format!(
        "Unix socket appears live/busy (AddrInUse): {}",
        socket_path.display()
      ),
    )),
    Ok(Err(err))
      if matches!(
        err.kind(),
        ErrorKind::ConnectionRefused | ErrorKind::NotFound
      ) =>
    {
      match std::fs::remove_file(socket_path) {
        Ok(()) => Ok(()),
        Err(rm_err) if rm_err.kind() == ErrorKind::NotFound => Ok(()),
        Err(rm_err) => Err(PhiliaError::new(
          "BindError",
          format!(
            "Failed to remove stale Unix socket {}: {rm_err}",
            socket_path.display()
          ),
        )),
      }
    }
    Ok(Err(err)) => Err(PhiliaError::new(
      "BindError",
      format!(
        "Failed to probe existing Unix socket {}: {err}",
        socket_path.display()
      ),
    )),
  }
}

/// Capture `(path, dev, ino)` immediately after `UnixListener::bind` succeeds.
#[cfg(unix)]
pub fn capture_bound_unix_socket(socket_path: &Path) -> Option<BoundUnixSocket> {
  use std::os::unix::fs::{FileTypeExt, MetadataExt};
  let meta = std::fs::symlink_metadata(socket_path).ok()?;
  if !meta.file_type().is_socket() {
    return None;
  }
  Some(BoundUnixSocket {
    path: socket_path.to_path_buf(),
    dev: meta.dev(),
    ino: meta.ino(),
  })
}

/// Remove the bound Unix socket file exactly once, and ONLY if its `(st_dev, st_ino)` still
/// matches the socket created by this server instance.
#[cfg(unix)]
pub fn cleanup_bound_unix_socket(slot: &std::sync::Mutex<Option<BoundUnixSocket>>) {
  use std::os::unix::fs::{FileTypeExt, MetadataExt};
  let Some(bound) = slot.lock().ok().and_then(|mut g| g.take()) else {
    return;
  };
  if let Ok(meta) = std::fs::symlink_metadata(&bound.path)
    && meta.file_type().is_socket()
    && meta.dev() == bound.dev
    && meta.ino() == bound.ino
  {
    let _ = std::fs::remove_file(&bound.path);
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
