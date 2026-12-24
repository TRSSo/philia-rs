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

/// Lexically normalize `.` and `..` components without requiring filesystem existence,
/// matching Node.js `Path.resolve(path)` semantics for cross-TS/RS abstract UDS and Named Pipes.
pub fn normalize_lexical_path(path: &Path) -> PathBuf {
  let mut out = PathBuf::new();
  for comp in path.components() {
    match comp {
      Component::Prefix(p) => out.push(p.as_os_str()),
      Component::RootDir => out.push(comp.as_os_str()),
      Component::CurDir => {}
      Component::ParentDir => {
        let can_pop = matches!(out.components().next_back(), Some(Component::Normal(_)));
        if can_pop {
          out.pop();
        }
      }
      Component::Normal(seg) => out.push(seg),
    }
  }
  if out.as_os_str().is_empty() {
    PathBuf::from(".")
  } else {
    out
  }
}

/// Resolve a local IPC path (stripping optional `file://` or leading `\0`) against `current_dir()`
/// with full lexical normalization matching TypeScript `Path.resolve(path)`.
pub fn resolve_ipc_path(path: &str) -> PathBuf {
  let no_nul = path.strip_prefix('\0').unwrap_or(path);
  let trimmed = no_nul
    .strip_prefix("file://")
    .or_else(|| no_nul.strip_prefix("unix://"))
    .unwrap_or(no_nul);
  let p = Path::new(trimmed);
  let joined = if p.is_absolute() {
    p.to_path_buf()
  } else {
    std::env::current_dir().unwrap_or_default().join(p)
  };
  normalize_lexical_path(&joined)
}

#[cfg(unix)]
pub fn resolve_unix_socket_path(path: &str) -> PathBuf {
  resolve_ipc_path(path)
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

#[cfg(windows)]
pub fn resolve_windows_pipe_path(path: &str) -> String {
  if path.starts_with(r"\\?\pipe\") || path.starts_with(r"\\.\pipe\") {
    return path.to_string();
  }
  let resolved = resolve_ipc_path(path);
  format!(r"\\?\pipe\{}", resolved.to_string_lossy())
}
