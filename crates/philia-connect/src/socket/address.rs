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
        let (h, tail) = after_open.split_once(']').ok_or_else(|| {
            PhiliaError::new("AddressError", format!("Invalid TCP address: {path}"))
        })?;
        let p = tail.strip_prefix(':').ok_or_else(|| {
            PhiliaError::new("AddressError", format!("Invalid TCP address: {path}"))
        })?;
        (h.to_string(), p)
    } else {
        let (h, p) = rest.split_once(':').ok_or_else(|| {
            PhiliaError::new("AddressError", format!("Invalid TCP address: {path}"))
        })?;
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

#[cfg(unix)]
pub fn resolve_unix_socket_path(path: &str) -> std::path::PathBuf {
    let p = std::path::Path::new(path);

    if p.is_absolute() {
        p.to_path_buf()
    } else {
        std::env::current_dir().unwrap_or_default().join(p)
    }
}
