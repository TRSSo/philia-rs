use std::fmt;

use regex::Regex;
use serde::{Deserialize, Serialize};

use crate::{PhiliaError, Result};

/// Parsed TCP endpoint consisting of a host string and a 16-bit port number.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct TcpEndpoint {
    pub host: String,
    pub port: u16,
}

impl fmt::Display for TcpEndpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.host.contains(':') {
            write!(f, "[{}]:{}", self.host, self.port)
        } else {
            write!(f, "{}:{}", self.host, self.port)
        }
    }
}

/// Parses a `tcp://host:port` or `tcp://[ipv6]:port` address string into a [`TcpEndpoint`].
///
/// Mirrors `src/connect/socket/address.ts`:
/// - Requires a `tcp://` prefix and explicit numeric port.
/// - Bracketed IPv6 literals (e.g. `tcp://[::1]:8080`) return the unbracketed host (`"::1"`).
/// - Rejects unbracketed IPv6 ambiguity, missing ports, trailing paths/queries/fragments,
///   non-`tcp://` schemes, and ports outside `0..=65535`.
pub fn parse_tcp_address(input: &str) -> Result<TcpEndpoint> {
    let re = Regex::new(r"^tcp://(?:\[([^\]]+)\]|([^:/?#\[\]]*)):(\d+)$")
        .map_err(|e| PhiliaError::new("InternalError", e.to_string()))?;

    let caps = re
        .captures(input)
        .ok_or_else(|| PhiliaError::new("TypeError", format!("Invalid TCP address: {input}")))?;

    let port_str = caps
        .get(3)
        .map(|m| m.as_str())
        .ok_or_else(|| PhiliaError::new("TypeError", format!("Invalid TCP address: {input}")))?;

    let port: u16 = port_str
        .parse::<u16>()
        .map_err(|_| PhiliaError::new("RangeError", format!("Invalid TCP port: {port_str}")))?;

    let host = caps
        .get(1)
        .or_else(|| caps.get(2))
        .map(|m| m.as_str().to_string())
        .unwrap_or_default();

    Ok(TcpEndpoint { host, port })
}
