use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use philia_connect::{
  ConnectOptions, MetaInfo, TimeoutConfig, parse_tcp_address,
  socket::address::{normalize_lexical_path, strip_ipc_uri_prefix},
};
use philia_util::{PhiliaError, Result, new_ulid};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Default)]
#[repr(u8)]
pub enum LoggerLevel {
  ALL = 0,
  TRACE = 1,
  DEBUG = 2,
  #[default]
  INFO = 3,
  WARN = 4,
  ERROR = 5,
  FATAL = 6,
  MARK = 7,
  OFF = 8,
}

impl LoggerLevel {
  pub const fn as_u8(self) -> u8 {
    self as u8
  }

  pub const fn from_u8(v: u8) -> Option<Self> {
    match v {
      0 => Some(Self::ALL),
      1 => Some(Self::TRACE),
      2 => Some(Self::DEBUG),
      3 => Some(Self::INFO),
      4 => Some(Self::WARN),
      5 => Some(Self::ERROR),
      6 => Some(Self::FATAL),
      7 => Some(Self::MARK),
      8 => Some(Self::OFF),
      _ => None,
    }
  }

  pub const fn as_str(self) -> &'static str {
    match self {
      Self::ALL => "ALL",
      Self::TRACE => "TRACE",
      Self::DEBUG => "DEBUG",
      Self::INFO => "INFO",
      Self::WARN => "WARN",
      Self::ERROR => "ERROR",
      Self::FATAL => "FATAL",
      Self::MARK => "MARK",
      Self::OFF => "OFF",
    }
  }

  pub fn parse_str(s: &str) -> Option<Self> {
    match s.trim().to_ascii_uppercase().as_str() {
      "ALL" => Some(Self::ALL),
      "TRACE" => Some(Self::TRACE),
      "DEBUG" => Some(Self::DEBUG),
      "INFO" => Some(Self::INFO),
      "WARN" | "WARNING" => Some(Self::WARN),
      "ERROR" => Some(Self::ERROR),
      "FATAL" => Some(Self::FATAL),
      "MARK" => Some(Self::MARK),
      "OFF" => Some(Self::OFF),
      other => other.parse::<u8>().ok().and_then(Self::from_u8),
    }
  }
}

pub fn serialize_logger_level_u8<S: Serializer>(
  level: &LoggerLevel,
  serializer: S,
) -> std::result::Result<S::Ok, S::Error> {
  serializer.serialize_u8(level.as_u8())
}

impl<'de> Deserialize<'de> for LoggerLevel {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
    let val = Value::deserialize(deserializer)?;
    match val {
      Value::Number(n) => {
        let code = n
          .as_u64()
          .and_then(|u| u8::try_from(u).ok())
          .and_then(Self::from_u8)
          .ok_or_else(|| serde::de::Error::custom(format!("invalid LoggerLevel number: {n}")))?;
        Ok(code)
      }
      Value::String(s) => Self::parse_str(&s)
        .ok_or_else(|| serde::de::Error::custom(format!("invalid LoggerLevel string: {s}"))),
      other => Err(serde::de::Error::custom(format!(
        "expected LoggerLevel string or integer 0..=8, got {other}"
      ))),
    }
  }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct LoggerConfig {
  #[serde(skip_serializing_if = "Option::is_none")]
  pub level: Option<LoggerLevel>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub max_lines: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ManagerLoggerConfig {
  #[serde(skip_serializing_if = "Option::is_none")]
  pub level: Option<LoggerLevel>,
  #[serde(default = "default_max_lines")]
  pub max_lines: usize,
}

fn default_max_lines() -> usize {
  10_000
}

impl Default for ManagerLoggerConfig {
  fn default() -> Self {
    Self {
      level: None,
      max_lines: default_max_lines(),
    }
  }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum PhiliaRpcType {
  Socket,
  WebSocket,
  Http,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum PhiliaRpcRole {
  Server,
  Client,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum PhiliaRpcPath {
  Port(u16),
  List(Vec<String>),
  Single(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HttpConfig {
  pub port: u16,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub path: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub access_token: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PhiliaRpcConfig {
  pub name: String,
  #[serde(rename = "type")]
  pub rpc_type: PhiliaRpcType,
  pub role: PhiliaRpcRole,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub path: Option<PhiliaRpcPath>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub opts: Option<Value>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub logger: Option<LoggerConfig>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub http: Option<HttpConfig>,
}

impl PhiliaRpcConfig {
  pub fn verify(&self) -> Result<()> {
    if self.name.trim().is_empty() {
      return Err(PhiliaError::new("TypeError", "Philia config name is empty"));
    }
    match self.rpc_type {
      PhiliaRpcType::Socket => match self.role {
        PhiliaRpcRole::Client => match &self.path {
          Some(PhiliaRpcPath::List(list)) => {
            if list.is_empty() || list.iter().any(|s| s.trim().is_empty()) {
              return Err(PhiliaError::new(
                "TypeError",
                "Philia Socket client path must be a non-empty string array",
              ));
            }
          }
          Some(PhiliaRpcPath::Single(s)) if !s.trim().is_empty() => {}
          _ => {
            return Err(PhiliaError::new(
              "TypeError",
              "Philia Socket client path must be a string array",
            ));
          }
        },
        PhiliaRpcRole::Server => {
          if let Some(ref p) = self.path {
            match p {
              PhiliaRpcPath::Single(s) if !s.trim().is_empty() => {}
              PhiliaRpcPath::Port(port) if *port >= 1 => {}
              _ => {
                return Err(PhiliaError::new(
                  "TypeError",
                  "Philia Socket server path must be a non-empty string",
                ));
              }
            }
          }
        }
      },
      PhiliaRpcType::WebSocket => match self.role {
        PhiliaRpcRole::Client => match &self.path {
          Some(PhiliaRpcPath::List(list)) => {
            if list.is_empty()
              || list
                .iter()
                .any(|s| s.trim().is_empty() || !is_ws_url(s.trim()))
            {
              return Err(PhiliaError::new(
                "TypeError",
                "Philia WebSocket client path must be a non-empty ws:// or wss:// URL array",
              ));
            }
          }
          Some(PhiliaRpcPath::Single(s)) if is_ws_url(s.trim()) => {}
          _ => {
            return Err(PhiliaError::new(
              "TypeError",
              "Philia WebSocket client path must be a string array",
            ));
          }
        },
        PhiliaRpcRole::Server => match &self.path {
          Some(PhiliaRpcPath::Port(port)) if *port >= 1 => {}
          Some(PhiliaRpcPath::Single(s)) if parse_host_port_addr(s).is_ok() => {}
          _ => {
            return Err(PhiliaError::new(
              "TypeError",
              "Philia WebSocket server port must be in 1..=65535",
            ));
          }
        },
      },
      PhiliaRpcType::Http => match self.role {
        PhiliaRpcRole::Client => match &self.path {
          Some(PhiliaRpcPath::List(list)) => {
            if list.is_empty()
              || list
                .iter()
                .any(|s| s.trim().is_empty() || !is_http_url(s.trim()))
            {
              return Err(PhiliaError::new(
                "TypeError",
                "Philia HTTP client path must be a non-empty http:// or https:// URL array",
              ));
            }
          }
          Some(PhiliaRpcPath::Single(s)) if is_http_url(s.trim()) => {}
          _ => {
            return Err(PhiliaError::new(
              "TypeError",
              "Philia HTTP client path must be a string array",
            ));
          }
        },
        PhiliaRpcRole::Server => match &self.path {
          Some(PhiliaRpcPath::Port(port)) if *port >= 1 => {}
          Some(PhiliaRpcPath::Single(s)) if parse_host_port_addr(s).is_ok() => {}
          _ => {
            return Err(PhiliaError::new(
              "TypeError",
              "Philia HTTP server port must be in 1..=65535",
            ));
          }
        },
      },
    }
    if let Some(ref http) = self.http
      && http.port == 0
    {
      return Err(PhiliaError::new(
        "TypeError",
        "Philia HTTP port must be in 1..=65535",
      ));
    }
    Ok(())
  }

  /// Build [`ConnectOptions`] and optional server connection `limit` from `self.opts`.
  pub fn parse_connect_options(&self, default_compress: bool) -> (ConnectOptions, Option<usize>) {
    let mut opts = ConnectOptions::default().with_compress(default_compress);
    opts.meta.name = self.name.clone();
    let mut limit = None;

    if let Some(Value::Object(map)) = &self.opts {
      if let Some(compress) = map.get("compress").and_then(Value::as_bool) {
        opts = opts.with_compress(compress);
      }
      if let Some(ack) = map.get("emit_async_ack").and_then(Value::as_bool) {
        opts = opts.with_emit_async_ack(ack);
      }
      if let Some(lim) = map.get("limit").and_then(Value::as_u64) {
        limit = usize::try_from(lim).ok().filter(|v| *v > 0);
      }
      if let Some(Value::Object(tmap)) = map.get("timeout") {
        let mut tc = TimeoutConfig::default();
        if let Some(ms) = tmap.get("send").and_then(Value::as_u64) {
          tc.send = Duration::from_millis(ms);
        }
        if let Some(ms) = tmap.get("wait").and_then(Value::as_u64) {
          tc.wait = Duration::from_millis(ms);
        }
        if let Some(ms) = tmap.get("idle").and_then(Value::as_u64) {
          tc.idle = Duration::from_millis(ms);
        }
        if let Some(retry) = tmap.get("retry").and_then(Value::as_u64) {
          tc.retry = retry as usize;
        }
        opts = opts.with_timeout(tc);
      }
      if let Some(Value::Object(mmap)) = map.get("meta") {
        let mut meta: MetaInfo = opts.meta.clone();
        if let Some(id) = mmap.get("id").and_then(Value::as_str)
          && !id.is_empty()
        {
          meta.id = id.to_string();
        }
        if let Some(name) = mmap.get("name").and_then(Value::as_str)
          && !name.is_empty()
        {
          meta.name = name.to_string();
        }
        if let Some(ver) = mmap.get("version").and_then(Value::as_u64) {
          meta.version = ver as u32;
        }
        if let Some(enc) = mmap.get("encode").and_then(Value::as_array) {
          let v: Vec<String> = enc
            .iter()
            .filter_map(|x| x.as_str().map(ToOwned::to_owned))
            .collect();
          if !v.is_empty() {
            meta.encode = v;
          }
        }
        if let Some(ver) = mmap.get("verify").and_then(Value::as_array) {
          let v: Vec<String> = ver
            .iter()
            .filter_map(|x| x.as_str().map(ToOwned::to_owned))
            .collect();
          if !v.is_empty() {
            meta.verify = v;
          }
        }
        opts = opts.with_meta(meta);
      }
    }

    (opts, limit)
  }

  /// Resolve a Socket Server listen address, defaulting omitted `path` to `<base_dir>/<name>`
  /// (matching TypeScript `Philia` `Project/{Impl|App}/<project>/<philia.name>`).
  pub fn resolve_server_socket_path(&self, base_dir: Option<&Path>) -> Result<String> {
    match &self.path {
      Some(PhiliaRpcPath::Port(p)) => Ok(format!("tcp://127.0.0.1:{p}")),
      Some(PhiliaRpcPath::Single(raw)) => Ok(resolve_local_socket_target(raw, base_dir)),
      None => Ok(resolve_local_socket_target(&self.name, base_dir)),
      _ => Err(PhiliaError::msg("invalid Socket server path")),
    }
  }

  /// Resolve Socket Client target addresses, supporting `tcp://`, `file://`, relative paths,
  /// and TypeScript `Philia` project shorthands (`Impl/<project>` or `App/<project>`).
  pub fn resolve_client_socket_paths(&self, base_dir: Option<&Path>) -> Result<Vec<String>> {
    let raw_list = match &self.path {
      Some(PhiliaRpcPath::List(list)) if !list.is_empty() => list.clone(),
      Some(PhiliaRpcPath::Single(s)) if !s.trim().is_empty() => vec![s.clone()],
      _ => return Err(PhiliaError::msg("missing Socket client target")),
    };
    Ok(
      raw_list
        .iter()
        .map(|raw| resolve_client_socket_entry(raw, &self.name, base_dir))
        .collect(),
    )
  }
}

/// Resolve a local Socket address against `base_dir` (when relative) with lexical normalization.
pub fn resolve_local_socket_target(raw: &str, base_dir: Option<&Path>) -> String {
  let trimmed = raw.trim();
  if trimmed.starts_with("tcp://")
    || trimmed.starts_with('\0')
    || trimmed.starts_with(r"\?\pipe")
    || trimmed.starts_with(r"\.\pipe")
  {
    return trimmed.to_string();
  }
  let is_explicit_unix = trimmed.starts_with("unix://");
  let unprefixed = strip_ipc_uri_prefix(trimmed);

  let abs = if unprefixed.is_absolute() {
    unprefixed
  } else if let Some(base) = base_dir {
    if base.is_absolute() {
      base.join(unprefixed)
    } else {
      std::env::current_dir()
        .unwrap_or_default()
        .join(base)
        .join(unprefixed)
    }
  } else {
    std::env::current_dir().unwrap_or_default().join(unprefixed)
  };
  let norm = normalize_lexical_path(&abs).to_string_lossy().into_owned();
  if is_explicit_unix {
    format!("unix://{norm}")
  } else {
    norm
  }
}

fn resolve_target_project_server_socket(
  target_project_dir: &Path,
  default_rpc_name: &str,
) -> String {
  if let Some(cfg_path) = resolve_project_config_file(target_project_dir)
    && let Ok(content) = std::fs::read_to_string(&cfg_path)
    && let Ok(doc) = serde_yaml_ng::from_str::<serde_yaml_ng::Value>(&content)
    && let Some(philia_val) = doc.get("philia")
  {
    if let Some(port) = philia_val
      .get("path")
      .and_then(serde_yaml_ng::Value::as_u64)
      && let Ok(p) = u16::try_from(port)
      && p >= 1
    {
      return format!("tcp://127.0.0.1:{p}");
    }
    if let Some(server_path) = philia_val
      .get("path")
      .and_then(serde_yaml_ng::Value::as_str)
      .map(str::trim)
      .filter(|s| !s.is_empty())
    {
      return resolve_local_socket_target(server_path, Some(target_project_dir));
    }
    if let Some(server_name) = philia_val
      .get("name")
      .and_then(serde_yaml_ng::Value::as_str)
      .map(str::trim)
      .filter(|s| !s.is_empty())
    {
      return resolve_local_socket_target(server_name, Some(target_project_dir));
    }
  }
  let candidate = target_project_dir.join(default_rpc_name);
  normalize_lexical_path(&candidate)
    .to_string_lossy()
    .into_owned()
}

/// Resolve a client Socket entry, handling TypeScript `Impl/<name>` / `App/<name>` (and Windows
/// `Impl\<name>` / `App\<name>`) project references (`<ProjectRoot>/{Impl|App}/<name>/<rpc_name>`)
/// in addition to `tcp://`, `unix://`, `file://`, and Windows Named Pipes.
pub fn resolve_client_socket_entry(raw: &str, rpc_name: &str, base_dir: Option<&Path>) -> String {
  let trimmed = raw.trim();
  if trimmed.starts_with("tcp://")
    || trimmed.starts_with('\0')
    || trimmed.starts_with(r"\?\pipe")
    || trimmed.starts_with(r"\.\pipe")
  {
    return trimmed.to_string();
  }
  if trimmed.starts_with("file://") || trimmed.starts_with("unix://") {
    return resolve_local_socket_target(trimmed, base_dir);
  }
  let slash_norm = trimmed.replace('\\', "/");
  if let Some((kind_dir, proj_name)) = slash_norm.split_once('/')
    && matches!(kind_dir, "Impl" | "App")
    && !proj_name.is_empty()
    && !proj_name.contains('/')
    && let Some(project_root) = find_project_root(base_dir)
  {
    let target_project_dir = project_root.join(kind_dir).join(proj_name);
    return resolve_target_project_server_socket(&target_project_dir, rpc_name);
  }
  resolve_local_socket_target(trimmed, base_dir)
}

fn find_project_root(base_dir: Option<&Path>) -> Option<PathBuf> {
  let cwd = std::env::current_dir().unwrap_or_default();
  if let Some(base) = base_dir {
    let abs_base = if base.is_absolute() {
      base.to_path_buf()
    } else {
      cwd.join(base)
    };
    let norm = normalize_lexical_path(&abs_base);
    // If base_dir is `<root>/Project/{App|Impl}/<name>`, parent is `{App|Impl}` and grandparent is `<root>/Project`.
    if let Some(kind_parent) = norm.parent()
      && matches!(
        kind_parent.file_name().and_then(|s| s.to_str()),
        Some("App" | "Impl")
      )
      && let Some(project_root) = kind_parent.parent()
    {
      return Some(project_root.to_path_buf());
    }
    if norm.join("Project").is_dir() {
      return Some(norm.join("Project"));
    }
    if norm.join("Impl").is_dir() || norm.join("App").is_dir() {
      return Some(norm);
    }
  }
  if cwd.join("Project").is_dir() {
    return Some(cwd.join("Project"));
  }
  if cwd.join("Impl").is_dir() || cwd.join("App").is_dir() {
    return Some(cwd);
  }
  None
}

pub fn parse_host_port_addr(s: &str) -> Result<SocketAddr> {
  let trimmed = s.trim();
  if let Ok(port) = trimmed.parse::<u16>() {
    if port == 0 {
      return Err(PhiliaError::new("TypeError", "port must be in 1..=65535"));
    }
    return format!("127.0.0.1:{port}")
      .parse()
      .map_err(|e| PhiliaError::new("TypeError", format!("invalid port: {e}")));
  }
  if trimmed.starts_with("tcp://") {
    let (host, port) = parse_tcp_address(trimmed)?;
    if port == 0 {
      return Err(PhiliaError::new("TypeError", "port must be in 1..=65535"));
    }
    let bind_host = if host.is_empty() { "0.0.0.0" } else { &host };
    let formatted = if bind_host.contains(':') && !bind_host.starts_with('[') {
      format!("[{bind_host}]:{port}")
    } else {
      format!("{bind_host}:{port}")
    };
    return formatted
      .parse()
      .map_err(|e| PhiliaError::new("TypeError", format!("invalid bind address: {e}")));
  }
  let addr: SocketAddr = trimmed.parse().map_err(|e| {
    PhiliaError::new(
      "TypeError",
      format!("invalid socket address '{trimmed}': {e}"),
    )
  })?;
  if addr.port() == 0 {
    return Err(PhiliaError::new("TypeError", "port must be in 1..=65535"));
  }
  Ok(addr)
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ManagerConfig {
  #[serde(default)]
  pub logger: ManagerLoggerConfig,
  pub philia: PhiliaRpcConfig,
}

impl Default for ManagerConfig {
  fn default() -> Self {
    Self {
      logger: ManagerLoggerConfig::default(),
      philia: PhiliaRpcConfig {
        name: "Philia".to_string(),
        rpc_type: PhiliaRpcType::Socket,
        role: PhiliaRpcRole::Server,
        path: Some(PhiliaRpcPath::Single("Manager".to_string())),
        opts: None,
        logger: None,
        http: None,
      },
    }
  }
}

impl ManagerConfig {
  pub fn verify(&self) -> Result<()> {
    if self.philia.role != PhiliaRpcRole::Server {
      return Err(PhiliaError::new(
        "TypeError",
        "Manager Philia RPC role must be Server",
      ));
    }
    self.philia.verify()
  }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum OneBotv11ServerType {
  #[serde(rename = "ws")]
  Ws,
  #[serde(rename = "ws-reverse")]
  WsReverse,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum ServerPath {
  Port(u16),
  Url(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OneBotv11ServerConfig {
  #[serde(rename = "type")]
  pub server_type: OneBotv11ServerType,
  pub path: ServerPath,
}

impl OneBotv11ServerConfig {
  /// Validate `server` for an `Impl/OneBotv11` project (Philia consumes upstream OneBotv11 service:
  /// `ws` = connect to upstream OneBotv11 server URL; `ws-reverse` = listen on local port for upstream).
  pub fn verify_for_impl(&self) -> Result<()> {
    match self.server_type {
      OneBotv11ServerType::Ws => match &self.path {
        ServerPath::Url(s) if !s.trim().is_empty() => Ok(()),
        _ => Err(PhiliaError::new(
          "TypeError",
          "OneBotv11 Impl ws server path must be a non-empty ws:// or wss:// URL string",
        )),
      },
      OneBotv11ServerType::WsReverse => {
        let _ = self.ws_bind_addr()?;
        Ok(())
      }
    }
  }

  /// Validate `server` for an `App/OneBotv11` project (Philia provides OneBotv11 service to downstream apps:
  /// `ws` = listen on local port as OneBotv11 server; `ws-reverse` = connect out to downstream OneBotv11 app URL).
  pub fn verify_for_app(&self) -> Result<()> {
    match self.server_type {
      OneBotv11ServerType::Ws => {
        let _ = self.ws_bind_addr()?;
        Ok(())
      }
      OneBotv11ServerType::WsReverse => match &self.path {
        ServerPath::Url(s) if !s.trim().is_empty() => Ok(()),
        _ => Err(PhiliaError::new(
          "TypeError",
          "OneBotv11 App ws-reverse server path must be a non-empty ws:// or wss:// URL string",
        )),
      },
    }
  }

  pub fn verify(&self) -> Result<()> {
    self.verify_for_impl()
  }

  pub fn ws_bind_addr(&self) -> Result<SocketAddr> {
    match &self.path {
      ServerPath::Port(port) if *port >= 1 => format!("127.0.0.1:{port}")
        .parse()
        .map_err(|e| PhiliaError::new("TypeError", format!("invalid port: {e}"))),
      ServerPath::Url(s) => parse_host_port_addr(s).map_err(|_| {
        PhiliaError::new(
          "TypeError",
          "OneBotv11 listen port must be in 1..=65535 or host:port",
        )
      }),
      _ => Err(PhiliaError::new(
        "TypeError",
        "OneBotv11 listen port must be in 1..=65535",
      )),
    }
  }

  pub fn ws_reverse_bind_addr(&self) -> Result<SocketAddr> {
    self.ws_bind_addr()
  }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OneBotv11ImplConfig {
  pub id: String,
  pub name: String,
  pub server: OneBotv11ServerConfig,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub access_token: Option<String>,
  pub philia: PhiliaRpcConfig,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub logger: Option<LoggerConfig>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub manager: Option<ManagerConfig>,
}

impl OneBotv11ImplConfig {
  pub fn verify(&self) -> Result<()> {
    self.server.verify_for_impl()?;
    self.philia.verify()?;
    if let Some(ref mgr) = self.manager {
      mgr.verify()?;
    }
    Ok(())
  }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OneBotv11AppConfig {
  pub id: String,
  pub name: String,
  pub server: OneBotv11ServerConfig,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub access_token: Option<String>,
  pub philia: PhiliaRpcConfig,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub logger: Option<LoggerConfig>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub manager: Option<ManagerConfig>,
}

impl OneBotv11AppConfig {
  pub fn verify(&self) -> Result<()> {
    self.server.verify_for_app()?;
    self.philia.verify()?;
    if let Some(ref mgr) = self.manager {
      mgr.verify()?;
    }
    Ok(())
  }
}

#[derive(Deserialize)]
#[serde(untagged)]
enum MilkyServerField {
  Url(String),
  Object {
    url: String,
    #[serde(default)]
    access_token: Option<String>,
  },
}

#[derive(Deserialize)]
struct RawMilkyImplConfig {
  id: String,
  name: String,
  server: MilkyServerField,
  #[serde(default)]
  access_token: Option<String>,
  philia: PhiliaRpcConfig,
  #[serde(default)]
  logger: Option<LoggerConfig>,
  #[serde(default)]
  manager: Option<ManagerConfig>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct MilkyImplConfig {
  pub id: String,
  pub name: String,
  pub server: String,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub access_token: Option<String>,
  pub philia: PhiliaRpcConfig,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub logger: Option<LoggerConfig>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub manager: Option<ManagerConfig>,
}

impl<'de> Deserialize<'de> for MilkyImplConfig {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
    let raw = RawMilkyImplConfig::deserialize(deserializer)?;
    let (server, nested_token) = match raw.server {
      MilkyServerField::Url(u) => (u, None),
      MilkyServerField::Object { url, access_token } => (url, access_token),
    };
    Ok(Self {
      id: raw.id,
      name: raw.name,
      server,
      access_token: raw.access_token.or(nested_token),
      philia: raw.philia,
      logger: raw.logger,
      manager: raw.manager,
    })
  }
}

impl MilkyImplConfig {
  pub fn verify(&self) -> Result<()> {
    let trimmed = self.server.trim();
    if !is_http_or_ws_url(trimmed) {
      return Err(PhiliaError::new(
        "TypeError",
        "Milky server URL must be a valid http(s):// or ws(s):// URL",
      ));
    }
    self.philia.verify()?;
    if let Some(ref mgr) = self.manager {
      mgr.verify()?;
    }
    Ok(())
  }
}

fn has_valid_authority(rest: &str) -> bool {
  let authority = rest.split('/').next().unwrap_or("");
  let host_port = authority.split('@').next_back().unwrap_or("");
  !host_port.is_empty() && !host_port.starts_with(':')
}

fn is_ws_url(s: &str) -> bool {
  if let Some(rest) = s.strip_prefix("ws://") {
    has_valid_authority(rest)
  } else if let Some(rest) = s.strip_prefix("wss://") {
    has_valid_authority(rest)
  } else {
    false
  }
}

fn is_http_url(s: &str) -> bool {
  if let Some(rest) = s.strip_prefix("http://") {
    has_valid_authority(rest)
  } else if let Some(rest) = s.strip_prefix("https://") {
    has_valid_authority(rest)
  } else {
    false
  }
}

fn is_http_or_ws_url(s: &str) -> bool {
  is_http_url(s) || is_ws_url(s)
}

/// Programmatic builders matching Philia's interactive config normalization rules.
pub struct ConfigBuilder;

impl ConfigBuilder {
  /// Trims comma-separated Socket addresses, keeping `tcp://`, `file://`, and `Impl/`/`App/`
  /// project references while normalizing bare filesystem paths to `file://<path>`.
  pub fn parse_socket_paths(input: &str) -> Result<Vec<String>> {
    let paths: Vec<String> = input
      .split(',')
      .map(str::trim)
      .filter(|s| !s.is_empty())
      .map(|s| {
        if s.starts_with("tcp://")
          || s.starts_with("file://")
          || s.starts_with("unix://")
          || s.starts_with(r"\?\pipe")
          || s.starts_with(r"\.\pipe")
        {
          s.to_string()
        } else if s.starts_with("Impl/")
          || s.starts_with("App/")
          || s.starts_with(r"Impl")
          || s.starts_with(r"App")
        {
          s.replace('\\', "/")
        } else {
          format!("file://{s}")
        }
      })
      .collect();
    if paths.is_empty() {
      return Err(PhiliaError::new(
        "TypeError",
        "socket client paths must not be empty",
      ));
    }
    Ok(paths)
  }

  /// Trims comma-separated WebSocket URLs and rejects empty or invalid entries.
  pub fn parse_ws_paths(input: &str) -> Result<Vec<String>> {
    let paths: Vec<String> = input
      .split(',')
      .map(str::trim)
      .filter(|s| !s.is_empty())
      .map(ToString::to_string)
      .collect();
    if paths.is_empty() {
      return Err(PhiliaError::new(
        "TypeError",
        "websocket client paths must not be empty",
      ));
    }
    for p in &paths {
      if !is_ws_url(p) {
        return Err(PhiliaError::new(
          "TypeError",
          format!("invalid websocket URL: {p}"),
        ));
      }
    }
    Ok(paths)
  }

  /// Trims comma-separated HTTP URLs and rejects empty or invalid entries.
  pub fn parse_http_paths(input: &str) -> Result<Vec<String>> {
    let paths: Vec<String> = input
      .split(',')
      .map(str::trim)
      .filter(|s| !s.is_empty())
      .map(ToString::to_string)
      .collect();
    if paths.is_empty() {
      return Err(PhiliaError::new(
        "TypeError",
        "http client paths must not be empty",
      ));
    }
    for p in &paths {
      if !is_http_url(p) {
        return Err(PhiliaError::new(
          "TypeError",
          format!("invalid http URL: {p}"),
        ));
      }
    }
    Ok(paths)
  }

  pub fn philia_socket_server(path: Option<&str>) -> Result<PhiliaRpcConfig> {
    let cfg = PhiliaRpcConfig {
      name: "Philia".to_string(),
      rpc_type: PhiliaRpcType::Socket,
      role: PhiliaRpcRole::Server,
      path: path.map(|p| PhiliaRpcPath::Single(p.trim().to_string())),
      opts: None,
      logger: None,
      http: None,
    };
    cfg.verify()?;
    Ok(cfg)
  }

  pub fn philia_socket_client(raw_paths: &str) -> Result<PhiliaRpcConfig> {
    let paths = Self::parse_socket_paths(raw_paths)?;
    let cfg = PhiliaRpcConfig {
      name: "Philia".to_string(),
      rpc_type: PhiliaRpcType::Socket,
      role: PhiliaRpcRole::Client,
      path: Some(PhiliaRpcPath::List(paths)),
      opts: None,
      logger: None,
      http: None,
    };
    cfg.verify()?;
    Ok(cfg)
  }

  pub fn philia_ws_server(port: u16) -> Result<PhiliaRpcConfig> {
    let cfg = PhiliaRpcConfig {
      name: "Philia".to_string(),
      rpc_type: PhiliaRpcType::WebSocket,
      role: PhiliaRpcRole::Server,
      path: Some(PhiliaRpcPath::Port(port)),
      opts: None,
      logger: None,
      http: None,
    };
    cfg.verify()?;
    Ok(cfg)
  }

  pub fn philia_ws_client(raw_paths: &str) -> Result<PhiliaRpcConfig> {
    let paths = Self::parse_ws_paths(raw_paths)?;
    let cfg = PhiliaRpcConfig {
      name: "Philia".to_string(),
      rpc_type: PhiliaRpcType::WebSocket,
      role: PhiliaRpcRole::Client,
      path: Some(PhiliaRpcPath::List(paths)),
      opts: None,
      logger: None,
      http: None,
    };
    cfg.verify()?;
    Ok(cfg)
  }

  pub fn philia_http_server(port: u16) -> Result<PhiliaRpcConfig> {
    let cfg = PhiliaRpcConfig {
      name: "Philia".to_string(),
      rpc_type: PhiliaRpcType::Http,
      role: PhiliaRpcRole::Server,
      path: Some(PhiliaRpcPath::Port(port)),
      opts: None,
      logger: None,
      http: None,
    };
    cfg.verify()?;
    Ok(cfg)
  }

  pub fn philia_http_client(raw_paths: &str) -> Result<PhiliaRpcConfig> {
    let paths = Self::parse_http_paths(raw_paths)?;
    let cfg = PhiliaRpcConfig {
      name: "Philia".to_string(),
      rpc_type: PhiliaRpcType::Http,
      role: PhiliaRpcRole::Client,
      path: Some(PhiliaRpcPath::List(paths)),
      opts: None,
      logger: None,
      http: None,
    };
    cfg.verify()?;
    Ok(cfg)
  }

  pub fn onebot_v11_impl(
    name: impl Into<String>,
    server: OneBotv11ServerConfig,
    philia: PhiliaRpcConfig,
  ) -> Result<OneBotv11ImplConfig> {
    let cfg = OneBotv11ImplConfig {
      id: new_ulid(),
      name: name.into(),
      server,
      access_token: None,
      philia,
      logger: None,
      manager: None,
    };
    cfg.verify()?;
    Ok(cfg)
  }

  pub fn onebot_v11_app(
    name: impl Into<String>,
    server: OneBotv11ServerConfig,
    philia: PhiliaRpcConfig,
  ) -> Result<OneBotv11AppConfig> {
    let cfg = OneBotv11AppConfig {
      id: new_ulid(),
      name: name.into(),
      server,
      access_token: None,
      philia,
      logger: None,
      manager: None,
    };
    cfg.verify()?;
    Ok(cfg)
  }

  pub fn milky_impl(
    name: impl Into<String>,
    server: &str,
    access_token: Option<String>,
    philia: PhiliaRpcConfig,
  ) -> Result<MilkyImplConfig> {
    let cfg = MilkyImplConfig {
      id: new_ulid(),
      name: name.into(),
      server: server.trim().to_string(),
      access_token,
      philia,
      logger: None,
      manager: None,
    };
    cfg.verify()?;
    Ok(cfg)
  }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ProjectKind {
  Impl,
  App,
}

impl ProjectKind {
  pub const fn dir_name(self) -> &'static str {
    match self {
      Self::Impl => "Impl",
      Self::App => "App",
    }
  }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ScannedProject {
  /// Sequential 1-based index across both Impl and App entries (section headers are not counted).
  pub index: usize,
  pub kind: ProjectKind,
  pub name: String,
  pub path: PathBuf,
  pub philia: Option<PhiliaRpcConfig>,
  pub plugin: Option<String>,
}

/// Resolve `<dir>/config.yml` or `<dir>/config.yaml` if present.
pub fn resolve_project_config_file(dir: &Path) -> Option<PathBuf> {
  let yml = dir.join("config.yml");
  if yml.is_file() {
    return Some(yml);
  }
  let yaml = dir.join("config.yaml");
  if yaml.is_file() {
    return Some(yaml);
  }
  None
}

/// Scans `root_dir/Impl` and `root_dir/App` for project directories, numbering entries
/// sequentially `1..N` and safely ignoring sibling configs missing a `philia` section.
pub fn scan_projects(root_dir: &Path) -> Vec<ScannedProject> {
  let mut results = Vec::new();
  let mut index = 0usize;

  for (dir_name, kind) in [("Impl", ProjectKind::Impl), ("App", ProjectKind::App)] {
    let sub = root_dir.join(dir_name);
    let Ok(entries) = std::fs::read_dir(&sub) else {
      continue;
    };
    let mut names = Vec::new();
    for entry in entries.flatten() {
      let path = entry.path();
      if path.is_dir()
        && let Some(name) = entry.file_name().to_str()
      {
        names.push((name.to_string(), path));
      }
    }
    names.sort_by(|a, b| a.0.cmp(&b.0));

    for (name, path) in names {
      let (philia, plugin) = resolve_project_config_file(&path)
        .map(|cfg_path| read_project_metadata(&cfg_path))
        .unwrap_or((None, None));
      index += 1;
      results.push(ScannedProject {
        index,
        kind,
        name,
        path,
        philia,
        plugin,
      });
    }
  }

  results
}

/// Lists Socket Server projects under `root_dir/{Impl|App}`, ignoring configs missing `philia`.
pub fn scan_socket_server_projects(root_dir: &Path, kind: ProjectKind) -> Vec<ScannedProject> {
  scan_projects(root_dir)
    .into_iter()
    .filter(|p| {
      p.kind == kind
        && matches!(
            &p.philia,
            Some(cfg)
                if cfg.name == "Philia"
                    && cfg.rpc_type == PhiliaRpcType::Socket
                    && cfg.role == PhiliaRpcRole::Server
        )
    })
    .collect()
}

fn read_project_metadata(config_path: &Path) -> (Option<PhiliaRpcConfig>, Option<String>) {
  let Ok(content) = std::fs::read_to_string(config_path) else {
    return (None, None);
  };
  let Ok(value) = serde_yaml_ng::from_str::<serde_yaml_ng::Value>(&content) else {
    return (None, None);
  };
  let philia = value
    .get("philia")
    .and_then(|v| serde_yaml_ng::from_value(v.clone()).ok());
  let plugin = value
    .get("plugin")
    .and_then(|v| v.as_str())
    .map(ToOwned::to_owned);
  (philia, plugin)
}
