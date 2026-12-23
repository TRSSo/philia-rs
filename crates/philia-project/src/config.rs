use std::path::{Path, PathBuf};

use philia_util::{PhiliaError, Result, new_ulid};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize, Default)]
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
                    _ => {
                        return Err(PhiliaError::new(
                            "TypeError",
                            "Philia WebSocket client path must be a string array",
                        ));
                    }
                },
                PhiliaRpcRole::Server => match &self.path {
                    Some(PhiliaRpcPath::Port(port)) if *port >= 1 => {}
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
                    _ => {
                        return Err(PhiliaError::new(
                            "TypeError",
                            "Philia HTTP client path must be a string array",
                        ));
                    }
                },
                PhiliaRpcRole::Server => match &self.path {
                    Some(PhiliaRpcPath::Port(port)) if *port >= 1 => {}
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
    pub fn verify(&self) -> Result<()> {
        match self.server_type {
            OneBotv11ServerType::Ws => match &self.path {
                ServerPath::Url(s) if !s.trim().is_empty() => Ok(()),
                _ => Err(PhiliaError::new(
                    "TypeError",
                    "OneBotv11 ws server path must be a non-empty string",
                )),
            },
            OneBotv11ServerType::WsReverse => match &self.path {
                ServerPath::Port(port) if *port >= 1 => Ok(()),
                _ => Err(PhiliaError::new(
                    "TypeError",
                    "OneBotv11 ws-reverse port must be in 1..=65535",
                )),
            },
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OneBotv11ImplConfig {
    pub id: String,
    pub name: String,
    pub server: OneBotv11ServerConfig,
    pub philia: PhiliaRpcConfig,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub logger: Option<LoggerConfig>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub manager: Option<ManagerConfig>,
}

impl OneBotv11ImplConfig {
    pub fn verify(&self) -> Result<()> {
        self.server.verify()?;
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
    pub philia: PhiliaRpcConfig,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub logger: Option<LoggerConfig>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub manager: Option<ManagerConfig>,
}

impl OneBotv11AppConfig {
    pub fn verify(&self) -> Result<()> {
        self.server.verify()?;
        self.philia.verify()?;
        if let Some(ref mgr) = self.manager {
            mgr.verify()?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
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
    /// Trims comma-separated Socket addresses, keeping `tcp://` and `file://` prefixes
    /// and normalizing bare paths to `file://<path>`.
    pub fn parse_socket_paths(input: &str) -> Result<Vec<String>> {
        let paths: Vec<String> = input
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| {
                if s.starts_with("tcp://") || s.starts_with("file://") {
                    s.to_string()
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

    pub fn onebot_v11_impl(
        name: impl Into<String>,
        server: OneBotv11ServerConfig,
        philia: PhiliaRpcConfig,
    ) -> Result<OneBotv11ImplConfig> {
        let cfg = OneBotv11ImplConfig {
            id: new_ulid(),
            name: name.into(),
            server,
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

#[derive(Debug, Clone, PartialEq)]
pub struct ScannedProject {
    /// Sequential 1-based index across both Impl and App entries (section headers are not counted).
    pub index: usize,
    pub kind: ProjectKind,
    pub name: String,
    pub path: PathBuf,
    pub philia: Option<PhiliaRpcConfig>,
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
            if let Some(name) = entry.file_name().to_str() {
                names.push((name.to_string(), entry.path()));
            }
        }
        names.sort_by(|a, b| a.0.cmp(&b.0));

        for (name, path) in names {
            let philia = read_philia_section(&path.join("config.yml"));
            index += 1;
            results.push(ScannedProject {
                index,
                kind,
                name,
                path,
                philia,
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

fn read_philia_section(config_path: &Path) -> Option<PhiliaRpcConfig> {
    let content = std::fs::read_to_string(config_path).ok()?;
    let value: serde_yaml_ng::Value = serde_yaml_ng::from_str(&content).ok()?;
    let philia_val = value.get("philia")?;
    serde_yaml_ng::from_value(philia_val.clone()).ok()
}
