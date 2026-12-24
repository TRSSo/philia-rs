pub mod address;
pub mod config;
pub mod data;
pub mod logger;

pub use address::{TcpEndpoint, parse_tcp_address};
pub use config::{ConfigStore, make_config, make_config_with_keep, merge_yaml};
pub use data::{
    file_uri_to_path, find_arrays, format_date, format_datetime, format_time, get_project_dir,
    is_equal_value, is_equal_value_with_depth, is_sub_value, is_sub_value_with_depth,
    path_to_file_uri, string_or_buffer, string_or_buffer_lossy, string_or_buffer_or_base64,
    to_bytes, truncate_log, unix_timestamp_ms, unix_timestamp_sec,
};
pub use logger::{
    LogEntry, LogHook, LogLevel, Logger, LoggerManager, close_stdout, format_category, get_logger,
    init_tracing_subscriber, is_stdout_closed, make_logger, open_stdout, set_global_hook,
};

use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;

#[derive(Debug, Clone, Error, Serialize, Deserialize, PartialEq, Eq)]
#[error("{name}: {message}")]
pub struct PhiliaError {
    pub name: String,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<Value>,
}

impl PhiliaError {
    pub fn new(name: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            message: message.into(),
            detail: None,
        }
    }

    pub fn msg(message: impl Into<String>) -> Self {
        Self::new("Error", message)
    }

    pub fn with_detail(mut self, detail: Value) -> Self {
        self.detail = Some(detail);
        self
    }
}

pub type Result<T> = std::result::Result<T, PhiliaError>;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum MatchMode {
    Include,
    Exclude,
    Regexp,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(untagged)]
pub enum StringOrList {
    One(String),
    Many(Vec<String>),
}

impl StringOrList {
    pub fn as_vec(&self) -> Vec<&str> {
        match self {
            Self::One(s) => vec![s.as_str()],
            Self::Many(v) => v.iter().map(String::as_str).collect(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ModeMatch {
    pub mode: MatchMode,
    pub list: StringOrList,
}

impl ModeMatch {
    pub fn matches(&self, target: &str) -> bool {
        let items = self.list.as_vec();
        match self.mode {
            MatchMode::Include => items.contains(&target),
            MatchMode::Exclude => !items.contains(&target),
            MatchMode::Regexp => items.iter().any(|pat| {
                Regex::new(pat)
                    .map(|re| re.is_match(target))
                    .unwrap_or(false)
            }),
        }
    }
}

pub fn new_ulid() -> String {
    ulid::Ulid::new().to_string()
}
