use std::collections::HashMap;
use std::fmt;
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::{Arc, OnceLock, RwLock};

use serde::{Deserialize, Serialize};

use crate::data::unix_timestamp_ms;

/// Log severity levels matching `src/logger/index.ts`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
#[repr(u8)]
pub enum LogLevel {
    Trace = 0,
    Debug = 1,
    Info = 2,
    Warn = 3,
    Error = 4,
    Mark = 5,
    Fatal = 6,
}

impl LogLevel {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Trace => "TRACE",
            Self::Debug => "DEBUG",
            Self::Info => "INFO",
            Self::Warn => "WARN",
            Self::Error => "ERROR",
            Self::Mark => "MARK",
            Self::Fatal => "FATAL",
        }
    }

    fn from_u8(v: u8) -> Self {
        match v {
            0 => Self::Trace,
            1 => Self::Debug,
            2 => Self::Info,
            3 => Self::Warn,
            4 => Self::Error,
            5 => Self::Mark,
            _ => Self::Fatal,
        }
    }
}

impl fmt::Display for LogLevel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for LogLevel {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_uppercase().as_str() {
            "TRACE" => Ok(Self::Trace),
            "DEBUG" => Ok(Self::Debug),
            "INFO" => Ok(Self::Info),
            "WARN" | "WARNING" => Ok(Self::Warn),
            "ERROR" => Ok(Self::Error),
            "MARK" => Ok(Self::Mark),
            "FATAL" => Ok(Self::Fatal),
            other => Err(format!("Unknown log level: {other}")),
        }
    }
}

/// Structured log event emitted to hooks and subscribers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogEntry {
    pub name: String,
    pub time_ms: i64,
    pub level: LogLevel,
    pub message: String,
}

/// Callback invoked whenever a logger records an entry.
pub type LogHook = Arc<dyn Fn(&LogEntry) + Send + Sync>;

/// Category logger with dynamic level filtering, hook callback support, and `tracing` emission.
#[derive(Clone)]
pub struct Logger {
    name: Arc<str>,
    level: Arc<AtomicU8>,
    hook: Arc<RwLock<Option<LogHook>>>,
    global_hook: Option<Arc<RwLock<Option<LogHook>>>>,
    stdout_closed: Arc<AtomicBool>,
}

impl fmt::Debug for Logger {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Logger")
            .field("name", &self.name)
            .field("level", &self.level())
            .field(
                "has_hook",
                &self.hook.read().ok().is_some_and(|h| h.is_some()),
            )
            .finish()
    }
}

impl Logger {
    /// Creates a standalone logger with the given category name and minimum level.
    pub fn new(name: impl Into<String>, level: LogLevel) -> Self {
        Self {
            name: Arc::from(name.into()),
            level: Arc::new(AtomicU8::new(level as u8)),
            hook: Arc::new(RwLock::new(None)),
            global_hook: None,
            stdout_closed: Arc::new(AtomicBool::new(false)),
        }
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn level(&self) -> LogLevel {
        LogLevel::from_u8(self.level.load(Ordering::Relaxed))
    }

    pub fn set_level(&self, level: LogLevel) {
        self.level.store(level as u8, Ordering::Relaxed);
    }

    /// Sets or clears this logger's hook callback.
    ///
    /// Mirroring `src/logger/index.ts`: calling `set_hook` on the `"default"` logger in a
    /// registry updates the global fallback hook shared by all other loggers without their own hook.
    pub fn set_hook(&self, hook: Option<LogHook>) {
        if self.name.as_ref() == "default"
            && let Some(global) = &self.global_hook
            && let Ok(mut guard) = global.write()
        {
            *guard = hook;
            return;
        }
        if let Ok(mut guard) = self.hook.write() {
            *guard = hook;
        }
    }

    pub fn log(&self, level: LogLevel, message: impl Into<String>) {
        let entry = LogEntry {
            name: self.name.to_string(),
            time_ms: unix_timestamp_ms(),
            level,
            message: message.into(),
        };

        let local_hook = self.hook.read().ok().and_then(|g| g.clone());
        if let Some(hook) = local_hook {
            hook(&entry);
        } else if let Some(global) = &self.global_hook
            && let Some(hook) = global.read().ok().and_then(|g| g.clone())
        {
            hook(&entry);
        }

        if level >= self.level() && !self.stdout_closed.load(Ordering::Relaxed) {
            emit_tracing(&entry);
        }
    }

    pub fn trace(&self, message: impl Into<String>) {
        self.log(LogLevel::Trace, message);
    }

    pub fn debug(&self, message: impl Into<String>) {
        self.log(LogLevel::Debug, message);
    }

    pub fn info(&self, message: impl Into<String>) {
        self.log(LogLevel::Info, message);
    }

    pub fn warn(&self, message: impl Into<String>) {
        self.log(LogLevel::Warn, message);
    }

    pub fn error(&self, message: impl Into<String>) {
        self.log(LogLevel::Error, message);
    }

    pub fn mark(&self, message: impl Into<String>) {
        self.log(LogLevel::Mark, message);
    }

    pub fn fatal(&self, message: impl Into<String>) {
        self.log(LogLevel::Fatal, message);
    }
}

fn emit_tracing(entry: &LogEntry) {
    match entry.level {
        LogLevel::Trace => {
            tracing::trace!(target: "philia", category = %entry.name, "{}", entry.message)
        }
        LogLevel::Debug => {
            tracing::debug!(target: "philia", category = %entry.name, "{}", entry.message)
        }
        LogLevel::Info | LogLevel::Mark => {
            tracing::info!(target: "philia", category = %entry.name, level = %entry.level, "{}", entry.message)
        }
        LogLevel::Warn => {
            tracing::warn!(target: "philia", category = %entry.name, "{}", entry.message)
        }
        LogLevel::Error | LogLevel::Fatal => {
            tracing::error!(target: "philia", category = %entry.name, level = %entry.level, "{}", entry.message)
        }
    }
}

/// Manages a cached set of named [`Logger`] instances sharing a fallback global hook.
#[derive(Clone, Default)]
pub struct LoggerManager {
    loggers: Arc<RwLock<HashMap<String, Logger>>>,
    global_hook: Arc<RwLock<Option<LogHook>>>,
    stdout_closed: Arc<AtomicBool>,
}

impl LoggerManager {
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a logger for `name` or updates the existing cached logger's minimum level.
    pub fn make_logger(&self, name: &str, level: LogLevel) -> Logger {
        if let Ok(mut map) = self.loggers.write() {
            if let Some(existing) = map.get(name) {
                existing.set_level(level);
                return existing.clone();
            }
            let logger = Logger {
                name: Arc::from(name),
                level: Arc::new(AtomicU8::new(level as u8)),
                hook: Arc::new(RwLock::new(None)),
                global_hook: Some(Arc::clone(&self.global_hook)),
                stdout_closed: Arc::clone(&self.stdout_closed),
            };
            map.insert(name.to_string(), logger.clone());
            return logger;
        }
        Logger::new(name, level)
    }

    /// Retrieves a cached logger by `name`, creating it with [`LogLevel::Info`] if absent.
    pub fn get_logger(&self, name: &str) -> Logger {
        if let Ok(map) = self.loggers.read()
            && let Some(existing) = map.get(name)
        {
            return existing.clone();
        }
        self.make_logger(name, LogLevel::Info)
    }

    pub fn set_hook(&self, hook: Option<LogHook>) {
        if let Ok(mut guard) = self.global_hook.write() {
            *guard = hook;
        }
    }

    pub fn clear_hook(&self) {
        self.set_hook(None);
    }

    pub fn close_stdout(&self) {
        self.stdout_closed.store(true, Ordering::Relaxed);
    }

    pub fn open_stdout(&self) {
        self.stdout_closed.store(false, Ordering::Relaxed);
    }

    pub fn is_stdout_closed(&self) -> bool {
        self.stdout_closed.load(Ordering::Relaxed)
    }

    pub fn categories(&self) -> Vec<String> {
        self.loggers
            .read()
            .ok()
            .map(|m| m.keys().cloned().collect())
            .unwrap_or_default()
    }
}

fn global_manager() -> &'static LoggerManager {
    static MANAGER: OnceLock<LoggerManager> = OnceLock::new();
    MANAGER.get_or_init(LoggerManager::new)
}

/// Creates or updates a logger in the global registry.
pub fn make_logger(name: &str, level: LogLevel) -> Logger {
    global_manager().make_logger(name, level)
}

/// Gets a logger from the global registry, creating it at [`LogLevel::Info`] if absent.
pub fn get_logger(name: &str) -> Logger {
    global_manager().get_logger(name)
}

/// Sets or clears the global fallback hook callback.
pub fn set_global_hook(hook: Option<LogHook>) {
    global_manager().set_hook(hook);
}

/// Disables `tracing` output emission from the global registry (hooks still receive entries).
pub fn close_stdout() {
    global_manager().close_stdout();
}

/// Re-enables `tracing` output emission in the global registry.
pub fn open_stdout() {
    global_manager().open_stdout();
}

/// Returns whether stdout / `tracing` emission is currently disabled in the global registry.
pub fn is_stdout_closed() -> bool {
    global_manager().is_stdout_closed()
}

/// Formats a category name centered or truncated within `width` characters, mirroring `src/logger/index.ts`.
pub fn format_category(name: &str, width: usize) -> String {
    let char_len = name.chars().count();
    if width == 0 {
        return String::new();
    }
    if char_len < width {
        let diff = width - char_len;
        let left = diff.div_ceil(2);
        let right = diff / 2;
        format!("{}{name}{}", " ".repeat(left), " ".repeat(right))
    } else if char_len > width {
        let keep = width.saturating_sub(1);
        let prefix: String = name.chars().take(keep).collect();
        format!("{prefix}.")
    } else {
        name.to_string()
    }
}

/// Initializes a global `tracing_subscriber` formatter using `RUST_LOG` or `default_filter`.
///
/// Safe to call multiple times; subsequent calls are no-ops once a global subscriber is set.
pub fn init_tracing_subscriber(default_filter: &str) {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new(default_filter));
    let _ = tracing_subscriber::fmt().with_env_filter(filter).try_init();
}
