use std::collections::BTreeMap;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;

use async_trait::async_trait;
use philia_util::{PhiliaError, Result, new_ulid};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};
use tokio::sync::Mutex;
use tokio::task::JoinHandle;

use crate::config::{
  LoggerConfig, LoggerLevel, ManagerConfig, PhiliaRpcConfig, ProjectKind,
  resolve_project_config_file,
};
use crate::logger::LoggerManager;
use crate::manager::ManagedProject;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PluginRuntime {
  Rust,
  #[serde(alias = "ts", alias = "node", alias = "javascript")]
  TypeScript,
}

impl PluginRuntime {
  pub const fn badge(self) -> &'static str {
    match self {
      Self::Rust => "Rust",
      Self::TypeScript => "TS",
    }
  }

  pub const fn as_config_str(self) -> &'static str {
    match self {
      Self::Rust => "rust",
      Self::TypeScript => "ts",
    }
  }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PluginBuildStatus {
  BuiltRelease,
  BuiltDebug,
  Prebuilt,
  NotBuilt,
}

impl PluginBuildStatus {
  pub const fn is_ready(self) -> bool {
    !matches!(self, Self::NotBuilt)
  }

  pub const fn label(self) -> &'static str {
    match self {
      Self::BuiltRelease => "built (release)",
      Self::BuiltDebug => "built (debug)",
      Self::Prebuilt => "prebuilt",
      Self::NotBuilt => "not built",
    }
  }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiscoveredPlugin {
  /// Directory basename under `plugin/` or `plugins/`.
  pub dir_name: String,
  /// Package or crate name from `Cargo.toml` / `package.json`.
  pub package_name: String,
  /// Human-friendly display title.
  pub display_name: String,
  pub version: String,
  pub description: String,
  pub runtime: PluginRuntime,
  /// Supported project roles (`App`, `Impl`, or both).
  pub roles: Vec<ProjectKind>,
  /// Root directory of this plugin (`<workspace_root>/plugin/<dir_name>` or `plugins/<dir_name>`).
  pub dir: PathBuf,
  /// Container folder name (`"plugin"` or `"plugins"`).
  pub container_dir: String,
  /// Expected binary name for Rust plugins.
  pub bin_name: Option<String>,
  /// Resolved compiled executable (Rust) or entry JS script (TS), if built.
  pub entry_path: Option<PathBuf>,
  /// Optional default CLI arguments from `[package.metadata.philia]`.
  pub default_args: Vec<String>,
  /// Optional declarative JSON Schema Draft 2020-12 + x-philia loaded from `philia.yml`.
  pub config_schema: Option<Value>,
  pub build_status: PluginBuildStatus,
}

impl DiscoveredPlugin {
  pub fn supports_kind(&self, kind: ProjectKind) -> bool {
    self.roles.contains(&kind)
  }

  pub fn roles_label(&self) -> String {
    self
      .roles
      .iter()
      .map(|k| k.dir_name())
      .collect::<Vec<_>>()
      .join("/")
  }

  pub fn summary_line(&self) -> String {
    format!(
      "[{}] {} v{} ({}, {})",
      self.runtime.badge(),
      self.dir_name,
      self.version,
      self.roles_label(),
      self.build_status.label()
    )
  }

  /// Refresh build status and resolved binary/script entry path from disk.
  pub fn refresh(&mut self) {
    match self.runtime {
      PluginRuntime::Rust => {
        let bin = self
          .bin_name
          .as_deref()
          .unwrap_or(self.package_name.as_str());
        let (path, status) = resolve_rust_plugin_binary(&self.dir, bin);
        self.entry_path = path;
        self.build_status = status;
      }
      PluginRuntime::TypeScript => {
        let app_js = self.dir.join("lib").join("app.js");
        let impl_js = self.dir.join("lib").join("impl.js");
        if app_js.is_file() {
          self.entry_path = Some(app_js);
          self.build_status = PluginBuildStatus::BuiltRelease;
        } else if impl_js.is_file() {
          self.entry_path = Some(impl_js);
          self.build_status = PluginBuildStatus::BuiltRelease;
        } else {
          self.entry_path = None;
          self.build_status = PluginBuildStatus::NotBuilt;
        }
      }
    }
  }
}

pub fn executable_filename(bin_name: &str) -> String {
  if cfg!(windows) && !bin_name.to_ascii_lowercase().ends_with(".exe") {
    format!("{bin_name}.exe")
  } else {
    bin_name.to_string()
  }
}

/// Locate a compiled Rust binary inside a plugin directory across standard Cargo output locations.
pub fn resolve_rust_plugin_binary(
  plugin_dir: &Path,
  bin_name: &str,
) -> (Option<PathBuf>, PluginBuildStatus) {
  let exe = executable_filename(bin_name);
  let hyphen_alt = if bin_name.contains('_') {
    Some(executable_filename(&bin_name.replace('_', "-")))
  } else if bin_name.contains('-') {
    Some(executable_filename(&bin_name.replace('-', "_")))
  } else {
    None
  };

  let mut target_dirs = Vec::with_capacity(2);
  if let Some(env_target) = std::env::var_os("CARGO_TARGET_DIR")
    && !env_target.is_empty()
  {
    let env_path = PathBuf::from(env_target);
    let resolved_target = if env_path.is_absolute() {
      env_path
    } else {
      plugin_dir.join(env_path)
    };
    target_dirs.push(resolved_target);
  }
  let local_target = plugin_dir.join("target");
  if !target_dirs.contains(&local_target) {
    target_dirs.push(local_target);
  }

  let mut candidates: Vec<(PathBuf, PluginBuildStatus)> = Vec::new();
  for target_dir in &target_dirs {
    candidates.push((
      target_dir.join("release").join(&exe),
      PluginBuildStatus::BuiltRelease,
    ));
    candidates.push((
      target_dir.join("debug").join(&exe),
      PluginBuildStatus::BuiltDebug,
    ));
  }
  candidates.push((plugin_dir.join(&exe), PluginBuildStatus::Prebuilt));
  candidates.push((
    plugin_dir.join("bin").join(&exe),
    PluginBuildStatus::Prebuilt,
  ));

  if let Some(alt) = hyphen_alt {
    for target_dir in &target_dirs {
      candidates.push((
        target_dir.join("release").join(&alt),
        PluginBuildStatus::BuiltRelease,
      ));
      candidates.push((
        target_dir.join("debug").join(&alt),
        PluginBuildStatus::BuiltDebug,
      ));
    }
    candidates.push((plugin_dir.join(&alt), PluginBuildStatus::Prebuilt));
    candidates.push((
      plugin_dir.join("bin").join(&alt),
      PluginBuildStatus::Prebuilt,
    ));
  }

  for (path, status) in candidates {
    if path.is_file() {
      return (Some(path), status);
    }
  }
  (None, PluginBuildStatus::NotBuilt)
}

#[derive(Default)]
struct ParsedCargoMetadata {
  name: Option<String>,
  version: Option<String>,
  description: Option<String>,
  default_run: Option<String>,
  bins: Vec<String>,
  philia_role: Option<String>,
  philia_bin: Option<String>,
  philia_display_name: Option<String>,
  philia_description: Option<String>,
  philia_args: Vec<String>,
}

fn unquote_toml_str(raw: &str) -> Option<String> {
  let trimmed = raw.trim();
  if trimmed.len() >= 2
    && ((trimmed.starts_with('"') && trimmed.ends_with('"'))
      || (trimmed.starts_with('\'') && trimmed.ends_with('\'')))
  {
    let inner = &trimmed[1..trimmed.len() - 1];
    return Some(inner.replace("\\\"", "\"").replace("\\\\", "\\"));
  }
  None
}

fn parse_toml_string_array(raw: &str) -> Vec<String> {
  let trimmed = raw.trim();
  let Some(inner) = trimmed.strip_prefix('[').and_then(|s| s.strip_suffix(']')) else {
    return Vec::new();
  };
  inner.split(',').filter_map(unquote_toml_str).collect()
}

fn strip_toml_comment(line: &str) -> &str {
  let mut in_double = false;
  let mut in_single = false;
  let mut escaped = false;
  for (idx, ch) in line.char_indices() {
    if escaped {
      escaped = false;
      continue;
    }
    if ch == '\\' && in_double {
      escaped = true;
      continue;
    }
    if ch == '"' && !in_single {
      in_double = !in_double;
    } else if ch == '\'' && !in_double {
      in_single = !in_single;
    } else if ch == '#' && !in_double && !in_single {
      return &line[..idx];
    }
  }
  line
}

fn parse_cargo_toml(content: &str) -> ParsedCargoMetadata {
  let mut out = ParsedCargoMetadata::default();
  let mut section = String::new();

  for raw_line in content.lines() {
    let line = strip_toml_comment(raw_line).trim();
    if line.is_empty() {
      continue;
    }
    if let Some(arr_sec) = line.strip_prefix("[[").and_then(|s| s.strip_suffix("]]")) {
      section = format!("[[{}]]", arr_sec.trim());
      continue;
    }
    if let Some(sec) = line.strip_prefix('[').and_then(|s| s.strip_suffix(']')) {
      section = sec.trim().to_string();
      continue;
    }
    let Some((raw_key, raw_val)) = line.split_once('=') else {
      continue;
    };
    let key = raw_key.trim();
    let val = raw_val.trim();

    match section.as_str() {
      "package" => match key {
        "name" => out.name = unquote_toml_str(val),
        "version" => out.version = unquote_toml_str(val),
        "description" => out.description = unquote_toml_str(val),
        "default-run" => out.default_run = unquote_toml_str(val),
        _ => {}
      },
      "[[bin]]" => {
        if key == "name"
          && let Some(bin_name) = unquote_toml_str(val)
        {
          out.bins.push(bin_name);
        }
      }
      "package.metadata.philia" => match key {
        "role" | "kind" | "type" => out.philia_role = unquote_toml_str(val),
        "bin" => out.philia_bin = unquote_toml_str(val),
        "display_name" | "name" => out.philia_display_name = unquote_toml_str(val),
        "description" | "desc" => out.philia_description = unquote_toml_str(val),
        "args" => out.philia_args = parse_toml_string_array(val),
        _ => {}
      },
      _ => {}
    }
  }
  out
}

fn parse_roles_str(role: Option<&str>) -> Vec<ProjectKind> {
  match role.map(str::trim).map(str::to_ascii_lowercase).as_deref() {
    Some("impl") => vec![ProjectKind::Impl],
    Some("both") | Some("all") | Some("app,impl") | Some("impl,app") => {
      vec![ProjectKind::Impl, ProjectKind::App]
    }
    _ => vec![ProjectKind::App],
  }
}

fn load_manifest_schema(dir: &Path) -> Option<Value> {
  for name in ["philia.yml", "philia.yaml"] {
    let p = dir.join(name);
    if p.is_file()
      && let Ok(raw) = std::fs::read_to_string(&p)
      && let Ok(yml) = serde_yaml_ng::from_str::<serde_json::Value>(&raw)
      && let Some(schema_entry) = yml.get("schema")
    {
      if schema_entry.is_object() {
        return Some(schema_entry.clone());
      }
      if let Some(rel) = schema_entry.as_str() {
        let sf = dir.join(rel);
        if let Ok(s_raw) = std::fs::read_to_string(&sf)
          && let Ok(parsed) = serde_json::from_str::<Value>(&s_raw)
        {
          return Some(parsed);
        }
      }
    }
  }
  None
}

fn inspect_rust_plugin_dir(
  dir: &Path,
  dir_name: &str,
  container_dir: &str,
) -> Option<DiscoveredPlugin> {
  let cargo_toml = dir.join("Cargo.toml");
  let content = std::fs::read_to_string(&cargo_toml).ok()?;
  // Skip virtual workspace manifests that have no [package] section.
  if !content
    .lines()
    .any(|l| strip_toml_comment(l).trim() == "[package]")
  {
    return None;
  }
  let meta = parse_cargo_toml(&content);
  let yml_meta: Option<serde_yaml_ng::Value> = [
    dir.join("philia.yml"),
    dir.join("philia.yaml"),
    dir.join("philia.json"),
  ]
  .into_iter()
  .find(|p| p.is_file())
  .and_then(|p| std::fs::read_to_string(p).ok())
  .and_then(|s| serde_yaml_ng::from_str(&s).ok());
  let yml_str = |key: &str| -> Option<String> {
    yml_meta
      .as_ref()
      .and_then(|v| v.get(key))
      .and_then(serde_yaml_ng::Value::as_str)
      .map(ToString::to_string)
  };
  let package_name = meta
    .name
    .or_else(|| yml_str("name"))
    .unwrap_or_else(|| dir_name.to_string());
  let version = meta
    .version
    .or_else(|| yml_str("version"))
    .unwrap_or_else(|| "0.0.1".to_string());
  let description = yml_str("description")
    .or_else(|| yml_str("desc"))
    .or(meta.philia_description)
    .or(meta.description)
    .unwrap_or_else(|| "Rust Philia plugin".to_string());
  let display_name = yml_str("display_name")
    .or_else(|| yml_str("name"))
    .or(meta.philia_display_name)
    .unwrap_or_else(|| dir_name.to_string());
  let yml_args: Option<Vec<String>> = yml_meta
    .as_ref()
    .and_then(|v| v.get("args"))
    .and_then(serde_yaml_ng::Value::as_sequence)
    .map(|seq| {
      seq
        .iter()
        .filter_map(serde_yaml_ng::Value::as_str)
        .map(ToString::to_string)
        .collect()
    })
    .filter(|v: &Vec<String>| !v.is_empty());
  let bin_name = yml_str("bin")
    .or(meta.philia_bin)
    .or(meta.default_run)
    .or_else(|| meta.bins.into_iter().next())
    .unwrap_or_else(|| package_name.clone());
  let role_override = yml_str("role")
    .or_else(|| yml_str("kind"))
    .or_else(|| yml_str("type"))
    .or(meta.philia_role);
  let roles = parse_roles_str(role_override.as_deref());
  let (entry_path, build_status) = resolve_rust_plugin_binary(dir, &bin_name);

  Some(DiscoveredPlugin {
    dir_name: dir_name.to_string(),
    package_name,
    display_name,
    version,
    description,
    runtime: PluginRuntime::Rust,
    roles,
    dir: dir.to_path_buf(),
    container_dir: container_dir.to_string(),
    bin_name: Some(bin_name),
    entry_path,
    default_args: yml_args.unwrap_or(meta.philia_args),
    config_schema: load_manifest_schema(dir),
    build_status,
  })
}

fn inspect_ts_plugin_dir(
  dir: &Path,
  dir_name: &str,
  container_dir: &str,
) -> Option<DiscoveredPlugin> {
  let pkg_json_path = dir.join("package.json");
  let lib_app = dir.join("lib").join("app.js");
  let lib_impl = dir.join("lib").join("impl.js");
  let src_app = dir.join("src").join("app.ts");
  let src_impl = dir.join("src").join("impl.ts");

  if !pkg_json_path.is_file()
    && !lib_app.is_file()
    && !lib_impl.is_file()
    && !src_app.is_file()
    && !src_impl.is_file()
  {
    return None;
  }

  let pkg_val: Value = std::fs::read_to_string(&pkg_json_path)
    .ok()
    .and_then(|s| serde_json::from_str(&s).ok())
    .unwrap_or(Value::Null);

  let package_name = pkg_val
    .get("name")
    .and_then(Value::as_str)
    .unwrap_or(dir_name)
    .to_string();
  let version = pkg_val
    .get("version")
    .and_then(Value::as_str)
    .unwrap_or("0.0.1")
    .to_string();
  let description = pkg_val
    .get("description")
    .and_then(Value::as_str)
    .unwrap_or("TypeScript Philia plugin")
    .to_string();
  let display_name = pkg_val
    .get("philia")
    .and_then(|p| p.get("display_name"))
    .and_then(Value::as_str)
    .unwrap_or(dir_name)
    .to_string();

  let mut roles = Vec::new();
  if lib_impl.is_file() || src_impl.is_file() {
    roles.push(ProjectKind::Impl);
  }
  if lib_app.is_file() || src_app.is_file() {
    roles.push(ProjectKind::App);
  }
  if roles.is_empty() {
    let role_meta = pkg_val
      .get("philia")
      .and_then(|p| {
        p.get("role")
          .or_else(|| p.get("kind"))
          .or_else(|| p.get("type"))
      })
      .and_then(Value::as_str);
    roles = parse_roles_str(role_meta);
  }

  let (entry_path, build_status) = if lib_app.is_file() {
    (Some(lib_app), PluginBuildStatus::BuiltRelease)
  } else if lib_impl.is_file() {
    (Some(lib_impl), PluginBuildStatus::BuiltRelease)
  } else {
    (None, PluginBuildStatus::NotBuilt)
  };

  Some(DiscoveredPlugin {
    dir_name: dir_name.to_string(),
    package_name,
    display_name,
    version,
    description,
    runtime: PluginRuntime::TypeScript,
    roles,
    dir: dir.to_path_buf(),
    container_dir: container_dir.to_string(),
    bin_name: None,
    entry_path,
    default_args: Vec::new(),
    config_schema: load_manifest_schema(dir),
    build_status,
  })
}

/// Discover all Rust (`Cargo.toml`) and TypeScript (`package.json` / `lib/{app,impl}.js`) plugins
/// placed under `<workspace_root>/plugin` and `<workspace_root>/plugins`.
pub fn discover_workspace_plugins(workspace_root: &Path) -> Vec<DiscoveredPlugin> {
  let mut discovered = Vec::new();
  let mut seen_names = BTreeMap::<String, usize>::new();

  for container in ["plugin", "plugins"] {
    let parent = workspace_root.join(container);
    let Ok(entries) = std::fs::read_dir(&parent) else {
      continue;
    };
    let mut dirs: Vec<(String, PathBuf)> = entries
      .flatten()
      .filter_map(|e| {
        let p = e.path();
        if p.is_dir() {
          let name = e.file_name().to_str()?.to_string();
          if !name.starts_with('.') {
            return Some((name, p));
          }
        }
        None
      })
      .collect();
    dirs.sort_by(|a, b| a.0.cmp(&b.0));

    for (dir_name, path) in dirs {
      // Rust Cargo.toml takes precedence over optional lib/app.js shims.
      let plugin = inspect_rust_plugin_dir(&path, &dir_name, container)
        .or_else(|| inspect_ts_plugin_dir(&path, &dir_name, container));
      if let Some(p) = plugin
        && !seen_names.contains_key(&p.dir_name)
      {
        seen_names.insert(p.dir_name.clone(), discovered.len());
        discovered.push(p);
      }
    }
  }

  discovered.sort_by(|a, b| a.dir_name.cmp(&b.dir_name));
  discovered
}

/// Find a discovered plugin by directory name, package/crate name, or binary name.
pub fn find_workspace_plugin(workspace_root: &Path, query: &str) -> Option<DiscoveredPlugin> {
  let trimmed = query.trim();
  discover_workspace_plugins(workspace_root)
    .into_iter()
    .find(|p| {
      p.dir_name == trimmed || p.package_name == trimmed || p.bin_name.as_deref() == Some(trimmed)
    })
}

pub fn is_valid_plugin_name(name: &str) -> bool {
  let trimmed = name.trim();
  !trimmed.is_empty()
    && !trimmed.starts_with('.')
    && !trimmed.starts_with('-')
    && trimmed
      .chars()
      .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
}

#[derive(Debug, Clone)]
pub struct ScaffoldRustPluginOptions {
  pub name: String,
  pub role: ProjectKind,
  pub use_plugins_dir: bool,
  pub description: Option<String>,
}

impl ScaffoldRustPluginOptions {
  pub fn new(name: impl Into<String>) -> Self {
    Self {
      name: name.into(),
      role: ProjectKind::App,
      use_plugins_dir: false,
      description: None,
    }
  }
}

/// Scaffold a ready-to-build Rust binary plugin under `<workspace_root>/plugin/<name>`
/// (or `<workspace_root>/plugins/<name>`).
pub fn scaffold_rust_plugin(
  workspace_root: &Path,
  opts: &ScaffoldRustPluginOptions,
) -> Result<DiscoveredPlugin> {
  let name = opts.name.trim();
  if !is_valid_plugin_name(name) {
    return Err(PhiliaError::new(
      "TypeError",
      format!("invalid plugin name '{name}' (use ASCII letters, digits, '-', or '_')"),
    ));
  }

  let container = if opts.use_plugins_dir
    || (!workspace_root.join("plugin").exists() && workspace_root.join("plugins").is_dir())
  {
    "plugins"
  } else {
    "plugin"
  };

  let target_dir = workspace_root.join(container).join(name);
  if target_dir.exists() {
    return Err(PhiliaError::msg(format!(
      "plugin directory already exists: {}",
      target_dir.display()
    )));
  }

  let role_str = match opts.role {
    ProjectKind::App => "app",
    ProjectKind::Impl => "impl",
  };
  let desc = opts
    .description
    .clone()
    .unwrap_or_else(|| format!("Philia {role_str} plugin in Rust ({name})"));

  let local_crates_exist = workspace_root
    .join("crates")
    .join("philia-plugin")
    .join("Cargo.toml")
    .is_file();

  let dep_spec = |crate_name: &str| -> String {
    if local_crates_exist {
      format!("{crate_name} = {{ path = \"../../crates/{crate_name}\" }}")
    } else {
      format!("{crate_name} = {{ git = \"https://github.com/TRSSo/philia-rs.git\" }}")
    }
  };

  let cargo_toml = format!(
    r#"[workspace]

[package]
name = "{name}"
description = "{desc}"
version = "0.0.1"
edition = "2024"
license = "LGPL-3.0"

[package.metadata.philia]
role = "{role_str}"
bin = "{name}"
display_name = "{name}"
description = "{desc}"

[dependencies]
async-trait = "0.1"
clap = {{ version = "4", features = ["derive"] }}
{}
{}
{}
{}
{}
serde = {{ version = "1", features = ["derive"] }}
serde_json = "1"
serde_yaml_ng = "0.10"
tokio = {{ version = "1", features = ["full"] }}
tracing = "0.1"
tracing-subscriber = {{ version = "0.3", features = ["env-filter", "fmt"] }}
"#,
    dep_spec("philia-connect"),
    dep_spec("philia-plugin"),
    dep_spec("philia-project"),
    dep_spec("philia-protocol"),
    dep_spec("philia-util"),
  );

  let rustfmt_toml = "tab_spaces = 2\nedition = \"2024\"\n";
  let gitignore = "/target\n/Log\n";
  let crate_ident = name.replace('-', "_");

  let lib_rs = format!(
    r##"use std::path::Path;
use std::sync::Arc;

use async_trait::async_trait;
use philia_connect::HandleMap;
use philia_plugin::{{CommandConfig, PluginAppConfig, PluginAppHost, PluginBuilder, PluginManager}};
use philia_project::{{
  ConfigBuilder, LoggerConfig, ManagedProject, ManagerConfig, PhiliaRpcClientConn, PhiliaRpcConfig,
  PhiliaRpcRole, ProjectManager,
}};
use philia_protocol::{{MessageSegment, PhiliaEvent}};
use philia_util::{{PhiliaError, Result, new_ulid}};
use serde::{{Deserialize, Serialize}};
use serde_json::Value;
use tokio::sync::Mutex;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppConfig {{
  pub id: String,
  pub name: String,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub plugin: Option<String>,
  #[serde(default)]
  pub command: CommandConfig,
  pub philia: PhiliaRpcConfig,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub logger: Option<LoggerConfig>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub manager: Option<ManagerConfig>,
}}

impl AppConfig {{
  pub fn default_config(name: &str) -> Result<Self> {{
    Ok(Self {{
      id: new_ulid(),
      name: name.to_string(),
      plugin: Some("{name}".to_string()),
      command: CommandConfig::default(),
      philia: ConfigBuilder::philia_socket_client("Impl/Philia")?,
      logger: None,
      manager: None,
    }})
  }}

  pub fn load(path: &Path) -> Result<Self> {{
    let raw = std::fs::read_to_string(path)
      .map_err(|e| PhiliaError::msg(format!("failed to read {{}}: {{e}}", path.display())))?;
    let cfg: Self = serde_yaml_ng::from_str(&raw)
      .map_err(|e| PhiliaError::msg(format!("invalid YAML in {{}}: {{e}}", path.display())))?;
    cfg.verify()?;
    Ok(cfg)
  }}

  pub fn verify(&self) -> Result<()> {{
    if self.name.trim().is_empty() {{
      return Err(PhiliaError::new(
        "TypeError",
        "project name cannot be empty",
      ));
    }}
    self.command.verify()?;
    self.philia.verify()
  }}
}}

pub fn register_plugins(pm: &mut PluginManager) -> Result<()> {{
  let plugin = PluginBuilder::new("{name}", "{desc}")
    .command_exact("ping", None, |ctx, args| async move {{
      let reply = if args.is_empty() {{
        "pong ({name})".to_string()
      }} else {{
        format!("pong ({name}): {{args}}")
      }};
      ctx.reply(vec![MessageSegment::text(reply)]).await?;
      Ok(())
    }})
    .build();
  pm.register(plugin);
  Ok(())
}}

pub struct PluginRunner {{
  config: AppConfig,
  base_dir: std::path::PathBuf,
  host: Arc<PluginAppHost>,
  conn: Mutex<Option<PhiliaRpcClientConn>>,
}}

impl PluginRunner {{
  pub fn new(config: AppConfig, base_dir: impl Into<std::path::PathBuf>) -> Result<Arc<Self>> {{
    config.verify()?;
    let base_dir = base_dir.into();
    let mut host = PluginAppHost::new(
      PluginAppConfig::new(
        config.id.clone(),
        config.name.clone(),
        config.command.clone(),
      )
      .with_data_dir(base_dir.join("data")),
    )?;
    register_plugins(&mut host.manager)?;
    Ok(Arc::new(Self {{
      config,
      base_dir,
      host: Arc::new(host),
      conn: Mutex::new(None),
    }}))
  }}
}}

#[async_trait]
impl ManagedProject for PluginRunner {{
  fn name(&self) -> &str {{
    &self.config.name
  }}

  fn verify_config(&self) -> Result<()> {{
    self.config.verify()
  }}

  async fn start(&self) -> Result<()> {{
    self.host.start().await;
    if self.config.philia.role == PhiliaRpcRole::Client {{
      let host_ref = Arc::clone(&self.host);
      let handle = HandleMap::new();
      handle.set("onPhiliaEvent", move |params, ep| {{
        let host_ref = Arc::clone(&host_ref);
        async move {{
          let ev: PhiliaEvent = serde_json::from_value(params)
            .map_err(|e| PhiliaError::msg(format!("invalid event: {{e}}")))?;
          let _ = host_ref.dispatch_event(ep.id(), ev).await;
          Ok(Value::Null)
        }}
      }});
      let conn = PhiliaRpcClientConn::connect_with_base_dir(
        &self.config.philia,
        handle,
        Some(&self.base_dir),
      )
      .await?;
      if let Ok(self_info) = conn.api.get_self_info(false).await {{
        self
          .host
          .connect_client(
            conn.endpoint.id().to_string(),
            Arc::clone(&conn.api),
            self_info,
          )
          .await;
      }}
      conn.subscribe_all("onPhiliaEvent").await?;
      *self.conn.lock().await = Some(conn);
    }}
    Ok(())
  }}

  async fn stop(&self) -> Result<()> {{
    if let Some(conn) = self.conn.lock().await.take() {{
      self.host.disconnect_client(conn.endpoint.id()).await;
      conn.close().await;
    }}
    self.host.stop().await;
    Ok(())
  }}
}}

pub async fn run_from_config(config_path: &Path) -> Result<()> {{
  let cfg = AppConfig::load(config_path)?;
  let base_dir = config_path
    .parent()
    .map(Path::to_path_buf)
    .unwrap_or_else(|| std::env::current_dir().unwrap_or_default());
  let runner = PluginRunner::new(cfg.clone(), base_dir.clone())?;
  let hosted = std::env::var_os("PHILIA_MANAGER_HOSTED").is_some()
    || std::env::var_os("PHILIA_MANAGED").is_some();
  let mgr_cfg = cfg.manager.unwrap_or_default();
  let manager = if hosted {{
    ProjectManager::new(runner, mgr_cfg)?
  }} else {{
    ProjectManager::with_dir(runner, mgr_cfg, base_dir)?
  }};
  manager.start().await?;
  #[cfg(unix)]
  {{
    let mut sigterm =
      tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();
    tokio::select! {{
      _ = tokio::signal::ctrl_c() => {{}}
      _ = async {{
        if let Some(ref mut s) = sigterm {{
          let _ = s.recv().await;
        }} else {{
          std::future::pending::<()>().await;
        }}
      }} => {{}}
      () = manager.wait_stopped() => {{}}
    }}
  }}
  #[cfg(not(unix))]
  {{
    tokio::select! {{
      _ = tokio::signal::ctrl_c() => {{}}
      () = manager.wait_stopped() => {{}}
    }}
  }}
  manager.stop().await
}}
"##
  );

  let main_rs = format!(
    r##"use std::path::{{Path, PathBuf}};
use std::process::ExitCode;

use clap::{{Parser, Subcommand}};
use {crate_ident}::{{AppConfig, run_from_config}};

#[derive(Debug, Parser)]
#[command(
  name = "{name}",
  version,
  about = "{desc}"
)]
struct Cli {{
  #[arg(short, long, global = true, default_value = "config.yml")]
  config: PathBuf,
  #[command(subcommand)]
  command: Option<Commands>,
}}

#[derive(Debug, Subcommand)]
enum Commands {{
  Init {{
    #[arg(short, long, default_value = "{name}")]
    name: String,
    #[arg(short, long)]
    force: bool,
  }},
  Check {{
    #[arg(default_value = "config.yml")]
    file: PathBuf,
  }},
  Run {{
    #[arg(default_value = ".")]
    dir: PathBuf,
  }},
}}

fn resolve_config(cli_path: PathBuf, positional: Option<PathBuf>) -> PathBuf {{
  if cli_path.as_path() != Path::new("config.yml") {{
    return if cli_path.is_dir() {{
      if cli_path.join("config.yml").is_file() {{
        cli_path.join("config.yml")
      }} else if cli_path.join("config.yaml").is_file() {{
        cli_path.join("config.yaml")
      }} else {{
        cli_path.join("config.yml")
      }}
    }} else {{
      cli_path
    }};
  }}
  if let Some(pos) = positional
    && pos.as_path() != Path::new(".")
    && pos.as_path() != Path::new("config.yml")
  {{
    return if pos.is_dir() {{
      if pos.join("config.yaml").is_file() && !pos.join("config.yml").is_file() {{
        pos.join("config.yaml")
      }} else {{
        pos.join("config.yml")
      }}
    }} else {{
      pos
    }};
  }}
  for var in ["PHILIA_CONFIG", "PHILIA_CONFIG_PATH"] {{
    if let Ok(env_cfg) = std::env::var(var)
      && !env_cfg.trim().is_empty()
    {{
      return PathBuf::from(env_cfg);
    }}
  }}
  if !cli_path.exists() && PathBuf::from("config.yaml").is_file() {{
    return PathBuf::from("config.yaml");
  }}
  cli_path
}}

#[tokio::main]
async fn main() -> ExitCode {{
  let filter = std::env::var("PHILIA_LOG")
    .or_else(|_| std::env::var("RUST_LOG"))
    .unwrap_or_else(|_| "info".to_string());
  let _ = tracing_subscriber::fmt().with_env_filter(filter).try_init();

  let cli = Cli::parse();
  let res = match cli.command.unwrap_or_else(|| Commands::Run {{
    dir: PathBuf::from("."),
  }}) {{
    Commands::Init {{ name, force }} => {{
      let config_path = resolve_config(cli.config, None);
      if config_path.exists() && !force {{
        Err(philia_util::PhiliaError::msg(format!(
          "{{}} already exists (pass --force to overwrite)",
          config_path.display()
        )))
      }} else {{
        AppConfig::default_config(&name).and_then(|cfg| {{
          let yaml = serde_yaml_ng::to_string(&cfg)
            .map_err(|e| philia_util::PhiliaError::msg(e.to_string()))?;
          std::fs::write(&config_path, yaml)
            .map_err(|e| philia_util::PhiliaError::msg(e.to_string()))
        }})
      }}
    }}
    Commands::Check {{ file }} => {{
      let config_path = resolve_config(cli.config, Some(file));
      AppConfig::load(&config_path).map(|cfg| {{
        println!("OK: {{}}", cfg.name);
      }})
    }}
    Commands::Run {{ dir }} => {{
      let config_path = resolve_config(cli.config, Some(dir));
      run_from_config(&config_path).await
    }}
  }};

  match res {{
    Ok(()) => ExitCode::SUCCESS,
    Err(err) => {{
      eprintln!("error: {{err}}");
      ExitCode::FAILURE
    }}
  }}
}}
"##
  );

  std::fs::create_dir_all(target_dir.join("src")).map_err(|e| {
    PhiliaError::msg(format!(
      "failed to create {}: {e}",
      target_dir.join("src").display()
    ))
  })?;
  std::fs::write(target_dir.join("Cargo.toml"), cargo_toml)
    .map_err(|e| PhiliaError::msg(format!("failed to write Cargo.toml: {e}")))?;
  std::fs::write(target_dir.join("rustfmt.toml"), rustfmt_toml)
    .map_err(|e| PhiliaError::msg(format!("failed to write rustfmt.toml: {e}")))?;
  std::fs::write(target_dir.join(".gitignore"), gitignore)
    .map_err(|e| PhiliaError::msg(format!("failed to write .gitignore: {e}")))?;
  std::fs::write(target_dir.join("src").join("lib.rs"), lib_rs)
    .map_err(|e| PhiliaError::msg(format!("failed to write src/lib.rs: {e}")))?;
  std::fs::write(target_dir.join("src").join("main.rs"), main_rs)
    .map_err(|e| PhiliaError::msg(format!("failed to write src/main.rs: {e}")))?;

  let philia_yml = format!(
    "# yaml-language-server: $schema=https://p.trss.me/schema/philia-manifest.schema.json\n\
name: {name}\n\
version: 0.0.1\n\
description: {desc}\n\
role: {role_str}\n"
  );
  std::fs::write(target_dir.join("philia.yml"), philia_yml)
    .map_err(|e| PhiliaError::msg(format!("failed to write philia.yml: {e}")))?;

  if opts.role == ProjectKind::App {
    let lib_dir = target_dir.join("lib");
    std::fs::create_dir_all(&lib_dir)
      .map_err(|e| PhiliaError::msg(format!("failed to create lib/: {e}")))?;
    std::fs::write(lib_dir.join("app.js"), generate_ts_host_bridge_js(name))
      .map_err(|e| PhiliaError::msg(format!("failed to write lib/app.js: {e}")))?;
  }

  inspect_rust_plugin_dir(&target_dir, name, container)
    .ok_or_else(|| PhiliaError::msg("failed to inspect newly scaffolded Rust plugin"))
}

/// Generate a zero-dependency `lib/app.js` wrapper allowing TypeScript `Philia` (`node . tui`)
/// to also discover and supervise a Rust binary plugin placed in `plugin/<name>/`.
pub fn generate_ts_host_bridge_js(bin_name: &str) -> String {
  format!(
    r#"import {{ spawn, spawnSync }} from "node:child_process"
import fs from "node:fs"
import path from "node:path"
import {{ Common }} from "philia/project"

const PLUGIN_DIR = path.resolve(import.meta.dirname, "..")
const BIN_NAME = process.platform === "win32" ? "{bin_name}.exe" : "{bin_name}"

function resolveBinary() {{
  for (const rel of [
    path.join("target", "release", BIN_NAME),
    path.join("target", "debug", BIN_NAME),
    BIN_NAME,
    path.join("bin", BIN_NAME),
  ]) {{
    const candidate = path.join(PLUGIN_DIR, rel)
    if (fs.existsSync(candidate)) return candidate
  }}
  return null
}}

export class Project extends Common.Project {{
  child = null

  static async createConfig(name) {{
    const base = await Common.Project.createConfig(name)
    return {{ ...base, plugin: "{bin_name}" }}
  }}

  verifyConfig() {{}}

  async start() {{
    let bin = resolveBinary()
    if (!bin) {{
      const build = spawnSync("cargo", ["build", "--release"], {{
        cwd: PLUGIN_DIR,
        stdio: "inherit",
      }})
      if (build.status !== 0) throw new Error(`cargo build failed (${{build.status}})`)
      bin = resolveBinary()
    }}
    if (!bin) throw new Error(`Rust plugin binary not found in ${{PLUGIN_DIR}}`)
    const child = spawn(bin, ["run", "--config", "config.yml"], {{
      cwd: process.cwd(),
      env: {{ ...process.env, PHILIA_MANAGER_HOSTED: "1" }},
      stdio: ["ignore", "pipe", "pipe"],
    }})
    child.stdout?.on("data", chunk => this.logger.info(String(chunk).trimEnd()))
    child.stderr?.on("data", chunk => this.logger.error(String(chunk).trimEnd()))
    this.child = child
  }}

  async stop() {{
    const child = this.child
    this.child = null
    if (!child || child.exitCode !== null) return
    child.kill("SIGTERM")
  }}
}}
"#
  )
}

/// Build a discovered Rust or TypeScript plugin and return its compiled entry path.
pub async fn build_plugin(plugin: &DiscoveredPlugin, release: bool) -> Result<PathBuf> {
  match plugin.runtime {
    PluginRuntime::Rust => {
      let mut cmd = Command::new("cargo");
      cmd.arg("build");
      if release {
        cmd.arg("--release");
      }
      if let Some(ref bin) = plugin.bin_name {
        cmd.arg("--bin").arg(bin);
      }
      cmd.current_dir(&plugin.dir);
      let output = cmd.output().await.map_err(|e| {
        PhiliaError::msg(format!(
          "failed to invoke cargo build in {}: {e}",
          plugin.dir.display()
        ))
      })?;
      if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(PhiliaError::msg(format!(
          "cargo build failed for '{}':\n{}",
          plugin.dir_name,
          stderr.trim()
        )));
      }
      let bin_name = plugin
        .bin_name
        .as_deref()
        .unwrap_or(plugin.package_name.as_str());
      let (resolved, _) = resolve_rust_plugin_binary(&plugin.dir, bin_name);
      resolved.ok_or_else(|| {
        PhiliaError::msg(format!(
          "cargo build succeeded but binary '{}' was not found in {}",
          bin_name,
          plugin.dir.display()
        ))
      })
    }
    PluginRuntime::TypeScript => {
      let pnpm_bin = if cfg!(windows) { "pnpm.cmd" } else { "pnpm" };
      let npm_bin = if cfg!(windows) { "npm.cmd" } else { "npm" };
      let mut tried_pnpm = false;
      let output = match Command::new(pnpm_bin)
        .arg("run")
        .arg("build")
        .current_dir(&plugin.dir)
        .output()
        .await
      {
        Ok(out) => {
          tried_pnpm = true;
          out
        }
        Err(_) => Command::new(npm_bin)
          .arg("run")
          .arg("build")
          .current_dir(&plugin.dir)
          .output()
          .await
          .map_err(|e| {
            PhiliaError::msg(format!(
              "failed to invoke pnpm/npm build in {}: {e}",
              plugin.dir.display()
            ))
          })?,
      };
      if !output.status.success() {
        let tool = if tried_pnpm { "pnpm" } else { "npm" };
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(PhiliaError::msg(format!(
          "{tool} run build failed for '{}':\n{}",
          plugin.dir_name,
          stderr.trim()
        )));
      }
      let mut refreshed = plugin.clone();
      refreshed.refresh();
      refreshed.entry_path.ok_or_else(|| {
        PhiliaError::msg(format!(
          "TypeScript build succeeded but lib/app.js or lib/impl.js not found in {}",
          plugin.dir.display()
        ))
      })
    }
  }
}

/// Configuration file schema (`Project/{App|Impl}/<name>/config.yml`) for external Rust or TS plugins.
fn default_plugin_philia_rpc() -> PhiliaRpcConfig {
  crate::ConfigBuilder::philia_socket_server(None).expect("valid default socket server")
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PluginProjectConfig {
  #[serde(default = "new_ulid")]
  pub id: String,
  pub name: String,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub plugin: Option<String>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub runtime: Option<PluginRuntime>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub binary: Option<String>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub args: Option<Vec<String>>,
  #[serde(default = "default_plugin_philia_rpc")]
  pub philia: PhiliaRpcConfig,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub logger: Option<LoggerConfig>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub manager: Option<ManagerConfig>,
  #[serde(flatten)]
  pub extra: BTreeMap<String, Value>,
}

impl PluginProjectConfig {
  pub fn verify(&self) -> Result<()> {
    if self.name.trim().is_empty() {
      return Err(PhiliaError::new(
        "TypeError",
        "Plugin project name cannot be empty",
      ));
    }
    self.philia.verify()?;
    if let Some(ref mgr) = self.manager {
      mgr.verify()?;
    }
    Ok(())
  }

  pub fn load(config_path: &Path) -> Result<Self> {
    let raw = std::fs::read_to_string(config_path)
      .map_err(|e| PhiliaError::msg(format!("failed to read {}: {e}", config_path.display())))?;
    let cfg: Self = serde_yaml_ng::from_str(&raw)
      .map_err(|e| PhiliaError::msg(format!("invalid YAML in {}: {e}", config_path.display())))?;
    cfg.verify()?;
    Ok(cfg)
  }

  pub fn save(&self, config_path: &Path) -> Result<()> {
    self.verify()?;
    if let Some(parent) = config_path.parent() {
      std::fs::create_dir_all(parent)
        .map_err(|e| PhiliaError::msg(format!("failed to create {}: {e}", parent.display())))?;
    }
    let yaml = serde_yaml_ng::to_string(self)
      .map_err(|e| PhiliaError::msg(format!("failed to serialize YAML: {e}")))?;
    std::fs::write(config_path, yaml)
      .map_err(|e| PhiliaError::msg(format!("failed to write {}: {e}", config_path.display())))
  }
}

/// Create a new project instance directory `<project_root>/{App|Impl}/<instance_name>/config.yml`
/// bound to a discovered Rust or TypeScript plugin.
pub fn plugin_schema_requires_philia(plugin: &DiscoveredPlugin) -> bool {
  let Some(ref schema) = plugin.config_schema else {
    return true;
  };
  let Some(props) = schema.get("properties").and_then(Value::as_object) else {
    return true;
  };
  props.contains_key("philia")
}

pub fn create_plugin_project_with_schema_extra(
  project_root: &Path,
  plugin: &DiscoveredPlugin,
  instance_name: &str,
  kind: ProjectKind,
  philia: Option<PhiliaRpcConfig>,
  extra: BTreeMap<String, Value>,
) -> Result<PathBuf> {
  let trimmed = instance_name.trim();
  if !is_valid_plugin_name(trimmed) {
    return Err(PhiliaError::new(
      "TypeError",
      format!("invalid project instance name '{trimmed}'"),
    ));
  }
  let instance_dir = project_root.join(kind.dir_name()).join(trimmed);
  if instance_dir.exists() {
    return Err(PhiliaError::msg(format!(
      "project already exists: {}",
      instance_dir.display()
    )));
  }

  if let Some(philia_cfg) = philia {
    let cfg = PluginProjectConfig {
      id: new_ulid(),
      name: trimmed.to_string(),
      plugin: Some(plugin.dir_name.clone()),
      runtime: Some(plugin.runtime),
      binary: None,
      args: if plugin.default_args.is_empty() {
        None
      } else {
        Some(plugin.default_args.clone())
      },
      philia: philia_cfg,
      logger: None,
      manager: None,
      extra,
    };
    cfg.save(&instance_dir.join("config.yml"))?;
  } else {
    std::fs::create_dir_all(&instance_dir)
      .map_err(|e| PhiliaError::msg(format!("failed to create {}: {e}", instance_dir.display())))?;
    let mut doc = serde_yaml_ng::Mapping::new();
    doc.insert(
      serde_yaml_ng::Value::String("id".into()),
      serde_yaml_ng::Value::String(new_ulid()),
    );
    doc.insert(
      serde_yaml_ng::Value::String("name".into()),
      serde_yaml_ng::Value::String(plugin.dir_name.clone()),
    );
    doc.insert(
      serde_yaml_ng::Value::String("plugin".into()),
      serde_yaml_ng::Value::String(plugin.dir_name.clone()),
    );
    for (k, v) in extra {
      if k == "id" || k == "name" || k == "plugin" {
        continue;
      }
      if let Ok(yv) = serde_yaml_ng::to_value(v) {
        doc.insert(serde_yaml_ng::Value::String(k), yv);
      }
    }
    let yaml = serde_yaml_ng::to_string(&serde_yaml_ng::Value::Mapping(doc))
      .map_err(|e| PhiliaError::msg(format!("failed to serialize YAML: {e}")))?;
    let cfg_path = instance_dir.join("config.yml");
    std::fs::write(&cfg_path, yaml)
      .map_err(|e| PhiliaError::msg(format!("failed to write {}: {e}", cfg_path.display())))?;
  }
  Ok(instance_dir)
}

pub fn create_plugin_project_instance(
  project_root: &Path,
  plugin: &DiscoveredPlugin,
  instance_name: &str,
  kind: ProjectKind,
  philia: PhiliaRpcConfig,
) -> Result<PathBuf> {
  create_plugin_project_with_schema_extra(
    project_root,
    plugin,
    instance_name,
    kind,
    Some(philia),
    BTreeMap::new(),
  )
}

fn write_file_atomic(target: &Path, content: &[u8]) -> Result<()> {
  use std::io::Write;
  use std::time::{SystemTime, UNIX_EPOCH};

  let parent = target.parent().unwrap_or_else(|| Path::new("."));
  std::fs::create_dir_all(parent)
    .map_err(|e| PhiliaError::msg(format!("failed to create dir {}: {e}", parent.display())))?;
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map(|d| d.as_nanos())
    .unwrap_or(0);
  let file_name = target
    .file_name()
    .and_then(|n| n.to_str())
    .unwrap_or("config.yml");
  let tmp_path = parent.join(format!(".{file_name}.tmp-{}-{nanos}", std::process::id()));

  let mut opts = std::fs::OpenOptions::new();
  opts.write(true).create_new(true);
  #[cfg(unix)]
  {
    use std::os::unix::fs::OpenOptionsExt;
    opts.mode(0o600);
  }
  let mut file = opts
    .open(&tmp_path)
    .map_err(|e| PhiliaError::msg(format!("failed to create temp {}: {e}", tmp_path.display())))?;
  if let Err(err) = file.write_all(content).and_then(|()| file.sync_all()) {
    drop(file);
    let _ = std::fs::remove_file(&tmp_path);
    return Err(PhiliaError::msg(format!(
      "failed to write temp {}: {err}",
      tmp_path.display()
    )));
  }
  drop(file);

  match std::fs::rename(&tmp_path, target) {
    Ok(()) => Ok(()),
    Err(rename_err) => {
      #[cfg(windows)]
      {
        if target.exists() {
          let backup = parent.join(format!(".{file_name}.bak-{}-{nanos}", std::process::id()));
          if std::fs::rename(target, &backup).is_ok() {
            if std::fs::rename(&tmp_path, target).is_ok() {
              let _ = std::fs::remove_file(&backup);
              return Ok(());
            }
            let _ = std::fs::rename(&backup, target);
          }
        }
      }
      let _ = std::fs::remove_file(&tmp_path);
      Err(PhiliaError::msg(format!(
        "failed to atomically replace {}: {rename_err}",
        target.display()
      )))
    }
  }
}

/// Safely remove `target_dir` only if it is a real (non-symlink) directory strictly contained
/// as a direct child of `parent_dir`.
pub fn remove_contained_dir(parent_dir: &Path, target_dir: &Path) -> Result<()> {
  let meta = match std::fs::symlink_metadata(target_dir) {
    Ok(m) => m,
    Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
    Err(e) => {
      return Err(PhiliaError::msg(format!(
        "failed to stat directory {}: {e}",
        target_dir.display()
      )));
    }
  };
  if meta.file_type().is_symlink() || !meta.is_dir() {
    return Err(PhiliaError::msg(format!(
      "refusing to delete non-directory or symlink: {}",
      target_dir.display()
    )));
  }
  let canon_parent = std::fs::canonicalize(parent_dir).map_err(|e| {
    PhiliaError::msg(format!(
      "failed to canonicalize parent directory {}: {e}",
      parent_dir.display()
    ))
  })?;
  let canon_target = std::fs::canonicalize(target_dir).map_err(|e| {
    PhiliaError::msg(format!(
      "failed to canonicalize target directory {}: {e}",
      target_dir.display()
    ))
  })?;
  if canon_target == canon_parent || canon_target.parent() != Some(canon_parent.as_path()) {
    return Err(PhiliaError::msg(format!(
      "refusing to delete directory outside parent root: {}",
      target_dir.display()
    )));
  }
  std::fs::remove_dir_all(&canon_target).map_err(|e| {
    PhiliaError::msg(format!(
      "failed to remove directory {}: {e}",
      target_dir.display()
    ))
  })
}

/// Validate and save raw YAML edits into `<project_dir>/config.yml`, ensuring the YAML parses
/// and contains a valid `philia` RPC configuration section.
pub fn write_validated_project_yaml(project_dir: &Path, raw_yaml: &str) -> Result<PathBuf> {
  let doc: serde_yaml_ng::Value = serde_yaml_ng::from_str(raw_yaml)
    .map_err(|e| PhiliaError::new("TypeError", format!("invalid YAML syntax: {e}")))?;
  let is_service_plugin = doc
    .get("plugin")
    .or_else(|| doc.get("name"))
    .and_then(serde_yaml_ng::Value::as_str)
    .is_some_and(|n| n.eq_ignore_ascii_case("Philia-WebUI"));
  if let Some(philia_val) = doc.get("philia") {
    let philia_cfg: PhiliaRpcConfig = serde_yaml_ng::from_value(philia_val.clone())
      .map_err(|e| PhiliaError::new("TypeError", format!("invalid 'philia' section: {e}")))?;
    philia_cfg.verify()?;
  } else if !is_service_plugin {
    return Err(PhiliaError::new(
      "TypeError",
      "config.yml must contain a 'philia' section",
    ));
  }

  let target =
    resolve_project_config_file(project_dir).unwrap_or_else(|| project_dir.join("config.yml"));
  write_file_atomic(&target, raw_yaml.as_bytes())?;
  Ok(target)
}

/// Delete a project instance directory under `Project/{Impl|App}/<name>`.
pub fn remove_project_instance(project_dir: &Path) -> Result<()> {
  let meta = std::fs::symlink_metadata(project_dir).map_err(|e| {
    if e.kind() == std::io::ErrorKind::NotFound {
      PhiliaError::msg(format!(
        "project directory does not exist: {}",
        project_dir.display()
      ))
    } else {
      PhiliaError::msg(format!(
        "failed to stat project directory {}: {e}",
        project_dir.display()
      ))
    }
  })?;
  if meta.file_type().is_symlink() || !meta.is_dir() {
    return Err(PhiliaError::msg(format!(
      "refusing to delete non-directory or symlink project path: {}",
      project_dir.display()
    )));
  }
  let parent = project_dir.parent().ok_or_else(|| {
    PhiliaError::msg(format!(
      "refusing to delete root directory: {}",
      project_dir.display()
    ))
  })?;
  let kind_name = parent
    .file_name()
    .and_then(|n| n.to_str())
    .unwrap_or_default();
  let project_root_name = parent
    .parent()
    .and_then(|p| p.file_name())
    .and_then(|n| n.to_str())
    .unwrap_or_default();
  if !(kind_name.eq_ignore_ascii_case("Impl") || kind_name.eq_ignore_ascii_case("App"))
    || !project_root_name.eq_ignore_ascii_case("Project")
  {
    return Err(PhiliaError::msg(format!(
      "refusing to delete directory outside Project/{{Impl|App}}: {}",
      project_dir.display()
    )));
  }
  remove_contained_dir(parent, project_dir)
}

/// Delete a workspace plugin directory under `plugin/<name>` or `plugins/<name>`.
pub fn remove_workspace_plugin(plugin: &DiscoveredPlugin) -> Result<()> {
  let meta = std::fs::symlink_metadata(&plugin.dir).map_err(|e| {
    if e.kind() == std::io::ErrorKind::NotFound {
      PhiliaError::msg(format!(
        "plugin directory does not exist: {}",
        plugin.dir.display()
      ))
    } else {
      PhiliaError::msg(format!(
        "failed to stat plugin directory {}: {e}",
        plugin.dir.display()
      ))
    }
  })?;
  if meta.file_type().is_symlink() || !meta.is_dir() {
    return Err(PhiliaError::msg(format!(
      "refusing to delete non-directory or symlink plugin path: {}",
      plugin.dir.display()
    )));
  }
  let parent = plugin.dir.parent().ok_or_else(|| {
    PhiliaError::msg(format!(
      "refusing to delete root plugin directory: {}",
      plugin.dir.display()
    ))
  })?;
  let parent_name = parent
    .file_name()
    .and_then(|n| n.to_str())
    .unwrap_or_default();
  if !(parent_name.eq_ignore_ascii_case("plugin") || parent_name.eq_ignore_ascii_case("plugins")) {
    return Err(PhiliaError::msg(format!(
      "refusing to delete directory outside plugin(s) root: {}",
      plugin.dir.display()
    )));
  }
  remove_contained_dir(parent, &plugin.dir)
}

/// Strip ANSI CSI / OSC terminal escape sequences from child process log lines.
pub fn strip_ansi_escapes(input: &str) -> String {
  if !input.contains('\x1b') {
    return input.trim_end_matches('\r').to_string();
  }
  let mut out = String::with_capacity(input.len());
  let mut chars = input.chars().peekable();
  while let Some(ch) = chars.next() {
    if ch == '\x1b' {
      match chars.peek().copied() {
        Some('[') => {
          chars.next();
          for c in chars.by_ref() {
            if ('@'..='~').contains(&c) {
              break;
            }
          }
        }
        Some(']') => {
          chars.next();
          while let Some(c) = chars.next() {
            if c == '\x07' {
              break;
            }
            if c == '\x1b' && chars.peek() == Some(&'\\') {
              chars.next();
              break;
            }
          }
        }
        Some(_) => {
          chars.next();
        }
        None => {}
      }
    } else if ch != '\r' {
      out.push(ch);
    }
  }
  out
}

fn contains_level_token(upper: &str, token: &str) -> bool {
  upper
    .split(|c: char| !c.is_ascii_alphabetic())
    .any(|word| word == token)
}

fn infer_log_level(plain_line: &str, default_level: LoggerLevel) -> LoggerLevel {
  let upper = plain_line.trim_start().to_ascii_uppercase();
  if contains_level_token(&upper, "FATAL") {
    LoggerLevel::FATAL
  } else if contains_level_token(&upper, "ERROR") {
    LoggerLevel::ERROR
  } else if contains_level_token(&upper, "WARN") || contains_level_token(&upper, "WARNING") {
    LoggerLevel::WARN
  } else if contains_level_token(&upper, "DEBUG") {
    LoggerLevel::DEBUG
  } else if contains_level_token(&upper, "TRACE") {
    LoggerLevel::TRACE
  } else if contains_level_token(&upper, "INFO") {
    LoggerLevel::INFO
  } else {
    default_level
  }
}

/// Supervised external plugin process (Rust binary or TypeScript/Node module) implementing [`ManagedProject`].
pub struct ExternalPluginProject {
  config: PluginProjectConfig,
  project_dir: PathBuf,
  workspace_root: PathBuf,
  auto_build: bool,
  release_build: bool,
  logger_manager: Mutex<Option<Arc<LoggerManager>>>,
  child: Mutex<Option<Child>>,
  log_tasks: Mutex<Vec<JoinHandle<()>>>,
}

impl ExternalPluginProject {
  pub fn new(
    config: PluginProjectConfig,
    project_dir: impl Into<PathBuf>,
    workspace_root: impl Into<PathBuf>,
  ) -> Self {
    Self {
      config,
      project_dir: project_dir.into(),
      workspace_root: workspace_root.into(),
      auto_build: true,
      release_build: false,
      logger_manager: Mutex::new(None),
      child: Mutex::new(None),
      log_tasks: Mutex::new(Vec::new()),
    }
  }

  pub fn with_auto_build(mut self, auto_build: bool, release_build: bool) -> Self {
    self.auto_build = auto_build;
    self.release_build = release_build;
    self
  }

  pub async fn attach_logger_manager(&self, logger: Arc<LoggerManager>) {
    *self.logger_manager.lock().await = Some(logger);
  }

  pub fn config(&self) -> &PluginProjectConfig {
    &self.config
  }

  fn resolve_plugin(&self) -> Option<DiscoveredPlugin> {
    let key = self
      .config
      .plugin
      .as_deref()
      .unwrap_or(self.config.name.as_str());
    find_workspace_plugin(&self.workspace_root, key)
  }

  async fn build_command(&self) -> Result<Command> {
    let config_file = resolve_project_config_file(&self.project_dir)
      .unwrap_or_else(|| self.project_dir.join("config.yml"));

    let expand_arg = |arg: &str| -> String {
      arg
        .replace("{dir}", &self.project_dir.to_string_lossy())
        .replace("{config}", &config_file.to_string_lossy())
    };

    if let Some(ref explicit_bin) = self.config.binary {
      let mut bin_path = {
        let p = Path::new(explicit_bin);
        if p.is_absolute() {
          p.to_path_buf()
        } else {
          self.workspace_root.join(p)
        }
      };
      if !bin_path.is_file() && cfg!(windows) {
        let with_exe = PathBuf::from(executable_filename(&bin_path.to_string_lossy()));
        if with_exe.is_file() {
          bin_path = with_exe;
        }
      }
      if !bin_path.is_file() {
        return Err(PhiliaError::msg(format!(
          "configured plugin binary not found: {}",
          bin_path.display()
        )));
      }
      let mut cmd = Command::new(bin_path);
      if let Some(ref custom_args) = self.config.args {
        cmd.args(custom_args.iter().map(|a| expand_arg(a)));
      } else {
        cmd.arg("run").arg(&self.project_dir);
      }
      return Ok(cmd);
    }

    let mut plugin = self.resolve_plugin().ok_or_else(|| {
      let key = self
        .config
        .plugin
        .as_deref()
        .unwrap_or(self.config.name.as_str());
      PhiliaError::msg(format!(
        "plugin '{}' not found under {}/plugin or {}/plugins",
        key,
        self.workspace_root.display(),
        self.workspace_root.display()
      ))
    })?;
    plugin.refresh();

    match plugin.runtime {
      PluginRuntime::Rust => {
        let bin_path = match plugin.entry_path {
          Some(ref p) if p.is_file() => p.clone(),
          _ if self.auto_build => build_plugin(&plugin, self.release_build).await?,
          _ => {
            return Err(PhiliaError::msg(format!(
              "Rust plugin '{}' is not built yet (run `philia-rs plugin build {}`)",
              plugin.dir_name, plugin.dir_name
            )));
          }
        };
        let mut cmd = Command::new(bin_path);
        if let Some(ref custom_args) = self.config.args {
          cmd.args(custom_args.iter().map(|a| expand_arg(a)));
        } else if !plugin.default_args.is_empty() {
          cmd.args(plugin.default_args.iter().map(|a| expand_arg(a)));
        } else {
          cmd.arg("run").arg(&self.project_dir);
        }
        Ok(cmd)
      }
      PluginRuntime::TypeScript => {
        let entry_js = match plugin.entry_path {
          Some(ref p) if p.is_file() => p.clone(),
          _ if self.auto_build => build_plugin(&plugin, self.release_build).await?,
          _ => {
            return Err(PhiliaError::msg(format!(
              "TypeScript plugin '{}' has no built entry in lib/app.js or lib/impl.js",
              plugin.dir_name
            )));
          }
        };
        // Launch Node.js loading the plugin's exported `Project` class against `config.yml`.
        let bootstrap = r#"
import fs from "node:fs";
import { createRequire } from "node:module";
import { pathToFileURL } from "node:url";
const [entryPath, cfgPath] = process.argv.slice(1);
const mod = await import(pathToFileURL(entryPath).href);
let cfg = {};
try {
  const req = createRequire(entryPath);
  const YAML = req("yaml");
  cfg = (YAML.parse ?? YAML.default?.parse)(fs.readFileSync(cfgPath, "utf8"));
} catch {
  const YAML = await import("yaml").catch(() => null);
  if (YAML) cfg = (YAML.parse ?? YAML.default.parse)(fs.readFileSync(cfgPath, "utf8"));
  else cfg = JSON.parse(fs.readFileSync(cfgPath, "utf8"));
}
if (typeof mod.Project === "function") {
  const inst = new mod.Project(cfg);
  if (typeof inst.start === "function") await inst.start();
  const shutdown = async () => {
    if (typeof inst.stop === "function") await inst.stop();
    process.exit(0);
  };
  process.on("SIGTERM", shutdown);
  process.on("SIGINT", shutdown);
}
"#;
        let mut cmd = Command::new("node");
        cmd
          .arg("--input-type=module")
          .arg("-e")
          .arg(bootstrap)
          .arg(entry_js)
          .arg(&config_file);
        Ok(cmd)
      }
    }
  }
}

#[async_trait]
impl ManagedProject for ExternalPluginProject {
  fn name(&self) -> &str {
    &self.config.name
  }

  fn verify_config(&self) -> Result<()> {
    self.config.verify()
  }

  async fn start(&self) -> Result<()> {
    self.config.verify()?;
    if self.child.lock().await.is_some() {
      return Err(PhiliaError::msg("external plugin process already running"));
    }

    let config_file = resolve_project_config_file(&self.project_dir)
      .unwrap_or_else(|| self.project_dir.join("config.yml"));

    let mut cmd = self.build_command().await?;
    cmd
      .current_dir(&self.project_dir)
      .env("PHILIA_MANAGER_HOSTED", "1")
      .env("PHILIA_MANAGED", "1")
      .env("PHILIA_PROJECT_DIR", &self.project_dir)
      .env("PHILIA_CONFIG", &config_file)
      .env("PHILIA_CONFIG_PATH", &config_file)
      .stdin(Stdio::null())
      .stdout(Stdio::piped())
      .stderr(Stdio::piped())
      .kill_on_drop(true);
    #[cfg(unix)]
    {
      cmd.process_group(0);
    }

    let mut child = cmd.spawn().map_err(|e| {
      PhiliaError::msg(format!(
        "failed to spawn plugin process for '{}': {e}",
        self.config.name
      ))
    })?;

    let log_dir = self.project_dir.join("Log").join("runtime");
    let _ = std::fs::create_dir_all(&log_dir);
    let log_file_path = log_dir.join("plugin.log");

    let logger_opt = self.logger_manager.lock().await.clone();
    let early_stderr = Arc::new(Mutex::new(Vec::<String>::new()));
    let first_log_seen = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let first_log_notify = Arc::new(tokio::sync::Notify::new());
    let mut tasks = Vec::new();

    if let Some(stdout) = child.stdout.take() {
      let name = self.config.name.clone();
      let logger = logger_opt.clone();
      let file_path = log_file_path.clone();
      let seen = Arc::clone(&first_log_seen);
      let notify = Arc::clone(&first_log_notify);
      tasks.push(tokio::spawn(async move {
        let mut lines = BufReader::new(stdout).lines();
        while let Ok(Some(raw_line)) = lines.next_line().await {
          let line = strip_ansi_escapes(&raw_line);
          if line.trim().is_empty() {
            continue;
          }
          append_log_file(&file_path, "OUT", &line);
          if let Some(ref lm) = logger {
            let lvl = infer_log_level(&line, LoggerLevel::INFO);
            lm.log(name.clone(), lvl, vec![line]).await;
          }
          if !seen.swap(true, std::sync::atomic::Ordering::SeqCst) {
            notify.notify_waiters();
          }
        }
      }));
    }

    let mut stderr_task_opt = None;
    if let Some(stderr) = child.stderr.take() {
      let name = self.config.name.clone();
      let logger = logger_opt;
      let file_path = log_file_path;
      let early_err = Arc::clone(&early_stderr);
      let seen = Arc::clone(&first_log_seen);
      let notify = Arc::clone(&first_log_notify);
      stderr_task_opt = Some(tokio::spawn(async move {
        let mut lines = BufReader::new(stderr).lines();
        while let Ok(Some(raw_line)) = lines.next_line().await {
          let line = strip_ansi_escapes(&raw_line);
          if line.trim().is_empty() {
            continue;
          }
          {
            let mut guard = early_err.lock().await;
            if guard.len() < 32 {
              guard.push(line.clone());
            }
          }
          append_log_file(&file_path, "ERR", &line);
          if let Some(ref lm) = logger {
            let lvl = infer_log_level(&line, LoggerLevel::WARN);
            lm.log(name.clone(), lvl, vec![line]).await;
          }
          if !seen.swap(true, std::sync::atomic::Ordering::SeqCst) {
            notify.notify_waiters();
          }
        }
      }));
    }
    if let Some(t) = stderr_task_opt {
      tasks.push(t);
    }

    // Brief early check so immediate binary/config crashes fail startup cleanly.
    tokio::time::sleep(std::time::Duration::from_millis(60)).await;
    if let Ok(Some(status)) = child.try_wait()
      && !status.success()
    {
      tokio::time::sleep(std::time::Duration::from_millis(30)).await;
      for t in tasks {
        t.abort();
      }
      let err_text = early_stderr.lock().await.join("\n");
      return Err(PhiliaError::msg(format!(
        "plugin '{}' exited immediately ({status}): {}",
        self.config.name,
        err_text.trim()
      )));
    }

    // Allow initial startup banner lines to flush into LoggerManager on slower CI runners.
    if !first_log_seen.load(std::sync::atomic::Ordering::SeqCst) {
      let _ = tokio::time::timeout(
        std::time::Duration::from_millis(250),
        first_log_notify.notified(),
      )
      .await;
    }

    *self.log_tasks.lock().await = tasks;
    *self.child.lock().await = Some(child);
    Ok(())
  }

  async fn stop(&self) -> Result<()> {
    if let Some(mut child) = self.child.lock().await.take() {
      #[cfg(unix)]
      if let Some(pid) = child.id()
        && let Ok(raw_pid) = i32::try_from(pid)
      {
        unsafe extern "C" {
          fn kill(pid: i32, sig: i32) -> i32;
        }
        // SIGTERM is 15 on Linux, macOS, FreeBSD, OpenBSD, and NetBSD.
        // Signal the entire process group first so child helpers do not hold stdio pipes open.
        unsafe {
          if kill(-raw_pid, 15) != 0 {
            let _ = kill(raw_pid, 15);
          }
        }
      }
      #[cfg(unix)]
      {
        let waited =
          tokio::time::timeout(std::time::Duration::from_millis(1200), child.wait()).await;
        if waited.is_err() {
          if let Some(pid) = child.id()
            && let Ok(raw_pid) = i32::try_from(pid)
          {
            unsafe extern "C" {
              fn kill(pid: i32, sig: i32) -> i32;
            }
            unsafe {
              let _ = kill(-raw_pid, 9);
            }
          }
          let _ = child.kill().await;
          let _ = child.wait().await;
        }
      }
      #[cfg(not(unix))]
      {
        if child.try_wait().ok().flatten().is_none() {
          let _ = child.kill().await;
        }
        let _ = child.wait().await;
      }
    }
    let tasks: Vec<_> = self.log_tasks.lock().await.drain(..).collect();
    for t in tasks {
      t.abort();
    }
    Ok(())
  }
}

fn append_log_file(path: &Path, stream: &str, line: &str) {
  if let Ok(mut f) = std::fs::OpenOptions::new()
    .create(true)
    .append(true)
    .open(path)
  {
    let _ = writeln!(f, "[{stream}] {line}");
  }
}
