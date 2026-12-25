use std::collections::VecDeque;
use std::io::{self, BufRead, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use philia_project::{
  ConfigBuilder, DiscoveredPlugin, LoggerLevel, ManagerClient, OneBotv11ServerConfig,
  OneBotv11ServerType, PhiliaRpcConfig, PhiliaRpcPath, PhiliaRpcRole, PhiliaRpcType, ProjectKind,
  ScaffoldRustPluginOptions, ScannedProject, ServerPath, build_plugin,
  create_plugin_project_instance, create_plugin_project_with_schema_extra,
  discover_workspace_plugins, plugin_schema_requires_philia, remove_project_instance,
  remove_workspace_plugin, resolve_project_config_file, scaffold_rust_plugin, scan_projects,
  scan_socket_server_projects, write_validated_project_yaml,
};
use philia_util::{PhiliaError, Result};

use crate::runner::{
  load_project_from_config, resolve_config_path_arg, spawn_background_project,
  stop_background_project, wait_shutdown_signal,
};

/// Abstraction over terminal input/output enabling both interactive terminal sessions
/// and deterministic automated integration tests of the full TUI workflow.
pub trait TuiIo: Send + Sync {
  fn println(&self, line: &str);
  fn prompt(&self, label: &str, default: Option<&str>) -> Result<String>;
  fn confirm(&self, question: &str, default: bool) -> Result<bool>;
  fn edit_text(
    &self,
    title: &str,
    current: &str,
    file_hint: Option<&Path>,
  ) -> Result<Option<String>>;
}

/// Interactive terminal I/O implementation supporting `$VISUAL` / `$EDITOR` for file editing.
#[derive(Default)]
pub struct StdioTuiIo;

impl TuiIo for StdioTuiIo {
  fn println(&self, line: &str) {
    println!("{line}");
  }

  fn prompt(&self, label: &str, default: Option<&str>) -> Result<String> {
    let mut stdout = io::stdout();
    if let Some(def) = default {
      let _ = write!(stdout, "{label} [{def}]: ");
    } else {
      let _ = write!(stdout, "{label}: ");
    }
    let _ = stdout.flush();

    let mut line = String::new();
    let n = io::stdin()
      .lock()
      .read_line(&mut line)
      .map_err(|e| PhiliaError::msg(format!("stdin read failed: {e}")))?;
    if n == 0 {
      return Ok(default.unwrap_or("q").to_string());
    }
    let trimmed = line.trim();
    if trimmed.is_empty()
      && let Some(def) = default
    {
      return Ok(def.to_string());
    }
    Ok(trimmed.to_string())
  }

  fn confirm(&self, question: &str, default: bool) -> Result<bool> {
    let hint = if default { "Y/n" } else { "y/N" };
    let ans = self.prompt(&format!("{question} ({hint})"), None)?;
    if ans.is_empty() {
      return Ok(default);
    }
    Ok(matches!(
      ans.to_ascii_lowercase().as_str(),
      "y" | "yes" | "true" | "1"
    ))
  }

  fn edit_text(
    &self,
    title: &str,
    current: &str,
    file_hint: Option<&Path>,
  ) -> Result<Option<String>> {
    if let Ok(editor) = std::env::var("VISUAL").or_else(|_| std::env::var("EDITOR"))
      && !editor.trim().is_empty()
    {
      let temp_path = match file_hint {
        Some(hint) => {
          let ext = hint.extension().and_then(|s| s.to_str()).unwrap_or("yml");
          std::env::temp_dir().join(format!("philia-edit-{}.{ext}", philia_util::new_ulid()))
        }
        None => std::env::temp_dir().join(format!("philia-edit-{}.yml", philia_util::new_ulid())),
      };
      std::fs::write(&temp_path, current)
        .map_err(|e| PhiliaError::msg(format!("failed to prepare temp edit file: {e}")))?;
      let parts: Vec<&str> = editor.split_whitespace().collect();
      let status = if let Some((prog, extra_args)) = parts.split_first() {
        std::process::Command::new(prog)
          .args(extra_args)
          .arg(&temp_path)
          .status()
      } else {
        std::process::Command::new(&editor).arg(&temp_path).status()
      };
      if let Ok(st) = status
        && st.success()
      {
        let updated = std::fs::read_to_string(&temp_path).ok();
        let _ = std::fs::remove_file(&temp_path);
        return Ok(updated.filter(|u| u != current));
      }
      let _ = std::fs::remove_file(&temp_path);
    }

    println!(
      "--- {title} (enter replacement lines, finish with a line containing only '.save' or '.cancel') ---"
    );
    println!("{current}");
    println!("--- Begin input (.save to save, .cancel to abort) ---");
    let stdin = io::stdin();
    let mut lines = Vec::new();
    for line_res in stdin.lock().lines() {
      let line = line_res.map_err(|e| PhiliaError::msg(format!("stdin read failed: {e}")))?;
      if line.trim() == ".cancel" {
        return Ok(None);
      }
      if line.trim() == ".save" {
        let mut out = lines.join("\n");
        if !out.ends_with('\n') {
          out.push('\n');
        }
        return Ok(Some(out));
      }
      lines.push(line);
    }
    Ok(None)
  }
}

/// Deterministic scripted I/O driver for automated TUI testing.
pub struct ScriptedTuiIo {
  inputs: Mutex<VecDeque<String>>,
  edits: Mutex<VecDeque<Option<String>>>,
  outputs: Mutex<Vec<String>>,
}

impl ScriptedTuiIo {
  pub fn new(inputs: impl IntoIterator<Item = impl Into<String>>) -> Self {
    Self {
      inputs: Mutex::new(inputs.into_iter().map(Into::into).collect()),
      edits: Mutex::new(VecDeque::new()),
      outputs: Mutex::new(Vec::new()),
    }
  }

  pub fn with_edits(self, edits: impl IntoIterator<Item = Option<String>>) -> Self {
    *self.edits.lock().expect("edits poisoned") = edits.into_iter().collect();
    self
  }

  pub fn output_text(&self) -> String {
    self.outputs.lock().expect("outputs poisoned").join("\n")
  }
}

impl TuiIo for ScriptedTuiIo {
  fn println(&self, line: &str) {
    self
      .outputs
      .lock()
      .expect("outputs poisoned")
      .push(line.to_string());
  }

  fn prompt(&self, label: &str, default: Option<&str>) -> Result<String> {
    self.println(&format!("PROMPT: {label}"));
    let next = self
      .inputs
      .lock()
      .expect("inputs poisoned")
      .pop_front()
      .unwrap_or_else(|| "q".to_string());
    let trimmed = next.trim();
    if trimmed.is_empty()
      && let Some(def) = default
    {
      return Ok(def.to_string());
    }
    Ok(trimmed.to_string())
  }

  fn confirm(&self, question: &str, default: bool) -> Result<bool> {
    let ans = self.prompt(question, None)?;
    if ans.is_empty() {
      return Ok(default);
    }
    Ok(matches!(
      ans.to_ascii_lowercase().as_str(),
      "y" | "yes" | "true" | "1"
    ))
  }

  fn edit_text(
    &self,
    title: &str,
    _current: &str,
    _file_hint: Option<&Path>,
  ) -> Result<Option<String>> {
    self.println(&format!("EDIT: {title}"));
    Ok(
      self
        .edits
        .lock()
        .expect("edits poisoned")
        .pop_front()
        .flatten(),
    )
  }
}

fn format_rpc_summary(cfg: Option<&PhiliaRpcConfig>) -> String {
  let Some(c) = cfg else {
    return "unconfigured".to_string();
  };
  let target = match &c.path {
    Some(PhiliaRpcPath::Port(p)) => format!(":{p}"),
    Some(PhiliaRpcPath::Single(s)) => s.clone(),
    Some(PhiliaRpcPath::List(list)) => list.join(","),
    None => c.name.clone(),
  };
  format!("{:?} {:?} ({target})", c.rpc_type, c.role)
}

pub struct PhiliaTui<'a> {
  workspace_root: PathBuf,
  io: &'a dyn TuiIo,
}

impl<'a> PhiliaTui<'a> {
  pub fn new(workspace_root: impl Into<PathBuf>, io: &'a dyn TuiIo) -> Self {
    Self {
      workspace_root: workspace_root.into(),
      io,
    }
  }

  fn project_root(&self) -> PathBuf {
    let p = self.workspace_root.join("Project");
    if p.exists()
      || (!self.workspace_root.join("Impl").is_dir() && !self.workspace_root.join("App").is_dir())
    {
      p
    } else {
      self.workspace_root.clone()
    }
  }

  pub async fn run(&self) -> Result<()> {
    loop {
      let project_root = self.project_root();
      let projects = scan_projects(&project_root);
      let plugins = discover_workspace_plugins(&self.workspace_root);

      self.io.println("");
      self
        .io
        .println("=== Philia Project & Plugin Manager (philia-rs) ===");

      let impl_projects: Vec<&ScannedProject> = projects
        .iter()
        .filter(|p| p.kind == ProjectKind::Impl)
        .collect();
      if !impl_projects.is_empty() {
        self.io.println("---- Implementation Projects (Impl) ----");
        for p in impl_projects {
          let running = ManagerClient::is_project_running(&p.path).await;
          let state = if running { "RUNNING" } else { "STOPPED" };
          let badge = self.project_badge(p, &plugins);
          self.io.println(&format!(
            "  {}. [{}] {} {} — {}",
            p.index,
            state,
            p.name,
            badge,
            format_rpc_summary(p.philia.as_ref())
          ));
        }
      }

      let app_projects: Vec<&ScannedProject> = projects
        .iter()
        .filter(|p| p.kind == ProjectKind::App)
        .collect();
      if !app_projects.is_empty() {
        self.io.println("---- Application Projects (App) ----");
        for p in app_projects {
          let running = ManagerClient::is_project_running(&p.path).await;
          let state = if running { "RUNNING" } else { "STOPPED" };
          let badge = self.project_badge(p, &plugins);
          self.io.println(&format!(
            "  {}. [{}] {} {} — {}",
            p.index,
            state,
            p.name,
            badge,
            format_rpc_summary(p.philia.as_ref())
          ));
        }
      }

      if projects.is_empty() {
        self
          .io
          .println("  (No project instances under Project/Impl or Project/App yet)");
      }

      self
        .io
        .println("---- Workspace Plugins (plugin/ & plugins/) ----");
      if plugins.is_empty() {
        self
          .io
          .println("  (No workspace plugins discovered in plugin/ or plugins/)");
      } else {
        for (idx, pl) in plugins.iter().enumerate() {
          self.io.println(&format!(
            "  p{}. [{}] {} v{} ({}, {}, {}/{})",
            idx + 1,
            pl.runtime.badge(),
            pl.dir_name,
            pl.version,
            pl.roles_label(),
            pl.build_status.label(),
            pl.container_dir,
            pl.dir_name
          ));
        }
      }

      self.io.println("---- Actions ----");
      self
        .io
        .println("  <N>   Manage project #N      | p<M>  Manage plugin #pM");
      self
        .io
        .println("  [c]   Create project         | [n]   Scaffold new Rust plugin");
      self.io.println("  [b]   Build workspace plugin");
      self.io.println("  [q]   Exit");

      let choice = self.io.prompt("Select option", Some("q"))?;
      let lower = choice.trim().to_ascii_lowercase();

      if lower == "q" || lower == "quit" || lower == "exit" {
        break;
      } else if lower == "c" || lower == "create" {
        if let Err(err) = self.create_project_wizard(&plugins).await {
          self.io.println(&format!("Error: {err}"));
        }
      } else if lower == "n" || lower == "new" {
        if let Err(err) = self.scaffold_plugin_wizard().await {
          self.io.println(&format!("Error: {err}"));
        }
      } else if lower == "b" || lower == "build" {
        if let Err(err) = self.build_plugin_wizard(&plugins).await {
          self.io.println(&format!("Error: {err}"));
        }
      } else if let Some(p_num) = lower
        .strip_prefix('p')
        .and_then(|s| s.parse::<usize>().ok())
      {
        if p_num >= 1 && p_num <= plugins.len() {
          if let Err(err) = self.plugin_menu(&plugins[p_num - 1]).await {
            self.io.println(&format!("Error: {err}"));
          }
        } else {
          self
            .io
            .println(&format!("Invalid plugin selection: p{p_num}"));
        }
      } else if let Ok(idx) = lower.parse::<usize>() {
        if let Some(proj) = projects.iter().find(|p| p.index == idx) {
          if let Err(err) = self.project_menu(proj).await {
            self.io.println(&format!("Error: {err}"));
          }
        } else {
          self.io.println(&format!("Invalid project number: {idx}"));
        }
      } else {
        self.io.println(&format!("Unrecognized option: {choice}"));
      }
    }
    Ok(())
  }

  fn project_badge(&self, proj: &ScannedProject, plugins: &[DiscoveredPlugin]) -> String {
    let key = proj.plugin.as_deref().unwrap_or(proj.name.as_str());
    if let Some(pl) = plugins
      .iter()
      .find(|p| p.dir_name == key || p.package_name == key)
    {
      format!("[{}:{}]", pl.runtime.badge(), pl.dir_name)
    } else {
      "[Built-in]".to_string()
    }
  }

  async fn scaffold_plugin_wizard(&self) -> Result<()> {
    let name = self
      .io
      .prompt("New Rust plugin crate/directory name", None)?;
    let role_in = self.io.prompt("Plugin role (app/impl)", Some("app"))?;
    let role = if role_in.eq_ignore_ascii_case("impl") {
      ProjectKind::Impl
    } else {
      ProjectKind::App
    };
    let dir_in = self
      .io
      .prompt("Target plugin directory (plugin/plugins)", Some("plugin"))?;
    let use_plugins_dir = dir_in.eq_ignore_ascii_case("plugins");
    let desc = self.io.prompt(
      "Description",
      Some(&format!(
        "Philia {} plugin in Rust ({name})",
        role.dir_name()
      )),
    )?;

    let opts = ScaffoldRustPluginOptions {
      name: name.clone(),
      role,
      use_plugins_dir,
      description: Some(desc),
    };
    let mut created = scaffold_rust_plugin(&self.workspace_root, &opts)?;
    self.io.println(&format!(
      "Scaffolded Rust plugin '{}' at {}",
      created.dir_name,
      created.dir.display()
    ));

    if self
      .io
      .confirm("Build plugin now (cargo build --release)?", false)?
    {
      let bin = build_plugin(&created, true).await?;
      created.refresh();
      self.io.println(&format!("Built binary: {}", bin.display()));
    }

    if self
      .io
      .confirm("Create a project instance for this plugin now?", true)?
    {
      let inst_name = self
        .io
        .prompt("Project instance name", Some(&created.dir_name))?;
      let philia = self.prompt_philia_rpc_config(role)?;
      let dir =
        create_plugin_project_instance(&self.project_root(), &created, &inst_name, role, philia)?;
      self
        .io
        .println(&format!("Created project instance at {}", dir.display()));
    }
    Ok(())
  }

  async fn build_plugin_wizard(&self, plugins: &[DiscoveredPlugin]) -> Result<()> {
    if plugins.is_empty() {
      self.io.println("No workspace plugins available to build.");
      return Ok(());
    }
    for (idx, pl) in plugins.iter().enumerate() {
      self
        .io
        .println(&format!("  {}. {}", idx + 1, pl.summary_line()));
    }
    let sel = self
      .io
      .prompt("Select plugin number to build (or 'all')", Some("1"))?;
    let release = self.io.confirm("Build in release mode?", true)?;

    if sel.eq_ignore_ascii_case("all") {
      for pl in plugins {
        self.io.println(&format!(
          "Building [{}] {}...",
          pl.runtime.badge(),
          pl.dir_name
        ));
        let out = build_plugin(pl, release).await?;
        self.io.println(&format!("  -> {}", out.display()));
      }
    } else {
      let num: usize = sel
        .parse()
        .map_err(|_| PhiliaError::msg(format!("invalid plugin number: {sel}")))?;
      if num == 0 || num > plugins.len() {
        return Err(PhiliaError::msg(format!(
          "plugin number out of range: {num}"
        )));
      }
      let pl = &plugins[num - 1];
      self.io.println(&format!(
        "Building [{}] {}...",
        pl.runtime.badge(),
        pl.dir_name
      ));
      let out = build_plugin(pl, release).await?;
      self.io.println(&format!("Built: {}", out.display()));
    }
    Ok(())
  }

  async fn create_project_wizard(&self, plugins: &[DiscoveredPlugin]) -> Result<()> {
    let kind_in = self
      .io
      .prompt("Project type (impl/app)", Some("app"))?
      .to_ascii_lowercase();
    let kind = if kind_in == "impl" {
      ProjectKind::Impl
    } else {
      ProjectKind::App
    };

    enum TemplateChoice<'p> {
      Builtin(&'static str),
      Plugin(&'p DiscoveredPlugin),
    }

    let mut choices: Vec<TemplateChoice<'_>> = match kind {
      ProjectKind::Impl => vec![
        TemplateChoice::Builtin("Milky"),
        TemplateChoice::Builtin("OneBotv11"),
      ],
      ProjectKind::App => vec![TemplateChoice::Builtin("OneBotv11")],
    };

    for pl in plugins.iter().filter(|p| p.supports_kind(kind)) {
      choices.push(TemplateChoice::Plugin(pl));
    }

    self.io.println(&format!(
      "Available {} templates & plugins:",
      kind.dir_name()
    ));
    for (idx, item) in choices.iter().enumerate() {
      match item {
        TemplateChoice::Builtin(name) => {
          self
            .io
            .println(&format!("  {}. [Built-in] {name}", idx + 1));
        }
        TemplateChoice::Plugin(pl) => {
          self.io.println(&format!(
            "  {}. [{}] {} v{} ({})",
            idx + 1,
            pl.runtime.badge(),
            pl.dir_name,
            pl.version,
            pl.build_status.label()
          ));
        }
      }
    }

    let sel_str = self.io.prompt("Select template number", Some("1"))?;
    let sel_idx: usize = sel_str
      .parse()
      .map_err(|_| PhiliaError::msg(format!("invalid selection: {sel_str}")))?;
    if sel_idx == 0 || sel_idx > choices.len() {
      return Err(PhiliaError::msg("selection out of range"));
    }

    let project_root = self.project_root();
    match choices[sel_idx - 1] {
      TemplateChoice::Builtin("Milky") => {
        let inst_name = self.io.prompt("Project instance name", Some("Milky"))?;
        let server_url = self
          .io
          .prompt("Milky server URL", Some("http://127.0.0.1:3000"))?;
        let token = self.io.prompt("Access token (optional)", Some(""))?;
        let philia = self.prompt_philia_rpc_config(ProjectKind::Impl)?;
        let mut cfg = ConfigBuilder::milky_impl(
          "Milky",
          &server_url,
          if token.is_empty() { None } else { Some(token) },
          philia,
        )?;
        cfg.name = "Milky".to_string();
        let target_dir = project_root.join("Impl").join(&inst_name);
        if target_dir.exists() {
          return Err(PhiliaError::msg(format!(
            "project already exists: {}",
            target_dir.display()
          )));
        }
        std::fs::create_dir_all(&target_dir)
          .map_err(|e| PhiliaError::msg(format!("failed to create dir: {e}")))?;
        let yaml = serde_yaml_ng::to_string(&cfg).map_err(|e| PhiliaError::msg(e.to_string()))?;
        std::fs::write(target_dir.join("config.yml"), yaml)
          .map_err(|e| PhiliaError::msg(format!("failed to write config.yml: {e}")))?;
        self.io.println(&format!(
          "Created Milky project at {}",
          target_dir.display()
        ));
      }
      TemplateChoice::Builtin("OneBotv11") => {
        let inst_name = self.io.prompt("Project instance name", Some("OneBotv11"))?;
        let srv_type_str = self
          .io
          .prompt("OneBotv11 mode (ws/ws-reverse)", Some("ws"))?;
        let is_reverse = srv_type_str.eq_ignore_ascii_case("ws-reverse");
        let server = match (kind, is_reverse) {
          (ProjectKind::Impl, false) => {
            let url = self.io.prompt(
              "OneBotv11 service WebSocket URL (forward WS)",
              Some("ws://127.0.0.1:3001"),
            )?;
            OneBotv11ServerConfig {
              server_type: OneBotv11ServerType::Ws,
              path: ServerPath::Url(url),
            }
          }
          (ProjectKind::Impl, true) => {
            let port_str = self.io.prompt("Reverse WS listen port", Some("2536"))?;
            let port: u16 = port_str
              .parse()
              .map_err(|_| PhiliaError::msg("invalid port"))?;
            OneBotv11ServerConfig {
              server_type: OneBotv11ServerType::WsReverse,
              path: ServerPath::Port(port),
            }
          }
          (ProjectKind::App, false) => {
            let port_str = self
              .io
              .prompt("OneBotv11 forward WS listen port", Some("2536"))?;
            let port: u16 = port_str
              .parse()
              .map_err(|_| PhiliaError::msg("invalid port"))?;
            OneBotv11ServerConfig {
              server_type: OneBotv11ServerType::Ws,
              path: ServerPath::Port(port),
            }
          }
          (ProjectKind::App, true) => {
            let url = self.io.prompt(
              "OneBotv11 application reverse WS URL",
              Some("ws://127.0.0.1:8080/onebot/v11/ws"),
            )?;
            OneBotv11ServerConfig {
              server_type: OneBotv11ServerType::WsReverse,
              path: ServerPath::Url(url),
            }
          }
        };
        let token = self
          .io
          .prompt("OneBotv11 access token (optional)", Some(""))?;
        let philia = self.prompt_philia_rpc_config(kind)?;
        let target_dir = project_root.join(kind.dir_name()).join(&inst_name);
        if target_dir.exists() {
          return Err(PhiliaError::msg(format!(
            "project already exists: {}",
            target_dir.display()
          )));
        }
        std::fs::create_dir_all(&target_dir)
          .map_err(|e| PhiliaError::msg(format!("failed to create dir: {e}")))?;
        let yaml = if kind == ProjectKind::Impl {
          let mut cfg = ConfigBuilder::onebot_v11_impl("OneBotv11", server, philia)?;
          if !token.is_empty() {
            cfg.access_token = Some(token);
          }
          serde_yaml_ng::to_string(&cfg).map_err(|e| PhiliaError::msg(e.to_string()))?
        } else {
          let mut cfg = ConfigBuilder::onebot_v11_app("OneBotv11", server, philia)?;
          if !token.is_empty() {
            cfg.access_token = Some(token);
          }
          serde_yaml_ng::to_string(&cfg).map_err(|e| PhiliaError::msg(e.to_string()))?
        };
        std::fs::write(target_dir.join("config.yml"), yaml)
          .map_err(|e| PhiliaError::msg(format!("failed to write config.yml: {e}")))?;
        self.io.println(&format!(
          "Created OneBotv11 {} project at {}",
          kind.dir_name(),
          target_dir.display()
        ));
      }
      TemplateChoice::Builtin(_) => unreachable!(),
      TemplateChoice::Plugin(pl) => {
        let inst_name = self
          .io
          .prompt("Project instance name", Some(&pl.dir_name))?;
        let extra = self.prompt_plugin_schema_extra_fields(pl)?;
        let philia = if plugin_schema_requires_philia(pl) {
          Some(self.prompt_philia_rpc_config(kind)?)
        } else {
          None
        };
        let target_dir = create_plugin_project_with_schema_extra(
          &project_root,
          pl,
          &inst_name,
          kind,
          philia,
          extra,
        )?;
        self.io.println(&format!(
          "Created [{}] plugin project '{}' at {}",
          pl.runtime.badge(),
          inst_name,
          target_dir.display()
        ));
      }
    }
    Ok(())
  }

  fn prompt_plugin_schema_extra_fields(
    &self,
    pl: &DiscoveredPlugin,
  ) -> Result<std::collections::BTreeMap<String, serde_json::Value>> {
    let mut out = std::collections::BTreeMap::new();
    let Some(ref schema) = pl.config_schema else {
      return Ok(out);
    };
    let Some(props) = schema
      .get("properties")
      .and_then(serde_json::Value::as_object)
    else {
      return Ok(out);
    };

    let mut ordered: Vec<(&String, &serde_json::Value, i64)> = props
      .iter()
      .filter(|(k, _)| {
        !matches!(
          k.as_str(),
          "id" | "name" | "plugin" | "philia" | "logger" | "manager"
        )
      })
      .map(|(k, v)| {
        let ord = v
          .get("x-philia")
          .and_then(|x| x.get("order"))
          .and_then(serde_json::Value::as_i64)
          .unwrap_or(100);
        (k, v, ord)
      })
      .collect();
    ordered.sort_by_key(|(k, _, ord)| (*ord, (*k).clone()));

    for (key, prop, _) in ordered {
      let x = prop.get("x-philia");
      let skip = x
        .and_then(|m| m.get("skipInWizard"))
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false)
        || x
          .and_then(|m| m.get("widget"))
          .and_then(serde_json::Value::as_str)
          == Some("hidden");
      if skip {
        if let Some(def_val) = prop.get("default") {
          out.insert(key.clone(), def_val.clone());
        }
        continue;
      }

      let label = x
        .and_then(|m| m.get("title"))
        .or_else(|| prop.get("title"))
        .and_then(serde_json::Value::as_str)
        .unwrap_or(key.as_str());
      let omit_if_empty = x
        .and_then(|m| m.get("omitIfEmpty"))
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false);
      let field_type = prop
        .get("type")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("string");
      let default_str = prop.get("default").map(|v| match v {
        serde_json::Value::String(s) => s.clone(),
        other => other.to_string(),
      });

      let raw = self.io.prompt(label, default_str.as_deref())?;
      let trimmed = raw.trim();
      if trimmed.is_empty() && omit_if_empty {
        continue;
      }
      let val = match field_type {
        "integer" => serde_json::Value::Number(
          trimmed
            .parse::<i64>()
            .map_err(|_| PhiliaError::new("TypeError", format!("'{key}' must be an integer")))?
            .into(),
        ),
        "number" => {
          let f = trimmed
            .parse::<f64>()
            .map_err(|_| PhiliaError::new("TypeError", format!("'{key}' must be a number")))?;
          serde_json::Number::from_f64(f)
            .map(serde_json::Value::Number)
            .unwrap_or_else(|| serde_json::Value::String(trimmed.to_string()))
        }
        "boolean" => serde_json::Value::Bool(matches!(
          trimmed.to_ascii_lowercase().as_str(),
          "true" | "1" | "y" | "yes"
        )),
        _ => serde_json::Value::String(trimmed.to_string()),
      };
      out.insert(key.clone(), val);
    }
    Ok(out)
  }

  fn prompt_philia_rpc_config(&self, kind: ProjectKind) -> Result<PhiliaRpcConfig> {
    let default_role = match kind {
      ProjectKind::Impl => "Server",
      ProjectKind::App => "Client",
    };
    let transport = self.io.prompt(
      "Philia RPC transport (Socket/WebSocket/Http)",
      Some("Socket"),
    )?;
    let role_str = self
      .io
      .prompt("Philia RPC role (Server/Client)", Some(default_role))?;
    let is_server = role_str.eq_ignore_ascii_case("server");

    if transport.eq_ignore_ascii_case("websocket") || transport.eq_ignore_ascii_case("ws") {
      if is_server {
        let port: u16 = self
          .io
          .prompt("WebSocket listen port", Some("2536"))?
          .parse()
          .map_err(|_| PhiliaError::msg("invalid port"))?;
        ConfigBuilder::philia_ws_server(port)
      } else {
        let urls = self
          .io
          .prompt("WebSocket URL(s)", Some("ws://127.0.0.1:2536"))?;
        ConfigBuilder::philia_ws_client(&urls)
      }
    } else if transport.eq_ignore_ascii_case("http") {
      if is_server {
        let port: u16 = self
          .io
          .prompt("HTTP listen port", Some("2537"))?
          .parse()
          .map_err(|_| PhiliaError::msg("invalid port"))?;
        ConfigBuilder::philia_http_server(port)
      } else {
        let urls = self
          .io
          .prompt("HTTP URL(s)", Some("http://127.0.0.1:2537"))?;
        ConfigBuilder::philia_http_client(&urls)
      }
    } else if is_server {
      let sock_path = self.io.prompt(
        "Socket server path (blank for default 'Philia')",
        Some("Philia"),
      )?;
      let opt = if sock_path.is_empty() {
        None
      } else {
        Some(sock_path.as_str())
      };
      ConfigBuilder::philia_socket_server(opt)
    } else {
      let peer_kind = match kind {
        ProjectKind::App => ProjectKind::Impl,
        ProjectKind::Impl => ProjectKind::App,
      };
      let servers = scan_socket_server_projects(&self.project_root(), peer_kind);
      let suggested = if let Some(first) = servers.first() {
        self.io.println("Discovered Socket Server targets:");
        for s in &servers {
          self
            .io
            .println(&format!("  - {}/{}", peer_kind.dir_name(), s.name));
        }
        format!("{}/{}", peer_kind.dir_name(), first.name)
      } else {
        "Impl/Philia".to_string()
      };
      let targets = self
        .io
        .prompt("Socket client target(s)", Some(&suggested))?;
      ConfigBuilder::philia_socket_client(&targets)
    }
  }

  async fn plugin_menu(&self, initial: &DiscoveredPlugin) -> Result<()> {
    let mut plugin = initial.clone();
    loop {
      plugin.refresh();
      self.io.println("");
      self.io.println(&format!(
        "=== Plugin: {} [{}] ===",
        plugin.display_name,
        plugin.runtime.badge()
      ));
      self.io.println(&format!(
        "  Package: {} v{} | Role: {} | Status: {}",
        plugin.package_name,
        plugin.version,
        plugin.roles_label(),
        plugin.build_status.label()
      ));
      self
        .io
        .println(&format!("  Directory: {}", plugin.dir.display()));
      if let Some(ref entry) = plugin.entry_path {
        self
          .io
          .println(&format!("  Entry/Binary: {}", entry.display()));
      }
      self.io.println("  [1] Create project instance from plugin");
      self.io.println("  [2] Build plugin (release)");
      if plugin.runtime == philia_project::PluginRuntime::Rust {
        self.io.println("  [3] Build plugin (debug)");
      }
      self.io.println("  [4] Edit plugin manifest");
      self.io.println("  [5] Remove plugin");
      self.io.println("  [b] Back");

      let ch = self.io.prompt("Plugin action", Some("b"))?;
      match ch.to_ascii_lowercase().as_str() {
        "b" | "back" | "q" => break,
        "1" | "create" => {
          let default_kind = plugin.roles.first().copied().unwrap_or(ProjectKind::App);
          let kind = if plugin.roles.len() > 1 {
            let k = self
              .io
              .prompt("Role (app/impl)", Some(default_kind.dir_name()))?;
            if k.eq_ignore_ascii_case("impl") {
              ProjectKind::Impl
            } else {
              ProjectKind::App
            }
          } else {
            default_kind
          };
          let inst_name = self
            .io
            .prompt("Project instance name", Some(&plugin.dir_name))?;
          let philia = self.prompt_philia_rpc_config(kind)?;
          let dir = create_plugin_project_instance(
            &self.project_root(),
            &plugin,
            &inst_name,
            kind,
            philia,
          )?;
          self
            .io
            .println(&format!("Created project instance at {}", dir.display()));
        }
        "2" | "build" => {
          let out = build_plugin(&plugin, true).await?;
          self
            .io
            .println(&format!("Built (release): {}", out.display()));
        }
        "3" if plugin.runtime == philia_project::PluginRuntime::Rust => {
          let out = build_plugin(&plugin, false).await?;
          self
            .io
            .println(&format!("Built (debug): {}", out.display()));
        }
        "4" | "edit" => {
          let manifest = if plugin.runtime == philia_project::PluginRuntime::Rust {
            plugin.dir.join("Cargo.toml")
          } else {
            plugin.dir.join("package.json")
          };
          let current = std::fs::read_to_string(&manifest)
            .map_err(|e| PhiliaError::msg(format!("failed to read {}: {e}", manifest.display())))?;
          if let Some(updated) = self.io.edit_text(
            &format!("Edit {}", manifest.display()),
            &current,
            Some(&manifest),
          )? {
            std::fs::write(&manifest, updated).map_err(|e| {
              PhiliaError::msg(format!("failed to write {}: {e}", manifest.display()))
            })?;
            self.io.println(&format!("Saved {}", manifest.display()));
          }
        }
        "5" | "remove" | "delete" => {
          if self.io.confirm(
            &format!(
              "Remove plugin '{}' from {}?",
              plugin.dir_name,
              plugin.dir.display()
            ),
            false,
          )? {
            remove_workspace_plugin(&plugin)?;
            self
              .io
              .println(&format!("Removed plugin '{}'", plugin.dir_name));
            break;
          }
        }
        _ => self.io.println(&format!("Unknown action: {ch}")),
      }
    }
    Ok(())
  }

  async fn project_menu(&self, proj: &ScannedProject) -> Result<()> {
    loop {
      if !proj.path.exists() {
        break;
      }
      let plugins = discover_workspace_plugins(&self.workspace_root);
      let backing_plugin = {
        let key = proj.plugin.as_deref().unwrap_or(proj.name.as_str());
        plugins
          .into_iter()
          .find(|p| p.dir_name == key || p.package_name == key)
      };

      let maybe_client = ManagerClient::connect(&proj.path).await.ok();
      let is_running = maybe_client.is_some();

      self.io.println("");
      self.io.println(&format!(
        "=== Project: {} ({}) [{}] ===",
        proj.name,
        proj.kind.dir_name(),
        if is_running { "RUNNING" } else { "STOPPED" }
      ));
      self.io.println(&format!("  Path: {}", proj.path.display()));
      if let Some(ref pl) = backing_plugin {
        self.io.println(&format!(
          "  Plugin: [{}] {} ({})",
          pl.runtime.badge(),
          pl.dir_name,
          pl.build_status.label()
        ));
      }

      if let Some(client) = maybe_client {
        let notice_count = client.count_notice().await.unwrap_or(0);
        if notice_count > 0 {
          self
            .io
            .println(&format!("  [n] Handle notifications ({notice_count})"));
        }
        self.io.println("  [1] View recent logs");
        self.io.println("  [2] Configure / Edit config.yml");
        self.io.println("  [3] Restart project");
        self.io.println("  [4] Stop project");
        self.io.println("  [b] Back");

        let ch = self.io.prompt("Project action", Some("b"))?;
        match ch.to_ascii_lowercase().as_str() {
          "b" | "back" | "q" => {
            client.close().await;
            break;
          }
          "n" | "notice" if notice_count > 0 => {
            let notices = client.list_notice().await?;
            for item in notices {
              self
                .io
                .println(&format!("Notice [{}]: {}", item.name, item.desc));
              if item.input {
                let val = self.io.prompt("Input response (blank to skip)", Some(""))?;
                if !val.is_empty() {
                  let res = client.handle_notice(&item.id, Some(&val)).await?;
                  if let Some(msg) = res {
                    self.io.println(&format!("Result: {msg}"));
                  }
                }
              } else if self.io.confirm("Mark notice handled?", true)? {
                let res = client.handle_notice(&item.id, None).await?;
                if let Some(msg) = res {
                  self.io.println(&format!("Result: {msg}"));
                }
              }
            }
            client.close().await;
          }
          "1" | "log" => {
            let events = client
              .get_log(LoggerLevel::ALL, Some(-1), Some(30))
              .await
              .unwrap_or_default();
            if events.is_empty() {
              self.io.println("(No buffered logs)");
            } else {
              for ev in events {
                self.io.println(&format!(
                  "[{}][{}] {}",
                  ev.level.as_str(),
                  ev.name,
                  ev.data.join(" ")
                ));
              }
            }
            client.close().await;
          }
          "2" | "setting" | "edit" => {
            client.close().await;
            self.configure_project(&proj.path, proj.kind)?;
            self
              .io
              .println("Note: restart the project to apply updated config.yml.");
          }
          "3" | "restart" => {
            client.close().await;
            stop_background_project(&proj.path).await?;
            spawn_background_project(&proj.path, Some(&self.workspace_root)).await?;
            self
              .io
              .println(&format!("Restarted project '{}'", proj.name));
          }
          "4" | "stop" => {
            client.close().await;
            stop_background_project(&proj.path).await?;
            self.io.println(&format!("Stopped project '{}'", proj.name));
          }
          _ => {
            client.close().await;
            self.io.println(&format!("Unknown action: {ch}"));
          }
        }
      } else {
        self.io.println("  [1] Start (background daemon)");
        self.io.println("  [2] Run in foreground");
        self.io.println("  [3] Configure / Edit config.yml");
        self.io.println("  [4] View saved log files");
        if backing_plugin.is_some() {
          self.io.println("  [5] Build backing plugin");
        }
        self.io.println("  [6] Delete project");
        self.io.println("  [b] Back");

        let ch = self.io.prompt("Project action", Some("b"))?;
        match ch.to_ascii_lowercase().as_str() {
          "b" | "back" | "q" => break,
          "1" | "start" => {
            if let Some(ref pl) = backing_plugin
              && !pl.build_status.is_ready()
            {
              self.io.println(&format!(
                "Building [{}] '{}' before start...",
                pl.runtime.badge(),
                pl.dir_name
              ));
              let _ = build_plugin(pl, false).await?;
            }
            spawn_background_project(&proj.path, Some(&self.workspace_root)).await?;
            self.io.println(&format!("Started project '{}'", proj.name));
          }
          "2" | "foreground" => {
            let cfg_file = resolve_config_path_arg(&proj.path);
            let loaded = load_project_from_config(&cfg_file, None, Some(&self.workspace_root))?;
            let manager = loaded.into_project_manager(true).await?;
            manager.start().await?;
            self.io.println(&format!(
              "Running '{}' in foreground (Ctrl+C to stop)...",
              proj.name
            ));
            tokio::select! {
              () = wait_shutdown_signal() => {}
              () = manager.wait_stopped() => {}
            }
            manager.stop().await?;
          }
          "3" | "setting" | "edit" => {
            self.configure_project(&proj.path, proj.kind)?;
          }
          "4" | "log" => {
            self.show_saved_logs(&proj.path);
          }
          "5" | "build" if backing_plugin.is_some() => {
            let pl = backing_plugin.as_ref().unwrap();
            let release = self.io.confirm("Build in release mode?", true)?;
            let out = build_plugin(pl, release).await?;
            self.io.println(&format!("Built: {}", out.display()));
          }
          "6" | "delete" | "remove" => {
            if self
              .io
              .confirm(&format!("Delete project '{}'?", proj.name), false)?
            {
              remove_project_instance(&proj.path)?;
              self.io.println(&format!("Deleted project '{}'", proj.name));
              break;
            }
          }
          _ => self.io.println(&format!("Unknown action: {ch}")),
        }
      }
    }
    Ok(())
  }

  fn configure_project(&self, project_dir: &Path, kind: ProjectKind) -> Result<()> {
    let cfg_path =
      resolve_project_config_file(project_dir).unwrap_or_else(|| project_dir.join("config.yml"));
    let current = std::fs::read_to_string(&cfg_path)
      .map_err(|e| PhiliaError::msg(format!("failed to read {}: {e}", cfg_path.display())))?;

    self.io.println("---- Current config.yml ----");
    self.io.println(current.trim_end());
    self.io.println("----------------------------");
    self.io.println("  [1] Reconfigure Philia RPC connection");
    self
      .io
      .println("  [2] Set or update a YAML field (key / YAML value)");
    self.io.println("  [3] Edit full config.yml");
    self.io.println("  [b] Cancel");

    let mode = self.io.prompt("Configure mode", Some("b"))?;
    match mode.to_ascii_lowercase().as_str() {
      "1" | "rpc" => {
        let new_rpc = self.prompt_philia_rpc_config(kind)?;
        let mut doc: serde_yaml_ng::Value = serde_yaml_ng::from_str(&current)
          .map_err(|e| PhiliaError::msg(format!("invalid YAML: {e}")))?;
        let rpc_val =
          serde_yaml_ng::to_value(&new_rpc).map_err(|e| PhiliaError::msg(e.to_string()))?;
        if let Some(map) = doc.as_mapping_mut() {
          map.insert(serde_yaml_ng::Value::String("philia".into()), rpc_val);
        }
        let serialized =
          serde_yaml_ng::to_string(&doc).map_err(|e| PhiliaError::msg(e.to_string()))?;
        write_validated_project_yaml(project_dir, &serialized)?;
        self.io.println("Updated Philia RPC configuration.");
      }
      "2" | "set" => {
        let key = self.io.prompt("Field name (e.g. prefix, logger)", None)?;
        if key.is_empty() {
          return Ok(());
        }
        let raw_val = self
          .io
          .prompt("YAML value (e.g. [\"#\", \"!\"] or INFO)", None)?;
        let parsed_val: serde_yaml_ng::Value = serde_yaml_ng::from_str(&raw_val)
          .unwrap_or_else(|_| serde_yaml_ng::Value::String(raw_val));
        let mut doc: serde_yaml_ng::Value = serde_yaml_ng::from_str(&current)
          .map_err(|e| PhiliaError::msg(format!("invalid YAML: {e}")))?;
        if let Some(map) = doc.as_mapping_mut() {
          map.insert(serde_yaml_ng::Value::String(key.clone()), parsed_val);
        }
        let serialized =
          serde_yaml_ng::to_string(&doc).map_err(|e| PhiliaError::msg(e.to_string()))?;
        write_validated_project_yaml(project_dir, &serialized)?;
        self
          .io
          .println(&format!("Updated field '{key}' in config.yml."));
      }
      "3" | "edit" => {
        if let Some(updated) = self.io.edit_text(
          &format!("Edit {}", cfg_path.display()),
          &current,
          Some(&cfg_path),
        )? {
          write_validated_project_yaml(project_dir, &updated)?;
          self.io.println(&format!("Saved {}", cfg_path.display()));
        }
      }
      _ => {}
    }
    Ok(())
  }

  fn show_saved_logs(&self, project_dir: &Path) {
    let log_root = project_dir.join("Log");
    if !log_root.is_dir() {
      self
        .io
        .println("(No Log/ directory found for this project)");
      return;
    }
    let mut found = false;
    if let Ok(entries) = std::fs::read_dir(&log_root) {
      for entry in entries.flatten() {
        let p = entry.path();
        if p.is_file() {
          found = true;
          self.print_log_tail(&p);
        } else if p.is_dir()
          && let Ok(sub) = std::fs::read_dir(&p)
        {
          for sub_entry in sub.flatten() {
            if sub_entry.path().is_file() {
              found = true;
              self.print_log_tail(&sub_entry.path());
            }
          }
        }
      }
    }
    if !found {
      self.io.println("(No log files found under Log/)");
    }
  }

  fn print_log_tail(&self, file: &Path) {
    self.io.println(&format!("--- {} ---", file.display()));
    if let Ok(text) = std::fs::read_to_string(file) {
      let lines: Vec<&str> = text.lines().collect();
      let start = lines.len().saturating_sub(25);
      for line in &lines[start..] {
        self.io.println(line);
      }
    }
  }
}

pub fn summarize_rpc_role_and_type(cfg: &PhiliaRpcConfig) -> (&'static str, &'static str) {
  let t = match cfg.rpc_type {
    PhiliaRpcType::Socket => "Socket",
    PhiliaRpcType::WebSocket => "WebSocket",
    PhiliaRpcType::Http => "Http",
  };
  let r = match cfg.role {
    PhiliaRpcRole::Server => "Server",
    PhiliaRpcRole::Client => "Client",
  };
  (t, r)
}

#[cfg(test)]
mod v3_tui_and_webui_tests {
  use super::*;
  use crate::runner::resolve_webui_entrypoint;

  #[tokio::test]
  async fn tui_main_menu_omits_webui_launch_prompt_and_creates_schema_only_webui_config() {
    let tmp_dir =
      std::env::temp_dir().join(format!("philia-rs-v3-test-{}", philia_util::new_ulid()));
    std::fs::create_dir_all(&tmp_dir).unwrap();
    let plugin_dir = tmp_dir.join("plugin").join("Philia-WebUI");
    std::fs::create_dir_all(plugin_dir.join("lib")).unwrap();
    std::fs::write(
      plugin_dir.join("package.json"),
      r#"{"name":"philia-webui","version":"0.1.0","type":"module"}"#,
    )
    .unwrap();
    std::fs::write(
      plugin_dir.join("lib").join("app.js"),
      "export class Project {}",
    )
    .unwrap();
    std::fs::write(
      plugin_dir.join("lib").join("bin.js"),
      "#!/usr/bin/env node
",
    )
    .unwrap();
    std::fs::write(
      plugin_dir.join("philia.yml"),
      r#"name: Philia-WebUI
runtime: typescript
type: app
desc: Philia management console
schema:
  $schema: https://json-schema.org/draft/2020-12/schema
  type: object
  required: [id, name, host, port]
  properties:
    id:
      type: string
      x-philia:
        autoGenerate: ulid
        widget: hidden
    name:
      type: string
      default: Philia-WebUI
      x-philia:
        skipInWizard: true
    host:
      type: string
      default: 127.0.0.1
      title: WebUI bind host
      x-philia:
        order: 10
    port:
      type: integer
      default: 2530
      title: WebUI bind port
      x-philia:
        order: 11
    access_token:
      type: string
      title: Access Token
      x-philia:
        omitIfEmpty: true
        order: 12
"#,
    )
    .unwrap();

    // Verify CLI entrypoint prefers lib/bin.js
    let resolved_bin = resolve_webui_entrypoint(&tmp_dir).expect("should resolve lib/bin.js");
    assert!(resolved_bin.ends_with("lib/bin.js"));

    // Scripted TUI:
    // 1. "c" -> Create project
    // 2. "app" -> ProjectKind::App
    // 3. "2" -> Select [TS] Philia-WebUI (1 is built-in OneBotv11, 2 is Philia-WebUI)
    // 4. "webui-main" -> instance name
    // 5. "0.0.0.0" -> host
    // 6. "2538" -> port
    // 7. "" -> empty access_token (omitIfEmpty)
    // 8. "q" -> exit
    let io = ScriptedTuiIo::new(["c", "app", "2", "webui-main", "0.0.0.0", "2538", "", "q"]);
    let app = PhiliaTui::new(&tmp_dir, &io);
    app.run().await.unwrap();

    let output = io.output_text();
    assert!(
      !output.contains("Launch WebUI console"),
      "TUI main screen should not show Launch WebUI console prompt"
    );

    let cfg_path = tmp_dir
      .join("Project")
      .join("App")
      .join("webui-main")
      .join("config.yml");
    assert!(cfg_path.is_file(), "config.yml should be created");
    let raw = std::fs::read_to_string(&cfg_path).unwrap();
    let doc: serde_yaml_ng::Value = serde_yaml_ng::from_str(&raw).unwrap();
    assert_eq!(
      doc.get("plugin").and_then(|v| v.as_str()),
      Some("Philia-WebUI")
    );
    assert_eq!(doc.get("host").and_then(|v| v.as_str()), Some("0.0.0.0"));
    assert_eq!(doc.get("port").and_then(|v| v.as_i64()), Some(2538));
    assert!(
      doc.get("access_token").is_none(),
      "empty omitIfEmpty token omitted"
    );
    assert!(
      doc.get("philia").is_none(),
      "service plugin omits dummy philia RPC block"
    );

    // Also verify write_validated_project_yaml accepts updating this config!
    write_validated_project_yaml(cfg_path.parent().unwrap(), &raw).unwrap();
    let _ = std::fs::remove_dir_all(&tmp_dir);
  }
}
