use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use philia_project::{
  ExternalPluginProject, LiveMilkyImplProject, LiveOneBotv11AppProject, LiveOneBotv11ImplProject,
  ManagedProject, ManagerClient, ManagerConfig, MilkyImplConfig, OneBotv11AppConfig,
  OneBotv11ImplConfig, PhiliaRpcConfig, PluginProjectConfig, ProjectKind, ProjectManager,
  find_workspace_plugin, resolve_project_config_file,
};
use philia_util::{PhiliaError, Result};
use serde_json::Value;

pub fn infer_project_kind(config_path: &Path, explicit: Option<&str>) -> Option<ProjectKind> {
  if let Some(k) = explicit {
    return match k.trim().to_ascii_lowercase().as_str() {
      "impl" => Some(ProjectKind::Impl),
      "app" => Some(ProjectKind::App),
      _ => None,
    };
  }
  let parent = config_path.parent()?;
  let grandparent = parent.parent()?;
  match grandparent
    .file_name()?
    .to_str()?
    .to_ascii_lowercase()
    .as_str()
  {
    "impl" => Some(ProjectKind::Impl),
    "app" => Some(ProjectKind::App),
    _ => None,
  }
}

/// Infer the workspace root directory (containing `plugin/`, `plugins/`, or `Project/`)
/// from a project config file path or explicit workspace override.
pub fn infer_workspace_root(config_path: &Path, explicit_root: Option<&Path>) -> PathBuf {
  if let Some(root) = explicit_root {
    return root.to_path_buf();
  }
  if let Ok(env_root) = std::env::var("PHILIA_WORKSPACE")
    && !env_root.trim().is_empty()
  {
    return PathBuf::from(env_root);
  }
  let abs = if config_path.is_absolute() {
    config_path.to_path_buf()
  } else {
    std::env::current_dir()
      .unwrap_or_default()
      .join(config_path)
  };
  let mut cursor = abs.parent();
  while let Some(dir) = cursor {
    if dir.join("plugin").is_dir() || dir.join("plugins").is_dir() || dir.join("Project").is_dir() {
      return dir.to_path_buf();
    }
    cursor = dir.parent();
  }
  std::env::current_dir().unwrap_or_default()
}

pub fn resolve_config_path_arg(dir_or_file: &Path) -> PathBuf {
  if dir_or_file.is_file() {
    return dir_or_file.to_path_buf();
  }
  resolve_project_config_file(dir_or_file).unwrap_or_else(|| dir_or_file.join("config.yml"))
}

pub enum LoadedProject {
  Builtin {
    project: Arc<dyn ManagedProject>,
    manager_config: ManagerConfig,
    base_dir: PathBuf,
  },
  ExternalPlugin {
    project: Arc<ExternalPluginProject>,
    manager_config: ManagerConfig,
    base_dir: PathBuf,
  },
}

impl LoadedProject {
  pub fn name(&self) -> &str {
    match self {
      Self::Builtin { project, .. } => project.name(),
      Self::ExternalPlugin { project, .. } => project.name(),
    }
  }

  pub fn verify(&self) -> Result<()> {
    match self {
      Self::Builtin {
        project,
        manager_config,
        ..
      } => {
        manager_config.verify()?;
        project.verify_config()
      }
      Self::ExternalPlugin {
        project,
        manager_config,
        ..
      } => {
        manager_config.verify()?;
        project.verify_config()
      }
    }
  }

  pub async fn into_project_manager(self, bind_manager_rpc: bool) -> Result<Arc<ProjectManager>> {
    match self {
      Self::Builtin {
        project,
        manager_config,
        base_dir,
      } => {
        if bind_manager_rpc {
          ProjectManager::with_dir(project, manager_config, base_dir)
        } else {
          ProjectManager::new(project, manager_config)
        }
      }
      Self::ExternalPlugin {
        project,
        manager_config,
        base_dir,
      } => {
        let pm = if bind_manager_rpc {
          ProjectManager::with_dir(
            Arc::clone(&project) as Arc<dyn ManagedProject>,
            manager_config,
            base_dir,
          )?
        } else {
          ProjectManager::new(
            Arc::clone(&project) as Arc<dyn ManagedProject>,
            manager_config,
          )?
        };
        project
          .attach_logger_manager(Arc::clone(&pm.logger_manager))
          .await;
        Ok(pm)
      }
    }
  }
}

pub fn load_project_from_config(
  config_path: &Path,
  explicit_kind: Option<&str>,
  explicit_workspace_root: Option<&Path>,
) -> Result<LoadedProject> {
  let content = std::fs::read_to_string(config_path)
    .map_err(|e| PhiliaError::msg(format!("failed to read {}: {e}", config_path.display())))?;
  let raw: Value = serde_yaml_ng::from_str(&content)
    .map_err(|e| PhiliaError::msg(format!("invalid YAML in {}: {e}", config_path.display())))?;
  let name = raw
    .get("name")
    .and_then(Value::as_str)
    .ok_or_else(|| PhiliaError::msg("missing 'name' in config.yml"))?;
  let kind = infer_project_kind(config_path, explicit_kind);
  let base_dir = config_path
    .parent()
    .map(Path::to_path_buf)
    .unwrap_or_else(|| std::env::current_dir().unwrap_or_default());
  let workspace_root = infer_workspace_root(config_path, explicit_workspace_root);

  let has_plugin_fields = raw.get("plugin").is_some() || raw.get("binary").is_some();

  if !has_plugin_fields {
    match (name, kind) {
      ("Milky", _) => {
        let cfg: MilkyImplConfig = serde_yaml_ng::from_str(&content)
          .map_err(|e| PhiliaError::msg(format!("invalid Milky config: {e}")))?;
        cfg.verify()?;
        let mgr = cfg.manager.clone().unwrap_or_default();
        let proj = Arc::new(LiveMilkyImplProject::new(cfg).with_base_dir(base_dir.clone()));
        return Ok(LoadedProject::Builtin {
          project: proj,
          manager_config: mgr,
          base_dir,
        });
      }
      ("OneBotv11", Some(ProjectKind::App)) => {
        let cfg: OneBotv11AppConfig = serde_yaml_ng::from_str(&content)
          .map_err(|e| PhiliaError::msg(format!("invalid OneBotv11 App config: {e}")))?;
        cfg.verify()?;
        let mgr = cfg.manager.clone().unwrap_or_default();
        let proj = Arc::new(LiveOneBotv11AppProject::new(cfg).with_base_dir(base_dir.clone()));
        return Ok(LoadedProject::Builtin {
          project: proj,
          manager_config: mgr,
          base_dir,
        });
      }
      ("OneBotv11", _) => {
        let cfg: OneBotv11ImplConfig = serde_yaml_ng::from_str(&content)
          .map_err(|e| PhiliaError::msg(format!("invalid OneBotv11 Impl config: {e}")))?;
        cfg.verify()?;
        let mgr = cfg.manager.clone().unwrap_or_default();
        let proj = Arc::new(LiveOneBotv11ImplProject::new(cfg).with_base_dir(base_dir.clone()));
        return Ok(LoadedProject::Builtin {
          project: proj,
          manager_config: mgr,
          base_dir,
        });
      }
      _ => {}
    }
  }

  // Check if config declares `plugin`/`binary` or matches a discovered workspace plugin in `plugin/` or `plugins/`.
  if has_plugin_fields || find_workspace_plugin(&workspace_root, name).is_some() {
    let cfg: PluginProjectConfig = serde_yaml_ng::from_str(&content)
      .map_err(|e| PhiliaError::msg(format!("invalid plugin project config: {e}")))?;
    cfg.verify()?;
    let mgr = cfg.manager.clone().unwrap_or_default();
    let ext = Arc::new(ExternalPluginProject::new(
      cfg,
      base_dir.clone(),
      workspace_root,
    ));
    return Ok(LoadedProject::ExternalPlugin {
      project: ext,
      manager_config: mgr,
      base_dir,
    });
  }

  // Also allow built-in adapter configs whose `name` was customized (e.g. `name: MyMilky` with `server: "http://..."` or `server: { type: ws, ... }`).
  if let Some(srv) = raw.get("server") {
    if srv.is_string() || srv.get("url").is_some() {
      let cfg: MilkyImplConfig = serde_yaml_ng::from_str(&content)
        .map_err(|e| PhiliaError::msg(format!("invalid Milky config: {e}")))?;
      cfg.verify()?;
      let mgr = cfg.manager.clone().unwrap_or_default();
      let proj = Arc::new(LiveMilkyImplProject::new(cfg).with_base_dir(base_dir.clone()));
      return Ok(LoadedProject::Builtin {
        project: proj,
        manager_config: mgr,
        base_dir,
      });
    }
    if srv.get("type").is_some() {
      if kind == Some(ProjectKind::App) {
        let cfg: OneBotv11AppConfig = serde_yaml_ng::from_str(&content)
          .map_err(|e| PhiliaError::msg(format!("invalid OneBotv11 App config: {e}")))?;
        cfg.verify()?;
        let mgr = cfg.manager.clone().unwrap_or_default();
        let proj = Arc::new(LiveOneBotv11AppProject::new(cfg).with_base_dir(base_dir.clone()));
        return Ok(LoadedProject::Builtin {
          project: proj,
          manager_config: mgr,
          base_dir,
        });
      } else {
        let cfg: OneBotv11ImplConfig = serde_yaml_ng::from_str(&content)
          .map_err(|e| PhiliaError::msg(format!("invalid OneBotv11 Impl config: {e}")))?;
        cfg.verify()?;
        let mgr = cfg.manager.clone().unwrap_or_default();
        let proj = Arc::new(LiveOneBotv11ImplProject::new(cfg).with_base_dir(base_dir.clone()));
        return Ok(LoadedProject::Builtin {
          project: proj,
          manager_config: mgr,
          base_dir,
        });
      }
    }
  }

  Err(PhiliaError::msg(format!(
    "unsupported project '{}': not a built-in adapter and not found under {}/plugin or {}/plugins",
    name,
    workspace_root.display(),
    workspace_root.display()
  )))
}

pub fn validate_project_config_file(
  config_path: &Path,
  explicit_kind: Option<&str>,
  explicit_workspace_root: Option<&Path>,
) -> Result<String> {
  let content = std::fs::read_to_string(config_path)
    .map_err(|e| PhiliaError::msg(format!("failed to read {}: {e}", config_path.display())))?;
  let raw: Value = serde_yaml_ng::from_str(&content)
    .map_err(|e| PhiliaError::msg(format!("invalid YAML: {e}")))?;
  let name = raw
    .get("name")
    .and_then(Value::as_str)
    .ok_or_else(|| PhiliaError::msg("missing 'name' in config.yml"))?;

  if name == "Philia" && raw.get("philia").is_none() {
    let cfg: PhiliaRpcConfig = serde_yaml_ng::from_str(&content)
      .map_err(|e| PhiliaError::msg(format!("invalid Philia RPC config: {e}")))?;
    cfg.verify()?;
    return Ok("Philia".to_string());
  }

  let loaded = load_project_from_config(config_path, explicit_kind, explicit_workspace_root)?;
  loaded.verify()?;
  Ok(loaded.name().to_string())
}

/// Spawn `philia-rs run <project_dir>` in the background and wait until `<project_dir>/Manager`
/// accepts a connection and acknowledges `closeConsole`, matching TypeScript `ProjectManagerTui.start()`.
pub async fn spawn_background_project(
  project_dir: &Path,
  workspace_root: Option<&Path>,
) -> Result<()> {
  if ManagerClient::is_project_running(project_dir).await {
    return Err(PhiliaError::msg(format!(
      "project at {} is already running",
      project_dir.display()
    )));
  }

  let config_path = resolve_config_path_arg(project_dir);
  let _ = validate_project_config_file(&config_path, None, workspace_root)?;

  let exe = resolve_philia_rs_executable()?;

  let mut cmd = tokio::process::Command::new(exe);
  cmd.arg("run").arg(project_dir);
  if let Some(root) = workspace_root {
    cmd.env("PHILIA_WORKSPACE", root);
  }
  cmd
    .stdin(Stdio::null())
    .stdout(Stdio::null())
    .stderr(Stdio::piped());
  #[cfg(windows)]
  {
    // CREATE_NEW_PROCESS_GROUP (0x00000200) | CREATE_NO_WINDOW (0x08000000)
    cmd.creation_flags(0x0000_0200 | 0x0800_0000);
  }
  #[cfg(unix)]
  {
    cmd.process_group(0);
  }

  let mut child = cmd
    .spawn()
    .map_err(|e| PhiliaError::msg(format!("failed to spawn background project: {e}")))?;

  for _ in 0..40 {
    tokio::time::sleep(Duration::from_millis(250)).await;
    if let Ok(Some(status)) = child.try_wait() {
      let mut err_out = String::new();
      if let Some(mut stderr) = child.stderr.take() {
        use tokio::io::AsyncReadExt as _;
        let _ = stderr.read_to_string(&mut err_out).await;
      }
      return Err(PhiliaError::msg(format!(
        "background project exited during startup ({status}): {}",
        err_out.trim()
      )));
    }
    if let Ok(client) = ManagerClient::connect(project_dir).await {
      let _ = client.close_console().await;
      client.close().await;
      return Ok(());
    }
  }

  let _ = child.kill().await;
  Err(PhiliaError::msg(format!(
    "timed out waiting for Manager RPC socket in {}",
    project_dir.display()
  )))
}

/// Stop a running background project via `<project_dir>/Manager` RPC and wait for socket teardown.
pub async fn stop_background_project(project_dir: &Path) -> Result<()> {
  let client = ManagerClient::connect(project_dir).await.map_err(|e| {
    PhiliaError::msg(format!(
      "project at {} is not running ({e})",
      project_dir.display()
    ))
  })?;
  client.stop().await?;
  client.close().await;

  for _ in 0..80 {
    if !ManagerClient::is_project_running(project_dir).await {
      return Ok(());
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
  }
  Err(PhiliaError::msg(format!(
    "timed out waiting for project at {} to stop",
    project_dir.display()
  )))
}

fn resolve_philia_rs_executable() -> Result<PathBuf> {
  if let Some(bin) = option_env!("CARGO_BIN_EXE_philia-rs") {
    let p = PathBuf::from(bin);
    if p.is_file() {
      return Ok(p);
    }
  }
  let current = std::env::current_exe()
    .map_err(|e| PhiliaError::msg(format!("failed to locate philia-rs executable: {e}")))?;
  let bin_name = if cfg!(windows) {
    "philia-rs.exe"
  } else {
    "philia-rs"
  };
  if current
    .file_name()
    .and_then(|n| n.to_str())
    .is_some_and(|n| n.eq_ignore_ascii_case(bin_name))
  {
    return Ok(current);
  }
  for ancestor in current.ancestors().skip(1) {
    let candidate = ancestor.join(bin_name);
    if candidate.is_file() {
      return Ok(candidate);
    }
    if matches!(
      ancestor.file_name().and_then(|n| n.to_str()),
      Some("debug" | "release")
    ) {
      break;
    }
  }
  Ok(current)
}

/// Wait for either Ctrl-C (`SIGINT` / Windows `CTRL_C_EVENT`) or Unix `SIGTERM`.
pub async fn wait_shutdown_signal() {
  #[cfg(unix)]
  {
    let mut sigterm =
      tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();
    tokio::select! {
      _ = tokio::signal::ctrl_c() => {}
      _ = async {
        if let Some(ref mut s) = sigterm {
          let _ = s.recv().await;
        } else {
          std::future::pending::<()>().await;
        }
      } => {}
    }
  }
  #[cfg(not(unix))]
  {
    let _ = tokio::signal::ctrl_c().await;
  }
}

/// Locate a built `Philia-WebUI` server entrypoint (`lib/server/index.js` or `lib/cli.js`)
/// across `PHILIA_WEBUI_DIR`, `<root>/plugin/Philia-WebUI`, `<root>/plugins/Philia-WebUI`, or `../Philia-WebUI`.
pub fn resolve_webui_entrypoint(workspace_root: &Path) -> Option<PathBuf> {
  let mut candidates: Vec<PathBuf> = Vec::new();
  if let Ok(env_dir) = std::env::var("PHILIA_WEBUI_DIR")
    && !env_dir.trim().is_empty()
  {
    candidates.push(PathBuf::from(env_dir.trim()));
  }
  candidates.push(workspace_root.join("plugin").join("Philia-WebUI"));
  candidates.push(workspace_root.join("plugins").join("Philia-WebUI"));
  if let Ok(canon) = workspace_root.canonicalize()
    && let Some(parent) = canon.parent()
  {
    candidates.push(parent.join("Philia-WebUI"));
  } else if let Some(parent) = workspace_root.parent() {
    candidates.push(parent.join("Philia-WebUI"));
  }

  for dir in candidates {
    for rel in [
      Path::new("lib").join("bin.js"),
      Path::new("lib").join("cli.js"),
      Path::new("lib").join("server").join("index.js"),
    ] {
      let entry = dir.join(rel);
      if entry.is_file() {
        return Some(entry);
      }
    }
  }
  None
}

#[derive(Debug, Clone)]
pub struct LaunchWebUiOptions {
  pub root: PathBuf,
  pub host: String,
  pub port: u16,
  pub token: Option<String>,
  pub config: Option<PathBuf>,
  pub static_dir: Option<PathBuf>,
  pub native: bool,
  pub print_only: bool,
}

fn node_available() -> bool {
  std::process::Command::new("node")
    .arg("--version")
    .stdout(Stdio::null())
    .stderr(Stdio::null())
    .status()
    .is_ok_and(|s| s.success())
}

pub async fn launch_webui_console(opts: &LaunchWebUiOptions) -> Result<()> {
  let root_abs = opts
    .root
    .canonicalize()
    .unwrap_or_else(|_| opts.root.clone());

  let entry = if opts.native {
    None
  } else {
    resolve_webui_entrypoint(&root_abs)
  };
  let use_native = opts.native || entry.is_none() || !node_available();

  if use_native {
    let cfg_path =
      crate::webui_native::resolve_webui_config_path(&root_abs, opts.config.as_deref());
    let cfg = crate::webui_native::load_or_init_webui_config(&cfg_path);
    let host = if opts.host.trim().is_empty() {
      cfg.host
    } else {
      opts.host.clone()
    };
    let port = if opts.port == 0 { cfg.port } else { opts.port };
    let token = opts
      .token
      .clone()
      .filter(|s| !s.trim().is_empty())
      .or(cfg.token);
    let static_dir = crate::webui_native::resolve_default_static_dir(
      &root_abs,
      opts.static_dir.as_deref().or(cfg.static_dir.as_deref()),
    );

    if opts.print_only {
      println!("WebUI mode: native");
      println!("Config: {}", cfg_path.display());
      if let Some(ref sd) = static_dir {
        println!("Static dir: {}", sd.display());
      }
      println!("URL: http://{host}:{port}");
      return Ok(());
    }

    return crate::webui_native::run_native_webui_server(&root_abs, &host, port, token, static_dir)
      .await;
  }

  let entry = entry.expect("entry must exist when not using native mode");
  let mut args = vec![
    entry.to_string_lossy().to_string(),
    "--root".to_string(),
    root_abs.to_string_lossy().to_string(),
    "--host".to_string(),
    opts.host.clone(),
    "--port".to_string(),
    opts.port.to_string(),
  ];
  if let Some(ref tk) = opts.token
    && !tk.trim().is_empty()
  {
    args.push("--token".to_string());
    args.push(tk.trim().to_string());
  }

  if opts.print_only {
    println!("WebUI mode: node");
    println!("WebUI entrypoint: {}", entry.display());
    println!("URL: http://{}:{}", opts.host, opts.port);
    return Ok(());
  }

  let mut child = tokio::process::Command::new("node")
    .args(&args)
    .current_dir(&root_abs)
    .stdin(std::process::Stdio::inherit())
    .stdout(std::process::Stdio::inherit())
    .stderr(std::process::Stdio::inherit())
    .spawn()
    .map_err(|e| PhiliaError::msg(format!("failed to start node for Philia-WebUI: {e}")))?;

  tokio::select! {
    status = child.wait() => {
      let st = status.map_err(|e| PhiliaError::msg(format!("WebUI wait error: {e}")))?;
      if !st.success() {
        return Err(PhiliaError::msg(format!("Philia-WebUI exited with status {st}")));
      }
    }
    () = wait_shutdown_signal() => {
      let _ = child.kill().await;
    }
  }
  Ok(())
}
