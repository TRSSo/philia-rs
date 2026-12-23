use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;

use clap::{Parser, Subcommand};
use philia::project::{
    LiveMilkyImplProject, LiveOneBotv11AppProject, LiveOneBotv11ImplProject, ManagedProject,
    ManagerConfig, MilkyImplConfig, OneBotv11AppConfig, OneBotv11ImplConfig, PhiliaRpcConfig,
    ProjectKind, ProjectManager, scan_projects,
};
use philia::protocol::TtyImpl;
use philia::util::{PhiliaError, Result};
use serde_json::Value;

#[derive(Debug, Parser)]
#[command(
    name = "philia",
    version,
    about = "Philia universal chat application interface standard and Rust runtime"
)]
struct Cli {
    #[command(subcommand)]
    command: Option<Commands>,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Start a Philia implementation or application project from its directory
    Run {
        /// Path to the project directory containing config.yml (defaults to current directory)
        #[arg(default_value = ".")]
        dir: PathBuf,
        /// Validate configuration, start, and immediately stop cleanly
        #[arg(long)]
        dry_run: bool,
    },
    /// Start the interactive or one-shot TTY protocol implementation
    Tty {
        /// Working directory for TTY data/temp storage
        #[arg(long, default_value = "Project/TTY")]
        dir: PathBuf,
        /// Send a single input message and exit (useful for scripts and tests)
        #[arg(long)]
        once: Option<String>,
    },
    /// List discovered Impl and App projects under a workspace root
    List {
        /// Workspace root containing Project/Impl and Project/App (or Impl and App)
        #[arg(default_value = ".")]
        root: PathBuf,
    },
    /// Validate a project config.yml file
    Check {
        /// Path to config.yml
        file: PathBuf,
        /// Optional explicit project kind ("impl" or "app")
        #[arg(long)]
        kind: Option<String>,
    },
}

fn infer_kind(config_path: &Path, explicit: Option<&str>) -> Option<ProjectKind> {
    if let Some(k) = explicit {
        return match k.to_ascii_lowercase().as_str() {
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

fn load_managed_project(
    config_path: &Path,
    explicit_kind: Option<&str>,
) -> Result<(Arc<dyn ManagedProject>, ManagerConfig)> {
    let content = std::fs::read_to_string(config_path)
        .map_err(|e| PhiliaError::msg(format!("failed to read {}: {e}", config_path.display())))?;
    let raw: Value = serde_yaml_ng::from_str(&content)
        .map_err(|e| PhiliaError::msg(format!("invalid YAML in {}: {e}", config_path.display())))?;
    let name = raw
        .get("name")
        .and_then(Value::as_str)
        .ok_or_else(|| PhiliaError::msg("missing 'name' in config.yml"))?;
    let kind = infer_kind(config_path, explicit_kind);

    match (name, kind) {
        ("Milky", _) => {
            let cfg: MilkyImplConfig = serde_yaml_ng::from_str(&content)
                .map_err(|e| PhiliaError::msg(format!("invalid Milky config: {e}")))?;
            cfg.verify()?;
            let mgr = cfg.manager.clone().unwrap_or_default();
            Ok((Arc::new(LiveMilkyImplProject::new(cfg)), mgr))
        }
        ("OneBotv11", Some(ProjectKind::App)) => {
            let cfg: OneBotv11AppConfig = serde_yaml_ng::from_str(&content)
                .map_err(|e| PhiliaError::msg(format!("invalid OneBotv11 App config: {e}")))?;
            cfg.verify()?;
            let mgr = cfg.manager.clone().unwrap_or_default();
            Ok((Arc::new(LiveOneBotv11AppProject::new(cfg)), mgr))
        }
        ("OneBotv11", _) => {
            let cfg: OneBotv11ImplConfig = serde_yaml_ng::from_str(&content)
                .map_err(|e| PhiliaError::msg(format!("invalid OneBotv11 Impl config: {e}")))?;
            cfg.verify()?;
            let mgr = cfg.manager.clone().unwrap_or_default();
            Ok((Arc::new(LiveOneBotv11ImplProject::new(cfg)), mgr))
        }
        _ => Err(PhiliaError::msg(format!(
            "unsupported project name: {name}"
        ))),
    }
}

fn validate_config_file(config_path: &Path, explicit_kind: Option<&str>) -> Result<String> {
    let content = std::fs::read_to_string(config_path)
        .map_err(|e| PhiliaError::msg(format!("failed to read {}: {e}", config_path.display())))?;
    let raw: Value = serde_yaml_ng::from_str(&content)
        .map_err(|e| PhiliaError::msg(format!("invalid YAML: {e}")))?;
    let name = raw
        .get("name")
        .and_then(Value::as_str)
        .ok_or_else(|| PhiliaError::msg("missing 'name' in config.yml"))?;

    if name == "Philia" {
        let cfg: PhiliaRpcConfig = serde_yaml_ng::from_str(&content)
            .map_err(|e| PhiliaError::msg(format!("invalid Philia RPC config: {e}")))?;
        cfg.verify()?;
        return Ok("Philia".to_string());
    }

    let (proj, mgr) = load_managed_project(config_path, explicit_kind)?;
    mgr.verify()?;
    proj.verify_config()?;
    Ok(proj.name().to_string())
}

async fn run_cli(cli: Cli) -> Result<()> {
    match cli.command {
        None => {
            use clap::CommandFactory;
            let mut cmd = Cli::command();
            let _ = cmd.print_help();
            println!();
            Ok(())
        }
        Some(Commands::Check { file, kind }) => {
            let name = validate_config_file(&file, kind.as_deref())?;
            println!("OK: {name} ({})", file.display());
            Ok(())
        }
        Some(Commands::List { root }) => {
            let project_root = if root.join("Project").is_dir() {
                root.join("Project")
            } else {
                root
            };
            let items = scan_projects(&project_root);
            if items.is_empty() {
                println!("No projects found in {}", project_root.display());
            } else {
                for item in items {
                    let kind_str = match item.kind {
                        ProjectKind::Impl => "Impl",
                        ProjectKind::App => "App",
                    };
                    println!(
                        "{}. [{}] {} ({})",
                        item.index,
                        kind_str,
                        item.name,
                        item.path.display()
                    );
                }
            }
            Ok(())
        }
        Some(Commands::Tty { dir, once }) => {
            std::fs::create_dir_all(&dir).map_err(|e| {
                PhiliaError::msg(format!("failed to create {}: {e}", dir.display()))
            })?;
            let tty = TtyImpl::new(Some(dir));
            tty.start().await?;
            if let Some(msg) = once {
                let ev = tty.dispatch_input("user", &msg).await?;
                println!(
                    "TTY dispatched [{}]: {}",
                    ev.id,
                    ev.summary.unwrap_or_default()
                );
                return Ok(());
            }
            use tokio::io::{AsyncBufReadExt, BufReader};
            let mut lines = BufReader::new(tokio::io::stdin()).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                let trimmed = line.trim();
                if trimmed == "exit" || trimmed == "quit" {
                    break;
                }
                if !trimmed.is_empty() {
                    let ev = tty.dispatch_input("user", trimmed).await?;
                    println!("[{}] {}", ev.id, ev.summary.unwrap_or_default());
                }
            }
            Ok(())
        }
        Some(Commands::Run { dir, dry_run }) => {
            let config_file = if dir.is_file() {
                dir.clone()
            } else {
                dir.join("config.yml")
            };
            let (project, mgr_cfg) = load_managed_project(&config_file, None)?;
            let manager = ProjectManager::new(project, mgr_cfg)?;
            manager.start().await?;
            if dry_run {
                manager.stop().await?;
                return Ok(());
            }
            let _ = tokio::signal::ctrl_c().await;
            manager.stop().await?;
            Ok(())
        }
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    match run_cli(cli).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("error: {err}");
            ExitCode::FAILURE
        }
    }
}
