use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Parser, Subcommand};
use philia_rs::project::{
  ProjectKind, ScaffoldRustPluginOptions, build_plugin, discover_workspace_plugins,
  find_workspace_plugin, remove_workspace_plugin, scaffold_rust_plugin, scan_projects,
};
use philia_rs::protocol::TtyImpl;
use philia_rs::runner::{
  LaunchWebUiOptions, launch_webui_console, load_project_from_config, resolve_config_path_arg,
  spawn_background_project, stop_background_project, validate_project_config_file,
  wait_shutdown_signal,
};
use philia_rs::tui::{PhiliaTui, StdioTuiIo};
use philia_rs::util::{PhiliaError, Result};

#[derive(Debug, Parser)]
#[command(
  name = "philia-rs",
  version,
  about = "Philia universal chat application interface standard and Rust runtime"
)]
struct Cli {
  #[command(subcommand)]
  command: Option<Commands>,
}

#[derive(Debug, Subcommand)]
enum Commands {
  /// Launch the interactive TUI project and plugin manager
  Tui {
    /// Workspace root containing Project/, plugin/, or plugins/
    #[arg(long, default_value = ".")]
    root: PathBuf,
  },
  /// Launch the Philia-WebUI full-stack management console for this workspace
  Webui {
    /// Workspace root containing Project/, plugin/, or plugins/
    #[arg(long, default_value = ".")]
    root: PathBuf,
    /// HTTP bind host
    #[arg(long, default_value = "127.0.0.1")]
    host: String,
    /// HTTP bind port
    #[arg(long, default_value_t = 2538)]
    port: u16,
    /// Optional Bearer access token override
    #[arg(long)]
    token: Option<String>,
    /// Optional path to WebUI config.yml (defaults to Project/WebUI/config.yml)
    #[arg(long)]
    config: Option<PathBuf>,
    /// Optional static frontend directory (defaults to plugin/Philia-WebUI/dist)
    #[arg(long)]
    static_dir: Option<PathBuf>,
    /// Run built-in native Rust WebUI server without Node.js
    #[arg(long)]
    native: bool,
    /// Open the WebUI URL in the system default browser
    #[arg(long)]
    open: bool,
    /// Resolve and print the WebUI entrypoint and URL without spawning the server
    #[arg(long)]
    print_only: bool,
  },
  /// Start a Philia implementation or application project in the foreground
  Run {
    /// Path to the project directory containing config.yml (defaults to current directory)
    #[arg(default_value = ".")]
    dir: PathBuf,
    /// Validate configuration, start, and immediately stop cleanly
    #[arg(long)]
    dry_run: bool,
    /// Optional workspace root for resolving plugin/ and plugins/
    #[arg(long)]
    root: Option<PathBuf>,
  },
  /// Start a Philia project as a background daemon managed via <dir>/Manager RPC
  Start {
    /// Path to the project directory containing config.yml
    #[arg(default_value = ".")]
    dir: PathBuf,
    /// Optional workspace root for resolving plugin/ and plugins/
    #[arg(long)]
    root: Option<PathBuf>,
  },
  /// Stop a running background Philia project via <dir>/Manager RPC
  Stop {
    /// Path to the project directory
    #[arg(default_value = ".")]
    dir: PathBuf,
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
  /// List discovered Impl/App projects and workspace Rust/TS plugins
  List {
    /// Workspace root containing Project/Impl, Project/App, plugin/, or plugins/
    #[arg(default_value = ".")]
    root: PathBuf,
  },
  /// Validate a project config.yml file
  Check {
    /// Path to config.yml (or project directory)
    file: PathBuf,
    /// Optional explicit project kind ("impl" or "app")
    #[arg(long)]
    kind: Option<String>,
    /// Optional workspace root for resolving plugin/ and plugins/
    #[arg(long)]
    root: Option<PathBuf>,
  },
  /// Discover, scaffold, build, or remove workspace plugins in plugin/ and plugins/
  Plugin {
    #[command(subcommand)]
    action: PluginCommands,
  },
  /// Generate service manager unit definitions (e.g., systemd)
  Service {
    #[command(subcommand)]
    action: ServiceCommands,
  },
}

#[derive(Debug, Subcommand)]
enum ServiceCommands {
  /// Output a systemd service unit file for running a Philia workspace
  Systemd {
    /// Workspace root or project directory
    #[arg(long, default_value = ".")]
    root: PathBuf,
    /// Project directory to run (defaults to <root>/Project/Impl/Default)
    #[arg(long)]
    dir: Option<PathBuf>,
    /// System user to run the service as
    #[arg(long)]
    user: Option<String>,
    /// Override ExecStart binary path
    #[arg(long)]
    exec: Option<PathBuf>,
    /// Service description
    #[arg(long, default_value = "Philia Runtime Service")]
    description: String,
    /// RestartSec value in seconds
    #[arg(long, default_value_t = 5)]
    restart_sec: u32,
    /// Systemd unit name (used when --write is specified without a path)
    #[arg(long, default_value = "philia-rs.service")]
    name: String,
    /// Write the generated unit file to /etc/systemd/system/<name> (or a custom path)
    #[arg(long, value_name = "PATH", num_args = 0..=1, default_missing_value = "")]
    write: Option<String>,
    /// Write the generated unit file to the specified output path
    #[arg(long, value_name = "PATH")]
    out: Option<PathBuf>,
  },
}

#[derive(Debug, Subcommand)]
enum PluginCommands {
  /// List all discovered Rust and TypeScript plugins under plugin/ and plugins/
  List {
    #[arg(long, default_value = ".")]
    root: PathBuf,
  },
  /// Scaffold a new Rust binary plugin project under plugin/ (or plugins/)
  New {
    /// Plugin crate and directory name
    name: String,
    /// Plugin role ("app" or "impl")
    #[arg(long, default_value = "app")]
    role: String,
    /// Place under plugins/<name> instead of plugin/<name>
    #[arg(long)]
    plugins_dir: bool,
    /// Custom plugin description
    #[arg(long)]
    description: Option<String>,
    /// Workspace root directory
    #[arg(long, default_value = ".")]
    root: PathBuf,
  },
  /// Build a discovered Rust or TypeScript workspace plugin
  Build {
    /// Plugin name (or "all" to build all discovered plugins)
    name: String,
    /// Build in debug mode instead of release mode (Rust plugins)
    #[arg(long)]
    debug: bool,
    /// Workspace root directory
    #[arg(long, default_value = ".")]
    root: PathBuf,
  },
  /// Remove a discovered workspace plugin directory
  Remove {
    /// Plugin directory or package name
    name: String,
    /// Workspace root directory
    #[arg(long, default_value = ".")]
    root: PathBuf,
  },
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
    Some(Commands::Tui { root }) => {
      let io = StdioTuiIo;
      let tui = PhiliaTui::new(root, &io);
      tui.run().await
    }
    Some(Commands::Webui {
      root,
      host,
      port,
      token,
      config,
      static_dir,
      native,
      open,
      print_only,
    }) => {
      launch_webui_console(&LaunchWebUiOptions {
        root,
        host,
        port,
        token,
        config,
        static_dir,
        native,
        open,
        print_only,
      })
      .await
    }
    Some(Commands::Check { file, kind, root }) => {
      let cfg_path = resolve_config_path_arg(&file);
      let name = validate_project_config_file(&cfg_path, kind.as_deref(), root.as_deref())?;
      println!("OK: {name} ({})", cfg_path.display());
      Ok(())
    }
    Some(Commands::List { root }) => {
      let project_root = if root.join("Project").is_dir() {
        root.join("Project")
      } else {
        root.clone()
      };
      let items = scan_projects(&project_root);
      let plugins = discover_workspace_plugins(&root);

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

      if !plugins.is_empty() {
        println!("Plugins:");
        for (idx, pl) in plugins.iter().enumerate() {
          println!(
            "  p{}. [{}] {} v{} ({}, {}, {})",
            idx + 1,
            pl.runtime.badge(),
            pl.dir_name,
            pl.version,
            pl.roles_label(),
            pl.build_status.label(),
            pl.dir.display()
          );
        }
      }
      Ok(())
    }
    Some(Commands::Tty { dir, once }) => {
      std::fs::create_dir_all(&dir)
        .map_err(|e| PhiliaError::msg(format!("failed to create {}: {e}", dir.display())))?;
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
    Some(Commands::Run { dir, dry_run, root }) => {
      let config_file = resolve_config_path_arg(&dir);
      let loaded = load_project_from_config(&config_file, None, root.as_deref())?;
      let manager = loaded.into_project_manager(!dry_run).await?;
      manager.start().await?;
      if dry_run {
        manager.stop().await?;
        return Ok(());
      }
      tokio::select! {
        () = wait_shutdown_signal() => {}
        () = manager.wait_stopped() => {}
      }
      manager.stop().await?;
      Ok(())
    }
    Some(Commands::Start { dir, root }) => {
      let project_dir = if dir.is_file() {
        dir
          .parent()
          .map(PathBuf::from)
          .unwrap_or_else(|| PathBuf::from("."))
      } else {
        dir
      };
      spawn_background_project(&project_dir, root.as_deref()).await?;
      println!("Started project at {}", project_dir.display());
      Ok(())
    }
    Some(Commands::Stop { dir }) => {
      let project_dir = if dir.is_file() {
        dir
          .parent()
          .map(PathBuf::from)
          .unwrap_or_else(|| PathBuf::from("."))
      } else {
        dir
      };
      stop_background_project(&project_dir).await?;
      println!("Stopped project at {}", project_dir.display());
      Ok(())
    }
    Some(Commands::Plugin { action }) => match action {
      PluginCommands::List { root } => {
        let plugins = discover_workspace_plugins(&root);
        if plugins.is_empty() {
          println!(
            "No workspace plugins found in {}/plugin or {}/plugins",
            root.display(),
            root.display()
          );
        } else {
          for (idx, pl) in plugins.iter().enumerate() {
            println!(
              "{}. [{}] {} v{} ({}, {}, {})",
              idx + 1,
              pl.runtime.badge(),
              pl.dir_name,
              pl.version,
              pl.roles_label(),
              pl.build_status.label(),
              pl.dir.display()
            );
          }
        }
        Ok(())
      }
      PluginCommands::New {
        name,
        role,
        plugins_dir,
        description,
        root,
      } => {
        let role_kind = if role.eq_ignore_ascii_case("impl") {
          ProjectKind::Impl
        } else {
          ProjectKind::App
        };
        let opts = ScaffoldRustPluginOptions {
          name,
          role: role_kind,
          use_plugins_dir: plugins_dir,
          description,
        };
        let created = scaffold_rust_plugin(&root, &opts)?;
        println!(
          "Scaffolded [Rust] plugin '{}' at {}",
          created.dir_name,
          created.dir.display()
        );
        Ok(())
      }
      PluginCommands::Build { name, debug, root } => {
        let release = !debug;
        if name.eq_ignore_ascii_case("all") {
          let plugins = discover_workspace_plugins(&root);
          if plugins.is_empty() {
            return Err(PhiliaError::msg("no workspace plugins found to build"));
          }
          for pl in &plugins {
            let out = build_plugin(pl, release).await?;
            println!(
              "Built [{}] {}: {}",
              pl.runtime.badge(),
              pl.dir_name,
              out.display()
            );
          }
        } else {
          let pl = find_workspace_plugin(&root, &name)
            .ok_or_else(|| PhiliaError::msg(format!("plugin '{name}' not found")))?;
          let out = build_plugin(&pl, release).await?;
          println!(
            "Built [{}] {}: {}",
            pl.runtime.badge(),
            pl.dir_name,
            out.display()
          );
        }
        Ok(())
      }
      PluginCommands::Remove { name, root } => {
        let pl = find_workspace_plugin(&root, &name)
          .ok_or_else(|| PhiliaError::msg(format!("plugin '{name}' not found")))?;
        remove_workspace_plugin(&pl)?;
        println!("Removed plugin '{}' ({})", pl.dir_name, pl.dir.display());
        Ok(())
      }
    },
    Some(Commands::Service { action }) => match action {
      ServiceCommands::Systemd {
        root,
        dir,
        user,
        exec,
        description,
        restart_sec,
        name,
        write,
        out,
      } => {
        let work_dir = std::fs::canonicalize(&root).unwrap_or(root);
        let run_dir = dir
          .map(|d| std::fs::canonicalize(&d).unwrap_or(d))
          .unwrap_or_else(|| work_dir.join("Project").join("Impl").join("Default"));
        let exec_bin = exec
          .or_else(|| std::env::current_exe().ok())
          .unwrap_or_else(|| PathBuf::from("/usr/local/bin/philia-rs"));
        let user_line = user.map(|u| format!("User={u}\n")).unwrap_or_default();
        let unit = format!(
          "[Unit]\nDescription={description}\nAfter=network-online.target\nWants=network-online.target\n\n[Service]\nType=simple\n{user_line}WorkingDirectory={}\nExecStart={} run {} --root {}\nRestart=on-failure\nRestartSec={restart_sec}\nEnvironment=RUST_LOG=info\n\n[Install]\nWantedBy=multi-user.target\n",
          work_dir.display(),
          exec_bin.display(),
          run_dir.display(),
          work_dir.display(),
        );
        let target_path = if let Some(path) = out {
          Some(path)
        } else {
          write.map(|w| {
            if w.is_empty() {
              let unit_name = if name.ends_with(".service") {
                name
              } else {
                format!("{name}.service")
              };
              PathBuf::from("/etc/systemd/system").join(unit_name)
            } else {
              PathBuf::from(w)
            }
          })
        };
        if let Some(path) = target_path {
          if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
          {
            std::fs::create_dir_all(parent).map_err(|e| {
              PhiliaError::msg(format!(
                "failed to create directory {}: {e}",
                parent.display()
              ))
            })?;
          }
          std::fs::write(&path, &unit).map_err(|e| {
            PhiliaError::msg(format!("failed to write unit file {}: {e}", path.display()))
          })?;
          println!("Wrote systemd unit file to {}", path.display());
        } else {
          print!("{unit}");
        }
        Ok(())
      }
    },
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

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn cli_parses_webui_open_flag() {
    let cli = Cli::try_parse_from([
      "philia-rs",
      "webui",
      "--native",
      "--open",
      "--host",
      "0.0.0.0",
      "--port",
      "2538",
    ])
    .expect("webui CLI args should parse");
    match cli.command {
      Some(Commands::Webui {
        host,
        port,
        native,
        open,
        ..
      }) => {
        assert_eq!(host, "0.0.0.0");
        assert_eq!(port, 2538);
        assert!(native);
        assert!(open);
      }
      other => panic!("unexpected parsed command: {other:?}"),
    }
  }
}
