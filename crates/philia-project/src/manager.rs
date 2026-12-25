use std::path::{Path, PathBuf};
use std::sync::{Arc, Weak};
use std::time::Duration;

use async_trait::async_trait;
use philia_connect::{
  ConnectOptions, HandleMap, HttpRpcServer, RpcEndpoint, SocketClient, SocketServer, TimeoutConfig,
  WsServer,
};
use philia_util::{PhiliaError, Result};
use serde_json::{Value, json};
use tokio::sync::{Mutex, Notify};

use crate::config::{
  LoggerLevel, ManagerConfig, PhiliaRpcPath, PhiliaRpcRole, PhiliaRpcType, parse_host_port_addr,
  resolve_local_socket_target,
};
use philia_plugin::SubPluginInfo;

use crate::logger::{LoggerEvent, LoggerManager};
use crate::metrics::{DataPlaneMetrics, MetricsManager, ProcessMetricsDto};
use crate::notice::{NoticeItem, NoticeManager};

#[async_trait]
pub trait ManagedProject: Send + Sync {
  fn name(&self) -> &str;
  fn verify_config(&self) -> Result<()>;
  async fn start(&self) -> Result<()>;
  async fn stop(&self) -> Result<()>;

  fn data_plane_metrics(&self) -> Option<Arc<DataPlaneMetrics>> {
    None
  }

  async fn list_sub_plugins(&self) -> Vec<SubPluginInfo> {
    Vec::new()
  }

  async fn set_sub_plugin_enabled(
    &self,
    _target: &str,
    _enabled: bool,
  ) -> Result<Vec<SubPluginInfo>> {
    Err(PhiliaError::msg(
      "current project does not support sub-plugin management",
    ))
  }

  async fn reload_sub_plugins(&self) -> Result<Vec<SubPluginInfo>> {
    Err(PhiliaError::msg(
      "compiled Rust binary sub-plugins cannot be hot-reloaded without rebuilding the plugin",
    ))
  }
}

struct ManagerRpcHost {
  socket: Option<SocketServer>,
  ws: Option<WsServer>,
  http: Option<HttpRpcServer>,
}

impl ManagerRpcHost {
  async fn close(self) {
    if let Some(http) = self.http {
      http.stop().await;
    }
    if let Some(ws) = self.ws {
      ws.close().await;
    }
    if let Some(sock) = self.socket {
      sock.close().await;
    }
  }
}

pub struct ProjectManager {
  pub project: Arc<dyn ManagedProject>,
  pub config: ManagerConfig,
  pub notice: Arc<NoticeManager>,
  pub logger_manager: Arc<LoggerManager>,
  pub metrics: Arc<MetricsManager>,
  self_weak: Weak<Self>,
  base_dir: Option<PathBuf>,
  running: Mutex<bool>,
  rpc_host: Mutex<Option<ManagerRpcHost>>,
  stop_notify: Arc<Notify>,
}

impl ProjectManager {
  pub fn new(project: Arc<dyn ManagedProject>, config: ManagerConfig) -> Result<Arc<Self>> {
    Self::build(project, config, None)
  }

  /// Create a [`ProjectManager`] anchored to `base_dir`, automatically exposing the `<base_dir>/Manager`
  /// RPC server while the managed project is running.
  pub fn with_dir(
    project: Arc<dyn ManagedProject>,
    config: ManagerConfig,
    base_dir: impl Into<PathBuf>,
  ) -> Result<Arc<Self>> {
    Self::build(project, config, Some(base_dir.into()))
  }

  fn build(
    project: Arc<dyn ManagedProject>,
    config: ManagerConfig,
    base_dir: Option<PathBuf>,
  ) -> Result<Arc<Self>> {
    config.verify()?;
    project.verify_config()?;
    let logger_manager = LoggerManager::new(config.logger.max_lines);
    let notice = NoticeManager::new();
    let metrics = MetricsManager::new(project.data_plane_metrics());
    Ok(Arc::new_cyclic(|weak| Self {
      project,
      config,
      notice,
      logger_manager,
      metrics,
      self_weak: weak.clone(),
      base_dir,
      running: Mutex::new(false),
      rpc_host: Mutex::new(None),
      stop_notify: Arc::new(Notify::new()),
    }))
  }

  pub fn base_dir(&self) -> Option<&Path> {
    self.base_dir.as_deref()
  }

  pub fn stop_notifier(&self) -> Arc<Notify> {
    Arc::clone(&self.stop_notify)
  }

  pub async fn wait_stopped(&self) {
    self.stop_notify.notified().await;
  }

  pub async fn is_running(&self) -> bool {
    *self.running.lock().await
  }

  /// Starts the managed project (and `<base_dir>/Manager` RPC server when `base_dir` is set).
  /// If startup fails, rolls back by calling `stop()`.
  pub async fn start(&self) -> Result<()> {
    let mut running = self.running.lock().await;
    if *running {
      return Err(PhiliaError::msg("project manager already running"));
    }
    self
      .logger_manager
      .log(
        "Manager",
        LoggerLevel::INFO,
        vec![format!("{} starting", self.project.name())],
      )
      .await;

    if let Err(err) = self.project.start().await {
      let _ = self.project.stop().await;
      self
        .logger_manager
        .log(
          "Manager",
          LoggerLevel::ERROR,
          vec![format!("{} startup failed: {err}", self.project.name())],
        )
        .await;
      return Err(err);
    }

    if self.base_dir.is_some()
      && let Err(err) = self.start_rpc_host_locked().await
    {
      let _ = self.project.stop().await;
      self
        .logger_manager
        .log(
          "Manager",
          LoggerLevel::ERROR,
          vec![format!(
            "{} manager RPC bind failed: {err}",
            self.project.name()
          )],
        )
        .await;
      return Err(err);
    }

    *running = true;
    self
      .logger_manager
      .log(
        "Manager",
        LoggerLevel::INFO,
        vec![format!("{} started", self.project.name())],
      )
      .await;
    Ok(())
  }

  fn upgrade_self(&self) -> Result<Arc<Self>> {
    self
      .self_weak
      .upgrade()
      .ok_or_else(|| PhiliaError::msg("ProjectManager Arc has already been dropped"))
  }

  async fn start_rpc_host_locked(&self) -> Result<()> {
    let mut guard = self.rpc_host.lock().await;
    if guard.is_some() {
      return Ok(());
    }
    let this = self.upgrade_self()?;
    let handle = HandleMap::new();
    let dispatcher = this.dispatcher();
    handle.set_default(move |method, params, endpoint| {
      let disp = dispatcher.clone();
      async move { disp.dispatch(&method, params, Some(endpoint)).await }
    });

    let rpc_cfg = &self.config.philia;
    let base = self.base_dir.as_deref();
    let mut host = ManagerRpcHost {
      socket: None,
      ws: None,
      http: None,
    };

    match (rpc_cfg.rpc_type, rpc_cfg.role) {
      (PhiliaRpcType::Socket, PhiliaRpcRole::Server) => {
        let raw = match &rpc_cfg.path {
          Some(PhiliaRpcPath::Single(s)) => s.as_str(),
          None => "Manager",
          Some(PhiliaRpcPath::Port(p)) => {
            let (opts, limit) = rpc_cfg.parse_connect_options(false);
            let srv = SocketServer::new(handle, opts, limit);
            srv.listen(&format!("tcp://127.0.0.1:{p}")).await?;
            host.socket = Some(srv);
            *guard = Some(host);
            return Ok(());
          }
          _ => return Err(PhiliaError::msg("invalid Manager Socket server path")),
        };
        let listen_path = resolve_local_socket_target(raw, base);
        let (opts, limit) = rpc_cfg.parse_connect_options(false);
        let srv = SocketServer::new(handle, opts, limit);
        srv.listen(&listen_path).await?;
        host.socket = Some(srv);
      }
      (PhiliaRpcType::WebSocket, PhiliaRpcRole::Server) => {
        let addr = match &rpc_cfg.path {
          Some(PhiliaRpcPath::Port(p)) => format!("127.0.0.1:{p}"),
          Some(PhiliaRpcPath::Single(s)) => parse_host_port_addr(s)?.to_string(),
          _ => return Err(PhiliaError::msg("invalid Manager WebSocket server path")),
        };
        let (opts, limit) = rpc_cfg.parse_connect_options(true);
        let srv = WsServer::new(handle, opts, limit);
        srv.listen(&addr).await?;
        host.ws = Some(srv);
      }
      (PhiliaRpcType::Http, PhiliaRpcRole::Server) => {
        let addr = match &rpc_cfg.path {
          Some(PhiliaRpcPath::Port(p)) => format!("127.0.0.1:{p}"),
          Some(PhiliaRpcPath::Single(s)) => parse_host_port_addr(s)?.to_string(),
          _ => return Err(PhiliaError::msg("invalid Manager HTTP server path")),
        };
        let mut srv = HttpRpcServer::from_defaults(handle);
        if let Some(ref http_cfg) = rpc_cfg.http {
          srv = srv
            .with_path(http_cfg.path.clone())
            .with_access_token(http_cfg.access_token.clone());
        }
        srv.start(&addr).await?;
        host.http = Some(srv);
      }
      _ => {
        return Err(PhiliaError::new(
          "TypeError",
          "Manager Philia RPC role must be Server",
        ));
      }
    }

    *guard = Some(host);
    Ok(())
  }

  /// Explicitly start a standalone Manager Socket RPC server in `dir`.
  pub async fn start_rpc_server(&self, dir: &Path) -> Result<SocketServer> {
    let this = self.upgrade_self()?;
    let handle = HandleMap::new();
    let dispatcher = this.dispatcher();
    handle.set_default(move |method, params, endpoint| {
      let disp = dispatcher.clone();
      async move { disp.dispatch(&method, params, Some(endpoint)).await }
    });
    let listen_path = resolve_local_socket_target("Manager", Some(dir));
    let (opts, limit) = self.config.philia.parse_connect_options(false);
    let srv = SocketServer::new(handle, opts, limit);
    srv.listen(&listen_path).await?;
    Ok(srv)
  }

  async fn stop_project_only(&self) -> Result<()> {
    let res = {
      let mut running = self.running.lock().await;
      if !*running {
        None
      } else {
        self
          .logger_manager
          .log(
            "Manager",
            LoggerLevel::INFO,
            vec![format!("{} stopping", self.project.name())],
          )
          .await;
        let r = self.project.stop().await;
        *running = false;
        self
          .logger_manager
          .log(
            "Manager",
            LoggerLevel::INFO,
            vec![format!("{} stopped", self.project.name())],
          )
          .await;
        Some(r)
      }
    };
    res.unwrap_or(Ok(()))
  }

  pub async fn stop(&self) -> Result<()> {
    let res = self.stop_project_only().await;
    if let Some(host) = self.rpc_host.lock().await.take() {
      host.close().await;
    }
    self.stop_notify.notify_waiters();
    res
  }

  pub async fn restart(&self) -> Result<()> {
    self.stop().await?;
    self.start().await
  }

  pub fn dispatcher(self: &Arc<Self>) -> ManagerRpcDispatcher {
    ManagerRpcDispatcher {
      manager: Arc::clone(self),
    }
  }
}

#[derive(Clone)]
pub struct ManagerRpcDispatcher {
  manager: Arc<ProjectManager>,
}

impl ManagerRpcDispatcher {
  pub async fn dispatch(
    &self,
    method: &str,
    params: Value,
    endpoint: Option<Arc<dyn RpcEndpoint>>,
  ) -> Result<Value> {
    let client_id = endpoint
      .as_ref()
      .map(|e| e.id().to_string())
      .unwrap_or_default();

    if let Some(ref ep) = endpoint {
      self.manager.notice.add_subscriber(Arc::clone(ep)).await;
    }

    match method {
      "stop" => {
        self.manager.stop_project_only().await?;
        let mgr = Arc::clone(&self.manager);
        tokio::spawn(async move {
          // Allow the RPC "stop" response frame to flush before tearing down the Manager listener
          // and releasing wait_stopped() in foreground/daemon runners.
          tokio::time::sleep(Duration::from_millis(25)).await;
          if let Some(host) = mgr.rpc_host.lock().await.take() {
            host.close().await;
          }
          mgr.stop_notify.notify_waiters();
        });
        Ok(Value::Null)
      }
      "closeConsole" => {
        philia_util::close_stdout();
        Ok(Value::Null)
      }
      "countNotice" => {
        let count = self.manager.notice.count().await;
        Ok(json!(count))
      }
      "listNotice" => {
        let list = self.manager.notice.list().await;
        serde_json::to_value(list).map_err(|e| PhiliaError::msg(e.to_string()))
      }
      "handleNotice" => {
        let id = params
          .get("id")
          .and_then(Value::as_str)
          .ok_or_else(|| PhiliaError::new("TypeError", "handleNotice requires id"))?;
        let data = params
          .get("data")
          .and_then(Value::as_str)
          .map(ToString::to_string);
        let revision = params
          .get("revision")
          .and_then(Value::as_u64)
          .map(|r| r as u32);
        let action = params.get("action").and_then(Value::as_str);
        let result = self
          .manager
          .notice
          .handle_v2(id, data, revision, action, &client_id)
          .await?;
        Ok(serde_json::to_value(result).unwrap_or(Value::Null))
      }
      "getLog" => {
        let level: LoggerLevel = params
          .get("level")
          .cloned()
          .and_then(|v| serde_json::from_value(v).ok())
          .unwrap_or(LoggerLevel::ALL);
        let time = params.get("time").and_then(Value::as_i64);
        let lines = params
          .get("lines")
          .and_then(Value::as_u64)
          .map(|n| n as usize);
        let logs = self.manager.logger_manager.get(level, time, lines).await;
        serde_json::to_value(logs).map_err(|e| PhiliaError::msg(e.to_string()))
      }
      "followLog" => {
        let ep = endpoint.ok_or_else(|| {
          PhiliaError::new("TypeError", "followLog requires an active client endpoint")
        })?;
        let level: LoggerLevel = params
          .get("level")
          .cloned()
          .and_then(|v| serde_json::from_value(v).ok())
          .unwrap_or(LoggerLevel::INFO);
        let handle = params
          .get("handle")
          .and_then(Value::as_str)
          .ok_or_else(|| PhiliaError::new("TypeError", "followLog requires handle"))?;
        self.manager.logger_manager.follow(level, handle, ep).await;
        Ok(Value::Null)
      }
      "unfollowLog" => {
        if !client_id.is_empty() {
          self.manager.logger_manager.unfollow(&client_id).await;
        }
        Ok(Value::Null)
      }
      "getMetrics" => {
        let dto = self.manager.metrics.get();
        serde_json::to_value(dto).map_err(|e| PhiliaError::msg(e.to_string()))
      }
      "listConnections" => {
        let dto = self.manager.metrics.list_connections();
        serde_json::to_value(dto).map_err(|e| PhiliaError::msg(e.to_string()))
      }
      "followPackets" => {
        let ep = endpoint.ok_or_else(|| {
          PhiliaError::new(
            "TypeError",
            "followPackets requires an active client endpoint",
          )
        })?;
        let handle = params
          .get("handle")
          .and_then(Value::as_str)
          .unwrap_or("receivePacket");
        let include_hb = params
          .get("includeHeartbeat")
          .and_then(Value::as_bool)
          .unwrap_or(false);
        self.manager.metrics.follow(handle, include_hb, ep).await;
        Ok(Value::Null)
      }
      "unfollowPackets" => {
        if !client_id.is_empty() {
          self.manager.metrics.unfollow(&client_id).await;
        }
        Ok(Value::Null)
      }
      "listSubPlugins" => {
        let list = self.manager.project.list_sub_plugins().await;
        serde_json::to_value(list).map_err(|e| PhiliaError::msg(e.to_string()))
      }
      "setSubPluginEnabled" => {
        let target = params
          .get("id")
          .and_then(Value::as_str)
          .or_else(|| params.get("name").and_then(Value::as_str))
          .ok_or_else(|| {
            PhiliaError::new("TypeError", "setSubPluginEnabled requires id or name")
          })?;
        let enabled = params
          .get("enabled")
          .and_then(Value::as_bool)
          .ok_or_else(|| {
            PhiliaError::new("TypeError", "setSubPluginEnabled requires boolean enabled")
          })?;
        let list = self
          .manager
          .project
          .set_sub_plugin_enabled(target, enabled)
          .await?;
        serde_json::to_value(list).map_err(|e| PhiliaError::msg(e.to_string()))
      }
      "reloadSubPlugins" => {
        let list = self.manager.project.reload_sub_plugins().await?;
        serde_json::to_value(list).map_err(|e| PhiliaError::msg(e.to_string()))
      }
      other => Err(PhiliaError::msg(format!("unknown manager method: {other}"))),
    }
  }
}

/// Client for inspecting and controlling a live project via `<project_dir>/Manager` Socket RPC,
/// compatible with both TypeScript `Philia` and Rust `philia-rs` project instances.
pub struct ManagerClient {
  client: Arc<SocketClient>,
}

impl ManagerClient {
  /// Connect to `<project_dir>/Manager` with a bounded handshake timeout.
  pub async fn connect(project_dir: &Path) -> Result<Self> {
    Self::connect_with_handle(project_dir, HandleMap::new()).await
  }

  pub async fn connect_with_handle(project_dir: &Path, handle: HandleMap) -> Result<Self> {
    let target = resolve_local_socket_target("Manager", Some(project_dir));
    let opts = ConnectOptions::default().with_timeout(TimeoutConfig {
      send: Duration::from_millis(1200),
      wait: Duration::from_secs(15),
      idle: Duration::from_secs(300),
      retry: 1,
    });
    let client = SocketClient::new(handle, opts);
    client.connect(&target).await?;
    Ok(Self { client })
  }

  /// Probe whether `<project_dir>/Manager` is currently reachable.
  pub async fn is_project_running(project_dir: &Path) -> bool {
    match Self::connect(project_dir).await {
      Ok(cli) => {
        cli.close().await;
        true
      }
      Err(_) => false,
    }
  }

  pub fn socket(&self) -> &Arc<SocketClient> {
    &self.client
  }

  pub fn is_open(&self) -> bool {
    self.client.is_open()
  }

  pub async fn stop(&self) -> Result<()> {
    let _ = self.client.request_raw("stop", Value::Null).await?;
    Ok(())
  }

  pub async fn close_console(&self) -> Result<()> {
    let _ = self.client.request_raw("closeConsole", Value::Null).await?;
    Ok(())
  }

  pub async fn count_notice(&self) -> Result<usize> {
    let val = self.client.request_raw("countNotice", Value::Null).await?;
    Ok(val.as_u64().unwrap_or(0) as usize)
  }

  pub async fn list_notice(&self) -> Result<Vec<NoticeItem>> {
    let val = self.client.request_raw("listNotice", Value::Null).await?;
    serde_json::from_value(val).map_err(|e| PhiliaError::msg(format!("invalid listNotice: {e}")))
  }

  pub async fn handle_notice(&self, id: &str, data: Option<&str>) -> Result<Option<String>> {
    let mut payload = json!({ "id": id });
    if let Some(d) = data {
      payload["data"] = Value::String(d.to_string());
    }
    let val = self.client.request_raw("handleNotice", payload).await?;
    if val.is_null() {
      Ok(None)
    } else if let Some(s) = val.as_str() {
      Ok(Some(s.to_string()))
    } else {
      Ok(Some(val.to_string()))
    }
  }

  pub async fn get_log(
    &self,
    level: LoggerLevel,
    time: Option<i64>,
    lines: Option<usize>,
  ) -> Result<Vec<LoggerEvent>> {
    let mut payload = json!({ "level": level.as_u8() });
    if let Some(t) = time {
      payload["time"] = json!(t);
    }
    if let Some(l) = lines {
      payload["lines"] = json!(l);
    }
    let val = self.client.request_raw("getLog", payload).await?;
    serde_json::from_value(val).map_err(|e| PhiliaError::msg(format!("invalid getLog: {e}")))
  }

  pub async fn follow_log(&self, level: LoggerLevel, handle_name: &str) -> Result<()> {
    let _ = self
      .client
      .request_raw(
        "followLog",
        json!({ "level": level.as_u8(), "handle": handle_name }),
      )
      .await?;
    Ok(())
  }

  pub async fn unfollow_log(&self) -> Result<()> {
    let _ = self.client.request_raw("unfollowLog", Value::Null).await?;
    Ok(())
  }

  pub async fn get_metrics(&self) -> Result<ProcessMetricsDto> {
    let val = self.client.request_raw("getMetrics", Value::Null).await?;
    serde_json::from_value(val).map_err(|e| PhiliaError::msg(format!("invalid getMetrics: {e}")))
  }

  pub async fn follow_packets(&self, handle_name: &str, include_heartbeat: bool) -> Result<()> {
    let _ = self
      .client
      .request_raw(
        "followPackets",
        json!({ "handle": handle_name, "includeHeartbeat": include_heartbeat }),
      )
      .await?;
    Ok(())
  }

  pub async fn unfollow_packets(&self) -> Result<()> {
    let _ = self
      .client
      .request_raw("unfollowPackets", Value::Null)
      .await?;
    Ok(())
  }

  pub async fn list_sub_plugins(&self) -> Result<Vec<SubPluginInfo>> {
    let val = self
      .client
      .request_raw("listSubPlugins", Value::Null)
      .await?;
    serde_json::from_value(val)
      .map_err(|e| PhiliaError::msg(format!("invalid listSubPlugins: {e}")))
  }

  pub async fn set_sub_plugin_enabled(
    &self,
    target: &str,
    enabled: bool,
  ) -> Result<Vec<SubPluginInfo>> {
    let val = self
      .client
      .request_raw(
        "setSubPluginEnabled",
        json!({ "id": target, "name": target, "enabled": enabled }),
      )
      .await?;
    serde_json::from_value(val)
      .map_err(|e| PhiliaError::msg(format!("invalid setSubPluginEnabled: {e}")))
  }

  pub async fn reload_sub_plugins(&self) -> Result<Vec<SubPluginInfo>> {
    let val = self
      .client
      .request_raw("reloadSubPlugins", Value::Null)
      .await?;
    serde_json::from_value(val)
      .map_err(|e| PhiliaError::msg(format!("invalid reloadSubPlugins: {e}")))
  }

  pub async fn close(&self) {
    self.client.close().await;
  }
}
