use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::RwLock as StdRwLock;

use async_trait::async_trait;
use philia_connect::{
  HandleMap, HttpRpcClient, HttpRpcServer, RpcEndpoint, SocketClient, SocketServer, WsClient,
  WsServer,
};
use philia_milky::{MilkyApiConverter, MilkyEventConverter, MilkyHttpWsClient};
use philia_onebot::{
  OneBotAppServer, OneBotAppWsClient, OneBotImplApi, OneBotImplServer, OneBotImplWsClient,
  OneBotTransport,
};
use philia_plugin::{PluginAppConfig, PluginAppHost, SubPluginInfo};
use philia_protocol::{
  EventRouter, EventSubscription, PhiliaApi, PhiliaEvent, RpcApiClient, dispatch_api_call,
};
use philia_util::{PhiliaError, Result};
use serde_json::{Value, json};
use tokio::sync::{Mutex, mpsc};
use tokio::task::JoinHandle;

use crate::capability_broker::CapabilityBroker;
use crate::config::{
  MilkyImplConfig, OneBotv11AppConfig, OneBotv11ImplConfig, OneBotv11ServerType, PhiliaRpcConfig,
  PhiliaRpcPath, PhiliaRpcRole, PhiliaRpcType, ServerPath, parse_host_port_addr,
};
use crate::manager::ManagedProject;
use crate::metrics::DataPlaneMetrics;

fn parse_subscriptions(params: &Value) -> Result<Vec<EventSubscription>> {
  if params.is_null() {
    return Ok(Vec::new());
  }
  let Some(ev) = params.get("event") else {
    return Ok(Vec::new());
  };
  if ev.is_null() {
    Ok(Vec::new())
  } else if ev.is_array() {
    serde_json::from_value(ev.clone())
      .map_err(|e| PhiliaError::msg(format!("invalid event subscriptions: {e}")))
  } else if ev.is_object() {
    let single: EventSubscription = serde_json::from_value(ev.clone())
      .map_err(|e| PhiliaError::msg(format!("invalid event subscription: {e}")))?;
    Ok(vec![single])
  } else {
    Err(PhiliaError::msg("invalid 'event' field"))
  }
}

/// Builds a `HandleMap` exposing a `PhiliaApi` implementation and `EventRouter` over Philia RPC.
pub fn build_api_handle_map(api: Arc<dyn PhiliaApi>, router: Arc<EventRouter>) -> HandleMap {
  let handle = HandleMap::new();

  let r_sub = Arc::clone(&router);
  handle.set("receiveEvent", move |params, endpoint| {
    let router = Arc::clone(&r_sub);
    async move {
      let subs = parse_subscriptions(&params)?;
      let resume_from_seq = params.get("resume_from_seq").and_then(Value::as_u64);
      let list = router.receive(subs, Arc::clone(&endpoint));
      if let Some(since_seq) = resume_from_seq {
        let replay_router = Arc::clone(&router);
        let replay_subs = list.clone();
        let replay_endpoint = Arc::clone(&endpoint);
        tokio::spawn(async move {
          replay_router
            .replay_missed(since_seq, &replay_subs, replay_endpoint)
            .await;
        });
      }
      serde_json::to_value(list)
        .map_err(|e| PhiliaError::msg(format!("failed to serialize event subscriptions: {e}")))
    }
  });

  let r_unsub = Arc::clone(&router);
  handle.set("unreceiveEvent", move |params, endpoint| {
    let router = Arc::clone(&r_unsub);
    async move {
      let subs = parse_subscriptions(&params)?;
      let list = router.unreceive(subs, endpoint.id());
      serde_json::to_value(list)
        .map_err(|e| PhiliaError::msg(format!("failed to serialize event subscriptions: {e}")))
    }
  });

  let broker = CapabilityBroker::new(Arc::clone(&router));
  broker.install(&handle);

  handle.set_default(move |method, params, endpoint| {
    let api = Arc::clone(&api);
    let broker = broker.clone();
    async move {
      if let Some(intercepted) = broker.intercept_api_call(&method, &params, &endpoint)? {
        return Ok(intercepted);
      }
      dispatch_api_call(&*api, &method, params).await
    }
  });

  handle
}

/// Live Philia RPC server/client host for exposing a `PhiliaApi` implementation.
pub struct PhiliaRpcHost {
  config: PhiliaRpcConfig,
  base_dir: Option<PathBuf>,
  handle: HandleMap,
  metrics: Arc<DataPlaneMetrics>,
  socket_server: Mutex<Option<SocketServer>>,
  ws_server: Mutex<Option<WsServer>>,
  http_server: Mutex<Option<HttpRpcServer>>,
  socket_clients: Mutex<Vec<Arc<SocketClient>>>,
  ws_clients: Mutex<Vec<Arc<WsClient>>>,
}

impl PhiliaRpcHost {
  pub fn new(config: PhiliaRpcConfig, api: Arc<dyn PhiliaApi>, router: Arc<EventRouter>) -> Self {
    let handle = build_api_handle_map(api, router);
    Self {
      config,
      base_dir: None,
      handle,
      metrics: DataPlaneMetrics::new(),
      socket_server: Mutex::new(None),
      ws_server: Mutex::new(None),
      http_server: Mutex::new(None),
      socket_clients: Mutex::new(Vec::new()),
      ws_clients: Mutex::new(Vec::new()),
    }
  }

  pub fn with_base_dir(mut self, base_dir: impl Into<PathBuf>) -> Self {
    self.base_dir = Some(base_dir.into());
    self
  }

  pub fn with_metrics(mut self, metrics: Arc<DataPlaneMetrics>) -> Self {
    self.metrics = metrics;
    self
  }

  pub fn metrics(&self) -> &Arc<DataPlaneMetrics> {
    &self.metrics
  }

  pub async fn local_ws_addr(&self) -> Option<SocketAddr> {
    self
      .ws_server
      .lock()
      .await
      .as_ref()
      .and_then(WsServer::local_addr)
  }

  pub async fn local_socket_addr(&self) -> Option<SocketAddr> {
    self
      .socket_server
      .lock()
      .await
      .as_ref()
      .and_then(SocketServer::local_addr)
  }

  pub async fn local_http_addr(&self) -> Option<SocketAddr> {
    self
      .http_server
      .lock()
      .await
      .as_ref()
      .and_then(HttpRpcServer::local_addr)
  }

  pub async fn start(&self) -> Result<()> {
    self.config.verify()?;
    let base = self.base_dir.as_deref();
    match (self.config.rpc_type, self.config.role) {
      (PhiliaRpcType::Socket, PhiliaRpcRole::Server) => {
        let path = self.config.resolve_server_socket_path(base)?;
        let (mut opts, limit) = self.config.parse_connect_options(false);
        opts = opts.with_frame_observer(self.metrics.make_frame_observer());
        let srv = SocketServer::new(self.handle.clone(), opts, limit);
        srv.listen(&path).await?;
        *self.socket_server.lock().await = Some(srv);
      }
      (PhiliaRpcType::Socket, PhiliaRpcRole::Client) => {
        let targets = self.config.resolve_client_socket_paths(base)?;
        let (mut opts, _) = self.config.parse_connect_options(false);
        opts = opts.with_frame_observer(self.metrics.make_frame_observer());
        let mut connected: Vec<Arc<SocketClient>> = Vec::new();
        for target in targets {
          let cli = SocketClient::new(self.handle.clone(), opts.clone());
          if let Err(e) = cli.connect(&target).await {
            for c in connected {
              c.close().await;
            }
            return Err(e);
          }
          connected.push(cli);
        }
        *self.socket_clients.lock().await = connected;
      }
      (PhiliaRpcType::WebSocket, PhiliaRpcRole::Server) => {
        let addr = match &self.config.path {
          Some(PhiliaRpcPath::Port(p)) => format!("127.0.0.1:{p}"),
          Some(PhiliaRpcPath::Single(s)) => parse_host_port_addr(s)?.to_string(),
          _ => return Err(PhiliaError::msg("invalid WebSocket server path")),
        };
        let (mut opts, limit) = self.config.parse_connect_options(true);
        opts = opts.with_frame_observer(self.metrics.make_frame_observer());
        let srv = WsServer::new(self.handle.clone(), opts, limit);
        srv.listen(&addr).await?;
        *self.ws_server.lock().await = Some(srv);
      }
      (PhiliaRpcType::WebSocket, PhiliaRpcRole::Client) => {
        let urls = match &self.config.path {
          Some(PhiliaRpcPath::List(list)) => list.clone(),
          Some(PhiliaRpcPath::Single(s)) => vec![s.clone()],
          _ => return Err(PhiliaError::msg("invalid WebSocket client path")),
        };
        let (mut opts, _) = self.config.parse_connect_options(true);
        opts = opts.with_frame_observer(self.metrics.make_frame_observer());
        let mut connected: Vec<Arc<WsClient>> = Vec::new();
        for url in urls {
          let cli = WsClient::new(self.handle.clone(), opts.clone());
          if let Err(e) = cli.connect(&url).await {
            for c in connected {
              c.close().await;
            }
            return Err(e);
          }
          connected.push(cli);
        }
        *self.ws_clients.lock().await = connected;
      }
      (PhiliaRpcType::Http, PhiliaRpcRole::Server) => {
        let addr = match &self.config.path {
          Some(PhiliaRpcPath::Port(p)) => format!("127.0.0.1:{p}"),
          Some(PhiliaRpcPath::Single(s)) => parse_host_port_addr(s)?.to_string(),
          _ => return Err(PhiliaError::msg("invalid HTTP server path")),
        };
        let mut srv = HttpRpcServer::from_defaults(self.handle.clone());
        if let Some(ref http_cfg) = self.config.http {
          srv = srv
            .with_path(http_cfg.path.clone())
            .with_access_token(http_cfg.access_token.clone());
        }
        srv.start(&addr).await?;
        *self.http_server.lock().await = Some(srv);
      }
      (PhiliaRpcType::Http, PhiliaRpcRole::Client) => {}
    }

    if let Some(ref http_cfg) = self.config.http
      && self.http_server.lock().await.is_none()
    {
      let srv = HttpRpcServer::from_defaults(self.handle.clone())
        .with_path(http_cfg.path.clone())
        .with_access_token(http_cfg.access_token.clone());
      if let Err(e) = srv.start(&format!("127.0.0.1:{}", http_cfg.port)).await {
        self.stop().await;
        return Err(e);
      }
      *self.http_server.lock().await = Some(srv);
    }
    Ok(())
  }

  pub async fn stop(&self) {
    if let Some(srv) = self.http_server.lock().await.take() {
      srv.stop().await;
    }
    if let Some(srv) = self.ws_server.lock().await.take() {
      srv.close().await;
    }
    if let Some(srv) = self.socket_server.lock().await.take() {
      srv.close().await;
    }
    let ws_clis: Vec<_> = self.ws_clients.lock().await.drain(..).collect();
    for c in ws_clis {
      c.close().await;
    }
    let sock_clis: Vec<_> = self.socket_clients.lock().await.drain(..).collect();
    for c in sock_clis {
      c.close().await;
    }
  }
}

/// Active client connection to a remote Philia RPC endpoint providing `Arc<dyn PhiliaApi>`.
pub struct PhiliaRpcClientConn {
  pub api: Arc<dyn PhiliaApi>,
  pub endpoint: Arc<dyn RpcEndpoint>,
  socket: Option<Arc<SocketClient>>,
  ws: Option<Arc<WsClient>>,
}

impl PhiliaRpcClientConn {
  pub async fn connect(config: &PhiliaRpcConfig, handle: HandleMap) -> Result<Self> {
    Self::connect_with_base_dir(config, handle, None).await
  }

  pub async fn connect_with_base_dir(
    config: &PhiliaRpcConfig,
    handle: HandleMap,
    base_dir: Option<&Path>,
  ) -> Result<Self> {
    Self::connect_with_options(config, handle, base_dir, None).await
  }

  pub async fn connect_with_options(
    config: &PhiliaRpcConfig,
    handle: HandleMap,
    base_dir: Option<&Path>,
    metrics: Option<&Arc<DataPlaneMetrics>>,
  ) -> Result<Self> {
    config.verify()?;
    match (config.rpc_type, config.role) {
      (PhiliaRpcType::Socket, PhiliaRpcRole::Client) => {
        let targets = config.resolve_client_socket_paths(base_dir)?;
        let (mut opts, _) = config.parse_connect_options(false);
        if let Some(m) = metrics {
          opts = opts.with_frame_observer(m.make_frame_observer());
        }
        let mut last_err = None;
        for target in targets {
          let cli = SocketClient::new(handle.clone(), opts.clone());
          match cli.connect(&target).await {
            Ok(()) => {
              let api = Arc::new(RpcApiClient::new(Arc::clone(&cli)));
              let ep: Arc<dyn RpcEndpoint> = Arc::clone(&cli) as Arc<dyn RpcEndpoint>;
              return Ok(Self {
                api,
                endpoint: ep,
                socket: Some(cli),
                ws: None,
              });
            }
            Err(e) => last_err = Some(e),
          }
        }
        Err(last_err.unwrap_or_else(|| PhiliaError::msg("missing Socket client target")))
      }
      (PhiliaRpcType::WebSocket, PhiliaRpcRole::Client) => {
        let urls = match &config.path {
          Some(PhiliaRpcPath::List(v)) if !v.is_empty() => v.clone(),
          Some(PhiliaRpcPath::Single(s)) => vec![s.clone()],
          _ => return Err(PhiliaError::msg("missing WebSocket client URL")),
        };
        let (mut opts, _) = config.parse_connect_options(true);
        if let Some(m) = metrics {
          opts = opts.with_frame_observer(m.make_frame_observer());
        }
        let mut last_err = None;
        for url in urls {
          let cli = WsClient::new(handle.clone(), opts.clone());
          match cli.connect(&url).await {
            Ok(()) => {
              let api = Arc::new(RpcApiClient::new(Arc::clone(&cli)));
              let ep: Arc<dyn RpcEndpoint> = Arc::clone(&cli) as Arc<dyn RpcEndpoint>;
              return Ok(Self {
                api,
                endpoint: ep,
                socket: None,
                ws: Some(cli),
              });
            }
            Err(e) => last_err = Some(e),
          }
        }
        Err(last_err.unwrap_or_else(|| PhiliaError::msg("missing WebSocket client URL")))
      }
      (PhiliaRpcType::Http, PhiliaRpcRole::Client) => {
        let first = match &config.path {
          Some(PhiliaRpcPath::List(v)) if !v.is_empty() => v[0].clone(),
          Some(PhiliaRpcPath::Single(s)) => s.clone(),
          _ => return Err(PhiliaError::msg("missing HTTP client URL")),
        };
        let token = config.http.as_ref().and_then(|h| h.access_token.clone());
        let cli = Arc::new(HttpRpcClient::new(first).with_access_token(token));
        let api = Arc::new(RpcApiClient::new(Arc::clone(&cli)));
        let ep: Arc<dyn RpcEndpoint> = cli;
        Ok(Self {
          api,
          endpoint: ep,
          socket: None,
          ws: None,
        })
      }
      _ => Err(PhiliaError::msg(
        "PhiliaRpcClientConn::connect requires a Client role config",
      )),
    }
  }

  pub async fn receive_event(
    &self,
    event: Vec<EventSubscription>,
  ) -> Result<Vec<EventSubscription>> {
    self.receive_event_with_resume(event, None).await
  }

  pub async fn receive_event_with_resume(
    &self,
    event: Vec<EventSubscription>,
    resume_from_seq: Option<u64>,
  ) -> Result<Vec<EventSubscription>> {
    let mut payload = json!({ "event": event });
    if let Some(seq) = resume_from_seq {
      payload["resume_from_seq"] = json!(seq);
    }
    let raw = self.endpoint.request_raw("receiveEvent", payload).await?;
    serde_json::from_value(raw)
      .map_err(|e| PhiliaError::msg(format!("failed to deserialize receiveEvent response: {e}")))
  }

  pub async fn unreceive_event(
    &self,
    event: Vec<EventSubscription>,
  ) -> Result<Vec<EventSubscription>> {
    let raw = self
      .endpoint
      .request_raw("unreceiveEvent", json!({ "event": event }))
      .await?;
    serde_json::from_value(raw).map_err(|e| {
      PhiliaError::msg(format!(
        "failed to deserialize unreceiveEvent response: {e}"
      ))
    })
  }

  pub async fn subscribe_all(&self, handle_name: &str) -> Result<Vec<EventSubscription>> {
    let subs = vec![
      EventSubscription {
        event_type: "message".into(),
        handle: handle_name.into(),
        scene: None,
        uid: None,
        gid: None,
      },
      EventSubscription {
        event_type: "notice".into(),
        handle: handle_name.into(),
        scene: None,
        uid: None,
        gid: None,
      },
      EventSubscription {
        event_type: "request".into(),
        handle: handle_name.into(),
        scene: None,
        uid: None,
        gid: None,
      },
    ];
    self.receive_event(subs).await
  }

  pub async fn close(&self) {
    if let Some(ref s) = self.socket {
      s.close().await;
    }
    if let Some(ref w) = self.ws {
      w.close().await;
    }
  }
}

/// Dynamic transport pool routing OneBotv11 actions to active reverse-WebSocket peer sessions.
struct ReverseWsDynamicTransport {
  id: String,
  sessions: StdRwLock<Vec<(String, Arc<dyn OneBotTransport>)>>,
}

impl ReverseWsDynamicTransport {
  fn new() -> Arc<Self> {
    Arc::new(Self {
      id: format!("ob11-ws-reverse-{}", philia_util::new_ulid()),
      sessions: StdRwLock::new(Vec::new()),
    })
  }

  fn insert(&self, conn_id: String, session: Arc<dyn OneBotTransport>) {
    if let Ok(mut guard) = self.sessions.write() {
      guard.retain(|(id, s)| s.is_open() && id != &conn_id);
      guard.push((conn_id, session));
    }
  }

  fn active_session(&self) -> Option<Arc<dyn OneBotTransport>> {
    let mut guard = self.sessions.write().ok()?;
    guard.retain(|(_, s)| s.is_open());
    guard.last().map(|(_, s)| Arc::clone(s))
  }
}

#[async_trait]
impl OneBotTransport for ReverseWsDynamicTransport {
  fn id(&self) -> &str {
    &self.id
  }

  fn is_open(&self) -> bool {
    self
      .sessions
      .read()
      .ok()
      .is_some_and(|g| g.iter().any(|(_, s)| s.is_open()))
  }

  async fn call_action(&self, action: &str, params: Value) -> Result<Value> {
    let session = self
      .active_session()
      .ok_or_else(|| PhiliaError::msg("no active OneBotv11 ws-reverse client connected"))?;
    session.call_action(action, params).await
  }
}

/// Managed OneBot v11 Implementation project bridging OneBot WS / reverse-WS <-> Philia RPC.
pub struct LiveOneBotv11ImplProject {
  config: OneBotv11ImplConfig,
  metrics: Arc<DataPlaneMetrics>,
  base_dir: Option<PathBuf>,
  ws_client: Mutex<Option<OneBotImplWsClient>>,
  ws_server: Mutex<Option<OneBotImplServer>>,
  rpc_host: Mutex<Option<Arc<PhiliaRpcHost>>>,
  pump_task: Mutex<Option<JoinHandle<()>>>,
  conn_task: Mutex<Option<JoinHandle<()>>>,
}

impl LiveOneBotv11ImplProject {
  pub fn new(config: OneBotv11ImplConfig) -> Self {
    Self {
      config,
      metrics: DataPlaneMetrics::new(),
      base_dir: None,
      ws_client: Mutex::new(None),
      ws_server: Mutex::new(None),
      rpc_host: Mutex::new(None),
      pump_task: Mutex::new(None),
      conn_task: Mutex::new(None),
    }
  }

  pub fn with_base_dir(mut self, base_dir: impl Into<PathBuf>) -> Self {
    self.base_dir = Some(base_dir.into());
    self
  }

  pub fn with_metrics(mut self, metrics: Arc<DataPlaneMetrics>) -> Self {
    self.metrics = metrics;
    self
  }

  pub fn metrics(&self) -> &Arc<DataPlaneMetrics> {
    &self.metrics
  }
}

#[async_trait]
impl ManagedProject for LiveOneBotv11ImplProject {
  fn name(&self) -> &str {
    &self.config.name
  }

  fn data_plane_metrics(&self) -> Option<Arc<DataPlaneMetrics>> {
    Some(Arc::clone(&self.metrics))
  }

  fn verify_config(&self) -> Result<()> {
    self.config.verify()
  }

  async fn start(&self) -> Result<()> {
    self.config.verify()?;
    let router = Arc::new(EventRouter::new());

    match (&self.config.server.server_type, &self.config.server.path) {
      (OneBotv11ServerType::Ws, ServerPath::Url(url)) => {
        let mut client =
          OneBotImplWsClient::connect(url, self.config.access_token.as_deref()).await?;
        let api = Arc::new(OneBotImplApi::new(client.transport()));
        let mut events_rx = client.take_events();
        let mut host = PhiliaRpcHost::new(
          self.config.philia.clone(),
          Arc::clone(&api) as Arc<dyn PhiliaApi>,
          Arc::clone(&router),
        )
        .with_metrics(Arc::clone(&self.metrics));
        if let Some(ref dir) = self.base_dir {
          host = host.with_base_dir(dir.clone());
        }
        let host = Arc::new(host);
        if let Err(e) = host.start().await {
          client.close();
          return Err(e);
        }
        if let Some(mut rx) = events_rx.take() {
          let api_clone = Arc::clone(&api);
          let router_clone = Arc::clone(&router);
          let task = tokio::spawn(async move {
            while let Some(raw) = rx.recv().await {
              if let Ok(Some(ev)) = api_clone.convert_event(&raw).await {
                router_clone.publish(&ev).await;
              }
            }
          });
          *self.pump_task.lock().await = Some(task);
        }
        *self.ws_client.lock().await = Some(client);
        *self.rpc_host.lock().await = Some(host);
        Ok(())
      }
      (OneBotv11ServerType::WsReverse, _) => {
        let addr = self.config.server.ws_reverse_bind_addr()?;
        let mut server = OneBotImplServer::bind(addr, self.config.access_token.clone()).await?;
        let pool = ReverseWsDynamicTransport::new();
        let api = Arc::new(OneBotImplApi::new(
          Arc::clone(&pool) as Arc<dyn OneBotTransport>
        ));

        let mut host = PhiliaRpcHost::new(
          self.config.philia.clone(),
          Arc::clone(&api) as Arc<dyn PhiliaApi>,
          Arc::clone(&router),
        )
        .with_metrics(Arc::clone(&self.metrics));
        if let Some(ref dir) = self.base_dir {
          host = host.with_base_dir(dir.clone());
        }
        let host = Arc::new(host);
        if let Err(e) = host.start().await {
          server.shutdown().await;
          return Err(e);
        }

        if let Some(mut conns_rx) = server.take_connections() {
          let pool_clone = Arc::clone(&pool);
          let ctask = tokio::spawn(async move {
            while let Some((conn_id, session)) = conns_rx.recv().await {
              pool_clone.insert(conn_id, session as Arc<dyn OneBotTransport>);
            }
          });
          *self.conn_task.lock().await = Some(ctask);
        }

        if let Some(mut events_rx) = server.take_events() {
          let api_clone = Arc::clone(&api);
          let router_clone = Arc::clone(&router);
          let ptask = tokio::spawn(async move {
            while let Some(raw) = events_rx.recv().await {
              if let Ok(Some(ev)) = api_clone.convert_event(&raw).await {
                router_clone.publish(&ev).await;
              }
            }
          });
          *self.pump_task.lock().await = Some(ptask);
        }

        *self.ws_server.lock().await = Some(server);
        *self.rpc_host.lock().await = Some(host);
        Ok(())
      }
      _ => Err(PhiliaError::msg("invalid OneBotv11 Impl server config")),
    }
  }

  async fn stop(&self) -> Result<()> {
    if let Some(task) = self.conn_task.lock().await.take() {
      task.abort();
    }
    if let Some(task) = self.pump_task.lock().await.take() {
      task.abort();
    }
    if let Some(host) = self.rpc_host.lock().await.take() {
      host.stop().await;
    }
    if let Some(cli) = self.ws_client.lock().await.take() {
      cli.close();
    }
    if let Some(mut srv) = self.ws_server.lock().await.take() {
      srv.shutdown().await;
    }
    Ok(())
  }
}

/// Managed OneBot v11 Application project bridging Philia RPC <-> OneBot App WS/reverse-WS.
pub struct LiveOneBotv11AppProject {
  config: OneBotv11AppConfig,
  metrics: Arc<DataPlaneMetrics>,
  base_dir: Option<PathBuf>,
  rpc_conn: Mutex<Option<PhiliaRpcClientConn>>,
  app_server: Mutex<Option<Arc<Mutex<OneBotAppServer>>>>,
  app_client: Mutex<Option<Arc<Mutex<OneBotAppWsClient>>>>,
}

impl LiveOneBotv11AppProject {
  pub fn new(config: OneBotv11AppConfig) -> Self {
    Self {
      config,
      metrics: DataPlaneMetrics::new(),
      base_dir: None,
      rpc_conn: Mutex::new(None),
      app_server: Mutex::new(None),
      app_client: Mutex::new(None),
    }
  }

  pub fn with_base_dir(mut self, base_dir: impl Into<PathBuf>) -> Self {
    self.base_dir = Some(base_dir.into());
    self
  }

  pub fn with_metrics(mut self, metrics: Arc<DataPlaneMetrics>) -> Self {
    self.metrics = metrics;
    self
  }

  pub fn metrics(&self) -> &Arc<DataPlaneMetrics> {
    &self.metrics
  }
}

#[async_trait]
impl ManagedProject for LiveOneBotv11AppProject {
  fn name(&self) -> &str {
    &self.config.name
  }

  fn data_plane_metrics(&self) -> Option<Arc<DataPlaneMetrics>> {
    Some(Arc::clone(&self.metrics))
  }

  fn verify_config(&self) -> Result<()> {
    self.config.verify()
  }

  async fn start(&self) -> Result<()> {
    self.config.verify()?;
    let server_slot: Arc<Mutex<Option<Arc<Mutex<OneBotAppServer>>>>> = Arc::new(Mutex::new(None));
    let client_slot: Arc<Mutex<Option<Arc<Mutex<OneBotAppWsClient>>>>> = Arc::new(Mutex::new(None));

    let handle = HandleMap::new();
    let s_slot = Arc::clone(&server_slot);
    let c_slot = Arc::clone(&client_slot);
    handle.set("onPhiliaEvent", move |params, _ep| {
      let s_slot = Arc::clone(&s_slot);
      let c_slot = Arc::clone(&c_slot);
      async move {
        let ev: PhiliaEvent = serde_json::from_value(params)
          .map_err(|e| PhiliaError::msg(format!("invalid PhiliaEvent: {e}")))?;
        if let Some(ref srv) = *s_slot.lock().await {
          let _ = srv.lock().await.publish_event(&ev);
        }
        if let Some(ref cli) = *c_slot.lock().await {
          let _ = cli.lock().await.publish_event(&ev);
        }
        Ok(Value::Null)
      }
    });

    let conn = PhiliaRpcClientConn::connect_with_options(
      &self.config.philia,
      handle,
      self.base_dir.as_deref(),
      Some(&self.metrics),
    )
    .await?;
    let self_info = match conn.api.get_self_info(false).await {
      Ok(info) => info,
      Err(e) => {
        conn.close().await;
        return Err(e);
      }
    };
    let self_id = self_info.id.parse::<i64>().unwrap_or(10000);

    match (&self.config.server.server_type, &self.config.server.path) {
      (OneBotv11ServerType::Ws, _) => {
        let addr = match self.config.server.ws_bind_addr() {
          Ok(a) => a,
          Err(e) => {
            conn.close().await;
            return Err(e);
          }
        };
        let srv = OneBotAppServer::bind(
          addr,
          Arc::clone(&conn.api),
          self_id,
          self.config.access_token.clone(),
        )
        .await?;
        let wrapped = Arc::new(Mutex::new(srv));
        *server_slot.lock().await = Some(Arc::clone(&wrapped));
        *self.app_server.lock().await = Some(wrapped);
      }
      (OneBotv11ServerType::WsReverse, ServerPath::Url(url)) => {
        let cli = OneBotAppWsClient::connect(
          url,
          Arc::clone(&conn.api),
          self_id,
          self.config.access_token.as_deref(),
        )
        .await?;
        let wrapped = Arc::new(Mutex::new(cli));
        *client_slot.lock().await = Some(Arc::clone(&wrapped));
        *self.app_client.lock().await = Some(wrapped);
      }
      _ => {
        conn.close().await;
        return Err(PhiliaError::msg("invalid OneBotv11 App server config"));
      }
    }

    let _ = conn.subscribe_all("onPhiliaEvent").await;
    *self.rpc_conn.lock().await = Some(conn);
    Ok(())
  }

  async fn stop(&self) -> Result<()> {
    if let Some(srv) = self.app_server.lock().await.take() {
      srv.lock().await.shutdown().await;
    }
    if let Some(cli) = self.app_client.lock().await.take() {
      cli.lock().await.close().await;
    }
    if let Some(conn) = self.rpc_conn.lock().await.take() {
      conn.close().await;
    }
    Ok(())
  }
}

/// Managed Milky 1.3 Implementation project bridging Milky HTTP+WS <-> Philia RPC.
pub struct LiveMilkyImplProject {
  config: MilkyImplConfig,
  metrics: Arc<DataPlaneMetrics>,
  base_dir: Option<PathBuf>,
  milky_client: Mutex<Option<Arc<MilkyHttpWsClient>>>,
  rpc_host: Mutex<Option<Arc<PhiliaRpcHost>>>,
  pump_task: Mutex<Option<JoinHandle<()>>>,
}

impl LiveMilkyImplProject {
  pub fn new(config: MilkyImplConfig) -> Self {
    Self {
      config,
      metrics: DataPlaneMetrics::new(),
      base_dir: None,
      milky_client: Mutex::new(None),
      rpc_host: Mutex::new(None),
      pump_task: Mutex::new(None),
    }
  }

  pub fn with_base_dir(mut self, base_dir: impl Into<PathBuf>) -> Self {
    self.base_dir = Some(base_dir.into());
    self
  }

  pub fn with_metrics(mut self, metrics: Arc<DataPlaneMetrics>) -> Self {
    self.metrics = metrics;
    self
  }

  pub fn metrics(&self) -> &Arc<DataPlaneMetrics> {
    &self.metrics
  }
}

#[async_trait]
impl ManagedProject for LiveMilkyImplProject {
  fn name(&self) -> &str {
    &self.config.name
  }

  fn data_plane_metrics(&self) -> Option<Arc<DataPlaneMetrics>> {
    Some(Arc::clone(&self.metrics))
  }

  fn verify_config(&self) -> Result<()> {
    self.config.verify()
  }

  async fn start(&self) -> Result<()> {
    self.config.verify()?;
    let client = Arc::new(MilkyHttpWsClient::new(
      &self.config.server,
      self.config.access_token.clone(),
    )?);
    let converter = Arc::new(MilkyApiConverter::new(Arc::clone(&client)));
    let router = Arc::new(EventRouter::new());

    let (tx, mut rx) = mpsc::channel(256);
    client.start_events(tx).await?;

    let mut host = PhiliaRpcHost::new(
      self.config.philia.clone(),
      Arc::clone(&converter) as Arc<dyn PhiliaApi>,
      Arc::clone(&router),
    )
    .with_metrics(Arc::clone(&self.metrics));
    if let Some(ref dir) = self.base_dir {
      host = host.with_base_dir(dir.clone());
    }
    let host = Arc::new(host);
    if let Err(e) = host.start().await {
      client.close().await;
      return Err(e);
    }

    let conv_for_events = Arc::clone(&converter);
    let router_clone = Arc::clone(&router);
    let task = tokio::spawn(async move {
      let ev_conv = MilkyEventConverter::new(conv_for_events);
      while let Some(raw_ev) = rx.recv().await {
        if let Ok(ev) = ev_conv.convert(&raw_ev).await {
          router_clone.publish(&ev).await;
        }
      }
    });

    *self.pump_task.lock().await = Some(task);
    *self.milky_client.lock().await = Some(client);
    *self.rpc_host.lock().await = Some(host);
    Ok(())
  }

  async fn stop(&self) -> Result<()> {
    if let Some(task) = self.pump_task.lock().await.take() {
      task.abort();
    }
    if let Some(host) = self.rpc_host.lock().await.take() {
      host.stop().await;
    }
    if let Some(cli) = self.milky_client.lock().await.take() {
      cli.close().await;
    }
    Ok(())
  }
}

/// Managed Plugin Application project hosting plugins via `PluginAppHost`.
pub struct LivePluginAppProject {
  host: Arc<PluginAppHost>,
}

impl LivePluginAppProject {
  pub fn new(config: PluginAppConfig) -> Result<Self> {
    let host = PluginAppHost::new(config)?;
    Ok(Self {
      host: Arc::new(host),
    })
  }

  pub fn with_data_dir(config: PluginAppConfig, data_dir: impl Into<PathBuf>) -> Result<Self> {
    Self::new(config.with_data_dir(data_dir))
  }

  pub fn host(&self) -> &Arc<PluginAppHost> {
    &self.host
  }
}

#[async_trait]
impl ManagedProject for LivePluginAppProject {
  fn name(&self) -> &str {
    &self.host.config.name
  }

  async fn list_sub_plugins(&self) -> Vec<SubPluginInfo> {
    self.host.manager.list_sub_plugins()
  }

  async fn set_sub_plugin_enabled(
    &self,
    target: &str,
    enabled: bool,
  ) -> Result<Vec<SubPluginInfo>> {
    self
      .host
      .manager
      .set_sub_plugin_enabled(target, enabled)
      .await
  }

  fn verify_config(&self) -> Result<()> {
    self.host.config.verify_config()
  }

  async fn start(&self) -> Result<()> {
    self.host.start().await;
    Ok(())
  }

  async fn stop(&self) -> Result<()> {
    self.host.stop().await;
    Ok(())
  }
}
