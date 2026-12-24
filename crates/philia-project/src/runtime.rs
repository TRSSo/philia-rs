use std::net::SocketAddr;
use std::sync::Arc;

use async_trait::async_trait;
use philia_connect::{
    HandleMap, HttpRpcClient, HttpRpcServer, RpcEndpoint, SocketClient, SocketServer, WsClient,
    WsServer,
};
use philia_milky::{MilkyApiConverter, MilkyEventConverter, MilkyHttpWsClient};
use philia_onebot::{
    OneBotAppServer, OneBotAppWsClient, OneBotImplApi, OneBotImplServer, OneBotImplWsClient,
};
use philia_plugin::{PluginAppConfig, PluginAppHost};
use philia_protocol::{
    EventRouter, EventSubscription, PhiliaApi, PhiliaEvent, RpcApiClient, dispatch_api_call,
};
use philia_util::{PhiliaError, Result};
use serde_json::{Value, json};
use tokio::sync::{Mutex, mpsc};
use tokio::task::JoinHandle;

use crate::config::{
    MilkyImplConfig, OneBotv11AppConfig, OneBotv11ImplConfig, OneBotv11ServerType, PhiliaRpcConfig,
    PhiliaRpcPath, PhiliaRpcRole, PhiliaRpcType, ServerPath,
};
use crate::manager::ManagedProject;

fn parse_subscriptions(params: &Value) -> Result<Vec<EventSubscription>> {
    let ev = params.get("event").cloned().unwrap_or(Value::Null);
    if ev.is_array() {
        serde_json::from_value(ev)
            .map_err(|e| PhiliaError::msg(format!("invalid event subscriptions: {e}")))
    } else if ev.is_object() {
        let single: EventSubscription = serde_json::from_value(ev)
            .map_err(|e| PhiliaError::msg(format!("invalid event subscription: {e}")))?;
        Ok(vec![single])
    } else {
        Err(PhiliaError::msg("missing 'event' field"))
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
            let list = router.receive(subs, endpoint);
            serde_json::to_value(list).map_err(|e| {
                PhiliaError::msg(format!("failed to serialize event subscriptions: {e}"))
            })
        }
    });

    let r_unsub = Arc::clone(&router);
    handle.set("unreceiveEvent", move |params, endpoint| {
        let router = Arc::clone(&r_unsub);
        async move {
            let subs = parse_subscriptions(&params)?;
            let list = router.unreceive(subs, endpoint.id());
            serde_json::to_value(list).map_err(|e| {
                PhiliaError::msg(format!("failed to serialize event subscriptions: {e}"))
            })
        }
    });

    handle.set_default(move |method, params, _endpoint| {
        let api = Arc::clone(&api);
        async move { dispatch_api_call(&*api, &method, params).await }
    });

    handle
}

/// Live Philia RPC server/client host for exposing a `PhiliaApi` implementation.
pub struct PhiliaRpcHost {
    config: PhiliaRpcConfig,
    handle: HandleMap,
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
            handle,
            socket_server: Mutex::new(None),
            ws_server: Mutex::new(None),
            http_server: Mutex::new(None),
            socket_clients: Mutex::new(Vec::new()),
            ws_clients: Mutex::new(Vec::new()),
        }
    }

    pub async fn local_ws_addr(&self) -> Option<SocketAddr> {
        self.ws_server
            .lock()
            .await
            .as_ref()
            .and_then(WsServer::local_addr)
    }

    pub async fn local_socket_addr(&self) -> Option<SocketAddr> {
        self.socket_server
            .lock()
            .await
            .as_ref()
            .and_then(SocketServer::local_addr)
    }

    pub async fn local_http_addr(&self) -> Option<SocketAddr> {
        self.http_server
            .lock()
            .await
            .as_ref()
            .and_then(HttpRpcServer::local_addr)
    }

    pub async fn start(&self) -> Result<()> {
        self.config.verify()?;
        match (self.config.rpc_type, self.config.role) {
            (PhiliaRpcType::Socket, PhiliaRpcRole::Server) => {
                let path = match &self.config.path {
                    Some(PhiliaRpcPath::Single(s)) => s.clone(),
                    Some(PhiliaRpcPath::Port(p)) => format!("tcp://127.0.0.1:{p}"),
                    _ => return Err(PhiliaError::msg("invalid Socket server path")),
                };
                let srv = SocketServer::from_defaults(self.handle.clone());
                srv.listen(&path).await?;
                *self.socket_server.lock().await = Some(srv);
            }
            (PhiliaRpcType::Socket, PhiliaRpcRole::Client) => {
                let paths = match &self.config.path {
                    Some(PhiliaRpcPath::List(list)) => list.clone(),
                    Some(PhiliaRpcPath::Single(s)) => vec![s.clone()],
                    _ => return Err(PhiliaError::msg("invalid Socket client path")),
                };
                let mut connected: Vec<Arc<SocketClient>> = Vec::new();
                for raw in paths {
                    let target = if raw.starts_with("file://") {
                        philia_util::file_uri_to_path(&raw)
                            .to_string_lossy()
                            .into_owned()
                    } else {
                        raw
                    };
                    let cli = SocketClient::from_defaults(self.handle.clone());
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
                    Some(PhiliaRpcPath::Single(s)) => s.clone(),
                    _ => return Err(PhiliaError::msg("invalid WebSocket server path")),
                };
                let srv = WsServer::from_defaults(self.handle.clone());
                srv.listen(&addr).await?;
                *self.ws_server.lock().await = Some(srv);
            }
            (PhiliaRpcType::WebSocket, PhiliaRpcRole::Client) => {
                let urls = match &self.config.path {
                    Some(PhiliaRpcPath::List(list)) => list.clone(),
                    Some(PhiliaRpcPath::Single(s)) => vec![s.clone()],
                    _ => return Err(PhiliaError::msg("invalid WebSocket client path")),
                };
                let mut connected: Vec<Arc<WsClient>> = Vec::new();
                for url in urls {
                    let cli = WsClient::from_defaults(self.handle.clone());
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
                    Some(PhiliaRpcPath::Single(s)) => s.clone(),
                    _ => return Err(PhiliaError::msg("invalid HTTP server path")),
                };
                let srv = HttpRpcServer::from_defaults(self.handle.clone());
                srv.start(&addr).await?;
                *self.http_server.lock().await = Some(srv);
            }
            (PhiliaRpcType::Http, PhiliaRpcRole::Client) => {}
        }

        if let Some(ref http_cfg) = self.config.http
            && self.http_server.lock().await.is_none()
        {
            let srv = HttpRpcServer::from_defaults(self.handle.clone());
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
        config.verify()?;
        match (config.rpc_type, config.role) {
            (PhiliaRpcType::Socket, PhiliaRpcRole::Client) => {
                let first = match &config.path {
                    Some(PhiliaRpcPath::List(v)) if !v.is_empty() => v[0].clone(),
                    Some(PhiliaRpcPath::Single(s)) => s.clone(),
                    _ => return Err(PhiliaError::msg("missing Socket client target")),
                };
                let target = if first.starts_with("file://") {
                    philia_util::file_uri_to_path(&first)
                        .to_string_lossy()
                        .into_owned()
                } else {
                    first
                };
                let cli = SocketClient::from_defaults(handle);
                cli.connect(&target).await?;
                let api = Arc::new(RpcApiClient::new(Arc::clone(&cli)));
                let ep: Arc<dyn RpcEndpoint> = Arc::clone(&cli) as Arc<dyn RpcEndpoint>;
                Ok(Self {
                    api,
                    endpoint: ep,
                    socket: Some(cli),
                    ws: None,
                })
            }
            (PhiliaRpcType::WebSocket, PhiliaRpcRole::Client) => {
                let first = match &config.path {
                    Some(PhiliaRpcPath::List(v)) if !v.is_empty() => v[0].clone(),
                    Some(PhiliaRpcPath::Single(s)) => s.clone(),
                    _ => return Err(PhiliaError::msg("missing WebSocket client URL")),
                };
                let cli = WsClient::from_defaults(handle);
                cli.connect(&first).await?;
                let api = Arc::new(RpcApiClient::new(Arc::clone(&cli)));
                let ep: Arc<dyn RpcEndpoint> = Arc::clone(&cli) as Arc<dyn RpcEndpoint>;
                Ok(Self {
                    api,
                    endpoint: ep,
                    socket: None,
                    ws: Some(cli),
                })
            }
            (PhiliaRpcType::Http, PhiliaRpcRole::Client) => {
                let first = match &config.path {
                    Some(PhiliaRpcPath::List(v)) if !v.is_empty() => v[0].clone(),
                    Some(PhiliaRpcPath::Single(s)) => s.clone(),
                    _ => return Err(PhiliaError::msg("missing HTTP client URL")),
                };
                let cli = Arc::new(HttpRpcClient::new(first));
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
        let raw = self
            .endpoint
            .request_raw("receiveEvent", json!({ "event": event }))
            .await?;
        serde_json::from_value(raw).map_err(|e| {
            PhiliaError::msg(format!("failed to deserialize receiveEvent response: {e}"))
        })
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

/// Managed OneBot v11 Implementation project bridging OneBot WS <-> Philia RPC.
pub struct LiveOneBotv11ImplProject {
    config: OneBotv11ImplConfig,
    ws_client: Mutex<Option<OneBotImplWsClient>>,
    ws_server: Mutex<Option<OneBotImplServer>>,
    rpc_host: Mutex<Option<Arc<PhiliaRpcHost>>>,
    pump_task: Mutex<Option<JoinHandle<()>>>,
}

impl LiveOneBotv11ImplProject {
    pub fn new(config: OneBotv11ImplConfig) -> Self {
        Self {
            config,
            ws_client: Mutex::new(None),
            ws_server: Mutex::new(None),
            rpc_host: Mutex::new(None),
            pump_task: Mutex::new(None),
        }
    }
}

#[async_trait]
impl ManagedProject for LiveOneBotv11ImplProject {
    fn name(&self) -> &str {
        &self.config.name
    }

    fn verify_config(&self) -> Result<()> {
        self.config.verify()
    }

    async fn start(&self) -> Result<()> {
        self.config.verify()?;
        let router = Arc::new(EventRouter::new());

        match (&self.config.server.server_type, &self.config.server.path) {
            (OneBotv11ServerType::Ws, ServerPath::Url(url)) => {
                let mut client = OneBotImplWsClient::connect(url, None).await?;
                let api = Arc::new(OneBotImplApi::new(client.transport()));
                let mut events_rx = client.take_events();
                let host = Arc::new(PhiliaRpcHost::new(
                    self.config.philia.clone(),
                    Arc::clone(&api) as Arc<dyn PhiliaApi>,
                    Arc::clone(&router),
                ));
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
            (OneBotv11ServerType::WsReverse, ServerPath::Port(port)) => {
                let addr: SocketAddr = format!("127.0.0.1:{port}")
                    .parse()
                    .map_err(|e| PhiliaError::msg(format!("invalid port: {e}")))?;
                let server = OneBotImplServer::bind(addr, None).await?;
                *self.ws_server.lock().await = Some(server);
                Ok(())
            }
            _ => Err(PhiliaError::msg("invalid OneBotv11 Impl server config")),
        }
    }

    async fn stop(&self) -> Result<()> {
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
    rpc_conn: Mutex<Option<PhiliaRpcClientConn>>,
    app_server: Mutex<Option<Arc<Mutex<OneBotAppServer>>>>,
    app_client: Mutex<Option<Arc<Mutex<OneBotAppWsClient>>>>,
}

impl LiveOneBotv11AppProject {
    pub fn new(config: OneBotv11AppConfig) -> Self {
        Self {
            config,
            rpc_conn: Mutex::new(None),
            app_server: Mutex::new(None),
            app_client: Mutex::new(None),
        }
    }
}

#[async_trait]
impl ManagedProject for LiveOneBotv11AppProject {
    fn name(&self) -> &str {
        &self.config.name
    }

    fn verify_config(&self) -> Result<()> {
        self.config.verify()
    }

    async fn start(&self) -> Result<()> {
        self.config.verify()?;
        let server_slot: Arc<Mutex<Option<Arc<Mutex<OneBotAppServer>>>>> =
            Arc::new(Mutex::new(None));
        let client_slot: Arc<Mutex<Option<Arc<Mutex<OneBotAppWsClient>>>>> =
            Arc::new(Mutex::new(None));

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

        let conn = PhiliaRpcClientConn::connect(&self.config.philia, handle).await?;
        let self_info = match conn.api.get_self_info(false).await {
            Ok(info) => info,
            Err(e) => {
                conn.close().await;
                return Err(e);
            }
        };
        let self_id = self_info.id.parse::<i64>().unwrap_or(10000);

        match (&self.config.server.server_type, &self.config.server.path) {
            (OneBotv11ServerType::WsReverse, ServerPath::Port(port)) => {
                let addr: SocketAddr = format!("127.0.0.1:{port}")
                    .parse()
                    .map_err(|e| PhiliaError::msg(format!("invalid port: {e}")))?;
                let srv = OneBotAppServer::bind(addr, Arc::clone(&conn.api), self_id, None).await?;
                let wrapped = Arc::new(Mutex::new(srv));
                *server_slot.lock().await = Some(Arc::clone(&wrapped));
                *self.app_server.lock().await = Some(wrapped);
            }
            (OneBotv11ServerType::Ws, ServerPath::Url(url)) => {
                let cli =
                    OneBotAppWsClient::connect(url, Arc::clone(&conn.api), self_id, None).await?;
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
    milky_client: Mutex<Option<Arc<MilkyHttpWsClient>>>,
    rpc_host: Mutex<Option<Arc<PhiliaRpcHost>>>,
    pump_task: Mutex<Option<JoinHandle<()>>>,
}

impl LiveMilkyImplProject {
    pub fn new(config: MilkyImplConfig) -> Self {
        Self {
            config,
            milky_client: Mutex::new(None),
            rpc_host: Mutex::new(None),
            pump_task: Mutex::new(None),
        }
    }
}

#[async_trait]
impl ManagedProject for LiveMilkyImplProject {
    fn name(&self) -> &str {
        &self.config.name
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

        let host = Arc::new(PhiliaRpcHost::new(
            self.config.philia.clone(),
            Arc::clone(&converter) as Arc<dyn PhiliaApi>,
            Arc::clone(&router),
        ));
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

    pub fn host(&self) -> &Arc<PluginAppHost> {
        &self.host
    }
}

#[async_trait]
impl ManagedProject for LivePluginAppProject {
    fn name(&self) -> &str {
        &self.host.config.name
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
