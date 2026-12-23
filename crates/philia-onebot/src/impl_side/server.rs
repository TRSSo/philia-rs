//! OneBot v11 implementation-side reverse WebSocket server.

use crate::impl_side::transport::{DEFAULT_TIMEOUT, OneBotTransport, WsSession};
use futures_util::StreamExt;
use philia_util::{PhiliaError, Result, new_ulid};
use serde_json::Value;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite;
use tokio_tungstenite::tungstenite::handshake::server::{ErrorResponse, Request, Response};
use tracing::{info, warn};

fn check_bearer_auth(expected: Option<&str>, req: &Request) -> bool {
    let Some(token) = expected.filter(|t| !t.is_empty()) else {
        return true;
    };
    if let Some(auth) = req
        .headers()
        .get(http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        && let Some(bearer) = auth.strip_prefix("Bearer ")
        && bearer == token
    {
        return true;
    }
    if let Some(query) = req.uri().query() {
        for pair in query.split('&') {
            if let Some(val) = pair.strip_prefix("access_token=")
                && val == token
            {
                return true;
            }
        }
    }
    false
}

fn unauthorized_response() -> ErrorResponse {
    http::Response::builder()
        .status(http::StatusCode::UNAUTHORIZED)
        .body(Some("unauthorized".to_string()))
        .expect("valid error response")
}

async fn handle_impl_socket(
    stream: TcpStream,
    access_token: Option<String>,
    timeout: Duration,
    sessions: Arc<Mutex<HashMap<String, Arc<WsSession>>>>,
    connected_tx: mpsc::UnboundedSender<(String, Arc<WsSession>)>,
    events_tx: mpsc::UnboundedSender<Value>,
) {
    let mut self_id = String::new();
    let ws_stream =
        match tokio_tungstenite::accept_hdr_async(stream, |req: &Request, resp: Response| {
            if !check_bearer_auth(access_token.as_deref(), req) {
                return Err(unauthorized_response());
            }
            if let Some(id) = req
                .headers()
                .get("x-self-id")
                .and_then(|v| v.to_str().ok())
                .filter(|s| !s.is_empty())
            {
                self_id = id.to_string();
            }
            Ok(resp)
        })
        .await
        {
            Ok(ws) => ws,
            Err(_) => return,
        };

    if self_id.is_empty() {
        self_id = new_ulid();
    }

    let (sink, stream) = ws_stream.split();
    let session = Arc::new(WsSession::spawn(
        self_id.clone(),
        sink,
        stream,
        timeout,
        events_tx,
        |item| match item {
            Ok(tungstenite::Message::Text(t)) => Some(t.to_string()),
            _ => None,
        },
        |text| tungstenite::Message::Text(text.into()),
        |item| matches!(item, Ok(tungstenite::Message::Close(_)) | Err(_)),
    ));

    if let Ok(mut map) = sessions.lock() {
        map.insert(self_id.clone(), session.clone());
    }
    let _ = connected_tx.send((self_id, session));
}

/// Reverse WebSocket server accepting connections from OneBot v11 implementations.
pub struct OneBotImplServer {
    local_addr: SocketAddr,
    sessions: Arc<Mutex<HashMap<String, Arc<WsSession>>>>,
    connected_rx: Option<mpsc::UnboundedReceiver<(String, Arc<WsSession>)>>,
    events_rx: Option<mpsc::UnboundedReceiver<Value>>,
    shutdown_tx: Option<oneshot::Sender<()>>,
    task: Option<JoinHandle<()>>,
}

impl OneBotImplServer {
    pub async fn bind(addr: SocketAddr, access_token: Option<String>) -> Result<Self> {
        Self::bind_with_timeout(addr, access_token, DEFAULT_TIMEOUT).await
    }

    pub async fn bind_with_timeout(
        addr: SocketAddr,
        access_token: Option<String>,
        timeout: Duration,
    ) -> Result<Self> {
        let listener = TcpListener::bind(addr)
            .await
            .map_err(|e| PhiliaError::msg(format!("failed to bind {addr}: {e}")))?;
        let local_addr = listener
            .local_addr()
            .map_err(|e| PhiliaError::msg(format!("failed to get local_addr: {e}")))?;

        let sessions: Arc<Mutex<HashMap<String, Arc<WsSession>>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let (connected_tx, connected_rx) = mpsc::unbounded_channel();
        let (events_tx, events_rx) = mpsc::unbounded_channel();

        let (shutdown_tx, mut shutdown_rx) = oneshot::channel::<()>();
        let sess_map = sessions.clone();
        let task = tokio::spawn(async move {
            info!("OneBotImplServer listening on {local_addr}");
            loop {
                tokio::select! {
                    _ = &mut shutdown_rx => break,
                    accepted = listener.accept() => {
                        match accepted {
                            Ok((stream, _peer)) => {
                                tokio::spawn(handle_impl_socket(
                                    stream,
                                    access_token.clone(),
                                    timeout,
                                    sess_map.clone(),
                                    connected_tx.clone(),
                                    events_tx.clone(),
                                ));
                            }
                            Err(e) => {
                                warn!("OneBotImplServer accept error: {e}");
                                break;
                            }
                        }
                    }
                }
            }
        });

        Ok(Self {
            local_addr,
            sessions,
            connected_rx: Some(connected_rx),
            events_rx: Some(events_rx),
            shutdown_tx: Some(shutdown_tx),
            task: Some(task),
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    pub fn take_connections(
        &mut self,
    ) -> Option<mpsc::UnboundedReceiver<(String, Arc<WsSession>)>> {
        self.connected_rx.take()
    }

    pub fn take_events(&mut self) -> Option<mpsc::UnboundedReceiver<Value>> {
        self.events_rx.take()
    }

    pub fn get_transport(&self, self_id: &str) -> Option<Arc<dyn OneBotTransport>> {
        self.sessions
            .lock()
            .ok()
            .and_then(|map| map.get(self_id).cloned())
            .map(|s| s as Arc<dyn OneBotTransport>)
    }

    pub async fn shutdown(&mut self) {
        if let Ok(mut map) = self.sessions.lock() {
            for (_, session) in map.drain() {
                session.close();
            }
        }
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
    }
}

impl Drop for OneBotImplServer {
    fn drop(&mut self) {
        if let Ok(mut map) = self.sessions.lock() {
            for (_, session) in map.drain() {
                session.close();
            }
        }
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
    }
}
