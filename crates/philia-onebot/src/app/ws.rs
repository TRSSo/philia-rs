//! OneBot v11 application-side WebSocket server and client.

use crate::app::protocol::OneBotAppProtocol;
use crate::types::{lifecycle_connect_event, now_unix_secs};
use futures_util::{SinkExt, StreamExt};
use philia_protocol::{PhiliaApi, PhiliaEvent};
use philia_util::{PhiliaError, Result};
use serde_json::Value;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{broadcast, mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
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

async fn handle_app_socket(
    stream: TcpStream,
    protocol: OneBotAppProtocol,
    access_token: Option<String>,
    events_tx: broadcast::Sender<String>,
) {
    let ws_stream =
        match tokio_tungstenite::accept_hdr_async(stream, |req: &Request, resp: Response| {
            if check_bearer_auth(access_token.as_deref(), req) {
                Ok(resp)
            } else {
                Err(unauthorized_response())
            }
        })
        .await
        {
            Ok(ws) => ws,
            Err(_) => return,
        };

    let (mut sender, mut receiver) = ws_stream.split();
    let connect_evt = lifecycle_connect_event(protocol.self_id, now_unix_secs());
    if let Ok(text) = serde_json::to_string(&connect_evt)
        && sender
            .send(tungstenite::Message::Text(text.into()))
            .await
            .is_err()
    {
        return;
    }

    let mut events_rx = events_tx.subscribe();
    let (reply_tx, mut reply_rx) = mpsc::unbounded_channel::<String>();

    let writer = tokio::spawn(async move {
        loop {
            tokio::select! {
                Some(text) = reply_rx.recv() => {
                    if sender.send(tungstenite::Message::Text(text.into())).await.is_err() {
                        break;
                    }
                }
                ev = events_rx.recv() => {
                    match ev {
                        Ok(text) => {
                            if sender.send(tungstenite::Message::Text(text.into())).await.is_err() {
                                break;
                            }
                        }
                        Err(broadcast::error::RecvError::Lagged(_)) => continue,
                        Err(broadcast::error::RecvError::Closed) => break,
                    }
                }
                else => break,
            }
        }
    });

    while let Some(msg) = receiver.next().await {
        match msg {
            Ok(tungstenite::Message::Text(text)) => match serde_json::from_str::<Value>(&text) {
                Ok(val) => {
                    if let Some(resp) = protocol.handle_frame(&val).await
                        && let Ok(json) = serde_json::to_string(&resp)
                    {
                        let _ = reply_tx.send(json);
                    }
                }
                Err(e) => warn!("failed to parse OneBot app WS frame: {e}"),
            },
            Ok(tungstenite::Message::Close(_)) => break,
            Ok(_) => {}
            Err(e) => {
                warn!("OneBot app WS receive error: {e}");
                break;
            }
        }
    }

    drop(reply_tx);
    let _ = writer.await;
}

/// OneBot v11 application-side reverse-WS server backed by a [`PhiliaApi`].
pub struct OneBotAppServer {
    local_addr: SocketAddr,
    protocol: OneBotAppProtocol,
    events_tx: broadcast::Sender<String>,
    shutdown_tx: Option<oneshot::Sender<()>>,
    task: Option<JoinHandle<()>>,
}

impl OneBotAppServer {
    /// Bind and start serving OneBot v11 WebSocket connections on `addr`.
    pub async fn bind(
        addr: SocketAddr,
        api: Arc<dyn PhiliaApi>,
        self_id: i64,
        access_token: Option<String>,
    ) -> Result<Self> {
        let listener = TcpListener::bind(addr)
            .await
            .map_err(|e| PhiliaError::msg(format!("failed to bind {addr}: {e}")))?;
        let local_addr = listener
            .local_addr()
            .map_err(|e| PhiliaError::msg(format!("failed to get local_addr: {e}")))?;
        let (events_tx, _) = broadcast::channel(256);
        let protocol = OneBotAppProtocol::new(api, self_id);

        let (shutdown_tx, mut shutdown_rx) = oneshot::channel::<()>();
        let proto = protocol.clone();
        let ev_tx = events_tx.clone();
        let task = tokio::spawn(async move {
            info!("OneBotAppServer listening on {local_addr}");
            loop {
                tokio::select! {
                    _ = &mut shutdown_rx => break,
                    accepted = listener.accept() => {
                        match accepted {
                            Ok((stream, _peer)) => {
                                tokio::spawn(handle_app_socket(
                                    stream,
                                    proto.clone(),
                                    access_token.clone(),
                                    ev_tx.clone(),
                                ));
                            }
                            Err(e) => {
                                warn!("OneBotAppServer accept error: {e}");
                                break;
                            }
                        }
                    }
                }
            }
        });

        Ok(Self {
            local_addr,
            protocol,
            events_tx,
            shutdown_tx: Some(shutdown_tx),
            task: Some(task),
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Convert and broadcast a [`PhiliaEvent`] to all connected OneBot app clients.
    /// Returns the number of receivers that were queued the event.
    pub fn publish_event(&self, event: &PhiliaEvent) -> Result<usize> {
        let payload = self.protocol.convert_event(event)?;
        let json = serde_json::to_string(&payload)
            .map_err(|e| PhiliaError::msg(format!("failed to serialize event: {e}")))?;
        Ok(self.events_tx.send(json).unwrap_or(0))
    }

    /// Gracefully shut down the server.
    pub async fn shutdown(&mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
    }
}

impl Drop for OneBotAppServer {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
    }
}

/// OneBot v11 application-side forward-WS client connecting to an OneBot app server.
pub struct OneBotAppWsClient {
    protocol: OneBotAppProtocol,
    outbound_tx: mpsc::UnboundedSender<String>,
    task: Option<JoinHandle<()>>,
}

impl OneBotAppWsClient {
    /// Connect to an OneBot v11 app WebSocket server at `url`.
    pub async fn connect(
        url: &str,
        api: Arc<dyn PhiliaApi>,
        self_id: i64,
        access_token: Option<&str>,
    ) -> Result<Self> {
        let mut req = url
            .into_client_request()
            .map_err(|e| PhiliaError::msg(format!("invalid WebSocket URL {url}: {e}")))?;
        if let Some(token) = access_token.filter(|t| !t.is_empty()) {
            let header_val = format!("Bearer {token}")
                .parse()
                .map_err(|e| PhiliaError::msg(format!("invalid auth header: {e}")))?;
            req.headers_mut()
                .insert(http::header::AUTHORIZATION, header_val);
        }

        let (ws_stream, _) = tokio_tungstenite::connect_async(req)
            .await
            .map_err(|e| PhiliaError::msg(format!("failed to connect to {url}: {e}")))?;
        let (mut sink, mut stream) = ws_stream.split();

        let protocol = OneBotAppProtocol::new(api, self_id);
        let connect_evt = lifecycle_connect_event(self_id, now_unix_secs());
        if let Ok(text) = serde_json::to_string(&connect_evt) {
            let _ = sink.send(tungstenite::Message::Text(text.into())).await;
        }

        let (outbound_tx, mut outbound_rx) = mpsc::unbounded_channel::<String>();
        let reply_tx = outbound_tx.clone();
        let proto = protocol.clone();

        let task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    Some(text) = outbound_rx.recv() => {
                        if sink.send(tungstenite::Message::Text(text.into())).await.is_err() {
                            break;
                        }
                    }
                    msg = stream.next() => {
                        match msg {
                            Some(Ok(tungstenite::Message::Text(text))) => {
                                if let Ok(val) = serde_json::from_str::<Value>(&text)
                                    && let Some(resp) = proto.handle_frame(&val).await
                                    && let Ok(json) = serde_json::to_string(&resp)
                                {
                                    let _ = reply_tx.send(json);
                                }
                            }
                            Some(Ok(tungstenite::Message::Close(_))) | None => break,
                            Some(Ok(_)) => {}
                            Some(Err(e)) => {
                                warn!("OneBotAppWsClient error: {e}");
                                break;
                            }
                        }
                    }
                }
            }
        });

        Ok(Self {
            protocol,
            outbound_tx,
            task: Some(task),
        })
    }

    /// Convert and send a [`PhiliaEvent`] to the connected OneBot app server.
    pub fn publish_event(&self, event: &PhiliaEvent) -> Result<()> {
        let payload = self.protocol.convert_event(event)?;
        let json = serde_json::to_string(&payload)
            .map_err(|e| PhiliaError::msg(format!("failed to serialize event: {e}")))?;
        self.outbound_tx
            .send(json)
            .map_err(|_| PhiliaError::msg("OneBotAppWsClient connection closed"))
    }

    /// Close the client background task.
    pub async fn close(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
            let _ = task.await;
        }
    }
}
