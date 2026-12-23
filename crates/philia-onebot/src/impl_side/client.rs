//! OneBot v11 implementation-side forward WebSocket client.

use crate::impl_side::transport::{DEFAULT_TIMEOUT, OneBotTransport, WsSession};
use futures_util::StreamExt;
use philia_util::{PhiliaError, Result};
use serde_json::Value;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;

/// WebSocket client connecting to an OneBot v11 implementation server
/// (e.g., NapCat, Lagrange, LLOneBot).
pub struct OneBotImplWsClient {
    session: Arc<WsSession>,
    events_rx: Option<mpsc::UnboundedReceiver<Value>>,
}

impl OneBotImplWsClient {
    /// Connect to `url` with optional Bearer access token and default timeout.
    pub async fn connect(url: &str, access_token: Option<&str>) -> Result<Self> {
        Self::connect_with_timeout(url, access_token, DEFAULT_TIMEOUT).await
    }

    /// Connect to `url` with optional Bearer access token and custom RPC timeout.
    pub async fn connect_with_timeout(
        url: &str,
        access_token: Option<&str>,
        timeout: Duration,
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
        let (sink, stream) = ws_stream.split();
        let (events_tx, events_rx) = mpsc::unbounded_channel();

        let session = Arc::new(WsSession::spawn(
            url.to_string(),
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

        Ok(Self {
            session,
            events_rx: Some(events_rx),
        })
    }

    /// Return the underlying [`OneBotTransport`] handle.
    pub fn transport(&self) -> Arc<dyn OneBotTransport> {
        self.session.clone()
    }

    /// Take ownership of the incoming OneBot v11 event receiver.
    pub fn take_events(&mut self) -> Option<mpsc::UnboundedReceiver<Value>> {
        self.events_rx.take()
    }

    /// Send an OneBot v11 action request and wait for its correlated response.
    pub async fn call_action(&self, action: &str, params: Value) -> Result<Value> {
        self.session.call_action(action, params).await
    }

    pub fn is_open(&self) -> bool {
        self.session.is_open()
    }

    pub fn close(&self) {
        self.session.close();
    }
}
