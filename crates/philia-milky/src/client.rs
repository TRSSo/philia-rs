use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use futures_util::StreamExt;
use philia_util::{PhiliaError, Result};
use reqwest::Client as HttpClient;
use serde_json::{Value, json};
use tokio::sync::{Mutex, Notify, mpsc};
use tokio::task::JoinHandle;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tracing::{error, info};
use url::Url;

use crate::api::MilkyTransport;
use crate::types::{ApiResponse, MilkyEvent};

/// HTTP + WebSocket client for Milky 1.3 protocol endpoints.
pub struct MilkyHttpWsClient {
    base_url: Url,
    access_token: Option<String>,
    http: HttpClient,
    closed: Arc<AtomicBool>,
    close_notify: Arc<Notify>,
    ws_task: Mutex<Option<JoinHandle<()>>>,
}

impl MilkyHttpWsClient {
    /// Creates a new client. Trailing slashes on `base_url` are normalized automatically.
    pub fn new(base_url: impl AsRef<str>, access_token: Option<String>) -> Result<Self> {
        let mut url = Url::parse(base_url.as_ref())
            .map_err(|e| PhiliaError::msg(format!("invalid milky base url: {e}")))?;
        let trimmed = url.path().trim_end_matches('/').to_string();
        url.set_path(&format!("{trimmed}/"));

        let http = HttpClient::builder()
            .timeout(Duration::from_secs(60))
            .build()
            .map_err(|e| PhiliaError::msg(format!("failed to build http client: {e}")))?;

        Ok(Self {
            base_url: url,
            access_token: access_token.filter(|t| !t.is_empty()),
            http,
            closed: Arc::new(AtomicBool::new(false)),
            close_notify: Arc::new(Notify::new()),
            ws_task: Mutex::new(None),
        })
    }

    /// Builds an HTTP API endpoint URL (`<base>/api/<action>`) without double slashes.
    pub fn build_api_url(&self, action: &str) -> Result<Url> {
        self.base_url
            .join(&format!("api/{action}"))
            .map_err(|e| PhiliaError::msg(format!("failed to build api url for '{action}': {e}")))
    }

    /// Builds the WebSocket event URL (`ws(s)://<base>/event`) without double slashes.
    pub fn build_event_url(&self) -> Result<Url> {
        let mut url = self
            .base_url
            .join("event")
            .map_err(|e| PhiliaError::msg(format!("failed to build event url: {e}")))?;
        match url.scheme() {
            "http" => {
                let _ = url.set_scheme("ws");
            }
            "https" => {
                let _ = url.set_scheme("wss");
            }
            _ => {}
        }
        Ok(url)
    }

    /// Starts the WebSocket event loop, sending parsed `MilkyEvent` items to `tx`.
    /// Reconnects automatically with linear backoff until `close()` is called.
    pub async fn start_events(&self, tx: mpsc::Sender<MilkyEvent>) -> Result<()> {
        let event_url = self.build_event_url()?;
        let token = self.access_token.clone();
        let closed = Arc::clone(&self.closed);
        let close_notify = Arc::clone(&self.close_notify);
        closed.store(false, Ordering::SeqCst);

        let handle = tokio::spawn(async move {
            let mut delay_secs = 1u64;
            loop {
                if closed.load(Ordering::SeqCst) {
                    break;
                }

                let mut req = match event_url.as_str().into_client_request() {
                    Ok(r) => r,
                    Err(e) => {
                        error!("failed to build ws request: {e}");
                        break;
                    }
                };
                if let Some(ref tok) = token
                    && let Ok(val) = format!("Bearer {tok}").parse()
                {
                    req.headers_mut().insert("Authorization", val);
                }

                info!("connecting to milky ws {}", event_url);
                match connect_async(req).await {
                    Ok((mut ws_stream, _)) => {
                        info!("connected to milky ws {}", event_url);
                        delay_secs = 1;
                        loop {
                            tokio::select! {
                                _ = close_notify.notified() => {
                                    let _ = ws_stream.close(None).await;
                                    return;
                                }
                                msg = ws_stream.next() => {
                                    match msg {
                                        Some(Ok(WsMessage::Text(text))) => {
                                            match serde_json::from_str::<MilkyEvent>(&text) {
                                                Ok(ev) => {
                                                    if tx.send(ev).await.is_err() {
                                                        return;
                                                    }
                                                }
                                                Err(e) => {
                                                    error!("failed to parse milky ws event: {e}");
                                                }
                                            }
                                        }
                                        Some(Ok(WsMessage::Binary(bin))) => {
                                            match serde_json::from_slice::<MilkyEvent>(&bin) {
                                                Ok(ev) => {
                                                    if tx.send(ev).await.is_err() {
                                                        return;
                                                    }
                                                }
                                                Err(e) => {
                                                    error!("failed to parse milky ws binary event: {e}");
                                                }
                                            }
                                        }
                                        Some(Ok(WsMessage::Close(_))) | None => {
                                            break;
                                        }
                                        Some(Ok(_)) => {}
                                        Some(Err(e)) => {
                                            error!("milky ws error: {e}");
                                            break;
                                        }
                                    }
                                }
                            }
                        }
                    }
                    Err(e) => {
                        error!("milky ws connect failed: {e}");
                    }
                }

                if closed.load(Ordering::SeqCst) {
                    break;
                }

                tokio::select! {
                    _ = close_notify.notified() => break,
                    _ = tokio::time::sleep(Duration::from_secs(delay_secs)) => {}
                }
                delay_secs = (delay_secs + 1).min(30);
            }
        });

        let mut guard = self.ws_task.lock().await;
        if let Some(prev) = guard.replace(handle) {
            prev.abort();
        }
        Ok(())
    }

    /// Stops the WebSocket loop and cancels any pending reconnect timer immediately.
    pub async fn close(&self) {
        self.closed.store(true, Ordering::SeqCst);
        self.close_notify.notify_waiters();
        if let Some(handle) = self.ws_task.lock().await.take() {
            let _ = tokio::time::timeout(Duration::from_secs(2), handle).await;
        }
    }
}

#[async_trait]
impl MilkyTransport for MilkyHttpWsClient {
    async fn request(&self, action: &str, params: Value) -> Result<Value> {
        let url = self.build_api_url(action)?;
        let mut req = self
            .http
            .post(url)
            .header("Content-Type", "application/json")
            .json(&params);
        if let Some(ref token) = self.access_token {
            req = req.header("Authorization", format!("Bearer {token}"));
        }

        let resp = req
            .send()
            .await
            .map_err(|e| PhiliaError::msg(format!("HTTP request '{action}' failed: {e}")))?;

        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(PhiliaError::msg(format!(
                "HTTP {} {}",
                status.as_u16(),
                status.canonical_reason().unwrap_or("")
            ))
            .with_detail(json!({
                "action": action,
                "status": status.as_u16(),
                "body": body,
            })));
        }

        let envelope: ApiResponse = resp
            .json()
            .await
            .map_err(|e| PhiliaError::msg(format!("invalid JSON response for '{action}': {e}")))?;

        if envelope.retcode != 0 {
            let msg = envelope
                .message
                .clone()
                .unwrap_or_else(|| format!("retcode {}", envelope.retcode));
            return Err(PhiliaError::msg(msg).with_detail(json!({
                "action": action,
                "retcode": envelope.retcode,
                "status": envelope.status,
            })));
        }

        Ok(envelope.data.unwrap_or(Value::Null))
    }
}
