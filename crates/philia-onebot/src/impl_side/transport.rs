//! Shared OneBot v11 WebSocket transport with action/echo correlation and event channel.

use crate::types::{Ob11ActionRequest, Ob11ActionResponse};
use async_trait::async_trait;
use futures_util::{Sink, SinkExt, Stream, StreamExt};
use philia_connect::RpcEndpoint;
use philia_util::{PhiliaError, Result, new_ulid};
use serde_json::Value;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tracing::warn;

/// Default action RPC timeout.
pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(60);

/// Abstract OneBot v11 action transport.
#[async_trait]
pub trait OneBotTransport: Send + Sync {
    fn id(&self) -> &str;
    fn is_open(&self) -> bool;
    async fn call_action(&self, action: &str, params: Value) -> Result<Value>;
}

type PendingMap = Arc<Mutex<HashMap<String, oneshot::Sender<Result<Value>>>>>;

/// Active WebSocket session speaking OneBot v11 JSON action/echo and events.
pub struct WsSession {
    id: String,
    open: Arc<AtomicBool>,
    timeout: Duration,
    outbound_tx: mpsc::UnboundedSender<String>,
    pending: PendingMap,
    task: Mutex<Option<JoinHandle<()>>>,
}

impl WsSession {
    #[allow(clippy::too_many_arguments)]
    pub fn spawn<S, I, T>(
        id: String,
        mut sink: S,
        mut stream: T,
        timeout: Duration,
        events_tx: mpsc::UnboundedSender<Value>,
        to_text: impl Fn(T::Item) -> Option<String> + Send + 'static,
        make_text: impl Fn(String) -> I + Send + 'static,
        is_close: impl Fn(&T::Item) -> bool + Send + 'static,
    ) -> Self
    where
        S: Sink<I> + Unpin + Send + 'static,
        I: Send + 'static,
        T: Stream + Unpin + Send + 'static,
        T::Item: Send + 'static,
    {
        let open = Arc::new(AtomicBool::new(true));
        let pending: PendingMap = Arc::new(Mutex::new(HashMap::new()));
        let (outbound_tx, mut outbound_rx) = mpsc::unbounded_channel::<String>();

        let open_flag = Arc::clone(&open);
        let pending_map = Arc::clone(&pending);
        let task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    Some(text) = outbound_rx.recv() => {
                        if sink.send(make_text(text)).await.is_err() {
                            break;
                        }
                    }
                    item = stream.next() => {
                        match item {
                            Some(frame) => {
                                if is_close(&frame) {
                                    break;
                                }
                                if let Some(text) = to_text(frame) {
                                    handle_incoming_text(&text, &pending_map, &events_tx);
                                }
                            }
                            None => break,
                        }
                    }
                }
            }
            open_flag.store(false, Ordering::SeqCst);
            fail_all_pending(&pending_map, "WebSocket 已断开");
        });

        Self {
            id,
            open,
            timeout,
            outbound_tx,
            pending,
            task: Mutex::new(Some(task)),
        }
    }

    pub fn close(&self) {
        self.open.store(false, Ordering::SeqCst);
        fail_all_pending(&self.pending, "WebSocket 已关闭");
        if let Some(handle) = self.task.lock().ok().and_then(|mut g| g.take()) {
            handle.abort();
        }
    }
}

impl Drop for WsSession {
    fn drop(&mut self) {
        self.open.store(false, Ordering::SeqCst);
        fail_all_pending(&self.pending, "WebSocket 已关闭");
        if let Some(handle) = self.task.lock().ok().and_then(|mut g| g.take()) {
            handle.abort();
        }
    }
}

fn handle_incoming_text(
    text: &str,
    pending: &PendingMap,
    events_tx: &mpsc::UnboundedSender<Value>,
) {
    let val = match serde_json::from_str::<Value>(text) {
        Ok(v) => v,
        Err(e) => {
            warn!("failed to parse OneBot impl WS JSON: {e}");
            return;
        }
    };
    let Some(obj) = val.as_object() else {
        warn!("ignoring non-object OneBot impl frame: {val}");
        return;
    };

    if obj.contains_key("echo") {
        let echo_key = match obj.get("echo") {
            Some(Value::String(s)) => s.clone(),
            Some(other) => other.to_string(),
            None => return,
        };
        let tx = pending
            .lock()
            .ok()
            .and_then(|mut map| map.remove(&echo_key));
        if let Some(tx) = tx {
            match serde_json::from_value::<Ob11ActionResponse>(val.clone()) {
                Ok(resp) if resp.is_ok() => {
                    let _ = tx.send(Ok(resp.data));
                }
                Ok(resp) => {
                    let msg = resp
                        .message
                        .or(resp.wording)
                        .or_else(|| {
                            obj.get("msg")
                                .and_then(Value::as_str)
                                .map(ToString::to_string)
                        })
                        .unwrap_or_else(|| {
                            format!("OneBot action failed (retcode={})", resp.retcode)
                        });
                    let _ = tx.send(Err(PhiliaError::msg(msg).with_detail(val)));
                }
                Err(_) => {
                    let retcode = obj.get("retcode").and_then(Value::as_i64).unwrap_or(-1);
                    if retcode == 0 || retcode == 1 {
                        let data = obj.get("data").cloned().unwrap_or(Value::Null);
                        let _ = tx.send(Ok(data));
                    } else {
                        let msg = obj
                            .get("msg")
                            .or_else(|| obj.get("message"))
                            .or_else(|| obj.get("wording"))
                            .and_then(Value::as_str)
                            .unwrap_or("OneBot action failed");
                        let _ = tx.send(Err(PhiliaError::msg(msg).with_detail(val)));
                    }
                }
            }
        }
        return;
    }

    if obj.contains_key("post_type") {
        let _ = events_tx.send(val);
        return;
    }

    warn!("ignoring unknown OneBot impl frame: {val}");
}

fn fail_all_pending(pending: &PendingMap, reason: &str) {
    if let Ok(mut map) = pending.lock() {
        for (_, tx) in map.drain() {
            let _ = tx.send(Err(PhiliaError::msg(reason)));
        }
    }
}

#[async_trait]
impl OneBotTransport for WsSession {
    fn id(&self) -> &str {
        &self.id
    }

    fn is_open(&self) -> bool {
        self.open.load(Ordering::SeqCst)
    }

    async fn call_action(&self, action: &str, params: Value) -> Result<Value> {
        if !self.open.load(Ordering::SeqCst) {
            return Err(PhiliaError::msg("WebSocket 已断开"));
        }
        let echo = new_ulid();
        let req = Ob11ActionRequest {
            action: action.to_string(),
            params,
            echo: Some(Value::String(echo.clone())),
        };
        let json = serde_json::to_string(&req)
            .map_err(|e| PhiliaError::msg(format!("failed to serialize action: {e}")))?;

        let (tx, rx) = oneshot::channel();
        {
            let mut map = self
                .pending
                .lock()
                .map_err(|_| PhiliaError::msg("pending map lock poisoned"))?;
            map.insert(echo.clone(), tx);
        }

        if self.outbound_tx.send(json).is_err() {
            if let Ok(mut map) = self.pending.lock() {
                map.remove(&echo);
            }
            return Err(PhiliaError::msg("WebSocket 已断开"));
        }

        match tokio::time::timeout(self.timeout, rx).await {
            Ok(Ok(res)) => res,
            Ok(Err(_)) => Err(PhiliaError::msg("WebSocket 已断开")),
            Err(_) => {
                if let Ok(mut map) = self.pending.lock() {
                    map.remove(&echo);
                }
                Err(PhiliaError::msg(format!(
                    "WebSocket 请求超时 ({}ms): {action}",
                    self.timeout.as_millis()
                )))
            }
        }
    }
}

#[async_trait]
impl RpcEndpoint for WsSession {
    fn id(&self) -> &str {
        &self.id
    }

    fn is_open(&self) -> bool {
        self.open.load(Ordering::SeqCst)
    }

    async fn request_raw(&self, method: &str, params: Value) -> Result<Value> {
        self.call_action(method, params).await
    }
}
