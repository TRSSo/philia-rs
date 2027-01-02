use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use philia_util::{PhiliaError, Result};
use serde_json::Value;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::{Notify, mpsc};
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::{HeaderValue, header};
use tokio_tungstenite::{WebSocketStream, connect_async};
use tracing::{debug, warn};

use crate::RpcEndpoint;
use crate::client::RpcSession;
use crate::encoder::Encoder;
use crate::handle::HandleMap;
use crate::protocol::{
  ConnectOptions, LifecycleCallback, MetaInfo, check_meta_version, disconnected_error,
  timeout_error,
};

use crate::socket::framing::MAX_HANDSHAKE_FRAME_BYTES;

pub(crate) async fn perform_ws_handshake<S>(
  ws: &mut WebSocketStream<S>,
  local_meta: &MetaInfo,
  timeout: Duration,
) -> Result<(MetaInfo, Encoder, Vec<Vec<u8>>)>
where
  S: AsyncRead + AsyncWrite + Unpin,
{
  let hs_encoder = Encoder::default_handshake();
  let local_bytes = hs_encoder.encode(local_meta)?;
  ws.send(Message::Binary(local_bytes.into()))
    .await
    .map_err(|e| PhiliaError::new("IoError", format!("Failed to send WS handshake: {e}")))?;

  let mut pending_messages = Vec::new();
  let remote_meta_bytes = tokio::time::timeout(timeout, async {
    while let Some(msg_res) = ws.next().await {
      match msg_res {
        Ok(Message::Binary(bytes)) => {
          if bytes.len() > MAX_HANDSHAKE_FRAME_BYTES {
            return Err(PhiliaError::new(
              "FrameTooLarge",
              format!(
                "WS handshake message {} bytes exceeds limit {MAX_HANDSHAKE_FRAME_BYTES}",
                bytes.len()
              ),
            ));
          }
          return Ok::<Vec<u8>, PhiliaError>(bytes.to_vec());
        }
        Ok(Message::Text(text)) => {
          if text.len() > MAX_HANDSHAKE_FRAME_BYTES {
            return Err(PhiliaError::new(
              "FrameTooLarge",
              format!(
                "WS handshake message {} bytes exceeds limit {MAX_HANDSHAKE_FRAME_BYTES}",
                text.len()
              ),
            ));
          }
          return Ok::<Vec<u8>, PhiliaError>(text.as_bytes().to_vec());
        }
        Ok(Message::Ping(payload)) => {
          let _ = ws.send(Message::Pong(payload)).await;
        }
        Ok(Message::Pong(_)) => {}
        Ok(Message::Close(_)) => {
          return Err(disconnected_error("WebSocket closed during handshake"));
        }
        Ok(Message::Frame(_)) => {}
        Err(err) => {
          return Err(PhiliaError::new(
            "IoError",
            format!("WebSocket handshake error: {err}"),
          ));
        }
      }
    }
    Err(disconnected_error("WebSocket closed during handshake"))
  })
  .await
  .map_err(|_| timeout_error(timeout))??;

  let remote_meta: MetaInfo = hs_encoder.decode(&remote_meta_bytes).map_err(|e| {
    PhiliaError::new(
      "HandshakeError",
      format!("Failed to parse remote WS metadata: {e}"),
    )
  })?;
  check_meta_version(local_meta, &remote_meta)?;
  let encoder = Encoder::negotiate(
    &local_meta.encoders_config(),
    &remote_meta.encoders_config(),
  )?;
  let _ = &mut pending_messages;
  Ok((remote_meta, encoder, pending_messages))
}

pub(crate) fn spawn_ws_io<S>(
  session: Arc<RpcSession>,
  ws: WebSocketStream<S>,
  buffered: Vec<Vec<u8>>,
  mut rx: mpsc::UnboundedReceiver<Vec<u8>>,
  on_close: Option<Box<dyn FnOnce() + Send>>,
) -> JoinHandle<()>
where
  S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
  session.start_heartbeat();
  tokio::spawn(async move {
    for frame_bytes in buffered {
      if let Err(err) = session.on_raw_bytes(&frame_bytes) {
        debug!(%err, "failed to process buffered WS frame");
        session.close();
        if let Some(cb) = on_close {
          cb();
        }
        return;
      }
    }

    let (mut sink, mut stream) = ws.split();
    let writer_session = Arc::clone(&session);
    let write_task = tokio::spawn(async move {
      while let Some(bytes) = rx.recv().await {
        if let Err(err) = sink.send(Message::Binary(bytes.into())).await {
          debug!(%err, "WS write failed");
          writer_session.close();
          break;
        }
      }
      let _ = sink.send(Message::Close(None)).await;
    });

    while let Some(msg_res) = stream.next().await {
      match msg_res {
        Ok(Message::Binary(bytes)) => {
          if let Err(err) = session.on_raw_bytes(&bytes) {
            debug!(%err, "WS decode/dispatch error");
            break;
          }
        }
        Ok(Message::Text(text)) => {
          if let Err(err) = session.on_raw_bytes(text.as_bytes()) {
            debug!(%err, "WS text decode/dispatch error");
            break;
          }
        }
        Ok(Message::Close(_)) => break,
        Ok(Message::Ping(_)) | Ok(Message::Pong(_)) | Ok(Message::Frame(_)) => {}
        Err(err) => {
          debug!(%err, "WS read error");
          break;
        }
      }
    }

    session.close();
    write_task.abort();
    let _ = write_task.await;
    if let Some(cb) = on_close {
      cb();
    }
  })
}

/// WebSocket RPC client with binary framing, MetaInfo handshake, compression default,
/// and optional auto-reconnect.
pub struct WsClient {
  handle: Arc<HandleMap>,
  opts: ConnectOptions,
  url: Mutex<String>,
  session: Mutex<Option<Arc<RpcSession>>>,
  io_task: Mutex<Option<JoinHandle<()>>>,
  reconnect_task: Mutex<Option<JoinHandle<()>>>,
  connecting: AtomicBool,
  stopped: AtomicBool,
  close_notify: Arc<Notify>,
  pending_close_cb: Arc<Mutex<Option<LifecycleCallback>>>,
}

impl WsClient {
  pub fn new(handle: HandleMap, opts: ConnectOptions) -> Arc<Self> {
    if opts.emit_async_ack {
      handle.set_always_ack(true);
    }
    Arc::new(Self {
      handle: Arc::new(handle),
      opts,
      url: Mutex::new(String::new()),
      session: Mutex::new(None),
      io_task: Mutex::new(None),
      reconnect_task: Mutex::new(None),
      connecting: AtomicBool::new(false),
      stopped: AtomicBool::new(false),
      close_notify: Arc::new(Notify::new()),
      pending_close_cb: Arc::new(Mutex::new(None)),
    })
  }

  pub fn from_defaults(handle: HandleMap) -> Arc<Self> {
    // Match TypeScript websocket/client.ts: default compress = true.
    Self::new(handle, ConnectOptions::default().with_compress(true))
  }

  pub fn handle(&self) -> &Arc<HandleMap> {
    &self.handle
  }

  pub fn session(&self) -> Option<Arc<RpcSession>> {
    self.session.lock().ok().and_then(|g| g.clone())
  }

  pub fn remote_meta(&self) -> Option<MetaInfo> {
    self.session().and_then(|s| s.remote_meta())
  }

  pub async fn connect(self: &Arc<Self>, url: &str) -> Result<()> {
    if self.is_open() {
      return Err(PhiliaError::new("ConnectError", "Connection already open"));
    }
    if self
      .connecting
      .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
      .is_err()
    {
      return Err(PhiliaError::new(
        "ConnectError",
        "Connection already establishing",
      ));
    }
    if url.is_empty() {
      self.connecting.store(false, Ordering::SeqCst);
      return Err(PhiliaError::new("ConnectError", "Connection URL is empty"));
    }
    *self.url.lock().expect("url poisoned") = url.to_string();
    self.stopped.store(false, Ordering::SeqCst);

    let res = self.connect_once(url, None).await;
    self.connecting.store(false, Ordering::SeqCst);
    res
  }

  pub fn connect_with_reconnect(
    self: &Arc<Self>,
    url: &str,
    initial_delay: Duration,
  ) -> Result<()> {
    if self.is_open() {
      return Err(PhiliaError::new("ConnectError", "Connection already open"));
    }
    if self
      .connecting
      .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
      .is_err()
    {
      return Err(PhiliaError::new(
        "ConnectError",
        "Connection already establishing",
      ));
    }
    if url.is_empty() {
      self.connecting.store(false, Ordering::SeqCst);
      return Err(PhiliaError::new("ConnectError", "Connection URL is empty"));
    }

    let url_owned = url.to_string();
    *self.url.lock().expect("url poisoned") = url_owned.clone();
    self.stopped.store(false, Ordering::SeqCst);

    let client = Arc::clone(self);
    let notify = Arc::clone(&self.close_notify);
    let step = self.opts.timeout.send;
    let task = tokio::spawn(async move {
      let mut delay = initial_delay;
      loop {
        if client.stopped.load(Ordering::SeqCst) {
          client.connecting.store(false, Ordering::SeqCst);
          return;
        }
        let disconnected = Arc::new(Notify::new());
        let disc_cb = Arc::clone(&disconnected);
        match client
          .connect_once(&url_owned, Some(Box::new(move || disc_cb.notify_waiters())))
          .await
        {
          Ok(()) => {
            client.connecting.store(false, Ordering::SeqCst);
            delay = initial_delay;
            tokio::select! {
                () = disconnected.notified() => {},
                () = notify.notified() => return,
            }
          }
          Err(err) => {
            warn!(%err, "WS connect failed, will retry");
          }
        }
        if client.stopped.load(Ordering::SeqCst) {
          client.connecting.store(false, Ordering::SeqCst);
          return;
        }
        tokio::select! {
            () = tokio::time::sleep(delay) => {
                delay = delay.saturating_add(step);
            }
            () = notify.notified() => {
                client.connecting.store(false, Ordering::SeqCst);
                return;
            }
        }
      }
    });
    *self.reconnect_task.lock().expect("reconnect task poisoned") = Some(task);
    Ok(())
  }

  async fn connect_once(
    self: &Arc<Self>,
    url: &str,
    on_close: Option<Box<dyn FnOnce() + Send>>,
  ) -> Result<()> {
    let mut req = url
      .into_client_request()
      .map_err(|e| PhiliaError::new("ConnectError", format!("Invalid WS URL {url}: {e}")))?;
    if let Some(token) = self.opts.access_token.as_deref().filter(|s| !s.is_empty()) {
      let hv = HeaderValue::from_str(&format!("Bearer {token}"))
        .map_err(|e| PhiliaError::new("ConnectError", format!("Invalid access token: {e}")))?;
      req.headers_mut().insert(header::AUTHORIZATION, hv);
    }
    let (mut ws, _resp) = connect_async(req)
      .await
      .map_err(|e| PhiliaError::new("ConnectError", format!("WS connect {url} failed: {e}")))?;

    let (remote_meta, encoder, buffered) =
      perform_ws_handshake(&mut ws, &self.opts.meta, self.opts.timeout.send).await?;

    let (tx, rx) = mpsc::unbounded_channel();
    let session = RpcSession::new(
      self.opts.meta.clone(),
      Some(remote_meta),
      encoder,
      self.opts.timeout.clone(),
      Arc::clone(&self.handle),
      tx,
    );
    session.set_frame_observer(self.opts.frame_observer.clone());
    *self
      .pending_close_cb
      .lock()
      .expect("pending_close_cb poisoned") = self.opts.on_closed.clone();
    let pending_cb = Arc::clone(&self.pending_close_cb);
    let merged_close: Option<Box<dyn FnOnce() + Send>> = Some(Box::new(move || {
      if let Some(cb) = pending_cb.lock().expect("pending_close_cb poisoned").take() {
        cb();
      }
      if let Some(cb) = on_close {
        cb();
      }
    }));
    let io = spawn_ws_io(Arc::clone(&session), ws, buffered, rx, merged_close);
    *self.session.lock().expect("session poisoned") = Some(session);
    *self.io_task.lock().expect("io task poisoned") = Some(io);
    if let Some(cb) = &self.opts.on_connected {
      cb();
    }
    Ok(())
  }

  pub async fn close(&self) {
    self.stopped.store(true, Ordering::SeqCst);
    self.connecting.store(false, Ordering::SeqCst);
    self.close_notify.notify_waiters();

    let rt = self
      .reconnect_task
      .lock()
      .expect("reconnect task poisoned")
      .take();
    if let Some(rt) = rt {
      rt.abort();
      let _ = rt.await;
    }
    let session = self.session.lock().expect("session poisoned").take();
    if let Some(session) = session {
      session.close();
    }
    let io = self.io_task.lock().expect("io task poisoned").take();
    if let Some(io) = io {
      io.abort();
      let _ = io.await;
    }
    let pending = self
      .pending_close_cb
      .lock()
      .expect("pending_close_cb poisoned")
      .take();
    if let Some(cb) = pending {
      cb();
    }
  }
}

#[async_trait]
impl RpcEndpoint for WsClient {
  fn id(&self) -> &str {
    &self.opts.meta.id
  }

  fn is_open(&self) -> bool {
    self.session().map(|s| s.is_open()).unwrap_or(false)
  }

  fn remote_name(&self) -> Option<String> {
    self.remote_meta().map(|m| m.name).filter(|s| !s.is_empty())
  }

  fn remote_id(&self) -> Option<String> {
    self.remote_meta().map(|m| m.id).filter(|s| !s.is_empty())
  }

  async fn request_raw(&self, method: &str, params: Value) -> Result<Value> {
    let session = self
      .session()
      .ok_or_else(|| disconnected_error("Connection closed"))?;
    session.request(method, params).await
  }
}
