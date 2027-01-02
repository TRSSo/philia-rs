use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use philia_util::{PhiliaError, Result};
use tokio::net::TcpListener;
use tokio::sync::{Notify, mpsc};
use tokio::task::JoinHandle;
use tokio_tungstenite::accept_hdr_async_with_config;
use tokio_tungstenite::tungstenite::handshake::server::{ErrorResponse, Request, Response};
use tokio_tungstenite::tungstenite::http::{StatusCode, header};
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tracing::{debug, info, warn};

use crate::client::RpcSession;
use crate::handle::HandleMap;
use crate::protocol::{ConnectOptions, MetaInfo, constant_time_eq, redact_query_token};
use crate::socket::framing::MAX_FRAME_BYTES;
use crate::websocket::client::{perform_ws_handshake, spawn_ws_io};

pub const DEFAULT_MAX_HANDSHAKING: usize = 64;
const MAX_WS_FRAME_BYTES: usize = 16 * 1024 * 1024;

fn extract_ws_token(req: &Request) -> Option<String> {
  if let Some(auth) = req
    .headers()
    .get(header::AUTHORIZATION)
    .and_then(|v| v.to_str().ok())
  {
    let trimmed = auth.trim();
    let token = trimmed
      .strip_prefix("Bearer ")
      .or_else(|| trimmed.strip_prefix("bearer "))
      .map(str::trim)
      .unwrap_or(trimmed);
    if !token.is_empty() {
      return Some(token.to_string());
    }
  }
  if let Some(query) = req.uri().query() {
    for pair in query.split('&') {
      if let Some(("access_token", val)) = pair.split_once('=')
        && !val.is_empty()
      {
        return Some(val.to_string());
      }
    }
  }
  None
}

fn unauthorized_ws_response() -> ErrorResponse {
  let mut resp = ErrorResponse::new(Some("Unauthorized".to_string()));
  *resp.status_mut() = StatusCode::UNAUTHORIZED;
  resp
}

struct WsServerState {
  next_conn_id: u64,
  handshaking: HashMap<u64, Option<JoinHandle<()>>>,
  clients: HashMap<u64, (Arc<RpcSession>, JoinHandle<()>)>,
}

fn try_reserve_ws_handshake(
  state: &Mutex<WsServerState>,
  limit: Option<usize>,
  max_handshaking: usize,
) -> Option<u64> {
  let mut st = state.lock().expect("ws server state poisoned");
  if st.handshaking.len() >= max_handshaking {
    return None;
  }
  if let Some(max) = limit
    && st.clients.len().saturating_add(st.handshaking.len()) >= max
  {
    return None;
  }
  let id = st.next_conn_id;
  st.next_conn_id += 1;
  st.handshaking.insert(id, None);
  Some(id)
}

/// WebSocket RPC server supporting bidirectional RPC, connection limit, and clean shutdown.
pub struct WsServer {
  handle: Arc<HandleMap>,
  opts: ConnectOptions,
  limit: Option<usize>,
  max_handshaking: usize,
  state: Arc<Mutex<WsServerState>>,
  shutdown: Arc<Notify>,
  accept_task: Mutex<Option<JoinHandle<()>>>,
  local_addr: Mutex<Option<SocketAddr>>,
  active_count: Arc<AtomicU64>,
}

impl WsServer {
  pub fn new(handle: HandleMap, mut opts: ConnectOptions, limit: Option<usize>) -> Self {
    if opts.meta.name == "Client" {
      opts.meta.name = "Server".to_string();
    }
    if opts.emit_async_ack {
      handle.set_always_ack(true);
    }
    Self {
      handle: Arc::new(handle),
      opts,
      limit,
      max_handshaking: DEFAULT_MAX_HANDSHAKING,
      state: Arc::new(Mutex::new(WsServerState {
        next_conn_id: 1,
        handshaking: HashMap::new(),
        clients: HashMap::new(),
      })),
      shutdown: Arc::new(Notify::new()),
      accept_task: Mutex::new(None),
      local_addr: Mutex::new(None),
      active_count: Arc::new(AtomicU64::new(0)),
    }
  }

  pub fn with_max_handshaking(mut self, max_handshaking: usize) -> Self {
    self.max_handshaking = max_handshaking.max(1);
    self
  }

  pub fn max_handshaking(&self) -> usize {
    self.max_handshaking
  }

  pub fn from_defaults(handle: HandleMap) -> Self {
    Self::new(handle, ConnectOptions::default().with_compress(true), None)
  }

  pub fn meta(&self) -> &MetaInfo {
    &self.opts.meta
  }

  pub fn local_addr(&self) -> Option<SocketAddr> {
    *self.local_addr.lock().expect("local_addr poisoned")
  }

  pub fn client_count(&self) -> usize {
    self
      .state
      .lock()
      .expect("ws server state poisoned")
      .clients
      .len()
  }

  pub fn handshaking_count(&self) -> usize {
    self
      .state
      .lock()
      .expect("ws server state poisoned")
      .handshaking
      .len()
  }

  pub fn clients(&self) -> Vec<Arc<RpcSession>> {
    self
      .state
      .lock()
      .expect("ws server state poisoned")
      .clients
      .values()
      .map(|(s, _)| Arc::clone(s))
      .collect()
  }

  pub async fn listen(&self, addr: &str) -> Result<SocketAddr> {
    let listener = TcpListener::bind(addr)
      .await
      .map_err(|e| PhiliaError::new("BindError", format!("WS bind {addr} failed: {e}")))?;
    let bound = listener
      .local_addr()
      .map_err(|e| PhiliaError::new("BindError", format!("WS local_addr failed: {e}")))?;
    *self.local_addr.lock().expect("local_addr poisoned") = Some(bound);
    info!(%bound, "websocket server listening");

    let state = Arc::clone(&self.state);
    let handle = Arc::clone(&self.handle);
    let opts = self.opts.clone();
    let limit = self.limit;
    let max_handshaking = self.max_handshaking;
    let shutdown = Arc::clone(&self.shutdown);
    let active_count = Arc::clone(&self.active_count);

    let task = tokio::spawn(async move {
      loop {
        tokio::select! {
            () = shutdown.notified() => break,
            accept_res = listener.accept() => {
                let (stream, peer) = match accept_res {
                    Ok(v) => v,
                    Err(err) => {
                        warn!(%err, "WS accept error");
                        continue;
                    }
                };
                let _ = stream.set_nodelay(true);
                let Some(conn_id) = try_reserve_ws_handshake(&state, limit, max_handshaking) else {
                    warn!(%peer, ?limit, max_handshaking, "WS handshake/connection limit reached, dropping peer");
                    drop(stream);
                    continue;
                };

                let state_c = Arc::clone(&state);
                let handle_c = Arc::clone(&handle);
                let opts_c = opts.clone();
                let active_c = Arc::clone(&active_count);

                let hs_task = tokio::spawn(async move {
                    let expected_token = opts_c.access_token.clone();
                    let ws_config = WebSocketConfig::default()
                        .max_message_size(Some(MAX_FRAME_BYTES))
                        .max_frame_size(Some(MAX_WS_FRAME_BYTES));
                    #[allow(clippy::result_large_err)]
                    let ws_res = accept_hdr_async_with_config(
                        stream,
                        move |req: &Request, resp: Response| {
                            let safe_uri = redact_query_token(&req.uri().to_string());
                            if let Some(expected) = expected_token.as_deref().filter(|s| !s.is_empty()) {
                                let provided = extract_ws_token(req);
                                if !provided
                                    .as_deref()
                                    .is_some_and(|tok| constant_time_eq(tok, expected))
                                {
                                    debug!(%peer, uri = %safe_uri, "WS upgrade rejected: unauthorized");
                                    return Err(unauthorized_ws_response());
                                }
                            }
                            debug!(%peer, uri = %safe_uri, "WS upgrade accepted");
                            Ok(resp)
                        },
                        Some(ws_config),
                    )
                    .await;
                    let mut ws = match ws_res {
                        Ok(ws) => ws,
                        Err(err) => {
                            debug!(%peer, %err, "WS upgrade failed");
                            let mut st = state_c.lock().expect("ws server state poisoned");
                            st.handshaking.remove(&conn_id);
                            return;
                        }
                    };

                    let (remote_meta, encoder, buffered) = match perform_ws_handshake(
                        &mut ws,
                        &opts_c.meta,
                        opts_c.timeout.send,
                    )
                    .await
                    {
                        Ok(v) => v,
                        Err(err) => {
                            debug!(%peer, %err, "WS handshake failed");
                            let mut st = state_c.lock().expect("ws server state poisoned");
                            st.handshaking.remove(&conn_id);
                            return;
                        }
                    };

                    if let Some(max) = limit
                        && active_c.load(Ordering::SeqCst) as usize >= max
                    {
                        let mut st = state_c.lock().expect("ws server state poisoned");
                        st.handshaking.remove(&conn_id);
                        return;
                    };

                    let (tx, rx) = mpsc::unbounded_channel();
                    let session = RpcSession::new(
                        opts_c.meta.clone(),
                        Some(remote_meta),
                        encoder,
                        opts_c.timeout.clone(),
                        handle_c,
                        tx,
                    );
                    session.set_frame_observer(opts_c.frame_observer.clone());
                    let state_rm = Arc::clone(&state_c);
                    let active_rm = Arc::clone(&active_c);
                    let user_closed = opts_c.on_closed.clone();
                    let io = spawn_ws_io(
                        Arc::clone(&session),
                        ws,
                        buffered,
                        rx,
                        Some(Box::new(move || {
                            let mut st = state_rm.lock().expect("ws server state poisoned");
                            if st.clients.remove(&conn_id).is_some() {
                                active_rm.fetch_sub(1, Ordering::SeqCst);
                            }
                            drop(st);
                            if let Some(cb) = user_closed {
                                cb();
                            }
                        })),
                    );
                    {
                        let mut st = state_c.lock().expect("ws server state poisoned");
                        st.handshaking.remove(&conn_id);
                        st.clients.insert(conn_id, (session, io));
                        active_c.fetch_add(1, Ordering::SeqCst);
                    }
                    if let Some(cb) = &opts_c.on_connected {
                        cb();
                    }
                });
                let mut st = state.lock().expect("ws server state poisoned");
                if let Some(slot) = st.handshaking.get_mut(&conn_id) {
                    *slot = Some(hs_task);
                } else {
                    drop(st);
                    hs_task.abort();
                }
            }
        }
      }
    });
    *self.accept_task.lock().expect("accept task poisoned") = Some(task);
    Ok(bound)
  }

  pub async fn close(&self) {
    self.shutdown.notify_waiters();
    let accept_task = self
      .accept_task
      .lock()
      .expect("accept task poisoned")
      .take();
    if let Some(task) = accept_task {
      task.abort();
      let _ = task.await;
    }
    let (handshaking, clients) = {
      let mut st = self.state.lock().expect("ws server state poisoned");
      let hs: Vec<JoinHandle<()>> = st.handshaking.drain().filter_map(|(_, h)| h).collect();
      let cl: Vec<(Arc<RpcSession>, JoinHandle<()>)> =
        st.clients.drain().map(|(_, pair)| pair).collect();
      (hs, cl)
    };
    for h in handshaking {
      h.abort();
      let _ = h.await;
    }
    for (session, io) in clients {
      session.close();
      io.abort();
      let _ = io.await;
    }
    self.active_count.store(0, Ordering::SeqCst);
    info!("websocket server closed");
  }
}
