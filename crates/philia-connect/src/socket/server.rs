use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

use philia_util::{PhiliaError, Result};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpListener;
use tokio::sync::{Notify, mpsc};
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};

use crate::client::RpcSession;
use crate::handle::HandleMap;
use crate::protocol::{ConnectOptions, MetaInfo};
use crate::socket::address::parse_tcp_address;
use crate::socket::client::{perform_socket_handshake, spawn_socket_io};
use crate::socket::framing::{FrameDecoder, MAX_HANDSHAKE_FRAME_BYTES};

pub const DEFAULT_MAX_HANDSHAKING: usize = 64;

struct ServerState {
  next_conn_id: u64,
  handshaking: HashMap<u64, Option<JoinHandle<()>>>,
  clients: HashMap<u64, (Arc<RpcSession>, JoinHandle<()>)>,
}

fn try_reserve_handshake(
  state: &Mutex<ServerState>,
  limit: Option<usize>,
  max_handshaking: usize,
) -> Option<u64> {
  let mut st = state.lock().expect("server state poisoned");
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

#[allow(clippy::too_many_arguments)]
fn accept_stream_session<R, W>(
  reader: R,
  writer: W,
  state: &Arc<Mutex<ServerState>>,
  handle: &Arc<HandleMap>,
  opts: &ConnectOptions,
  limit: Option<usize>,
  max_handshaking: usize,
  active_count: &Arc<AtomicU64>,
) -> bool
where
  R: AsyncRead + Unpin + Send + 'static,
  W: AsyncWrite + Unpin + Send + 'static,
{
  let Some(conn_id) = try_reserve_handshake(state, limit, max_handshaking) else {
    return false;
  };

  let state_c = Arc::clone(state);
  let handle_c = Arc::clone(handle);
  let opts_c = opts.clone();
  let active_c = Arc::clone(active_count);
  let hs_task = tokio::spawn(async move {
    let mut reader = reader;
    let mut writer = writer;
    let mut decoder = FrameDecoder::with_max_frame_bytes(MAX_HANDSHAKE_FRAME_BYTES);
    let hs = perform_socket_handshake(
      &mut reader,
      &mut writer,
      &mut decoder,
      &opts_c.meta,
      opts_c.timeout.send,
    )
    .await;
    let (remote_meta, encoder) = match hs {
      Ok(v) => v,
      Err(err) => {
        debug!(%err, "socket handshake failed");
        let mut st = state_c.lock().expect("server state poisoned");
        st.handshaking.remove(&conn_id);
        return;
      }
    };

    if let Some(expected) = opts_c.access_token.as_deref().filter(|s| !s.is_empty()) {
      let provided = remote_meta.auth.as_deref().unwrap_or("");
      let expected_hmac = crate::protocol::hmac_sha256_hex(
        expected,
        &format!("{}:{}", opts_c.meta.id, remote_meta.id),
      );
      let ok = crate::protocol::constant_time_eq(provided, expected)
        || crate::protocol::constant_time_eq(provided, &expected_hmac);
      if !ok {
        debug!(remote_id = %remote_meta.id, "socket handshake rejected: unauthorized");
        let mut st = state_c.lock().expect("server state poisoned");
        st.handshaking.remove(&conn_id);
        return;
      }
    }

    if let Some(max) = limit
      && active_c.load(Ordering::SeqCst) as usize >= max
    {
      let mut st = state_c.lock().expect("server state poisoned");
      st.handshaking.remove(&conn_id);
      return;
    }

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
    let io = spawn_socket_io(
      Arc::clone(&session),
      reader,
      writer,
      decoder,
      rx,
      Some(Box::new(move || {
        let mut st = state_rm.lock().expect("server state poisoned");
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
      let mut st = state_c.lock().expect("server state poisoned");
      st.handshaking.remove(&conn_id);
      st.clients.insert(conn_id, (session, io));
      active_c.fetch_add(1, Ordering::SeqCst);
    }
    if let Some(cb) = &opts_c.on_connected {
      cb();
    }
  });

  let mut st = state.lock().expect("server state poisoned");
  if let Some(slot) = st.handshaking.get_mut(&conn_id) {
    *slot = Some(hs_task);
  } else {
    drop(st);
    hs_task.abort();
  }
  true
}

/// Socket RPC server supporting TCP IPv4/IPv6, Unix Domain Sockets (abstract on Linux),
/// and Windows Named Pipes.
pub struct SocketServer {
  handle: Arc<HandleMap>,
  opts: ConnectOptions,
  limit: Option<usize>,
  max_handshaking: usize,
  state: Arc<Mutex<ServerState>>,
  shutdown: Arc<Notify>,
  accept_task: Mutex<Option<JoinHandle<()>>>,
  local_addr: Mutex<Option<SocketAddr>>,
  #[cfg(unix)]
  bound_unix_socket: Arc<Mutex<Option<crate::socket::address::BoundUnixSocket>>>,
  active_count: Arc<AtomicU64>,
}

impl SocketServer {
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
      state: Arc::new(Mutex::new(ServerState {
        next_conn_id: 1,
        handshaking: HashMap::new(),
        clients: HashMap::new(),
      })),
      shutdown: Arc::new(Notify::new()),
      accept_task: Mutex::new(None),
      local_addr: Mutex::new(None),
      #[cfg(unix)]
      bound_unix_socket: Arc::new(Mutex::new(None)),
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
    Self::new(handle, ConnectOptions::default(), None)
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
      .expect("server state poisoned")
      .clients
      .len()
  }

  pub fn handshaking_count(&self) -> usize {
    self
      .state
      .lock()
      .expect("server state poisoned")
      .handshaking
      .len()
  }

  /// Return a snapshot of active connected client sessions for server->client RPC.
  pub fn clients(&self) -> Vec<Arc<RpcSession>> {
    self
      .state
      .lock()
      .expect("server state poisoned")
      .clients
      .values()
      .map(|(s, _)| Arc::clone(s))
      .collect()
  }

  pub async fn listen(&self, path: &str) -> Result<()> {
    if path.starts_with("tcp://") {
      let (host, port) = parse_tcp_address(path)?;
      let bind_host = if host.is_empty() { "0.0.0.0" } else { &host };
      let addr = if bind_host.contains(':') && !bind_host.starts_with('[') {
        format!("[{bind_host}]:{port}")
      } else {
        format!("{bind_host}:{port}")
      };
      let listener = TcpListener::bind(&addr)
        .await
        .map_err(|e| PhiliaError::new("BindError", format!("TCP bind {addr} failed: {e}")))?;
      let bound = listener.local_addr().ok();
      *self.local_addr.lock().expect("local_addr poisoned") = bound;
      info!(?bound, "socket server listening");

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
                          warn!(%err, "socket accept error");
                          continue;
                      }
                  };
                  let _ = stream.set_nodelay(true);
                  let (reader, writer) = stream.into_split();
                  if !accept_stream_session(
                      reader,
                      writer,
                      &state,
                      &handle,
                      &opts,
                      limit,
                      max_handshaking,
                      &active_count,
                  ) {
                      warn!(%peer, ?limit, max_handshaking, "socket handshake/connection limit reached, dropping peer");
                  }
              }
          }
        }
      });
      *self.accept_task.lock().expect("accept task poisoned") = Some(task);
      Ok(())
    } else {
      #[cfg(target_os = "linux")]
      {
        let explicit_fs = crate::socket::address::has_unix_uri_scheme(path);
        let socket_path = crate::socket::address::resolve_unix_socket_path(path);
        let bind_path = if explicit_fs {
          if let Some(parent) = socket_path.parent() {
            let _ = std::fs::create_dir_all(parent);
          }
          crate::socket::address::unix_socket_bind_path(&socket_path)
        } else {
          socket_path.clone()
        };
        let listener = if explicit_fs {
          if let Some(parent) = bind_path.parent() {
            let _ = std::fs::create_dir_all(parent);
          }
          crate::socket::address::prepare_unix_socket_bind(&bind_path).await?;
          let l = tokio::net::UnixListener::bind(&bind_path).map_err(|e| {
            PhiliaError::new(
              "BindError",
              format!("Unix bind {} failed: {e}", bind_path.display()),
            )
          })?;
          *self
            .bound_unix_socket
            .lock()
            .expect("bound_unix_socket poisoned") =
            crate::socket::address::capture_bound_unix_socket(&bind_path);
          info!(path = %bind_path.display(), "unix filesystem socket server listening");
          l
        } else {
          let abstract_addr = crate::socket::address::make_linux_abstract_addr(&socket_path)?;
          let std_listener =
            std::os::unix::net::UnixListener::bind_addr(&abstract_addr).map_err(|e| {
              PhiliaError::new(
                "BindError",
                format!(
                  "Linux abstract Unix bind \\0{} failed: {e}",
                  socket_path.display()
                ),
              )
            })?;
          std_listener.set_nonblocking(true).map_err(|e| {
            PhiliaError::new(
              "BindError",
              format!("Unix set_nonblocking {} failed: {e}", socket_path.display()),
            )
          })?;
          let l = tokio::net::UnixListener::from_std(std_listener).map_err(|e| {
            PhiliaError::new(
              "BindError",
              format!("Unix from_std {} failed: {e}", socket_path.display()),
            )
          })?;
          info!(path = %socket_path.display(), "linux abstract unix socket server listening");
          l
        };

        let state = Arc::clone(&self.state);
        let handle = Arc::clone(&self.handle);
        let opts = self.opts.clone();
        let limit = self.limit;
        let max_handshaking = self.max_handshaking;
        let shutdown = Arc::clone(&self.shutdown);
        let active_count = Arc::clone(&self.active_count);
        let bound_slot = Arc::clone(&self.bound_unix_socket);

        let task = tokio::spawn(async move {
          loop {
            tokio::select! {
                () = shutdown.notified() => break,
                accept_res = listener.accept() => {
                    let (stream, _peer) = match accept_res {
                        Ok(v) => v,
                        Err(err) => {
                            warn!(%err, "unix socket accept error");
                            continue;
                        }
                    };
                    let (reader, writer) = stream.into_split();
                    let _ = accept_stream_session(
                        reader,
                        writer,
                        &state,
                        &handle,
                        &opts,
                        limit,
                        max_handshaking,
                        &active_count,
                    );
                }
            }
          }
          if explicit_fs {
            crate::socket::address::cleanup_bound_unix_socket(&bound_slot);
          }
        });
        *self.accept_task.lock().expect("accept task poisoned") = Some(task);
        Ok(())
      }
      #[cfg(all(unix, not(target_os = "linux")))]
      {
        let socket_path = crate::socket::address::resolve_unix_socket_path(path);
        if let Some(parent) = socket_path.parent() {
          let _ = std::fs::create_dir_all(parent);
        }
        let bind_path = crate::socket::address::unix_socket_bind_path(&socket_path);
        if let Some(parent) = bind_path.parent() {
          let _ = std::fs::create_dir_all(parent);
        }
        crate::socket::address::prepare_unix_socket_bind(&bind_path).await?;
        let listener = tokio::net::UnixListener::bind(&bind_path).map_err(|e| {
          PhiliaError::new(
            "BindError",
            format!("Unix bind {} failed: {e}", bind_path.display()),
          )
        })?;
        *self
          .bound_unix_socket
          .lock()
          .expect("bound_unix_socket poisoned") =
          crate::socket::address::capture_bound_unix_socket(&bind_path);
        info!(path = %bind_path.display(), "unix socket server listening");

        let state = Arc::clone(&self.state);
        let handle = Arc::clone(&self.handle);
        let opts = self.opts.clone();
        let limit = self.limit;
        let max_handshaking = self.max_handshaking;
        let shutdown = Arc::clone(&self.shutdown);
        let active_count = Arc::clone(&self.active_count);
        let bound_slot = Arc::clone(&self.bound_unix_socket);

        let task = tokio::spawn(async move {
          loop {
            tokio::select! {
                () = shutdown.notified() => break,
                accept_res = listener.accept() => {
                    let (stream, _peer) = match accept_res {
                        Ok(v) => v,
                        Err(err) => {
                            warn!(%err, "unix socket accept error");
                            continue;
                        }
                    };
                    let (reader, writer) = stream.into_split();
                    let _ = accept_stream_session(
                        reader,
                        writer,
                        &state,
                        &handle,
                        &opts,
                        limit,
                        max_handshaking,
                        &active_count,
                    );
                }
            }
          }
          crate::socket::address::cleanup_bound_unix_socket(&bound_slot);
        });
        *self.accept_task.lock().expect("accept task poisoned") = Some(task);
        Ok(())
      }
      #[cfg(windows)]
      {
        use tokio::net::windows::named_pipe::ServerOptions;
        let pipe_path = crate::socket::address::resolve_windows_pipe_path(path);
        let mut server = ServerOptions::new()
          .first_pipe_instance(true)
          .create(&pipe_path)
          .map_err(|e| {
            PhiliaError::new(
              "BindError",
              format!("Named pipe bind {pipe_path} failed: {e}"),
            )
          })?;
        info!(path = %pipe_path, "windows named pipe server listening");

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
                connect_res = server.connect() => {
                    if let Err(err) = connect_res {
                        warn!(%err, "named pipe accept error");
                        continue;
                    }
                    let next = match ServerOptions::new().create(&pipe_path) {
                        Ok(n) => n,
                        Err(err) => {
                            warn!(%err, "failed to create next named pipe instance");
                            break;
                        }
                    };
                    let connected = std::mem::replace(&mut server, next);
                    let (reader, writer) = tokio::io::split(connected);
                    let _ = accept_stream_session(
                        reader,
                        writer,
                        &state,
                        &handle,
                        &opts,
                        limit,
                        max_handshaking,
                        &active_count,
                    );
                }
            }
          }
        });
        *self.accept_task.lock().expect("accept task poisoned") = Some(task);
        Ok(())
      }
      #[cfg(not(any(unix, windows)))]
      {
        Err(PhiliaError::new(
          "BindError",
          "Local IPC sockets are not supported on this platform",
        ))
      }
    }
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
    #[cfg(unix)]
    crate::socket::address::cleanup_bound_unix_socket(&self.bound_unix_socket);
    let (handshaking, clients) = {
      let mut st = self.state.lock().expect("server state poisoned");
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
    info!("socket server closed");
  }
}
