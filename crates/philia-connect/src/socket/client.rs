use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use philia_util::{PhiliaError, Result};
use serde_json::Value;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite};
use tokio::net::TcpStream;
use tokio::sync::{Notify, mpsc};
use tokio::task::JoinHandle;
use tracing::{debug, warn};

use crate::RpcEndpoint;
use crate::client::RpcSession;
use crate::encoder::Encoder;
use crate::handle::HandleMap;
use crate::protocol::{
  ConnectOptions, LifecycleCallback, MetaInfo, check_meta_version, disconnected_error,
  timeout_error,
};
use crate::socket::address::parse_tcp_address;
use crate::socket::framing::{
  FrameDecoder, MAX_FRAME_BYTES, MAX_HANDSHAKE_FRAME_BYTES, write_framed,
};

pub(crate) async fn perform_socket_handshake<R, W>(
  reader: &mut R,
  writer: &mut W,
  decoder: &mut FrameDecoder,
  local_meta: &MetaInfo,
  timeout: Duration,
) -> Result<(MetaInfo, Encoder)>
where
  R: AsyncRead + Unpin,
  W: AsyncWrite + Unpin,
{
  decoder.set_max_frame_bytes(MAX_HANDSHAKE_FRAME_BYTES);
  let hs_encoder = Encoder::default_handshake();
  let local_bytes = hs_encoder.encode(local_meta)?;
  write_framed(writer, &local_bytes)
    .await
    .map_err(|e| PhiliaError::new("IoError", format!("Failed to send handshake metadata: {e}")))?;

  let remote_frame = tokio::time::timeout(timeout, async {
    let mut tmp = [0u8; 4096];
    loop {
      if let Some(frame) = decoder.try_next_frame()? {
        return Ok::<Vec<u8>, PhiliaError>(frame);
      }
      let n = reader.read(&mut tmp).await.map_err(|e| {
        PhiliaError::new("IoError", format!("Failed to read handshake metadata: {e}"))
      })?;
      if n == 0 {
        return Err(disconnected_error(
          "Connection closed during metadata handshake",
        ));
      }
      decoder.try_push(&tmp[..n])?;
    }
  })
  .await
  .map_err(|_| timeout_error(timeout))??;

  let remote_meta: MetaInfo = hs_encoder.decode(&remote_frame).map_err(|e| {
    PhiliaError::new(
      "HandshakeError",
      format!("Failed to parse remote metadata: {e}"),
    )
  })?;
  check_meta_version(local_meta, &remote_meta)?;
  let encoder = Encoder::negotiate(
    &local_meta.encoders_config(),
    &remote_meta.encoders_config(),
  )?;
  decoder.set_max_frame_bytes(MAX_FRAME_BYTES);
  Ok((remote_meta, encoder))
}

pub(crate) fn spawn_socket_io<R, W>(
  session: Arc<RpcSession>,
  mut reader: R,
  mut writer: W,
  mut decoder: FrameDecoder,
  mut rx: mpsc::UnboundedReceiver<Vec<u8>>,
  on_close: Option<Box<dyn FnOnce() + Send>>,
) -> JoinHandle<()>
where
  R: AsyncRead + Unpin + Send + 'static,
  W: AsyncWrite + Unpin + Send + 'static,
{
  session.start_heartbeat();
  tokio::spawn(async move {
    // Drain any trailing RPC frames that arrived in the same read as handshake metadata.
    loop {
      match decoder.try_next_frame() {
        Ok(Some(frame_bytes)) => {
          if let Err(err) = session.on_raw_bytes(&frame_bytes) {
            debug!(%err, "failed to process buffered post-handshake frame");
            session.close();
            if let Some(cb) = on_close {
              cb();
            }
            return;
          }
        }
        Ok(None) => break,
        Err(err) => {
          debug!(%err, "buffered post-handshake frame violated byte budget");
          session.close();
          if let Some(cb) = on_close {
            cb();
          }
          return;
        }
      }
    }

    let writer_session = Arc::clone(&session);
    let write_task = tokio::spawn(async move {
      while let Some(bytes) = rx.recv().await {
        if let Err(err) = write_framed(&mut writer, &bytes).await {
          debug!(%err, "socket write failed");
          writer_session.close();
          break;
        }
      }
    });

    let mut tmp = [0u8; 8192];
    loop {
      match reader.read(&mut tmp).await {
        Ok(0) => {
          debug!("socket peer closed connection");
          break;
        }
        Ok(n) => {
          if let Err(err) = decoder.try_push(&tmp[..n]) {
            debug!(%err, "socket frame buffer exceeded limit");
            break;
          }
          let mut failed = false;
          loop {
            match decoder.try_next_frame() {
              Ok(Some(frame_bytes)) => {
                if let Err(err) = session.on_raw_bytes(&frame_bytes) {
                  debug!(%err, "socket decode/dispatch error");
                  failed = true;
                  break;
                }
              }
              Ok(None) => {
                if let Err(err) = decoder.check_buffered_budget() {
                  debug!(%err, "trailing socket buffer exceeded limit");
                  failed = true;
                }
                break;
              }
              Err(err) => {
                debug!(%err, "socket frame exceeded limit");
                failed = true;
                break;
              }
            }
          }
          if failed {
            break;
          }
        }
        Err(err) => {
          debug!(%err, "socket read error");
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

enum RawSocket {
  Tcp(TcpStream),
  #[cfg(unix)]
  Unix(tokio::net::UnixStream),
  #[cfg(windows)]
  NamedPipe(tokio::net::windows::named_pipe::NamedPipeClient),
}

async fn connect_raw(path: &str) -> Result<RawSocket> {
  if path.starts_with("tcp://") {
    let (host, port) = parse_tcp_address(path)?;
    let connect_host = if host.is_empty() { "127.0.0.1" } else { &host };
    let addr = if connect_host.contains(':') && !connect_host.starts_with('[') {
      format!("[{connect_host}]:{port}")
    } else {
      format!("{connect_host}:{port}")
    };
    let stream = TcpStream::connect(&addr)
      .await
      .map_err(|e| PhiliaError::new("ConnectError", format!("TCP connect {addr} failed: {e}")))?;
    let _ = stream.set_nodelay(true);
    Ok(RawSocket::Tcp(stream))
  } else {
    #[cfg(target_os = "linux")]
    {
      let socket_path = crate::socket::address::resolve_unix_socket_path(path);
      let fs_bind_path = crate::socket::address::unix_socket_bind_path(&socket_path);
      if crate::socket::address::has_unix_uri_scheme(path) {
        let stream = tokio::net::UnixStream::connect(&fs_bind_path)
          .await
          .map_err(|e| {
            PhiliaError::new(
              "ConnectError",
              format!("Unix connect {} failed: {e}", fs_bind_path.display()),
            )
          })?;
        return Ok(RawSocket::Unix(stream));
      }
      let abstract_addr = crate::socket::address::make_linux_abstract_addr(&socket_path)?;
      match std::os::unix::net::UnixStream::connect_addr(&abstract_addr) {
        Ok(std_stream) => {
          std_stream.set_nonblocking(true).map_err(|e| {
            PhiliaError::new(
              "ConnectError",
              format!("Unix set_nonblocking {} failed: {e}", socket_path.display()),
            )
          })?;
          let stream = tokio::net::UnixStream::from_std(std_stream).map_err(|e| {
            PhiliaError::new(
              "ConnectError",
              format!("Unix from_std {} failed: {e}", socket_path.display()),
            )
          })?;
          Ok(RawSocket::Unix(stream))
        }
        Err(abstract_err) => {
          if !path.starts_with('\0')
            && {
              use std::os::unix::fs::FileTypeExt;
              std::fs::symlink_metadata(&fs_bind_path).is_ok_and(|m| m.file_type().is_socket())
            }
            && let Ok(stream) = tokio::net::UnixStream::connect(&fs_bind_path).await
          {
            return Ok(RawSocket::Unix(stream));
          }
          Err(PhiliaError::new(
            "ConnectError",
            format!(
              "Linux abstract Unix connect \\0{} failed: {abstract_err}",
              socket_path.display()
            ),
          ))
        }
      }
    }
    #[cfg(all(unix, not(target_os = "linux")))]
    {
      let socket_path = crate::socket::address::resolve_unix_socket_path(path);
      let bind_path = crate::socket::address::unix_socket_bind_path(&socket_path);
      let stream = tokio::net::UnixStream::connect(&bind_path)
        .await
        .map_err(|e| {
          PhiliaError::new(
            "ConnectError",
            format!("Unix connect {} failed: {e}", bind_path.display()),
          )
        })?;
      Ok(RawSocket::Unix(stream))
    }
    #[cfg(windows)]
    {
      use tokio::net::windows::named_pipe::ClientOptions;
      let pipe_path = crate::socket::address::resolve_windows_pipe_path(path);
      let mut attempts = 0usize;
      loop {
        match ClientOptions::new().open(&pipe_path) {
          Ok(client) => return Ok(RawSocket::NamedPipe(client)),
          Err(err) if err.raw_os_error() == Some(231) && attempts < 40 => {
            attempts += 1;
            tokio::time::sleep(Duration::from_millis(10)).await;
          }
          Err(err) => {
            return Err(PhiliaError::new(
              "ConnectError",
              format!("Named pipe connect {pipe_path} failed: {err}"),
            ));
          }
        }
      }
    }
    #[cfg(not(any(unix, windows)))]
    {
      Err(PhiliaError::new(
        "ConnectError",
        "Local IPC sockets are not supported on this platform",
      ))
    }
  }
}

/// Socket RPC client supporting TCP IPv4/IPv6, Unix Domain Sockets (abstract on Linux),
/// and Windows Named Pipes.
pub struct SocketClient {
  handle: Arc<HandleMap>,
  opts: ConnectOptions,
  path: Mutex<String>,
  session: Mutex<Option<Arc<RpcSession>>>,
  io_task: Mutex<Option<JoinHandle<()>>>,
  reconnect_task: Mutex<Option<JoinHandle<()>>>,
  connecting: AtomicBool,
  stopped: AtomicBool,
  close_notify: Arc<Notify>,
  pending_close_cb: Arc<Mutex<Option<LifecycleCallback>>>,
}

impl SocketClient {
  pub fn new(handle: HandleMap, opts: ConnectOptions) -> Arc<Self> {
    if opts.emit_async_ack {
      handle.set_always_ack(true);
    }
    Arc::new(Self {
      handle: Arc::new(handle),
      opts,
      path: Mutex::new(String::new()),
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
    Self::new(handle, ConnectOptions::default())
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

  /// Connect without auto-reconnect. Rejects overlapping connect attempts.
  pub async fn connect(self: &Arc<Self>, path: &str) -> Result<()> {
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

    if path.is_empty() {
      self.connecting.store(false, Ordering::SeqCst);
      return Err(PhiliaError::new("ConnectError", "Connection path is empty"));
    }

    *self.path.lock().expect("path poisoned") = path.to_string();
    self.stopped.store(false, Ordering::SeqCst);

    let res = self.connect_once(path, None).await;
    self.connecting.store(false, Ordering::SeqCst);
    res
  }

  /// Connect with automatic reconnect on failure/disconnect.
  /// Pre-disconnect pending requests are rejected and never replayed after reconnect.
  pub fn connect_with_reconnect(
    self: &Arc<Self>,
    path: &str,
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
    if path.is_empty() {
      self.connecting.store(false, Ordering::SeqCst);
      return Err(PhiliaError::new("ConnectError", "Connection path is empty"));
    }

    let path_owned = path.to_string();
    *self.path.lock().expect("path poisoned") = path_owned.clone();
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
          .connect_once(
            &path_owned,
            Some(Box::new(move || disc_cb.notify_waiters())),
          )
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
            warn!(%err, "socket connect failed, will retry");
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

  async fn finish_connect<R, W>(
    self: &Arc<Self>,
    mut reader: R,
    mut writer: W,
    on_close: Option<Box<dyn FnOnce() + Send>>,
  ) -> Result<()>
  where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
  {
    let mut decoder = FrameDecoder::new();
    let mut local_meta = self.opts.meta.clone();
    if let Some(token) = self.opts.access_token.as_deref().filter(|s| !s.is_empty()) {
      local_meta.auth = Some(token.to_string());
    }
    let (remote_meta, encoder) = perform_socket_handshake(
      &mut reader,
      &mut writer,
      &mut decoder,
      &local_meta,
      self.opts.timeout.send,
    )
    .await?;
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
    let io_task = spawn_socket_io(
      Arc::clone(&session),
      reader,
      writer,
      decoder,
      rx,
      merged_close,
    );
    *self.session.lock().expect("session poisoned") = Some(session);
    *self.io_task.lock().expect("io task poisoned") = Some(io_task);
    if let Some(cb) = &self.opts.on_connected {
      cb();
    }
    Ok(())
  }

  async fn connect_once(
    self: &Arc<Self>,
    path: &str,
    on_close: Option<Box<dyn FnOnce() + Send>>,
  ) -> Result<()> {
    let raw = connect_raw(path).await?;
    match raw {
      RawSocket::Tcp(stream) => {
        let (reader, writer) = stream.into_split();
        self.finish_connect(reader, writer, on_close).await
      }
      #[cfg(unix)]
      RawSocket::Unix(stream) => {
        let (reader, writer) = stream.into_split();
        self.finish_connect(reader, writer, on_close).await
      }
      #[cfg(windows)]
      RawSocket::NamedPipe(pipe) => {
        let (reader, writer) = tokio::io::split(pipe);
        self.finish_connect(reader, writer, on_close).await
      }
    }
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
impl RpcEndpoint for SocketClient {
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
