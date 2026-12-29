use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use philia_util::{PhiliaError, Result, new_ulid};
use serde_json::Value;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tracing::{debug, trace, warn};

use crate::RpcEndpoint;
use crate::encoder::Encoder;
use crate::handle::{CacheState, HandleMap, ReplyCache};
use crate::protocol::{
  Frame, FrameDirection, FrameObserver, MetaInfo, TimeoutConfig, disconnected_error, timeout_error,
};

struct PendingCall {
  frame: Frame,
  retry: usize,
  attempt: u64,
  tx: Option<oneshot::Sender<Result<Value>>>,
  timer: Option<JoinHandle<()>>,
}

struct SessionState {
  in_flight: Option<String>,
  queue: VecDeque<String>,
  pending: HashMap<String, PendingCall>,
  reply_cache: ReplyCache,
}

/// Shared bidirectional RPC session engine used by Socket and WebSocket transports.
pub struct RpcSession {
  session_id: String,
  local_meta: MetaInfo,
  remote_meta: Mutex<Option<MetaInfo>>,
  encoder: Mutex<Encoder>,
  timeout: TimeoutConfig,
  handle: Arc<HandleMap>,
  state: Mutex<SessionState>,
  open: AtomicBool,
  stopped: AtomicBool,
  tx: Mutex<Option<mpsc::UnboundedSender<Vec<u8>>>>,
  heartbeat_task: Mutex<Option<JoinHandle<()>>>,
  frame_observer: Mutex<Option<FrameObserver>>,
}

impl RpcSession {
  pub fn new(
    local_meta: MetaInfo,
    remote_meta: Option<MetaInfo>,
    encoder: Encoder,
    timeout: TimeoutConfig,
    handle: Arc<HandleMap>,
    tx: mpsc::UnboundedSender<Vec<u8>>,
  ) -> Arc<Self> {
    let idle = timeout.idle;
    let session_id = format!("sess_{}", new_ulid());
    Arc::new(Self {
      session_id,
      local_meta,
      remote_meta: Mutex::new(remote_meta),
      encoder: Mutex::new(encoder),
      timeout,
      handle,
      state: Mutex::new(SessionState {
        in_flight: None,
        queue: VecDeque::new(),
        pending: HashMap::new(),
        reply_cache: ReplyCache::new(idle),
      }),
      open: AtomicBool::new(true),
      stopped: AtomicBool::new(false),
      tx: Mutex::new(Some(tx)),
      heartbeat_task: Mutex::new(None),
      frame_observer: Mutex::new(None),
    })
  }

  /// Spawn periodic `"heartbeat"` RPC keepalive matching TypeScript `timeout.idle` behavior.
  /// If a heartbeat fails while the session is still open, the session is closed.
  pub fn start_heartbeat(self: &Arc<Self>) {
    let interval = self.timeout.idle;
    if interval.is_zero() {
      return;
    }
    let weak = Arc::downgrade(self);
    let task = tokio::spawn(async move {
      loop {
        tokio::time::sleep(interval).await;
        let Some(session) = weak.upgrade() else {
          break;
        };
        if !session.is_open() {
          break;
        }
        if let Err(err) = session.request("heartbeat", Value::Null).await {
          debug!(%err, "RPC idle heartbeat failed, closing session");
          session.close();
          break;
        }
      }
    });
    if let Ok(mut guard) = self.heartbeat_task.lock()
      && let Some(prev) = guard.replace(task)
    {
      prev.abort();
    }
  }

  pub fn local_meta(&self) -> &MetaInfo {
    &self.local_meta
  }

  pub fn remote_meta(&self) -> Option<MetaInfo> {
    self.remote_meta.lock().ok().and_then(|g| g.clone())
  }

  pub fn encoder(&self) -> Encoder {
    *self.encoder.lock().expect("encoder poisoned")
  }

  pub fn timeout(&self) -> &TimeoutConfig {
    &self.timeout
  }

  pub fn handle(&self) -> &Arc<HandleMap> {
    &self.handle
  }

  pub fn set_frame_observer(&self, observer: Option<FrameObserver>) {
    if let Ok(mut guard) = self.frame_observer.lock() {
      *guard = observer;
    }
  }

  fn emit_observed_frame(&self, direction: FrameDirection, frame: &Frame, size_bytes: usize) {
    let obs = self.frame_observer.lock().ok().and_then(|g| g.clone());
    if let Some(cb) = obs {
      let peer = self
        .remote_meta()
        .map(|m| m.id)
        .unwrap_or_else(|| self.local_meta.id.clone());
      cb(direction, &peer, frame, size_bytes);
    }
  }

  pub fn send_frame(&self, frame: &Frame) -> Result<()> {
    if !self.open.load(Ordering::SeqCst) {
      return Err(disconnected_error("Connection closed"));
    }
    trace!(?frame, "sending RPC frame");
    let encoded = {
      let enc = self.encoder.lock().expect("encoder poisoned");
      enc.encode(frame)?
    };
    self.emit_observed_frame(FrameDirection::Tx, frame, encoded.len());
    let tx = self.tx.lock().expect("tx poisoned");
    match tx.as_ref() {
      Some(sender) => sender
        .send(encoded)
        .map_err(|_| disconnected_error("Connection transport closed")),
      None => Err(disconnected_error("Connection transport closed")),
    }
  }

  /// Process a raw decoded payload received from the transport.
  pub fn on_raw_bytes(self: &Arc<Self>, bytes: &[u8]) -> Result<()> {
    let frame: Frame = {
      let enc = self.encoder.lock().expect("encoder poisoned");
      enc.decode(bytes)?
    };
    self.emit_observed_frame(FrameDirection::Rx, &frame, bytes.len());
    self.dispatch_frame(frame);
    Ok(())
  }

  /// Dispatch a decoded wire frame.
  pub fn on_frame(self: &Arc<Self>, frame: Frame) {
    self.emit_observed_frame(FrameDirection::Rx, &frame, 0);
    self.dispatch_frame(frame);
  }

  fn dispatch_frame(self: &Arc<Self>, frame: Frame) {
    trace!(?frame, "received RPC frame");
    match frame {
      Frame::Request { id, name, data } => {
        self.handle_incoming_request(id, name, data);
      }
      Frame::Response { id, data } => {
        self.settle_call(&id, Ok(data.unwrap_or(Value::Null)));
      }
      Frame::Async { id, time } => {
        self.handle_async_ack(&id, time);
      }
      Frame::Error { id, data } => {
        self.settle_call(&id, Err(data.to_philia_error()));
      }
    }
  }

  fn handle_incoming_request(self: &Arc<Self>, id: String, name: String, data: Option<Value>) {
    let (session_epoch, cached) = {
      let mut state = self.state.lock().expect("session state poisoned");
      let epoch = state.reply_cache.session();
      let cached = state.reply_cache.begin_or_get(&id);
      (epoch, cached)
    };

    if let Some(existing) = cached {
      match existing {
        CacheState::Completed { frame, .. } => {
          let _ = self.send_frame(&frame);
        }
        CacheState::InFlight { acknowledged, time } => {
          if acknowledged {
            let _ = self.send_frame(&Frame::Async { id, time });
          }
        }
      }
      return;
    }

    let session = Arc::clone(self);
    let handle = Arc::clone(&self.handle);
    tokio::spawn(async move {
      let endpoint: Arc<dyn RpcEndpoint> = Arc::new(SessionEndpoint(Arc::clone(&session)));
      let session_for_ack = Arc::clone(&session);
      let id_for_ack = id.clone();

      let reply = handle
        .execute_frame(id.clone(), name, data, endpoint, move |time| {
          let marked = {
            let mut state = session_for_ack
              .state
              .lock()
              .expect("session state poisoned");
            state
              .reply_cache
              .mark_acknowledged(session_epoch, &id_for_ack, time)
          };
          if marked && session_for_ack.is_open() {
            let _ = session_for_ack.send_frame(&Frame::Async {
              id: id_for_ack.clone(),
              time,
            });
          }
        })
        .await;

      let should_send = {
        let mut state = session.state.lock().expect("session state poisoned");
        state
          .reply_cache
          .complete(session_epoch, &id, reply.clone())
      };
      if should_send
        && session.is_open()
        && let Err(err) = session.send_frame(&reply)
      {
        debug!(%err, "failed to send RPC reply");
      }
    });
  }

  fn settle_call(self: &Arc<Self>, id: &str, result: Result<Value>) {
    let tx = {
      let mut state = self.state.lock().expect("session state poisoned");
      let Some(mut call) = state.pending.remove(id) else {
        return;
      };
      if let Some(timer) = call.timer.take() {
        timer.abort();
      }
      if state.in_flight.as_deref() == Some(id) {
        state.in_flight = None;
      }
      call.tx.take()
    };
    if let Some(tx) = tx {
      let _ = tx.send(result);
    }
    self.pump_queue();
  }

  fn handle_async_ack(self: &Arc<Self>, id: &str, time: Option<f64>) {
    let wait = time
      .filter(|t| *t > 0.0 && t.is_finite())
      .map(Duration::from_secs_f64)
      .unwrap_or(self.timeout.wait);

    let attempt = {
      let mut state = self.state.lock().expect("session state poisoned");
      if state.in_flight.as_deref() != Some(id) {
        return;
      }
      state.in_flight = None;
      let Some(call) = state.pending.get_mut(id) else {
        return;
      };
      if let Some(timer) = call.timer.take() {
        timer.abort();
      }
      call.attempt = call.attempt.wrapping_add(1);
      let attempt = call.attempt;
      call.timer = Some(self.spawn_timeout(id.to_string(), attempt, wait));
      attempt
    };
    let _ = attempt;
    self.pump_queue();
  }

  fn spawn_timeout(
    self: &Arc<Self>,
    id: String,
    attempt: u64,
    duration: Duration,
  ) -> JoinHandle<()> {
    let session = Arc::clone(self);
    tokio::spawn(async move {
      tokio::time::sleep(duration).await;
      session.on_timeout(&id, attempt, duration);
    })
  }

  fn on_timeout(self: &Arc<Self>, id: &str, attempt: u64, duration: Duration) {
    let timed_out_tx = {
      let mut state = self.state.lock().expect("session state poisoned");
      let Some(call) = state.pending.get(id) else {
        return;
      };
      if call.attempt != attempt {
        return;
      };
      if call.retry >= self.timeout.retry {
        let mut removed = state.pending.remove(id).unwrap();
        if let Some(timer) = removed.timer.take() {
          timer.abort();
        }
        if state.in_flight.as_deref() == Some(id) {
          state.in_flight = None;
        }
        removed.tx.take()
      } else {
        let call = state.pending.get_mut(id).unwrap();
        call.retry += 1;
        let retry_count = call.retry;
        warn!(request_id = %id, retry = retry_count, "request timed out, retrying");
        if state.in_flight.as_deref() == Some(id) {
          state.in_flight = None;
          state.queue.push_front(id.to_string());
        } else if !state.queue.iter().any(|q| q == id) {
          state.queue.push_back(id.to_string());
        }
        None
      }
    };

    if let Some(tx) = timed_out_tx {
      let _ = tx.send(Err(timeout_error(duration)));
    }
    self.pump_queue();
  }

  fn pump_queue(self: &Arc<Self>) {
    if !self.open.load(Ordering::SeqCst) {
      return;
    }
    loop {
      let to_send = {
        let mut state = self.state.lock().expect("session state poisoned");
        if state.in_flight.is_some() {
          return;
        }
        let Some(next_id) = state.queue.pop_front() else {
          return;
        };
        if !state.pending.contains_key(&next_id) {
          continue;
        }
        state.in_flight = Some(next_id.clone());
        let call = state.pending.get_mut(&next_id).unwrap();
        call.attempt = call.attempt.wrapping_add(1);
        let attempt = call.attempt;
        let frame = call.frame.clone();
        call.timer = Some(self.spawn_timeout(next_id.clone(), attempt, self.timeout.send));
        (next_id, frame)
      };

      if let Err(err) = self.send_frame(&to_send.1) {
        self.settle_call(&to_send.0, Err(err));
      }
      return;
    }
  }

  /// Close this session and reject all pending outgoing requests.
  pub fn close(&self) {
    self.stopped.store(true, Ordering::SeqCst);
    self.open.store(false, Ordering::SeqCst);
    if let Ok(mut hb) = self.heartbeat_task.lock()
      && let Some(task) = hb.take()
    {
      task.abort();
    }
    if let Ok(mut tx) = self.tx.lock() {
      tx.take();
    }
    self.reject_pending("Connection closed");
  }

  pub fn reject_pending(&self, reason: &str) {
    let mut txs = Vec::new();
    {
      let mut state = self.state.lock().expect("session state poisoned");
      state.queue.clear();
      state.in_flight = None;
      state.reply_cache.reset_session();
      for (_, mut call) in state.pending.drain() {
        if let Some(timer) = call.timer.take() {
          timer.abort();
        }
        if let Some(tx) = call.tx.take() {
          txs.push(tx);
        }
      }
    }
    for tx in txs {
      let _ = tx.send(Err(disconnected_error(reason)));
    }
  }

  /// Send an RPC request and await the response or error.
  pub async fn request(self: &Arc<Self>, method: &str, params: Value) -> Result<Value> {
    if self.stopped.load(Ordering::SeqCst) || !self.open.load(Ordering::SeqCst) {
      return Err(disconnected_error("Connection closed"));
    }
    let id = new_ulid();
    let data = if params.is_null() { None } else { Some(params) };
    let frame = Frame::Request {
      id: id.clone(),
      name: method.to_string(),
      data,
    };
    let (tx, rx) = oneshot::channel();
    {
      let mut state = self.state.lock().expect("session state poisoned");
      state.pending.insert(
        id.clone(),
        PendingCall {
          frame,
          retry: 0,
          attempt: 0,
          tx: Some(tx),
          timer: None,
        },
      );
      state.queue.push_back(id);
    }
    self.pump_queue();
    rx.await
      .map_err(|_| disconnected_error("Connection closed"))?
  }
}

#[async_trait]
impl RpcEndpoint for RpcSession {
  fn id(&self) -> &str {
    &self.session_id
  }

  fn is_open(&self) -> bool {
    self.open.load(Ordering::SeqCst)
  }

  fn supports_reverse_rpc(&self) -> bool {
    true
  }

  fn remote_name(&self) -> Option<String> {
    self.remote_meta().map(|m| m.name).filter(|s| !s.is_empty())
  }

  fn remote_id(&self) -> Option<String> {
    self.remote_meta().map(|m| m.id).filter(|s| !s.is_empty())
  }

  async fn request_raw(&self, method: &str, params: Value) -> Result<Value> {
    Err(PhiliaError::new(
      "InternalError",
      format!("Use Arc<RpcSession>::request_raw for method {method} ({params})"),
    ))
  }
}

/// Ergonomic `RpcEndpoint` wrapper around `Arc<RpcSession>`.
#[derive(Clone)]
pub struct SessionEndpoint(pub Arc<RpcSession>);

impl SessionEndpoint {
  pub fn session(&self) -> &Arc<RpcSession> {
    &self.0
  }
}

#[async_trait]
impl RpcEndpoint for SessionEndpoint {
  fn id(&self) -> &str {
    self.0.id()
  }

  fn is_open(&self) -> bool {
    self.0.is_open()
  }

  fn supports_reverse_rpc(&self) -> bool {
    self.0.supports_reverse_rpc()
  }

  fn remote_name(&self) -> Option<String> {
    self.0.remote_name()
  }

  fn remote_id(&self) -> Option<String> {
    self.0.remote_id()
  }

  async fn request_raw(&self, method: &str, params: Value) -> Result<Value> {
    self.0.request(method, params).await
  }
}
