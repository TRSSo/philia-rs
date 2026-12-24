use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use axum::Router;
use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, Uri, header};
use axum::response::{IntoResponse, Response};
use philia_util::{PhiliaError, Result, new_ulid};
use serde_json::Value;
use tokio::net::TcpListener;
use tokio::sync::{Notify, oneshot};
use tokio::task::JoinHandle;
use tracing::{debug, info};

use crate::RpcEndpoint;
use crate::encoder::{Codec, compress_by_name, decompress_by_name, is_supported_compression};
use crate::handle::HandleMap;
use crate::protocol::ErrorData;

pub const MSGPACK_MIME: &str = "application/vnd.msgpack";
pub const JSON_MIME: &str = "application/json";
pub const ACCEPT_ENCODING_VALUE: &str = "zstd, gzip";

fn header_is_msgpack(headers: &HeaderMap, name: header::HeaderName) -> bool {
  headers
    .get(name)
    .and_then(|v| v.to_str().ok())
    .map(|s| {
      s.split(',').any(|part| {
        part
          .split(';')
          .next()
          .unwrap_or("")
          .trim()
          .eq_ignore_ascii_case(MSGPACK_MIME)
      })
    })
    .unwrap_or(false)
}

fn uses_msgpack(headers: &HeaderMap) -> bool {
  header_is_msgpack(headers, header::CONTENT_TYPE) || header_is_msgpack(headers, header::ACCEPT)
}

fn pick_response_encoding(headers: &HeaderMap) -> Option<String> {
  let mut candidates = Vec::new();
  if let Some(ce) = headers
    .get(header::CONTENT_ENCODING)
    .and_then(|v| v.to_str().ok())
  {
    candidates.push(ce.trim().to_string());
  }
  if let Some(ae) = headers
    .get(header::ACCEPT_ENCODING)
    .and_then(|v| v.to_str().ok())
  {
    for part in ae.split(',') {
      let trimmed = part.trim();
      if !trimmed.is_empty() {
        candidates.push(trimmed.to_string());
      }
    }
  }
  candidates.into_iter().find(|c| is_supported_compression(c))
}

struct ParsedQuery {
  id: Option<String>,
  is_async: bool,
  access_token: Option<String>,
}

fn parse_query_params(query: Option<&str>) -> ParsedQuery {
  let Some(q) = query else {
    return ParsedQuery {
      id: None,
      is_async: false,
      access_token: None,
    };
  };
  let mut id = None;
  let mut is_async = false;
  let mut access_token = None;
  for pair in q.split('&') {
    if pair.is_empty() {
      continue;
    }
    let (key, val) = match pair.split_once('=') {
      Some((k, v)) => (k, Some(v)),
      None => (pair, None),
    };
    match key {
      "async" => is_async = true,
      "id" => id = val.map(ToOwned::to_owned),
      "access_token" => access_token = val.map(ToOwned::to_owned),
      _ => {}
    }
  }
  ParsedQuery {
    id,
    is_async,
    access_token,
  }
}

fn normalize_base_path(path: Option<&str>) -> Option<String> {
  let trimmed = path?.trim().trim_matches('/');
  if trimmed.is_empty() {
    None
  } else {
    Some(format!("/{trimmed}"))
  }
}

fn check_authorized(
  expected: Option<&str>,
  headers: &HeaderMap,
  query_token: Option<&str>,
) -> bool {
  let Some(expected) = expected.filter(|s| !s.is_empty()) else {
    return true;
  };
  if let Some(auth) = headers
    .get(header::AUTHORIZATION)
    .and_then(|v| v.to_str().ok())
  {
    let trimmed = auth.trim();
    let token = trimmed
      .strip_prefix("Bearer ")
      .or_else(|| trimmed.strip_prefix("bearer "))
      .map(str::trim)
      .unwrap_or(trimmed);
    if token == expected {
      return true;
    }
  }
  query_token.is_some_and(|t| t == expected)
}

#[derive(Clone)]
enum CachedOutcome {
  Ok(Option<Value>),
  Err(ErrorData),
}

struct CachedEntry {
  outcome: CachedOutcome,
  expires_at: Instant,
}

struct PendingEntry {
  acknowledged: bool,
  outcome: Option<CachedOutcome>,
  notify: Arc<Notify>,
}

struct HttpServerState {
  handle: Arc<HandleMap>,
  idle_ttl: Duration,
  base_path: Option<String>,
  access_token: Option<String>,
  results: Mutex<HashMap<String, CachedEntry>>,
  pending: Mutex<HashMap<String, Arc<Mutex<PendingEntry>>>>,
}

impl HttpServerState {
  fn prune_expired(&self) {
    let now = Instant::now();
    let mut results = self.results.lock().expect("http results poisoned");
    results.retain(|_, entry| entry.expires_at > now);
  }
}

struct HttpDummyEndpoint;

#[async_trait]
impl RpcEndpoint for HttpDummyEndpoint {
  fn id(&self) -> &str {
    "http"
  }

  fn is_open(&self) -> bool {
    true
  }

  async fn request_raw(&self, method: &str, _params: Value) -> Result<Value> {
    Err(PhiliaError::new(
      "UnsupportedError",
      format!("HTTP server cannot initiate reverse RPC call: {method}"),
    ))
  }
}

fn build_response(status: StatusCode, headers: &HeaderMap, data: Option<&Value>) -> Response {
  let mut resp_headers = HeaderMap::new();
  resp_headers.insert(
    header::ACCEPT_ENCODING,
    HeaderValue::from_static(ACCEPT_ENCODING_VALUE),
  );

  if let Some(val) = data {
    let msgpack = uses_msgpack(headers);
    let codec = if msgpack { Codec::MsgPack } else { Codec::Json };
    let mime = if msgpack { MSGPACK_MIME } else { JSON_MIME };

    let mut buf = match codec.encode(val) {
      Ok(b) => b,
      Err(_) => {
        let mut err_headers = HeaderMap::new();
        err_headers.insert(
          header::ACCEPT_ENCODING,
          HeaderValue::from_static(ACCEPT_ENCODING_VALUE),
        );
        err_headers.insert(header::CONTENT_TYPE, HeaderValue::from_static(JSON_MIME));
        return (
          StatusCode::INTERNAL_SERVER_ERROR,
          err_headers,
          r#"{"name":"EncodeError","message":"Failed to encode RPC reply"}"#,
        )
          .into_response();
      }
    };

    resp_headers.insert(header::CONTENT_TYPE, HeaderValue::from_static(mime));

    if let Some(enc_name) = pick_response_encoding(headers) {
      match compress_by_name(&enc_name, &buf) {
        Ok(compressed) => {
          buf = compressed;
          if let Ok(hv) = HeaderValue::from_str(&enc_name) {
            resp_headers.insert(header::CONTENT_ENCODING, hv);
          }
        }
        Err(_) => {
          let mut err_headers = HeaderMap::new();
          err_headers.insert(
            header::ACCEPT_ENCODING,
            HeaderValue::from_static(ACCEPT_ENCODING_VALUE),
          );
          err_headers.insert(header::CONTENT_TYPE, HeaderValue::from_static(JSON_MIME));
          return (
            StatusCode::INTERNAL_SERVER_ERROR,
            err_headers,
            r#"{"name":"EncodeError","message":"Failed to compress RPC reply"}"#,
          )
            .into_response();
        }
      }
    }

    if let Ok(len_hv) = HeaderValue::from_str(&buf.len().to_string()) {
      resp_headers.insert(header::CONTENT_LENGTH, len_hv);
    }
    (status, resp_headers, buf).into_response()
  } else {
    (status, resp_headers).into_response()
  }
}

fn outcome_to_response(outcome: &CachedOutcome, headers: &HeaderMap) -> Response {
  match outcome {
    CachedOutcome::Ok(data) => build_response(StatusCode::OK, headers, data.as_ref()),
    CachedOutcome::Err(err) => {
      if err.name == "NotFoundError" {
        build_response(StatusCode::NOT_FOUND, headers, None)
      } else {
        let val = serde_json::to_value(err).unwrap_or(Value::Null);
        build_response(StatusCode::INTERNAL_SERVER_ERROR, headers, Some(&val))
      }
    }
  }
}

async fn handle_http_rpc(
  State(state): State<Arc<HttpServerState>>,
  method: Method,
  uri: Uri,
  headers: HeaderMap,
  body: Bytes,
) -> Response {
  let query = parse_query_params(uri.query());
  if !check_authorized(
    state.access_token.as_deref(),
    &headers,
    query.access_token.as_deref(),
  ) {
    let unauthorized = serde_json::json!({
      "name": "UnauthorizedError",
      "message": "Unauthorized"
    });
    return build_response(StatusCode::UNAUTHORIZED, &headers, Some(&unauthorized));
  }

  let raw_path = uri.path();
  let stripped_path = if let Some(prefix) = state.base_path.as_deref() {
    match raw_path.strip_prefix(prefix) {
      Some(rest) if rest.is_empty() || rest.starts_with('/') => rest,
      _ => return build_response(StatusCode::NOT_FOUND, &headers, None),
    }
  } else {
    raw_path
  };
  let rpc_method = stripped_path.trim_start_matches('/').to_string();
  let req_id = query.id;
  let is_async = query.is_async;

  let params = if method == Method::POST {
    let mut raw = body.to_vec();
    if let Some(ce) = headers
      .get(header::CONTENT_ENCODING)
      .and_then(|v| v.to_str().ok())
    {
      match decompress_by_name(ce, &raw) {
        Ok(dec) => raw = dec,
        Err(err) => {
          debug!(%err, "HTTP request decompression failed");
          return build_response(StatusCode::BAD_REQUEST, &headers, None);
        }
      }
    }
    let codec = if header_is_msgpack(&headers, header::CONTENT_TYPE) {
      Codec::MsgPack
    } else {
      Codec::Json
    };
    if raw.is_empty() {
      Value::Null
    } else {
      match codec.decode_flexible_value(&raw) {
        Ok(val) => val,
        Err(err) => {
          debug!(%err, "HTTP request decode failed");
          return build_response(StatusCode::BAD_REQUEST, &headers, None);
        }
      }
    }
  } else if method == Method::GET {
    Value::Null
  } else {
    return build_response(StatusCode::METHOD_NOT_ALLOWED, &headers, None);
  };

  let endpoint: Arc<dyn RpcEndpoint> = Arc::new(HttpDummyEndpoint);

  let Some(id) = req_id else {
    let res = state.handle.call(&rpc_method, params, endpoint).await;
    let outcome = match res {
      Ok(v) => CachedOutcome::Ok(if v.is_null() { None } else { Some(v) }),
      Err(e) => CachedOutcome::Err(ErrorData::from_philia_error(&e)),
    };
    return outcome_to_response(&outcome, &headers);
  };

  state.prune_expired();

  if let Some(cached) = state
    .results
    .lock()
    .expect("http results poisoned")
    .get(&id)
    .map(|e| e.outcome.clone())
  {
    return outcome_to_response(&cached, &headers);
  }

  let (pending_entry, is_owner) = {
    let mut pending = state.pending.lock().expect("http pending poisoned");
    if let Some(existing) = pending.get(&id) {
      (Arc::clone(existing), false)
    } else {
      let created = Arc::new(Mutex::new(PendingEntry {
        acknowledged: false,
        outcome: None,
        notify: Arc::new(Notify::new()),
      }));
      pending.insert(id.clone(), Arc::clone(&created));
      (created, true)
    }
  };

  if is_owner {
    let state_bg = Arc::clone(&state);
    let id_bg = id.clone();
    let pending_bg = Arc::clone(&pending_entry);
    let handle_bg = Arc::clone(&state.handle);
    let pending_ack = Arc::clone(&pending_entry);

    tokio::spawn(async move {
      let frame = handle_bg
        .execute_frame(
          id_bg.clone(),
          rpc_method,
          if params.is_null() { None } else { Some(params) },
          endpoint,
          move |_time| {
            let notify = {
              let mut entry = pending_ack.lock().expect("pending entry poisoned");
              entry.acknowledged = true;
              Arc::clone(&entry.notify)
            };
            notify.notify_waiters();
          },
        )
        .await;

      let outcome = match frame {
        crate::protocol::Frame::Response { data, .. } => CachedOutcome::Ok(data),
        crate::protocol::Frame::Error { data, .. } => CachedOutcome::Err(data),
        _ => CachedOutcome::Ok(None),
      };

      let notify = {
        let mut results = state_bg.results.lock().expect("http results poisoned");
        results.insert(
          id_bg.clone(),
          CachedEntry {
            outcome: outcome.clone(),
            expires_at: Instant::now() + state_bg.idle_ttl,
          },
        );
        drop(results);
        state_bg
          .pending
          .lock()
          .expect("http pending poisoned")
          .remove(&id_bg);
        let mut entry = pending_bg.lock().expect("pending entry poisoned");
        entry.outcome = Some(outcome);
        Arc::clone(&entry.notify)
      };
      notify.notify_waiters();
    });
  }

  loop {
    let (notify, acked, outcome) = {
      let entry = pending_entry.lock().expect("pending entry poisoned");
      (
        Arc::clone(&entry.notify),
        entry.acknowledged,
        entry.outcome.clone(),
      )
    };
    if let Some(done) = outcome {
      return outcome_to_response(&done, &headers);
    }
    if is_async && acked {
      return build_response(StatusCode::ACCEPTED, &headers, None);
    }
    notify.notified().await;
  }
}

/// HTTP RPC server built on `axum` supporting JSON, MsgPack, gzip, zstd,
/// optional path prefix & Bearer `access_token`, `202 Accepted` async polling,
/// shared in-flight execution by `id`, and idle cache expiry.
pub struct HttpRpcServer {
  handle: Arc<HandleMap>,
  idle_ttl: Duration,
  base_path: Option<String>,
  access_token: Option<String>,
  shutdown_tx: Mutex<Option<oneshot::Sender<()>>>,
  task: Mutex<Option<JoinHandle<()>>>,
  local_addr: Mutex<Option<SocketAddr>>,
}

impl HttpRpcServer {
  pub fn new(handle: HandleMap, idle_ttl: Duration) -> Self {
    Self {
      handle: Arc::new(handle),
      idle_ttl,
      base_path: None,
      access_token: None,
      shutdown_tx: Mutex::new(None),
      task: Mutex::new(None),
      local_addr: Mutex::new(None),
    }
  }

  pub fn from_defaults(handle: HandleMap) -> Self {
    Self::new(handle, Duration::from_secs(300))
  }

  pub fn with_path(mut self, path: Option<impl Into<String>>) -> Self {
    let raw = path.map(Into::into);
    self.base_path = normalize_base_path(raw.as_deref());
    self
  }

  pub fn with_access_token(mut self, token: Option<impl Into<String>>) -> Self {
    self.access_token = token.map(Into::into).filter(|s| !s.is_empty());
    self
  }

  pub fn local_addr(&self) -> Option<SocketAddr> {
    *self.local_addr.lock().expect("local_addr poisoned")
  }

  pub async fn start(&self, addr: &str) -> Result<SocketAddr> {
    let listener = TcpListener::bind(addr)
      .await
      .map_err(|e| PhiliaError::new("BindError", format!("HTTP bind {addr} failed: {e}")))?;
    let bound = listener
      .local_addr()
      .map_err(|e| PhiliaError::new("BindError", format!("HTTP local_addr failed: {e}")))?;
    *self.local_addr.lock().expect("local_addr poisoned") = Some(bound);

    let state = Arc::new(HttpServerState {
      handle: Arc::clone(&self.handle),
      idle_ttl: self.idle_ttl,
      base_path: self.base_path.clone(),
      access_token: self.access_token.clone(),
      results: Mutex::new(HashMap::new()),
      pending: Mutex::new(HashMap::new()),
    });

    let app = Router::new().fallback(handle_http_rpc).with_state(state);

    let (tx, rx) = oneshot::channel::<()>();
    *self.shutdown_tx.lock().expect("shutdown_tx poisoned") = Some(tx);

    let task = tokio::spawn(async move {
      let server = axum::serve(listener, app).with_graceful_shutdown(async move {
        let _ = rx.await;
      });
      if let Err(err) = server.await {
        debug!(%err, "HTTP server exited with error");
      }
    });
    *self.task.lock().expect("task poisoned") = Some(task);
    info!(%bound, "HTTP RPC server listening");
    Ok(bound)
  }

  pub async fn stop(&self) {
    let tx = self
      .shutdown_tx
      .lock()
      .expect("shutdown_tx poisoned")
      .take();
    if let Some(tx) = tx {
      let _ = tx.send(());
    }
    let task = self.task.lock().expect("task poisoned").take();
    if let Some(task) = task {
      let _ = task.await;
    }
    info!("HTTP RPC server stopped");
  }
}

/// HTTP RPC client implementing `RpcEndpoint` via `reqwest`.
#[derive(Clone)]
pub struct HttpRpcClient {
  id: String,
  base_url: String,
  client: reqwest::Client,
  use_msgpack: bool,
  compress: Option<String>,
  access_token: Option<String>,
  use_async_polling: bool,
  poll_interval: Duration,
}

impl HttpRpcClient {
  pub fn new(base_url: impl Into<String>) -> Self {
    Self {
      id: new_ulid(),
      base_url: base_url.into().trim_end_matches('/').to_string(),
      client: reqwest::Client::new(),
      use_msgpack: false,
      compress: None,
      access_token: None,
      use_async_polling: false,
      poll_interval: Duration::from_millis(50),
    }
  }

  pub fn with_msgpack(mut self, enabled: bool) -> Self {
    self.use_msgpack = enabled;
    self
  }

  pub fn with_compress(mut self, encoding: Option<impl Into<String>>) -> Self {
    self.compress = encoding.map(Into::into);
    self
  }

  pub fn with_access_token(mut self, token: Option<impl Into<String>>) -> Self {
    self.access_token = token.map(Into::into).filter(|s| !s.is_empty());
    self
  }

  pub fn with_async_polling(mut self, enabled: bool, poll_interval: Duration) -> Self {
    self.use_async_polling = enabled;
    self.poll_interval = poll_interval;
    self
  }

  pub async fn call_with_id(&self, method: &str, params: Value, id: &str) -> Result<Value> {
    let mut url = format!(
      "{}/{}?id={id}",
      self.base_url,
      method.trim_start_matches('/')
    );
    if self.use_async_polling {
      url.push_str("&async");
    }

    let codec = if self.use_msgpack {
      Codec::MsgPack
    } else {
      Codec::Json
    };
    let mime = if self.use_msgpack {
      MSGPACK_MIME
    } else {
      JSON_MIME
    };

    let has_body = !params.is_null();
    let encoded_body = if has_body {
      let mut body = codec.encode(&params)?;
      if let Some(enc) = &self.compress {
        body = compress_by_name(enc, &body)?;
      }
      Some(body)
    } else {
      None
    };

    let mut attempt: usize = 0;
    loop {
      let use_post = attempt == 0 && encoded_body.is_some();
      attempt += 1;

      let mut req = if use_post {
        let mut r = self
          .client
          .post(&url)
          .header(reqwest::header::CONTENT_TYPE, mime)
          .body(encoded_body.clone().unwrap_or_default());
        if let Some(enc) = &self.compress {
          r = r.header(reqwest::header::CONTENT_ENCODING, enc.as_str());
        }
        r
      } else {
        let mut r = self.client.get(&url);
        if self.use_msgpack {
          r = r
            .header(reqwest::header::CONTENT_TYPE, MSGPACK_MIME)
            .header(reqwest::header::ACCEPT, MSGPACK_MIME);
        }
        r
      };

      if let Some(enc) = &self.compress {
        req = req.header(reqwest::header::ACCEPT_ENCODING, enc.as_str());
      }
      if let Some(token) = &self.access_token {
        req = req.bearer_auth(token);
      }

      let resp = req
        .send()
        .await
        .map_err(|e| PhiliaError::new("HttpError", format!("HTTP request failed: {e}")))?;

      let status = resp.status();
      if status == StatusCode::ACCEPTED && self.use_async_polling {
        tokio::time::sleep(self.poll_interval).await;
        continue;
      }

      let resp_headers = resp.headers().clone();
      let resp_bytes = resp
        .bytes()
        .await
        .map_err(|e| PhiliaError::new("HttpError", format!("HTTP read failed: {e}")))?;

      if resp_bytes.is_empty() {
        if status.is_success() {
          return Ok(Value::Null);
        }
        if status == StatusCode::NOT_FOUND {
          return Err(PhiliaError::new(
            "NotFoundError",
            format!("Handler {method} not found"),
          ));
        }
        if status == StatusCode::UNAUTHORIZED {
          return Err(PhiliaError::new("UnauthorizedError", "Unauthorized"));
        }
        return Err(PhiliaError::new(
          "HttpError",
          format!("HTTP status {status}"),
        ));
      }

      let mut decoded_bytes = resp_bytes.to_vec();
      if let Some(ce) = resp_headers
        .get(reqwest::header::CONTENT_ENCODING)
        .and_then(|v| v.to_str().ok())
      {
        decoded_bytes = decompress_by_name(ce, &decoded_bytes)?;
      }

      let resp_codec = if resp_headers
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(|s| {
          s.split(';')
            .next()
            .unwrap_or("")
            .trim()
            .eq_ignore_ascii_case(MSGPACK_MIME)
        })
        .unwrap_or(false)
      {
        Codec::MsgPack
      } else {
        Codec::Json
      };

      let value: Value = resp_codec.decode_flexible_value(&decoded_bytes)?;
      if status.is_success() {
        return Ok(value);
      }
      if let Ok(err_data) = serde_json::from_value::<ErrorData>(value.clone())
        && (!err_data.name.is_empty() || !err_data.message.is_empty())
      {
        return Err(err_data.to_philia_error());
      }
      if status == StatusCode::UNAUTHORIZED {
        return Err(PhiliaError::new("UnauthorizedError", "Unauthorized"));
      }
      return Err(PhiliaError::new(
        "HttpError",
        format!("HTTP status {status}: {value}"),
      ));
    }
  }
}

#[async_trait]
impl RpcEndpoint for HttpRpcClient {
  fn id(&self) -> &str {
    &self.id
  }

  fn is_open(&self) -> bool {
    true
  }

  async fn request_raw(&self, method: &str, params: Value) -> Result<Value> {
    let id = new_ulid();
    self.call_with_id(method, params, &id).await
  }
}
