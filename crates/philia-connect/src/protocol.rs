use std::fmt;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use philia_util::{PhiliaError, Result, new_ulid};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::encoder::{EncodersConfig, FlexibleValue};

pub const PROTOCOL_VERSION: u32 = 1;

pub const STATUS_REQUEST: u8 = 0;
pub const STATUS_RESPONSE: u8 = 1;
pub const STATUS_ASYNC: u8 = 2;
pub const STATUS_ERROR: u8 = 3;

pub type LifecycleCallback = Arc<dyn Fn() + Send + Sync>;

static PROCESS_BOOT_ID: OnceLock<String> = OnceLock::new();

/// Returns a stable per-process ULID identifying this runtime instance.
pub fn process_boot_id() -> &'static str {
  PROCESS_BOOT_ID.get_or_init(new_ulid).as_str()
}

/// Constant-time string equality check to reduce timing side channels on token verification.
pub fn constant_time_eq(a: &str, b: &str) -> bool {
  let ab = a.as_bytes();
  let bb = b.as_bytes();
  if ab.len() != bb.len() {
    return false;
  }
  let mut diff = 0u8;
  for (&x, &y) in ab.iter().zip(bb.iter()) {
    diff |= x ^ y;
  }
  diff == 0
}

/// Compute lowercase hex-encoded HMAC-SHA256 using RFC 2104 ipad/opad construction.
pub fn hmac_sha256_hex(key: &str, message: &str) -> String {
  const BLOCK_SIZE: usize = 64;
  let key_bytes = key.as_bytes();
  let mut padded = [0u8; BLOCK_SIZE];
  if key_bytes.len() > BLOCK_SIZE {
    let hashed = Sha256::digest(key_bytes);
    padded[..hashed.len()].copy_from_slice(&hashed);
  } else {
    padded[..key_bytes.len()].copy_from_slice(key_bytes);
  }

  let mut ipad = [0x36u8; BLOCK_SIZE];
  let mut opad = [0x5cu8; BLOCK_SIZE];
  for i in 0..BLOCK_SIZE {
    ipad[i] ^= padded[i];
    opad[i] ^= padded[i];
  }

  let mut inner = Sha256::new();
  inner.update(ipad);
  inner.update(message.as_bytes());
  let inner_hash = inner.finalize();

  let mut outer = Sha256::new();
  outer.update(opad);
  outer.update(inner_hash);
  let outer_hash = outer.finalize();

  let mut out = String::with_capacity(outer_hash.len() * 2);
  for b in outer_hash {
    out.push_str(&format!("{b:02x}"));
  }
  out
}

/// Redact `access_token` query parameter values from a URI/URL string for safe logging.
pub fn redact_query_token(uri: &str) -> String {
  let Some((path, query)) = uri.split_once('?') else {
    return uri.to_string();
  };
  let redacted: Vec<String> = query
    .split('&')
    .map(|pair| match pair.split_once('=') {
      Some(("access_token", _)) => "access_token=[REDACTED]".to_string(),
      Some(("token", _)) => "token=[REDACTED]".to_string(),
      _ => pair.to_string(),
    })
    .collect();
  format!("{path}?{}", redacted.join("&"))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum FrameDirection {
  Rx,
  Tx,
}

pub type FrameObserver = Arc<dyn Fn(FrameDirection, &str, &Frame, usize) + Send + Sync>;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct MetaInfo {
  pub id: String,
  pub name: String,
  pub version: u32,
  pub encode: Vec<String>,
  pub verify: Vec<String>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub boot_id: Option<String>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub auth: Option<String>,
}

impl MetaInfo {
  pub fn new(name: impl Into<String>, compress_first: bool) -> Self {
    let cfg = EncodersConfig::default_list(compress_first);
    Self {
      id: new_ulid(),
      name: name.into(),
      version: PROTOCOL_VERSION,
      encode: cfg.encode,
      verify: cfg.verify,
      boot_id: Some(process_boot_id().to_string()),
      auth: None,
    }
  }

  pub fn default_client() -> Self {
    Self::new("Client", false)
  }

  pub fn default_server() -> Self {
    Self::new("Server", false)
  }

  pub fn with_boot_id(mut self, boot_id: Option<String>) -> Self {
    self.boot_id = boot_id;
    self
  }

  pub fn with_auth(mut self, auth: Option<String>) -> Self {
    self.auth = auth;
    self
  }

  pub fn encoders_config(&self) -> EncodersConfig {
    EncodersConfig::new(self.encode.clone(), self.verify.clone())
  }
}

#[derive(Debug, Clone)]
pub struct TimeoutConfig {
  pub send: Duration,
  pub wait: Duration,
  pub idle: Duration,
  pub retry: usize,
}

impl Default for TimeoutConfig {
  fn default() -> Self {
    Self {
      send: Duration::from_secs(5),
      wait: Duration::from_secs(60),
      idle: Duration::from_secs(300),
      retry: 3,
    }
  }
}

#[derive(Clone)]
pub struct ConnectOptions {
  pub meta: MetaInfo,
  pub timeout: TimeoutConfig,
  pub compress: bool,
  pub emit_async_ack: bool,
  pub access_token: Option<String>,
  pub on_connected: Option<LifecycleCallback>,
  pub on_closed: Option<LifecycleCallback>,
  pub frame_observer: Option<FrameObserver>,
}

impl fmt::Debug for ConnectOptions {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("ConnectOptions")
      .field("meta", &self.meta)
      .field("timeout", &self.timeout)
      .field("compress", &self.compress)
      .field("emit_async_ack", &self.emit_async_ack)
      .field("access_token", &self.access_token.is_some())
      .field("on_connected", &self.on_connected.is_some())
      .field("on_closed", &self.on_closed.is_some())
      .field("frame_observer", &self.frame_observer.is_some())
      .finish()
  }
}

impl Default for ConnectOptions {
  fn default() -> Self {
    Self {
      meta: MetaInfo::default_client(),
      timeout: TimeoutConfig::default(),
      compress: false,
      emit_async_ack: false,
      access_token: None,
      on_connected: None,
      on_closed: None,
      frame_observer: None,
    }
  }
}

impl ConnectOptions {
  pub fn with_compress(mut self, compress: bool) -> Self {
    self.compress = compress;
    let cfg = EncodersConfig::default_list(compress);
    self.meta.encode = cfg.encode;
    self.meta.verify = cfg.verify;
    self
  }

  pub fn with_meta(mut self, meta: MetaInfo) -> Self {
    self.meta = meta;
    self
  }

  pub fn with_timeout(mut self, timeout: TimeoutConfig) -> Self {
    self.timeout = timeout;
    self
  }

  pub fn with_emit_async_ack(mut self, emit: bool) -> Self {
    self.emit_async_ack = emit;
    self
  }

  pub fn with_access_token(mut self, token: Option<impl Into<String>>) -> Self {
    self.access_token = token.map(Into::into).filter(|s| !s.is_empty());
    self
  }

  pub fn with_on_connected<F>(mut self, cb: F) -> Self
  where
    F: Fn() + Send + Sync + 'static,
  {
    self.on_connected = Some(Arc::new(cb));
    self
  }

  pub fn with_on_closed<F>(mut self, cb: F) -> Self
  where
    F: Fn() + Send + Sync + 'static,
  {
    self.on_closed = Some(Arc::new(cb));
    self
  }

  pub fn with_frame_observer(mut self, obs: FrameObserver) -> Self {
    self.frame_observer = Some(obs);
    self
  }
}

fn deserialize_optional_error_detail<'de, D>(
  deserializer: D,
) -> std::result::Result<Option<String>, D::Error>
where
  D: Deserializer<'de>,
{
  let opt = Option::<FlexibleValue>::deserialize(deserializer)?;
  Ok(opt.and_then(|v| match v.0 {
    Value::Null => None,
    Value::String(s) => Some(s),
    other => Some(other.to_string()),
  }))
}

fn default_error_name() -> String {
  "Error".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ErrorData {
  #[serde(default = "default_error_name")]
  pub name: String,
  #[serde(default)]
  pub message: String,
  #[serde(
    default,
    deserialize_with = "deserialize_optional_error_detail",
    skip_serializing_if = "Option::is_none"
  )]
  pub error: Option<String>,
}

impl ErrorData {
  pub fn from_philia_error(err: &PhiliaError) -> Self {
    let error = err.detail.as_ref().and_then(|v| {
      v.get("error")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned)
        .or_else(|| Some(v.to_string()))
    });
    Self {
      name: err.name.clone(),
      message: err.message.clone(),
      error,
    }
  }

  pub fn to_philia_error(&self) -> PhiliaError {
    let name = if self.name.is_empty() {
      "Error"
    } else {
      &self.name
    };
    let mut err = PhiliaError::new(name, &self.message);
    if let Some(detail) = &self.error {
      err = err.with_detail(Value::String(detail.clone()));
    }
    err
  }
}

#[derive(Debug, Clone, PartialEq)]
pub enum Frame {
  Request {
    id: String,
    name: String,
    data: Option<Value>,
  },
  Response {
    id: String,
    data: Option<Value>,
  },
  Async {
    id: String,
    time: Option<f64>,
  },
  Error {
    id: String,
    data: ErrorData,
  },
}

impl Frame {
  pub fn id(&self) -> &str {
    match self {
      Self::Request { id, .. }
      | Self::Response { id, .. }
      | Self::Async { id, .. }
      | Self::Error { id, .. } => id,
    }
  }

  pub fn code(&self) -> u8 {
    match self {
      Self::Request { .. } => STATUS_REQUEST,
      Self::Response { .. } => STATUS_RESPONSE,
      Self::Async { .. } => STATUS_ASYNC,
      Self::Error { .. } => STATUS_ERROR,
    }
  }

  pub fn is_terminal(&self) -> bool {
    matches!(self, Self::Response { .. } | Self::Error { .. })
  }
}

#[derive(Serialize, Deserialize)]
struct WireFrame {
  id: String,
  code: u8,
  #[serde(skip_serializing_if = "Option::is_none")]
  name: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  data: Option<FlexibleValue>,
  #[serde(skip_serializing_if = "Option::is_none")]
  time: Option<f64>,
}

impl Serialize for Frame {
  fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
    let wire = match self {
      Self::Request { id, name, data } => WireFrame {
        id: id.clone(),
        code: STATUS_REQUEST,
        name: Some(name.clone()),
        data: data.clone().map(FlexibleValue),
        time: None,
      },
      Self::Response { id, data } => WireFrame {
        id: id.clone(),
        code: STATUS_RESPONSE,
        name: None,
        data: data.clone().map(FlexibleValue),
        time: None,
      },
      Self::Async { id, time } => WireFrame {
        id: id.clone(),
        code: STATUS_ASYNC,
        name: None,
        data: None,
        time: *time,
      },
      Self::Error { id, data } => WireFrame {
        id: id.clone(),
        code: STATUS_ERROR,
        name: None,
        data: Some(FlexibleValue(
          serde_json::to_value(data).map_err(serde::ser::Error::custom)?,
        )),
        time: None,
      },
    };
    wire.serialize(serializer)
  }
}

impl<'de> Deserialize<'de> for Frame {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
    let wire = WireFrame::deserialize(deserializer)?;
    let wire_data = wire.data.map(|v| v.0);
    match wire.code {
      STATUS_REQUEST => {
        let name = wire
          .name
          .ok_or_else(|| serde::de::Error::missing_field("name"))?;
        Ok(Self::Request {
          id: wire.id,
          name,
          data: wire_data,
        })
      }
      STATUS_RESPONSE => Ok(Self::Response {
        id: wire.id,
        data: wire_data,
      }),
      STATUS_ASYNC => Ok(Self::Async {
        id: wire.id,
        time: wire.time,
      }),
      STATUS_ERROR => {
        let raw = wire_data.unwrap_or_else(|| serde_json::json!({}));
        let data: ErrorData = match raw {
          Value::String(msg) => ErrorData {
            name: "Error".to_string(),
            message: msg,
            error: None,
          },
          other => serde_json::from_value(other).unwrap_or_else(|e| ErrorData {
            name: "Error".to_string(),
            message: format!("Remote RPC error ({e})"),
            error: None,
          }),
        };
        Ok(Self::Error { id: wire.id, data })
      }
      other => Err(serde::de::Error::custom(format!(
        "unsupported frame code: {other}"
      ))),
    }
  }
}

pub fn disconnected_error(message: impl Into<String>) -> PhiliaError {
  PhiliaError::new("Error", message).with_detail(serde_json::json!({
      "code": "RPC_DISCONNECTED"
  }))
}

pub fn timeout_error(timeout: Duration) -> PhiliaError {
  PhiliaError::new("Error", "Waiting for message timed out").with_detail(serde_json::json!({
      "timeout": timeout.as_millis() as u64
  }))
}

pub fn check_meta_version(local: &MetaInfo, remote: &MetaInfo) -> Result<()> {
  if local.version != remote.version {
    return Err(PhiliaError::new(
      "ProtocolError",
      format!(
        "Unsupported protocol version: local={}, remote={}",
        local.version, remote.version
      ),
    ));
  }
  Ok(())
}
