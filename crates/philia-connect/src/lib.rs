pub mod client;
pub mod encoder;
pub mod handle;
pub mod http;
pub mod protocol;
pub mod socket;
pub mod websocket;

use async_trait::async_trait;
use philia_util::Result;
use serde_json::Value;

pub use client::{RpcSession, SessionEndpoint};
pub use encoder::{Codec, Encoder, EncodersConfig, FlexibleValue, Transform};
pub use handle::{
  CacheState, DEFAULT_ASYNC_THRESHOLD, DefaultHandlerFn, HandleMap, HandlerFn, ReplyCache,
};
pub use http::{HttpRpcClient, HttpRpcServer, SseEvent};
pub use protocol::{
  ConnectOptions, ErrorData, Frame, FrameDirection, FrameObserver, LifecycleCallback, MetaInfo,
  PROTOCOL_VERSION, STATUS_ASYNC, STATUS_ERROR, STATUS_REQUEST, STATUS_RESPONSE, TimeoutConfig,
  constant_time_eq, hmac_sha256_hex, process_boot_id, redact_query_token,
};
pub use socket::{FrameDecoder, SocketClient, SocketServer, parse_tcp_address, resolve_ipc_path};
pub use websocket::{WsClient, WsServer};

#[async_trait]
pub trait RpcEndpoint: Send + Sync {
  fn id(&self) -> &str;
  fn is_open(&self) -> bool;
  fn supports_reverse_rpc(&self) -> bool {
    true
  }
  fn remote_name(&self) -> Option<String> {
    None
  }
  fn remote_id(&self) -> Option<String> {
    None
  }
  async fn request_raw(&self, method: &str, params: Value) -> Result<Value>;
}
