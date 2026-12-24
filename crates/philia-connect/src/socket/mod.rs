pub mod address;
pub mod client;
pub mod framing;
pub mod server;

pub use address::{
  format_windows_named_pipe, normalize_lexical_path, normalize_windows_lexical_str,
  parse_tcp_address, resolve_ipc_path, resolve_windows_pipe_path, strip_ipc_uri_prefix,
};
pub use client::SocketClient;
pub use framing::{FrameDecoder, encode_framed, write_framed};
pub use server::SocketServer;
