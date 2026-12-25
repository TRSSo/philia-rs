pub mod address;
pub mod client;
pub mod framing;
pub mod server;

#[cfg(unix)]
pub use address::{
  MAX_UNIX_SOCKET_PATH_LEN, canonicalize_existing_ancestor, resolve_unix_socket_path,
  unix_socket_bind_path,
};
pub use address::{
  decode_ipc_uri_str, format_windows_named_pipe, has_unix_uri_scheme, normalize_lexical_path,
  normalize_windows_lexical_str, parse_tcp_address, resolve_ipc_path, resolve_windows_pipe_path,
  strip_ipc_uri_prefix,
};
pub use client::SocketClient;
pub use framing::{FrameDecoder, encode_framed, write_framed};
pub use server::SocketServer;
