//! OneBot v11 implementation bridge (connects to OneBot v11 implementations and provides `PhiliaApi`).

pub mod api;
pub mod client;
pub mod event;
pub mod message;
pub mod server;
pub mod transport;

pub use api::OneBotImplApi;
pub use client::OneBotImplWsClient;
pub use event::ob11_to_philia_event;
pub use message::{ob11_to_philia, philia_to_ob11};
pub use server::OneBotImplServer;
pub use transport::{DEFAULT_TIMEOUT, OneBotTransport, WsSession};
