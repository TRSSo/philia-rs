//! OneBot v11 application bridge (exposes OneBot v11 WS interface backed by `PhiliaApi`).

pub mod api;
pub mod event;
pub mod message;
pub mod protocol;
pub mod ws;

pub use api::{ActionError, handle_action};
pub use event::philia_to_ob11_event;
pub use message::{ob11_segments_to_philia, ob11_to_philia, philia_to_ob11};
pub use protocol::OneBotAppProtocol;
pub use ws::{OneBotAppServer, OneBotAppWsClient};
