//! OneBot v11 application and implementation protocol support for Philia.

pub mod app;
pub mod cq;
pub mod impl_side;
pub mod types;

pub use app::{OneBotAppProtocol, OneBotAppServer, OneBotAppWsClient};
pub use cq::{escape_cq_param, escape_cq_text, format_cq_code, parse_cq_code, unescape_cq};
pub use impl_side::{OneBotImplApi, OneBotImplServer, OneBotImplWsClient, OneBotTransport};
pub use types::{
    Ob11ActionRequest, Ob11ActionResponse, Ob11GroupSender, Ob11Message, Ob11Segment, Ob11Sender,
};
