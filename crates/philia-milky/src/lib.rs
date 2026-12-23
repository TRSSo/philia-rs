//! Milky 1.3 protocol implementation and converters for Philia.

pub mod api;
pub mod client;
pub mod common;
pub mod event;
pub mod message;
pub mod types;

pub use api::{MilkyApiConverter, MilkyTransport};
pub use client::MilkyHttpWsClient;
pub use common::{
    FileScene, MessageScene, RequestScene, decode_file_id, decode_message_id, decode_request_id,
    encode_file_id, encode_message_id, encode_request_id,
};
pub use event::MilkyEventConverter;
pub use message::{
    FileHandler, IncomingConversion, OutgoingConversion, milky_to_philia, philia_to_milky,
    resolve_file_uri,
};
pub use types::{
    ApiResponse, INCOMING_EXTEND_TYPES, IncomingForwardedMessage, IncomingMessage, IncomingSegment,
    MilkyEvent, MilkyGroup, MilkyGroupAnnouncement, MilkyGroupMember, MilkyUser,
    OUTGOING_EXTEND_TYPES, OutgoingSegment,
};
