use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use philia_util::{PhiliaError, Result};
use serde::{Deserialize, Serialize};

/// Milky message scene discriminant matching TypeScript `MessageScene`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
#[repr(u8)]
pub enum MessageScene {
    Friend = 0,
    Group = 1,
    Temp = 2,
}

impl MessageScene {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Friend => "friend",
            Self::Group => "group",
            Self::Temp => "temp",
        }
    }

    pub fn from_byte(b: u8) -> Result<Self> {
        match b {
            0 => Ok(Self::Friend),
            1 => Ok(Self::Group),
            2 => Ok(Self::Temp),
            other => Err(PhiliaError::msg(format!(
                "invalid message scene byte: {other}"
            ))),
        }
    }

    pub fn parse(s: &str) -> Result<Self> {
        match s {
            "friend" => Ok(Self::Friend),
            "group" => Ok(Self::Group),
            "temp" => Ok(Self::Temp),
            other => Err(PhiliaError::msg(format!("invalid message scene: {other}"))),
        }
    }
}

/// Encodes `(message_scene, peer_id, message_seq)` into a 9-byte big-endian base64url string.
pub fn encode_message_id(message_scene: MessageScene, peer_id: u32, message_seq: u32) -> String {
    let mut buf = [0u8; 9];
    buf[0] = message_scene as u8;
    buf[1..5].copy_from_slice(&peer_id.to_be_bytes());
    buf[5..9].copy_from_slice(&message_seq.to_be_bytes());
    URL_SAFE_NO_PAD.encode(buf)
}

/// Decodes a base64url message ID back into `(message_scene, peer_id, message_seq)`.
pub fn decode_message_id(id: &str) -> Result<(MessageScene, u32, u32)> {
    let bytes = URL_SAFE_NO_PAD
        .decode(id.as_bytes())
        .or_else(|_| base64::engine::general_purpose::URL_SAFE.decode(id.as_bytes()))
        .map_err(|e| PhiliaError::msg(format!("invalid message id '{id}': {e}")))?;
    if bytes.len() < 9 {
        return Err(PhiliaError::msg(format!(
            "invalid message id '{id}': expected at least 9 bytes, got {}",
            bytes.len()
        )));
    }
    let scene = MessageScene::from_byte(bytes[0])?;
    let peer_id = u32::from_be_bytes([bytes[1], bytes[2], bytes[3], bytes[4]]);
    let message_seq = u32::from_be_bytes([bytes[5], bytes[6], bytes[7], bytes[8]]);
    Ok((scene, peer_id, message_seq))
}

/// Milky file scene discriminant matching TypeScript `FileScene`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[repr(u8)]
pub enum FileScene {
    Resource = 0,
    Private = 1,
    Group = 2,
}

impl FileScene {
    pub fn from_byte(b: u8) -> Result<Self> {
        match b {
            0 => Ok(Self::Resource),
            1 => Ok(Self::Private),
            2 => Ok(Self::Group),
            other => Err(PhiliaError::msg(format!(
                "invalid file scene byte: {other}"
            ))),
        }
    }
}

/// Encodes `(scene, id, peer_id)` into `<base64url-prefix>|<id>`.
pub fn encode_file_id(scene: FileScene, id: &str, peer_id: Option<u32>) -> String {
    let prefix = match scene {
        FileScene::Resource => URL_SAFE_NO_PAD.encode([scene as u8]),
        FileScene::Private | FileScene::Group => {
            let mut buf = [0u8; 5];
            buf[0] = scene as u8;
            buf[1..5].copy_from_slice(&peer_id.unwrap_or(0).to_be_bytes());
            URL_SAFE_NO_PAD.encode(buf)
        }
    };
    format!("{prefix}|{id}")
}

/// Decodes a file ID into `(scene, id, peer_id)`.
/// Plain IDs without a valid base64url prefix fall back to `FileScene::Resource`.
pub fn decode_file_id(file_id: &str) -> (FileScene, String, Option<u32>) {
    if let Some((prefix, rest)) = file_id.split_once('|')
        && !prefix.is_empty()
        && prefix
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
        && let Ok(bytes) = URL_SAFE_NO_PAD.decode(prefix.as_bytes())
        && !bytes.is_empty()
        && let Ok(scene) = FileScene::from_byte(bytes[0])
    {
        if scene == FileScene::Resource {
            return (scene, rest.to_string(), None);
        }
        if bytes.len() >= 5 {
            let peer_id = u32::from_be_bytes([bytes[1], bytes[2], bytes[3], bytes[4]]);
            return (scene, rest.to_string(), Some(peer_id));
        }
    }
    (FileScene::Resource, file_id.to_string(), None)
}

/// Milky request scene discriminant matching TypeScript `RequestScene`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[repr(u8)]
pub enum RequestScene {
    Friend = 0,
    Group = 1,
    GroupInvitation = 2,
}

impl RequestScene {
    pub fn from_u8(v: u8) -> Result<Self> {
        match v {
            0 => Ok(Self::Friend),
            1 => Ok(Self::Group),
            2 => Ok(Self::GroupInvitation),
            other => Err(PhiliaError::msg(format!("invalid request scene: {other}"))),
        }
    }
}

/// Encodes `(scene, id)` into `<scene>|<id>`.
pub fn encode_request_id(scene: RequestScene, id: &str) -> String {
    format!("{}|{id}", scene as u8)
}

/// Decodes `<scene>|<id>` into `(scene, id)`.
pub fn decode_request_id(id: &str) -> Result<(RequestScene, String)> {
    let Some((prefix, rest)) = id.split_once('|') else {
        return Err(PhiliaError::msg(format!("cannot parse request id: {id}")));
    };
    if prefix.is_empty() || !prefix.bytes().all(|b| b.is_ascii_digit()) {
        return Err(PhiliaError::msg(format!("cannot parse request id: {id}")));
    }
    let scene_num: u8 = prefix
        .parse()
        .map_err(|_| PhiliaError::msg(format!("cannot parse request id: {id}")))?;
    let scene = RequestScene::from_u8(scene_num)?;
    Ok((scene, rest.to_string()))
}
