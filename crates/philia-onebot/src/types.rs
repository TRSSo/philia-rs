//! OneBot v11 wire types for messages, actions, responses, and events.

use crate::cq::parse_cq_code;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

/// A single OneBot v11 message segment.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Ob11Segment {
    #[serde(rename = "type")]
    pub seg_type: String,
    #[serde(default)]
    pub data: Value,
}

impl Ob11Segment {
    pub fn new(seg_type: impl Into<String>, data: Value) -> Self {
        Self {
            seg_type: seg_type.into(),
            data,
        }
    }

    pub fn text(text: impl Into<String>) -> Self {
        Self::new("text", json!({ "text": text.into() }))
    }

    pub fn at(qq: impl Into<String>, name: Option<String>) -> Self {
        let mut data = Map::new();
        data.insert("qq".into(), Value::String(qq.into()));
        if let Some(n) = name {
            data.insert("name".into(), Value::String(n));
        }
        Self::new("at", Value::Object(data))
    }

    pub fn reply(id: impl Into<String>, text: Option<String>) -> Self {
        let mut data = Map::new();
        data.insert("id".into(), Value::String(id.into()));
        if let Some(t) = text {
            data.insert("text".into(), Value::String(t));
        }
        Self::new("reply", Value::Object(data))
    }

    pub fn file_like(seg_type: impl Into<String>, file: impl Into<String>) -> Self {
        Self::new(seg_type, json!({ "file": file.into() }))
    }

    pub fn data_str(&self, key: &str) -> Option<&str> {
        self.data.get(key).and_then(Value::as_str)
    }

    pub fn is_extend_type(seg_type: &str) -> bool {
        matches!(
            seg_type,
            "face" | "poke" | "share" | "music" | "xml" | "json"
        )
    }
}

/// OneBot v11 message payload: either a CQ code string or a segment array.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(untagged)]
pub enum Ob11Message {
    String(String),
    Array(Vec<Ob11Segment>),
}

impl Ob11Message {
    pub fn to_segments(&self) -> Vec<Ob11Segment> {
        match self {
            Self::String(s) => parse_cq_code(s),
            Self::Array(arr) => arr.clone(),
        }
    }
}

impl From<String> for Ob11Message {
    fn from(s: String) -> Self {
        Self::String(s)
    }
}

impl From<&str> for Ob11Message {
    fn from(s: &str) -> Self {
        Self::String(s.to_string())
    }
}

impl From<Vec<Ob11Segment>> for Ob11Message {
    fn from(arr: Vec<Ob11Segment>) -> Self {
        Self::Array(arr)
    }
}

/// OneBot v11 WebSocket action request.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Ob11ActionRequest {
    pub action: String,
    #[serde(default)]
    pub params: Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub echo: Option<Value>,
}

/// OneBot v11 WebSocket action response.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Ob11ActionResponse {
    pub status: String,
    pub retcode: i32,
    #[serde(default)]
    pub data: Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub wording: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub echo: Option<Value>,
}

impl Ob11ActionResponse {
    pub fn ok(data: Value, echo: Option<Value>) -> Self {
        Self {
            status: "ok".into(),
            retcode: 0,
            data,
            message: None,
            wording: None,
            echo,
        }
    }

    pub fn failed(retcode: i32, message: impl Into<String>, echo: Option<Value>) -> Self {
        let msg = message.into();
        Self {
            status: "failed".into(),
            retcode,
            data: Value::Null,
            message: Some(msg.clone()),
            wording: Some(msg),
            echo,
        }
    }

    pub fn is_ok(&self) -> bool {
        self.retcode == 0 || self.retcode == 1
    }
}

/// OneBot v11 private message sender metadata.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct Ob11Sender {
    pub user_id: i64,
    pub nickname: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub avatar: Option<String>,
    pub sex: String,
    pub age: i32,
}

/// OneBot v11 group message sender metadata.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct Ob11GroupSender {
    pub user_id: i64,
    pub nickname: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub avatar: Option<String>,
    pub card: String,
    pub area: String,
    pub level: String,
    pub role: String,
    pub title: String,
    pub sex: String,
    pub age: i32,
}

/// Build an OneBot v11 `meta_event` `lifecycle.connect` payload.
pub fn lifecycle_connect_event(self_id: i64, time: i64) -> Value {
    json!({
        "post_type": "meta_event",
        "meta_event_type": "lifecycle",
        "sub_type": "connect",
        "self_id": self_id,
        "time": time,
    })
}

/// Helper to read a string or integer field as `i64`.
pub fn value_as_i64(v: &Value) -> Option<i64> {
    v.as_i64()
        .or_else(|| v.as_u64().and_then(|u| i64::try_from(u).ok()))
        .or_else(|| v.as_str().and_then(|s| s.parse::<i64>().ok()))
}

/// Helper to read a string or integer field as `String`.
pub fn value_as_string(v: &Value) -> Option<String> {
    match v {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

/// Current UNIX timestamp in seconds.
pub fn now_unix_secs() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}
