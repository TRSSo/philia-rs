use serde::{Deserialize, Serialize};
use serde_json::Value;

/// HTTP API response envelope returned by Milky 1.3 servers.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiResponse {
    pub status: String,
    pub retcode: i64,
    #[serde(default)]
    pub data: Option<Value>,
    #[serde(default)]
    pub message: Option<String>,
}

/// Milky user struct.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct MilkyUser {
    pub user_id: u64,
    #[serde(default)]
    pub nickname: String,
    #[serde(default)]
    pub sex: Option<String>,
    #[serde(default)]
    pub qid: Option<String>,
    #[serde(default)]
    pub remark: Option<String>,
}

/// Milky group struct.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct MilkyGroup {
    pub group_id: u64,
    #[serde(default)]
    pub group_name: Option<String>,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub member_count: Option<u32>,
    #[serde(default)]
    pub max_member_count: Option<u32>,
    #[serde(default)]
    pub remark: Option<String>,
    #[serde(default)]
    pub created_time: Option<i64>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub question: Option<String>,
    #[serde(default)]
    pub announcement: Option<String>,
}

impl MilkyGroup {
    pub fn display_name(&self) -> String {
        self.group_name
            .clone()
            .or_else(|| self.name.clone())
            .unwrap_or_default()
    }
}

/// Milky group member struct.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct MilkyGroupMember {
    pub user_id: u64,
    pub group_id: u64,
    #[serde(default)]
    pub nickname: String,
    #[serde(default)]
    pub sex: Option<String>,
    #[serde(default)]
    pub card: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub level: u32,
    #[serde(default)]
    pub role: Option<String>,
    #[serde(default)]
    pub join_time: i64,
    #[serde(default)]
    pub last_sent_time: i64,
    #[serde(default)]
    pub shut_up_end_time: i64,
}

/// Milky incoming segment types.
pub const INCOMING_EXTEND_TYPES: &[&str] = &[
    "face",
    "forward",
    "market_face",
    "light_app",
    "xml",
    "markdown",
];

/// Milky outgoing extend segment types allowed in `Extend { extend: "Milky.*", .. }`.
pub const OUTGOING_EXTEND_TYPES: &[&str] = &["face", "markdown"];

/// Typed representation of Milky 1.3 incoming message segments.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "type", content = "data", rename_all = "snake_case")]
pub enum IncomingSegment {
    Text {
        text: String,
    },
    Mention {
        user_id: u64,
        #[serde(default)]
        name: Option<String>,
    },
    MentionAll {},
    Face {
        face_id: String,
        #[serde(default)]
        is_large: Option<bool>,
    },
    Reply {
        message_seq: u32,
        #[serde(default)]
        sender_id: Option<u64>,
        #[serde(default)]
        sender_name: Option<String>,
        #[serde(default)]
        time: Option<i64>,
        #[serde(default)]
        segments: Option<Vec<Value>>,
    },
    Image {
        resource_id: String,
        #[serde(default)]
        temp_url: String,
        #[serde(default)]
        width: u32,
        #[serde(default)]
        height: u32,
        #[serde(default)]
        summary: String,
        #[serde(default)]
        sub_type: String,
    },
    Record {
        resource_id: String,
        #[serde(default)]
        temp_url: String,
        #[serde(default)]
        duration: u32,
    },
    Video {
        resource_id: String,
        #[serde(default)]
        temp_url: String,
        #[serde(default)]
        width: u32,
        #[serde(default)]
        height: u32,
        #[serde(default)]
        duration: u32,
    },
    File {
        file_id: String,
        file_name: String,
        file_size: u64,
        #[serde(default)]
        file_hash: Option<String>,
    },
    Forward {
        forward_id: String,
        #[serde(default)]
        title: String,
        #[serde(default)]
        preview: Vec<String>,
        #[serde(default)]
        summary: String,
    },
    MarketFace {
        emoji_package_id: u64,
        emoji_id: String,
        key: String,
        #[serde(default)]
        summary: String,
        #[serde(default)]
        url: String,
    },
    LightApp {
        app_name: String,
        json_payload: String,
    },
    Xml {
        service_id: i64,
        xml_payload: String,
    },
    Markdown {
        content: String,
    },
}

/// Typed representation of Milky 1.3 outgoing message segments.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "type", content = "data", rename_all = "snake_case")]
pub enum OutgoingSegment {
    Text {
        text: String,
    },
    Mention {
        user_id: u64,
    },
    MentionAll {},
    Face {
        face_id: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        is_large: Option<bool>,
    },
    Reply {
        message_seq: u32,
    },
    Image {
        uri: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        summary: Option<String>,
        sub_type: String,
    },
    Record {
        uri: String,
    },
    Video {
        uri: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        thumb_uri: Option<String>,
    },
    Forward {
        messages: Vec<Value>,
        #[serde(skip_serializing_if = "Option::is_none")]
        title: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        preview: Option<Vec<String>>,
        #[serde(skip_serializing_if = "Option::is_none")]
        summary: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        prompt: Option<String>,
    },
    LightApp {
        json_payload: String,
    },
    Markdown {
        content: String,
    },
}

/// Milky 1.3 incoming message struct.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct IncomingMessage {
    pub message_scene: String,
    pub peer_id: u64,
    pub message_seq: u32,
    pub sender_id: u64,
    pub time: i64,
    #[serde(default)]
    pub segments: Vec<Value>,
    #[serde(default)]
    pub friend: Option<MilkyUser>,
    #[serde(default)]
    pub group: Option<MilkyGroup>,
    #[serde(default)]
    pub group_member: Option<MilkyGroupMember>,
}

/// Milky 1.3 incoming forwarded message struct.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct IncomingForwardedMessage {
    #[serde(default)]
    pub message_seq: Option<u32>,
    #[serde(default)]
    pub sender_name: Option<String>,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub avatar_url: Option<String>,
    #[serde(default)]
    pub time: i64,
    #[serde(default)]
    pub segments: Vec<Value>,
}

impl IncomingForwardedMessage {
    pub fn display_name(&self) -> String {
        self.sender_name
            .clone()
            .or_else(|| self.name.clone())
            .unwrap_or_default()
    }
}

/// Milky 1.3 raw event envelope.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct MilkyEvent {
    pub time: i64,
    #[serde(default)]
    pub self_id: u64,
    pub event_type: String,
    #[serde(default)]
    pub data: Value,
}

/// Milky 1.3 group announcement struct.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct MilkyGroupAnnouncement {
    pub group_id: u64,
    pub announcement_id: String,
    pub user_id: u64,
    pub time: i64,
    pub content: String,
    #[serde(default)]
    pub image_url: Option<String>,
}
