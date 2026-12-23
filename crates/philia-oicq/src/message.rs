//! OICQ / ICQQ deserialized message types (`PrivateMessage`, `GroupMessage`).

use crate::converter::philia_to_oicq_detailed;
use crate::elements::{OicqElement, segment};
use philia_protocol::{MemberRole, PhiliaApi, PhiliaEvent, SendMsgResponse};
use serde::{Deserialize, Serialize};
use std::fmt;

/// Return value from sending a message.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct MessageRet {
    pub message_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub file_id: Option<Vec<String>>,
    pub seq: i64,
    pub rand: i64,
    pub time: i64,
}

impl From<SendMsgResponse> for MessageRet {
    fn from(res: SendMsgResponse) -> Self {
        let seq = res
            .raw
            .as_ref()
            .and_then(|r| r.get("seq"))
            .and_then(|v| v.as_i64())
            .unwrap_or(0);
        let rand = res
            .raw
            .as_ref()
            .and_then(|r| r.get("rand"))
            .and_then(|v| v.as_i64())
            .unwrap_or(0);
        Self {
            message_id: res.id,
            file_id: res.file_id,
            seq,
            rand,
            time: res.time,
        }
    }
}

/// Sender information attached to an OICQ message.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct SenderInfo {
    pub user_id: String,
    pub nickname: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub group_id: Option<String>,
    pub card: String,
    pub role: String,
    pub title: String,
}

/// Deserialized private message.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct PrivateMessage {
    pub post_type: String,
    pub message_type: String,
    pub sub_type: String,
    pub message_id: String,
    pub time: i64,
    pub seq: i64,
    pub rand: i64,
    pub font: String,
    pub user_id: String,
    pub from_id: String,
    pub to_id: String,
    pub sender: SenderInfo,
    pub message: Vec<OicqElement>,
    pub raw_message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source: Option<OicqElement>,
}

impl PrivateMessage {
    pub async fn deserialize(
        event: &PhiliaEvent,
        self_uin: &str,
        api: Option<&dyn PhiliaApi>,
    ) -> Self {
        let segs = event.message.as_deref().unwrap_or(&[]);
        let converted = philia_to_oicq_detailed(api, self_uin, segs).await;
        let is_self = event.is_self.unwrap_or(false);
        let from_id = if is_self {
            self_uin.to_string()
        } else {
            event.user.id.clone()
        };
        let to_id = if is_self {
            event.user.id.clone()
        } else {
            self_uin.to_string()
        };
        let seq = extract_seq(event);
        let rand = extract_rand(event);
        let font = extract_font(event);
        let raw_message = event
            .summary
            .clone()
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| converted.brief.clone());
        let sender = SenderInfo {
            user_id: event.user.id.clone(),
            nickname: event.user.name.clone(),
            group_id: None,
            card: String::new(),
            role: "member".to_string(),
            title: String::new(),
        };
        Self {
            post_type: "message".to_string(),
            message_type: "private".to_string(),
            sub_type: "friend".to_string(),
            message_id: event.id.clone(),
            time: event.time,
            seq,
            rand,
            font,
            user_id: event.user.id.clone(),
            from_id,
            to_id,
            sender,
            message: converted.elements,
            raw_message,
            source: converted.source,
        }
    }

    pub fn nickname(&self) -> &str {
        if !self.sender.card.is_empty() {
            &self.sender.card
        } else {
            &self.sender.nickname
        }
    }

    pub fn to_cqcode(&self) -> String {
        format_message_cqcode(self.source.as_ref(), &self.message)
    }
}

impl fmt::Display for PrivateMessage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.raw_message)
    }
}

/// Deserialized group message with accurately computed `atme` and `atall`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct GroupMessage {
    pub post_type: String,
    pub message_type: String,
    pub sub_type: String,
    pub message_id: String,
    pub time: i64,
    pub seq: i64,
    pub rand: i64,
    pub font: String,
    pub group_id: String,
    pub group_name: String,
    pub user_id: String,
    pub sender: SenderInfo,
    pub message: Vec<OicqElement>,
    pub raw_message: String,
    pub atme: bool,
    pub atall: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source: Option<OicqElement>,
}

impl GroupMessage {
    pub async fn deserialize(
        event: &PhiliaEvent,
        self_uin: &str,
        api: Option<&dyn PhiliaApi>,
    ) -> Self {
        let segs = event.message.as_deref().unwrap_or(&[]);
        let converted = philia_to_oicq_detailed(api, self_uin, segs).await;
        let group_id = event
            .group
            .as_ref()
            .map(|g| g.id.clone())
            .unwrap_or_default();
        let group_name = event
            .group
            .as_ref()
            .map(|g| g.name.clone())
            .unwrap_or_default();
        let seq = extract_seq(event);
        let rand = extract_rand(event);
        let font = extract_font(event);
        let raw_message = event
            .summary
            .clone()
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| converted.brief.clone());
        let (card, role, title) = match &event.member {
            Some(m) => {
                let role_str = match m.role {
                    Some(MemberRole::Owner) => "owner",
                    Some(MemberRole::Admin) => "admin",
                    _ => "member",
                };
                (
                    m.card.clone(),
                    role_str.to_string(),
                    m.title.clone().unwrap_or_default(),
                )
            }
            None => (String::new(), "member".to_string(), String::new()),
        };
        let sender = SenderInfo {
            user_id: event.user.id.clone(),
            nickname: event.user.name.clone(),
            group_id: Some(group_id.clone()),
            card,
            role,
            title,
        };
        Self {
            post_type: "message".to_string(),
            message_type: "group".to_string(),
            sub_type: "normal".to_string(),
            message_id: event.id.clone(),
            time: event.time,
            seq,
            rand,
            font,
            group_id,
            group_name,
            user_id: event.user.id.clone(),
            sender,
            message: converted.elements,
            raw_message,
            atme: converted.atme,
            atall: converted.atall,
            source: converted.source,
        }
    }

    pub fn nickname(&self) -> &str {
        if !self.sender.card.is_empty() {
            &self.sender.card
        } else {
            &self.sender.nickname
        }
    }

    pub fn to_cqcode(&self) -> String {
        format_message_cqcode(self.source.as_ref(), &self.message)
    }
}

impl fmt::Display for GroupMessage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.raw_message)
    }
}

/// Either a private or group message.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(untagged)]
pub enum OicqMessage {
    Group(GroupMessage),
    Private(PrivateMessage),
}

impl OicqMessage {
    pub async fn deserialize(
        event: &PhiliaEvent,
        self_uin: &str,
        api: Option<&dyn PhiliaApi>,
    ) -> Self {
        if event.scene == "group" {
            Self::Group(GroupMessage::deserialize(event, self_uin, api).await)
        } else {
            Self::Private(PrivateMessage::deserialize(event, self_uin, api).await)
        }
    }
}

fn format_message_cqcode(source: Option<&OicqElement>, elements: &[OicqElement]) -> String {
    let mut out = String::new();
    if let Some(OicqElement::Quote { message_id, .. }) = source {
        out.push_str(&format!("[CQ:reply,id={message_id}]"));
    }
    out.push_str(&segment::to_cqcode(elements));
    out
}

pub(crate) fn extract_seq(event: &PhiliaEvent) -> i64 {
    event
        .raw
        .as_ref()
        .and_then(|r| r.get("seq"))
        .and_then(|v| v.as_i64())
        .unwrap_or(0)
}

pub(crate) fn extract_rand(event: &PhiliaEvent) -> i64 {
    event
        .raw
        .as_ref()
        .and_then(|r| r.get("rand"))
        .and_then(|v| v.as_i64())
        .unwrap_or(0)
}

fn extract_font(event: &PhiliaEvent) -> String {
    event
        .raw
        .as_ref()
        .and_then(|r| r.get("font"))
        .and_then(|v| v.as_str())
        .unwrap_or("unknown")
        .to_string()
}
