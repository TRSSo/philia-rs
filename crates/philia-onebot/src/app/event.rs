//! OneBot v11 application-side event conversion from Philia events to OneBot v11 JSON.

use crate::app::message::philia_to_ob11;
use philia_protocol::{MemberRole, PhiliaEvent};
use philia_util::{PhiliaError, Result};
use serde_json::{Value, json};

fn role_str(role: Option<MemberRole>) -> &'static str {
    match role {
        Some(MemberRole::Owner) => "owner",
        Some(MemberRole::Admin) => "admin",
        Some(MemberRole::Member) | None => "member",
    }
}

fn parse_i64(s: &str) -> i64 {
    s.parse::<i64>().unwrap_or(0)
}

/// Convert a [`PhiliaEvent`] into an OneBot v11 event JSON object.
pub fn philia_to_ob11_event(self_id: i64, event: &PhiliaEvent) -> Result<Value> {
    match event.event_type.as_str() {
        "message" | "message_sent" => Ok(convert_message_event(self_id, event)),
        "notice" => convert_notice_event(self_id, event),
        "request" => Ok(convert_request_event(self_id, event)),
        other => Err(PhiliaError::msg(format!("不支持的 Philia 事件: {other}"))),
    }
}

fn convert_message_event(self_id: i64, event: &PhiliaEvent) -> Value {
    let segs = event.message.as_deref().unwrap_or(&[]);
    let (ob_segs, summary) = philia_to_ob11(segs);
    let user_id = parse_i64(&event.user.id);
    let message_id = parse_i64(&event.id);
    let raw_message = event.summary.clone().unwrap_or(summary);
    let post_type = event.event_type.as_str();

    if event.scene == "group" {
        let group_id = event.group.as_ref().map(|g| parse_i64(&g.id)).unwrap_or(0);
        let member = event.member.as_ref();
        let card = member
            .map(|m| {
                if m.card.is_empty() {
                    m.name.clone()
                } else {
                    m.card.clone()
                }
            })
            .unwrap_or_else(|| event.user.name.clone());
        let nickname = member
            .map(|m| m.name.clone())
            .unwrap_or_else(|| event.user.name.clone());
        let role = role_str(member.and_then(|m| m.role));
        let title = member.and_then(|m| m.title.clone()).unwrap_or_default();
        json!({
            "post_type": post_type,
            "message_type": "group",
            "sub_type": "normal",
            "self_id": self_id,
            "message_id": message_id,
            "user_id": user_id,
            "group_id": group_id,
            "message": ob_segs,
            "raw_message": raw_message,
            "time": event.time,
            "font": 0,
            "sender": {
                "user_id": user_id,
                "nickname": nickname,
                "card": card,
                "area": "",
                "level": "",
                "role": role,
                "title": title,
                "sex": "unknown",
                "age": 0,
            }
        })
    } else {
        json!({
            "post_type": post_type,
            "message_type": "private",
            "sub_type": "friend",
            "self_id": self_id,
            "message_id": message_id,
            "user_id": user_id,
            "target_id": user_id,
            "message": ob_segs,
            "raw_message": raw_message,
            "time": event.time,
            "font": 0,
            "sender": {
                "user_id": user_id,
                "nickname": event.user.name,
                "sex": "unknown",
                "age": 0,
            }
        })
    }
}

fn convert_notice_event(self_id: i64, event: &PhiliaEvent) -> Result<Value> {
    let user_id = parse_i64(&event.user.id);
    let group_id = event.group.as_ref().map(|g| parse_i64(&g.id)).unwrap_or(0);
    let operator_id = event
        .operator
        .as_ref()
        .map(|o| parse_i64(&o.id))
        .unwrap_or(user_id);
    let target_id = event
        .target
        .as_ref()
        .map(|t| parse_i64(&t.id))
        .unwrap_or(user_id);
    let message_id = event.message_id.as_deref().map(parse_i64).unwrap_or(0);

    match event.scene.as_str() {
        "user_message_recall" => Ok(json!({
            "post_type": "notice",
            "notice_type": "friend_recall",
            "self_id": self_id,
            "time": event.time,
            "user_id": user_id,
            "message_id": message_id,
        })),
        "group_message_recall" => Ok(json!({
            "post_type": "notice",
            "notice_type": "group_recall",
            "self_id": self_id,
            "time": event.time,
            "user_id": target_id,
            "group_id": group_id,
            "operator_id": operator_id,
            "message_id": message_id,
        })),
        "user_poke" | "group_poke" | "poke" => {
            let mut obj = json!({
                "post_type": "notice",
                "notice_type": "notify",
                "sub_type": "poke",
                "self_id": self_id,
                "time": event.time,
                "user_id": user_id,
                "target_id": target_id,
            });
            if group_id != 0 {
                obj["group_id"] = json!(group_id);
            }
            Ok(obj)
        }
        "group_member_add" | "group_increase" => Ok(json!({
            "post_type": "notice",
            "notice_type": "group_increase",
            "sub_type": event.state.as_deref().unwrap_or("approve"),
            "self_id": self_id,
            "time": event.time,
            "group_id": group_id,
            "operator_id": operator_id,
            "user_id": user_id,
        })),
        "group_member_del" | "group_decrease" => Ok(json!({
            "post_type": "notice",
            "notice_type": "group_decrease",
            "sub_type": event.state.as_deref().unwrap_or("leave"),
            "self_id": self_id,
            "time": event.time,
            "group_id": group_id,
            "operator_id": operator_id,
            "user_id": user_id,
        })),
        "group_file_upload" | "group_upload" => {
            let file = event.file.as_ref();
            Ok(json!({
                "post_type": "notice",
                "notice_type": "group_upload",
                "self_id": self_id,
                "time": event.time,
                "group_id": group_id,
                "user_id": user_id,
                "file": {
                    "id": file.and_then(|f| f.id.clone()).unwrap_or_default(),
                    "name": file.map(|f| f.name.clone()).unwrap_or_default(),
                    "size": file.and_then(|f| f.size).unwrap_or(0),
                    "busid": 0,
                }
            }))
        }
        "group_essence" | "essence" => Ok(json!({
            "post_type": "notice",
            "notice_type": "essence",
            "sub_type": event.state.as_deref().unwrap_or("add"),
            "self_id": self_id,
            "time": event.time,
            "group_id": group_id,
            "sender_id": target_id,
            "operator_id": operator_id,
            "message_id": message_id,
        })),
        "group_message_reaction" | "message_reaction" => {
            let emoji_id = event
                .reaction
                .as_ref()
                .map(|r| r.id.clone())
                .unwrap_or_default();
            let is_add = event.state.as_deref() != Some("remove");
            Ok(json!({
                "post_type": "notice",
                "notice_type": "group_msg_emoji_like",
                "self_id": self_id,
                "time": event.time,
                "group_id": group_id,
                "user_id": user_id,
                "message_id": message_id,
                "is_add": is_add,
                "likes": [{ "emoji_id": emoji_id, "count": 1 }],
            }))
        }
        other => Err(PhiliaError::msg(format!(
            "不支持的 Philia 通知事件: {other}"
        ))),
    }
}

fn convert_request_event(self_id: i64, event: &PhiliaEvent) -> Value {
    let user_id = parse_i64(&event.user.id);
    let comment = event.reason.as_deref().unwrap_or("");
    if event.scene == "user_add" {
        json!({
            "post_type": "request",
            "request_type": "friend",
            "self_id": self_id,
            "time": event.time,
            "user_id": user_id,
            "comment": comment,
            "flag": event.id,
        })
    } else {
        let group_id = event.group.as_ref().map(|g| parse_i64(&g.id)).unwrap_or(0);
        let sub_type = if event.scene == "group_invite" {
            "invite"
        } else {
            "add"
        };
        json!({
            "post_type": "request",
            "request_type": "group",
            "sub_type": sub_type,
            "self_id": self_id,
            "time": event.time,
            "group_id": group_id,
            "user_id": user_id,
            "comment": comment,
            "flag": event.id,
        })
    }
}
