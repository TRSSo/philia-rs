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
    let card = event
      .sender_card()
      .map(ToOwned::to_owned)
      .or_else(|| member.map(|m| m.name.clone()))
      .unwrap_or_else(|| event.user.name.clone());
    let nickname = member
      .map(|m| m.name.clone())
      .filter(|s| !s.is_empty())
      .unwrap_or_else(|| event.user.name.clone());
    let role = member
      .and_then(|m| m.role)
      .map(|r| role_str(Some(r)))
      .or_else(|| event.user.extra.get("role").and_then(Value::as_str))
      .unwrap_or("member");
    let title = member
      .and_then(|m| m.title.clone())
      .or_else(|| {
        event
          .user
          .extra
          .get("title")
          .and_then(Value::as_str)
          .map(ToOwned::to_owned)
      })
      .unwrap_or_default();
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
    "group_essence" | "essence" | "group_essence_message_add" | "group_essence_message_del" => {
      let sub_type = match event.scene.as_str() {
        "group_essence_message_add" => "add",
        "group_essence_message_del" => "delete",
        _ => event.state.as_deref().unwrap_or("add"),
      };
      Ok(json!({
          "post_type": "notice",
          "notice_type": "essence",
          "sub_type": sub_type,
          "self_id": self_id,
          "time": event.time,
          "group_id": group_id,
          "sender_id": target_id,
          "operator_id": operator_id,
          "message_id": message_id,
      }))
    }
    "group_message_reaction"
    | "message_reaction"
    | "group_message_reaction_add"
    | "group_message_reaction_del"
    | "user_message_reaction_add"
    | "user_message_reaction_del" => {
      let emoji_id = event
        .reaction
        .as_ref()
        .map(|r| r.id.clone())
        .unwrap_or_default();
      let is_add = match event.scene.as_str() {
        "group_message_reaction_del" | "user_message_reaction_del" => false,
        "group_message_reaction_add" | "user_message_reaction_add" => true,
        _ => event.state.as_deref() != Some("remove") && event.state.as_deref() != Some("del"),
      };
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
    "group_admin_change" => {
      let sub_type = match event.state.as_deref() {
        Some("unset") | Some("member") | Some("remove") => "unset",
        _ => "set",
      };
      Ok(json!({
          "post_type": "notice",
          "notice_type": "group_admin",
          "sub_type": sub_type,
          "self_id": self_id,
          "time": event.time,
          "group_id": group_id,
          "user_id": target_id,
      }))
    }
    "group_ban" => {
      let duration = event
        .change
        .as_ref()
        .and_then(|c| c.get("mute_time").or_else(|| c.get("duration")))
        .and_then(Value::as_i64)
        .unwrap_or_else(|| {
          if event.state.as_deref() == Some("lift_ban") {
            0
          } else {
            60
          }
        });
      let sub_type =
        event
          .state
          .as_deref()
          .unwrap_or(if duration > 0 { "ban" } else { "lift_ban" });
      Ok(json!({
          "post_type": "notice",
          "notice_type": "group_ban",
          "sub_type": sub_type,
          "self_id": self_id,
          "time": event.time,
          "group_id": group_id,
          "operator_id": operator_id,
          "user_id": target_id,
          "duration": duration,
      }))
    }
    "group_member_info" => {
      if let Some(change) = event.change.as_ref() {
        if let Some(role) = change.get("role").and_then(Value::as_str) {
          let sub_type = if role == "admin" || role == "owner" {
            "set"
          } else {
            "unset"
          };
          return Ok(json!({
              "post_type": "notice",
              "notice_type": "group_admin",
              "sub_type": sub_type,
              "self_id": self_id,
              "time": event.time,
              "group_id": group_id,
              "user_id": target_id,
          }));
        }
        if let Some(mute_time) = change.get("mute_time").and_then(Value::as_i64) {
          let now = event.time;
          let duration = if mute_time <= 0 {
            0
          } else if mute_time > now {
            mute_time - now
          } else {
            mute_time
          };
          let sub_type = if duration > 0 { "ban" } else { "lift_ban" };
          return Ok(json!({
              "post_type": "notice",
              "notice_type": "group_ban",
              "sub_type": sub_type,
              "self_id": self_id,
              "time": event.time,
              "group_id": group_id,
              "operator_id": operator_id,
              "user_id": target_id,
              "duration": duration,
          }));
        }
      }
      Err(PhiliaError::msg(
        "不支持的 Philia 群成员变更通知: group_member_info",
      ))
    }
    "group_info" => {
      if let Some(whole_mute) = event
        .change
        .as_ref()
        .and_then(|c| c.get("whole_mute"))
        .and_then(Value::as_bool)
      {
        return Ok(json!({
            "post_type": "notice",
            "notice_type": "group_ban",
            "sub_type": if whole_mute { "ban" } else { "lift_ban" },
            "self_id": self_id,
            "time": event.time,
            "group_id": group_id,
            "operator_id": operator_id,
            "user_id": 0,
            "duration": if whole_mute { -1 } else { 0 },
        }));
      }
      Err(PhiliaError::msg(
        "不支持的 Philia 群信息变更通知: group_info",
      ))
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
