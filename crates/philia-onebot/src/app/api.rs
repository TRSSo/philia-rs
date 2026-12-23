//! OneBot v11 application-side action router backed by `Arc<dyn PhiliaApi>`.

use crate::app::event::philia_to_ob11_event;
use crate::app::message::{ob11_to_philia, parse_file_value};
use crate::types::{Ob11Message, value_as_i64, value_as_string};
use philia_protocol::{
    FileDataKind, ForwardNode, GroupInfo, GroupMemberInfo, MemberRole, PhiliaApi, UserInfo,
};
use serde_json::{Value, json};
use std::sync::Arc;

/// Error returned when handling an OneBot v11 action request.
#[derive(Debug, Clone)]
pub struct ActionError {
    pub retcode: i32,
    pub message: String,
}

impl ActionError {
    pub fn not_found(action: &str) -> Self {
        Self {
            retcode: 1404,
            message: format!("不支持的 OneBot 应用端动作：{action}"),
        }
    }

    pub fn failed(message: impl Into<String>) -> Self {
        Self {
            retcode: 1400,
            message: message.into(),
        }
    }
}

impl From<philia_util::PhiliaError> for ActionError {
    fn from(err: philia_util::PhiliaError) -> Self {
        Self::failed(err.message)
    }
}

fn parse_i64(s: &str) -> i64 {
    s.parse::<i64>().unwrap_or(0)
}

fn require_i64(params: &Value, key: &str) -> Result<i64, ActionError> {
    params
        .get(key)
        .and_then(value_as_i64)
        .ok_or_else(|| ActionError::failed(format!("缺少参数: {key}")))
}

fn require_str<'a>(params: &'a Value, key: &str) -> Result<&'a str, ActionError> {
    params
        .get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| ActionError::failed(format!("缺少参数: {key}")))
}

fn user_to_ob11(user: &UserInfo) -> Value {
    let mut obj = json!({
        "user_id": parse_i64(&user.id),
        "nickname": user.name,
        "sex": "unknown",
        "age": 0,
        "qid": "",
        "level": 0,
        "login_days": 0,
    });
    if let Some(ref avatar) = user.avatar {
        obj["avatar"] = json!(avatar);
    }
    if let Some(ref remark) = user.remark {
        obj["remark"] = json!(remark);
    }
    obj
}

fn group_to_ob11(group: &GroupInfo) -> Value {
    let mut obj = json!({
        "group_id": parse_i64(&group.id),
        "group_name": group.name,
        "group_memo": group.remark.as_deref().unwrap_or(""),
        "group_create_time": 0,
        "group_level": 0,
        "member_count": 0,
        "max_member_count": 0,
    });
    if let Some(ref avatar) = group.avatar {
        obj["avatar"] = json!(avatar);
    }
    obj
}

fn member_to_ob11(group_id: i64, member: &GroupMemberInfo) -> Value {
    let role = match member.role {
        Some(MemberRole::Owner) => "owner",
        Some(MemberRole::Admin) => "admin",
        Some(MemberRole::Member) | None => "member",
    };
    let mut obj = json!({
        "group_id": group_id,
        "user_id": parse_i64(&member.id),
        "nickname": member.name,
        "card": member.card,
        "sex": "unknown",
        "age": 0,
        "join_time": 0,
        "last_sent_time": 0,
        "level": 0,
        "role": role,
        "unfriendly": false,
        "title": member.title.as_deref().unwrap_or(""),
        "title_expire_time": 0,
        "card_changeable": true,
        "shut_up_timestamp": member.mute_time.unwrap_or(0),
    });
    if let Some(ref avatar) = member.avatar {
        obj["avatar"] = json!(avatar);
    }
    obj
}

fn parse_ob11_message(params: &Value) -> Result<Ob11Message, ActionError> {
    let msg_val = params
        .get("message")
        .ok_or_else(|| ActionError::failed("缺少参数: message"))?;
    serde_json::from_value::<Ob11Message>(msg_val.clone())
        .map_err(|e| ActionError::failed(format!("无效的 message 字段: {e}")))
}

fn parse_forward_nodes(params: &Value) -> Result<Vec<ForwardNode>, ActionError> {
    let raw_nodes = params
        .get("messages")
        .and_then(Value::as_array)
        .ok_or_else(|| ActionError::failed("缺少参数: messages"))?;
    let mut nodes = Vec::with_capacity(raw_nodes.len());
    for item in raw_nodes {
        let data = item.get("data").unwrap_or(item);
        let content_val = data.get("content").cloned().unwrap_or(Value::Null);
        let ob_msg = serde_json::from_value::<Ob11Message>(content_val)
            .unwrap_or_else(|_| Ob11Message::Array(Vec::new()));
        let (philia_segs, summary) = ob11_to_philia(&ob_msg);
        let uid = data
            .get("user_id")
            .or_else(|| data.get("uin"))
            .and_then(value_as_string)
            .unwrap_or_else(|| "80000000".into());
        let name = data
            .get("nickname")
            .or_else(|| data.get("name"))
            .and_then(Value::as_str)
            .unwrap_or("匿名消息")
            .to_string();
        let time = data.get("time").and_then(value_as_i64);
        nodes.push(ForwardNode {
            message: philia_segs,
            summary: if summary.is_empty() {
                None
            } else {
                Some(summary)
            },
            time,
            user: Some(UserInfo {
                id: uid,
                name,
                ..Default::default()
            }),
            group: None,
        });
    }
    Ok(nodes)
}

/// Dispatch a single OneBot v11 action to the underlying [`PhiliaApi`].
pub async fn handle_action(
    api: &Arc<dyn PhiliaApi>,
    self_id: i64,
    action: &str,
    params: &Value,
) -> Result<Value, ActionError> {
    match action {
        "get_version_info" => {
            let v = api.get_version().await?;
            Ok(json!({
                "app_name": v.proto.id,
                "app_version": v.proto.version,
                "app_full_name": v.proto.name,
                "protocol_version": "11",
            }))
        }
        "get_login_info" => {
            let self_info = api.get_self_info(false).await?;
            let mut obj = json!({
                "user_id": parse_i64(&self_info.id),
                "nickname": self_info.name,
            });
            if let Some(ref avatar) = self_info.avatar {
                obj["avatar"] = json!(avatar);
            }
            Ok(obj)
        }
        "set_qq_profile" => {
            let nickname = params.get("nickname").and_then(Value::as_str).unwrap_or("");
            let mut payload = json!({ "name": nickname });
            if let Some(note) = params.get("personal_note").and_then(Value::as_str) {
                payload["personal_note"] = json!(note);
            }
            api.set_self_info(payload).await?;
            Ok(Value::Null)
        }
        "set_qq_avatar" => {
            let file = require_str(params, "file")?;
            api.set_self_info(json!({ "avatar": file })).await?;
            Ok(Value::Null)
        }
        "get_stranger_info" => {
            let user_id = require_i64(params, "user_id")?;
            let refresh = params
                .get("no_cache")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let user = api.get_user_info(&user_id.to_string(), refresh).await?;
            Ok(user_to_ob11(&user))
        }
        "get_friend_list" => {
            let users = api.get_user_array(false).await?;
            Ok(Value::Array(users.iter().map(user_to_ob11).collect()))
        }
        "get_group_info" => {
            let group_id = require_i64(params, "group_id")?;
            let refresh = params
                .get("no_cache")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let group = api.get_group_info(&group_id.to_string(), refresh).await?;
            Ok(group_to_ob11(&group))
        }
        "get_group_list" => {
            let groups = api.get_group_array(false).await?;
            Ok(Value::Array(groups.iter().map(group_to_ob11).collect()))
        }
        "get_group_member_info" => {
            let group_id = require_i64(params, "group_id")?;
            let user_id = require_i64(params, "user_id")?;
            let refresh = params
                .get("no_cache")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let member = api
                .get_group_member_info(&group_id.to_string(), &user_id.to_string(), refresh)
                .await?;
            Ok(member_to_ob11(group_id, &member))
        }
        "get_group_member_list" => {
            let group_id = require_i64(params, "group_id")?;
            let members = api
                .get_group_member_array(&group_id.to_string(), false)
                .await?;
            Ok(Value::Array(
                members
                    .iter()
                    .map(|m| member_to_ob11(group_id, m))
                    .collect(),
            ))
        }
        "set_friend_remark" => {
            let user_id = require_i64(params, "user_id")?;
            let remark = params.get("remark").and_then(Value::as_str).unwrap_or("");
            api.set_info("user", &user_id.to_string(), json!({ "remark": remark }))
                .await?;
            Ok(Value::Null)
        }
        "set_group_name" => {
            let group_id = require_i64(params, "group_id")?;
            let group_name = require_str(params, "group_name")?;
            api.set_info(
                "group",
                &group_id.to_string(),
                json!({ "name": group_name }),
            )
            .await?;
            Ok(Value::Null)
        }
        "set_group_portrait" => {
            let group_id = require_i64(params, "group_id")?;
            let file = require_str(params, "file")?;
            api.set_info("group", &group_id.to_string(), json!({ "avatar": file }))
                .await?;
            Ok(Value::Null)
        }
        "set_group_remark" => {
            let group_id = require_i64(params, "group_id")?;
            let remark = params.get("remark").and_then(Value::as_str).unwrap_or("");
            api.set_info("group", &group_id.to_string(), json!({ "remark": remark }))
                .await?;
            Ok(Value::Null)
        }
        "set_group_whole_ban" => {
            let group_id = require_i64(params, "group_id")?;
            let enable = params
                .get("enable")
                .and_then(Value::as_bool)
                .unwrap_or(true);
            api.set_info(
                "group",
                &group_id.to_string(),
                json!({ "whole_mute": enable }),
            )
            .await?;
            Ok(Value::Null)
        }
        "set_group_card" => {
            let group_id = require_i64(params, "group_id")?;
            let user_id = require_i64(params, "user_id")?;
            let card = params.get("card").and_then(Value::as_str).unwrap_or("");
            api.set_group_member_info(
                &group_id.to_string(),
                &user_id.to_string(),
                json!({ "card": card }),
            )
            .await?;
            Ok(Value::Null)
        }
        "set_group_admin" => {
            let group_id = require_i64(params, "group_id")?;
            let user_id = require_i64(params, "user_id")?;
            let enable = params
                .get("enable")
                .and_then(Value::as_bool)
                .unwrap_or(true);
            api.set_group_member_info(
                &group_id.to_string(),
                &user_id.to_string(),
                json!({ "role": if enable { "admin" } else { "member" } }),
            )
            .await?;
            Ok(Value::Null)
        }
        "set_group_special_title" => {
            let group_id = require_i64(params, "group_id")?;
            let user_id = require_i64(params, "user_id")?;
            let title = params
                .get("special_title")
                .and_then(Value::as_str)
                .unwrap_or("");
            api.set_group_member_info(
                &group_id.to_string(),
                &user_id.to_string(),
                json!({ "title": title }),
            )
            .await?;
            Ok(Value::Null)
        }
        "set_group_ban" => {
            let group_id = require_i64(params, "group_id")?;
            let user_id = require_i64(params, "user_id")?;
            let duration = params
                .get("duration")
                .and_then(value_as_i64)
                .unwrap_or(1800);
            api.set_group_member_info(
                &group_id.to_string(),
                &user_id.to_string(),
                json!({ "mute_time": duration }),
            )
            .await?;
            Ok(Value::Null)
        }
        "delete_friend" => {
            let user_id = require_i64(params, "user_id")?;
            api.del_user(&user_id.to_string(), false).await?;
            Ok(Value::Null)
        }
        "set_group_leave" => {
            let group_id = require_i64(params, "group_id")?;
            let dismiss = params
                .get("is_dismiss")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            api.del_group(&group_id.to_string(), false, dismiss).await?;
            Ok(Value::Null)
        }
        "set_group_kick" => {
            let group_id = require_i64(params, "group_id")?;
            let user_id = require_i64(params, "user_id")?;
            let reject = params
                .get("reject_add_request")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            api.del_group_member(&group_id.to_string(), &user_id.to_string(), reject)
                .await?;
            Ok(Value::Null)
        }
        "send_private_msg" => {
            let user_id = require_i64(params, "user_id")?;
            let ob_msg = parse_ob11_message(params)?;
            let (segs, _) = ob11_to_philia(&ob_msg);
            let res = api.send_msg("user", &user_id.to_string(), segs).await?;
            Ok(json!({ "message_id": parse_i64(&res.id) }))
        }
        "send_group_msg" => {
            let group_id = require_i64(params, "group_id")?;
            let ob_msg = parse_ob11_message(params)?;
            let (segs, _) = ob11_to_philia(&ob_msg);
            let res = api.send_msg("group", &group_id.to_string(), segs).await?;
            Ok(json!({ "message_id": parse_i64(&res.id) }))
        }
        "send_msg" => {
            let msg_type = params.get("message_type").and_then(Value::as_str);
            let group_id = params.get("group_id").and_then(value_as_i64);
            let user_id = params.get("user_id").and_then(value_as_i64);
            let (scene, id) = if msg_type == Some("group")
                || (msg_type != Some("private") && group_id.is_some())
            {
                let gid = group_id.ok_or_else(|| ActionError::failed("send_msg 需要 group_id"))?;
                ("group", gid)
            } else {
                let uid = user_id.ok_or_else(|| ActionError::failed("send_msg 需要 user_id"))?;
                ("user", uid)
            };
            let ob_msg = parse_ob11_message(params)?;
            let (segs, _) = ob11_to_philia(&ob_msg);
            let res = api.send_msg(scene, &id.to_string(), segs).await?;
            Ok(json!({ "message_id": parse_i64(&res.id) }))
        }
        "send_forward_msg" => {
            let group_id = params.get("group_id").and_then(value_as_i64);
            let user_id = params.get("user_id").and_then(value_as_i64);
            let (scene, id) = if let Some(gid) = group_id {
                ("group", gid)
            } else if let Some(uid) = user_id {
                ("user", uid)
            } else {
                return Err(ActionError::failed(
                    "send_forward_msg 需要 group_id 或 user_id",
                ));
            };
            let nodes = parse_forward_nodes(params)?;
            let res = api.send_multi_msg(scene, &id.to_string(), nodes).await?;
            let first_id = res.first().map(|r| parse_i64(&r.id)).unwrap_or(0);
            Ok(json!({ "message_id": first_id, "forward_id": first_id.to_string() }))
        }
        "send_group_forward_msg" => {
            let group_id = require_i64(params, "group_id")?;
            let nodes = parse_forward_nodes(params)?;
            let res = api
                .send_multi_msg("group", &group_id.to_string(), nodes)
                .await?;
            let first_id = res.first().map(|r| parse_i64(&r.id)).unwrap_or(0);
            Ok(json!({ "message_id": first_id, "forward_id": first_id.to_string() }))
        }
        "send_private_forward_msg" => {
            let user_id = require_i64(params, "user_id")?;
            let nodes = parse_forward_nodes(params)?;
            let res = api
                .send_multi_msg("user", &user_id.to_string(), nodes)
                .await?;
            let first_id = res.first().map(|r| parse_i64(&r.id)).unwrap_or(0);
            Ok(json!({ "message_id": first_id, "forward_id": first_id.to_string() }))
        }
        "delete_msg" => {
            let message_id = require_i64(params, "message_id")?;
            api.del_msg(&message_id.to_string()).await?;
            Ok(Value::Null)
        }
        "get_msg" => {
            let message_id = require_i64(params, "message_id")?;
            let event = api.get_msg(&message_id.to_string()).await?;
            Ok(philia_to_ob11_event(self_id, &event)?)
        }
        "get_forward_msg" => Ok(api.call_raw("get_forward_msg", params.clone()).await?),
        "send_like" => Ok(api.call_raw("send_like", params.clone()).await?),
        "send_poke" => Ok(api.call_raw("send_poke", params.clone()).await?),
        "group_poke" => Ok(api.call_raw("group_poke", params.clone()).await?),
        "friend_poke" => Ok(api.call_raw("friend_poke", params.clone()).await?),
        "set_msg_emoji_like" => Ok(api.call_raw("set_msg_emoji_like", params.clone()).await?),
        "set_friend_add_request" => {
            let flag = require_str(params, "flag")?;
            let approve = params
                .get("approve")
                .and_then(Value::as_bool)
                .unwrap_or(true);
            let remark = params.get("remark").and_then(Value::as_str);
            api.set_request(flag, approve, remark, false).await?;
            Ok(Value::Null)
        }
        "set_group_add_request" => {
            let flag = require_str(params, "flag")?;
            let approve = params
                .get("approve")
                .and_then(Value::as_bool)
                .unwrap_or(true);
            let reason = params.get("reason").and_then(Value::as_str);
            api.set_request(flag, approve, reason, false).await?;
            Ok(Value::Null)
        }
        "get_file" => {
            let id = params
                .get("file_id")
                .or_else(|| params.get("file"))
                .and_then(value_as_string)
                .ok_or_else(|| ActionError::failed("缺少参数: file 或 file_id"))?;
            let res = api.get_file(&id).await?;
            let mut obj = json!({
                "file_name": res.name,
            });
            if let Some(ref fid) = res.id {
                obj["file"] = json!(fid);
            }
            if let Some(ref url) = res.url {
                obj["url"] = json!(url);
            }
            if let Some(size) = res.size {
                obj["file_size"] = json!(size);
            }
            if res.data == FileDataKind::Binary
                && let Some(ref b64) = res.binary
            {
                obj["base64"] = json!(b64);
            }
            Ok(obj)
        }
        "clean_cache" => {
            api.clear_cache().await?;
            Ok(Value::Null)
        }
        "get_friend_msg_history" => {
            let user_id = require_i64(params, "user_id")?;
            let count = params
                .get("count")
                .and_then(value_as_i64)
                .map(|c| c as usize);
            let seq = params.get("message_seq").and_then(value_as_i64);
            let (hist_type, id) = if let Some(s) = seq {
                ("message", s.to_string())
            } else {
                ("user", user_id.to_string())
            };
            let events = api.get_chat_history(hist_type, &id, count, false).await?;
            let mut messages = Vec::with_capacity(events.len());
            for ev in &events {
                messages.push(philia_to_ob11_event(self_id, ev)?);
            }
            Ok(json!({ "messages": messages }))
        }
        "get_group_msg_history" => {
            let group_id = require_i64(params, "group_id")?;
            let count = params
                .get("count")
                .and_then(value_as_i64)
                .map(|c| c as usize);
            let seq = params.get("message_seq").and_then(value_as_i64);
            let (hist_type, id) = if let Some(s) = seq {
                ("message", s.to_string())
            } else {
                ("group", group_id.to_string())
            };
            let events = api.get_chat_history(hist_type, &id, count, false).await?;
            let mut messages = Vec::with_capacity(events.len());
            for ev in &events {
                messages.push(philia_to_ob11_event(self_id, ev)?);
            }
            Ok(json!({ "messages": messages }))
        }
        "upload_private_file" => {
            let user_id = require_i64(params, "user_id")?;
            let file = require_str(params, "file")?;
            let name = params.get("name").and_then(Value::as_str);
            let f = parse_file_value(file, name);
            api.call_raw(
                "_sendFile",
                json!({
                    "scene": "user",
                    "id": user_id.to_string(),
                    "data": f,
                }),
            )
            .await?;
            Ok(Value::Null)
        }
        "upload_group_file" => {
            let group_id = require_i64(params, "group_id")?;
            let file = require_str(params, "file")?;
            let name = params.get("name").and_then(Value::as_str);
            let folder = params.get("folder").and_then(Value::as_str);
            let f = parse_file_value(file, name);
            let mut payload = json!({
                "scene": "group",
                "id": group_id.to_string(),
                "data": f,
            });
            if let Some(folder_id) = folder {
                payload["folder"] = json!(folder_id);
            }
            api.call_raw("_sendFile", payload).await?;
            Ok(Value::Null)
        }
        unknown => Err(ActionError::not_found(unknown)),
    }
}
