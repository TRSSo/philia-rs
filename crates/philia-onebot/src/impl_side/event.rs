//! OneBot v11 implementation-side event conversion from OneBot v11 JSON to [`PhiliaEvent`].

use crate::impl_side::message::ob11_to_philia;
use crate::types::{value_as_i64, value_as_string};
use philia_protocol::{
    FileDataKind, FileSegment, GroupInfo, GroupMemberInfo, MemberRole, MessageReactionData,
    PhiliaApi, PhiliaEvent, UserInfo,
};
use philia_util::{PhiliaError, Result};
use serde_json::{Map, Value};

fn parse_role(s: Option<&str>) -> Option<MemberRole> {
    match s {
        Some("owner") => Some(MemberRole::Owner),
        Some("admin") => Some(MemberRole::Admin),
        Some("member") => Some(MemberRole::Member),
        _ => None,
    }
}

fn sender_to_user(sender: Option<&Value>, fallback_uid: &str) -> UserInfo {
    let uid = sender
        .and_then(|s| s.get("user_id"))
        .and_then(value_as_string)
        .unwrap_or_else(|| fallback_uid.to_string());
    let name = sender
        .and_then(|s| s.get("nickname"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let avatar = sender
        .and_then(|s| s.get("avatar"))
        .and_then(Value::as_str)
        .map(ToString::to_string)
        .or_else(|| {
            if uid.is_empty() {
                None
            } else {
                Some(format!("https://q.qlogo.cn/g?b=qq&s=0&nk={uid}"))
            }
        });
    UserInfo {
        id: uid,
        name,
        avatar,
        remark: None,
        block: None,
        extra: Map::new(),
    }
}

fn sender_to_member(sender: Option<&Value>, fallback_uid: &str) -> GroupMemberInfo {
    let uid = sender
        .and_then(|s| s.get("user_id"))
        .and_then(value_as_string)
        .unwrap_or_else(|| fallback_uid.to_string());
    let name = sender
        .and_then(|s| s.get("nickname"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let card = sender
        .and_then(|s| s.get("card"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let role = parse_role(sender.and_then(|s| s.get("role")).and_then(Value::as_str));
    let title = sender
        .and_then(|s| s.get("title"))
        .and_then(Value::as_str)
        .map(ToString::to_string);
    let avatar = sender
        .and_then(|s| s.get("avatar"))
        .and_then(Value::as_str)
        .map(ToString::to_string)
        .or_else(|| {
            if uid.is_empty() {
                None
            } else {
                Some(format!("https://q.qlogo.cn/g?b=qq&s=0&nk={uid}"))
            }
        });
    GroupMemberInfo {
        id: uid,
        name,
        card,
        avatar,
        remark: None,
        block: None,
        role,
        title,
        mute_time: None,
        extra: Map::new(),
    }
}

/// Convert an incoming OneBot v11 event JSON into an optional [`PhiliaEvent`].
///
/// Heartbeat and non-disable lifecycle events return `Ok(None)`.
/// Unsupported `notice` or `meta_event` types return an explicit error.
pub async fn ob11_to_philia_event(
    api: &dyn PhiliaApi,
    data: &Value,
) -> Result<Option<PhiliaEvent>> {
    let post_type = data
        .get("post_type")
        .and_then(Value::as_str)
        .ok_or_else(|| PhiliaError::msg("未知事件: 缺少 post_type"))?;

    match post_type {
        "message" | "message_sent" => Ok(Some(convert_message(api, data, post_type).await?)),
        "notice" => Ok(Some(convert_notice(api, data).await?)),
        "request" => Ok(Some(convert_request(api, data).await?)),
        "meta_event" => convert_meta_event(data),
        other => Err(PhiliaError::msg(format!("未知事件: {other}"))),
    }
}

async fn convert_message(
    api: &dyn PhiliaApi,
    data: &Value,
    post_type: &str,
) -> Result<PhiliaEvent> {
    let (message, summary) = ob11_to_philia(api, data).await?;
    let id = data
        .get("message_id")
        .and_then(value_as_string)
        .unwrap_or_default();
    let time = data.get("time").and_then(value_as_i64).unwrap_or(0);
    let user_id = data
        .get("user_id")
        .and_then(value_as_string)
        .unwrap_or_default();
    let self_id = data
        .get("self_id")
        .and_then(value_as_string)
        .unwrap_or_default();
    let message_type = data
        .get("message_type")
        .and_then(Value::as_str)
        .unwrap_or("private");
    let sender = data.get("sender");

    let (scene, user, member, group) = if message_type == "group" {
        let gid = data
            .get("group_id")
            .and_then(value_as_string)
            .unwrap_or_default();
        let mem = sender_to_member(sender, &user_id);
        let usr = UserInfo {
            id: mem.id.clone(),
            name: mem.name.clone(),
            avatar: mem.avatar.clone(),
            ..Default::default()
        };
        let grp = if !gid.is_empty() {
            match api.get_group_info(&gid, false).await {
                Ok(g) => g,
                Err(_) => GroupInfo {
                    id: gid.clone(),
                    name: String::new(),
                    avatar: Some(format!("https://p.qlogo.cn/gh/{gid}/{gid}/0")),
                    ..Default::default()
                },
            }
        } else {
            GroupInfo::default()
        };
        ("group".to_string(), usr, Some(mem), Some(grp))
    } else {
        let usr = sender_to_user(sender, &user_id);
        ("user".to_string(), usr, None, None)
    };

    let is_self = if post_type == "message_sent" || (!self_id.is_empty() && user_id == self_id) {
        Some(true)
    } else {
        None
    };

    Ok(PhiliaEvent {
        id,
        event_type: "message".into(),
        scene,
        time,
        user,
        member,
        group,
        message: Some(message),
        summary: Some(summary),
        is_self,
        is_self_target: None,
        message_id: None,
        reason: None,
        state: None,
        target: None,
        operator: None,
        invitor: None,
        file: None,
        reaction: None,
        change: None,
        raw: Some(data.clone()),
    })
}

async fn resolve_user(api: &dyn PhiliaApi, uid: &str) -> UserInfo {
    if uid.is_empty() {
        return UserInfo::default();
    }
    api.get_user_info(uid, false)
        .await
        .unwrap_or_else(|_| UserInfo {
            id: uid.to_string(),
            name: String::new(),
            avatar: Some(format!("https://q.qlogo.cn/g?b=qq&s=0&nk={uid}")),
            ..Default::default()
        })
}

async fn resolve_group(api: &dyn PhiliaApi, gid: &str) -> GroupInfo {
    if gid.is_empty() {
        return GroupInfo::default();
    }
    api.get_group_info(gid, false)
        .await
        .unwrap_or_else(|_| GroupInfo {
            id: gid.to_string(),
            name: String::new(),
            avatar: Some(format!("https://p.qlogo.cn/gh/{gid}/{gid}/0")),
            ..Default::default()
        })
}

async fn resolve_member(api: &dyn PhiliaApi, gid: &str, uid: &str) -> GroupMemberInfo {
    if gid.is_empty() || uid.is_empty() {
        return GroupMemberInfo::default();
    }
    api.get_group_member_info(gid, uid, false)
        .await
        .unwrap_or_else(|_| GroupMemberInfo {
            id: uid.to_string(),
            name: String::new(),
            card: String::new(),
            avatar: Some(format!("https://q.qlogo.cn/g?b=qq&s=0&nk={uid}")),
            ..Default::default()
        })
}

async fn convert_notice(api: &dyn PhiliaApi, data: &Value) -> Result<PhiliaEvent> {
    let notice_type = data
        .get("notice_type")
        .and_then(Value::as_str)
        .unwrap_or("");
    let time = data.get("time").and_then(value_as_i64).unwrap_or(0);
    let user_id = data
        .get("user_id")
        .and_then(value_as_string)
        .unwrap_or_default();
    let self_id = data
        .get("self_id")
        .and_then(value_as_string)
        .unwrap_or_default();
    let group_id = data
        .get("group_id")
        .and_then(value_as_string)
        .unwrap_or_default();
    let operator_id = data
        .get("operator_id")
        .and_then(value_as_string)
        .unwrap_or_else(|| user_id.clone());
    let message_id = data.get("message_id").and_then(value_as_string);
    let sub_type = data
        .get("sub_type")
        .and_then(Value::as_str)
        .map(ToString::to_string);
    let id = format!("notice:{notice_type}:{user_id}:{time}");

    let base = |scene: &str, user: UserInfo| PhiliaEvent {
        id: id.clone(),
        event_type: "notice".into(),
        scene: scene.into(),
        time,
        user,
        member: None,
        group: None,
        message: None,
        summary: None,
        is_self: None,
        is_self_target: None,
        message_id: message_id.clone(),
        reason: None,
        state: None,
        target: None,
        operator: None,
        invitor: None,
        file: None,
        reaction: None,
        change: None,
        raw: Some(data.clone()),
    };

    match notice_type {
        "friend_recall" => {
            let user = resolve_user(api, &user_id).await;
            let mut ev = base("user_message_recall", user);
            if !self_id.is_empty() && user_id == self_id {
                ev.is_self = Some(true);
            }
            Ok(ev)
        }
        "group_recall" => {
            let op_mem = resolve_member(api, &group_id, &operator_id).await;
            let target_user = resolve_user(api, &user_id).await;
            let group = resolve_group(api, &group_id).await;
            let user = UserInfo {
                id: op_mem.id.clone(),
                name: op_mem.name.clone(),
                avatar: op_mem.avatar.clone(),
                ..Default::default()
            };
            let mut ev = base("group_message_recall", user);
            ev.member = Some(op_mem.clone());
            ev.operator = Some(op_mem);
            ev.target = Some(target_user);
            ev.group = Some(group);
            Ok(ev)
        }
        "group_increase" => {
            let user = resolve_user(api, &user_id).await;
            let group = resolve_group(api, &group_id).await;
            let operator = resolve_member(api, &group_id, &operator_id).await;
            let mut ev = base("group_member_add", user);
            ev.group = Some(group);
            ev.operator = Some(operator);
            ev.state = sub_type;
            Ok(ev)
        }
        "group_decrease" => {
            let user = resolve_user(api, &user_id).await;
            let group = resolve_group(api, &group_id).await;
            let operator = resolve_member(api, &group_id, &operator_id).await;
            let mut ev = base("group_member_del", user);
            ev.group = Some(group);
            ev.operator = Some(operator);
            ev.state = sub_type;
            Ok(ev)
        }
        "group_admin" => {
            let user = resolve_user(api, &user_id).await;
            let group = resolve_group(api, &group_id).await;
            let mut ev = base("group_admin_change", user);
            ev.group = Some(group);
            ev.state = sub_type;
            Ok(ev)
        }
        "group_ban" => {
            let user = resolve_user(api, &user_id).await;
            let group = resolve_group(api, &group_id).await;
            let operator = resolve_member(api, &group_id, &operator_id).await;
            let mut ev = base("group_ban", user);
            ev.group = Some(group);
            ev.operator = Some(operator);
            ev.state = sub_type;
            ev.change = data.get("duration").cloned();
            Ok(ev)
        }
        "group_upload" => {
            let user = resolve_user(api, &user_id).await;
            let group = resolve_group(api, &group_id).await;
            let file_obj = data.get("file");
            let file_seg = FileSegment {
                name: file_obj
                    .and_then(|f| f.get("name"))
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string(),
                summary: None,
                size: file_obj.and_then(|f| f.get("size")).and_then(Value::as_u64),
                data: FileDataKind::Id,
                id: file_obj.and_then(|f| f.get("id")).and_then(value_as_string),
                binary: None,
                url: None,
                path: None,
            };
            let mut ev = base("group_file_upload", user);
            ev.group = Some(group);
            ev.file = Some(file_seg);
            Ok(ev)
        }
        "notify" if sub_type.as_deref() == Some("poke") => {
            let target_id = data
                .get("target_id")
                .and_then(value_as_string)
                .unwrap_or_default();
            let user = resolve_user(api, &user_id).await;
            let target = resolve_user(api, &target_id).await;
            let scene = if group_id.is_empty() {
                "user_poke"
            } else {
                "group_poke"
            };
            let mut ev = base(scene, user);
            ev.target = Some(target);
            if !group_id.is_empty() {
                ev.group = Some(resolve_group(api, &group_id).await);
            }
            if !self_id.is_empty() && target_id == self_id {
                ev.is_self_target = Some(true);
            }
            Ok(ev)
        }
        "essence" => {
            let sender_id = data
                .get("sender_id")
                .and_then(value_as_string)
                .unwrap_or_else(|| user_id.clone());
            let user = resolve_user(api, &operator_id).await;
            let target = resolve_user(api, &sender_id).await;
            let group = resolve_group(api, &group_id).await;
            let operator = resolve_member(api, &group_id, &operator_id).await;
            let mut ev = base("group_essence", user);
            ev.target = Some(target);
            ev.group = Some(group);
            ev.operator = Some(operator);
            ev.state = sub_type;
            Ok(ev)
        }
        "group_msg_emoji_like" => {
            let user = resolve_user(api, &user_id).await;
            let group = resolve_group(api, &group_id).await;
            let is_add = data.get("is_add").and_then(Value::as_bool).unwrap_or(true);
            let emoji_id = data
                .get("likes")
                .and_then(Value::as_array)
                .and_then(|arr| arr.first())
                .and_then(|l| l.get("emoji_id"))
                .and_then(value_as_string)
                .unwrap_or_default();
            let mut ev = base("group_message_reaction", user);
            ev.group = Some(group);
            ev.state = Some(if is_add { "add" } else { "remove" }.into());
            ev.reaction = Some(MessageReactionData {
                reaction_type: "emoji".into(),
                id: emoji_id,
            });
            Ok(ev)
        }
        other => Err(
            PhiliaError::msg(format!("暂不支持的 OneBot notice: {other}"))
                .with_detail(data.clone()),
        ),
    }
}

async fn convert_request(api: &dyn PhiliaApi, data: &Value) -> Result<PhiliaEvent> {
    let req_type = data
        .get("request_type")
        .and_then(Value::as_str)
        .unwrap_or("friend");
    let flag = data
        .get("flag")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let time = data.get("time").and_then(value_as_i64).unwrap_or(0);
    let user_id = data
        .get("user_id")
        .and_then(value_as_string)
        .unwrap_or_default();
    let comment = data
        .get("comment")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();

    let user = resolve_user(api, &user_id).await;
    let (scene, group) = if req_type == "group" {
        let sub_type = data
            .get("sub_type")
            .and_then(Value::as_str)
            .unwrap_or("add");
        let gid = data
            .get("group_id")
            .and_then(value_as_string)
            .unwrap_or_default();
        (
            format!("group_{sub_type}"),
            Some(resolve_group(api, &gid).await),
        )
    } else {
        ("user_add".to_string(), None)
    };

    Ok(PhiliaEvent {
        id: flag,
        event_type: "request".into(),
        scene,
        time,
        user,
        member: None,
        group,
        message: None,
        summary: None,
        is_self: None,
        is_self_target: None,
        message_id: None,
        reason: Some(comment),
        state: Some("pending".into()),
        target: None,
        operator: None,
        invitor: None,
        file: None,
        reaction: None,
        change: None,
        raw: Some(data.clone()),
    })
}

fn convert_meta_event(data: &Value) -> Result<Option<PhiliaEvent>> {
    let meta_type = data
        .get("meta_event_type")
        .and_then(Value::as_str)
        .unwrap_or("");
    match meta_type {
        "heartbeat" => Ok(None),
        "lifecycle" => {
            let sub_type = data.get("sub_type").and_then(Value::as_str).unwrap_or("");
            if sub_type == "disable" {
                let self_id = data
                    .get("self_id")
                    .and_then(value_as_string)
                    .unwrap_or_default();
                let time = data.get("time").and_then(value_as_i64).unwrap_or(0);
                let reason = serde_json::to_string(data).unwrap_or_default();
                return Ok(Some(PhiliaEvent {
                    id: format!("meta:lifecycle:{self_id}:{time}"),
                    event_type: "notice".into(),
                    scene: "bot_offline".into(),
                    time,
                    user: UserInfo {
                        id: self_id,
                        ..Default::default()
                    },
                    member: None,
                    group: None,
                    message: None,
                    summary: None,
                    is_self: Some(true),
                    is_self_target: None,
                    message_id: None,
                    reason: Some(reason),
                    state: None,
                    target: None,
                    operator: None,
                    invitor: None,
                    file: None,
                    reaction: None,
                    change: None,
                    raw: Some(data.clone()),
                }));
            }
            Ok(None)
        }
        other => Err(
            PhiliaError::msg(format!("暂不支持的 OneBot meta_event: {other}"))
                .with_detail(data.clone()),
        ),
    }
}
