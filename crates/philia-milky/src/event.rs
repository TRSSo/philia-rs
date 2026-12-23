use std::sync::Arc;

use philia_protocol::{
    FileDataKind, FileSegment, ForwardNode, GroupInfo, GroupMemberInfo, MessageReactionData,
    PhiliaApi, PhiliaEvent, UserInfo,
};
use philia_util::{PhiliaError, Result, new_ulid};
use serde_json::{Value, json};

use crate::api::{MilkyApiConverter, MilkyTransport};
use crate::common::{
    FileScene, MessageScene, RequestScene, encode_file_id, encode_message_id, encode_request_id,
};
use crate::message::milky_to_philia;
use crate::types::{
    IncomingForwardedMessage, IncomingMessage, MilkyEvent, MilkyGroup, MilkyGroupMember, MilkyUser,
};

/// Converts Milky 1.3 events into `PhiliaEvent`.
pub struct MilkyEventConverter<T: MilkyTransport> {
    api: Arc<MilkyApiConverter<T>>,
}

impl<T: MilkyTransport + 'static> MilkyEventConverter<T> {
    pub fn new(api: Arc<MilkyApiConverter<T>>) -> Self {
        Self { api }
    }

    pub async fn convert(&self, event: &MilkyEvent) -> Result<PhiliaEvent> {
        let raw = serde_json::to_value(event)
            .map_err(|e| PhiliaError::msg(format!("failed to serialize event: {e}")))?;

        match event.event_type.as_str() {
            "message_receive" => self.convert_incoming_message_value(&event.data).await,
            "bot_offline" => self.convert_bot_offline(event, raw).await,
            "message_recall" => self.convert_message_recall(event, raw).await,
            "friend_request" => self.convert_friend_request(event.time, &event.data).await,
            "group_request" => self.convert_group_request(event.time, &event.data).await,
            "group_invitation" => self.convert_group_invitation(event.time, &event.data).await,
            "group_notification" => self.convert_group_notification(event, raw).await,
            "group_disband" => Ok(self.convert_group_disband(event, raw)),
            "peer_pin_change" => Ok(self.convert_peer_pin_change(event, raw)),
            "friend_nudge" => self.convert_friend_nudge(event, raw).await,
            "friend_file_upload" => self.convert_friend_file_upload(event, raw).await,
            "group_admin_change" => self.convert_group_admin_change(event, raw).await,
            "group_essence_message_change" => {
                self.convert_group_essence_message_change(event, raw).await
            }
            "group_member_increase" => self.convert_group_member_increase(event, raw).await,
            "group_member_decrease" => self.convert_group_member_decrease(event, raw).await,
            "group_name_change" => self.convert_group_name_change(event, raw).await,
            "group_message_reaction" => self.convert_group_message_reaction(event, raw).await,
            "group_mute" => self.convert_group_mute(event, raw).await,
            "group_whole_mute" => self.convert_group_whole_mute(event, raw).await,
            "group_nudge" => self.convert_group_nudge(event, raw).await,
            "group_file_upload" => self.convert_group_file_upload(event, raw).await,
            other => Err(PhiliaError::msg(format!("unknown event: {other}")).with_detail(raw)),
        }
    }

    pub async fn convert_incoming_forwarded_message(
        &self,
        data: &IncomingForwardedMessage,
    ) -> ForwardNode {
        let converted = milky_to_philia(MessageScene::Friend, 0, &data.segments);
        ForwardNode {
            message: converted.segments,
            summary: Some(converted.summary),
            time: Some(data.time),
            user: Some(UserInfo {
                id: String::new(),
                name: data.display_name(),
                avatar: data.avatar_url.clone(),
                ..Default::default()
            }),
            group: None,
        }
    }

    pub async fn convert_incoming_message_value(&self, data: &Value) -> Result<PhiliaEvent> {
        let msg: IncomingMessage = serde_json::from_value(data.clone())
            .map_err(|e| PhiliaError::msg(format!("invalid incoming message: {e}")))?;
        self.convert_incoming_message(&msg, data.clone()).await
    }

    pub async fn convert_incoming_message(
        &self,
        data: &IncomingMessage,
        raw: Value,
    ) -> Result<PhiliaEvent> {
        let scene = MessageScene::parse(&data.message_scene)?;
        let peer_id = data.peer_id as u32;
        let converted = milky_to_philia(scene, peer_id, &data.segments);
        let msg_id = encode_message_id(scene, peer_id, data.message_seq);

        let mut philia_scene = "user".to_string();
        let user: UserInfo;
        let mut member: Option<GroupMemberInfo> = None;
        let mut group: Option<GroupInfo> = None;

        match scene {
            MessageScene::Friend => {
                user = if let Some(friend) = &data.friend {
                    self.api.convert_user_info(friend).await
                } else {
                    self.api
                        .get_user_info(&data.sender_id.to_string(), false)
                        .await
                        .unwrap_or_else(|_| UserInfo {
                            id: data.sender_id.to_string(),
                            name: "unknown".to_string(),
                            ..Default::default()
                        })
                };
            }
            MessageScene::Group => {
                philia_scene = "group".to_string();
                if let Some(gm) = &data.group_member {
                    let info = self.api.convert_group_member_info(gm).await;
                    user = member_to_user(&info);
                    member = Some(info);
                } else {
                    user = UserInfo {
                        id: data.sender_id.to_string(),
                        name: "unknown".to_string(),
                        ..Default::default()
                    };
                }
                if let Some(g) = &data.group {
                    group = Some(self.api.convert_group_info(g).await);
                }
            }
            MessageScene::Temp => {
                if let Some(g) = &data.group {
                    let gid = g.group_id.to_string();
                    let uid = data.sender_id.to_string();
                    let gm = self.api.get_group_member_info(&gid, &uid, false).await?;
                    user = member_to_user(&gm);
                    member = Some(gm);
                    group = Some(self.api.convert_group_info(g).await);
                } else {
                    user = UserInfo {
                        id: data.sender_id.to_string(),
                        name: "unknown".to_string(),
                        ..Default::default()
                    };
                }
            }
        }

        Ok(PhiliaEvent {
            id: msg_id,
            event_type: "message".to_string(),
            scene: philia_scene,
            time: data.time,
            user,
            member,
            group,
            message: Some(converted.segments),
            summary: Some(converted.summary),
            is_self: None,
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
            raw: Some(raw),
        })
    }

    async fn convert_bot_offline(&self, event: &MilkyEvent, raw: Value) -> Result<PhiliaEvent> {
        let self_info = self.api.get_self_info(false).await?;
        let reason = event
            .data
            .get("reason")
            .and_then(Value::as_str)
            .map(ToString::to_string);
        Ok(base_event(
            new_ulid(),
            "notice",
            "bot_offline",
            event.time,
            UserInfo {
                id: self_info.id,
                name: self_info.name,
                avatar: self_info.avatar,
                ..Default::default()
            },
            raw,
        )
        .with_reason(reason))
    }

    async fn convert_message_recall(&self, event: &MilkyEvent, raw: Value) -> Result<PhiliaEvent> {
        let scene_str = event
            .data
            .get("message_scene")
            .and_then(Value::as_str)
            .unwrap_or("friend");
        let scene = MessageScene::parse(scene_str)?;
        let peer_id = event
            .data
            .get("peer_id")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let message_seq = event
            .data
            .get("message_seq")
            .and_then(Value::as_u64)
            .unwrap_or(0) as u32;
        let sender_id = event
            .data
            .get("sender_id")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let operator_id = event
            .data
            .get("operator_id")
            .and_then(Value::as_u64)
            .unwrap_or(sender_id);
        let message_id = encode_message_id(scene, peer_id as u32, message_seq);

        match scene {
            MessageScene::Friend | MessageScene::Temp => {
                let user = self.api.get_user_info(&peer_id.to_string(), false).await?;
                let mut ev = base_event(
                    new_ulid(),
                    "notice",
                    "user_message_recall",
                    event.time,
                    user,
                    raw,
                );
                ev.message_id = Some(message_id);
                if peer_id == sender_id {
                    ev.is_self = Some(true);
                }
                Ok(ev)
            }
            MessageScene::Group => {
                let gid = peer_id.to_string();
                let op = self
                    .api
                    .get_group_member_info(&gid, &operator_id.to_string(), false)
                    .await?;
                let group = self.api.get_group_info(&gid, false).await?;
                let mut ev = base_event(
                    new_ulid(),
                    "notice",
                    "group_message_recall",
                    event.time,
                    member_to_user(&op),
                    raw,
                );
                ev.member = Some(op);
                ev.group = Some(group);
                ev.message_id = Some(message_id);
                if operator_id != sender_id {
                    let target_gm = self
                        .api
                        .get_group_member_info(&gid, &sender_id.to_string(), false)
                        .await?;
                    ev.target = Some(member_to_user(&target_gm));
                }
                Ok(ev)
            }
        }
    }

    pub async fn convert_friend_request(&self, time: i64, data: &Value) -> Result<PhiliaEvent> {
        let req_id = data
            .get("request_id")
            .and_then(Value::as_str)
            .or_else(|| data.get("initiator_uid").and_then(Value::as_str))
            .map(ToString::to_string)
            .unwrap_or_else(|| {
                data.get("time")
                    .and_then(Value::as_i64)
                    .unwrap_or(time)
                    .to_string()
            });
        let initiator_id = data
            .get("initiator_id")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let req_time = data.get("time").and_then(Value::as_i64).unwrap_or(time);
        let state = data
            .get("state")
            .and_then(Value::as_str)
            .map(ToString::to_string);
        let reason = data
            .get("comment")
            .and_then(Value::as_str)
            .map(ToString::to_string);
        let user = self
            .api
            .get_user_info(&initiator_id.to_string(), false)
            .await?;

        let mut ev = base_event(
            encode_request_id(RequestScene::Friend, &req_id),
            "request",
            "user_add",
            req_time,
            user,
            data.clone(),
        );
        ev.state = state;
        ev.reason = reason;
        Ok(ev)
    }

    pub async fn convert_group_request(&self, time: i64, data: &Value) -> Result<PhiliaEvent> {
        let req_id = data.get("request_id").and_then(Value::as_str).unwrap_or("");
        let group_id = data.get("group_id").and_then(Value::as_u64).unwrap_or(0);
        let initiator_id = data
            .get("initiator_id")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let req_time = data.get("time").and_then(Value::as_i64).unwrap_or(time);
        let state = data
            .get("state")
            .and_then(Value::as_str)
            .map(ToString::to_string);
        let request_type = data
            .get("request_type")
            .and_then(Value::as_str)
            .unwrap_or("join");
        let gid = group_id.to_string();
        let group = self.api.get_group_info(&gid, false).await?;

        let mut user = self
            .api
            .get_user_info(&initiator_id.to_string(), false)
            .await?;
        let mut target = None;
        let mut reason = None;
        let mut member = None;

        if request_type == "invite" {
            let gm = self
                .api
                .get_group_member_info(&gid, &initiator_id.to_string(), false)
                .await?;
            user = member_to_user(&gm);
            member = Some(gm);
            if let Some(invitee_id) = data.get("invitee_id").and_then(Value::as_u64) {
                target = Some(
                    self.api
                        .get_user_info(&invitee_id.to_string(), false)
                        .await?,
                );
            }
        } else {
            reason = data
                .get("comment")
                .and_then(Value::as_str)
                .map(ToString::to_string);
        }

        let mut ev = base_event(
            encode_request_id(RequestScene::Group, req_id),
            "request",
            "group_add",
            req_time,
            user,
            data.clone(),
        );
        ev.member = member;
        ev.group = Some(group);
        ev.target = target;
        ev.state = state;
        ev.reason = reason;
        Ok(ev)
    }

    pub async fn convert_group_invitation(&self, time: i64, data: &Value) -> Result<PhiliaEvent> {
        let req_id = data.get("request_id").and_then(Value::as_str).unwrap_or("");
        let group_id = data.get("group_id").and_then(Value::as_u64).unwrap_or(0);
        let initiator_id = data
            .get("initiator_id")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let req_time = data.get("time").and_then(Value::as_i64).unwrap_or(time);
        let state = data
            .get("state")
            .and_then(Value::as_str)
            .map(ToString::to_string);
        let user = self
            .api
            .get_user_info(&initiator_id.to_string(), false)
            .await?;
        let group = self
            .api
            .get_group_info(&group_id.to_string(), false)
            .await?;

        let mut ev = base_event(
            encode_request_id(RequestScene::GroupInvitation, req_id),
            "request",
            "group_invite",
            req_time,
            user,
            data.clone(),
        );
        ev.group = Some(group);
        ev.state = state;
        Ok(ev)
    }

    pub async fn convert_group_notification(
        &self,
        event: &MilkyEvent,
        raw: Value,
    ) -> Result<PhiliaEvent> {
        let notif_type = event.data.get("type").and_then(Value::as_str).unwrap_or("");
        if notif_type == "join_request" || notif_type == "invited_join_request" {
            let group_id = event
                .data
                .get("group_id")
                .and_then(Value::as_u64)
                .unwrap_or(0);
            let notification_seq = event
                .data
                .get("notification_seq")
                .and_then(Value::as_u64)
                .unwrap_or(0);
            let initiator_id = event
                .data
                .get("initiator_id")
                .and_then(Value::as_u64)
                .unwrap_or(0);
            let state = event
                .data
                .get("state")
                .and_then(Value::as_str)
                .map(ToString::to_string);
            let invitation = notif_type == "invited_join_request";

            let group = self
                .api
                .get_group_info(&group_id.to_string(), false)
                .await?;
            let user = self
                .api
                .get_user_info(&initiator_id.to_string(), false)
                .await?;

            let mut ev = base_event(
                encode_request_id(
                    if invitation {
                        RequestScene::GroupInvitation
                    } else {
                        RequestScene::Group
                    },
                    &format!("{group_id}:{notification_seq}"),
                ),
                "request",
                if invitation {
                    "group_invite"
                } else {
                    "group_add"
                },
                event.time,
                user,
                raw,
            );
            ev.group = Some(group);
            ev.state = state;
            if notif_type == "join_request" {
                ev.reason = event
                    .data
                    .get("comment")
                    .and_then(Value::as_str)
                    .map(ToString::to_string);
            }
            if invitation
                && let Some(target_uid) = event.data.get("target_user_id").and_then(Value::as_u64)
            {
                ev.target = Some(
                    self.api
                        .get_user_info(&target_uid.to_string(), false)
                        .await?,
                );
            }
            return Ok(ev);
        }

        Ok(base_event(
            new_ulid(),
            "notice",
            &format!("milky_{notif_type}"),
            event.time,
            UserInfo::default(),
            raw,
        ))
    }

    fn convert_group_disband(&self, event: &MilkyEvent, raw: Value) -> PhiliaEvent {
        let group_id = event
            .data
            .get("group_id")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let operator_id = event
            .data
            .get("operator_id")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let mut ev = base_event(
            new_ulid(),
            "notice",
            "group_disband",
            event.time,
            UserInfo {
                id: operator_id.to_string(),
                name: String::new(),
                ..Default::default()
            },
            raw,
        );
        ev.group = Some(GroupInfo {
            id: group_id.to_string(),
            name: String::new(),
            ..Default::default()
        });
        ev
    }

    fn convert_peer_pin_change(&self, event: &MilkyEvent, raw: Value) -> PhiliaEvent {
        base_event(
            new_ulid(),
            "notice",
            "peer_pin_change",
            event.time,
            UserInfo::default(),
            raw,
        )
    }

    async fn convert_friend_nudge(&self, event: &MilkyEvent, raw: Value) -> Result<PhiliaEvent> {
        let user_id = event
            .data
            .get("user_id")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let user = self.api.get_user_info(&user_id.to_string(), false).await?;
        let mut ev = base_event(new_ulid(), "notice", "user_poke", event.time, user, raw);
        if event.data.get("is_self_send").and_then(Value::as_bool) == Some(true) {
            ev.is_self = Some(true);
        }
        if event.data.get("is_self_receive").and_then(Value::as_bool) == Some(true) {
            ev.is_self_target = Some(true);
        }
        Ok(ev)
    }

    async fn convert_friend_file_upload(
        &self,
        event: &MilkyEvent,
        raw: Value,
    ) -> Result<PhiliaEvent> {
        let user_id = event
            .data
            .get("user_id")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let file_id = event
            .data
            .get("file_id")
            .and_then(Value::as_str)
            .unwrap_or("");
        let file_name = event
            .data
            .get("file_name")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let file_size = event.data.get("file_size").and_then(Value::as_u64);
        let user = self.api.get_user_info(&user_id.to_string(), false).await?;
        let mut ev = base_event(
            new_ulid(),
            "notice",
            "user_file_upload",
            event.time,
            user,
            raw,
        );
        ev.file = Some(FileSegment {
            name: file_name,
            summary: None,
            size: file_size,
            data: FileDataKind::Id,
            id: Some(encode_file_id(
                FileScene::Private,
                file_id,
                Some(user_id as u32),
            )),
            binary: None,
            url: None,
            path: None,
        });
        if event.data.get("is_self").and_then(Value::as_bool) == Some(true) {
            ev.is_self = Some(true);
        }
        Ok(ev)
    }

    async fn convert_group_admin_change(
        &self,
        event: &MilkyEvent,
        raw: Value,
    ) -> Result<PhiliaEvent> {
        let group_id = event
            .data
            .get("group_id")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let user_id = event
            .data
            .get("user_id")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let is_set = event
            .data
            .get("is_set")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let gid = group_id.to_string();

        let op = if let Some(op_id) = event.data.get("operator_id").and_then(Value::as_u64) {
            self.api
                .get_group_member_info(&gid, &op_id.to_string(), false)
                .await?
        } else {
            let members = self.api.get_group_member_array(&gid, false).await?;
            match members
                .into_iter()
                .find(|m| m.role == Some(philia_protocol::MemberRole::Owner))
            {
                Some(owner) => owner,
                None => self
                    .api
                    .get_group_member_array(&gid, true)
                    .await?
                    .into_iter()
                    .find(|m| m.role == Some(philia_protocol::MemberRole::Owner))
                    .ok_or_else(|| PhiliaError::msg("group owner not found for admin change"))?,
            }
        };
        let target_gm = self
            .api
            .get_group_member_info(&gid, &user_id.to_string(), false)
            .await?;
        let group = self.api.get_group_info(&gid, false).await?;

        let mut ev = base_event(
            new_ulid(),
            "notice",
            "group_member_info",
            event.time,
            member_to_user(&op),
            raw,
        );
        ev.member = Some(op);
        ev.target = Some(member_to_user(&target_gm));
        ev.group = Some(group);
        ev.change = Some(json!({ "role": if is_set { "admin" } else { "member" } }));
        Ok(ev)
    }

    async fn convert_group_essence_message_change(
        &self,
        event: &MilkyEvent,
        raw: Value,
    ) -> Result<PhiliaEvent> {
        let group_id = event
            .data
            .get("group_id")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let message_seq = event
            .data
            .get("message_seq")
            .and_then(Value::as_u64)
            .unwrap_or(0) as u32;
        let is_set = event
            .data
            .get("is_set")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let gid = group_id.to_string();
        let msg_id = encode_message_id(MessageScene::Group, group_id as u32, message_seq);
        let msg = self.api.get_msg(&msg_id).await?;
        let group = self.api.get_group_info(&gid, false).await?;

        let mut ev = base_event(
            new_ulid(),
            "notice",
            if is_set {
                "group_essence_message_add"
            } else {
                "group_essence_message_del"
            },
            event.time,
            msg.user,
            raw,
        );
        ev.group = Some(group);
        ev.message_id = Some(msg.id);
        Ok(ev)
    }

    async fn convert_group_member_increase(
        &self,
        event: &MilkyEvent,
        raw: Value,
    ) -> Result<PhiliaEvent> {
        let group_id = event
            .data
            .get("group_id")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let user_id = event
            .data
            .get("user_id")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let gid = group_id.to_string();
        let gm = self
            .api
            .get_group_member_info(&gid, &user_id.to_string(), false)
            .await?;
        let group = self.api.get_group_info(&gid, false).await?;

        let mut ev = base_event(
            new_ulid(),
            "notice",
            "group_member_add",
            event.time,
            member_to_user(&gm),
            raw,
        );
        ev.member = Some(gm);
        ev.group = Some(group);
        if let Some(op_id) = event.data.get("operator_id").and_then(Value::as_u64) {
            ev.operator = Some(
                self.api
                    .get_group_member_info(&gid, &op_id.to_string(), false)
                    .await?,
            );
        }
        if let Some(inv_id) = event.data.get("invitor_id").and_then(Value::as_u64) {
            ev.invitor = Some(
                self.api
                    .get_group_member_info(&gid, &inv_id.to_string(), false)
                    .await?,
            );
        }
        Ok(ev)
    }

    async fn convert_group_member_decrease(
        &self,
        event: &MilkyEvent,
        raw: Value,
    ) -> Result<PhiliaEvent> {
        let group_id = event
            .data
            .get("group_id")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let user_id = event
            .data
            .get("user_id")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let gid = group_id.to_string();
        let gm = self
            .api
            .get_group_member_info(&gid, &user_id.to_string(), false)
            .await?;
        let group = self.api.get_group_info(&gid, false).await?;

        let mut ev = base_event(
            new_ulid(),
            "notice",
            "group_member_del",
            event.time,
            member_to_user(&gm),
            raw,
        );
        ev.member = Some(gm);
        ev.group = Some(group);
        if let Some(op_id) = event.data.get("operator_id").and_then(Value::as_u64) {
            ev.operator = Some(
                self.api
                    .get_group_member_info(&gid, &op_id.to_string(), false)
                    .await?,
            );
        }
        Ok(ev)
    }

    async fn convert_group_name_change(
        &self,
        event: &MilkyEvent,
        raw: Value,
    ) -> Result<PhiliaEvent> {
        let group_id = event
            .data
            .get("group_id")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let operator_id = event
            .data
            .get("operator_id")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let new_name = event
            .data
            .get("new_group_name")
            .or_else(|| event.data.get("name"))
            .and_then(Value::as_str)
            .unwrap_or("");
        let gid = group_id.to_string();
        let op = self
            .api
            .get_group_member_info(&gid, &operator_id.to_string(), false)
            .await?;
        let group = self.api.get_group_info(&gid, false).await?;

        let mut ev = base_event(
            new_ulid(),
            "notice",
            "group_info",
            event.time,
            member_to_user(&op),
            raw,
        );
        ev.member = Some(op);
        ev.group = Some(group);
        ev.change = Some(json!({ "name": new_name }));
        Ok(ev)
    }

    async fn convert_group_message_reaction(
        &self,
        event: &MilkyEvent,
        raw: Value,
    ) -> Result<PhiliaEvent> {
        let group_id = event
            .data
            .get("group_id")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let user_id = event
            .data
            .get("user_id")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let message_seq = event
            .data
            .get("message_seq")
            .and_then(Value::as_u64)
            .unwrap_or(0) as u32;
        let face_id = event
            .data
            .get("face_id")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let reaction_type = event
            .data
            .get("reaction_type")
            .and_then(Value::as_str)
            .unwrap_or("face")
            .to_string();
        let is_add = event
            .data
            .get("is_add")
            .and_then(Value::as_bool)
            .unwrap_or(true);
        let gid = group_id.to_string();
        let gm = self
            .api
            .get_group_member_info(&gid, &user_id.to_string(), false)
            .await?;
        let group = self.api.get_group_info(&gid, false).await?;

        let mut ev = base_event(
            new_ulid(),
            "notice",
            if is_add {
                "group_message_reaction_add"
            } else {
                "group_message_reaction_del"
            },
            event.time,
            member_to_user(&gm),
            raw,
        );
        ev.member = Some(gm);
        ev.group = Some(group);
        ev.message_id = Some(encode_message_id(
            MessageScene::Group,
            group_id as u32,
            message_seq,
        ));
        ev.reaction = Some(MessageReactionData {
            reaction_type,
            id: face_id,
        });
        Ok(ev)
    }

    async fn convert_group_mute(&self, event: &MilkyEvent, raw: Value) -> Result<PhiliaEvent> {
        let group_id = event
            .data
            .get("group_id")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let user_id = event
            .data
            .get("user_id")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let operator_id = event
            .data
            .get("operator_id")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let duration = event
            .data
            .get("duration")
            .and_then(Value::as_i64)
            .unwrap_or(0);
        let gid = group_id.to_string();
        let op = self
            .api
            .get_group_member_info(&gid, &operator_id.to_string(), false)
            .await?;
        let target_gm = self
            .api
            .get_group_member_info(&gid, &user_id.to_string(), false)
            .await?;
        let group = self.api.get_group_info(&gid, false).await?;

        let mut ev = base_event(
            new_ulid(),
            "notice",
            "group_member_info",
            event.time,
            member_to_user(&op),
            raw,
        );
        ev.member = Some(op);
        ev.target = Some(member_to_user(&target_gm));
        ev.group = Some(group);
        ev.change = Some(json!({ "mute_time": duration }));
        Ok(ev)
    }

    async fn convert_group_whole_mute(
        &self,
        event: &MilkyEvent,
        raw: Value,
    ) -> Result<PhiliaEvent> {
        let group_id = event
            .data
            .get("group_id")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let operator_id = event
            .data
            .get("operator_id")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let is_mute = event
            .data
            .get("is_mute")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let gid = group_id.to_string();
        let op = self
            .api
            .get_group_member_info(&gid, &operator_id.to_string(), false)
            .await?;
        let group = self.api.get_group_info(&gid, false).await?;

        let mut ev = base_event(
            new_ulid(),
            "notice",
            "group_info",
            event.time,
            member_to_user(&op),
            raw,
        );
        ev.member = Some(op);
        ev.group = Some(group);
        ev.change = Some(json!({ "whole_mute": is_mute }));
        Ok(ev)
    }

    async fn convert_group_nudge(&self, event: &MilkyEvent, raw: Value) -> Result<PhiliaEvent> {
        let group_id = event
            .data
            .get("group_id")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let sender_id = event
            .data
            .get("sender_id")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let receiver_id = event
            .data
            .get("receiver_id")
            .and_then(Value::as_u64)
            .unwrap_or(sender_id);
        let gid = group_id.to_string();
        let sender = self
            .api
            .get_group_member_info(&gid, &sender_id.to_string(), false)
            .await?;
        let group = self.api.get_group_info(&gid, false).await?;

        let mut ev = base_event(
            new_ulid(),
            "notice",
            "group_poke",
            event.time,
            member_to_user(&sender),
            raw,
        );
        ev.member = Some(sender);
        ev.group = Some(group);
        if sender_id != receiver_id {
            let receiver = self
                .api
                .get_group_member_info(&gid, &receiver_id.to_string(), false)
                .await?;
            ev.target = Some(member_to_user(&receiver));
        }
        Ok(ev)
    }

    async fn convert_group_file_upload(
        &self,
        event: &MilkyEvent,
        raw: Value,
    ) -> Result<PhiliaEvent> {
        let group_id = event
            .data
            .get("group_id")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let user_id = event
            .data
            .get("user_id")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let file_id = event
            .data
            .get("file_id")
            .and_then(Value::as_str)
            .unwrap_or("");
        let file_name = event
            .data
            .get("file_name")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let file_size = event.data.get("file_size").and_then(Value::as_u64);
        let gid = group_id.to_string();
        let gm = self
            .api
            .get_group_member_info(&gid, &user_id.to_string(), false)
            .await?;
        let group = self.api.get_group_info(&gid, false).await?;

        let mut ev = base_event(
            new_ulid(),
            "notice",
            "group_file_upload",
            event.time,
            member_to_user(&gm),
            raw,
        );
        ev.member = Some(gm);
        ev.group = Some(group);
        ev.file = Some(FileSegment {
            name: file_name,
            summary: None,
            size: file_size,
            data: FileDataKind::Id,
            id: Some(encode_file_id(
                FileScene::Group,
                file_id,
                Some(group_id as u32),
            )),
            binary: None,
            url: None,
            path: None,
        });
        Ok(ev)
    }
}

fn base_event(
    id: String,
    event_type: &str,
    scene: &str,
    time: i64,
    user: UserInfo,
    raw: Value,
) -> PhiliaEvent {
    PhiliaEvent {
        id,
        event_type: event_type.to_string(),
        scene: scene.to_string(),
        time,
        user,
        member: None,
        group: None,
        message: None,
        summary: None,
        is_self: None,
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
        raw: Some(raw),
    }
}

trait EventExt {
    fn with_reason(self, reason: Option<String>) -> Self;
}

impl EventExt for PhiliaEvent {
    fn with_reason(mut self, reason: Option<String>) -> Self {
        self.reason = reason;
        self
    }
}

pub(crate) fn member_to_user(member: &GroupMemberInfo) -> UserInfo {
    UserInfo {
        id: member.id.clone(),
        name: member.name.clone(),
        avatar: member.avatar.clone(),
        remark: member.remark.clone(),
        block: member.block,
        extra: member.extra.clone(),
    }
}

pub(crate) fn parse_role(role: Option<&str>) -> Option<philia_protocol::MemberRole> {
    match role {
        Some("owner") => Some(philia_protocol::MemberRole::Owner),
        Some("admin") => Some(philia_protocol::MemberRole::Admin),
        Some("member") => Some(philia_protocol::MemberRole::Member),
        _ => None,
    }
}

pub(crate) fn user_from_milky(u: &MilkyUser, existing: Option<&UserInfo>) -> UserInfo {
    let id = u.user_id.to_string();
    let mut info = existing.cloned().unwrap_or_default();
    info.id = id.clone();
    info.name = u.nickname.clone();
    info.avatar = Some(format!("https://q.qlogo.cn/g?b=qq&s=0&nk={id}"));
    if u.remark.is_some() {
        info.remark = u.remark.clone();
    }
    info
}

pub(crate) fn group_from_milky(g: &MilkyGroup, existing: Option<&GroupInfo>) -> GroupInfo {
    let id = g.group_id.to_string();
    let mut info = existing.cloned().unwrap_or_default();
    info.id = id.clone();
    info.name = g.display_name();
    info.avatar = Some(format!("https://p.qlogo.cn/gh/{id}/{id}/0"));
    if g.remark.is_some() {
        info.remark = g.remark.clone();
    }
    info
}

pub(crate) fn member_from_milky(
    m: &MilkyGroupMember,
    existing: Option<&GroupMemberInfo>,
) -> GroupMemberInfo {
    let id = m.user_id.to_string();
    let mut info = existing.cloned().unwrap_or_default();
    info.id = id.clone();
    info.name = m.nickname.clone();
    info.card = m.card.clone();
    info.title = Some(m.title.clone());
    info.avatar = Some(format!("https://q.qlogo.cn/g?b=qq&s=0&nk={id}"));
    info.role = parse_role(m.role.as_deref());
    info.mute_time = Some(m.shut_up_end_time);
    info
}
