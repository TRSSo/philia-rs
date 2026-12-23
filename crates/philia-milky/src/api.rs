use std::collections::HashMap;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use philia_protocol::{
    FileDataKind, FileSegment, ForwardNode, GroupAnnouncement, GroupInfo, GroupMemberInfo,
    MemberRole, MessageSegment, PhiliaApi, PhiliaEvent, SelfInfo, SendMsgResponse, UserInfo,
    VersionDetail, VersionInfo,
};
use philia_util::{MatchMode, ModeMatch, PhiliaError, Result, StringOrList};
use serde_json::{Value, json};
use tokio::sync::RwLock;

use crate::common::{
    FileScene, MessageScene, RequestScene, decode_file_id, decode_message_id, decode_request_id,
    encode_file_id, encode_message_id,
};
use crate::event::{MilkyEventConverter, group_from_milky, member_from_milky, user_from_milky};
use crate::message::{FileHandler, philia_to_milky, resolve_file_uri};
use crate::types::{
    IncomingForwardedMessage, IncomingMessage, MilkyGroup, MilkyGroupAnnouncement,
    MilkyGroupMember, MilkyUser,
};

/// Transport abstraction for issuing Milky 1.3 HTTP API calls.
#[async_trait]
pub trait MilkyTransport: Send + Sync {
    async fn request(&self, action: &str, params: Value) -> Result<Value>;
}

/// Converts Philia API calls into Milky 1.3 API requests with in-memory contact caching.
pub struct MilkyApiConverter<T: MilkyTransport> {
    transport: Arc<T>,
    self_info: RwLock<Option<SelfInfo>>,
    user_cache: RwLock<HashMap<String, UserInfo>>,
    group_cache: RwLock<HashMap<String, GroupInfo>>,
    group_member_cache: RwLock<HashMap<String, HashMap<String, GroupMemberInfo>>>,
}

impl<T: MilkyTransport + 'static> MilkyApiConverter<T> {
    pub fn new(transport: Arc<T>) -> Self {
        Self {
            transport,
            self_info: RwLock::new(None),
            user_cache: RwLock::new(HashMap::new()),
            group_cache: RwLock::new(HashMap::new()),
            group_member_cache: RwLock::new(HashMap::new()),
        }
    }

    pub fn transport(&self) -> &Arc<T> {
        &self.transport
    }

    pub async fn convert_user_info(&self, user: &MilkyUser) -> UserInfo {
        let id = user.user_id.to_string();
        let mut cache = self.user_cache.write().await;
        let info = user_from_milky(user, cache.get(&id));
        cache.insert(id, info.clone());
        info
    }

    pub async fn convert_group_info(&self, group: &MilkyGroup) -> GroupInfo {
        let id = group.group_id.to_string();
        let mut cache = self.group_cache.write().await;
        let info = group_from_milky(group, cache.get(&id));
        cache.insert(id, info.clone());
        info
    }

    pub async fn convert_group_member_info(&self, member: &MilkyGroupMember) -> GroupMemberInfo {
        let gid = member.group_id.to_string();
        let uid = member.user_id.to_string();
        let mut cache = self.group_member_cache.write().await;
        let group_map = cache.entry(gid).or_default();
        let info = member_from_milky(member, group_map.get(&uid));
        group_map.insert(uid, info.clone());
        info
    }

    pub async fn get_forward_msg(&self, id: &str) -> Result<Vec<ForwardNode>>
    where
        T: 'static,
    {
        let res = self
            .transport
            .request("get_forwarded_messages", json!({ "forward_id": id }))
            .await?;
        let messages: Vec<IncomingForwardedMessage> =
            serde_json::from_value(res.get("messages").cloned().unwrap_or_else(|| json!([])))
                .map_err(|e| PhiliaError::msg(format!("invalid forwarded messages: {e}")))?;
        let ev_conv = MilkyEventConverter::new(Arc::new(self.clone_caches()));
        let mut out = Vec::with_capacity(messages.len());
        for m in &messages {
            out.push(ev_conv.convert_incoming_forwarded_message(m).await);
        }
        Ok(out)
    }

    fn clone_caches(&self) -> Self {
        Self {
            transport: Arc::clone(&self.transport),
            self_info: RwLock::new(None),
            user_cache: RwLock::new(HashMap::new()),
            group_cache: RwLock::new(HashMap::new()),
            group_member_cache: RwLock::new(HashMap::new()),
        }
    }

    async fn get_file_uri(&self, file: &FileSegment) -> Result<String> {
        if file.data == FileDataKind::Id {
            let id = file
                .id
                .as_deref()
                .ok_or_else(|| PhiliaError::msg("file segment missing id"))?;
            let resolved = self.get_file(id).await?;
            return resolve_file_uri(self, &resolved).await;
        }
        resolve_file_uri(self, file).await
    }

    async fn send_file_internal(
        &self,
        scene: &str,
        id: &str,
        file: &FileSegment,
    ) -> Result<String> {
        let file_uri = self.get_file_uri(file).await?;
        let peer_id = parse_u64(id)?;
        let (file_id, file_scene) = if scene == "user" {
            let res = self
                .transport
                .request(
                    "upload_private_file",
                    json!({
                        "user_id": peer_id,
                        "file_uri": file_uri,
                        "file_name": file.name,
                    }),
                )
                .await?;
            let fid = res
                .get("file_id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            (fid, FileScene::Private)
        } else {
            let res = self
                .transport
                .request(
                    "upload_group_file",
                    json!({
                        "group_id": peer_id,
                        "file_uri": file_uri,
                        "file_name": file.name,
                    }),
                )
                .await?;
            let fid = res
                .get("file_id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            (fid, FileScene::Group)
        };
        Ok(encode_file_id(file_scene, &file_id, Some(peer_id as u32)))
    }

    async fn get_group_announcements(&self, gid: &str) -> Result<Vec<GroupAnnouncement>> {
        let group_id = parse_u64(gid)?;
        let res = self
            .transport
            .request(
                "get_group_announcement_list",
                json!({ "group_id": group_id }),
            )
            .await?;
        let list: Vec<MilkyGroupAnnouncement> = serde_json::from_value(
            res.get("announcements")
                .cloned()
                .unwrap_or_else(|| json!([])),
        )
        .map_err(|e| PhiliaError::msg(format!("invalid announcement list: {e}")))?;
        Ok(list
            .into_iter()
            .map(|a| {
                let image = a
                    .image_url
                    .filter(|u| !u.is_empty())
                    .map(|url| FileSegment::from_url(String::new(), url));
                GroupAnnouncement {
                    id: a.announcement_id,
                    time: a.time,
                    gid: a.group_id.to_string(),
                    uid: a.user_id.to_string(),
                    content: a.content,
                    image,
                }
            })
            .collect())
    }
}

#[async_trait]
impl<T: MilkyTransport + 'static> FileHandler for MilkyApiConverter<T> {
    async fn resolve_file_url(&self, id: &str) -> Result<String> {
        let file = self.get_file(id).await?;
        file.url
            .ok_or_else(|| PhiliaError::msg(format!("resolved file '{id}' has no url")))
    }

    async fn upload_file(&self, scene: &str, peer_id: &str, file: &FileSegment) -> Result<String> {
        self.send_file_internal(scene, peer_id, file).await
    }
}

#[async_trait]
impl<T: MilkyTransport + 'static> PhiliaApi for MilkyApiConverter<T> {
    async fn get_version(&self) -> Result<VersionInfo> {
        let res = self.transport.request("get_impl_info", json!({})).await?;
        let milky_version = res
            .get("milky_version")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let impl_name = res
            .get("impl_name")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let proto_type = res
            .get("qq_protocol_type")
            .and_then(Value::as_str)
            .unwrap_or("");
        let proto_ver = res
            .get("qq_protocol_version")
            .and_then(Value::as_str)
            .unwrap_or("");
        let impl_version = res
            .get("impl_version")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();

        Ok(VersionInfo {
            impl_info: VersionDetail {
                id: "QQ".to_string(),
                name: "Milky".to_string(),
                version: milky_version,
            },
            proto: VersionDetail {
                id: impl_name,
                name: format!("{proto_type}-{proto_ver}"),
                version: impl_version,
            },
        })
    }

    async fn get_self_info(&self, refresh: bool) -> Result<SelfInfo> {
        if !refresh && let Some(cached) = self.self_info.read().await.clone() {
            return Ok(cached);
        }
        let res = self.transport.request("get_login_info", json!({})).await?;
        let uin = res.get("uin").and_then(Value::as_u64).unwrap_or(0);
        let name = res
            .get("nickname")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let info = SelfInfo {
            id: uin.to_string(),
            name,
            avatar: Some(format!("https://q.qlogo.cn/g?b=qq&s=0&nk={uin}")),
            extra: serde_json::Map::new(),
        };
        *self.self_info.write().await = Some(info.clone());
        Ok(info)
    }

    async fn set_self_info(&self, _data: Value) -> Result<()> {
        Ok(())
    }

    async fn get_user_info(&self, id: &str, refresh: bool) -> Result<UserInfo> {
        if !refresh && let Some(cached) = self.user_cache.read().await.get(id).cloned() {
            return Ok(cached);
        }
        let user_id = parse_u64(id)?;
        let res = self
            .transport
            .request(
                "get_friend_info",
                json!({ "user_id": user_id, "no_cache": refresh }),
            )
            .await?;
        let friend: MilkyUser =
            serde_json::from_value(res.get("friend").cloned().unwrap_or_else(|| json!({})))
                .map_err(|e| PhiliaError::msg(format!("invalid friend info: {e}")))?;
        Ok(self.convert_user_info(&friend).await)
    }

    async fn get_group_info(&self, id: &str, refresh: bool) -> Result<GroupInfo> {
        if !refresh && let Some(cached) = self.group_cache.read().await.get(id).cloned() {
            return Ok(cached);
        }
        let group_id = parse_u64(id)?;
        let res = self
            .transport
            .request(
                "get_group_info",
                json!({ "group_id": group_id, "no_cache": refresh }),
            )
            .await?;
        let group: MilkyGroup =
            serde_json::from_value(res.get("group").cloned().unwrap_or_else(|| json!({})))
                .map_err(|e| PhiliaError::msg(format!("invalid group info: {e}")))?;
        Ok(self.convert_group_info(&group).await)
    }

    async fn get_group_member_info(
        &self,
        gid: &str,
        uid: &str,
        refresh: bool,
    ) -> Result<GroupMemberInfo> {
        if !refresh
            && let Some(cached) = self
                .group_member_cache
                .read()
                .await
                .get(gid)
                .and_then(|m| m.get(uid))
                .cloned()
        {
            return Ok(cached);
        }
        let group_id = parse_u64(gid)?;
        let user_id = parse_u64(uid)?;
        let res = self
            .transport
            .request(
                "get_group_member_info",
                json!({ "group_id": group_id, "user_id": user_id, "no_cache": refresh }),
            )
            .await?;
        let member: MilkyGroupMember =
            serde_json::from_value(res.get("member").cloned().unwrap_or_else(|| json!({})))
                .map_err(|e| PhiliaError::msg(format!("invalid group member info: {e}")))?;
        Ok(self.convert_group_member_info(&member).await)
    }

    async fn set_info(&self, scene: &str, id: &str, data: Value) -> Result<()> {
        if scene == "group" {
            let group_id = parse_u64(id)?;
            if let Some(name) = data.get("name").and_then(Value::as_str) {
                self.transport
                    .request(
                        "set_group_name",
                        json!({ "group_id": group_id, "new_group_name": name }),
                    )
                    .await?;
            }
            if let Some(avatar) = data.get("avatar") {
                let image_uri = match avatar {
                    Value::String(s) => s.clone(),
                    other => other.to_string(),
                };
                self.transport
                    .request(
                        "set_group_avatar",
                        json!({ "group_id": group_id, "image_uri": image_uri }),
                    )
                    .await?;
            }
            if let Some(whole_mute) = data.get("whole_mute").and_then(Value::as_bool) {
                self.transport
                    .request(
                        "set_group_whole_mute",
                        json!({ "group_id": group_id, "is_mute": whole_mute }),
                    )
                    .await?;
            }
        }
        Ok(())
    }

    async fn set_group_member_info(&self, gid: &str, uid: &str, data: Value) -> Result<()> {
        let group_id = parse_u64(gid)?;
        let user_id = parse_u64(uid)?;
        if let Some(card) = data.get("card").and_then(Value::as_str) {
            self.transport
                .request(
                    "set_group_member_card",
                    json!({ "group_id": group_id, "user_id": user_id, "card": card }),
                )
                .await?;
        }
        if let Some(title) = data.get("title").and_then(Value::as_str) {
            self.transport
                .request(
                    "set_group_member_special_title",
                    json!({ "group_id": group_id, "user_id": user_id, "special_title": title }),
                )
                .await?;
        }
        if let Some(role) = data.get("role").and_then(Value::as_str) {
            self.transport
                .request(
                    "set_group_member_admin",
                    json!({
                        "group_id": group_id,
                        "user_id": user_id,
                        "is_set": role == "admin",
                    }),
                )
                .await?;
        }
        if let Some(mute_time) = data.get("mute_time").and_then(Value::as_i64) {
            self.transport
                .request(
                    "set_group_member_mute",
                    json!({
                        "group_id": group_id,
                        "user_id": user_id,
                        "duration": mute_time,
                    }),
                )
                .await?;
        }
        Ok(())
    }

    async fn del_user(&self, _id: &str, _block: bool) -> Result<()> {
        Ok(())
    }

    async fn del_group(&self, id: &str, _block: bool, dismiss: bool) -> Result<()> {
        if !dismiss {
            let self_info = self.get_self_info(false).await?;
            let member = self.get_group_member_info(id, &self_info.id, false).await?;
            if member.role == Some(MemberRole::Owner) {
                return Ok(());
            }
        }
        let group_id = parse_u64(id)?;
        self.transport
            .request("quit_group", json!({ "group_id": group_id }))
            .await?;
        Ok(())
    }

    async fn del_group_member(&self, gid: &str, uid: &str, block: bool) -> Result<()> {
        let group_id = parse_u64(gid)?;
        let user_id = parse_u64(uid)?;
        self.transport
            .request(
                "kick_group_member",
                json!({
                    "group_id": group_id,
                    "user_id": user_id,
                    "reject_add_request": block,
                }),
            )
            .await?;
        Ok(())
    }

    async fn send_msg(
        &self,
        scene: &str,
        id: &str,
        data: Vec<MessageSegment>,
    ) -> Result<SendMsgResponse> {
        let converted = philia_to_milky(self, scene, id, &data).await?;
        if converted.segments.is_empty() {
            if converted.summary.is_empty() {
                return Err(PhiliaError::msg("empty message"));
            }
            return Ok(SendMsgResponse {
                id: String::new(),
                time: now_unix_secs(),
                file_id: if converted.file_ids.is_empty() {
                    None
                } else {
                    Some(converted.file_ids)
                },
                raw: None,
            });
        }
        let peer_id = parse_u64(id)?;
        let res = if scene == "user" {
            self.transport
                .request(
                    "send_private_message",
                    json!({ "user_id": peer_id, "message": converted.segments }),
                )
                .await?
        } else {
            self.transport
                .request(
                    "send_group_message",
                    json!({ "group_id": peer_id, "message": converted.segments }),
                )
                .await?
        };
        let message_seq = res.get("message_seq").and_then(Value::as_u64).unwrap_or(0) as u32;
        let time = res
            .get("time")
            .and_then(Value::as_i64)
            .unwrap_or_else(now_unix_secs);
        let msg_scene = if scene == "user" {
            MessageScene::Friend
        } else {
            MessageScene::parse(scene).unwrap_or(MessageScene::Group)
        };
        let mut raw = res.clone();
        if let Some(obj) = raw.as_object_mut() {
            obj.insert("seq".to_string(), json!(message_seq));
        }
        Ok(SendMsgResponse {
            id: encode_message_id(msg_scene, peer_id as u32, message_seq),
            time,
            file_id: if converted.file_ids.is_empty() {
                None
            } else {
                Some(converted.file_ids)
            },
            raw: Some(raw),
        })
    }

    async fn send_multi_msg(
        &self,
        scene: &str,
        id: &str,
        data: Vec<ForwardNode>,
    ) -> Result<Vec<SendMsgResponse>> {
        let mut messages = Vec::new();
        for node in data {
            let converted = philia_to_milky(self, scene, id, &node.message).await?;
            if converted.segments.is_empty() {
                continue;
            }
            let uid = node
                .user
                .as_ref()
                .and_then(|u| u.id.parse::<u64>().ok())
                .unwrap_or(80_000_000);
            let name = node
                .user
                .as_ref()
                .map(|u| u.name.as_str())
                .filter(|s| !s.is_empty())
                .unwrap_or("anonymous");
            messages.push(json!({
                "user_id": uid,
                "sender_name": name,
                "name": name,
                "segments": converted.segments,
            }));
        }
        if messages.is_empty() {
            return Ok(vec![SendMsgResponse {
                id: String::new(),
                time: now_unix_secs(),
                file_id: None,
                raw: None,
            }]);
        }
        let resp = self
            .send_msg(
                scene,
                id,
                vec![MessageSegment::Platform {
                    matcher: ModeMatch {
                        mode: MatchMode::Include,
                        list: StringOrList::One("Milky".to_string()),
                    },
                    data: json!({
                        "type": "forward",
                        "data": { "messages": messages }
                    }),
                }],
            )
            .await?;
        Ok(vec![resp])
    }

    async fn get_msg(&self, id: &str) -> Result<PhiliaEvent> {
        let (scene, peer_id, message_seq) = decode_message_id(id)?;
        let res = self
            .transport
            .request(
                "get_message",
                json!({
                    "message_scene": scene.as_str(),
                    "peer_id": peer_id,
                    "message_seq": message_seq,
                }),
            )
            .await?;
        let msg_val = res.get("message").cloned().unwrap_or_else(|| json!({}));
        let ev_conv = MilkyEventConverter::new(Arc::new(self.clone_caches()));
        ev_conv.convert_incoming_message_value(&msg_val).await
    }

    async fn del_msg(&self, id: &str) -> Result<()> {
        let (scene, peer_id, message_seq) = decode_message_id(id)?;
        if scene == MessageScene::Group {
            self.transport
                .request(
                    "recall_group_message",
                    json!({ "group_id": peer_id, "message_seq": message_seq }),
                )
                .await?;
        } else {
            self.transport
                .request(
                    "recall_private_message",
                    json!({ "user_id": peer_id, "message_seq": message_seq }),
                )
                .await?;
        }
        Ok(())
    }

    async fn send_msg_forward(&self, scene: &str, id: &str, mid: &str) -> Result<SendMsgResponse> {
        let (msg_scene, peer_id, message_seq) = decode_message_id(mid)?;
        let res = self
            .transport
            .request(
                "get_message",
                json!({
                    "message_scene": msg_scene.as_str(),
                    "peer_id": peer_id,
                    "message_seq": message_seq,
                }),
            )
            .await?;
        let segments = res
            .get("message")
            .and_then(|m| m.get("segments"))
            .cloned()
            .unwrap_or_else(|| json!([]));
        self.send_msg(
            scene,
            id,
            vec![MessageSegment::Platform {
                matcher: ModeMatch {
                    mode: MatchMode::Include,
                    list: StringOrList::One("Milky".to_string()),
                },
                data: segments,
            }],
        )
        .await
    }

    async fn get_file(&self, id: &str) -> Result<FileSegment> {
        let (scene, file_id, peer_id) = decode_file_id(id);
        let url = match scene {
            FileScene::Resource => {
                let res = self
                    .transport
                    .request("get_resource_temp_url", json!({ "resource_id": file_id }))
                    .await?;
                res.get("url")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string()
            }
            FileScene::Private => {
                let res = self
                    .transport
                    .request(
                        "get_private_file_download_url",
                        json!({ "user_id": peer_id.unwrap_or(0), "file_id": file_id }),
                    )
                    .await?;
                res.get("download_url")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string()
            }
            FileScene::Group => {
                let res = self
                    .transport
                    .request(
                        "get_group_file_download_url",
                        json!({ "group_id": peer_id.unwrap_or(0), "file_id": file_id }),
                    )
                    .await?;
                res.get("download_url")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string()
            }
        };
        Ok(FileSegment::from_url(String::new(), url))
    }

    async fn get_chat_history(
        &self,
        history_type: &str,
        id: &str,
        count: Option<usize>,
        newer: bool,
    ) -> Result<Vec<PhiliaEvent>> {
        let mut params = serde_json::Map::new();
        params.insert(
            "direction".to_string(),
            Value::String(if newer { "newer" } else { "older" }.to_string()),
        );
        if let Some(limit) = count {
            params.insert("limit".to_string(), json!(limit));
        }
        if history_type == "message" {
            let (scene, peer_id, message_seq) = decode_message_id(id)?;
            params.insert(
                "message_scene".to_string(),
                Value::String(scene.as_str().to_string()),
            );
            params.insert("peer_id".to_string(), json!(peer_id));
            params.insert("start_message_seq".to_string(), json!(message_seq));
        } else {
            let scene_str = if history_type == "user" {
                "friend"
            } else {
                history_type
            };
            params.insert(
                "message_scene".to_string(),
                Value::String(scene_str.to_string()),
            );
            params.insert("peer_id".to_string(), json!(parse_u64(id)?));
        }
        let res = self
            .transport
            .request("get_history_messages", Value::Object(params))
            .await?;
        let messages: Vec<IncomingMessage> =
            serde_json::from_value(res.get("messages").cloned().unwrap_or_else(|| json!([])))
                .map_err(|e| PhiliaError::msg(format!("invalid history messages: {e}")))?;
        let ev_conv = MilkyEventConverter::new(Arc::new(self.clone_caches()));
        let mut out = Vec::with_capacity(messages.len());
        for m in &messages {
            let raw = serde_json::to_value(m).unwrap_or(Value::Null);
            out.push(ev_conv.convert_incoming_message(m, raw).await?);
        }
        Ok(out)
    }

    async fn get_user_list(&self, refresh: bool) -> Result<Vec<String>> {
        if !refresh {
            let cache = self.user_cache.read().await;
            if !cache.is_empty() {
                return Ok(cache.keys().cloned().collect());
            }
        }
        let res = self
            .transport
            .request("get_friend_list", json!({ "no_cache": refresh }))
            .await?;
        let friends: Vec<MilkyUser> =
            serde_json::from_value(res.get("friends").cloned().unwrap_or_else(|| json!([])))
                .map_err(|e| PhiliaError::msg(format!("invalid friend list: {e}")))?;
        Ok(friends.into_iter().map(|f| f.user_id.to_string()).collect())
    }

    async fn get_user_array(&self, refresh: bool) -> Result<Vec<UserInfo>> {
        if !refresh {
            let cache = self.user_cache.read().await;
            if !cache.is_empty() {
                return Ok(cache.values().cloned().collect());
            }
        }
        let res = self
            .transport
            .request("get_friend_list", json!({ "no_cache": refresh }))
            .await?;
        let friends: Vec<MilkyUser> =
            serde_json::from_value(res.get("friends").cloned().unwrap_or_else(|| json!([])))
                .map_err(|e| PhiliaError::msg(format!("invalid friend list: {e}")))?;
        let mut out = Vec::with_capacity(friends.len());
        for f in &friends {
            out.push(self.convert_user_info(f).await);
        }
        Ok(out)
    }

    async fn get_group_list(&self, refresh: bool) -> Result<Vec<String>> {
        if !refresh {
            let cache = self.group_cache.read().await;
            if !cache.is_empty() {
                return Ok(cache.keys().cloned().collect());
            }
        }
        let res = self
            .transport
            .request("get_group_list", json!({ "no_cache": refresh }))
            .await?;
        let groups: Vec<MilkyGroup> =
            serde_json::from_value(res.get("groups").cloned().unwrap_or_else(|| json!([])))
                .map_err(|e| PhiliaError::msg(format!("invalid group list: {e}")))?;
        Ok(groups.into_iter().map(|g| g.group_id.to_string()).collect())
    }

    async fn get_group_array(&self, refresh: bool) -> Result<Vec<GroupInfo>> {
        if !refresh {
            let cache = self.group_cache.read().await;
            if !cache.is_empty() {
                return Ok(cache.values().cloned().collect());
            }
        }
        let res = self
            .transport
            .request("get_group_list", json!({ "no_cache": refresh }))
            .await?;
        let groups: Vec<MilkyGroup> =
            serde_json::from_value(res.get("groups").cloned().unwrap_or_else(|| json!([])))
                .map_err(|e| PhiliaError::msg(format!("invalid group list: {e}")))?;
        let mut out = Vec::with_capacity(groups.len());
        for g in &groups {
            out.push(self.convert_group_info(g).await);
        }
        Ok(out)
    }

    async fn get_group_member_list(&self, gid: &str, refresh: bool) -> Result<Vec<String>> {
        if !refresh
            && let Some(group_map) = self.group_member_cache.read().await.get(gid)
            && !group_map.is_empty()
        {
            return Ok(group_map.keys().cloned().collect());
        }
        let group_id = parse_u64(gid)?;
        let res = self
            .transport
            .request(
                "get_group_member_list",
                json!({ "group_id": group_id, "no_cache": refresh }),
            )
            .await?;
        let members: Vec<MilkyGroupMember> =
            serde_json::from_value(res.get("members").cloned().unwrap_or_else(|| json!([])))
                .map_err(|e| PhiliaError::msg(format!("invalid group member list: {e}")))?;
        Ok(members.into_iter().map(|m| m.user_id.to_string()).collect())
    }

    async fn get_group_member_array(
        &self,
        gid: &str,
        refresh: bool,
    ) -> Result<Vec<GroupMemberInfo>> {
        if !refresh
            && let Some(group_map) = self.group_member_cache.read().await.get(gid)
            && !group_map.is_empty()
        {
            return Ok(group_map.values().cloned().collect());
        }
        let group_id = parse_u64(gid)?;
        let res = self
            .transport
            .request(
                "get_group_member_list",
                json!({ "group_id": group_id, "no_cache": refresh }),
            )
            .await?;
        let members: Vec<MilkyGroupMember> =
            serde_json::from_value(res.get("members").cloned().unwrap_or_else(|| json!([])))
                .map_err(|e| PhiliaError::msg(format!("invalid group member list: {e}")))?;
        let mut out = Vec::with_capacity(members.len());
        for m in &members {
            out.push(self.convert_group_member_info(m).await);
        }
        Ok(out)
    }

    async fn get_request_array(
        &self,
        scene: Option<&str>,
        count: Option<usize>,
    ) -> Result<Vec<PhiliaEvent>> {
        let ev_conv = MilkyEventConverter::new(Arc::new(self.clone_caches()));
        let mut params = serde_json::Map::new();
        if let Some(limit) = count {
            params.insert("limit".to_string(), json!(limit));
        }
        let now = now_unix_secs();

        match scene {
            Some("user_add") => {
                let res = self
                    .transport
                    .request("get_friend_requests", Value::Object(params))
                    .await?;
                let reqs = res
                    .get("requests")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default();
                let mut out = Vec::with_capacity(reqs.len());
                for r in &reqs {
                    out.push(ev_conv.convert_friend_request(now, r).await?);
                }
                Ok(out)
            }
            Some("group_add") => {
                let notif_res = self
                    .transport
                    .request("get_group_notifications", Value::Object(params.clone()))
                    .await;
                if let Ok(res) = notif_res {
                    let notifs = res
                        .get("notifications")
                        .and_then(Value::as_array)
                        .cloned()
                        .unwrap_or_default();
                    let mut out = Vec::new();
                    for n in notifs {
                        if n.get("type").and_then(Value::as_str) == Some("join_request") {
                            let ev = crate::types::MilkyEvent {
                                time: now,
                                self_id: 0,
                                event_type: "group_notification".to_string(),
                                data: n,
                            };
                            out.push(ev_conv.convert(&ev).await?);
                        }
                    }
                    return Ok(out);
                }
                let res = self
                    .transport
                    .request("get_group_requests", Value::Object(params))
                    .await?;
                let reqs = res
                    .get("requests")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default();
                let mut out = Vec::with_capacity(reqs.len());
                for r in &reqs {
                    out.push(ev_conv.convert_group_request(now, r).await?);
                }
                Ok(out)
            }
            Some("group_invite") => {
                let notif_res = self
                    .transport
                    .request("get_group_notifications", Value::Object(params.clone()))
                    .await;
                if let Ok(res) = notif_res {
                    let notifs = res
                        .get("notifications")
                        .and_then(Value::as_array)
                        .cloned()
                        .unwrap_or_default();
                    let mut out = Vec::new();
                    for n in notifs {
                        if n.get("type").and_then(Value::as_str) == Some("invited_join_request") {
                            let ev = crate::types::MilkyEvent {
                                time: now,
                                self_id: 0,
                                event_type: "group_notification".to_string(),
                                data: n,
                            };
                            out.push(ev_conv.convert(&ev).await?);
                        }
                    }
                    return Ok(out);
                }
                let res = self
                    .transport
                    .request("get_group_invitations", Value::Object(params))
                    .await?;
                let invs = res
                    .get("invitations")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default();
                let mut out = Vec::with_capacity(invs.len());
                for i in &invs {
                    out.push(ev_conv.convert_group_invitation(now, i).await?);
                }
                Ok(out)
            }
            _ => {
                let mut out = Vec::new();
                out.extend(self.get_request_array(Some("user_add"), count).await?);
                out.extend(self.get_request_array(Some("group_add"), count).await?);
                out.extend(self.get_request_array(Some("group_invite"), count).await?);
                if let Some(limit) = count {
                    out.truncate(limit);
                }
                Ok(out)
            }
        }
    }

    async fn set_request(
        &self,
        id: &str,
        result: bool,
        reason: Option<&str>,
        _block: bool,
    ) -> Result<()> {
        let (scene, req_id) = decode_request_id(id)?;
        match scene {
            RequestScene::Friend => {
                if result {
                    self.transport
                        .request("accept_friend_request", json!({ "request_id": req_id }))
                        .await?;
                } else {
                    self.transport
                        .request(
                            "reject_friend_request",
                            json!({ "request_id": req_id, "reason": reason }),
                        )
                        .await?;
                }
            }
            RequestScene::Group => {
                if let Some((group, seq)) = parse_group_seq(&req_id) {
                    if result {
                        self.transport
                            .request(
                                "accept_group_request",
                                json!({
                                    "notification_seq": seq,
                                    "notification_type": "join_request",
                                    "group_id": group,
                                }),
                            )
                            .await?;
                    } else {
                        self.transport
                            .request(
                                "reject_group_request",
                                json!({
                                    "notification_seq": seq,
                                    "notification_type": "join_request",
                                    "group_id": group,
                                    "reason": reason,
                                }),
                            )
                            .await?;
                    }
                } else if result {
                    self.transport
                        .request("accept_group_request", json!({ "request_id": req_id }))
                        .await?;
                } else {
                    self.transport
                        .request(
                            "reject_group_request",
                            json!({ "request_id": req_id, "reason": reason }),
                        )
                        .await?;
                }
            }
            RequestScene::GroupInvitation => {
                if let Some((group, seq)) = parse_group_seq(&req_id) {
                    if result {
                        self.transport
                            .request(
                                "accept_group_invitation",
                                json!({ "group_id": group, "invitation_seq": seq }),
                            )
                            .await?;
                    } else {
                        self.transport
                            .request(
                                "reject_group_invitation",
                                json!({ "group_id": group, "invitation_seq": seq }),
                            )
                            .await?;
                    }
                } else if result {
                    self.transport
                        .request("accept_group_invitation", json!({ "request_id": req_id }))
                        .await?;
                } else {
                    self.transport
                        .request("reject_group_invitation", json!({ "request_id": req_id }))
                        .await?;
                }
            }
        }
        Ok(())
    }

    async fn upload_cache_file(&self, _file: &str) -> Result<String> {
        Err(PhiliaError::msg("unsupported: uploadCacheFile"))
    }

    async fn clear_cache(&self) -> Result<()> {
        *self.self_info.write().await = None;
        self.user_cache.write().await.clear();
        self.group_cache.write().await.clear();
        self.group_member_cache.write().await.clear();
        Ok(())
    }

    async fn call_raw(&self, method: &str, params: Value) -> Result<Value> {
        match method {
            "getGroupAnnounceList" => {
                let id = params.get("id").and_then(Value::as_str).unwrap_or("");
                let list = self.get_group_announcements(id).await?;
                serde_json::to_value(list).map_err(|e| {
                    PhiliaError::msg(format!("failed to serialize announcements: {e}"))
                })
            }
            "sendGroupAnnounce" => {
                let group_id = parse_u64(params.get("id").and_then(Value::as_str).unwrap_or(""))?;
                let content = params.get("content").and_then(Value::as_str).unwrap_or("");
                let image_uri = if let Some(img_val) = params.get("image")
                    && !img_val.is_null()
                {
                    let seg: FileSegment = serde_json::from_value(img_val.clone())
                        .map_err(|e| PhiliaError::msg(format!("invalid image segment: {e}")))?;
                    Some(self.get_file_uri(&seg).await?)
                } else {
                    None
                };
                let mut body = json!({ "group_id": group_id, "content": content });
                if let Some(uri) = image_uri {
                    body["image_uri"] = Value::String(uri);
                }
                self.transport
                    .request("send_group_announcement", body)
                    .await
            }
            "delGroupAnnounce" => {
                let group_id = parse_u64(params.get("gid").and_then(Value::as_str).unwrap_or(""))?;
                let announcement_id = params.get("id").and_then(Value::as_str).unwrap_or("");
                self.transport
                    .request(
                        "delete_group_announcement",
                        json!({ "group_id": group_id, "announcement_id": announcement_id }),
                    )
                    .await
            }
            "sendPoke" => {
                let scene = params
                    .get("scene")
                    .and_then(Value::as_str)
                    .unwrap_or("user");
                let id = parse_u64(params.get("id").and_then(Value::as_str).unwrap_or(""))?;
                let tid = params.get("tid").and_then(Value::as_str).unwrap_or("");
                if scene == "user" {
                    let self_info = self.get_self_info(false).await?;
                    self.transport
                        .request(
                            "send_friend_nudge",
                            json!({ "user_id": id, "is_self": tid == self_info.id }),
                        )
                        .await
                } else {
                    let user_id = parse_u64(tid)?;
                    self.transport
                        .request(
                            "send_group_nudge",
                            json!({ "group_id": id, "user_id": user_id }),
                        )
                        .await
                }
            }
            "setReaction" | "delReaction" => {
                let is_add = method == "setReaction";
                let msg_id = params.get("id").and_then(Value::as_str).unwrap_or("");
                let (_, peer_id, message_seq) = decode_message_id(msg_id)?;
                let reaction_type = params.get("type").and_then(Value::as_str).unwrap_or("face");
                let face_id = params
                    .get("reaction")
                    .or_else(|| params.get("face_id"))
                    .and_then(Value::as_str)
                    .unwrap_or("");
                self.transport
                    .request(
                        "send_group_message_reaction",
                        json!({
                            "group_id": peer_id,
                            "message_seq": message_seq,
                            "reaction": face_id,
                            "reaction_type": reaction_type,
                            "is_add": is_add,
                        }),
                    )
                    .await
            }
            "sendUserLike" => {
                let user_id = parse_u64(params.get("id").and_then(Value::as_str).unwrap_or(""))?;
                let count = params.get("count").and_then(Value::as_u64).unwrap_or(1);
                self.transport
                    .request(
                        "send_profile_like",
                        json!({ "user_id": user_id, "count": count }),
                    )
                    .await
            }
            "getForwardMsg" => {
                let id = params.get("id").and_then(Value::as_str).unwrap_or("");
                let nodes = self.get_forward_msg(id).await?;
                serde_json::to_value(nodes).map_err(|e| {
                    PhiliaError::msg(format!("failed to serialize forward nodes: {e}"))
                })
            }
            "getGroupFSDir" => {
                let group_id = parse_u64(params.get("id").and_then(Value::as_str).unwrap_or(""))?;
                let parent_folder_id = params.get("dir").and_then(Value::as_str).unwrap_or("/");
                self.transport
                    .request(
                        "get_group_files",
                        json!({ "group_id": group_id, "parent_folder_id": parent_folder_id }),
                    )
                    .await
            }
            "addGroupFSDir" => {
                let group_id = parse_u64(params.get("id").and_then(Value::as_str).unwrap_or(""))?;
                let folder_name = params.get("name").and_then(Value::as_str).unwrap_or("");
                self.transport
                    .request(
                        "create_group_folder",
                        json!({ "group_id": group_id, "folder_name": folder_name }),
                    )
                    .await
            }
            "delGroupFSFile" => {
                let group_id = parse_u64(params.get("id").and_then(Value::as_str).unwrap_or(""))?;
                let file_id = params.get("fid").and_then(Value::as_str).unwrap_or("");
                self.transport
                    .request(
                        "delete_group_file",
                        json!({ "group_id": group_id, "file_id": file_id }),
                    )
                    .await
            }
            "renameGroupFSFile" => {
                let group_id = parse_u64(params.get("id").and_then(Value::as_str).unwrap_or(""))?;
                let file_id = params.get("fid").and_then(Value::as_str).unwrap_or("");
                let parent_folder_id = params.get("dir").and_then(Value::as_str).unwrap_or("/");
                let new_file_name = params.get("name").and_then(Value::as_str).unwrap_or("");
                self.transport
                    .request(
                        "rename_group_file",
                        json!({
                            "group_id": group_id,
                            "file_id": file_id,
                            "parent_folder_id": parent_folder_id,
                            "new_file_name": new_file_name,
                        }),
                    )
                    .await
            }
            "moveGroupFSFile" => {
                let group_id = parse_u64(params.get("id").and_then(Value::as_str).unwrap_or(""))?;
                let file_id = params.get("fid").and_then(Value::as_str).unwrap_or("");
                let parent_folder_id = params.get("from").and_then(Value::as_str).unwrap_or("/");
                let target_folder_id = params.get("to").and_then(Value::as_str).unwrap_or("/");
                self.transport
                    .request(
                        "move_group_file",
                        json!({
                            "group_id": group_id,
                            "file_id": file_id,
                            "parent_folder_id": parent_folder_id,
                            "target_folder_id": target_folder_id,
                        }),
                    )
                    .await
            }
            "uploadGroupFSFile" => {
                let group_id = parse_u64(params.get("id").and_then(Value::as_str).unwrap_or(""))?;
                let parent_folder_id = params.get("dir").and_then(Value::as_str).unwrap_or("/");
                let file_val = params
                    .get("data")
                    .cloned()
                    .ok_or_else(|| PhiliaError::msg("missing data for uploadGroupFSFile"))?;
                let file: FileSegment = serde_json::from_value(file_val)
                    .map_err(|e| PhiliaError::msg(format!("invalid file segment: {e}")))?;
                let file_uri = self.get_file_uri(&file).await?;
                self.transport
                    .request(
                        "upload_group_file",
                        json!({
                            "group_id": group_id,
                            "parent_folder_id": parent_folder_id,
                            "file_uri": file_uri,
                            "file_name": file.name,
                        }),
                    )
                    .await
            }
            "getGroupFSFile" => {
                let group_id = parse_u64(params.get("id").and_then(Value::as_str).unwrap_or(""))?;
                let file_id = params.get("fid").and_then(Value::as_str).unwrap_or("");
                let res = self
                    .transport
                    .request(
                        "get_group_file_download_url",
                        json!({ "group_id": group_id, "file_id": file_id }),
                    )
                    .await?;
                let url = res
                    .get("download_url")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                serde_json::to_value(FileSegment::from_url(String::new(), url))
                    .map_err(|e| PhiliaError::msg(format!("failed to serialize file segment: {e}")))
            }
            other => Err(PhiliaError::msg(format!("unsupported: {other}"))),
        }
    }
}

fn parse_group_seq(req_id: &str) -> Option<(u64, u64)> {
    let parts: Vec<&str> = req_id.split(':').collect();
    if parts.len() == 2 && !parts[0].is_empty() && !parts[1].is_empty() {
        let group = parts[0].parse::<u64>().ok()?;
        let seq = parts[1].parse::<u64>().ok()?;
        return Some((group, seq));
    }
    None
}

fn parse_u64(s: &str) -> Result<u64> {
    s.parse::<u64>()
        .map_err(|e| PhiliaError::msg(format!("invalid numeric id '{s}': {e}")))
}

fn now_unix_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}
