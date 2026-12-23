//! OneBot v11 implementation-side `PhiliaApi` adapter backed by an [`OneBotTransport`].

use crate::impl_side::event::ob11_to_philia_event;
use crate::impl_side::message::philia_to_ob11;
use crate::impl_side::transport::OneBotTransport;
use crate::types::{now_unix_secs, value_as_i64, value_as_string};
use async_trait::async_trait;
use philia_protocol::{
    FileDataKind, FileSegment, ForwardNode, GroupInfo, GroupMemberInfo, MemberRole, PhiliaApi,
    PhiliaEvent, SelfInfo, SendMsgResponse, UserInfo, VersionDetail, VersionInfo,
};
use philia_util::{PhiliaError, Result};
use serde_json::{Map, Value, json};
use std::collections::HashMap;
use std::sync::{Arc, RwLock};

/// Implements [`PhiliaApi`] over an OneBot v11 WebSocket transport with caching
/// for self, users, groups, group members, and pending requests.
pub struct OneBotImplApi {
    transport: Arc<dyn OneBotTransport>,
    self_cache: RwLock<Option<SelfInfo>>,
    user_cache: RwLock<HashMap<String, UserInfo>>,
    group_cache: RwLock<HashMap<String, GroupInfo>>,
    group_member_cache: RwLock<HashMap<String, HashMap<String, GroupMemberInfo>>>,
    request_map: RwLock<HashMap<String, PhiliaEvent>>,
}

impl OneBotImplApi {
    pub fn new(transport: Arc<dyn OneBotTransport>) -> Self {
        Self {
            transport,
            self_cache: RwLock::new(None),
            user_cache: RwLock::new(HashMap::new()),
            group_cache: RwLock::new(HashMap::new()),
            group_member_cache: RwLock::new(HashMap::new()),
            request_map: RwLock::new(HashMap::new()),
        }
    }

    pub fn transport(&self) -> &Arc<dyn OneBotTransport> {
        &self.transport
    }

    /// Convert an incoming raw OneBot v11 event JSON into a [`PhiliaEvent`],
    /// populating request & contact caches automatically.
    pub async fn convert_event(&self, raw: &Value) -> Result<Option<PhiliaEvent>> {
        let maybe_event = ob11_to_philia_event(self, raw).await?;
        if let Some(ref ev) = maybe_event {
            if ev.event_type == "request"
                && let Ok(mut map) = self.request_map.write()
            {
                map.insert(ev.id.clone(), ev.clone());
            }
            if let Some(ref mem) = ev.member
                && let Some(ref grp) = ev.group
                && let Ok(mut map) = self.group_member_cache.write()
            {
                map.entry(grp.id.clone())
                    .or_default()
                    .insert(mem.id.clone(), mem.clone());
            }
        }
        Ok(maybe_event)
    }

    fn cache_user(&self, val: &Value) -> UserInfo {
        let id = val
            .get("user_id")
            .and_then(value_as_string)
            .unwrap_or_default();
        let name = val
            .get("nickname")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let remark = val
            .get("remark")
            .and_then(Value::as_str)
            .map(ToString::to_string);
        let avatar = val
            .get("avatar")
            .and_then(Value::as_str)
            .map(ToString::to_string)
            .or_else(|| {
                if id.is_empty() {
                    None
                } else {
                    Some(format!("https://q.qlogo.cn/g?b=qq&s=0&nk={id}"))
                }
            });
        let mut extra = Map::new();
        if let Some(obj) = val.as_object() {
            for (k, v) in obj {
                extra.insert(k.clone(), v.clone());
            }
        }
        let info = UserInfo {
            id: id.clone(),
            name,
            avatar,
            remark,
            block: None,
            extra,
        };
        if !id.is_empty()
            && let Ok(mut cache) = self.user_cache.write()
        {
            cache.insert(id, info.clone());
        }
        info
    }

    fn cache_group(&self, val: &Value) -> GroupInfo {
        let id = val
            .get("group_id")
            .and_then(value_as_string)
            .unwrap_or_default();
        let name = val
            .get("group_name")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let remark = val
            .get("group_memo")
            .and_then(Value::as_str)
            .map(ToString::to_string);
        let avatar = val
            .get("avatar")
            .and_then(Value::as_str)
            .map(ToString::to_string)
            .or_else(|| {
                if id.is_empty() {
                    None
                } else {
                    Some(format!("https://p.qlogo.cn/gh/{id}/{id}/0"))
                }
            });
        let mut extra = Map::new();
        if let Some(obj) = val.as_object() {
            for (k, v) in obj {
                extra.insert(k.clone(), v.clone());
            }
        }
        let info = GroupInfo {
            id: id.clone(),
            name,
            avatar,
            remark,
            whole_mute: None,
            extra,
        };
        if !id.is_empty()
            && let Ok(mut cache) = self.group_cache.write()
        {
            cache.insert(id, info.clone());
        }
        info
    }

    fn cache_member(&self, gid: &str, val: &Value) -> GroupMemberInfo {
        let id = val
            .get("user_id")
            .and_then(value_as_string)
            .unwrap_or_default();
        let name = val
            .get("nickname")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let card = val
            .get("card")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let role = match val.get("role").and_then(Value::as_str) {
            Some("owner") => Some(MemberRole::Owner),
            Some("admin") => Some(MemberRole::Admin),
            Some("member") => Some(MemberRole::Member),
            _ => None,
        };
        let title = val
            .get("title")
            .and_then(Value::as_str)
            .map(ToString::to_string);
        let mute_time = val.get("shut_up_timestamp").and_then(value_as_i64);
        let avatar = val
            .get("avatar")
            .and_then(Value::as_str)
            .map(ToString::to_string)
            .or_else(|| {
                if id.is_empty() {
                    None
                } else {
                    Some(format!("https://q.qlogo.cn/g?b=qq&s=0&nk={id}"))
                }
            });
        let mut extra = Map::new();
        if let Some(obj) = val.as_object() {
            for (k, v) in obj {
                extra.insert(k.clone(), v.clone());
            }
        }
        let info = GroupMemberInfo {
            id: id.clone(),
            name,
            card,
            avatar,
            remark: None,
            block: None,
            role,
            title,
            mute_time,
            extra,
        };
        if !gid.is_empty()
            && !id.is_empty()
            && let Ok(mut cache) = self.group_member_cache.write()
        {
            cache
                .entry(gid.to_string())
                .or_default()
                .insert(id, info.clone());
        }
        info
    }
}

#[async_trait]
impl PhiliaApi for OneBotImplApi {
    async fn get_version(&self) -> Result<VersionInfo> {
        let res = self
            .transport
            .call_action("get_version_info", json!({}))
            .await?;
        let app_name = res
            .get("app_name")
            .and_then(Value::as_str)
            .unwrap_or("OneBot")
            .to_string();
        let app_version = res
            .get("app_version")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let app_full_name = res
            .get("app_full_name")
            .and_then(Value::as_str)
            .map(ToString::to_string)
            .unwrap_or_else(|| format!("{app_name}-{app_version}"));
        let protocol_version = res
            .get("protocol_version")
            .and_then(Value::as_str)
            .unwrap_or("11")
            .to_string();
        Ok(VersionInfo {
            impl_info: VersionDetail {
                id: "QQ".into(),
                name: "OneBotv11".into(),
                version: protocol_version,
            },
            proto: VersionDetail {
                id: app_name,
                name: app_full_name,
                version: app_version,
            },
        })
    }

    async fn get_self_info(&self, refresh: bool) -> Result<SelfInfo> {
        if !refresh
            && let Ok(guard) = self.self_cache.read()
            && let Some(ref cached) = *guard
        {
            return Ok(cached.clone());
        }
        let res = self
            .transport
            .call_action("get_login_info", json!({}))
            .await?;
        let id = res
            .get("user_id")
            .and_then(value_as_string)
            .unwrap_or_default();
        let name = res
            .get("nickname")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let avatar = res
            .get("avatar")
            .and_then(Value::as_str)
            .map(ToString::to_string)
            .or_else(|| {
                if id.is_empty() {
                    None
                } else {
                    Some(format!("https://q.qlogo.cn/g?b=qq&s=0&nk={id}"))
                }
            });
        let mut extra = Map::new();
        if let Some(obj) = res.as_object() {
            for (k, v) in obj {
                extra.insert(k.clone(), v.clone());
            }
        }
        let info = SelfInfo {
            id,
            name,
            avatar,
            extra,
        };
        if let Ok(mut guard) = self.self_cache.write() {
            *guard = Some(info.clone());
        }
        Ok(info)
    }

    async fn set_self_info(&self, data: Value) -> Result<()> {
        if let Some(name) = data.get("name").and_then(Value::as_str) {
            let mut params = json!({ "nickname": name });
            if let Some(note) = data.get("personal_note").and_then(Value::as_str) {
                params["personal_note"] = json!(note);
            }
            self.transport.call_action("set_qq_profile", params).await?;
        }
        if let Some(avatar) = data.get("avatar") {
            let file = value_as_string(avatar).unwrap_or_else(|| avatar.to_string());
            self.transport
                .call_action("set_qq_avatar", json!({ "file": file }))
                .await?;
        }
        Ok(())
    }

    async fn get_user_info(&self, id: &str, refresh: bool) -> Result<UserInfo> {
        if !refresh
            && let Ok(guard) = self.user_cache.read()
            && let Some(cached) = guard.get(id)
        {
            return Ok(cached.clone());
        }
        let uid = id.parse::<i64>().unwrap_or(0);
        let res = self
            .transport
            .call_action(
                "get_stranger_info",
                json!({ "user_id": uid, "no_cache": refresh }),
            )
            .await?;
        Ok(self.cache_user(&res))
    }

    async fn get_group_info(&self, id: &str, refresh: bool) -> Result<GroupInfo> {
        if !refresh
            && let Ok(guard) = self.group_cache.read()
            && let Some(cached) = guard.get(id)
        {
            return Ok(cached.clone());
        }
        let gid = id.parse::<i64>().unwrap_or(0);
        let res = self
            .transport
            .call_action(
                "get_group_info",
                json!({ "group_id": gid, "no_cache": refresh }),
            )
            .await?;
        Ok(self.cache_group(&res))
    }

    async fn get_group_member_info(
        &self,
        gid: &str,
        uid: &str,
        refresh: bool,
    ) -> Result<GroupMemberInfo> {
        if !refresh
            && let Ok(guard) = self.group_member_cache.read()
            && let Some(cached) = guard.get(gid).and_then(|m| m.get(uid))
        {
            return Ok(cached.clone());
        }
        let g = gid.parse::<i64>().unwrap_or(0);
        let u = uid.parse::<i64>().unwrap_or(0);
        let res = self
            .transport
            .call_action(
                "get_group_member_info",
                json!({ "group_id": g, "user_id": u, "no_cache": refresh }),
            )
            .await?;
        Ok(self.cache_member(gid, &res))
    }

    async fn set_info(&self, scene: &str, id: &str, data: Value) -> Result<()> {
        let num_id = id.parse::<i64>().unwrap_or(0);
        match scene {
            "user" => {
                if let Some(remark) = data.get("remark").and_then(Value::as_str) {
                    self.transport
                        .call_action(
                            "set_friend_remark",
                            json!({ "user_id": num_id, "remark": remark }),
                        )
                        .await?;
                }
            }
            "group" => {
                if let Some(name) = data.get("name").and_then(Value::as_str) {
                    self.transport
                        .call_action(
                            "set_group_name",
                            json!({ "group_id": num_id, "group_name": name }),
                        )
                        .await?;
                }
                if let Some(avatar) = data.get("avatar") {
                    let file = value_as_string(avatar).unwrap_or_else(|| avatar.to_string());
                    self.transport
                        .call_action(
                            "set_group_portrait",
                            json!({ "group_id": num_id, "file": file }),
                        )
                        .await?;
                }
                if let Some(remark) = data.get("remark").and_then(Value::as_str) {
                    self.transport
                        .call_action(
                            "set_group_remark",
                            json!({ "group_id": num_id, "remark": remark }),
                        )
                        .await?;
                }
                if let Some(whole_mute) = data.get("whole_mute").and_then(Value::as_bool) {
                    self.transport
                        .call_action(
                            "set_group_whole_ban",
                            json!({ "group_id": num_id, "enable": whole_mute }),
                        )
                        .await?;
                }
            }
            _ => {}
        }
        Ok(())
    }

    async fn set_group_member_info(&self, gid: &str, uid: &str, data: Value) -> Result<()> {
        let g = gid.parse::<i64>().unwrap_or(0);
        let u = uid.parse::<i64>().unwrap_or(0);
        if let Some(card) = data.get("card").and_then(Value::as_str) {
            self.transport
                .call_action(
                    "set_group_card",
                    json!({ "group_id": g, "user_id": u, "card": card }),
                )
                .await?;
        }
        if let Some(role) = data.get("role").and_then(Value::as_str) {
            self.transport
                .call_action(
                    "set_group_admin",
                    json!({ "group_id": g, "user_id": u, "enable": role == "admin" }),
                )
                .await?;
        }
        if let Some(title) = data.get("title").and_then(Value::as_str) {
            self.transport
                .call_action(
                    "set_group_special_title",
                    json!({ "group_id": g, "user_id": u, "special_title": title }),
                )
                .await?;
        }
        if let Some(mute_time) = data.get("mute_time").and_then(value_as_i64) {
            self.transport
                .call_action(
                    "set_group_ban",
                    json!({ "group_id": g, "user_id": u, "duration": mute_time }),
                )
                .await?;
        }
        Ok(())
    }

    async fn del_user(&self, id: &str, _block: bool) -> Result<()> {
        let uid = id.parse::<i64>().unwrap_or(0);
        self.transport
            .call_action("delete_friend", json!({ "user_id": uid }))
            .await?;
        Ok(())
    }

    async fn del_group(&self, id: &str, _block: bool, dismiss: bool) -> Result<()> {
        let gid = id.parse::<i64>().unwrap_or(0);
        self.transport
            .call_action(
                "set_group_leave",
                json!({ "group_id": gid, "is_dismiss": dismiss }),
            )
            .await?;
        Ok(())
    }

    async fn del_group_member(&self, gid: &str, uid: &str, block: bool) -> Result<()> {
        let g = gid.parse::<i64>().unwrap_or(0);
        let u = uid.parse::<i64>().unwrap_or(0);
        self.transport
            .call_action(
                "set_group_kick",
                json!({ "group_id": g, "user_id": u, "reject_add_request": block }),
            )
            .await?;
        Ok(())
    }

    async fn send_msg(
        &self,
        scene: &str,
        id: &str,
        data: Vec<philia_protocol::MessageSegment>,
    ) -> Result<SendMsgResponse> {
        let (ob_segs, summary) = philia_to_ob11(self, scene, id, &data).await?;
        if ob_segs.is_empty() {
            if summary.is_empty() {
                return Err(PhiliaError::msg("空消息"));
            }
            return Ok(SendMsgResponse {
                id: String::new(),
                time: now_unix_secs(),
                file_id: None,
                raw: None,
            });
        }
        let target_id = id.parse::<i64>().unwrap_or(0);
        let params = if scene == "user" {
            json!({ "user_id": target_id, "message": ob_segs })
        } else {
            json!({ "group_id": target_id, "message": ob_segs })
        };
        let res = self.transport.call_action("send_msg", params).await?;
        let mid = res
            .get("message_id")
            .and_then(value_as_string)
            .unwrap_or_default();
        Ok(SendMsgResponse {
            id: mid,
            time: now_unix_secs(),
            file_id: None,
            raw: Some(res),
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
            let (ob_segs, _) = philia_to_ob11(self, scene, id, &node.message).await?;
            if ob_segs.is_empty() {
                continue;
            }
            let uid = node
                .user
                .as_ref()
                .and_then(|u| u.id.parse::<i64>().ok())
                .unwrap_or(80_000_000)
                .to_string();
            let nickname = node
                .user
                .as_ref()
                .map(|u| u.name.as_str())
                .filter(|s| !s.is_empty())
                .unwrap_or("匿名消息")
                .to_string();
            let mut node_data = json!({
                "user_id": uid,
                "nickname": nickname,
                "uin": uid,
                "name": nickname,
                "content": ob_segs,
            });
            if let Some(t) = node.time {
                node_data["time"] = json!(t);
            }
            messages.push(json!({
                "type": "node",
                "data": node_data,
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
        let target_id = id.parse::<i64>().unwrap_or(0);
        let res = if scene == "user" {
            self.transport
                .call_action(
                    "send_private_forward_msg",
                    json!({ "user_id": target_id, "messages": messages }),
                )
                .await?
        } else {
            self.transport
                .call_action(
                    "send_group_forward_msg",
                    json!({ "group_id": target_id, "messages": messages }),
                )
                .await?
        };
        let mid = res
            .get("message_id")
            .and_then(value_as_string)
            .unwrap_or_default();
        Ok(vec![SendMsgResponse {
            id: mid,
            time: now_unix_secs(),
            file_id: None,
            raw: Some(res),
        }])
    }

    async fn get_msg(&self, id: &str) -> Result<PhiliaEvent> {
        let mid = id.parse::<i64>().unwrap_or(0);
        let res = self
            .transport
            .call_action("get_msg", json!({ "message_id": mid }))
            .await?;
        let mut msg_val = res;
        if msg_val.get("post_type").is_none()
            && let Some(obj) = msg_val.as_object_mut()
        {
            obj.insert("post_type".into(), Value::String("message".into()));
        }
        ob11_to_philia_event(self, &msg_val)
            .await?
            .ok_or_else(|| PhiliaError::msg(format!("未找到消息: {id}")))
    }

    async fn del_msg(&self, id: &str) -> Result<()> {
        let mid = id.parse::<i64>().unwrap_or(0);
        self.transport
            .call_action("delete_msg", json!({ "message_id": mid }))
            .await?;
        Ok(())
    }

    async fn send_msg_forward(&self, scene: &str, id: &str, mid: &str) -> Result<SendMsgResponse> {
        let message_id = mid.parse::<i64>().unwrap_or(0);
        let msg = self
            .transport
            .call_action("get_msg", json!({ "message_id": message_id }))
            .await?;
        let content = msg.get("message").cloned().unwrap_or_else(|| json!([]));
        let target_id = id.parse::<i64>().unwrap_or(0);
        let params = if scene == "user" {
            json!({ "user_id": target_id, "message": content })
        } else {
            json!({ "group_id": target_id, "message": content })
        };
        let res = self.transport.call_action("send_msg", params).await?;
        let new_id = res
            .get("message_id")
            .and_then(value_as_string)
            .unwrap_or_default();
        Ok(SendMsgResponse {
            id: new_id,
            time: now_unix_secs(),
            file_id: None,
            raw: Some(res),
        })
    }

    async fn get_file(&self, id: &str) -> Result<FileSegment> {
        let res = self
            .transport
            .call_action("get_file", json!({ "file": id, "file_id": id }))
            .await?;
        let name = res
            .get("file_name")
            .and_then(Value::as_str)
            .unwrap_or(id)
            .to_string();
        let size = res.get("file_size").and_then(|v| {
            v.as_u64()
                .or_else(|| v.as_str().and_then(|s| s.parse::<u64>().ok()))
        });
        if let Some(b64) = res.get("base64").and_then(Value::as_str)
            && !b64.is_empty()
        {
            return Ok(FileSegment {
                name,
                summary: None,
                size,
                data: FileDataKind::Binary,
                id: Some(id.to_string()),
                binary: Some(b64.to_string()),
                url: None,
                path: None,
            });
        }
        if let Some(url) = res.get("url").and_then(Value::as_str)
            && !url.is_empty()
        {
            return Ok(FileSegment {
                name,
                summary: None,
                size,
                data: FileDataKind::Url,
                id: Some(id.to_string()),
                binary: None,
                url: Some(url.to_string()),
                path: None,
            });
        }
        Err(PhiliaError::msg(format!(
            "OneBot get_file 未返回可用 URL/base64 文件: {id}"
        )))
    }

    async fn get_chat_history(
        &self,
        history_type: &str,
        id: &str,
        count: Option<usize>,
        newer: bool,
    ) -> Result<Vec<PhiliaEvent>> {
        if newer {
            return Err(PhiliaError::msg("暂不支持获取新消息"));
        }
        let num_id = id.parse::<i64>().unwrap_or(0);
        let res = if history_type == "message" {
            let msg = self
                .transport
                .call_action("get_msg", json!({ "message_id": num_id }))
                .await?;
            let seq = msg
                .get("message_seq")
                .or_else(|| msg.get("message_id"))
                .and_then(value_as_i64)
                .unwrap_or(num_id);
            let mtype = msg.get("message_type").and_then(Value::as_str);
            if mtype == Some("private") {
                let uid = msg.get("user_id").and_then(value_as_i64).unwrap_or(0);
                let mut params = json!({ "user_id": uid, "message_seq": seq });
                if let Some(c) = count {
                    params["count"] = json!(c);
                }
                self.transport
                    .call_action("get_friend_msg_history", params)
                    .await?
            } else {
                let gid = msg.get("group_id").and_then(value_as_i64).unwrap_or(0);
                let mut params = json!({ "group_id": gid, "message_seq": seq });
                if let Some(c) = count {
                    params["count"] = json!(c);
                }
                self.transport
                    .call_action("get_group_msg_history", params)
                    .await?
            }
        } else if history_type == "user" {
            let mut params = json!({ "user_id": num_id });
            if let Some(c) = count {
                params["count"] = json!(c);
            }
            self.transport
                .call_action("get_friend_msg_history", params)
                .await?
        } else {
            let mut params = json!({ "group_id": num_id });
            if let Some(c) = count {
                params["count"] = json!(c);
            }
            self.transport
                .call_action("get_group_msg_history", params)
                .await?
        };

        let arr = res
            .get("messages")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let mut out = Vec::with_capacity(arr.len());
        for mut item in arr {
            if item.get("post_type").is_none()
                && let Some(obj) = item.as_object_mut()
            {
                obj.insert("post_type".into(), Value::String("message".into()));
            }
            if let Some(ev) = ob11_to_philia_event(self, &item).await? {
                out.push(ev);
            }
        }
        Ok(out)
    }

    async fn get_user_list(&self, refresh: bool) -> Result<Vec<String>> {
        if !refresh
            && let Ok(guard) = self.user_cache.read()
            && !guard.is_empty()
        {
            return Ok(guard.keys().cloned().collect());
        }
        let res = self
            .transport
            .call_action("get_friend_list", json!({}))
            .await?;
        let arr = res.as_array().cloned().unwrap_or_default();
        Ok(arr
            .iter()
            .filter_map(|v| v.get("user_id").and_then(value_as_string))
            .collect())
    }

    async fn get_user_array(&self, refresh: bool) -> Result<Vec<UserInfo>> {
        if !refresh
            && let Ok(guard) = self.user_cache.read()
            && !guard.is_empty()
        {
            return Ok(guard.values().cloned().collect());
        }
        let res = self
            .transport
            .call_action("get_friend_list", json!({}))
            .await?;
        let arr = res.as_array().cloned().unwrap_or_default();
        Ok(arr.iter().map(|v| self.cache_user(v)).collect())
    }

    async fn get_group_list(&self, refresh: bool) -> Result<Vec<String>> {
        if !refresh
            && let Ok(guard) = self.group_cache.read()
            && !guard.is_empty()
        {
            return Ok(guard.keys().cloned().collect());
        }
        let res = self
            .transport
            .call_action("get_group_list", json!({}))
            .await?;
        let arr = res.as_array().cloned().unwrap_or_default();
        Ok(arr
            .iter()
            .filter_map(|v| v.get("group_id").and_then(value_as_string))
            .collect())
    }

    async fn get_group_array(&self, refresh: bool) -> Result<Vec<GroupInfo>> {
        if !refresh
            && let Ok(guard) = self.group_cache.read()
            && !guard.is_empty()
        {
            return Ok(guard.values().cloned().collect());
        }
        let res = self
            .transport
            .call_action("get_group_list", json!({}))
            .await?;
        let arr = res.as_array().cloned().unwrap_or_default();
        Ok(arr.iter().map(|v| self.cache_group(v)).collect())
    }

    async fn get_group_member_list(&self, gid: &str, refresh: bool) -> Result<Vec<String>> {
        if !refresh
            && let Ok(guard) = self.group_member_cache.read()
            && let Some(group_map) = guard.get(gid)
            && !group_map.is_empty()
        {
            return Ok(group_map.keys().cloned().collect());
        }
        let g = gid.parse::<i64>().unwrap_or(0);
        let res = self
            .transport
            .call_action("get_group_member_list", json!({ "group_id": g }))
            .await?;
        let arr = res.as_array().cloned().unwrap_or_default();
        Ok(arr
            .iter()
            .filter_map(|v| v.get("user_id").and_then(value_as_string))
            .collect())
    }

    async fn get_group_member_array(
        &self,
        gid: &str,
        refresh: bool,
    ) -> Result<Vec<GroupMemberInfo>> {
        if !refresh
            && let Ok(guard) = self.group_member_cache.read()
            && let Some(group_map) = guard.get(gid)
            && !group_map.is_empty()
        {
            return Ok(group_map.values().cloned().collect());
        }
        let g = gid.parse::<i64>().unwrap_or(0);
        let res = self
            .transport
            .call_action("get_group_member_list", json!({ "group_id": g }))
            .await?;
        let arr = res.as_array().cloned().unwrap_or_default();
        Ok(arr.iter().map(|v| self.cache_member(gid, v)).collect())
    }

    async fn get_request_array(
        &self,
        scene: Option<&str>,
        count: Option<usize>,
    ) -> Result<Vec<PhiliaEvent>> {
        let guard = self
            .request_map
            .read()
            .map_err(|_| PhiliaError::msg("request map lock poisoned"))?;
        let mut items: Vec<PhiliaEvent> = guard
            .values()
            .filter(|ev| match scene {
                Some(s) => ev.scene == s,
                None => true,
            })
            .cloned()
            .collect();
        if let Some(c) = count {
            items.truncate(c);
        }
        Ok(items)
    }

    async fn set_request(
        &self,
        id: &str,
        result: bool,
        reason: Option<&str>,
        _block: bool,
    ) -> Result<()> {
        let scene = {
            let guard = self
                .request_map
                .read()
                .map_err(|_| PhiliaError::msg("request map lock poisoned"))?;
            guard
                .get(id)
                .map(|e| e.scene.clone())
                .ok_or_else(|| PhiliaError::msg("未找到请求"))?
        };
        if scene == "user_add" {
            let mut params = json!({ "flag": id, "approve": result });
            if let Some(r) = reason {
                params["remark"] = json!(r);
            }
            self.transport
                .call_action("set_friend_add_request", params)
                .await?;
        } else {
            let sub_type = if scene == "group_invite" {
                "invite"
            } else {
                "add"
            };
            let mut params = json!({
                "flag": id,
                "sub_type": sub_type,
                "approve": result,
            });
            if let Some(r) = reason {
                params["reason"] = json!(r);
            }
            self.transport
                .call_action("set_group_add_request", params)
                .await?;
        }
        if let Ok(mut guard) = self.request_map.write()
            && let Some(ev) = guard.get_mut(id)
        {
            ev.state = Some(if result { "accepted" } else { "rejected" }.into());
        }
        Ok(())
    }

    async fn upload_cache_file(&self, file: &str) -> Result<String> {
        let params = if let Some(b64) = file.strip_prefix("base64://") {
            json!({ "base64": b64 })
        } else {
            json!({ "file": file })
        };
        let res = self.transport.call_action("download_file", params).await?;
        res.get("file")
            .and_then(Value::as_str)
            .map(ToString::to_string)
            .ok_or_else(|| PhiliaError::msg("download_file 未返回 file 路径"))
    }

    async fn clear_cache(&self) -> Result<()> {
        self.transport.call_action("clean_cache", json!({})).await?;
        Ok(())
    }

    async fn call_raw(&self, method: &str, params: Value) -> Result<Value> {
        self.transport.call_action(method, params).await
    }
}
