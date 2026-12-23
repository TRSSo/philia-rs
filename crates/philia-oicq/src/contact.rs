//! Contact abstractions: `Friend`, `Group`, `Member`, and `Gfs` (group file system).

use crate::client::OicqClient;
use crate::common::timestamp;
use crate::converter::oicq_to_philia;
use crate::elements::{FileSource, Forwardable, OicqElement, prepare_file_segment, segment};
use crate::message::{GroupMessage, MessageRet, PrivateMessage, extract_seq};
use philia_protocol::{
    ForwardNode, GroupInfo as PhiliaGroupInfo, GroupMemberInfo, MemberRole, MessageSegment,
    PhiliaApi, UserInfo,
};
use philia_util::{PhiliaError, Result};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::Arc;

/// Online status codes compatible with ICQQ.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[repr(i32)]
pub enum OnlineStatus {
    #[default]
    Offline = 0,
    Online = 11,
    Absent = 31,
    Invisible = 41,
    Busy = 50,
    Qme = 60,
    DontDisturb = 70,
}

/// Cached friend metadata.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct FriendInfo {
    pub user_id: String,
    pub nickname: String,
    pub avatar: String,
    pub sex: String,
    pub remark: String,
    pub class_id: Option<i32>,
}

impl From<UserInfo> for FriendInfo {
    fn from(u: UserInfo) -> Self {
        let sex = u
            .extra
            .get("sex")
            .and_then(|v| v.as_str())
            .unwrap_or("unknown")
            .to_string();
        let class_id = u
            .extra
            .get("class_id")
            .and_then(|v| v.as_i64())
            .map(|n| n as i32);
        Self {
            user_id: u.id,
            nickname: u.name,
            avatar: u.avatar.unwrap_or_default(),
            sex,
            remark: u.remark.unwrap_or_default(),
            class_id,
        }
    }
}

/// Cached group metadata.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct GroupInfo {
    pub group_id: String,
    pub group_name: String,
    pub avatar: String,
    pub remark: String,
    pub owner_id: String,
    pub admin_flag: bool,
    pub member_count: u32,
    pub max_member_count: u32,
    pub shutup_time_whole: i64,
    pub shutup_time_me: Option<i64>,
    pub update_time: i64,
}

impl From<PhiliaGroupInfo> for GroupInfo {
    fn from(g: PhiliaGroupInfo) -> Self {
        let owner_id = g
            .extra
            .get("owner_id")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let admin_flag = g
            .extra
            .get("admin_flag")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        let member_count = g
            .extra
            .get("member_count")
            .and_then(|v| v.as_u64())
            .unwrap_or(0) as u32;
        let max_member_count = g
            .extra
            .get("max_member_count")
            .and_then(|v| v.as_u64())
            .unwrap_or(0) as u32;
        let shutup_time_whole = g
            .extra
            .get("shutup_time_whole")
            .and_then(|v| v.as_i64())
            .unwrap_or(0);
        let shutup_time_me = g.extra.get("shutup_time_me").and_then(|v| v.as_i64());
        let update_time = g
            .extra
            .get("update_time")
            .and_then(|v| v.as_i64())
            .unwrap_or_else(timestamp);
        Self {
            group_id: g.id,
            group_name: g.name,
            avatar: g.avatar.unwrap_or_default(),
            remark: g.remark.unwrap_or_default(),
            owner_id,
            admin_flag,
            member_count,
            max_member_count,
            shutup_time_whole,
            shutup_time_me,
            update_time,
        }
    }
}

/// Cached group member metadata.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct MemberInfo {
    pub group_id: String,
    pub user_id: String,
    pub nickname: String,
    pub card: String,
    pub avatar: String,
    pub role: String,
    pub title: String,
    pub shutup_time: Option<i64>,
    pub update_time: i64,
}

impl MemberInfo {
    pub fn from_philia(group_id: impl Into<String>, m: GroupMemberInfo) -> Self {
        let role = match m.role {
            Some(MemberRole::Owner) => "owner",
            Some(MemberRole::Admin) => "admin",
            _ => "member",
        }
        .to_string();
        let shutup_time = m
            .mute_time
            .or_else(|| m.extra.get("shutup_time").and_then(|v| v.as_i64()));
        let update_time = m
            .extra
            .get("update_time")
            .and_then(|v| v.as_i64())
            .unwrap_or_else(timestamp);
        Self {
            group_id: group_id.into(),
            user_id: m.id,
            nickname: m.name,
            card: m.card,
            avatar: m.avatar.unwrap_or_default(),
            role,
            title: m.title.unwrap_or_default(),
            shutup_time,
            update_time,
        }
    }
}

/// Safe remaining mute seconds (`>= 0`, handles `None`, negative, or past timestamps).
pub fn safe_mute_left(shutup_time: Option<i64>) -> i64 {
    match shutup_time {
        Some(ts) => (ts - timestamp()).max(0),
        None => 0,
    }
}

/// Friend / user handle.
#[derive(Clone)]
pub struct Friend {
    pub(crate) client: OicqClient,
    pub uid: String,
    pub info: Option<FriendInfo>,
}

impl Friend {
    pub fn user_id(&self) -> &str {
        &self.uid
    }

    pub fn nickname(&self) -> Option<&str> {
        self.info.as_ref().map(|i| i.nickname.as_str())
    }

    pub fn remark(&self) -> Option<&str> {
        self.info.as_ref().map(|i| i.remark.as_str())
    }

    pub fn class_id(&self) -> Option<i32> {
        self.info.as_ref().and_then(|i| i.class_id)
    }

    /// Look up the friend's group class name. Properly handles `class_id == 0`.
    pub fn class_name(&self) -> Option<String> {
        let cid = self.class_id()?;
        self.client.class_name(cid)
    }

    pub fn get_avatar_url(&self, size: u32) -> String {
        if let Some(info) = &self.info
            && !info.avatar.is_empty()
        {
            return info.avatar.clone();
        }
        format!("https://q.qlogo.cn/g?b=qq&s={size}&nk={}", self.uid)
    }

    pub async fn send_msg(&self, content: &[OicqElement]) -> Result<MessageRet> {
        let segments = oicq_to_philia(content);
        if segments.is_empty() {
            return Err(PhiliaError::msg("empty message"));
        }
        let res = self
            .client
            .api
            .send_msg("user", &self.uid, segments)
            .await?;
        Ok(res.into())
    }

    pub async fn recall_msg(&self, message_id: &str) -> Result<bool> {
        self.client.api.del_msg(message_id).await?;
        Ok(true)
    }

    pub async fn get_chat_history(&self, time: i64, count: usize) -> Result<Vec<PrivateMessage>> {
        let head = self
            .client
            .api
            .get_chat_history("user", &self.uid, Some(1), false)
            .await
            .unwrap_or_default();
        let Some(first) = head.first() else {
            return Ok(Vec::new());
        };
        let mut mid = Some(first.id.clone());
        let mut ret = Vec::new();
        let self_uin = self.client.uin();
        let api: &dyn PhiliaApi = self.client.api.as_ref();

        for _ in 0..100 {
            let Some(cur_mid) = mid.take() else {
                break;
            };
            let mut batch = self
                .client
                .api
                .get_chat_history("message", &cur_mid, Some(11), false)
                .await
                .unwrap_or_default();
            if batch.len() > 1 {
                mid = batch.pop().map(|e| e.id);
            }
            for ev in batch {
                if ev.time <= time {
                    ret.push(PrivateMessage::deserialize(&ev, &self_uin, Some(api)).await);
                    if ret.len() >= count {
                        return Ok(ret);
                    }
                }
            }
        }
        Ok(ret)
    }

    pub async fn set_remark(&self, remark: &str) -> Result<()> {
        self.client
            .api
            .set_info("user", &self.uid, json!({ "remark": remark }))
            .await
    }

    pub async fn set_friend_req(
        &self,
        seq: i64,
        result: bool,
        remark: Option<&str>,
        block: bool,
    ) -> Result<()> {
        let requests = self.client.api.get_request_array(None, None).await?;
        let req = requests
            .into_iter()
            .find(|r| r.user.id == self.uid && extract_seq(r) == seq)
            .ok_or_else(|| PhiliaError::msg("request not found"))?;
        self.client
            .api
            .set_request(&req.id, result, None, block)
            .await?;
        if let Some(r) = remark.filter(|s| !s.is_empty()) {
            self.set_remark(r).await?;
        }
        Ok(())
    }

    pub async fn delete(&self, block: bool) -> Result<()> {
        self.client.api.del_user(&self.uid, block).await
    }

    pub async fn poke(&self, target_self: bool) -> Result<Value> {
        let tid = if target_self {
            self.client.uin()
        } else {
            self.uid.clone()
        };
        self.client
            .api
            .call_raw(
                "sendPoke",
                json!({
                    "scene": "user",
                    "id": self.uid,
                    "tid": tid,
                }),
            )
            .await
    }

    pub async fn thumb_up(&self, times: u32) -> Result<Value> {
        self.client
            .api
            .call_raw(
                "sendUserLike",
                json!({
                    "id": self.uid,
                    "times": times,
                }),
            )
            .await
    }

    pub async fn send_file(&self, file: FileSource, name: Option<String>) -> Result<String> {
        let ret = self.send_msg(&[segment::file(file, name, None)]).await?;
        Ok(ret
            .file_id
            .and_then(|mut ids| ids.drain(..).next())
            .unwrap_or(ret.message_id))
    }
}

/// Group handle.
#[derive(Clone)]
pub struct Group {
    pub(crate) client: OicqClient,
    pub gid: String,
    pub info: Option<GroupInfo>,
}

impl Group {
    pub fn group_id(&self) -> &str {
        &self.gid
    }

    pub fn name(&self) -> Option<&str> {
        self.info.as_ref().map(|i| i.group_name.as_str())
    }

    pub fn is_owner(&self) -> bool {
        self.info
            .as_ref()
            .is_some_and(|i| !i.owner_id.is_empty() && i.owner_id == self.client.uin())
    }

    pub fn is_admin(&self) -> bool {
        self.is_owner() || self.info.as_ref().is_some_and(|i| i.admin_flag)
    }

    pub fn all_muted(&self) -> bool {
        self.info
            .as_ref()
            .is_some_and(|i| i.shutup_time_whole > timestamp())
    }

    /// Remaining mute seconds for self, safely clamped to `>= 0`.
    pub fn mute_left(&self) -> i64 {
        safe_mute_left(self.info.as_ref().and_then(|i| i.shutup_time_me))
    }

    pub fn get_avatar_url(&self, size: u32, history: u32) -> String {
        if let Some(info) = &self.info
            && !info.avatar.is_empty()
        {
            return info.avatar.clone();
        }
        let suffix = if history > 0 {
            format!("_{history}")
        } else {
            String::new()
        };
        format!(
            "https://p.qlogo.cn/gh/{}/{}{suffix}/{size}",
            self.gid, self.gid
        )
    }

    pub fn fs(&self) -> Gfs {
        Gfs {
            client: self.client.clone(),
            gid: self.gid.clone(),
        }
    }

    pub fn pick_member(&self, uid: &str, strict: bool) -> Result<Member> {
        self.client.pick_member(&self.gid, uid, strict)
    }

    pub async fn renew(&mut self) -> Result<GroupInfo> {
        let raw = self.client.api.get_group_info(&self.gid, true).await?;
        let mut info = GroupInfo::from(raw);
        if let Some(prev) = &self.info
            && info.group_name.is_empty()
        {
            info.group_name = prev.group_name.clone();
        }
        self.client.insert_group_info(info.clone());
        self.info = Some(info.clone());
        Ok(info)
    }

    pub async fn get_member_map(&self, no_cache: bool) -> Result<HashMap<String, MemberInfo>> {
        if !no_cache && let Some(cached) = self.client.cached_group_members(&self.gid) {
            return Ok(cached);
        }
        let raw_list = self
            .client
            .api
            .get_group_member_array(&self.gid, no_cache)
            .await?;
        let mut map = HashMap::with_capacity(raw_list.len());
        for m in raw_list {
            let info = MemberInfo::from_philia(&self.gid, m);
            map.insert(info.user_id.clone(), info);
        }
        self.client.set_group_members(&self.gid, map.clone());
        Ok(map)
    }

    pub async fn send_msg(&self, content: &[OicqElement]) -> Result<MessageRet> {
        let segments = oicq_to_philia(content);
        if segments.is_empty() {
            return Err(PhiliaError::msg("empty message"));
        }
        let res = self
            .client
            .api
            .send_msg("group", &self.gid, segments)
            .await?;
        Ok(res.into())
    }

    pub async fn recall_msg(&self, message_id: &str) -> Result<bool> {
        self.client.api.del_msg(message_id).await?;
        Ok(true)
    }

    /// Fetch group chat history. When `seq == 0`, includes all returned messages regardless of seq.
    pub async fn get_chat_history(&self, seq: i64, count: usize) -> Result<Vec<GroupMessage>> {
        let head = self
            .client
            .api
            .get_chat_history("group", &self.gid, Some(1), false)
            .await
            .unwrap_or_default();
        let Some(first) = head.first() else {
            return Ok(Vec::new());
        };
        let mut mid = Some(first.id.clone());
        let mut ret = Vec::new();
        let self_uin = self.client.uin();
        let api: &dyn PhiliaApi = self.client.api.as_ref();

        for _ in 0..100 {
            let Some(cur_mid) = mid.take() else {
                break;
            };
            let mut batch = self
                .client
                .api
                .get_chat_history("message", &cur_mid, Some(11), false)
                .await
                .unwrap_or_default();
            if batch.len() > 1 {
                mid = batch.pop().map(|e| e.id);
            }
            for ev in batch {
                let ev_seq = extract_seq(&ev);
                if seq == 0 || ev_seq <= seq {
                    ret.push(GroupMessage::deserialize(&ev, &self_uin, Some(api)).await);
                    if ret.len() >= count {
                        return Ok(ret);
                    }
                }
            }
        }
        Ok(ret)
    }

    pub fn make_forward_msg(&self, list: Vec<Forwardable>) -> OicqElement {
        OicqElement::Node { data: list }
    }

    pub async fn send_forward_msg(&self, nodes: &[Forwardable]) -> Result<MessageRet> {
        let mut payload = Vec::new();
        for n in nodes {
            let message = oicq_to_philia(&n.message);
            if message.is_empty() {
                continue;
            }
            payload.push(ForwardNode {
                message,
                summary: None,
                time: n.time,
                user: Some(UserInfo {
                    id: n.user_id.clone(),
                    name: n.nickname.clone().unwrap_or_default(),
                    ..Default::default()
                }),
                group: None,
            });
        }
        if payload.is_empty() {
            return Err(PhiliaError::msg("empty forward message"));
        }
        let res = self
            .client
            .api
            .send_multi_msg("group", &self.gid, payload)
            .await?;
        let first = res
            .into_iter()
            .next()
            .ok_or_else(|| PhiliaError::msg("empty forward response"))?;
        Ok(first.into())
    }

    pub async fn set_name(&self, name: &str) -> Result<()> {
        self.client
            .api
            .set_info("group", &self.gid, json!({ "name": name }))
            .await
    }

    pub async fn set_remark(&self, remark: &str) -> Result<()> {
        self.client
            .api
            .set_info("group", &self.gid, json!({ "remark": remark }))
            .await
    }

    pub async fn set_avatar(&self, avatar: FileSource) -> Result<()> {
        let val = match avatar {
            FileSource::Str(s) => Value::String(s),
            FileSource::Bytes(b) => Value::String(crate::elements::encode_bytes_base64(&b)),
        };
        self.client
            .api
            .set_info("group", &self.gid, json!({ "avatar": val }))
            .await
    }

    pub async fn mute_all(&self, enable: bool) -> Result<()> {
        self.client
            .api
            .set_info("group", &self.gid, json!({ "whole_mute": enable }))
            .await
    }

    pub async fn mute_member(&self, uid: &str, duration: i64) -> Result<()> {
        self.client
            .api
            .set_group_member_info(&self.gid, uid, json!({ "mute_time": duration }))
            .await
    }

    pub async fn kick_member(&self, uid: &str, block: bool) -> Result<()> {
        self.client
            .api
            .del_group_member(&self.gid, uid, block)
            .await
    }

    pub async fn set_admin(&self, uid: &str, enable: bool) -> Result<()> {
        let role = if enable { "admin" } else { "member" };
        self.client
            .api
            .set_group_member_info(&self.gid, uid, json!({ "role": role }))
            .await
    }

    pub async fn set_card(&self, uid: &str, card: &str) -> Result<()> {
        self.client
            .api
            .set_group_member_info(&self.gid, uid, json!({ "card": card }))
            .await
    }

    pub async fn set_title(&self, uid: &str, title: &str, duration: i64) -> Result<()> {
        self.client
            .api
            .set_group_member_info(
                &self.gid,
                uid,
                json!({ "title": title, "title_expire_time": duration }),
            )
            .await
    }

    pub async fn quit(&self) -> Result<()> {
        self.client.api.del_group(&self.gid, false, false).await
    }

    pub async fn poke_member(&self, uid: &str) -> Result<Value> {
        self.client
            .api
            .call_raw(
                "sendPoke",
                json!({
                    "scene": "group",
                    "id": self.gid,
                    "tid": uid,
                }),
            )
            .await
    }
}

/// Group member handle.
#[derive(Clone)]
pub struct Member {
    pub(crate) client: OicqClient,
    pub gid: String,
    pub uid: String,
    pub info: Option<MemberInfo>,
}

impl Member {
    pub fn group_id(&self) -> &str {
        &self.gid
    }

    pub fn user_id(&self) -> &str {
        &self.uid
    }

    pub fn card(&self) -> Option<&str> {
        self.info.as_ref().map(|i| {
            if !i.card.is_empty() {
                i.card.as_str()
            } else {
                i.nickname.as_str()
            }
        })
    }

    pub fn is_owner(&self) -> bool {
        self.info.as_ref().is_some_and(|i| i.role == "owner")
    }

    pub fn is_admin(&self) -> bool {
        self.is_owner() || self.info.as_ref().is_some_and(|i| i.role == "admin")
    }

    pub fn mute_left(&self) -> i64 {
        safe_mute_left(self.info.as_ref().and_then(|i| i.shutup_time))
    }

    pub fn as_friend(&self, strict: bool) -> Result<Friend> {
        self.client.pick_friend(&self.uid, strict)
    }

    /// Refresh member info from the API, preserving existing `nickname`/`card` when omitted.
    pub async fn renew(&mut self) -> Result<MemberInfo> {
        let raw = self
            .client
            .api
            .get_group_member_info(&self.gid, &self.uid, true)
            .await?;
        let mut info = MemberInfo::from_philia(&self.gid, raw);
        if let Some(prev) = &self.info {
            if info.nickname.is_empty() {
                info.nickname = prev.nickname.clone();
            }
            if info.card.is_empty() {
                info.card = prev.card.clone();
            }
        }
        self.client.upsert_group_member(&self.gid, info.clone());
        self.info = Some(info.clone());
        Ok(info)
    }

    pub async fn set_card(&self, card: &str) -> Result<()> {
        self.client
            .api
            .set_group_member_info(&self.gid, &self.uid, json!({ "card": card }))
            .await
    }

    pub async fn set_title(&self, title: &str, duration: i64) -> Result<()> {
        self.client
            .api
            .set_group_member_info(
                &self.gid,
                &self.uid,
                json!({ "title": title, "title_expire_time": duration }),
            )
            .await
    }

    pub async fn set_admin(&self, enable: bool) -> Result<()> {
        let role = if enable { "admin" } else { "member" };
        self.client
            .api
            .set_group_member_info(&self.gid, &self.uid, json!({ "role": role }))
            .await
    }

    pub async fn mute(&self, duration: i64) -> Result<()> {
        self.client
            .api
            .set_group_member_info(&self.gid, &self.uid, json!({ "mute_time": duration }))
            .await
    }

    pub async fn kick(&self, block: bool) -> Result<()> {
        self.client
            .api
            .del_group_member(&self.gid, &self.uid, block)
            .await
    }

    pub async fn poke(&self) -> Result<Value> {
        self.client
            .api
            .call_raw(
                "sendPoke",
                json!({
                    "scene": "group",
                    "id": self.gid,
                    "tid": self.uid,
                }),
            )
            .await
    }
}

/// Group file system usage summary.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct GfsDf {
    pub total: u64,
    pub used: u64,
    pub free: u64,
    pub file_count: u64,
    pub max_file_count: u64,
}

/// Group file system entry metadata.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct GfsEntry {
    pub fid: String,
    #[serde(default)]
    pub pid: String,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub is_dir: bool,
    #[serde(default)]
    pub size: u64,
    #[serde(default)]
    pub file_count: u64,
}

/// Group file system handle.
#[derive(Clone)]
pub struct Gfs {
    pub(crate) client: OicqClient,
    pub gid: String,
}

impl Gfs {
    pub fn group_id(&self) -> &str {
        &self.gid
    }

    pub async fn df(&self) -> Result<GfsDf> {
        let val = self
            .client
            .api
            .call_raw("getGroupFSDf", json!({ "id": self.gid }))
            .await?;
        serde_json::from_value(val).map_err(|e| PhiliaError::msg(e.to_string()))
    }

    pub async fn stat(&self, fid: &str) -> Result<GfsEntry> {
        let val = self
            .client
            .api
            .call_raw("getGroupFSStat", json!({ "id": self.gid, "fid": fid }))
            .await?;
        serde_json::from_value(val).map_err(|e| PhiliaError::msg(e.to_string()))
    }

    pub async fn dir(&self, pid: &str, start: u64, limit: u64) -> Result<Vec<GfsEntry>> {
        let val = self
            .client
            .api
            .call_raw(
                "getGroupFSDir",
                json!({ "id": self.gid, "pid": pid, "start": start, "limit": limit }),
            )
            .await?;
        serde_json::from_value(val).map_err(|e| PhiliaError::msg(e.to_string()))
    }

    pub async fn mkdir(&self, name: &str) -> Result<GfsEntry> {
        let val = self
            .client
            .api
            .call_raw("addGroupFSDir", json!({ "id": self.gid, "name": name }))
            .await?;
        serde_json::from_value(val).map_err(|e| PhiliaError::msg(e.to_string()))
    }

    pub async fn rm(&self, fid: &str) -> Result<Value> {
        self.client
            .api
            .call_raw("delGroupFSFile", json!({ "id": self.gid, "fid": fid }))
            .await
    }

    pub async fn rename(&self, fid: &str, name: &str) -> Result<Value> {
        self.client
            .api
            .call_raw(
                "renameGroupFSFile",
                json!({ "id": self.gid, "fid": fid, "name": name }),
            )
            .await
    }

    pub async fn mv(&self, fid: &str, pid: &str) -> Result<Value> {
        self.client
            .api
            .call_raw(
                "moveGroupFSFile",
                json!({ "id": self.gid, "fid": fid, "pid": pid }),
            )
            .await
    }

    pub async fn download_url(&self, fid: &str) -> Result<String> {
        let val = self
            .client
            .api
            .call_raw("getGroupFSFile", json!({ "id": self.gid, "fid": fid }))
            .await?;
        val.get("url")
            .and_then(|v| v.as_str())
            .map(str::to_string)
            .ok_or_else(|| PhiliaError::msg("missing url in getGroupFSFile response"))
    }

    /// Upload a file via `uploadGroupFSFile`; falls back cleanly to `send_msg` with
    /// `MessageSegment::File` if `uploadGroupFSFile` is unsupported or returns an error.
    pub async fn upload(
        &self,
        file: FileSource,
        pid: Option<&str>,
        name: Option<&str>,
    ) -> Result<GfsEntry> {
        let file_val = match &file {
            FileSource::Str(s) => Value::String(s.clone()),
            FileSource::Bytes(b) => Value::String(crate::elements::encode_bytes_base64(b)),
        };
        let params = json!({
            "id": self.gid,
            "file": file_val,
            "pid": pid.unwrap_or("/"),
            "name": name,
        });
        if let Ok(val) = self.client.api.call_raw("uploadGroupFSFile", params).await
            && let Ok(entry) = serde_json::from_value::<GfsEntry>(val)
        {
            return Ok(entry);
        }

        // Fallback: send as a file message segment.
        let file_seg = prepare_file_segment(&file, None, name, None, None);
        let res = self
            .client
            .api
            .send_msg("group", &self.gid, vec![MessageSegment::File(file_seg)])
            .await?;
        let fid = res
            .file_id
            .and_then(|mut ids| ids.drain(..).next())
            .unwrap_or(res.id);
        Ok(GfsEntry {
            fid,
            pid: pid.unwrap_or("/").to_string(),
            name: name.unwrap_or_default().to_string(),
            is_dir: false,
            size: 0,
            file_count: 0,
        })
    }
}

/// Helper to keep unused `Arc` imports out if unused elsewhere.
#[allow(dead_code)]
fn _arc_api_type(_: &Arc<dyn PhiliaApi>) {}
