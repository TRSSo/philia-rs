use crate::event::EventRouter;
use crate::types::{
    EventSubscription, FileDataKind, FileSegment, ForwardNode, GroupInfo, GroupMemberInfo,
    MessageSegment, PhiliaApi, PhiliaEvent, SelfInfo, SendMsgResponse, UserInfo, VersionDetail,
    VersionInfo,
};
use async_trait::async_trait;
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use philia_connect::RpcEndpoint;
use philia_util::{ModeMatch, PhiliaError, Result, new_ulid};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::fs;
use tokio::sync::RwLock;
use tracing::{error, info};

fn now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

fn merge_json(target: &mut Value, patch: &Value) {
    match (target, patch) {
        (Value::Object(t_map), Value::Object(p_map)) => {
            for (k, v) in p_map {
                t_map.insert(k.clone(), v.clone());
            }
        }
        (t, p) => *t = p.clone(),
    }
}

fn decode_base64_str(input: &str) -> Result<Vec<u8>> {
    let trimmed = input.strip_prefix("base64://").unwrap_or(input);
    BASE64_STANDARD
        .decode(trimmed)
        .map_err(|e| PhiliaError::msg(format!("invalid base64 data: {e}")))
}

fn filename_from_url(url: &str) -> String {
    let without_query = url.split('?').next().unwrap_or(url);
    let without_frag = without_query.split('#').next().unwrap_or(without_query);
    Path::new(without_frag)
        .file_name()
        .and_then(|n| n.to_str())
        .filter(|s| !s.is_empty())
        .unwrap_or("file")
        .to_string()
}

fn match_platform(matcher: &ModeMatch, platform: &str) -> bool {
    if matcher.matches(platform) {
        return true;
    }
    let lower = platform.to_ascii_lowercase();
    if matcher.matches(&lower) {
        return true;
    }
    let upper = platform.to_ascii_uppercase();
    matcher.matches(&upper)
}

/// Converts [`MessageSegment`] arrays into readable terminal summary strings
/// and persists media payloads into `<work_dir>/data/` when a working directory is configured.
pub struct TtyMessageConverter {
    work_dir: Option<PathBuf>,
}

impl TtyMessageConverter {
    pub fn new(work_dir: Option<PathBuf>) -> Self {
        Self { work_dir }
    }

    pub async fn convert(
        &self,
        segments: &[MessageSegment],
        api: Option<&dyn PhiliaApi>,
    ) -> String {
        let mut summary = String::new();
        for seg in segments {
            self.append_segment(seg, api, &mut summary).await;
        }
        summary
    }

    pub async fn convert_value(&self, value: &Value, api: Option<&dyn PhiliaApi>) -> String {
        let mut summary = String::new();
        self.append_value(value, api, &mut summary).await;
        summary
    }

    async fn append_value(&self, value: &Value, api: Option<&dyn PhiliaApi>, summary: &mut String) {
        match value {
            Value::Array(items) => {
                for item in items {
                    Box::pin(self.append_value(item, api, summary)).await;
                }
            }
            Value::String(s) => summary.push_str(s),
            Value::Null => summary.push_str("null"),
            Value::Bool(b) => summary.push_str(&b.to_string()),
            Value::Number(n) => summary.push_str(&n.to_string()),
            Value::Object(_) => {
                if let Ok(seg) = serde_json::from_value::<MessageSegment>(value.clone()) {
                    Box::pin(self.append_segment(&seg, api, summary)).await;
                } else {
                    summary.push_str(&value.to_string());
                }
            }
        }
    }

    async fn append_segment(
        &self,
        seg: &MessageSegment,
        api: Option<&dyn PhiliaApi>,
        summary: &mut String,
    ) {
        match seg {
            MessageSegment::Text { data, .. } => {
                summary.push_str(data);
            }
            MessageSegment::Mention { data, id, name } => match data.as_str() {
                "user" => {
                    let id_str = id.as_deref().unwrap_or("");
                    if let Some(n) = name.as_deref() {
                        summary.push_str(&format!("[提及: {n}({id_str})]"));
                    } else {
                        summary.push_str(&format!("[提及: {id_str}]"));
                    }
                }
                "all" => summary.push_str("[提及全体成员]"),
                _ => {}
            },
            MessageSegment::Reply { data, summary: sum } => {
                if let Some(s) = sum.as_deref() {
                    summary.push_str(&format!("[回复: {s}({data})]"));
                } else {
                    summary.push_str(&format!("[回复: {data}]"));
                }
            }
            MessageSegment::Button { data } => {
                let json = serde_json::to_string(data).unwrap_or_else(|_| "[]".to_string());
                summary.push_str(&format!("[按钮: {json}]"));
            }
            MessageSegment::Extend { extend, data } => {
                let json = serde_json::to_string(data).unwrap_or_else(|_| "null".to_string());
                summary.push_str(&format!("[扩展消息 {extend}: {json}]"));
            }
            MessageSegment::Platform { matcher, data } => {
                if match_platform(matcher, "TTY") {
                    Box::pin(self.append_value(data, api, summary)).await;
                }
            }
            MessageSegment::File(file) => self.append_file(file, "文件", api, summary).await,
            MessageSegment::Image(file) => self.append_file(file, "图片", api, summary).await,
            MessageSegment::Audio(file) => self.append_file(file, "音频", api, summary).await,
            MessageSegment::Voice(file) => self.append_file(file, "语音", api, summary).await,
            MessageSegment::Video(file) => self.append_file(file, "视频", api, summary).await,
        }
    }

    async fn append_file(
        &self,
        file: &FileSegment,
        label: &str,
        api: Option<&dyn PhiliaApi>,
        summary: &mut String,
    ) {
        let Some(ref work_dir) = self.work_dir else {
            if let Some(ref s) = file.summary {
                summary.push_str(s);
            } else {
                summary.push_str(&format!("[{label}: {}]", file.name));
            }
            return;
        };

        let result = self.save_file(file, work_dir, api).await;
        match result {
            Ok(Some(saved_path)) => {
                summary.push_str(&format!("[{label}: {}]", saved_path.display()));
            }
            Ok(None) => {
                if let Some(ref s) = file.summary {
                    summary.push_str(s);
                } else {
                    summary.push_str(&format!("[{label}: {}]", file.name));
                }
            }
            Err(err) => {
                error!(label = %label, file_name = %file.name, error = %err, "failed to save media file");
            }
        }
    }

    async fn save_file(
        &self,
        file: &FileSegment,
        work_dir: &Path,
        api: Option<&dyn PhiliaApi>,
    ) -> Result<Option<PathBuf>> {
        match file.data {
            FileDataKind::Id => {
                let id = file
                    .id
                    .as_deref()
                    .ok_or_else(|| PhiliaError::msg("file segment with data=id missing id"))?;
                let api = api.ok_or_else(|| {
                    PhiliaError::msg("cannot resolve file id without PhiliaApi instance")
                })?;
                let resolved = api.get_file(id).await?;
                Box::pin(self.save_file(&resolved, work_dir, Some(api))).await
            }
            FileDataKind::Binary => {
                let b64 = file.binary.as_deref().ok_or_else(|| {
                    PhiliaError::msg("file segment with data=binary missing binary")
                })?;
                let bytes = decode_base64_str(b64)?;
                let dir = work_dir.join("data");
                fs::create_dir_all(&dir)
                    .await
                    .map_err(|e| PhiliaError::msg(format!("failed to create data dir: {e}")))?;
                let name = if file.name.is_empty() {
                    "Buffer"
                } else {
                    file.name.as_str()
                };
                let save_path = dir.join(format!("{}-{name}", new_ulid()));
                fs::write(&save_path, bytes)
                    .await
                    .map_err(|e| PhiliaError::msg(format!("failed to write media file: {e}")))?;
                Ok(Some(save_path))
            }
            FileDataKind::Path => {
                let raw_path = file
                    .path
                    .as_deref()
                    .ok_or_else(|| PhiliaError::msg("file segment with data=path missing path"))?;
                let src_path = philia_util::file_uri_to_path(raw_path);
                let dir = work_dir.join("data");
                fs::create_dir_all(&dir)
                    .await
                    .map_err(|e| PhiliaError::msg(format!("failed to create data dir: {e}")))?;
                let fallback_name = src_path
                    .file_name()
                    .and_then(|n| n.to_str())
                    .unwrap_or("file");
                let name = if file.name.is_empty() {
                    fallback_name
                } else {
                    file.name.as_str()
                };
                let save_path = dir.join(format!("{}-{name}", new_ulid()));
                fs::copy(&src_path, &save_path)
                    .await
                    .map_err(|e| PhiliaError::msg(format!("failed to copy media file: {e}")))?;
                Ok(Some(save_path))
            }
            FileDataKind::Url => {
                let url = file
                    .url
                    .as_deref()
                    .ok_or_else(|| PhiliaError::msg("file segment with data=url missing url"))?;
                let resp = reqwest::get(url)
                    .await
                    .map_err(|e| PhiliaError::msg(format!("failed to fetch media url: {e}")))?;
                let bytes = resp
                    .bytes()
                    .await
                    .map_err(|e| PhiliaError::msg(format!("failed to read media body: {e}")))?;
                let dir = work_dir.join("data");
                fs::create_dir_all(&dir)
                    .await
                    .map_err(|e| PhiliaError::msg(format!("failed to create data dir: {e}")))?;
                let name = if file.name.is_empty() {
                    filename_from_url(url)
                } else {
                    file.name.clone()
                };
                let save_path = dir.join(format!("{}-{name}", new_ulid()));
                fs::write(&save_path, bytes)
                    .await
                    .map_err(|e| PhiliaError::msg(format!("failed to write remote media: {e}")))?;
                Ok(Some(save_path))
            }
        }
    }
}

struct TtyInner {
    self_info: SelfInfo,
    user: UserInfo,
    group: GroupInfo,
    member_meta: HashMap<String, GroupMemberInfo>,
    messages: Vec<PhiliaEvent>,
    requests: Vec<PhiliaEvent>,
}

/// In-memory and filesystem-backed [`PhiliaApi`] implementation for the TTY protocol.
pub struct TtyApi {
    work_dir: Option<PathBuf>,
    inner: RwLock<TtyInner>,
    pub event_router: EventRouter,
}

impl TtyApi {
    pub fn new(work_dir: Option<PathBuf>) -> Self {
        Self::with_router(work_dir, EventRouter::new())
    }

    pub fn with_router(work_dir: Option<PathBuf>, event_router: EventRouter) -> Self {
        let self_info = SelfInfo {
            id: "tty".to_string(),
            name: "终端".to_string(),
            ..Default::default()
        };
        let user = UserInfo {
            id: "tty_user".to_string(),
            name: "终端用户".to_string(),
            ..Default::default()
        };
        let group = GroupInfo {
            id: "tty_group".to_string(),
            name: "终端".to_string(),
            ..Default::default()
        };
        Self {
            work_dir,
            inner: RwLock::new(TtyInner {
                self_info,
                user,
                group,
                member_meta: HashMap::new(),
                messages: Vec::new(),
                requests: Vec::new(),
            }),
            event_router,
        }
    }

    pub fn work_dir(&self) -> Option<&Path> {
        self.work_dir.as_deref()
    }

    pub async fn start(&self) -> Result<()> {
        if let Some(ref dir) = self.work_dir {
            fs::create_dir_all(dir.join("data"))
                .await
                .map_err(|e| PhiliaError::msg(format!("failed to create data dir: {e}")))?;
            fs::create_dir_all(dir.join("temp"))
                .await
                .map_err(|e| PhiliaError::msg(format!("failed to create temp dir: {e}")))?;
        }
        Ok(())
    }

    pub fn receive_event(
        &self,
        subs: Vec<EventSubscription>,
        endpoint: Arc<dyn RpcEndpoint>,
    ) -> Vec<EventSubscription> {
        self.event_router.receive(subs, endpoint)
    }

    pub fn unreceive_event(
        &self,
        subs: Vec<EventSubscription>,
        endpoint_id: &str,
    ) -> Vec<EventSubscription> {
        self.event_router.unreceive(subs, endpoint_id)
    }

    pub async fn push_request(&self, event: PhiliaEvent) {
        self.inner.write().await.requests.push(event);
    }

    pub async fn push_incoming_message(&self, event: PhiliaEvent) {
        self.inner.write().await.messages.push(event.clone());
        self.event_router.publish(&event).await;
    }

    fn build_member(
        id: &str,
        name: &str,
        avatar: Option<&str>,
        existing: Option<&GroupMemberInfo>,
    ) -> GroupMemberInfo {
        if let Some(m) = existing {
            let mut cloned = m.clone();
            if cloned.name.is_empty() {
                cloned.name = name.to_string();
            }
            if cloned.avatar.is_none() {
                cloned.avatar = avatar.map(ToString::to_string);
            }
            cloned
        } else {
            GroupMemberInfo {
                id: id.to_string(),
                name: name.to_string(),
                card: String::new(),
                avatar: avatar.map(ToString::to_string),
                ..Default::default()
            }
        }
    }

    fn require_work_dir(&self) -> Result<&Path> {
        self.work_dir
            .as_deref()
            .ok_or_else(|| PhiliaError::msg("TTY work_dir is not configured"))
    }
}

#[async_trait]
impl PhiliaApi for TtyApi {
    async fn get_version(&self) -> Result<VersionInfo> {
        Ok(VersionInfo {
            impl_info: VersionDetail {
                id: "TTY".to_string(),
                name: "终端".to_string(),
                version: "1".to_string(),
            },
            proto: VersionDetail {
                id: "TTY".to_string(),
                name: format!("{} {}", std::env::consts::OS, std::env::consts::ARCH),
                version: format!("philia-rs {}", env!("CARGO_PKG_VERSION")),
            },
        })
    }

    async fn get_self_info(&self, _refresh: bool) -> Result<SelfInfo> {
        Ok(self.inner.read().await.self_info.clone())
    }

    async fn set_self_info(&self, data: Value) -> Result<()> {
        let mut inner = self.inner.write().await;
        let mut current = serde_json::to_value(&inner.self_info)
            .map_err(|e| PhiliaError::msg(format!("serialize self_info: {e}")))?;
        merge_json(&mut current, &data);
        inner.self_info = serde_json::from_value(current)
            .map_err(|e| PhiliaError::msg(format!("invalid self_info patch: {e}")))?;
        Ok(())
    }

    async fn get_user_info(&self, id: &str, _refresh: bool) -> Result<UserInfo> {
        let inner = self.inner.read().await;
        if inner.user.id == id {
            return Ok(inner.user.clone());
        }
        if inner.self_info.id == id {
            return Ok(UserInfo {
                id: inner.self_info.id.clone(),
                name: inner.self_info.name.clone(),
                avatar: inner.self_info.avatar.clone(),
                extra: inner.self_info.extra.clone(),
                ..Default::default()
            });
        }
        Err(PhiliaError::msg("未找到用户"))
    }

    async fn get_group_info(&self, id: &str, _refresh: bool) -> Result<GroupInfo> {
        let inner = self.inner.read().await;
        if inner.group.id == id {
            return Ok(inner.group.clone());
        }
        Err(PhiliaError::msg("未找到群"))
    }

    async fn get_group_member_info(
        &self,
        gid: &str,
        uid: &str,
        _refresh: bool,
    ) -> Result<GroupMemberInfo> {
        let members = self.get_group_member_array(gid, false).await?;
        members
            .into_iter()
            .find(|m| m.id == uid)
            .ok_or_else(|| PhiliaError::msg("未找到群成员"))
    }

    async fn set_info(&self, scene: &str, id: &str, data: Value) -> Result<()> {
        let mut inner = self.inner.write().await;
        match scene {
            "user" => {
                if inner.user.id == id {
                    let mut current = serde_json::to_value(&inner.user)
                        .map_err(|e| PhiliaError::msg(format!("serialize user: {e}")))?;
                    merge_json(&mut current, &data);
                    inner.user = serde_json::from_value(current)
                        .map_err(|e| PhiliaError::msg(format!("invalid user patch: {e}")))?;
                    Ok(())
                } else if inner.self_info.id == id {
                    let mut current = serde_json::to_value(&inner.self_info)
                        .map_err(|e| PhiliaError::msg(format!("serialize self_info: {e}")))?;
                    merge_json(&mut current, &data);
                    inner.self_info = serde_json::from_value(current)
                        .map_err(|e| PhiliaError::msg(format!("invalid self_info patch: {e}")))?;
                    Ok(())
                } else {
                    Err(PhiliaError::msg("未找到用户"))
                }
            }
            "group" => {
                if inner.group.id == id {
                    let mut current = serde_json::to_value(&inner.group)
                        .map_err(|e| PhiliaError::msg(format!("serialize group: {e}")))?;
                    merge_json(&mut current, &data);
                    inner.group = serde_json::from_value(current)
                        .map_err(|e| PhiliaError::msg(format!("invalid group patch: {e}")))?;
                    Ok(())
                } else {
                    Err(PhiliaError::msg("未找到群"))
                }
            }
            _ => Err(PhiliaError::msg(format!("unsupported scene: {scene}"))),
        }
    }

    async fn set_group_member_info(&self, gid: &str, uid: &str, data: Value) -> Result<()> {
        let mut inner = self.inner.write().await;
        if inner.group.id != gid {
            return Err(PhiliaError::msg("未找到群"));
        }
        let base = if inner.user.id == uid {
            Self::build_member(
                &inner.user.id,
                &inner.user.name,
                inner.user.avatar.as_deref(),
                inner.member_meta.get(uid),
            )
        } else if inner.self_info.id == uid {
            Self::build_member(
                &inner.self_info.id,
                &inner.self_info.name,
                inner.self_info.avatar.as_deref(),
                inner.member_meta.get(uid),
            )
        } else {
            return Err(PhiliaError::msg("未找到群成员"));
        };
        let mut current = serde_json::to_value(&base)
            .map_err(|e| PhiliaError::msg(format!("serialize member: {e}")))?;
        merge_json(&mut current, &data);
        let updated: GroupMemberInfo = serde_json::from_value(current)
            .map_err(|e| PhiliaError::msg(format!("invalid member patch: {e}")))?;
        inner.member_meta.insert(uid.to_string(), updated);
        Ok(())
    }

    async fn del_user(&self, id: &str, _block: bool) -> Result<()> {
        self.get_user_info(id, false).await?;
        Err(PhiliaError::msg("无法删除用户"))
    }

    async fn del_group(&self, id: &str, _block: bool, _dismiss: bool) -> Result<()> {
        self.get_group_info(id, false).await?;
        Err(PhiliaError::msg("无法删除群"))
    }

    async fn del_group_member(&self, gid: &str, uid: &str, _block: bool) -> Result<()> {
        self.get_group_member_info(gid, uid, false).await?;
        Err(PhiliaError::msg("无法删除群成员"))
    }

    async fn send_msg(
        &self,
        scene: &str,
        id: &str,
        data: Vec<MessageSegment>,
    ) -> Result<SendMsgResponse> {
        let converter = TtyMessageConverter::new(self.work_dir.clone());
        let summary = converter.convert(&data, Some(self)).await;
        let scene_label = if scene == "user" { "用户" } else { "群" };
        info!("发送{scene_label}消息 {id} {summary}");

        let msg_id = new_ulid();
        let time = now_secs();
        let (user, group, is_self) = match scene {
            "user" => (self.get_user_info(id, false).await?, None, Some(true)),
            "group" => {
                let s = self.get_self_info(false).await?;
                let self_user = UserInfo {
                    id: s.id,
                    name: s.name,
                    avatar: s.avatar,
                    extra: s.extra,
                    ..Default::default()
                };
                let g = self.get_group_info(id, false).await?;
                (self_user, Some(g), None)
            }
            _ => return Err(PhiliaError::msg(format!("unsupported scene: {scene}"))),
        };

        let event = PhiliaEvent {
            id: msg_id.clone(),
            event_type: "message".to_string(),
            scene: scene.to_string(),
            time,
            user,
            member: None,
            group,
            message: Some(data),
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
            raw: None,
        };
        self.inner.write().await.messages.push(event);
        Ok(SendMsgResponse {
            id: msg_id,
            time,
            file_id: None,
            raw: None,
        })
    }

    async fn send_multi_msg(
        &self,
        scene: &str,
        id: &str,
        data: Vec<ForwardNode>,
    ) -> Result<Vec<SendMsgResponse>> {
        let mut results = Vec::with_capacity(data.len());
        for node in data {
            let target_id = node.user.as_ref().map(|u| u.id.as_str()).unwrap_or(id);
            results.push(self.send_msg(scene, target_id, node.message).await?);
        }
        Ok(results)
    }

    async fn get_msg(&self, id: &str) -> Result<PhiliaEvent> {
        self.inner
            .read()
            .await
            .messages
            .iter()
            .find(|m| m.id == id)
            .cloned()
            .ok_or_else(|| PhiliaError::msg("未找到消息"))
    }

    async fn del_msg(&self, id: &str) -> Result<()> {
        let mut inner = self.inner.write().await;
        let idx = inner
            .messages
            .iter()
            .position(|m| m.id == id)
            .ok_or_else(|| PhiliaError::msg("未找到消息"))?;
        inner.messages.remove(idx);
        Ok(())
    }

    async fn send_msg_forward(&self, scene: &str, id: &str, mid: &str) -> Result<SendMsgResponse> {
        let orig = self.get_msg(mid).await?;
        self.send_msg(scene, id, orig.message.unwrap_or_default())
            .await
    }

    async fn get_file(&self, id: &str) -> Result<FileSegment> {
        let dir = self.require_work_dir()?;
        let bytes = fs::read(dir.join("temp").join(id))
            .await
            .map_err(|e| PhiliaError::msg(format!("failed to read cached file {id}: {e}")))?;
        Ok(FileSegment::from_binary(
            id.to_string(),
            BASE64_STANDARD.encode(bytes),
        ))
    }

    async fn get_chat_history(
        &self,
        history_type: &str,
        id: &str,
        count: Option<usize>,
        newer: bool,
    ) -> Result<Vec<PhiliaEvent>> {
        let inner = self.inner.read().await;
        let mut ret = Vec::new();
        if history_type == "message" {
            let anchor = inner
                .messages
                .iter()
                .find(|m| m.id == id)
                .ok_or_else(|| PhiliaError::msg("未找到消息"))?;
            let anchor_target = match anchor.scene.as_str() {
                "group" => anchor.group.as_ref().map(|g| g.id.as_str()),
                _ => Some(anchor.user.id.as_str()),
            };
            for msg in inner.messages.iter().rev() {
                if msg.scene != anchor.scene {
                    continue;
                }
                let msg_target = match msg.scene.as_str() {
                    "group" => msg.group.as_ref().map(|g| g.id.as_str()),
                    _ => Some(msg.user.id.as_str()),
                };
                if msg_target != anchor_target {
                    continue;
                }
                let time_ok = if newer {
                    msg.time >= anchor.time
                } else {
                    msg.time <= anchor.time
                };
                if time_ok {
                    ret.push(msg.clone());
                    if let Some(limit) = count
                        && ret.len() >= limit
                    {
                        break;
                    }
                }
            }
        } else {
            for msg in inner.messages.iter().rev() {
                if msg.scene != history_type {
                    continue;
                }
                let matches_id = match history_type {
                    "group" => msg.group.as_ref().map(|g| g.id.as_str()) == Some(id),
                    _ => msg.user.id == id,
                };
                if matches_id {
                    ret.push(msg.clone());
                    if let Some(limit) = count
                        && ret.len() >= limit
                    {
                        break;
                    }
                }
            }
        }
        Ok(ret)
    }

    async fn get_user_list(&self, refresh: bool) -> Result<Vec<String>> {
        Ok(self
            .get_user_array(refresh)
            .await?
            .into_iter()
            .map(|u| u.id)
            .collect())
    }

    async fn get_user_array(&self, _refresh: bool) -> Result<Vec<UserInfo>> {
        let inner = self.inner.read().await;
        let self_as_user = UserInfo {
            id: inner.self_info.id.clone(),
            name: inner.self_info.name.clone(),
            avatar: inner.self_info.avatar.clone(),
            extra: inner.self_info.extra.clone(),
            ..Default::default()
        };
        Ok(vec![inner.user.clone(), self_as_user])
    }

    async fn get_group_list(&self, refresh: bool) -> Result<Vec<String>> {
        Ok(self
            .get_group_array(refresh)
            .await?
            .into_iter()
            .map(|g| g.id)
            .collect())
    }

    async fn get_group_array(&self, _refresh: bool) -> Result<Vec<GroupInfo>> {
        Ok(vec![self.inner.read().await.group.clone()])
    }

    async fn get_group_member_list(&self, gid: &str, refresh: bool) -> Result<Vec<String>> {
        Ok(self
            .get_group_member_array(gid, refresh)
            .await?
            .into_iter()
            .map(|m| m.id)
            .collect())
    }

    async fn get_group_member_array(
        &self,
        gid: &str,
        _refresh: bool,
    ) -> Result<Vec<GroupMemberInfo>> {
        let inner = self.inner.read().await;
        if inner.group.id != gid {
            return Err(PhiliaError::msg("未找到群"));
        }
        let user_member = Self::build_member(
            &inner.user.id,
            &inner.user.name,
            inner.user.avatar.as_deref(),
            inner.member_meta.get(&inner.user.id),
        );
        let self_member = Self::build_member(
            &inner.self_info.id,
            &inner.self_info.name,
            inner.self_info.avatar.as_deref(),
            inner.member_meta.get(&inner.self_info.id),
        );
        Ok(vec![user_member, self_member])
    }

    async fn get_request_array(
        &self,
        scene: Option<&str>,
        count: Option<usize>,
    ) -> Result<Vec<PhiliaEvent>> {
        let inner = self.inner.read().await;
        let mut ret: Vec<PhiliaEvent> = inner
            .requests
            .iter()
            .filter(|r| scene.map(|s| r.scene == s).unwrap_or(true))
            .cloned()
            .collect();
        if let Some(limit) = count {
            ret.truncate(limit);
        }
        Ok(ret)
    }

    async fn set_request(
        &self,
        id: &str,
        result: bool,
        reason: Option<&str>,
        _block: bool,
    ) -> Result<()> {
        let mut inner = self.inner.write().await;
        let req = inner
            .requests
            .iter_mut()
            .find(|r| r.id == id)
            .ok_or_else(|| PhiliaError::msg("未找到请求"))?;
        req.state = Some(if result { "accepted" } else { "rejected" }.to_string());
        if let Some(r) = reason {
            req.reason = Some(r.to_string());
        }
        Ok(())
    }

    async fn upload_cache_file(&self, file: &str) -> Result<String> {
        let dir = self.require_work_dir()?.join("temp");
        fs::create_dir_all(&dir)
            .await
            .map_err(|e| PhiliaError::msg(format!("failed to create temp dir: {e}")))?;

        let bytes = if let Some(b64) = file.strip_prefix("base64://") {
            BASE64_STANDARD
                .decode(b64)
                .map_err(|e| PhiliaError::msg(format!("invalid base64 cache file: {e}")))?
        } else if file.starts_with("file://") {
            let path = philia_util::file_uri_to_path(file);
            fs::read(&path).await.map_err(|e| {
                PhiliaError::msg(format!("failed to read file:// cache source: {e}"))
            })?
        } else if Path::new(file).exists() {
            fs::read(file)
                .await
                .map_err(|e| PhiliaError::msg(format!("failed to read cache source file: {e}")))?
        } else {
            file.as_bytes().to_vec()
        };

        let id = new_ulid();
        fs::write(dir.join(&id), bytes)
            .await
            .map_err(|e| PhiliaError::msg(format!("failed to write cache file: {e}")))?;
        Ok(id)
    }

    async fn clear_cache(&self) -> Result<()> {
        let dir = self.require_work_dir()?.join("temp");
        if dir.exists() {
            fs::remove_dir_all(&dir)
                .await
                .map_err(|e| PhiliaError::msg(format!("failed to clear temp dir: {e}")))?;
        }
        fs::create_dir_all(&dir)
            .await
            .map_err(|e| PhiliaError::msg(format!("failed to recreate temp dir: {e}")))?;
        Ok(())
    }
}

/// Convenience wrapper combining [`TtyApi`] and its [`EventRouter`].
pub struct TtyImpl {
    pub api: Arc<TtyApi>,
    pub event_router: EventRouter,
}

impl TtyImpl {
    pub fn new(work_dir: Option<PathBuf>) -> Self {
        let event_router = EventRouter::new();
        let api = Arc::new(TtyApi::with_router(work_dir, event_router.clone()));
        Self { api, event_router }
    }

    pub async fn start(&self) -> Result<()> {
        self.api.start().await
    }

    /// Dispatches a user input message through the event router and records it in message history.
    pub async fn dispatch_input(&self, scene: &str, text: &str) -> Result<PhiliaEvent> {
        let self_info = self.api.get_self_info(false).await?;
        let user = UserInfo {
            id: self_info.id,
            name: self_info.name,
            avatar: self_info.avatar,
            extra: self_info.extra,
            ..Default::default()
        };
        let group = if scene == "group" {
            Some(self.api.get_group_info("tty_group", false).await?)
        } else {
            None
        };
        let event = PhiliaEvent {
            id: new_ulid(),
            event_type: "message".to_string(),
            scene: scene.to_string(),
            time: now_secs(),
            user,
            member: None,
            group,
            message: Some(vec![MessageSegment::text(text)]),
            summary: Some(text.to_string()),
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
            raw: None,
        };
        self.api.push_incoming_message(event.clone()).await;
        Ok(event)
    }

    /// Serializes a Philia request payload for logging/debugging.
    pub fn format_event_preview(event: &PhiliaEvent) -> Value {
        json!({
            "id": event.id,
            "type": event.event_type,
            "scene": event.scene,
            "summary": event.summary,
        })
    }
}
