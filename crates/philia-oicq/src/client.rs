//! High-level `OicqClient` wrapping `Arc<dyn PhiliaApi>` with caches and event bubbling.

use crate::common::timestamp;
use crate::contact::{Friend, FriendInfo, Group, GroupInfo, Member, MemberInfo, OnlineStatus};
use crate::elements::OicqElement;
use crate::event::{OicqEvent, OicqEventEmitter, SystemEvent, from_philia_event};
use crate::message::{GroupMessage, MessageRet, OicqMessage};
use philia_protocol::{PhiliaApi, PhiliaEvent, SelfInfo, VersionInfo};
use philia_util::{PhiliaError, Result};
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, RwLock};

/// Client configuration options.
#[derive(Debug, Clone)]
pub struct OicqConfig {
  pub ignore_self: bool,
  pub cache_group_member: bool,
  pub reconn_interval: u64,
}

impl Default for OicqConfig {
  fn default() -> Self {
    Self {
      ignore_self: true,
      cache_group_member: true,
      reconn_interval: 5,
    }
  }
}

/// Runtime client statistics.
#[derive(Debug, Clone)]
pub struct OicqStats {
  pub start_time: i64,
  pub recv_msg_cnt: u64,
  pub sent_msg_cnt: u64,
}

impl Default for OicqStats {
  fn default() -> Self {
    Self {
      start_time: timestamp(),
      recv_msg_cnt: 0,
      sent_msg_cnt: 0,
    }
  }
}

#[derive(Default)]
struct ClientState {
  uin: String,
  self_info: SelfInfo,
  version_info: Option<VersionInfo>,
  status: OnlineStatus,
  online: bool,
  fl: HashMap<String, FriendInfo>,
  gl: HashMap<String, GroupInfo>,
  gml: HashMap<String, HashMap<String, MemberInfo>>,
  classes: HashMap<i32, String>,
  blacklist: HashSet<String>,
  stats: OicqStats,
  last_seq: Option<u64>,
}

/// OICQ / ICQQ compatibility client backed by a `PhiliaApi`.
#[derive(Clone)]
pub struct OicqClient {
  pub api: Arc<dyn PhiliaApi>,
  pub config: OicqConfig,
  emitter: OicqEventEmitter,
  state: Arc<RwLock<ClientState>>,
}

impl OicqClient {
  pub fn new(api: Arc<dyn PhiliaApi>, config: OicqConfig) -> Self {
    Self {
      api,
      config,
      emitter: OicqEventEmitter::new(),
      state: Arc::new(RwLock::new(ClientState::default())),
    }
  }

  pub fn with_uin(uin: impl Into<String>, api: Arc<dyn PhiliaApi>, config: OicqConfig) -> Self {
    let client = Self::new(api, config);
    if let Ok(mut st) = client.state.write() {
      st.uin = uin.into();
    }
    client
  }

  pub fn uin(&self) -> String {
    self.state.read().map(|s| s.uin.clone()).unwrap_or_default()
  }

  pub fn nickname(&self) -> String {
    self
      .state
      .read()
      .map(|s| s.self_info.name.clone())
      .unwrap_or_default()
  }

  pub fn is_online(&self) -> bool {
    self.state.read().map(|s| s.online).unwrap_or(false)
  }

  pub fn status(&self) -> OnlineStatus {
    self
      .state
      .read()
      .map(|s| s.status)
      .unwrap_or(OnlineStatus::Offline)
  }

  pub fn version_info(&self) -> Option<VersionInfo> {
    self.state.read().ok().and_then(|s| s.version_info.clone())
  }

  pub fn set_class_name(&self, class_id: i32, name: impl Into<String>) {
    if let Ok(mut st) = self.state.write() {
      st.classes.insert(class_id, name.into());
    }
  }

  pub fn class_name(&self, class_id: i32) -> Option<String> {
    self
      .state
      .read()
      .ok()
      .and_then(|st| st.classes.get(&class_id).cloned())
  }

  pub fn fl(&self) -> HashMap<String, FriendInfo> {
    self.state.read().map(|s| s.fl.clone()).unwrap_or_default()
  }

  pub fn gl(&self) -> HashMap<String, GroupInfo> {
    self.state.read().map(|s| s.gl.clone()).unwrap_or_default()
  }

  pub fn gml(&self, gid: &str) -> Option<HashMap<String, MemberInfo>> {
    self.state.read().ok().and_then(|s| s.gml.get(gid).cloned())
  }

  pub fn blacklist(&self) -> HashSet<String> {
    self
      .state
      .read()
      .map(|s| s.blacklist.clone())
      .unwrap_or_default()
  }

  pub fn stats(&self) -> OicqStats {
    self
      .state
      .read()
      .map(|s| s.stats.clone())
      .unwrap_or_default()
  }

  pub(crate) fn insert_group_info(&self, info: GroupInfo) {
    if let Ok(mut st) = self.state.write() {
      st.gl.insert(info.group_id.clone(), info);
    }
  }

  pub(crate) fn cached_group_members(&self, gid: &str) -> Option<HashMap<String, MemberInfo>> {
    self.state.read().ok().and_then(|s| s.gml.get(gid).cloned())
  }

  pub(crate) fn set_group_members(&self, gid: &str, members: HashMap<String, MemberInfo>) {
    if !self.config.cache_group_member || members.is_empty() {
      if let Ok(mut st) = self.state.write() {
        st.gml.remove(gid);
      }
      return;
    }
    if let Ok(mut st) = self.state.write() {
      st.gml.insert(gid.to_string(), members);
    }
  }

  pub(crate) fn upsert_group_member(&self, gid: &str, info: MemberInfo) {
    if let Ok(mut st) = self.state.write()
      && let Some(map) = st.gml.get_mut(gid)
    {
      map.insert(info.user_id.clone(), info);
    }
  }

  /// Initialize session: fetch self info, version, preload `fl` and `gl`, and emit `system.online`.
  pub async fn login(&self) -> Result<()> {
    let self_info = self.api.get_self_info(true).await?;
    let version_info = self.api.get_version().await.ok();
    {
      let mut st = self
        .state
        .write()
        .map_err(|_| PhiliaError::msg("state lock poisoned"))?;
      st.uin = self_info.id.clone();
      st.self_info = self_info;
      st.version_info = version_info;
      st.status = OnlineStatus::Online;
      st.online = true;
    }
    let _ = self.reload_friend_list().await;
    if self.config.cache_group_member {
      let _ = self.reload_group_member_list().await;
    } else {
      let _ = self.reload_group_list().await;
    }
    self.emitter.emit(&OicqEvent::System(SystemEvent {
      key: "system.online".to_string(),
      message: "online".to_string(),
    }));
    Ok(())
  }

  /// Mark client offline and emit `system.offline.network`.
  pub fn logout(&self) {
    if let Ok(mut st) = self.state.write() {
      st.online = false;
      st.status = OnlineStatus::Offline;
    }
    self.emitter.emit(&OicqEvent::System(SystemEvent {
      key: "system.offline.network".to_string(),
      message: "logged out".to_string(),
    }));
  }

  /// Reload the friend list cache `fl`.
  pub async fn reload_friend_list(&self) -> Result<HashMap<String, FriendInfo>> {
    let list = self.api.get_user_array(true).await?;
    let mut map = HashMap::with_capacity(list.len());
    for u in list {
      let info = FriendInfo::from(u);
      map.insert(info.user_id.clone(), info);
    }
    if let Ok(mut st) = self.state.write() {
      st.fl = map.clone();
    }
    Ok(map)
  }

  /// Reload the group list cache `gl`.
  pub async fn reload_group_list(&self) -> Result<HashMap<String, GroupInfo>> {
    let list = self.api.get_group_array(true).await?;
    let mut map = HashMap::with_capacity(list.len());
    for g in list {
      let info = GroupInfo::from(g);
      map.insert(info.group_id.clone(), info);
    }
    if let Ok(mut st) = self.state.write() {
      st.gl = map.clone();
    }
    Ok(map)
  }

  /// Reload group list and fetch member maps for all groups.
  pub async fn reload_group_member_list(
    &self,
  ) -> Result<HashMap<String, HashMap<String, MemberInfo>>> {
    let gl = self.reload_group_list().await?;
    for gid in gl.keys() {
      if let Ok(group) = self.pick_group(gid, false) {
        let _ = group.get_member_map(true).await;
      }
    }
    Ok(self.state.read().map(|s| s.gml.clone()).unwrap_or_default())
  }

  pub fn pick_friend(&self, uid: &str, strict: bool) -> Result<Friend> {
    let info = self.state.read().ok().and_then(|s| s.fl.get(uid).cloned());
    if strict && info.is_none() {
      return Err(PhiliaError::msg(format!("{uid} is not in friend list")));
    }
    Ok(Friend {
      client: self.clone(),
      uid: uid.to_string(),
      info,
    })
  }

  pub fn pick_group(&self, gid: &str, strict: bool) -> Result<Group> {
    let info = self.state.read().ok().and_then(|s| s.gl.get(gid).cloned());
    if strict && info.is_none() {
      return Err(PhiliaError::msg(format!("group {gid} not joined")));
    }
    Ok(Group {
      client: self.clone(),
      gid: gid.to_string(),
      info,
    })
  }

  pub fn pick_member(&self, gid: &str, uid: &str, strict: bool) -> Result<Member> {
    let info = self
      .state
      .read()
      .ok()
      .and_then(|s| s.gml.get(gid).and_then(|m| m.get(uid).cloned()));
    if strict && info.is_none() {
      return Err(PhiliaError::msg(format!(
        "member {uid} not found in group {gid}"
      )));
    }
    Ok(Member {
      client: self.clone(),
      gid: gid.to_string(),
      uid: uid.to_string(),
      info,
    })
  }

  pub async fn send_private_msg(&self, uid: &str, content: &[OicqElement]) -> Result<MessageRet> {
    let ret = self.pick_friend(uid, false)?.send_msg(content).await?;
    if let Ok(mut st) = self.state.write() {
      st.stats.sent_msg_cnt += 1;
    }
    Ok(ret)
  }

  pub async fn send_group_msg(&self, gid: &str, content: &[OicqElement]) -> Result<MessageRet> {
    let ret = self.pick_group(gid, false)?.send_msg(content).await?;
    if let Ok(mut st) = self.state.write() {
      st.stats.sent_msg_cnt += 1;
    }
    Ok(ret)
  }

  pub async fn delete_msg(&self, id: &str) -> Result<()> {
    self.api.del_msg(id).await
  }

  pub async fn get_msg(&self, id: &str) -> Result<OicqMessage> {
    let ev = self.api.get_msg(id).await?;
    Ok(OicqMessage::deserialize(&ev, &self.uin(), Some(self.api.as_ref())).await)
  }

  pub async fn get_forward_msg(&self, id: &str) -> Result<Vec<GroupMessage>> {
    let val = self
      .api
      .call_raw("getForwardMsg", json!({ "id": id }))
      .await?;
    let events: Vec<PhiliaEvent> =
      serde_json::from_value(val).map_err(|e| PhiliaError::msg(e.to_string()))?;
    let self_uin = self.uin();
    let mut out = Vec::with_capacity(events.len());
    for ev in events {
      out.push(GroupMessage::deserialize(&ev, &self_uin, Some(self.api.as_ref())).await);
    }
    Ok(out)
  }

  /// Fetch roaming stamps. `refresh` matches `no_cache` directly (not inverted).
  pub async fn get_roaming_stamp(&self, no_cache: bool) -> Result<Value> {
    self
      .api
      .call_raw("getRoamingStamp", json!({ "refresh": no_cache }))
      .await
  }

  pub async fn set_nickname(&self, name: &str) -> Result<()> {
    self.api.set_self_info(json!({ "name": name })).await
  }

  pub async fn set_avatar(&self, avatar: &str) -> Result<()> {
    self.api.set_self_info(json!({ "avatar": avatar })).await
  }

  pub async fn set_description(&self, description: &str) -> Result<()> {
    self
      .api
      .set_self_info(json!({ "description": description }))
      .await
  }

  /// Return the last processed event sequence number for this client.
  pub fn last_seq(&self) -> Option<u64> {
    self.state.read().ok().and_then(|s| s.last_seq)
  }

  /// Return the sequence cursor to pass as `resume_from_seq` on reconnect.
  pub fn resume_from_seq(&self) -> Option<u64> {
    self.last_seq()
  }

  fn unsupported_raw_packet_err(method: &str) -> PhiliaError {
    PhiliaError::new(
      "UnsupportedError",
      format!("{method} is not supported on non-ICQQ backends (code 1404)"),
    )
    .with_detail(json!({ "code": 1404, "method": method }))
  }

  pub async fn send_oidb(&self, _cmd: &str, _body: &[u8]) -> Result<Vec<u8>> {
    Err(Self::unsupported_raw_packet_err("send_oidb"))
  }

  pub async fn write_uni(&self, _cmd: &str, _body: &[u8]) -> Result<()> {
    Err(Self::unsupported_raw_packet_err("write_uni"))
  }

  pub async fn send_packet(&self, _cmd: &str, _body: &[u8]) -> Result<Vec<u8>> {
    Err(Self::unsupported_raw_packet_err("send_packet"))
  }

  pub async fn send_uni(&self, _cmd: &str, _body: &[u8]) -> Result<()> {
    Err(Self::unsupported_raw_packet_err("send_uni"))
  }

  pub async fn send_oidb_svc_trpc_tcp(&self, _cmd: &str, _body: &[u8]) -> Result<Vec<u8>> {
    Err(Self::unsupported_raw_packet_err("send_oidb_svc_trpc_tcp"))
  }

  /// Subscribe to an ICQQ event key with bubbling support.
  pub fn on<F>(&self, key: impl Into<String>, handler: F)
  where
    F: Fn(&OicqEvent) + Send + Sync + 'static,
  {
    self.emitter.on(key, handler);
  }

  /// Convert and dispatch a `PhiliaEvent` through the bubbling emitter.
  /// Deduplicates events whose `seq <= last_seq`.
  pub async fn dispatch_philia_event(&self, event: &PhiliaEvent) -> Option<OicqEvent> {
    if let Some(seq) = event.seq
      && let Ok(mut st) = self.state.write()
    {
      if st.last_seq.is_some_and(|prev| seq <= prev) {
        return None;
      }
      st.last_seq = Some(seq);
    }
    let oicq = from_philia_event(event, &self.uin(), Some(self.api.as_ref())).await?;
    if matches!(
      oicq,
      OicqEvent::PrivateMessage(_) | OicqEvent::GroupMessage(_)
    ) && let Ok(mut st) = self.state.write()
    {
      st.stats.recv_msg_cnt += 1;
    }
    self.emitter.emit(&oicq);
    Some(oicq)
  }
}
