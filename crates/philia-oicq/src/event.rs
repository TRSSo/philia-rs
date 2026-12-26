//! OICQ / ICQQ event definitions, multi-level bubbling key generator, and emitter.

use crate::message::{GroupMessage, PrivateMessage, extract_rand, extract_seq};
use philia_protocol::{PhiliaApi, PhiliaEvent};
use philia_util::Result;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::{Arc, RwLock};

/// Friend add request event.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct FriendRequestEvent {
  pub user_id: String,
  pub nickname: String,
  pub flag: String,
  pub seq: i64,
  pub time: i64,
  pub comment: String,
}

impl FriendRequestEvent {
  pub async fn approve(&self, api: &dyn PhiliaApi, yes: bool) -> Result<bool> {
    api.set_request(&self.flag, yes, None, false).await?;
    Ok(true)
  }
}

/// Group add / invite request event.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct GroupRequestEvent {
  pub sub_type: String,
  pub user_id: String,
  pub nickname: String,
  pub flag: String,
  pub seq: i64,
  pub time: i64,
  pub group_id: String,
  pub group_name: String,
  pub comment: String,
}

impl GroupRequestEvent {
  pub async fn approve(&self, api: &dyn PhiliaApi, yes: bool) -> Result<bool> {
    api.set_request(&self.flag, yes, None, false).await?;
    Ok(true)
  }
}

/// Friend message recall event.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct FriendRecallEvent {
  pub user_id: String,
  pub operator_id: String,
  pub message_id: String,
  pub seq: i64,
  pub rand: i64,
  pub time: i64,
}

/// Group message recall event.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct GroupRecallEvent {
  pub group_id: String,
  pub user_id: String,
  pub operator_id: String,
  pub message_id: String,
  pub seq: i64,
  pub rand: i64,
  pub time: i64,
}

/// Friend poke notice event.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct FriendPokeEvent {
  pub user_id: String,
  pub operator_id: String,
  pub target_id: String,
  pub action: String,
  pub suffix: String,
}

/// Group poke notice event.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct GroupPokeEvent {
  pub group_id: String,
  pub user_id: String,
  pub operator_id: String,
  pub target_id: String,
  pub action: String,
  pub suffix: String,
}

/// Group member increase event.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct GroupMemberIncreaseEvent {
  pub group_id: String,
  pub user_id: String,
  pub nickname: String,
}

/// Group member decrease event.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct GroupMemberDecreaseEvent {
  pub group_id: String,
  pub user_id: String,
  pub operator_id: String,
  pub dismiss: bool,
}

/// Group admin role change event.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct GroupAdminEvent {
  pub group_id: String,
  pub user_id: String,
  pub set: bool,
}

/// Group member mute / ban event.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct GroupMuteEvent {
  pub group_id: String,
  pub user_id: String,
  pub operator_id: String,
  pub duration: i64,
}

/// Friend file upload notice event.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct FriendFileEvent {
  pub user_id: String,
  pub file_id: String,
  pub name: String,
  pub url: String,
  pub size: Option<u64>,
}

/// Group file upload notice event.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct GroupFileEvent {
  pub group_id: String,
  pub user_id: String,
  pub file_id: String,
  pub name: String,
  pub url: String,
  pub size: Option<u64>,
}

/// Group essence message add/del notice event.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct GroupEssenceEvent {
  pub group_id: String,
  pub user_id: String,
  pub operator_id: String,
  pub message_id: String,
  pub set: bool,
}

/// Message reaction add/del notice event (friend or group).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct MessageReactionEvent {
  pub group_id: Option<String>,
  pub user_id: String,
  pub message_id: String,
  pub reaction_id: String,
  pub set: bool,
}

/// Group info change notice event.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct GroupInfoChangeEvent {
  pub group_id: String,
  pub user_id: String,
  pub change: Option<serde_json::Value>,
}

/// Group member info change notice event.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct GroupMemberInfoChangeEvent {
  pub group_id: String,
  pub user_id: String,
  pub change: Option<serde_json::Value>,
}

/// System event payload for online / offline / error notifications.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SystemEvent {
  pub key: String,
  pub message: String,
}

/// Unified OICQ event enum covering messages, requests, notices, and system events.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum OicqEvent {
  PrivateMessage(PrivateMessage),
  GroupMessage(GroupMessage),
  FriendRequest(FriendRequestEvent),
  GroupRequest(GroupRequestEvent),
  FriendRecall(FriendRecallEvent),
  GroupRecall(GroupRecallEvent),
  FriendPoke(FriendPokeEvent),
  GroupPoke(GroupPokeEvent),
  FriendFile(FriendFileEvent),
  GroupFile(GroupFileEvent),
  GroupEssence(GroupEssenceEvent),
  FriendReaction(MessageReactionEvent),
  GroupReaction(MessageReactionEvent),
  GroupInfoChange(GroupInfoChangeEvent),
  GroupMemberInfoChange(GroupMemberInfoChangeEvent),
  GroupMemberIncrease(GroupMemberIncreaseEvent),
  GroupMemberDecrease(GroupMemberDecreaseEvent),
  GroupAdmin(GroupAdminEvent),
  GroupMute(GroupMuteEvent),
  System(SystemEvent),
}

impl OicqEvent {
  /// Returns the most specific ICQQ event key for this event.
  pub fn primary_key(&self) -> String {
    match self {
      Self::PrivateMessage(m) => format!("message.private.{}", m.sub_type),
      Self::GroupMessage(m) => format!("message.group.{}", m.sub_type),
      Self::FriendRequest(_) => "request.friend.add".to_string(),
      Self::GroupRequest(r) => format!("request.group.{}", r.sub_type),
      Self::FriendRecall(_) => "notice.friend.recall".to_string(),
      Self::GroupRecall(_) => "notice.group.recall".to_string(),
      Self::FriendPoke(_) => "notice.friend.poke".to_string(),
      Self::GroupPoke(_) => "notice.group.poke".to_string(),
      Self::FriendFile(_) => "notice.friend.file".to_string(),
      Self::GroupFile(_) => "notice.group.file".to_string(),
      Self::GroupEssence(_) => "notice.group.essence".to_string(),
      Self::FriendReaction(_) => "notice.friend.reaction".to_string(),
      Self::GroupReaction(_) => "notice.group.reaction".to_string(),
      Self::GroupInfoChange(_) => "notice.group.info".to_string(),
      Self::GroupMemberInfoChange(_) => "notice.group.member_info".to_string(),
      Self::GroupMemberIncrease(_) => "notice.group.increase".to_string(),
      Self::GroupMemberDecrease(_) => "notice.group.decrease".to_string(),
      Self::GroupAdmin(_) => "notice.group.admin".to_string(),
      Self::GroupMute(_) => "notice.group.ban".to_string(),
      Self::System(s) => s.key.clone(),
    }
  }
}

/// Generate the full bubbling chain of ICQQ event keys (most specific to most general).
///
/// Example: `message.group.normal` -> `["message.group.normal", "message.group", "message"]`.
pub fn event_keys(event: &OicqEvent) -> Vec<String> {
  let mut name = event.primary_key();
  let mut keys = Vec::new();
  loop {
    keys.push(name.clone());
    match name.rfind('.') {
      Some(idx) => name.truncate(idx),
      None => break,
    }
  }
  keys
}

/// Convert a `PhiliaEvent` into an `OicqEvent` when the `(event_type, scene)` pair is supported.
pub async fn from_philia_event(
  event: &PhiliaEvent,
  self_uin: &str,
  api: Option<&dyn PhiliaApi>,
) -> Option<OicqEvent> {
  match (event.event_type.as_str(), event.scene.as_str()) {
    ("message", "user") => Some(OicqEvent::PrivateMessage(
      PrivateMessage::deserialize(event, self_uin, api).await,
    )),
    ("message", "group") => Some(OicqEvent::GroupMessage(
      GroupMessage::deserialize(event, self_uin, api).await,
    )),
    ("request", "user_add") => Some(OicqEvent::FriendRequest(FriendRequestEvent {
      user_id: event.user.id.clone(),
      nickname: event.user.name.clone(),
      flag: event.id.clone(),
      seq: extract_seq(event),
      time: event.time,
      comment: event.reason.clone().unwrap_or_default(),
    })),
    ("request", "group_add") => Some(OicqEvent::GroupRequest(GroupRequestEvent {
      sub_type: "add".to_string(),
      user_id: event.user.id.clone(),
      nickname: event.user.name.clone(),
      flag: event.id.clone(),
      seq: extract_seq(event),
      time: event.time,
      group_id: event
        .group
        .as_ref()
        .map(|g| g.id.clone())
        .unwrap_or_default(),
      group_name: event
        .group
        .as_ref()
        .map(|g| g.name.clone())
        .unwrap_or_default(),
      comment: event.reason.clone().unwrap_or_default(),
    })),
    ("request", "group_invite") => Some(OicqEvent::GroupRequest(GroupRequestEvent {
      sub_type: "invite".to_string(),
      user_id: event.user.id.clone(),
      nickname: event.user.name.clone(),
      flag: event.id.clone(),
      seq: extract_seq(event),
      time: event.time,
      group_id: event
        .group
        .as_ref()
        .map(|g| g.id.clone())
        .unwrap_or_default(),
      group_name: event
        .group
        .as_ref()
        .map(|g| g.name.clone())
        .unwrap_or_default(),
      comment: event.reason.clone().unwrap_or_default(),
    })),
    ("notice", "user_message_recall") => Some(OicqEvent::FriendRecall(FriendRecallEvent {
      user_id: event.user.id.clone(),
      operator_id: event.user.id.clone(),
      message_id: event.message_id.clone().unwrap_or_default(),
      seq: extract_seq(event),
      rand: extract_rand(event),
      time: event.time,
    })),
    ("notice", "group_message_recall") => {
      let target_id = event
        .target
        .as_ref()
        .map(|t| t.id.clone())
        .unwrap_or_else(|| event.user.id.clone());
      Some(OicqEvent::GroupRecall(GroupRecallEvent {
        group_id: event
          .group
          .as_ref()
          .map(|g| g.id.clone())
          .unwrap_or_default(),
        user_id: target_id,
        operator_id: event.user.id.clone(),
        message_id: event.message_id.clone().unwrap_or_default(),
        seq: extract_seq(event),
        rand: extract_rand(event),
        time: event.time,
      }))
    }
    ("notice", "user_poke") => {
      let action = event
        .raw
        .as_ref()
        .and_then(|r| r.get("action"))
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
      let suffix = event
        .raw
        .as_ref()
        .and_then(|r| r.get("suffix"))
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
      Some(OicqEvent::FriendPoke(FriendPokeEvent {
        user_id: event.user.id.clone(),
        operator_id: event.user.id.clone(),
        target_id: event.user.id.clone(),
        action,
        suffix,
      }))
    }
    ("notice", "group_poke") => {
      let target_id = event
        .target
        .as_ref()
        .map(|t| t.id.clone())
        .unwrap_or_else(|| event.user.id.clone());
      let action = event
        .raw
        .as_ref()
        .and_then(|r| r.get("action"))
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
      let suffix = event
        .raw
        .as_ref()
        .and_then(|r| r.get("suffix"))
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
      Some(OicqEvent::GroupPoke(GroupPokeEvent {
        group_id: event
          .group
          .as_ref()
          .map(|g| g.id.clone())
          .unwrap_or_default(),
        user_id: target_id.clone(),
        operator_id: event.user.id.clone(),
        target_id,
        action,
        suffix,
      }))
    }
    ("notice", "group_member_add") => {
      Some(OicqEvent::GroupMemberIncrease(GroupMemberIncreaseEvent {
        group_id: event
          .group
          .as_ref()
          .map(|g| g.id.clone())
          .unwrap_or_default(),
        user_id: event.user.id.clone(),
        nickname: event.user.name.clone(),
      }))
    }
    ("notice", "group_member_del") => {
      Some(OicqEvent::GroupMemberDecrease(GroupMemberDecreaseEvent {
        group_id: event
          .group
          .as_ref()
          .map(|g| g.id.clone())
          .unwrap_or_default(),
        user_id: event.user.id.clone(),
        operator_id: event
          .operator
          .as_ref()
          .map(|o| o.id.clone())
          .unwrap_or_else(|| event.user.id.clone()),
        dismiss: false,
      }))
    }
    ("notice", "group_admin") => {
      let set = event
        .raw
        .as_ref()
        .and_then(|r| r.get("set"))
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
      Some(OicqEvent::GroupAdmin(GroupAdminEvent {
        group_id: event
          .group
          .as_ref()
          .map(|g| g.id.clone())
          .unwrap_or_default(),
        user_id: event.user.id.clone(),
        set,
      }))
    }
    ("notice", "group_ban") | ("notice", "group_mute") => {
      let duration = event
        .raw
        .as_ref()
        .and_then(|r| r.get("duration"))
        .and_then(|v| v.as_i64())
        .unwrap_or(0);
      Some(OicqEvent::GroupMute(GroupMuteEvent {
        group_id: event
          .group
          .as_ref()
          .map(|g| g.id.clone())
          .unwrap_or_default(),
        user_id: event.user.id.clone(),
        operator_id: event
          .operator
          .as_ref()
          .map(|o| o.id.clone())
          .unwrap_or_default(),
        duration,
      }))
    }
    ("notice", "bot_offline") => {
      let reason = event
        .reason
        .clone()
        .or_else(|| event.summary.clone())
        .unwrap_or_default();
      let is_kickoff =
        event.state.as_deref() == Some("kickoff") || reason.to_lowercase().contains("kick");
      let key = if is_kickoff {
        "system.offline.kickoff".to_string()
      } else {
        "system.offline.network".to_string()
      };
      Some(OicqEvent::System(SystemEvent {
        key,
        message: reason,
      }))
    }
    ("notice", "user_file_upload") => {
      let file = event.file.as_ref();
      Some(OicqEvent::FriendFile(FriendFileEvent {
        user_id: event.user.id.clone(),
        file_id: file.and_then(|f| f.id.clone()).unwrap_or_default(),
        name: file.map(|f| f.name.clone()).unwrap_or_default(),
        url: file.and_then(|f| f.url.clone()).unwrap_or_default(),
        size: file.and_then(|f| f.size),
      }))
    }
    ("notice", "group_file_upload") => {
      let file = event.file.as_ref();
      Some(OicqEvent::GroupFile(GroupFileEvent {
        group_id: event
          .group
          .as_ref()
          .map(|g| g.id.clone())
          .unwrap_or_default(),
        user_id: event.user.id.clone(),
        file_id: file.and_then(|f| f.id.clone()).unwrap_or_default(),
        name: file.map(|f| f.name.clone()).unwrap_or_default(),
        url: file.and_then(|f| f.url.clone()).unwrap_or_default(),
        size: file.and_then(|f| f.size),
      }))
    }
    ("notice", "group_essence_message_add") | ("notice", "group_essence_message_del") => {
      let set = event.scene == "group_essence_message_add";
      let operator_id = event
        .operator
        .as_ref()
        .map(|o| o.id.clone())
        .unwrap_or_else(|| event.user.id.clone());
      Some(OicqEvent::GroupEssence(GroupEssenceEvent {
        group_id: event
          .group
          .as_ref()
          .map(|g| g.id.clone())
          .unwrap_or_default(),
        user_id: event
          .target
          .as_ref()
          .map(|t| t.id.clone())
          .unwrap_or_else(|| event.user.id.clone()),
        operator_id,
        message_id: event.message_id.clone().unwrap_or_default(),
        set,
      }))
    }
    ("notice", "user_message_reaction_add") | ("notice", "user_message_reaction_del") => {
      let set = event.scene == "user_message_reaction_add";
      let reaction_id = event
        .reaction
        .as_ref()
        .map(|r| r.id.clone())
        .unwrap_or_default();
      Some(OicqEvent::FriendReaction(MessageReactionEvent {
        group_id: None,
        user_id: event.user.id.clone(),
        message_id: event.message_id.clone().unwrap_or_default(),
        reaction_id,
        set,
      }))
    }
    ("notice", "group_message_reaction_add") | ("notice", "group_message_reaction_del") => {
      let set = event.scene == "group_message_reaction_add";
      let reaction_id = event
        .reaction
        .as_ref()
        .map(|r| r.id.clone())
        .unwrap_or_default();
      Some(OicqEvent::GroupReaction(MessageReactionEvent {
        group_id: event.group.as_ref().map(|g| g.id.clone()),
        user_id: event.user.id.clone(),
        message_id: event.message_id.clone().unwrap_or_default(),
        reaction_id,
        set,
      }))
    }
    ("notice", "group_info") => Some(OicqEvent::GroupInfoChange(GroupInfoChangeEvent {
      group_id: event
        .group
        .as_ref()
        .map(|g| g.id.clone())
        .unwrap_or_default(),
      user_id: event.user.id.clone(),
      change: event.change.clone(),
    })),
    ("notice", "group_member_info") => Some(OicqEvent::GroupMemberInfoChange(
      GroupMemberInfoChangeEvent {
        group_id: event
          .group
          .as_ref()
          .map(|g| g.id.clone())
          .unwrap_or_default(),
        user_id: event.user.id.clone(),
        change: event.change.clone(),
      },
    )),
    _ => None,
  }
}

type EventHandler = Arc<dyn Fn(&OicqEvent) + Send + Sync>;

/// Multi-level event emitter supporting ICQQ dot-delimited bubbling.
#[derive(Clone, Default)]
pub struct OicqEventEmitter {
  listeners: Arc<RwLock<HashMap<String, Vec<EventHandler>>>>,
}

impl OicqEventEmitter {
  pub fn new() -> Self {
    Self::default()
  }

  /// Subscribe to an event key (e.g. `"message.group.normal"`, `"message.group"`, `"message"`).
  pub fn on<F>(&self, key: impl Into<String>, handler: F)
  where
    F: Fn(&OicqEvent) + Send + Sync + 'static,
  {
    if let Ok(mut map) = self.listeners.write() {
      map.entry(key.into()).or_default().push(Arc::new(handler));
    }
  }

  /// Emit an event, invoking listeners along the full bubbling key chain.
  pub fn emit(&self, event: &OicqEvent) {
    let keys = event_keys(event);
    for key in keys {
      let handlers = self
        .listeners
        .read()
        .ok()
        .and_then(|map| map.get(&key).cloned());
      if let Some(list) = handlers {
        for handler in list {
          handler(event);
        }
      }
    }
  }
}
