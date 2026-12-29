use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::types::{GroupInfo, MessageSegment, UserInfo};

pub const DEFAULT_INTERIM_PATTERNS: &[&str] = &[
  "^正在",
  "处理中",
  "渲染中",
  "查询中",
  "获取中",
  "生成中",
  "请稍候",
  "请稍等",
];

pub const DESTRUCTIVE_CAPTURE_APIS: &[&str] = &[
  "delUser",
  "delGroup",
  "delGroupMember",
  "delMsg",
  "setInfo",
  "setGroupMemberInfo",
  "setSelfInfo",
  "setRequest",
  "delGroupAnnounce",
  "sendGroupAnnounce",
  "delGroupFSFile",
  "renameGroupFSFile",
  "moveGroupFSFile",
  "uploadGroupFSFile",
  "addGroupEssence",
  "delGroupEssence",
  "setGroupJoinType",
  "setMessageRate",
  "sendGroupUserInvite",
  "sendUserLike",
  "sendPoke",
  "writeUni",
  "sendOidb",
  "sendPacket",
  "sendUni",
  "sendOidbSvcTrpcTcp",
  "delRoamingStamp",
  "clearCache",
  "sendMsgForward",
  "setReaction",
  "delReaction",
];

pub fn is_destructive_capture_api(method: &str) -> bool {
  DESTRUCTIVE_CAPTURE_APIS.contains(&method)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum CapabilitySideEffects {
  #[default]
  ReadOnly,
  WriteLocal,
  ExternalIo,
  Destructive,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum CapabilityRole {
  #[default]
  Member,
  Admin,
  Owner,
  Master,
}

impl CapabilityRole {
  pub fn rank(self) -> u8 {
    match self {
      Self::Member => 0,
      Self::Admin => 1,
      Self::Owner => 2,
      Self::Master => 3,
    }
  }

  pub fn from_str_lossy(raw: Option<&str>) -> Self {
    match raw {
      Some("master") => Self::Master,
      Some("owner") => Self::Owner,
      Some("admin") => Self::Admin,
      _ => Self::Member,
    }
  }

  pub fn clamp(self, max_allowed: Self) -> Self {
    if self.rank() <= max_allowed.rank() {
      self
    } else {
      max_allowed
    }
  }

  pub fn meets(self, required: Self) -> bool {
    self.rank() >= required.rank()
  }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CapabilityDescriptor {
  pub id: String,
  #[serde(default = "default_version")]
  pub version: String,
  #[serde(default)]
  pub title: String,
  #[serde(default)]
  pub description: String,
  #[serde(default)]
  pub owner_app: String,
  #[serde(default = "empty_json_obj")]
  pub input_schema: Value,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub output_schema: Option<Value>,
  #[serde(default)]
  pub side_effects: CapabilitySideEffects,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub required_role: Option<CapabilityRole>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub timeout_ms: Option<u64>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub tags: Option<Vec<String>>,
}

fn default_version() -> String {
  "1.0.0".to_string()
}

fn empty_json_obj() -> Value {
  Value::Object(serde_json::Map::new())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InvocationContext {
  pub trace_id: String,
  pub caller_app: String,
  pub bot_id: String,
  pub scene: String,
  pub user_id: String,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub group_id: Option<String>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub user_role: Option<CapabilityRole>,
  pub deadline_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct CapabilityRegisterReq {
  #[serde(default)]
  pub capabilities: Vec<CapabilityDescriptor>,
  #[serde(default)]
  pub replace: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CapabilityRejectedItem {
  pub id: String,
  pub reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CapabilityRegisterRes {
  pub registered: Vec<String>,
  pub rejected: Vec<CapabilityRejectedItem>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct CapabilityUnregisterReq {
  #[serde(default)]
  pub ids: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CapabilityUnregisterRes {
  pub removed: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct CapabilityListReq {
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub owner_app: Option<String>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub tags: Option<Vec<String>>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub side_effects: Option<Vec<CapabilitySideEffects>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CapabilityListItem {
  #[serde(flatten)]
  pub descriptor: CapabilityDescriptor,
  pub session_id: String,
  pub online: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CapabilityListRes {
  pub capabilities: Vec<CapabilityListItem>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CapabilityInvokeReq {
  pub id: String,
  #[serde(default = "empty_json_obj")]
  pub args: Value,
  pub context: InvocationContext,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CapabilityErrorDetail {
  pub code: String,
  pub message: String,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub retryable: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CapabilityInvokeRes {
  pub ok: bool,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub result: Option<Value>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub error: Option<CapabilityErrorDetail>,
  pub duration_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct SandboxCaptureTiming {
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub initial_wait_ms: Option<u64>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub idle_settle_ms: Option<u64>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub max_total_ms: Option<u64>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub tombstone_ms: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct SandboxCaptureFilter {
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub interim_patterns: Option<Vec<String>>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub max_items: Option<usize>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub allow_forward: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SandboxCaptureEventPayload {
  pub scene: String,
  pub user: UserInfo,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub group: Option<GroupInfo>,
  #[serde(default)]
  pub message: Vec<MessageSegment>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub summary: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SandboxCaptureReq {
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub capture_id: Option<String>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub target_session_id: Option<String>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub target_app_name: Option<String>,
  pub event: SandboxCaptureEventPayload,
  pub context: InvocationContext,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub timing: Option<SandboxCaptureTiming>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub filter: Option<SandboxCaptureFilter>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CapturedReplyItem {
  pub kind: String,
  pub scene: String,
  pub target_id: String,
  pub segments: Value,
  pub interim: bool,
  pub captured_at_ms: u64,
  pub synthetic_message_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BlockedApiItem {
  pub method: String,
  pub reason: String,
  pub ts_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SandboxCaptureRes {
  pub capture_id: String,
  pub status: String,
  pub replies: Vec<CapturedReplyItem>,
  pub interim_suppressed: usize,
  pub blocked_apis: Vec<BlockedApiItem>,
  pub tombstone_until_ms: u64,
  pub elapsed_ms: u64,
}

pub fn compile_interim_matchers(patterns: Option<&[String]>) -> Vec<Regex> {
  let mut out = Vec::new();
  match patterns {
    Some(list) if !list.is_empty() => {
      for p in list {
        if let Ok(re) = Regex::new(&format!("(?i){p}")) {
          out.push(re);
        }
      }
    }
    _ => {
      for p in DEFAULT_INTERIM_PATTERNS {
        if let Ok(re) = Regex::new(&format!("(?i){p}")) {
          out.push(re);
        }
      }
    }
  }
  out
}

pub fn is_interim_reply_value(kind: &str, segments: &Value, matchers: &[Regex]) -> bool {
  if kind == "sendMultiMsg" {
    return false;
  }
  let Some(arr) = segments.as_array() else {
    if let Some(s) = segments.as_str() {
      let trimmed = s.trim();
      return !trimmed.is_empty()
        && trimmed.chars().count() <= 60
        && matchers.iter().any(|re| re.is_match(trimmed));
    }
    return false;
  };
  let mut text = String::new();
  for item in arr {
    if let Some(s) = item.as_str() {
      text.push_str(s);
      continue;
    }
    let Some(obj) = item.as_object() else {
      continue;
    };
    let seg_type = obj.get("type").and_then(Value::as_str).unwrap_or("");
    if !seg_type.is_empty()
      && seg_type != "text"
      && seg_type != "at"
      && seg_type != "mention"
      && seg_type != "reply"
    {
      return false;
    }
    if seg_type == "text"
      && let Some(d) = obj.get("data").and_then(Value::as_str)
    {
      text.push_str(d);
    }
  }
  let trimmed = text.trim();
  !trimmed.is_empty()
    && trimmed.chars().count() <= 60
    && matchers.iter().any(|re| re.is_match(trimmed))
}
