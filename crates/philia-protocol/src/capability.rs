use std::sync::OnceLock;

use regex::{Regex, RegexBuilder};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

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

pub const MAX_INTERIM_PATTERNS: usize = 32;
pub const MAX_INTERIM_PATTERN_LEN: usize = 256;
pub const MAX_INTERIM_REGEX_SIZE_BYTES: usize = 128 * 1024;
pub const MAX_INTERIM_DFA_SIZE_BYTES: usize = 256 * 1024;
pub const MAX_INTERIM_UTF16_UNITS: usize = 60;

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
  #[serde(default)]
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

/// Normalize polymorphic `sendMsg` `data` into a canonical `MessageSegment[]` JSON array,
/// matching TypeScript `normalizeCapturedMessage` semantics (including converting raw string
/// elements inside mixed arrays into `{"type": "text", "data": ...}`).
pub fn normalize_captured_segments(raw_data: &Value) -> Value {
  match raw_data {
    Value::String(s) => json!([{ "type": "text", "data": s }]),
    Value::Object(obj) => Value::Array(vec![Value::Object(obj.clone())]),
    Value::Array(arr) => Value::Array(
      arr
        .iter()
        .map(|item| match item {
          Value::String(s) => json!({ "type": "text", "data": s }),
          other => other.clone(),
        })
        .collect(),
    ),
    _ => Value::Array(Vec::new()),
  }
}

fn build_interim_regex(pattern: &str) -> Option<Regex> {
  if pattern.trim().is_empty() || pattern.len() > MAX_INTERIM_PATTERN_LEN {
    return None;
  }
  RegexBuilder::new(pattern)
    .case_insensitive(true)
    .size_limit(MAX_INTERIM_REGEX_SIZE_BYTES)
    .dfa_size_limit(MAX_INTERIM_DFA_SIZE_BYTES)
    .build()
    .ok()
}

fn default_interim_matchers() -> &'static [Regex] {
  static MATCHERS: OnceLock<Vec<Regex>> = OnceLock::new();
  MATCHERS
    .get_or_init(|| {
      DEFAULT_INTERIM_PATTERNS
        .iter()
        .filter_map(|p| build_interim_regex(p))
        .collect()
    })
    .as_slice()
}

pub fn compile_interim_matchers(patterns: Option<&[String]>) -> Vec<Regex> {
  match patterns {
    Some(list) if !list.is_empty() => list
      .iter()
      .take(MAX_INTERIM_PATTERNS)
      .filter_map(|p| build_interim_regex(p))
      .collect(),
    _ => default_interim_matchers().to_vec(),
  }
}

fn has_non_text_media(arr: &[Value]) -> bool {
  for seg in arr {
    if seg.is_string() {
      continue;
    }
    let Some(obj) = seg.as_object() else {
      return true;
    };
    let Some(seg_type) = obj.get("type").and_then(Value::as_str) else {
      return true;
    };
    if !matches!(seg_type, "text" | "at" | "mention" | "reply") {
      return true;
    }
  }
  false
}

fn append_bounded_utf16(
  out: &mut String,
  seen_non_ws: &mut bool,
  non_leading_utf16: &mut usize,
  text: &str,
) -> bool {
  for ch in text.chars() {
    if !*seen_non_ws {
      if ch.is_whitespace() {
        continue;
      }
      *seen_non_ws = true;
    }
    *non_leading_utf16 += ch.len_utf16();
    if *non_leading_utf16 > MAX_INTERIM_UTF16_UNITS && !ch.is_whitespace() {
      return false;
    }
    if out.len() < MAX_INTERIM_UTF16_UNITS * 4 + 64 {
      out.push(ch);
    }
  }
  true
}

fn collect_plain_text(
  arr: &[Value],
  out: &mut String,
  seen_non_ws: &mut bool,
  non_leading_utf16: &mut usize,
  depth: usize,
) -> bool {
  if depth > 4 {
    return true;
  }
  for seg in arr {
    if let Some(s) = seg.as_str() {
      if !append_bounded_utf16(out, seen_non_ws, non_leading_utf16, s) {
        return false;
      }
      continue;
    }
    let Some(obj) = seg.as_object() else {
      continue;
    };
    let seg_type = obj.get("type").and_then(Value::as_str).unwrap_or("");
    if seg_type == "text" {
      if let Some(d) = obj.get("data").and_then(Value::as_str)
        && !append_bounded_utf16(out, seen_non_ws, non_leading_utf16, d)
      {
        return false;
      }
    } else if let Some(nested) = obj.get("message").and_then(Value::as_array)
      && !collect_plain_text(nested, out, seen_non_ws, non_leading_utf16, depth + 1)
    {
      return false;
    }
  }
  true
}

fn matches_interim_text(text: &str, matchers: &[Regex]) -> bool {
  let trimmed = text.trim();
  !trimmed.is_empty()
    && trimmed.encode_utf16().count() <= MAX_INTERIM_UTF16_UNITS
    && matchers.iter().any(|re| re.is_match(trimmed))
}

pub fn is_interim_reply_value(kind: &str, segments: &Value, matchers: &[Regex]) -> bool {
  if kind == "sendMultiMsg" || matchers.is_empty() {
    return false;
  }
  if let Some(s) = segments.as_str() {
    return matches_interim_text(s, matchers);
  }
  let single;
  let arr = if let Some(a) = segments.as_array() {
    a.as_slice()
  } else if segments.is_object() {
    single = [segments.clone()];
    &single
  } else {
    return false;
  };

  if has_non_text_media(arr) {
    return false;
  }
  let mut text = String::new();
  let mut seen_non_ws = false;
  let mut non_leading_utf16 = 0usize;
  if !collect_plain_text(arr, &mut text, &mut seen_non_ws, &mut non_leading_utf16, 0) {
    return false;
  }
  matches_interim_text(&text, matchers)
}
