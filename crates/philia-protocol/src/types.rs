use async_trait::async_trait;
use philia_util::{ModeMatch, PhiliaError, Result, StringOrList};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::{Map, Value, json};

pub fn parse_unix_timestamp_value(val: &Value) -> std::result::Result<i64, String> {
  if let Some(i) = val.as_i64() {
    return Ok(i);
  }
  if let Some(u) = val.as_u64() {
    return i64::try_from(u).map_err(|_| format!("timestamp out of range: {u}"));
  }
  if let Some(f) = val.as_f64() {
    if f.is_finite() {
      return Ok(f.floor() as i64);
    }
    return Err(format!("non-finite timestamp: {f}"));
  }
  if let Some(s) = val.as_str() {
    let trimmed = s.trim();
    if let Ok(i) = trimmed.parse::<i64>() {
      return Ok(i);
    }
    if let Ok(f) = trimmed.parse::<f64>()
      && f.is_finite()
    {
      return Ok(f.floor() as i64);
    }
  }
  Err(format!("invalid timestamp value: {val}"))
}

pub fn deserialize_unix_timestamp<'de, D>(deserializer: D) -> std::result::Result<i64, D::Error>
where
  D: Deserializer<'de>,
{
  let val = Value::deserialize(deserializer)?;
  if val.is_null() {
    return Ok(0);
  }
  parse_unix_timestamp_value(&val).map_err(serde::de::Error::custom)
}

pub fn deserialize_opt_unix_timestamp<'de, D>(
  deserializer: D,
) -> std::result::Result<Option<i64>, D::Error>
where
  D: Deserializer<'de>,
{
  let opt = Option::<Value>::deserialize(deserializer)?;
  match opt {
    None | Some(Value::Null) => Ok(None),
    Some(val) => parse_unix_timestamp_value(&val)
      .map(Some)
      .map_err(serde::de::Error::custom),
  }
}

fn deserialize_string_or_number<'de, D>(deserializer: D) -> std::result::Result<String, D::Error>
where
  D: Deserializer<'de>,
{
  let opt = Option::<Value>::deserialize(deserializer)?;
  match opt {
    None | Some(Value::Null) => Ok(String::new()),
    Some(Value::String(s)) => Ok(s),
    Some(Value::Number(n)) => Ok(n.to_string()),
    Some(Value::Bool(b)) => Ok(b.to_string()),
    Some(other) => Err(serde::de::Error::custom(format!(
      "expected string or scalar id, got {other}"
    ))),
  }
}

/// Parse a Philia polymorphic `Message.Message` (`string | MessageSegment | (string | MessageSegment)[]`).
pub fn parse_message_segments(val: &Value) -> std::result::Result<Vec<MessageSegment>, String> {
  match val {
    Value::Null => Ok(Vec::new()),
    Value::String(s) => Ok(vec![MessageSegment::text(s.clone())]),
    Value::Object(_) => {
      let seg: MessageSegment =
        serde_json::from_value(val.clone()).map_err(|e| format!("invalid message segment: {e}"))?;
      Ok(vec![seg])
    }
    Value::Array(items) => {
      let mut out = Vec::with_capacity(items.len());
      for item in items {
        match item {
          Value::String(s) => out.push(MessageSegment::text(s.clone())),
          other => {
            let seg: MessageSegment = serde_json::from_value(other.clone())
              .map_err(|e| format!("invalid message segment in array: {e}"))?;
            out.push(seg);
          }
        }
      }
      Ok(out)
    }
    other => Err(format!(
      "expected message string, segment, or array; got {other}"
    )),
  }
}

pub fn deserialize_message_segments<'de, D>(
  deserializer: D,
) -> std::result::Result<Vec<MessageSegment>, D::Error>
where
  D: Deserializer<'de>,
{
  let val = Value::deserialize(deserializer)?;
  parse_message_segments(&val).map_err(serde::de::Error::custom)
}

pub fn deserialize_opt_message_segments<'de, D>(
  deserializer: D,
) -> std::result::Result<Option<Vec<MessageSegment>>, D::Error>
where
  D: Deserializer<'de>,
{
  let opt = Option::<Value>::deserialize(deserializer)?;
  match opt {
    None | Some(Value::Null) => Ok(None),
    Some(val) => parse_message_segments(&val)
      .map(Some)
      .map_err(serde::de::Error::custom),
  }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct SelfInfo {
  #[serde(default, deserialize_with = "deserialize_string_or_number")]
  pub id: String,
  #[serde(default)]
  pub name: String,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub avatar: Option<String>,
  #[serde(flatten)]
  pub extra: Map<String, Value>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct UserInfo {
  #[serde(default, deserialize_with = "deserialize_string_or_number")]
  pub id: String,
  #[serde(default)]
  pub name: String,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub avatar: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub remark: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub block: Option<bool>,
  #[serde(flatten)]
  pub extra: Map<String, Value>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct GroupInfo {
  #[serde(default, deserialize_with = "deserialize_string_or_number")]
  pub id: String,
  #[serde(default)]
  pub name: String,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub avatar: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub remark: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub whole_mute: Option<bool>,
  #[serde(flatten)]
  pub extra: Map<String, Value>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum MemberRole {
  Owner,
  Admin,
  Member,
}

impl MemberRole {
  pub fn as_str(self) -> &'static str {
    match self {
      Self::Owner => "owner",
      Self::Admin => "admin",
      Self::Member => "member",
    }
  }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct GroupMemberInfo {
  #[serde(default, deserialize_with = "deserialize_string_or_number")]
  pub id: String,
  #[serde(default)]
  pub name: String,
  #[serde(default)]
  pub card: String,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub avatar: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub remark: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub block: Option<bool>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub role: Option<MemberRole>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub title: Option<String>,
  #[serde(
    default,
    deserialize_with = "deserialize_opt_unix_timestamp",
    skip_serializing_if = "Option::is_none"
  )]
  pub mute_time: Option<i64>,
  #[serde(flatten)]
  pub extra: Map<String, Value>,
}

impl GroupMemberInfo {
  /// Convert to a [`UserInfo`] preserving `Contact.GroupMember` fields (`card`, `role`,
  /// `title`, `mute_time`) in `extra` for TypeScript `event.user` wire compatibility.
  pub fn to_user_info(&self) -> UserInfo {
    let mut extra = self.extra.clone();
    extra.insert("card".to_string(), Value::String(self.card.clone()));
    if let Some(role) = self.role {
      extra.insert("role".to_string(), Value::String(role.as_str().to_string()));
    }
    if let Some(ref title) = self.title {
      extra.insert("title".to_string(), Value::String(title.clone()));
    }
    if let Some(mute_time) = self.mute_time {
      extra.insert("mute_time".to_string(), json!(mute_time));
    }
    UserInfo {
      id: self.id.clone(),
      name: self.name.clone(),
      avatar: self.avatar.clone(),
      remark: self.remark.clone(),
      block: self.block,
      extra,
    }
  }

  /// Extract a [`GroupMemberInfo`] from a [`UserInfo`] when TypeScript `Contact.GroupMember`
  /// attributes (`card`, `role`, `title`, or `mute_time`) are present in `user.extra`.
  pub fn from_user_info(user: &UserInfo) -> Option<Self> {
    let has_member_attrs = user.extra.contains_key("card")
      || user.extra.contains_key("role")
      || user.extra.contains_key("title")
      || user.extra.contains_key("mute_time");
    if !has_member_attrs {
      return None;
    }
    let mut extra = user.extra.clone();
    let card = extra
      .remove("card")
      .and_then(|v| v.as_str().map(ToOwned::to_owned))
      .unwrap_or_default();
    let role = extra
      .remove("role")
      .and_then(|v| serde_json::from_value::<MemberRole>(v).ok());
    let title = extra
      .remove("title")
      .and_then(|v| v.as_str().map(ToOwned::to_owned));
    let mute_time = extra
      .remove("mute_time")
      .and_then(|v| parse_unix_timestamp_value(&v).ok());
    Some(Self {
      id: user.id.clone(),
      name: user.name.clone(),
      card,
      avatar: user.avatar.clone(),
      remark: user.remark.clone(),
      block: user.block,
      role,
      title,
      mute_time,
      extra,
    })
  }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct VersionDetail {
  #[serde(default)]
  pub id: String,
  #[serde(default)]
  pub name: String,
  #[serde(default)]
  pub version: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct VersionInfo {
  #[serde(rename = "impl", alias = "impl_info")]
  pub impl_info: VersionDetail,
  pub proto: VersionDetail,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum FileDataKind {
  Id,
  Binary,
  Url,
  Path,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct FileSegment {
  #[serde(default)]
  pub name: String,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub summary: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub size: Option<u64>,
  pub data: FileDataKind,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub id: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub binary: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub url: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub path: Option<String>,
}

impl FileSegment {
  pub fn from_url(name: impl Into<String>, url: impl Into<String>) -> Self {
    Self {
      name: name.into(),
      summary: None,
      size: None,
      data: FileDataKind::Url,
      id: None,
      binary: None,
      url: Some(url.into()),
      path: None,
    }
  }

  pub fn from_id(name: impl Into<String>, id: impl Into<String>) -> Self {
    Self {
      name: name.into(),
      summary: None,
      size: None,
      data: FileDataKind::Id,
      id: Some(id.into()),
      binary: None,
      url: None,
      path: None,
    }
  }

  pub fn from_path(name: impl Into<String>, path: impl Into<String>) -> Self {
    Self {
      name: name.into(),
      summary: None,
      size: None,
      data: FileDataKind::Path,
      id: None,
      binary: None,
      url: None,
      path: Some(path.into()),
    }
  }

  pub fn from_binary(name: impl Into<String>, binary: impl Into<String>) -> Self {
    Self {
      name: name.into(),
      summary: None,
      size: None,
      data: FileDataKind::Binary,
      id: None,
      binary: Some(binary.into()),
      url: None,
      path: None,
    }
  }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ButtonItem {
  pub text: String,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub clicked_text: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub permission: Option<StringOrList>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub link: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub input: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub send: Option<bool>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub callback: Option<String>,
  #[serde(flatten)]
  pub extra: Map<String, Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum MessageSegment {
  Text {
    data: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    markdown: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    url: Option<String>,
  },
  Mention {
    data: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<String>,
  },
  Reply {
    data: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    summary: Option<String>,
  },
  File(FileSegment),
  Image(FileSegment),
  Voice(FileSegment),
  Audio(FileSegment),
  Video(FileSegment),
  Forward {
    data: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    nodes: Option<Vec<ForwardNode>>,
  },
  Button {
    data: Vec<Vec<ButtonItem>>,
  },
  Extend {
    extend: String,
    data: Value,
  },
  Platform {
    #[serde(flatten)]
    matcher: ModeMatch,
    data: Value,
  },
}

impl MessageSegment {
  pub fn text(s: impl Into<String>) -> Self {
    Self::Text {
      data: s.into(),
      markdown: None,
      url: None,
    }
  }

  pub fn mention_user(id: impl Into<String>, name: Option<String>) -> Self {
    Self::Mention {
      data: "user".into(),
      id: Some(id.into()),
      name,
    }
  }

  pub fn mention_all() -> Self {
    Self::Mention {
      data: "all".into(),
      id: None,
      name: None,
    }
  }

  pub fn reply(id: impl Into<String>, summary: Option<String>) -> Self {
    Self::Reply {
      data: id.into(),
      summary,
    }
  }

  pub fn forward_id(id: impl Into<String>) -> Self {
    Self::Forward {
      data: "id".into(),
      id: Some(id.into()),
      nodes: None,
    }
  }

  pub fn forward_nodes(nodes: Vec<ForwardNode>) -> Self {
    Self::Forward {
      data: "nodes".into(),
      id: None,
      nodes: Some(nodes),
    }
  }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SendMsgResponse {
  #[serde(default, deserialize_with = "deserialize_string_or_number")]
  pub id: String,
  #[serde(default, deserialize_with = "deserialize_unix_timestamp")]
  pub time: i64,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub file_id: Option<Vec<String>>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub raw: Option<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ForwardNode {
  #[serde(deserialize_with = "deserialize_message_segments")]
  pub message: Vec<MessageSegment>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub summary: Option<String>,
  #[serde(
    default,
    deserialize_with = "deserialize_opt_unix_timestamp",
    skip_serializing_if = "Option::is_none"
  )]
  pub time: Option<i64>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub user: Option<UserInfo>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub group: Option<GroupInfo>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct EventSubscription {
  #[serde(rename = "type")]
  pub event_type: String,
  pub handle: String,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub scene: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub uid: Option<ModeMatch>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub gid: Option<ModeMatch>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct MessageReactionData {
  #[serde(default, rename = "type")]
  pub reaction_type: String,
  #[serde(default, deserialize_with = "deserialize_string_or_number")]
  pub id: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PhiliaEvent {
  pub id: String,
  pub event_type: String,
  pub scene: String,
  pub time: i64,
  pub user: UserInfo,
  pub member: Option<GroupMemberInfo>,
  pub group: Option<GroupInfo>,
  pub message: Option<Vec<MessageSegment>>,
  pub summary: Option<String>,
  pub is_self: Option<bool>,
  pub is_self_target: Option<bool>,
  pub message_id: Option<String>,
  pub reason: Option<String>,
  pub state: Option<String>,
  pub target: Option<UserInfo>,
  pub operator: Option<GroupMemberInfo>,
  pub invitor: Option<GroupMemberInfo>,
  pub file: Option<FileSegment>,
  pub reaction: Option<MessageReactionData>,
  pub change: Option<Value>,
  pub raw: Option<Value>,
  pub seq: Option<u64>,
}

impl PhiliaEvent {
  /// Return the sender's non-empty group card if available on `member.card` or `user.extra["card"]`.
  pub fn sender_card(&self) -> Option<&str> {
    if let Some(card) = self
      .member
      .as_ref()
      .map(|m| m.card.as_str())
      .filter(|s| !s.is_empty())
    {
      return Some(card);
    }
    self
      .user
      .extra
      .get("card")
      .and_then(Value::as_str)
      .filter(|s| !s.is_empty())
  }

  /// Return the preferred sender display name (`card` > `user.name` > `user.id`).
  pub fn display_sender_name(&self) -> &str {
    if let Some(card) = self.sender_card() {
      card
    } else if !self.user.name.is_empty() {
      &self.user.name
    } else {
      &self.user.id
    }
  }
}

#[derive(Serialize, Deserialize)]
struct WirePhiliaEvent {
  #[serde(default, deserialize_with = "deserialize_string_or_number")]
  id: String,
  #[serde(rename = "type")]
  event_type: String,
  scene: String,
  #[serde(default, deserialize_with = "deserialize_unix_timestamp")]
  time: i64,
  #[serde(default)]
  user: UserInfo,
  #[serde(skip_serializing_if = "Option::is_none")]
  member: Option<GroupMemberInfo>,
  #[serde(skip_serializing_if = "Option::is_none")]
  group: Option<GroupInfo>,
  #[serde(
    default,
    deserialize_with = "deserialize_opt_message_segments",
    skip_serializing_if = "Option::is_none"
  )]
  message: Option<Vec<MessageSegment>>,
  #[serde(skip_serializing_if = "Option::is_none")]
  summary: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  is_self: Option<bool>,
  #[serde(skip_serializing_if = "Option::is_none")]
  is_self_target: Option<bool>,
  #[serde(skip_serializing_if = "Option::is_none")]
  message_id: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  reason: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  state: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  target: Option<UserInfo>,
  #[serde(skip_serializing_if = "Option::is_none")]
  operator: Option<GroupMemberInfo>,
  #[serde(skip_serializing_if = "Option::is_none")]
  invitor: Option<GroupMemberInfo>,
  #[serde(skip_serializing_if = "Option::is_none")]
  file: Option<FileSegment>,
  #[serde(
    default,
    rename = "data",
    alias = "reaction",
    skip_serializing_if = "Option::is_none"
  )]
  reaction: Option<MessageReactionData>,
  #[serde(skip_serializing_if = "Option::is_none")]
  change: Option<Value>,
  #[serde(skip_serializing_if = "Option::is_none")]
  raw: Option<Value>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  seq: Option<u64>,
}

impl Serialize for PhiliaEvent {
  fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
    let mut user = self.user.clone();
    if let Some(ref member) = self.member {
      user
        .extra
        .entry("card".to_string())
        .or_insert_with(|| Value::String(member.card.clone()));
      if let Some(role) = member.role {
        user
          .extra
          .entry("role".to_string())
          .or_insert_with(|| Value::String(role.as_str().to_string()));
      }
      if let Some(ref title) = member.title {
        user
          .extra
          .entry("title".to_string())
          .or_insert_with(|| Value::String(title.clone()));
      }
      if let Some(mute_time) = member.mute_time {
        user
          .extra
          .entry("mute_time".to_string())
          .or_insert_with(|| json!(mute_time));
      }
    }
    let wire = WirePhiliaEvent {
      id: self.id.clone(),
      event_type: self.event_type.clone(),
      scene: self.scene.clone(),
      time: self.time,
      user,
      member: self.member.clone(),
      group: self.group.clone(),
      message: self.message.clone(),
      summary: self.summary.clone(),
      is_self: self.is_self,
      is_self_target: self.is_self_target,
      message_id: self.message_id.clone(),
      reason: self.reason.clone(),
      state: self.state.clone(),
      target: self.target.clone(),
      operator: self.operator.clone(),
      invitor: self.invitor.clone(),
      file: self.file.clone(),
      reaction: self.reaction.clone(),
      change: self.change.clone(),
      raw: self.raw.clone(),
      seq: self.seq,
    };
    wire.serialize(serializer)
  }
}

impl<'de> Deserialize<'de> for PhiliaEvent {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
    let wire = WirePhiliaEvent::deserialize(deserializer)?;
    let member = wire
      .member
      .or_else(|| GroupMemberInfo::from_user_info(&wire.user));
    Ok(Self {
      id: wire.id,
      event_type: wire.event_type,
      scene: wire.scene,
      time: wire.time,
      user: wire.user,
      member,
      group: wire.group,
      message: wire.message,
      summary: wire.summary,
      is_self: wire.is_self,
      is_self_target: wire.is_self_target,
      message_id: wire.message_id,
      reason: wire.reason,
      state: wire.state,
      target: wire.target,
      operator: wire.operator,
      invitor: wire.invitor,
      file: wire.file,
      reaction: wire.reaction,
      change: wire.change,
      raw: wire.raw,
      seq: wire.seq,
    })
  }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct GroupAnnouncement {
  #[serde(default, deserialize_with = "deserialize_string_or_number")]
  pub id: String,
  #[serde(default, deserialize_with = "deserialize_unix_timestamp")]
  pub time: i64,
  #[serde(default, deserialize_with = "deserialize_string_or_number")]
  pub gid: String,
  #[serde(default, deserialize_with = "deserialize_string_or_number")]
  pub uid: String,
  #[serde(default)]
  pub content: String,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub image: Option<FileSegment>,
}

#[async_trait]
pub trait PhiliaApi: Send + Sync {
  async fn get_version(&self) -> Result<VersionInfo> {
    Err(PhiliaError::msg("unsupported: getVersion"))
  }
  async fn get_self_info(&self, _refresh: bool) -> Result<SelfInfo> {
    Err(PhiliaError::msg("unsupported: getSelfInfo"))
  }
  async fn set_self_info(&self, _data: Value) -> Result<()> {
    Err(PhiliaError::msg("unsupported: setSelfInfo"))
  }
  async fn get_user_info(&self, _id: &str, _refresh: bool) -> Result<UserInfo> {
    Err(PhiliaError::msg("unsupported: getUserInfo"))
  }
  async fn get_group_info(&self, _id: &str, _refresh: bool) -> Result<GroupInfo> {
    Err(PhiliaError::msg("unsupported: getGroupInfo"))
  }
  async fn get_group_member_info(
    &self,
    _gid: &str,
    _uid: &str,
    _refresh: bool,
  ) -> Result<GroupMemberInfo> {
    Err(PhiliaError::msg("unsupported: getGroupMemberInfo"))
  }
  async fn set_info(&self, _scene: &str, _id: &str, _data: Value) -> Result<()> {
    Err(PhiliaError::msg("unsupported: setInfo"))
  }
  async fn set_group_member_info(&self, _gid: &str, _uid: &str, _data: Value) -> Result<()> {
    Err(PhiliaError::msg("unsupported: setGroupMemberInfo"))
  }
  async fn del_user(&self, _id: &str, _block: bool) -> Result<()> {
    Err(PhiliaError::msg("unsupported: delUser"))
  }
  async fn del_group(&self, _id: &str, _block: bool, _dismiss: bool) -> Result<()> {
    Err(PhiliaError::msg("unsupported: delGroup"))
  }
  async fn del_group_member(&self, _gid: &str, _uid: &str, _block: bool) -> Result<()> {
    Err(PhiliaError::msg("unsupported: delGroupMember"))
  }
  async fn send_msg(
    &self,
    _scene: &str,
    _id: &str,
    _data: Vec<MessageSegment>,
  ) -> Result<SendMsgResponse> {
    Err(PhiliaError::msg("unsupported: sendMsg"))
  }
  async fn send_multi_msg(
    &self,
    _scene: &str,
    _id: &str,
    _data: Vec<ForwardNode>,
  ) -> Result<Vec<SendMsgResponse>> {
    Err(PhiliaError::msg("unsupported: sendMultiMsg"))
  }
  async fn get_msg(&self, _id: &str) -> Result<PhiliaEvent> {
    Err(PhiliaError::msg("unsupported: getMsg"))
  }
  async fn del_msg(&self, _id: &str) -> Result<()> {
    Err(PhiliaError::msg("unsupported: delMsg"))
  }
  async fn send_msg_forward(&self, _scene: &str, _id: &str, _mid: &str) -> Result<SendMsgResponse> {
    Err(PhiliaError::msg("unsupported: sendMsgForward"))
  }
  async fn get_file(&self, _id: &str) -> Result<FileSegment> {
    Err(PhiliaError::msg("unsupported: getFile"))
  }
  async fn get_chat_history(
    &self,
    _history_type: &str,
    _id: &str,
    _count: Option<usize>,
    _newer: bool,
  ) -> Result<Vec<PhiliaEvent>> {
    Err(PhiliaError::msg("unsupported: getChatHistory"))
  }
  async fn get_user_list(&self, _refresh: bool) -> Result<Vec<String>> {
    Err(PhiliaError::msg("unsupported: getUserList"))
  }
  async fn get_user_array(&self, _refresh: bool) -> Result<Vec<UserInfo>> {
    Err(PhiliaError::msg("unsupported: getUserArray"))
  }
  async fn get_group_list(&self, _refresh: bool) -> Result<Vec<String>> {
    Err(PhiliaError::msg("unsupported: getGroupList"))
  }
  async fn get_group_array(&self, _refresh: bool) -> Result<Vec<GroupInfo>> {
    Err(PhiliaError::msg("unsupported: getGroupArray"))
  }
  async fn get_group_member_list(&self, _gid: &str, _refresh: bool) -> Result<Vec<String>> {
    Err(PhiliaError::msg("unsupported: getGroupMemberList"))
  }
  async fn get_group_member_array(
    &self,
    _gid: &str,
    _refresh: bool,
  ) -> Result<Vec<GroupMemberInfo>> {
    Err(PhiliaError::msg("unsupported: getGroupMemberArray"))
  }
  async fn get_request_array(
    &self,
    _scene: Option<&str>,
    _count: Option<usize>,
  ) -> Result<Vec<PhiliaEvent>> {
    Err(PhiliaError::msg("unsupported: getRequestArray"))
  }
  async fn set_request(
    &self,
    _id: &str,
    _result: bool,
    _reason: Option<&str>,
    _block: bool,
  ) -> Result<()> {
    Err(PhiliaError::msg("unsupported: setRequest"))
  }
  async fn upload_cache_file(&self, _file: &str) -> Result<String> {
    Err(PhiliaError::msg("unsupported: uploadCacheFile"))
  }
  async fn clear_cache(&self) -> Result<()> {
    Err(PhiliaError::msg("unsupported: clearCache"))
  }
  async fn call_raw(&self, method: &str, _params: Value) -> Result<Value> {
    Err(PhiliaError::msg(format!("unsupported: {method}")))
  }
}
