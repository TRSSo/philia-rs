use async_trait::async_trait;
use philia_util::{ModeMatch, PhiliaError, Result, StringOrList};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct SelfInfo {
    pub id: String,
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub avatar: Option<String>,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct UserInfo {
    pub id: String,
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
    pub id: String,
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

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct GroupMemberInfo {
    pub id: String,
    pub name: String,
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
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mute_time: Option<i64>,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct VersionDetail {
    pub id: String,
    pub name: String,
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
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SendMsgResponse {
    pub id: String,
    pub time: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub file_id: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub raw: Option<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ForwardNode {
    pub message: Vec<MessageSegment>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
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
    #[serde(rename = "type")]
    pub reaction_type: String,
    pub id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct PhiliaEvent {
    pub id: String,
    #[serde(rename = "type")]
    pub event_type: String,
    pub scene: String,
    pub time: i64,
    pub user: UserInfo,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub member: Option<GroupMemberInfo>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub group: Option<GroupInfo>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<Vec<MessageSegment>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub is_self: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub is_self_target: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub state: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target: Option<UserInfo>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub operator: Option<GroupMemberInfo>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub invitor: Option<GroupMemberInfo>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub file: Option<FileSegment>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reaction: Option<MessageReactionData>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub change: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub raw: Option<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct GroupAnnouncement {
    pub id: String,
    pub time: i64,
    pub gid: String,
    pub uid: String,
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
    async fn send_msg_forward(
        &self,
        _scene: &str,
        _id: &str,
        _mid: &str,
    ) -> Result<SendMsgResponse> {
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
