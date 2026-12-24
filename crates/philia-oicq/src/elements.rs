//! OICQ / ICQQ message elements, segment builders, and CQ code codecs.

use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64};
use philia_protocol::ButtonItem;
use philia_util::ModeMatch;
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::BTreeMap;
use std::sync::LazyLock;

static CQ_REGEX: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\[CQ:[^\]]+\]").expect("valid"));

/// Source payload for image, flash, record, video, and file elements.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(untagged)]
pub enum FileSource {
    /// Raw binary bytes.
    Bytes(Vec<u8>),
    /// Path, URL, or `base64://...` string.
    Str(String),
}

impl FileSource {
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::Str(s) => Some(s.as_str()),
            Self::Bytes(_) => None,
        }
    }

    pub fn is_empty(&self) -> bool {
        match self {
            Self::Str(s) => s.is_empty(),
            Self::Bytes(b) => b.is_empty(),
        }
    }
}

impl Default for FileSource {
    fn default() -> Self {
        Self::Str(String::new())
    }
}

impl From<&str> for FileSource {
    fn from(value: &str) -> Self {
        Self::Str(value.to_string())
    }
}

impl From<String> for FileSource {
    fn from(value: String) -> Self {
        Self::Str(value)
    }
}

impl From<Vec<u8>> for FileSource {
    fn from(value: Vec<u8>) -> Self {
        Self::Bytes(value)
    }
}

impl From<&[u8]> for FileSource {
    fn from(value: &[u8]) -> Self {
        Self::Bytes(value.to_vec())
    }
}

/// Optional markdown metadata config.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct MarkdownConfig {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unknown: Option<i64>,
    pub time: i64,
    pub token: String,
}

/// Button rendering metadata.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ButtonRenderData {
    pub label: String,
    pub visited_label: String,
    pub style: u8,
}

/// Button permission rules.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ButtonPermission {
    /// 0: specify users, 1: admin only, 2: everyone, 3: specify roles
    #[serde(rename = "type")]
    pub kind: u8,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub specify_user_ids: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub specify_role_ids: Option<Vec<String>>,
}

/// Button action payload.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ButtonAction {
    /// 0: link, 1: callback, 2: command input
    #[serde(rename = "type")]
    pub kind: u8,
    pub permission: ButtonPermission,
    pub data: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reply: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub enter: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub anchor: Option<u8>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub click_limit: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub at_bot_show_channel_list: Option<bool>,
    #[serde(default)]
    pub unsupport_tips: String,
}

/// A single QQBot-compatible interactive button.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct OicqButton {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    pub render_data: ButtonRenderData,
    pub action: ButtonAction,
}

/// A row of buttons inside `ButtonContent`.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ButtonRow {
    pub buttons: Vec<OicqButton>,
}

/// Structured button keyboard payload.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ButtonContent {
    pub appid: u64,
    pub rows: Vec<ButtonRow>,
}

/// A forwardable message node item.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Forwardable {
    pub user_id: String,
    pub message: Vec<OicqElement>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub nickname: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub time: Option<i64>,
}

/// All supported OICQ / ICQQ message elements.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum OicqElement {
    LongMsg {
        resid: String,
    },
    Text {
        text: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        markdown: Option<String>,
    },
    At {
        qq: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        text: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        dummy: Option<bool>,
    },
    Face {
        id: u32,
        #[serde(skip_serializing_if = "Option::is_none")]
        text: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        big: Option<bool>,
        #[serde(skip_serializing_if = "Option::is_none")]
        sticker_id: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        sticker_type: Option<u8>,
    },
    Sface {
        id: u32,
        #[serde(skip_serializing_if = "Option::is_none")]
        text: Option<String>,
    },
    Bface {
        file: String,
        text: String,
    },
    Mface {
        #[serde(skip_serializing_if = "Option::is_none")]
        id: Option<u32>,
        #[serde(skip_serializing_if = "Option::is_none")]
        emoji_id: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        text: Option<String>,
    },
    Rps {
        #[serde(skip_serializing_if = "Option::is_none")]
        id: Option<u32>,
    },
    Dice {
        #[serde(skip_serializing_if = "Option::is_none")]
        id: Option<u32>,
    },
    Image {
        file: FileSource,
        #[serde(skip_serializing_if = "Option::is_none")]
        cache: Option<bool>,
        #[serde(skip_serializing_if = "Option::is_none")]
        timeout: Option<u64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        url: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        asface: Option<bool>,
        #[serde(skip_serializing_if = "Option::is_none")]
        origin: Option<bool>,
        #[serde(skip_serializing_if = "Option::is_none")]
        summary: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        fid: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        file_id: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        md5: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        height: Option<u32>,
        #[serde(skip_serializing_if = "Option::is_none")]
        width: Option<u32>,
        #[serde(skip_serializing_if = "Option::is_none")]
        size: Option<u64>,
    },
    Flash {
        file: FileSource,
        #[serde(skip_serializing_if = "Option::is_none")]
        cache: Option<bool>,
        #[serde(skip_serializing_if = "Option::is_none")]
        timeout: Option<u64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        url: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        summary: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        fid: Option<String>,
    },
    Record {
        file: FileSource,
        #[serde(skip_serializing_if = "Option::is_none")]
        url: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        fid: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        md5: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        size: Option<u64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        seconds: Option<u32>,
        #[serde(skip_serializing_if = "Option::is_none")]
        transcoding: Option<bool>,
        #[serde(skip_serializing_if = "Option::is_none")]
        brief: Option<String>,
    },
    Video {
        file: FileSource,
        #[serde(skip_serializing_if = "Option::is_none")]
        name: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        fid: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        md5: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        size: Option<u64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        seconds: Option<u32>,
        #[serde(skip_serializing_if = "Option::is_none")]
        temp: Option<bool>,
    },
    File {
        file: FileSource,
        #[serde(skip_serializing_if = "Option::is_none")]
        name: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        fid: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        md5: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        size: Option<u64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        duration: Option<u64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        pid: Option<String>,
    },
    Reply {
        id: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        text: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        qq: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        time: Option<i64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        seq: Option<i64>,
    },
    Quote {
        user_id: String,
        message_id: String,
        time: i64,
        seq: i64,
        rand: i64,
        message: Vec<OicqElement>,
    },
    Forward {
        id: String,
    },
    Node {
        data: Vec<Forwardable>,
    },
    Xml {
        data: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        id: Option<i64>,
    },
    Json {
        data: Value,
    },
    Markdown {
        content: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        config: Option<MarkdownConfig>,
    },
    Button {
        #[serde(skip_serializing_if = "Option::is_none")]
        content: Option<ButtonContent>,
        #[serde(skip_serializing_if = "Option::is_none")]
        data: Option<Vec<Vec<ButtonItem>>>,
    },
    Poke {
        id: u32,
        #[serde(skip_serializing_if = "Option::is_none")]
        text: Option<String>,
    },
    Mirai {
        data: String,
    },
    Location {
        address: String,
        lat: f64,
        lng: f64,
        #[serde(skip_serializing_if = "Option::is_none")]
        name: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        id: Option<String>,
    },
    Share {
        url: String,
        title: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        content: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        image: Option<String>,
    },
    Music {
        id: String,
        platform: String,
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

impl OicqElement {
    /// Returns the OICQ element type name string used for `OICQ.<type>` extensions and CQ codes.
    pub fn elem_type(&self) -> &'static str {
        match self {
            Self::LongMsg { .. } => "long_msg",
            Self::Text { .. } => "text",
            Self::At { .. } => "at",
            Self::Face { .. } => "face",
            Self::Sface { .. } => "sface",
            Self::Bface { .. } => "bface",
            Self::Mface { .. } => "mface",
            Self::Rps { .. } => "rps",
            Self::Dice { .. } => "dice",
            Self::Image { .. } => "image",
            Self::Flash { .. } => "flash",
            Self::Record { .. } => "record",
            Self::Video { .. } => "video",
            Self::File { .. } => "file",
            Self::Reply { .. } => "reply",
            Self::Quote { .. } => "quote",
            Self::Forward { .. } => "forward",
            Self::Node { .. } => "node",
            Self::Xml { .. } => "xml",
            Self::Json { .. } => "json",
            Self::Markdown { .. } => "markdown",
            Self::Button { .. } => "button",
            Self::Poke { .. } => "poke",
            Self::Mirai { .. } => "mirai",
            Self::Location { .. } => "location",
            Self::Share { .. } => "share",
            Self::Music { .. } => "music",
            Self::Extend { .. } => "extend",
            Self::Platform { .. } => "platform",
        }
    }

    /// Returns true if this element maps to `MessageSegment::Extend { extend: "OICQ.<type>", .. }`.
    pub fn is_extend_type(&self) -> bool {
        matches!(
            self,
            Self::LongMsg { .. }
                | Self::Face { .. }
                | Self::Sface { .. }
                | Self::Bface { .. }
                | Self::Mface { .. }
                | Self::Dice { .. }
                | Self::Rps { .. }
                | Self::Flash { .. }
                | Self::Location { .. }
                | Self::Music { .. }
                | Self::Share { .. }
                | Self::Json { .. }
                | Self::Xml { .. }
                | Self::Poke { .. }
                | Self::Mirai { .. }
                | Self::Forward { .. }
        )
    }

    /// Render a single element to its CQ-code representation.
    pub fn to_cqcode(&self) -> String {
        if let Self::Text { text, .. } = self {
            return segment::escape_cq(text);
        }
        let elem_type = self.elem_type();
        let mut pairs: BTreeMap<String, String> = BTreeMap::new();
        if let Ok(Value::Object(obj)) = serde_json::to_value(self) {
            for (k, v) in obj {
                if k == "type" || v.is_null() {
                    continue;
                }
                let formatted = match v {
                    Value::String(s) => segment::escape_cq_inside(&s),
                    Value::Number(n) => n.to_string(),
                    Value::Bool(b) => b.to_string(),
                    other => segment::escape_cq_inside(&other.to_string()),
                };
                pairs.insert(k, formatted);
            }
        }
        if pairs.is_empty() {
            format!("[CQ:{elem_type}]")
        } else {
            let body = pairs
                .into_iter()
                .map(|(k, v)| format!("{k}={v}"))
                .collect::<Vec<_>>()
                .join(",");
            format!("[CQ:{elem_type},{body}]")
        }
    }
}

/// Helper to convert a `FileSource` into a `(data_kind, optional_bytes_base64, optional_str)`.
pub(crate) fn encode_bytes_base64(bytes: &[u8]) -> String {
    BASE64.encode(bytes)
}

/// Element constructor helpers mirroring ICQQ/Philia's `segment` namespace.
pub mod segment {
    use super::*;

    pub fn long_msg(resid: impl Into<String>) -> OicqElement {
        OicqElement::LongMsg {
            resid: resid.into(),
        }
    }

    pub fn text(text: impl Into<String>) -> OicqElement {
        OicqElement::Text {
            text: text.into(),
            markdown: None,
        }
    }

    pub fn text_with_markdown(text: impl Into<String>, markdown: impl Into<String>) -> OicqElement {
        OicqElement::Text {
            text: text.into(),
            markdown: Some(markdown.into()),
        }
    }

    pub fn at(qq: impl Into<String>) -> OicqElement {
        OicqElement::At {
            qq: qq.into(),
            text: None,
            dummy: None,
        }
    }

    pub fn at_with(
        qq: impl Into<String>,
        text: Option<String>,
        dummy: Option<bool>,
    ) -> OicqElement {
        OicqElement::At {
            qq: qq.into(),
            text,
            dummy,
        }
    }

    pub fn face(id: u32) -> OicqElement {
        OicqElement::Face {
            id,
            text: crate::face::face_name(id).map(str::to_string),
            big: Some(true),
            sticker_id: crate::face::face_meta(id)
                .and_then(|m| m.sticker_id)
                .map(str::to_string),
            sticker_type: crate::face::face_meta(id).and_then(|m| m.sticker_type),
        }
    }

    pub fn sface(id: u32, text: Option<String>) -> OicqElement {
        OicqElement::Sface { id, text }
    }

    pub fn bface(file: impl Into<String>, text: impl Into<String>) -> OicqElement {
        OicqElement::Bface {
            file: file.into(),
            text: text.into(),
        }
    }

    pub fn mface(id: Option<u32>, emoji_id: Option<String>, text: Option<String>) -> OicqElement {
        OicqElement::Mface { id, emoji_id, text }
    }

    pub fn rps(id: Option<u32>) -> OicqElement {
        OicqElement::Rps { id }
    }

    pub fn dice(id: Option<u32>) -> OicqElement {
        OicqElement::Dice { id }
    }

    pub fn image(file: impl Into<FileSource>) -> OicqElement {
        OicqElement::Image {
            file: file.into(),
            cache: None,
            timeout: None,
            url: None,
            asface: None,
            origin: None,
            summary: None,
            fid: None,
            file_id: None,
            md5: None,
            height: None,
            width: None,
            size: None,
        }
    }

    pub fn flash(file: impl Into<FileSource>) -> OicqElement {
        OicqElement::Flash {
            file: file.into(),
            cache: None,
            timeout: None,
            url: None,
            summary: None,
            fid: None,
        }
    }

    pub fn record(file: impl Into<FileSource>) -> OicqElement {
        OicqElement::Record {
            file: file.into(),
            url: None,
            fid: None,
            md5: None,
            size: None,
            seconds: None,
            transcoding: None,
            brief: None,
        }
    }

    pub fn video(file: impl Into<FileSource>) -> OicqElement {
        OicqElement::Video {
            file: file.into(),
            name: None,
            fid: None,
            md5: None,
            size: None,
            seconds: None,
            temp: None,
        }
    }

    pub fn file(
        file: impl Into<FileSource>,
        name: Option<String>,
        pid: Option<String>,
    ) -> OicqElement {
        OicqElement::File {
            file: file.into(),
            name,
            fid: None,
            md5: None,
            size: None,
            duration: None,
            pid,
        }
    }

    pub fn reply(id: impl Into<String>, text: Option<String>) -> OicqElement {
        OicqElement::Reply {
            id: id.into(),
            text,
            qq: None,
            time: None,
            seq: None,
        }
    }

    pub fn quote(
        user_id: impl Into<String>,
        message_id: impl Into<String>,
        time: i64,
        seq: i64,
        rand: i64,
        message: Vec<OicqElement>,
    ) -> OicqElement {
        OicqElement::Quote {
            user_id: user_id.into(),
            message_id: message_id.into(),
            time,
            seq,
            rand,
            message,
        }
    }

    pub fn forward(id: impl Into<String>) -> OicqElement {
        OicqElement::Forward { id: id.into() }
    }

    pub fn node(data: Vec<Forwardable>) -> OicqElement {
        OicqElement::Node { data }
    }

    pub fn fake(
        user_id: impl Into<String>,
        message: Vec<OicqElement>,
        nickname: Option<String>,
        time: Option<i64>,
    ) -> OicqElement {
        OicqElement::Node {
            data: vec![Forwardable {
                user_id: user_id.into(),
                message,
                nickname,
                time,
            }],
        }
    }

    pub fn xml(data: impl Into<String>, id: Option<i64>) -> OicqElement {
        OicqElement::Xml {
            data: data.into(),
            id,
        }
    }

    pub fn json(data: Value) -> OicqElement {
        OicqElement::Json { data }
    }

    pub fn markdown(content: impl Into<String>, config: Option<MarkdownConfig>) -> OicqElement {
        OicqElement::Markdown {
            content: content.into(),
            config,
        }
    }

    pub fn button(content: ButtonContent) -> OicqElement {
        OicqElement::Button {
            content: Some(content),
            data: None,
        }
    }

    pub fn button_items(data: Vec<Vec<ButtonItem>>) -> OicqElement {
        OicqElement::Button {
            content: None,
            data: Some(data),
        }
    }

    pub fn poke(id: u32) -> OicqElement {
        OicqElement::Poke {
            id,
            text: crate::face::poke_name(id).map(str::to_string),
        }
    }

    pub fn mirai(data: impl Into<String>) -> OicqElement {
        OicqElement::Mirai { data: data.into() }
    }

    pub fn location(
        lat: f64,
        lng: f64,
        address: impl Into<String>,
        id: Option<String>,
    ) -> OicqElement {
        OicqElement::Location {
            address: address.into(),
            lat,
            lng,
            name: None,
            id,
        }
    }

    pub fn share(
        url: impl Into<String>,
        title: impl Into<String>,
        image: Option<String>,
        content: Option<String>,
    ) -> OicqElement {
        OicqElement::Share {
            url: url.into(),
            title: title.into(),
            content,
            image,
        }
    }

    pub fn music(id: impl Into<String>, platform: impl Into<String>) -> OicqElement {
        OicqElement::Music {
            id: id.into(),
            platform: platform.into(),
        }
    }

    pub fn escape_cq(s: &str) -> String {
        s.replace('&', "&amp;")
            .replace('[', "&#91;")
            .replace(']', "&#93;")
    }

    pub fn escape_cq_inside(s: &str) -> String {
        s.replace('&', "&amp;")
            .replace('[', "&#91;")
            .replace(']', "&#93;")
            .replace(',', "&#44;")
    }

    pub fn unescape_cq(s: &str) -> String {
        s.replace("&#91;", "[")
            .replace("&#93;", "]")
            .replace("&amp;", "&")
    }

    pub fn unescape_cq_inside(s: &str) -> String {
        s.replace("&#44;", ",")
            .replace("&#91;", "[")
            .replace("&#93;", "]")
            .replace("&amp;", "&")
    }

    /// Parse a CQ-code string into a list of `OicqElement`s.
    pub fn from_cqcode(input: &str) -> Vec<OicqElement> {
        let mut elems = Vec::new();
        let mut prev = 0usize;

        for m in CQ_REGEX.find_iter(input) {
            if m.start() > prev {
                let raw = &input[prev..m.start()];
                let text = unescape_cq(raw);
                if !text.is_empty() {
                    elems.push(self::text(text));
                }
            }
            let token = m.as_str();
            let inner = &token[4..token.len() - 1]; // strip "[CQ:" and "]"
            elems.push(parse_cq_inner(inner));
            prev = m.end();
        }

        if prev < input.len() {
            let text = unescape_cq(&input[prev..]);
            if !text.is_empty() {
                elems.push(self::text(text));
            }
        }

        elems
    }

    fn parse_cq_inner(inner: &str) -> OicqElement {
        let mut parts = inner.split(',');
        let kind = parts.next().unwrap_or("text");
        let mut map = Map::new();
        for part in parts {
            if let Some((k, v)) = part.split_once('=') {
                let decoded = unescape_cq_inside(v);
                if k == "text" {
                    map.insert(k.to_string(), Value::String(decoded));
                } else if let Ok(parsed) = serde_json::from_str::<Value>(&decoded) {
                    map.insert(k.to_string(), parsed);
                } else {
                    map.insert(k.to_string(), Value::String(decoded));
                }
            }
        }
        let get_str = |k: &str| -> String {
            match map.get(k) {
                Some(Value::String(s)) => s.clone(),
                Some(v) => v.to_string(),
                None => String::new(),
            }
        };
        let get_opt_str = |k: &str| -> Option<String> {
            map.get(k).map(|v| match v {
                Value::String(s) => s.clone(),
                other => other.to_string(),
            })
        };
        let get_u32 = |k: &str| -> Option<u32> {
            map.get(k).and_then(|v| {
                v.as_u64()
                    .map(|n| n as u32)
                    .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
            })
        };
        let get_i64 = |k: &str| -> Option<i64> {
            map.get(k).and_then(|v| {
                v.as_i64()
                    .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
            })
        };
        let get_f64 = |k: &str| -> Option<f64> {
            map.get(k).and_then(|v| {
                v.as_f64()
                    .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
            })
        };
        let get_bool = |k: &str| -> Option<bool> {
            map.get(k).and_then(|v| {
                v.as_bool()
                    .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
            })
        };

        match kind {
            "text" => OicqElement::Text {
                text: get_str("text"),
                markdown: get_opt_str("markdown"),
            },
            "at" => OicqElement::At {
                qq: get_str("qq"),
                text: get_opt_str("text"),
                dummy: get_bool("dummy"),
            },
            "face" => OicqElement::Face {
                id: get_u32("id").unwrap_or(0),
                text: get_opt_str("text"),
                big: get_bool("big"),
                sticker_id: get_opt_str("sticker_id"),
                sticker_type: get_u32("sticker_type").map(|v| v as u8),
            },
            "sface" => OicqElement::Sface {
                id: get_u32("id").unwrap_or(0),
                text: get_opt_str("text"),
            },
            "bface" => OicqElement::Bface {
                file: get_str("file"),
                text: get_str("text"),
            },
            "rps" => OicqElement::Rps { id: get_u32("id") },
            "dice" => OicqElement::Dice { id: get_u32("id") },
            "image" => OicqElement::Image {
                file: FileSource::Str(get_str("file")),
                cache: get_bool("cache"),
                timeout: get_u32("timeout").map(u64::from),
                url: get_opt_str("url"),
                asface: get_bool("asface"),
                origin: get_bool("origin"),
                summary: get_opt_str("summary"),
                fid: get_opt_str("fid"),
                file_id: get_opt_str("file_id"),
                md5: get_opt_str("md5"),
                height: get_u32("height"),
                width: get_u32("width"),
                size: get_i64("size").map(|v| v.max(0) as u64),
            },
            "flash" => OicqElement::Flash {
                file: FileSource::Str(get_str("file")),
                cache: get_bool("cache"),
                timeout: get_u32("timeout").map(u64::from),
                url: get_opt_str("url"),
                summary: get_opt_str("summary"),
                fid: get_opt_str("fid"),
            },
            "record" => OicqElement::Record {
                file: FileSource::Str(get_str("file")),
                url: get_opt_str("url"),
                fid: get_opt_str("fid"),
                md5: get_opt_str("md5"),
                size: get_i64("size").map(|v| v.max(0) as u64),
                seconds: get_u32("seconds"),
                transcoding: get_bool("transcoding"),
                brief: get_opt_str("brief"),
            },
            "video" => OicqElement::Video {
                file: FileSource::Str(get_str("file")),
                name: get_opt_str("name"),
                fid: get_opt_str("fid"),
                md5: get_opt_str("md5"),
                size: get_i64("size").map(|v| v.max(0) as u64),
                seconds: get_u32("seconds"),
                temp: get_bool("temp"),
            },
            "file" => OicqElement::File {
                file: FileSource::Str(get_str("file")),
                name: get_opt_str("name"),
                fid: get_opt_str("fid"),
                md5: get_opt_str("md5"),
                size: get_i64("size").map(|v| v.max(0) as u64),
                duration: get_i64("duration").map(|v| v.max(0) as u64),
                pid: get_opt_str("pid"),
            },
            "reply" => OicqElement::Reply {
                id: get_str("id"),
                text: get_opt_str("text"),
                qq: get_opt_str("qq"),
                time: get_i64("time"),
                seq: get_i64("seq"),
            },
            "forward" => OicqElement::Forward { id: get_str("id") },
            "long_msg" => OicqElement::LongMsg {
                resid: get_str("resid"),
            },
            "xml" => OicqElement::Xml {
                data: get_str("data"),
                id: get_i64("id"),
            },
            "json" => OicqElement::Json {
                data: map.get("data").cloned().unwrap_or(Value::Null),
            },
            "markdown" => OicqElement::Markdown {
                content: get_str("content"),
                config: None,
            },
            "poke" => OicqElement::Poke {
                id: get_u32("id").unwrap_or(0),
                text: get_opt_str("text"),
            },
            "mirai" => OicqElement::Mirai {
                data: get_str("data"),
            },
            "location" => OicqElement::Location {
                address: get_str("address"),
                lat: get_f64("lat").unwrap_or(0.0),
                lng: get_f64("lng").unwrap_or(0.0),
                name: get_opt_str("name"),
                id: get_opt_str("id"),
            },
            "share" => OicqElement::Share {
                url: get_str("url"),
                title: get_str("title"),
                content: get_opt_str("content"),
                image: get_opt_str("image"),
            },
            "music" => OicqElement::Music {
                id: get_str("id"),
                platform: {
                    let p = get_str("platform");
                    if p.is_empty() { "qq".to_string() } else { p }
                },
            },
            other => {
                map.insert("type".to_string(), Value::String(other.to_string()));
                OicqElement::Extend {
                    extend: format!("OICQ.{other}"),
                    data: Value::Object(map),
                }
            }
        }
    }

    /// Convenience helper to serialize a slice of `OicqElement`s as CQ code.
    pub fn to_cqcode(elements: &[OicqElement]) -> String {
        elements.iter().map(OicqElement::to_cqcode).collect()
    }
}

/// Convert a `ButtonItem` from Philia into an `OicqButton` without mutating the input.
pub(crate) fn philia_button_to_oicq(button: &ButtonItem) -> Option<OicqButton> {
    if let Some(raw) = button.extra.get("QQBot")
        && let Ok(parsed) = serde_json::from_value::<OicqButton>(raw.clone())
    {
        return Some(parsed);
    }

    let (kind, data, enter) = if let Some(input) = &button.input {
        (2u8, input.clone(), button.send)
    } else if let Some(callback) = &button.callback {
        (1u8, callback.clone(), None)
    } else if let Some(link) = &button.link {
        (0u8, link.clone(), None)
    } else {
        return None;
    };

    let permission = match &button.permission {
        Some(perm) => {
            let values = perm.as_vec();
            if values.len() == 1 && values[0] == "admin" {
                ButtonPermission {
                    kind: 1,
                    specify_user_ids: None,
                    specify_role_ids: None,
                }
            } else {
                ButtonPermission {
                    kind: 0,
                    specify_user_ids: Some(values.into_iter().map(str::to_string).collect()),
                    specify_role_ids: None,
                }
            }
        }
        None => ButtonPermission {
            kind: 2,
            specify_user_ids: None,
            specify_role_ids: None,
        },
    };

    Some(OicqButton {
        id: button
            .extra
            .get("id")
            .and_then(|v| v.as_str())
            .map(str::to_string),
        render_data: ButtonRenderData {
            label: button.text.clone(),
            visited_label: button.clicked_text.clone().unwrap_or_default(),
            style: 0,
        },
        action: ButtonAction {
            kind,
            permission,
            data,
            reply: None,
            enter,
            anchor: None,
            click_limit: None,
            at_bot_show_channel_list: None,
            unsupport_tips: String::new(),
        },
    })
}

/// Convert an `OicqButton` into a Philia `ButtonItem`.
pub(crate) fn oicq_button_to_philia(button: &OicqButton) -> ButtonItem {
    let mut extra = Map::new();
    if let Ok(raw) = serde_json::to_value(button) {
        extra.insert("QQBot".to_string(), raw);
    }

    let (link, callback, input, send) = match button.action.kind {
        0 => (Some(button.action.data.clone()), None, None, None),
        1 => (None, Some(button.action.data.clone()), None, None),
        2 => (
            None,
            None,
            Some(button.action.data.clone()),
            button.action.enter,
        ),
        _ => (None, None, None, None),
    };

    let permission = match button.action.permission.kind {
        1 => Some(philia_util::StringOrList::One("admin".to_string())),
        _ => button
            .action
            .permission
            .specify_user_ids
            .as_ref()
            .filter(|ids| !ids.is_empty())
            .map(|ids| philia_util::StringOrList::Many(ids.clone())),
    };

    ButtonItem {
        text: button.render_data.label.clone(),
        clicked_text: Some(button.render_data.visited_label.clone()),
        permission,
        link,
        input,
        send,
        callback,
        extra,
    }
}

/// Helper to build a `FileSegment` from an `OicqElement` file source.
pub(crate) fn prepare_file_segment(
    source: &FileSource,
    fid: Option<&str>,
    name: Option<&str>,
    summary: Option<&str>,
    size: Option<u64>,
) -> philia_protocol::FileSegment {
    let mut seg = if let Some(id) = fid.filter(|s| !s.is_empty()) {
        philia_protocol::FileSegment::from_id(name.unwrap_or_default(), id)
    } else {
        match source {
            FileSource::Bytes(bytes) => philia_protocol::FileSegment::from_binary(
                name.unwrap_or_default(),
                encode_bytes_base64(bytes),
            ),
            FileSource::Str(s) if s.starts_with("base64://") => {
                philia_protocol::FileSegment::from_binary(
                    name.unwrap_or_default(),
                    &s["base64://".len()..],
                )
            }
            FileSource::Str(s) if s.starts_with("http://") || s.starts_with("https://") => {
                philia_protocol::FileSegment::from_url(name.unwrap_or_default(), s)
            }
            FileSource::Str(s) => {
                let resolved = philia_util::file_uri_to_path(s);
                let path_str = resolved.to_string_lossy();
                if resolved.exists() {
                    if let Ok(bytes) = std::fs::read(&resolved) {
                        let derived = name.filter(|n| !n.is_empty()).unwrap_or_else(|| {
                            resolved
                                .file_name()
                                .and_then(|f| f.to_str())
                                .unwrap_or_default()
                        });
                        philia_protocol::FileSegment::from_binary(
                            derived,
                            encode_bytes_base64(&bytes),
                        )
                    } else {
                        philia_protocol::FileSegment::from_path(
                            name.unwrap_or_default(),
                            path_str.as_ref(),
                        )
                    }
                } else {
                    philia_protocol::FileSegment::from_path(
                        name.unwrap_or_default(),
                        path_str.as_ref(),
                    )
                }
            }
        }
    };
    seg.summary = summary.map(str::to_string);
    seg.size = size;
    seg
}
