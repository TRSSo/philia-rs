use async_trait::async_trait;
use philia_protocol::{FileDataKind, FileSegment, MessageSegment};
use philia_util::{PhiliaError, Result, new_ulid};
use serde_json::{Value, json};

use crate::common::{
    FileScene, MessageScene, decode_message_id, encode_file_id, encode_message_id,
};
use crate::types::{INCOMING_EXTEND_TYPES, OUTGOING_EXTEND_TYPES};

/// Result of converting Milky incoming segments to Philia segments.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct IncomingConversion {
    pub segments: Vec<MessageSegment>,
    pub summary: String,
}

/// Result of converting Philia segments to Milky outgoing segments.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct OutgoingConversion {
    pub segments: Vec<Value>,
    pub summary: String,
    pub file_ids: Vec<String>,
}

/// Trait used during `philia_to_milky` to resolve file IDs and upload standalone files.
#[async_trait]
pub trait FileHandler: Send + Sync {
    async fn resolve_file_url(&self, id: &str) -> Result<String>;
    async fn upload_file(&self, scene: &str, peer_id: &str, file: &FileSegment) -> Result<String>;
}

/// Converts a slice of Milky 1.3 incoming segments (raw JSON values) into Philia segments.
pub fn milky_to_philia(
    message_scene: MessageScene,
    peer_id: u32,
    segments: &[Value],
) -> IncomingConversion {
    let mut out = IncomingConversion::default();

    for item in segments {
        if item.is_null() {
            continue;
        }
        if !item.is_object() {
            let text = match item {
                Value::String(s) => s.clone(),
                other => other.to_string(),
            };
            push_text(&mut out, text, None);
            continue;
        }

        let seg_type = item.get("type").and_then(Value::as_str).unwrap_or("");
        let data = item.get("data").unwrap_or(&Value::Null);

        match seg_type {
            "text" => {
                let text = data
                    .get("text")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                push_text(&mut out, text, None);
            }
            "markdown" => {
                let content = data
                    .get("content")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                if !content.is_empty() {
                    push_text(&mut out, content.clone(), Some(content));
                }
            }
            "mention" => {
                let user_id = data
                    .get("user_id")
                    .and_then(value_as_string)
                    .unwrap_or_default();
                out.segments.push(MessageSegment::Mention {
                    data: "user".to_string(),
                    id: Some(user_id.clone()),
                    name: None,
                });
                out.summary.push('@');
                out.summary.push_str(&user_id);
            }
            "mention_all" => {
                out.segments.push(MessageSegment::mention_all());
                out.summary.push_str("@all");
            }
            "reply" => {
                let seq = data.get("message_seq").and_then(Value::as_u64).unwrap_or(0) as u32;
                out.segments.push(MessageSegment::Reply {
                    data: encode_message_id(message_scene, peer_id, seq),
                    summary: None,
                });
            }
            "image" => {
                let resource_id = data
                    .get("resource_id")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let temp_url = data
                    .get("temp_url")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let summary = data
                    .get("summary")
                    .and_then(Value::as_str)
                    .map(ToString::to_string);
                let has_url = !temp_url.is_empty();
                out.segments.push(MessageSegment::Image(FileSegment {
                    name: new_ulid(),
                    summary,
                    size: None,
                    data: if has_url {
                        FileDataKind::Url
                    } else {
                        FileDataKind::Id
                    },
                    id: Some(encode_file_id(FileScene::Resource, &resource_id, None)),
                    binary: None,
                    url: if has_url { Some(temp_url) } else { None },
                    path: None,
                }));
            }
            "record" => {
                let resource_id = data
                    .get("resource_id")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let temp_url = data
                    .get("temp_url")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let has_url = !temp_url.is_empty();
                out.segments.push(MessageSegment::Voice(FileSegment {
                    name: new_ulid(),
                    summary: None,
                    size: None,
                    data: if has_url {
                        FileDataKind::Url
                    } else {
                        FileDataKind::Id
                    },
                    id: Some(encode_file_id(FileScene::Resource, &resource_id, None)),
                    binary: None,
                    url: if has_url { Some(temp_url) } else { None },
                    path: None,
                }));
            }
            "video" => {
                let resource_id = data
                    .get("resource_id")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let temp_url = data
                    .get("temp_url")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let has_url = !temp_url.is_empty();
                out.segments.push(MessageSegment::Video(FileSegment {
                    name: new_ulid(),
                    summary: None,
                    size: None,
                    data: if has_url {
                        FileDataKind::Url
                    } else {
                        FileDataKind::Id
                    },
                    id: Some(encode_file_id(FileScene::Resource, &resource_id, None)),
                    binary: None,
                    url: if has_url { Some(temp_url) } else { None },
                    path: None,
                }));
            }
            "file" => {
                let file_id = data
                    .get("file_id")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let file_name = data
                    .get("file_name")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let file_size = data.get("file_size").and_then(Value::as_u64);
                let file_scene = match message_scene {
                    MessageScene::Friend => FileScene::Private,
                    MessageScene::Group => FileScene::Group,
                    MessageScene::Temp => FileScene::Resource,
                };
                out.segments.push(MessageSegment::File(FileSegment {
                    name: file_name,
                    summary: None,
                    size: file_size,
                    data: FileDataKind::Id,
                    id: Some(encode_file_id(file_scene, &file_id, Some(peer_id))),
                    binary: None,
                    url: None,
                    path: None,
                }));
            }
            other if INCOMING_EXTEND_TYPES.contains(&other) => {
                out.segments.push(MessageSegment::Extend {
                    extend: format!("Milky.{other}"),
                    data: item.clone(),
                });
                out.summary.push_str(&format!("[{other}: {item}]"));
            }
            _ => {
                push_text(&mut out, item.to_string(), None);
            }
        }
    }

    out
}

/// Converts a slice of Philia `MessageSegment` values into Milky 1.3 outgoing JSON segments.
pub async fn philia_to_milky<F: FileHandler + ?Sized>(
    handler: &F,
    scene: &str,
    peer_id: &str,
    segments: &[MessageSegment],
) -> Result<OutgoingConversion> {
    let mut out = OutgoingConversion::default();

    for seg in segments {
        match seg {
            MessageSegment::Text { data, markdown, .. } => {
                if let Some(md) = markdown.as_deref()
                    && !md.is_empty()
                {
                    out.segments.push(json!({
                        "type": "markdown",
                        "data": { "content": md }
                    }));
                    out.summary.push_str(data);
                } else if !data.is_empty() {
                    out.segments.push(json!({
                        "type": "text",
                        "data": { "text": data }
                    }));
                    out.summary.push_str(data);
                }
            }
            MessageSegment::Mention { data, id, .. } => match data.as_str() {
                "user" => {
                    let uid_str = id.as_deref().unwrap_or("");
                    let user_id: u64 = uid_str.parse().unwrap_or(0);
                    out.segments.push(json!({
                        "type": "mention",
                        "data": { "user_id": user_id }
                    }));
                    out.summary.push_str(&format!("[mention: {uid_str}]"));
                }
                "all" => {
                    out.segments.push(json!({
                        "type": "mention_all",
                        "data": {}
                    }));
                    out.summary.push_str("[mention: all]");
                }
                _ => {}
            },
            MessageSegment::Reply { data, summary } => {
                let (_, _, message_seq) = decode_message_id(data)?;
                out.segments.push(json!({
                    "type": "reply",
                    "data": { "message_seq": message_seq }
                }));
                if let Some(s) = summary.as_deref()
                    && !s.is_empty()
                {
                    out.summary.push_str(&format!("[reply: {s}({data})]"));
                } else {
                    out.summary.push_str(&format!("[reply: {data}]"));
                }
            }
            MessageSegment::Image(file) => {
                let uri = resolve_file_uri(handler, file).await?;
                let mut data = serde_json::Map::new();
                data.insert("uri".to_string(), Value::String(uri));
                data.insert("sub_type".to_string(), Value::String("normal".to_string()));
                if let Some(s) = &file.summary {
                    data.insert("summary".to_string(), Value::String(s.clone()));
                }
                out.segments.push(json!({
                    "type": "image",
                    "data": Value::Object(data)
                }));
                out.summary.push_str(
                    file.summary
                        .as_deref()
                        .unwrap_or(&format!("[image: {}]", file.name)),
                );
            }
            MessageSegment::Voice(file) => {
                let uri = resolve_file_uri(handler, file).await?;
                out.segments.push(json!({
                    "type": "record",
                    "data": { "uri": uri }
                }));
                out.summary.push_str(
                    file.summary
                        .as_deref()
                        .unwrap_or(&format!("[voice: {}]", file.name)),
                );
            }
            MessageSegment::Video(file) => {
                let uri = resolve_file_uri(handler, file).await?;
                out.segments.push(json!({
                    "type": "video",
                    "data": { "uri": uri }
                }));
                out.summary.push_str(
                    file.summary
                        .as_deref()
                        .unwrap_or(&format!("[video: {}]", file.name)),
                );
            }
            MessageSegment::File(file) => {
                let file_id = handler.upload_file(scene, peer_id, file).await?;
                out.file_ids.push(file_id);
                out.summary.push_str(
                    file.summary
                        .as_deref()
                        .unwrap_or(&format!("[file: {}]", file.name)),
                );
            }
            MessageSegment::Audio(file) => {
                let file_id = handler.upload_file(scene, peer_id, file).await?;
                out.file_ids.push(file_id);
                out.summary.push_str(
                    file.summary
                        .as_deref()
                        .unwrap_or(&format!("[audio: {}]", file.name)),
                );
            }
            MessageSegment::Extend { extend, data } => {
                if let Some(suffix) = extend.strip_prefix("Milky.")
                    && OUTGOING_EXTEND_TYPES.contains(&suffix)
                {
                    out.segments.push(data.clone());
                    let seg_type = data.get("type").and_then(Value::as_str).unwrap_or(suffix);
                    out.summary.push_str(&format!("[{seg_type}: {data}]"));
                }
            }
            MessageSegment::Platform { matcher, data } => {
                out.summary.push_str(&format!("[platform Milky: {data}]"));
                if matcher.matches("Milky") {
                    if let Value::Array(arr) = data {
                        out.segments.extend(arr.iter().cloned());
                    } else {
                        out.segments.push(data.clone());
                    }
                }
            }
            MessageSegment::Button { .. } => {}
        }
    }

    Ok(out)
}

/// Resolves a `FileSegment` into a Milky URI (`http(s)://`, `file://`, or `base64://`).
pub async fn resolve_file_uri<F: FileHandler + ?Sized>(
    handler: &F,
    file: &FileSegment,
) -> Result<String> {
    match file.data {
        FileDataKind::Id => {
            let id = file
                .id
                .as_deref()
                .ok_or_else(|| PhiliaError::msg("file segment missing id"))?;
            handler.resolve_file_url(id).await
        }
        FileDataKind::Url => {
            let url = file
                .url
                .as_deref()
                .ok_or_else(|| PhiliaError::msg("file segment missing url"))?;
            Ok(url.to_string())
        }
        FileDataKind::Path => {
            let path = file
                .path
                .as_deref()
                .ok_or_else(|| PhiliaError::msg("file segment missing path"))?;
            if path.starts_with("file://") {
                Ok(path.to_string())
            } else {
                Ok(format!("file://{path}"))
            }
        }
        FileDataKind::Binary => {
            let bin = file
                .binary
                .as_deref()
                .ok_or_else(|| PhiliaError::msg("file segment missing binary"))?;
            if bin.starts_with("base64://")
                || bin.starts_with("http://")
                || bin.starts_with("https://")
                || bin.starts_with("file://")
            {
                Ok(bin.to_string())
            } else {
                Ok(format!("base64://{bin}"))
            }
        }
    }
}

fn push_text(out: &mut IncomingConversion, text: String, markdown: Option<String>) {
    if text.is_empty() {
        return;
    }
    out.summary.push_str(&text);
    out.segments.push(MessageSegment::Text {
        data: text,
        markdown,
        url: None,
    });
}

fn value_as_string(v: &Value) -> Option<String> {
    match v {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}
