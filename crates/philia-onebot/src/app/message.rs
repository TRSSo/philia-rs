//! OneBot v11 application-side message conversion between OneBot v11 and Philia.

use crate::types::{Ob11Message, Ob11Segment, value_as_string};
use philia_protocol::{FileDataKind, FileSegment, MessageSegment};
use serde_json::{Map, Value, json};

/// Determine whether a string looks like a local filesystem path or `file://` URI.
pub fn is_path_like(s: &str) -> bool {
    if s.starts_with("file://") || s.starts_with('/') || s.starts_with("\\\\") {
        return true;
    }
    let bytes = s.as_bytes();
    bytes.len() >= 3
        && bytes[0].is_ascii_alphabetic()
        && bytes[1] == b':'
        && (bytes[2] == b'\\' || bytes[2] == b'/')
}

/// Convert an OneBot v11 file/media string into a [`FileSegment`].
pub fn parse_file_value(file: &str, name_override: Option<&str>) -> FileSegment {
    let default_name = name_override.unwrap_or(file);
    if let Some(b64) = file.strip_prefix("base64://") {
        FileSegment::from_binary(default_name, b64)
    } else if file.starts_with("http://") || file.starts_with("https://") {
        FileSegment::from_url(default_name, file)
    } else if is_path_like(file) {
        let cleaned = philia_util::file_uri_to_path(file);
        FileSegment::from_path(default_name, cleaned.to_string_lossy().as_ref())
    } else {
        FileSegment::from_id(default_name, file)
    }
}

/// Convert a [`FileSegment`] into an OneBot v11 `file` value, explicitly
/// matching each [`FileDataKind`] variant with no fallthrough.
pub fn file_segment_to_ob11_value(seg: &FileSegment) -> Option<String> {
    match seg.data {
        FileDataKind::Id => seg.id.clone(),
        FileDataKind::Path => seg.path.clone(),
        FileDataKind::Url => seg.url.clone(),
        FileDataKind::Binary => seg.binary.as_ref().map(|b| {
            if b.starts_with("base64://") {
                b.clone()
            } else {
                format!("base64://{b}")
            }
        }),
    }
}

/// Convert an OneBot v11 message (CQ string or segment array) into Philia segments and summary.
pub fn ob11_to_philia(message: &Ob11Message) -> (Vec<MessageSegment>, String) {
    let segments = message.to_segments();
    ob11_segments_to_philia(&segments)
}

/// Convert a slice of OneBot v11 segments into Philia segments and summary.
pub fn ob11_segments_to_philia(segments: &[Ob11Segment]) -> (Vec<MessageSegment>, String) {
    let mut after = Vec::with_capacity(segments.len());
    let mut summary = String::new();

    for seg in segments {
        match seg.seg_type.as_str() {
            "text" => {
                let text = seg.data.get("text").and_then(Value::as_str).unwrap_or("");
                if !text.is_empty() {
                    after.push(MessageSegment::text(text));
                    summary.push_str(text);
                }
            }
            "at" => {
                let qq = seg
                    .data
                    .get("qq")
                    .and_then(value_as_string)
                    .unwrap_or_default();
                if qq == "all" {
                    after.push(MessageSegment::mention_all());
                    summary.push_str("[提及全体成员]");
                } else {
                    let name = seg
                        .data
                        .get("name")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string();
                    summary.push_str(&format!("[提及: {name}({qq})]"));
                    after.push(MessageSegment::mention_user(qq, Some(name)));
                }
            }
            "reply" => {
                let id = seg
                    .data
                    .get("id")
                    .and_then(value_as_string)
                    .unwrap_or_default();
                let reply_text = seg
                    .data
                    .get("text")
                    .and_then(Value::as_str)
                    .map(ToString::to_string);
                if let Some(ref t) = reply_text {
                    if !t.is_empty() {
                        summary.push_str(&format!("[回复: {t}({id})]"));
                    } else {
                        summary.push_str(&format!("[回复: {id}]"));
                    }
                } else {
                    summary.push_str(&format!("[回复: {id}]"));
                }
                after.push(MessageSegment::reply(id, reply_text));
            }
            "image" => {
                let file_seg = ob11_media_to_file_segment(seg);
                after.push(MessageSegment::Image(file_seg));
                summary.push_str("[图片]");
            }
            "record" => {
                let file_seg = ob11_media_to_file_segment(seg);
                after.push(MessageSegment::Voice(file_seg));
                summary.push_str("[语音]");
            }
            "video" => {
                let file_seg = ob11_media_to_file_segment(seg);
                after.push(MessageSegment::Video(file_seg));
                summary.push_str("[视频]");
            }
            "file" => {
                let file_seg = ob11_media_to_file_segment(seg);
                after.push(MessageSegment::File(file_seg));
                summary.push_str("[文件]");
            }
            "forward" => {
                let data = serde_json::to_value(seg).unwrap_or(Value::Null);
                after.push(MessageSegment::Extend {
                    extend: "OneBotv11.forward".into(),
                    data,
                });
                summary.push_str("[forward]");
            }
            t if Ob11Segment::is_extend_type(t) => {
                let data = serde_json::to_value(seg).unwrap_or(Value::Null);
                after.push(MessageSegment::Extend {
                    extend: format!("OneBotv11.{t}"),
                    data,
                });
                summary.push_str(&format!("[{t}]"));
            }
            _ => {
                let text = serde_json::to_string(seg).unwrap_or_default();
                if !text.is_empty() {
                    after.push(MessageSegment::text(&text));
                    summary.push_str(&text);
                }
            }
        }
    }

    (after, summary)
}

fn ob11_media_to_file_segment(seg: &Ob11Segment) -> FileSegment {
    let name = seg.data.get("name").and_then(Value::as_str);
    let url = seg.data.get("url").and_then(Value::as_str);
    let file_str = seg.data.get("file").and_then(Value::as_str).unwrap_or("");
    if let Some(u) = url
        && !u.is_empty()
    {
        let mut f = FileSegment::from_url(name.unwrap_or(file_str), u);
        if !file_str.is_empty() && !is_path_like(file_str) && !file_str.starts_with("base64://") {
            f.id = Some(file_str.to_string());
        }
        return f;
    }
    parse_file_value(file_str, name)
}

/// Convert Philia message segments into OneBot v11 segments and summary.
pub fn philia_to_ob11(segments: &[MessageSegment]) -> (Vec<Ob11Segment>, String) {
    let mut after = Vec::with_capacity(segments.len());
    let mut summary = String::new();

    for seg in segments {
        match seg {
            MessageSegment::Text { data, .. } => {
                if !data.is_empty() {
                    after.push(Ob11Segment::text(data));
                    summary.push_str(data);
                }
            }
            MessageSegment::Mention { data, id, name } => {
                if data == "user" {
                    let uid = id.clone().unwrap_or_default();
                    after.push(Ob11Segment::at(&uid, name.clone()));
                    if let Some(n) = name.as_deref().filter(|s| !s.is_empty()) {
                        summary.push_str(&format!("@{n}({uid})"));
                    } else {
                        summary.push_str(&format!("@{uid}"));
                    }
                } else {
                    after.push(Ob11Segment::at("all", None));
                    summary.push_str("@全体成员");
                }
            }
            MessageSegment::Reply {
                data: id,
                summary: reply_summary,
            } => {
                after.push(Ob11Segment::reply(id, reply_summary.clone()));
                if let Some(s) = reply_summary.as_deref().filter(|s| !s.is_empty()) {
                    summary.push_str(&format!("[回复: {s}({id})]"));
                } else {
                    summary.push_str(&format!("[回复: {id}]"));
                }
            }
            MessageSegment::Image(f) => {
                push_file_segment(&mut after, "image", f);
                summary.push_str(
                    f.summary
                        .as_deref()
                        .unwrap_or(&format!("[图片: {}]", f.name)),
                );
            }
            MessageSegment::Voice(f) => {
                push_file_segment(&mut after, "record", f);
                summary.push_str(
                    f.summary
                        .as_deref()
                        .unwrap_or(&format!("[语音: {}]", f.name)),
                );
            }
            MessageSegment::Audio(f) => {
                push_file_segment(&mut after, "record", f);
                summary.push_str(
                    f.summary
                        .as_deref()
                        .unwrap_or(&format!("[音频: {}]", f.name)),
                );
            }
            MessageSegment::Video(f) => {
                push_file_segment(&mut after, "video", f);
                summary.push_str(
                    f.summary
                        .as_deref()
                        .unwrap_or(&format!("[视频: {}]", f.name)),
                );
            }
            MessageSegment::File(f) => {
                push_file_segment(&mut after, "file", f);
                summary.push_str(
                    f.summary
                        .as_deref()
                        .unwrap_or(&format!("[文件: {}]", f.name)),
                );
            }
            MessageSegment::Extend { extend, data } => {
                if let Some(ext_type) = extend.strip_prefix("OneBotv11.")
                    && (Ob11Segment::is_extend_type(ext_type) || ext_type == "forward")
                {
                    if let Ok(ob_seg) = serde_json::from_value::<Ob11Segment>(data.clone()) {
                        after.push(ob_seg);
                    } else {
                        after.push(Ob11Segment::new(ext_type, data.clone()));
                    }
                    summary.push_str(&format!("[{ext_type}]"));
                }
            }
            MessageSegment::Platform { matcher, data } => {
                summary.push_str(&format!("[{:?} 平台消息]", matcher.mode));
                if !matcher.matches("OneBotv11") {
                    continue;
                }
                match data {
                    Value::Array(items) => {
                        for item in items {
                            if let Ok(ob_seg) = serde_json::from_value::<Ob11Segment>(item.clone())
                            {
                                after.push(ob_seg);
                            }
                        }
                    }
                    other => {
                        if let Ok(ob_seg) = serde_json::from_value::<Ob11Segment>(other.clone()) {
                            after.push(ob_seg);
                        }
                    }
                }
            }
            MessageSegment::Button { .. } => {}
        }
    }

    (after, summary)
}

fn push_file_segment(out: &mut Vec<Ob11Segment>, ob_type: &str, f: &FileSegment) {
    let mut data = Map::new();
    if let Some(file_val) = file_segment_to_ob11_value(f) {
        data.insert("file".into(), Value::String(file_val));
    }
    if ob_type == "file" && !f.name.is_empty() {
        data.insert("name".into(), Value::String(f.name.clone()));
    }
    out.push(Ob11Segment::new(ob_type, Value::Object(data)));
}

/// Build an OneBot v11 message payload JSON for `get_msg` / `event`.
pub fn segments_to_json(segments: &[Ob11Segment]) -> Value {
    serde_json::to_value(segments).unwrap_or_else(|_| json!([]))
}
