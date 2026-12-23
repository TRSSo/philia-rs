//! Bidirectional message conversion between OICQ/ICQQ elements and Philia segments.

use crate::elements::{
    ButtonContent, ButtonRow, FileSource, OicqElement, oicq_button_to_philia,
    philia_button_to_oicq, prepare_file_segment, segment,
};
use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64};
use philia_protocol::{FileDataKind, FileSegment, MessageSegment, PhiliaApi};
use serde_json::Value;

/// Result of converting OICQ elements into Philia segments.
#[derive(Debug, Clone, Default)]
pub struct ConvertedToPhilia {
    pub segments: Vec<MessageSegment>,
    pub brief: String,
    pub length: usize,
}

/// Result of converting Philia segments into OICQ elements.
#[derive(Debug, Clone, Default)]
pub struct ConvertedToOicq {
    pub elements: Vec<OicqElement>,
    pub brief: String,
    pub source: Option<OicqElement>,
    pub atme: bool,
    pub atall: bool,
}

/// Convert a slice of `OicqElement`s into `Vec<MessageSegment>`.
pub fn oicq_to_philia(elements: &[OicqElement]) -> Vec<MessageSegment> {
    oicq_to_philia_detailed(elements).segments
}

/// Convert a slice of `OicqElement`s into Philia segments with preview text and length.
pub fn oicq_to_philia_detailed(elements: &[OicqElement]) -> ConvertedToPhilia {
    let mut out = ConvertedToPhilia::default();
    for elem in elements {
        convert_single_oicq(elem, &mut out);
    }
    out
}

fn convert_single_oicq(elem: &OicqElement, out: &mut ConvertedToPhilia) {
    match elem {
        OicqElement::Text { text, markdown } => {
            if text.is_empty() {
                return;
            }
            out.length += text.chars().count();
            out.brief.push_str(text);
            out.segments.push(MessageSegment::Text {
                data: text.clone(),
                markdown: markdown.clone(),
                url: None,
            });
        }
        OicqElement::At { qq, text, dummy } => {
            if qq == "all" {
                out.brief.push_str("[提及全体成员]");
                out.segments.push(MessageSegment::mention_all());
                return;
            }
            let display = text.as_deref().unwrap_or("");
            if dummy.unwrap_or(false) {
                let txt = format!("@{display}");
                out.length += txt.chars().count();
                out.brief.push_str(&txt);
                out.segments.push(MessageSegment::text(txt));
                return;
            }
            out.brief.push_str(&format!("[提及: {display}({qq})]"));
            out.segments.push(MessageSegment::mention_user(
                qq.clone(),
                text.clone().or_else(|| Some(String::new())),
            ));
        }
        OicqElement::Markdown { content, .. } => {
            out.brief.push_str("[Markdown]");
            out.length += content.chars().count();
            out.segments.push(MessageSegment::Text {
                data: content.clone(),
                markdown: Some(content.clone()),
                url: None,
            });
        }
        OicqElement::Image {
            file,
            fid,
            summary,
            size,
            ..
        } => {
            out.brief.push_str("[图片]");
            out.segments
                .push(MessageSegment::Image(prepare_file_segment(
                    file,
                    fid.as_deref(),
                    None,
                    summary.as_deref(),
                    *size,
                )));
        }
        OicqElement::Record {
            file,
            fid,
            brief,
            size,
            ..
        } => {
            out.brief.push_str("[语音]");
            out.segments
                .push(MessageSegment::Voice(prepare_file_segment(
                    file,
                    fid.as_deref(),
                    None,
                    brief.as_deref(),
                    *size,
                )));
        }
        OicqElement::Video {
            file,
            fid,
            name,
            size,
            ..
        } => {
            out.brief.push_str("[视频]");
            out.segments
                .push(MessageSegment::Video(prepare_file_segment(
                    file,
                    fid.as_deref(),
                    name.as_deref(),
                    None,
                    *size,
                )));
        }
        OicqElement::File {
            file,
            fid,
            name,
            size,
            ..
        } => {
            out.brief.push_str("[文件]");
            out.segments.push(MessageSegment::File(prepare_file_segment(
                file,
                fid.as_deref(),
                name.as_deref(),
                None,
                *size,
            )));
        }
        OicqElement::Reply { id, text, .. } => {
            if let Some(t) = text.as_deref().filter(|s| !s.is_empty()) {
                out.brief.push_str(&format!("[回复: {t}({id})]"));
            } else {
                out.brief.push_str(&format!("[回复: {id}]"));
            }
            out.segments
                .push(MessageSegment::reply(id.clone(), text.clone()));
        }
        OicqElement::Quote {
            message_id,
            message,
            ..
        } => {
            if message_id.is_empty() {
                return;
            }
            let summary = if message.is_empty() {
                None
            } else {
                Some(oicq_to_philia_detailed(message).brief)
            };
            if let Some(s) = summary.as_deref().filter(|s| !s.is_empty()) {
                out.brief.push_str(&format!("[回复: {s}({message_id})]"));
            } else {
                out.brief.push_str(&format!("[回复: {message_id}]"));
            }
            out.segments
                .push(MessageSegment::reply(message_id.clone(), summary));
        }
        OicqElement::Button { content, data } => {
            out.brief.push_str("[按钮]");
            let rows = if let Some(items) = data {
                items.clone()
            } else if let Some(c) = content {
                c.rows
                    .iter()
                    .map(|row| row.buttons.iter().map(oicq_button_to_philia).collect())
                    .collect()
            } else {
                Vec::new()
            };
            out.segments.push(MessageSegment::Button { data: rows });
        }
        OicqElement::Platform { matcher, data } => {
            out.brief.push_str(&format!("[platform: {data}]"));
            out.segments.push(MessageSegment::Platform {
                matcher: matcher.clone(),
                data: data.clone(),
            });
        }
        OicqElement::Extend { extend, data } => {
            out.brief.push_str(&format!("[{extend}: {data}]"));
            out.segments.push(MessageSegment::Extend {
                extend: extend.clone(),
                data: data.clone(),
            });
        }
        OicqElement::Node { data } => {
            // Node elements are typically sent via send_multi_msg; preserve as OICQ.node extend
            // when converted standalone so no data is lost.
            let payload = serde_json::to_value(data).unwrap_or(Value::Null);
            out.brief.push_str("[合并转发]");
            out.segments.push(MessageSegment::Extend {
                extend: "OICQ.node".to_string(),
                data: payload,
            });
        }
        other => {
            let elem_type = other.elem_type();
            let payload = serde_json::to_value(other).unwrap_or(Value::Null);
            out.brief.push_str(&format!("[{elem_type}]"));
            out.segments.push(MessageSegment::Extend {
                extend: format!("OICQ.{elem_type}"),
                data: payload,
            });
        }
    }
}

/// Convert Philia `MessageSegment`s back into `Vec<OicqElement>`.
///
/// Fetches quoted messages gracefully via `api.get_msg` when `api` is provided,
/// and falls back cleanly without failing if `get_msg` errors or `api` is `None`.
pub async fn philia_to_oicq(
    api: Option<&dyn PhiliaApi>,
    self_uin: &str,
    segments: &[MessageSegment],
) -> Vec<OicqElement> {
    philia_to_oicq_detailed(api, self_uin, segments)
        .await
        .elements
}

/// Convert Philia `MessageSegment`s into `OicqElement`s with `brief`, `source`, `atme`, and `atall`.
pub async fn philia_to_oicq_detailed(
    api: Option<&dyn PhiliaApi>,
    self_uin: &str,
    segments: &[MessageSegment],
) -> ConvertedToOicq {
    let mut out = ConvertedToOicq::default();
    for seg in segments {
        convert_single_philia(api, self_uin, seg, &mut out).await;
    }
    out
}

async fn convert_single_philia(
    api: Option<&dyn PhiliaApi>,
    self_uin: &str,
    seg: &MessageSegment,
    out: &mut ConvertedToOicq,
) {
    match seg {
        MessageSegment::Text { data, markdown, .. } => {
            out.brief.push_str(data);
            out.elements.push(OicqElement::Text {
                text: data.clone(),
                markdown: markdown.clone(),
            });
        }
        MessageSegment::Mention { data, id, name } => {
            if data == "all" {
                out.atall = true;
                out.brief.push_str("@全体成员");
                out.elements.push(segment::at("all"));
                return;
            }
            let uid = id.clone().unwrap_or_default();
            if !self_uin.is_empty() && uid == self_uin {
                out.atme = true;
            }
            if let Some(n) = name.as_deref().filter(|s| !s.is_empty()) {
                out.brief.push_str(&format!("@{n}({uid})"));
            } else {
                out.brief.push_str(&format!("@{uid}"));
            }
            out.elements.push(segment::at_with(uid, name.clone(), None));
        }
        MessageSegment::Reply { data, summary } => {
            if let Some(s) = summary.as_deref().filter(|s| !s.is_empty()) {
                out.brief.push_str(&format!("[回复: {s}({data})]"));
            } else {
                out.brief.push_str(&format!("[回复: {data}]"));
            }
            let mut reply_elem = segment::reply(data.clone(), summary.clone());
            if let Some(api) = api
                && let Ok(src) = api.get_msg(data).await
            {
                let seq = src
                    .raw
                    .as_ref()
                    .and_then(|r| r.get("seq"))
                    .and_then(|v| v.as_i64())
                    .unwrap_or(0);
                let rand = src
                    .raw
                    .as_ref()
                    .and_then(|r| r.get("rand"))
                    .and_then(|v| v.as_i64())
                    .unwrap_or(0);
                let src_elems = src
                    .message
                    .as_deref()
                    .map(|msgs| {
                        msgs.iter()
                            .filter_map(|m| match m {
                                MessageSegment::Text { data, markdown, .. } => {
                                    Some(OicqElement::Text {
                                        text: data.clone(),
                                        markdown: markdown.clone(),
                                    })
                                }
                                _ => None,
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                if let OicqElement::Reply {
                    qq, time, seq: s, ..
                } = &mut reply_elem
                {
                    *qq = Some(src.user.id.clone());
                    *time = Some(src.time);
                    *s = Some(seq);
                }
                out.source = Some(OicqElement::Quote {
                    user_id: src.user.id,
                    message_id: src.id,
                    time: src.time,
                    seq,
                    rand,
                    message: src_elems,
                });
            }
            out.elements.push(reply_elem);
        }
        MessageSegment::Button { data } => {
            out.brief.push_str("[按钮]");
            // Never mutate input ButtonItem structs; build fresh OicqButton rows.
            let rows: Vec<ButtonRow> = data
                .iter()
                .map(|row| ButtonRow {
                    buttons: row.iter().filter_map(philia_button_to_oicq).collect(),
                })
                .collect();
            out.elements.push(OicqElement::Button {
                content: Some(ButtonContent { appid: 0, rows }),
                data: Some(data.clone()),
            });
        }
        MessageSegment::Extend { extend, data } => {
            if let Some(elem_type) = extend.strip_prefix("OICQ.")
                && let Some(parsed) = parse_oicq_extend(elem_type, data)
            {
                out.brief.push_str(&format!("[{elem_type}: {data}]"));
                out.elements.push(parsed);
                return;
            }
            out.brief.push_str(&format!("[{extend} 扩展消息: {data}]"));
            out.elements.push(OicqElement::Extend {
                extend: extend.clone(),
                data: data.clone(),
            });
        }
        MessageSegment::Platform { matcher, data } => {
            out.brief.push_str(&format!("[平台消息: {data}]"));
            if matcher.matches("OICQ") {
                if let Value::Array(items) = data {
                    for item in items {
                        if let Ok(elem) = serde_json::from_value::<OicqElement>(item.clone()) {
                            out.elements.push(elem);
                        }
                    }
                    return;
                } else if let Ok(elem) = serde_json::from_value::<OicqElement>(data.clone()) {
                    out.elements.push(elem);
                    return;
                }
            }
            out.elements.push(OicqElement::Platform {
                matcher: matcher.clone(),
                data: data.clone(),
            });
        }
        MessageSegment::File(fs) => {
            out.brief.push_str(
                fs.summary
                    .as_deref()
                    .unwrap_or(&format!("[文件: {}]", fs.name)),
            );
            out.elements
                .push(convert_file_segment(api, "file", fs).await);
        }
        MessageSegment::Image(fs) => {
            out.brief.push_str(
                fs.summary
                    .as_deref()
                    .unwrap_or(&format!("[图片: {}]", fs.name)),
            );
            out.elements
                .push(convert_file_segment(api, "image", fs).await);
        }
        MessageSegment::Voice(fs) => {
            out.brief.push_str(
                fs.summary
                    .as_deref()
                    .unwrap_or(&format!("[语音: {}]", fs.name)),
            );
            out.elements
                .push(convert_file_segment(api, "record", fs).await);
        }
        MessageSegment::Audio(fs) => {
            out.brief.push_str(
                fs.summary
                    .as_deref()
                    .unwrap_or(&format!("[音频: {}]", fs.name)),
            );
            out.elements
                .push(convert_file_segment(api, "file", fs).await);
        }
        MessageSegment::Video(fs) => {
            out.brief.push_str(
                fs.summary
                    .as_deref()
                    .unwrap_or(&format!("[视频: {}]", fs.name)),
            );
            out.elements
                .push(convert_file_segment(api, "video", fs).await);
        }
    }
}

async fn convert_file_segment(
    api: Option<&dyn PhiliaApi>,
    target_kind: &str,
    fs: &FileSegment,
) -> OicqElement {
    let resolved = if fs.data == FileDataKind::Id
        && let Some(id) = fs.id.as_deref()
        && let Some(api) = api
        && let Ok(fetched) = api.get_file(id).await
    {
        fetched
    } else {
        fs.clone()
    };

    let (source, url, fid) = match resolved.data {
        FileDataKind::Id => (
            FileSource::Str(resolved.id.clone().unwrap_or_default()),
            resolved.url.clone(),
            resolved.id.clone(),
        ),
        FileDataKind::Path => (
            FileSource::Str(resolved.path.clone().unwrap_or_default()),
            resolved.url.clone(),
            resolved.id.clone(),
        ),
        FileDataKind::Url => (
            FileSource::Str(resolved.url.clone().unwrap_or_default()),
            resolved.url.clone(),
            resolved.id.clone(),
        ),
        FileDataKind::Binary => {
            let b64 = resolved.binary.as_deref().unwrap_or("");
            let bytes = BASE64
                .decode(b64)
                .unwrap_or_else(|_| b64.as_bytes().to_vec());
            (
                FileSource::Bytes(bytes),
                resolved.url.clone(),
                resolved.id.clone(),
            )
        }
    };

    let name = if resolved.name.is_empty() {
        None
    } else {
        Some(resolved.name.clone())
    };

    match target_kind {
        "image" => OicqElement::Image {
            file: source,
            cache: None,
            timeout: None,
            url,
            asface: None,
            origin: None,
            summary: resolved.summary.clone(),
            fid,
            file_id: None,
            md5: None,
            height: None,
            width: None,
            size: resolved.size,
        },
        "record" => OicqElement::Record {
            file: source,
            url,
            fid,
            md5: None,
            size: resolved.size,
            seconds: None,
            transcoding: None,
            brief: resolved.summary.clone(),
        },
        "video" => OicqElement::Video {
            file: source,
            name,
            fid,
            md5: None,
            size: resolved.size,
            seconds: None,
            temp: None,
        },
        _ => OicqElement::File {
            file: source,
            name,
            fid,
            md5: None,
            size: resolved.size,
            duration: None,
            pid: None,
        },
    }
}

fn parse_oicq_extend(elem_type: &str, data: &Value) -> Option<OicqElement> {
    if let Ok(elem) = serde_json::from_value::<OicqElement>(data.clone()) {
        return Some(elem);
    }
    let mut obj = data.as_object()?.clone();
    obj.entry("type".to_string())
        .or_insert_with(|| Value::String(elem_type.to_string()));
    serde_json::from_value::<OicqElement>(Value::Object(obj)).ok()
}
