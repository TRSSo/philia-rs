//! OneBot v11 implementation-side async message conversion between OneBot v11 and Philia.

use crate::app::message::{file_segment_to_ob11_value, is_path_like, parse_file_value};
use crate::types::{Ob11Message, Ob11Segment, value_as_string};
use philia_protocol::{FileSegment, MessageSegment, PhiliaApi};
use philia_util::Result;
use serde_json::{Map, Value, json};

/// Convert an incoming OneBot v11 message event into Philia segments and summary.
///
/// Resolves missing `@mention` display names via `api`, expands `forward` nodes
/// via `get_forward_msg`, and separates `id` / `path` / `binary` / `url` cleanly.
pub async fn ob11_to_philia(
    api: &dyn PhiliaApi,
    event: &Value,
) -> Result<(Vec<MessageSegment>, String)> {
    let message_type = event
        .get("message_type")
        .and_then(Value::as_str)
        .unwrap_or("private");
    let group_id = event
        .get("group_id")
        .and_then(value_as_string)
        .unwrap_or_default();
    let raw_msg = event.get("message").cloned().unwrap_or(Value::Null);
    let ob_msg = serde_json::from_value::<Ob11Message>(raw_msg)
        .unwrap_or_else(|_| Ob11Message::Array(Vec::new()));
    let segments = ob_msg.to_segments();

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
                    let mut name = seg
                        .data
                        .get("name")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string();
                    if name.is_empty() {
                        if message_type == "group"
                            && !group_id.is_empty()
                            && let Ok(member) =
                                api.get_group_member_info(&group_id, &qq, false).await
                        {
                            name = if !member.card.is_empty() {
                                member.card
                            } else {
                                member.name
                            };
                        }
                        if name.is_empty()
                            && let Ok(user) = api.get_user_info(&qq, false).await
                        {
                            name = user.name;
                        }
                    }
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
                let file_seg = ob11_media_to_file_segment(&seg);
                after.push(MessageSegment::Image(file_seg));
                summary.push_str("[图片]");
            }
            "record" => {
                let file_seg = ob11_media_to_file_segment(&seg);
                after.push(MessageSegment::Voice(file_seg));
                summary.push_str("[语音]");
            }
            "video" => {
                let file_seg = ob11_media_to_file_segment(&seg);
                after.push(MessageSegment::Video(file_seg));
                summary.push_str("[视频]");
            }
            "file" => {
                let file_seg = ob11_media_to_file_segment(&seg);
                after.push(MessageSegment::File(file_seg));
                summary.push_str("[文件]");
            }
            "forward" => {
                let fid = seg
                    .data
                    .get("id")
                    .and_then(value_as_string)
                    .unwrap_or_default();
                if !fid.is_empty()
                    && let Ok(fwd) = api
                        .call_raw("get_forward_msg", json!({ "message_id": fid, "id": fid }))
                        .await
                {
                    let nodes = fwd
                        .get("message")
                        .or_else(|| fwd.get("messages"))
                        .and_then(Value::as_array);
                    if let Some(node_arr) = nodes {
                        for node in node_arr {
                            let content = node
                                .get("content")
                                .or_else(|| node.get("message"))
                                .or_else(|| node.get("data").and_then(|d| d.get("content")))
                                .cloned()
                                .unwrap_or(Value::Null);
                            let nested = json!({
                                "message_type": message_type,
                                "group_id": group_id,
                                "message": content,
                            });
                            if let Ok((sub_segs, sub_sum)) =
                                Box::pin(ob11_to_philia(api, &nested)).await
                            {
                                after.extend(sub_segs);
                                summary.push_str(&sub_sum);
                            }
                        }
                        continue;
                    }
                }
                let data = serde_json::to_value(&seg).unwrap_or(Value::Null);
                after.push(MessageSegment::Extend {
                    extend: "OneBotv11.forward".into(),
                    data,
                });
                summary.push_str("[forward]");
            }
            t if Ob11Segment::is_extend_type(t) => {
                let data = serde_json::to_value(&seg).unwrap_or(Value::Null);
                after.push(MessageSegment::Extend {
                    extend: format!("OneBotv11.{t}"),
                    data,
                });
                summary.push_str(&format!("[{t}]"));
            }
            _ => {
                let text = serde_json::to_string(&seg).unwrap_or_default();
                if !text.is_empty() {
                    after.push(MessageSegment::text(&text));
                    summary.push_str(&text);
                }
            }
        }
    }

    Ok((after, summary))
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

/// Convert outgoing Philia message segments into OneBot v11 segments and summary.
///
/// File and audio segments are uploaded via `upload_private_file` / `upload_group_file`
/// (with `upload_cache_file` fallback for URL/binary payloads).
pub async fn philia_to_ob11(
    api: &dyn PhiliaApi,
    scene: &str,
    id: &str,
    segments: &[MessageSegment],
) -> Result<(Vec<Ob11Segment>, String)> {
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
            MessageSegment::Mention {
                data,
                id: uid,
                name,
            } => {
                if data == "user" {
                    let qq = uid.clone().unwrap_or_default();
                    after.push(Ob11Segment::at(&qq, name.clone()));
                    if let Some(n) = name.as_deref().filter(|s| !s.is_empty()) {
                        summary.push_str(&format!("@{n}({qq})"));
                    } else {
                        summary.push_str(&format!("@{qq}"));
                    }
                } else {
                    after.push(Ob11Segment::at("all", None));
                    summary.push_str("@全体成员");
                }
            }
            MessageSegment::Reply {
                data: mid,
                summary: reply_summary,
            } => {
                after.push(Ob11Segment::reply(mid, reply_summary.clone()));
                if let Some(s) = reply_summary.as_deref().filter(|s| !s.is_empty()) {
                    summary.push_str(&format!("[回复: {s}({mid})]"));
                } else {
                    summary.push_str(&format!("[回复: {mid}]"));
                }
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
            MessageSegment::Image(f) => {
                push_media_segment(&mut after, "image", f);
                summary.push_str(
                    f.summary
                        .as_deref()
                        .unwrap_or(&format!("[图片: {}]", f.name)),
                );
            }
            MessageSegment::Voice(f) => {
                push_media_segment(&mut after, "record", f);
                summary.push_str(
                    f.summary
                        .as_deref()
                        .unwrap_or(&format!("[语音: {}]", f.name)),
                );
            }
            MessageSegment::Video(f) => {
                push_media_segment(&mut after, "video", f);
                summary.push_str(
                    f.summary
                        .as_deref()
                        .unwrap_or(&format!("[视频: {}]", f.name)),
                );
            }
            MessageSegment::File(f) => {
                upload_file_via_api(api, scene, id, f).await?;
                summary.push_str(
                    f.summary
                        .as_deref()
                        .unwrap_or(&format!("[文件: {}]", f.name)),
                );
            }
            MessageSegment::Audio(f) => {
                upload_file_via_api(api, scene, id, f).await?;
                summary.push_str(
                    f.summary
                        .as_deref()
                        .unwrap_or(&format!("[音频: {}]", f.name)),
                );
            }
            MessageSegment::Button { .. } => {}
        }
    }

    Ok((after, summary))
}

fn push_media_segment(out: &mut Vec<Ob11Segment>, ob_type: &str, f: &FileSegment) {
    if let Some(file_val) = file_segment_to_ob11_value(f) {
        let mut data = Map::new();
        data.insert("file".into(), Value::String(file_val));
        out.push(Ob11Segment::new(ob_type, Value::Object(data)));
    }
}

async fn upload_file_via_api(
    api: &dyn PhiliaApi,
    scene: &str,
    id: &str,
    f: &FileSegment,
) -> Result<()> {
    let file_path = match f.data {
        philia_protocol::FileDataKind::Id => f.id.clone().unwrap_or_default(),
        philia_protocol::FileDataKind::Path => f.path.clone().unwrap_or_default(),
        philia_protocol::FileDataKind::Binary => {
            let b64 = f.binary.as_deref().unwrap_or("");
            let input = if b64.starts_with("base64://") {
                b64.to_string()
            } else {
                format!("base64://{b64}")
            };
            api.upload_cache_file(&input).await?
        }
        philia_protocol::FileDataKind::Url => {
            let url = f.url.as_deref().unwrap_or("");
            api.upload_cache_file(url).await?
        }
    };
    let target_id = id.parse::<i64>().unwrap_or(0);
    if scene == "user" {
        api.call_raw(
            "upload_private_file",
            json!({
                "user_id": target_id,
                "file": file_path,
                "name": f.name,
            }),
        )
        .await?;
    } else {
        api.call_raw(
            "upload_group_file",
            json!({
                "group_id": target_id,
                "file": file_path,
                "name": f.name,
            }),
        )
        .await?;
    }
    Ok(())
}
