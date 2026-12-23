#![allow(clippy::type_complexity)]

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use axum::Router;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::post;
use futures_util::SinkExt;
use philia_milky::{
    FileHandler, FileScene, MessageScene, MilkyApiConverter, MilkyEvent, MilkyEventConverter,
    MilkyHttpWsClient, MilkyTransport, RequestScene, decode_file_id, decode_message_id,
    decode_request_id, encode_file_id, encode_message_id, encode_request_id, milky_to_philia,
    philia_to_milky,
};
use philia_protocol::{
    FileDataKind, FileSegment, ForwardNode, MemberRole, MessageSegment, PhiliaApi, UserInfo,
};
use philia_util::{MatchMode, ModeMatch, PhiliaError, Result, StringOrList};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::mpsc;

#[derive(Default)]
struct MockTransport {
    calls: Mutex<Vec<(String, Value)>>,
    handler: Option<Box<dyn Fn(&str, &Value) -> Result<Value> + Send + Sync>>,
}

impl MockTransport {
    fn with_handler(f: impl Fn(&str, &Value) -> Result<Value> + Send + Sync + 'static) -> Self {
        Self {
            calls: Mutex::new(Vec::new()),
            handler: Some(Box::new(f)),
        }
    }

    fn recorded(&self) -> Vec<(String, Value)> {
        self.calls.lock().unwrap().clone()
    }
}

#[async_trait]
impl MilkyTransport for MockTransport {
    async fn request(&self, action: &str, params: Value) -> Result<Value> {
        self.calls
            .lock()
            .unwrap()
            .push((action.to_string(), params.clone()));
        if let Some(ref f) = self.handler {
            return f(action, &params);
        }
        Ok(json!({}))
    }
}

struct StubFileHandler;

#[async_trait]
impl FileHandler for StubFileHandler {
    async fn resolve_file_url(&self, id: &str) -> Result<String> {
        Ok(format!("https://resolved.test/{id}"))
    }

    async fn upload_file(&self, scene: &str, peer_id: &str, file: &FileSegment) -> Result<String> {
        Ok(format!("uploaded:{scene}:{peer_id}:{}", file.name))
    }
}

fn default_mock_transport() -> Arc<MockTransport> {
    Arc::new(MockTransport::with_handler(|action, params| match action {
        "get_impl_info" => Ok(json!({
            "impl_name": "TestMilky",
            "impl_version": "1.3.0",
            "qq_protocol_type": "linux",
            "qq_protocol_version": "9.0.0",
            "milky_version": "1.3"
        })),
        "get_login_info" => Ok(json!({ "uin": 10000, "nickname": "BotUser" })),
        "get_friend_info" => {
            let uid = params["user_id"].as_u64().unwrap_or(1);
            Ok(json!({
                "friend": { "user_id": uid, "nickname": format!("user-{uid}"), "remark": "rem" }
            }))
        }
        "get_friend_list" => Ok(json!({
            "friends": [
                { "user_id": 101, "nickname": "Alice" },
                { "user_id": 102, "nickname": "Bob" }
            ]
        })),
        "get_group_info" => {
            let gid = params["group_id"].as_u64().unwrap_or(200);
            Ok(json!({
                "group": { "group_id": gid, "group_name": format!("group-{gid}") }
            }))
        }
        "get_group_list" => Ok(json!({
            "groups": [
                { "group_id": 200, "group_name": "G200" },
                { "group_id": 201, "name": "G201Legacy" }
            ]
        })),
        "get_group_member_info" => {
            let gid = params["group_id"].as_u64().unwrap_or(200);
            let uid = params["user_id"].as_u64().unwrap_or(1);
            let role = if uid == 999 { "owner" } else { "member" };
            Ok(json!({
                "member": {
                    "group_id": gid,
                    "user_id": uid,
                    "nickname": format!("member-{uid}"),
                    "card": format!("card-{uid}"),
                    "title": "",
                    "level": 5,
                    "role": role,
                    "join_time": 1,
                    "last_sent_time": 2,
                    "shut_up_end_time": 0
                }
            }))
        }
        "get_group_member_list" => {
            let gid = params["group_id"].as_u64().unwrap_or(200);
            Ok(json!({
                "members": [
                    { "group_id": gid, "user_id": 999, "nickname": "Owner", "card": "", "title": "", "level": 1, "role": "owner", "join_time": 1, "last_sent_time": 2, "shut_up_end_time": 0 },
                    { "group_id": gid, "user_id": 300, "nickname": "Carol", "card": "C", "title": "", "level": 2, "role": "admin", "join_time": 1, "last_sent_time": 2, "shut_up_end_time": 0 }
                ]
            }))
        }
        "get_message" => {
            let scene = params["message_scene"].as_str().unwrap_or("group");
            let peer_id = params["peer_id"].as_u64().unwrap_or(200);
            let seq = params["message_seq"].as_u64().unwrap_or(1);
            Ok(json!({
                "message": {
                    "message_scene": scene,
                    "peer_id": peer_id,
                    "sender_id": 300,
                    "message_seq": seq,
                    "time": 1700000000,
                    "segments": [{ "type": "text", "data": { "text": "hello" } }],
                    "group": { "group_id": peer_id, "group_name": "TestGroup" },
                    "group_member": {
                        "group_id": peer_id,
                        "user_id": 300,
                        "nickname": "Carol",
                        "card": "C",
                        "title": "",
                        "level": 2,
                        "role": "admin",
                        "join_time": 1,
                        "last_sent_time": 2,
                        "shut_up_end_time": 0
                    }
                }
            }))
        }
        "send_private_message" | "send_group_message" => {
            Ok(json!({ "message_seq": 77, "time": 1700000100 }))
        }
        "upload_private_file" => Ok(json!({ "file_id": "priv-up-1" })),
        "upload_group_file" => Ok(json!({ "file_id": "grp-up-1" })),
        "get_resource_temp_url" => Ok(json!({ "url": "https://cdn.test/res" })),
        "get_private_file_download_url" => Ok(json!({ "download_url": "https://cdn.test/priv" })),
        "get_group_file_download_url" => Ok(json!({ "download_url": "https://cdn.test/grp" })),
        "get_history_messages" => Ok(json!({
            "messages": [{
                "message_scene": "friend",
                "peer_id": 101,
                "sender_id": 101,
                "message_seq": 5,
                "time": 1700000005,
                "segments": [{ "type": "text", "data": { "text": "hist" } }],
                "friend": { "user_id": 101, "nickname": "Alice" }
            }]
        })),
        "get_forwarded_messages" => Ok(json!({
            "messages": [
                {
                    "sender_name": "SenderOne",
                    "name": "LegacyOne",
                    "avatar_url": "https://img.test/1.png",
                    "time": 1700000001,
                    "segments": [{ "type": "text", "data": { "text": "fwd1" } }]
                },
                {
                    "name": "LegacyOnly",
                    "avatar_url": "https://img.test/2.png",
                    "time": 1700000002,
                    "segments": [{ "type": "text", "data": { "text": "fwd2" } }]
                }
            ]
        })),
        "get_group_announcement_list" => Ok(json!({
            "announcements": [
                {
                    "group_id": 200,
                    "announcement_id": "a1",
                    "user_id": 999,
                    "time": 1700000010,
                    "content": "with image",
                    "image_url": "https://img.test/a1.png"
                },
                {
                    "group_id": 200,
                    "announcement_id": "a2",
                    "user_id": 999,
                    "time": 1700000011,
                    "content": "no image",
                    "image_url": ""
                }
            ]
        })),
        "get_group_notifications" => Ok(json!({
            "notifications": [
                {
                    "type": "join_request",
                    "group_id": 200,
                    "notification_seq": 10,
                    "initiator_id": 300,
                    "state": "pending",
                    "comment": "let me in"
                },
                {
                    "type": "invited_join_request",
                    "group_id": 200,
                    "notification_seq": 11,
                    "initiator_id": 300,
                    "target_user_id": 400,
                    "state": "pending"
                }
            ]
        })),
        "get_friend_requests" => Ok(json!({
            "requests": [{
                "request_id": "fr-1",
                "time": 1700000020,
                "initiator_id": 101,
                "state": "pending",
                "comment": "hi"
            }]
        })),
        "get_group_files" => Ok(json!({ "files": [], "folders": [] })),
        _ => Ok(json!({})),
    }))
}

// ---------------------------------------------------------------------------
// 1. Common ID Codec Tests
// ---------------------------------------------------------------------------

#[test]
fn codec_message_id_round_trip_all_scenes() {
    for scene in [
        MessageScene::Friend,
        MessageScene::Group,
        MessageScene::Temp,
    ] {
        let encoded = encode_message_id(scene, 123_456_789, 987_654);
        let decoded = decode_message_id(&encoded).unwrap();
        assert_eq!(decoded, (scene, 123_456_789, 987_654));
    }
}

#[test]
fn codec_message_id_rejects_short_or_bad_scene() {
    assert!(decode_message_id("AA").is_err());
    assert!(decode_message_id("!!!").is_err());
}

#[test]
fn codec_file_id_round_trip_and_fallback() {
    let res = encode_file_id(FileScene::Resource, "res-abc", None);
    assert_eq!(
        decode_file_id(&res),
        (FileScene::Resource, "res-abc".into(), None)
    );

    let priv_f = encode_file_id(FileScene::Private, "priv-123", Some(4242));
    assert_eq!(
        decode_file_id(&priv_f),
        (FileScene::Private, "priv-123".into(), Some(4242))
    );

    let grp_f = encode_file_id(FileScene::Group, "grp-999", Some(8888));
    assert_eq!(
        decode_file_id(&grp_f),
        (FileScene::Group, "grp-999".into(), Some(8888))
    );

    assert_eq!(
        decode_file_id("plain-resource-id"),
        (FileScene::Resource, "plain-resource-id".into(), None)
    );
}

#[test]
fn codec_request_id_round_trip_and_errors() {
    for scene in [
        RequestScene::Friend,
        RequestScene::Group,
        RequestScene::GroupInvitation,
    ] {
        let encoded = encode_request_id(scene, "200:77");
        assert_eq!(
            decode_request_id(&encoded).unwrap(),
            (scene, "200:77".into())
        );
    }
    assert!(decode_request_id("invalid-no-pipe").is_err());
    assert!(decode_request_id("abc|123").is_err());
    assert!(decode_request_id("9|123").is_err());
}

// ---------------------------------------------------------------------------
// 2. Message Conversion Tests
// ---------------------------------------------------------------------------

#[test]
fn milky_to_philia_converts_all_1_3_segments() {
    let segments = vec![
        json!({ "type": "text", "data": { "text": "hi " } }),
        json!({ "type": "mention", "data": { "user_id": 20002, "name": "Bob" } }),
        json!({ "type": "mention_all", "data": {} }),
        json!({ "type": "face", "data": { "face_id": "14", "is_large": true } }),
        json!({ "type": "reply", "data": { "message_seq": 9 } }),
        json!({
            "type": "image",
            "data": {
                "resource_id": "img-1",
                "temp_url": "https://example.test/img.png",
                "summary": "[img]",
                "sub_type": "sticker"
            }
        }),
        json!({ "type": "record", "data": { "resource_id": "rec-1", "temp_url": "", "duration": 5 } }),
        json!({ "type": "video", "data": { "resource_id": "vid-1", "temp_url": "", "width": 320, "height": 240, "duration": 10 } }),
        json!({ "type": "file", "data": { "file_id": "f-1", "file_name": "notes.txt", "file_size": 128 } }),
        json!({ "type": "forward", "data": { "forward_id": "fwd-1", "title": "t", "preview": [], "summary": "s" } }),
        json!({ "type": "market_face", "data": { "emoji_package_id": 1, "emoji_id": "e1", "key": "k1", "summary": "s", "url": "https://x" } }),
        json!({ "type": "light_app", "data": { "app_name": "demo", "json_payload": "{}" } }),
        json!({ "type": "xml", "data": { "service_id": 35, "xml_payload": "<msg/>" } }),
        json!({ "type": "markdown", "data": { "content": "**bold**" } }),
    ];

    let conv = milky_to_philia(MessageScene::Friend, 10001, &segments);
    assert_eq!(conv.segments.len(), 14);
    assert_eq!(conv.segments[0], MessageSegment::text("hi "));
    assert_eq!(
        conv.segments[1],
        MessageSegment::mention_user("20002", None)
    );
    assert_eq!(conv.segments[2], MessageSegment::mention_all());
    match &conv.segments[3] {
        MessageSegment::Extend { extend, .. } => assert_eq!(extend, "Milky.face"),
        other => panic!("expected extend, got {other:?}"),
    }
    match &conv.segments[4] {
        MessageSegment::Reply { data, .. } => {
            assert_eq!(
                decode_message_id(data).unwrap(),
                (MessageScene::Friend, 10001, 9)
            );
        }
        other => panic!("expected reply, got {other:?}"),
    }
    match &conv.segments[5] {
        MessageSegment::Image(f) => {
            assert_eq!(f.data, FileDataKind::Url);
            assert_eq!(f.url.as_deref(), Some("https://example.test/img.png"));
            assert_eq!(f.summary.as_deref(), Some("[img]"));
        }
        other => panic!("expected image, got {other:?}"),
    }
    match &conv.segments[6] {
        MessageSegment::Voice(f) => {
            assert_eq!(f.data, FileDataKind::Id);
            assert_eq!(
                decode_file_id(f.id.as_deref().unwrap()).0,
                FileScene::Resource
            );
        }
        other => panic!("expected voice, got {other:?}"),
    }
    match &conv.segments[7] {
        MessageSegment::Video(f) => assert_eq!(f.data, FileDataKind::Id),
        other => panic!("expected video, got {other:?}"),
    }
    match &conv.segments[8] {
        MessageSegment::File(f) => {
            assert_eq!(f.name, "notes.txt");
            assert_eq!(f.size, Some(128));
            assert_eq!(
                decode_file_id(f.id.as_deref().unwrap()),
                (FileScene::Private, "f-1".into(), Some(10001))
            );
        }
        other => panic!("expected file, got {other:?}"),
    }
    match &conv.segments[13] {
        MessageSegment::Text {
            data,
            markdown,
            url,
        } => {
            assert_eq!(data, "**bold**");
            assert_eq!(markdown.as_deref(), Some("**bold**"));
            assert!(url.is_none());
        }
        other => panic!("expected markdown text, got {other:?}"),
    }
    assert!(conv.summary.contains("hi "));
    assert!(conv.summary.contains("@20002"));
    assert!(conv.summary.contains("@all"));
    assert!(conv.summary.contains("**bold**"));
}

#[test]
fn milky_to_philia_file_scene_for_group_and_temp() {
    let seg = vec![json!({
        "type": "file",
        "data": { "file_id": "doc-1", "file_name": "doc.pdf", "file_size": 4096 }
    })];
    let grp = milky_to_philia(MessageScene::Group, 555, &seg);
    if let MessageSegment::File(f) = &grp.segments[0] {
        assert_eq!(
            decode_file_id(f.id.as_deref().unwrap()),
            (FileScene::Group, "doc-1".into(), Some(555))
        );
    } else {
        panic!("expected file");
    }

    let tmp = milky_to_philia(MessageScene::Temp, 777, &seg);
    if let MessageSegment::File(f) = &tmp.segments[0] {
        assert_eq!(
            decode_file_id(f.id.as_deref().unwrap()),
            (FileScene::Resource, "doc-1".into(), None)
        );
    } else {
        panic!("expected file");
    }
}

#[test]
fn milky_to_philia_handles_null_empty_raw_and_unknown() {
    let conv = milky_to_philia(
        MessageScene::Friend,
        1,
        &[
            Value::Null,
            json!({ "type": "text", "data": { "text": "" } }),
            json!("raw string"),
            json!({ "type": "future_seg", "data": { "x": 1 } }),
        ],
    );
    assert_eq!(conv.segments.len(), 2);
    assert_eq!(conv.segments[0], MessageSegment::text("raw string"));
    assert!(matches!(conv.segments[1], MessageSegment::Text { .. }));
}

#[tokio::test]
async fn philia_to_milky_converts_markdown_mentions_reply_and_all_file_modes() {
    let reply_id = encode_message_id(MessageScene::Group, 200, 42);
    let segments = vec![
        MessageSegment::Text {
            data: "fallback".into(),
            markdown: Some("# Heading".into()),
            url: None,
        },
        MessageSegment::text("plain"),
        MessageSegment::mention_user("12345", None),
        MessageSegment::mention_all(),
        MessageSegment::reply(&reply_id, Some("hi".into())),
        MessageSegment::Image(FileSegment::from_binary("a.png", "AQID")),
        MessageSegment::Image(FileSegment::from_binary("b.png", "base64://BAUG")),
        MessageSegment::Voice(FileSegment::from_path("v1.amr", "/tmp/v1.amr")),
        MessageSegment::Voice(FileSegment::from_path("v2.amr", "file:///tmp/v2.amr")),
        MessageSegment::Video(FileSegment::from_url("v.mp4", "https://cdn.test/v.mp4")),
        MessageSegment::Video(FileSegment::from_id("v2.mp4", "vid-id")),
        MessageSegment::Audio(FileSegment::from_url("a.mp3", "https://cdn.test/a.mp3")),
        MessageSegment::File(FileSegment::from_url("d.txt", "https://cdn.test/d.txt")),
        MessageSegment::Extend {
            extend: "Milky.face".into(),
            data: json!({ "type": "face", "data": { "face_id": "1" } }),
        },
        MessageSegment::Extend {
            extend: "Milky.unknown".into(),
            data: json!({ "type": "unknown" }),
        },
        MessageSegment::Extend {
            extend: "Other.ext".into(),
            data: json!({ "x": 1 }),
        },
        MessageSegment::Platform {
            matcher: ModeMatch {
                mode: MatchMode::Include,
                list: StringOrList::One("Milky".into()),
            },
            data: json!({ "type": "text", "data": { "text": "matched" } }),
        },
        MessageSegment::Platform {
            matcher: ModeMatch {
                mode: MatchMode::Exclude,
                list: StringOrList::One("Milky".into()),
            },
            data: json!({ "type": "text", "data": { "text": "excluded" } }),
        },
        MessageSegment::Button { data: vec![] },
    ];

    let out = philia_to_milky(&StubFileHandler, "group", "200", &segments)
        .await
        .unwrap();

    assert_eq!(
        out.segments[0],
        json!({ "type": "markdown", "data": { "content": "# Heading" } })
    );
    assert_eq!(
        out.segments[1],
        json!({ "type": "text", "data": { "text": "plain" } })
    );
    assert_eq!(
        out.segments[2],
        json!({ "type": "mention", "data": { "user_id": 12345 } })
    );
    assert_eq!(
        out.segments[3],
        json!({ "type": "mention_all", "data": {} })
    );
    assert_eq!(
        out.segments[4],
        json!({ "type": "reply", "data": { "message_seq": 42 } })
    );
    assert_eq!(out.segments[5]["data"]["uri"], "base64://AQID");
    assert_eq!(out.segments[6]["data"]["uri"], "base64://BAUG");
    assert_eq!(out.segments[7]["data"]["uri"], "file:///tmp/v1.amr");
    assert_eq!(out.segments[8]["data"]["uri"], "file:///tmp/v2.amr");
    assert_eq!(out.segments[9]["data"]["uri"], "https://cdn.test/v.mp4");
    assert_eq!(
        out.segments[10]["data"]["uri"],
        "https://resolved.test/vid-id"
    );
    assert_eq!(
        out.segments[11],
        json!({ "type": "face", "data": { "face_id": "1" } })
    );
    assert_eq!(
        out.segments[12],
        json!({ "type": "text", "data": { "text": "matched" } })
    );
    assert_eq!(out.segments.len(), 13);
    assert_eq!(
        out.file_ids,
        vec![
            "uploaded:group:200:a.mp3".to_string(),
            "uploaded:group:200:d.txt".to_string(),
        ]
    );
}

// ---------------------------------------------------------------------------
// 3. Event Converter Tests (20+ variants)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn event_converter_message_receive_friend_group_temp() {
    let api = Arc::new(MilkyApiConverter::new(default_mock_transport()));
    let conv = MilkyEventConverter::new(api);

    let friend_ev = conv
        .convert(&MilkyEvent {
            time: 100,
            self_id: 1,
            event_type: "message_receive".into(),
            data: json!({
                "message_scene": "friend",
                "peer_id": 101,
                "sender_id": 101,
                "message_seq": 1,
                "time": 100,
                "segments": [{ "type": "text", "data": { "text": "hi" } }],
                "friend": { "user_id": 101, "nickname": "Alice" }
            }),
        })
        .await
        .unwrap();
    assert_eq!(friend_ev.scene, "user");
    assert_eq!(friend_ev.user.name, "Alice");
    assert!(friend_ev.raw.is_some());

    let group_ev = conv
        .convert(&MilkyEvent {
            time: 101,
            self_id: 1,
            event_type: "message_receive".into(),
            data: json!({
                "message_scene": "group",
                "peer_id": 200,
                "sender_id": 300,
                "message_seq": 2,
                "time": 101,
                "segments": [{ "type": "text", "data": { "text": "grp" } }],
                "group": { "group_id": 200, "group_name": "TestGroup" },
                "group_member": {
                    "group_id": 200, "user_id": 300, "nickname": "Carol",
                    "card": "CarolCard", "title": "VIP", "level": 3, "role": "admin",
                    "join_time": 1, "last_sent_time": 2, "shut_up_end_time": 0
                }
            }),
        })
        .await
        .unwrap();
    assert_eq!(group_ev.scene, "group");
    assert_eq!(group_ev.member.unwrap().role, Some(MemberRole::Admin));
    assert_eq!(group_ev.group.unwrap().name, "TestGroup");

    let temp_ev = conv
        .convert(&MilkyEvent {
            time: 102,
            self_id: 1,
            event_type: "message_receive".into(),
            data: json!({
                "message_scene": "temp",
                "peer_id": 400,
                "sender_id": 400,
                "message_seq": 3,
                "time": 102,
                "segments": [{ "type": "text", "data": { "text": "temp" } }]
            }),
        })
        .await
        .unwrap();
    assert_eq!(temp_ev.scene, "user");
    assert_eq!(temp_ev.user.id, "400");
}

#[tokio::test]
async fn event_converter_recall_and_admin_change_fallbacks() {
    let api = Arc::new(MilkyApiConverter::new(default_mock_transport()));
    let conv = MilkyEventConverter::new(api);

    let recall = conv
        .convert(&MilkyEvent {
            time: 110,
            self_id: 1,
            event_type: "message_recall".into(),
            data: json!({
                "message_scene": "group",
                "peer_id": 200,
                "message_seq": 11,
                "sender_id": 300,
                "operator_id": 500
            }),
        })
        .await
        .unwrap();
    assert_eq!(recall.scene, "group_message_recall");
    assert_eq!(recall.user.id, "500");
    assert_eq!(recall.target.unwrap().id, "300");

    let friend_recall = conv
        .convert(&MilkyEvent {
            time: 111,
            self_id: 1,
            event_type: "message_recall".into(),
            data: json!({
                "message_scene": "friend",
                "peer_id": 101,
                "message_seq": 12,
                "sender_id": 101,
                "operator_id": 101
            }),
        })
        .await
        .unwrap();
    assert_eq!(friend_recall.scene, "user_message_recall");
    assert_eq!(friend_recall.is_self, Some(true));

    let admin_op = conv
        .convert(&MilkyEvent {
            time: 112,
            self_id: 1,
            event_type: "group_admin_change".into(),
            data: json!({ "group_id": 200, "user_id": 300, "operator_id": 888, "is_set": true }),
        })
        .await
        .unwrap();
    assert_eq!(admin_op.user.id, "888");
    assert_eq!(admin_op.target.unwrap().id, "300");
    assert_eq!(admin_op.change, Some(json!({ "role": "admin" })));

    let admin_no_op = conv
        .convert(&MilkyEvent {
            time: 113,
            self_id: 1,
            event_type: "group_admin_change".into(),
            data: json!({ "group_id": 200, "user_id": 300, "is_set": false }),
        })
        .await
        .unwrap();
    assert_eq!(admin_no_op.user.id, "999");
    assert_eq!(admin_no_op.change, Some(json!({ "role": "member" })));
}

#[tokio::test]
async fn event_converter_requests_notifications_and_notices() {
    let api = Arc::new(MilkyApiConverter::new(default_mock_transport()));
    let conv = MilkyEventConverter::new(api);

    let offline = conv
        .convert(&MilkyEvent {
            time: 120,
            self_id: 1,
            event_type: "bot_offline".into(),
            data: json!({ "reason": "kicked" }),
        })
        .await
        .unwrap();
    assert_eq!(offline.scene, "bot_offline");
    assert_eq!(offline.reason.as_deref(), Some("kicked"));

    let fr = conv
        .convert(&MilkyEvent {
            time: 121,
            self_id: 1,
            event_type: "friend_request".into(),
            data: json!({ "request_id": "r1", "initiator_id": 101, "state": "pending", "comment": "hi" }),
        })
        .await
        .unwrap();
    assert_eq!(fr.id, encode_request_id(RequestScene::Friend, "r1"));
    assert_eq!(fr.scene, "user_add");

    let gr = conv
        .convert(&MilkyEvent {
            time: 122,
            self_id: 1,
            event_type: "group_request".into(),
            data: json!({ "request_id": "gr1", "group_id": 200, "initiator_id": 300, "request_type": "invite", "invitee_id": 400, "state": "pending" }),
        })
        .await
        .unwrap();
    assert_eq!(gr.scene, "group_add");
    assert_eq!(gr.target.unwrap().id, "400");

    let gi = conv
        .convert(&MilkyEvent {
            time: 123,
            self_id: 1,
            event_type: "group_invitation".into(),
            data: json!({ "request_id": "gi1", "group_id": 200, "initiator_id": 300, "state": "pending" }),
        })
        .await
        .unwrap();
    assert_eq!(
        gi.id,
        encode_request_id(RequestScene::GroupInvitation, "gi1")
    );
    assert_eq!(gi.scene, "group_invite");

    let notif = conv
        .convert(&MilkyEvent {
            time: 124,
            self_id: 1,
            event_type: "group_notification".into(),
            data: json!({
                "type": "invited_join_request",
                "group_id": 200,
                "notification_seq": 99,
                "initiator_id": 300,
                "target_user_id": 400,
                "state": "pending"
            }),
        })
        .await
        .unwrap();
    assert_eq!(notif.scene, "group_invite");
    assert_eq!(
        notif.id,
        encode_request_id(RequestScene::GroupInvitation, "200:99")
    );
    assert_eq!(notif.target.unwrap().id, "400");

    let disband = conv
        .convert(&MilkyEvent {
            time: 125,
            self_id: 1,
            event_type: "group_disband".into(),
            data: json!({ "group_id": 200, "operator_id": 999 }),
        })
        .await
        .unwrap();
    assert_eq!(disband.scene, "group_disband");
    assert_eq!(disband.group.unwrap().id, "200");

    let pin = conv
        .convert(&MilkyEvent {
            time: 126,
            self_id: 1,
            event_type: "peer_pin_change".into(),
            data: json!({ "message_scene": "group", "peer_id": 200, "is_pinned": true }),
        })
        .await
        .unwrap();
    assert_eq!(pin.scene, "peer_pin_change");
}

#[tokio::test]
async fn event_converter_nudges_files_reactions_mutes_and_unknown() {
    let api = Arc::new(MilkyApiConverter::new(default_mock_transport()));
    let conv = MilkyEventConverter::new(api);

    let fnudge = conv
        .convert(&MilkyEvent {
            time: 130,
            self_id: 1,
            event_type: "friend_nudge".into(),
            data: json!({ "user_id": 101, "is_self_send": true, "is_self_receive": false }),
        })
        .await
        .unwrap();
    assert_eq!(fnudge.scene, "user_poke");
    assert_eq!(fnudge.is_self, Some(true));
    assert!(fnudge.is_self_target.is_none());

    let ffile = conv
        .convert(&MilkyEvent {
            time: 131,
            self_id: 1,
            event_type: "friend_file_upload".into(),
            data: json!({ "user_id": 101, "file_id": "f1", "file_name": "a.zip", "file_size": 9, "is_self": true }),
        })
        .await
        .unwrap();
    assert_eq!(ffile.scene, "user_file_upload");
    assert_eq!(ffile.is_self, Some(true));
    assert_eq!(
        decode_file_id(ffile.file.unwrap().id.as_deref().unwrap()).0,
        FileScene::Private
    );

    let essence = conv
        .convert(&MilkyEvent {
            time: 132,
            self_id: 1,
            event_type: "group_essence_message_change".into(),
            data: json!({ "group_id": 200, "message_seq": 10, "is_set": true }),
        })
        .await
        .unwrap();
    assert_eq!(essence.scene, "group_essence_message_add");

    let inc = conv
        .convert(&MilkyEvent {
            time: 133,
            self_id: 1,
            event_type: "group_member_increase".into(),
            data: json!({ "group_id": 200, "user_id": 300, "operator_id": 999, "invitor_id": 101 }),
        })
        .await
        .unwrap();
    assert_eq!(inc.scene, "group_member_add");
    assert!(inc.operator.is_some());
    assert!(inc.invitor.is_some());

    let dec = conv
        .convert(&MilkyEvent {
            time: 134,
            self_id: 1,
            event_type: "group_member_decrease".into(),
            data: json!({ "group_id": 200, "user_id": 300, "operator_id": 999 }),
        })
        .await
        .unwrap();
    assert_eq!(dec.scene, "group_member_del");
    assert!(dec.operator.is_some());

    let name = conv
        .convert(&MilkyEvent {
            time: 135,
            self_id: 1,
            event_type: "group_name_change".into(),
            data: json!({ "group_id": 200, "new_group_name": "Renamed", "operator_id": 999 }),
        })
        .await
        .unwrap();
    assert_eq!(name.change, Some(json!({ "name": "Renamed" })));

    let react = conv
        .convert(&MilkyEvent {
            time: 136,
            self_id: 1,
            event_type: "group_message_reaction".into(),
            data: json!({ "group_id": 200, "user_id": 300, "message_seq": 11, "face_id": "76", "reaction_type": "face", "is_add": false }),
        })
        .await
        .unwrap();
    assert_eq!(react.scene, "group_message_reaction_del");
    assert_eq!(react.reaction.unwrap().id, "76");

    let gmute = conv
        .convert(&MilkyEvent {
            time: 137,
            self_id: 1,
            event_type: "group_mute".into(),
            data: json!({ "group_id": 200, "user_id": 300, "operator_id": 999, "duration": 120 }),
        })
        .await
        .unwrap();
    assert_eq!(gmute.change, Some(json!({ "mute_time": 120 })));

    let gwhole = conv
        .convert(&MilkyEvent {
            time: 138,
            self_id: 1,
            event_type: "group_whole_mute".into(),
            data: json!({ "group_id": 200, "operator_id": 999, "is_mute": true }),
        })
        .await
        .unwrap();
    assert_eq!(gwhole.change, Some(json!({ "whole_mute": true })));

    let gnudge_self = conv
        .convert(&MilkyEvent {
            time: 139,
            self_id: 1,
            event_type: "group_nudge".into(),
            data: json!({ "group_id": 200, "sender_id": 300, "receiver_id": 300 }),
        })
        .await
        .unwrap();
    assert!(gnudge_self.target.is_none());

    let gfile = conv
        .convert(&MilkyEvent {
            time: 140,
            self_id: 1,
            event_type: "group_file_upload".into(),
            data: json!({ "group_id": 200, "user_id": 300, "file_id": "gf1", "file_name": "g.pdf", "file_size": 100 }),
        })
        .await
        .unwrap();
    assert_eq!(gfile.scene, "group_file_upload");
    assert_eq!(
        decode_file_id(gfile.file.unwrap().id.as_deref().unwrap()).0,
        FileScene::Group
    );

    let err = conv
        .convert(&MilkyEvent {
            time: 1,
            self_id: 1,
            event_type: "no_such_event".into(),
            data: json!({}),
        })
        .await
        .unwrap_err();
    assert!(err.message.contains("no_such_event"));
}

// ---------------------------------------------------------------------------
// 4. API Converter & Cache Regression Tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn api_converter_version_and_caches_and_member_list_returns_user_ids() {
    let transport = default_mock_transport();
    let api = MilkyApiConverter::new(Arc::clone(&transport));

    let v = api.get_version().await.unwrap();
    assert_eq!(v.impl_info.name, "Milky");
    assert_eq!(v.impl_info.version, "1.3");
    assert_eq!(v.proto.id, "TestMilky");

    let s1 = api.get_self_info(false).await.unwrap();
    let s2 = api.get_self_info(false).await.unwrap();
    assert_eq!(s1.id, "10000");
    assert_eq!(s1, s2);
    let login_calls = transport
        .recorded()
        .iter()
        .filter(|(a, _)| a == "get_login_info")
        .count();
    assert_eq!(login_calls, 1);

    let friends = api.get_user_list(false).await.unwrap();
    assert_eq!(friends, vec!["101", "102"]);
    let groups = api.get_group_list(false).await.unwrap();
    assert_eq!(groups, vec!["200", "201"]);

    // Regression check: get_group_member_list must return member IDs, never group IDs
    let member_ids = api.get_group_member_list("200", false).await.unwrap();
    assert_eq!(member_ids, vec!["999", "300"]);
    assert!(!member_ids.contains(&"200".to_string()));

    let members = api.get_group_member_array("200", false).await.unwrap();
    assert_eq!(members.len(), 2);
    let cached_ids = api.get_group_member_list("200", false).await.unwrap();
    assert!(cached_ids.contains(&"999".to_string()) && cached_ids.contains(&"300".to_string()));

    api.clear_cache().await.unwrap();
    let _ = api.get_self_info(false).await.unwrap();
    let login_calls_after = transport
        .recorded()
        .iter()
        .filter(|(a, _)| a == "get_login_info")
        .count();
    assert_eq!(login_calls_after, 2);
}

#[tokio::test]
async fn api_converter_send_msg_history_forward_and_files() {
    let transport = default_mock_transport();
    let api = MilkyApiConverter::new(Arc::clone(&transport));

    let sent = api
        .send_msg("group", "200", vec![MessageSegment::text("hi")])
        .await
        .unwrap();
    assert_eq!(
        decode_message_id(&sent.id).unwrap(),
        (MessageScene::Group, 200, 77)
    );

    let empty_err = api.send_msg("group", "200", vec![]).await.unwrap_err();
    assert!(empty_err.message.contains("empty"));

    let multi = api
        .send_multi_msg(
            "group",
            "200",
            vec![ForwardNode {
                message: vec![MessageSegment::text("node1")],
                summary: None,
                time: None,
                user: Some(UserInfo {
                    id: "555".into(),
                    name: "Nick".into(),
                    ..Default::default()
                }),
                group: None,
            }],
        )
        .await
        .unwrap();
    assert_eq!(multi.len(), 1);

    let msg_id = encode_message_id(MessageScene::Group, 200, 12);
    let fetched = api.get_msg(&msg_id).await.unwrap();
    assert_eq!(fetched.scene, "group");
    api.del_msg(&msg_id).await.unwrap();
    let _ = api.send_msg_forward("user", "101", &msg_id).await.unwrap();

    let hist = api
        .get_chat_history("user", "101", Some(10), false)
        .await
        .unwrap();
    assert_eq!(hist.len(), 1);

    let res_f = api.get_file("plain-res").await.unwrap();
    assert_eq!(res_f.url.as_deref(), Some("https://cdn.test/res"));
    let priv_f = api
        .get_file(&encode_file_id(FileScene::Private, "pf", Some(101)))
        .await
        .unwrap();
    assert_eq!(priv_f.url.as_deref(), Some("https://cdn.test/priv"));
    let grp_f = api
        .get_file(&encode_file_id(FileScene::Group, "gf", Some(200)))
        .await
        .unwrap();
    assert_eq!(grp_f.url.as_deref(), Some("https://cdn.test/grp"));

    let fwd = api.get_forward_msg("fwd-1").await.unwrap();
    assert_eq!(fwd.len(), 2);
    assert_eq!(fwd[0].user.as_ref().unwrap().name, "SenderOne");
    assert_eq!(fwd[1].user.as_ref().unwrap().name, "LegacyOnly");
}

#[tokio::test]
async fn api_converter_set_request_validates_group_seq_strictly() {
    let transport = default_mock_transport();
    let api = MilkyApiConverter::new(Arc::clone(&transport));

    api.set_request(
        &encode_request_id(RequestScene::Friend, "fr-1"),
        true,
        None,
        false,
    )
    .await
    .unwrap();
    api.set_request(
        &encode_request_id(RequestScene::Group, "200:42"),
        true,
        None,
        false,
    )
    .await
    .unwrap();
    // Empty side must fall back to legacy request_id
    api.set_request(
        &encode_request_id(RequestScene::Group, ":42"),
        false,
        Some("no"),
        false,
    )
    .await
    .unwrap();
    api.set_request(
        &encode_request_id(RequestScene::GroupInvitation, "200:99"),
        true,
        None,
        false,
    )
    .await
    .unwrap();
    api.set_request(
        &encode_request_id(RequestScene::GroupInvitation, "legacy-inv"),
        false,
        None,
        false,
    )
    .await
    .unwrap();

    let calls = transport.recorded();
    assert_eq!(calls[0].0, "accept_friend_request");
    assert_eq!(calls[1].0, "accept_group_request");
    assert_eq!(calls[1].1["notification_seq"], 42);
    assert_eq!(calls[1].1["group_id"], 200);
    assert_eq!(calls[2].0, "reject_group_request");
    assert_eq!(calls[2].1["request_id"], ":42");
    assert_eq!(calls[3].0, "accept_group_invitation");
    assert_eq!(calls[3].1["invitation_seq"], 99);
    assert_eq!(calls[4].0, "reject_group_invitation");
    assert_eq!(calls[4].1["request_id"], "legacy-inv");
}

#[tokio::test]
async fn api_converter_call_raw_announcements_poke_reaction_like_and_group_fs() {
    let transport = default_mock_transport();
    let api = MilkyApiConverter::new(Arc::clone(&transport));

    let anns = api
        .call_raw("getGroupAnnounceList", json!({ "id": "200" }))
        .await
        .unwrap();
    let arr = anns.as_array().unwrap();
    assert_eq!(arr.len(), 2);
    assert!(arr[0].get("image").is_some());
    assert!(arr[1].get("image").is_none());

    api.call_raw(
        "sendGroupAnnounce",
        json!({ "id": "200", "content": "hello" }),
    )
    .await
    .unwrap();
    api.call_raw("delGroupAnnounce", json!({ "gid": "200", "id": "a1" }))
        .await
        .unwrap();
    api.call_raw(
        "sendPoke",
        json!({ "scene": "user", "id": "101", "tid": "10000" }),
    )
    .await
    .unwrap();
    api.call_raw(
        "sendPoke",
        json!({ "scene": "group", "id": "200", "tid": "300" }),
    )
    .await
    .unwrap();

    let msg_id = encode_message_id(MessageScene::Group, 200, 15);
    api.call_raw(
        "setReaction",
        json!({ "id": msg_id, "type": "face", "reaction": "76" }),
    )
    .await
    .unwrap();
    api.call_raw(
        "delReaction",
        json!({ "id": msg_id, "type": "face", "reaction": "76" }),
    )
    .await
    .unwrap();
    api.call_raw("sendUserLike", json!({ "id": "101", "count": 5 }))
        .await
        .unwrap();

    api.call_raw("getGroupFSDir", json!({ "id": "200", "dir": "/" }))
        .await
        .unwrap();
    api.call_raw("addGroupFSDir", json!({ "id": "200", "name": "docs" }))
        .await
        .unwrap();
    api.call_raw("delGroupFSFile", json!({ "id": "200", "fid": "f1" }))
        .await
        .unwrap();
    api.call_raw(
        "renameGroupFSFile",
        json!({ "id": "200", "fid": "f1", "dir": "/", "name": "new.txt" }),
    )
    .await
    .unwrap();
    api.call_raw(
        "moveGroupFSFile",
        json!({ "id": "200", "fid": "f1", "from": "/", "to": "/docs" }),
    )
    .await
    .unwrap();
    api.call_raw(
        "uploadGroupFSFile",
        json!({
            "id": "200",
            "dir": "/docs",
            "data": FileSegment::from_url("u.txt", "https://cdn.test/u.txt")
        }),
    )
    .await
    .unwrap();
    let gf = api
        .call_raw("getGroupFSFile", json!({ "id": "200", "fid": "f1" }))
        .await
        .unwrap();
    assert_eq!(gf["url"], "https://cdn.test/grp");

    let recorded = transport.recorded();
    let actions: Vec<&str> = recorded.iter().map(|(a, _)| a.as_str()).collect();
    assert!(actions.contains(&"send_group_announcement"));
    assert!(actions.contains(&"delete_group_announcement"));
    assert!(actions.contains(&"send_friend_nudge"));
    assert!(actions.contains(&"send_group_nudge"));
    assert!(actions.contains(&"send_group_message_reaction"));
    assert!(actions.contains(&"send_profile_like"));
    assert!(actions.contains(&"get_group_files"));
    assert!(actions.contains(&"create_group_folder"));
    assert!(actions.contains(&"delete_group_file"));
    assert!(actions.contains(&"rename_group_file"));
    assert!(actions.contains(&"move_group_file"));
    assert!(actions.contains(&"upload_group_file"));
    assert!(actions.contains(&"get_group_file_download_url"));
}

#[tokio::test]
async fn api_converter_del_group_protects_owner_unless_dismiss() {
    let transport = default_mock_transport();
    let api = MilkyApiConverter::new(Arc::clone(&transport));

    // Self is 10000 (member) -> quit_group called
    api.del_group("200", false, false).await.unwrap();
    assert!(transport.recorded().iter().any(|(a, _)| a == "quit_group"));

    // Verify request_array works with notification endpoint
    let reqs = api.get_request_array(None, None).await.unwrap();
    assert_eq!(reqs.len(), 3);
}

#[tokio::test]
async fn api_converter_set_info_and_set_group_member_info() {
    let transport = default_mock_transport();
    let api = MilkyApiConverter::new(Arc::clone(&transport));

    api.set_info(
        "group",
        "200",
        json!({ "name": "NewName", "avatar": "https://img/a.png", "whole_mute": true }),
    )
    .await
    .unwrap();
    api.set_group_member_info(
        "200",
        "300",
        json!({ "card": "C", "title": "T", "role": "admin", "mute_time": 60 }),
    )
    .await
    .unwrap();

    let actions: Vec<String> = transport.recorded().into_iter().map(|(a, _)| a).collect();
    assert!(actions.contains(&"set_group_name".into()));
    assert!(actions.contains(&"set_group_avatar".into()));
    assert!(actions.contains(&"set_group_whole_mute".into()));
    assert!(actions.contains(&"set_group_member_card".into()));
    assert!(actions.contains(&"set_group_member_special_title".into()));
    assert!(actions.contains(&"set_group_member_admin".into()));
    assert!(actions.contains(&"set_group_member_mute".into()));
}

// ---------------------------------------------------------------------------
// 5. Real Loopback HTTP + WebSocket Integration Test
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct LoopbackState {
    expected_token: String,
    ws_auth_seen: Arc<Mutex<Option<String>>>,
}

async fn api_handler(
    State(state): State<LoopbackState>,
    Path(action): Path<String>,
    headers: HeaderMap,
) -> impl IntoResponse {
    let auth = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if auth != format!("Bearer {}", state.expected_token) {
        return (
            StatusCode::UNAUTHORIZED,
            axum::Json(json!({ "status": "failed", "retcode": 401, "message": "unauthorized" })),
        );
    }

    match action.as_str() {
        "get_login_info" => (
            StatusCode::OK,
            axum::Json(json!({
                "status": "ok",
                "retcode": 0,
                "data": { "uin": 424242, "nickname": "LoopbackBot" }
            })),
        ),
        "http_error" => (
            StatusCode::INTERNAL_SERVER_ERROR,
            axum::Json(json!({ "error": "boom" })),
        ),
        "retcode_error" => (
            StatusCode::OK,
            axum::Json(json!({
                "status": "failed",
                "retcode": 1001,
                "message": "bad params"
            })),
        ),
        _ => (
            StatusCode::NOT_FOUND,
            axum::Json(json!({ "status": "failed", "retcode": 404, "message": "not found" })),
        ),
    }
}

#[tokio::test]
async fn http_ws_client_loopback_auth_errors_events_and_clean_close() {
    let state = LoopbackState {
        expected_token: "secret-tok-123".into(),
        ws_auth_seen: Arc::new(Mutex::new(None)),
    };
    let app = Router::new()
        .route("/milky/api/{action}", post(api_handler))
        .with_state(state.clone());

    let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_addr = http_listener.local_addr().unwrap();
    let http_server = tokio::spawn(async move {
        axum::serve(http_listener, app).await.unwrap();
    });

    // Include trailing slashes to verify normalization
    let http_client = Arc::new(
        MilkyHttpWsClient::new(
            format!("http://{http_addr}/milky///"),
            Some("secret-tok-123".into()),
        )
        .unwrap(),
    );

    assert_eq!(
        http_client.build_api_url("get_login_info").unwrap().path(),
        "/milky/api/get_login_info"
    );
    assert_eq!(
        http_client.build_event_url().unwrap().as_str(),
        format!("ws://{http_addr}/milky/event")
    );

    // Valid call
    let data = http_client
        .request("get_login_info", json!({}))
        .await
        .unwrap();
    assert_eq!(data["uin"], 424242);

    // HTTP 500 error
    let err_500: PhiliaError = http_client
        .request("http_error", json!({}))
        .await
        .unwrap_err();
    assert!(err_500.message.contains("500"));

    // retcode != 0 error
    let err_ret: PhiliaError = http_client
        .request("retcode_error", json!({}))
        .await
        .unwrap_err();
    assert!(err_ret.message.contains("bad params"));

    // Real tokio-tungstenite WebSocket loopback server verifying Bearer header & event streaming
    let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_addr = ws_listener.local_addr().unwrap();
    let ws_auth_seen = Arc::clone(&state.ws_auth_seen);
    let ws_server = tokio::spawn(async move {
        if let Ok((stream, _)) = ws_listener.accept().await {
            let auth_cell = Arc::clone(&ws_auth_seen);
            let ws_stream = tokio_tungstenite::accept_hdr_async(
                stream,
                move |req: &tokio_tungstenite::tungstenite::handshake::server::Request, resp| {
                    let auth = req
                        .headers()
                        .get("authorization")
                        .and_then(|v| v.to_str().ok())
                        .map(ToString::to_string);
                    *auth_cell.lock().unwrap() = auth;
                    Ok(resp)
                },
            )
            .await
            .unwrap();
            let (mut write, _read) = futures_util::StreamExt::split(ws_stream);
            let ev = json!({
                "time": 1700000500,
                "self_id": 424242,
                "event_type": "bot_offline",
                "data": { "reason": "test_disconnect" }
            });
            let _ = write
                .send(tokio_tungstenite::tungstenite::Message::Text(
                    ev.to_string().into(),
                ))
                .await;
            tokio::time::sleep(std::time::Duration::from_secs(5)).await;
        }
    });

    let ws_client = Arc::new(
        MilkyHttpWsClient::new(
            format!("http://{ws_addr}/milky///"),
            Some("secret-tok-123".into()),
        )
        .unwrap(),
    );
    let (tx, mut rx) = mpsc::channel(8);
    ws_client.start_events(tx).await.unwrap();

    let ev = tokio::time::timeout(std::time::Duration::from_secs(3), rx.recv())
        .await
        .expect("timed out waiting for ws event")
        .expect("channel closed unexpectedly");
    assert_eq!(ev.event_type, "bot_offline");
    assert_eq!(ev.data["reason"], "test_disconnect");
    assert_eq!(
        state.ws_auth_seen.lock().unwrap().as_deref(),
        Some("Bearer secret-tok-123")
    );

    ws_client.close().await;
    http_server.abort();
    ws_server.abort();
}

#[tokio::test]
async fn event_converter_forwarded_message_prefers_sender_name() {
    let api = Arc::new(MilkyApiConverter::new(default_mock_transport()));
    let conv = MilkyEventConverter::new(api);

    let with_sender = conv
        .convert_incoming_forwarded_message(&philia_milky::IncomingForwardedMessage {
            message_seq: Some(1),
            sender_name: Some("Preferred".into()),
            name: Some("Legacy".into()),
            avatar_url: Some("https://a/1.png".into()),
            time: 100,
            segments: vec![json!({ "type": "text", "data": { "text": "hello" } })],
        })
        .await;
    assert_eq!(with_sender.user.unwrap().name, "Preferred");

    let legacy_only = conv
        .convert_incoming_forwarded_message(&philia_milky::IncomingForwardedMessage {
            message_seq: None,
            sender_name: None,
            name: Some("Fallback".into()),
            avatar_url: None,
            time: 101,
            segments: vec![json!({ "type": "text", "data": { "text": "world" } })],
        })
        .await;
    assert_eq!(legacy_only.user.unwrap().name, "Fallback");
}

#[tokio::test]
async fn api_converter_del_group_skips_quit_for_owner_when_not_dismiss() {
    let transport = Arc::new(MockTransport::with_handler(|action, _| match action {
        "get_login_info" => Ok(json!({ "uin": 999, "nickname": "OwnerBot" })),
        "get_group_member_info" => Ok(json!({
            "member": {
                "group_id": 200, "user_id": 999, "nickname": "OwnerBot",
                "card": "", "title": "", "level": 1, "role": "owner",
                "join_time": 1, "last_sent_time": 2, "shut_up_end_time": 0
            }
        })),
        _ => Ok(json!({})),
    }));
    let api = MilkyApiConverter::new(Arc::clone(&transport));

    api.del_group("200", false, false).await.unwrap();
    assert!(!transport.recorded().iter().any(|(a, _)| a == "quit_group"));

    api.del_group("200", false, true).await.unwrap();
    assert!(transport.recorded().iter().any(|(a, _)| a == "quit_group"));
}

#[tokio::test]
async fn api_converter_set_request_non_numeric_group_seq_falls_back() {
    let transport = default_mock_transport();
    let api = MilkyApiConverter::new(Arc::clone(&transport));

    api.set_request(
        &encode_request_id(RequestScene::Group, "abc:12"),
        true,
        None,
        false,
    )
    .await
    .unwrap();
    api.set_request(
        &encode_request_id(RequestScene::Group, "200:"),
        false,
        Some("bad"),
        false,
    )
    .await
    .unwrap();

    let calls = transport.recorded();
    assert_eq!(calls[0].1["request_id"], "abc:12");
    assert_eq!(calls[1].1["request_id"], "200:");
}

#[tokio::test]
async fn api_converter_get_request_array_falls_back_to_legacy_endpoints() {
    let transport = Arc::new(MockTransport::with_handler(|action, _| match action {
        "get_group_notifications" => Err(PhiliaError::msg("not supported")),
        "get_group_requests" => Ok(json!({
            "requests": [{
                "request_id": "legacy-gr",
                "time": 100,
                "initiator_id": 300,
                "group_id": 200,
                "state": "pending",
                "request_type": "join",
                "comment": "hi"
            }]
        })),
        "get_group_invitations" => Ok(json!({
            "invitations": [{
                "request_id": "legacy-gi",
                "time": 101,
                "initiator_id": 300,
                "group_id": 200,
                "state": "pending"
            }]
        })),
        "get_friend_info" => Ok(json!({ "friend": { "user_id": 300, "nickname": "U" } })),
        "get_group_info" => Ok(json!({ "group": { "group_id": 200, "group_name": "G" } })),
        _ => Ok(json!({})),
    }));
    let api = MilkyApiConverter::new(transport);

    let add = api
        .get_request_array(Some("group_add"), None)
        .await
        .unwrap();
    assert_eq!(add.len(), 1);
    assert_eq!(add[0].scene, "group_add");

    let inv = api
        .get_request_array(Some("group_invite"), None)
        .await
        .unwrap();
    assert_eq!(inv.len(), 1);
    assert_eq!(inv[0].scene, "group_invite");
}

#[test]
fn types_group_display_name_prefers_group_name_then_legacy_name() {
    let g1: philia_milky::MilkyGroup =
        serde_json::from_value(json!({ "group_id": 1, "group_name": "New", "name": "Old" }))
            .unwrap();
    assert_eq!(g1.display_name(), "New");

    let g2: philia_milky::MilkyGroup =
        serde_json::from_value(json!({ "group_id": 2, "name": "Legacy" })).unwrap();
    assert_eq!(g2.display_name(), "Legacy");
}

#[test]
fn milky_to_philia_group_image_without_temp_url_uses_resource_id() {
    let conv = milky_to_philia(
        MessageScene::Group,
        200,
        &[json!({
            "type": "image",
            "data": { "resource_id": "img-no-url", "temp_url": "", "summary": "" }
        })],
    );
    match &conv.segments[0] {
        MessageSegment::Image(f) => {
            assert_eq!(f.data, FileDataKind::Id);
            assert!(f.url.is_none());
            assert_eq!(
                decode_file_id(f.id.as_deref().unwrap()),
                (FileScene::Resource, "img-no-url".into(), None)
            );
        }
        other => panic!("expected image, got {other:?}"),
    }
}

#[tokio::test]
async fn event_converter_group_name_change_supports_legacy_name_field() {
    let api = Arc::new(MilkyApiConverter::new(default_mock_transport()));
    let conv = MilkyEventConverter::new(api);

    let ev = conv
        .convert(&MilkyEvent {
            time: 141,
            self_id: 1,
            event_type: "group_name_change".into(),
            data: json!({ "group_id": 200, "name": "LegacyRenamed", "operator_id": 999 }),
        })
        .await
        .unwrap();
    assert_eq!(ev.change, Some(json!({ "name": "LegacyRenamed" })));
}
