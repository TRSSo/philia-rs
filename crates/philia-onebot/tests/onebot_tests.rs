use async_trait::async_trait;
use philia_onebot::app::{
  OneBotAppProtocol, OneBotAppServer, OneBotAppWsClient, ob11_to_philia as app_ob11_to_philia,
  philia_to_ob11 as app_philia_to_ob11, philia_to_ob11_event,
};
use philia_onebot::cq::{
  escape_cq_param, escape_cq_text, format_cq_code, parse_cq_code, unescape_cq,
};
use philia_onebot::impl_side::{
  OneBotImplApi, OneBotImplServer, OneBotImplWsClient, OneBotTransport,
  ob11_to_philia as impl_ob11_to_philia, ob11_to_philia_event,
  philia_to_ob11 as impl_philia_to_ob11,
};
use philia_onebot::types::{Ob11Message, Ob11Segment};
use philia_protocol::{
  FileDataKind, FileSegment, ForwardNode, GroupInfo, GroupMemberInfo, MemberRole,
  MessageReactionData, MessageSegment, PhiliaApi, PhiliaEvent, SelfInfo, SendMsgResponse, UserInfo,
  VersionDetail, VersionInfo,
};
use philia_util::{MatchMode, ModeMatch, PhiliaError, Result, StringOrList};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Default)]
struct MockPhiliaApi {
  calls: Mutex<Vec<(String, Value)>>,
  fail_on: Mutex<Option<String>>,
}

impl MockPhiliaApi {
  fn record(&self, name: &str, payload: Value) {
    self.calls.lock().unwrap().push((name.to_string(), payload));
  }

  fn last_call(&self) -> Option<(String, Value)> {
    self.calls.lock().unwrap().last().cloned()
  }

  fn check_fail(&self, name: &str) -> Result<()> {
    if let Some(ref target) = *self.fail_on.lock().unwrap()
      && target == name
    {
      return Err(PhiliaError::msg(format!("mock failure: {name}")));
    }
    Ok(())
  }
}

#[async_trait]
impl PhiliaApi for MockPhiliaApi {
  async fn get_version(&self) -> Result<VersionInfo> {
    self.check_fail("get_version")?;
    Ok(VersionInfo {
      impl_info: VersionDetail {
        id: "philia".into(),
        name: "Philia".into(),
        version: "1.0.0".into(),
      },
      proto: VersionDetail {
        id: "NapCat".into(),
        name: "NapCat.OneBot".into(),
        version: "4.0.0".into(),
      },
    })
  }

  async fn get_self_info(&self, _refresh: bool) -> Result<SelfInfo> {
    self.check_fail("get_self_info")?;
    Ok(SelfInfo {
      id: "10001".into(),
      name: "TestBot".into(),
      avatar: Some("https://example.com/bot.png".into()),
      ..Default::default()
    })
  }

  async fn set_self_info(&self, data: Value) -> Result<()> {
    self.record("set_self_info", data);
    Ok(())
  }

  async fn get_user_info(&self, id: &str, _refresh: bool) -> Result<UserInfo> {
    Ok(UserInfo {
      id: id.into(),
      name: format!("User{id}"),
      remark: Some("friend".into()),
      ..Default::default()
    })
  }

  async fn get_group_info(&self, id: &str, _refresh: bool) -> Result<GroupInfo> {
    Ok(GroupInfo {
      id: id.into(),
      name: format!("Group{id}"),
      remark: Some("memo".into()),
      ..Default::default()
    })
  }

  async fn get_group_member_info(
    &self,
    _gid: &str,
    uid: &str,
    _refresh: bool,
  ) -> Result<GroupMemberInfo> {
    Ok(GroupMemberInfo {
      id: uid.into(),
      name: format!("Nick{uid}"),
      card: format!("Card{uid}"),
      role: Some(MemberRole::Admin),
      title: Some("Mod".into()),
      mute_time: Some(60),
      ..Default::default()
    })
  }

  async fn set_info(&self, scene: &str, id: &str, data: Value) -> Result<()> {
    self.record(
      "set_info",
      json!({ "scene": scene, "id": id, "data": data }),
    );
    Ok(())
  }

  async fn set_group_member_info(&self, gid: &str, uid: &str, data: Value) -> Result<()> {
    self.record(
      "set_group_member_info",
      json!({ "gid": gid, "uid": uid, "data": data }),
    );
    Ok(())
  }

  async fn del_user(&self, id: &str, block: bool) -> Result<()> {
    self.record("del_user", json!({ "id": id, "block": block }));
    Ok(())
  }

  async fn del_group(&self, id: &str, block: bool, dismiss: bool) -> Result<()> {
    self.record(
      "del_group",
      json!({ "id": id, "block": block, "dismiss": dismiss }),
    );
    Ok(())
  }

  async fn del_group_member(&self, gid: &str, uid: &str, block: bool) -> Result<()> {
    self.record(
      "del_group_member",
      json!({ "gid": gid, "uid": uid, "block": block }),
    );
    Ok(())
  }

  async fn send_msg(
    &self,
    scene: &str,
    id: &str,
    data: Vec<MessageSegment>,
  ) -> Result<SendMsgResponse> {
    self.check_fail("send_msg")?;
    self.record(
      "send_msg",
      json!({ "scene": scene, "id": id, "data": data }),
    );
    Ok(SendMsgResponse {
      id: "4242".into(),
      time: 1_700_000_000,
      file_id: None,
      raw: None,
    })
  }

  async fn send_multi_msg(
    &self,
    scene: &str,
    id: &str,
    data: Vec<ForwardNode>,
  ) -> Result<Vec<SendMsgResponse>> {
    self.record(
      "send_multi_msg",
      json!({ "scene": scene, "id": id, "count": data.len() }),
    );
    Ok(vec![SendMsgResponse {
      id: "9999".into(),
      time: 1_700_000_001,
      file_id: None,
      raw: None,
    }])
  }

  async fn get_msg(&self, id: &str) -> Result<PhiliaEvent> {
    Ok(PhiliaEvent {
      id: id.into(),
      event_type: "message".into(),
      scene: "group".into(),
      time: 1_700_000_002,
      user: UserInfo {
        id: "20002".into(),
        name: "Alice".into(),
        ..Default::default()
      },
      member: Some(GroupMemberInfo {
        id: "20002".into(),
        name: "Alice".into(),
        card: "AliceCard".into(),
        role: Some(MemberRole::Member),
        ..Default::default()
      }),
      group: Some(GroupInfo {
        id: "30003".into(),
        name: "Dev".into(),
        ..Default::default()
      }),
      message: Some(vec![MessageSegment::text("hello from history")]),
      summary: Some("hello from history".into()),
      is_self: None,
      is_self_target: None,
      message_id: None,
      reason: None,
      state: None,
      target: None,
      operator: None,
      invitor: None,
      file: None,
      reaction: None,
      change: None,
      raw: None,
      seq: None,
    })
  }

  async fn del_msg(&self, id: &str) -> Result<()> {
    self.record("del_msg", json!({ "id": id }));
    Ok(())
  }

  async fn get_file(&self, id: &str) -> Result<FileSegment> {
    Ok(FileSegment {
      name: "doc.pdf".into(),
      summary: None,
      size: Some(2048),
      data: FileDataKind::Binary,
      id: Some(id.into()),
      binary: Some("AQID".into()),
      url: None,
      path: None,
    })
  }

  async fn get_user_array(&self, _refresh: bool) -> Result<Vec<UserInfo>> {
    Ok(vec![UserInfo {
      id: "20002".into(),
      name: "Alice".into(),
      ..Default::default()
    }])
  }

  async fn get_group_array(&self, _refresh: bool) -> Result<Vec<GroupInfo>> {
    Ok(vec![GroupInfo {
      id: "30003".into(),
      name: "Dev".into(),
      ..Default::default()
    }])
  }

  async fn get_group_member_array(
    &self,
    _gid: &str,
    _refresh: bool,
  ) -> Result<Vec<GroupMemberInfo>> {
    Ok(vec![GroupMemberInfo {
      id: "20002".into(),
      name: "Alice".into(),
      card: "A".into(),
      role: Some(MemberRole::Owner),
      ..Default::default()
    }])
  }

  async fn set_request(
    &self,
    id: &str,
    result: bool,
    reason: Option<&str>,
    _block: bool,
  ) -> Result<()> {
    self.record(
      "set_request",
      json!({ "id": id, "result": result, "reason": reason }),
    );
    Ok(())
  }

  async fn get_chat_history(
    &self,
    _history_type: &str,
    id: &str,
    _count: Option<usize>,
    _newer: bool,
  ) -> Result<Vec<PhiliaEvent>> {
    Ok(vec![self.get_msg(id).await?])
  }

  async fn clear_cache(&self) -> Result<()> {
    self.record("clear_cache", json!({}));
    Ok(())
  }

  async fn call_raw(&self, method: &str, params: Value) -> Result<Value> {
    self.record(method, params.clone());
    match method {
      "get_forward_msg" => Ok(json!({
          "message": [
              { "content": [{ "type": "text", "data": { "text": "forwarded line" } }] }
          ]
      })),
      _ => Ok(json!({ "ok": true, "method": method })),
    }
  }
}

struct MockTransport {
  calls: Mutex<Vec<(String, Value)>>,
  responses: Mutex<HashMap<String, Value>>,
}

impl MockTransport {
  fn new() -> Self {
    Self {
      calls: Mutex::new(Vec::new()),
      responses: Mutex::new(HashMap::new()),
    }
  }

  fn set_response(&self, action: &str, value: Value) {
    self
      .responses
      .lock()
      .unwrap()
      .insert(action.to_string(), value);
  }

  fn calls(&self) -> Vec<(String, Value)> {
    self.calls.lock().unwrap().clone()
  }
}

#[async_trait]
impl OneBotTransport for MockTransport {
  fn id(&self) -> &str {
    "mock-transport"
  }

  fn is_open(&self) -> bool {
    true
  }

  async fn call_action(&self, action: &str, params: Value) -> Result<Value> {
    self
      .calls
      .lock()
      .unwrap()
      .push((action.to_string(), params));
    Ok(
      self
        .responses
        .lock()
        .unwrap()
        .get(action)
        .cloned()
        .unwrap_or(Value::Null),
    )
  }
}

// ---------- CQ Code Tests ----------

#[test]
fn cq_escape_text_and_param() {
  assert_eq!(escape_cq_text("a&b[c]d,e"), "a&amp;b&#91;c&#93;d,e");
  assert_eq!(escape_cq_param("a&b[c]d,e"), "a&amp;b&#91;c&#93;d&#44;e");
}

#[test]
fn cq_single_pass_unescape_prevents_injection() {
  assert_eq!(unescape_cq("&amp;#91;"), "&#91;");
  assert_eq!(unescape_cq("&amp;amp;"), "&amp;");
  assert_eq!(unescape_cq("&#91;CQ:at&#44;qq=all&#93;"), "[CQ:at,qq=all]");
  let parsed = parse_cq_code("&amp;#91;CQ:at,qq=all&#93;");
  assert_eq!(parsed.len(), 1);
  assert_eq!(parsed[0].seg_type, "text");
  assert_eq!(parsed[0].data_str("text"), Some("&#91;CQ:at,qq=all]"));
}

#[test]
fn cq_parse_mixed_text_and_tags() {
  let raw = "hi [CQ:at,qq=12345] &amp; [CQ:image,file=a&#44;b.png] [literal]";
  let segs = parse_cq_code(raw);
  assert_eq!(segs.len(), 5);
  assert_eq!(segs[0], Ob11Segment::text("hi "));
  assert_eq!(segs[1].seg_type, "at");
  assert_eq!(segs[1].data_str("qq"), Some("12345"));
  assert_eq!(segs[2], Ob11Segment::text(" & "));
  assert_eq!(segs[3].seg_type, "image");
  assert_eq!(segs[3].data_str("file"), Some("a,b.png"));
  assert_eq!(segs[4], Ob11Segment::text(" [literal]"));
}

#[test]
fn cq_parse_strips_empty_text_and_handles_unclosed_bracket() {
  let segs = parse_cq_code("[CQ:face,id=1][unclosed");
  assert_eq!(segs.len(), 2);
  assert_eq!(segs[0].seg_type, "face");
  assert_eq!(segs[1], Ob11Segment::text("[unclosed"));
}

#[test]
fn cq_format_round_trip() {
  let segs = vec![
    Ob11Segment::text("hello [world] & all"),
    Ob11Segment::at("10001", Some("a,b".into())),
    Ob11Segment::file_like("image", "https://example.com/a.png"),
  ];
  let formatted = format_cq_code(&segs);
  assert_eq!(
    formatted,
    "hello &#91;world&#93; &amp; all[CQ:at,name=a&#44;b,qq=10001][CQ:image,file=https://example.com/a.png]"
  );
  let reparsed = parse_cq_code(&formatted);
  assert_eq!(reparsed, segs);
}

// ---------- App Message Tests ----------

#[test]
fn app_ob11_to_philia_cq_string_and_array() {
  let cq =
    Ob11Message::String("[CQ:reply,id=99,text=hi][CQ:at,qq=all][CQ:at,qq=123,name=Bob] yo".into());
  let (segs, summary) = app_ob11_to_philia(&cq);
  assert_eq!(segs.len(), 4);
  assert!(summary.contains("[回复: hi(99)]"));
  assert!(summary.contains("[提及全体成员]"));
  assert!(summary.contains("[提及: Bob(123)]"));
  assert!(summary.ends_with(" yo"));
}

#[test]
fn app_ob11_to_philia_media_kinds() {
  let msg = Ob11Message::Array(vec![
    Ob11Segment::file_like("image", "base64://AAAA"),
    Ob11Segment::file_like("record", "file:///tmp/a.silk"),
    Ob11Segment::file_like("video", "https://example.com/v.mp4"),
    Ob11Segment::file_like("file", "FILE_ID_123"),
    Ob11Segment::new("face", json!({ "id": "14" })),
    Ob11Segment::new("forward", json!({ "id": "fwd-1" })),
  ]);
  let (segs, summary) = app_ob11_to_philia(&msg);
  assert_eq!(segs.len(), 6);
  assert!(
    matches!(&segs[0], MessageSegment::Image(f) if f.data == FileDataKind::Binary && f.binary.as_deref() == Some("AAAA"))
  );
  assert!(
    matches!(&segs[1], MessageSegment::Voice(f) if f.data == FileDataKind::Path && f.path.as_deref() == Some("/tmp/a.silk"))
  );
  assert!(matches!(&segs[2], MessageSegment::Video(f) if f.data == FileDataKind::Url));
  assert!(
    matches!(&segs[3], MessageSegment::File(f) if f.data == FileDataKind::Id && f.id.as_deref() == Some("FILE_ID_123"))
  );
  assert!(matches!(&segs[4], MessageSegment::Extend { extend, .. } if extend == "OneBotv11.face"));
  assert!(
    matches!(&segs[5], MessageSegment::Forward { data, id, .. } if data == "id" && id.as_deref() == Some("fwd-1"))
  );
  assert!(summary.contains("[图片][语音][视频][文件]"));
}

#[test]
fn app_philia_to_ob11_separates_file_variants_and_platform_match() {
  let segs = vec![
    MessageSegment::text("ok"),
    MessageSegment::mention_user("42", Some("Neo".into())),
    MessageSegment::mention_all(),
    MessageSegment::reply("77", Some("orig".into())),
    MessageSegment::Image(FileSegment::from_id("img", "id-1")),
    MessageSegment::Voice(FileSegment::from_path("v", "/tmp/v.amr")),
    MessageSegment::Audio(FileSegment::from_binary("a", "BBBB")),
    MessageSegment::Video(FileSegment::from_url("vid", "https://example.com/v.mp4")),
    MessageSegment::File(FileSegment::from_id("f.txt", "fid-9")),
    MessageSegment::Extend {
      extend: "OneBotv11.json".into(),
      data: json!({ "type": "json", "data": { "data": "{}" } }),
    },
    MessageSegment::Extend {
      extend: "OtherProto.card".into(),
      data: json!({ "type": "card" }),
    },
    MessageSegment::Platform {
      matcher: ModeMatch {
        mode: MatchMode::Include,
        list: StringOrList::One("OneBotv11".into()),
      },
      data: json!({ "type": "text", "data": { "text": "matched" } }),
    },
    MessageSegment::Platform {
      matcher: ModeMatch {
        mode: MatchMode::Include,
        list: StringOrList::One("Milky".into()),
      },
      data: json!({ "type": "text", "data": { "text": "skipped" } }),
    },
  ];
  let (ob, _summary) = app_philia_to_ob11(&segs);
  assert_eq!(ob.len(), 11);
  assert_eq!(ob[4].data_str("file"), Some("id-1"));
  assert_eq!(ob[5].seg_type, "record");
  assert_eq!(ob[5].data_str("file"), Some("/tmp/v.amr"));
  assert_eq!(ob[6].seg_type, "record");
  assert_eq!(ob[6].data_str("file"), Some("base64://BBBB"));
  assert_eq!(ob[7].seg_type, "video");
  assert_eq!(ob[7].data_str("file"), Some("https://example.com/v.mp4"));
  assert_eq!(ob[8].seg_type, "file");
  assert_eq!(ob[8].data_str("file"), Some("fid-9"));
  assert_eq!(ob[9].seg_type, "json");
  assert_eq!(ob[10].data_str("text"), Some("matched"));
}

// ---------- App Event Tests ----------

fn base_event(event_type: &str, scene: &str) -> PhiliaEvent {
  PhiliaEvent {
    id: "123".into(),
    event_type: event_type.into(),
    scene: scene.into(),
    time: 1_700_000_000,
    user: UserInfo {
      id: "1001".into(),
      name: "Alice".into(),
      ..Default::default()
    },
    member: None,
    group: Some(GroupInfo {
      id: "2002".into(),
      name: "Group".into(),
      ..Default::default()
    }),
    message: None,
    summary: None,
    is_self: None,
    is_self_target: None,
    message_id: Some("555".into()),
    reason: Some("hello".into()),
    state: None,
    target: Some(UserInfo {
      id: "3003".into(),
      name: "Bob".into(),
      ..Default::default()
    }),
    operator: Some(GroupMemberInfo {
      id: "4004".into(),
      name: "Admin".into(),
      card: String::new(),
      ..Default::default()
    }),
    invitor: None,
    file: Some(FileSegment {
      name: "a.zip".into(),
      summary: None,
      size: Some(99),
      data: FileDataKind::Id,
      id: Some("fid".into()),
      binary: None,
      url: None,
      path: None,
    }),
    reaction: Some(MessageReactionData {
      reaction_type: "emoji".into(),
      id: "128077".into(),
    }),
    change: None,
    raw: None,
    seq: None,
  }
}

#[test]
fn app_event_conversions_cover_messages_notices_requests() {
  let mut msg = base_event("message", "group");
  msg.message = Some(vec![MessageSegment::text("hey")]);
  let v = philia_to_ob11_event(999, &msg).unwrap();
  assert_eq!(v["post_type"], "message");
  assert_eq!(v["message_type"], "group");
  assert_eq!(v["group_id"], 2002);

  let fr = philia_to_ob11_event(999, &base_event("notice", "user_message_recall")).unwrap();
  assert_eq!(fr["notice_type"], "friend_recall");
  assert_eq!(fr["message_id"], 555);

  let gr = philia_to_ob11_event(999, &base_event("notice", "group_message_recall")).unwrap();
  assert_eq!(gr["notice_type"], "group_recall");
  assert_eq!(gr["operator_id"], 4004);
  assert_eq!(gr["user_id"], 3003);

  let poke = philia_to_ob11_event(999, &base_event("notice", "group_poke")).unwrap();
  assert_eq!(poke["notice_type"], "notify");
  assert_eq!(poke["sub_type"], "poke");

  let inc = philia_to_ob11_event(999, &base_event("notice", "group_member_add")).unwrap();
  assert_eq!(inc["notice_type"], "group_increase");

  let dec = philia_to_ob11_event(999, &base_event("notice", "group_member_del")).unwrap();
  assert_eq!(dec["notice_type"], "group_decrease");

  let up = philia_to_ob11_event(999, &base_event("notice", "group_file_upload")).unwrap();
  assert_eq!(up["notice_type"], "group_upload");
  assert_eq!(up["file"]["name"], "a.zip");

  let ess = philia_to_ob11_event(999, &base_event("notice", "group_essence")).unwrap();
  assert_eq!(ess["notice_type"], "essence");

  let react = philia_to_ob11_event(999, &base_event("notice", "group_message_reaction")).unwrap();
  assert_eq!(react["notice_type"], "group_msg_emoji_like");
  assert_eq!(react["likes"][0]["emoji_id"], "128077");

  let req_f = philia_to_ob11_event(999, &base_event("request", "user_add")).unwrap();
  assert_eq!(req_f["request_type"], "friend");

  let req_g = philia_to_ob11_event(999, &base_event("request", "group_invite")).unwrap();
  assert_eq!(req_g["request_type"], "group");
  assert_eq!(req_g["sub_type"], "invite");
}

// ---------- App Protocol & API Tests ----------

#[tokio::test]
async fn app_protocol_unknown_action_error_and_malformed_frames() {
  let mock = Arc::new(MockPhiliaApi::default());
  let proto = OneBotAppProtocol::new(mock.clone(), 10001);

  assert!(proto.handle_frame(&json!("not-an-object")).await.is_none());
  assert!(proto.handle_frame(&json!([1, 2, 3])).await.is_none());
  assert!(
    proto
      .handle_frame(&json!({ "no_action": true }))
      .await
      .is_none()
  );

  let unknown = proto
    .handle_frame(&json!({ "action": "nonexistent_action", "echo": "e1" }))
    .await
    .unwrap();
  assert_eq!(unknown.status, "failed");
  assert_eq!(unknown.retcode, 1404);
  assert_eq!(unknown.echo, Some(json!("e1")));

  *mock.fail_on.lock().unwrap() = Some("send_msg".into());
  let failed = proto
    .handle_frame(&json!({
        "action": "send_private_msg",
        "params": { "user_id": 123, "message": "hi" },
        "echo": "e2"
    }))
    .await
    .unwrap();
  assert_eq!(failed.status, "failed");
  assert_eq!(failed.retcode, 1400);
  assert_eq!(failed.echo, Some(json!("e2")));
}

#[tokio::test]
async fn app_protocol_routes_actions() {
  let mock = Arc::new(MockPhiliaApi::default());
  let proto = OneBotAppProtocol::new(mock.clone(), 10001);

  let login = proto
    .handle_frame(&json!({ "action": "get_login_info", "echo": "1" }))
    .await
    .unwrap();
  assert_eq!(login.retcode, 0);
  assert_eq!(login.data["user_id"], 10001);

  let ver = proto
    .handle_frame(&json!({ "action": "get_version_info" }))
    .await
    .unwrap();
  assert_eq!(ver.data["app_name"], "NapCat");

  let sent = proto
    .handle_frame(&json!({
        "action": "send_group_msg",
        "params": { "group_id": 30003, "message": "hello" }
    }))
    .await
    .unwrap();
  assert_eq!(sent.data["message_id"], 4242);

  let fwd = proto
        .handle_frame(&json!({
            "action": "send_group_forward_msg",
            "params": {
                "group_id": 30003,
                "messages": [{ "type": "node", "data": { "user_id": "1", "nickname": "u", "content": "hi" } }]
            }
        }))
        .await
        .unwrap();
  assert_eq!(fwd.data["message_id"], 9999);

  let poke = proto
    .handle_frame(&json!({
        "action": "group_poke",
        "params": { "group_id": 30003, "user_id": 20002 }
    }))
    .await
    .unwrap();
  assert_eq!(poke.retcode, 0);
  assert_eq!(mock.last_call().unwrap().0, "group_poke");

  let file = proto
    .handle_frame(&json!({
        "action": "get_file",
        "params": { "file_id": "f1" }
    }))
    .await
    .unwrap();
  assert_eq!(file.data["base64"], "AQID");

  let upload = proto
    .handle_frame(&json!({
        "action": "upload_group_file",
        "params": { "group_id": 30003, "file": "base64://AA==", "name": "test.bin" }
    }))
    .await
    .unwrap();
  assert_eq!(upload.retcode, 0);

  let reaction = proto
    .handle_frame(&json!({
        "action": "set_msg_emoji_like",
        "params": { "message_id": 4242, "emoji_id": "128077" }
    }))
    .await
    .unwrap();
  assert_eq!(reaction.retcode, 0);
}

// ---------- Impl Message & Event Tests ----------

#[tokio::test]
async fn impl_message_resolves_names_and_expands_forward() {
  let mock = MockPhiliaApi::default();
  let event = json!({
      "message_type": "group",
      "group_id": 30003,
      "message": [
          { "type": "at", "data": { "qq": "20002" } },
          { "type": "reply", "data": { "id": "88", "text": "prev" } },
          { "type": "forward", "data": { "id": "fwd-1" } }
      ]
  });
  let (segs, summary) = impl_ob11_to_philia(&mock, &event).await.unwrap();
  assert_eq!(segs.len(), 3);
  assert!(matches!(&segs[0], MessageSegment::Mention { name: Some(n), .. } if n == "Card20002"));
  assert!(summary.contains("[回复: prev(88)]"));
  assert!(matches!(&segs[2], MessageSegment::Text { data, .. } if data == "forwarded line"));
}

#[tokio::test]
async fn impl_philia_to_ob11_uploads_file() {
  let mock = MockPhiliaApi::default();
  let segs = vec![
    MessageSegment::text("attached"),
    MessageSegment::File(FileSegment::from_path("report.txt", "/tmp/report.txt")),
  ];
  let (ob, summary) = impl_philia_to_ob11(&mock, "group", "30003", &segs)
    .await
    .unwrap();
  assert_eq!(ob.len(), 1);
  assert!(summary.contains("[文件: report.txt]"));
  assert_eq!(mock.last_call().unwrap().0, "upload_group_file");
}

#[tokio::test]
async fn impl_event_conversions_and_explicit_unsupported_errors() {
  let mock = MockPhiliaApi::default();

  let recall = json!({
      "post_type": "notice",
      "notice_type": "friend_recall",
      "self_id": 10001,
      "user_id": 10001,
      "message_id": 77,
      "time": 100
  });
  let ev = ob11_to_philia_event(&mock, &recall).await.unwrap().unwrap();
  assert_eq!(ev.scene, "user_message_recall");
  assert_eq!(ev.is_self, Some(true));

  let poke = json!({
      "post_type": "notice",
      "notice_type": "notify",
      "sub_type": "poke",
      "self_id": 10001,
      "user_id": 20002,
      "target_id": 10001,
      "group_id": 30003,
      "time": 101
  });
  let ev = ob11_to_philia_event(&mock, &poke).await.unwrap().unwrap();
  assert_eq!(ev.scene, "group_poke");
  assert_eq!(ev.is_self_target, Some(true));

  let unsupported_notice = json!({
      "post_type": "notice",
      "notice_type": "lucky_king",
      "user_id": 20002,
      "time": 102
  });
  assert!(
    ob11_to_philia_event(&mock, &unsupported_notice)
      .await
      .unwrap()
      .is_none()
  );

  let heartbeat = json!({
      "post_type": "meta_event",
      "meta_event_type": "heartbeat",
      "time": 103
  });
  assert!(
    ob11_to_philia_event(&mock, &heartbeat)
      .await
      .unwrap()
      .is_none()
  );

  let disable = json!({
      "post_type": "meta_event",
      "meta_event_type": "lifecycle",
      "sub_type": "disable",
      "self_id": 10001,
      "time": 12345
  });
  let off = ob11_to_philia_event(&mock, &disable)
    .await
    .unwrap()
    .unwrap();
  assert_eq!(off.scene, "bot_offline");
  assert_eq!(off.time, 12345);

  let unsupported_meta = json!({
      "post_type": "meta_event",
      "meta_event_type": "custom_meta",
      "time": 104
  });
  assert!(
    ob11_to_philia_event(&mock, &unsupported_meta)
      .await
      .unwrap()
      .is_none()
  );
}

// ---------- Impl API Tests ----------

#[tokio::test]
async fn impl_api_caches_members_files_forwards_and_requests() {
  let transport = Arc::new(MockTransport::new());
  transport.set_response(
    "get_group_member_list",
    json!([
        { "user_id": 11, "nickname": "U1", "card": "C1", "role": "member" },
        { "user_id": 22, "nickname": "U2", "card": "C2", "role": "admin" }
    ]),
  );
  transport.set_response(
    "get_file",
    json!({ "file_name": "pic.png", "url": "https://example.com/pic.png", "file_size": "512" }),
  );
  transport.set_response(
    "send_group_forward_msg",
    json!({ "message_id": 888, "forward_id": "fwd-888" }),
  );
  transport.set_response(
    "get_stranger_info",
    json!({ "user_id": 55, "nickname": "ReqUser" }),
  );
  transport.set_response(
    "get_group_info",
    json!({ "group_id": 66, "group_name": "ReqGroup" }),
  );

  let api = OneBotImplApi::new(transport.clone());

  let members = api.get_group_member_list("30003", true).await.unwrap();
  assert_eq!(members, vec!["11", "22"]);

  let f = api.get_file("abc").await.unwrap();
  assert_eq!(f.data, FileDataKind::Url);
  assert_eq!(f.url.as_deref(), Some("https://example.com/pic.png"));
  assert_eq!(f.size, Some(512));

  let fwd = api
    .send_multi_msg(
      "group",
      "30003",
      vec![ForwardNode {
        message: vec![MessageSegment::text("node1")],
        summary: None,
        time: Some(100),
        user: Some(UserInfo {
          id: "123".into(),
          name: "Sender".into(),
          ..Default::default()
        }),
        group: None,
      }],
    )
    .await
    .unwrap();
  assert_eq!(fwd[0].id, "888");

  // Ingest friend & group invite requests and verify set_request routing.
  api
    .convert_event(&json!({
        "post_type": "request",
        "request_type": "friend",
        "flag": "flag-f",
        "user_id": 55,
        "comment": "hi",
        "time": 1
    }))
    .await
    .unwrap();
  api
    .convert_event(&json!({
        "post_type": "request",
        "request_type": "group",
        "sub_type": "invite",
        "flag": "flag-g",
        "group_id": 66,
        "user_id": 55,
        "comment": "join",
        "time": 2
    }))
    .await
    .unwrap();

  api
    .set_request("flag-f", true, Some("ok"), false)
    .await
    .unwrap();
  api
    .set_request("flag-g", false, Some("no"), false)
    .await
    .unwrap();

  let calls = transport.calls();
  assert!(
    calls
      .iter()
      .any(|(a, p)| a == "set_friend_add_request" && p["flag"] == "flag-f")
  );
  assert!(calls.iter().any(|(a, p)| a == "set_group_add_request"
    && p["flag"] == "flag-g"
    && p["sub_type"] == "invite"));
}

// ---------- Loopback End-to-End WebSocket Tests ----------

#[tokio::test]
async fn e2e_app_server_and_impl_ws_client_round_trip() {
  let mock = Arc::new(MockPhiliaApi::default());
  let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
  let mut server = OneBotAppServer::bind(addr, mock, 10001, Some("secret".into()))
    .await
    .unwrap();
  let url = format!("ws://{}/ws", server.local_addr());

  // Wrong token must fail handshake.
  let bad = OneBotImplWsClient::connect(&url, Some("wrong")).await;
  assert!(bad.is_err());

  let mut client =
    OneBotImplWsClient::connect_with_timeout(&url, Some("secret"), Duration::from_secs(5))
      .await
      .unwrap();
  let mut events_rx = client.take_events().unwrap();

  // First frame from OneBotAppServer must be lifecycle.connect.
  let connect_evt = tokio::time::timeout(Duration::from_secs(2), events_rx.recv())
    .await
    .unwrap()
    .unwrap();
  assert_eq!(connect_evt["post_type"], "meta_event");
  assert_eq!(connect_evt["meta_event_type"], "lifecycle");
  assert_eq!(connect_evt["sub_type"], "connect");
  assert_eq!(connect_evt["self_id"], 10001);

  // Full PhiliaApi round-trip over real WebSocket.
  let impl_api = OneBotImplApi::new(client.transport());
  let self_info = impl_api.get_self_info(true).await.unwrap();
  assert_eq!(self_info.id, "10001");
  assert_eq!(self_info.name, "TestBot");

  let ver = impl_api.get_version().await.unwrap();
  assert_eq!(ver.proto.id, "NapCat");

  let send_res = impl_api
    .send_msg("group", "30003", vec![MessageSegment::text("loopback")])
    .await
    .unwrap();
  assert_eq!(send_res.id, "4242");

  // Publish event from AppServer -> received by ImplWsClient.
  let mut msg_ev = base_event("message", "group");
  msg_ev.message = Some(vec![MessageSegment::text("pushed")]);
  server.publish_event(&msg_ev).unwrap();

  let received = tokio::time::timeout(Duration::from_secs(2), events_rx.recv())
    .await
    .unwrap()
    .unwrap();
  assert_eq!(received["post_type"], "message");
  assert_eq!(received["message"][0]["data"]["text"], "pushed");

  client.close();
  server.shutdown().await;
}

#[tokio::test]
async fn e2e_impl_server_and_app_ws_client_round_trip() {
  let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
  let mut impl_server = OneBotImplServer::bind(addr, Some("rev-token".into()))
    .await
    .unwrap();
  let mut conns = impl_server.take_connections().unwrap();
  let mut events_rx = impl_server.take_events().unwrap();

  let url = format!("ws://{}/ws", impl_server.local_addr());
  let mock = Arc::new(MockPhiliaApi::default());
  let mut app_client = OneBotAppWsClient::connect(&url, mock, 20002, Some("rev-token"))
    .await
    .unwrap();

  let (_conn_id, session) = tokio::time::timeout(Duration::from_secs(2), conns.recv())
    .await
    .unwrap()
    .unwrap();

  let connect_evt = tokio::time::timeout(Duration::from_secs(2), events_rx.recv())
    .await
    .unwrap()
    .unwrap();
  assert_eq!(connect_evt["sub_type"], "connect");
  assert_eq!(connect_evt["self_id"], 20002);

  let api = OneBotImplApi::new(session);
  let self_info = api.get_self_info(true).await.unwrap();
  assert_eq!(self_info.id, "10001");

  app_client.close().await;
  impl_server.shutdown().await;
}

#[tokio::test]
async fn e2e_pending_calls_cleaned_up_on_close() {
  let mock = Arc::new(MockPhiliaApi::default());
  let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
  let mut server = OneBotAppServer::bind(addr, mock, 10001, None)
    .await
    .unwrap();
  let url = format!("ws://{}/ws", server.local_addr());
  let client = OneBotImplWsClient::connect(&url, None).await.unwrap();
  client.close();
  let err = client.call_action("get_login_info", json!({})).await;
  assert!(err.is_err());
  server.shutdown().await;
}

// ---------- Additional Edge-Case Tests ----------

#[test]
fn cq_handles_empty_and_plain_strings() {
  assert!(parse_cq_code("").is_empty());
  assert_eq!(parse_cq_code("plain"), vec![Ob11Segment::text("plain")]);
  assert_eq!(format_cq_code(&[]), "");
}

#[test]
fn cq_handles_tag_without_params_and_ignores_invalid_pairs() {
  let segs = parse_cq_code("[CQ:shake][CQ:at,qq=1,invalidpair,name=ok]");
  assert_eq!(segs.len(), 2);
  assert_eq!(segs[0].seg_type, "shake");
  assert_eq!(segs[1].data_str("qq"), Some("1"));
  assert_eq!(segs[1].data_str("name"), Some("ok"));
}

#[test]
fn app_ob11_to_philia_windows_path_and_unc_path() {
  let msg = Ob11Message::Array(vec![
    Ob11Segment::file_like("image", "C:\\temp\\a.png"),
    Ob11Segment::file_like("file", "\\\\server\\share\\b.txt"),
  ]);
  let (segs, _) = app_ob11_to_philia(&msg);
  assert!(matches!(&segs[0], MessageSegment::Image(f) if f.data == FileDataKind::Path));
  assert!(matches!(&segs[1], MessageSegment::File(f) if f.data == FileDataKind::Path));
}

#[test]
fn app_event_unsupported_returns_error() {
  let ev = base_event("notice", "unknown_notice_scene");
  assert!(philia_to_ob11_event(10001, &ev).is_err());

  let ev2 = base_event("custom_type", "x");
  assert!(philia_to_ob11_event(10001, &ev2).is_err());
}

#[tokio::test]
async fn impl_event_handles_remaining_notices_and_requests() {
  let mock = MockPhiliaApi::default();
  let cases = vec![
    (
      json!({ "post_type": "notice", "notice_type": "group_recall", "group_id": 1, "operator_id": 2, "user_id": 3, "message_id": 4, "time": 10 }),
      "group_message_recall",
    ),
    (
      json!({ "post_type": "notice", "notice_type": "group_increase", "sub_type": "approve", "group_id": 1, "operator_id": 2, "user_id": 3, "time": 11 }),
      "group_member_add",
    ),
    (
      json!({ "post_type": "notice", "notice_type": "group_decrease", "sub_type": "leave", "group_id": 1, "operator_id": 2, "user_id": 3, "time": 12 }),
      "group_member_del",
    ),
    (
      json!({ "post_type": "notice", "notice_type": "group_admin", "sub_type": "set", "group_id": 1, "user_id": 3, "time": 13 }),
      "group_admin_change",
    ),
    (
      json!({ "post_type": "notice", "notice_type": "group_ban", "sub_type": "ban", "group_id": 1, "operator_id": 2, "user_id": 3, "duration": 60, "time": 14 }),
      "group_ban",
    ),
    (
      json!({ "post_type": "notice", "notice_type": "group_upload", "group_id": 1, "user_id": 3, "file": { "id": "f1", "name": "n", "size": 5 }, "time": 15 }),
      "group_file_upload",
    ),
    (
      json!({ "post_type": "notice", "notice_type": "essence", "sub_type": "add", "group_id": 1, "sender_id": 3, "operator_id": 2, "message_id": 4, "time": 16 }),
      "group_essence",
    ),
    (
      json!({ "post_type": "notice", "notice_type": "group_msg_emoji_like", "group_id": 1, "user_id": 3, "message_id": 4, "is_add": true, "likes": [{ "emoji_id": "123" }], "time": 17 }),
      "group_message_reaction",
    ),
    (
      json!({ "post_type": "request", "request_type": "group", "sub_type": "add", "group_id": 1, "user_id": 3, "comment": "hi", "flag": "fl", "time": 18 }),
      "group_add",
    ),
  ];

  for (raw, expected_scene) in cases {
    let ev = ob11_to_philia_event(&mock, &raw).await.unwrap().unwrap();
    assert_eq!(ev.scene, expected_scene);
  }
}

#[tokio::test]
async fn impl_api_get_file_base64_and_missing_error() {
  let transport = Arc::new(MockTransport::new());
  let api = OneBotImplApi::new(transport.clone());

  transport.set_response(
    "get_file",
    json!({ "file_name": "bin.dat", "base64": "AQID", "file_size": 3 }),
  );
  let f = api.get_file("b1").await.unwrap();
  assert_eq!(f.data, FileDataKind::Binary);
  assert_eq!(f.binary.as_deref(), Some("AQID"));

  transport.set_response("get_file", json!({ "file_name": "empty.dat" }));
  assert!(api.get_file("b2").await.is_err());
}

#[tokio::test]
async fn impl_api_get_chat_history_rejects_newer() {
  let transport = Arc::new(MockTransport::new());
  let api = OneBotImplApi::new(transport);
  assert!(
    api
      .get_chat_history("group", "1", Some(10), true)
      .await
      .is_err()
  );
}

#[tokio::test]
async fn app_action_send_msg_infers_scene() {
  let mock = Arc::new(MockPhiliaApi::default());
  let proto = OneBotAppProtocol::new(mock.clone(), 10001);

  let r1 = proto
    .handle_frame(&json!({
        "action": "send_msg",
        "params": { "group_id": 30003, "message": "g" }
    }))
    .await
    .unwrap();
  assert_eq!(r1.retcode, 0);
  assert_eq!(mock.last_call().unwrap().1["scene"], "group");

  let r2 = proto
    .handle_frame(&json!({
        "action": "send_msg",
        "params": { "user_id": 20002, "message": "u" }
    }))
    .await
    .unwrap();
  assert_eq!(r2.retcode, 0);
  assert_eq!(mock.last_call().unwrap().1["scene"], "user");
}

#[tokio::test]
async fn canonical_philia_notice_scenes_and_impl_extend_api_compat() {
  // 1. Canonical Milky/Philia notice scene names convert cleanly to OneBotv11 events
  let essence_ev: PhiliaEvent = serde_json::from_value(json!({
    "platform": "Milky",
    "id": "m-99",
    "time": 1700000100,
    "type": "notice",
    "scene": "group_essence_message_add",
    "user": { "id": "20002", "name": "Alice" },
    "group": { "id": "30003", "name": "Dev" }
  }))
  .unwrap();
  let ob_essence = philia_to_ob11_event(10001, &essence_ev).unwrap();
  assert_eq!(ob_essence["notice_type"], "essence");
  assert_eq!(ob_essence["sub_type"], "add");

  let react_ev: PhiliaEvent = serde_json::from_value(json!({
    "platform": "Milky",
    "id": "4242",
    "time": 1700000101,
    "type": "notice",
    "scene": "group_message_reaction_del",
    "user": { "id": "20002", "name": "Alice" },
    "group": { "id": "30003", "name": "Dev" },
    "data": { "id": "128077", "count": 0, "type": "emoji" }
  }))
  .unwrap();
  let ob_react = philia_to_ob11_event(10001, &react_ev).unwrap();
  assert_eq!(ob_react["notice_type"], "group_msg_emoji_like");
  assert_eq!(ob_react["is_add"], false);

  // 2. OneBotImplApi::call_raw translates Philia ExtendAPI names (`sendUserLike`, `setReaction`, `sendPoke`)
  let transport = Arc::new(MockTransport::new());
  transport.set_response("send_like", json!({}));
  transport.set_response("set_msg_emoji_like", json!({}));
  transport.set_response("group_poke", json!({}));

  let impl_api = OneBotImplApi::new(transport.clone());
  impl_api
    .call_raw("sendUserLike", json!({ "id": "20002", "times": 3 }))
    .await
    .unwrap();
  impl_api
    .call_raw("setReaction", json!({ "id": "4242", "eid": "128077" }))
    .await
    .unwrap();
  impl_api
    .call_raw(
      "sendPoke",
      json!({ "scene": "group", "id": "30003", "tid": "20002" }),
    )
    .await
    .unwrap();

  let calls = transport.calls.lock().unwrap().clone();
  assert_eq!(calls[0].0, "send_like");
  assert_eq!(calls[0].1["times"], 3);
  assert_eq!(calls[1].0, "set_msg_emoji_like");
  assert_eq!(calls[1].1["emoji_id"], "128077");
  assert_eq!(calls[1].1["set"], true);
  assert_eq!(calls[2].0, "group_poke");
  assert_eq!(calls[2].1["group_id"], 30003);
  assert_eq!(calls[2].1["user_id"], 20002);
}

#[tokio::test]
async fn canonical_forward_segment_roundtrip() {
  use philia_onebot::app::message::ob11_to_philia;
  use philia_onebot::impl_side::message::philia_to_ob11;
  use philia_onebot::types::Ob11Message;
  use philia_protocol::{ForwardNode, MessageSegment, UserInfo};

  let api = MockPhiliaApi::default();

  // Forward by id
  let id_seg = MessageSegment::forward_id("fwd-123");
  let (ob11_id, _summary) = philia_to_ob11(&api, "private", "10001", &[id_seg])
    .await
    .unwrap();
  assert_eq!(ob11_id[0].seg_type, "forward");
  assert_eq!(ob11_id[0].data["id"], "fwd-123");
  let (back_id, _) = ob11_to_philia(&Ob11Message::Array(ob11_id));
  assert!(matches!(
    &back_id[0],
    MessageSegment::Forward { data, id, .. } if data == "id" && id.as_deref() == Some("fwd-123")
  ));

  // Nested forward nodes
  let nodes = vec![ForwardNode {
    user: Some(UserInfo {
      id: "10002".to_string(),
      name: "Alice".to_string(),
      avatar: None,
      remark: None,
      block: None,
      extra: Default::default(),
    }),
    group: None,
    summary: None,
    message: vec![MessageSegment::text("nested hello")],
    time: Some(1_700_000_000),
  }];
  let node_seg = MessageSegment::forward_nodes(nodes);
  let (ob11_nodes, _) = philia_to_ob11(&api, "group", "30003", &[node_seg])
    .await
    .unwrap();
  assert_eq!(ob11_nodes[0].seg_type, "forward");
  let (back_nodes, _) = ob11_to_philia(&Ob11Message::Array(ob11_nodes));
  assert!(matches!(
    &back_nodes[0],
    MessageSegment::Forward { data, nodes: Some(list), .. } if data == "nodes" && !list.is_empty()
  ));
}
