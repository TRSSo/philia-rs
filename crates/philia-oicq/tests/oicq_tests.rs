use async_trait::async_trait;
use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64};
use philia_oicq::{
  ButtonAction, ButtonContent, ButtonPermission, ButtonRenderData, ButtonRow, FileSource,
  Forwardable, GroupMessage, MarkdownConfig, OicqButton, OicqClient, OicqConfig, OicqElement,
  OicqEvent, OicqEventEmitter, OicqMessage, OnlineStatus, PrivateMessage, event_keys, face_meta,
  face_name, from_philia_event, oicq_to_philia, oicq_to_philia_detailed, philia_to_oicq,
  philia_to_oicq_detailed, poke_name, safe_mute_left, segment, timestamp,
};
use philia_protocol::{
  ButtonItem, FileDataKind, FileSegment, ForwardNode, GroupInfo as PhiliaGroupInfo,
  GroupMemberInfo, MemberRole, MessageSegment, PhiliaApi, PhiliaEvent, SelfInfo, SendMsgResponse,
  UserInfo, VersionDetail, VersionInfo,
};
use philia_util::{MatchMode, ModeMatch, PhiliaError, Result, StringOrList};
use serde_json::{Map, Value, json};
use std::sync::{
  Arc,
  atomic::{AtomicBool, Ordering},
};
use tokio::sync::Mutex;

#[derive(Default)]
struct MockApi {
  calls: Mutex<Vec<(String, Value)>>,
  fail_upload_gfs: AtomicBool,
  fail_get_msg: AtomicBool,
}

impl MockApi {
  async fn record(&self, method: &str, params: Value) {
    self.calls.lock().await.push((method.to_string(), params));
  }

  async fn call_names(&self) -> Vec<String> {
    self
      .calls
      .lock()
      .await
      .iter()
      .map(|(m, _)| m.clone())
      .collect()
  }

  async fn last_params(&self, method: &str) -> Option<Value> {
    self
      .calls
      .lock()
      .await
      .iter()
      .rev()
      .find(|(m, _)| m == method)
      .map(|(_, p)| p.clone())
  }
}

#[async_trait]
impl PhiliaApi for MockApi {
  async fn get_version(&self) -> Result<VersionInfo> {
    self.record("getVersion", Value::Null).await;
    Ok(VersionInfo {
      impl_info: VersionDetail {
        id: "philia".into(),
        name: "Philia".into(),
        version: "1.0.0".into(),
      },
      proto: VersionDetail {
        id: "oicq".into(),
        name: "OICQ".into(),
        version: "1.0.0".into(),
      },
    })
  }

  async fn get_self_info(&self, refresh: bool) -> Result<SelfInfo> {
    self
      .record("getSelfInfo", json!({ "refresh": refresh }))
      .await;
    Ok(SelfInfo {
      id: "10000".into(),
      name: "Bot".into(),
      avatar: None,
      extra: Map::new(),
    })
  }

  async fn set_self_info(&self, data: Value) -> Result<()> {
    self.record("setSelfInfo", data).await;
    Ok(())
  }

  async fn get_user_array(&self, refresh: bool) -> Result<Vec<UserInfo>> {
    self
      .record("getUserArray", json!({ "refresh": refresh }))
      .await;
    let mut extra = Map::new();
    extra.insert("class_id".into(), json!(0));
    extra.insert("sex".into(), json!("female"));
    Ok(vec![UserInfo {
      id: "20001".into(),
      name: "Alice".into(),
      avatar: None,
      remark: Some("Ali".into()),
      block: None,
      extra,
    }])
  }

  async fn get_group_array(&self, refresh: bool) -> Result<Vec<PhiliaGroupInfo>> {
    self
      .record("getGroupArray", json!({ "refresh": refresh }))
      .await;
    let mut extra = Map::new();
    extra.insert("owner_id".into(), json!("10000"));
    extra.insert("admin_flag".into(), json!(true));
    extra.insert("shutup_time_whole".into(), json!(timestamp() + 60));
    Ok(vec![PhiliaGroupInfo {
      id: "30001".into(),
      name: "TestGroup".into(),
      avatar: None,
      remark: None,
      whole_mute: Some(true),
      extra,
    }])
  }

  async fn get_group_info(&self, id: &str, refresh: bool) -> Result<PhiliaGroupInfo> {
    self
      .record("getGroupInfo", json!({ "id": id, "refresh": refresh }))
      .await;
    Ok(PhiliaGroupInfo {
      id: id.into(),
      name: "RefreshedGroup".into(),
      avatar: None,
      remark: None,
      whole_mute: None,
      extra: Map::new(),
    })
  }

  async fn get_group_member_array(&self, gid: &str, refresh: bool) -> Result<Vec<GroupMemberInfo>> {
    self
      .record(
        "getGroupMemberArray",
        json!({ "gid": gid, "refresh": refresh }),
      )
      .await;
    Ok(vec![
      GroupMemberInfo {
        id: "20001".into(),
        name: "Alice".into(),
        card: "AliceCard".into(),
        role: Some(MemberRole::Admin),
        mute_time: Some(timestamp() + 600),
        ..Default::default()
      },
      GroupMemberInfo {
        id: "20002".into(),
        name: "Bob".into(),
        card: String::new(),
        role: Some(MemberRole::Member),
        mute_time: Some(0),
        ..Default::default()
      },
    ])
  }

  async fn get_group_member_info(
    &self,
    gid: &str,
    uid: &str,
    refresh: bool,
  ) -> Result<GroupMemberInfo> {
    self
      .record(
        "getGroupMemberInfo",
        json!({ "gid": gid, "uid": uid, "refresh": refresh }),
      )
      .await;
    Ok(GroupMemberInfo {
      id: uid.into(),
      name: String::new(), // Intentionally empty to test preservation on renew
      card: String::new(), // Intentionally empty to test preservation on renew
      role: Some(MemberRole::Owner),
      ..Default::default()
    })
  }

  async fn set_info(&self, scene: &str, id: &str, data: Value) -> Result<()> {
    self
      .record("setInfo", json!({ "scene": scene, "id": id, "data": data }))
      .await;
    Ok(())
  }

  async fn set_group_member_info(&self, gid: &str, uid: &str, data: Value) -> Result<()> {
    self
      .record(
        "setGroupMemberInfo",
        json!({ "gid": gid, "uid": uid, "data": data }),
      )
      .await;
    Ok(())
  }

  async fn del_user(&self, id: &str, block: bool) -> Result<()> {
    self
      .record("delUser", json!({ "id": id, "block": block }))
      .await;
    Ok(())
  }

  async fn del_group(&self, id: &str, block: bool, dismiss: bool) -> Result<()> {
    self
      .record(
        "delGroup",
        json!({ "id": id, "block": block, "dismiss": dismiss }),
      )
      .await;
    Ok(())
  }

  async fn del_group_member(&self, gid: &str, uid: &str, block: bool) -> Result<()> {
    self
      .record(
        "delGroupMember",
        json!({ "gid": gid, "uid": uid, "block": block }),
      )
      .await;
    Ok(())
  }

  async fn send_msg(
    &self,
    scene: &str,
    id: &str,
    data: Vec<MessageSegment>,
  ) -> Result<SendMsgResponse> {
    self
      .record(
        "sendMsg",
        json!({ "scene": scene, "id": id, "count": data.len() }),
      )
      .await;
    Ok(SendMsgResponse {
      id: "msg-1".into(),
      time: 1700000000,
      file_id: Some(vec!["f-1".into()]),
      raw: Some(json!({ "seq": 42, "rand": 99 })),
    })
  }

  async fn send_multi_msg(
    &self,
    scene: &str,
    id: &str,
    data: Vec<ForwardNode>,
  ) -> Result<Vec<SendMsgResponse>> {
    self
      .record(
        "sendMultiMsg",
        json!({ "scene": scene, "id": id, "count": data.len() }),
      )
      .await;
    Ok(vec![SendMsgResponse {
      id: "fwd-1".into(),
      time: 1700000001,
      file_id: None,
      raw: Some(json!({ "seq": 43, "rand": 100 })),
    }])
  }

  async fn get_msg(&self, id: &str) -> Result<PhiliaEvent> {
    self.record("getMsg", json!({ "id": id })).await;
    if self.fail_get_msg.load(Ordering::SeqCst) || id == "missing" {
      return Err(PhiliaError::msg("not found"));
    }
    Ok(PhiliaEvent {
      id: id.into(),
      event_type: "message".into(),
      scene: "group".into(),
      time: 1700000010,
      user: UserInfo {
        id: "20001".into(),
        name: "Alice".into(),
        ..Default::default()
      },
      member: None,
      group: Some(PhiliaGroupInfo {
        id: "30001".into(),
        name: "G1".into(),
        ..Default::default()
      }),
      message: Some(vec![MessageSegment::text("quoted")]),
      summary: Some("quoted".into()),
      is_self: Some(false),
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
      raw: Some(json!({ "seq": 7, "rand": 8 })),
      seq: None,
    })
  }

  async fn del_msg(&self, id: &str) -> Result<()> {
    self.record("delMsg", json!({ "id": id })).await;
    Ok(())
  }

  async fn get_file(&self, id: &str) -> Result<FileSegment> {
    self.record("getFile", json!({ "id": id })).await;
    Ok(FileSegment::from_url(
      "resolved.bin",
      "https://example.test/resolved.bin",
    ))
  }

  async fn get_chat_history(
    &self,
    history_type: &str,
    id: &str,
    count: Option<usize>,
    _newer: bool,
  ) -> Result<Vec<PhiliaEvent>> {
    self
      .record(
        "getChatHistory",
        json!({ "type": history_type, "id": id, "count": count }),
      )
      .await;
    if history_type == "user" || history_type == "group" {
      return Ok(vec![PhiliaEvent {
        id: "head-1".into(),
        event_type: "message".into(),
        scene: history_type.into(),
        time: 1000,
        user: UserInfo {
          id: "20001".into(),
          name: "Alice".into(),
          ..Default::default()
        },
        member: None,
        group: None,
        message: None,
        summary: None,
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
      }]);
    }
    if id == "h-2" {
      return Ok(vec![PhiliaEvent {
        id: "h-2".into(),
        event_type: "message".into(),
        scene: "group".into(),
        time: 800,
        user: UserInfo {
          id: "20002".into(),
          name: "Bob".into(),
          ..Default::default()
        },
        member: None,
        group: Some(PhiliaGroupInfo {
          id: "30001".into(),
          name: "G1".into(),
          ..Default::default()
        }),
        message: Some(vec![MessageSegment::text("hist-2")]),
        summary: Some("hist-2".into()),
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
        raw: Some(json!({ "seq": 5, "rand": 2 })),
        seq: None,
      }]);
    }
    Ok(vec![
      PhiliaEvent {
        id: "h-1".into(),
        event_type: "message".into(),
        scene: "group".into(),
        time: 900,
        user: UserInfo {
          id: "20001".into(),
          name: "Alice".into(),
          ..Default::default()
        },
        member: None,
        group: Some(PhiliaGroupInfo {
          id: "30001".into(),
          name: "G1".into(),
          ..Default::default()
        }),
        message: Some(vec![MessageSegment::text("hist-1")]),
        summary: Some("hist-1".into()),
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
        raw: Some(json!({ "seq": 15, "rand": 1 })),
        seq: None,
      },
      PhiliaEvent {
        id: "h-2".into(),
        event_type: "message".into(),
        scene: "group".into(),
        time: 800,
        user: UserInfo {
          id: "20002".into(),
          name: "Bob".into(),
          ..Default::default()
        },
        member: None,
        group: Some(PhiliaGroupInfo {
          id: "30001".into(),
          name: "G1".into(),
          ..Default::default()
        }),
        message: Some(vec![MessageSegment::text("hist-2")]),
        summary: Some("hist-2".into()),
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
        raw: Some(json!({ "seq": 5, "rand": 2 })),
        seq: None,
      },
    ])
  }

  async fn get_request_array(
    &self,
    _scene: Option<&str>,
    _count: Option<usize>,
  ) -> Result<Vec<PhiliaEvent>> {
    self.record("getRequestArray", Value::Null).await;
    Ok(vec![PhiliaEvent {
      id: "req-f".into(),
      event_type: "request".into(),
      scene: "user_add".into(),
      time: 1000,
      user: UserInfo {
        id: "20001".into(),
        name: "Alice".into(),
        ..Default::default()
      },
      member: None,
      group: None,
      message: None,
      summary: None,
      is_self: None,
      is_self_target: None,
      message_id: None,
      reason: Some("hi".into()),
      state: None,
      target: None,
      operator: None,
      invitor: None,
      file: None,
      reaction: None,
      change: None,
      raw: Some(json!({ "seq": 7 })),
      seq: None,
    }])
  }

  async fn set_request(
    &self,
    id: &str,
    result: bool,
    reason: Option<&str>,
    block: bool,
  ) -> Result<()> {
    self
      .record(
        "setRequest",
        json!({ "id": id, "result": result, "reason": reason, "block": block }),
      )
      .await;
    Ok(())
  }

  async fn call_raw(&self, method: &str, params: Value) -> Result<Value> {
    self.record(method, params.clone()).await;
    match method {
      "getGroupFSDf" => Ok(json!({
          "total": 1000,
          "used": 200,
          "free": 800,
          "file_count": 5,
          "max_file_count": 100
      })),
      "getGroupFSStat" => Ok(json!({
          "fid": params["fid"],
          "pid": "/",
          "name": "doc.pdf",
          "is_dir": false,
          "size": 123
      })),
      "getGroupFSDir" => Ok(json!([{
          "fid": "/sub",
          "pid": params["pid"],
          "name": "sub",
          "is_dir": true,
          "file_count": 2
      }])),
      "addGroupFSDir" => Ok(json!({
          "fid": "/newdir",
          "pid": "/",
          "name": params["name"],
          "is_dir": true,
          "file_count": 0
      })),
      "delGroupFSFile" | "renameGroupFSFile" | "moveGroupFSFile" | "sendPoke" | "sendUserLike" => {
        Ok(json!(true))
      }
      "getGroupFSFile" => Ok(json!({ "url": "https://example.test/gfs/doc.pdf" })),
      "uploadGroupFSFile" => {
        if self.fail_upload_gfs.load(Ordering::SeqCst) {
          Err(PhiliaError::msg("unsupported: uploadGroupFSFile"))
        } else {
          Ok(json!({
              "fid": "fs-1",
              "pid": params["pid"],
              "name": params["name"],
              "is_dir": false,
              "size": 5
          }))
        }
      }
      "getForwardMsg" => Ok(json!([{
          "id": "inner-1",
          "type": "message",
          "scene": "group",
          "time": 1700000002,
          "user": { "id": "20001", "name": "Alice" },
          "group": { "id": "30001", "name": "G1" },
          "message": [{ "type": "text", "data": "nested" }],
          "summary": "nested"
      }])),
      "getRoamingStamp" => Ok(json!({ "refresh": params["refresh"], "stamps": [] })),
      other => Err(PhiliaError::msg(format!("unsupported: {other}"))),
    }
  }
}

fn make_group_msg_event(message: Vec<MessageSegment>) -> PhiliaEvent {
  PhiliaEvent {
    id: "gm-1".into(),
    event_type: "message".into(),
    scene: "group".into(),
    time: 1700000100,
    user: UserInfo {
      id: "20001".into(),
      name: "Alice".into(),
      ..Default::default()
    },
    member: Some(GroupMemberInfo {
      id: "20001".into(),
      name: "Alice".into(),
      card: "AliceCard".into(),
      role: Some(MemberRole::Admin),
      title: Some("Lead".into()),
      ..Default::default()
    }),
    group: Some(PhiliaGroupInfo {
      id: "30001".into(),
      name: "TestGroup".into(),
      ..Default::default()
    }),
    message: Some(message),
    summary: None,
    is_self: Some(false),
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
    raw: Some(json!({ "seq": 12, "rand": 34, "font": "Arial" })),
    seq: None,
  }
}

#[test]
fn test_face_and_poke_lookups() {
  assert_eq!(face_name(0), Some("/惊讶"));
  assert_eq!(face_name(14), Some("/微笑"));
  assert_eq!(face_name(307), Some("/喵喵"));
  assert_eq!(face_name(99999), None);
  let m = face_meta(5).unwrap();
  assert_eq!(m.sticker_id, Some("16"));
  assert_eq!(m.sticker_type, Some(1));
  assert_eq!(poke_name(0), Some("回戳"));
  assert_eq!(poke_name(1), Some("戳一戳"));
  assert_eq!(poke_name(2011), Some("宝贝球"));
  assert_eq!(poke_name(999), None);
}

#[test]
fn test_segment_builders_all_types() {
  assert_eq!(segment::text("hi").elem_type(), "text");
  assert_eq!(segment::at("all").elem_type(), "at");
  assert_eq!(segment::face(14).elem_type(), "face");
  assert_eq!(segment::sface(1, Some("s".into())).elem_type(), "sface");
  assert_eq!(segment::bface("bf", "b").elem_type(), "bface");
  assert_eq!(segment::mface(Some(1), None, None).elem_type(), "mface");
  assert_eq!(segment::dice(Some(6)).elem_type(), "dice");
  assert_eq!(segment::rps(Some(2)).elem_type(), "rps");
  assert_eq!(
    segment::image("https://example.test/a.png").elem_type(),
    "image"
  );
  assert_eq!(
    segment::flash("https://example.test/f.png").elem_type(),
    "flash"
  );
  assert_eq!(segment::record("base64://AAAA").elem_type(), "record");
  assert_eq!(segment::video("/tmp/v.mp4").elem_type(), "video");
  assert_eq!(
    segment::file("/tmp/a.bin", Some("a.bin".into()), None).elem_type(),
    "file"
  );
  assert_eq!(
    segment::reply("m-1", Some("orig".into())).elem_type(),
    "reply"
  );
  assert_eq!(segment::forward("fwd-1").elem_type(), "forward");
  assert_eq!(segment::xml("<x/>", Some(1)).elem_type(), "xml");
  assert_eq!(segment::json(json!({"a": 1})).elem_type(), "json");
  assert_eq!(
    segment::markdown(
      "# h",
      Some(MarkdownConfig {
        unknown: None,
        time: 1,
        token: "t".into()
      })
    )
    .elem_type(),
    "markdown"
  );
  assert_eq!(segment::poke(1).elem_type(), "poke");
  assert_eq!(segment::mirai("m").elem_type(), "mirai");
  assert_eq!(
    segment::location(30.0, 120.0, "HZ", None).elem_type(),
    "location"
  );
  assert_eq!(
    segment::share("https://example.test", "T", None, None).elem_type(),
    "share"
  );
  assert_eq!(segment::music("123", "qq").elem_type(), "music");
  assert_eq!(segment::long_msg("res-1").elem_type(), "long_msg");
}

#[test]
fn test_cqcode_escape_unescape_and_parse() {
  let cq = segment::from_cqcode("[CQ:text,text=a&#44;b&#91;c&#93;&amp;d]&#91;x&#93;&amp;");
  assert_eq!(cq.len(), 2);
  assert!(matches!(&cq[0], OicqElement::Text { text, .. } if text == "a,b[c]&d"));
  assert!(matches!(&cq[1], OicqElement::Text { text, .. } if text == "[x]&"));
}

#[test]
fn test_cqcode_roundtrip_at_and_face() {
  let elems = vec![
    segment::text("hi "),
    segment::at("20001"),
    segment::face(14),
  ];
  let encoded = segment::to_cqcode(&elems);
  assert!(encoded.contains("[CQ:at,qq=20001]"));
  assert!(encoded.contains("[CQ:face,"));
  let parsed = segment::from_cqcode(&encoded);
  assert_eq!(parsed.len(), 3);
  assert!(matches!(&parsed[0], OicqElement::Text { text, .. } if text == "hi "));
  assert!(matches!(&parsed[1], OicqElement::At { qq, .. } if qq == "20001"));
  assert!(matches!(&parsed[2], OicqElement::Face { id, .. } if *id == 14));
}

#[test]
fn test_oicq_to_philia_text_mention_markdown_reply_quote() {
  let elems = vec![
    segment::quote("20001", "q-1", 1, 1, 1, vec![segment::text("quoted-text")]),
    segment::text(""),
    segment::text_with_markdown("md", "**md**"),
    segment::at("all"),
    segment::at_with("20001", Some("Alice".into()), None),
    segment::at_with("20004", Some("Dave".into()), Some(true)),
    segment::markdown("# title", None),
    segment::reply("m-1", Some("orig".into())),
  ];
  let out = oicq_to_philia(&elems);
  assert!(
    matches!(&out[0], MessageSegment::Reply { data, summary } if data == "q-1" && summary.as_deref() == Some("quoted-text"))
  );
  assert!(out.iter().any(|s| matches!(s, MessageSegment::Text { data, markdown: Some(md), .. } if data == "md" && md == "**md**")));
  assert!(
    out
      .iter()
      .any(|s| matches!(s, MessageSegment::Mention { data, .. } if data == "all"))
  );
  assert!(out.iter().any(|s| matches!(s, MessageSegment::Mention { data, id: Some(id), name: Some(n) } if data == "user" && id == "20001" && n == "Alice")));
  assert!(
    out
      .iter()
      .any(|s| matches!(s, MessageSegment::Text { data, .. } if data == "@Dave"))
  );
  assert!(
    out
      .iter()
      .any(|s| matches!(s, MessageSegment::Text { markdown: Some(md), .. } if md == "# title"))
  );
  assert!(
    out
      .iter()
      .any(|s| matches!(s, MessageSegment::Reply { data, .. } if data == "m-1"))
  );
}

#[test]
fn test_oicq_to_philia_extends_all_types() {
  let elems = vec![
    segment::face(14),
    segment::sface(1, Some("s".into())),
    segment::bface("bf", "b"),
    segment::mface(Some(1), Some("e".into()), Some("t".into())),
    segment::dice(Some(3)),
    segment::rps(Some(2)),
    segment::flash("https://example.test/f.png"),
    segment::location(30.0, 120.0, "HZ", None),
    segment::music("1", "qq"),
    segment::share("https://example.test", "T", None, None),
    segment::json(json!({"a": 1})),
    segment::xml("<x/>", Some(1)),
    segment::poke(1),
    segment::mirai("m"),
    segment::long_msg("res-1"),
    segment::forward("fwd-1"),
  ];
  let out = oicq_to_philia(&elems);
  let expected = [
    "OICQ.face",
    "OICQ.sface",
    "OICQ.bface",
    "OICQ.mface",
    "OICQ.dice",
    "OICQ.rps",
    "OICQ.flash",
    "OICQ.location",
    "OICQ.music",
    "OICQ.share",
    "OICQ.json",
    "OICQ.xml",
    "OICQ.poke",
    "OICQ.mirai",
    "OICQ.long_msg",
    "OICQ.forward",
  ];
  for name in expected {
    assert!(
      out
        .iter()
        .any(|s| matches!(s, MessageSegment::Extend { extend, .. } if extend == name)),
      "missing {name}"
    );
  }
}

#[test]
fn test_oicq_to_philia_media_variants() {
  let b64 = BASE64.encode(b"ptt");
  let elems = vec![
    OicqElement::File {
      file: FileSource::Str(String::new()),
      name: Some("idfile.bin".into()),
      fid: Some("fid-123".into()),
      md5: None,
      size: None,
      duration: None,
      pid: None,
    },
    segment::image(b"img".to_vec()),
    segment::record(format!("base64://{b64}")),
    segment::video("https://example.test/v.mp4"),
    segment::file("/nonexistent/missing.bin", Some("missing.bin".into()), None),
  ];
  let detailed = oicq_to_philia_detailed(&elems);
  assert!(
    matches!(&detailed.segments[0], MessageSegment::File(f) if f.data == FileDataKind::Id && f.id.as_deref() == Some("fid-123"))
  );
  assert!(
    matches!(&detailed.segments[1], MessageSegment::Image(f) if f.data == FileDataKind::Binary)
  );
  assert!(
    matches!(&detailed.segments[2], MessageSegment::Voice(f) if f.data == FileDataKind::Binary)
  );
  assert!(matches!(&detailed.segments[3], MessageSegment::Video(f) if f.data == FileDataKind::Url));
  assert!(matches!(&detailed.segments[4], MessageSegment::File(f) if f.data == FileDataKind::Path));
  assert!(detailed.brief.contains("[图片]"));
}

#[test]
fn test_oicq_to_philia_local_file_read() {
  let path =
    std::env::temp_dir().join(format!("philia_oicq_local_{}.bin", philia_util::new_ulid()));
  std::fs::write(&path, b"disk-bytes").unwrap();
  let elems = vec![segment::file(
    philia_util::path_to_file_uri(&path).unwrap(),
    None,
    None,
  )];
  let out = oicq_to_philia(&elems);
  let _ = std::fs::remove_file(&path);
  match &out[0] {
    MessageSegment::File(f) => {
      assert_eq!(f.data, FileDataKind::Binary);
      let decoded = BASE64.decode(f.binary.as_deref().unwrap()).unwrap();
      assert_eq!(decoded, b"disk-bytes");
    }
    other => panic!("expected file, got {other:?}"),
  }
}

#[test]
fn test_oicq_to_philia_buttons_preserve_callback() {
  let btn_elem = segment::button(ButtonContent {
    appid: 1,
    rows: vec![ButtonRow {
      buttons: vec![
        OicqButton {
          id: Some("b1".into()),
          render_data: ButtonRenderData {
            label: "Link".into(),
            visited_label: "Done".into(),
            style: 0,
          },
          action: ButtonAction {
            kind: 0,
            permission: ButtonPermission {
              kind: 1,
              ..Default::default()
            },
            data: "https://example.test".into(),
            ..Default::default()
          },
        },
        OicqButton {
          id: Some("b2".into()),
          render_data: ButtonRenderData {
            label: "CB".into(),
            visited_label: String::new(),
            style: 0,
          },
          action: ButtonAction {
            kind: 1,
            permission: ButtonPermission {
              kind: 0,
              specify_user_ids: Some(vec!["20001".into()]),
              ..Default::default()
            },
            data: "cb-data".into(),
            ..Default::default()
          },
        },
        OicqButton {
          id: Some("b3".into()),
          render_data: ButtonRenderData {
            label: "Cmd".into(),
            visited_label: String::new(),
            style: 1,
          },
          action: ButtonAction {
            kind: 2,
            permission: ButtonPermission {
              kind: 2,
              ..Default::default()
            },
            data: "/ping".into(),
            enter: Some(true),
            ..Default::default()
          },
        },
      ],
    }],
  });
  let out = oicq_to_philia(&[btn_elem]);
  match &out[0] {
    MessageSegment::Button { data } => {
      assert_eq!(data[0][0].link.as_deref(), Some("https://example.test"));
      assert_eq!(
        data[0][0].permission,
        Some(StringOrList::One("admin".into()))
      );
      assert_eq!(data[0][1].callback.as_deref(), Some("cb-data"));
      assert_eq!(data[0][2].input.as_deref(), Some("/ping"));
      assert_eq!(data[0][2].send, Some(true));
    }
    other => panic!("expected button, got {other:?}"),
  }
}

#[tokio::test]
async fn test_philia_to_oicq_all_variants_and_non_mutation() {
  let api = MockApi::default();
  let single_perm_btn = ButtonItem {
    text: "SinglePerm".into(),
    clicked_text: None,
    permission: Some(StringOrList::One("20001".into())),
    link: None,
    input: None,
    send: None,
    callback: Some("cb".into()),
    extra: Map::new(),
  };
  let segments = vec![
    MessageSegment::Text {
      data: "hi".into(),
      markdown: Some("**hi**".into()),
      url: None,
    },
    MessageSegment::mention_all(),
    MessageSegment::mention_user("10000", Some("Bot".into())),
    MessageSegment::reply("m-1", Some("orig".into())),
    MessageSegment::reply("missing", None),
    MessageSegment::Button {
      data: vec![vec![single_perm_btn.clone()]],
    },
    MessageSegment::Extend {
      extend: "OICQ.poke".into(),
      data: json!({ "type": "poke", "id": 1 }),
    },
    MessageSegment::Extend {
      extend: "Other.custom".into(),
      data: json!({ "ok": true }),
    },
    MessageSegment::Platform {
      matcher: ModeMatch {
        mode: MatchMode::Include,
        list: StringOrList::One("OICQ".into()),
      },
      data: json!({ "type": "text", "text": "matched" }),
    },
    MessageSegment::Platform {
      matcher: ModeMatch {
        mode: MatchMode::Include,
        list: StringOrList::One("Milky".into()),
      },
      data: json!({ "type": "text", "text": "skipped" }),
    },
    MessageSegment::File(FileSegment::from_id("a.bin", "f-1")),
    MessageSegment::Image(FileSegment::from_path("b.png", "/tmp/b.png")),
    MessageSegment::Voice(FileSegment::from_binary("c.silk", BASE64.encode(b"voice"))),
    MessageSegment::Audio(FileSegment::from_url("d.mp3", "https://example.test/d.mp3")),
    MessageSegment::Video(FileSegment::from_url("e.mp4", "https://example.test/e.mp4")),
  ];

  let conv = philia_to_oicq_detailed(Some(&api), "10000", &segments).await;
  assert!(conv.atall);
  assert!(conv.atme);
  assert!(
    matches!(&conv.source, Some(OicqElement::Quote { message_id, .. }) if message_id == "m-1")
  );
  // Verify original ButtonItem permission was not mutated into an array
  assert_eq!(
    single_perm_btn.permission,
    Some(StringOrList::One("20001".into()))
  );
  assert!(conv.elements.iter().any(|e| matches!(e, OicqElement::File { file: FileSource::Str(s), .. } if s == "https://example.test/resolved.bin")));
  assert!(conv.elements.iter().any(
    |e| matches!(e, OicqElement::Image { file: FileSource::Str(s), .. } if s == "/tmp/b.png")
  ));
  assert!(
    conv.elements.iter().any(
      |e| matches!(e, OicqElement::Record { file: FileSource::Bytes(b), .. } if b == b"voice")
    )
  );
  assert!(conv.elements.iter().any(|e| matches!(e, OicqElement::Video { file: FileSource::Str(s), .. } if s == "https://example.test/e.mp4")));
  assert!(
    conv
      .elements
      .iter()
      .any(|e| matches!(e, OicqElement::Poke { id: 1, .. }))
  );
  assert!(
    conv
      .elements
      .iter()
      .any(|e| matches!(e, OicqElement::Extend { extend, .. } if extend == "Other.custom"))
  );
  assert!(
    conv
      .elements
      .iter()
      .any(|e| matches!(e, OicqElement::Text { text, .. } if text == "matched"))
  );
  assert!(
    conv
      .elements
      .iter()
      .any(|e| matches!(e, OicqElement::Platform { .. }))
  );
}

#[tokio::test]
async fn test_philia_to_oicq_without_api_fallback() {
  let segs = vec![
    MessageSegment::reply("m-1", Some("orig".into())),
    MessageSegment::File(FileSegment::from_id("f.bin", "fid-9")),
  ];
  let elems = philia_to_oicq(None, "10000", &segs).await;
  assert_eq!(elems.len(), 2);
  assert!(matches!(&elems[0], OicqElement::Reply { id, .. } if id == "m-1"));
  assert!(matches!(&elems[1], OicqElement::File { fid: Some(fid), .. } if fid == "fid-9"));
}

#[tokio::test]
async fn test_group_message_atme_atall_display_cqcode() {
  let ev = make_group_msg_event(vec![
    MessageSegment::reply("r-1", None),
    MessageSegment::mention_all(),
    MessageSegment::mention_user("10000", Some("Bot".into())),
    MessageSegment::text(" hello"),
  ]);
  let gm = GroupMessage::deserialize(&ev, "10000", None).await;
  assert!(gm.atall);
  assert!(gm.atme);
  assert_eq!(gm.nickname(), "AliceCard");
  assert_eq!(gm.sender.role, "admin");
  assert!(gm.to_string().contains("hello"));
  assert!(gm.to_cqcode().contains("[CQ:at,qq=all]"));
  assert!(gm.to_cqcode().contains("[CQ:at,"));
}

#[tokio::test]
async fn test_private_message_is_self_direction() {
  let mut ev = make_group_msg_event(vec![MessageSegment::text("dm")]);
  ev.scene = "user".into();
  ev.group = None;
  ev.is_self = Some(true);
  let pm = PrivateMessage::deserialize(&ev, "10000", None).await;
  assert_eq!(pm.from_id, "10000");
  assert_eq!(pm.to_id, "20001");
  assert_eq!(pm.to_string(), "dm");
}

#[tokio::test]
async fn test_oicq_message_enum_dispatch() {
  let g_ev = make_group_msg_event(vec![MessageSegment::text("g")]);
  assert!(matches!(
    OicqMessage::deserialize(&g_ev, "10000", None).await,
    OicqMessage::Group(_)
  ));
  let mut p_ev = g_ev;
  p_ev.scene = "user".into();
  assert!(matches!(
    OicqMessage::deserialize(&p_ev, "10000", None).await,
    OicqMessage::Private(_)
  ));
}

#[test]
fn test_event_keys_bubbling_order() {
  let gm = GroupMessage {
    post_type: "message".into(),
    message_type: "group".into(),
    sub_type: "normal".into(),
    message_id: "1".into(),
    time: 0,
    seq: 0,
    rand: 0,
    font: "unknown".into(),
    group_id: "30001".into(),
    group_name: "G".into(),
    user_id: "20001".into(),
    sender: Default::default(),
    message: vec![],
    raw_message: String::new(),
    atme: false,
    atall: false,
    source: None,
  };
  assert_eq!(
    event_keys(&OicqEvent::GroupMessage(gm)),
    vec!["message.group.normal", "message.group", "message"]
  );
  assert_eq!(
    event_keys(&OicqEvent::GroupRecall(philia_oicq::GroupRecallEvent {
      group_id: "30001".into(),
      user_id: "20001".into(),
      operator_id: "20002".into(),
      message_id: "m".into(),
      seq: 1,
      rand: 2,
      time: 3,
    })),
    vec!["notice.group.recall", "notice.group", "notice"]
  );
  assert_eq!(
    event_keys(&OicqEvent::FriendRequest(philia_oicq::FriendRequestEvent {
      user_id: "20001".into(),
      nickname: "Alice".into(),
      flag: "f".into(),
      seq: 1,
      time: 2,
      comment: "hi".into(),
    })),
    vec!["request.friend.add", "request.friend", "request"]
  );
}

#[test]
fn test_event_emitter_bubbling() {
  let emitter = OicqEventEmitter::new();
  let seen = Arc::new(std::sync::Mutex::new(Vec::<&'static str>::new()));
  for (key, tag) in [
    ("notice.group.admin", "exact"),
    ("notice.group", "mid"),
    ("notice", "top"),
  ] {
    let seen = seen.clone();
    emitter.on(key, move |_| {
      seen.lock().unwrap().push(tag);
    });
  }
  emitter.emit(&OicqEvent::GroupAdmin(philia_oicq::GroupAdminEvent {
    group_id: "30001".into(),
    user_id: "20001".into(),
    set: true,
  }));
  assert_eq!(*seen.lock().unwrap(), vec!["exact", "mid", "top"]);
}

#[tokio::test]
async fn test_from_philia_event_all_notices_and_requests() {
  let base = |event_type: &str, scene: &str| PhiliaEvent {
    id: "ev-1".into(),
    event_type: event_type.into(),
    scene: scene.into(),
    time: 100,
    user: UserInfo {
      id: "20001".into(),
      name: "Alice".into(),
      ..Default::default()
    },
    member: None,
    group: Some(PhiliaGroupInfo {
      id: "30001".into(),
      name: "G1".into(),
      ..Default::default()
    }),
    message: None,
    summary: None,
    is_self: None,
    is_self_target: None,
    message_id: Some("mid-1".into()),
    reason: Some("hello".into()),
    state: None,
    target: Some(UserInfo {
      id: "20002".into(),
      name: "Bob".into(),
      ..Default::default()
    }),
    operator: Some(GroupMemberInfo {
      id: "20003".into(),
      ..Default::default()
    }),
    invitor: None,
    file: None,
    reaction: None,
    change: None,
    raw: Some(
      json!({ "seq": 5, "rand": 6, "action": "poked", "suffix": "!", "set": true, "duration": 60 }),
    ),
    seq: None,
  };

  let api = MockApi::default();
  let fr = from_philia_event(&base("request", "user_add"), "10000", None)
    .await
    .unwrap();
  if let OicqEvent::FriendRequest(req) = fr {
    assert!(req.approve(&api, true).await.unwrap());
  } else {
    panic!("expected FriendRequest");
  }

  let gr = from_philia_event(&base("request", "group_invite"), "10000", None)
    .await
    .unwrap();
  if let OicqEvent::GroupRequest(req) = gr {
    assert_eq!(req.sub_type, "invite");
    assert!(req.approve(&api, false).await.unwrap());
  } else {
    panic!("expected GroupRequest");
  }

  assert!(matches!(
    from_philia_event(&base("notice", "user_message_recall"), "10000", None).await,
    Some(OicqEvent::FriendRecall(_))
  ));
  assert!(matches!(
    from_philia_event(&base("notice", "group_message_recall"), "10000", None).await,
    Some(OicqEvent::GroupRecall(_))
  ));
  assert!(matches!(
    from_philia_event(&base("notice", "user_poke"), "10000", None).await,
    Some(OicqEvent::FriendPoke(_))
  ));
  assert!(matches!(
    from_philia_event(&base("notice", "group_poke"), "10000", None).await,
    Some(OicqEvent::GroupPoke(_))
  ));
  assert!(matches!(
    from_philia_event(&base("notice", "group_member_add"), "10000", None).await,
    Some(OicqEvent::GroupMemberIncrease(_))
  ));
  assert!(matches!(
    from_philia_event(&base("notice", "group_member_del"), "10000", None).await,
    Some(OicqEvent::GroupMemberDecrease(_))
  ));
  assert!(
    matches!(from_philia_event(&base("notice", "group_admin"), "10000", None).await, Some(OicqEvent::GroupAdmin(e)) if e.set)
  );
  assert!(
    matches!(from_philia_event(&base("notice", "group_mute"), "10000", None).await, Some(OicqEvent::GroupMute(e)) if e.duration == 60)
  );
  assert!(
    from_philia_event(&base("unknown", "unknown"), "10000", None)
      .await
      .is_none()
  );
}

#[test]
fn test_safe_mute_left() {
  assert_eq!(safe_mute_left(None), 0);
  assert_eq!(safe_mute_left(Some(-100)), 0);
  assert_eq!(safe_mute_left(Some(timestamp() - 50)), 0);
  assert!(safe_mute_left(Some(timestamp() + 120)) >= 119);
}

#[tokio::test]
async fn test_friend_methods_and_class_id_zero() {
  let api = Arc::new(MockApi::default());
  let client = OicqClient::new(api.clone(), OicqConfig::default());
  client.login().await.unwrap();
  client.set_class_name(0, "MyFriends");

  let friend = client.pick_friend("20001", true).unwrap();
  assert_eq!(friend.user_id(), "20001");
  assert_eq!(friend.nickname(), Some("Alice"));
  assert_eq!(friend.remark(), Some("Ali"));
  assert_eq!(friend.class_id(), Some(0));
  assert_eq!(friend.class_name().as_deref(), Some("MyFriends"));
  assert_eq!(
    friend.get_avatar_url(100),
    "https://q.qlogo.cn/g?b=qq&s=100&nk=20001"
  );
  assert!(client.pick_friend("99999", true).is_err());

  let ret = friend.send_msg(&[segment::text("hello")]).await.unwrap();
  assert_eq!(ret.message_id, "msg-1");
  assert!(friend.send_msg(&[]).await.is_err());
  assert!(friend.recall_msg("msg-1").await.unwrap());
  friend.set_remark("Bestie").await.unwrap();
  friend
    .set_friend_req(7, true, Some("Note"), false)
    .await
    .unwrap();
  friend.poke(false).await.unwrap();
  friend.thumb_up(5).await.unwrap();
  let hist = friend.get_chat_history(1000, 10).await.unwrap();
  assert_eq!(hist.len(), 2);
  assert_eq!(
    friend
      .send_file(FileSource::Bytes(b"abc".to_vec()), Some("a.txt".into()))
      .await
      .unwrap(),
    "f-1"
  );
  friend.delete(false).await.unwrap();

  let names = api.call_names().await;
  assert!(names.contains(&"setInfo".to_string()));
  assert!(names.contains(&"sendUserLike".to_string()));
  assert!(names.contains(&"delUser".to_string()));
}

#[tokio::test]
async fn test_group_and_member_methods() {
  let api = Arc::new(MockApi::default());
  let client = OicqClient::new(api.clone(), OicqConfig::default());
  client.login().await.unwrap();

  let mut group = client.pick_group("30001", true).unwrap();
  assert_eq!(group.name(), Some("TestGroup"));
  assert!(group.is_owner());
  assert!(group.is_admin());
  assert!(group.all_muted());
  assert_eq!(group.mute_left(), 0);
  assert_eq!(
    group.get_avatar_url(140, 1),
    "https://p.qlogo.cn/gh/30001/30001_1/140"
  );
  assert!(client.pick_group("99999", true).is_err());

  let hist_all = group.get_chat_history(0, 20).await.unwrap();
  assert_eq!(hist_all.len(), 2); // seq == 0 must not filter out positive seqs
  let hist_le_10 = group.get_chat_history(10, 20).await.unwrap();
  assert_eq!(hist_le_10.len(), 1);
  assert_eq!(hist_le_10[0].seq, 5);

  let renewed = group.renew().await.unwrap();
  assert_eq!(renewed.group_name, "RefreshedGroup");

  let members = group.get_member_map(false).await.unwrap();
  assert_eq!(members.len(), 2);

  let mut member = group.pick_member("20001", true).unwrap();
  assert_eq!(member.card(), Some("AliceCard"));
  assert!(member.is_admin());
  assert!(member.mute_left() > 0);
  assert!(group.pick_member("99999", true).is_err());

  let m_renew = member.renew().await.unwrap();
  assert_eq!(m_renew.nickname, "Alice"); // preserved
  assert_eq!(m_renew.card, "AliceCard"); // preserved
  assert!(member.is_owner());
  assert!(member.as_friend(true).is_ok());

  let node = group.make_forward_msg(vec![Forwardable {
    user_id: "20001".into(),
    message: vec![segment::text("hi")],
    nickname: Some("Alice".into()),
    time: Some(1),
  }]);
  assert_eq!(node.elem_type(), "node");
  let fwd_ret = group
    .send_forward_msg(&[Forwardable {
      user_id: "20001".into(),
      message: vec![segment::text("hi")],
      nickname: Some("Alice".into()),
      time: Some(1),
    }])
    .await
    .unwrap();
  assert_eq!(fwd_ret.message_id, "fwd-1");

  group.set_name("New").await.unwrap();
  group
    .set_avatar(FileSource::Str("https://example.test/g.png".into()))
    .await
    .unwrap();
  group.mute_all(true).await.unwrap();
  group.mute_member("20001", 60).await.unwrap();
  group.kick_member("20001", false).await.unwrap();
  group.set_admin("20001", true).await.unwrap();
  group.set_card("20001", "Card").await.unwrap();
  group.set_title("20001", "VIP", -1).await.unwrap();
  group.poke_member("20001").await.unwrap();
  group.quit().await.unwrap();

  member.set_card("MC").await.unwrap();
  member.set_title("T", -1).await.unwrap();
  member.set_admin(false).await.unwrap();
  member.mute(30).await.unwrap();
  member.kick(true).await.unwrap();
  member.poke().await.unwrap();
}

#[tokio::test]
async fn test_gfs_operations_and_upload_fallback() {
  let api = Arc::new(MockApi::default());
  let client = OicqClient::new(api.clone(), OicqConfig::default());
  client.login().await.unwrap();

  let gfs = client.pick_group("30001", false).unwrap().fs();
  assert_eq!(gfs.group_id(), "30001");
  assert_eq!(gfs.df().await.unwrap().free, 800);
  assert_eq!(gfs.stat("/doc").await.unwrap().name, "doc.pdf");
  assert_eq!(gfs.dir("/", 0, 100).await.unwrap().len(), 1);
  assert_eq!(gfs.mkdir("docs").await.unwrap().name, "docs");
  gfs.rm("/doc").await.unwrap();
  gfs.rename("/doc", "doc2").await.unwrap();
  gfs.mv("/doc2", "/docs").await.unwrap();
  assert_eq!(
    gfs.download_url("fs-1").await.unwrap(),
    "https://example.test/gfs/doc.pdf"
  );

  let uploaded = gfs
    .upload(
      FileSource::Bytes(b"hello".to_vec()),
      Some("/"),
      Some("hello.txt"),
    )
    .await
    .unwrap();
  assert_eq!(uploaded.fid, "fs-1");

  // Simulate unsupported uploadGroupFSFile -> clean fallback to send_msg with File segment
  api.fail_upload_gfs.store(true, Ordering::SeqCst);
  let fallback = gfs
    .upload(FileSource::Bytes(b"fb".to_vec()), Some("/"), Some("fb.txt"))
    .await
    .unwrap();
  assert_eq!(fallback.fid, "f-1");
}

#[tokio::test]
async fn test_client_lifecycle_and_roaming_stamp() {
  let api = Arc::new(MockApi::default());
  let client = OicqClient::new(api.clone(), OicqConfig::default());
  let got_online = Arc::new(AtomicBool::new(false));
  let got_offline = Arc::new(AtomicBool::new(false));
  let got_msg = Arc::new(AtomicBool::new(false));

  {
    let f = got_online.clone();
    client.on("system.online", move |_| f.store(true, Ordering::SeqCst));
  }
  {
    let f = got_offline.clone();
    client.on("system.offline", move |_| f.store(true, Ordering::SeqCst));
  }
  {
    let f = got_msg.clone();
    client.on("message", move |_| f.store(true, Ordering::SeqCst));
  }

  client.login().await.unwrap();
  assert!(client.is_online());
  assert_eq!(client.status(), OnlineStatus::Online);
  assert_eq!(client.uin(), "10000");
  assert_eq!(client.nickname(), "Bot");
  assert!(got_online.load(Ordering::SeqCst));
  assert_eq!(client.fl().len(), 1);
  assert_eq!(client.gl().len(), 1);

  let s_true = client.get_roaming_stamp(true).await.unwrap();
  assert_eq!(s_true["refresh"], json!(true));
  let s_false = client.get_roaming_stamp(false).await.unwrap();
  assert_eq!(s_false["refresh"], json!(false));

  client.set_nickname("NewBot").await.unwrap();
  client
    .set_avatar("https://example.test/a.png")
    .await
    .unwrap();
  client.set_description("desc").await.unwrap();

  assert_eq!(
    client
      .send_private_msg("20001", &[segment::text("p")])
      .await
      .unwrap()
      .message_id,
    "msg-1"
  );
  assert_eq!(
    client
      .send_group_msg("30001", &[segment::text("g")])
      .await
      .unwrap()
      .message_id,
    "msg-1"
  );
  assert_eq!(client.stats().sent_msg_cnt, 2);

  client.delete_msg("msg-1").await.unwrap();
  assert!(matches!(
    client.get_msg("msg-1").await.unwrap(),
    OicqMessage::Group(_)
  ));
  let fwd = client.get_forward_msg("fwd-1").await.unwrap();
  assert_eq!(fwd.len(), 1);

  let ev = make_group_msg_event(vec![MessageSegment::text("bubbled")]);
  client.dispatch_philia_event(&ev).await.unwrap();
  assert!(got_msg.load(Ordering::SeqCst));
  assert_eq!(client.stats().recv_msg_cnt, 1);

  client.logout();
  assert!(!client.is_online());
  assert_eq!(client.status(), OnlineStatus::Offline);
  assert!(got_offline.load(Ordering::SeqCst));
  assert_eq!(
    api.last_params("getRoamingStamp").await.unwrap()["refresh"],
    json!(false)
  );
}

#[test]
fn test_cqcode_button_and_unknown_extend() {
  let parsed = segment::from_cqcode("[CQ:custom_tag,foo=bar,num=42]");
  assert_eq!(parsed.len(), 1);
  assert!(matches!(
      &parsed[0],
      OicqElement::Extend { extend, data } if extend == "OICQ.custom_tag" && data["foo"] == "bar" && data["num"] == 42
  ));
}

#[test]
fn test_oicq_to_philia_quote_empty_message_id_ignored() {
  let q = segment::quote("20001", "", 1, 1, 1, vec![segment::text("ignored")]);
  assert!(oicq_to_philia(&[q]).is_empty());
}

#[test]
fn test_oicq_to_philia_button_items_passthrough() {
  let item = ButtonItem {
    text: "Direct".into(),
    clicked_text: None,
    permission: None,
    link: Some("https://example.test".into()),
    input: None,
    send: None,
    callback: None,
    extra: Map::new(),
  };
  let out = oicq_to_philia(&[segment::button_items(vec![vec![item]])]);
  assert!(matches!(
      &out[0],
      MessageSegment::Button { data } if data[0][0].text == "Direct"
  ));
}

#[tokio::test]
async fn test_philia_to_oicq_button_qqbot_passthrough() {
  let mut extra = Map::new();
  extra.insert(
    "QQBot".into(),
    json!({
        "id": "raw-btn",
        "render_data": { "label": "Raw", "visited_label": "", "style": 0 },
        "action": { "type": 1, "permission": { "type": 2 }, "data": "raw-cb", "unsupport_tips": "" }
    }),
  );
  let btn = ButtonItem {
    text: "Ignored".into(),
    clicked_text: None,
    permission: None,
    link: None,
    input: None,
    send: None,
    callback: None,
    extra,
  };
  let elems = philia_to_oicq(
    None,
    "10000",
    &[MessageSegment::Button {
      data: vec![vec![btn]],
    }],
  )
  .await;
  assert!(matches!(
      &elems[0],
      OicqElement::Button { content: Some(c), .. } if c.rows[0].buttons[0].id.as_deref() == Some("raw-btn")
  ));
}

#[tokio::test]
async fn test_v41_new_notices_raw_packet_1404_and_seq_dedup() {
  let base = |event_type: &str, scene: &str| PhiliaEvent {
    id: "ev-v41".into(),
    event_type: event_type.into(),
    scene: scene.into(),
    time: 100,
    user: UserInfo {
      id: "20001".into(),
      name: "Alice".into(),
      ..Default::default()
    },
    member: None,
    group: Some(PhiliaGroupInfo {
      id: "30001".into(),
      name: "G1".into(),
      ..Default::default()
    }),
    message: None,
    summary: None,
    is_self: None,
    is_self_target: None,
    message_id: Some("mid-v41".into()),
    reason: Some("network drop".into()),
    state: None,
    target: Some(UserInfo {
      id: "20002".into(),
      name: "Bob".into(),
      ..Default::default()
    }),
    operator: Some(GroupMemberInfo {
      id: "20003".into(),
      ..Default::default()
    }),
    invitor: None,
    file: Some(FileSegment {
      data: FileDataKind::Url,
      name: "report.pdf".into(),
      id: Some("fid-99".into()),
      url: Some("https://example.com/report.pdf".into()),
      path: None,
      binary: None,
      summary: None,
      size: Some(4096),
    }),
    reaction: Some(philia_protocol::MessageReactionData {
      reaction_type: "emoji".into(),
      id: "128077".into(),
    }),
    change: Some(json!({ "name": "NewGroupName" })),
    raw: None,
    seq: None,
  };

  let mut kickoff = base("notice", "bot_offline");
  kickoff.state = Some("kickoff".into());
  kickoff.reason = Some("kicked by another device".into());
  assert_eq!(
    from_philia_event(&kickoff, "10000", None)
      .await
      .unwrap()
      .primary_key(),
    "system.offline.kickoff"
  );
  assert_eq!(
    from_philia_event(&base("notice", "bot_offline"), "10000", None)
      .await
      .unwrap()
      .primary_key(),
    "system.offline.network"
  );
  assert_eq!(
    from_philia_event(&base("notice", "user_file_upload"), "10000", None)
      .await
      .unwrap()
      .primary_key(),
    "notice.friend.file"
  );
  assert_eq!(
    from_philia_event(&base("notice", "group_file_upload"), "10000", None)
      .await
      .unwrap()
      .primary_key(),
    "notice.group.file"
  );
  assert!(matches!(
    from_philia_event(&base("notice", "group_essence_message_add"), "10000", None)
      .await
      .unwrap(),
    OicqEvent::GroupEssence(e) if e.set && e.message_id == "mid-v41"
  ));
  assert!(matches!(
    from_philia_event(&base("notice", "group_essence_message_del"), "10000", None)
      .await
      .unwrap(),
    OicqEvent::GroupEssence(e) if !e.set
  ));
  assert!(matches!(
    from_philia_event(&base("notice", "user_message_reaction_add"), "10000", None)
      .await
      .unwrap(),
    OicqEvent::FriendReaction(e) if e.set && e.reaction_id == "128077"
  ));
  assert!(matches!(
    from_philia_event(&base("notice", "user_message_reaction_del"), "10000", None)
      .await
      .unwrap(),
    OicqEvent::FriendReaction(e) if !e.set
  ));
  assert!(matches!(
    from_philia_event(&base("notice", "group_message_reaction_add"), "10000", None)
      .await
      .unwrap(),
    OicqEvent::GroupReaction(e) if e.set && e.group_id.as_deref() == Some("30001")
  ));
  assert!(matches!(
    from_philia_event(&base("notice", "group_message_reaction_del"), "10000", None)
      .await
      .unwrap(),
    OicqEvent::GroupReaction(e) if !e.set
  ));
  assert_eq!(
    from_philia_event(&base("notice", "group_info"), "10000", None)
      .await
      .unwrap()
      .primary_key(),
    "notice.group.info"
  );
  assert_eq!(
    from_philia_event(&base("notice", "group_member_info"), "10000", None)
      .await
      .unwrap()
      .primary_key(),
    "notice.group.member_info"
  );

  // Raw packet methods return structured 1404 error.
  let client = OicqClient::with_uin("10000", Arc::new(MockApi::default()), OicqConfig::default());
  for err in [
    client.send_oidb("cmd", b"").await.unwrap_err(),
    client.write_uni("cmd", b"").await.unwrap_err(),
    client.send_packet("cmd", b"").await.unwrap_err(),
    client.send_uni("cmd", b"").await.unwrap_err(),
    client.send_oidb_svc_trpc_tcp("cmd", b"").await.unwrap_err(),
  ] {
    assert_eq!(
      err.detail.as_ref().and_then(|d| d.get("code")),
      Some(&json!(1404))
    );
  }

  // OicqClient last_seq deduplication.
  let mut ev1 = base("notice", "group_info");
  ev1.seq = Some(7);
  assert!(client.dispatch_philia_event(&ev1).await.is_some());
  assert_eq!(client.last_seq(), Some(7));
  assert_eq!(client.resume_from_seq(), Some(7));
  assert!(client.dispatch_philia_event(&ev1).await.is_none());
  let mut ev2 = base("notice", "group_info");
  ev2.seq = Some(8);
  assert!(client.dispatch_philia_event(&ev2).await.is_some());
  assert_eq!(client.last_seq(), Some(8));
}

#[tokio::test]
async fn test_v41_file_16mib_guard_and_get_file_recursion_cap() {
  // Create a sparse file > 16 MiB and ensure prepare_file_segment keeps path ref instead of reading bytes.
  let tmp = std::env::temp_dir().join(format!("philia-rs-big-{}.bin", std::process::id()));
  {
    let f = std::fs::File::create(&tmp).unwrap();
    f.set_len(16 * 1024 * 1024 + 1024).unwrap();
  }
  let segs = oicq_to_philia(&[OicqElement::File {
    file: FileSource::Str(tmp.to_string_lossy().to_string()),
    name: Some("big.bin".into()),
    fid: None,
    md5: None,
    pid: None,
    size: None,
    duration: None,
  }]);
  let _ = std::fs::remove_file(&tmp);
  match &segs[0] {
    MessageSegment::File(fs) => {
      assert_eq!(fs.data, FileDataKind::Path);
      assert!(fs.binary.is_none());
      assert_eq!(fs.size, Some(16 * 1024 * 1024 + 1024));
    }
    other => panic!("expected File segment, got {other:?}"),
  }

  // get_file returning another FileDataKind::Id must stop after depth=1 and preserve metadata.
  struct LoopingFileApi(std::sync::atomic::AtomicUsize);
  #[async_trait::async_trait]
  impl PhiliaApi for LoopingFileApi {
    async fn get_file(&self, id: &str) -> Result<FileSegment> {
      self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
      Ok(FileSegment {
        data: FileDataKind::Id,
        name: String::new(),
        id: Some(format!("{id}-next")),
        url: None,
        path: None,
        binary: None,
        summary: None,
        size: None,
      })
    }
    async fn get_version(&self) -> Result<VersionInfo> {
      unimplemented!()
    }
    async fn get_self_info(&self, _: bool) -> Result<SelfInfo> {
      unimplemented!()
    }
    async fn set_self_info(&self, _: Value) -> Result<()> {
      unimplemented!()
    }
    async fn get_user_array(&self, _: bool) -> Result<Vec<UserInfo>> {
      unimplemented!()
    }
    async fn get_group_array(&self, _: bool) -> Result<Vec<PhiliaGroupInfo>> {
      unimplemented!()
    }
    async fn get_group_info(&self, _: &str, _: bool) -> Result<PhiliaGroupInfo> {
      unimplemented!()
    }
    async fn get_group_member_array(&self, _: &str, _: bool) -> Result<Vec<GroupMemberInfo>> {
      unimplemented!()
    }
    async fn get_group_member_info(&self, _: &str, _: &str, _: bool) -> Result<GroupMemberInfo> {
      unimplemented!()
    }
    async fn set_info(&self, _: &str, _: &str, _: Value) -> Result<()> {
      unimplemented!()
    }
    async fn set_group_member_info(&self, _: &str, _: &str, _: Value) -> Result<()> {
      unimplemented!()
    }
    async fn del_user(&self, _: &str, _: bool) -> Result<()> {
      unimplemented!()
    }
    async fn del_group(&self, _: &str, _: bool, _: bool) -> Result<()> {
      unimplemented!()
    }
    async fn del_group_member(&self, _: &str, _: &str, _: bool) -> Result<()> {
      unimplemented!()
    }
    async fn send_msg(&self, _: &str, _: &str, _: Vec<MessageSegment>) -> Result<SendMsgResponse> {
      unimplemented!()
    }
    async fn send_multi_msg(
      &self,
      _: &str,
      _: &str,
      _: Vec<ForwardNode>,
    ) -> Result<Vec<SendMsgResponse>> {
      unimplemented!()
    }
    async fn get_msg(&self, _: &str) -> Result<PhiliaEvent> {
      unimplemented!()
    }
    async fn del_msg(&self, _: &str) -> Result<()> {
      unimplemented!()
    }
    async fn get_chat_history(
      &self,
      _: &str,
      _: &str,
      _: Option<usize>,
      _: bool,
    ) -> Result<Vec<PhiliaEvent>> {
      unimplemented!()
    }
    async fn get_request_array(
      &self,
      _: Option<&str>,
      _: Option<usize>,
    ) -> Result<Vec<PhiliaEvent>> {
      unimplemented!()
    }
    async fn set_request(&self, _: &str, _: bool, _: Option<&str>, _: bool) -> Result<()> {
      unimplemented!()
    }
    async fn call_raw(&self, _: &str, _: Value) -> Result<Value> {
      unimplemented!()
    }
  }

  let api = LoopingFileApi(std::sync::atomic::AtomicUsize::new(0));
  let elems = philia_to_oicq(
    Some(&api),
    "10000",
    &[MessageSegment::File(FileSegment {
      data: FileDataKind::Id,
      name: "orig.txt".into(),
      id: Some("id-0".into()),
      url: Some("https://example.com/orig.txt".into()),
      path: None,
      binary: None,
      summary: None,
      size: Some(1234),
    })],
  )
  .await;
  assert_eq!(api.0.load(std::sync::atomic::Ordering::SeqCst), 1);
  match &elems[0] {
    OicqElement::File {
      name, size, fid, ..
    } => {
      assert_eq!(name.as_deref(), Some("orig.txt"));
      assert_eq!(*size, Some(1234));
      assert_eq!(fid.as_deref(), Some("id-0-next"));
    }
    other => panic!("expected OicqElement::File, got {other:?}"),
  }
}
