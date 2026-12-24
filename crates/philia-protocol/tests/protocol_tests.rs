#![allow(clippy::type_complexity)]

use async_trait::async_trait;
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use philia_connect::RpcEndpoint;
use philia_protocol::{
    EventRouter, EventSubscription, FileDataKind, FileSegment, ForwardNode, GroupInfo,
    GroupMemberInfo, MemberRole, MessageSegment, PhiliaApi, PhiliaEvent, RpcApiClient, SelfInfo,
    SendMsgResponse, TtyApi, TtyImpl, TtyMessageConverter, UserInfo, VersionDetail, VersionInfo,
    dispatch_api_call,
};
use philia_util::{MatchMode, ModeMatch, PhiliaError, Result, StringOrList, new_ulid};
use serde_json::{Map, Value, json};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

struct TempDirGuard {
    path: PathBuf,
}

impl TempDirGuard {
    fn new(prefix: &str) -> Self {
        let path = std::env::temp_dir().join(format!("{prefix}-{}", new_ulid()));
        std::fs::create_dir_all(&path).expect("create temp dir");
        Self { path }
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

struct DispatchEndpoint {
    id: String,
    api: Arc<dyn PhiliaApi>,
    calls: Mutex<Vec<(String, Value)>>,
}

impl DispatchEndpoint {
    fn new(id: &str, api: Arc<dyn PhiliaApi>) -> Self {
        Self {
            id: id.to_string(),
            api,
            calls: Mutex::new(Vec::new()),
        }
    }

    fn take_calls(&self) -> Vec<(String, Value)> {
        std::mem::take(&mut *self.calls.lock().unwrap())
    }
}

#[async_trait]
impl RpcEndpoint for DispatchEndpoint {
    fn id(&self) -> &str {
        &self.id
    }

    fn is_open(&self) -> bool {
        true
    }

    async fn request_raw(&self, method: &str, params: Value) -> Result<Value> {
        self.calls
            .lock()
            .unwrap()
            .push((method.to_string(), params.clone()));
        dispatch_api_call(self.api.as_ref(), method, params).await
    }
}

struct RecordingEndpoint {
    id: String,
    open: AtomicBool,
    fail: bool,
    calls: Mutex<Vec<(String, Value)>>,
    on_request: Option<Arc<dyn Fn(String, Value) -> Result<Value> + Send + Sync>>,
}

impl RecordingEndpoint {
    fn new(id: &str) -> Arc<Self> {
        Arc::new(Self {
            id: id.to_string(),
            open: AtomicBool::new(true),
            fail: false,
            calls: Mutex::new(Vec::new()),
            on_request: None,
        })
    }

    fn failing(id: &str) -> Arc<Self> {
        Arc::new(Self {
            id: id.to_string(),
            open: AtomicBool::new(true),
            fail: true,
            calls: Mutex::new(Vec::new()),
            on_request: None,
        })
    }

    fn calls(&self) -> Vec<(String, Value)> {
        self.calls.lock().unwrap().clone()
    }
}

#[async_trait]
impl RpcEndpoint for RecordingEndpoint {
    fn id(&self) -> &str {
        &self.id
    }

    fn is_open(&self) -> bool {
        self.open.load(Ordering::SeqCst)
    }

    async fn request_raw(&self, method: &str, params: Value) -> Result<Value> {
        self.calls
            .lock()
            .unwrap()
            .push((method.to_string(), params.clone()));
        if self.fail {
            return Err(PhiliaError::msg("handler failure"));
        }
        if let Some(ref cb) = self.on_request {
            return cb(method.to_string(), params);
        }
        Ok(json!({ "ok": true }))
    }
}

struct FullMockApi;

#[async_trait]
impl PhiliaApi for FullMockApi {
    async fn get_version(&self) -> Result<VersionInfo> {
        Ok(VersionInfo {
            impl_info: VersionDetail {
                id: "MOCK".to_string(),
                name: "MockImpl".to_string(),
                version: "1.0.0".to_string(),
            },
            proto: VersionDetail {
                id: "MOCK".to_string(),
                name: "MockProto".to_string(),
                version: "2.0.0".to_string(),
            },
        })
    }

    async fn get_self_info(&self, refresh: bool) -> Result<SelfInfo> {
        let mut extra = Map::new();
        extra.insert("refreshed".to_string(), json!(refresh));
        Ok(SelfInfo {
            id: "self_1".to_string(),
            name: "Bot".to_string(),
            avatar: Some("https://example.invalid/a.png".to_string()),
            extra,
        })
    }

    async fn set_self_info(&self, data: Value) -> Result<()> {
        assert_eq!(data["name"], "NewBot");
        Ok(())
    }

    async fn get_user_info(&self, id: &str, refresh: bool) -> Result<UserInfo> {
        let mut extra = Map::new();
        extra.insert("refreshed".to_string(), json!(refresh));
        Ok(UserInfo {
            id: id.to_string(),
            name: "Alice".to_string(),
            extra,
            ..Default::default()
        })
    }

    async fn get_group_info(&self, id: &str, refresh: bool) -> Result<GroupInfo> {
        let mut extra = Map::new();
        extra.insert("refreshed".to_string(), json!(refresh));
        Ok(GroupInfo {
            id: id.to_string(),
            name: "GroupA".to_string(),
            extra,
            ..Default::default()
        })
    }

    async fn get_group_member_info(
        &self,
        gid: &str,
        uid: &str,
        refresh: bool,
    ) -> Result<GroupMemberInfo> {
        let mut extra = Map::new();
        extra.insert("gid".to_string(), json!(gid));
        extra.insert("refreshed".to_string(), json!(refresh));
        Ok(GroupMemberInfo {
            id: uid.to_string(),
            name: "MemberA".to_string(),
            card: "CardA".to_string(),
            role: Some(MemberRole::Admin),
            extra,
            ..Default::default()
        })
    }

    async fn set_info(&self, scene: &str, id: &str, data: Value) -> Result<()> {
        assert_eq!(scene, "user");
        assert_eq!(id, "u1");
        assert_eq!(data["remark"], "r1");
        Ok(())
    }

    async fn set_group_member_info(&self, gid: &str, uid: &str, data: Value) -> Result<()> {
        assert_eq!(gid, "g1");
        assert_eq!(uid, "u1");
        assert_eq!(data["card"], "NewCard");
        Ok(())
    }

    async fn del_user(&self, id: &str, block: bool) -> Result<()> {
        assert_eq!(id, "u1");
        assert!(block);
        Ok(())
    }

    async fn del_group(&self, id: &str, block: bool, dismiss: bool) -> Result<()> {
        assert_eq!(id, "g1");
        assert!(block);
        assert!(dismiss);
        Ok(())
    }

    async fn del_group_member(&self, gid: &str, uid: &str, block: bool) -> Result<()> {
        assert_eq!(gid, "g1");
        assert_eq!(uid, "u1");
        assert!(block);
        Ok(())
    }

    async fn send_msg(
        &self,
        scene: &str,
        id: &str,
        data: Vec<MessageSegment>,
    ) -> Result<SendMsgResponse> {
        assert_eq!(scene, "group");
        assert_eq!(id, "g1");
        assert_eq!(data.len(), 1);
        Ok(SendMsgResponse {
            id: "m100".to_string(),
            time: 1234,
            file_id: None,
            raw: Some(json!({ "scene": scene })),
        })
    }

    async fn send_multi_msg(
        &self,
        scene: &str,
        id: &str,
        data: Vec<ForwardNode>,
    ) -> Result<Vec<SendMsgResponse>> {
        assert_eq!(scene, "user");
        assert_eq!(id, "u1");
        Ok(data
            .into_iter()
            .enumerate()
            .map(|(i, _)| SendMsgResponse {
                id: format!("mm_{i}"),
                time: 2000 + i as i64,
                file_id: None,
                raw: None,
            })
            .collect())
    }

    async fn get_msg(&self, id: &str) -> Result<PhiliaEvent> {
        Ok(make_message_event(id, "user", "u1", None, "hello"))
    }

    async fn del_msg(&self, id: &str) -> Result<()> {
        assert_eq!(id, "m100");
        Ok(())
    }

    async fn send_msg_forward(&self, scene: &str, id: &str, mid: &str) -> Result<SendMsgResponse> {
        assert_eq!(scene, "group");
        assert_eq!(id, "g1");
        assert_eq!(mid, "m100");
        Ok(SendMsgResponse {
            id: "fwd_1".to_string(),
            time: 3000,
            file_id: None,
            raw: None,
        })
    }

    async fn get_file(&self, id: &str) -> Result<FileSegment> {
        Ok(FileSegment::from_binary(
            id.to_string(),
            BASE64_STANDARD.encode(b"payload"),
        ))
    }

    async fn get_chat_history(
        &self,
        history_type: &str,
        id: &str,
        count: Option<usize>,
        newer: bool,
    ) -> Result<Vec<PhiliaEvent>> {
        assert_eq!(history_type, "message");
        assert_eq!(id, "m100");
        assert_eq!(count, Some(5));
        assert!(newer);
        Ok(vec![make_message_event("m101", "user", "u1", None, "hi")])
    }

    async fn get_user_list(&self, refresh: bool) -> Result<Vec<String>> {
        assert!(refresh);
        Ok(vec!["u1".to_string(), "u2".to_string()])
    }

    async fn get_user_array(&self, refresh: bool) -> Result<Vec<UserInfo>> {
        assert!(refresh);
        Ok(vec![UserInfo {
            id: "u1".to_string(),
            name: "Alice".to_string(),
            ..Default::default()
        }])
    }

    async fn get_group_list(&self, refresh: bool) -> Result<Vec<String>> {
        assert!(refresh);
        Ok(vec!["g1".to_string()])
    }

    async fn get_group_array(&self, refresh: bool) -> Result<Vec<GroupInfo>> {
        assert!(refresh);
        Ok(vec![GroupInfo {
            id: "g1".to_string(),
            name: "GroupA".to_string(),
            ..Default::default()
        }])
    }

    async fn get_group_member_list(&self, gid: &str, refresh: bool) -> Result<Vec<String>> {
        assert_eq!(gid, "g1");
        assert!(refresh);
        Ok(vec!["u1".to_string()])
    }

    async fn get_group_member_array(
        &self,
        gid: &str,
        refresh: bool,
    ) -> Result<Vec<GroupMemberInfo>> {
        assert_eq!(gid, "g1");
        assert!(refresh);
        Ok(vec![GroupMemberInfo {
            id: "u1".to_string(),
            name: "Alice".to_string(),
            card: "A".to_string(),
            ..Default::default()
        }])
    }

    async fn get_request_array(
        &self,
        scene: Option<&str>,
        count: Option<usize>,
    ) -> Result<Vec<PhiliaEvent>> {
        assert_eq!(scene, Some("user_add"));
        assert_eq!(count, Some(2));
        Ok(vec![make_request_event("req_1", "user_add", "pending")])
    }

    async fn set_request(
        &self,
        id: &str,
        result: bool,
        reason: Option<&str>,
        block: bool,
    ) -> Result<()> {
        assert_eq!(id, "req_1");
        assert!(result);
        assert_eq!(reason, Some("welcome"));
        assert!(!block);
        Ok(())
    }

    async fn upload_cache_file(&self, file: &str) -> Result<String> {
        assert_eq!(file, "base64://aGVsbG8=");
        Ok("cache_1".to_string())
    }

    async fn clear_cache(&self) -> Result<()> {
        Ok(())
    }

    async fn call_raw(&self, method: &str, params: Value) -> Result<Value> {
        Ok(json!({ "custom_method": method, "params": params }))
    }
}

fn make_message_event(
    id: &str,
    scene: &str,
    uid: &str,
    gid: Option<&str>,
    text: &str,
) -> PhiliaEvent {
    PhiliaEvent {
        id: id.to_string(),
        event_type: "message".to_string(),
        scene: scene.to_string(),
        time: 1_755_404_533,
        user: UserInfo {
            id: uid.to_string(),
            name: "Alice".to_string(),
            ..Default::default()
        },
        member: None,
        group: gid.map(|g| GroupInfo {
            id: g.to_string(),
            name: "TestGroup".to_string(),
            ..Default::default()
        }),
        message: Some(vec![MessageSegment::text(text)]),
        summary: Some(text.to_string()),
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
    }
}

fn make_request_event(id: &str, scene: &str, state: &str) -> PhiliaEvent {
    PhiliaEvent {
        id: id.to_string(),
        event_type: "request".to_string(),
        scene: scene.to_string(),
        time: 1_755_404_533,
        user: UserInfo {
            id: "u_req".to_string(),
            name: "Requester".to_string(),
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
        state: Some(state.to_string()),
        target: None,
        operator: None,
        invitor: None,
        file: None,
        reaction: None,
        change: None,
        raw: None,
    }
}

#[test]
fn version_info_serde_uses_impl_key_and_alias() {
    let v = VersionInfo {
        impl_info: VersionDetail {
            id: "TTY".to_string(),
            name: "终端".to_string(),
            version: "1".to_string(),
        },
        proto: VersionDetail {
            id: "TTY".to_string(),
            name: "linux x86_64".to_string(),
            version: "philia-rs".to_string(),
        },
    };
    let val = serde_json::to_value(&v).unwrap();
    assert!(val.get("impl").is_some());
    assert!(val.get("impl_info").is_none());

    let from_impl: VersionInfo = serde_json::from_value(val).unwrap();
    assert_eq!(from_impl, v);

    let from_alias: VersionInfo = serde_json::from_value(json!({
        "impl_info": { "id": "TTY", "name": "终端", "version": "1" },
        "proto": { "id": "TTY", "name": "linux x86_64", "version": "philia-rs" }
    }))
    .unwrap();
    assert_eq!(from_alias, v);
}

#[tokio::test]
async fn rpc_client_dispatch_roundtrip_all_system_and_contact_methods() {
    let ep = Arc::new(DispatchEndpoint::new("ep1", Arc::new(FullMockApi)));
    let client = RpcApiClient::new(Arc::clone(&ep));

    let ver = client.get_version().await.unwrap();
    assert_eq!(ver.impl_info.id, "MOCK");
    assert_eq!(ver.proto.id, "MOCK");

    let s = client.get_self_info(true).await.unwrap();
    assert_eq!(s.id, "self_1");
    assert_eq!(s.extra["refreshed"], true);

    client
        .set_self_info(json!({ "name": "NewBot" }))
        .await
        .unwrap();

    let u = client.get_user_info("u1", true).await.unwrap();
    assert_eq!(u.id, "u1");
    assert_eq!(u.extra["refreshed"], true);

    let g = client.get_group_info("g1", false).await.unwrap();
    assert_eq!(g.id, "g1");
    assert_eq!(g.extra["refreshed"], false);

    let gm = client
        .get_group_member_info("g1", "u1", true)
        .await
        .unwrap();
    assert_eq!(gm.id, "u1");
    assert_eq!(gm.role, Some(MemberRole::Admin));

    client
        .set_info("user", "u1", json!({ "remark": "r1" }))
        .await
        .unwrap();
    client
        .set_group_member_info("g1", "u1", json!({ "card": "NewCard" }))
        .await
        .unwrap();

    client.del_user("u1", true).await.unwrap();
    client.del_group("g1", true, true).await.unwrap();
    client.del_group_member("g1", "u1", true).await.unwrap();

    assert_eq!(client.get_user_list(true).await.unwrap(), vec!["u1", "u2"]);
    assert_eq!(client.get_user_array(true).await.unwrap().len(), 1);
    assert_eq!(client.get_group_list(true).await.unwrap(), vec!["g1"]);
    assert_eq!(client.get_group_array(true).await.unwrap().len(), 1);
    assert_eq!(
        client.get_group_member_list("g1", true).await.unwrap(),
        vec!["u1"]
    );
    assert_eq!(
        client
            .get_group_member_array("g1", true)
            .await
            .unwrap()
            .len(),
        1
    );

    let methods: Vec<String> = ep.take_calls().into_iter().map(|(m, _)| m).collect();
    assert_eq!(
        methods,
        vec![
            "getVersion",
            "getSelfInfo",
            "setSelfInfo",
            "getUserInfo",
            "getGroupInfo",
            "getGroupMemberInfo",
            "setInfo",
            "setGroupMemberInfo",
            "delUser",
            "delGroup",
            "delGroupMember",
            "getUserList",
            "getUserArray",
            "getGroupList",
            "getGroupArray",
            "getGroupMemberList",
            "getGroupMemberArray",
        ]
    );
}

#[tokio::test]
async fn rpc_client_dispatch_roundtrip_all_message_cache_request_and_raw_methods() {
    let ep = Arc::new(DispatchEndpoint::new("ep2", Arc::new(FullMockApi)));
    let client = RpcApiClient::new(Arc::clone(&ep));

    let send_res = client
        .send_msg("group", "g1", vec![MessageSegment::text("hi")])
        .await
        .unwrap();
    assert_eq!(send_res.id, "m100");

    let multi = client
        .send_multi_msg(
            "user",
            "u1",
            vec![
                ForwardNode {
                    message: vec![MessageSegment::text("a")],
                    summary: None,
                    time: None,
                    user: None,
                    group: None,
                },
                ForwardNode {
                    message: vec![MessageSegment::text("b")],
                    summary: None,
                    time: None,
                    user: None,
                    group: None,
                },
            ],
        )
        .await
        .unwrap();
    assert_eq!(multi.len(), 2);

    let msg = client.get_msg("m100").await.unwrap();
    assert_eq!(msg.id, "m100");

    client.del_msg("m100").await.unwrap();

    let fwd = client
        .send_msg_forward("group", "g1", "m100")
        .await
        .unwrap();
    assert_eq!(fwd.id, "fwd_1");

    let file = client.get_file("fid_1").await.unwrap();
    assert_eq!(file.name, "fid_1");
    assert_eq!(file.data, FileDataKind::Binary);

    let history = client
        .get_chat_history("message", "m100", Some(5), true)
        .await
        .unwrap();
    assert_eq!(history.len(), 1);
    assert_eq!(history[0].id, "m101");

    let reqs = client
        .get_request_array(Some("user_add"), Some(2))
        .await
        .unwrap();
    assert_eq!(reqs.len(), 1);

    client
        .set_request("req_1", true, Some("welcome"), false)
        .await
        .unwrap();

    let cid = client.upload_cache_file("base64://aGVsbG8=").await.unwrap();
    assert_eq!(cid, "cache_1");

    client.clear_cache().await.unwrap();

    let raw = client
        .call_raw("customVendorApi", json!({ "k": 123 }))
        .await
        .unwrap();
    assert_eq!(raw["custom_method"], "customVendorApi");
    assert_eq!(raw["params"]["k"], 123);

    let methods: Vec<String> = ep.take_calls().into_iter().map(|(m, _)| m).collect();
    assert_eq!(
        methods,
        vec![
            "sendMsg",
            "sendMultiMsg",
            "getMsg",
            "delMsg",
            "sendMsgForward",
            "getFile",
            "getChatHistory",
            "getRequestArray",
            "setRequest",
            "uploadCacheFile",
            "clearCache",
            "customVendorApi",
        ]
    );
}

#[tokio::test]
async fn rpc_client_receive_and_unreceive_event_payloads() {
    let router = Arc::new(EventRouter::new());
    let router_cb = Arc::clone(&router);
    let ep_target = RecordingEndpoint::new("ep_target");
    let ep = Arc::new(RecordingEndpoint {
        id: "ep_sub".to_string(),
        open: AtomicBool::new(true),
        fail: false,
        calls: Mutex::new(Vec::new()),
        on_request: Some(Arc::new(move |method, params| {
            let subs: Vec<EventSubscription> =
                serde_json::from_value(params.get("event").cloned().unwrap_or(Value::Null))
                    .unwrap();
            let list = match method.as_str() {
                "receiveEvent" => {
                    router_cb.receive(subs, Arc::clone(&ep_target) as Arc<dyn RpcEndpoint>)
                }
                "unreceiveEvent" => router_cb.unreceive(subs, ep_target.id()),
                _ => unreachable!(),
            };
            Ok(serde_json::to_value(list).unwrap())
        })),
    });
    let client = RpcApiClient::new(Arc::clone(&ep));
    let sub = EventSubscription {
        event_type: "message".to_string(),
        handle: "onMsg".to_string(),
        scene: Some("group".to_string()),
        uid: None,
        gid: None,
    };

    assert_eq!(
        client.receive_event(vec![]).await.unwrap(),
        Vec::<EventSubscription>::new()
    );
    assert_eq!(
        client.receive_event(vec![sub.clone()]).await.unwrap(),
        vec![sub.clone()]
    );
    assert_eq!(
        client.receive_event(vec![]).await.unwrap(),
        vec![sub.clone()]
    );
    assert_eq!(
        client.unreceive_event(vec![]).await.unwrap(),
        vec![sub.clone()]
    );
    assert_eq!(
        client.unreceive_event(vec![sub]).await.unwrap(),
        Vec::<EventSubscription>::new()
    );

    let calls = ep.calls();
    assert_eq!(calls.len(), 5);
    assert_eq!(calls[0].0, "receiveEvent");
    assert_eq!(calls[0].1["event"], json!([]));
    assert_eq!(calls[1].0, "receiveEvent");
    assert_eq!(calls[1].1["event"][0]["handle"], "onMsg");
    assert_eq!(calls[3].0, "unreceiveEvent");
    assert_eq!(calls[3].1["event"], json!([]));
    assert_eq!(calls[4].0, "unreceiveEvent");
    assert_eq!(calls[4].1["event"][0]["scene"], "group");
}

#[tokio::test]
async fn dispatch_api_call_rejects_missing_required_fields() {
    let api = FullMockApi;
    let err = dispatch_api_call(&api, "getUserInfo", json!({}))
        .await
        .unwrap_err();
    assert!(err.message.contains("missing string field 'id'"));

    let err = dispatch_api_call(&api, "setRequest", json!({ "id": "r1" }))
        .await
        .unwrap_err();
    assert!(err.message.contains("missing bool field 'result'"));

    let err = dispatch_api_call(&api, "setSelfInfo", json!({}))
        .await
        .unwrap_err();
    assert!(err.message.contains("missing field 'data'"));
}

#[tokio::test]
async fn rpc_client_propagates_remote_errors() {
    let ep = RecordingEndpoint::failing("ep_fail");
    let client = RpcApiClient::new(ep);
    let err = client.get_self_info(false).await.unwrap_err();
    assert!(err.message.contains("handler failure"));
}

#[tokio::test]
async fn event_router_deduplicates_and_unreceives_without_mutating_subs() {
    let router = EventRouter::new();
    let ep = RecordingEndpoint::new("c1");
    let sub = EventSubscription {
        event_type: "message".to_string(),
        handle: "onUserMsg".to_string(),
        scene: Some("user".to_string()),
        uid: None,
        gid: None,
    };

    assert!(
        router
            .receive(vec![], Arc::clone(&ep) as Arc<dyn RpcEndpoint>)
            .is_empty()
    );
    assert_eq!(
        router.receive(vec![sub.clone()], Arc::clone(&ep) as Arc<dyn RpcEndpoint>),
        vec![sub.clone()]
    );
    assert_eq!(
        router.receive(vec![sub.clone()], Arc::clone(&ep) as Arc<dyn RpcEndpoint>),
        vec![sub.clone()]
    );
    assert_eq!(
        router.receive(vec![], Arc::clone(&ep) as Arc<dyn RpcEndpoint>),
        vec![sub.clone()]
    );
    assert_eq!(router.unreceive(vec![], "c1"), vec![sub.clone()]);

    let ep2 = RecordingEndpoint::new("c2");
    let sub2 = EventSubscription {
        event_type: "notice".to_string(),
        handle: "onNotice".to_string(),
        scene: None,
        uid: None,
        gid: None,
    };
    assert_eq!(
        router.receive(vec![sub2.clone()], Arc::clone(&ep2) as Arc<dyn RpcEndpoint>),
        vec![sub2.clone()]
    );
    assert_eq!(router.list("c1"), vec![sub.clone()]);
    assert_eq!(router.list("c2"), vec![sub2.clone()]);

    assert_eq!(sub.event_type, "message");
    assert_eq!(sub.scene.as_deref(), Some("user"));
    assert_eq!(router.subscriber_count("message.user"), 1);

    router
        .publish(&make_message_event("e1", "user", "u1", None, "hi"))
        .await;
    assert_eq!(ep.calls().len(), 1);
    assert_eq!(ep.calls()[0].0, "onUserMsg");

    assert!(router.unreceive(vec![sub.clone()], "c1").is_empty());
    assert!(!router.has_bucket("message.user"));
    assert!(router.unreceive(vec![sub], "c1").is_empty());
    assert_eq!(router.unreceive(vec![], "c2"), vec![sub2.clone()]);
    assert!(router.unreceive(vec![sub2], "c2").is_empty());
    assert_eq!(router.bucket_count(), 0);
}

#[tokio::test]
async fn event_router_wildcard_specific_and_mode_match_filters() {
    let router = EventRouter::new();
    let ep = RecordingEndpoint::new("c1");

    router.receive(
        vec![
            EventSubscription {
                event_type: "message".to_string(),
                handle: "onAnyMessage".to_string(),
                scene: None,
                uid: None,
                gid: None,
            },
            EventSubscription {
                event_type: "message".to_string(),
                handle: "onGroupMessage".to_string(),
                scene: Some("group".to_string()),
                uid: None,
                gid: None,
            },
            EventSubscription {
                event_type: "message".to_string(),
                handle: "onFilteredUser".to_string(),
                scene: Some("group".to_string()),
                uid: Some(ModeMatch {
                    mode: MatchMode::Include,
                    list: StringOrList::Many(vec!["u2".to_string()]),
                }),
                gid: None,
            },
            EventSubscription {
                event_type: "message".to_string(),
                handle: "onFilteredGroup".to_string(),
                scene: Some("group".to_string()),
                uid: None,
                gid: Some(ModeMatch {
                    mode: MatchMode::Regexp,
                    list: StringOrList::One("^g-9".to_string()),
                }),
            },
            EventSubscription {
                event_type: "message".to_string(),
                handle: "onExcludedUser".to_string(),
                scene: Some("group".to_string()),
                uid: Some(ModeMatch {
                    mode: MatchMode::Exclude,
                    list: StringOrList::Many(vec!["u1".to_string()]),
                }),
                gid: None,
            },
        ],
        Arc::clone(&ep) as Arc<dyn RpcEndpoint>,
    );

    router
        .publish(&make_message_event(
            "e2",
            "group",
            "u1",
            Some("g-99"),
            "hello",
        ))
        .await;

    let invoked: Vec<String> = ep.calls().into_iter().map(|(h, _)| h).collect();
    assert_eq!(
        invoked,
        vec!["onAnyMessage", "onGroupMessage", "onFilteredGroup"]
    );
}

#[tokio::test]
async fn event_router_gid_filter_skips_events_without_group() {
    let router = EventRouter::new();
    let ep = RecordingEndpoint::new("c1");
    router.receive(
        vec![EventSubscription {
            event_type: "message".to_string(),
            handle: "onlyGroupG1".to_string(),
            scene: None,
            uid: None,
            gid: Some(ModeMatch {
                mode: MatchMode::Include,
                list: StringOrList::One("g1".to_string()),
            }),
        }],
        Arc::clone(&ep) as Arc<dyn RpcEndpoint>,
    );

    router
        .publish(&make_message_event("e3", "user", "u1", None, "dm"))
        .await;
    assert!(ep.calls().is_empty());

    router
        .publish(&make_message_event("e4", "group", "u1", Some("g1"), "grp"))
        .await;
    assert_eq!(ep.calls().len(), 1);
}

#[tokio::test]
async fn event_router_prunes_disconnected_endpoints_without_skipping_live() {
    let router = EventRouter::new();
    let dead = RecordingEndpoint::new("dead");
    dead.open.store(false, Ordering::SeqCst);
    let live = RecordingEndpoint::new("live");

    let sub_dead = EventSubscription {
        event_type: "message".to_string(),
        handle: "deadHandler".to_string(),
        scene: Some("user".to_string()),
        uid: None,
        gid: None,
    };
    let sub_live = EventSubscription {
        event_type: "message".to_string(),
        handle: "liveHandler".to_string(),
        scene: Some("user".to_string()),
        uid: None,
        gid: None,
    };

    router.receive(vec![sub_dead], Arc::clone(&dead) as Arc<dyn RpcEndpoint>);
    router.receive(vec![sub_live], Arc::clone(&live) as Arc<dyn RpcEndpoint>);

    router
        .publish(&make_message_event("e5", "user", "u1", None, "ping"))
        .await;
    assert!(dead.calls().is_empty());
    assert_eq!(live.calls().len(), 1);
    assert_eq!(live.calls()[0].0, "liveHandler");
    assert_eq!(router.subscriber_count("message.user"), 1);

    live.open.store(false, Ordering::SeqCst);
    router
        .publish(&make_message_event("e6", "user", "u1", None, "ping2"))
        .await;
    assert!(!router.has_bucket("message.user"));
}

#[tokio::test]
async fn event_router_isolates_handler_errors() {
    let router = EventRouter::new();
    let fail1 = RecordingEndpoint::failing("fail1");
    let fail2 = RecordingEndpoint::failing("fail2");
    let ok = RecordingEndpoint::new("ok");

    for (ep, handle) in [
        (Arc::clone(&fail1), "h1"),
        (Arc::clone(&fail2), "h2"),
        (Arc::clone(&ok), "h3"),
    ] {
        router.receive(
            vec![EventSubscription {
                event_type: "message".to_string(),
                handle: handle.to_string(),
                scene: Some("user".to_string()),
                uid: None,
                gid: None,
            }],
            ep as Arc<dyn RpcEndpoint>,
        );
    }

    router
        .publish(&make_message_event("e7", "user", "u1", None, "test"))
        .await;
    assert_eq!(fail1.calls().len(), 1);
    assert_eq!(fail2.calls().len(), 1);
    assert_eq!(ok.calls().len(), 1);
    assert_eq!(ok.calls()[0].0, "h3");
}

#[tokio::test]
async fn tty_converter_formats_all_segment_types_and_platform_filters() {
    let converter = TtyMessageConverter::new(None);
    let segments = vec![
        MessageSegment::text("Hi "),
        MessageSegment::mention_user("u1", Some("Alice".to_string())),
        MessageSegment::text(" "),
        MessageSegment::mention_user("u2", None),
        MessageSegment::text(" "),
        MessageSegment::mention_all(),
        MessageSegment::text(" "),
        MessageSegment::reply("m1", Some("orig".to_string())),
        MessageSegment::text(" "),
        MessageSegment::reply("m2", None),
        MessageSegment::text(" "),
        MessageSegment::Button {
            data: vec![vec![philia_protocol::ButtonItem {
                text: "OK".to_string(),
                clicked_text: None,
                permission: None,
                link: None,
                input: None,
                send: None,
                callback: Some("ok".to_string()),
                extra: Map::new(),
            }]],
        },
        MessageSegment::text(" "),
        MessageSegment::Extend {
            extend: "custom".to_string(),
            data: json!({ "k": 1 }),
        },
        MessageSegment::text(" "),
        MessageSegment::Platform {
            matcher: ModeMatch {
                mode: MatchMode::Include,
                list: StringOrList::Many(vec!["tty".to_string()]),
            },
            data: json!("TTY_ONLY"),
        },
        MessageSegment::Platform {
            matcher: ModeMatch {
                mode: MatchMode::Include,
                list: StringOrList::Many(vec!["onebot".to_string()]),
            },
            data: json!("SKIP_ME"),
        },
        MessageSegment::Platform {
            matcher: ModeMatch {
                mode: MatchMode::Include,
                list: StringOrList::Many(vec!["TTY".to_string()]),
            },
            data: json!("_UPPER"),
        },
    ];

    let summary = converter.convert(&segments, None).await;
    assert_eq!(
        summary,
        "Hi [提及: Alice(u1)] [提及: u2] [提及全体成员] [回复: orig(m1)] [回复: m2] [按钮: [[{\"text\":\"OK\",\"callback\":\"ok\"}]]] [扩展消息 custom: {\"k\":1}] TTY_ONLY_UPPER"
    );
}

#[tokio::test]
async fn tty_converter_handles_null_and_unknown_json_segments() {
    let converter = TtyMessageConverter::new(None);
    assert_eq!(converter.convert_value(&Value::Null, None).await, "null");
    assert_eq!(
        converter
            .convert_value(&json!({ "type": "unknown_seg", "data": 42 }), None)
            .await,
        "{\"data\":42,\"type\":\"unknown_seg\"}"
    );
}

#[tokio::test]
async fn tty_converter_media_fallback_without_work_dir() {
    let converter = TtyMessageConverter::new(None);
    let mut voice = FileSegment::from_id("v.amr", "2");
    voice.summary = Some("[语音摘要]".to_string());
    let summary = converter
        .convert(
            &[
                MessageSegment::Image(FileSegment::from_id("a.png", "1")),
                MessageSegment::Voice(voice),
                MessageSegment::Video(FileSegment::from_id("m.mp4", "3")),
                MessageSegment::Audio(FileSegment::from_id("s.mp3", "4")),
                MessageSegment::File(FileSegment::from_id("doc.txt", "5")),
            ],
            None,
        )
        .await;
    assert_eq!(
        summary,
        "[图片: a.png][语音摘要][视频: m.mp4][音频: s.mp3][文件: doc.txt]"
    );
}

#[tokio::test]
async fn tty_converter_saves_binary_base64_path_file_uri_id_and_url() {
    let tmp = TempDirGuard::new("philia-tty-media");
    let src_file = tmp.path.join("source.txt");
    tokio::fs::write(&src_file, b"from-path").await.unwrap();

    let api = TtyApi::new(Some(tmp.path.clone()));
    api.start().await.unwrap();
    let cache_id = api
        .upload_cache_file(&format!(
            "base64://{}",
            BASE64_STANDARD.encode(b"cached-bytes")
        ))
        .await
        .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        if let Ok((mut stream, _)) = listener.accept().await {
            let mut buf = [0u8; 1024];
            let _ = stream.read(&mut buf).await;
            let body = b"remote-bytes";
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            let _ = stream.write_all(resp.as_bytes()).await;
            let _ = stream.write_all(body).await;
        }
    });

    let converter = TtyMessageConverter::new(Some(tmp.path.clone()));
    let segments = vec![
        MessageSegment::File(FileSegment::from_binary(
            "raw.bin",
            BASE64_STANDARD.encode(b"raw-bytes"),
        )),
        MessageSegment::Image(FileSegment::from_binary(
            "b64.bin",
            format!("base64://{}", BASE64_STANDARD.encode(b"b64-bytes")),
        )),
        MessageSegment::File(FileSegment::from_path(
            "copied.txt",
            src_file.to_string_lossy().to_string(),
        )),
        MessageSegment::File(FileSegment::from_path(
            "uri.txt",
            philia_util::path_to_file_uri(&src_file).unwrap(),
        )),
        MessageSegment::Image(FileSegment::from_id("from-id.png", cache_id)),
        MessageSegment::Video(FileSegment::from_url(
            "remote.bin",
            format!("http://{addr}/remote.bin"),
        )),
    ];

    let summary = converter.convert(&segments, Some(&api)).await;
    server.await.unwrap();

    assert!(summary.contains("[文件: "));
    assert!(summary.contains("raw.bin]"));
    assert!(summary.contains("b64.bin]"));
    assert!(summary.contains("copied.txt]"));
    assert!(summary.contains("uri.txt]"));
    assert!(summary.contains("remote.bin]"));

    let mut entries = tokio::fs::read_dir(tmp.path.join("data")).await.unwrap();
    let mut count = 0usize;
    while entries.next_entry().await.unwrap().is_some() {
        count += 1;
    }
    assert_eq!(count, 6);
}

#[tokio::test]
async fn tty_api_version_and_contacts_lifecycle() {
    let api = TtyApi::new(None);
    let version = api.get_version().await.unwrap();
    assert_eq!(version.impl_info.id, "TTY");
    assert_eq!(version.impl_info.name, "终端");
    assert_eq!(version.impl_info.version, "1");
    assert_eq!(version.proto.id, "TTY");

    assert_eq!(api.get_self_info(false).await.unwrap().id, "tty");
    api.set_self_info(json!({ "name": "新终端" }))
        .await
        .unwrap();
    assert_eq!(api.get_self_info(false).await.unwrap().name, "新终端");

    assert_eq!(
        api.get_user_list(false).await.unwrap(),
        vec!["tty_user", "tty"]
    );
    assert_eq!(api.get_group_list(false).await.unwrap(), vec!["tty_group"]);
    assert_eq!(
        api.get_group_member_list("tty_group", false).await.unwrap(),
        vec!["tty_user", "tty"]
    );

    assert!(api.get_user_info("missing", false).await.is_err());
    assert!(api.get_group_info("missing", false).await.is_err());
    assert!(
        api.get_group_member_info("tty_group", "missing", false)
            .await
            .is_err()
    );

    api.set_info("user", "tty_user", json!({ "remark": "备注" }))
        .await
        .unwrap();
    assert_eq!(
        api.get_user_info("tty_user", false)
            .await
            .unwrap()
            .remark
            .as_deref(),
        Some("备注")
    );

    api.set_info("group", "tty_group", json!({ "remark": "群备注" }))
        .await
        .unwrap();
    assert_eq!(
        api.get_group_info("tty_group", false)
            .await
            .unwrap()
            .remark
            .as_deref(),
        Some("群备注")
    );

    api.set_group_member_info("tty_group", "tty_user", json!({ "card": "名片" }))
        .await
        .unwrap();
    assert_eq!(
        api.get_group_member_info("tty_group", "tty_user", false)
            .await
            .unwrap()
            .card,
        "名片"
    );

    assert!(api.del_user("tty_user", false).await.is_err());
    assert!(api.del_group("tty_group", false, false).await.is_err());
    assert!(
        api.del_group_member("tty_group", "tty_user", false)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn tty_api_messages_history_and_forward_lifecycle() {
    let api = TtyApi::new(None);
    let m1 = api
        .send_msg("user", "tty_user", vec![MessageSegment::text("first")])
        .await
        .unwrap();
    let m2 = api
        .send_msg(
            "group",
            "tty_group",
            vec![MessageSegment::text("group-first")],
        )
        .await
        .unwrap();
    let multi = api
        .send_multi_msg(
            "user",
            "tty_user",
            vec![
                ForwardNode {
                    message: vec![MessageSegment::text("multi-1")],
                    summary: None,
                    time: None,
                    user: None,
                    group: None,
                },
                ForwardNode {
                    message: vec![MessageSegment::text("multi-2")],
                    summary: None,
                    time: None,
                    user: Some(UserInfo {
                        id: "tty".to_string(),
                        name: "终端".to_string(),
                        ..Default::default()
                    }),
                    group: None,
                },
            ],
        )
        .await
        .unwrap();
    assert_eq!(multi.len(), 2);
    assert_eq!(
        api.get_msg(&m1.id).await.unwrap().summary.as_deref(),
        Some("first")
    );
    assert_eq!(api.get_msg(&m2.id).await.unwrap().scene, "group");

    let fwd = api
        .send_msg_forward("group", "tty_group", &m1.id)
        .await
        .unwrap();
    assert_eq!(
        api.get_msg(&fwd.id).await.unwrap().summary.as_deref(),
        Some("first")
    );

    let user_hist = api
        .get_chat_history("user", "tty_user", Some(10), false)
        .await
        .unwrap();
    assert_eq!(user_hist.len(), 2);

    let group_hist = api
        .get_chat_history("group", "tty_group", Some(1), false)
        .await
        .unwrap();
    assert_eq!(group_hist.len(), 1);

    let msg_hist = api
        .get_chat_history("message", &m1.id, Some(5), true)
        .await
        .unwrap();
    assert!(!msg_hist.is_empty());

    api.del_msg(&m1.id).await.unwrap();
    assert!(api.get_msg(&m1.id).await.is_err());
    assert!(api.del_msg(&m1.id).await.is_err());
}

#[tokio::test]
async fn tty_api_cache_and_requests_lifecycle() {
    let tmp = TempDirGuard::new("philia-tty-cache");
    let api = TtyApi::new(Some(tmp.path.clone()));
    api.start().await.unwrap();

    assert!(tmp.path.join("data").is_dir());
    assert!(tmp.path.join("temp").is_dir());

    let b64_input = format!("base64://{}", BASE64_STANDARD.encode(b"cache-payload"));
    let fid = api.upload_cache_file(&b64_input).await.unwrap();
    let file_seg = api.get_file(&fid).await.unwrap();
    assert_eq!(file_seg.data, FileDataKind::Binary);
    let decoded = BASE64_STANDARD.decode(file_seg.binary.unwrap()).unwrap();
    assert_eq!(decoded, b"cache-payload");

    api.clear_cache().await.unwrap();
    assert!(api.get_file(&fid).await.is_err());

    api.push_request(make_request_event("r1", "user_add", "pending"))
        .await;
    api.push_request(make_request_event("r2", "group_add", "pending"))
        .await;

    assert_eq!(
        api.get_request_array(Some("user_add"), None)
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(api.get_request_array(None, Some(1)).await.unwrap().len(), 1);

    api.set_request("r1", true, Some("ok"), false)
        .await
        .unwrap();
    api.set_request("r2", false, None, false).await.unwrap();

    let all_reqs = api.get_request_array(None, None).await.unwrap();
    assert_eq!(all_reqs[0].state.as_deref(), Some("accepted"));
    assert_eq!(all_reqs[0].reason.as_deref(), Some("ok"));
    assert_eq!(all_reqs[1].state.as_deref(), Some("rejected"));

    assert!(api.set_request("missing", true, None, false).await.is_err());
}

#[tokio::test]
async fn tty_impl_dispatches_input_and_captures_reply() {
    let tmp = TempDirGuard::new("philia-tty-impl");
    let tty = TtyImpl::new(Some(tmp.path.clone()));
    tty.start().await.unwrap();

    let api_for_cb = Arc::clone(&tty.api);
    let received: Arc<Mutex<Vec<(String, String)>>> = Arc::new(Mutex::new(Vec::new()));
    let received_cb = Arc::clone(&received);
    let reply_done = Arc::new(tokio::sync::Notify::new());
    let reply_done_cb = Arc::clone(&reply_done);

    let endpoint = Arc::new(RecordingEndpoint {
        id: "client_1".to_string(),
        open: AtomicBool::new(true),
        fail: false,
        calls: Mutex::new(Vec::new()),
        on_request: Some(Arc::new(move |handle, event_val| {
            let summary = event_val["summary"].as_str().unwrap_or("").to_string();
            received_cb.lock().unwrap().push((handle, summary.clone()));
            let api = Arc::clone(&api_for_cb);
            let done = Arc::clone(&reply_done_cb);
            tokio::spawn(async move {
                let _ = api
                    .send_msg(
                        "user",
                        "tty_user",
                        vec![MessageSegment::text(format!("reply:{summary}"))],
                    )
                    .await;
                done.notify_one();
            });
            Ok(json!({ "ok": true }))
        })),
    });

    tty.event_router.receive(
        vec![EventSubscription {
            event_type: "message".to_string(),
            handle: "onMsg".to_string(),
            scene: Some("user".to_string()),
            uid: None,
            gid: None,
        }],
        endpoint,
    );

    let incoming = tty.dispatch_input("user", "ping").await.unwrap();
    assert_eq!(incoming.summary.as_deref(), Some("ping"));

    tokio::time::timeout(std::time::Duration::from_secs(2), reply_done.notified())
        .await
        .expect("reply task completed");

    let got = received.lock().unwrap().clone();
    assert_eq!(got, vec![("onMsg".to_string(), "ping".to_string())]);

    let history = tty
        .api
        .get_chat_history("user", "tty_user", Some(10), false)
        .await
        .unwrap();
    assert!(
        history
            .iter()
            .any(|m| m.summary.as_deref() == Some("reply:ping"))
    );
}

#[tokio::test]
async fn dispatch_api_call_unknown_method_falls_back_to_call_raw() {
    let api = FullMockApi;
    let res = dispatch_api_call(&api, "vendorCustomOp", json!({ "flag": true }))
        .await
        .unwrap();
    assert_eq!(res["custom_method"], "vendorCustomOp");
    assert_eq!(res["params"]["flag"], true);
}

#[tokio::test]
async fn tty_api_upload_cache_file_supports_path_file_uri_and_raw_text() {
    let tmp = TempDirGuard::new("philia-tty-cache-variants");
    let src = tmp.path.join("sample.txt");
    tokio::fs::write(&src, b"disk-content").await.unwrap();

    let api = TtyApi::new(Some(tmp.path.clone()));
    api.start().await.unwrap();

    let id_path = api.upload_cache_file(&src.to_string_lossy()).await.unwrap();
    let seg_path = api.get_file(&id_path).await.unwrap();
    assert_eq!(
        BASE64_STANDARD.decode(seg_path.binary.unwrap()).unwrap(),
        b"disk-content"
    );

    let id_uri = api
        .upload_cache_file(&philia_util::path_to_file_uri(&src).unwrap())
        .await
        .unwrap();
    let seg_uri = api.get_file(&id_uri).await.unwrap();
    assert_eq!(
        BASE64_STANDARD.decode(seg_uri.binary.unwrap()).unwrap(),
        b"disk-content"
    );

    let id_raw = api.upload_cache_file("inline-bytes").await.unwrap();
    let seg_raw = api.get_file(&id_raw).await.unwrap();
    assert_eq!(
        BASE64_STANDARD.decode(seg_raw.binary.unwrap()).unwrap(),
        b"inline-bytes"
    );
}
