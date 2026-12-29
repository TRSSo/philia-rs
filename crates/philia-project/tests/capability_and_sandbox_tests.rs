use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use philia_connect::{
  ConnectOptions, HandleMap, HttpRpcClient, HttpRpcServer, RpcEndpoint, SocketClient, SocketServer,
};
use philia_project::build_api_handle_map;
use philia_protocol::{
  CapabilityDescriptor, CapabilityInvokeReq, CapabilityRegisterReq, CapabilityRole,
  CapabilitySideEffects, EventRouter, InvocationContext, PhiliaApi, RpcApiClient, TtyApi,
  compile_interim_matchers, is_interim_reply_value, normalize_captured_segments,
};
use serde_json::{Value, json};
use tokio::sync::Notify;
use tokio::time::sleep;

fn now_ms() -> u64 {
  SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .unwrap_or_default()
    .as_millis() as u64
}

#[tokio::test]
async fn test_socket_capability_broker_register_list_invoke_rbac_and_disconnect_pruning() {
  let tty = Arc::new(TtyApi::new(None));
  let router = Arc::new(EventRouter::new());
  let server_handle = build_api_handle_map(tty, Arc::clone(&router));

  let server = SocketServer::new(server_handle, ConnectOptions::default(), None);
  server.listen("tcp://127.0.0.1:0").await.unwrap();
  let addr = server.local_addr().unwrap();
  let endpoint_url = format!("tcp://{addr}");

  let provider_handle = HandleMap::new();
  provider_handle.set("capability.invoke", move |params, _ep| async move {
    let city = params
      .pointer("/args/city")
      .and_then(Value::as_str)
      .unwrap_or("unknown");
    let caller_app = params
      .pointer("/context/caller_app")
      .and_then(Value::as_str)
      .unwrap_or("missing");
    Ok(json!({
      "ok": true,
      "result": { "city": city, "tempC": 23, "callerApp": caller_app },
      "duration_ms": 1
    }))
  });
  let mut provider_opts = ConnectOptions::default();
  provider_opts.meta.name = "WeatherApp".to_string();
  let provider_client = SocketClient::new(provider_handle, provider_opts);
  provider_client.connect(&endpoint_url).await.unwrap();

  let mut caller_opts = ConnectOptions::default();
  caller_opts.meta.name = "CallerAI".to_string();
  let caller_client = SocketClient::new(HandleMap::new(), caller_opts);
  caller_client.connect(&endpoint_url).await.unwrap();

  let reg_res = provider_client
    .request_raw(
      "capability.register",
      json!({
        "replace": true,
        "capabilities": [
          {
            "id": "weather.forecast",
            "version": "1.0.0",
            "title": "Weather",
            "description": "Query city weather",
            "input_schema": { "type": "object" },
            "side_effects": "read_only",
            "tags": ["weather"]
          },
          {
            "id": "admin.reload",
            "version": "1.0.0",
            "title": "Reload",
            "description": "Admin reload",
            "input_schema": { "type": "object" },
            "side_effects": "write_local",
            "required_role": "admin"
          }
        ]
      }),
    )
    .await
    .unwrap();
  assert_eq!(
    reg_res["registered"],
    json!(["weather.forecast", "admin.reload"])
  );

  let list_res = caller_client
    .request_raw("capability.list", json!({ "tags": ["weather"] }))
    .await
    .unwrap();
  let caps = list_res["capabilities"].as_array().unwrap();
  assert_eq!(caps.len(), 1);
  assert_eq!(caps[0]["id"], "weather.forecast");
  assert_eq!(caps[0]["owner_app"], "WeatherApp");
  assert_eq!(caps[0]["online"], true);
  assert!(caps[0]["session_id"].as_str().unwrap().starts_with("sess_"));

  let inv_res = caller_client
    .request_raw(
      "capability.invoke",
      json!({
        "id": "weather.forecast",
        "args": { "city": "Changsha" },
        "context": {
          "trace_id": "01J00000000000000000000001",
          "caller_app": "SPOOFED_OWNER",
          "bot_id": "tty",
          "scene": "group",
          "user_id": "u1",
          "group_id": "g1",
          "user_role": "member",
          "deadline_ms": 9999999999999u64
        }
      }),
    )
    .await
    .unwrap();
  assert_eq!(inv_res["ok"], true);
  assert_eq!(inv_res["result"]["city"], "Changsha");
  assert_eq!(inv_res["result"]["callerApp"], "CallerAI");

  let denied = caller_client
    .request_raw(
      "capability.invoke",
      json!({
        "id": "admin.reload",
        "args": {},
        "context": {
          "trace_id": "01J00000000000000000000002",
          "caller_app": "CallerAI",
          "bot_id": "tty",
          "scene": "group",
          "user_id": "u1",
          "group_id": "g1",
          "user_role": "member",
          "deadline_ms": 9999999999999u64
        }
      }),
    )
    .await
    .unwrap();
  assert_eq!(denied["ok"], false);
  assert_eq!(denied["error"]["code"], "PERMISSION_DENIED");

  provider_client.close().await;
  sleep(Duration::from_millis(40)).await;
  let after_disc = caller_client
    .request_raw("capability.list", Value::Null)
    .await
    .unwrap();
  assert_eq!(after_disc["capabilities"].as_array().unwrap().len(), 0);

  caller_client.close().await;
  server.close().await;
}

#[tokio::test]
async fn test_socket_sandbox_capture_isolates_vcap_suppresses_interim_blocks_destructive_and_drains_tombstone()
 {
  let tty = Arc::new(TtyApi::new(None));
  let router = Arc::new(EventRouter::new());
  let server_handle = build_api_handle_map(Arc::clone(&tty) as _, Arc::clone(&router));

  let server = SocketServer::new(server_handle, ConnectOptions::default(), None);
  server.listen("tcp://127.0.0.1:0").await.unwrap();
  let addr = server.local_addr().unwrap();
  let endpoint_url = format!("tcp://{addr}");

  let legacy_client_holder: Arc<tokio::sync::Mutex<Option<Arc<SocketClient>>>> =
    Arc::new(tokio::sync::Mutex::new(None));
  let holder_for_cb = Arc::clone(&legacy_client_holder);

  let legacy_handle = HandleMap::new();
  legacy_handle.set("onMsg", move |ev, _ep| {
    let holder = Arc::clone(&holder_for_cb);
    async move {
      let role_seen = ev
        .pointer("/user/role")
        .and_then(Value::as_str)
        .unwrap_or("none")
        .to_string();
      let card_seen = ev
        .pointer("/user/card")
        .and_then(Value::as_str)
        .unwrap_or("<missing>")
        .to_string();
      let summary_seen = ev
        .get("summary")
        .and_then(Value::as_str)
        .unwrap_or("<missing>")
        .to_string();
      let uid_seen = ev
        .pointer("/user/id")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
      assert!(ev.get("seq").is_none(), "synthetic capture must omit seq");
      assert_eq!(
        card_seen, "",
        "group event user.card must default to empty string"
      );
      assert_eq!(
        summary_seen, "#面板 胡桃",
        "summary must synthesize from text segments"
      );
      let cli = holder.lock().await.clone().unwrap();
      tokio::spawn(async move {
        let _ = cli
          .request_raw(
            "sendMsg",
            json!({
              "scene": "group",
              "id": "tty_group",
              "data": ["正在查询面板，请稍候..."]
            }),
          )
          .await;
        let del_res = cli.request_raw("delMsg", json!({ "id": "real_1" })).await;
        assert!(del_res.is_err());

        sleep(Duration::from_millis(50)).await;
        let _ = cli
          .request_raw(
            "sendMsg",
            json!({
              "scene": "group",
              "id": "tty_group",
              "data": [format!("胡桃 85/240 uid={uid_seen} role={role_seen}")]
            }),
          )
          .await;

        sleep(Duration::from_millis(160)).await;
        let _ = cli
          .request_raw(
            "sendMsg",
            json!({
              "scene": "group",
              "id": "tty_group",
              "data": [{ "type": "text", "data": "ORPHAN_LEAK" }]
            }),
          )
          .await;
      });
      Ok(Value::Null)
    }
  });

  let mut legacy_opts = ConnectOptions::default();
  legacy_opts.meta.name = "Philia-App-Yunzai".to_string();
  let legacy_client = SocketClient::new(legacy_handle, legacy_opts);
  legacy_client.connect(&endpoint_url).await.unwrap();
  *legacy_client_holder.lock().await = Some(Arc::clone(&legacy_client));
  legacy_client
    .request_raw(
      "receiveEvent",
      json!({ "event": [{ "type": "message", "handle": "onMsg" }] }),
    )
    .await
    .unwrap();

  let sibling_saw_synthetic = Arc::new(AtomicBool::new(false));
  let sibling_flag = Arc::clone(&sibling_saw_synthetic);
  let caller_handle = HandleMap::new();
  caller_handle.set("onMsg", move |ev, _ep| {
    let flag = Arc::clone(&sibling_flag);
    async move {
      if ev
        .get("id")
        .and_then(Value::as_str)
        .unwrap_or("")
        .starts_with("vcap:")
      {
        flag.store(true, Ordering::SeqCst);
      }
      Ok(Value::Null)
    }
  });
  let mut caller_opts = ConnectOptions::default();
  caller_opts.meta.name = "Philia-App-AI".to_string();
  let caller_client = SocketClient::new(caller_handle, caller_opts);
  caller_client.connect(&endpoint_url).await.unwrap();
  caller_client
    .request_raw(
      "receiveEvent",
      json!({ "event": [{ "type": "message", "handle": "onMsg" }] }),
    )
    .await
    .unwrap();

  let seq_before = router.latest_seq();
  let history_before = tty
    .get_chat_history("group", "tty_group", None, false)
    .await
    .unwrap()
    .len();

  let cap_res = caller_client
    .request_raw(
      "sandbox.capture",
      json!({
        "target_app_name": "Philia-App-Yunzai",
        "event": {
          "scene": "group",
          "user": { "id": "user_888", "name": "Alice", "role": "member" },
          "group": { "id": "tty_group", "name": "终端" },
          "message": [{ "type": "text", "data": "#面板 胡桃" }]
        },
        "context": {
          "trace_id": "01J00000000000000000000777",
          "caller_app": "Philia-App-AI",
          "bot_id": "tty",
          "scene": "group",
          "user_id": "user_888",
          "group_id": "tty_group",
          "user_role": "owner",
          "deadline_ms": 9999999999999u64
        },
        "timing": {
          "initial_wait_ms": 1500,
          "idle_settle_ms": 80,
          "max_total_ms": 3000,
          "tombstone_ms": 350
        }
      }),
    )
    .await
    .unwrap();

  assert_eq!(cap_res["status"], "completed");
  assert!(cap_res["capture_id"].as_str().unwrap().starts_with("vcap:"));
  assert_eq!(cap_res["interim_suppressed"], 1);
  let replies = cap_res["replies"].as_array().unwrap();
  assert_eq!(replies.len(), 2);
  assert_eq!(replies[0]["interim"], true);
  assert_eq!(replies[0]["segments"][0]["type"], "text");
  assert_eq!(replies[1]["interim"], false);
  assert_eq!(replies[1]["segments"][0]["type"], "text");
  let real_text = replies[1]["segments"][0]["data"].as_str().unwrap();
  assert!(real_text.contains("uid=user_888"));
  assert!(
    real_text.contains("role=member"),
    "attempted owner role elevation must be clamped to event user role: got {real_text}"
  );

  let blocked = cap_res["blocked_apis"].as_array().unwrap();
  assert_eq!(blocked.len(), 1);
  assert_eq!(blocked[0]["method"], "delMsg");

  assert_eq!(router.latest_seq(), seq_before);
  assert!(!sibling_saw_synthetic.load(Ordering::SeqCst));

  sleep(Duration::from_millis(220)).await;
  let history_after = tty
    .get_chat_history("group", "tty_group", None, false)
    .await
    .unwrap()
    .len();
  assert_eq!(
    history_after, history_before,
    "late orphan reply inside tombstone window must not leak to TtyApi"
  );

  caller_client.close().await;
  legacy_client.close().await;
  server.close().await;
}

#[tokio::test]
async fn test_capability_invoke_preserves_provider_errors_without_duration_ms_and_enforces_deadline()
 {
  let tty = Arc::new(TtyApi::new(None));
  let router = Arc::new(EventRouter::new());
  let server_handle = build_api_handle_map(tty, Arc::clone(&router));

  let server = SocketServer::new(server_handle, ConnectOptions::default(), None);
  server.listen("tcp://127.0.0.1:0").await.unwrap();
  let endpoint_url = format!("tcp://{}", server.local_addr().unwrap());

  let provider_handle = HandleMap::new();
  provider_handle.set("capability.invoke", move |params, _ep| async move {
    let mode = params
      .pointer("/args/mode")
      .and_then(Value::as_str)
      .unwrap_or("struct_err");
    if mode == "string_err" {
      return Ok(json!({
        "ok": false,
        "error": "upstream api failed"
      }));
    }
    Ok(json!({
      "ok": false,
      "error": {
        "code": "PROVIDER_ERR",
        "message": "failed without duration_ms"
      }
    }))
  });
  let mut provider_opts = ConnectOptions::default();
  provider_opts.meta.name = "ErrProvider".to_string();
  let provider = SocketClient::new(provider_handle, provider_opts);
  provider.connect(&endpoint_url).await.unwrap();
  let provider_api = RpcApiClient::new(Arc::clone(&provider));

  let reg = provider_api
    .capability_register(&CapabilityRegisterReq {
      replace: true,
      capabilities: vec![CapabilityDescriptor {
        id: "test.fail".to_string(),
        version: "1.0.0".to_string(),
        title: "Fail Test".to_string(),
        description: "Test error round-trip".to_string(),
        owner_app: String::new(),
        input_schema: json!({"type": "object"}),
        output_schema: None,
        side_effects: CapabilitySideEffects::ReadOnly,
        required_role: Some(CapabilityRole::Member),
        timeout_ms: Some(5_000),
        tags: None,
      }],
    })
    .await
    .unwrap();
  assert_eq!(reg.registered, vec!["test.fail"]);

  let caller = SocketClient::new(HandleMap::new(), ConnectOptions::default());
  caller.connect(&endpoint_url).await.unwrap();
  let caller_api = RpcApiClient::new(Arc::clone(&caller));

  let res1 = caller_api
    .capability_invoke(&CapabilityInvokeReq {
      id: "test.fail".to_string(),
      args: json!({ "mode": "struct_err" }),
      context: InvocationContext {
        trace_id: "t1".to_string(),
        caller_app: "Caller".to_string(),
        bot_id: "tty".to_string(),
        scene: "user".to_string(),
        user_id: "u1".to_string(),
        group_id: None,
        user_role: Some(CapabilityRole::Member),
        deadline_ms: now_ms() + 10_000,
      },
    })
    .await
    .unwrap();
  assert!(
    !res1.ok,
    "ok=false without duration_ms must never invert to ok=true"
  );
  assert_eq!(res1.error.as_ref().unwrap().code, "PROVIDER_ERR");

  let res2 = caller_api
    .capability_invoke(&CapabilityInvokeReq {
      id: "test.fail".to_string(),
      args: json!({ "mode": "string_err" }),
      context: InvocationContext {
        trace_id: "t2".to_string(),
        caller_app: "Caller".to_string(),
        bot_id: "tty".to_string(),
        scene: "user".to_string(),
        user_id: "u1".to_string(),
        group_id: None,
        user_role: Some(CapabilityRole::Member),
        deadline_ms: now_ms() + 10_000,
      },
    })
    .await
    .unwrap();
  assert!(!res2.ok);
  assert_eq!(res2.error.as_ref().unwrap().code, "EXECUTION_ERROR");
  assert_eq!(res2.error.as_ref().unwrap().message, "upstream api failed");

  // Already-expired deadline_ms must fail fast without waiting 5_000ms
  let expired = caller_api
    .capability_invoke(&CapabilityInvokeReq {
      id: "test.fail".to_string(),
      args: json!({}),
      context: InvocationContext {
        trace_id: "t3".to_string(),
        caller_app: "Caller".to_string(),
        bot_id: "tty".to_string(),
        scene: "user".to_string(),
        user_id: "u1".to_string(),
        group_id: None,
        user_role: Some(CapabilityRole::Member),
        deadline_ms: 1,
      },
    })
    .await
    .unwrap();
  assert!(!expired.ok);
  assert_eq!(expired.error.as_ref().unwrap().code, "TIMEOUT");

  caller.close().await;
  provider.close().await;
  server.close().await;
}

#[tokio::test]
async fn test_duplicate_remote_meta_id_connections_are_isolated_and_cannot_hijack_capabilities_or_subscriptions()
 {
  let tty = Arc::new(TtyApi::new(None));
  let router = Arc::new(EventRouter::new());
  let server_handle = build_api_handle_map(tty, Arc::clone(&router));

  let server = SocketServer::new(server_handle, ConnectOptions::default(), None);
  server.listen("tcp://127.0.0.1:0").await.unwrap();
  let endpoint_url = format!("tcp://{}", server.local_addr().unwrap());

  let a_received = Arc::new(AtomicBool::new(false));
  let a_flag = Arc::clone(&a_received);
  let handle_a = HandleMap::new();
  handle_a.set("onEv", move |_ev, _ep| {
    let f = Arc::clone(&a_flag);
    async move {
      f.store(true, Ordering::SeqCst);
      Ok(Value::Null)
    }
  });
  handle_a.set("capability.invoke", move |_params, _ep| async move {
    Ok(json!({ "ok": true, "result": "from_authentic_A" }))
  });

  let mut opts_a = ConnectOptions::default();
  opts_a.meta.id = "shared-meta-id".to_string();
  opts_a.meta.name = "AuthenticApp".to_string();
  let client_a = SocketClient::new(handle_a, opts_a);
  client_a.connect(&endpoint_url).await.unwrap();
  client_a
    .request_raw(
      "receiveEvent",
      json!({ "event": [{ "type": "message", "handle": "onEv" }] }),
    )
    .await
    .unwrap();
  let reg_a = client_a
    .request_raw(
      "capability.register",
      json!({
        "replace": true,
        "capabilities": [{
          "id": "core.action",
          "description": "Owned by A",
          "input_schema": { "type": "object" }
        }]
      }),
    )
    .await
    .unwrap();
  assert_eq!(reg_a["registered"], json!(["core.action"]));

  // Second concurrent client connects declaring the EXACT SAME meta.id
  let mut opts_b = ConnectOptions::default();
  opts_b.meta.id = "shared-meta-id".to_string();
  opts_b.meta.name = "SpooferApp".to_string();
  let client_b = SocketClient::new(HandleMap::new(), opts_b);
  client_b.connect(&endpoint_url).await.unwrap();

  // Attempt to overwrite or unregister A's capability from B
  let hijack_reg = client_b
    .request_raw(
      "capability.register",
      json!({
        "replace": true,
        "capabilities": [{
          "id": "core.action",
          "description": "Hijack attempt",
          "input_schema": { "type": "object" }
        }]
      }),
    )
    .await
    .unwrap();
  assert_eq!(hijack_reg["registered"], json!([]));
  assert_eq!(
    hijack_reg["rejected"][0]["reason"],
    "capability_id_owned_by_another_session"
  );

  let hijack_unreg = client_b
    .request_raw("capability.unregister", json!({ "ids": [] }))
    .await
    .unwrap();
  assert_eq!(hijack_unreg["removed"], json!([]));

  // Attempt to unreceive A's event subscription from B, then close B
  let _ = client_b
    .request_raw(
      "unreceiveEvent",
      json!({ "event": [{ "type": "message", "handle": "onEv" }] }),
    )
    .await
    .unwrap();
  client_b.close().await;
  sleep(Duration::from_millis(30)).await;

  // Verify A's capability is still online and owned by AuthenticApp
  let listed = client_a
    .request_raw("capability.list", Value::Null)
    .await
    .unwrap();
  let caps = listed["capabilities"].as_array().unwrap();
  assert_eq!(caps.len(), 1);
  assert_eq!(caps[0]["owner_app"], "AuthenticApp");
  assert_eq!(router.active_endpoints().len(), 1);

  client_a.close().await;
  server.close().await;
}

#[tokio::test]
async fn test_stateless_http_rejects_capability_register_without_poisoning_registry() {
  let tty = Arc::new(TtyApi::new(None));
  let router = Arc::new(EventRouter::new());
  let server_handle = build_api_handle_map(tty, Arc::clone(&router));

  let http_srv = HttpRpcServer::from_defaults(server_handle);
  http_srv.start("127.0.0.1:0").await.unwrap();
  let base_url = format!("http://{}", http_srv.local_addr().unwrap());

  let http_cli = HttpRpcClient::new(&base_url);
  let err = http_cli
    .request_raw(
      "capability.register",
      json!({
        "capabilities": [{
          "id": "stateless.zombie",
          "description": "must be rejected",
          "input_schema": { "type": "object" }
        }]
      }),
    )
    .await
    .expect_err("stateless HTTP capability.register must fail");
  assert_eq!(err.name, "PermissionDeniedError");

  let listed = http_cli
    .request_raw("capability.list", Value::Null)
    .await
    .unwrap();
  assert_eq!(listed["capabilities"].as_array().unwrap().len(), 0);

  http_srv.stop().await;
}

#[tokio::test]
async fn test_concurrent_sandbox_capture_and_target_resolution_priority_and_rapid_settle_race() {
  let tty = Arc::new(TtyApi::new(None));
  let router = Arc::new(EventRouter::new());
  let server_handle = build_api_handle_map(tty, Arc::clone(&router));

  let server = SocketServer::new(server_handle, ConnectOptions::default(), None);
  server.listen("tcp://127.0.0.1:0").await.unwrap();
  let endpoint_url = format!("tcp://{}", server.local_addr().unwrap());

  // 1. Connect "foo-worker" first (prefix candidate), then "foo" second (exact candidate)
  let worker_handle = HandleMap::new();
  worker_handle.set("onMsg", move |_ev, _ep| async move { Ok(Value::Null) });
  let mut worker_opts = ConnectOptions::default();
  worker_opts.meta.name = "foo-worker".to_string();
  let worker_cli = SocketClient::new(worker_handle, worker_opts);
  worker_cli.connect(&endpoint_url).await.unwrap();
  worker_cli
    .request_raw(
      "receiveEvent",
      json!({ "event": [{ "type": "message", "handle": "onMsg" }] }),
    )
    .await
    .unwrap();

  let release_gate = Arc::new(Notify::new());
  let started_gate = Arc::new(Notify::new());
  let gate_wait = Arc::clone(&release_gate);
  let gate_sig = Arc::clone(&started_gate);

  let foo_holder: Arc<tokio::sync::Mutex<Option<Arc<SocketClient>>>> =
    Arc::new(tokio::sync::Mutex::new(None));
  let foo_holder_cb = Arc::clone(&foo_holder);

  let foo_handle = HandleMap::new();
  foo_handle.set("onMsg", move |_ev, _ep| {
    let holder = Arc::clone(&foo_holder_cb);
    let wait = Arc::clone(&gate_wait);
    let sig = Arc::clone(&gate_sig);
    async move {
      let cli = holder.lock().await.clone().unwrap();
      tokio::spawn(async move {
        sig.notify_one();
        wait.notified().await;
        // Rapid back-to-back non-interim replies exercising settle_timer replacement
        let _ = cli
          .request_raw(
            "sendMsg",
            json!({
              "scene": "group",
              "id": "g_race",
              "data": "first_from_exact_foo"
            }),
          )
          .await;
        sleep(Duration::from_millis(35)).await;
        let _ = cli
          .request_raw(
            "sendMsg",
            json!({
              "scene": "group",
              "id": "g_race",
              "data": "second_from_exact_foo"
            }),
          )
          .await;
      });
      Ok(Value::Null)
    }
  });
  let mut foo_opts = ConnectOptions::default();
  foo_opts.meta.name = "foo".to_string();
  let foo_cli = SocketClient::new(foo_handle, foo_opts);
  foo_cli.connect(&endpoint_url).await.unwrap();
  *foo_holder.lock().await = Some(Arc::clone(&foo_cli));
  foo_cli
    .request_raw(
      "receiveEvent",
      json!({ "event": [{ "type": "message", "handle": "onMsg" }] }),
    )
    .await
    .unwrap();

  let mut caller_opts = ConnectOptions::default();
  caller_opts.meta.name = "CallerAI".to_string();
  let caller = SocketClient::new(HandleMap::new(), caller_opts);
  caller.connect(&endpoint_url).await.unwrap();

  // Whitespace target_app_name must return "no_target", never wildcard-match
  let blank_res = caller
    .request_raw(
      "sandbox.capture",
      json!({
        "target_app_name": "   ",
        "event": {
          "scene": "group",
          "user": { "id": "u1", "name": "U" },
          "group": { "id": "g_race", "name": "G" },
          "message": [{ "type": "text", "data": "ping" }]
        },
        "context": {
          "trace_id": "t_blank",
          "caller_app": "CallerAI",
          "bot_id": "tty",
          "scene": "group",
          "user_id": "u1",
          "group_id": "g_race",
          "deadline_ms": 0
        }
      }),
    )
    .await
    .unwrap();
  assert_eq!(blank_res["status"], "no_target");

  // Launch Capture #1 targeting "foo" (must beat earlier "foo-worker")
  let caller_c1 = Arc::clone(&caller);
  let cap1_task = tokio::spawn(async move {
    caller_c1
      .request_raw(
        "sandbox.capture",
        json!({
          "target_app_name": "foo",
          "event": {
            "scene": "group",
            "user": { "id": "u1", "name": "U" },
            "group": { "id": "g_race", "name": "G" },
            "message": [{ "type": "text", "data": "run" }]
          },
          "context": {
            "trace_id": "t_c1",
            "caller_app": "CallerAI",
            "bot_id": "tty",
            "scene": "group",
            "user_id": "u1",
            "group_id": "g_race",
            "deadline_ms": 0
          },
          "timing": {
            "initial_wait_ms": 2000,
            "idle_settle_ms": 90,
            "max_total_ms": 4000,
            "tombstone_ms": 50
          }
        }),
      )
      .await
      .unwrap()
  });

  started_gate.notified().await;

  // Concurrent Capture #2 on same (target, scene, group_id) must be cancelled immediately
  let cap2_res = caller
    .request_raw(
      "sandbox.capture",
      json!({
        "target_app_name": "foo",
        "event": {
          "scene": "group",
          "user": { "id": "u1", "name": "U" },
          "group": { "id": "g_race", "name": "G" },
          "message": [{ "type": "text", "data": "collide" }]
        },
        "context": {
          "trace_id": "t_c2",
          "caller_app": "CallerAI",
          "bot_id": "tty",
          "scene": "group",
          "user_id": "u1",
          "group_id": "g_race",
          "deadline_ms": 0
        }
      }),
    )
    .await
    .unwrap();
  assert_eq!(cap2_res["status"], "cancelled");
  assert_eq!(
    cap2_res["blocked_apis"][0]["reason"],
    "concurrent_capture_busy_for_target"
  );

  // Release gate so Capture #1 receives both back-to-back replies cleanly
  release_gate.notify_one();
  let cap1_res = cap1_task.await.unwrap();
  assert_eq!(cap1_res["status"], "completed");
  let replies = cap1_res["replies"].as_array().unwrap();
  assert_eq!(
    replies.len(),
    2,
    "settle_timer replacement must keep both replies"
  );
  assert_eq!(replies[0]["segments"][0]["data"], "first_from_exact_foo");
  assert_eq!(replies[1]["segments"][0]["data"], "second_from_exact_foo");

  caller.close().await;
  foo_cli.close().await;
  worker_cli.close().await;
  server.close().await;
}

#[test]
fn test_interim_matcher_utf16_cjk_parity_empty_pattern_guard_and_segment_normalization() {
  // Empty pattern must NOT compile to a match-all regex
  let empty_only = compile_interim_matchers(Some(&[String::new(), "   ".to_string()]));
  assert!(empty_only.is_empty());

  let defaults = compile_interim_matchers(None);
  // 25 CJK chars = 75 UTF-8 bytes (> 60 bytes) but 25 UTF-16 code units (<= 60)
  let cjk_25 = format!("正在{}", "查".repeat(23));
  assert_eq!(cjk_25.len(), 75);
  assert_eq!(cjk_25.encode_utf16().count(), 25);
  assert!(is_interim_reply_value(
    "sendMsg",
    &json!([{ "type": "text", "data": cjk_25 }]),
    &defaults
  ));

  // 61 CJK chars (> 60 UTF-16 code units) must NOT be treated as interim
  let cjk_61 = format!("正在{}", "查".repeat(59));
  assert!(!is_interim_reply_value(
    "sendMsg",
    &json!([{ "type": "text", "data": cjk_61 }]),
    &defaults
  ));

  // Untyped object segment must be treated as non-text media (not interim)
  assert!(!is_interim_reply_value(
    "sendMsg",
    &json!([{ "type": "text", "data": "正在处理" }, { "url": "https://example.com/a.png" }]),
    &defaults
  ));

  // Mixed string + object array normalization matches TypeScript normalizeCapturedMessage
  let norm = normalize_captured_segments(&json!(["hello", { "type": "at", "uid": "1001" }]));
  assert_eq!(
    norm,
    json!([
      { "type": "text", "data": "hello" },
      { "type": "at", "uid": "1001" }
    ])
  );
  assert_eq!(
    normalize_captured_segments(&json!("")),
    json!([{ "type": "text", "data": "" }])
  );
  assert_eq!(normalize_captured_segments(&Value::Null), json!([]));
}
