use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use philia_connect::{ConnectOptions, HandleMap, RpcEndpoint, SocketClient, SocketServer};
use philia_project::build_api_handle_map;
use philia_protocol::{EventRouter, PhiliaApi, TtyApi};
use serde_json::{Value, json};
use tokio::time::sleep;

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
      let uid_seen = ev
        .pointer("/user/id")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
      assert!(ev.get("seq").is_none(), "synthetic capture must omit seq");
      let cli = holder.lock().await.clone().unwrap();
      tokio::spawn(async move {
        let _ = cli
          .request_raw(
            "sendMsg",
            json!({
              "scene": "group",
              "id": "tty_group",
              "data": [{ "type": "text", "data": "正在查询面板，请稍候..." }]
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
              "data": [{
                "type": "text",
                "data": format!("胡桃 85/240 uid={uid_seen} role={role_seen}")
              }]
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
  assert!(
    cap_res["capture_id"]
      .as_str()
      .unwrap()
      .starts_with("vcap:")
  );
  assert_eq!(cap_res["interim_suppressed"], 1);
  let replies = cap_res["replies"].as_array().unwrap();
  assert_eq!(replies.len(), 2);
  assert_eq!(replies[0]["interim"], true);
  assert_eq!(replies[1]["interim"], false);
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
