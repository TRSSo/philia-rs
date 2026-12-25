use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures_util::{SinkExt, StreamExt};
use philia_rs::connect::HandleMap;
use philia_rs::oicq::{OicqClient, OicqConfig};
use philia_rs::plugin::{CommandConfig, PluginAppConfig, PluginAppHost, PluginBuilder};
use philia_rs::project::{
  ConfigBuilder, LiveOneBotv11AppProject, LiveOneBotv11ImplProject, ManagedProject,
  OneBotv11ServerConfig, OneBotv11ServerType, PhiliaRpcClientConn, PhiliaRpcConfig, PhiliaRpcHost,
  PhiliaRpcPath, PhiliaRpcRole, PhiliaRpcType, ServerPath,
};
use philia_rs::protocol::{MessageSegment, PhiliaApi, PhiliaEvent, TtyImpl};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::{Mutex, oneshot};
use tokio_tungstenite::{accept_async, connect_async, tungstenite::Message as WsMsg};

#[tokio::test]
async fn onebot_v11_impl_to_philia_rpc_to_onebot_v11_app_end_to_end() {
  let upstream_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let upstream_addr = upstream_listener.local_addr().unwrap();

  let (push_event_tx, push_event_rx) = oneshot::channel::<Value>();
  let sent_actions: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
  let sent_actions_srv = Arc::clone(&sent_actions);

  let upstream_task = tokio::spawn(async move {
    let (stream, _) = upstream_listener.accept().await.unwrap();
    let ws = accept_async(stream).await.unwrap();
    let (mut sink, mut source) = ws.split();
    let mut push_rx = Some(push_event_rx);

    loop {
      tokio::select! {
          maybe_push = async {
              match push_rx.as_mut() {
                  Some(rx) => Some(rx.await),
                  None => None,
              }
          }, if push_rx.is_some() => {
              push_rx = None;
              if let Some(Ok(ev)) = maybe_push {
                  let _ = sink.send(WsMsg::Text(ev.to_string().into())).await;
              }
          }
          msg = source.next() => {
              let Some(Ok(WsMsg::Text(text))) = msg else { break };
              let req: Value = serde_json::from_str(&text).unwrap();
              sent_actions_srv.lock().await.push(req.clone());
              let action = req["action"].as_str().unwrap_or("");
              let echo = req.get("echo").cloned().unwrap_or(Value::Null);
              let resp_data = match action {
                  "get_login_info" => json!({ "user_id": 10001, "nickname": "E2EBot" }),
                  "send_group_msg" | "send_msg" => json!({ "message_id": 888 }),
                  "get_group_member_info" => json!({
                      "group_id": 500,
                      "user_id": 20002,
                      "nickname": "Alice",
                      "card": "AliceCard",
                      "role": "admin"
                  }),
                  "get_group_info" => json!({ "group_id": 500, "group_name": "DevGroup" }),
                  _ => json!({}),
              };
              let reply = json!({
                  "status": "ok",
                  "retcode": 0,
                  "data": resp_data,
                  "echo": echo,
              });
              let _ = sink.send(WsMsg::Text(reply.to_string().into())).await;
          }
      }
    }
  });

  let rpc_probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let rpc_port = rpc_probe.local_addr().unwrap().port();
  drop(rpc_probe);

  let app_probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let app_port = app_probe.local_addr().unwrap().port();
  drop(app_probe);

  let impl_cfg = ConfigBuilder::onebot_v11_impl(
    "E2EImpl",
    OneBotv11ServerConfig {
      server_type: OneBotv11ServerType::Ws,
      path: ServerPath::Url(format!("ws://{upstream_addr}")),
    },
    ConfigBuilder::philia_ws_server(rpc_port).unwrap(),
  )
  .unwrap();
  let impl_proj = LiveOneBotv11ImplProject::new(impl_cfg);
  impl_proj.start().await.unwrap();

  let app_cfg = ConfigBuilder::onebot_v11_app(
    "E2EApp",
    OneBotv11ServerConfig {
      server_type: OneBotv11ServerType::Ws,
      path: ServerPath::Port(app_port),
    },
    ConfigBuilder::philia_ws_client(&format!("ws://127.0.0.1:{rpc_port}")).unwrap(),
  )
  .unwrap();
  let app_proj = LiveOneBotv11AppProject::new(app_cfg);
  app_proj.start().await.unwrap();

  let (bot_ws, _) = connect_async(format!("ws://127.0.0.1:{app_port}"))
    .await
    .unwrap();
  let (mut bot_sink, mut bot_stream) = bot_ws.split();

  let first_frame = bot_stream.next().await.unwrap().unwrap();
  let first_json: Value = serde_json::from_str(first_frame.to_text().unwrap()).unwrap();
  assert_eq!(first_json["meta_event_type"], "lifecycle");
  assert_eq!(first_json["self_id"], 10001);

  bot_sink
    .send(WsMsg::Text(
      json!({ "action": "get_login_info", "params": {}, "echo": "login-1" })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
  let login_frame = bot_stream.next().await.unwrap().unwrap();
  let login_resp: Value = serde_json::from_str(login_frame.to_text().unwrap()).unwrap();
  assert_eq!(login_resp["retcode"], 0);
  assert_eq!(login_resp["data"]["nickname"], "E2EBot");
  assert_eq!(login_resp["echo"], "login-1");

  let _ = push_event_tx.send(json!({
      "time": 1700000000,
      "self_id": 10001,
      "post_type": "message",
      "message_type": "group",
      "sub_type": "normal",
      "message_id": 77,
      "group_id": 500,
      "user_id": 20002,
      "message": [{ "type": "text", "data": { "text": "hello across philia-rs" } }],
      "raw_message": "hello across philia-rs",
      "font": 0,
      "sender": { "user_id": 20002, "nickname": "Alice", "card": "AliceCard", "role": "admin" }
  }));

  let pushed_frame = tokio::time::timeout(std::time::Duration::from_secs(3), bot_stream.next())
    .await
    .unwrap()
    .unwrap()
    .unwrap();
  let pushed_ev: Value = serde_json::from_str(pushed_frame.to_text().unwrap()).unwrap();
  assert_eq!(pushed_ev["post_type"], "message");
  assert_eq!(pushed_ev["message_type"], "group");
  assert_eq!(pushed_ev["group_id"], 500);

  app_proj.stop().await.unwrap();
  impl_proj.stop().await.unwrap();
  upstream_task.abort();
}

async fn run_tty_over_socket_rpc(server_bind_target: &str, explicit_client_target: Option<String>) {
  let tmp = std::env::temp_dir().join(format!("philia-rs-e2e-tty-{}", philia_rs::util::new_ulid()));
  std::fs::create_dir_all(&tmp).unwrap();

  let tty = TtyImpl::new(Some(tmp.clone()));
  tty.start().await.unwrap();

  let srv_cfg = PhiliaRpcConfig {
    name: "Philia".into(),
    rpc_type: PhiliaRpcType::Socket,
    role: PhiliaRpcRole::Server,
    path: Some(PhiliaRpcPath::Single(server_bind_target.to_string())),
    opts: None,
    logger: None,
    http: None,
  };
  let host = PhiliaRpcHost::new(
    srv_cfg,
    Arc::clone(&tty.api) as Arc<dyn PhiliaApi>,
    Arc::new(tty.api.event_router.clone()),
  );
  host.start().await.unwrap();
  let client_target = match explicit_client_target {
    Some(target) => target,
    None => {
      let addr = host
        .local_socket_addr()
        .await
        .expect("bound TCP socket address");
      format!("tcp://{addr}")
    }
  };

  let mut plugin_host = PluginAppHost::new(PluginAppConfig::new(
    "echo-app",
    "EchoApp",
    CommandConfig {
      prefix: "/".into(),
      split: " ".into(),
    },
  ))
  .unwrap();
  let hits = Arc::new(AtomicUsize::new(0));
  let hits_cmd = Arc::clone(&hits);
  let plugin = PluginBuilder::new("echo-plugin", "Echo test plugin")
    .priority(10)
    .command_exact("echo", None, move |ctx, args| {
      let hits_cmd = Arc::clone(&hits_cmd);
      async move {
        hits_cmd.fetch_add(1, Ordering::SeqCst);
        ctx
          .reply(vec![MessageSegment::text(format!("echoed:{args}"))])
          .await?;
        Ok(())
      }
    })
    .build();
  plugin_host.manager.register(plugin);
  let plugin_host = Arc::new(plugin_host);
  plugin_host.start().await;

  let bubbled_keys: Arc<std::sync::Mutex<Vec<String>>> =
    Arc::new(std::sync::Mutex::new(Vec::new()));
  let cli_cfg = ConfigBuilder::philia_socket_client(&client_target).unwrap();

  let (done_tx, done_rx) = oneshot::channel::<()>();
  let done_slot = Arc::new(Mutex::new(Some(done_tx)));
  let ph_for_cb = Arc::clone(&plugin_host);
  let oicq_slot: Arc<Mutex<Option<Arc<OicqClient>>>> = Arc::new(Mutex::new(None));
  let oicq_for_cb = Arc::clone(&oicq_slot);

  let handle = HandleMap::new();
  let done_cb = Arc::clone(&done_slot);
  handle.set("onTtyEvent", move |params, _ep| {
    let ph = Arc::clone(&ph_for_cb);
    let oicq_ref = Arc::clone(&oicq_for_cb);
    let done_cb = Arc::clone(&done_cb);
    async move {
      let ev: PhiliaEvent = serde_json::from_value(params).unwrap();
      ph.dispatch_event("tty-1", ev.clone()).await;
      if let Some(ref client) = *oicq_ref.lock().await {
        let _ = client.dispatch_philia_event(&ev).await;
      }
      if let Some(tx) = done_cb.lock().await.take() {
        let _ = tx.send(());
      }
      Ok(Value::Null)
    }
  });

  let conn = PhiliaRpcClientConn::connect(&cli_cfg, handle)
    .await
    .unwrap();
  let self_info = conn.api.get_self_info(false).await.unwrap();
  plugin_host
    .connect_client("tty-1", Arc::clone(&conn.api), self_info)
    .await;

  let oicq = Arc::new(OicqClient::new(
    Arc::clone(&conn.api),
    OicqConfig::default(),
  ));
  oicq.login().await.unwrap();
  for key in ["message.private", "message"] {
    let k = key.to_string();
    let bk = Arc::clone(&bubbled_keys);
    oicq.on(k.clone(), move |_ev| {
      bk.lock().unwrap().push(k.clone());
    });
  }
  *oicq_slot.lock().await = Some(Arc::clone(&oicq));

  let registered = conn.subscribe_all("onTtyEvent").await.unwrap();
  assert_eq!(registered.len(), 3);
  assert_eq!(conn.receive_event(vec![]).await.unwrap(), registered);
  assert_eq!(conn.unreceive_event(vec![]).await.unwrap(), registered);
  let sent_ev = tty
    .dispatch_input("user", "/echo rust-workspace")
    .await
    .unwrap();

  tokio::time::timeout(std::time::Duration::from_secs(3), done_rx)
    .await
    .unwrap()
    .unwrap();

  assert_eq!(hits.load(Ordering::SeqCst), 1);
  let history = conn
    .api
    .get_chat_history("user", &sent_ev.user.id, Some(10), false)
    .await
    .unwrap();
  assert!(history.iter().any(|m| {
    m.summary
      .as_deref()
      .unwrap_or("")
      .contains("echoed:rust-workspace")
  }));
  let seen_keys = bubbled_keys.lock().unwrap().clone();
  assert!(seen_keys.contains(&"message.private".to_string()));
  assert!(seen_keys.contains(&"message".to_string()));

  oicq.logout();
  plugin_host.stop().await;
  conn.close().await;
  host.stop().await;
  let _ = std::fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn tty_over_socket_rpc_drives_plugin_host_and_oicq_client() {
  run_tty_over_socket_rpc("tcp://127.0.0.1:0", None).await;
}

#[cfg(unix)]
#[tokio::test]
async fn tty_over_unix_socket_rpc_drives_plugin_host_and_oicq_client() {
  // Keep path well below macOS 104-byte SUN_LEN limit regardless of $TMPDIR length.
  let short_id = &philia_rs::util::new_ulid()[16..];
  let sock_path = std::path::PathBuf::from(format!("/tmp/ph-{short_id}.sock"));
  let target = sock_path.to_string_lossy().into_owned();
  run_tty_over_socket_rpc(&target, Some(target.clone())).await;
  let _ = std::fs::remove_file(&sock_path);
}

#[test]
fn philia_cli_binary_supports_help_check_list_and_tty_once() {
  let bin = env!("CARGO_BIN_EXE_philia-rs");
  let tmp = std::env::temp_dir().join(format!("philia-rs-cli-{}", philia_rs::util::new_ulid()));
  let impl_dir = tmp.join("Project/Impl/MilkyBot");
  std::fs::create_dir_all(&impl_dir).unwrap();

  let cfg_path = impl_dir.join("config.yml");
  std::fs::write(
    &cfg_path,
    "id: milky-1
name: Milky
server: http://127.0.0.1:3000
philia:
  name: Philia
  type: WebSocket
  role: Server
  path: 2536
",
  )
  .unwrap();

  let help_out = Command::new(bin).arg("--help").output().unwrap();
  assert!(help_out.status.success());
  let help_stdout = String::from_utf8_lossy(&help_out.stdout);
  assert!(help_stdout.contains("Philia universal chat application"));

  let check_out = Command::new(bin)
    .args(["check", cfg_path.to_str().unwrap()])
    .output()
    .unwrap();
  assert!(check_out.status.success());
  assert!(String::from_utf8_lossy(&check_out.stdout).contains("OK: Milky"));

  let bad_cfg = tmp.join("bad.yml");
  std::fs::write(
    &bad_cfg,
    "id: x
name: OneBotv11
",
  )
  .unwrap();
  let bad_out = Command::new(bin)
    .args(["check", bad_cfg.to_str().unwrap()])
    .output()
    .unwrap();
  assert!(!bad_out.status.success());

  let list_out = Command::new(bin)
    .args(["list", tmp.to_str().unwrap()])
    .output()
    .unwrap();
  assert!(list_out.status.success());
  assert!(String::from_utf8_lossy(&list_out.stdout).contains("1. [Impl] MilkyBot"));

  let tty_dir = tmp.join("tty_work");
  let tty_out = Command::new(bin)
    .args([
      "tty",
      "--dir",
      tty_dir.to_str().unwrap(),
      "--once",
      "hello-cli",
    ])
    .output()
    .unwrap();
  assert!(tty_out.status.success());
  assert!(String::from_utf8_lossy(&tty_out.stdout).contains("TTY dispatched"));

  let _ = std::fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn onebot_v11_reverse_ws_impl_bridges_upstream_to_philia_rpc() {
  let ob_probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let ob_port = ob_probe.local_addr().unwrap().port();
  drop(ob_probe);

  let rpc_probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let rpc_port = rpc_probe.local_addr().unwrap().port();
  drop(rpc_probe);

  let impl_cfg = ConfigBuilder::onebot_v11_impl(
    "ReverseImpl",
    OneBotv11ServerConfig {
      server_type: OneBotv11ServerType::WsReverse,
      path: ServerPath::Port(ob_port),
    },
    ConfigBuilder::philia_ws_server(rpc_port).unwrap(),
  )
  .unwrap();
  let impl_proj = LiveOneBotv11ImplProject::new(impl_cfg);
  impl_proj.start().await.unwrap();

  // Connect mock OneBotv11 upstream (like NapCat ws-reverse client) with X-Self-Id header
  let req = tokio_tungstenite::tungstenite::client::IntoClientRequest::into_client_request(
    format!("ws://127.0.0.1:{ob_port}"),
  )
  .unwrap();
  let mut req = req;
  req
    .headers_mut()
    .insert("X-Self-Id", "10086".parse().unwrap());
  let (ob_ws, _) = connect_async(req).await.unwrap();
  let (mut ob_sink, mut ob_source) = ob_ws.split();

  let upstream_task = tokio::spawn(async move {
    while let Some(Ok(WsMsg::Text(text))) = ob_source.next().await {
      let frame: Value = serde_json::from_str(&text).unwrap();
      let action = frame["action"].as_str().unwrap_or("");
      let echo = frame.get("echo").cloned().unwrap_or(Value::Null);
      let data = match action {
        "get_login_info" => json!({ "user_id": 10086, "nickname": "RevBot" }),
        "send_private_msg" | "send_msg" => json!({ "message_id": 321 }),
        _ => json!({}),
      };
      let reply = json!({
        "status": "ok",
        "retcode": 0,
        "data": data,
        "echo": echo
      });
      let _ = ob_sink.send(WsMsg::Text(reply.to_string().into())).await;
    }
  });

  let cli_cfg = ConfigBuilder::philia_ws_client(&format!("ws://127.0.0.1:{rpc_port}")).unwrap();
  let conn = PhiliaRpcClientConn::connect(&cli_cfg, HandleMap::new())
    .await
    .unwrap();

  let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(3);
  let info = loop {
    match conn.api.get_self_info(false).await {
      Ok(info) => break info,
      Err(err) if tokio::time::Instant::now() < deadline => {
        let _ = err;
        tokio::time::sleep(std::time::Duration::from_millis(15)).await;
      }
      Err(err) => panic!("timed out waiting for reverse-ws session attachment: {err}"),
    }
  };
  assert_eq!(info.id, "10086");
  assert_eq!(info.name, "RevBot");

  let sent = conn
    .api
    .send_msg(
      "user",
      "20001",
      vec![MessageSegment::text("via-ws-reverse")],
    )
    .await
    .unwrap();
  assert_eq!(sent.id, "321");

  conn.close().await;
  impl_proj.stop().await.unwrap();
  upstream_task.abort();
}

#[tokio::test]
async fn tui_workflow_manages_rust_and_ts_plugins_end_to_end() {
  use philia_rs::tui::{PhiliaTui, ScriptedTuiIo};

  let ws_root = std::env::temp_dir().join(format!(
    "philia-tui-e2e-{}",
    &philia_rs::util::new_ulid()[14..]
  ));
  std::fs::create_dir_all(&ws_root).unwrap();

  // 1. Place a TypeScript plugin in `plugin/ts-echo` and a pre-built Rust binary plugin in `plugins/rs-worker`
  let ts_plugin_dir = ws_root.join("plugin/ts-echo");
  std::fs::create_dir_all(ts_plugin_dir.join("lib")).unwrap();
  std::fs::write(
    ts_plugin_dir.join("package.json"),
    r#"{"name":"ts-echo","description":"TS Echo App"}"#,
  )
  .unwrap();
  std::fs::write(ts_plugin_dir.join("lib/app.js"), "export default {}\n").unwrap();

  let rs_plugin_dir = ws_root.join("plugins/rs-worker");
  std::fs::create_dir_all(rs_plugin_dir.join("target/debug")).unwrap();
  std::fs::write(
    rs_plugin_dir.join("Cargo.toml"),
    r#"[package]
name = "rs-worker"
version = "0.1.0"
edition = "2024"

[package.metadata.philia]
role = "app"
description = "Rust Worker Binary Plugin"
"#,
  )
  .unwrap();

  #[cfg(unix)]
  {
    use std::os::unix::fs::PermissionsExt;
    let stub_bin = rs_plugin_dir.join("target/debug/rs-worker");
    std::fs::write(
      &stub_bin,
      "#!/bin/sh\nprintf '\\033[32m INFO\\033[0m rs-worker booted args=%s\\n' \"$*\"\nsleep 60 &\nsleep_pid=$!\ntrap 'kill \"$sleep_pid\" 2>/dev/null; exit 0' TERM INT\nwait \"$sleep_pid\"\n",
    )
    .unwrap();
    let mut perms = std::fs::metadata(&stub_bin).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&stub_bin, perms).unwrap();
  }

  // Scripted TUI session against `PhiliaTui`:
  // 1) "n" -> Scaffold new Rust plugin ("demo-scaffold", role "app", dir "plugin", desc, build=n, create_instance=n)
  // 2) "c" -> Create project ("app", template #3 `[Rust] rs-worker` among [1: OneBotv11, 2: demo-scaffold, 3: rs-worker, 4: ts-echo],
  //    instance "WorkerOne", transport "WebSocket", role "Client", url "ws://127.0.0.1:2536")
  // 3) "1" -> Manage project #1 ("WorkerOne")
  //    - "3" -> Configure / Edit config.yml -> "3" Edit full config.yml (consumes `with_edits`)
  //    - (on unix) "1" -> Start background daemon -> "1" View recent logs -> "4" Stop project
  //    - "6" -> Delete project ("y" confirm)
  // 4) "q" -> Exit TUI
  let edited_yaml = r#"id: WorkerOne
name: WorkerOne
plugin: rs-worker
command:
  prefix: "!"
  split: " "
philia:
  name: Philia
  type: WebSocket
  role: Client
  path:
    - ws://127.0.0.1:2536
"#
  .to_string();

  let mut inputs: Vec<String> = vec![
    "n".into(),
    "demo-scaffold".into(),
    "app".into(),
    "plugin".into(),
    "Scaffolded from TUI".into(),
    "n".into(),
    "n".into(),
    "c".into(),
    "app".into(),
    "3".into(),
    "WorkerOne".into(),
    "WebSocket".into(),
    "Client".into(),
    "ws://127.0.0.1:2536".into(),
    "1".into(),
    "3".into(),
    "3".into(),
  ];
  #[cfg(unix)]
  {
    inputs.extend([
      "1".into(), // Start (background daemon)
      "1".into(), // View recent logs (from RUNNING menu!)
      "4".into(), // Stop project (from RUNNING menu!)
    ]);
  }
  inputs.extend([
    "6".into(), // Delete project (from STOPPED menu)
    "y".into(), // Confirm delete
    "q".into(), // Exit TUI
  ]);

  let io = ScriptedTuiIo::new(inputs).with_edits([Some(edited_yaml)]);
  let tui = PhiliaTui::new(&ws_root, &io);
  tui.run().await.unwrap();

  let transcript = io.output_text();
  assert!(
    transcript.contains("[Rust]") && transcript.contains("[TS]"),
    "TUI should display both [Rust] and [TS] plugins uniformly:\n{transcript}"
  );
  assert!(
    ws_root.join("plugin/demo-scaffold/Cargo.toml").is_file(),
    "Scaffolded Rust plugin Cargo.toml should exist"
  );
  assert!(
    transcript.contains("Saved "),
    "Config edit should save validated config.yml:\n{transcript}"
  );
  #[cfg(unix)]
  {
    assert!(
      transcript.contains("Started project 'WorkerOne'"),
      "Project start should succeed:\n{transcript}"
    );
    assert!(
      transcript.contains("rs-worker booted") && !transcript.contains("\x1b[32m"),
      "Logs should be captured and ANSI-stripped cleanly:\n{transcript}"
    );
    assert!(
      transcript.contains("Stopped project 'WorkerOne'"),
      "Project stop should succeed:\n{transcript}"
    );
  }
  assert!(
    !ws_root.join("Project/App/WorkerOne").exists(),
    "Deleted project directory should be removed"
  );

  let _ = std::fs::remove_dir_all(&ws_root);
}

#[tokio::test]
async fn e2e_onebot_app_ws_reverse_interoperates_with_impl_ws_reverse() {
  let tmp = std::env::temp_dir().join(format!(
    "philia-rs-e2e-ob11-rev-{}",
    philia_rs::util::new_ulid()
  ));
  std::fs::create_dir_all(&tmp).unwrap();

  let rev_probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let rev_port = rev_probe.local_addr().unwrap().port();
  drop(rev_probe);

  let backend_rpc_probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let backend_rpc_port = backend_rpc_probe.local_addr().unwrap().port();
  drop(backend_rpc_probe);

  let front_rpc_probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let front_rpc_port = front_rpc_probe.local_addr().unwrap().port();
  drop(front_rpc_probe);

  // 1. Upstream real TtyImpl Philia backend
  let tty = TtyImpl::new(Some(tmp.clone()));
  tty.start().await.unwrap();
  let backend_host = PhiliaRpcHost::new(
    ConfigBuilder::philia_ws_server(backend_rpc_port).unwrap(),
    Arc::clone(&tty.api) as Arc<dyn PhiliaApi>,
    Arc::new(tty.api.event_router.clone()),
  );
  backend_host.start().await.unwrap();

  // 2. Consumer side: Impl/OneBotv11 in `ws-reverse` mode listening on `rev_port` (strictly requires X-Self-Id!)
  let impl_cfg = ConfigBuilder::onebot_v11_impl(
    "RevConsumerImpl",
    OneBotv11ServerConfig {
      server_type: OneBotv11ServerType::WsReverse,
      path: ServerPath::Port(rev_port),
    },
    ConfigBuilder::philia_ws_server(front_rpc_port).unwrap(),
  )
  .unwrap();
  let impl_proj = LiveOneBotv11ImplProject::new(impl_cfg);
  impl_proj.start().await.unwrap();

  // 3. Provider side: App/OneBotv11 in `ws-reverse` mode connecting OUT to `ws://127.0.0.1:{rev_port}` with X-Self-Id & X-Client-Role!
  let app_cfg = ConfigBuilder::onebot_v11_app(
    "RevProviderApp",
    OneBotv11ServerConfig {
      server_type: OneBotv11ServerType::WsReverse,
      path: ServerPath::Url(format!("ws://127.0.0.1:{rev_port}")),
    },
    ConfigBuilder::philia_ws_client(&format!("ws://127.0.0.1:{backend_rpc_port}")).unwrap(),
  )
  .unwrap();
  let app_proj = LiveOneBotv11AppProject::new(app_cfg);
  app_proj.start().await.unwrap();

  tokio::time::sleep(std::time::Duration::from_millis(80)).await;

  // 4. Call getSelfInfo through Impl/OneBotv11 -> traverses ws-reverse link to App/OneBotv11 -> TtyImpl!
  let consumer_conn = PhiliaRpcClientConn::connect(
    &ConfigBuilder::philia_ws_client(&format!("ws://127.0.0.1:{front_rpc_port}")).unwrap(),
    HandleMap::new(),
  )
  .await
  .unwrap();
  let self_info = consumer_conn.api.get_self_info(false).await.unwrap();
  assert!(!self_info.id.is_empty());

  consumer_conn.close().await;
  app_proj.stop().await.unwrap();
  impl_proj.stop().await.unwrap();
  backend_host.stop().await;
  let _ = std::fs::remove_dir_all(&tmp);
}
