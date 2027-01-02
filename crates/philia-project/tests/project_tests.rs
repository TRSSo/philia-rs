use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use async_trait::async_trait;
use philia_connect::RpcEndpoint;
use philia_project::{
  ConfigBuilder, LoggerEvent, LoggerLevel, LoggerManager, ManagedProject, ManagerConfig,
  NoticeManager, OneBotv11ServerConfig, OneBotv11ServerType, PhiliaRpcConfig, PhiliaRpcPath,
  PhiliaRpcRole, PhiliaRpcType, ProjectKind, ProjectManager, ServerPath, scan_projects,
  scan_socket_server_projects,
};
use philia_util::{PhiliaError, Result};
use serde_json::{Value, json};
use tokio::sync::Mutex;

#[derive(Default)]
struct MockEndpoint {
  id: String,
  open: AtomicBool,
  fail_requests: AtomicBool,
  calls: Mutex<Vec<(String, Value)>>,
}

impl MockEndpoint {
  fn new(id: &str) -> Arc<Self> {
    Arc::new(Self {
      id: id.to_string(),
      open: AtomicBool::new(true),
      fail_requests: AtomicBool::new(false),
      calls: Mutex::new(Vec::new()),
    })
  }
}

#[async_trait]
impl RpcEndpoint for MockEndpoint {
  fn id(&self) -> &str {
    &self.id
  }
  fn is_open(&self) -> bool {
    self.open.load(Ordering::SeqCst)
  }
  async fn request_raw(&self, method: &str, params: Value) -> Result<Value> {
    if self.fail_requests.load(Ordering::SeqCst) {
      return Err(PhiliaError::msg("endpoint disconnected"));
    }
    self.calls.lock().await.push((method.to_string(), params));
    Ok(Value::Null)
  }
}

struct MockProject {
  name: String,
  fail_verify: bool,
  fail_start: AtomicBool,
  start_count: AtomicUsize,
  stop_count: AtomicUsize,
}

impl MockProject {
  fn new(name: &str) -> Arc<Self> {
    Arc::new(Self {
      name: name.to_string(),
      fail_verify: false,
      fail_start: AtomicBool::new(false),
      start_count: AtomicUsize::new(0),
      stop_count: AtomicUsize::new(0),
    })
  }
}

#[async_trait]
impl ManagedProject for MockProject {
  fn name(&self) -> &str {
    &self.name
  }
  fn verify_config(&self) -> Result<()> {
    if self.fail_verify {
      Err(PhiliaError::new("TypeError", "invalid project config"))
    } else {
      Ok(())
    }
  }
  async fn start(&self) -> Result<()> {
    self.start_count.fetch_add(1, Ordering::SeqCst);
    if self.fail_start.load(Ordering::SeqCst) {
      Err(PhiliaError::msg("start failed"))
    } else {
      Ok(())
    }
  }
  async fn stop(&self) -> Result<()> {
    self.stop_count.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

#[test]
fn test_philia_rpc_config_verify_socket_server_and_client() {
  let server = ConfigBuilder::philia_socket_server(Some("Philia")).unwrap();
  assert_eq!(server.rpc_type, PhiliaRpcType::Socket);
  assert_eq!(server.role, PhiliaRpcRole::Server);

  let client = ConfigBuilder::philia_socket_client("tcp://127.0.0.1:9000, /tmp/a.sock").unwrap();
  assert_eq!(
    client.path,
    Some(PhiliaRpcPath::List(vec![
      "tcp://127.0.0.1:9000".to_string(),
      "file:///tmp/a.sock".to_string(),
    ]))
  );

  let bad_client = PhiliaRpcConfig {
    name: "Philia".into(),
    rpc_type: PhiliaRpcType::Socket,
    role: PhiliaRpcRole::Client,
    path: Some(PhiliaRpcPath::List(vec![])),
    opts: None,
    logger: None,
    http: None,
  };
  assert!(bad_client.verify().is_err());
}

#[test]
fn test_philia_rpc_config_verify_websocket_and_http() {
  assert!(ConfigBuilder::philia_ws_server(2536).is_ok());
  assert!(ConfigBuilder::philia_ws_server(0).is_err());
  assert!(ConfigBuilder::philia_ws_client("ws://localhost:2536, wss://example.com/ws").is_ok());
  assert!(ConfigBuilder::philia_ws_client("http://localhost:2536").is_err());

  let http_server = PhiliaRpcConfig {
    name: "Philia".into(),
    rpc_type: PhiliaRpcType::Http,
    role: PhiliaRpcRole::Server,
    path: Some(PhiliaRpcPath::Port(8080)),
    opts: None,
    logger: None,
    http: None,
  };
  assert!(http_server.verify().is_ok());
  let http_client_bad = PhiliaRpcConfig {
    name: "Philia".into(),
    rpc_type: PhiliaRpcType::Http,
    role: PhiliaRpcRole::Client,
    path: Some(PhiliaRpcPath::List(vec!["ws://bad".into()])),
    opts: None,
    logger: None,
    http: None,
  };
  assert!(http_client_bad.verify().is_err());
}

#[test]
fn test_config_builder_trimming_socket_and_ws_inputs() {
  let sock =
    ConfigBuilder::parse_socket_paths("  tcp://1.2.3.4:55 , , file:///x.sock , /y.sock  ").unwrap();
  assert_eq!(
    sock,
    vec!["tcp://1.2.3.4:55", "file:///x.sock", "file:///y.sock"]
  );
  assert!(ConfigBuilder::parse_socket_paths(" , , ").is_err());

  let ws = ConfigBuilder::parse_ws_paths("  ws://a:1 , wss://b:2/p  ").unwrap();
  assert_eq!(ws, vec!["ws://a:1", "wss://b:2/p"]);
  assert!(ConfigBuilder::parse_ws_paths("").is_err());
}

#[test]
fn test_onebot_v11_impl_and_app_config_validation() {
  let philia = ConfigBuilder::philia_ws_server(2536).unwrap();
  let ok_impl = ConfigBuilder::onebot_v11_impl(
    "ob-impl",
    OneBotv11ServerConfig {
      server_type: OneBotv11ServerType::Ws,
      path: ServerPath::Url("ws://127.0.0.1:3001".into()),
    },
    philia.clone(),
  );
  assert!(ok_impl.is_ok());

  let bad_impl = ConfigBuilder::onebot_v11_impl(
    "ob-impl",
    OneBotv11ServerConfig {
      server_type: OneBotv11ServerType::Ws,
      path: ServerPath::Url("   ".into()),
    },
    philia.clone(),
  );
  assert!(bad_impl.is_err());

  // Per 11.onebot.dev: App/OneBotv11 provides OneBotv11 service -> `ws` binds listen port, `ws-reverse` connects to app URL
  let ok_app_ws = ConfigBuilder::onebot_v11_app(
    "ob-app-ws",
    OneBotv11ServerConfig {
      server_type: OneBotv11ServerType::Ws,
      path: ServerPath::Port(8080),
    },
    philia.clone(),
  );
  assert!(ok_app_ws.is_ok());

  let ok_app_rev = ConfigBuilder::onebot_v11_app(
    "ob-app-rev",
    OneBotv11ServerConfig {
      server_type: OneBotv11ServerType::WsReverse,
      path: ServerPath::Url("ws://127.0.0.1:8080/onebot/v11/ws".into()),
    },
    philia.clone(),
  );
  assert!(ok_app_rev.is_ok());

  // Swapped types on App must be rejected
  let bad_app_ws_url = ConfigBuilder::onebot_v11_app(
    "ob-app",
    OneBotv11ServerConfig {
      server_type: OneBotv11ServerType::Ws,
      path: ServerPath::Url("ws://127.0.0.1:8080".into()),
    },
    philia.clone(),
  );
  assert!(bad_app_ws_url.is_err());

  let bad_app_rev_port = ConfigBuilder::onebot_v11_app(
    "ob-app",
    OneBotv11ServerConfig {
      server_type: OneBotv11ServerType::WsReverse,
      path: ServerPath::Port(8080),
    },
    philia,
  );
  assert!(bad_app_rev_port.is_err());
}

#[test]
fn test_milky_impl_config_validation_and_yaml_roundtrip() {
  let philia = ConfigBuilder::philia_socket_server(Some("Milky")).unwrap();
  let cfg = ConfigBuilder::milky_impl(
    "milky",
    "  https://milky.example.com/api  ",
    Some("secret".into()),
    philia.clone(),
  )
  .unwrap();
  assert_eq!(cfg.server, "https://milky.example.com/api");

  let yaml = serde_yaml_ng::to_string(&cfg).unwrap();
  let decoded: philia_project::MilkyImplConfig = serde_yaml_ng::from_str(&yaml).unwrap();
  assert_eq!(decoded, cfg);

  assert!(ConfigBuilder::milky_impl("milky", "not-a-url", None, philia.clone()).is_err());
  assert!(ConfigBuilder::milky_impl("milky", "http://", None, philia).is_err());
}

#[test]
fn test_manager_config_requires_server_role() {
  let mut cfg = ManagerConfig::default();
  assert!(cfg.verify().is_ok());
  cfg.philia.role = PhiliaRpcRole::Client;
  cfg.philia.path = Some(PhiliaRpcPath::List(vec!["file:///tmp/x".into()]));
  assert!(cfg.verify().is_err());
}

#[test]
fn test_scan_projects_sequential_numbering_and_ignores_missing_philia() {
  let tmp = std::env::temp_dir().join(format!("philia_scan_test_{}", philia_util::new_ulid()));
  std::fs::create_dir_all(tmp.join("Impl/alpha")).unwrap();
  std::fs::create_dir_all(tmp.join("Impl/broken")).unwrap();
  std::fs::create_dir_all(tmp.join("App/beta")).unwrap();

  std::fs::write(
    tmp.join("Impl/alpha/config.yml"),
    "philia:\n  name: Philia\n  type: Socket\n  role: Server\n  path: alpha\n",
  )
  .unwrap();
  std::fs::write(tmp.join("Impl/broken/config.yml"), "name: no-philia-here\n").unwrap();
  std::fs::write(
    tmp.join("App/beta/config.yml"),
    "philia:\n  name: Philia\n  type: WebSocket\n  role: Server\n  path: 2536\n",
  )
  .unwrap();

  let all = scan_projects(&tmp);
  assert_eq!(all.len(), 3);
  assert_eq!(all[0].index, 1);
  assert_eq!(all[0].kind, ProjectKind::Impl);
  assert_eq!(all[0].name, "alpha");
  assert!(all[0].philia.is_some());
  assert_eq!(all[1].index, 2);
  assert_eq!(all[1].name, "broken");
  assert!(all[1].philia.is_none());
  assert_eq!(all[2].index, 3);
  assert_eq!(all[2].kind, ProjectKind::App);
  assert_eq!(all[2].name, "beta");

  let servers = scan_socket_server_projects(&tmp, ProjectKind::Impl);
  assert_eq!(servers.len(), 1);
  assert_eq!(servers[0].name, "alpha");

  let _ = std::fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn test_notice_manager_set_broadcast_list_and_handle() {
  let nm = NoticeManager::new();
  let ep = MockEndpoint::new("cli-1");
  nm.add_subscriber(ep.clone()).await;

  let handled_data = Arc::new(Mutex::new(None::<String>));
  let hd = Arc::clone(&handled_data);
  let id = nm
    .set(
      "captcha",
      "enter code",
      true,
      Some(Arc::new(move |data, _cid| {
        let hd = Arc::clone(&hd);
        Box::pin(async move {
          *hd.lock().await = data.clone();
          Ok(Some("verified".to_string()))
        })
      })),
    )
    .await;

  assert_eq!(nm.count().await, 1);
  let calls = ep.calls.lock().await;
  assert_eq!(calls.len(), 1);
  assert_eq!(calls[0].0, "newNotice");
  drop(calls);

  let list = nm.list().await;
  assert_eq!(list.len(), 1);
  assert_eq!(list[0].id, id);
  assert!(list[0].input);

  let res = nm.handle(&id, Some("1234".into()), "cli-1").await.unwrap();
  assert_eq!(res.as_deref(), Some("verified"));
  assert_eq!(handled_data.lock().await.as_deref(), Some("1234"));
  assert_eq!(nm.count().await, 0);
  assert!(nm.handle(&id, None, "cli-1").await.is_err());
}

#[tokio::test]
async fn test_notice_manager_removes_subscriber_cleanly() {
  let nm = NoticeManager::new();
  let ep = MockEndpoint::new("cli-1");
  nm.add_subscriber(ep.clone()).await;
  nm.remove_subscriber("cli-1").await;
  nm.set("info", "msg", false, None).await;
  assert!(ep.calls.lock().await.is_empty());
}

#[tokio::test]
async fn test_logger_manager_ring_buffer_eviction() {
  let lm = LoggerManager::new(3);
  for i in 1..=5 {
    lm.push(LoggerEvent {
      name: "app".into(),
      time: i * 100,
      level: LoggerLevel::INFO,
      data: vec![format!("line-{i}")],
    })
    .await;
  }
  assert_eq!(lm.len().await, 3);
  let all = lm.get(LoggerLevel::ALL, None, None).await;
  assert_eq!(
    all.iter().map(|e| e.data[0].as_str()).collect::<Vec<_>>(),
    vec!["line-3", "line-4", "line-5"]
  );
}

#[tokio::test]
async fn test_logger_manager_negative_and_positive_time_queries() {
  let lm = LoggerManager::new(10);
  for (t, lvl, msg) in [
    (100, LoggerLevel::DEBUG, "d1"),
    (200, LoggerLevel::INFO, "i1"),
    (300, LoggerLevel::WARN, "w1"),
    (400, LoggerLevel::ERROR, "e1"),
    (500, LoggerLevel::INFO, "i2"),
  ] {
    lm.push(LoggerEvent {
      name: "sys".into(),
      time: t,
      level: lvl,
      data: vec![msg.into()],
    })
    .await;
  }

  // time < 0 walks backwards from newest, returns chronological order
  let rev = lm.get(LoggerLevel::INFO, Some(-1), Some(2)).await;
  assert_eq!(
    rev.iter().map(|e| e.data[0].as_str()).collect::<Vec<_>>(),
    vec!["e1", "i2"]
  );

  // time >= 0 walks forward from oldest filtering e.time >= time
  let fwd = lm.get(LoggerLevel::INFO, Some(300), Some(2)).await;
  assert_eq!(
    fwd.iter().map(|e| e.data[0].as_str()).collect::<Vec<_>>(),
    vec!["w1", "e1"]
  );

  // lines = 0 returns empty
  assert!(lm.get(LoggerLevel::ALL, None, Some(0)).await.is_empty());
}

#[tokio::test]
async fn test_logger_manager_follow_filters_and_auto_cleans_disconnected() {
  let lm = LoggerManager::new(10);
  let good = MockEndpoint::new("good");
  let dead = MockEndpoint::new("dead");
  dead.fail_requests.store(true, Ordering::SeqCst);

  lm.follow(LoggerLevel::WARN, "onLog", good.clone()).await;
  lm.follow(LoggerLevel::INFO, "onLog", dead.clone()).await;
  assert_eq!(lm.follower_count().await, 2);

  lm.log("app", LoggerLevel::INFO, vec!["ignored".into()])
    .await;
  // dead endpoint errored on INFO and was evicted
  assert_eq!(lm.follower_count().await, 1);
  assert!(good.calls.lock().await.is_empty());

  lm.log("app", LoggerLevel::ERROR, vec!["alert".into()])
    .await;
  let calls = good.calls.lock().await;
  assert_eq!(calls.len(), 1);
  assert_eq!(calls[0].0, "onLog");

  lm.unfollow("good").await;
  assert_eq!(lm.follower_count().await, 0);
}

#[tokio::test]
async fn test_project_manager_start_stop_and_restart() {
  let proj = MockProject::new("demo");
  let pm = ProjectManager::new(proj.clone(), ManagerConfig::default()).unwrap();

  assert!(!pm.is_running().await);
  pm.start().await.unwrap();
  assert!(pm.is_running().await);
  assert_eq!(proj.start_count.load(Ordering::SeqCst), 1);

  // Double start rejected.
  assert!(pm.start().await.is_err());

  pm.restart().await.unwrap();
  assert!(pm.is_running().await);
  assert_eq!(proj.start_count.load(Ordering::SeqCst), 2);
  assert_eq!(proj.stop_count.load(Ordering::SeqCst), 1);

  pm.stop().await.unwrap();
  assert!(!pm.is_running().await);
  assert_eq!(proj.stop_count.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn test_project_manager_startup_failure_rolls_back() {
  let proj = MockProject::new("broken");
  proj.fail_start.store(true, Ordering::SeqCst);
  let pm = ProjectManager::new(proj.clone(), ManagerConfig::default()).unwrap();

  let err = pm.start().await;
  assert!(err.is_err());
  assert!(!pm.is_running().await);
  assert_eq!(proj.start_count.load(Ordering::SeqCst), 1);
  assert_eq!(proj.stop_count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn test_project_manager_rejects_invalid_project_config() {
  let mut proj = MockProject::new("bad");
  Arc::get_mut(&mut proj).unwrap().fail_verify = true;
  assert!(ProjectManager::new(proj, ManagerConfig::default()).is_err());
}

#[tokio::test]
async fn test_manager_rpc_dispatcher_notice_and_log_methods() {
  let proj = MockProject::new("rpc-demo");
  let pm = ProjectManager::new(proj, ManagerConfig::default()).unwrap();
  pm.start().await.unwrap();
  let dispatcher = pm.dispatcher();
  let ep = MockEndpoint::new("ep-1");

  let nid = pm
    .notice
    .set(
      "n1",
      "desc",
      false,
      Some(Arc::new(|_, _| Box::pin(async { Ok(Some("ok".into())) }))),
    )
    .await;

  let cnt = dispatcher
    .dispatch("countNotice", json!({}), Some(ep.clone()))
    .await
    .unwrap();
  assert_eq!(cnt, json!(1));

  let list = dispatcher
    .dispatch("listNotice", json!({}), Some(ep.clone()))
    .await
    .unwrap();
  assert_eq!(list.as_array().unwrap().len(), 1);

  let handled = dispatcher
    .dispatch("handleNotice", json!({ "id": nid }), Some(ep.clone()))
    .await
    .unwrap();
  assert_eq!(handled, json!("ok"));

  dispatcher
    .dispatch(
      "followLog",
      json!({ "level": "INFO", "handle": "logEv" }),
      Some(ep.clone()),
    )
    .await
    .unwrap();
  assert_eq!(pm.logger_manager.follower_count().await, 1);

  let logs = dispatcher
    .dispatch("getLog", json!({ "level": "INFO", "lines": 5 }), None)
    .await
    .unwrap();
  assert!(!logs.as_array().unwrap().is_empty());

  dispatcher
    .dispatch("unfollowLog", json!({}), Some(ep.clone()))
    .await
    .unwrap();
  assert_eq!(pm.logger_manager.follower_count().await, 0);

  dispatcher
    .dispatch("stop", json!({}), Some(ep))
    .await
    .unwrap();
  assert!(!pm.is_running().await);
}

#[test]
fn test_philia_rpc_http_sidecar_port_validation() {
  let mut cfg = ConfigBuilder::philia_socket_server(Some("Sidecar")).unwrap();
  cfg.http = Some(philia_project::HttpConfig {
    port: 0,
    path: Some("/rpc".into()),
    access_token: None,
  });
  assert!(cfg.verify().is_err());

  cfg.http = Some(philia_project::HttpConfig {
    port: 9090,
    path: Some("/rpc".into()),
    access_token: Some("tok".into()),
  });
  assert!(cfg.verify().is_ok());
}

#[tokio::test]
async fn test_manager_rpc_dispatcher_error_cases() {
  let proj = MockProject::new("err-demo");
  let pm = ProjectManager::new(proj, ManagerConfig::default()).unwrap();
  let dispatcher = pm.dispatcher();

  assert!(
    dispatcher
      .dispatch("unknownMethod", json!({}), None)
      .await
      .is_err()
  );
  assert!(
    dispatcher
      .dispatch("handleNotice", json!({}), None)
      .await
      .is_err()
  );
  assert!(
    dispatcher
      .dispatch("followLog", json!({ "level": "INFO", "handle": "h" }), None)
      .await
      .is_err()
  );
}

#[tokio::test]
async fn test_build_api_handle_map_receive_and_unreceive_event_returns_registered_list() {
  let tty = Arc::new(philia_protocol::TtyApi::new(None));
  let router = Arc::new(philia_protocol::EventRouter::new());
  let handle = philia_project::build_api_handle_map(tty, Arc::clone(&router));

  let ep1: Arc<dyn RpcEndpoint> = MockEndpoint::new("ep-1");
  let ep2: Arc<dyn RpcEndpoint> = MockEndpoint::new("ep-2");

  let empty = handle
    .call("receiveEvent", json!({ "event": [] }), Arc::clone(&ep1))
    .await
    .unwrap();
  assert_eq!(empty, json!([]));

  let added = handle
    .call(
      "receiveEvent",
      json!({
          "event": [
              { "type": "message", "handle": "onMsg" },
              { "type": "notice", "scene": "group_increase", "handle": "onJoin" }
          ]
      }),
      Arc::clone(&ep1),
    )
    .await
    .unwrap();
  assert_eq!(
    added,
    json!([
        { "type": "message", "handle": "onMsg" },
        { "type": "notice", "scene": "group_increase", "handle": "onJoin" }
    ])
  );

  let ep2_added = handle
    .call(
      "receiveEvent",
      json!({ "event": { "type": "request", "handle": "onReq" } }),
      Arc::clone(&ep2),
    )
    .await
    .unwrap();
  assert_eq!(ep2_added, json!([{ "type": "request", "handle": "onReq" }]));

  // Empty array queries current registered events for ep1 on both receiveEvent and unreceiveEvent
  let queried_recv = handle
    .call("receiveEvent", json!({ "event": [] }), Arc::clone(&ep1))
    .await
    .unwrap();
  assert_eq!(queried_recv, added);

  let queried_unrecv = handle
    .call("unreceiveEvent", json!({ "event": [] }), Arc::clone(&ep1))
    .await
    .unwrap();
  assert_eq!(queried_unrecv, added);

  // Removing one subscription returns the remaining list for ep1 without affecting ep2
  let remaining = handle
    .call(
      "unreceiveEvent",
      json!({ "event": { "type": "message", "handle": "onMsg" } }),
      Arc::clone(&ep1),
    )
    .await
    .unwrap();
  assert_eq!(
    remaining,
    json!([{ "type": "notice", "scene": "group_increase", "handle": "onJoin" }])
  );

  let ep2_queried = handle
    .call("receiveEvent", json!({ "event": [] }), Arc::clone(&ep2))
    .await
    .unwrap();
  assert_eq!(
    ep2_queried,
    json!([{ "type": "request", "handle": "onReq" }])
  );
}

#[tokio::test]
async fn test_logger_numeric_wire_level_and_live_manager_client_and_plugin_discovery() {
  use philia_project::{
    ManagerClient, MilkyImplConfig, PluginProjectConfig, PluginRuntime, ScaffoldRustPluginOptions,
    create_plugin_project_instance, discover_workspace_plugins, remove_project_instance,
    remove_workspace_plugin, scaffold_rust_plugin, write_validated_project_yaml,
  };

  // 1. LoggerLevel parses both integers (0..=8) and strings, and LoggerEvent serializes numeric level
  let parsed_num: LoggerLevel = serde_json::from_value(json!(3)).unwrap();
  assert_eq!(parsed_num, LoggerLevel::INFO);
  let parsed_str: LoggerLevel = serde_json::from_value(json!("WARN")).unwrap();
  assert_eq!(parsed_str, LoggerLevel::WARN);

  let ev = LoggerEvent {
    name: "Bot".into(),
    time: 12345,
    level: LoggerLevel::WARN,
    data: vec!["hello".into()],
  };
  let wire = serde_json::to_value(&ev).unwrap();
  assert_eq!(wire["level"], json!(4));
  let roundtrip: LoggerEvent = serde_json::from_value(wire).unwrap();
  assert_eq!(roundtrip, ev);

  // 2. Milky config supports both string server URL and `{ url, access_token }` object
  let milky_obj: MilkyImplConfig = serde_yaml_ng::from_str(
    r#"
id: m1
name: Milky
server:
  url: https://milky.example.com/rpc
  access_token: tok-xyz
philia:
  name: Philia
  type: Socket
  role: Server
"#,
  )
  .unwrap();
  assert_eq!(milky_obj.server, "https://milky.example.com/rpc");
  assert_eq!(milky_obj.access_token.as_deref(), Some("tok-xyz"));

  // 3. Live `<project_dir>/Manager` Socket RPC + `ManagerClient` (`getLog`, `countNotice`, `stop`)
  let ws_root = std::env::temp_dir().join(format!("philia-mgr-plugin-{}", philia_util::new_ulid()));
  let proj_dir = ws_root.join("Project/App/LiveDemo");
  std::fs::create_dir_all(&proj_dir).unwrap();

  let mock_proj = MockProject::new("LiveDemo");
  let pm =
    ProjectManager::with_dir(mock_proj.clone(), ManagerConfig::default(), &proj_dir).unwrap();
  pm.start().await.unwrap();
  assert!(ManagerClient::is_project_running(&proj_dir).await);

  let cli = ManagerClient::connect(&proj_dir).await.unwrap();
  assert_eq!(cli.count_notice().await.unwrap(), 0);
  let logs = cli
    .get_log(LoggerLevel::ALL, Some(-1), Some(10))
    .await
    .unwrap();
  assert!(!logs.is_empty());
  cli.stop().await.unwrap();
  cli.close().await;
  assert!(!pm.is_running().await);

  // 4. Unified plugin discovery across `plugin/` and `plugins/` for Rust & TypeScript plugins
  let ts_dir = ws_root.join("plugin/ts-sample");
  std::fs::create_dir_all(ts_dir.join("lib")).unwrap();
  std::fs::write(
    ts_dir.join("package.json"),
    r#"{"name":"ts-sample","description":"Sample TS App"}"#,
  )
  .unwrap();
  std::fs::write(ts_dir.join("lib/app.js"), "export default {}").unwrap();

  let mut scaffold_opts = ScaffoldRustPluginOptions::new("rust-greeter");
  scaffold_opts.role = ProjectKind::App;
  scaffold_opts.description = Some("Rust greeter plugin".to_string());
  let rust_plugin = scaffold_rust_plugin(&ws_root, &scaffold_opts).unwrap();
  assert_eq!(rust_plugin.runtime, PluginRuntime::Rust);
  assert!(rust_plugin.dir.join("Cargo.toml").is_file());
  assert!(rust_plugin.dir.join("lib/app.js").is_file());

  // Also verify `plugins/` plural directory is scanned uniformly with `kind` / `philia.yml`
  let plural_rs = ws_root.join("plugins/extra-rs");
  std::fs::create_dir_all(plural_rs.join("src")).unwrap();
  std::fs::write(
    plural_rs.join("Cargo.toml"),
    r#"[package]
name = "extra-rs"
version = "0.1.0"
edition = "2024"

[package.metadata.philia]
kind = "Impl"
description = "Plural dir Rust Impl"
"#,
  )
  .unwrap();
  std::fs::write(plural_rs.join("src/main.rs"), "fn main() {}\n").unwrap();

  let discovered = discover_workspace_plugins(&ws_root);
  assert_eq!(discovered.len(), 3);
  assert!(discovered.iter().any(|p| p.dir_name == "rust-greeter"
    && p.runtime == PluginRuntime::Rust
    && p.supports_kind(ProjectKind::App)));
  assert!(discovered.iter().any(|p| p.dir_name == "extra-rs"
    && p.runtime == PluginRuntime::Rust
    && p.supports_kind(ProjectKind::Impl)));
  assert!(discovered.iter().any(|p| p.dir_name == "ts-sample"
    && p.runtime == PluginRuntime::TypeScript
    && p.supports_kind(ProjectKind::App)));

  // Create, edit/validate, and remove a Rust plugin project instance under `Project/App/`
  let rpc_cfg = ConfigBuilder::philia_ws_client("ws://127.0.0.1:2536").unwrap();
  let project_root = ws_root.join("Project");
  let created_dir = create_plugin_project_instance(
    &project_root,
    &rust_plugin,
    "GreeterInstance",
    ProjectKind::App,
    rpc_cfg,
  )
  .unwrap();
  assert!(created_dir.join("config.yml").is_file());
  let parsed_cfg: PluginProjectConfig =
    serde_yaml_ng::from_str(&std::fs::read_to_string(created_dir.join("config.yml")).unwrap())
      .unwrap();
  assert_eq!(parsed_cfg.plugin.as_deref(), Some("rust-greeter"));

  let edited_yaml = r#"id: GreeterInstance
name: GreeterInstance
plugin: rust-greeter
command:
  prefix: "!"
  split: " "
philia:
  name: Philia
  type: WebSocket
  role: Client
  path:
    - ws://127.0.0.1:2536
"#;
  write_validated_project_yaml(&created_dir, edited_yaml).unwrap();
  assert!(write_validated_project_yaml(&created_dir, "not: valid: philia").is_err());

  remove_project_instance(&created_dir).unwrap();
  assert!(!created_dir.exists());
  remove_workspace_plugin(&rust_plugin).unwrap();
  assert!(!rust_plugin.dir.exists());

  let _ = std::fs::remove_dir_all(&ws_root);
}

#[test]
fn test_cross_platform_socket_shorthand_manifest_compat_and_ansi_stripping() {
  use philia_project::{
    LoggerLevel, PluginBuildStatus, discover_workspace_plugins, executable_filename,
    resolve_client_socket_entry, resolve_rust_plugin_binary, strip_ansi_escapes,
  };

  // 1. ANSI CSI & OSC stripping
  let colored = "\x1b[2m2026-12-25T00:00:00Z\x1b[0m \x1b[32m INFO\x1b[0m bot: ready\r";
  assert_eq!(
    strip_ansi_escapes(colored),
    "2026-12-25T00:00:00Z  INFO bot: ready"
  );
  let osc = "\x1b]0;Window Title\x07[WARN] disk high";
  assert_eq!(strip_ansi_escapes(osc), "[WARN] disk high");
  let _ = LoggerLevel::WARN;

  // 2. executable_filename idempotence
  let exe1 = executable_filename("my-plugin");
  assert_eq!(executable_filename(&exe1), exe1);
  if cfg!(windows) {
    assert_eq!(executable_filename("MY-PLUGIN.EXE"), "MY-PLUGIN.EXE");
  }

  // 3. Peer `Impl\CustomBot` backslash shorthand & custom server `philia.path` resolution
  let ws = std::env::temp_dir().join(format!("philia-xplat-{}", philia_util::new_ulid()));
  let impl_dir = ws.join("Project/Impl/CustomBot");
  let app_dir = ws.join("Project/App/MyApp");
  std::fs::create_dir_all(&impl_dir).unwrap();
  std::fs::create_dir_all(&app_dir).unwrap();
  std::fs::write(
    impl_dir.join("config.yml"),
    "id: i1\nname: Milky\nserver: http://127.0.0.1:3000\nphilia:\n  name: Philia\n  type: Socket\n  role: Server\n  path: CustomSock\n",
  )
  .unwrap();

  let resolved_win_sep = resolve_client_socket_entry(r"Impl\CustomBot", "Philia", Some(&app_dir));
  assert!(
    resolved_win_sep.ends_with("CustomSock"),
    "expected custom server socket path, got {resolved_win_sep}"
  );

  // 4. `type = "both"` and `philia.json` manifest discovery + binary discovery
  let plug_dir = ws.join("plugin/dual-plugin");
  std::fs::create_dir_all(plug_dir.join("bin")).unwrap();
  std::fs::write(
    plug_dir.join("Cargo.toml"),
    "[package]\nname = \"dual_plugin\"\nversion = \"0.2.0\"\nedition = \"2024\"\n",
  )
  .unwrap();
  std::fs::write(
    plug_dir.join("philia.json"),
    r#"{"type":"both","desc":"Dual role plugin","args":["run","{dir}"]}"#,
  )
  .unwrap();
  let prebuilt_bin = plug_dir
    .join("bin")
    .join(executable_filename("dual-plugin"));
  std::fs::write(&prebuilt_bin, b"stub").unwrap();

  let (bin_found, status) = resolve_rust_plugin_binary(&plug_dir, "dual_plugin");
  assert_eq!(status, PluginBuildStatus::Prebuilt);
  assert_eq!(bin_found.as_deref(), Some(prebuilt_bin.as_path()));

  let list = discover_workspace_plugins(&ws);
  assert_eq!(list.len(), 1);
  assert!(list[0].supports_kind(ProjectKind::App));
  assert!(list[0].supports_kind(ProjectKind::Impl));
  assert_eq!(list[0].description, "Dual role plugin");
  assert_eq!(list[0].default_args, vec!["run", "{dir}"]);

  let _ = std::fs::remove_dir_all(&ws);
}

#[test]
fn atomic_config_write_and_contained_dir_removal_guards() {
  use philia_project::{remove_contained_dir, write_validated_project_yaml};

  let base = std::env::temp_dir().join(format!(
    "philia-rs-host-sec-{}-{}",
    std::process::id(),
    std::time::SystemTime::now()
      .duration_since(std::time::UNIX_EPOCH)
      .unwrap()
      .as_nanos()
  ));
  let parent = base.join("projects");
  let child = parent.join("app-one");
  let outside = base.join("outside");
  std::fs::create_dir_all(&child).unwrap();
  std::fs::create_dir_all(&outside).unwrap();

  let yaml = "philia:\n  name: Philia\n  type: WebSocket\n  role: Client\n  path:\n    - ws://127.0.0.1:8080\n";
  let written = write_validated_project_yaml(&child, yaml).unwrap();
  assert_eq!(std::fs::read_to_string(&written).unwrap(), yaml);
  #[cfg(unix)]
  {
    use std::os::unix::fs::PermissionsExt;
    let mode = std::fs::metadata(&written).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o600, "expected 0600 mode on written config.yml");
  }
  let entries: Vec<_> = std::fs::read_dir(&child)
    .unwrap()
    .filter_map(|e| e.ok())
    .map(|e| e.file_name().to_string_lossy().into_owned())
    .collect();
  assert!(
    entries.iter().all(|n| !n.contains(".tmp-")),
    "unexpected leftover temp file: {entries:?}"
  );

  // Parent escape must be refused
  assert!(remove_contained_dir(&parent, &outside).is_err());
  assert!(outside.exists());

  // Removing parent itself must be refused
  assert!(remove_contained_dir(&parent, &parent).is_err());
  assert!(parent.exists());

  // Symlink target must be refused
  #[cfg(unix)]
  {
    let link = parent.join("sym-escape");
    std::os::unix::fs::symlink(&outside, &link).unwrap();
    assert!(remove_contained_dir(&parent, &link).is_err());
    assert!(outside.exists());
    assert!(link.symlink_metadata().is_ok());
    std::fs::remove_file(&link).unwrap();
  }

  // Legitimate direct child directory is removed cleanly
  remove_contained_dir(&parent, &child).unwrap();
  assert!(!child.exists());

  let _ = std::fs::remove_dir_all(&base);
}
