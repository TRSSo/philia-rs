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
        ConfigBuilder::parse_socket_paths("  tcp://1.2.3.4:55 , , file:///x.sock , /y.sock  ")
            .unwrap();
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

    let ok_app = ConfigBuilder::onebot_v11_app(
        "ob-app",
        OneBotv11ServerConfig {
            server_type: OneBotv11ServerType::WsReverse,
            path: ServerPath::Port(8080),
        },
        philia.clone(),
    );
    assert!(ok_app.is_ok());

    let bad_app = ConfigBuilder::onebot_v11_app(
        "ob-app",
        OneBotv11ServerConfig {
            server_type: OneBotv11ServerType::WsReverse,
            path: ServerPath::Port(0),
        },
        philia,
    );
    assert!(bad_app.is_err());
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
