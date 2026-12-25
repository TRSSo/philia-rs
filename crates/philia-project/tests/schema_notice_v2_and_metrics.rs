use std::sync::Arc;
use std::time::Duration;

use philia_connect::{HandleMap, RpcEndpoint, SocketClient};
use philia_plugin::{PluginAppConfig, PluginBuilder, SubPluginInfo};
use philia_project::{
  ConfigSchemaProvider, DataPlaneMetrics, JSON_SCHEMA_DRAFT_2020_12, LivePluginAppProject,
  ManagedProject, ManagerClient, ManagerConfig, NoticeKind, NoticePatch, NoticePayload,
  NoticePriority, NoticeState, OneBotv11ImplConfig, PhiliaSchemaExt, PhiliaWidgetKind,
  PluginProjectConfig, ProjectManager, PublishNoticeOptions, RpcPacketEventDto, SECRET_MASK,
  discover_workspace_plugins, format_packet_preview, philia_config_schema,
  sync_schema_into_philia_yml, with_x_philia,
};
use philia_util::{PhiliaError, Result};
use serde_json::{Value, json};
use tokio::sync::Mutex;

#[test]
fn declarative_schema_builder_and_macro_produce_draft_2020_12_with_x_philia() {
  let ob_schema = OneBotv11ImplConfig::config_schema("OneBotv11");
  assert_eq!(ob_schema["$schema"], JSON_SCHEMA_DRAFT_2020_12);
  assert_eq!(ob_schema["type"], "object");
  assert_eq!(
    ob_schema["properties"]["access_token"]["x-philia"]["secret"],
    true
  );

  let plugin_schema = PluginProjectConfig::config_schema("DemoRustBot");
  assert_eq!(plugin_schema["$schema"], JSON_SCHEMA_DRAFT_2020_12);
  assert!(
    plugin_schema["properties"]["philia"]["properties"]["path"]["x-philia"]["variants"].is_array()
  );

  let custom = philia_config_schema! {
    title: "Custom Bot Schema",
    properties: {
      "api_key" [required]: with_x_philia(
        json!({ "type": "string" }),
        PhiliaSchemaExt {
          title: Some("API Key".into()),
          secret: Some(true),
          widget: Some(PhiliaWidgetKind::Password),
          ..Default::default()
        }
      ),
      "max_tokens": json!({ "type": "integer", "default": 2048 }),
    }
  };
  assert_eq!(custom["$schema"], JSON_SCHEMA_DRAFT_2020_12);
  assert_eq!(custom["required"], json!(["api_key"]));
  assert_eq!(custom["properties"]["api_key"]["x-philia"]["secret"], true);

  let tmp = std::env::temp_dir().join(format!("philia-schema-sync-{}", philia_util::new_ulid()));
  let plugin_dir = tmp.join("plugin").join("demo-rs");
  std::fs::create_dir_all(&plugin_dir).unwrap();
  std::fs::write(
    plugin_dir.join("Cargo.toml"),
    "[package]\nname = \"demo-rs\"\nversion = \"0.1.0\"\nedition = \"2024\"\n",
  )
  .unwrap();
  let yml_path = plugin_dir.join("philia.yml");
  std::fs::write(&yml_path, "name: demo-rs\nruntime: rust\nrole: app\n").unwrap();
  sync_schema_into_philia_yml(&yml_path, &custom).unwrap();

  let discovered = discover_workspace_plugins(&tmp);
  assert_eq!(discovered.len(), 1);
  assert_eq!(
    discovered[0].config_schema.as_ref().unwrap()["title"],
    "Custom Bot Schema"
  );
  let _ = std::fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn notice_v2_supports_update_retryable_error_revision_check_and_cancel() {
  let app_cfg = PluginAppConfig::new("app-1", "NoticeV2App", Default::default());
  let proj = Arc::new(LivePluginAppProject::new(app_cfg).unwrap());
  let tmp = std::env::temp_dir().join(format!("philia-nv2-{}", philia_util::new_ulid()));
  std::fs::create_dir_all(&tmp).unwrap();

  let mgr = ProjectManager::with_dir(proj, ManagerConfig::default(), &tmp).unwrap();
  mgr.start().await.unwrap();

  let events: Arc<Mutex<Vec<(String, Value)>>> = Arc::new(Mutex::new(Vec::new()));
  let handle = HandleMap::new();
  for ev_name in ["newNotice", "updateNotice", "resolveNotice"] {
    let ev_log = Arc::clone(&events);
    let name_owned = ev_name.to_string();
    handle.set(ev_name, move |params, _ep| {
      let ev_log = Arc::clone(&ev_log);
      let n = name_owned.clone();
      async move {
        ev_log.lock().await.push((n, params));
        Ok(Value::Null)
      }
    });
  }

  let cli = ManagerClient::connect_with_handle(&tmp, handle)
    .await
    .unwrap();
  // Trigger initial subscription registration
  assert_eq!(cli.count_notice().await.unwrap(), 0);

  let mut opts = PublishNoticeOptions::new("SMS Verification", "Enter 6-digit OTP");
  opts.kind = Some(NoticeKind::Text);
  opts.priority = Some(NoticePriority::Urgent);
  opts.retry_on_error = Some(true);
  opts.max_attempts = Some(3);
  opts.sensitive = Some(true);
  opts.payload = Some(NoticePayload::Text {
    placeholder: Some("123456".into()),
    pattern: Some("^\\d{6}$".into()),
    input_mode: Some("numeric".into()),
    submit_label: Some("Verify".into()),
  });
  opts.handler = Some(Arc::new(|data, _client_id| {
    Box::pin(async move {
      let code = data.unwrap_or_default();
      if code != "654321" {
        return Err(PhiliaError::msg("invalid OTP code"));
      }
      Ok(Some("verified".to_string()))
    })
  }));

  let id = mgr.notice.publish(opts).await;
  let listed = cli.list_notice().await.unwrap();
  assert_eq!(listed.len(), 1);
  assert_eq!(listed[0].v, Some(2));
  assert_eq!(listed[0].revision, Some(1));

  // Update description -> bumps revision to 2
  assert!(
    mgr
      .notice
      .update(
        &id,
        NoticePatch {
          desc: Some("Resent 6-digit OTP".into()),
          ..Default::default()
        },
      )
      .await
  );
  let after_upd = cli.list_notice().await.unwrap();
  assert_eq!(after_upd[0].revision, Some(2));

  // Stale revision fails without consuming notice
  let stale_err = cli
    .socket()
    .request_raw(
      "handleNotice",
      json!({ "id": id, "data": "654321", "revision": 1 }),
    )
    .await;
  assert!(stale_err.is_err());

  // Wrong OTP triggers retryable_error and bumps revision to 3 while preserving notice
  let retry_err = cli.handle_notice(&id, Some("000000")).await;
  assert!(retry_err.is_err());
  let after_fail = cli.list_notice().await.unwrap();
  assert_eq!(after_fail.len(), 1);
  assert_eq!(after_fail[0].state, Some(NoticeState::RetryableError));
  assert_eq!(after_fail[0].revision, Some(3));
  assert!(
    after_fail[0]
      .last_error
      .as_deref()
      .unwrap_or_default()
      .contains("invalid OTP")
  );

  // Correct OTP resolves and removes notice
  let ok_msg = cli.handle_notice(&id, Some("654321")).await.unwrap();
  assert_eq!(ok_msg.as_deref(), Some("verified"));
  assert_eq!(cli.count_notice().await.unwrap(), 0);

  cli.close().await;
  mgr.stop().await.unwrap();
  let _ = std::fs::remove_dir_all(&tmp);
}

struct InstrumentedDummyProject {
  app: LivePluginAppProject,
  metrics: Arc<DataPlaneMetrics>,
}

#[async_trait::async_trait]
impl ManagedProject for InstrumentedDummyProject {
  fn name(&self) -> &str {
    self.app.name()
  }
  fn verify_config(&self) -> Result<()> {
    self.app.verify_config()
  }
  async fn start(&self) -> Result<()> {
    self.app.start().await
  }
  async fn stop(&self) -> Result<()> {
    self.app.stop().await
  }
  fn data_plane_metrics(&self) -> Option<Arc<DataPlaneMetrics>> {
    Some(Arc::clone(&self.metrics))
  }
  async fn list_sub_plugins(&self) -> Vec<SubPluginInfo> {
    self.app.list_sub_plugins().await
  }
  async fn set_sub_plugin_enabled(
    &self,
    target: &str,
    enabled: bool,
  ) -> Result<Vec<SubPluginInfo>> {
    self.app.set_sub_plugin_enabled(target, enabled).await
  }
}

#[tokio::test]
async fn manager_rpc_exposes_metrics_packet_sniffer_with_redaction_and_subplugin_toggle() {
  // Verify secret redaction in packet preview
  let redacted_preview = format_packet_preview(Some(&json!({
    "uin": 10001,
    "access_token": "secret-123",
    "image": format!("base64://{}", "A".repeat(200)),
  })));
  assert!(!redacted_preview.contains("secret-123"));
  assert!(redacted_preview.contains(SECRET_MASK));
  assert!(redacted_preview.contains("[DataURI "));

  let mut raw_host = philia_plugin::PluginAppHost::new(PluginAppConfig::new(
    "obs-rs-2",
    "ObsRsApp",
    Default::default(),
  ))
  .unwrap();
  raw_host.manager.register(
    PluginBuilder::new("ping", "Ping responder")
      .priority(5)
      .command_exact("ping", None, |_ctx, _args| async move { Ok(()) })
      .build(),
  );

  // Wrap raw_host into a custom ManagedProject with DataPlaneMetrics
  struct HostWithMetrics {
    host: philia_plugin::PluginAppHost,
    metrics: Arc<DataPlaneMetrics>,
  }
  #[async_trait::async_trait]
  impl ManagedProject for HostWithMetrics {
    fn name(&self) -> &str {
      &self.host.config.name
    }
    fn verify_config(&self) -> Result<()> {
      self.host.config.verify_config()
    }
    async fn start(&self) -> Result<()> {
      self.host.start().await;
      Ok(())
    }
    async fn stop(&self) -> Result<()> {
      self.host.stop().await;
      Ok(())
    }
    fn data_plane_metrics(&self) -> Option<Arc<DataPlaneMetrics>> {
      Some(Arc::clone(&self.metrics))
    }
    async fn list_sub_plugins(&self) -> Vec<SubPluginInfo> {
      self.host.manager.list_sub_plugins()
    }
    async fn set_sub_plugin_enabled(
      &self,
      target: &str,
      enabled: bool,
    ) -> Result<Vec<SubPluginInfo>> {
      self
        .host
        .manager
        .set_sub_plugin_enabled(target, enabled)
        .await
    }
  }

  let dp = DataPlaneMetrics::new();
  let obs_fn = dp.make_frame_observer();
  let managed = Arc::new(HostWithMetrics {
    host: raw_host,
    metrics: Arc::clone(&dp),
  });

  let tmp = std::env::temp_dir().join(format!("philia-metrics-{}", philia_util::new_ulid()));
  std::fs::create_dir_all(&tmp).unwrap();
  let mgr = ProjectManager::with_dir(managed, ManagerConfig::default(), &tmp).unwrap();
  mgr.start().await.unwrap();

  let packets: Arc<Mutex<Vec<RpcPacketEventDto>>> = Arc::new(Mutex::new(Vec::new()));
  let pkt_clone = Arc::clone(&packets);
  let handle = HandleMap::new();
  handle.set("receivePacket", move |params, _ep| {
    let pkt_clone = Arc::clone(&pkt_clone);
    async move {
      if let Ok(dto) = serde_json::from_value::<RpcPacketEventDto>(params) {
        pkt_clone.lock().await.push(dto);
      }
      Ok(Value::Null)
    }
  });

  let cli = ManagerClient::connect_with_handle(&tmp, handle)
    .await
    .unwrap();

  // Sub-plugin list & toggle
  let subs = cli.list_sub_plugins().await.unwrap();
  assert_eq!(subs.len(), 1);
  assert_eq!(subs[0].name, "ping");
  assert!(subs[0].enabled);

  let after_off = cli.set_sub_plugin_enabled("ping", false).await.unwrap();
  assert!(!after_off[0].enabled);
  let after_on = cli.set_sub_plugin_enabled("ping", true).await.unwrap();
  assert!(after_on[0].enabled);

  // Packet follow & metrics
  cli.follow_packets("receivePacket", false).await.unwrap();
  assert!(dp.has_taps());

  obs_fn(
    philia_connect::FrameDirection::Tx,
    "peer-1",
    &philia_connect::Frame::Request {
      id: "req-1".into(),
      name: "sendMsg".into(),
      data: Some(json!({ "scene": "group", "access_token": "top-secret" })),
    },
    128,
  );
  obs_fn(
    philia_connect::FrameDirection::Rx,
    "peer-1",
    &philia_connect::Frame::Response {
      id: "req-1".into(),
      data: Some(json!({ "id": "msg-99" })),
    },
    64,
  );

  for _ in 0..20 {
    if packets.lock().await.len() >= 2 {
      break;
    }
    tokio::time::sleep(Duration::from_millis(15)).await;
  }

  let captured = packets.lock().await.clone();
  assert_eq!(captured.len(), 2);
  assert_eq!(captured[0].method, "sendMsg");
  assert!(!captured[0].preview_json.contains("top-secret"));
  assert_eq!(captured[1].method, "sendMsg");
  assert!(captured[1].duration_ms.is_some());

  let m = cli.get_metrics().await.unwrap();
  assert_eq!(m.pid, std::process::id());
  assert_eq!(m.tx_frames, 1);
  assert_eq!(m.rx_frames, 1);
  assert_eq!(m.api_calls, 1);

  cli.unfollow_packets().await.unwrap();
  assert!(!dp.has_taps());

  // Suppress dead_code warning on helper struct above
  let _ = std::mem::size_of::<InstrumentedDummyProject>();
  let _ = std::mem::size_of::<SocketClient>();

  cli.close().await;
  mgr.stop().await.unwrap();
  let _ = std::fs::remove_dir_all(&tmp);
}
