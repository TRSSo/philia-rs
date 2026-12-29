#![allow(clippy::type_complexity)]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use philia_plugin::{
  BaseContext, CommandConfig, CommandMatcher, HookOptions, HookRegistry, Plugin, PluginAppConfig,
  PluginAppHost, PluginBuilder, PluginContext, PluginManager, extract_text_message,
};
use philia_protocol::types::{
  GroupInfo, MessageSegment, PhiliaApi, PhiliaEvent, SelfInfo, SendMsgResponse, UserInfo,
};
use philia_util::{PhiliaError, Result};
use regex::Regex;
use tokio::sync::Mutex;

#[derive(Default)]
struct MockApi {
  sent: Mutex<Vec<(String, String, Vec<MessageSegment>)>>,
  requests: Mutex<Vec<(String, bool, Option<String>, bool)>>,
}

#[async_trait]
impl PhiliaApi for MockApi {
  async fn send_msg(
    &self,
    scene: &str,
    id: &str,
    data: Vec<MessageSegment>,
  ) -> Result<SendMsgResponse> {
    self
      .sent
      .lock()
      .await
      .push((scene.to_string(), id.to_string(), data));
    Ok(SendMsgResponse {
      id: "msg-1".to_string(),
      time: 1000,
      file_id: None,
      raw: None,
    })
  }

  async fn set_request(
    &self,
    id: &str,
    result: bool,
    reason: Option<&str>,
    block: bool,
  ) -> Result<()> {
    self.requests.lock().await.push((
      id.to_string(),
      result,
      reason.map(ToString::to_string),
      block,
    ));
    Ok(())
  }
}

fn make_event(
  event_type: &str,
  scene: &str,
  uid: &str,
  gid: Option<&str>,
  text: &str,
) -> PhiliaEvent {
  PhiliaEvent {
    id: "ev-1".to_string(),
    event_type: event_type.to_string(),
    scene: scene.to_string(),
    time: 1000,
    user: UserInfo {
      id: uid.to_string(),
      name: "Alice".to_string(),
      ..Default::default()
    },
    member: None,
    group: gid.map(|g| GroupInfo {
      id: g.to_string(),
      name: "Group".to_string(),
      ..Default::default()
    }),
    message: Some(vec![MessageSegment::text(text)]),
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
  }
}

fn make_self() -> SelfInfo {
  SelfInfo {
    id: "bot-1".to_string(),
    name: "Bot".to_string(),
    ..Default::default()
  }
}

#[tokio::test]
async fn test_reply_routes_group_message_to_group() {
  let api = Arc::new(MockApi::default());
  let hooks = HookRegistry::new();
  let ev = make_event("message", "group", "u1", Some("g42"), "hi");
  let ctx = PluginContext::new(ev, "test", make_self(), api.clone(), hooks);

  ctx.reply(vec![MessageSegment::text("pong")]).await.unwrap();
  let sent = api.sent.lock().await;
  assert_eq!(sent.len(), 1);
  assert_eq!(sent[0].0, "group");
  assert_eq!(sent[0].1, "g42");
}

#[tokio::test]
async fn test_reply_routes_private_message_to_user() {
  let api = Arc::new(MockApi::default());
  let hooks = HookRegistry::new();
  let ev = make_event("message", "user", "u1", None, "hi");
  let ctx = PluginContext::new(ev, "test", make_self(), api.clone(), hooks);

  ctx
    .reply(vec![MessageSegment::text("hello")])
    .await
    .unwrap();
  let sent = api.sent.lock().await;
  assert_eq!(sent.len(), 1);
  assert_eq!(sent[0].0, "user");
  assert_eq!(sent[0].1, "u1");
}

#[tokio::test]
async fn test_reply_routes_group_invite_to_user() {
  let api = Arc::new(MockApi::default());
  let hooks = HookRegistry::new();
  let ev = make_event("request", "group_invite", "u9", Some("g42"), "");
  let ctx = PluginContext::new(ev, "test", make_self(), api.clone(), hooks);

  ctx
    .reply(vec![MessageSegment::text("noted")])
    .await
    .unwrap();
  let sent = api.sent.lock().await;
  assert_eq!(sent.len(), 1);
  assert_eq!(sent[0].0, "user");
  assert_eq!(sent[0].1, "u9");
}

#[tokio::test]
async fn test_reply_routes_empty_group_id_to_user() {
  let api = Arc::new(MockApi::default());
  let hooks = HookRegistry::new();
  let ev = make_event("message", "group", "u7", Some(""), "hi");
  let ctx = PluginContext::new(ev, "test", make_self(), api.clone(), hooks);

  ctx
    .reply(vec![MessageSegment::text("fallback")])
    .await
    .unwrap();
  let sent = api.sent.lock().await;
  assert_eq!(sent.len(), 1);
  assert_eq!(sent[0].0, "user");
  assert_eq!(sent[0].1, "u7");
}

#[tokio::test]
async fn test_approve_request_succeeds_for_request_event() {
  let api = Arc::new(MockApi::default());
  let hooks = HookRegistry::new();
  let ev = make_event("request", "friend", "u2", None, "");
  let ctx = PluginContext::new(ev, "test", make_self(), api.clone(), hooks);

  ctx
    .approve_request(true, Some("welcome"), false)
    .await
    .unwrap();
  let reqs = api.requests.lock().await;
  assert_eq!(reqs.len(), 1);
  assert_eq!(
    reqs[0],
    ("ev-1".to_string(), true, Some("welcome".to_string()), false)
  );
}

#[tokio::test]
async fn test_approve_request_errors_on_non_request_event() {
  let api = Arc::new(MockApi::default());
  let hooks = HookRegistry::new();
  let ev = make_event("message", "user", "u2", None, "hi");
  let ctx = PluginContext::new(ev, "test", make_self(), api, hooks);

  let err = ctx.approve_request(true, None, false).await.unwrap_err();
  assert!(err.message.contains("non-request"));
}

#[tokio::test]
async fn test_extract_text_message_ignores_non_text_segments() {
  let mut ev = make_event("message", "group", "u1", Some("g1"), "");
  ev.message = Some(vec![
    MessageSegment::mention_user("bot-1", None),
    MessageSegment::text("/echo "),
    MessageSegment::reply("m1", None),
    MessageSegment::text("hello"),
  ]);
  assert_eq!(extract_text_message(&ev), "/echo hello");
}

#[tokio::test]
async fn test_command_exact_multi_and_regex() {
  let cfg = PluginAppConfig::new("a1", "TestApp", CommandConfig::default());
  let mut host = PluginAppHost::new(cfg).unwrap();
  let calls = Arc::new(Mutex::new(Vec::<String>::new()));

  let c1 = Arc::clone(&calls);
  let c2 = Arc::clone(&calls);
  let c3 = Arc::clone(&calls);

  let plugin = PluginBuilder::new("cmds", "command tests")
    .command_exact("ping", None, move |_ctx, args| {
      let c1 = Arc::clone(&c1);
      async move {
        c1.lock().await.push(format!("exact:{args}"));
        Ok(())
      }
    })
    .command_multi(
      vec!["say".into(), "echo".into()],
      None,
      move |_ctx, cmd, args| {
        let c2 = Arc::clone(&c2);
        async move {
          c2.lock().await.push(format!("multi:{cmd}:{args}"));
          Ok(())
        }
      },
    )
    .command_regex(
      Regex::new(r"^roll (\d+)d(\d+)$").unwrap(),
      None,
      move |_ctx, caps| {
        let c3 = Arc::clone(&c3);
        async move {
          c3.lock().await.push(format!(
            "regex:{}:{}",
            caps[1].as_deref().unwrap_or(""),
            caps[2].as_deref().unwrap_or("")
          ));
          Ok(())
        }
      },
    )
    .build();

  host.manager.register(plugin);
  let api = Arc::new(MockApi::default());
  host.connect_client("c1", api, make_self()).await;

  assert!(
    host
      .dispatch_event(
        "c1",
        make_event("message", "group", "u1", Some("g1"), "/ping 123")
      )
      .await
  );
  assert!(
    host
      .dispatch_event(
        "c1",
        make_event("message", "group", "u1", Some("g1"), "/echo world")
      )
      .await
  );
  assert!(
    host
      .dispatch_event(
        "c1",
        make_event("message", "group", "u1", Some("g1"), "/roll 2d6")
      )
      .await
  );
  assert!(
    !host
      .dispatch_event(
        "c1",
        make_event("message", "group", "u1", Some("g1"), "no prefix")
      )
      .await
  );

  let out = calls.lock().await.clone();
  assert_eq!(out, vec!["exact:123", "multi:echo:world", "regex:2:6"]);
}

#[tokio::test]
async fn test_command_handler_error_and_panic_are_isolated() {
  let cfg = PluginAppConfig::new("a1", "TestApp", CommandConfig::default());
  let mut host = PluginAppHost::new(cfg).unwrap();
  let ok_ran = Arc::new(AtomicBool::new(false));
  let ok_flag = Arc::clone(&ok_ran);

  let plugin = PluginBuilder::new("iso", "isolation")
    .command_exact("err", None, |_ctx, _| async {
      Err(PhiliaError::msg("boom"))
    })
    .command_exact("panic", None, |_ctx, _| async {
      panic!("handler panic");
    })
    .command_exact("ok", None, move |_ctx, _| {
      let ok_flag = Arc::clone(&ok_flag);
      async move {
        ok_flag.store(true, Ordering::SeqCst);
        Ok(())
      }
    })
    .build();

  host.manager.register(plugin);
  host
    .connect_client("c1", Arc::new(MockApi::default()), make_self())
    .await;

  assert!(
    host
      .dispatch_event("c1", make_event("message", "user", "u1", None, "/err "))
      .await
  );
  assert!(
    host
      .dispatch_event("c1", make_event("message", "user", "u1", None, "/panic "))
      .await
  );
  assert!(
    host
      .dispatch_event("c1", make_event("message", "user", "u1", None, "/ok "))
      .await
  );
  assert!(ok_ran.load(Ordering::SeqCst));
}

#[tokio::test]
async fn test_middleware_order_and_short_circuit() {
  let cfg = PluginAppConfig::new("a1", "TestApp", CommandConfig::default());
  let mut host = PluginAppHost::new(cfg).unwrap();
  let trace = Arc::new(Mutex::new(Vec::<String>::new()));

  let t1 = Arc::clone(&trace);
  let t2 = Arc::clone(&trace);
  let t3 = Arc::clone(&trace);

  let p = PluginBuilder::new("mw", "middleware")
    .use_middleware(10, "message", None, move |_ctx, next| {
      let t1 = Arc::clone(&t1);
      async move {
        t1.lock().await.push("before-10".into());
        let res = next().await?;
        t1.lock().await.push("after-10".into());
        Ok(res)
      }
    })
    .use_middleware(5, "message", None, move |_ctx, next| {
      let t2 = Arc::clone(&t2);
      async move {
        t2.lock().await.push("before-5".into());
        let res = next().await?;
        t2.lock().await.push("after-5".into());
        Ok(res)
      }
    })
    .on_event("message", None, move |_ctx| {
      let t3 = Arc::clone(&t3);
      async move {
        t3.lock().await.push("event".into());
        Ok(())
      }
    })
    .build();

  host.manager.register(p);
  host
    .connect_client("c1", Arc::new(MockApi::default()), make_self())
    .await;

  assert!(
    host
      .dispatch_event("c1", make_event("message", "user", "u1", None, "hello"))
      .await
  );
  assert_eq!(
    *trace.lock().await,
    vec!["before-5", "before-10", "event", "after-10", "after-5"]
  );

  // Short-circuit middleware stops chain before event handler runs.
  let cfg2 = PluginAppConfig::new("a2", "Short", CommandConfig::default());
  let mut host2 = PluginAppHost::new(cfg2).unwrap();
  let event_called = Arc::new(AtomicBool::new(false));
  let ec = Arc::clone(&event_called);
  let p2 = PluginBuilder::new("sc", "short circuit")
    .use_middleware(1, "message", None, |_ctx, _next| async { Ok(true) })
    .on_event("message", None, move |_ctx| {
      let ec = Arc::clone(&ec);
      async move {
        ec.store(true, Ordering::SeqCst);
        Ok(())
      }
    })
    .build();
  host2.manager.register(p2);
  host2
    .connect_client("c1", Arc::new(MockApi::default()), make_self())
    .await;
  assert!(
    host2
      .dispatch_event("c1", make_event("message", "user", "u1", None, "hi"))
      .await
  );
  assert!(!event_called.load(Ordering::SeqCst));
}

#[tokio::test]
async fn test_middleware_duplicate_next_call_is_rejected_and_isolated() {
  let cfg = PluginAppConfig::new("a1", "DupNext", CommandConfig::default());
  let mut host = PluginAppHost::new(cfg).unwrap();
  let dup_err = Arc::new(AtomicBool::new(false));
  let dup_flag = Arc::clone(&dup_err);

  let p = PluginBuilder::new("dup", "dup next")
    .use_middleware(1, "message", None, move |_ctx, next| {
      let dup_flag = Arc::clone(&dup_flag);
      async move {
        let first = next().await?;
        let second = next().await;
        if second.is_err() {
          dup_flag.store(true, Ordering::SeqCst);
        }
        second.map(|_| first)
      }
    })
    .build();

  host.manager.register(p);
  host
    .connect_client("c1", Arc::new(MockApi::default()), make_self())
    .await;

  let handled = host
    .dispatch_event("c1", make_event("message", "user", "u1", None, "hi"))
    .await;
  assert!(handled);
  assert!(dup_err.load(Ordering::SeqCst));
}

#[tokio::test]
async fn test_hook_set_passthrough_and_cancel() {
  let cfg = PluginAppConfig::new("a1", "Hook", CommandConfig::default());
  let mut host = PluginAppHost::new(cfg).unwrap();
  let seen = Arc::new(AtomicUsize::new(0));
  let s1 = Arc::clone(&seen);
  let event_seen = Arc::new(AtomicUsize::new(0));
  let e1 = Arc::clone(&event_seen);

  host.manager.register(
    PluginBuilder::new("ev", "ev")
      .on_event("message", None, move |_ctx| {
        let e1 = Arc::clone(&e1);
        async move {
          e1.fetch_add(1, Ordering::SeqCst);
          Ok(())
        }
      })
      .build(),
  );
  host
    .connect_client("c1", Arc::new(MockApi::default()), make_self())
    .await;

  let opts = HookOptions::new("message").with_uid("u1");
  let handle = host
    .dispatcher
    .hooks
    .set(
      opts,
      "hook-plugin",
      Arc::new(move |_ctx| {
        let s1 = Arc::clone(&s1);
        Box::pin(async move {
          s1.fetch_add(1, Ordering::SeqCst);
          Ok(false) // pass through
        })
      }),
    )
    .await;

  host
    .dispatch_event("c1", make_event("message", "user", "u1", None, "hi"))
    .await;
  assert_eq!(seen.load(Ordering::SeqCst), 1);
  assert_eq!(event_seen.load(Ordering::SeqCst), 1);

  assert!(handle.cancel().await);
  host
    .dispatch_event("c1", make_event("message", "user", "u1", None, "hi"))
    .await;
  assert_eq!(seen.load(Ordering::SeqCst), 1);
  assert_eq!(event_seen.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn test_hook_once_intercepts_and_autoremoves() {
  let cfg = PluginAppConfig::new("a1", "HookOnce", CommandConfig::default());
  let mut host = PluginAppHost::new(cfg).unwrap();
  let count = Arc::new(AtomicUsize::new(0));
  let c1 = Arc::clone(&count);
  let ev_count = Arc::new(AtomicUsize::new(0));
  let e1 = Arc::clone(&ev_count);

  host.manager.register(
    PluginBuilder::new("ev", "ev")
      .on_event("message", None, move |_ctx| {
        let e1 = Arc::clone(&e1);
        async move {
          e1.fetch_add(1, Ordering::SeqCst);
          Ok(())
        }
      })
      .build(),
  );
  host
    .connect_client("c1", Arc::new(MockApi::default()), make_self())
    .await;

  host
    .dispatcher
    .hooks
    .once(
      HookOptions::new("message").with_uid("u1"),
      "once-p",
      Arc::new(move |_ctx| {
        let c1 = Arc::clone(&c1);
        Box::pin(async move {
          c1.fetch_add(1, Ordering::SeqCst);
          Ok(true) // intercept
        })
      }),
    )
    .await;

  host
    .dispatch_event("c1", make_event("message", "user", "u1", None, "1"))
    .await;
  host
    .dispatch_event("c1", make_event("message", "user", "u1", None, "2"))
    .await;
  assert_eq!(count.load(Ordering::SeqCst), 1);
  assert_eq!(ev_count.load(Ordering::SeqCst), 1);
  assert!(host.dispatcher.hooks.is_empty().await);
}

#[tokio::test]
async fn test_hook_wait_resolves_and_times_out_cleanly() {
  let cfg = PluginAppConfig::new("a1", "HookWait", CommandConfig::default());
  let host = Arc::new(PluginAppHost::new(cfg).unwrap());
  host
    .connect_client("c1", Arc::new(MockApi::default()), make_self())
    .await;

  let hooks = Arc::clone(&host.dispatcher.hooks);
  let waiter = tokio::spawn(async move {
    hooks
      .wait_next(
        HookOptions::new("message").with_uid("u42"),
        "waiter",
        Some(Duration::from_secs(2)),
      )
      .await
  });

  let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
  while host.dispatcher.hooks.is_empty().await && tokio::time::Instant::now() < deadline {
    tokio::time::sleep(Duration::from_millis(5)).await;
  }
  host
    .dispatch_event("c1", make_event("message", "user", "u42", None, "answer"))
    .await;

  let ctx = waiter.await.unwrap().unwrap();
  assert_eq!(extract_text_message(&ctx.event), "answer");
  assert!(host.dispatcher.hooks.is_empty().await);

  // Timeout cleans up hook entry.
  let err = host
    .dispatcher
    .hooks
    .wait_next(
      HookOptions::new("message").with_uid("nobody"),
      "waiter",
      Some(Duration::from_millis(30)),
    )
    .await;
  assert!(err.is_err());
  assert!(host.dispatcher.hooks.is_empty().await);
}

#[tokio::test]
async fn test_context_hook_defaults_inherit_event_fields() {
  let api = Arc::new(MockApi::default());
  let hooks = HookRegistry::new();
  let ev = make_event("message", "group", "u5", Some("g9"), "hi");
  let ctx = PluginContext::new(ev, "p", make_self(), api, hooks);

  let defaults = ctx.default_hook_opts();
  assert_eq!(defaults.event_type, "message");
  assert_eq!(defaults.scene.as_deref(), Some("group"));
  assert_eq!(defaults.uid.as_deref(), Some("u5"));
  assert_eq!(defaults.gid.as_deref(), Some("g9"));
}

#[tokio::test]
async fn test_plugin_manager_sorts_by_priority_and_isolates_start_errors() {
  let mut mgr = PluginManager::default();
  let order = Arc::new(Mutex::new(Vec::<String>::new()));

  let o1 = Arc::clone(&order);
  let o2 = Arc::clone(&order);
  let o3 = Arc::clone(&order);

  mgr.register(
    PluginBuilder::new("late", "")
      .priority(10)
      .on_start(move |_| {
        let o1 = Arc::clone(&o1);
        async move {
          o1.lock().await.push("late".into());
          Ok(())
        }
      })
      .build(),
  );
  mgr.register(
    PluginBuilder::new("first", "")
      .priority(-5)
      .on_start(move |_| {
        let o2 = Arc::clone(&o2);
        async move {
          o2.lock().await.push("first".into());
          Err(PhiliaError::msg("start fail"))
        }
      })
      .build(),
  );
  mgr.register(
    PluginBuilder::new("mid", "")
      .priority(0)
      .on_start(move |_| {
        let o3 = Arc::clone(&o3);
        async move {
          o3.lock().await.push("mid".into());
          Ok(())
        }
      })
      .build(),
  );

  assert_eq!(mgr.plugin_names(), vec!["first", "mid", "late"]);
  mgr.exec_start().await;
  assert_eq!(*order.lock().await, vec!["first", "mid", "late"]);
}

#[tokio::test]
async fn test_plugin_manager_schedule_cancels_cleanly_on_stop() {
  let mut mgr = PluginManager::default();
  let ticks = Arc::new(AtomicUsize::new(0));
  let t1 = Arc::clone(&ticks);

  mgr.register(
    PluginBuilder::new("ticker", "")
      .schedule_interval(Duration::from_millis(25), move |_| {
        let t1 = Arc::clone(&t1);
        async move {
          t1.fetch_add(1, Ordering::SeqCst);
          Ok(())
        }
      })
      .build(),
  );

  mgr.exec_start().await;
  assert_eq!(mgr.active_schedule_count().await, 1);
  let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
  while ticks.load(Ordering::SeqCst) == 0 && tokio::time::Instant::now() < deadline {
    tokio::time::sleep(Duration::from_millis(5)).await;
  }
  assert!(ticks.load(Ordering::SeqCst) >= 1);

  mgr.exec_stop().await;
  assert_eq!(mgr.active_schedule_count().await, 0);
  let stopped_at = ticks.load(Ordering::SeqCst);
  tokio::time::sleep(Duration::from_millis(80)).await;
  assert_eq!(ticks.load(Ordering::SeqCst), stopped_at);
}

#[tokio::test]
async fn test_trait_plugin_registration_and_app_config_validation() {
  struct EchoPlugin;
  impl Plugin for EchoPlugin {
    fn name(&self) -> &str {
      "echo-trait"
    }
    fn priority(&self) -> i32 {
      1
    }
    fn configure(&self, builder: PluginBuilder) -> PluginBuilder {
      builder.command(CommandMatcher::Exact("hi".into()), None, |_ctx, _| async {
        Ok(())
      })
    }
  }

  let bad = PluginAppConfig::new(
    "id",
    "bad",
    CommandConfig {
      prefix: "".into(),
      split: " ".into(),
    },
  );
  assert!(bad.verify_config().is_err());

  let good = PluginAppConfig::new("id", "good", CommandConfig::default());
  let mut host = PluginAppHost::new(good).unwrap();
  host.manager.register_trait(&EchoPlugin);
  assert_eq!(host.manager.plugin_names(), vec!["echo-trait"]);

  // Unknown client disconnect is safe.
  assert!(!host.disconnect_client("missing").await);
  let base: BaseContext = host
    .connect_client("c1", Arc::new(MockApi::default()), make_self())
    .await;
  assert_eq!(base.client_id, "c1");
  assert_eq!(host.connected_count().await, 1);
  assert!(host.disconnect_client("c1").await);
  assert_eq!(host.connected_count().await, 0);
}

#[tokio::test]
async fn test_plugin_host_tracks_last_seq_and_deduplicates() {
  let host = PluginAppHost::new(PluginAppConfig::new(
    "dedup-host",
    "DedupHost",
    CommandConfig::default(),
  ))
  .unwrap();
  host
    .connect_client("c-seq", Arc::new(MockApi::default()), make_self())
    .await;

  let mut ev1 = make_event("message", "user", "u1", None, "hi");
  ev1.seq = Some(10);
  assert_eq!(host.last_seq("c-seq").await, None);
  let _ = host.dispatch_event("c-seq", ev1).await;
  assert_eq!(host.last_seq("c-seq").await, Some(10));

  // Duplicate and stale seqs must be ignored (return false) and not move cursor backwards.
  let mut ev_dup = make_event("message", "user", "u1", None, "hi again");
  ev_dup.seq = Some(10);
  assert!(!host.dispatch_event("c-seq", ev_dup).await);
  let mut ev_old = make_event("message", "user", "u1", None, "old");
  ev_old.seq = Some(5);
  assert!(!host.dispatch_event("c-seq", ev_old).await);
  assert_eq!(host.last_seq("c-seq").await, Some(10));

  // Advancing seq updates last_seq.
  let mut ev_new = make_event("message", "user", "u1", None, "new");
  ev_new.seq = Some(11);
  let _ = host.dispatch_event("c-seq", ev_new).await;
  assert_eq!(host.last_seq("c-seq").await, Some(11));
}

#[tokio::test]
async fn kv_store_policy_persistence_and_permissions() {
  use philia_plugin::testing::TestHost;
  use philia_plugin::{CommandMatcher, KvStore, PermissionLevel, PluginBuilder, SubPluginPolicy};
  use philia_protocol::{GroupMemberInfo, MemberRole, MessageSegment};
  use serde_json::json;

  let root = std::env::temp_dir().join(format!(
    "philia-plugin-policy-{}",
    std::time::SystemTime::now()
      .duration_since(std::time::UNIX_EPOCH)
      .unwrap()
      .as_nanos()
  ));
  std::fs::create_dir_all(&root).unwrap();

  // KvStore redb persistence + concurrent same-path handle deduplication
  let kv_file = root.join("kv.redb");
  let kv = KvStore::open(&kv_file);
  assert!(!kv_file.exists());
  assert!(!kv.has("counter"));
  assert!(kv.keys().is_empty());
  kv.set("counter", json!(42)).unwrap();
  kv.set_as("tags", &vec!["alpha", "beta"]).unwrap();
  assert!(kv_file.is_file());
  assert!(kv.has("counter"));
  assert_eq!(kv.keys(), vec!["counter".to_string(), "tags".to_string()]);
  let kv_reloaded = KvStore::open(&kv_file);
  assert_eq!(kv_reloaded.get("counter"), Some(json!(42)));
  assert_eq!(
    kv_reloaded.get_as::<Vec<String>>("tags").unwrap(),
    Some(vec!["alpha".to_string(), "beta".to_string()])
  );
  assert!(kv_reloaded.delete("counter").unwrap());
  assert!(!kv_reloaded.has("counter"));
  assert_eq!(kv_reloaded.get("counter"), None);
  kv_reloaded.clear().unwrap();
  assert!(kv_reloaded.keys().is_empty());
  kv.close();

  // Policy enable_groups / disable_groups (deny overrides allow)
  let p = SubPluginPolicy {
    enabled: true,
    enable_groups: vec!["g1".into(), "g2".into()],
    disable_groups: vec!["g2".into()],
    config: json!({ "mode": "strict" }),
  };
  assert!(p.is_allowed_in_group(Some("g1")));
  assert!(!p.is_allowed_in_group(Some("g2")));
  assert!(!p.is_allowed_in_group(Some("g3")));
  assert!(p.is_allowed_in_group(None));

  // Persist and reload plugins.yml
  let policy_path = root.join("data").join("plugins.yml");
  let mut host = TestHost::new();
  host
    .manager
    .attach_policy_path(policy_path.clone())
    .unwrap();
  host.register(
    PluginBuilder::new("perm-demo", "tests permissions")
      .command_with_permission(
        CommandMatcher::Exact("adminonly".to_string()),
        None,
        PermissionLevel::Admin,
        |ctx, _args| async move {
          ctx.reply(vec![MessageSegment::text("admin-ok")]).await?;
          Ok(())
        },
      )
      .build(),
  );
  host
    .manager
    .set_sub_plugin_enabled("perm-demo", false)
    .await
    .unwrap();
  assert!(policy_path.is_file());

  let host2 = TestHost::new();
  host2.manager.load_policies_from(&policy_path).unwrap();
  let snap = host2.manager.policy_snapshot();
  assert_eq!(snap.get("perm-demo").map(|p| p.enabled), Some(false));

  // PermissionLevel enforcement via TestHost
  let mut th = TestHost::new();
  th.register(
    PluginBuilder::new("gate", "permission gate")
      .command_with_permission(
        CommandMatcher::Exact("secret".to_string()),
        None,
        PermissionLevel::Admin,
        |ctx, _args| async move {
          ctx.reply(vec![MessageSegment::text("granted")]).await?;
          Ok(())
        },
      )
      .build(),
  );

  let member = GroupMemberInfo {
    id: "u1".to_string(),
    name: "Member".to_string(),
    card: String::new(),
    role: Some(MemberRole::Member),
    avatar: None,
    title: None,
    remark: None,
    block: None,
    mute_time: None,
    extra: Default::default(),
  };
  let admin = GroupMemberInfo {
    id: "u2".to_string(),
    name: "Admin".to_string(),
    card: String::new(),
    role: Some(MemberRole::Admin),
    avatar: None,
    title: None,
    remark: None,
    block: None,
    mute_time: None,
    extra: Default::default(),
  };

  th.send_group_message_with_member("u1", "g1", member, "/secret ok")
    .await;
  assert!(th.sent_messages().is_empty());

  th.send_group_message_with_member("u2", "g1", admin, "/secret ok")
    .await;
  assert_eq!(th.sent_messages().len(), 1);

  let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn plugin_app_host_redb_data_dir_isolates_namespaces_and_persists_across_restarts() {
  use philia_plugin::{
    CommandConfig, CommandMatcher, PluginAppConfig, PluginAppHost, PluginBuilder, SubPluginPolicy,
  };
  use philia_protocol::MessageSegment;
  use serde_json::json;

  let data_dir = std::env::temp_dir().join(format!(
    "philia-redb-host-{}",
    std::time::SystemTime::now()
      .duration_since(std::time::UNIX_EPOCH)
      .unwrap()
      .as_nanos()
  ));

  {
    let cfg = PluginAppConfig::new("kv-app", "KvApp", CommandConfig::default())
      .with_data_dir(data_dir.clone());
    let mut host = PluginAppHost::new(cfg).unwrap();
    assert_eq!(host.data_dir(), Some(data_dir.as_path()));

    host
      .manager
      .set_sub_plugin_policy(
        "alpha",
        SubPluginPolicy {
          enabled: true,
          enable_groups: Vec::new(),
          disable_groups: Vec::new(),
          config: json!({ "greeting": "hi-alpha" }),
        },
      )
      .unwrap();
    assert!(data_dir.join("plugins.yml").is_file());

    host.manager.register(
      PluginBuilder::new("alpha", "alpha plugin")
        .on_start(|ctx| async move {
          ctx.kv.set("boot", json!("v1"))?;
          Ok(())
        })
        .command(
          CommandMatcher::Exact("alpha".to_string()),
          None,
          |ctx, _m| async move {
            let greeting: String = ctx.plugin_config["greeting"]
              .as_str()
              .unwrap_or_default()
              .to_string();
            ctx.kv.set("shared_key", json!("alpha-val"))?;
            ctx.kv.set("extra", json!(123))?;
            let keys = ctx.kv.keys();
            let dir_tail = ctx
              .data_dir
              .file_name()
              .and_then(|s| s.to_str())
              .unwrap_or_default()
              .to_string();
            ctx
              .reply(vec![MessageSegment::text(format!(
                "{greeting}|{dir_tail}|{}",
                keys.join(",")
              ))])
              .await?;
            Ok(())
          },
        )
        .build(),
    );

    host.manager.register(
      PluginBuilder::new("beta", "beta plugin")
        .command(
          CommandMatcher::Exact("beta".to_string()),
          None,
          |ctx, _m| async move {
            ctx.kv.set("shared_key", json!("beta-val"))?;
            assert!(ctx.kv.has("shared_key"));
            ctx.kv.clear()?;
            assert!(ctx.kv.keys().is_empty());
            Ok(())
          },
        )
        .build(),
    );

    host.start().await;
    let api = Arc::new(MockApi::default());
    host
      .connect_client("c1", Arc::clone(&api) as Arc<_>, make_self())
      .await;

    assert!(
      host
        .dispatch_event(
          "c1",
          make_event("message", "user", "u1", None, "/alpha run")
        )
        .await
    );
    assert!(
      host
        .dispatch_event("c1", make_event("message", "user", "u1", None, "/beta run"))
        .await
    );

    let sent = api.sent.lock().await.clone();
    assert_eq!(sent.len(), 1);
    assert_eq!(
      sent[0].2,
      vec![MessageSegment::text("hi-alpha|alpha|boot,extra,shared_key")]
    );
    assert!(data_dir.join("kv.redb").is_file());

    // Beta's clear() must never erase alpha's namespace keys
    let alpha_kv = host.plugin_kv("alpha");
    assert_eq!(alpha_kv.get("shared_key"), Some(json!("alpha-val")));
    assert_eq!(alpha_kv.get("extra"), Some(json!(123)));
    assert_eq!(host.plugin_kv("beta").keys(), Vec::<String>::new());

    host.stop().await;
  }

  // Reopen a fresh PluginAppHost on the same data_dir to verify redb lock release & durable state + policy reload
  {
    let host2 = PluginAppHost::with_data_dir(
      PluginAppConfig::new("kv-app", "KvApp", CommandConfig::default()),
      &data_dir,
    )
    .unwrap();
    assert_eq!(
      host2.manager.get_sub_plugin_policy("alpha").config,
      json!({ "greeting": "hi-alpha" })
    );
    let alpha_kv = host2.plugin_kv("alpha");
    assert_eq!(alpha_kv.get("boot"), Some(json!("v1")));
    assert_eq!(alpha_kv.get("shared_key"), Some(json!("alpha-val")));
    assert!(alpha_kv.delete("extra").unwrap());
    assert!(!alpha_kv.has("extra"));
    host2.stop().await;
  }

  let _ = std::fs::remove_dir_all(&data_dir);
}
