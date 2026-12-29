//! Lightweight testing harness for Philia Rust plugin authors.

use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use philia_protocol::types::{
  GroupInfo, GroupMemberInfo, MessageSegment, PhiliaApi, PhiliaEvent, SelfInfo, SendMsgResponse,
  UserInfo,
};
use philia_util::{Result, new_ulid};

use crate::context::{BaseContext, GlobalContext, HookOptions, HookRegistry, PluginContext};
use crate::event::EventDispatcher;
use crate::manager::PluginManager;
use crate::types::{CommandConfig, Plugin, PluginDef};

/// Recorded outgoing message emitted via [`RecordingApi::send_msg`].
#[derive(Debug, Clone, PartialEq)]
pub struct RecordedMessage {
  pub scene: String,
  pub id: String,
  pub message: Vec<MessageSegment>,
}

/// In-memory [`PhiliaApi`] implementation that records all outgoing messages.
#[derive(Default)]
pub struct RecordingApi {
  messages: Mutex<Vec<RecordedMessage>>,
}

impl RecordingApi {
  pub fn new() -> Arc<Self> {
    Arc::new(Self::default())
  }

  pub fn sent_messages(&self) -> Vec<RecordedMessage> {
    self.messages.lock().map(|g| g.clone()).unwrap_or_default()
  }

  pub fn clear(&self) {
    if let Ok(mut g) = self.messages.lock() {
      g.clear();
    }
  }
}

#[async_trait]
impl PhiliaApi for RecordingApi {
  async fn send_msg(
    &self,
    scene: &str,
    id: &str,
    message: Vec<MessageSegment>,
  ) -> Result<SendMsgResponse> {
    let msg_id = new_ulid();
    if let Ok(mut g) = self.messages.lock() {
      g.push(RecordedMessage {
        scene: scene.to_string(),
        id: id.to_string(),
        message,
      });
    }
    Ok(SendMsgResponse {
      id: msg_id,
      time: 0,
      file_id: None,
      raw: None,
    })
  }
}

/// Concise single-line test host for dispatching synthetic events through a [`PluginManager`].
pub struct TestHost {
  pub manager: PluginManager,
  pub api: Arc<RecordingApi>,
  pub base: BaseContext,
  pub hooks: Arc<HookRegistry>,
  pub command_config: CommandConfig,
}

impl Default for TestHost {
  fn default() -> Self {
    Self::new()
  }
}

impl TestHost {
  pub fn new() -> Self {
    let api = RecordingApi::new();
    let self_info = SelfInfo {
      id: "10000".to_string(),
      name: "TestBot".to_string(),
      ..Default::default()
    };
    let global_ctx = GlobalContext::new();
    let mut base = BaseContext::new(
      "test-client",
      Arc::clone(&api) as Arc<dyn PhiliaApi>,
      self_info,
    );
    base.kv = Arc::clone(&global_ctx.kv);
    let hooks = HookRegistry::new();
    Self {
      manager: PluginManager::new(global_ctx),
      api,
      base,
      hooks,
      command_config: CommandConfig::default(),
    }
  }

  /// Configure a persistent `data_dir` (`<data_dir>/kv.redb` + `<data_dir>/plugins.yml`) on this test host.
  pub fn with_data_dir(mut self, data_dir: impl Into<PathBuf>) -> Result<Self> {
    let dir = data_dir.into();
    let global_ctx = GlobalContext::new().with_data_dir(dir.clone());
    self.base.data_dir = dir.clone();
    self.base.kv = Arc::clone(&global_ctx.kv);
    self.manager.ctx = global_ctx;
    self.manager.attach_policy_path(dir.join("plugins.yml"))?;
    Ok(self)
  }

  pub fn with_plugin_def(mut self, def: PluginDef) -> Self {
    self.manager.register(def);
    self
  }

  pub fn with_plugin(mut self, plugin: &dyn Plugin) -> Self {
    self.manager.register_trait(plugin);
    self
  }

  pub fn register(&mut self, def: PluginDef) {
    self.manager.register(def);
  }

  pub fn sent_messages(&self) -> Vec<RecordedMessage> {
    self.api.sent_messages()
  }

  /// Dispatch a synthetic `message` event and return whether a handler intercepted it.
  pub async fn send_message(
    &self,
    scene: &str,
    user_id: &str,
    group_id: Option<&str>,
    text: &str,
  ) -> bool {
    let event = PhiliaEvent {
      id: new_ulid(),
      event_type: "message".to_string(),
      scene: scene.to_string(),
      time: 0,
      user: UserInfo {
        id: user_id.to_string(),
        name: format!("User-{user_id}"),
        ..Default::default()
      },
      member: None,
      group: group_id.map(|gid| GroupInfo {
        id: gid.to_string(),
        name: format!("Group-{gid}"),
        ..Default::default()
      }),
      message: Some(vec![MessageSegment::text(text)]),
      summary: Some(text.to_string()),
      is_self: Some(false),
      is_self_target: None,
      message_id: Some(new_ulid()),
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
    };
    self.dispatch(event).await
  }

  /// Dispatch a synthetic `message` event with an explicit group member role.
  pub async fn send_group_message_with_member(
    &self,
    user_id: &str,
    group_id: &str,
    member: GroupMemberInfo,
    text: &str,
  ) -> bool {
    let event = PhiliaEvent {
      id: new_ulid(),
      event_type: "message".to_string(),
      scene: "group".to_string(),
      time: 0,
      user: UserInfo {
        id: user_id.to_string(),
        name: format!("User-{user_id}"),
        ..Default::default()
      },
      member: Some(member),
      group: Some(GroupInfo {
        id: group_id.to_string(),
        name: format!("Group-{group_id}"),
        ..Default::default()
      }),
      message: Some(vec![MessageSegment::text(text)]),
      summary: Some(text.to_string()),
      is_self: Some(false),
      is_self_target: None,
      message_id: Some(new_ulid()),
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
    };
    self.dispatch(event).await
  }

  /// Dispatch a synthetic `notice` event.
  pub async fn send_notice(&self, scene: &str, user_id: &str, group_id: Option<&str>) -> bool {
    let event = PhiliaEvent {
      id: new_ulid(),
      event_type: "notice".to_string(),
      scene: scene.to_string(),
      time: 0,
      user: UserInfo {
        id: user_id.to_string(),
        name: format!("User-{user_id}"),
        ..Default::default()
      },
      member: None,
      group: group_id.map(|gid| GroupInfo {
        id: gid.to_string(),
        name: format!("Group-{gid}"),
        ..Default::default()
      }),
      message: None,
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
      raw: None,
      seq: None,
    };
    self.dispatch(event).await
  }

  /// Dispatch a synthetic `request` event.
  pub async fn send_request(
    &self,
    scene: &str,
    user_id: &str,
    group_id: Option<&str>,
    reason: Option<&str>,
  ) -> bool {
    let event = PhiliaEvent {
      id: new_ulid(),
      event_type: "request".to_string(),
      scene: scene.to_string(),
      time: 0,
      user: UserInfo {
        id: user_id.to_string(),
        name: format!("User-{user_id}"),
        ..Default::default()
      },
      member: None,
      group: group_id.map(|gid| GroupInfo {
        id: gid.to_string(),
        name: format!("Group-{gid}"),
        ..Default::default()
      }),
      message: None,
      summary: None,
      is_self: Some(false),
      is_self_target: None,
      message_id: None,
      reason: reason.map(ToOwned::to_owned),
      state: None,
      target: None,
      operator: None,
      invitor: None,
      file: None,
      reaction: None,
      change: None,
      raw: None,
      seq: None,
    };
    self.dispatch(event).await
  }

  /// Wait for the next event matching `opts` within `timeout`.
  pub async fn wait_for_hook(&self, opts: HookOptions, timeout: Duration) -> Result<PluginContext> {
    self.hooks.wait_next(opts, "test-hook", Some(timeout)).await
  }

  pub async fn dispatch(&self, event: PhiliaEvent) -> bool {
    let dispatcher = EventDispatcher::new(Arc::clone(&self.hooks), self.command_config.clone());
    dispatcher
      .dispatch_with_policies(
        event,
        &self.base,
        &self.manager.active_middlewares(),
        &self.manager.active_commands(),
        &self.manager.active_events(),
        &self.manager.policy_snapshot(),
      )
      .await
  }
}
