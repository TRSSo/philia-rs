use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::sync::Mutex;

use philia_protocol::types::{PhiliaApi, PhiliaEvent, SelfInfo};
use philia_util::Result;
use serde::{Deserialize, Serialize};
use tracing::warn;

use crate::context::{BaseContext, GlobalContext, HookRegistry, KvStore};
use crate::event::EventDispatcher;
use crate::manager::PluginManager;
use crate::types::CommandConfig;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PluginAppConfig {
  pub id: String,
  pub name: String,
  pub command: CommandConfig,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub data_dir: Option<PathBuf>,
}

impl PluginAppConfig {
  pub fn new(id: impl Into<String>, name: impl Into<String>, command: CommandConfig) -> Self {
    Self {
      id: id.into(),
      name: name.into(),
      command,
      data_dir: None,
    }
  }

  pub fn with_data_dir(mut self, data_dir: impl Into<PathBuf>) -> Self {
    self.data_dir = Some(data_dir.into());
    self
  }

  pub fn verify_config(&self) -> Result<()> {
    self.command.verify()
  }
}

pub struct PluginAppHost {
  pub config: PluginAppConfig,
  pub global_ctx: GlobalContext,
  pub manager: PluginManager,
  pub dispatcher: EventDispatcher,
  last_seq: Mutex<HashMap<String, u64>>,
}

impl PluginAppHost {
  pub fn new(config: PluginAppConfig) -> Result<Self> {
    config.verify_config()?;
    let global_ctx = match config.data_dir {
      Some(ref dir) => GlobalContext::new().with_data_dir(dir.clone()),
      None => GlobalContext::new(),
    };
    let hooks = HookRegistry::new();
    let dispatcher = EventDispatcher::new(hooks, config.command.clone());
    let manager = PluginManager::new(global_ctx.clone());
    if let Some(ref dir) = config.data_dir {
      manager.attach_policy_path(dir.join("plugins.yml"))?;
    }
    Ok(Self {
      config,
      global_ctx,
      manager,
      dispatcher,
      last_seq: Mutex::new(HashMap::new()),
    })
  }

  pub fn with_data_dir(config: PluginAppConfig, data_dir: impl Into<PathBuf>) -> Result<Self> {
    Self::new(config.with_data_dir(data_dir))
  }

  pub fn data_dir(&self) -> Option<&Path> {
    if self.global_ctx.data_dir.as_os_str().is_empty() {
      None
    } else {
      Some(self.global_ctx.data_dir.as_path())
    }
  }

  pub fn plugin_kv(&self, plugin_name: &str) -> KvStore {
    self.global_ctx.kv.with_namespace(plugin_name)
  }

  pub async fn start(&self) {
    self.manager.exec_start().await;
  }

  pub async fn stop(&self) {
    self.manager.exec_stop().await;
  }

  pub async fn last_seq(&self, client_id: &str) -> Option<u64> {
    self.last_seq.lock().await.get(client_id).copied()
  }

  pub async fn connect_client(
    &self,
    client_id: impl Into<String>,
    api: Arc<dyn PhiliaApi>,
    self_info: SelfInfo,
  ) -> BaseContext {
    let client_id = client_id.into();
    let mut base = BaseContext::new(client_id.clone(), api, self_info);
    base.data_dir = self.global_ctx.data_dir.clone();
    base.plugin_config = self.global_ctx.plugin_config.clone();
    base.kv = Arc::clone(&self.global_ctx.kv);
    self
      .global_ctx
      .clients
      .lock()
      .await
      .insert(client_id, base.clone());
    self.manager.exec_connect(&base).await;
    base
  }

  pub async fn disconnect_client(&self, client_id: &str) -> bool {
    let removed = self.global_ctx.clients.lock().await.remove(client_id);
    match removed {
      Some(base) => {
        self.manager.exec_close(&base).await;
        true
      }
      None => {
        warn!(client_id = %client_id, "attempted to disconnect unknown client");
        false
      }
    }
  }

  pub async fn connected_count(&self) -> usize {
    self.global_ctx.clients.lock().await.len()
  }

  pub async fn dispatch_event(&self, client_id: &str, event: PhiliaEvent) -> bool {
    let base = self.global_ctx.get(client_id).await;
    let Some(base) = base else {
      warn!(client_id = %client_id, "received event for unknown client");
      return false;
    };
    if let Some(seq) = event.seq {
      let mut seq_map = self.last_seq.lock().await;
      if let Some(&prev) = seq_map.get(client_id)
        && seq <= prev
      {
        return false;
      }
      seq_map.insert(client_id.to_string(), seq);
    }
    if self.manager.has_disabled_plugins() {
      let mws = self.manager.active_middlewares();
      let cmds = self.manager.active_commands();
      let evs = self.manager.active_events();
      let policies = self.manager.policy_snapshot();
      self
        .dispatcher
        .dispatch_with_policies(event, &base, &mws, &cmds, &evs, &policies)
        .await
    } else {
      let policies = self.manager.policy_snapshot();
      self
        .dispatcher
        .dispatch_with_policies(
          event,
          &base,
          &self.manager.middlewares,
          &self.manager.commands,
          &self.manager.events,
          &policies,
        )
        .await
    }
  }
}
