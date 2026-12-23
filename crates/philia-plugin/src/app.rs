use std::sync::Arc;

use philia_protocol::types::{PhiliaApi, PhiliaEvent, SelfInfo};
use philia_util::Result;
use serde::{Deserialize, Serialize};
use tracing::warn;

use crate::context::{BaseContext, GlobalContext, HookRegistry};
use crate::event::EventDispatcher;
use crate::manager::PluginManager;
use crate::types::CommandConfig;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PluginAppConfig {
    pub id: String,
    pub name: String,
    pub command: CommandConfig,
}

impl PluginAppConfig {
    pub fn new(id: impl Into<String>, name: impl Into<String>, command: CommandConfig) -> Self {
        Self {
            id: id.into(),
            name: name.into(),
            command,
        }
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
}

impl PluginAppHost {
    pub fn new(config: PluginAppConfig) -> Result<Self> {
        config.verify_config()?;
        let global_ctx = GlobalContext::new();
        let hooks = HookRegistry::new();
        let dispatcher = EventDispatcher::new(hooks, config.command.clone());
        let manager = PluginManager::new(global_ctx.clone());
        Ok(Self {
            config,
            global_ctx,
            manager,
            dispatcher,
        })
    }

    pub async fn start(&self) {
        self.manager.exec_start().await;
    }

    pub async fn stop(&self) {
        self.manager.exec_stop().await;
    }

    pub async fn connect_client(
        &self,
        client_id: impl Into<String>,
        api: Arc<dyn PhiliaApi>,
        self_info: SelfInfo,
    ) -> BaseContext {
        let client_id = client_id.into();
        let base = BaseContext::new(client_id.clone(), api, self_info);
        self.global_ctx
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
        self.dispatcher
            .dispatch(
                event,
                &base,
                &self.manager.middlewares,
                &self.manager.commands,
                &self.manager.events,
            )
            .await
    }
}
