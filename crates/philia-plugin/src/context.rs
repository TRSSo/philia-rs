use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use philia_protocol::types::{MessageSegment, PhiliaApi, PhiliaEvent, SelfInfo, SendMsgResponse};
use philia_util::{PhiliaError, Result};
use tokio::sync::{Mutex, oneshot};

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

pub type HookHandler = Arc<dyn Fn(PluginContext) -> BoxFuture<'static, Result<bool>> + Send + Sync>;

#[derive(Clone)]
pub struct BaseContext {
    pub client_id: String,
    pub api: Arc<dyn PhiliaApi>,
    pub self_info: SelfInfo,
}

impl BaseContext {
    pub fn new(client_id: impl Into<String>, api: Arc<dyn PhiliaApi>, self_info: SelfInfo) -> Self {
        Self {
            client_id: client_id.into(),
            api,
            self_info,
        }
    }
}

#[derive(Clone, Default)]
pub struct GlobalContext {
    pub clients: Arc<Mutex<std::collections::HashMap<String, BaseContext>>>,
}

impl GlobalContext {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn client_ids(&self) -> Vec<String> {
        self.clients.lock().await.keys().cloned().collect()
    }

    pub async fn get(&self, client_id: &str) -> Option<BaseContext> {
        self.clients.lock().await.get(client_id).cloned()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HookOptions {
    pub event_type: String,
    pub scene: Option<String>,
    pub uid: Option<String>,
    pub gid: Option<String>,
}

impl HookOptions {
    pub fn new(event_type: impl Into<String>) -> Self {
        Self {
            event_type: event_type.into(),
            scene: None,
            uid: None,
            gid: None,
        }
    }

    pub fn with_scene(mut self, scene: impl Into<String>) -> Self {
        self.scene = Some(scene.into());
        self
    }

    pub fn with_uid(mut self, uid: impl Into<String>) -> Self {
        self.uid = Some(uid.into());
        self
    }

    pub fn with_gid(mut self, gid: impl Into<String>) -> Self {
        self.gid = Some(gid.into());
        self
    }

    pub fn matches(&self, event: &PhiliaEvent) -> bool {
        if self.event_type != event.event_type {
            return false;
        }
        if let Some(ref scene) = self.scene
            && scene != &event.scene
        {
            return false;
        }
        if let Some(ref uid) = self.uid
            && uid != &event.user.id
        {
            return false;
        }
        if let Some(ref gid) = self.gid {
            let event_gid = event.group.as_ref().map(|g| g.id.as_str());
            if event_gid != Some(gid.as_str()) {
                return false;
            }
        }
        true
    }
}

#[derive(Clone)]
pub struct HookCancelHandle {
    id: u64,
    registry: Arc<HookRegistry>,
}

impl HookCancelHandle {
    pub fn id(&self) -> u64 {
        self.id
    }

    pub async fn cancel(&self) -> bool {
        self.registry.remove(self.id).await
    }
}

pub(crate) struct HookEntry {
    pub id: u64,
    pub opts: HookOptions,
    pub plugin_name: String,
    pub once: bool,
    pub handler: HookHandler,
}

#[derive(Default)]
pub struct HookRegistry {
    next_id: AtomicU64,
    entries: Mutex<Vec<HookEntry>>,
}

impl HookRegistry {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub async fn set(
        self: &Arc<Self>,
        opts: HookOptions,
        plugin_name: impl Into<String>,
        handler: HookHandler,
    ) -> HookCancelHandle {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed) + 1;
        self.entries.lock().await.push(HookEntry {
            id,
            opts,
            plugin_name: plugin_name.into(),
            once: false,
            handler,
        });
        HookCancelHandle {
            id,
            registry: Arc::clone(self),
        }
    }

    pub async fn once(
        self: &Arc<Self>,
        opts: HookOptions,
        plugin_name: impl Into<String>,
        handler: HookHandler,
    ) -> HookCancelHandle {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed) + 1;
        self.entries.lock().await.push(HookEntry {
            id,
            opts,
            plugin_name: plugin_name.into(),
            once: true,
            handler,
        });
        HookCancelHandle {
            id,
            registry: Arc::clone(self),
        }
    }

    pub async fn wait_next(
        self: &Arc<Self>,
        opts: HookOptions,
        plugin_name: impl Into<String>,
        timeout: Option<Duration>,
    ) -> Result<PluginContext> {
        let (tx, rx) = oneshot::channel();
        let tx = Arc::new(Mutex::new(Some(tx)));
        let handler: HookHandler = Arc::new(move |ctx| {
            let tx = Arc::clone(&tx);
            Box::pin(async move {
                if let Some(sender) = tx.lock().await.take() {
                    let _ = sender.send(ctx);
                }
                Ok(true)
            })
        });

        let handle = self.once(opts, plugin_name, handler).await;
        match timeout {
            Some(dur) => match tokio::time::timeout(dur, rx).await {
                Ok(Ok(ctx)) => Ok(ctx),
                Ok(Err(_)) => {
                    handle.cancel().await;
                    Err(PhiliaError::msg("hook wait cancelled"))
                }
                Err(_) => {
                    handle.cancel().await;
                    Err(PhiliaError::msg("hook wait timed out"))
                }
            },
            None => rx.await.map_err(|_| {
                let reg = Arc::clone(self);
                let id = handle.id();
                tokio::spawn(async move {
                    let _ = reg.remove(id).await;
                });
                PhiliaError::msg("hook wait cancelled")
            }),
        }
    }

    pub async fn remove(&self, id: u64) -> bool {
        let mut entries = self.entries.lock().await;
        if let Some(pos) = entries.iter().position(|e| e.id == id) {
            entries.remove(pos);
            true
        } else {
            false
        }
    }

    pub async fn len(&self) -> usize {
        self.entries.lock().await.len()
    }

    pub async fn is_empty(&self) -> bool {
        self.entries.lock().await.is_empty()
    }

    pub(crate) async fn match_all(&self, event: &PhiliaEvent) -> Vec<(u64, String, HookHandler)> {
        let mut entries = self.entries.lock().await;
        let mut matched = Vec::new();
        let mut i = 0;
        while i < entries.len() {
            if entries[i].opts.matches(event) {
                let entry = &entries[i];
                matched.push((
                    entry.id,
                    entry.plugin_name.clone(),
                    Arc::clone(&entry.handler),
                ));
                if entry.once {
                    entries.remove(i);
                    continue;
                }
            }
            i += 1;
        }
        matched
    }
}

#[derive(Clone)]
pub struct PluginContext {
    pub event: PhiliaEvent,
    pub plugin_name: String,
    pub self_info: SelfInfo,
    pub api: Arc<dyn PhiliaApi>,
    pub hooks: Arc<HookRegistry>,
}

impl PluginContext {
    pub fn new(
        event: PhiliaEvent,
        plugin_name: impl Into<String>,
        self_info: SelfInfo,
        api: Arc<dyn PhiliaApi>,
        hooks: Arc<HookRegistry>,
    ) -> Self {
        Self {
            event,
            plugin_name: plugin_name.into(),
            self_info,
            api,
            hooks,
        }
    }

    pub fn from_base(
        event: PhiliaEvent,
        plugin_name: impl Into<String>,
        base: &BaseContext,
        hooks: Arc<HookRegistry>,
    ) -> Self {
        Self::new(
            event,
            plugin_name,
            base.self_info.clone(),
            Arc::clone(&base.api),
            hooks,
        )
    }

    pub fn default_hook_opts(&self) -> HookOptions {
        let mut opts = HookOptions {
            event_type: self.event.event_type.clone(),
            scene: Some(self.event.scene.clone()),
            uid: Some(self.event.user.id.clone()),
            gid: None,
        };
        if let Some(ref group) = self.event.group
            && !group.id.is_empty()
        {
            opts.gid = Some(group.id.clone());
        }
        opts
    }

    pub async fn hook_set(
        &self,
        handler: HookHandler,
        opts: Option<HookOptions>,
    ) -> HookCancelHandle {
        let opts = opts.unwrap_or_else(|| self.default_hook_opts());
        self.hooks
            .set(opts, self.plugin_name.clone(), handler)
            .await
    }

    pub async fn hook_once(
        &self,
        handler: HookHandler,
        opts: Option<HookOptions>,
    ) -> HookCancelHandle {
        let opts = opts.unwrap_or_else(|| self.default_hook_opts());
        self.hooks
            .once(opts, self.plugin_name.clone(), handler)
            .await
    }

    pub async fn hook_wait(
        &self,
        opts: Option<HookOptions>,
        timeout: Option<Duration>,
    ) -> Result<PluginContext> {
        let opts = opts.unwrap_or_else(|| self.default_hook_opts());
        self.hooks
            .wait_next(opts, self.plugin_name.clone(), timeout)
            .await
    }

    /// Routes `group_invite` request events and events without a valid non-empty group ID
    /// to `"user"` (`event.user.id`); otherwise routes to `"group"` (`event.group.id`).
    pub async fn reply(&self, segments: Vec<MessageSegment>) -> Result<SendMsgResponse> {
        let group_id = self
            .event
            .group
            .as_ref()
            .map(|g| g.id.as_str())
            .filter(|id| !id.is_empty());

        if let Some(gid) = group_id
            && self.event.scene != "group_invite"
        {
            self.api.send_msg("group", gid, segments).await
        } else {
            self.api
                .send_msg("user", &self.event.user.id, segments)
                .await
        }
    }

    /// Approves or rejects a request event; returns an error on non-request events.
    pub async fn approve_request(
        &self,
        result: bool,
        reason: Option<&str>,
        block: bool,
    ) -> Result<()> {
        if self.event.event_type != "request" {
            return Err(PhiliaError::msg("cannot approve a non-request event"));
        }
        self.api
            .set_request(&self.event.id, result, reason, block)
            .await
    }
}
