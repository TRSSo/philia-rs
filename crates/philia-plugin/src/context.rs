use std::collections::BTreeMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use philia_protocol::types::{MessageSegment, PhiliaApi, PhiliaEvent, SelfInfo, SendMsgResponse};
use philia_util::{PhiliaError, Result};
use serde::de::DeserializeOwned;
use serde_json::Value;
use tokio::sync::{Mutex, oneshot};

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

pub type HookHandler = Arc<dyn Fn(PluginContext) -> BoxFuture<'static, Result<bool>> + Send + Sync>;

/// Lightweight atomic JSON key-value store backed by a file inside a plugin's `data_dir`.
#[derive(Clone, Debug)]
pub struct KvStore {
  path: Option<PathBuf>,
  data: Arc<RwLock<BTreeMap<String, Value>>>,
}

impl Default for KvStore {
  fn default() -> Self {
    Self::in_memory()
  }
}

impl KvStore {
  /// Create an in-memory KV store (useful in tests or ephemeral runs).
  pub fn in_memory() -> Self {
    Self {
      path: None,
      data: Arc::new(RwLock::new(BTreeMap::new())),
    }
  }

  /// Open or create a file-backed atomic JSON KV store at `path`.
  pub fn open(path: impl Into<PathBuf>) -> Self {
    let path = path.into();
    let initial = if path.is_file() {
      std::fs::read_to_string(&path)
        .ok()
        .and_then(|s| serde_json::from_str::<BTreeMap<String, Value>>(&s).ok())
        .unwrap_or_default()
    } else {
      BTreeMap::new()
    };
    Self {
      path: Some(path),
      data: Arc::new(RwLock::new(initial)),
    }
  }

  pub fn path(&self) -> Option<&Path> {
    self.path.as_deref()
  }

  pub fn get(&self, key: &str) -> Option<Value> {
    self.data.read().ok().and_then(|m| m.get(key).cloned())
  }

  pub fn get_as<T: DeserializeOwned>(&self, key: &str) -> Result<Option<T>> {
    match self.get(key) {
      Some(val) => serde_json::from_value(val)
        .map(Some)
        .map_err(|e| PhiliaError::msg(format!("KvStore decode error for '{key}': {e}"))),
      None => Ok(None),
    }
  }

  pub fn set(&self, key: impl Into<String>, value: Value) -> Result<()> {
    let snapshot = {
      let mut m = self
        .data
        .write()
        .map_err(|_| PhiliaError::msg("KvStore lock poisoned"))?;
      m.insert(key.into(), value);
      m.clone()
    };
    self.persist(&snapshot)
  }

  pub fn delete(&self, key: &str) -> Result<bool> {
    let (removed, snapshot) = {
      let mut m = self
        .data
        .write()
        .map_err(|_| PhiliaError::msg("KvStore lock poisoned"))?;
      let removed = m.remove(key).is_some();
      (removed, m.clone())
    };
    if removed {
      self.persist(&snapshot)?;
    }
    Ok(removed)
  }

  pub fn keys(&self) -> Vec<String> {
    self
      .data
      .read()
      .map(|m| m.keys().cloned().collect())
      .unwrap_or_default()
  }

  fn persist(&self, snapshot: &BTreeMap<String, Value>) -> Result<()> {
    let Some(ref path) = self.path else {
      return Ok(());
    };
    if let Some(parent) = path.parent()
      && !parent.as_os_str().is_empty()
    {
      std::fs::create_dir_all(parent).map_err(|e| {
        PhiliaError::msg(format!("failed to create KV dir {}: {e}", parent.display()))
      })?;
    }
    let tmp = path.with_extension("json.tmp");
    let json = serde_json::to_string_pretty(snapshot)
      .map_err(|e| PhiliaError::msg(format!("failed to encode KV store: {e}")))?;
    std::fs::write(&tmp, json).map_err(|e| {
      PhiliaError::msg(format!(
        "failed to write KV temp file {}: {e}",
        tmp.display()
      ))
    })?;
    std::fs::rename(&tmp, path).map_err(|e| {
      PhiliaError::msg(format!(
        "failed to persist KV store {}: {e}",
        path.display()
      ))
    })?;
    Ok(())
  }
}

#[derive(Clone)]
pub struct BaseContext {
  pub client_id: String,
  pub api: Arc<dyn PhiliaApi>,
  pub self_info: SelfInfo,
  pub data_dir: PathBuf,
  pub plugin_config: Value,
  pub kv: Arc<KvStore>,
}

impl BaseContext {
  pub fn new(client_id: impl Into<String>, api: Arc<dyn PhiliaApi>, self_info: SelfInfo) -> Self {
    Self {
      client_id: client_id.into(),
      api,
      self_info,
      data_dir: PathBuf::new(),
      plugin_config: Value::Null,
      kv: Arc::new(KvStore::in_memory()),
    }
  }

  pub fn with_data_dir(mut self, data_dir: impl Into<PathBuf>) -> Self {
    let dir = data_dir.into();
    self.kv = Arc::new(KvStore::open(dir.join("kv.json")));
    self.data_dir = dir;
    self
  }

  pub fn with_plugin_config(mut self, config: Value) -> Self {
    self.plugin_config = config;
    self
  }
}

#[derive(Clone)]
pub struct GlobalContext {
  pub clients: Arc<Mutex<std::collections::HashMap<String, BaseContext>>>,
  pub data_dir: PathBuf,
  pub plugin_config: Value,
  pub kv: Arc<KvStore>,
}

impl Default for GlobalContext {
  fn default() -> Self {
    Self {
      clients: Arc::new(Mutex::new(std::collections::HashMap::new())),
      data_dir: PathBuf::new(),
      plugin_config: Value::Null,
      kv: Arc::new(KvStore::in_memory()),
    }
  }
}

impl GlobalContext {
  pub fn new() -> Self {
    Self::default()
  }

  pub fn with_data_dir(mut self, data_dir: impl Into<PathBuf>) -> Self {
    let dir = data_dir.into();
    self.kv = Arc::new(KvStore::open(dir.join("kv.json")));
    self.data_dir = dir;
    self
  }

  pub fn with_plugin_config(mut self, config: Value) -> Self {
    self.plugin_config = config;
    self
  }

  pub fn config_as<T: DeserializeOwned>(&self) -> Result<T> {
    serde_json::from_value(self.plugin_config.clone())
      .map_err(|e| PhiliaError::msg(format!("failed to decode plugin_config: {e}")))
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
  pub data_dir: PathBuf,
  pub plugin_config: Value,
  pub kv: Arc<KvStore>,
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
      data_dir: PathBuf::new(),
      plugin_config: Value::Null,
      kv: Arc::new(KvStore::in_memory()),
    }
  }

  pub fn from_base(
    event: PhiliaEvent,
    plugin_name: impl Into<String>,
    base: &BaseContext,
    hooks: Arc<HookRegistry>,
  ) -> Self {
    Self {
      event,
      plugin_name: plugin_name.into(),
      self_info: base.self_info.clone(),
      api: Arc::clone(&base.api),
      hooks,
      data_dir: base.data_dir.clone(),
      plugin_config: base.plugin_config.clone(),
      kv: Arc::clone(&base.kv),
    }
  }

  pub fn config_as<T: DeserializeOwned>(&self) -> Result<T> {
    serde_json::from_value(self.plugin_config.clone())
      .map_err(|e| PhiliaError::msg(format!("failed to decode plugin_config: {e}")))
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
    self
      .hooks
      .set(opts, self.plugin_name.clone(), handler)
      .await
  }

  pub async fn hook_once(
    &self,
    handler: HookHandler,
    opts: Option<HookOptions>,
  ) -> HookCancelHandle {
    let opts = opts.unwrap_or_else(|| self.default_hook_opts());
    self
      .hooks
      .once(opts, self.plugin_name.clone(), handler)
      .await
  }

  pub async fn hook_wait(
    &self,
    opts: Option<HookOptions>,
    timeout: Option<Duration>,
  ) -> Result<PluginContext> {
    let opts = opts.unwrap_or_else(|| self.default_hook_opts());
    self
      .hooks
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
      self
        .api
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
    self
      .api
      .set_request(&self.event.id, result, reason, block)
      .await
  }
}
