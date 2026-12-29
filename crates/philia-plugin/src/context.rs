use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex as StdMutex, RwLock, Weak};
use std::time::Duration;

use philia_protocol::types::{MessageSegment, PhiliaApi, PhiliaEvent, SelfInfo, SendMsgResponse};
use philia_util::{PhiliaError, Result};
use redb::{Database, ReadableDatabase, ReadableTable, TableDefinition, TableError};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;
use tokio::sync::{Mutex, oneshot};

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

pub type HookHandler = Arc<dyn Fn(PluginContext) -> BoxFuture<'static, Result<bool>> + Send + Sync>;

const KV_TABLE: TableDefinition<(&str, &str), &str> = TableDefinition::new("philia_kv");
const DEFAULT_KV_NAMESPACE: &str = "default";

/// Sanitize a sub-plugin identifier into a stable filesystem- and namespace-safe token.
pub fn sanitize_plugin_namespace(raw: &str) -> String {
  let mut out = String::with_capacity(raw.len());
  let mut prev_underscore = false;
  for ch in raw.chars() {
    if ch.is_ascii_alphanumeric() || matches!(ch, '.' | '_' | '-') {
      out.push(ch);
      prev_underscore = false;
    } else if !prev_underscore {
      out.push('_');
      prev_underscore = true;
    }
  }
  let trimmed = out.trim_matches('_');
  if trimmed.is_empty() {
    "plugin".to_string()
  } else {
    trimmed.to_string()
  }
}

fn scope_plugin_data_dir(base_dir: &Path, plugin_name: &str) -> PathBuf {
  if base_dir.as_os_str().is_empty() {
    return PathBuf::new();
  }
  let sanitized = sanitize_plugin_namespace(plugin_name);
  if base_dir
    .file_name()
    .is_some_and(|n| n == sanitized.as_str())
    && base_dir
      .parent()
      .and_then(|p| p.file_name())
      .is_some_and(|p| p == "plugins")
  {
    return base_dir.to_path_buf();
  }
  base_dir.join("plugins").join(sanitized)
}

fn resolve_redb_file_path(path: PathBuf) -> PathBuf {
  if path.is_dir() {
    path.join("kv.redb")
  } else {
    path
  }
}

fn canonical_registry_key(file_path: &Path) -> PathBuf {
  let abs = if file_path.is_absolute() {
    file_path.to_path_buf()
  } else {
    std::env::current_dir().unwrap_or_default().join(file_path)
  };
  if let Ok(canon) = std::fs::canonicalize(&abs) {
    return canon;
  }
  if let (Some(parent), Some(name)) = (abs.parent(), abs.file_name())
    && let Ok(canon_parent) = std::fs::canonicalize(parent)
  {
    return canon_parent.join(name);
  }
  abs
}

struct RedbState {
  path: PathBuf,
  db: StdMutex<Option<Arc<Database>>>,
}

impl std::fmt::Debug for RedbState {
  fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
    let is_open = self.db.lock().map(|g| g.is_some()).unwrap_or(false);
    f.debug_struct("RedbState")
      .field("path", &self.path)
      .field("is_open", &is_open)
      .finish()
  }
}

static REDB_REGISTRY: LazyLock<StdMutex<HashMap<PathBuf, Weak<RedbState>>>> =
  LazyLock::new(|| StdMutex::new(HashMap::new()));

impl RedbState {
  fn shared_for_path(raw_path: PathBuf) -> Arc<Self> {
    let path = resolve_redb_file_path(raw_path);
    let key = canonical_registry_key(&path);
    let mut reg = REDB_REGISTRY
      .lock()
      .unwrap_or_else(|poisoned| poisoned.into_inner());
    reg.retain(|_, weak| weak.strong_count() > 0);
    if let Some(existing) = reg.get(&key).and_then(Weak::upgrade) {
      return existing;
    }
    let state = Arc::new(Self {
      path,
      db: StdMutex::new(None),
    });
    reg.insert(key, Arc::downgrade(&state));
    state
  }

  fn ensure_db(&self, create_if_missing: bool) -> Result<Option<Arc<Database>>> {
    let mut slot = self
      .db
      .lock()
      .map_err(|_| PhiliaError::msg("KvStore redb handle lock poisoned"))?;
    if let Some(ref db) = *slot {
      return Ok(Some(Arc::clone(db)));
    }
    if !create_if_missing && !self.path.is_file() {
      return Ok(None);
    }
    if let Some(parent) = self.path.parent()
      && !parent.as_os_str().is_empty()
    {
      std::fs::create_dir_all(parent).map_err(|e| {
        PhiliaError::msg(format!("failed to create KV dir {}: {e}", parent.display()))
      })?;
    }
    let db = Database::create(&self.path).map_err(|e| {
      PhiliaError::msg(format!(
        "failed to open redb KV store {}: {e}",
        self.path.display()
      ))
    })?;
    let arc = Arc::new(db);
    *slot = Some(Arc::clone(&arc));
    Ok(Some(arc))
  }

  fn close(&self) {
    if let Ok(mut slot) = self.db.lock() {
      *slot = None;
    }
  }
}

#[derive(Clone, Debug)]
enum KvBackend {
  Memory(Arc<RwLock<BTreeMap<(String, String), Value>>>),
  Redb(Arc<RedbState>),
}

/// Embedded ACID key-value store backed by pure-Rust `redb` (or in-memory `BTreeMap` for ephemeral runs),
/// supporting sub-plugin namespace isolation over a single `<data_dir>/kv.redb` database file.
#[derive(Clone, Debug)]
pub struct KvStore {
  namespace: String,
  backend: KvBackend,
}

impl Default for KvStore {
  fn default() -> Self {
    Self::in_memory()
  }
}

impl KvStore {
  /// Create an in-memory KV store (useful in tests or ephemeral runs without `data_dir`).
  pub fn in_memory() -> Self {
    Self {
      namespace: DEFAULT_KV_NAMESPACE.to_string(),
      backend: KvBackend::Memory(Arc::new(RwLock::new(BTreeMap::new()))),
    }
  }

  /// Open or lazily create a `redb`-backed KV store at `path` (if `path` is a directory, uses `<path>/kv.redb`).
  pub fn open(path: impl Into<PathBuf>) -> Self {
    Self {
      namespace: DEFAULT_KV_NAMESPACE.to_string(),
      backend: KvBackend::Redb(RedbState::shared_for_path(path.into())),
    }
  }

  /// Eagerly open or create a `redb`-backed KV store at `path`, returning any initialization I/O error immediately.
  pub fn try_open(path: impl Into<PathBuf>) -> Result<Self> {
    let store = Self::open(path);
    if let KvBackend::Redb(ref state) = store.backend {
      let _ = state.ensure_db(true)?;
    }
    Ok(store)
  }

  /// Derive a view sharing the same underlying store but isolated to `namespace`.
  pub fn with_namespace(&self, namespace: impl AsRef<str>) -> Self {
    Self {
      namespace: sanitize_plugin_namespace(namespace.as_ref()),
      backend: self.backend.clone(),
    }
  }

  pub fn namespace(&self) -> &str {
    &self.namespace
  }

  pub fn path(&self) -> Option<&Path> {
    match &self.backend {
      KvBackend::Memory(_) => None,
      KvBackend::Redb(state) => Some(state.path.as_path()),
    }
  }

  pub fn get(&self, key: &str) -> Option<Value> {
    match &self.backend {
      KvBackend::Memory(map) => map
        .read()
        .ok()
        .and_then(|m| m.get(&(self.namespace.clone(), key.to_string())).cloned()),
      KvBackend::Redb(state) => {
        let db = state.ensure_db(false).ok()??;
        let read_txn = db.begin_read().ok()?;
        let table = match read_txn.open_table(KV_TABLE) {
          Ok(t) => t,
          Err(TableError::TableDoesNotExist(_)) => return None,
          Err(_) => return None,
        };
        let guard = table.get((self.namespace.as_str(), key)).ok()??;
        serde_json::from_str(guard.value()).ok()
      }
    }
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
    let key = key.into();
    match &self.backend {
      KvBackend::Memory(map) => {
        let mut m = map
          .write()
          .map_err(|_| PhiliaError::msg("KvStore lock poisoned"))?;
        m.insert((self.namespace.clone(), key), value);
        Ok(())
      }
      KvBackend::Redb(state) => {
        let encoded = serde_json::to_string(&value)
          .map_err(|e| PhiliaError::msg(format!("failed to encode KV value for '{key}': {e}")))?;
        let db = state
          .ensure_db(true)?
          .ok_or_else(|| PhiliaError::msg("KvStore database unavailable"))?;
        let write_txn = db
          .begin_write()
          .map_err(|e| PhiliaError::msg(format!("KvStore begin_write error: {e}")))?;
        {
          let mut table = write_txn
            .open_table(KV_TABLE)
            .map_err(|e| PhiliaError::msg(format!("KvStore open_table error: {e}")))?;
          table
            .insert((self.namespace.as_str(), key.as_str()), encoded.as_str())
            .map_err(|e| PhiliaError::msg(format!("KvStore insert error: {e}")))?;
        }
        write_txn
          .commit()
          .map_err(|e| PhiliaError::msg(format!("KvStore commit error: {e}")))?;
        Ok(())
      }
    }
  }

  pub fn set_as<T: Serialize>(&self, key: impl Into<String>, value: &T) -> Result<()> {
    let json_val = serde_json::to_value(value)
      .map_err(|e| PhiliaError::msg(format!("KvStore serialize error: {e}")))?;
    self.set(key, json_val)
  }

  pub fn delete(&self, key: &str) -> Result<bool> {
    match &self.backend {
      KvBackend::Memory(map) => {
        let mut m = map
          .write()
          .map_err(|_| PhiliaError::msg("KvStore lock poisoned"))?;
        Ok(
          m.remove(&(self.namespace.clone(), key.to_string()))
            .is_some(),
        )
      }
      KvBackend::Redb(state) => {
        let Some(db) = state.ensure_db(false)? else {
          return Ok(false);
        };
        let write_txn = db
          .begin_write()
          .map_err(|e| PhiliaError::msg(format!("KvStore begin_write error: {e}")))?;
        let removed = {
          let mut table = write_txn
            .open_table(KV_TABLE)
            .map_err(|e| PhiliaError::msg(format!("KvStore open_table error: {e}")))?;
          let prev = table
            .remove((self.namespace.as_str(), key))
            .map_err(|e| PhiliaError::msg(format!("KvStore remove error: {e}")))?;
          prev.is_some()
        };
        if removed {
          write_txn
            .commit()
            .map_err(|e| PhiliaError::msg(format!("KvStore commit error: {e}")))?;
        }
        Ok(removed)
      }
    }
  }

  pub fn has(&self, key: &str) -> bool {
    match &self.backend {
      KvBackend::Memory(map) => map
        .read()
        .ok()
        .is_some_and(|m| m.contains_key(&(self.namespace.clone(), key.to_string()))),
      KvBackend::Redb(state) => {
        let Some(db) = state.ensure_db(false).ok().flatten() else {
          return false;
        };
        let Ok(read_txn) = db.begin_read() else {
          return false;
        };
        let Ok(table) = read_txn.open_table(KV_TABLE) else {
          return false;
        };
        table
          .get((self.namespace.as_str(), key))
          .ok()
          .flatten()
          .is_some()
      }
    }
  }

  pub fn keys(&self) -> Vec<String> {
    let ns = self.namespace.as_str();
    match &self.backend {
      KvBackend::Memory(map) => map
        .read()
        .map(|m| {
          m.range((self.namespace.clone(), String::new())..)
            .take_while(|((entry_ns, _), _)| entry_ns == ns)
            .map(|((_, k), _)| k.clone())
            .collect()
        })
        .unwrap_or_default(),
      KvBackend::Redb(state) => {
        let Some(db) = state.ensure_db(false).ok().flatten() else {
          return Vec::new();
        };
        let Ok(read_txn) = db.begin_read() else {
          return Vec::new();
        };
        let Ok(table) = read_txn.open_table(KV_TABLE) else {
          return Vec::new();
        };
        let Ok(iter) = table.range((ns, "")..) else {
          return Vec::new();
        };
        let mut out = Vec::new();
        for item in iter {
          let Ok((k_guard, _)) = item else {
            break;
          };
          let (entry_ns, entry_key) = k_guard.value();
          if entry_ns != ns {
            break;
          }
          out.push(entry_key.to_string());
        }
        out
      }
    }
  }

  pub fn clear(&self) -> Result<()> {
    let ns = self.namespace.as_str();
    match &self.backend {
      KvBackend::Memory(map) => {
        let mut m = map
          .write()
          .map_err(|_| PhiliaError::msg("KvStore lock poisoned"))?;
        m.retain(|(entry_ns, _), _| entry_ns != ns);
        Ok(())
      }
      KvBackend::Redb(state) => {
        let Some(db) = state.ensure_db(false)? else {
          return Ok(());
        };
        let write_txn = db
          .begin_write()
          .map_err(|e| PhiliaError::msg(format!("KvStore begin_write error: {e}")))?;
        let removed_any = {
          let mut table = write_txn
            .open_table(KV_TABLE)
            .map_err(|e| PhiliaError::msg(format!("KvStore open_table error: {e}")))?;
          let keys_to_remove: Vec<String> = {
            let iter = table
              .range((ns, "")..)
              .map_err(|e| PhiliaError::msg(format!("KvStore range error: {e}")))?;
            let mut ks = Vec::new();
            for item in iter {
              let (k_guard, _) =
                item.map_err(|e| PhiliaError::msg(format!("KvStore cursor error: {e}")))?;
              let (entry_ns, entry_key) = k_guard.value();
              if entry_ns != ns {
                break;
              }
              ks.push(entry_key.to_string());
            }
            ks
          };
          if keys_to_remove.is_empty() {
            false
          } else {
            for k in &keys_to_remove {
              table
                .remove((ns, k.as_str()))
                .map_err(|e| PhiliaError::msg(format!("KvStore clear remove error: {e}")))?;
            }
            true
          }
        };
        if removed_any {
          write_txn
            .commit()
            .map_err(|e| PhiliaError::msg(format!("KvStore commit error: {e}")))?;
        }
        Ok(())
      }
    }
  }

  /// Deterministically close the underlying `redb` database handle and release OS file locks.
  pub fn close(&self) {
    if let KvBackend::Redb(ref state) = self.backend {
      state.close();
    }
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
    self.kv = Arc::new(KvStore::open(dir.join("kv.redb")));
    self.data_dir = dir;
    self
  }

  pub fn with_plugin_config(mut self, config: Value) -> Self {
    self.plugin_config = config;
    self
  }

  pub fn for_plugin(&self, plugin_name: &str, policy_config: Option<&Value>) -> Self {
    let plugin_config = match policy_config {
      Some(cfg) if !cfg.is_null() => cfg.clone(),
      _ => self.plugin_config.clone(),
    };
    Self {
      client_id: self.client_id.clone(),
      api: Arc::clone(&self.api),
      self_info: self.self_info.clone(),
      data_dir: scope_plugin_data_dir(&self.data_dir, plugin_name),
      plugin_config,
      kv: Arc::new(self.kv.with_namespace(plugin_name)),
    }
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
    self.kv = Arc::new(KvStore::open(dir.join("kv.redb")));
    self.data_dir = dir;
    self
  }

  pub fn with_plugin_config(mut self, config: Value) -> Self {
    self.plugin_config = config;
    self
  }

  pub fn for_plugin(&self, plugin_name: &str, policy_config: Option<&Value>) -> Self {
    let plugin_config = match policy_config {
      Some(cfg) if !cfg.is_null() => cfg.clone(),
      _ => self.plugin_config.clone(),
    };
    Self {
      clients: Arc::clone(&self.clients),
      data_dir: scope_plugin_data_dir(&self.data_dir, plugin_name),
      plugin_config,
      kv: Arc::new(self.kv.with_namespace(plugin_name)),
    }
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
    let plugin_name = plugin_name.into();
    let kv = Arc::new(KvStore::in_memory().with_namespace(&plugin_name));
    Self {
      event,
      plugin_name,
      self_info,
      api,
      hooks,
      data_dir: PathBuf::new(),
      plugin_config: Value::Null,
      kv,
    }
  }

  pub fn from_base(
    event: PhiliaEvent,
    plugin_name: impl Into<String>,
    base: &BaseContext,
    hooks: Arc<HookRegistry>,
  ) -> Self {
    Self::from_base_with_policy(event, plugin_name, base, hooks, None)
  }

  pub fn from_base_with_policy(
    event: PhiliaEvent,
    plugin_name: impl Into<String>,
    base: &BaseContext,
    hooks: Arc<HookRegistry>,
    policy_config: Option<&Value>,
  ) -> Self {
    let plugin_name = plugin_name.into();
    let plugin_config = match policy_config {
      Some(cfg) if !cfg.is_null() => cfg.clone(),
      _ => base.plugin_config.clone(),
    };
    Self {
      event,
      self_info: base.self_info.clone(),
      api: Arc::clone(&base.api),
      hooks,
      data_dir: scope_plugin_data_dir(&base.data_dir, &plugin_name),
      plugin_config,
      kv: Arc::new(base.kv.with_namespace(&plugin_name)),
      plugin_name,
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
