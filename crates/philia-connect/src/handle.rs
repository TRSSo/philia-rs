use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use futures_util::future::BoxFuture;
use philia_util::{PhiliaError, Result};
use serde_json::Value;

use crate::RpcEndpoint;
use crate::protocol::{ErrorData, Frame};

pub type HandlerFn =
    Arc<dyn Fn(Value, Arc<dyn RpcEndpoint>) -> BoxFuture<'static, Result<Value>> + Send + Sync>;

pub type DefaultHandlerFn = Arc<
    dyn Fn(String, Value, Arc<dyn RpcEndpoint>) -> BoxFuture<'static, Result<Value>> + Send + Sync,
>;

#[derive(Clone)]
enum HandlerEntry {
    Async(HandlerFn),
    Static(Value),
    Once(Arc<Mutex<Option<HandlerFn>>>),
}

/// Thread-safe RPC handler registry mirroring TypeScript `Handle`.
#[derive(Clone)]
pub struct HandleMap {
    inner: Arc<RwLock<HandleMapInner>>,
}

struct HandleMapInner {
    handlers: HashMap<String, HandlerEntry>,
    default_handler: DefaultHandlerFn,
    async_threshold: Option<Duration>,
    async_ack_time: Option<f64>,
    always_ack: bool,
}

fn builtin_default_handler() -> DefaultHandlerFn {
    Arc::new(|name, _data, _endpoint| {
        Box::pin(async move {
            Err(PhiliaError::new(
                "NotFoundError",
                format!("Handler {name} not found"),
            ))
        })
    })
}

fn insert_builtins(map: &mut HashMap<String, HandlerEntry>) {
    map.insert(
        "heartbeat".to_string(),
        HandlerEntry::Async(Arc::new(|_data, _endpoint| {
            Box::pin(async move { Ok(Value::Null) })
        })),
    );
}

impl Default for HandleMap {
    fn default() -> Self {
        Self::new()
    }
}

impl HandleMap {
    pub fn new() -> Self {
        let mut handlers = HashMap::new();
        insert_builtins(&mut handlers);
        Self {
            inner: Arc::new(RwLock::new(HandleMapInner {
                handlers,
                default_handler: builtin_default_handler(),
                async_threshold: None,
                async_ack_time: None,
                always_ack: false,
            })),
        }
    }

    pub fn with_async_threshold(self, threshold: Duration) -> Self {
        self.set_async_threshold(Some(threshold));
        self
    }

    pub fn set_async_threshold(&self, threshold: Option<Duration>) {
        if let Ok(mut inner) = self.inner.write() {
            inner.async_threshold = threshold;
        }
    }

    pub fn set_async_ack_time(&self, seconds: Option<f64>) {
        if let Ok(mut inner) = self.inner.write() {
            inner.async_ack_time = seconds;
        }
    }

    pub fn set_always_ack(&self, enabled: bool) {
        if let Ok(mut inner) = self.inner.write() {
            inner.always_ack = enabled;
        }
    }

    pub fn async_settings(&self) -> (Option<Duration>, Option<f64>, bool) {
        let inner = self.inner.read().expect("handle map poisoned");
        (
            inner.async_threshold,
            inner.async_ack_time,
            inner.always_ack,
        )
    }

    /// Register an async handler function.
    pub fn set<F, Fut>(&self, name: impl Into<String>, f: F) -> &Self
    where
        F: Fn(Value, Arc<dyn RpcEndpoint>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Value>> + Send + 'static,
    {
        let handler: HandlerFn = Arc::new(move |params, ep| Box::pin(f(params, ep)));
        let mut inner = self.inner.write().expect("handle map poisoned");
        inner
            .handlers
            .insert(name.into(), HandlerEntry::Async(handler));
        self
    }

    /// Register a static JSON value returned directly for the method.
    pub fn set_value(&self, name: impl Into<String>, value: Value) -> &Self {
        let mut inner = self.inner.write().expect("handle map poisoned");
        inner
            .handlers
            .insert(name.into(), HandlerEntry::Static(value));
        self
    }

    /// Register a one-shot handler that removes itself before executing.
    pub fn set_once<F, Fut>(&self, name: impl Into<String>, f: F) -> &Self
    where
        F: Fn(Value, Arc<dyn RpcEndpoint>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Value>> + Send + 'static,
    {
        let handler: HandlerFn = Arc::new(move |params, ep| Box::pin(f(params, ep)));
        let mut inner = self.inner.write().expect("handle map poisoned");
        inner.handlers.insert(
            name.into(),
            HandlerEntry::Once(Arc::new(Mutex::new(Some(handler)))),
        );
        self
    }

    /// Override the fallback handler for unregistered methods.
    pub fn set_default<F, Fut>(&self, f: F) -> &Self
    where
        F: Fn(String, Value, Arc<dyn RpcEndpoint>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Value>> + Send + 'static,
    {
        let mut inner = self.inner.write().expect("handle map poisoned");
        inner.default_handler = Arc::new(move |name, params, ep| Box::pin(f(name, params, ep)));
        self
    }

    pub fn del(&self, name: &str) -> bool {
        let mut inner = self.inner.write().expect("handle map poisoned");
        inner.handlers.remove(name).is_some()
    }

    pub fn del_many(&self, names: &[&str]) -> Vec<bool> {
        let mut inner = self.inner.write().expect("handle map poisoned");
        names
            .iter()
            .map(|name| inner.handlers.remove(*name).is_some())
            .collect()
    }

    /// Reset to built-in handlers only.
    pub fn clear(&self) {
        let mut inner = self.inner.write().expect("handle map poisoned");
        inner.handlers.clear();
        insert_builtins(&mut inner.handlers);
        inner.default_handler = builtin_default_handler();
    }

    pub fn contains(&self, name: &str) -> bool {
        let inner = self.inner.read().expect("handle map poisoned");
        name == "getHandleList" || name == "default" || inner.handlers.contains_key(name)
    }

    pub fn keys(&self) -> Vec<String> {
        let inner = self.inner.read().expect("handle map poisoned");
        let mut list: Vec<String> = inner.handlers.keys().cloned().collect();
        if !list.iter().any(|k| k == "getHandleList") {
            list.push("getHandleList".to_string());
        }
        if !list.iter().any(|k| k == "default") {
            list.push("default".to_string());
        }
        list.sort();
        list
    }

    /// Execute a method. Returns `(is_static, Result<Value>)`.
    pub async fn call_with_kind(
        &self,
        name: &str,
        params: Value,
        endpoint: Arc<dyn RpcEndpoint>,
    ) -> (bool, Result<Value>) {
        if name == "getHandleList" {
            let keys = self.keys();
            return (true, Ok(Value::from(keys)));
        }

        let (entry, once_fn, default_handler) = {
            let mut inner = self.inner.write().expect("handle map poisoned");
            let entry = inner.handlers.get(name).cloned();
            if let Some(HandlerEntry::Once(slot)) = &entry {
                inner.handlers.remove(name);
                let taken = slot.lock().ok().and_then(|mut g| g.take());
                (None, taken, inner.default_handler.clone())
            } else {
                (entry, None, inner.default_handler.clone())
            }
        };

        if let Some(f) = once_fn {
            return (false, f(params, endpoint).await);
        }

        match entry {
            Some(HandlerEntry::Static(val)) => (true, Ok(val)),
            Some(HandlerEntry::Async(f)) => (false, f(params, endpoint).await),
            Some(HandlerEntry::Once(_)) => unreachable!(),
            None => (
                false,
                default_handler(name.to_string(), params, endpoint).await,
            ),
        }
    }

    pub async fn call(
        &self,
        name: &str,
        params: Value,
        endpoint: Arc<dyn RpcEndpoint>,
    ) -> Result<Value> {
        self.call_with_kind(name, params, endpoint).await.1
    }

    /// Convert a `Result<Value>` into a terminal wire `Frame`.
    pub fn result_to_frame(id: String, result: Result<Value>) -> Frame {
        match result {
            Ok(data) => {
                let opt = if data.is_null() { None } else { Some(data) };
                Frame::Response { id, data: opt }
            }
            Err(err) => Frame::Error {
                id,
                data: ErrorData::from_philia_error(&err),
            },
        }
    }

    /// Execute a request frame, optionally emitting an async ACK (`code: 2`) before completion.
    pub async fn execute_frame<F>(
        &self,
        id: String,
        name: String,
        data: Option<Value>,
        endpoint: Arc<dyn RpcEndpoint>,
        mut on_ack: F,
    ) -> Frame
    where
        F: FnMut(Option<f64>) + Send,
    {
        let params = data.unwrap_or(Value::Null);
        let (threshold, ack_time, always_ack) = self.async_settings();

        if name == "getHandleList" {
            return Self::result_to_frame(id, Ok(Value::from(self.keys())));
        }

        let is_static = {
            let inner = self.inner.read().expect("handle map poisoned");
            matches!(inner.handlers.get(&name), Some(HandlerEntry::Static(_)))
        };

        if is_static {
            let (_, res) = self.call_with_kind(&name, params, endpoint).await;
            return Self::result_to_frame(id, res);
        }

        if always_ack {
            on_ack(ack_time);
            let (_, res) = self.call_with_kind(&name, params, endpoint).await;
            return Self::result_to_frame(id, res);
        }

        if let Some(delay) = threshold {
            let fut = self.call_with_kind(&name, params, endpoint);
            tokio::pin!(fut);
            tokio::select! {
                (_, res) = &mut fut => Self::result_to_frame(id, res),
                () = tokio::time::sleep(delay) => {
                    on_ack(ack_time);
                    let (_, res) = fut.await;
                    Self::result_to_frame(id, res)
                }
            }
        } else {
            let (_, res) = self.call_with_kind(&name, params, endpoint).await;
            Self::result_to_frame(id, res)
        }
    }
}

#[derive(Debug, Clone)]
pub enum CacheState {
    InFlight {
        acknowledged: bool,
        time: Option<f64>,
    },
    Completed {
        frame: Frame,
        expires_at: Instant,
    },
}

/// Per-session request-ID reply cache with idle TTL expiration.
#[derive(Debug)]
pub struct ReplyCache {
    session: u64,
    ttl: Duration,
    entries: HashMap<String, CacheState>,
}

impl ReplyCache {
    pub fn new(ttl: Duration) -> Self {
        Self {
            session: 0,
            ttl,
            entries: HashMap::new(),
        }
    }

    pub fn session(&self) -> u64 {
        self.session
    }

    pub fn reset_session(&mut self) {
        self.session = self.session.wrapping_add(1);
        self.entries.clear();
    }

    pub fn set_ttl(&mut self, ttl: Duration) {
        self.ttl = ttl;
    }

    pub fn prune_expired(&mut self) {
        let now = Instant::now();
        self.entries.retain(|_, state| match state {
            CacheState::InFlight { .. } => true,
            CacheState::Completed { expires_at, .. } => *expires_at > now,
        });
    }

    /// Check cache state for an incoming request `id`.
    /// If not present (or expired), inserts `InFlight` and returns `None`.
    pub fn begin_or_get(&mut self, id: &str) -> Option<CacheState> {
        self.prune_expired();
        if let Some(state) = self.entries.get(id) {
            return Some(state.clone());
        }
        self.entries.insert(
            id.to_string(),
            CacheState::InFlight {
                acknowledged: false,
                time: None,
            },
        );
        None
    }

    pub fn mark_acknowledged(&mut self, session: u64, id: &str, time: Option<f64>) -> bool {
        if session != self.session {
            return false;
        }
        if let Some(CacheState::InFlight {
            acknowledged,
            time: stored_time,
        }) = self.entries.get_mut(id)
        {
            *acknowledged = true;
            *stored_time = time;
            return true;
        }
        false
    }

    pub fn complete(&mut self, session: u64, id: &str, frame: Frame) -> bool {
        if session != self.session {
            return false;
        }
        let expires_at = Instant::now() + self.ttl;
        self.entries
            .insert(id.to_string(), CacheState::Completed { frame, expires_at });
        true
    }
}
