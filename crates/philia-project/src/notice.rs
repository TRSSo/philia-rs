use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use philia_connect::RpcEndpoint;
use philia_util::{PhiliaError, Result, new_ulid};
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::sync::Mutex;

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

pub type NoticeHandler =
    Arc<dyn Fn(Option<String>, String) -> BoxFuture<'static, Result<Option<String>>> + Send + Sync>;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct NoticeItem {
    pub id: String,
    pub name: String,
    pub desc: String,
    pub input: bool,
}

struct NoticeEntry {
    name: String,
    desc: String,
    input: bool,
    handler: Option<NoticeHandler>,
}

#[derive(Default)]
pub struct NoticeManager {
    notices: Mutex<HashMap<String, NoticeEntry>>,
    subscribers: Mutex<HashMap<String, Arc<dyn RpcEndpoint>>>,
}

impl NoticeManager {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub async fn add_subscriber(&self, endpoint: Arc<dyn RpcEndpoint>) {
        self.subscribers
            .lock()
            .await
            .insert(endpoint.id().to_string(), endpoint);
    }

    pub async fn remove_subscriber(&self, client_id: &str) {
        self.subscribers.lock().await.remove(client_id);
    }

    /// Inserts a notice first, then broadcasts `newNotice` to all active subscribers.
    pub async fn set(
        &self,
        name: impl Into<String>,
        desc: impl Into<String>,
        input: bool,
        handler: Option<NoticeHandler>,
    ) -> String {
        let id = new_ulid();
        {
            let mut map = self.notices.lock().await;
            map.insert(
                id.clone(),
                NoticeEntry {
                    name: name.into(),
                    desc: desc.into(),
                    input,
                    handler,
                },
            );
        }

        let subs: Vec<Arc<dyn RpcEndpoint>> = {
            let map = self.subscribers.lock().await;
            map.values().cloned().collect()
        };
        for sub in subs {
            let _ = sub.request_raw("newNotice", json!({})).await;
        }
        id
    }

    pub async fn count(&self) -> usize {
        self.notices.lock().await.len()
    }

    pub async fn list(&self) -> Vec<NoticeItem> {
        let map = self.notices.lock().await;
        map.iter()
            .map(|(id, entry)| NoticeItem {
                id: id.clone(),
                name: entry.name.clone(),
                desc: entry.desc.clone(),
                input: entry.input,
            })
            .collect()
    }

    /// Removes the notice and executes its handler if present.
    pub async fn handle(
        &self,
        id: &str,
        data: Option<String>,
        client_id: &str,
    ) -> Result<Option<String>> {
        let entry = {
            let mut map = self.notices.lock().await;
            map.remove(id)
        };
        let Some(entry) = entry else {
            return Err(PhiliaError::msg(format!("notice not found: {id}")));
        };
        match entry.handler {
            Some(handler) => handler(data, client_id.to_string()).await,
            None => Ok(None),
        }
    }
}
