use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use philia_connect::RpcEndpoint;
use philia_util::{PhiliaError, Result, new_ulid};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::Mutex;

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

pub type NoticeHandler =
  Arc<dyn Fn(Option<String>, String) -> BoxFuture<'static, Result<Option<String>>> + Send + Sync>;

fn now_epoch_ms() -> u64 {
  SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .unwrap_or_default()
    .as_millis() as u64
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum NoticePriority {
  Low,
  Normal,
  Urgent,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NoticeState {
  Pending,
  Submitting,
  RetryableError,
  Resolved,
  Expired,
  Cancelled,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum NoticeKind {
  Info,
  Text,
  Qr,
  Captcha,
  Select,
  Confirm,
  Form,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NoticeSelectOption {
  pub value: String,
  pub label: String,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub desc: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase")]
pub enum NoticePayload {
  Info {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    level: Option<String>,
  },
  #[serde(rename_all = "camelCase")]
  Text {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    placeholder: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pattern: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    input_mode: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    submit_label: Option<String>,
  },
  #[serde(rename_all = "camelCase")]
  Qr {
    content: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    image_data_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    status_text: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    refreshable: Option<bool>,
  },
  #[serde(rename_all = "camelCase")]
  Captcha {
    url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    ticket_label: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    instructions: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    allow_iframe: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    submit_label: Option<String>,
  },
  #[serde(rename_all = "camelCase")]
  Select {
    options: Vec<NoticeSelectOption>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    default_value: Option<String>,
  },
  #[serde(rename_all = "camelCase")]
  Confirm {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    confirm_label: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cancel_label: Option<String>,
  },
  #[serde(rename_all = "camelCase")]
  Form {
    schema: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    initial_values: Option<Value>,
  },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct NoticeItem {
  pub id: String,
  pub name: String,
  pub desc: String,
  pub input: bool,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub v: Option<u8>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub priority: Option<NoticePriority>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub state: Option<NoticeState>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub revision: Option<u32>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub created_at: Option<u64>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub updated_at: Option<u64>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub expires_at: Option<u64>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub attempt: Option<u32>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub max_attempts: Option<u32>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub last_error: Option<String>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub sensitive: Option<bool>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub dismissible: Option<bool>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub kind: Option<NoticeKind>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub payload: Option<NoticePayload>,
}

pub struct PublishNoticeOptions {
  pub id: Option<String>,
  pub name: String,
  pub desc: String,
  pub input: Option<bool>,
  pub kind: Option<NoticeKind>,
  pub payload: Option<NoticePayload>,
  pub priority: Option<NoticePriority>,
  pub expires_at: Option<u64>,
  pub max_attempts: Option<u32>,
  pub retry_on_error: Option<bool>,
  pub sensitive: Option<bool>,
  pub dismissible: Option<bool>,
  pub handler: Option<NoticeHandler>,
}

impl PublishNoticeOptions {
  pub fn new(name: impl Into<String>, desc: impl Into<String>) -> Self {
    Self {
      id: None,
      name: name.into(),
      desc: desc.into(),
      input: None,
      kind: None,
      payload: None,
      priority: None,
      expires_at: None,
      max_attempts: None,
      retry_on_error: None,
      sensitive: None,
      dismissible: None,
      handler: None,
    }
  }
}

#[derive(Debug, Clone, Default)]
pub struct NoticePatch {
  pub desc: Option<String>,
  pub payload: Option<NoticePayload>,
  pub expires_at: Option<u64>,
  pub priority: Option<NoticePriority>,
}

#[derive(Clone)]
struct NoticeEntry {
  item: NoticeItem,
  retry_on_error: bool,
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
    self
      .subscribers
      .lock()
      .await
      .insert(endpoint.id().to_string(), endpoint);
  }

  pub async fn remove_subscriber(&self, client_id: &str) {
    self.subscribers.lock().await.remove(client_id);
  }

  async fn broadcast(&self, method: &str, payload: Value) {
    let subs: Vec<Arc<dyn RpcEndpoint>> = {
      let mut map = self.subscribers.lock().await;
      map.retain(|_, ep| ep.is_open());
      map.values().cloned().collect()
    };
    for sub in subs {
      let _ = sub.request_raw(method, payload.clone()).await;
    }
  }

  /// Inserts a standard notice (100% backward-compatible with v1 callers) and broadcasts `newNotice`.
  pub async fn set(
    &self,
    name: impl Into<String>,
    desc: impl Into<String>,
    input: bool,
    handler: Option<NoticeHandler>,
  ) -> String {
    let mut opts = PublishNoticeOptions::new(name, desc);
    opts.input = Some(input);
    opts.handler = handler;
    self.publish(opts).await
  }

  /// Publishes a rich Notice v2 item (supporting QR, Captcha, Select, Form, retry budgets, and expiry).
  pub async fn publish(&self, opts: PublishNoticeOptions) -> String {
    let id = opts.id.unwrap_or_else(new_ulid);
    let now = now_epoch_ms();
    let inferred_input = opts
      .input
      .unwrap_or_else(|| opts.kind.is_some_and(|k| k != NoticeKind::Info));
    let kind = opts.kind.unwrap_or(if inferred_input {
      NoticeKind::Text
    } else {
      NoticeKind::Info
    });
    let max_attempts = opts
      .max_attempts
      .unwrap_or(if opts.retry_on_error == Some(true) {
        3
      } else {
        1
      });
    let retry_on_error = opts.retry_on_error.unwrap_or(max_attempts > 1);
    let dismissible = opts.dismissible.unwrap_or(!inferred_input);

    let item = NoticeItem {
      id: id.clone(),
      name: opts.name,
      desc: opts.desc,
      input: inferred_input,
      v: Some(2),
      priority: Some(opts.priority.unwrap_or(NoticePriority::Normal)),
      state: Some(NoticeState::Pending),
      revision: Some(1),
      created_at: Some(now),
      updated_at: Some(now),
      expires_at: opts.expires_at,
      attempt: Some(0),
      max_attempts: Some(max_attempts),
      last_error: None,
      sensitive: opts.sensitive,
      dismissible: Some(dismissible),
      kind: Some(kind),
      payload: opts.payload,
    };

    {
      let mut map = self.notices.lock().await;
      map.insert(
        id.clone(),
        NoticeEntry {
          item,
          retry_on_error,
          handler: opts.handler,
        },
      );
    }

    self.broadcast("newNotice", json!({})).await;
    id
  }

  /// Updates an active notice in place, increments its `revision`, and broadcasts `updateNotice`.
  pub async fn update(&self, id: &str, patch: NoticePatch) -> bool {
    let updated = {
      let mut map = self.notices.lock().await;
      let Some(entry) = map.get_mut(id) else {
        return false;
      };
      if let Some(desc) = patch.desc {
        entry.item.desc = desc;
      }
      if let Some(payload) = patch.payload {
        entry.item.payload = Some(payload);
      }
      if let Some(expires_at) = patch.expires_at {
        entry.item.expires_at = Some(expires_at);
      }
      if let Some(priority) = patch.priority {
        entry.item.priority = Some(priority);
      }
      entry.item.revision = Some(entry.item.revision.unwrap_or(1) + 1);
      entry.item.updated_at = Some(now_epoch_ms());
      entry.item.clone()
    };

    if let Ok(val) = serde_json::to_value(updated) {
      self.broadcast("updateNotice", val).await;
    }
    true
  }

  /// Cancels and removes an active notice, broadcasting `resolveNotice` with `state: "cancelled"`.
  pub async fn cancel(&self, id: &str, message: Option<String>) -> bool {
    let removed = self.notices.lock().await.remove(id).is_some();
    if removed {
      let mut payload = json!({ "id": id, "state": "cancelled" });
      if let Some(msg) = message {
        payload["message"] = Value::String(msg);
      }
      self.broadcast("resolveNotice", payload).await;
    }
    removed
  }

  pub async fn count(&self) -> usize {
    self.notices.lock().await.len()
  }

  pub async fn list(&self) -> Vec<NoticeItem> {
    let map = self.notices.lock().await;
    let mut items: Vec<NoticeItem> = map.values().map(|e| e.item.clone()).collect();
    items.sort_by_key(|i| i.created_at.unwrap_or(0));
    items
  }

  pub async fn handle(
    &self,
    id: &str,
    data: Option<String>,
    client_id: &str,
  ) -> Result<Option<String>> {
    self.handle_v2(id, data, None, None, client_id).await
  }

  /// Handles a Notice v2 submission or cancellation with optimistic `revision` concurrency and retryable errors.
  pub async fn handle_v2(
    &self,
    id: &str,
    data: Option<String>,
    revision: Option<u32>,
    action: Option<&str>,
    client_id: &str,
  ) -> Result<Option<String>> {
    let now = now_epoch_ms();
    let act = action.unwrap_or("submit");

    enum Step {
      Expired,
      Cancelled,
      ImmediateResolve,
      Invoke {
        handler: NoticeHandler,
        can_retry: bool,
      },
    }

    let step = {
      let mut map = self.notices.lock().await;
      let Some(entry) = map.get_mut(id) else {
        return Err(PhiliaError::msg(format!("notice not found: {id}")));
      };
      if entry.item.state == Some(NoticeState::Submitting) {
        return Err(PhiliaError::msg(format!(
          "notice is already submitting: {id}"
        )));
      }
      if let (Some(req_rev), Some(cur_rev)) = (revision, entry.item.revision)
        && req_rev != cur_rev
      {
        return Err(PhiliaError::msg(format!(
          "notice revision mismatch (expected {cur_rev}, got {req_rev})"
        )));
      }
      if entry.item.expires_at.is_some_and(|exp| now >= exp) {
        map.remove(id);
        Step::Expired
      } else if act == "cancel" {
        if entry.item.dismissible == Some(false) {
          return Err(PhiliaError::msg(format!(
            "notice cannot be dismissed: {id}"
          )));
        }
        map.remove(id);
        Step::Cancelled
      } else if let Some(ref handler) = entry.handler {
        let cur_attempt = entry.item.attempt.unwrap_or(0);
        let max_attempts = entry.item.max_attempts.unwrap_or(1);
        let can_retry = entry.retry_on_error && (cur_attempt + 1 < max_attempts);
        entry.item.state = Some(NoticeState::Submitting);
        entry.item.attempt = Some(cur_attempt + 1);
        entry.item.updated_at = Some(now);
        Step::Invoke {
          handler: Arc::clone(handler),
          can_retry,
        }
      } else {
        map.remove(id);
        Step::ImmediateResolve
      }
    };

    match step {
      Step::Expired => {
        self
          .broadcast("resolveNotice", json!({ "id": id, "state": "expired" }))
          .await;
        Err(PhiliaError::msg(format!("notice expired: {id}")))
      }
      Step::Cancelled => {
        self
          .broadcast("resolveNotice", json!({ "id": id, "state": "cancelled" }))
          .await;
        Ok(None)
      }
      Step::ImmediateResolve => {
        self
          .broadcast("resolveNotice", json!({ "id": id, "state": "resolved" }))
          .await;
        Ok(None)
      }
      Step::Invoke { handler, can_retry } => match handler(data, client_id.to_string()).await {
        Ok(res) => {
          self.notices.lock().await.remove(id);
          let mut payload = json!({ "id": id, "state": "resolved" });
          if let Some(ref msg) = res {
            payload["message"] = Value::String(msg.clone());
          }
          self.broadcast("resolveNotice", payload).await;
          Ok(res)
        }
        Err(err) => {
          let err_msg = err.to_string();
          let mut updated_item = None;
          let mut removed = false;
          {
            let mut map = self.notices.lock().await;
            if let Some(entry) = map.get_mut(id) {
              if can_retry {
                entry.item.state = Some(NoticeState::RetryableError);
                entry.item.last_error = Some(err_msg.clone());
                entry.item.revision = Some(entry.item.revision.unwrap_or(1) + 1);
                entry.item.updated_at = Some(now_epoch_ms());
                updated_item = Some(entry.item.clone());
              } else {
                map.remove(id);
                removed = true;
              }
            }
          }

          if let Some(item) = updated_item {
            if let Ok(val) = serde_json::to_value(item) {
              self.broadcast("updateNotice", val).await;
            }
          } else if removed {
            self
              .broadcast(
                "resolveNotice",
                json!({ "id": id, "state": "cancelled", "message": err_msg }),
              )
              .await;
          }
          Err(err)
        }
      },
    }
  }
}
