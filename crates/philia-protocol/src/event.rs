use crate::types::{EventSubscription, PhiliaEvent};
use philia_connect::RpcEndpoint;
use std::collections::{BTreeMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};
use tracing::error;

/// Maximum number of recent published events retained for `resume_from_seq` replay.
pub const EVENT_REPLAY_CAPACITY: usize = 256;

#[derive(Clone)]
struct SubscriptionEntry {
  endpoint: Arc<dyn RpcEndpoint>,
  subscription: EventSubscription,
}

#[derive(Default)]
struct ReplayState {
  next_seq: u64,
  buffer: VecDeque<PhiliaEvent>,
}

/// Routes incoming [`PhiliaEvent`] values to subscribed [`RpcEndpoint`] listeners.
///
/// Mirrors the behavior of TypeScript `EventHandle`:
/// - Never mutates caller-supplied subscriptions.
/// - Deduplicates identical `(endpoint_id, subscription)` entries.
/// - Returns all currently registered subscriptions for the calling endpoint from
///   [`Self::receive`] and [`Self::unreceive`] (with an empty `subs` slice acting as a pure query).
/// - Dispatches across both wildcard (`{type}.`) and scene-specific (`{type}.{scene}`) buckets.
/// - Evaluates `uid` and `gid` [`philia_util::ModeMatch`] filters.
/// - Prunes disconnected endpoints (`!endpoint.is_open()`) without skipping live listeners.
/// - Isolates per-subscriber errors so one failure never blocks siblings.
/// - Assigns monotonic sequence numbers and keeps a bounded 256-entry ring buffer for replay.
#[derive(Clone, Default)]
pub struct EventRouter {
  handles: Arc<Mutex<BTreeMap<String, Vec<SubscriptionEntry>>>>,
  replay: Arc<Mutex<ReplayState>>,
}

impl EventRouter {
  pub fn new() -> Self {
    Self::default()
  }

  fn bucket_key(event_type: &str, scene: Option<&str>) -> String {
    format!("{event_type}.{}", scene.unwrap_or(""))
  }

  fn normalize_subscription(mut sub: EventSubscription) -> EventSubscription {
    if sub.scene.as_deref() == Some("") {
      sub.scene = None;
    }
    sub
  }

  fn matches_subscription(sub: &EventSubscription, event: &PhiliaEvent) -> bool {
    if sub.event_type != event.event_type {
      return false;
    }
    if let Some(ref scene) = sub.scene
      && !scene.is_empty()
      && scene != &event.scene
    {
      return false;
    }
    if let Some(ref uid_match) = sub.uid
      && !uid_match.matches(&event.user.id)
    {
      return false;
    }
    if let Some(ref gid_match) = sub.gid {
      let matched = event
        .group
        .as_ref()
        .map(|g| gid_match.matches(&g.id))
        .unwrap_or(false);
      if !matched {
        return false;
      }
    }
    true
  }

  fn collect_for_endpoint(
    map: &BTreeMap<String, Vec<SubscriptionEntry>>,
    endpoint_id: &str,
  ) -> Vec<EventSubscription> {
    let mut list = Vec::new();
    for entries in map.values() {
      for entry in entries {
        if entry.endpoint.id() == endpoint_id {
          list.push(entry.subscription.clone());
        }
      }
    }
    list
  }

  pub fn list(&self, endpoint_id: &str) -> Vec<EventSubscription> {
    let map = self.handles.lock().unwrap_or_else(|e| e.into_inner());
    Self::collect_for_endpoint(&map, endpoint_id)
  }

  /// Return deduplicated active subscribed endpoints supporting reverse RPC, lazily pruning closed ones.
  pub fn active_endpoints(&self) -> Vec<Arc<dyn RpcEndpoint>> {
    let mut map = self.handles.lock().unwrap_or_else(|e| e.into_inner());
    let mut seen: HashSet<String> = HashSet::new();
    let mut out = Vec::new();
    map.retain(|_, entries| {
      entries.retain(|entry| entry.endpoint.is_open());
      for entry in entries.iter() {
        if entry.endpoint.supports_reverse_rpc() && seen.insert(entry.endpoint.id().to_string()) {
          out.push(Arc::clone(&entry.endpoint));
        }
      }
      !entries.is_empty()
    });
    out
  }

  pub fn latest_seq(&self) -> u64 {
    self
      .replay
      .lock()
      .unwrap_or_else(|e| e.into_inner())
      .next_seq
  }

  /// Return buffered events with `seq > since_seq` matching any subscription in `subs`.
  pub fn replay_since(
    &self,
    since_seq: u64,
    subs: &[EventSubscription],
  ) -> Vec<(String, PhiliaEvent)> {
    let state = self.replay.lock().unwrap_or_else(|e| e.into_inner());
    let mut out = Vec::new();
    for ev in &state.buffer {
      let Some(seq) = ev.seq else {
        continue;
      };
      if seq <= since_seq {
        continue;
      }
      for sub in subs {
        if Self::matches_subscription(sub, ev) {
          out.push((sub.handle.clone(), ev.clone()));
        }
      }
    }
    out
  }

  pub fn receive(
    &self,
    subs: Vec<EventSubscription>,
    endpoint: Arc<dyn RpcEndpoint>,
  ) -> Vec<EventSubscription> {
    if !endpoint.supports_reverse_rpc() {
      return Vec::new();
    }
    let mut map = self.handles.lock().unwrap_or_else(|e| e.into_inner());
    let endpoint_id = endpoint.id();
    for sub in subs {
      let sub = Self::normalize_subscription(sub);
      let key = Self::bucket_key(&sub.event_type, sub.scene.as_deref());
      let entries = map.entry(key).or_default();
      let exists = entries
        .iter()
        .any(|e| e.endpoint.id() == endpoint_id && e.subscription == sub);
      if !exists {
        entries.push(SubscriptionEntry {
          endpoint: Arc::clone(&endpoint),
          subscription: sub,
        });
      }
    }
    Self::collect_for_endpoint(&map, endpoint_id)
  }

  /// Register subscriptions and return both the active subscriptions and any buffered
  /// events with `seq > resume_from_seq` matching those subscriptions.
  pub fn receive_with_resume(
    &self,
    subs: Vec<EventSubscription>,
    endpoint: Arc<dyn RpcEndpoint>,
    resume_from_seq: Option<u64>,
  ) -> (Vec<EventSubscription>, Vec<(String, PhiliaEvent)>) {
    let list = self.receive(subs, endpoint);
    let missed = match resume_from_seq {
      Some(since) => self.replay_since(since, &list),
      None => Vec::new(),
    };
    (list, missed)
  }

  /// Replay missed events (`seq > resume_from_seq`) matching `subs` to `endpoint`.
  pub async fn replay_missed(
    &self,
    since_seq: u64,
    subs: &[EventSubscription],
    endpoint: Arc<dyn RpcEndpoint>,
  ) {
    let missed = self.replay_since(since_seq, subs);
    for (handle, ev) in missed {
      if !endpoint.is_open() {
        break;
      }
      let payload = match serde_json::to_value(&ev) {
        Ok(v) => v,
        Err(err) => {
          error!(event_id = %ev.id, error = %err, "failed to serialize replayed event");
          continue;
        }
      };
      if let Err(err) = endpoint.request_raw(&handle, payload).await {
        error!(
          endpoint_id = %endpoint.id(),
          handle = %handle,
          error = %err,
          "replayed event handler returned error"
        );
      }
    }
  }

  pub fn unreceive(
    &self,
    subs: Vec<EventSubscription>,
    endpoint_id: &str,
  ) -> Vec<EventSubscription> {
    let mut map = self.handles.lock().unwrap_or_else(|e| e.into_inner());
    for sub in subs {
      let sub = Self::normalize_subscription(sub);
      let key = Self::bucket_key(&sub.event_type, sub.scene.as_deref());
      if let Some(entries) = map.get_mut(&key) {
        entries.retain(|e| !(e.endpoint.id() == endpoint_id && e.subscription == sub));
        if entries.is_empty() {
          map.remove(&key);
        }
      }
    }
    Self::collect_for_endpoint(&map, endpoint_id)
  }

  /// Dispatch a synthetic event (with `seq` omitted) exclusively to a single target endpoint
  /// without incrementing `next_seq`, mutating the replay buffer, or broadcasting to siblings.
  pub fn dispatch_synthetic(&self, target_endpoint_id: &str, event: &PhiliaEvent) -> usize {
    let mut synthetic = event.clone();
    synthetic.seq = None;

    let wildcard_key = Self::bucket_key(&synthetic.event_type, None);
    let specific_key = Self::bucket_key(&synthetic.event_type, Some(&synthetic.scene));
    let keys: Vec<String> = if wildcard_key == specific_key {
      vec![wildcard_key]
    } else {
      vec![wildcard_key, specific_key]
    };

    let targets: Vec<(Arc<dyn RpcEndpoint>, String)> = {
      let mut map = self.handles.lock().unwrap_or_else(|e| e.into_inner());
      let mut out = Vec::new();
      for key in &keys {
        let mut remove_bucket = false;
        if let Some(entries) = map.get_mut(key) {
          entries.retain(|entry| entry.endpoint.is_open());
          for entry in entries.iter() {
            if !entry.endpoint.supports_reverse_rpc() || entry.endpoint.id() != target_endpoint_id {
              continue;
            }
            if !Self::matches_subscription(&entry.subscription, &synthetic) {
              continue;
            }
            out.push((
              Arc::clone(&entry.endpoint),
              entry.subscription.handle.clone(),
            ));
          }
          remove_bucket = entries.is_empty();
        }
        if remove_bucket {
          map.remove(key);
        }
      }
      out
    };

    if targets.is_empty() {
      return 0;
    }

    let Ok(mut payload) = serde_json::to_value(&synthetic) else {
      return 0;
    };
    if let Some(obj) = payload.as_object_mut() {
      obj.remove("seq");
    }

    let count = targets.len();
    for (endpoint, handle) in targets {
      let p = payload.clone();
      tokio::spawn(async move {
        if let Err(err) = endpoint.request_raw(&handle, p).await {
          error!(
            endpoint_id = %endpoint.id(),
            handle = %handle,
            error = %err,
            "synthetic event handler returned error"
          );
        }
      });
    }
    count
  }

  pub async fn publish(&self, event: &PhiliaEvent) {
    let mut stamped = event.clone();
    {
      let mut state = self.replay.lock().unwrap_or_else(|e| e.into_inner());
      let seq = match stamped.seq {
        Some(existing) if existing > 0 => {
          if existing > state.next_seq {
            state.next_seq = existing;
          }
          existing
        }
        _ => {
          state.next_seq += 1;
          stamped.seq = Some(state.next_seq);
          state.next_seq
        }
      };
      let _ = seq;
      state.buffer.push_back(stamped.clone());
      while state.buffer.len() > EVENT_REPLAY_CAPACITY {
        state.buffer.pop_front();
      }
    }

    let wildcard_key = Self::bucket_key(&stamped.event_type, None);
    let specific_key = Self::bucket_key(&stamped.event_type, Some(&stamped.scene));
    let keys: Vec<String> = if wildcard_key == specific_key {
      vec![wildcard_key]
    } else {
      vec![wildcard_key, specific_key]
    };

    let targets: Vec<(Arc<dyn RpcEndpoint>, String)> = {
      let mut map = self.handles.lock().unwrap_or_else(|e| e.into_inner());
      let mut out = Vec::new();
      for key in &keys {
        let mut remove_bucket = false;
        if let Some(entries) = map.get_mut(key) {
          entries.retain(|e| e.endpoint.is_open());
          for entry in entries.iter() {
            if let Some(ref uid_match) = entry.subscription.uid
              && !uid_match.matches(&stamped.user.id)
            {
              continue;
            }
            if let Some(ref gid_match) = entry.subscription.gid {
              let matched = stamped
                .group
                .as_ref()
                .map(|g| gid_match.matches(&g.id))
                .unwrap_or(false);
              if !matched {
                continue;
              }
            }
            out.push((
              Arc::clone(&entry.endpoint),
              entry.subscription.handle.clone(),
            ));
          }
          if entries.is_empty() {
            remove_bucket = true;
          }
        }
        if remove_bucket {
          map.remove(key);
        }
      }
      out
    };

    if targets.is_empty() {
      return;
    }

    let payload = match serde_json::to_value(&stamped) {
      Ok(v) => v,
      Err(err) => {
        error!(event_id = %stamped.id, error = %err, "failed to serialize event");
        return;
      }
    };

    for (endpoint, handle) in targets {
      if let Err(err) = endpoint.request_raw(&handle, payload.clone()).await {
        error!(
            endpoint_id = %endpoint.id(),
            handle = %handle,
            error = %err,
            "event handler returned error"
        );
      }
    }
  }

  pub fn subscriber_count(&self, key: &str) -> usize {
    self
      .handles
      .lock()
      .unwrap_or_else(|e| e.into_inner())
      .get(key)
      .map(Vec::len)
      .unwrap_or(0)
  }

  pub fn bucket_count(&self) -> usize {
    self.handles.lock().unwrap_or_else(|e| e.into_inner()).len()
  }

  pub fn has_bucket(&self, key: &str) -> bool {
    self
      .handles
      .lock()
      .unwrap_or_else(|e| e.into_inner())
      .contains_key(key)
  }
}
