use crate::types::{EventSubscription, PhiliaEvent};
use philia_connect::RpcEndpoint;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tracing::error;

#[derive(Clone)]
struct SubscriptionEntry {
    endpoint: Arc<dyn RpcEndpoint>,
    subscription: EventSubscription,
}

/// Routes incoming [`PhiliaEvent`] values to subscribed [`RpcEndpoint`] listeners.
///
/// Mirrors the behavior of TypeScript `EventHandle`:
/// - Never mutates caller-supplied subscriptions.
/// - Deduplicates identical `(endpoint_id, subscription)` entries.
/// - Dispatches across both wildcard (`{type}.`) and scene-specific (`{type}.{scene}`) buckets.
/// - Evaluates `uid` and `gid` [`philia_util::ModeMatch`] filters.
/// - Prunes disconnected endpoints (`!endpoint.is_open()`) without skipping live listeners.
/// - Isolates per-subscriber errors so one failure never blocks siblings.
#[derive(Clone, Default)]
pub struct EventRouter {
    handles: Arc<Mutex<HashMap<String, Vec<SubscriptionEntry>>>>,
}

impl EventRouter {
    pub fn new() -> Self {
        Self::default()
    }

    fn bucket_key(event_type: &str, scene: Option<&str>) -> String {
        format!("{event_type}.{}", scene.unwrap_or(""))
    }

    pub fn receive(&self, subs: Vec<EventSubscription>, endpoint: Arc<dyn RpcEndpoint>) {
        let mut map = self.handles.lock().unwrap_or_else(|e| e.into_inner());
        let endpoint_id = endpoint.id();
        for sub in subs {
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
    }

    pub fn unreceive(&self, subs: Vec<EventSubscription>, endpoint_id: &str) {
        let mut map = self.handles.lock().unwrap_or_else(|e| e.into_inner());
        for sub in subs {
            let key = Self::bucket_key(&sub.event_type, sub.scene.as_deref());
            if let Some(entries) = map.get_mut(&key) {
                entries.retain(|e| !(e.endpoint.id() == endpoint_id && e.subscription == sub));
                if entries.is_empty() {
                    map.remove(&key);
                }
            }
        }
    }

    pub async fn publish(&self, event: &PhiliaEvent) {
        let wildcard_key = Self::bucket_key(&event.event_type, None);
        let specific_key = Self::bucket_key(&event.event_type, Some(&event.scene));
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
                            && !uid_match.matches(&event.user.id)
                        {
                            continue;
                        }
                        if let Some(ref gid_match) = entry.subscription.gid {
                            let matched = event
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

        let payload = match serde_json::to_value(event) {
            Ok(v) => v,
            Err(err) => {
                error!(event_id = %event.id, error = %err, "failed to serialize event");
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
        self.handles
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
        self.handles
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains_key(key)
    }
}
