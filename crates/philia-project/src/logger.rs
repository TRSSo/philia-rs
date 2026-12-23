use std::collections::VecDeque;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use philia_connect::RpcEndpoint;
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;

use crate::config::LoggerLevel;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct LoggerEvent {
    pub name: String,
    pub time: i64,
    pub level: LoggerLevel,
    pub data: Vec<String>,
}

struct LogFollower {
    level: LoggerLevel,
    handle: String,
    endpoint: Arc<dyn RpcEndpoint>,
}

pub struct LoggerManager {
    max_lines: usize,
    events: Mutex<VecDeque<LoggerEvent>>,
    followers: Mutex<Vec<LogFollower>>,
}

impl LoggerManager {
    pub fn new(max_lines: usize) -> Arc<Self> {
        Arc::new(Self {
            max_lines,
            events: Mutex::new(VecDeque::new()),
            followers: Mutex::new(Vec::new()),
        })
    }

    pub fn max_lines(&self) -> usize {
        self.max_lines
    }

    pub async fn log(&self, name: impl Into<String>, level: LoggerLevel, data: Vec<String>) {
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);
        self.push(LoggerEvent {
            name: name.into(),
            time: now_ms,
            level,
            data,
        })
        .await;
    }

    /// Appends an event into the ring buffer, evicting the oldest entry if `max_lines` is reached,
    /// and forwards the event to subscribed followers (auto-cleaning disconnected clients).
    pub async fn push(&self, event: LoggerEvent) {
        {
            let mut buf = self.events.lock().await;
            while self.max_lines > 0 && buf.len() >= self.max_lines {
                buf.pop_front();
            }
            buf.push_back(event.clone());
        }

        let targets: Vec<(String, String, Arc<dyn RpcEndpoint>)> = {
            let followers = self.followers.lock().await;
            followers
                .iter()
                .filter(|f| event.level >= f.level)
                .map(|f| {
                    (
                        f.endpoint.id().to_string(),
                        f.handle.clone(),
                        Arc::clone(&f.endpoint),
                    )
                })
                .collect()
        };

        let mut disconnected = Vec::new();
        for (client_id, handle, endpoint) in targets {
            if !endpoint.is_open() {
                disconnected.push(client_id);
                continue;
            }
            let payload = serde_json::to_value(&event).unwrap_or(serde_json::Value::Null);
            if endpoint.request_raw(&handle, payload).await.is_err() {
                disconnected.push(client_id);
            }
        }

        if !disconnected.is_empty() {
            let mut followers = self.followers.lock().await;
            followers.retain(|f| !disconnected.iter().any(|id| id == f.endpoint.id()));
        }
    }

    /// Queries buffered log events.
    /// - If `time` is `Some(t)` with `t < 0`, walks backwards from the newest entry and returns
    ///   up to `lines` matching entries in chronological order.
    /// - Otherwise, walks forward from oldest, filtering `event.level >= level` and
    ///   `event.time >= time` (when provided), returning up to `lines` entries.
    pub async fn get(
        &self,
        level: LoggerLevel,
        time: Option<i64>,
        lines: Option<usize>,
    ) -> Vec<LoggerEvent> {
        let buf = self.events.lock().await;
        if let Some(0) = lines {
            return Vec::new();
        }

        if matches!(time, Some(t) if t < 0) {
            let mut out = VecDeque::new();
            for e in buf.iter().rev() {
                if e.level < level {
                    continue;
                }
                out.push_front(e.clone());
                if let Some(limit) = lines
                    && out.len() == limit
                {
                    break;
                }
            }
            out.into_iter().collect()
        } else {
            let mut out = Vec::new();
            for e in buf.iter() {
                if e.level < level {
                    continue;
                }
                if let Some(t) = time
                    && e.time < t
                {
                    continue;
                }
                out.push(e.clone());
                if let Some(limit) = lines
                    && out.len() == limit
                {
                    break;
                }
            }
            out
        }
    }

    pub async fn follow(
        &self,
        level: LoggerLevel,
        handle: impl Into<String>,
        endpoint: Arc<dyn RpcEndpoint>,
    ) {
        self.followers.lock().await.push(LogFollower {
            level,
            handle: handle.into(),
            endpoint,
        });
    }

    pub async fn unfollow(&self, client_id: &str) {
        self.followers
            .lock()
            .await
            .retain(|f| f.endpoint.id() != client_id);
    }

    pub async fn follower_count(&self) -> usize {
        self.followers.lock().await.len()
    }

    pub async fn len(&self) -> usize {
        self.events.lock().await.len()
    }

    pub async fn is_empty(&self) -> bool {
        self.events.lock().await.is_empty()
    }
}
