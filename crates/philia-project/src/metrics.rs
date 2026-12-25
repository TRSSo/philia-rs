use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex, RwLock as StdRwLock};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use philia_connect::{Frame, FrameDirection, FrameObserver, RpcEndpoint};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use tokio::sync::Mutex;

use crate::schema::SECRET_MASK;

const MAX_PREVIEW_CHARS: usize = 4096;
const MAX_CORRELATION_ENTRIES: usize = 2048;

fn now_epoch_ms() -> u64 {
  SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .unwrap_or_default()
    .as_millis() as u64
}

fn is_secret_key(key: &str) -> bool {
  matches!(
    key.to_ascii_lowercase().as_str(),
    "passwd"
      | "password"
      | "pass"
      | "secret"
      | "access_token"
      | "refresh_token"
      | "token"
      | "authorization"
      | "cookie"
      | "cookies"
      | "ticket"
      | "sms_code"
      | "otp"
      | "api_key"
      | "apikey"
      | "sign_api_token"
  )
}

fn summarize_json_value(val: &Value, depth: usize) -> Value {
  match val {
    Value::Null | Value::Bool(_) | Value::Number(_) => val.clone(),
    Value::String(s) => {
      if (s.starts_with("base64://") || s.starts_with("data:")) && s.len() > 96 {
        Value::String(format!("[DataURI {} chars]", s.len()))
      } else if s.chars().count() > 512 {
        let prefix: String = s.chars().take(512).collect();
        Value::String(format!("{prefix}…(+{} chars)", s.len() - prefix.len()))
      } else {
        val.clone()
      }
    }
    Value::Array(arr) => {
      if depth >= 5 {
        return Value::String(format!("[Array({})]", arr.len()));
      }
      // Detect JSON Buffer / byte array heuristic
      if arr.len() > 24
        && arr
          .iter()
          .take(24)
          .all(|x| x.as_u64().is_some_and(|n| n <= 255))
      {
        return Value::String(format!("[Binary {} bytes]", arr.len()));
      }
      let mut out: Vec<Value> = arr
        .iter()
        .take(20)
        .map(|item| summarize_json_value(item, depth + 1))
        .collect();
      if arr.len() > 20 {
        out.push(Value::String(format!("…(+{} items)", arr.len() - 20)));
      }
      Value::Array(out)
    }
    Value::Object(map) => {
      if depth >= 5 {
        return Value::String("[Object]".to_string());
      }
      if map.get("type").and_then(Value::as_str) == Some("Buffer")
        && let Some(data) = map.get("data").and_then(Value::as_array)
      {
        return Value::String(format!("[Binary {} bytes]", data.len()));
      }
      let mut out = Map::new();
      for (idx, (k, v)) in map.iter().enumerate() {
        if idx >= 40 {
          out.insert(
            "__truncatedKeys".to_string(),
            Value::Number((map.len() - 40).into()),
          );
          break;
        }
        if is_secret_key(k) && !v.is_null() && v.as_str() != Some("") {
          out.insert(k.clone(), Value::String(SECRET_MASK.to_string()));
        } else {
          out.insert(k.clone(), summarize_json_value(v, depth + 1));
        }
      }
      Value::Object(out)
    }
  }
}

pub fn format_packet_preview(payload: Option<&Value>) -> String {
  let Some(val) = payload else {
    return String::new();
  };
  let summarized = summarize_json_value(val, 0);
  let json_str = serde_json::to_string(&summarized).unwrap_or_else(|_| "[Unserializable]".into());
  if json_str.len() > MAX_PREVIEW_CHARS {
    let mut end = MAX_PREVIEW_CHARS;
    while !json_str.is_char_boundary(end) {
      end -= 1;
    }
    format!("{}…", &json_str[..end])
  } else {
    json_str
  }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct DataPlanePeerDto {
  pub id: String,
  pub name: String,
  pub open: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct DataPlaneConnectionSnapshotDto {
  pub has_data_plane: bool,
  pub active_count: usize,
  pub peers: Vec<DataPlanePeerDto>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ProcessMetricsDto {
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub active_connections: Option<usize>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub peers: Option<Vec<DataPlanePeerDto>>,
  pub pid: u32,
  pub started_at: u64,
  pub uptime_ms: u64,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub rss_bytes: Option<u64>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub heap_used_bytes: Option<u64>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub cpu_user_micros: Option<u64>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub cpu_system_micros: Option<u64>,
  pub rx_frames: u64,
  pub tx_frames: u64,
  pub inbound_events: u64,
  pub api_calls: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct RpcPacketEventDto {
  pub id: String,
  pub ts: u64,
  pub peer_id: String,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub peer_name: Option<String>,
  pub direction: FrameDirection,
  pub kind: String,
  pub method: String,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub duration_ms: Option<u64>,
  pub size_bytes: usize,
  pub preview_json: String,
}

type PacketTapFn = Arc<dyn Fn(FrameDirection, &str, &Frame, usize) + Send + Sync>;

/// Zero-overhead atomic counters + opt-in packet tap shared by a project's data-plane RPC sessions.
#[derive(Default)]
pub struct DataPlaneMetrics {
  pub rx_frames: AtomicU64,
  pub tx_frames: AtomicU64,
  pub inbound_events: AtomicU64,
  pub api_calls: AtomicU64,
  peers: StdRwLock<HashMap<String, DataPlanePeerDto>>,
  taps: StdRwLock<HashMap<u64, PacketTapFn>>,
  next_tap_id: AtomicU64,
}

impl DataPlaneMetrics {
  pub fn new() -> Arc<Self> {
    Arc::new(Self::default())
  }

  pub fn register_peer(&self, id: impl Into<String>, name: impl Into<String>) {
    let id_str = id.into();
    if id_str.is_empty() {
      return;
    }
    let name_str = name.into();
    if let Ok(mut map) = self.peers.write() {
      map.insert(
        id_str.clone(),
        DataPlanePeerDto {
          id: id_str,
          name: if name_str.is_empty() {
            "Philia".to_string()
          } else {
            name_str
          },
          open: true,
        },
      );
    }
  }

  pub fn unregister_peer(&self, id: &str) {
    if let Ok(mut map) = self.peers.write() {
      map.remove(id);
    }
  }

  pub fn list_peers(&self) -> Vec<DataPlanePeerDto> {
    self
      .peers
      .read()
      .ok()
      .map(|m| m.values().cloned().collect())
      .unwrap_or_default()
  }

  pub fn add_tap(&self, tap: PacketTapFn) -> u64 {
    let id = self.next_tap_id.fetch_add(1, Ordering::Relaxed) + 1;
    if let Ok(mut map) = self.taps.write() {
      map.insert(id, tap);
    }
    id
  }

  pub fn remove_tap(&self, id: u64) {
    if let Ok(mut map) = self.taps.write() {
      map.remove(&id);
    }
  }

  pub fn has_taps(&self) -> bool {
    self.taps.read().ok().is_some_and(|m| !m.is_empty())
  }

  pub fn make_frame_observer(self: &Arc<Self>) -> FrameObserver {
    let metrics = Arc::clone(self);
    Arc::new(move |direction, peer_id, frame, size_bytes| {
      if !peer_id.is_empty()
        && metrics
          .peers
          .read()
          .ok()
          .is_some_and(|m| !m.contains_key(peer_id))
      {
        metrics.register_peer(peer_id, "Philia");
      }
      match direction {
        FrameDirection::Rx => {
          metrics.rx_frames.fetch_add(1, Ordering::Relaxed);
        }
        FrameDirection::Tx => {
          metrics.tx_frames.fetch_add(1, Ordering::Relaxed);
        }
      }

      if let Frame::Request { name, data, .. } = frame
        && name != "heartbeat"
      {
        let is_event = data.as_ref().and_then(Value::as_object).is_some_and(|obj| {
          matches!(
            obj.get("type").and_then(Value::as_str),
            Some("message" | "notice" | "request")
          ) && obj.get("scene").and_then(Value::as_str).is_some()
        });
        if is_event {
          metrics.inbound_events.fetch_add(1, Ordering::Relaxed);
        } else {
          metrics.api_calls.fetch_add(1, Ordering::Relaxed);
        }
      }

      let active_taps: Vec<PacketTapFn> = metrics
        .taps
        .read()
        .ok()
        .map(|m| m.values().cloned().collect())
        .unwrap_or_default();
      for tap in active_taps {
        tap(direction, peer_id, frame, size_bytes);
      }
    })
  }
}

#[cfg(target_os = "linux")]
fn read_os_process_usage() -> (Option<u64>, Option<u64>, Option<u64>) {
  let rss = std::fs::read_to_string("/proc/self/statm")
    .ok()
    .and_then(|s| s.split_whitespace().nth(1)?.parse::<u64>().ok())
    .map(|pages| pages.saturating_mul(4096));

  // /proc/self/stat fields after ") ": state(0), ppid(1), ..., utime(11), stime(12) at 100 Hz ticks
  let (cpu_user, cpu_sys) = std::fs::read_to_string("/proc/self/stat")
    .ok()
    .and_then(|stat| {
      let (_, after_comm) = stat.rsplit_once(") ")?;
      let cols: Vec<&str> = after_comm.split_whitespace().collect();
      let uticks = cols.get(11)?.parse::<u64>().ok()?;
      let sticks = cols.get(12)?.parse::<u64>().ok()?;
      // 100 ticks/sec -> 10_000 micros/tick
      Some((
        Some(uticks.saturating_mul(10_000)),
        Some(sticks.saturating_mul(10_000)),
      ))
    })
    .unwrap_or((None, None));

  (rss, cpu_user, cpu_sys)
}

#[cfg(not(target_os = "linux"))]
fn read_os_process_usage() -> (Option<u64>, Option<u64>, Option<u64>) {
  (None, None, None)
}

#[derive(Clone)]
struct PacketFollower {
  handle: String,
  include_heartbeat: bool,
  endpoint: Arc<dyn RpcEndpoint>,
}

#[derive(Default)]
struct CorrelationMap {
  order: VecDeque<String>,
  entries: HashMap<String, (String, Instant)>,
}

pub struct MetricsManager {
  started_at_ms: u64,
  started_instant: Instant,
  data_plane: Option<Arc<DataPlaneMetrics>>,
  followers: Arc<StdRwLock<HashMap<String, PacketFollower>>>,
  correlation: Arc<StdMutex<CorrelationMap>>,
  tap_registration: Mutex<Option<(Arc<DataPlaneMetrics>, u64)>>,
}

impl MetricsManager {
  pub fn new(data_plane: Option<Arc<DataPlaneMetrics>>) -> Arc<Self> {
    Arc::new(Self {
      started_at_ms: now_epoch_ms(),
      started_instant: Instant::now(),
      data_plane,
      followers: Arc::new(StdRwLock::new(HashMap::new())),
      correlation: Arc::new(StdMutex::new(CorrelationMap::default())),
      tap_registration: Mutex::new(None),
    })
  }

  pub fn list_connections(&self) -> DataPlaneConnectionSnapshotDto {
    match &self.data_plane {
      Some(dp) => {
        let peers = dp.list_peers();
        let active_count = peers.iter().filter(|p| p.open).count();
        DataPlaneConnectionSnapshotDto {
          has_data_plane: true,
          active_count,
          peers,
        }
      }
      None => DataPlaneConnectionSnapshotDto {
        has_data_plane: false,
        active_count: 0,
        peers: Vec::new(),
      },
    }
  }

  pub fn get(&self) -> ProcessMetricsDto {
    let (rss_bytes, cpu_user_micros, cpu_system_micros) = read_os_process_usage();
    let snap = self.list_connections();
    let (rx_frames, tx_frames, inbound_events, api_calls) = match &self.data_plane {
      Some(dp) => (
        dp.rx_frames.load(Ordering::Relaxed),
        dp.tx_frames.load(Ordering::Relaxed),
        dp.inbound_events.load(Ordering::Relaxed),
        dp.api_calls.load(Ordering::Relaxed),
      ),
      None => (0, 0, 0, 0),
    };
    ProcessMetricsDto {
      active_connections: Some(snap.active_count),
      peers: Some(snap.peers),
      pid: std::process::id(),
      started_at: self.started_at_ms,
      uptime_ms: self.started_instant.elapsed().as_millis() as u64,
      rss_bytes,
      heap_used_bytes: None,
      cpu_user_micros,
      cpu_system_micros,
      rx_frames,
      tx_frames,
      inbound_events,
      api_calls,
    }
  }

  async fn sync_tap_attachment(&self) {
    let Some(ref dp) = self.data_plane else {
      return;
    };
    let has_followers = self
      .followers
      .read()
      .ok()
      .is_some_and(|map| !map.is_empty());
    let mut guard = self.tap_registration.lock().await;

    if has_followers && guard.is_none() {
      let followers = Arc::clone(&self.followers);
      let correlation = Arc::clone(&self.correlation);
      let tap_id = dp.add_tap(Arc::new(move |direction, peer_id, frame, size_bytes| {
        if matches!(frame, Frame::Async { .. }) {
          return;
        }
        let now_ms = now_epoch_ms();
        let now_inst = Instant::now();
        let dir_tag = match direction {
          FrameDirection::Rx => "rx",
          FrameDirection::Tx => "tx",
        };
        let opp_tag = match direction {
          FrameDirection::Rx => "tx",
          FrameDirection::Tx => "rx",
        };

        let (kind, method, duration_ms, preview_json) = match frame {
          Frame::Request { id, name, data } => {
            if let Ok(mut corr) = correlation.lock() {
              if corr.entries.len() >= MAX_CORRELATION_ENTRIES
                && let Some(oldest) = corr.order.pop_front()
              {
                corr.entries.remove(&oldest);
              }
              let key = format!("{dir_tag}:{id}");
              corr.order.push_back(key.clone());
              corr.entries.insert(key, (name.clone(), now_inst));
            }
            (
              "request".to_string(),
              name.clone(),
              None,
              format_packet_preview(data.as_ref()),
            )
          }
          Frame::Response { id, data } => {
            let matched = correlation
              .lock()
              .ok()
              .and_then(|mut c| c.entries.remove(&format!("{opp_tag}:{id}")));
            let (m, dur) = match matched {
              Some((m, t0)) => (
                m,
                Some(now_inst.saturating_duration_since(t0).as_millis() as u64),
              ),
              None => ("<reply>".to_string(), None),
            };
            (
              "response".to_string(),
              m,
              dur,
              format_packet_preview(data.as_ref()),
            )
          }
          Frame::Error { id, data } => {
            let matched = correlation
              .lock()
              .ok()
              .and_then(|mut c| c.entries.remove(&format!("{opp_tag}:{id}")));
            let (m, dur) = match matched {
              Some((m, t0)) => (
                m,
                Some(now_inst.saturating_duration_since(t0).as_millis() as u64),
              ),
              None => ("<reply>".to_string(), None),
            };
            let val = serde_json::to_value(data).ok();
            (
              "error".to_string(),
              m,
              dur,
              format_packet_preview(val.as_ref()),
            )
          }
          Frame::Async { .. } => return,
        };

        let is_hb = method == "heartbeat";
        let targets: Vec<(String, Arc<dyn RpcEndpoint>)> = {
          let Ok(mut map) = followers.write() else {
            return;
          };
          map.retain(|_, f| f.endpoint.is_open());
          map
            .values()
            .filter(|f| !is_hb || f.include_heartbeat)
            .map(|f| (f.handle.clone(), Arc::clone(&f.endpoint)))
            .collect()
        };
        if targets.is_empty() {
          return;
        }

        let pkt = RpcPacketEventDto {
          id: frame.id().to_string(),
          ts: now_ms,
          peer_id: peer_id.to_string(),
          peer_name: None,
          direction,
          kind,
          method,
          duration_ms,
          size_bytes,
          preview_json,
        };
        if let Ok(val) = serde_json::to_value(pkt) {
          for (handle_name, ep) in targets {
            let payload = val.clone();
            tokio::spawn(async move {
              let _ = ep.request_raw(&handle_name, payload).await;
            });
          }
        }
      }));
      *guard = Some((Arc::clone(dp), tap_id));
    } else if !has_followers && let Some((reg_dp, tap_id)) = guard.take() {
      reg_dp.remove_tap(tap_id);
      if let Ok(mut corr) = self.correlation.lock() {
        corr.entries.clear();
        corr.order.clear();
      }
    }
  }

  pub async fn follow(
    &self,
    handle: impl Into<String>,
    include_heartbeat: bool,
    endpoint: Arc<dyn RpcEndpoint>,
  ) {
    let client_id = endpoint.id().to_string();
    if let Ok(mut map) = self.followers.write() {
      map.insert(
        client_id,
        PacketFollower {
          handle: handle.into(),
          include_heartbeat,
          endpoint,
        },
      );
    }
    self.sync_tap_attachment().await;
  }

  pub async fn unfollow(&self, client_id: &str) {
    if let Ok(mut map) = self.followers.write() {
      map.remove(client_id);
    }
    self.sync_tap_attachment().await;
  }
}
