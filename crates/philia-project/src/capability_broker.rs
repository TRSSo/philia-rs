use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use philia_connect::{HandleMap, RpcEndpoint};
use philia_protocol::{
  BlockedApiItem, CapabilityDescriptor, CapabilityErrorDetail, CapabilityInvokeReq,
  CapabilityInvokeRes, CapabilityListItem, CapabilityListReq, CapabilityListRes,
  CapabilityRegisterReq, CapabilityRegisterRes, CapabilityRejectedItem, CapabilityRole,
  CapabilityUnregisterReq, CapabilityUnregisterRes, CapturedReplyItem, EventRouter,
  GroupMemberInfo, InvocationContext, MessageSegment, PhiliaEvent, SandboxCaptureReq,
  SandboxCaptureRes, compile_interim_matchers, is_destructive_capture_api, is_interim_reply_value,
  normalize_captured_segments,
};
use philia_util::{PhiliaError, Result, new_ulid};
use regex::Regex;
use serde_json::{Value, json};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

const MAX_CAPS_PER_SESSION: usize = 256;

fn now_ms() -> u64 {
  SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .unwrap_or_default()
    .as_millis() as u64
}

fn is_valid_capability_id(id: &str) -> bool {
  !id.is_empty()
    && id.len() <= 128
    && id
      .bytes()
      .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b':' | b'-'))
}

fn is_valid_capture_id(id: &str) -> bool {
  id.starts_with("vcap:")
    && id.len() == 31
    && id[5..].bytes().all(|b| {
      matches!(
        b,
        b'0'..=b'9' | b'A'..=b'H' | b'J'..=b'K' | b'M'..=b'N' | b'P'..=b'T' | b'V'..=b'Z'
      )
    })
}

fn synthesize_message_summary(segments: &[MessageSegment]) -> String {
  let mut summary = String::new();
  for seg in segments {
    if let MessageSegment::Text { data, .. } = seg {
      summary.push_str(data);
    }
  }
  summary
}

#[derive(Clone)]
struct RegisteredEntry {
  descriptor: CapabilityDescriptor,
  endpoint: Arc<dyn RpcEndpoint>,
  session_id: String,
}

struct CaptureSessionInner {
  capture_id: String,
  session_id: String,
  scene: String,
  target_id: String,
  matchers: Vec<Regex>,
  max_items: usize,
  allow_forward: bool,
  replies: Vec<CapturedReplyItem>,
  interim_suppressed: usize,
  blocked_apis: Vec<BlockedApiItem>,
  started_at_ms: u64,
  idle_settle_ms: u64,
  tombstone_ms: u64,
  settled: bool,
  settle_gen: u64,
  tombstone_until_ms: u64,
  initial_timer: Option<JoinHandle<()>>,
  settle_timer: Option<JoinHandle<()>>,
  max_timer: Option<JoinHandle<()>>,
  tombstone_timer: Option<JoinHandle<()>>,
  done_tx: Option<oneshot::Sender<SandboxCaptureRes>>,
}

#[derive(Clone)]
pub struct CapabilityBroker {
  router: Arc<EventRouter>,
  registry: Arc<Mutex<HashMap<String, RegisteredEntry>>>,
  captures: Arc<Mutex<HashMap<String, Arc<Mutex<CaptureSessionInner>>>>>,
}

impl CapabilityBroker {
  pub fn new(router: Arc<EventRouter>) -> Self {
    Self {
      router,
      registry: Arc::new(Mutex::new(HashMap::new())),
      captures: Arc::new(Mutex::new(HashMap::new())),
    }
  }

  fn caller_app_name(endpoint: &Arc<dyn RpcEndpoint>) -> String {
    endpoint
      .remote_name()
      .filter(|s| !s.is_empty())
      .or_else(|| endpoint.remote_id().filter(|s| !s.is_empty()))
      .unwrap_or_else(|| endpoint.id().to_string())
  }

  fn prune_disconnected(&self) {
    let mut reg = self.registry.lock().unwrap_or_else(|e| e.into_inner());
    reg.retain(|_, v| v.endpoint.is_open() && v.endpoint.supports_reverse_rpc());
  }

  fn capture_key(session_id: &str, scene: &str, target_id: &str) -> String {
    format!("{session_id}::{scene}::{target_id}")
  }

  fn finish_session(&self, key: &str, session: &Arc<Mutex<CaptureSessionInner>>, status: &str) {
    let tombstone_ms = {
      let mut st = session.lock().unwrap_or_else(|e| e.into_inner());
      if st.settled {
        return;
      }
      st.settled = true;
      if let Some(t) = st.initial_timer.take() {
        t.abort();
      }
      if let Some(t) = st.settle_timer.take() {
        t.abort();
      }
      if let Some(t) = st.max_timer.take() {
        t.abort();
      }
      let now = now_ms();
      st.tombstone_until_ms = now.saturating_add(st.tombstone_ms);
      let res = SandboxCaptureRes {
        capture_id: st.capture_id.clone(),
        status: status.to_string(),
        replies: st.replies.clone(),
        interim_suppressed: st.interim_suppressed,
        blocked_apis: st.blocked_apis.clone(),
        tombstone_until_ms: st.tombstone_until_ms,
        elapsed_ms: now.saturating_sub(st.started_at_ms),
      };
      if let Some(tx) = st.done_tx.take() {
        let _ = tx.send(res);
      }
      if st.tombstone_ms > 0 {
        let captures = Arc::clone(&self.captures);
        let key_owned = key.to_string();
        let session_clone = Arc::clone(session);
        let dur = st.tombstone_ms;
        st.tombstone_timer = Some(tokio::spawn(async move {
          tokio::time::sleep(Duration::from_millis(dur)).await;
          let mut map = captures.lock().unwrap_or_else(|e| e.into_inner());
          if let Some(curr) = map.get(&key_owned)
            && Arc::ptr_eq(curr, &session_clone)
          {
            map.remove(&key_owned);
          }
        }));
      }
      st.tombstone_ms
    };

    if tombstone_ms == 0 {
      let mut map = self.captures.lock().unwrap_or_else(|e| e.into_inner());
      if let Some(curr) = map.get(key)
        && Arc::ptr_eq(curr, session)
      {
        map.remove(key);
      }
    }
  }

  fn find_capture(
    &self,
    session_id: &str,
    scene: Option<&str>,
    target_id: Option<&str>,
    include_tombstone: bool,
  ) -> Option<(String, Arc<Mutex<CaptureSessionInner>>)> {
    let now = now_ms();
    let map = self.captures.lock().unwrap_or_else(|e| e.into_inner());
    if let (Some(sc), Some(tid)) = (scene, target_id) {
      let key = Self::capture_key(session_id, sc, tid);
      if let Some(sess) = map.get(&key) {
        let st = sess.lock().unwrap_or_else(|e| e.into_inner());
        if !st.settled || (include_tombstone && now < st.tombstone_until_ms) {
          return Some((key, Arc::clone(sess)));
        }
      }
    }
    for (k, sess) in map.iter() {
      let st = sess.lock().unwrap_or_else(|e| e.into_inner());
      if st.session_id != session_id {
        continue;
      }
      if st.settled && (!include_tombstone || now >= st.tombstone_until_ms) {
        continue;
      }
      if let (Some(sc), Some(tid)) = (scene, target_id)
        && (st.scene != sc || st.target_id != tid)
      {
        continue;
      }
      return Some((k.clone(), Arc::clone(sess)));
    }
    None
  }

  pub fn intercept_api_call(
    &self,
    method: &str,
    params: &Value,
    endpoint: &Arc<dyn RpcEndpoint>,
  ) -> Result<Option<Value>> {
    let sid = endpoint.id();
    if method == "sendMsg" || method == "sendMultiMsg" {
      let scene = params.get("scene").and_then(Value::as_str).unwrap_or("");
      let target_id = params
        .get("id")
        .map(|v| match v {
          Value::String(s) => s.clone(),
          other => other.to_string(),
        })
        .unwrap_or_default();
      if let Some((key, sess)) = self.find_capture(sid, Some(scene), Some(&target_id), true) {
        let now = now_ms();
        let syn_id = format!("vcap-reply:{}", new_ulid());
        let receipt = json!({
          "id": syn_id,
          "time": (now / 1000) as i64,
        });
        let raw_data = params.get("data").cloned().unwrap_or(Value::Array(vec![]));
        let normalized_segments = if method == "sendMsg" {
          normalize_captured_segments(&raw_data)
        } else {
          raw_data
        };

        let mut finish_now = false;
        {
          let mut st = sess.lock().unwrap_or_else(|e| e.into_inner());
          if st.settled {
            return Ok(Some(if method == "sendMultiMsg" {
              Value::Array(vec![receipt])
            } else {
              receipt
            }));
          }
          if method == "sendMultiMsg" && !st.allow_forward {
            st.blocked_apis.push(BlockedApiItem {
              method: "sendMultiMsg".to_string(),
              reason: "forward_disabled_by_capture_filter".to_string(),
              ts_ms: now,
            });
            return Err(PhiliaError::new(
              "PermissionDeniedError",
              "sandbox capture policy disallows sendMultiMsg",
            ));
          }
          let interim = is_interim_reply_value(method, &normalized_segments, &st.matchers);
          if st.replies.len() < st.max_items {
            st.replies.push(CapturedReplyItem {
              kind: method.to_string(),
              scene: scene.to_string(),
              target_id: target_id.clone(),
              segments: normalized_segments,
              interim,
              captured_at_ms: now,
              synthetic_message_id: syn_id,
            });
          }
          if interim {
            st.interim_suppressed += 1;
          } else {
            if let Some(t) = st.initial_timer.take() {
              t.abort();
            }
            if let Some(t) = st.settle_timer.take() {
              t.abort();
            }
            let non_interim = st.replies.iter().filter(|r| !r.interim).count();
            if non_interim >= st.max_items {
              finish_now = true;
            } else {
              st.settle_gen = st.settle_gen.wrapping_add(1);
              let expected_gen = st.settle_gen;
              let idle_ms = st.idle_settle_ms;
              let broker = self.clone();
              let key_c = key.clone();
              let sess_c = Arc::clone(&sess);
              st.settle_timer = Some(tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(idle_ms)).await;
                let still_current = {
                  let guard = sess_c.lock().unwrap_or_else(|e| e.into_inner());
                  !guard.settled && guard.settle_gen == expected_gen
                };
                if still_current {
                  broker.finish_session(&key_c, &sess_c, "completed");
                }
              }));
            }
          }
        }

        if finish_now {
          self.finish_session(&key, &sess, "completed");
        }

        return Ok(Some(if method == "sendMultiMsg" {
          Value::Array(vec![receipt])
        } else {
          receipt
        }));
      }
    }

    if is_destructive_capture_api(method)
      && let Some((_, sess)) = self.find_capture(sid, None, None, false)
    {
      sess
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .blocked_apis
        .push(BlockedApiItem {
          method: method.to_string(),
          reason: "blocked_during_sandbox_capture".to_string(),
          ts_ms: now_ms(),
        });
      return Err(PhiliaError::new(
        "PermissionDeniedError",
        format!("API {method} is blocked during active sandbox capture"),
      ));
    }

    Ok(None)
  }

  pub fn install(&self, handle: &HandleMap) {
    let b_reg = self.clone();
    handle.set("capability.register", move |params, endpoint| {
      let broker = b_reg.clone();
      async move {
        let req: CapabilityRegisterReq = serde_json::from_value(params)
          .map_err(|e| PhiliaError::new("TypeError", format!("invalid register payload: {e}")))?;
        let res = broker.register_capabilities(req, endpoint)?;
        serde_json::to_value(res).map_err(|e| PhiliaError::msg(e.to_string()))
      }
    });

    let b_unreg = self.clone();
    handle.set("capability.unregister", move |params, endpoint| {
      let broker = b_unreg.clone();
      async move {
        let req: CapabilityUnregisterReq = if params.is_null() {
          CapabilityUnregisterReq::default()
        } else {
          serde_json::from_value(params).map_err(|e| {
            PhiliaError::new("TypeError", format!("invalid unregister payload: {e}"))
          })?
        };
        let res = broker.unregister_capabilities(req, &endpoint);
        serde_json::to_value(res).map_err(|e| PhiliaError::msg(e.to_string()))
      }
    });

    let b_list = self.clone();
    handle.set("capability.list", move |params, _endpoint| {
      let broker = b_list.clone();
      async move {
        let req: CapabilityListReq = if params.is_null() {
          CapabilityListReq::default()
        } else {
          serde_json::from_value(params)
            .map_err(|e| PhiliaError::new("TypeError", format!("invalid list payload: {e}")))?
        };
        let res = broker.list_capabilities(req);
        serde_json::to_value(res).map_err(|e| PhiliaError::msg(e.to_string()))
      }
    });

    let b_inv = self.clone();
    handle.set("capability.invoke", move |params, endpoint| {
      let broker = b_inv.clone();
      async move {
        let req: CapabilityInvokeReq = serde_json::from_value(params)
          .map_err(|e| PhiliaError::new("TypeError", format!("invalid invoke payload: {e}")))?;
        let res = broker.invoke_capability(req, &endpoint).await;
        serde_json::to_value(res).map_err(|e| PhiliaError::msg(e.to_string()))
      }
    });

    let b_cap = self.clone();
    handle.set("sandbox.capture", move |params, endpoint| {
      let broker = b_cap.clone();
      async move {
        let req: SandboxCaptureReq = serde_json::from_value(params).map_err(|e| {
          PhiliaError::new("TypeError", format!("invalid sandbox.capture payload: {e}"))
        })?;
        let res = broker.sandbox_capture(req, &endpoint).await;
        serde_json::to_value(res).map_err(|e| PhiliaError::msg(e.to_string()))
      }
    });
  }

  fn register_capabilities(
    &self,
    req: CapabilityRegisterReq,
    endpoint: Arc<dyn RpcEndpoint>,
  ) -> Result<CapabilityRegisterRes> {
    if !endpoint.is_open() || !endpoint.supports_reverse_rpc() {
      return Err(PhiliaError::new(
        "PermissionDeniedError",
        "capability.register requires an open bidirectional RPC session",
      ));
    }
    self.prune_disconnected();
    let session_id = endpoint.id().to_string();
    let owner_app = Self::caller_app_name(&endpoint);
    let mut reg = self.registry.lock().unwrap_or_else(|e| e.into_inner());
    if req.replace {
      reg.retain(|_, v| v.session_id != session_id);
    }

    let mut owned_count = reg
      .values()
      .filter(|v| v.session_id == session_id && v.endpoint.is_open())
      .count();

    let mut seen_in_batch: HashSet<String> = HashSet::new();
    let mut registered = Vec::new();
    let mut rejected = Vec::new();

    for raw in req.capabilities {
      let id = raw.id.trim().to_string();
      if !is_valid_capability_id(&id) {
        rejected.push(CapabilityRejectedItem {
          id: if id.is_empty() {
            "<empty>".to_string()
          } else {
            id
          },
          reason: "invalid_capability_id".to_string(),
        });
        continue;
      }
      if !seen_in_batch.insert(id.clone()) {
        rejected.push(CapabilityRejectedItem {
          id,
          reason: "duplicate_capability_id_in_batch".to_string(),
        });
        continue;
      }
      let already_owned_by_self = reg
        .get(&id)
        .is_some_and(|existing| existing.session_id == session_id);
      if let Some(existing) = reg.get(&id)
        && existing.session_id != session_id
        && existing.endpoint.is_open()
      {
        rejected.push(CapabilityRejectedItem {
          id,
          reason: "capability_id_owned_by_another_session".to_string(),
        });
        continue;
      }
      if !already_owned_by_self && owned_count >= MAX_CAPS_PER_SESSION {
        rejected.push(CapabilityRejectedItem {
          id,
          reason: "session_capability_limit_exceeded".to_string(),
        });
        continue;
      }

      let desc = CapabilityDescriptor {
        id: id.clone(),
        version: if raw.version.is_empty() {
          "1.0.0".to_string()
        } else {
          raw.version
        },
        title: if raw.title.is_empty() {
          id.clone()
        } else {
          raw.title
        },
        description: raw.description,
        owner_app: owner_app.clone(),
        input_schema: if raw.input_schema.is_object() {
          raw.input_schema
        } else {
          json!({})
        },
        output_schema: raw.output_schema,
        side_effects: raw.side_effects,
        required_role: Some(raw.required_role.unwrap_or(CapabilityRole::Member)),
        timeout_ms: Some(raw.timeout_ms.unwrap_or(15_000).clamp(1_000, 120_000)),
        tags: raw.tags,
      };
      if !already_owned_by_self {
        owned_count += 1;
      }
      reg.insert(
        id.clone(),
        RegisteredEntry {
          descriptor: desc,
          endpoint: Arc::clone(&endpoint),
          session_id: session_id.clone(),
        },
      );
      registered.push(id);
    }

    Ok(CapabilityRegisterRes {
      registered,
      rejected,
    })
  }

  fn unregister_capabilities(
    &self,
    req: CapabilityUnregisterReq,
    endpoint: &Arc<dyn RpcEndpoint>,
  ) -> CapabilityUnregisterRes {
    if !endpoint.supports_reverse_rpc() {
      return CapabilityUnregisterRes {
        removed: Vec::new(),
      };
    }
    let session_id = endpoint.id();
    let remove_all = req.ids.is_empty();
    let mut removed = Vec::new();
    let mut reg = self.registry.lock().unwrap_or_else(|e| e.into_inner());
    reg.retain(|id, entry| {
      if entry.session_id == session_id && (remove_all || req.ids.iter().any(|x| x == id)) {
        removed.push(id.clone());
        false
      } else {
        true
      }
    });
    CapabilityUnregisterRes { removed }
  }

  fn list_capabilities(&self, req: CapabilityListReq) -> CapabilityListRes {
    self.prune_disconnected();
    let reg = self.registry.lock().unwrap_or_else(|e| e.into_inner());
    let mut capabilities = Vec::new();
    for entry in reg.values() {
      let d = &entry.descriptor;
      if let Some(ref owner) = req.owner_app
        && &d.owner_app != owner
      {
        continue;
      }
      if let Some(ref ses) = req.side_effects
        && !ses.is_empty()
        && !ses.contains(&d.side_effects)
      {
        continue;
      }
      if let Some(ref tags) = req.tags
        && !tags.is_empty()
      {
        let has_tag = d
          .tags
          .as_ref()
          .is_some_and(|dt| tags.iter().any(|t| dt.contains(t)));
        if !has_tag {
          continue;
        }
      }
      capabilities.push(CapabilityListItem {
        descriptor: d.clone(),
        session_id: entry.session_id.clone(),
        online: entry.endpoint.is_open(),
      });
    }
    CapabilityListRes { capabilities }
  }

  async fn invoke_capability(
    &self,
    req: CapabilityInvokeReq,
    caller_endpoint: &Arc<dyn RpcEndpoint>,
  ) -> CapabilityInvokeRes {
    let started = now_ms();
    self.prune_disconnected();
    let id = req.id.trim().to_string();
    let entry = {
      let reg = self.registry.lock().unwrap_or_else(|e| e.into_inner());
      reg.get(&id).cloned()
    };
    let Some(entry) = entry.filter(|e| e.endpoint.is_open() && e.endpoint.supports_reverse_rpc())
    else {
      return CapabilityInvokeRes {
        ok: false,
        result: None,
        error: Some(CapabilityErrorDetail {
          code: "NOT_FOUND".to_string(),
          message: format!("online capability not found: {id}"),
          retryable: Some(false),
        }),
        duration_ms: now_ms().saturating_sub(started),
      };
    };

    let caller_role = req.context.user_role.unwrap_or(CapabilityRole::Member);
    let required_role = entry
      .descriptor
      .required_role
      .unwrap_or(CapabilityRole::Member);
    if !caller_role.meets(required_role) {
      return CapabilityInvokeRes {
        ok: false,
        result: None,
        error: Some(CapabilityErrorDetail {
          code: "PERMISSION_DENIED".to_string(),
          message: format!("capability {id} requires role {required_role:?}"),
          retryable: Some(false),
        }),
        duration_ms: now_ms().saturating_sub(started),
      };
    }

    let timeout_ms = entry
      .descriptor
      .timeout_ms
      .unwrap_or(15_000)
      .clamp(1_000, 120_000);
    let (deadline_ms, effective_timeout_ms) = if req.context.deadline_ms > 0 {
      if req.context.deadline_ms <= started {
        return CapabilityInvokeRes {
          ok: false,
          result: None,
          error: Some(CapabilityErrorDetail {
            code: "TIMEOUT".to_string(),
            message: format!("capability {id} deadline already expired before dispatch"),
            retryable: Some(false),
          }),
          duration_ms: 0,
        };
      }
      let remaining = req.context.deadline_ms.saturating_sub(started);
      let eff = timeout_ms.min(remaining);
      (started.saturating_add(eff), eff)
    } else {
      (started.saturating_add(timeout_ms), timeout_ms)
    };

    let sanitized = CapabilityInvokeReq {
      id: id.clone(),
      args: if req.args.is_object() {
        req.args
      } else {
        json!({})
      },
      context: InvocationContext {
        trace_id: if req.context.trace_id.is_empty() {
          new_ulid()
        } else {
          req.context.trace_id
        },
        caller_app: Self::caller_app_name(caller_endpoint),
        bot_id: if req.context.bot_id.is_empty() {
          "self".to_string()
        } else {
          req.context.bot_id
        },
        scene: if req.context.scene == "group" {
          "group".to_string()
        } else {
          "user".to_string()
        },
        user_id: req.context.user_id,
        group_id: req.context.group_id,
        user_role: Some(caller_role),
        deadline_ms,
      },
    };

    let payload = serde_json::to_value(&sanitized).unwrap_or_else(|_| json!({}));
    match tokio::time::timeout(
      Duration::from_millis(effective_timeout_ms),
      entry.endpoint.request_raw("capability.invoke", payload),
    )
    .await
    {
      Err(_) => CapabilityInvokeRes {
        ok: false,
        result: None,
        error: Some(CapabilityErrorDetail {
          code: "TIMEOUT".to_string(),
          message: format!("capability {id} timed out after {effective_timeout_ms}ms"),
          retryable: Some(true),
        }),
        duration_ms: now_ms().saturating_sub(started),
      },
      Ok(Err(err)) => CapabilityInvokeRes {
        ok: false,
        result: None,
        error: Some(CapabilityErrorDetail {
          code: "INVOKE_ERROR".to_string(),
          message: err.to_string(),
          retryable: Some(false),
        }),
        duration_ms: now_ms().saturating_sub(started),
      },
      Ok(Ok(val)) => {
        let duration_ms = now_ms().saturating_sub(started);
        match val.get("ok").and_then(Value::as_bool) {
          Some(true) => {
            if let Ok(mut parsed) = serde_json::from_value::<CapabilityInvokeRes>(val.clone()) {
              parsed.ok = true;
              parsed.duration_ms = duration_ms;
              return parsed;
            }
            CapabilityInvokeRes {
              ok: true,
              result: Some(val.get("result").cloned().unwrap_or(val)),
              error: None,
              duration_ms,
            }
          }
          Some(false) => {
            if let Ok(mut parsed) = serde_json::from_value::<CapabilityInvokeRes>(val.clone()) {
              parsed.ok = false;
              parsed.duration_ms = duration_ms;
              if parsed.error.is_none() {
                parsed.error = Some(CapabilityErrorDetail {
                  code: "EXECUTION_ERROR".to_string(),
                  message: "capability returned ok=false without error details".to_string(),
                  retryable: Some(false),
                });
              }
              return parsed;
            }
            let error = val
              .get("error")
              .and_then(|e| serde_json::from_value::<CapabilityErrorDetail>(e.clone()).ok())
              .unwrap_or_else(|| {
                let message = val
                  .get("error")
                  .and_then(Value::as_str)
                  .map(str::to_owned)
                  .unwrap_or_else(|| val.to_string());
                CapabilityErrorDetail {
                  code: "EXECUTION_ERROR".to_string(),
                  message,
                  retryable: Some(false),
                }
              });
            CapabilityInvokeRes {
              ok: false,
              result: None,
              error: Some(error),
              duration_ms,
            }
          }
          None => CapabilityInvokeRes {
            ok: true,
            result: Some(val),
            error: None,
            duration_ms,
          },
        }
      }
    }
  }

  fn resolve_target_endpoint(
    &self,
    req: &SandboxCaptureReq,
    caller_id: &str,
  ) -> Option<Arc<dyn RpcEndpoint>> {
    let candidates: Vec<Arc<dyn RpcEndpoint>> = self
      .router
      .active_endpoints()
      .into_iter()
      .filter(|ep| ep.id() != caller_id && ep.is_open() && ep.supports_reverse_rpc())
      .collect();

    if let Some(raw_sid) = req.target_session_id.as_deref().map(str::trim)
      && !raw_sid.is_empty()
    {
      if let Some(ep) = candidates.iter().find(|e| e.id() == raw_sid) {
        return Some(Arc::clone(ep));
      }
      let remote_matches: Vec<&Arc<dyn RpcEndpoint>> = candidates
        .iter()
        .filter(|e| e.remote_id().as_deref() == Some(raw_sid))
        .collect();
      if remote_matches.len() == 1 {
        return Some(Arc::clone(remote_matches[0]));
      }
    }

    if let Some(ref target_name) = req.target_app_name {
      let needle = target_name.trim().to_lowercase();
      if needle.is_empty() {
        return None;
      }
      let mut prefix_match: Option<Arc<dyn RpcEndpoint>> = None;
      for ep in &candidates {
        let rname = ep.remote_name().unwrap_or_default().to_lowercase();
        let rid = ep.remote_id().unwrap_or_default().to_lowercase();
        let eid = ep.id().to_lowercase();
        if rname == needle || rid == needle || eid == needle {
          return Some(Arc::clone(ep));
        }
        if prefix_match.is_none() && rname.starts_with(&needle) {
          prefix_match = Some(Arc::clone(ep));
        }
      }
      if prefix_match.is_some() {
        return prefix_match;
      }
    }
    None
  }

  async fn sandbox_capture(
    &self,
    req: SandboxCaptureReq,
    caller_endpoint: &Arc<dyn RpcEndpoint>,
  ) -> SandboxCaptureRes {
    let started = now_ms();
    let capture_id = req
      .capture_id
      .as_deref()
      .filter(|s| is_valid_capture_id(s))
      .map(str::to_string)
      .unwrap_or_else(|| format!("vcap:{}", new_ulid()));

    let Some(target_ep) = self.resolve_target_endpoint(&req, caller_endpoint.id()) else {
      return SandboxCaptureRes {
        capture_id,
        status: "no_target".to_string(),
        replies: Vec::new(),
        interim_suppressed: 0,
        blocked_apis: Vec::new(),
        tombstone_until_ms: started,
        elapsed_ms: now_ms().saturating_sub(started),
      };
    };

    let scene = if req.event.scene == "group" {
      "group".to_string()
    } else {
      "user".to_string()
    };
    let target_id = if scene == "group" {
      req
        .event
        .group
        .as_ref()
        .map(|g| g.id.clone())
        .or_else(|| req.context.group_id.clone())
        .unwrap_or_default()
    } else if !req.event.user.id.is_empty() {
      req.event.user.id.clone()
    } else {
      req.context.user_id.clone()
    };

    if target_id.is_empty() {
      return SandboxCaptureRes {
        capture_id,
        status: "error".to_string(),
        replies: Vec::new(),
        interim_suppressed: 0,
        blocked_apis: Vec::new(),
        tombstone_until_ms: started,
        elapsed_ms: now_ms().saturating_sub(started),
      };
    }

    let timing = req.timing.unwrap_or_default();
    let filter = req.filter.unwrap_or_default();
    let max_total_ms = timing.max_total_ms.unwrap_or(45_000).clamp(200, 120_000);
    let initial_wait_ms = timing
      .initial_wait_ms
      .unwrap_or(8_000)
      .clamp(100, 30_000)
      .min(max_total_ms);
    let idle_settle_ms = timing.idle_settle_ms.unwrap_or(2_500).clamp(50, 10_000);
    let tombstone_ms = timing.tombstone_ms.unwrap_or(15_000).clamp(0, 60_000);
    let max_items = filter.max_items.unwrap_or(16).clamp(1, 64);
    let allow_forward = filter.allow_forward.unwrap_or(true);
    let matchers = compile_interim_matchers(filter.interim_patterns.as_deref());

    let event_role =
      CapabilityRole::from_str_lossy(req.event.user.extra.get("role").and_then(Value::as_str));
    let clamped_role = req
      .context
      .user_role
      .unwrap_or(CapabilityRole::Member)
      .clamp(event_role);
    let mut clamped_user = req.event.user.clone();
    if scene == "group" {
      let role_str = match clamped_role {
        CapabilityRole::Master | CapabilityRole::Owner => "owner",
        CapabilityRole::Admin => "admin",
        CapabilityRole::Member => "member",
      };
      clamped_user
        .extra
        .insert("role".to_string(), Value::String(role_str.to_string()));
      let has_string_card = clamped_user.extra.get("card").is_some_and(Value::is_string);
      if !has_string_card {
        clamped_user
          .extra
          .insert("card".to_string(), Value::String(String::new()));
      }
    }
    let member = if scene == "group" {
      GroupMemberInfo::from_user_info(&clamped_user)
    } else {
      None
    };
    let summary = Some(
      req
        .event
        .summary
        .unwrap_or_else(|| synthesize_message_summary(&req.event.message)),
    );

    let synthetic_event = PhiliaEvent {
      id: capture_id.clone(),
      event_type: "message".to_string(),
      scene: scene.clone(),
      time: (now_ms() / 1000) as i64,
      user: clamped_user,
      member,
      group: if scene == "group" {
        req.event.group.clone()
      } else {
        None
      },
      message: Some(req.event.message),
      summary,
      is_self: None,
      is_self_target: None,
      message_id: None,
      reason: None,
      state: None,
      target: None,
      operator: None,
      invitor: None,
      file: None,
      reaction: None,
      change: None,
      raw: None,
      seq: None,
    };

    let key = Self::capture_key(target_ep.id(), &scene, &target_id);
    let (done_tx, done_rx) = oneshot::channel();
    let sess = Arc::new(Mutex::new(CaptureSessionInner {
      capture_id: capture_id.clone(),
      session_id: target_ep.id().to_string(),
      scene,
      target_id,
      matchers,
      max_items,
      allow_forward,
      replies: Vec::new(),
      interim_suppressed: 0,
      blocked_apis: Vec::new(),
      started_at_ms: started,
      idle_settle_ms,
      tombstone_ms,
      settled: false,
      settle_gen: 0,
      tombstone_until_ms: 0,
      initial_timer: None,
      settle_timer: None,
      max_timer: None,
      tombstone_timer: None,
      done_tx: Some(done_tx),
    }));

    {
      let mut map = self.captures.lock().unwrap_or_else(|e| e.into_inner());
      if let Some(existing) = map.get(&key) {
        let mut ex_st = existing.lock().unwrap_or_else(|e| e.into_inner());
        if !ex_st.settled {
          return SandboxCaptureRes {
            capture_id,
            status: "cancelled".to_string(),
            replies: Vec::new(),
            interim_suppressed: 0,
            blocked_apis: vec![BlockedApiItem {
              method: "sandbox.capture".to_string(),
              reason: "concurrent_capture_busy_for_target".to_string(),
              ts_ms: now_ms(),
            }],
            tombstone_until_ms: ex_st.tombstone_until_ms,
            elapsed_ms: now_ms().saturating_sub(started),
          };
        }
        if let Some(t) = ex_st.tombstone_timer.take() {
          t.abort();
        }
      }

      let b1 = self.clone();
      let k1 = key.clone();
      let s1 = Arc::clone(&sess);
      let init_h = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(initial_wait_ms)).await;
        b1.finish_session(&k1, &s1, "timed_out");
      });

      let b2 = self.clone();
      let k2 = key.clone();
      let s2 = Arc::clone(&sess);
      let max_h = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(max_total_ms)).await;
        let has_real = s2
          .lock()
          .unwrap_or_else(|e| e.into_inner())
          .replies
          .iter()
          .any(|r| !r.interim);
        b2.finish_session(&k2, &s2, if has_real { "completed" } else { "timed_out" });
      });

      {
        let mut st = sess.lock().unwrap_or_else(|e| e.into_inner());
        st.initial_timer = Some(init_h);
        st.max_timer = Some(max_h);
      }

      map.insert(key.clone(), Arc::clone(&sess));
    }

    let delivered = self
      .router
      .dispatch_synthetic(target_ep.id(), &synthetic_event);
    if delivered == 0 {
      sess.lock().unwrap_or_else(|e| e.into_inner()).tombstone_ms = 0;
      self.finish_session(&key, &sess, "no_target");
    }

    done_rx.await.unwrap_or_else(|_| SandboxCaptureRes {
      capture_id,
      status: "error".to_string(),
      replies: Vec::new(),
      interim_suppressed: 0,
      blocked_apis: Vec::new(),
      tombstone_until_ms: now_ms(),
      elapsed_ms: now_ms().saturating_sub(started),
    })
  }
}
