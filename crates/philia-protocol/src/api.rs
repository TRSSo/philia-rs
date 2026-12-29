use crate::capability::{
  CapabilityInvokeReq, CapabilityInvokeRes, CapabilityListReq, CapabilityListRes,
  CapabilityRegisterReq, CapabilityRegisterRes, CapabilityUnregisterReq, CapabilityUnregisterRes,
  SandboxCaptureReq, SandboxCaptureRes,
};
use crate::types::{
  EventSubscription, FileSegment, ForwardNode, GroupInfo, GroupMemberInfo, MessageSegment,
  PhiliaApi, PhiliaEvent, SelfInfo, SendMsgResponse, UserInfo, VersionInfo, parse_message_segments,
};
use async_trait::async_trait;
use philia_connect::RpcEndpoint;
use philia_util::{PhiliaError, Result};
use serde::de::DeserializeOwned;
use serde_json::{Map, Value, json};
use std::sync::Arc;

/// RPC client adapter that wraps an [`RpcEndpoint`] and implements [`PhiliaApi`].
pub struct RpcApiClient<E: RpcEndpoint> {
  endpoint: Arc<E>,
}

impl<E: RpcEndpoint> Clone for RpcApiClient<E> {
  fn clone(&self) -> Self {
    Self {
      endpoint: Arc::clone(&self.endpoint),
    }
  }
}

impl<E: RpcEndpoint> RpcApiClient<E> {
  pub fn new(endpoint: Arc<E>) -> Self {
    Self { endpoint }
  }

  pub fn endpoint(&self) -> &Arc<E> {
    &self.endpoint
  }

  async fn call_typed<T: DeserializeOwned>(&self, method: &str, params: Value) -> Result<T> {
    let value = self.endpoint.request_raw(method, params).await?;
    serde_json::from_value(value)
      .map_err(|e| PhiliaError::msg(format!("failed to deserialize {method} response: {e}")))
  }

  async fn call_unit(&self, method: &str, params: Value) -> Result<()> {
    let _ = self.endpoint.request_raw(method, params).await?;
    Ok(())
  }

  pub async fn receive_event(
    &self,
    event: Vec<EventSubscription>,
  ) -> Result<Vec<EventSubscription>> {
    self.receive_event_with_resume(event, None).await
  }

  pub async fn receive_event_with_resume(
    &self,
    event: Vec<EventSubscription>,
    resume_from_seq: Option<u64>,
  ) -> Result<Vec<EventSubscription>> {
    let mut payload = json!({ "event": event });
    if let Some(seq) = resume_from_seq {
      payload["resume_from_seq"] = json!(seq);
    }
    self.call_typed("receiveEvent", payload).await
  }

  pub async fn unreceive_event(
    &self,
    event: Vec<EventSubscription>,
  ) -> Result<Vec<EventSubscription>> {
    self
      .call_typed("unreceiveEvent", json!({ "event": event }))
      .await
  }

  pub async fn capability_register(
    &self,
    req: &CapabilityRegisterReq,
  ) -> Result<CapabilityRegisterRes> {
    let payload = serde_json::to_value(req)
      .map_err(|e| PhiliaError::msg(format!("failed to serialize capability.register: {e}")))?;
    self.call_typed("capability.register", payload).await
  }

  pub async fn capability_unregister(
    &self,
    req: &CapabilityUnregisterReq,
  ) -> Result<CapabilityUnregisterRes> {
    let payload = serde_json::to_value(req)
      .map_err(|e| PhiliaError::msg(format!("failed to serialize capability.unregister: {e}")))?;
    self.call_typed("capability.unregister", payload).await
  }

  pub async fn capability_list(
    &self,
    req: Option<&CapabilityListReq>,
  ) -> Result<CapabilityListRes> {
    let payload = match req {
      Some(r) => serde_json::to_value(r)
        .map_err(|e| PhiliaError::msg(format!("failed to serialize capability.list: {e}")))?,
      None => Value::Null,
    };
    self.call_typed("capability.list", payload).await
  }

  pub async fn capability_invoke(&self, req: &CapabilityInvokeReq) -> Result<CapabilityInvokeRes> {
    let payload = serde_json::to_value(req)
      .map_err(|e| PhiliaError::msg(format!("failed to serialize capability.invoke: {e}")))?;
    self.call_typed("capability.invoke", payload).await
  }

  pub async fn sandbox_capture(&self, req: &SandboxCaptureReq) -> Result<SandboxCaptureRes> {
    let payload = serde_json::to_value(req)
      .map_err(|e| PhiliaError::msg(format!("failed to serialize sandbox.capture: {e}")))?;
    self.call_typed("sandbox.capture", payload).await
  }
}

#[async_trait]
impl<E: RpcEndpoint + 'static> PhiliaApi for RpcApiClient<E> {
  async fn get_version(&self) -> Result<VersionInfo> {
    self.call_typed("getVersion", Value::Null).await
  }

  async fn get_self_info(&self, refresh: bool) -> Result<SelfInfo> {
    self
      .call_typed("getSelfInfo", json!({ "refresh": refresh }))
      .await
  }

  async fn set_self_info(&self, data: Value) -> Result<()> {
    self.call_unit("setSelfInfo", json!({ "data": data })).await
  }

  async fn get_user_info(&self, id: &str, refresh: bool) -> Result<UserInfo> {
    self
      .call_typed("getUserInfo", json!({ "id": id, "refresh": refresh }))
      .await
  }

  async fn get_group_info(&self, id: &str, refresh: bool) -> Result<GroupInfo> {
    self
      .call_typed("getGroupInfo", json!({ "id": id, "refresh": refresh }))
      .await
  }

  async fn get_group_member_info(
    &self,
    gid: &str,
    uid: &str,
    refresh: bool,
  ) -> Result<GroupMemberInfo> {
    self
      .call_typed(
        "getGroupMemberInfo",
        json!({ "id": gid, "uid": uid, "refresh": refresh }),
      )
      .await
  }

  async fn set_info(&self, scene: &str, id: &str, data: Value) -> Result<()> {
    self
      .call_unit("setInfo", json!({ "scene": scene, "id": id, "data": data }))
      .await
  }

  async fn set_group_member_info(&self, gid: &str, uid: &str, data: Value) -> Result<()> {
    self
      .call_unit(
        "setGroupMemberInfo",
        json!({ "id": gid, "uid": uid, "data": data }),
      )
      .await
  }

  async fn del_user(&self, id: &str, block: bool) -> Result<()> {
    self
      .call_unit("delUser", json!({ "id": id, "block": block }))
      .await
  }

  async fn del_group(&self, id: &str, block: bool, dismiss: bool) -> Result<()> {
    self
      .call_unit(
        "delGroup",
        json!({ "id": id, "block": block, "dismiss": dismiss }),
      )
      .await
  }

  async fn del_group_member(&self, gid: &str, uid: &str, block: bool) -> Result<()> {
    self
      .call_unit(
        "delGroupMember",
        json!({ "id": gid, "uid": uid, "block": block }),
      )
      .await
  }

  async fn send_msg(
    &self,
    scene: &str,
    id: &str,
    data: Vec<MessageSegment>,
  ) -> Result<SendMsgResponse> {
    self
      .call_typed("sendMsg", json!({ "scene": scene, "id": id, "data": data }))
      .await
  }

  async fn send_multi_msg(
    &self,
    scene: &str,
    id: &str,
    data: Vec<ForwardNode>,
  ) -> Result<Vec<SendMsgResponse>> {
    self
      .call_typed(
        "sendMultiMsg",
        json!({ "scene": scene, "id": id, "data": data }),
      )
      .await
  }

  async fn get_msg(&self, id: &str) -> Result<PhiliaEvent> {
    self.call_typed("getMsg", json!({ "id": id })).await
  }

  async fn del_msg(&self, id: &str) -> Result<()> {
    self.call_unit("delMsg", json!({ "id": id })).await
  }

  async fn send_msg_forward(&self, scene: &str, id: &str, mid: &str) -> Result<SendMsgResponse> {
    self
      .call_typed(
        "sendMsgForward",
        json!({ "scene": scene, "id": id, "mid": mid }),
      )
      .await
  }

  async fn get_file(&self, id: &str) -> Result<FileSegment> {
    self.call_typed("getFile", json!({ "id": id })).await
  }

  async fn get_chat_history(
    &self,
    history_type: &str,
    id: &str,
    count: Option<usize>,
    newer: bool,
  ) -> Result<Vec<PhiliaEvent>> {
    let mut map = Map::new();
    map.insert("type".to_string(), json!(history_type));
    map.insert("id".to_string(), json!(id));
    if let Some(c) = count {
      map.insert("count".to_string(), json!(c));
    }
    map.insert("newer".to_string(), json!(newer));
    self.call_typed("getChatHistory", Value::Object(map)).await
  }

  async fn get_user_list(&self, refresh: bool) -> Result<Vec<String>> {
    self
      .call_typed("getUserList", json!({ "refresh": refresh }))
      .await
  }

  async fn get_user_array(&self, refresh: bool) -> Result<Vec<UserInfo>> {
    self
      .call_typed("getUserArray", json!({ "refresh": refresh }))
      .await
  }

  async fn get_group_list(&self, refresh: bool) -> Result<Vec<String>> {
    self
      .call_typed("getGroupList", json!({ "refresh": refresh }))
      .await
  }

  async fn get_group_array(&self, refresh: bool) -> Result<Vec<GroupInfo>> {
    self
      .call_typed("getGroupArray", json!({ "refresh": refresh }))
      .await
  }

  async fn get_group_member_list(&self, gid: &str, refresh: bool) -> Result<Vec<String>> {
    self
      .call_typed(
        "getGroupMemberList",
        json!({ "id": gid, "refresh": refresh }),
      )
      .await
  }

  async fn get_group_member_array(&self, gid: &str, refresh: bool) -> Result<Vec<GroupMemberInfo>> {
    self
      .call_typed(
        "getGroupMemberArray",
        json!({ "id": gid, "refresh": refresh }),
      )
      .await
  }

  async fn get_request_array(
    &self,
    scene: Option<&str>,
    count: Option<usize>,
  ) -> Result<Vec<PhiliaEvent>> {
    let mut map = Map::new();
    if let Some(s) = scene {
      map.insert("scene".to_string(), json!(s));
    }
    if let Some(c) = count {
      map.insert("count".to_string(), json!(c));
    }
    self.call_typed("getRequestArray", Value::Object(map)).await
  }

  async fn set_request(
    &self,
    id: &str,
    result: bool,
    reason: Option<&str>,
    block: bool,
  ) -> Result<()> {
    let mut map = Map::new();
    map.insert("id".to_string(), json!(id));
    map.insert("result".to_string(), json!(result));
    if let Some(r) = reason {
      map.insert("reason".to_string(), json!(r));
    }
    map.insert("block".to_string(), json!(block));
    self.call_unit("setRequest", Value::Object(map)).await
  }

  async fn upload_cache_file(&self, file: &str) -> Result<String> {
    self
      .call_typed("uploadCacheFile", json!({ "file": file }))
      .await
  }

  async fn clear_cache(&self) -> Result<()> {
    self.call_unit("clearCache", Value::Null).await
  }

  async fn call_raw(&self, method: &str, params: Value) -> Result<Value> {
    self.endpoint.request_raw(method, params).await
  }
}

fn req_id_string(params: &Value, key: &str, method: &str) -> Result<String> {
  match params.get(key) {
    Some(Value::String(s)) => Ok(s.clone()),
    Some(Value::Number(n)) => Ok(n.to_string()),
    _ => Err(PhiliaError::msg(format!(
      "{method}: missing string field '{key}'"
    ))),
  }
}

fn req_str<'a>(params: &'a Value, key: &str, method: &str) -> Result<&'a str> {
  params
    .get(key)
    .and_then(Value::as_str)
    .ok_or_else(|| PhiliaError::msg(format!("{method}: missing string field '{key}'")))
}

fn opt_str<'a>(params: &'a Value, key: &str) -> Option<&'a str> {
  params.get(key).and_then(Value::as_str)
}

fn opt_bool(params: &Value, key: &str) -> bool {
  params.get(key).and_then(Value::as_bool).unwrap_or(false)
}

fn req_bool(params: &Value, key: &str, method: &str) -> Result<bool> {
  params
    .get(key)
    .and_then(Value::as_bool)
    .ok_or_else(|| PhiliaError::msg(format!("{method}: missing bool field '{key}'")))
}

fn opt_usize(params: &Value, key: &str) -> Option<usize> {
  params
    .get(key)
    .and_then(Value::as_u64)
    .and_then(|v| usize::try_from(v).ok())
}

fn req_field<'a>(params: &'a Value, key: &str, method: &str) -> Result<&'a Value> {
  params
    .get(key)
    .ok_or_else(|| PhiliaError::msg(format!("{method}: missing field '{key}'")))
}

fn parse_field<T: DeserializeOwned>(params: &Value, key: &str, method: &str) -> Result<T> {
  let val = req_field(params, key, method)?;
  serde_json::from_value(val.clone())
    .map_err(|e| PhiliaError::msg(format!("{method}: invalid field '{key}': {e}")))
}

fn to_json<T: serde::Serialize>(value: T, method: &str) -> Result<Value> {
  serde_json::to_value(value)
    .map_err(|e| PhiliaError::msg(format!("{method}: failed to serialize response: {e}")))
}

/// Server-side dispatcher routing incoming Philia camelCase RPC methods to a [`PhiliaApi`] impl.
pub async fn dispatch_api_call(api: &dyn PhiliaApi, method: &str, params: Value) -> Result<Value> {
  match method {
    "getVersion" => to_json(api.get_version().await?, method),
    "getSelfInfo" => to_json(
      api.get_self_info(opt_bool(&params, "refresh")).await?,
      method,
    ),
    "setSelfInfo" => {
      let data = req_field(&params, "data", method)?.clone();
      api.set_self_info(data).await?;
      Ok(Value::Null)
    }
    "getUserInfo" => {
      let id = req_id_string(&params, "id", method)?;
      let refresh = opt_bool(&params, "refresh");
      to_json(api.get_user_info(&id, refresh).await?, method)
    }
    "getGroupInfo" => {
      let id = req_id_string(&params, "id", method)?;
      let refresh = opt_bool(&params, "refresh");
      to_json(api.get_group_info(&id, refresh).await?, method)
    }
    "getGroupMemberInfo" => {
      let gid = req_id_string(&params, "id", method)?;
      let uid = req_id_string(&params, "uid", method)?;
      let refresh = opt_bool(&params, "refresh");
      to_json(
        api.get_group_member_info(&gid, &uid, refresh).await?,
        method,
      )
    }
    "setInfo" => {
      let scene = req_str(&params, "scene", method)?;
      let id = req_id_string(&params, "id", method)?;
      let data = req_field(&params, "data", method)?.clone();
      api.set_info(scene, &id, data).await?;
      Ok(Value::Null)
    }
    "setGroupMemberInfo" => {
      let gid = req_id_string(&params, "id", method)?;
      let uid = req_id_string(&params, "uid", method)?;
      let data = req_field(&params, "data", method)?.clone();
      api.set_group_member_info(&gid, &uid, data).await?;
      Ok(Value::Null)
    }
    "delUser" => {
      let id = req_id_string(&params, "id", method)?;
      let block = opt_bool(&params, "block");
      api.del_user(&id, block).await?;
      Ok(Value::Null)
    }
    "delGroup" => {
      let id = req_id_string(&params, "id", method)?;
      let block = opt_bool(&params, "block");
      let dismiss = opt_bool(&params, "dismiss");
      api.del_group(&id, block, dismiss).await?;
      Ok(Value::Null)
    }
    "delGroupMember" => {
      let gid = req_id_string(&params, "id", method)?;
      let uid = req_id_string(&params, "uid", method)?;
      let block = opt_bool(&params, "block");
      api.del_group_member(&gid, &uid, block).await?;
      Ok(Value::Null)
    }
    "sendMsg" => {
      let scene = req_str(&params, "scene", method)?;
      let id = req_id_string(&params, "id", method)?;
      let raw_data = req_field(&params, "data", method)?;
      let data = parse_message_segments(raw_data)
        .map_err(|e| PhiliaError::msg(format!("{method}: invalid field 'data': {e}")))?;
      to_json(api.send_msg(scene, &id, data).await?, method)
    }
    "sendMultiMsg" => {
      let scene = req_str(&params, "scene", method)?;
      let id = req_id_string(&params, "id", method)?;
      let data: Vec<ForwardNode> = parse_field(&params, "data", method)?;
      to_json(api.send_multi_msg(scene, &id, data).await?, method)
    }
    "getMsg" => {
      let id = req_id_string(&params, "id", method)?;
      to_json(api.get_msg(&id).await?, method)
    }
    "delMsg" => {
      let id = req_id_string(&params, "id", method)?;
      api.del_msg(&id).await?;
      Ok(Value::Null)
    }
    "sendMsgForward" => {
      let scene = req_str(&params, "scene", method)?;
      let id = req_id_string(&params, "id", method)?;
      let mid = req_id_string(&params, "mid", method)?;
      to_json(api.send_msg_forward(scene, &id, &mid).await?, method)
    }
    "getFile" => {
      let id = req_id_string(&params, "id", method)?;
      to_json(api.get_file(&id).await?, method)
    }
    "getChatHistory" => {
      let history_type = req_str(&params, "type", method)?;
      let id = req_id_string(&params, "id", method)?;
      let count = opt_usize(&params, "count");
      let newer = opt_bool(&params, "newer");
      to_json(
        api
          .get_chat_history(history_type, &id, count, newer)
          .await?,
        method,
      )
    }
    "getUserList" => to_json(
      api.get_user_list(opt_bool(&params, "refresh")).await?,
      method,
    ),
    "getUserArray" => to_json(
      api.get_user_array(opt_bool(&params, "refresh")).await?,
      method,
    ),
    "getGroupList" => to_json(
      api.get_group_list(opt_bool(&params, "refresh")).await?,
      method,
    ),
    "getGroupArray" => to_json(
      api.get_group_array(opt_bool(&params, "refresh")).await?,
      method,
    ),
    "getGroupMemberList" => {
      let gid = req_id_string(&params, "id", method)?;
      let refresh = opt_bool(&params, "refresh");
      to_json(api.get_group_member_list(&gid, refresh).await?, method)
    }
    "getGroupMemberArray" => {
      let gid = req_id_string(&params, "id", method)?;
      let refresh = opt_bool(&params, "refresh");
      to_json(api.get_group_member_array(&gid, refresh).await?, method)
    }
    "getRequestArray" => {
      let scene = opt_str(&params, "scene");
      let count = opt_usize(&params, "count");
      to_json(api.get_request_array(scene, count).await?, method)
    }
    "setRequest" => {
      let id = req_id_string(&params, "id", method)?;
      let result = req_bool(&params, "result", method)?;
      let reason = opt_str(&params, "reason");
      let block = opt_bool(&params, "block");
      api.set_request(&id, result, reason, block).await?;
      Ok(Value::Null)
    }
    "uploadCacheFile" => {
      let file = req_str(&params, "file", method)?;
      to_json(api.upload_cache_file(file).await?, method)
    }
    "clearCache" => {
      api.clear_cache().await?;
      Ok(Value::Null)
    }
    _ => api.call_raw(method, params).await,
  }
}
