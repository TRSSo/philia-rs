//! OneBot v11 application-side WebSocket protocol dispatcher.

use crate::app::api::handle_action;
use crate::app::event::philia_to_ob11_event;
use crate::types::Ob11ActionResponse;
use philia_protocol::{PhiliaApi, PhiliaEvent};
use philia_util::Result;
use serde_json::Value;
use std::sync::Arc;
use tracing::warn;

/// Protocol dispatcher handling incoming OneBot v11 action frames and outgoing Philia events.
#[derive(Clone)]
pub struct OneBotAppProtocol {
    pub api: Arc<dyn PhiliaApi>,
    pub self_id: i64,
}

impl OneBotAppProtocol {
    pub fn new(api: Arc<dyn PhiliaApi>, self_id: i64) -> Self {
        Self { api, self_id }
    }

    /// Handle an incoming JSON frame. Returns `Some(response)` for action requests,
    /// or `None` for malformed / non-object frames.
    pub async fn handle_frame(&self, data: &Value) -> Option<Ob11ActionResponse> {
        let obj = match data.as_object() {
            Some(o) => o,
            None => {
                warn!("ignoring non-object OneBot frame: {data}");
                return None;
            }
        };
        let action = match obj.get("action").and_then(Value::as_str) {
            Some(a) => a,
            None => {
                warn!("ignoring OneBot frame without action string: {data}");
                return None;
            }
        };
        let params = obj.get("params").unwrap_or(&Value::Null);
        let echo = obj.get("echo").cloned();

        let resp = match handle_action(&self.api, self.self_id, action, params).await {
            Ok(result) => Ob11ActionResponse::ok(result, echo),
            Err(err) => Ob11ActionResponse::failed(err.retcode, err.message, echo),
        };
        Some(resp)
    }

    /// Convert a [`PhiliaEvent`] into an OneBot v11 JSON event payload.
    pub fn convert_event(&self, event: &PhiliaEvent) -> Result<Value> {
        philia_to_ob11_event(self.self_id, event)
    }
}
