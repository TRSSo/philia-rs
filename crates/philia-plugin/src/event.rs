use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use philia_protocol::types::{MemberRole, MessageSegment, PhiliaEvent};
use philia_util::PhiliaError;
use tracing::{debug, error};

use crate::context::{BaseContext, HookRegistry, PluginContext};
use crate::manager::{RegisteredCommand, RegisteredEvent, RegisteredMiddleware, SubPluginPolicy};
use crate::types::{CommandConfig, NextFn, PermissionLevel};

/// Resolve the effective [`PermissionLevel`] of an event sender.
pub fn resolve_permission_level(event: &PhiliaEvent) -> PermissionLevel {
  if event.user.block == Some(true) {
    return PermissionLevel::Ban;
  }
  if let Some(ref member) = event.member {
    return match member.role {
      Some(MemberRole::Owner) => PermissionLevel::Owner,
      Some(MemberRole::Admin) => PermissionLevel::Admin,
      Some(MemberRole::Member) | None => PermissionLevel::User,
    };
  }
  PermissionLevel::User
}

fn plugin_allowed_for_event(
  plugin_name: &str,
  event: &PhiliaEvent,
  policies: &BTreeMap<String, SubPluginPolicy>,
) -> bool {
  let Some(policy) = policies.get(plugin_name) else {
    return true;
  };
  let group_id = event.group.as_ref().map(|g| g.id.as_str());
  policy.is_allowed_in_group(group_id)
}

fn build_plugin_context(
  event: PhiliaEvent,
  plugin_name: String,
  base: &BaseContext,
  hooks: Arc<HookRegistry>,
  policies: &BTreeMap<String, SubPluginPolicy>,
) -> PluginContext {
  let policy_cfg = policies.get(&plugin_name).map(|p| &p.config);
  PluginContext::from_base_with_policy(event, plugin_name, base, hooks, policy_cfg)
}

pub struct EventDispatcher {
  pub hooks: Arc<HookRegistry>,
  pub command_config: CommandConfig,
}

impl EventDispatcher {
  pub fn new(hooks: Arc<HookRegistry>, command_config: CommandConfig) -> Self {
    Self {
      hooks,
      command_config,
    }
  }

  pub async fn dispatch(
    &self,
    event: PhiliaEvent,
    base: &BaseContext,
    middlewares: &[RegisteredMiddleware],
    commands: &[RegisteredCommand],
    events: &[RegisteredEvent],
  ) -> bool {
    let empty_policies = BTreeMap::new();
    self
      .dispatch_hooks(event, base, middlewares, commands, events, &empty_policies)
      .await
  }

  pub async fn dispatch_with_policies(
    &self,
    event: PhiliaEvent,
    base: &BaseContext,
    middlewares: &[RegisteredMiddleware],
    commands: &[RegisteredCommand],
    events: &[RegisteredEvent],
    policies: &BTreeMap<String, SubPluginPolicy>,
  ) -> bool {
    self
      .dispatch_hooks(event, base, middlewares, commands, events, policies)
      .await
  }

  async fn dispatch_hooks(
    &self,
    event: PhiliaEvent,
    base: &BaseContext,
    middlewares: &[RegisteredMiddleware],
    commands: &[RegisteredCommand],
    events: &[RegisteredEvent],
    policies: &BTreeMap<String, SubPluginPolicy>,
  ) -> bool {
    let matched = self.hooks.match_all(&event).await;
    for (_id, plugin_name, handler) in matched {
      let ctx = build_plugin_context(
        event.clone(),
        plugin_name.clone(),
        base,
        Arc::clone(&self.hooks),
        policies,
      );
      debug!(plugin = %plugin_name, "[hook] start");
      let fut = handler(ctx);
      match tokio::spawn(fut).await {
        Ok(Ok(false)) => {
          debug!(plugin = %plugin_name, "[hook] pass through");
          continue;
        }
        Ok(Ok(true)) => {
          debug!(plugin = %plugin_name, "[hook] intercepted");
          return true;
        }
        Ok(Err(err)) => {
          error!(plugin = %plugin_name, error = %err, "[hook] error");
          return true;
        }
        Err(join_err) => {
          error!(plugin = %plugin_name, error = %join_err, "[hook] panicked");
          return true;
        }
      }
    }

    self
      .dispatch_middleware(event, base, middlewares, commands, events, policies)
      .await
  }

  async fn dispatch_middleware(
    &self,
    event: PhiliaEvent,
    base: &BaseContext,
    middlewares: &[RegisteredMiddleware],
    commands: &[RegisteredCommand],
    events: &[RegisteredEvent],
    policies: &BTreeMap<String, SubPluginPolicy>,
  ) -> bool {
    let matching_mw: Vec<RegisteredMiddleware> = middlewares
      .iter()
      .filter(|m| {
        m.def.event_type == event.event_type
          && m
            .def
            .scene
            .as_deref()
            .is_none_or(|scene| scene == event.scene)
          && plugin_allowed_for_event(&m.plugin_name, &event, policies)
      })
      .cloned()
      .collect();

    let commands_vec = commands.to_vec();
    let events_vec = events.to_vec();
    let base_owned = base.clone();
    let hooks = Arc::clone(&self.hooks);
    let cmd_cfg = self.command_config.clone();
    let policies_arc = Arc::new(policies.clone());

    run_middleware_at(
      0,
      Arc::new(matching_mw),
      event,
      base_owned,
      hooks,
      cmd_cfg,
      Arc::new(commands_vec),
      Arc::new(events_vec),
      policies_arc,
    )
    .await
  }

  pub async fn dispatch_event_and_commands(
    &self,
    event: &PhiliaEvent,
    base: &BaseContext,
    commands: &[RegisteredCommand],
    events: &[RegisteredEvent],
  ) -> bool {
    let empty_policies = BTreeMap::new();
    dispatch_event_inner(
      event,
      base,
      &self.hooks,
      &self.command_config,
      commands,
      events,
      &empty_policies,
    )
    .await
  }

  pub async fn dispatch_commands(
    &self,
    event: &PhiliaEvent,
    base: &BaseContext,
    commands: &[RegisteredCommand],
  ) -> bool {
    let empty_policies = BTreeMap::new();
    dispatch_commands_inner(
      event,
      base,
      &self.hooks,
      &self.command_config,
      commands,
      &empty_policies,
    )
    .await
  }
}

#[allow(clippy::too_many_arguments)]
fn run_middleware_at(
  index: usize,
  middlewares: Arc<Vec<RegisteredMiddleware>>,
  event: PhiliaEvent,
  base: BaseContext,
  hooks: Arc<HookRegistry>,
  cmd_cfg: CommandConfig,
  commands: Arc<Vec<RegisteredCommand>>,
  events: Arc<Vec<RegisteredEvent>>,
  policies: Arc<BTreeMap<String, SubPluginPolicy>>,
) -> crate::context::BoxFuture<'static, bool> {
  Box::pin(async move {
    if index >= middlewares.len() {
      return dispatch_event_inner(
        &event, &base, &hooks, &cmd_cfg, &commands, &events, &policies,
      )
      .await;
    }

    let mw = &middlewares[index];
    let plugin_name = mw.plugin_name.clone();
    let handler = Arc::clone(&mw.def.handler);
    let ctx = build_plugin_context(
      event.clone(),
      plugin_name.clone(),
      &base,
      Arc::clone(&hooks),
      &policies,
    );

    let called = Arc::new(AtomicBool::new(false));
    let next_plugin_name = plugin_name.clone();
    let next: NextFn = Arc::new(move || {
      let called = Arc::clone(&called);
      let next_plugin_name = next_plugin_name.clone();
      let middlewares = Arc::clone(&middlewares);
      let event = event.clone();
      let base = base.clone();
      let hooks = Arc::clone(&hooks);
      let cmd_cfg = cmd_cfg.clone();
      let commands = Arc::clone(&commands);
      let events = Arc::clone(&events);
      let policies = Arc::clone(&policies);
      Box::pin(async move {
        if called.swap(true, Ordering::SeqCst) {
          error!(plugin = %next_plugin_name, "[middleware] duplicate next() call");
          return Err(PhiliaError::msg("middleware called next() more than once"));
        }
        Ok(
          run_middleware_at(
            index + 1,
            middlewares,
            event,
            base,
            hooks,
            cmd_cfg,
            commands,
            events,
            policies,
          )
          .await,
        )
      })
    });

    debug!(plugin = %plugin_name, "[middleware] start");
    let fut = handler(ctx, next);
    match tokio::spawn(fut).await {
      Ok(Ok(handled)) => {
        debug!(plugin = %plugin_name, handled, "[middleware] done");
        handled
      }
      Ok(Err(err)) => {
        error!(plugin = %plugin_name, error = %err, "[middleware] error");
        true
      }
      Err(join_err) => {
        error!(plugin = %plugin_name, error = %join_err, "[middleware] panicked");
        true
      }
    }
  })
}

async fn dispatch_event_inner(
  event: &PhiliaEvent,
  base: &BaseContext,
  hooks: &Arc<HookRegistry>,
  cmd_cfg: &CommandConfig,
  commands: &[RegisteredCommand],
  events: &[RegisteredEvent],
  policies: &BTreeMap<String, SubPluginPolicy>,
) -> bool {
  if event.event_type == "message"
    && dispatch_commands_inner(event, base, hooks, cmd_cfg, commands, policies).await
  {
    return true;
  }

  for entry in events {
    if entry.def.event_type != event.event_type {
      continue;
    }
    if let Some(ref scene) = entry.def.scene
      && scene != &event.scene
    {
      continue;
    }
    if !plugin_allowed_for_event(&entry.plugin_name, event, policies) {
      continue;
    }

    let ctx = build_plugin_context(
      event.clone(),
      entry.plugin_name.clone(),
      base,
      Arc::clone(hooks),
      policies,
    );
    let handler = Arc::clone(&entry.def.handler);
    let plugin_name = entry.plugin_name.clone();
    debug!(plugin = %plugin_name, "[event] start");
    match tokio::spawn(handler(ctx)).await {
      Ok(Ok(())) => debug!(plugin = %plugin_name, "[event] done"),
      Ok(Err(err)) => error!(plugin = %plugin_name, error = %err, "[event] error"),
      Err(join_err) => error!(plugin = %plugin_name, error = %join_err, "[event] panicked"),
    }
    return true;
  }

  false
}

/// Concatenates only `MessageSegment::Text` segments from a message event.
pub fn extract_text_message(event: &PhiliaEvent) -> String {
  let Some(ref segments) = event.message else {
    return String::new();
  };
  let mut out = String::new();
  for seg in segments {
    if let MessageSegment::Text { data, .. } = seg {
      out.push_str(data);
    }
  }
  out
}

async fn dispatch_commands_inner(
  event: &PhiliaEvent,
  base: &BaseContext,
  hooks: &Arc<HookRegistry>,
  cmd_cfg: &CommandConfig,
  commands: &[RegisteredCommand],
  policies: &BTreeMap<String, SubPluginPolicy>,
) -> bool {
  let full_text = extract_text_message(event);
  let Some(body) = full_text.strip_prefix(&cmd_cfg.prefix) else {
    return false;
  };
  let sender_perm = resolve_permission_level(event);

  for entry in commands {
    if entry.def.event_type != event.event_type {
      continue;
    }
    if let Some(ref scene) = entry.def.scene
      && scene != &event.scene
    {
      continue;
    }
    if !plugin_allowed_for_event(&entry.plugin_name, event, policies) {
      continue;
    }
    if let Some(required) = entry.def.permission
      && sender_perm > required
    {
      debug!(
        plugin = %entry.plugin_name,
        ?sender_perm,
        ?required,
        "[command] denied by permission level"
      );
      continue;
    }

    let matcher = entry.def.matcher.clone();
    let body_owned = body.to_string();
    let split_owned = cmd_cfg.split.clone();
    let match_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
      matcher.try_match(&body_owned, &split_owned)
    }));

    let matched = match match_res {
      Ok(Some(m)) => m,
      Ok(None) => continue,
      Err(_) => {
        error!(plugin = %entry.plugin_name, "[command] matcher panicked");
        continue;
      }
    };

    let ctx = build_plugin_context(
      event.clone(),
      entry.plugin_name.clone(),
      base,
      Arc::clone(hooks),
      policies,
    );
    let handler = Arc::clone(&entry.def.handler);
    let plugin_name = entry.plugin_name.clone();
    debug!(plugin = %plugin_name, "[command] start");
    match tokio::spawn(handler(ctx, matched)).await {
      Ok(Ok(())) => debug!(plugin = %plugin_name, "[command] done"),
      Ok(Err(err)) => error!(plugin = %plugin_name, error = %err, "[command] error"),
      Err(join_err) => {
        error!(plugin = %plugin_name, error = %join_err, "[command] panicked");
      }
    }
    return true;
  }

  false
}
