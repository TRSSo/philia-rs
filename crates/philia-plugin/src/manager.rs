use std::collections::HashSet;
use std::sync::{Arc, RwLock as StdRwLock};

use philia_util::{PhiliaError, Result};
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;
use tokio::task::JoinHandle;
use tracing::{debug, error};

use crate::context::{BaseContext, GlobalContext};
use crate::types::{
  CommandDef, EventDef, LifecycleBaseHandler, LifecycleGlobalHandler, MiddlewareDef, Plugin,
  PluginDef, ScheduleDef,
};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct SubPluginInfo {
  pub id: String,
  pub name: String,
  pub desc: String,
  pub priority: i32,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub file: Option<String>,
  pub enabled: bool,
  pub commands: Vec<String>,
  pub event_count: usize,
  pub middleware_count: usize,
  pub schedule_count: usize,
  pub hot_reloadable: bool,
}

#[derive(Clone)]
pub struct RegisteredCommand {
  pub plugin_name: String,
  pub plugin_priority: i32,
  pub def: CommandDef,
}

#[derive(Clone)]
pub struct RegisteredMiddleware {
  pub plugin_name: String,
  pub priority: i32,
  pub def: MiddlewareDef,
}

#[derive(Clone)]
pub struct RegisteredEvent {
  pub plugin_name: String,
  pub plugin_priority: i32,
  pub def: EventDef,
}

#[derive(Clone)]
struct RegisteredSchedule {
  plugin_name: String,
  def: ScheduleDef,
}

#[derive(Clone)]
struct RegisteredLifecycleGlobal {
  plugin_name: String,
  handler: LifecycleGlobalHandler,
}

#[derive(Clone)]
struct RegisteredLifecycleBase {
  plugin_name: String,
  handler: LifecycleBaseHandler,
}

pub struct PluginManager {
  pub ctx: GlobalContext,
  plugins: Vec<PluginDef>,
  disabled: StdRwLock<HashSet<String>>,
  pub commands: Vec<RegisteredCommand>,
  pub middlewares: Vec<RegisteredMiddleware>,
  pub events: Vec<RegisteredEvent>,
  schedules: Vec<RegisteredSchedule>,
  start_hooks: Vec<RegisteredLifecycleGlobal>,
  stop_hooks: Vec<RegisteredLifecycleGlobal>,
  connect_hooks: Vec<RegisteredLifecycleBase>,
  close_hooks: Vec<RegisteredLifecycleBase>,
  schedule_tasks: Mutex<Vec<JoinHandle<()>>>,
}

impl Default for PluginManager {
  fn default() -> Self {
    Self::new(GlobalContext::new())
  }
}

impl PluginManager {
  pub fn new(ctx: GlobalContext) -> Self {
    Self {
      ctx,
      plugins: Vec::new(),
      disabled: StdRwLock::new(HashSet::new()),
      commands: Vec::new(),
      middlewares: Vec::new(),
      events: Vec::new(),
      schedules: Vec::new(),
      start_hooks: Vec::new(),
      stop_hooks: Vec::new(),
      connect_hooks: Vec::new(),
      close_hooks: Vec::new(),
      schedule_tasks: Mutex::new(Vec::new()),
    }
  }

  pub fn register(&mut self, plugin: PluginDef) {
    self.plugins.push(plugin);
    self.rebuild();
  }

  pub fn register_trait(&mut self, plugin: &dyn Plugin) {
    self.register(plugin.into_def());
  }

  pub fn plugin_names(&self) -> Vec<&str> {
    self.plugins.iter().map(|p| p.name.as_str()).collect()
  }

  pub fn has_disabled_plugins(&self) -> bool {
    self.disabled.read().ok().is_some_and(|set| !set.is_empty())
  }

  pub fn is_plugin_enabled(&self, name: &str) -> bool {
    self
      .disabled
      .read()
      .ok()
      .is_none_or(|set| !set.contains(name))
  }

  pub fn active_middlewares(&self) -> Vec<RegisteredMiddleware> {
    let Ok(disabled) = self.disabled.read() else {
      return self.middlewares.clone();
    };
    self
      .middlewares
      .iter()
      .filter(|m| !disabled.contains(&m.plugin_name))
      .cloned()
      .collect()
  }

  pub fn active_commands(&self) -> Vec<RegisteredCommand> {
    let Ok(disabled) = self.disabled.read() else {
      return self.commands.clone();
    };
    self
      .commands
      .iter()
      .filter(|c| !disabled.contains(&c.plugin_name))
      .cloned()
      .collect()
  }

  pub fn active_events(&self) -> Vec<RegisteredEvent> {
    let Ok(disabled) = self.disabled.read() else {
      return self.events.clone();
    };
    self
      .events
      .iter()
      .filter(|e| !disabled.contains(&e.plugin_name))
      .cloned()
      .collect()
  }

  pub fn list_sub_plugins(&self) -> Vec<SubPluginInfo> {
    let disabled = self.disabled.read().map(|g| g.clone()).unwrap_or_default();
    self
      .plugins
      .iter()
      .map(|p| SubPluginInfo {
        id: p.name.clone(),
        name: p.name.clone(),
        desc: p.desc.clone(),
        priority: p.priority,
        file: None,
        enabled: !disabled.contains(&p.name),
        commands: p
          .commands
          .iter()
          .map(|c| c.matcher.display_trigger())
          .collect(),
        event_count: p.events.len(),
        middleware_count: p.middlewares.len(),
        schedule_count: p.schedules.len(),
        hot_reloadable: false,
      })
      .collect()
  }

  pub async fn set_sub_plugin_enabled(
    &self,
    target: &str,
    enabled: bool,
  ) -> Result<Vec<SubPluginInfo>> {
    let trimmed = target.trim();
    if trimmed.is_empty() {
      return Err(PhiliaError::new(
        "TypeError",
        "sub-plugin id or name must not be empty",
      ));
    }
    let Some(plugin) = self.plugins.iter().find(|p| p.name == trimmed) else {
      return Err(PhiliaError::msg(format!("sub-plugin not found: {trimmed}")));
    };

    let changed = {
      let mut set = self
        .disabled
        .write()
        .map_err(|_| PhiliaError::msg("sub-plugin lock poisoned"))?;
      if enabled {
        set.remove(&plugin.name)
      } else {
        set.insert(plugin.name.clone())
      }
    };

    if changed {
      let had_running_schedules = self.active_schedule_count().await > 0;
      if !enabled {
        if let Some(ref on_stop) = plugin.on_stop {
          let _ = tokio::spawn((on_stop)(self.ctx.clone())).await;
        }
      } else if let Some(ref on_start) = plugin.on_start {
        let _ = tokio::spawn((on_start)(self.ctx.clone())).await;
      }
      if had_running_schedules || (enabled && !plugin.schedules.is_empty()) {
        self.start_schedules().await;
      }
    }

    Ok(self.list_sub_plugins())
  }

  fn rebuild(&mut self) {
    // Stable ascending sort matching TypeScript: `a.priority - b.priority`.
    self.plugins.sort_by_key(|p| p.priority);

    self.commands.clear();
    self.middlewares.clear();
    self.events.clear();
    self.schedules.clear();
    self.start_hooks.clear();
    self.stop_hooks.clear();
    self.connect_hooks.clear();
    self.close_hooks.clear();

    for p in &self.plugins {
      for cmd in &p.commands {
        self.commands.push(RegisteredCommand {
          plugin_name: p.name.clone(),
          plugin_priority: p.priority,
          def: cmd.clone(),
        });
      }
      for mw in &p.middlewares {
        self.middlewares.push(RegisteredMiddleware {
          plugin_name: p.name.clone(),
          priority: mw.priority,
          def: mw.clone(),
        });
      }
      for ev in &p.events {
        self.events.push(RegisteredEvent {
          plugin_name: p.name.clone(),
          plugin_priority: p.priority,
          def: ev.clone(),
        });
      }
      for sched in &p.schedules {
        self.schedules.push(RegisteredSchedule {
          plugin_name: p.name.clone(),
          def: sched.clone(),
        });
      }
      if let Some(ref on_start) = p.on_start {
        self.start_hooks.push(RegisteredLifecycleGlobal {
          plugin_name: p.name.clone(),
          handler: Arc::clone(on_start),
        });
      }
      if let Some(ref on_stop) = p.on_stop {
        self.stop_hooks.push(RegisteredLifecycleGlobal {
          plugin_name: p.name.clone(),
          handler: Arc::clone(on_stop),
        });
      }
      if let Some(ref on_connect) = p.on_connect {
        self.connect_hooks.push(RegisteredLifecycleBase {
          plugin_name: p.name.clone(),
          handler: Arc::clone(on_connect),
        });
      }
      if let Some(ref on_close) = p.on_close {
        self.close_hooks.push(RegisteredLifecycleBase {
          plugin_name: p.name.clone(),
          handler: Arc::clone(on_close),
        });
      }
    }

    // Ensure middleware chain is stably sorted by explicit middleware priority ascending.
    self.middlewares.sort_by_key(|m| m.priority);
  }

  pub async fn start_schedules(&self) {
    self.cancel_schedules().await;
    let mut tasks = self.schedule_tasks.lock().await;
    for sched in &self.schedules {
      if !self.is_plugin_enabled(&sched.plugin_name) {
        continue;
      }
      let interval_dur = sched.def.interval;
      let handler = Arc::clone(&sched.def.handler);
      let plugin_name = sched.plugin_name.clone();
      let ctx = self.ctx.clone();
      let handle = tokio::spawn(async move {
        let mut ticker = tokio::time::interval(interval_dur);
        // First tick completes immediately; consume it so the handler fires after `interval_dur`.
        ticker.tick().await;
        loop {
          ticker.tick().await;
          debug!(plugin = %plugin_name, "[schedule] tick");
          let fut = handler(ctx.clone());
          match tokio::spawn(fut).await {
            Ok(Ok(())) => {}
            Ok(Err(err)) => {
              error!(plugin = %plugin_name, error = %err, "[schedule] error");
            }
            Err(join_err) => {
              error!(plugin = %plugin_name, error = %join_err, "[schedule] panicked");
            }
          }
        }
      });
      tasks.push(handle);
    }
  }

  pub async fn cancel_schedules(&self) {
    let mut tasks = self.schedule_tasks.lock().await;
    for handle in tasks.drain(..) {
      handle.abort();
      let _ = handle.await;
    }
  }

  pub async fn active_schedule_count(&self) -> usize {
    let tasks = self.schedule_tasks.lock().await;
    tasks.iter().filter(|h| !h.is_finished()).count()
  }

  pub async fn exec_start(&self) {
    for hook in &self.start_hooks {
      if !self.is_plugin_enabled(&hook.plugin_name) {
        continue;
      }
      let fut = (hook.handler)(self.ctx.clone());
      match tokio::spawn(fut).await {
        Ok(Ok(())) => {}
        Ok(Err(err)) => {
          error!(plugin = %hook.plugin_name, error = %err, "[start] error");
        }
        Err(join_err) => {
          error!(plugin = %hook.plugin_name, error = %join_err, "[start] panicked");
        }
      }
    }
    self.start_schedules().await;
  }

  pub async fn exec_stop(&self) {
    self.cancel_schedules().await;
    for hook in &self.stop_hooks {
      if !self.is_plugin_enabled(&hook.plugin_name) {
        continue;
      }
      let fut = (hook.handler)(self.ctx.clone());
      match tokio::spawn(fut).await {
        Ok(Ok(())) => {}
        Ok(Err(err)) => {
          error!(plugin = %hook.plugin_name, error = %err, "[stop] error");
        }
        Err(join_err) => {
          error!(plugin = %hook.plugin_name, error = %join_err, "[stop] panicked");
        }
      }
    }
  }

  pub async fn exec_connect(&self, base: &BaseContext) {
    for hook in &self.connect_hooks {
      if !self.is_plugin_enabled(&hook.plugin_name) {
        continue;
      }
      let fut = (hook.handler)(base.clone());
      match tokio::spawn(fut).await {
        Ok(Ok(())) => {}
        Ok(Err(err)) => {
          error!(plugin = %hook.plugin_name, error = %err, "[connect] error");
        }
        Err(join_err) => {
          error!(plugin = %hook.plugin_name, error = %join_err, "[connect] panicked");
        }
      }
    }
  }

  pub async fn exec_close(&self, base: &BaseContext) {
    for hook in &self.close_hooks {
      if !self.is_plugin_enabled(&hook.plugin_name) {
        continue;
      }
      let fut = (hook.handler)(base.clone());
      match tokio::spawn(fut).await {
        Ok(Ok(())) => {}
        Ok(Err(err)) => {
          error!(plugin = %hook.plugin_name, error = %err, "[close] error");
        }
        Err(join_err) => {
          error!(plugin = %hook.plugin_name, error = %join_err, "[close] panicked");
        }
      }
    }
  }
}
