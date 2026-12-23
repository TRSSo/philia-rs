use std::sync::Arc;
use std::time::Duration;

use philia_util::{PhiliaError, Result};
use regex::Regex;
use serde::{Deserialize, Serialize};

use crate::context::{BaseContext, BoxFuture, GlobalContext, PluginContext};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum PermissionLevel {
    Owner,
    Admin,
    User,
    Ban,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CommandConfig {
    pub prefix: String,
    pub split: String,
}

impl Default for CommandConfig {
    fn default() -> Self {
        Self {
            prefix: "/".to_string(),
            split: " ".to_string(),
        }
    }
}

impl CommandConfig {
    pub fn verify(&self) -> Result<()> {
        if self.prefix.is_empty() {
            return Err(PhiliaError::new(
                "TypeError",
                "command.prefix must not be empty",
            ));
        }
        if self.prefix.contains('\n') || self.prefix.contains('\r') {
            return Err(PhiliaError::new(
                "TypeError",
                "command.prefix must not contain newlines",
            ));
        }
        if self.split.contains('\n') || self.split.contains('\r') {
            return Err(PhiliaError::new(
                "TypeError",
                "command.split must not contain newlines",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub enum CommandMatcher {
    Exact(String),
    Multi(Vec<String>),
    Regex(Regex),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommandMatch {
    Exact { args: String },
    Multi { cmd: String, args: String },
    Regex { captures: Vec<Option<String>> },
}

impl CommandMatcher {
    pub fn try_match(&self, msg: &str, split: &str) -> Option<CommandMatch> {
        match self {
            Self::Exact(cmd) => {
                let needle = format!("{cmd}{split}");
                msg.strip_prefix(&needle).map(|args| CommandMatch::Exact {
                    args: args.to_string(),
                })
            }
            Self::Multi(cmds) => {
                for cmd in cmds {
                    let needle = format!("{cmd}{split}");
                    if let Some(args) = msg.strip_prefix(&needle) {
                        return Some(CommandMatch::Multi {
                            cmd: cmd.clone(),
                            args: args.to_string(),
                        });
                    }
                }
                None
            }
            Self::Regex(re) => {
                let caps = re.captures(msg)?;
                let captures = (0..caps.len())
                    .map(|i| caps.get(i).map(|m| m.as_str().to_string()))
                    .collect();
                Some(CommandMatch::Regex { captures })
            }
        }
    }
}

pub type CommandHandler =
    Arc<dyn Fn(PluginContext, CommandMatch) -> BoxFuture<'static, Result<()>> + Send + Sync>;

pub type NextFn = Arc<dyn Fn() -> BoxFuture<'static, Result<bool>> + Send + Sync>;

pub type MiddlewareHandler =
    Arc<dyn Fn(PluginContext, NextFn) -> BoxFuture<'static, Result<bool>> + Send + Sync>;

pub type EventHandler = Arc<dyn Fn(PluginContext) -> BoxFuture<'static, Result<()>> + Send + Sync>;

pub type ScheduleHandler =
    Arc<dyn Fn(GlobalContext) -> BoxFuture<'static, Result<()>> + Send + Sync>;

pub type LifecycleGlobalHandler =
    Arc<dyn Fn(GlobalContext) -> BoxFuture<'static, Result<()>> + Send + Sync>;

pub type LifecycleBaseHandler =
    Arc<dyn Fn(BaseContext) -> BoxFuture<'static, Result<()>> + Send + Sync>;

#[derive(Clone)]
pub struct CommandDef {
    pub matcher: CommandMatcher,
    pub event_type: String,
    pub scene: Option<String>,
    pub permission: Option<PermissionLevel>,
    pub handler: CommandHandler,
}

#[derive(Clone)]
pub struct MiddlewareDef {
    pub event_type: String,
    pub scene: Option<String>,
    pub priority: i32,
    pub handler: MiddlewareHandler,
}

#[derive(Clone)]
pub struct EventDef {
    pub event_type: String,
    pub scene: Option<String>,
    pub handler: EventHandler,
}

#[derive(Clone)]
pub struct ScheduleDef {
    pub interval: Duration,
    pub handler: ScheduleHandler,
}

#[derive(Clone)]
pub struct PluginDef {
    pub name: String,
    pub desc: String,
    pub priority: i32,
    pub commands: Vec<CommandDef>,
    pub middlewares: Vec<MiddlewareDef>,
    pub events: Vec<EventDef>,
    pub schedules: Vec<ScheduleDef>,
    pub on_start: Option<LifecycleGlobalHandler>,
    pub on_stop: Option<LifecycleGlobalHandler>,
    pub on_connect: Option<LifecycleBaseHandler>,
    pub on_close: Option<LifecycleBaseHandler>,
}

/// Trait-based plugin definition.
pub trait Plugin: Send + Sync {
    fn name(&self) -> &str;
    fn desc(&self) -> &str {
        ""
    }
    fn priority(&self) -> i32 {
        0
    }
    fn configure(&self, _builder: PluginBuilder) -> PluginBuilder;

    #[allow(clippy::wrong_self_convention)]
    fn into_def(&self) -> PluginDef {
        let builder = PluginBuilder::new(self.name(), self.desc()).priority(self.priority());
        self.configure(builder).build()
    }
}

/// Functional fluent builder for creating a [`PluginDef`].
pub struct PluginBuilder {
    def: PluginDef,
}

impl PluginBuilder {
    pub fn new(name: impl Into<String>, desc: impl Into<String>) -> Self {
        Self {
            def: PluginDef {
                name: name.into(),
                desc: desc.into(),
                priority: 0,
                commands: Vec::new(),
                middlewares: Vec::new(),
                events: Vec::new(),
                schedules: Vec::new(),
                on_start: None,
                on_stop: None,
                on_connect: None,
                on_close: None,
            },
        }
    }

    pub fn priority(mut self, priority: i32) -> Self {
        self.def.priority = priority;
        self
    }

    pub fn command<F, Fut>(
        mut self,
        matcher: CommandMatcher,
        scene: Option<&str>,
        handler: F,
    ) -> Self
    where
        F: Fn(PluginContext, CommandMatch) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<()>> + Send + 'static,
    {
        self.def.commands.push(CommandDef {
            matcher,
            event_type: "message".to_string(),
            scene: scene.map(ToString::to_string),
            permission: None,
            handler: Arc::new(move |ctx, m| Box::pin(handler(ctx, m))),
        });
        self
    }

    pub fn command_exact<F, Fut>(
        self,
        cmd: impl Into<String>,
        scene: Option<&str>,
        handler: F,
    ) -> Self
    where
        F: Fn(PluginContext, String) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<()>> + Send + 'static,
    {
        let handler = Arc::new(handler);
        self.command(CommandMatcher::Exact(cmd.into()), scene, move |ctx, m| {
            let handler = Arc::clone(&handler);
            async move {
                if let CommandMatch::Exact { args } = m {
                    handler(ctx, args).await
                } else {
                    Ok(())
                }
            }
        })
    }

    pub fn command_multi<F, Fut>(self, cmds: Vec<String>, scene: Option<&str>, handler: F) -> Self
    where
        F: Fn(PluginContext, String, String) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<()>> + Send + 'static,
    {
        let handler = Arc::new(handler);
        self.command(CommandMatcher::Multi(cmds), scene, move |ctx, m| {
            let handler = Arc::clone(&handler);
            async move {
                if let CommandMatch::Multi { cmd, args } = m {
                    handler(ctx, cmd, args).await
                } else {
                    Ok(())
                }
            }
        })
    }

    pub fn command_regex<F, Fut>(self, re: Regex, scene: Option<&str>, handler: F) -> Self
    where
        F: Fn(PluginContext, Vec<Option<String>>) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<()>> + Send + 'static,
    {
        let handler = Arc::new(handler);
        self.command(CommandMatcher::Regex(re), scene, move |ctx, m| {
            let handler = Arc::clone(&handler);
            async move {
                if let CommandMatch::Regex { captures } = m {
                    handler(ctx, captures).await
                } else {
                    Ok(())
                }
            }
        })
    }

    pub fn on_event<F, Fut>(
        mut self,
        event_type: impl Into<String>,
        scene: Option<&str>,
        handler: F,
    ) -> Self
    where
        F: Fn(PluginContext) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<()>> + Send + 'static,
    {
        self.def.events.push(EventDef {
            event_type: event_type.into(),
            scene: scene.map(ToString::to_string),
            handler: Arc::new(move |ctx| Box::pin(handler(ctx))),
        });
        self
    }

    pub fn middleware<F, Fut>(
        mut self,
        event_type: impl Into<String>,
        scene: Option<&str>,
        handler: F,
    ) -> Self
    where
        F: Fn(PluginContext, NextFn) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<bool>> + Send + 'static,
    {
        let priority = self.def.priority;
        self.def.middlewares.push(MiddlewareDef {
            event_type: event_type.into(),
            scene: scene.map(ToString::to_string),
            priority,
            handler: Arc::new(move |ctx, next| Box::pin(handler(ctx, next))),
        });
        self
    }

    pub fn use_middleware<F, Fut>(
        mut self,
        priority: i32,
        event_type: impl Into<String>,
        scene: Option<&str>,
        handler: F,
    ) -> Self
    where
        F: Fn(PluginContext, NextFn) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<bool>> + Send + 'static,
    {
        self.def.middlewares.push(MiddlewareDef {
            event_type: event_type.into(),
            scene: scene.map(ToString::to_string),
            priority,
            handler: Arc::new(move |ctx, next| Box::pin(handler(ctx, next))),
        });
        self
    }

    pub fn schedule_interval<F, Fut>(mut self, interval: Duration, handler: F) -> Self
    where
        F: Fn(GlobalContext) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<()>> + Send + 'static,
    {
        self.def.schedules.push(ScheduleDef {
            interval,
            handler: Arc::new(move |ctx| Box::pin(handler(ctx))),
        });
        self
    }

    pub fn on_start<F, Fut>(mut self, handler: F) -> Self
    where
        F: Fn(GlobalContext) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<()>> + Send + 'static,
    {
        self.def.on_start = Some(Arc::new(move |ctx| Box::pin(handler(ctx))));
        self
    }

    pub fn on_stop<F, Fut>(mut self, handler: F) -> Self
    where
        F: Fn(GlobalContext) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<()>> + Send + 'static,
    {
        self.def.on_stop = Some(Arc::new(move |ctx| Box::pin(handler(ctx))));
        self
    }

    pub fn on_connect<F, Fut>(mut self, handler: F) -> Self
    where
        F: Fn(BaseContext) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<()>> + Send + 'static,
    {
        self.def.on_connect = Some(Arc::new(move |ctx| Box::pin(handler(ctx))));
        self
    }

    pub fn on_close<F, Fut>(mut self, handler: F) -> Self
    where
        F: Fn(BaseContext) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<()>> + Send + 'static,
    {
        self.def.on_close = Some(Arc::new(move |ctx| Box::pin(handler(ctx))));
        self
    }

    pub fn build(self) -> PluginDef {
        self.def
    }
}
