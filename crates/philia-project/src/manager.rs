use std::sync::Arc;

use async_trait::async_trait;
use philia_connect::RpcEndpoint;
use philia_util::{PhiliaError, Result};
use serde_json::{Value, json};
use tokio::sync::Mutex;

use crate::config::{LoggerLevel, ManagerConfig};
use crate::logger::LoggerManager;
use crate::notice::NoticeManager;

#[async_trait]
pub trait ManagedProject: Send + Sync {
    fn name(&self) -> &str;
    fn verify_config(&self) -> Result<()>;
    async fn start(&self) -> Result<()>;
    async fn stop(&self) -> Result<()>;
}

pub struct ProjectManager {
    pub project: Arc<dyn ManagedProject>,
    pub config: ManagerConfig,
    pub notice: Arc<NoticeManager>,
    pub logger_manager: Arc<LoggerManager>,
    running: Mutex<bool>,
}

impl ProjectManager {
    pub fn new(project: Arc<dyn ManagedProject>, config: ManagerConfig) -> Result<Arc<Self>> {
        config.verify()?;
        project.verify_config()?;
        let logger_manager = LoggerManager::new(config.logger.max_lines);
        let notice = NoticeManager::new();
        Ok(Arc::new(Self {
            project,
            config,
            notice,
            logger_manager,
            running: Mutex::new(false),
        }))
    }

    pub async fn is_running(&self) -> bool {
        *self.running.lock().await
    }

    /// Starts the managed project. If startup fails, rolls back by calling `stop()`.
    pub async fn start(&self) -> Result<()> {
        let mut running = self.running.lock().await;
        if *running {
            return Err(PhiliaError::msg("project manager already running"));
        }
        self.logger_manager
            .log(
                "Manager",
                LoggerLevel::INFO,
                vec![format!("{} starting", self.project.name())],
            )
            .await;

        if let Err(err) = self.project.start().await {
            let _ = self.project.stop().await;
            self.logger_manager
                .log(
                    "Manager",
                    LoggerLevel::ERROR,
                    vec![format!("{} startup failed: {err}", self.project.name())],
                )
                .await;
            return Err(err);
        }

        *running = true;
        self.logger_manager
            .log(
                "Manager",
                LoggerLevel::INFO,
                vec![format!("{} started", self.project.name())],
            )
            .await;
        Ok(())
    }

    pub async fn stop(&self) -> Result<()> {
        let mut running = self.running.lock().await;
        if !*running {
            return Ok(());
        }
        self.logger_manager
            .log(
                "Manager",
                LoggerLevel::INFO,
                vec![format!("{} stopping", self.project.name())],
            )
            .await;
        let res = self.project.stop().await;
        *running = false;
        self.logger_manager
            .log(
                "Manager",
                LoggerLevel::INFO,
                vec![format!("{} stopped", self.project.name())],
            )
            .await;
        res
    }

    pub async fn restart(&self) -> Result<()> {
        self.stop().await?;
        self.start().await
    }

    pub fn dispatcher(self: &Arc<Self>) -> ManagerRpcDispatcher {
        ManagerRpcDispatcher {
            manager: Arc::clone(self),
        }
    }
}

#[derive(Clone)]
pub struct ManagerRpcDispatcher {
    manager: Arc<ProjectManager>,
}

impl ManagerRpcDispatcher {
    pub async fn dispatch(
        &self,
        method: &str,
        params: Value,
        endpoint: Option<Arc<dyn RpcEndpoint>>,
    ) -> Result<Value> {
        let client_id = endpoint
            .as_ref()
            .map(|e| e.id().to_string())
            .unwrap_or_default();

        match method {
            "stop" => {
                self.manager.stop().await?;
                Ok(Value::Null)
            }
            "countNotice" => {
                let count = self.manager.notice.count().await;
                Ok(json!(count))
            }
            "listNotice" => {
                let list = self.manager.notice.list().await;
                serde_json::to_value(list).map_err(|e| PhiliaError::msg(e.to_string()))
            }
            "handleNotice" => {
                let id = params
                    .get("id")
                    .and_then(Value::as_str)
                    .ok_or_else(|| PhiliaError::new("TypeError", "handleNotice requires id"))?;
                let data = params
                    .get("data")
                    .and_then(Value::as_str)
                    .map(ToString::to_string);
                let result = self.manager.notice.handle(id, data, &client_id).await?;
                Ok(serde_json::to_value(result).unwrap_or(Value::Null))
            }
            "getLog" => {
                let level: LoggerLevel = params
                    .get("level")
                    .cloned()
                    .and_then(|v| serde_json::from_value(v).ok())
                    .unwrap_or(LoggerLevel::ALL);
                let time = params.get("time").and_then(Value::as_i64);
                let lines = params
                    .get("lines")
                    .and_then(Value::as_u64)
                    .map(|n| n as usize);
                let logs = self.manager.logger_manager.get(level, time, lines).await;
                serde_json::to_value(logs).map_err(|e| PhiliaError::msg(e.to_string()))
            }
            "followLog" => {
                let ep = endpoint.ok_or_else(|| {
                    PhiliaError::new("TypeError", "followLog requires an active client endpoint")
                })?;
                let level: LoggerLevel = params
                    .get("level")
                    .cloned()
                    .and_then(|v| serde_json::from_value(v).ok())
                    .unwrap_or(LoggerLevel::INFO);
                let handle = params
                    .get("handle")
                    .and_then(Value::as_str)
                    .ok_or_else(|| PhiliaError::new("TypeError", "followLog requires handle"))?;
                self.manager.logger_manager.follow(level, handle, ep).await;
                Ok(Value::Null)
            }
            "unfollowLog" => {
                if !client_id.is_empty() {
                    self.manager.logger_manager.unfollow(&client_id).await;
                }
                Ok(Value::Null)
            }
            other => Err(PhiliaError::msg(format!("unknown manager method: {other}"))),
        }
    }
}
