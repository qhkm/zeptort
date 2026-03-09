use std::sync::Arc;

use tokio::sync::Mutex;
use tracing::{info, warn};

use crate::daemon::behaviors::cron::CronAgent;
use crate::daemon::behaviors::http_webhook::HttpWebhookAgent;
use crate::daemon::behaviors::llm_agent::LlmAgent;
use crate::daemon::behaviors::pipeline::PipelineAgent;
use crate::daemon::config::{AgentType, DaemonConfig};
use crate::daemon::server::{build_router, AppState, SharedRuntime};
use crate::kernel::approval_store::ApprovalStore;
use crate::kernel::runtime::SchedulerRuntime;

/// Top-level daemon that owns config, runtime, and approval store.
///
/// Lifecycle:
/// 1. `new(config)` — create runtime with durability
/// 2. `run()` — spawn agents, start scheduler tick loop, start HTTP server
pub struct Daemon {
    config: DaemonConfig,
    runtime: SharedRuntime,
    approval_store: ApprovalStore,
}

impl Daemon {
    /// Build a new daemon from the parsed config.
    pub fn new(config: DaemonConfig) -> Result<Self, String> {
        let approval_store = ApprovalStore::new();
        let rt = SchedulerRuntime::with_durability_at(
            &config.daemon.db_path,
            Some(approval_store.clone()),
        )?;
        Ok(Self {
            config,
            runtime: Arc::new(Mutex::new(rt)),
            approval_store,
        })
    }

    /// Iterate configured agents, construct the right behavior, spawn, and register name.
    async fn spawn_agents(&self) -> Result<(), String> {
        let mut rt = self.runtime.lock().await;
        for agent_cfg in &self.config.agents {
            if !agent_cfg.auto_start {
                info!(name = %agent_cfg.name, "skipping agent (auto_start = false)");
                continue;
            }

            let behavior: Box<dyn crate::core::behavior::StepBehavior> = match agent_cfg.agent_type
            {
                AgentType::Llm => Box::new(LlmAgent::new(
                    agent_cfg.name.clone(),
                    agent_cfg
                        .provider
                        .clone()
                        .unwrap_or_else(|| "anthropic".into()),
                    agent_cfg.model.clone().ok_or_else(|| {
                        format!("agent '{}': llm type requires 'model'", agent_cfg.name)
                    })?,
                    agent_cfg.system_prompt.clone().unwrap_or_default(),
                    agent_cfg.tools.clone().unwrap_or_default(),
                )),
                AgentType::HttpWebhook => {
                    let url = agent_cfg.url.clone().ok_or_else(|| {
                        format!(
                            "agent '{}': http_webhook type requires 'url'",
                            agent_cfg.name
                        )
                    })?;
                    let mut webhook = HttpWebhookAgent::new(agent_cfg.name.clone(), url);
                    if let Some(ref method) = agent_cfg.method {
                        webhook = webhook.with_method(method.clone());
                    }
                    if let Some(ref headers) = agent_cfg.headers {
                        webhook = webhook.with_headers(headers.clone());
                    }
                    Box::new(webhook)
                }
                AgentType::Cron => {
                    let schedule = agent_cfg.schedule.clone().ok_or_else(|| {
                        format!("agent '{}': cron type requires 'schedule'", agent_cfg.name)
                    })?;
                    let mut cron = CronAgent::new(agent_cfg.name.clone(), schedule);
                    // If provider+model+prompt are set, configure LLM action
                    if let (Some(provider), Some(model), Some(prompt)) =
                        (&agent_cfg.provider, &agent_cfg.model, &agent_cfg.prompt)
                    {
                        cron =
                            cron.with_llm_action(provider.clone(), model.clone(), prompt.clone());
                    } else if let Some(ref url) = agent_cfg.url {
                        cron = cron.with_http_action(url.clone());
                    }
                    Box::new(cron)
                }
                AgentType::Pipeline => {
                    let steps = agent_cfg.steps.clone().ok_or_else(|| {
                        format!("agent '{}': pipeline type requires 'steps'", agent_cfg.name)
                    })?;
                    Box::new(PipelineAgent::new(agent_cfg.name.clone(), steps))
                }
            };

            let pid = rt.spawn(behavior);
            if let Err(e) = rt.engine_mut().register_name(agent_cfg.name.clone(), pid) {
                warn!(
                  name = %agent_cfg.name,
                  error = %e,
                  "failed to register agent name"
                );
            }
            info!(
              name = %agent_cfg.name,
              pid = pid.raw(),
              agent_type = ?agent_cfg.agent_type,
              "spawned agent"
            );
        }
        Ok(())
    }

    /// Run the daemon: spawn agents, start scheduler tick loop, start HTTP server.
    pub async fn run(self) -> Result<(), String> {
        // Spawn configured agents
        self.spawn_agents().await?;

        let app_state = AppState {
            runtime: self.runtime.clone(),
            approval_store: self.approval_store.clone(),
        };

        // Scheduler tick loop in a background tokio task
        let tick_runtime = self.runtime.clone();
        let tick_handle = tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_millis(50));
            loop {
                interval.tick().await;
                let mut rt = tick_runtime.lock().await;
                rt.tick();
            }
        });

        // Build the Axum router
        let router = build_router(app_state);
        let bind_addr = self.config.daemon.bind.clone();

        info!(bind = %bind_addr, "starting HTTP server");

        let listener = tokio::net::TcpListener::bind(&bind_addr)
            .await
            .map_err(|e| format!("failed to bind {bind_addr}: {e}"))?;

        // Serve with graceful shutdown on ctrl-c
        axum::serve(listener, router)
            .with_graceful_shutdown(shutdown_signal())
            .await
            .map_err(|e| format!("server error: {e}"))?;

        info!("shutting down");
        tick_handle.abort();
        Ok(())
    }
}

/// Wait for ctrl-c signal for graceful shutdown.
async fn shutdown_signal() {
    tokio::signal::ctrl_c()
        .await
        .expect("failed to install ctrl-c handler");
    info!("received ctrl-c, shutting down");
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::daemon::config::DaemonConfig;

    fn minimal_config() -> DaemonConfig {
        DaemonConfig::from_toml(
            r#"
[daemon]
bind = "127.0.0.1:0"
db_path = ":memory:"

[[agents]]
name = "test_llm"
type = "llm"
model = "test-model"
auto_start = true
"#,
        )
        .unwrap()
    }

    #[test]
    fn test_daemon_new() {
        let cfg = minimal_config();
        let daemon = Daemon::new(cfg).unwrap();
        // Runtime should be initialized
        let rt = daemon.runtime.blocking_lock();
        assert_eq!(rt.process_count(), 0);
    }

    #[tokio::test]
    async fn test_daemon_spawn_agents() {
        let cfg = minimal_config();
        let daemon = Daemon::new(cfg).unwrap();
        daemon.spawn_agents().await.unwrap();

        let rt = daemon.runtime.lock().await;
        // One agent should have been spawned
        assert_eq!(rt.process_count(), 1);
    }

    #[tokio::test]
    async fn test_daemon_spawn_skips_auto_start_false() {
        let cfg = DaemonConfig::from_toml(
            r#"
[daemon]
bind = "127.0.0.1:0"
db_path = ":memory:"

[[agents]]
name = "inactive"
type = "llm"
model = "test-model"
auto_start = false
"#,
        )
        .unwrap();
        let daemon = Daemon::new(cfg).unwrap();
        daemon.spawn_agents().await.unwrap();

        let rt = daemon.runtime.lock().await;
        assert_eq!(rt.process_count(), 0);
    }
}
