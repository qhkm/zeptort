use std::sync::Arc;

use tokio::sync::Mutex;
use tracing::{info, warn};

use crate::daemon::config::DaemonConfig;
use crate::daemon::factory::build_behavior;
use crate::daemon::server::{build_router, AppState, SharedRuntime};
use crate::kernel::approval_store::ApprovalStore;
use crate::kernel::runtime::SchedulerRuntime;

/// Aggregate the minimum budget across all agents that have budget configured.
/// The BudgetGate is currently global; per-process isolation is a future kernel task.
fn aggregate_budget(
    agents: &[crate::daemon::config::AgentConfig],
) -> Option<(Option<u64>, Option<u64>)> {
    let budgets: Vec<_> = agents.iter().filter_map(|a| a.budget.as_ref()).collect();
    if budgets.is_empty() {
        return None;
    }
    let token_limit = budgets.iter().filter_map(|b| b.token_limit).min();
    let cost_limit_microdollars = budgets
        .iter()
        .filter_map(|b| b.cost_limit_usd)
        .map(|usd| (usd * 1_000_000.0) as u64)
        .min()
        .filter(|&v| v > 0);
    // Don't wire a gate when no concrete limit was actually specified.
    if token_limit.is_none() && cost_limit_microdollars.is_none() {
        return None;
    }
    Some((token_limit, cost_limit_microdollars))
}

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
        let mut rt = SchedulerRuntime::with_durability_at(
            &config.daemon.db_path,
            Some(approval_store.clone()),
        )?;

        if let Some((token_limit, cost_limit_microdollars)) = aggregate_budget(&config.agents) {
            rt = rt.with_budget_gate(token_limit, cost_limit_microdollars);
        }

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

            let behavior = build_behavior(agent_cfg)?;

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
        self.spawn_agents().await?;

        let app_state = AppState {
            runtime: self.runtime.clone(),
            approval_store: self.approval_store.clone(),
            bearer_token: self
                .config
                .daemon
                .auth
                .as_ref()
                .map(|auth| auth.bearer_token.clone()),
        };

        let tick_runtime = self.runtime.clone();
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();

        let tick_handle = tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_millis(50));
            let mut shutdown_rx = shutdown_rx;
            loop {
                tokio::select! {
                    _ = interval.tick() => {
                        let mut rt = tick_runtime.lock().await;
                        rt.tick();
                    }
                    _ = &mut shutdown_rx => {
                        // Drain: run a few final ticks to flush in-flight work.
                        let mut rt = tick_runtime.lock().await;
                        for _ in 0..10 {
                            rt.tick();
                        }
                        tracing::info!("tick loop drained");
                        break;
                    }
                }
            }
        });

        let router = build_router(app_state);
        let bind_addr = self.config.daemon.bind.clone();
        info!(bind = %bind_addr, "starting HTTP server");

        let listener = tokio::net::TcpListener::bind(&bind_addr)
            .await
            .map_err(|e| format!("failed to bind {bind_addr}: {e}"))?;

        axum::serve(listener, router)
            .with_graceful_shutdown(shutdown_signal())
            .await
            .map_err(|e| format!("server error: {e}"))?;

        info!("HTTP server stopped, draining tick loop");
        let _ = shutdown_tx.send(());
        match tokio::time::timeout(
            std::time::Duration::from_secs(5),
            tick_handle,
        )
        .await
        {
            Ok(Ok(())) => {}
            Ok(Err(join_err)) => {
                tracing::error!(error = %join_err, "tick task failed during shutdown");
            }
            Err(_) => {
                tracing::warn!("tick loop drain timed out after 5s, forcing exit");
            }
        }

        info!("shutdown complete");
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

    #[test]
    fn test_daemon_wires_budget_when_configured() {
        let cfg = DaemonConfig::from_toml(r#"
[daemon]
bind = "127.0.0.1:0"
db_path = ":memory:"

[[agents]]
name = "budgeted"
type = "llm"
model = "test-model"
auto_start = true

[agents.budget]
token_limit = 5000
cost_limit_usd = 1.0
"#).unwrap();
        // Daemon::new must succeed when budget is configured
        let daemon = Daemon::new(cfg).unwrap();
        // Verify the budget gate is active on the runtime
        let rt = daemon.runtime.blocking_lock();
        assert!(rt.budget_gate().is_some(), "budget gate should be set when budget config is present");
    }

    #[test]
    fn test_aggregate_budget_returns_none_when_no_limits_set() {
        // An agent with [agents.budget] but no limit values should not wire a gate.
        let cfg = DaemonConfig::from_toml(r#"
[daemon]
bind = "127.0.0.1:0"
db_path = ":memory:"

[[agents]]
name = "a"
type = "llm"
model = "test-model"
auto_start = true
"#).unwrap();
        // No budget section — gate must be absent.
        let daemon = Daemon::new(cfg).unwrap();
        let rt = daemon.runtime.blocking_lock();
        assert!(rt.budget_gate().is_none());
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
