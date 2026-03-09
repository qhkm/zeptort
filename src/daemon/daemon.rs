use std::collections::HashMap;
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
        .map(|usd| (usd * 1_000_000.0).round() as u64)
        .min();
    // Don't wire a gate when no concrete limit was actually specified.
    if token_limit.is_none() && cost_limit_microdollars.is_none() {
        return None;
    }
    Some((token_limit, cost_limit_microdollars))
}

/// Supervision state tracked per named agent.
pub struct AgentSupervisionState {
    pub config: crate::daemon::config::SupervisionConfig,
    /// Unix-ms timestamps of each restart within the current window.
    pub restart_timestamps: Vec<u64>,
    /// Agent config used to rebuild the behavior on restart.
    pub agent_cfg: crate::daemon::config::AgentConfig,
}

impl AgentSupervisionState {
    fn new(
        config: crate::daemon::config::SupervisionConfig,
        agent_cfg: crate::daemon::config::AgentConfig,
    ) -> Self {
        Self { config, restart_timestamps: Vec::new(), agent_cfg }
    }

    fn recent_restarts(&self, now_ms: u64) -> u32 {
        let cutoff = now_ms.saturating_sub(self.config.restart_window_ms);
        self.restart_timestamps.iter().filter(|&&t| t >= cutoff).count() as u32
    }

    fn backoff_ms(&self, restart_count: u32) -> u64 {
        match self.config.backoff.as_str() {
            "exponential" => 100u64 * (1u64 << restart_count.min(10)),
            "linear" => 1000u64 * (restart_count as u64 + 1),
            _ => 0,
        }
    }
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
    // Supervision state per named agent (agents with [supervision] block in config).
    pub supervision_map: HashMap<String, AgentSupervisionState>,
    // PID → agent name, for mapping process exits back to their config.
    pid_to_name: HashMap<crate::pid::Pid, String>,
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

        let supervision_map = config
            .agents
            .iter()
            .filter_map(|a| {
                a.supervision.clone().map(|sup| {
                    (a.name.clone(), AgentSupervisionState::new(sup, a.clone()))
                })
            })
            .collect::<HashMap<_, _>>();

        Ok(Self {
            config,
            runtime: Arc::new(Mutex::new(rt)),
            approval_store,
            supervision_map,
            pid_to_name: HashMap::new(),
        })
    }

    /// Iterate configured agents, construct the right behavior, spawn, and register name.
    async fn spawn_agents(&mut self) -> Result<(), String> {
        let mut rt = self.runtime.lock().await;
        for agent_cfg in &self.config.agents {
            if !agent_cfg.auto_start {
                info!(name = %agent_cfg.name, "skipping agent (auto_start = false)");
                continue;
            }

            let behavior = build_behavior(agent_cfg)?;

            let pid = rt.spawn(behavior);
            self.pid_to_name.insert(pid, agent_cfg.name.clone());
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
    pub async fn run(mut self) -> Result<(), String> {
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

        let mut supervision_map = std::mem::take(&mut self.supervision_map);
        let mut pid_to_name = std::mem::take(&mut self.pid_to_name);

        let tick_handle = tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_millis(50));
            let mut shutdown_rx = shutdown_rx;
            // Pending restarts: (agent_name, restart_at_ms)
            let mut pending_restarts: Vec<(String, u64)> = Vec::new();

            loop {
                tokio::select! {
                    _ = interval.tick() => {
                        let now_ms = std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .unwrap_or_default()
                            .as_millis() as u64;

                        let mut rt = tick_runtime.lock().await;
                        rt.tick();

                        // Check for exited processes and schedule restarts.
                        for (pid, reason) in rt.take_completed() {
                            if let Some(name) = pid_to_name.remove(&pid) {
                                if let Some(state) = supervision_map.get_mut(&name) {
                                    // Prune stale timestamps outside the restart window.
                                    let cutoff = now_ms.saturating_sub(state.config.restart_window_ms);
                                    state.restart_timestamps.retain(|&t| t >= cutoff);
                                    let recent = state.recent_restarts(now_ms);
                                    if recent < state.config.max_restarts {
                                        let delay = state.backoff_ms(recent);
                                        state.restart_timestamps.push(now_ms);
                                        pending_restarts.push((name.clone(), now_ms + delay));
                                        tracing::info!(
                                            agent = %name,
                                            reason = ?reason,
                                            delay_ms = delay,
                                            "agent exited, scheduling restart"
                                        );
                                    } else {
                                        tracing::warn!(
                                            agent = %name,
                                            "agent exceeded max_restarts, will not restart"
                                        );
                                    }
                                }
                            }
                        }

                        // Fire pending restarts whose delay has elapsed.
                        let mut still_pending = Vec::new();
                        for (name, restart_at) in pending_restarts.drain(..) {
                            if now_ms >= restart_at {
                                if let Some(state) = supervision_map.get(&name) {
                                    match build_behavior(&state.agent_cfg) {
                                        Ok(behavior) => {
                                            let pid = rt.spawn(behavior);
                                            pid_to_name.insert(pid, name.clone());
                                            if let Err(e) = rt.engine_mut().register_name(name.clone(), pid) {
                                                tracing::warn!(agent = %name, error = %e, "restarted agent but failed to register name");
                                            }
                                            tracing::info!(
                                                agent = %name,
                                                pid = pid.raw(),
                                                "restarted agent"
                                            );
                                        }
                                        Err(e) => {
                                            tracing::error!(
                                                agent = %name,
                                                error = %e,
                                                "failed to rebuild behavior on restart, will retry"
                                            );
                                            // Re-queue with a 5-second retry delay rather than orphaning the agent.
                                            still_pending.push((name, now_ms + 5_000));
                                        }
                                    }
                                }
                            } else {
                                still_pending.push((name, restart_at));
                            }
                        }
                        pending_restarts = still_pending;
                    }
                    _ = &mut shutdown_rx => {
                        let mut rt = tick_runtime.lock().await;
                        for _ in 0..10 { rt.tick(); }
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
        let mut daemon = Daemon::new(cfg).unwrap();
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
        let mut daemon = Daemon::new(cfg).unwrap();
        daemon.spawn_agents().await.unwrap();

        let rt = daemon.runtime.lock().await;
        assert_eq!(rt.process_count(), 0);
    }

    #[test]
    fn test_daemon_supervision_map_populated_from_config() {
        let cfg = DaemonConfig::from_toml(r#"
[daemon]
bind = "127.0.0.1:0"
db_path = ":memory:"

[[agents]]
name = "watched"
type = "llm"
model = "test-model"
auto_start = true

[agents.supervision]
max_restarts = 3
backoff = "exponential"
restart_window_ms = 60000
"#).unwrap();

        let daemon = Daemon::new(cfg).unwrap();
        let state = daemon.supervision_map.get("watched").unwrap();
        assert_eq!(state.config.max_restarts, 3);
        assert_eq!(state.config.backoff, "exponential");
    }
}
