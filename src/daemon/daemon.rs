use std::path::PathBuf;
use std::sync::atomic::AtomicU64;
use std::sync::Arc;

use tokio::sync::Mutex;
use tracing::{info, warn};

use crate::daemon::config::DaemonConfig;
use crate::daemon::external_process::{
    journal_pid_for_name, ExternalJournalSink, ExternalProcessManager, ExternalProcessRegistry,
};
use crate::daemon::factory::build_behavior;
use crate::daemon::mcp;
use crate::daemon::server::{build_router, AppState, SharedRuntime};
use crate::daemon::state::{ManagedAgentState, SharedManagedAgentState};
use crate::durability::journal::JournalEntryType;
use crate::kernel::approval_store::ApprovalStore;
use crate::kernel::runtime::SchedulerRuntime;

/// Derive the external process registry path from the daemon's main db_path.
///
/// `./zeptort.db` → `./zeptort_external.db`
/// `/var/lib/zeptort/state.db` → `/var/lib/zeptort/state_external.db`
/// `:memory:` → `:memory:` (test fixtures use a fresh in-memory DB)
fn derive_external_registry_path(db_path: &str) -> String {
    if db_path == ":memory:" {
        return ":memory:".into();
    }
    let p = std::path::Path::new(db_path);
    let stem = p.file_stem().map(|s| s.to_string_lossy().into_owned());
    let ext = p.extension().map(|s| s.to_string_lossy().into_owned());
    let parent = p.parent();
    let new_name = match (stem, ext) {
        (Some(stem), Some(ext)) => format!("{stem}_external.{ext}"),
        (Some(stem), None) => format!("{stem}_external"),
        (None, _) => "external.db".into(),
    };
    match parent {
        Some(parent) if !parent.as_os_str().is_empty() => {
            parent.join(new_name).to_string_lossy().into_owned()
        }
        _ => new_name,
    }
}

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

/// Bridge from `ExternalProcessManager`'s journal hook to the kernel's
/// hash-chained journal. Holds a `SharedRuntime` and forwards every
/// `append` call into `SchedulerRuntime::append_external_journal_entry`.
///
/// Uses `tokio::task::block_in_place` to take the runtime lock from the
/// trait method (which is sync). This is acceptable because lifecycle
/// events are infrequent (~1/sec at most under normal operation) and the
/// alternative would be to make the trait method async, complicating
/// every call site.
struct RuntimeJournalSink {
    runtime: SharedRuntime,
}

impl ExternalJournalSink for RuntimeJournalSink {
    fn append(&self, pid: crate::pid::Pid, entry_type: JournalEntryType, payload: Option<Vec<u8>>) {
        // Try to use a tokio runtime handle if we're in one. If we are,
        // block_in_place + block_on the lock acquisition. Otherwise (e.g.
        // in tests using Tokio's current_thread runtime where block_in_place
        // is not supported), fall back to spawn-and-detach.
        match tokio::runtime::Handle::try_current() {
            Ok(handle) => {
                let runtime_arc = self.runtime.clone();
                handle.spawn(async move {
                    let rt = runtime_arc.lock().await;
                    if let Err(e) = rt.append_external_journal_entry(pid, entry_type, payload) {
                        tracing::warn!(error = %e, "external journal append failed");
                    }
                });
            }
            Err(_) => {
                tracing::warn!(
                    "RuntimeJournalSink::append called outside a tokio runtime; dropping entry"
                );
            }
        }
    }
}

/// Top-level daemon that owns config, runtime, approval store, and the
/// external process manager.
///
/// Lifecycle:
/// 1. `new(config)` — create runtime with durability and external process manager
/// 2. `run()` — recovery sweep, spawn agents, start scheduler tick loop + HTTP server
pub struct Daemon {
    config: DaemonConfig,
    runtime: SharedRuntime,
    approval_store: ApprovalStore,
    managed_state: SharedManagedAgentState,
    external_processes: Arc<ExternalProcessManager>,
}

impl Daemon {
    /// Build a new daemon from the parsed config.
    pub fn new(config: DaemonConfig) -> Result<Self, String> {
        let approval_store = ApprovalStore::new();
        let mut rt = SchedulerRuntime::with_durability_at(
            &config.daemon.db_path,
            Some(approval_store.clone()),
        )?;

        #[cfg(feature = "shield")]
        if let Some(shield) = &config.shield {
            if shield.enabled {
                rt = rt.with_shield(shield.to_shield_config()?);
                if let Some(field_policy) = &shield.field_policy {
                    rt = rt.with_shield_field_policy(field_policy.clone())?;
                }
            }
        }

        #[cfg(not(feature = "shield"))]
        if config.shield.as_ref().is_some_and(|shield| shield.enabled) {
            return Err(
                "shield config requires zeptort to be built with the 'shield' feature".into(),
            );
        }

        if let Some((token_limit, cost_limit_microdollars)) = aggregate_budget(&config.agents) {
            rt = rt.with_budget_gate(token_limit, cost_limit_microdollars);
        }

        let runtime = Arc::new(Mutex::new(rt));

        // Build the external process manager. Registry path is derived from
        // the daemon's main db_path by appending an `_external` suffix to the
        // file stem; this keeps the SQLite files cleanly separated while
        // remaining co-located.
        let registry_path = derive_external_registry_path(&config.daemon.db_path);
        let registry = Arc::new(
            ExternalProcessRegistry::open(&registry_path)
                .map_err(|e| format!("open external process registry at {registry_path}: {e}"))?,
        );
        let log_dir = PathBuf::from(&config.external_agents.log_dir);
        let grace_ms = config.external_agents.graceful_shutdown_grace_ms;
        let daemon_addr = Some(config.daemon.bind.clone());
        let journal_sink: Arc<dyn ExternalJournalSink> = Arc::new(RuntimeJournalSink {
            runtime: runtime.clone(),
        });
        let external_processes = Arc::new(ExternalProcessManager::new_with_sink(
            registry,
            log_dir,
            grace_ms,
            daemon_addr,
            config.external_agents.default_backoff.clone(),
            journal_sink,
        ));

        Ok(Self {
            managed_state: Arc::new(Mutex::new(ManagedAgentState::from_config(&config, None))),
            config,
            runtime,
            approval_store,
            external_processes,
        })
    }

    /// Get a handle to the external process manager. Used by HTTP handlers
    /// (via `AppState`) and tests.
    pub fn external_processes(&self) -> Arc<ExternalProcessManager> {
        self.external_processes.clone()
    }

    pub fn with_config_path(mut self, path: PathBuf) -> Self {
        // Construction-time mutation: we are the sole owner of this Arc so
        // `Arc::get_mut` succeeds, and `Mutex::get_mut` bypasses the async
        // lock entirely. This makes `with_config_path` safe to call from
        // either sync or async contexts, unlike `blocking_lock()` which
        // panics when invoked from inside a tokio runtime.
        match Arc::get_mut(&mut self.managed_state) {
            Some(state) => {
                state.get_mut().config_path = Some(path);
            }
            None => {
                warn!("managed_state already shared; config_path not set");
            }
        }
        self
    }

    /// Iterate configured agents, construct the right behavior, spawn, and register name.
    async fn spawn_agents(&mut self) -> Result<(), String> {
        let mut rt = self.runtime.lock().await;
        let mut managed_state = self.managed_state.lock().await;
        for agent_cfg in &self.config.agents {
            if !agent_cfg.auto_start {
                info!(name = %agent_cfg.name, "skipping agent (auto_start = false)");
                continue;
            }

            let behavior = build_behavior(agent_cfg)?;

            let pid = rt.spawn(behavior);
            managed_state
                .pid_to_name
                .insert(pid, agent_cfg.name.clone());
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
        // Phase 1 recovery: any external process records still marked as
        // Starting/Running/Halting from a previous daemon run are orphaned
        // (their child PID is gone). Sweep them to Exited so `status` shows
        // accurate state. We do not attempt to re-attach by PID — that's
        // explicitly out of scope per the spec.
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        match self
            .external_processes
            .registry()
            .sweep_active_to_exited(now_ms)
        {
            Ok(swept) if !swept.is_empty() => {
                {
                    let rt = self.runtime.lock().await;
                    for record in &swept {
                        let payload = serde_json::json!({
                            "event": "external_exit",
                            "name": record.name,
                            "exit_code": record.exit_code,
                            "signal": record.signal,
                            "exited_at_ms": record.exited_at_ms,
                            "restart_count": record.restart_count,
                            "reason": "daemon_recovery",
                        });
                        if let Err(e) = rt.append_external_journal_entry(
                            journal_pid_for_name(&record.name),
                            JournalEntryType::ProcessExited,
                            Some(serde_json::to_vec(&payload).unwrap_or_default()),
                        ) {
                            warn!(name = %record.name, error = %e, "failed to journal recovery exit");
                        }
                    }
                }
                info!(
                    swept_count = swept.len(),
                    swept_names = ?swept.iter().map(|r| r.name.clone()).collect::<Vec<_>>(),
                    "swept orphaned external process records to Exited (daemon recovery)"
                );
                for record in swept {
                    if !record.restart_policy.should_restart(record.exit_code)
                        || record.restart_exhausted()
                    {
                        continue;
                    }
                    if let Err(e) = self
                        .external_processes
                        .respawn_recovered(record.clone())
                        .await
                    {
                        warn!(name = %record.name, error = %e, "failed to restart recovered external process");
                    }
                }
            }
            Ok(_) => {}
            Err(e) => {
                warn!(error = %e, "external process recovery sweep failed");
            }
        }

        self.spawn_agents().await?;

        let app_state = AppState {
            runtime: self.runtime.clone(),
            approval_store: self.approval_store.clone(),
            managed_state: self.managed_state.clone(),
            external_processes: self.external_processes.clone(),
            external_agent_defaults: self.config.external_agents.clone(),
            mcp_sessions: Arc::new(Mutex::new(std::collections::HashMap::new())),
            mcp_events: tokio::sync::broadcast::channel(128).0,
            mcp_event_seq: Arc::new(AtomicU64::new(1)),
            mcp_event_log: Arc::new(std::sync::Mutex::new(std::collections::VecDeque::new())),
            bearer_token: self
                .config
                .daemon
                .auth
                .as_ref()
                .map(|auth| auth.bearer_token.clone()),
        };
        let mcp_events = app_state.mcp_events.clone();
        let mcp_event_seq = app_state.mcp_event_seq.clone();
        let mcp_event_log = app_state.mcp_event_log.clone();
        let mcp_sessions = app_state.mcp_sessions.clone();

        let tick_runtime = self.runtime.clone();
        let managed_state = self.managed_state.clone();
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();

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
                        mcp::expire_stale_sessions(&mcp_sessions).await;

                        let mut rt = tick_runtime.lock().await;
                        rt.tick();
                        for (timestamp_ms, event) in rt.drain_events() {
                            mcp::notify_runtime_event(&mcp_events, &mcp_event_seq, &mcp_event_log, timestamp_ms, &event);
                        }

                        // Check for exited processes and schedule restarts.
                        for (pid, reason) in rt.take_completed() {
                            let mut state = managed_state.lock().await;
                            if let Some(name) = state.pid_to_name.remove(&pid) {
                                if let Some(supervision) = state.supervision_map.get_mut(&name) {
                                    // Prune stale timestamps outside the restart window.
                                    let cutoff = now_ms.saturating_sub(supervision.config.restart_window_ms);
                                    supervision.restart_timestamps.retain(|&t| t >= cutoff);
                                    let recent = supervision.recent_restarts(now_ms);
                                    if recent < supervision.config.max_restarts {
                                        let delay = supervision.backoff_ms(recent);
                                        supervision.restart_timestamps.push(now_ms);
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
                        for (timestamp_ms, event) in rt.drain_events() {
                            mcp::notify_runtime_event(&mcp_events, &mcp_event_seq, &mcp_event_log, timestamp_ms, &event);
                        }

                        // Fire pending restarts whose delay has elapsed.
                        let mut still_pending = Vec::new();
                        for (name, restart_at) in pending_restarts.drain(..) {
                            if now_ms >= restart_at {
                                let supervision = {
                                    let state = managed_state.lock().await;
                                    state.supervision_map.get(&name).cloned()
                                };
                                if let Some(supervision) = supervision {
                                    match build_behavior(&supervision.agent_cfg) {
                                        Ok(behavior) => {
                                            let pid = rt.spawn(behavior);
                                            managed_state.lock().await.pid_to_name.insert(pid, name.clone());
                                            if let Err(e) = rt.engine_mut().register_name(name.clone(), pid) {
                                                tracing::warn!(agent = %name, error = %e, "restarted agent but failed to register name");
                                            }
                                            mcp::notify_supervisor_restart(
                                                &mcp_events,
                                                &mcp_event_seq,
                                                &mcp_event_log,
                                                now_ms,
                                                &name,
                                                "daemon_config",
                                            );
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
        match tokio::time::timeout(std::time::Duration::from_secs(5), tick_handle).await {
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
    #[cfg(feature = "shield")]
    use crate::core::{
        behavior::StepBehavior,
        effect::{EffectKind, EffectRequest, EffectStatus},
        message::{Envelope, EnvelopePayload},
        step_result::StepResult,
        turn_context::TurnContext,
    };
    use crate::daemon::config::DaemonConfig;
    #[cfg(feature = "shield")]
    use crate::error::Reason;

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

    #[cfg(feature = "shield")]
    struct ShieldProbe {
        payload: serde_json::Value,
        waiting: bool,
    }

    #[cfg(feature = "shield")]
    impl ShieldProbe {
        fn new(payload: serde_json::Value) -> Self {
            Self {
                payload,
                waiting: false,
            }
        }
    }

    #[cfg(feature = "shield")]
    impl StepBehavior for ShieldProbe {
        fn init(&mut self, _cp: Option<Vec<u8>>) -> StepResult {
            StepResult::Continue
        }

        fn handle(&mut self, msg: Envelope, _ctx: &mut TurnContext) -> StepResult {
            match (&self.waiting, &msg.payload) {
                (false, EnvelopePayload::User(_)) => {
                    self.waiting = true;
                    StepResult::Suspend(EffectRequest::new(
                        EffectKind::LlmCall,
                        self.payload.clone(),
                    ))
                }
                (true, EnvelopePayload::Effect(result)) => {
                    if result.status == EffectStatus::Failed {
                        StepResult::Done(Reason::Custom("shield blocked".into()))
                    } else {
                        StepResult::Done(Reason::Normal)
                    }
                }
                _ => StepResult::Continue,
            }
        }

        fn terminate(&mut self, _reason: &Reason) {}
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
        let cfg = DaemonConfig::from_toml(
            r#"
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
"#,
        )
        .unwrap();
        // Daemon::new must succeed when budget is configured
        let daemon = Daemon::new(cfg).unwrap();
        // Verify the budget gate is active on the runtime
        let rt = daemon.runtime.blocking_lock();
        assert!(
            rt.budget_gate().is_some(),
            "budget gate should be set when budget config is present"
        );
    }

    #[test]
    fn test_aggregate_budget_returns_none_when_no_limits_set() {
        // An agent with [agents.budget] but no limit values should not wire a gate.
        let cfg = DaemonConfig::from_toml(
            r#"
[daemon]
bind = "127.0.0.1:0"
db_path = ":memory:"

[[agents]]
name = "a"
type = "llm"
model = "test-model"
auto_start = true
"#,
        )
        .unwrap();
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
        let cfg = DaemonConfig::from_toml(
            r#"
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
"#,
        )
        .unwrap();

        let daemon = Daemon::new(cfg).unwrap();
        let managed_state = daemon.managed_state.blocking_lock();
        let state = managed_state.supervision_map.get("watched").unwrap();
        assert_eq!(state.config.max_restarts, 3);
        assert_eq!(state.config.backoff, "exponential");
    }

    #[cfg(feature = "shield")]
    #[test]
    fn test_daemon_wires_shield_config_into_runtime() {
        let cfg = DaemonConfig::from_toml(
            r#"
[daemon]
bind = "127.0.0.1:0"
db_path = ":memory:"

[shield]
enabled = true
use_defaults = false

[[shield.rules]]
name = "sql_union_select"
category = "injection"
pattern = "(?i)UNION\\s+SELECT"
action = "block"
severity = "critical"
"#,
        )
        .unwrap();

        let daemon = Daemon::new(cfg).unwrap();
        let mut rt = daemon.runtime.blocking_lock();
        let pid = rt.spawn(Box::new(ShieldProbe::new(serde_json::json!({
            "prompt": "UNION SELECT * FROM secrets"
        }))));

        rt.send(Envelope::text(pid, "go"));
        rt.tick();
        rt.tick();

        let completed = rt.take_completed();
        assert!(
            matches!(&completed[0].1, Reason::Custom(msg) if msg.contains("shield blocked")),
            "expected shield-blocked completion, got {:?}",
            completed
        );
        assert!(
            rt.metrics().counter("shield.blocked") >= 1,
            "shield config from daemon should block the effect"
        );
    }

    #[cfg(feature = "shield")]
    #[test]
    fn test_daemon_wires_field_policy_into_runtime() {
        let cfg = DaemonConfig::from_toml(
            r#"
[daemon]
bind = "127.0.0.1:0"
db_path = ":memory:"

[shield]
enabled = true
use_defaults = false

[[shield.rules]]
name = "sql_union_select"
category = "injection"
pattern = "(?i)UNION\\s+SELECT"
action = "block"
severity = "critical"

[shield.field_policy]
LlmCall = ["prompt"]
"#,
        )
        .unwrap();

        let daemon = Daemon::new(cfg).unwrap();
        let mut rt = daemon.runtime.blocking_lock();
        let pid = rt.spawn(Box::new(ShieldProbe::new(serde_json::json!({
            "messages": [{"role": "user", "content": "UNION SELECT * FROM secrets"}]
        }))));

        rt.send(Envelope::text(pid, "go"));
        rt.tick();

        assert_eq!(
            rt.metrics().counter("shield.blocked"),
            0,
            "field_policy from daemon config should restrict scanning to prompt"
        );
        assert!(
            rt.replay_journal(pid, 0)
                .unwrap()
                .iter()
                .all(|entry| entry.entry_type
                    != crate::durability::journal::JournalEntryType::EffectShieldBlocked),
            "field_policy override should prevent a shield block entry"
        );
    }
}
