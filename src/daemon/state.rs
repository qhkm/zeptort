use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

use tokio::sync::Mutex;

use crate::daemon::config::{AgentConfig, DaemonConfig, SupervisionConfig};
use crate::pid::Pid;

/// Supervision state tracked per named agent.
#[derive(Clone)]
pub struct AgentSupervisionState {
    pub config: SupervisionConfig,
    /// Unix-ms timestamps of each restart within the current window.
    pub restart_timestamps: Vec<u64>,
    /// Agent config used to rebuild the behavior on restart.
    pub agent_cfg: AgentConfig,
}

impl AgentSupervisionState {
    pub fn new(config: SupervisionConfig, agent_cfg: AgentConfig) -> Self {
        Self {
            config,
            restart_timestamps: Vec::new(),
            agent_cfg,
        }
    }

    pub fn recent_restarts(&self, now_ms: u64) -> u32 {
        let cutoff = now_ms.saturating_sub(self.config.restart_window_ms);
        self.restart_timestamps
            .iter()
            .filter(|&&t| t >= cutoff)
            .count() as u32
    }

    pub fn backoff_ms(&self, restart_count: u32) -> u64 {
        match self.config.backoff.as_str() {
            "exponential" => 100u64 * (1u64 << restart_count.min(10)),
            "linear" => 1000u64 * (restart_count as u64 + 1),
            _ => 0,
        }
    }
}

#[derive(Default)]
pub struct ManagedAgentState {
    pub config_path: Option<PathBuf>,
    pub managed_agents: HashMap<String, AgentConfig>,
    pub supervision_map: HashMap<String, AgentSupervisionState>,
    pub pid_to_name: HashMap<Pid, String>,
}

impl ManagedAgentState {
    pub fn from_config(config: &DaemonConfig, config_path: Option<PathBuf>) -> Self {
        let managed_agents = config
            .agents
            .iter()
            .cloned()
            .map(|agent| (agent.name.clone(), agent))
            .collect();
        let supervision_map = config
            .agents
            .iter()
            .filter_map(|agent| {
                agent.supervision.clone().map(|sup| {
                    (
                        agent.name.clone(),
                        AgentSupervisionState::new(sup, agent.clone()),
                    )
                })
            })
            .collect();
        Self {
            config_path,
            managed_agents,
            supervision_map,
            pid_to_name: HashMap::new(),
        }
    }
}

pub type SharedManagedAgentState = Arc<Mutex<ManagedAgentState>>;
