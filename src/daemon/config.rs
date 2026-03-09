use std::collections::HashMap;

use serde::Deserialize;

/// Top-level config file structure.
#[derive(Debug, Deserialize)]
pub struct DaemonConfig {
    pub daemon: DaemonSection,
    #[serde(default)]
    pub agents: Vec<AgentConfig>,
}

#[derive(Debug, Deserialize)]
pub struct DaemonSection {
    pub bind: String,
    #[serde(default = "default_db_path")]
    pub db_path: String,
    #[serde(default = "default_log_level")]
    pub log_level: String,
}

fn default_db_path() -> String {
    "./zeptort.db".into()
}

fn default_log_level() -> String {
    "info".into()
}

#[derive(Debug, Deserialize, PartialEq, Clone)]
#[serde(rename_all = "snake_case")]
pub enum AgentType {
    Llm,
    HttpWebhook,
    Cron,
    Pipeline,
}

#[derive(Debug, Deserialize)]
pub struct AgentConfig {
    pub name: String,
    #[serde(rename = "type")]
    pub agent_type: AgentType,
    // LLM fields
    pub provider: Option<String>,
    pub model: Option<String>,
    pub system_prompt: Option<String>,
    pub tools: Option<Vec<String>>,
    // Webhook fields
    pub url: Option<String>,
    pub method: Option<String>,
    pub headers: Option<HashMap<String, String>>,
    // Cron fields
    pub schedule: Option<String>,
    pub prompt: Option<String>,
    // Pipeline fields
    pub steps: Option<Vec<String>>,
    // Common
    #[serde(default)]
    pub auto_start: bool,
    pub budget: Option<BudgetConfig>,
    pub supervision: Option<SupervisionConfig>,
}

#[derive(Debug, Deserialize)]
pub struct BudgetConfig {
    pub token_limit: Option<u64>,
    pub cost_limit_usd: Option<f64>,
}

#[derive(Debug, Deserialize)]
pub struct SupervisionConfig {
    #[serde(default = "default_max_restarts")]
    pub max_restarts: u32,
    #[serde(default = "default_backoff")]
    pub backoff: String,
    #[serde(default = "default_restart_window_ms")]
    pub restart_window_ms: u64,
}

fn default_max_restarts() -> u32 {
    3
}
fn default_backoff() -> String {
    "exponential".into()
}
fn default_restart_window_ms() -> u64 {
    60_000
}

impl AgentConfig {
    /// Validate agent config based on type.
    pub fn validate(&self) -> Result<(), String> {
        match self.agent_type {
            AgentType::Llm => {
                if self.model.is_none() {
                    return Err(format!("agent '{}': llm type requires 'model'", self.name));
                }
            }
            AgentType::HttpWebhook => {
                if self.url.is_none() {
                    return Err(format!(
                        "agent '{}': http_webhook type requires 'url'",
                        self.name
                    ));
                }
            }
            AgentType::Cron => {
                if self.schedule.is_none() {
                    return Err(format!(
                        "agent '{}': cron type requires 'schedule'",
                        self.name
                    ));
                }
            }
            AgentType::Pipeline => {
                if self.steps.is_none() || self.steps.as_ref().map_or(true, |s| s.is_empty()) {
                    return Err(format!(
                        "agent '{}': pipeline type requires 'steps'",
                        self.name
                    ));
                }
            }
        }
        Ok(())
    }
}

impl DaemonConfig {
    /// Validate the full config — all agents, no duplicate names.
    pub fn validate(&self) -> Result<(), String> {
        let mut names = std::collections::HashSet::new();
        for agent in &self.agents {
            if !names.insert(&agent.name) {
                return Err(format!("duplicate agent name: '{}'", agent.name));
            }
            agent.validate()?;
        }
        for agent in &self.agents {
            if agent.agent_type == AgentType::Pipeline {
                if let Some(steps) = &agent.steps {
                    for step in steps {
                        if !names.contains(step) {
                            return Err(format!(
                                "agent '{}': pipeline step '{}' is not defined",
                                agent.name, step
                            ));
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// Load and validate from a TOML string.
    pub fn from_toml(s: &str) -> Result<Self, String> {
        let config: DaemonConfig =
            toml::from_str(s).map_err(|e| format!("TOML parse error: {e}"))?;
        config.validate()?;
        Ok(config)
    }

    /// Load and validate from a file path.
    pub fn from_file(path: &std::path::Path) -> Result<Self, String> {
        let content = std::fs::read_to_string(path)
            .map_err(|e| format!("failed to read {}: {e}", path.display()))?;
        Self::from_toml(&content)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_minimal_config() {
        let toml_str = r#"
[daemon]
bind = "127.0.0.1:9090"
"#;
        let config: DaemonConfig = toml::from_str(toml_str).unwrap();
        assert_eq!(config.daemon.bind, "127.0.0.1:9090");
        assert_eq!(config.daemon.db_path, "./zeptort.db");
        assert_eq!(config.daemon.log_level, "info");
        assert!(config.agents.is_empty());
    }

    #[test]
    fn test_parse_llm_agent() {
        let toml_str = r#"
[daemon]
bind = "127.0.0.1:9090"

[[agents]]
name = "researcher"
type = "llm"
provider = "anthropic"
model = "claude-sonnet-4"
system_prompt = "You are a research assistant."
tools = ["web_fetch"]
auto_start = true

[agents.budget]
token_limit = 100000
cost_limit_usd = 5.0

[agents.supervision]
max_restarts = 5
backoff = "exponential"
"#;
        let config: DaemonConfig = toml::from_str(toml_str).unwrap();
        assert_eq!(config.agents.len(), 1);
        let agent = &config.agents[0];
        assert_eq!(agent.name, "researcher");
        assert_eq!(agent.agent_type, AgentType::Llm);
        assert_eq!(agent.model.as_deref(), Some("claude-sonnet-4"));
        assert!(agent.auto_start);
        assert_eq!(agent.budget.as_ref().unwrap().token_limit, Some(100000));
        assert_eq!(agent.supervision.as_ref().unwrap().max_restarts, 5);
    }

    #[test]
    fn test_parse_http_webhook_agent() {
        let toml_str = r#"
[daemon]
bind = "127.0.0.1:9090"

[[agents]]
name = "notifier"
type = "http_webhook"
url = "https://hooks.slack.com/test"
method = "POST"
auto_start = true
"#;
        let config: DaemonConfig = toml::from_str(toml_str).unwrap();
        let agent = &config.agents[0];
        assert_eq!(agent.agent_type, AgentType::HttpWebhook);
        assert_eq!(agent.url.as_deref(), Some("https://hooks.slack.com/test"));
    }

    #[test]
    fn test_parse_cron_agent() {
        let toml_str = r#"
[daemon]
bind = "127.0.0.1:9090"

[[agents]]
name = "daily"
type = "cron"
schedule = "0 9 * * *"
provider = "anthropic"
model = "claude-haiku-4-5"
prompt = "Summarize activity"
"#;
        let config: DaemonConfig = toml::from_str(toml_str).unwrap();
        let agent = &config.agents[0];
        assert_eq!(agent.agent_type, AgentType::Cron);
        assert_eq!(agent.schedule.as_deref(), Some("0 9 * * *"));
    }

    #[test]
    fn test_parse_pipeline_agent() {
        let toml_str = r#"
[daemon]
bind = "127.0.0.1:9090"

[[agents]]
name = "research-pipeline"
type = "pipeline"
steps = ["researcher", "notifier"]
"#;
        let config: DaemonConfig = toml::from_str(toml_str).unwrap();
        let agent = &config.agents[0];
        assert_eq!(agent.agent_type, AgentType::Pipeline);
        assert_eq!(
            agent.steps.as_ref().unwrap(),
            &vec!["researcher".to_string(), "notifier".to_string()]
        );
    }

    #[test]
    fn test_validate_llm_missing_model() {
        let config = AgentConfig {
            name: "test".into(),
            agent_type: AgentType::Llm,
            model: None,
            provider: None,
            system_prompt: None,
            tools: None,
            url: None,
            method: None,
            headers: None,
            schedule: None,
            prompt: None,
            steps: None,
            auto_start: false,
            budget: None,
            supervision: None,
        };
        let err = config.validate().unwrap_err();
        assert!(err.contains("model"));
    }

    #[test]
    fn test_validate_webhook_missing_url() {
        let config = AgentConfig {
            name: "test".into(),
            agent_type: AgentType::HttpWebhook,
            model: None,
            provider: None,
            system_prompt: None,
            tools: None,
            url: None,
            method: None,
            headers: None,
            schedule: None,
            prompt: None,
            steps: None,
            auto_start: false,
            budget: None,
            supervision: None,
        };
        let err = config.validate().unwrap_err();
        assert!(err.contains("url"));
    }
}
