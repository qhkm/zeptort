use std::collections::HashMap;
use std::str::FromStr;

use serde::Deserialize;

use crate::shield_policy::validate_field_policy;

/// Top-level config file structure.
#[derive(Debug, Deserialize, PartialEq)]
pub struct DaemonConfig {
    pub daemon: DaemonSection,
    #[serde(default)]
    pub agents: Vec<AgentConfig>,
    pub shield: Option<ShieldSection>,
    #[serde(default)]
    pub external_agents: ExternalAgentsConfig,
}

/// Defaults applied to wrapped external processes when CLI flags are absent.
///
/// All fields are optional in the TOML; an empty `[external_agents]` block
/// (or no block at all) yields the same defaults as the built-in values here.
#[derive(Debug, Deserialize, Clone, PartialEq)]
pub struct ExternalAgentsConfig {
    #[serde(default = "default_external_restart_policy")]
    pub default_restart_policy: String,
    #[serde(default = "default_external_max_restarts")]
    pub default_max_restarts: u32,
    #[serde(default = "default_external_backoff")]
    pub default_backoff: String,
    #[serde(default = "default_external_log_dir")]
    pub log_dir: String,
    #[serde(default = "default_external_grace_ms")]
    pub graceful_shutdown_grace_ms: u64,
}

impl Default for ExternalAgentsConfig {
    fn default() -> Self {
        Self {
            default_restart_policy: default_external_restart_policy(),
            default_max_restarts: default_external_max_restarts(),
            default_backoff: default_external_backoff(),
            log_dir: default_external_log_dir(),
            graceful_shutdown_grace_ms: default_external_grace_ms(),
        }
    }
}

fn default_external_restart_policy() -> String {
    "on-failure".into()
}

fn default_external_max_restarts() -> u32 {
    3
}

fn default_external_backoff() -> String {
    "exponential".into()
}

fn default_external_log_dir() -> String {
    "~/.zeptort/agents".into()
}

fn default_external_grace_ms() -> u64 {
    5000
}

#[derive(Debug, Deserialize, Clone, PartialEq)]
pub struct ShieldSection {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_true")]
    pub use_defaults: bool,
    #[serde(default)]
    pub rules: Vec<ShieldRuleConfig>,
    #[serde(default)]
    pub field_policy: Option<HashMap<String, Vec<String>>>,
}

#[derive(Debug, Deserialize, Clone, PartialEq)]
pub struct ShieldRuleConfig {
    pub name: String,
    pub category: String,
    pub pattern: String,
    pub action: String,
    pub severity: String,
}

#[cfg(feature = "shield")]
impl ShieldSection {
    pub fn to_shield_config(&self) -> Result<zeptoshield::ShieldConfig, String> {
        let rules = self
            .rules
            .iter()
            .map(ShieldRuleConfig::to_scan_rule)
            .collect::<Result<Vec<_>, _>>()?;
        Ok(zeptoshield::ShieldConfig {
            rules,
            use_defaults: self.use_defaults,
        })
    }
}

#[cfg(feature = "shield")]
impl ShieldRuleConfig {
    fn to_scan_rule(&self) -> Result<zeptoshield::ScanRule, String> {
        Ok(zeptoshield::ScanRule {
            name: self.name.clone(),
            category: self.to_category(),
            pattern: self.pattern.clone(),
            action: self.to_action()?,
            severity: self.to_severity()?,
        })
    }

    fn to_category(&self) -> zeptoshield::Category {
        match self.category.as_str() {
            "injection" => zeptoshield::Category::Injection,
            "pii" => zeptoshield::Category::Pii,
            "credential" => zeptoshield::Category::Credential,
            other => zeptoshield::Category::Custom(other.to_string()),
        }
    }

    fn to_action(&self) -> Result<zeptoshield::Action, String> {
        match self.action.as_str() {
            "block" => Ok(zeptoshield::Action::Block),
            "redact" => Ok(zeptoshield::Action::Redact),
            "warn" => Ok(zeptoshield::Action::Warn),
            other => Err(format!("invalid shield action '{}'", other)),
        }
    }

    fn to_severity(&self) -> Result<zeptoshield::Severity, String> {
        match self.severity.as_str() {
            "critical" => Ok(zeptoshield::Severity::Critical),
            "high" => Ok(zeptoshield::Severity::High),
            "medium" => Ok(zeptoshield::Severity::Medium),
            "low" => Ok(zeptoshield::Severity::Low),
            other => Err(format!("invalid shield severity '{}'", other)),
        }
    }
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Deserialize, PartialEq)]
pub struct DaemonSection {
    pub bind: String,
    #[serde(default = "default_db_path")]
    pub db_path: String,
    #[serde(default = "default_log_level")]
    pub log_level: String,
    pub auth: Option<DaemonAuthConfig>,
}

fn default_db_path() -> String {
    "./zeptort.db".into()
}

fn default_log_level() -> String {
    "info".into()
}

#[derive(Debug, Deserialize, Clone, PartialEq)]
pub struct DaemonAuthConfig {
    pub bearer_token: String,
}

#[derive(Debug, Deserialize, PartialEq, Clone)]
#[serde(rename_all = "snake_case")]
pub enum AgentType {
    Llm,
    HttpWebhook,
    Cron,
    Pipeline,
}

impl FromStr for AgentType {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "llm" => Ok(Self::Llm),
            "http_webhook" => Ok(Self::HttpWebhook),
            "cron" => Ok(Self::Cron),
            "pipeline" => Ok(Self::Pipeline),
            other => Err(format!("unsupported agent type: '{other}'")),
        }
    }
}

#[derive(Debug, Deserialize, Clone, PartialEq)]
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

#[derive(Debug, Deserialize, Clone, PartialEq)]
pub struct BudgetConfig {
    pub token_limit: Option<u64>,
    pub cost_limit_usd: Option<f64>,
}

#[derive(Debug, Deserialize, Clone, PartialEq)]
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
        if let Some(auth) = &self.daemon.auth {
            if auth.bearer_token.trim().is_empty() {
                return Err("daemon auth bearer_token cannot be empty".into());
            }
        }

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

        // Validate shield.field_policy if present
        if let Some(shield) = &self.shield {
            if let Some(ref fp) = shield.field_policy {
                validate_field_policy(fp)?;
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
        assert!(config.daemon.auth.is_none());
        assert!(config.agents.is_empty());
    }

    #[test]
    fn test_parse_daemon_auth() {
        let toml_str = r#"
[daemon]
bind = "127.0.0.1:9090"

[daemon.auth]
bearer_token = "secret-token"
"#;
        let config = DaemonConfig::from_toml(toml_str).unwrap();
        assert_eq!(
            config
                .daemon
                .auth
                .as_ref()
                .map(|auth| auth.bearer_token.as_str()),
            Some("secret-token")
        );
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

    #[test]
    fn test_validate_rejects_empty_bearer_token() {
        let err = DaemonConfig::from_toml(
            r#"
[daemon]
bind = "127.0.0.1:9090"

[daemon.auth]
bearer_token = "   "
"#,
        )
        .unwrap_err();
        assert!(err.contains("bearer_token"));
    }

    #[test]
    fn test_parse_shield_config() {
        let toml_str = r#"
[daemon]
bind = "127.0.0.1:9090"

[shield]
enabled = true
use_defaults = true

[[shield.rules]]
name = "block_internal"
category = "custom"
pattern = "internal\\."
action = "block"
severity = "high"
"#;
        let config = DaemonConfig::from_toml(toml_str).unwrap();
        let shield = config.shield.unwrap();
        assert!(shield.enabled);
        assert!(shield.use_defaults);
        assert_eq!(shield.rules.len(), 1);
        assert_eq!(shield.rules[0].name, "block_internal");
    }

    #[test]
    fn test_parse_config_without_shield() {
        let toml_str = r#"
[daemon]
bind = "127.0.0.1:9090"
"#;
        let config = DaemonConfig::from_toml(toml_str).unwrap();
        assert!(config.shield.is_none());
    }

    #[test]
    fn test_parse_field_policy() {
        let toml_str = r#"
[daemon]
bind = "127.0.0.1:9090"

[shield]
enabled = true

[shield.field_policy]
LlmCall = ["prompt", "messages[].content"]
Http = ["body", "url", "headers.Authorization"]
DbQuery = ["query"]
"#;
        let config = DaemonConfig::from_toml(toml_str).unwrap();
        let shield = config.shield.unwrap();
        let fp = shield.field_policy.unwrap();
        assert_eq!(fp.get("LlmCall").unwrap().len(), 2);
        assert_eq!(fp.get("Http").unwrap().len(), 3);
    }

    #[test]
    fn test_parse_config_without_field_policy() {
        let toml_str = r#"
[daemon]
bind = "127.0.0.1:9090"

[shield]
enabled = true
"#;
        let config = DaemonConfig::from_toml(toml_str).unwrap();
        assert!(config.shield.unwrap().field_policy.is_none());
    }

    #[test]
    fn test_validate_unknown_effect_kind_rejected() {
        let toml_str = r#"
[daemon]
bind = "127.0.0.1:9090"

[shield]
enabled = true

[shield.field_policy]
FakeKind = ["prompt"]
"#;
        let result = DaemonConfig::from_toml(toml_str);
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("FakeKind"));
    }

    #[test]
    fn test_validate_duplicate_paths_rejected() {
        let toml_str = r#"
[daemon]
bind = "127.0.0.1:9090"

[shield]
enabled = true

[shield.field_policy]
LlmCall = ["prompt", "prompt"]
"#;
        let result = DaemonConfig::from_toml(toml_str);
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("duplicate"));
    }

    #[test]
    fn test_validate_overlapping_paths_rejected() {
        let toml_str = r#"
[daemon]
bind = "127.0.0.1:9090"

[shield]
enabled = true

[shield.field_policy]
Http = ["headers", "headers.Authorization"]
"#;
        let result = DaemonConfig::from_toml(toml_str);
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("overlap"));
    }

    #[test]
    fn test_validate_valid_policy_passes() {
        let toml_str = r#"
[daemon]
bind = "127.0.0.1:9090"

[shield]
enabled = true

[shield.field_policy]
LlmCall = ["prompt", "messages[].content"]
Http = ["body", "url"]
        "#;
        let config = DaemonConfig::from_toml(toml_str);
        assert!(config.is_ok());
    }

    #[test]
    fn test_validate_malformed_field_policy_path_rejected() {
        let toml_str = r#"
[daemon]
bind = "127.0.0.1:9090"

[shield]
enabled = true

[shield.field_policy]
LlmCall = ["messages[abc].content"]
"#;
        let result = DaemonConfig::from_toml(toml_str);
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("invalid path"));
    }

    #[test]
    fn test_validate_trailing_escape_rejected() {
        let toml_str = r#"
[daemon]
bind = "127.0.0.1:9090"

[shield]
enabled = true

[shield.field_policy]
Http = ["headers.Authorization\\"]
"#;
        let result = DaemonConfig::from_toml(toml_str);
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("trailing escape"));
    }

    #[test]
    fn test_validate_wildcard_overlap_rejected() {
        let toml_str = r#"
[daemon]
bind = "127.0.0.1:9090"

[shield]
enabled = true

[shield.field_policy]
Http = ["headers.*", "headers.Authorization"]
"#;
        let result = DaemonConfig::from_toml(toml_str);
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("overlap"));
    }

    #[test]
    fn test_validate_schema_invalid_root_rejected() {
        let toml_str = r#"
[daemon]
bind = "127.0.0.1:9090"

[shield]
enabled = true

[shield.field_policy]
Http = ["prompt"]
"#;
        let result = DaemonConfig::from_toml(toml_str);
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .contains("path 'prompt' is not valid for effect kind 'Http'"));
    }

    #[test]
    fn test_external_agents_default_when_omitted() {
        let toml_str = r#"
[daemon]
bind = "127.0.0.1:9090"
"#;
        let cfg = DaemonConfig::from_toml(toml_str).unwrap();
        assert_eq!(cfg.external_agents.default_restart_policy, "on-failure");
        assert_eq!(cfg.external_agents.default_max_restarts, 3);
        assert_eq!(cfg.external_agents.default_backoff, "exponential");
        assert_eq!(cfg.external_agents.log_dir, "~/.zeptort/agents");
        assert_eq!(cfg.external_agents.graceful_shutdown_grace_ms, 5000);
    }

    #[test]
    fn test_external_agents_override() {
        let toml_str = r#"
[daemon]
bind = "127.0.0.1:9090"

[external_agents]
default_restart_policy = "always"
default_max_restarts = 10
log_dir = "/var/log/zeptort"
graceful_shutdown_grace_ms = 1000
"#;
        let cfg = DaemonConfig::from_toml(toml_str).unwrap();
        assert_eq!(cfg.external_agents.default_restart_policy, "always");
        assert_eq!(cfg.external_agents.default_max_restarts, 10);
        assert_eq!(cfg.external_agents.log_dir, "/var/log/zeptort");
        assert_eq!(cfg.external_agents.graceful_shutdown_grace_ms, 1000);
        // Unset field still uses default.
        assert_eq!(cfg.external_agents.default_backoff, "exponential");
    }

    #[test]
    fn test_external_agents_partial_override() {
        let toml_str = r#"
[daemon]
bind = "127.0.0.1:9090"

[external_agents]
default_max_restarts = 5
"#;
        let cfg = DaemonConfig::from_toml(toml_str).unwrap();
        assert_eq!(cfg.external_agents.default_max_restarts, 5);
        // All other fields fall back to defaults.
        assert_eq!(cfg.external_agents.default_restart_policy, "on-failure");
        assert_eq!(cfg.external_agents.default_backoff, "exponential");
    }
}
