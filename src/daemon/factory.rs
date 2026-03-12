use crate::core::behavior::StepBehavior;
use crate::daemon::behaviors::cron::CronAgent;
use crate::daemon::behaviors::http_webhook::HttpWebhookAgent;
use crate::daemon::behaviors::llm_agent::LlmAgent;
use crate::daemon::behaviors::pipeline::PipelineAgent;
use crate::daemon::config::{AgentConfig, AgentType};

pub fn build_behavior(agent_cfg: &AgentConfig) -> Result<Box<dyn StepBehavior>, String> {
    agent_cfg.validate()?;

    match agent_cfg.agent_type {
        AgentType::Llm => Ok(Box::new(LlmAgent::new(
            agent_cfg.name.clone(),
            agent_cfg
                .provider
                .clone()
                .unwrap_or_else(|| "anthropic".into()),
            agent_cfg
                .model
                .clone()
                .ok_or_else(|| format!("agent '{}': llm type requires 'model'", agent_cfg.name))?,
            agent_cfg.system_prompt.clone().unwrap_or_default(),
            agent_cfg.tools.clone().unwrap_or_default(),
        ))),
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
            Ok(Box::new(webhook))
        }
        AgentType::Cron => {
            let schedule = agent_cfg.schedule.clone().ok_or_else(|| {
                format!("agent '{}': cron type requires 'schedule'", agent_cfg.name)
            })?;
            let mut cron = CronAgent::new(agent_cfg.name.clone(), schedule);
            if let (Some(provider), Some(model), Some(prompt)) =
                (&agent_cfg.provider, &agent_cfg.model, &agent_cfg.prompt)
            {
                cron = cron.with_llm_action(provider.clone(), model.clone(), prompt.clone());
            } else if let Some(ref url) = agent_cfg.url {
                cron = cron.with_http_action(url.clone());
            } else {
                return Err(format!(
                    "agent '{}': cron type requires either provider+model+prompt or url",
                    agent_cfg.name
                ));
            }
            Ok(Box::new(cron))
        }
        AgentType::Pipeline => Ok(Box::new(PipelineAgent::new(
            agent_cfg.name.clone(),
            agent_cfg.steps.clone().ok_or_else(|| {
                format!("agent '{}': pipeline type requires 'steps'", agent_cfg.name)
            })?,
        ))),
    }
}

pub fn validate_runtime_dependencies<F>(
    agent_cfg: &AgentConfig,
    mut is_known: F,
) -> Result<(), String>
where
    F: FnMut(&str) -> bool,
{
    if agent_cfg.agent_type == AgentType::Pipeline {
        if let Some(steps) = &agent_cfg.steps {
            for step in steps {
                if !is_known(step) {
                    return Err(format!(
                        "agent '{}': pipeline step '{}' is not defined",
                        agent_cfg.name, step
                    ));
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn llm_agent() -> AgentConfig {
        AgentConfig {
            name: "builder".into(),
            agent_type: AgentType::Llm,
            provider: None,
            model: Some("test-model".into()),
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
        }
    }

    #[test]
    fn test_build_behavior_llm() {
        let behavior = build_behavior(&llm_agent()).unwrap();
        let meta = behavior.meta();
        assert!(meta.is_some());
    }

    #[test]
    fn test_build_behavior_cron_requires_action() {
        let err = build_behavior(&AgentConfig {
            name: "cron".into(),
            agent_type: AgentType::Cron,
            provider: None,
            model: None,
            system_prompt: None,
            tools: None,
            url: None,
            method: None,
            headers: Some(HashMap::new()),
            schedule: Some("*/5 * * * *".into()),
            prompt: None,
            steps: None,
            auto_start: false,
            budget: None,
            supervision: None,
        })
        .err()
        .unwrap();
        assert!(err.contains("requires either provider+model+prompt or url"));
    }

    #[test]
    fn test_validate_runtime_dependencies_rejects_missing_step() {
        let err = validate_runtime_dependencies(
            &AgentConfig {
                name: "pipeline".into(),
                agent_type: AgentType::Pipeline,
                provider: None,
                model: None,
                system_prompt: None,
                tools: None,
                url: None,
                method: None,
                headers: None,
                schedule: None,
                prompt: None,
                steps: Some(vec!["missing".into()]),
                auto_start: false,
                budget: None,
                supervision: None,
            },
            |_| false,
        )
        .unwrap_err();
        assert!(err.contains("missing"));
    }
}
