use crate::core::behavior::{BehaviorMeta, StepBehavior};
use crate::core::effect::{EffectKind, EffectRequest, EffectStatus};
use crate::core::message::{Envelope, EnvelopePayload};
use crate::core::step_result::StepResult;
use crate::core::turn_context::TurnContext;
use crate::error::Reason;

/// State machine phases for the cron agent.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Phase {
    /// Waiting for the next timer tick.
    WaitingForTimer,
    /// Action has been dispatched, waiting for its result.
    WaitingForAction,
}

/// Timer-triggered cron agent behavior.
///
/// Schedules itself to wake at intervals defined by a cron-style
/// schedule string. On each tick, it executes a configured action:
/// either an LLM call (if provider/model/prompt are set) or an
/// HTTP call (if url is set).
///
/// User messages bypass the timer and trigger the action immediately.
pub struct CronAgent {
    name: String,
    schedule: String,
    provider: Option<String>,
    model: Option<String>,
    prompt: Option<String>,
    url: Option<String>,
    execution_count: u64,
    phase: Phase,
}

impl CronAgent {
    pub fn new(name: impl Into<String>, schedule: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            schedule: schedule.into(),
            provider: None,
            model: None,
            prompt: None,
            url: None,
            execution_count: 0,
            phase: Phase::WaitingForTimer,
        }
    }

    /// Configure an LLM action to run on each tick.
    pub fn with_llm_action(
        mut self,
        provider: impl Into<String>,
        model: impl Into<String>,
        prompt: impl Into<String>,
    ) -> Self {
        self.provider = Some(provider.into());
        self.model = Some(model.into());
        self.prompt = Some(prompt.into());
        self
    }

    /// Configure an HTTP action to run on each tick.
    pub fn with_http_action(mut self, url: impl Into<String>) -> Self {
        self.url = Some(url.into());
        self
    }

    /// Build the SleepUntil effect request to schedule the next
    /// timer tick. The input carries the schedule string so the
    /// runtime can compute the actual deadline.
    fn build_timer_effect(&self) -> EffectRequest {
        EffectRequest::new(
            EffectKind::SleepUntil,
            serde_json::json!({
              "schedule": self.schedule,
              "source": format!("cron:{}", self.name),
            }),
        )
    }

    /// Build the action effect (LLM call or HTTP call).
    /// Returns None if neither action is configured.
    fn build_action_effect(&self) -> Option<EffectRequest> {
        if let (Some(provider), Some(model), Some(prompt)) =
            (&self.provider, &self.model, &self.prompt)
        {
            Some(EffectRequest::new(
                EffectKind::LlmCall,
                serde_json::json!({
                  "provider": provider,
                  "model": model,
                  "messages": [
                    {
                      "role": "user",
                      "content": prompt,
                    }
                  ],
                }),
            ))
        } else {
            self.url.as_ref().map(|url| {
                EffectRequest::new(
                    EffectKind::Http,
                    serde_json::json!({
                      "method": "GET",
                      "url": url,
                    }),
                )
            })
        }
    }

    /// Execute the configured action: build the effect and return
    /// Suspend, or Continue if no action is configured.
    fn execute_action(&mut self) -> StepResult {
        self.execution_count += 1;
        match self.build_action_effect() {
            Some(req) => {
                self.phase = Phase::WaitingForAction;
                StepResult::Suspend(req)
            }
            None => {
                // No action configured; just re-schedule the timer.
                self.phase = Phase::WaitingForTimer;
                StepResult::Suspend(self.build_timer_effect())
            }
        }
    }

    /// Handle a successful effect result after the action completes.
    /// Schedules the next timer tick.
    fn schedule_next_tick(&mut self) -> StepResult {
        self.phase = Phase::WaitingForTimer;
        StepResult::Suspend(self.build_timer_effect())
    }
}

impl StepBehavior for CronAgent {
    fn init(&mut self, checkpoint: Option<Vec<u8>>) -> StepResult {
        let restored = checkpoint.is_some();
        if let Some(data) = checkpoint {
            if let Err(e) = self.restore(&data) {
                return StepResult::Fail(Reason::Custom(format!("restore failed: {e}",)));
            }
        }
        if restored && self.phase == Phase::WaitingForAction {
            StepResult::Continue
        } else {
            self.phase = Phase::WaitingForTimer;
            StepResult::Suspend(self.build_timer_effect())
        }
    }

    fn handle(&mut self, msg: Envelope, _ctx: &mut TurnContext) -> StepResult {
        match &msg.payload {
            // Effect result: either timer fired or action completed.
            EnvelopePayload::Effect(result) => {
                match result.status {
                    EffectStatus::Succeeded => {
                        match self.phase {
                            Phase::WaitingForTimer => {
                                // Timer fired — execute the action.
                                self.execute_action()
                            }
                            Phase::WaitingForAction => {
                                // Action completed — schedule next tick.
                                self.schedule_next_tick()
                            }
                        }
                    }
                    EffectStatus::Failed => {
                        let err_msg = result.error.as_deref().unwrap_or("unknown error");
                        // On action failure, still schedule next tick
                        // to keep the cron loop alive.
                        if self.phase == Phase::WaitingForAction {
                            self.schedule_next_tick()
                        } else {
                            StepResult::Fail(Reason::Custom(format!(
                                "cron timer failed: {err_msg}",
                            )))
                        }
                    }
                    _ => StepResult::Continue,
                }
            }

            // User message: manually trigger the action (bypass timer).
            EnvelopePayload::User(_) => self.execute_action(),

            // Signal or other: ignore.
            _ => StepResult::Continue,
        }
    }

    fn terminate(&mut self, _reason: &Reason) {}

    fn snapshot(&self) -> Option<Vec<u8>> {
        let state = serde_json::json!({
          "execution_count": self.execution_count,
          "schedule": self.schedule,
          "phase": format!("{:?}", self.phase),
        });
        serde_json::to_vec(&state).ok()
    }

    fn restore(&mut self, state: &[u8]) -> Result<(), String> {
        let value: serde_json::Value =
            serde_json::from_slice(state).map_err(|e| format!("JSON parse error: {e}"))?;

        if let Some(count) = value.get("execution_count").and_then(|v| v.as_u64()) {
            self.execution_count = count;
        }

        if let Some(phase) = value.get("phase").and_then(|v| v.as_str()) {
            self.phase = match phase {
                "WaitingForTimer" => Phase::WaitingForTimer,
                "WaitingForAction" => Phase::WaitingForAction,
                other => {
                    return Err(format!("unknown phase in snapshot: {other}"));
                }
            };
        }

        Ok(())
    }

    fn meta(&self) -> Option<BehaviorMeta> {
        Some(BehaviorMeta {
            module: format!("cron:{}", self.name),
            version: "1.0.0".to_string(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::effect::{EffectId, EffectKind, EffectResult};
    use crate::pid::Pid;

    fn make_llm_cron() -> CronAgent {
        CronAgent::new("daily_summary", "0 9 * * *").with_llm_action(
            "anthropic",
            "claude-sonnet-4",
            "Summarize today's news.",
        )
    }

    fn make_http_cron() -> CronAgent {
        CronAgent::new("health_check", "*/5 * * * *")
            .with_http_action("https://api.example.com/health")
    }

    #[test]
    fn test_cron_init_schedules_timer() {
        let mut cron = make_llm_cron();
        let result = cron.init(None);
        assert!(
            matches!(
              result,
              StepResult::Suspend(ref req)
                if req.kind == EffectKind::SleepUntil
            ),
            "init should return Suspend with SleepUntil effect"
        );

        if let StepResult::Suspend(req) = result {
            assert_eq!(req.kind, EffectKind::SleepUntil);
            assert_eq!(req.input["schedule"], "0 9 * * *");
            assert_eq!(req.input["source"], "cron:daily_summary");
        }
    }

    #[test]
    fn test_cron_builds_llm_action() {
        let cron = make_llm_cron();
        let effect = cron
            .build_action_effect()
            .expect("LLM action should be built");
        assert_eq!(effect.kind, EffectKind::LlmCall);
        assert_eq!(effect.input["provider"], "anthropic");
        assert_eq!(effect.input["model"], "claude-sonnet-4");
        let messages = effect.input["messages"].as_array().unwrap();
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0]["role"], "user");
        assert_eq!(messages[0]["content"], "Summarize today's news.");
    }

    #[test]
    fn test_cron_builds_http_action() {
        let cron = make_http_cron();
        let effect = cron
            .build_action_effect()
            .expect("HTTP action should be built");
        assert_eq!(effect.kind, EffectKind::Http);
        assert_eq!(effect.input["url"], "https://api.example.com/health");
        assert_eq!(effect.input["method"], "GET");
    }

    #[test]
    fn test_cron_timer_fires_executes_action() {
        let mut cron = make_llm_cron();
        cron.init(None);

        // Simulate timer-fired effect result.
        let pid = Pid::from_raw(1);
        let mut ctx = TurnContext::new(pid);
        let timer_result =
            EffectResult::success(EffectId::new(), serde_json::json!({"timer_fired": true}));
        let msg = Envelope::effect_result(pid, timer_result);
        let result = cron.handle(msg, &mut ctx);

        // Should suspend with LlmCall (the configured action).
        assert!(
            matches!(
              result,
              StepResult::Suspend(ref req)
                if req.kind == EffectKind::LlmCall
            ),
            "timer fire should trigger LLM action"
        );
        assert_eq!(cron.execution_count, 1);
        assert_eq!(cron.phase, Phase::WaitingForAction);
    }

    #[test]
    fn test_cron_action_completes_schedules_next() {
        let mut cron = make_http_cron();
        cron.init(None);
        cron.phase = Phase::WaitingForAction;
        cron.execution_count = 1;

        // Simulate action completion.
        let pid = Pid::from_raw(1);
        let mut ctx = TurnContext::new(pid);
        let action_result =
            EffectResult::success(EffectId::new(), serde_json::json!({"status": 200}));
        let msg = Envelope::effect_result(pid, action_result);
        let result = cron.handle(msg, &mut ctx);

        // Should schedule the next timer tick.
        assert!(
            matches!(
              result,
              StepResult::Suspend(ref req)
                if req.kind == EffectKind::SleepUntil
            ),
            "action completion should schedule next timer"
        );
        assert_eq!(cron.phase, Phase::WaitingForTimer);
    }

    #[test]
    fn test_cron_user_message_triggers_action() {
        let mut cron = make_llm_cron();
        cron.init(None);

        let pid = Pid::from_raw(1);
        let mut ctx = TurnContext::new(pid);
        let msg = Envelope::text(pid, "run now");
        let result = cron.handle(msg, &mut ctx);

        assert!(
            matches!(
              result,
              StepResult::Suspend(ref req)
                if req.kind == EffectKind::LlmCall
            ),
            "user message should trigger action immediately"
        );
        assert_eq!(cron.execution_count, 1);
    }

    #[test]
    fn test_cron_meta() {
        let cron = make_llm_cron();
        let meta = cron.meta().unwrap();
        assert_eq!(meta.module, "cron:daily_summary");
        assert_eq!(meta.version, "1.0.0");
    }

    #[test]
    fn test_cron_snapshot_restore() {
        let mut cron = make_llm_cron();
        cron.execution_count = 5;
        cron.phase = Phase::WaitingForAction;

        let snapshot = cron.snapshot().expect("snapshot should succeed");

        let mut cron2 = make_llm_cron();
        assert_eq!(cron2.execution_count, 0);
        cron2.restore(&snapshot).expect("restore should succeed");
        assert_eq!(cron2.execution_count, 5);
        assert_eq!(cron2.phase, Phase::WaitingForAction);
    }

    #[test]
    fn test_cron_init_restores_waiting_action_phase() {
        let mut cron = make_llm_cron();
        cron.phase = Phase::WaitingForAction;
        let checkpoint = cron.snapshot().expect("snapshot should succeed");

        let mut restored = make_llm_cron();
        let result = restored.init(Some(checkpoint));
        assert!(matches!(result, StepResult::Continue));
        assert_eq!(restored.phase, Phase::WaitingForAction);
    }

    #[test]
    fn test_cron_no_action_configured() {
        let mut cron = CronAgent::new("empty", "0 * * * *");
        cron.init(None);

        // Simulate timer-fired.
        let pid = Pid::from_raw(1);
        let mut ctx = TurnContext::new(pid);
        let timer_result =
            EffectResult::success(EffectId::new(), serde_json::json!({"timer_fired": true}));
        let msg = Envelope::effect_result(pid, timer_result);
        let result = cron.handle(msg, &mut ctx);

        // No action configured, so it should just re-schedule.
        assert!(
            matches!(
              result,
              StepResult::Suspend(ref req)
                if req.kind == EffectKind::SleepUntil
            ),
            "no action configured should still schedule next timer"
        );
        // execution_count still increments even with no action.
        assert_eq!(cron.execution_count, 1);
    }

    #[test]
    fn test_cron_action_failure_reschedules() {
        let mut cron = make_http_cron();
        cron.init(None);
        cron.phase = Phase::WaitingForAction;

        let pid = Pid::from_raw(1);
        let mut ctx = TurnContext::new(pid);
        let fail_result = EffectResult::failure(EffectId::new(), "connection refused");
        let msg = Envelope::effect_result(pid, fail_result);
        let result = cron.handle(msg, &mut ctx);

        // Should reschedule even on action failure.
        assert!(
            matches!(
              result,
              StepResult::Suspend(ref req)
                if req.kind == EffectKind::SleepUntil
            ),
            "action failure should still schedule next timer"
        );
    }
}
