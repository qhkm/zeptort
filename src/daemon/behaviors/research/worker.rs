use crate::core::behavior::{BehaviorMeta, StepBehavior};
use crate::core::effect::{EffectKind, EffectRequest};
use crate::core::message::{Envelope, EnvelopePayload, Payload};
use crate::core::step_result::StepResult;
use crate::core::turn_context::TurnContext;
use crate::error::Reason;
use crate::pid::Pid;

/// A single-shot worker that executes one research subtask via an LLM
/// call and forwards the result to a coordinator process.
///
/// Lifecycle:
///   1. Receives a `User(Payload::Text(subtask))` message.
///   2. Suspends with an `LlmCall` effect request.
///   3. Receives the `Effect(result)` envelope.
///   4. Sends the extracted content to `coordinator_pid`.
///   5. Returns `Done(Reason::Normal)`.
pub struct WorkerBehavior {
    pub coordinator_pid: Pid,
    pub provider: String,
    pub(crate) waiting: bool,
}

impl WorkerBehavior {
    pub fn new(coordinator_pid: Pid, provider: impl Into<String>) -> Self {
        Self {
            coordinator_pid,
            provider: provider.into(),
            waiting: false,
        }
    }

    /// Select model based on provider name.
    fn model(&self) -> &str {
        match self.provider.as_str() {
            "anthropic" => "claude-sonnet-4-20250514",
            _ => "gpt-4o-mini", // default / openai
        }
    }

    /// Build the LLM effect input payload for the given subtask text.
    fn build_llm_input(&self, text: &str) -> serde_json::Value {
        serde_json::json!({
            "provider": self.provider,
            "model": self.model(),
            "messages": [
                {
                    "role": "user",
                    "content": text
                }
            ]
        })
    }
}

impl StepBehavior for WorkerBehavior {
    fn init(&mut self, _checkpoint: Option<Vec<u8>>) -> StepResult {
        StepResult::Continue
    }

    fn handle(&mut self, msg: Envelope, ctx: &mut TurnContext) -> StepResult {
        match &msg.payload {
            // Subtask text arrives — build LLM call and suspend.
            EnvelopePayload::User(Payload::Text(text)) if !self.waiting => {
                let input = self.build_llm_input(text);
                let req = EffectRequest::new(EffectKind::LlmCall, input);
                self.waiting = true;
                StepResult::Suspend(req)
            }

            // LLM effect result — only process Succeeded, ignore Streaming chunks.
            EnvelopePayload::Effect(result)
                if self.waiting
                    && result.status == crate::core::effect::EffectStatus::Succeeded =>
            {
                let content = result
                    .output
                    .as_ref()
                    .and_then(|o| {
                        // Support both bare string output and {"content": "..."} objects.
                        if let Some(s) = o.as_str() {
                            Some(s.to_string())
                        } else {
                            o.get("content")
                                .and_then(|v| v.as_str())
                                .map(|s| s.to_string())
                        }
                    })
                    .unwrap_or_default();

                ctx.send_text(self.coordinator_pid, content);
                StepResult::Done(Reason::Normal)
            }

            // All other messages are ignored.
            _ => StepResult::Continue,
        }
    }

    fn terminate(&mut self, _reason: &Reason) {}

    fn meta(&self) -> Option<BehaviorMeta> {
        Some(BehaviorMeta {
            module: "research::worker".to_string(),
            version: "1.0.0".to_string(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::effect::{EffectId, EffectKind, EffectResult};
    use crate::core::turn_context::TurnIntent;
    use crate::pid::Pid;

    fn make_worker() -> WorkerBehavior {
        WorkerBehavior::new(Pid::from_raw(99), "openai")
    }

    #[test]
    fn test_worker_suspends_on_subtask() {
        let mut worker = make_worker();
        worker.init(None);

        let self_pid = Pid::from_raw(1);
        let mut ctx = TurnContext::new(self_pid);
        let msg = Envelope::text(self_pid, "Research the history of Rust lang");

        let result = worker.handle(msg, &mut ctx);

        assert!(
            matches!(result, StepResult::Suspend(ref req) if req.kind == EffectKind::LlmCall),
            "expected Suspend with LlmCall, got {:?}",
            result
        );

        // Verify the effect input structure.
        if let StepResult::Suspend(req) = result {
            let input = &req.input;
            assert_eq!(input["provider"], "openai");
            assert_eq!(input["model"], "gpt-4o-mini");
            let messages = input["messages"].as_array().unwrap();
            assert_eq!(messages.len(), 1);
            assert_eq!(messages[0]["role"], "user");
            assert_eq!(messages[0]["content"], "Research the history of Rust lang");
        }

        // No intents emitted during suspend.
        assert_eq!(ctx.intent_count(), 0);
    }

    #[test]
    fn test_worker_sends_result_to_coordinator() {
        let coordinator = Pid::from_raw(99);
        let mut worker = WorkerBehavior::new(coordinator, "anthropic");
        // Pre-set waiting so the Effect arm is reached directly.
        worker.waiting = true;

        let self_pid = Pid::from_raw(2);
        let mut ctx = TurnContext::new(self_pid);

        let effect_result = EffectResult::success(
            EffectId::new(),
            serde_json::json!({ "content": "Rust was created by Graydon Hoare." }),
        );
        let msg = Envelope::effect_result(self_pid, effect_result);

        let result = worker.handle(msg, &mut ctx);

        assert!(
            matches!(result, StepResult::Done(Reason::Normal)),
            "expected Done(Normal), got {:?}",
            result
        );

        // Exactly one send intent directed at the coordinator.
        assert_eq!(ctx.intent_count(), 1);
        let intents = ctx.take_intents();
        match &intents[0] {
            TurnIntent::SendMessage(env) => {
                assert_eq!(env.to, coordinator);
                if let EnvelopePayload::User(Payload::Text(text)) = &env.payload {
                    assert_eq!(text, "Rust was created by Graydon Hoare.");
                } else {
                    panic!("expected User(Text), got {:?}", env.payload);
                }
            }
            other => panic!("expected SendMessage intent, got {:?}", other),
        }
    }
}
