use crate::core::behavior::{BehaviorMeta, StepBehavior};
use crate::core::effect::{EffectKind, EffectRequest};
use crate::core::message::{Envelope, EnvelopePayload, Payload};
use crate::core::step_result::StepResult;
use crate::core::turn_context::TurnContext;
use crate::error::Reason;
use crate::pid::Pid;

/// Stateless LLM behavior that drafts a support response for a ticket.
///
/// Lifecycle:
///   1. Receives a `User(Payload::Text(text))` message.
///   2. Suspends with an `LlmCall` effect request.
///   3. Receives the `Effect(result)` envelope.
///   4. Sends the drafted response to `coordinator_pid`.
///   5. Returns `Continue` (stays alive for next ticket).
pub struct DrafterBehavior {
    pub coordinator_pid: Pid,
    pub(crate) waiting: bool,
}

impl DrafterBehavior {
    pub fn new(coordinator_pid: Pid) -> Self {
        Self {
            coordinator_pid,
            waiting: false,
        }
    }

    /// Build the LLM effect input payload for the given ticket text.
    fn build_llm_input(&self, text: &str) -> serde_json::Value {
        serde_json::json!({
            "provider": "openai",
            "model": "gpt-4o-mini",
            "messages": [
                {
                    "role": "system",
                    "content": "Draft a professional, helpful support response for this ticket. Be specific, empathetic, and actionable."
                },
                {
                    "role": "user",
                    "content": text
                }
            ]
        })
    }
}

impl StepBehavior for DrafterBehavior {
    fn init(&mut self, _checkpoint: Option<Vec<u8>>) -> StepResult {
        StepResult::Continue
    }

    fn handle(&mut self, msg: Envelope, ctx: &mut TurnContext) -> StepResult {
        match &msg.payload {
            // Ticket text arrives — build LLM call and suspend.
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
                    .and_then(|v| {
                        v.get("content")
                            .and_then(|c| c.as_str())
                            .or_else(|| v.as_str())
                    })
                    .unwrap_or_default()
                    .to_string();

                ctx.send_text(self.coordinator_pid, content);
                self.waiting = false;
                StepResult::Continue
            }

            // All other messages are ignored.
            _ => StepResult::Continue,
        }
    }

    fn terminate(&mut self, _reason: &Reason) {}

    fn meta(&self) -> Option<BehaviorMeta> {
        Some(BehaviorMeta {
            module: "triage::drafter".to_string(),
            version: "1.0.0".to_string(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::effect::{EffectId, EffectKind, EffectResult};
    use crate::core::message::EnvelopePayload;
    use crate::core::turn_context::TurnIntent;
    use crate::pid::Pid;

    fn make_drafter() -> DrafterBehavior {
        DrafterBehavior::new(Pid::from_raw(99))
    }

    #[test]
    fn test_drafter_suspends_on_ticket() {
        let mut drafter = make_drafter();
        drafter.init(None);

        let self_pid = Pid::from_raw(1);
        let mut ctx = TurnContext::new(self_pid);
        let msg = Envelope::text(self_pid, "I cannot reset my password");

        let result = drafter.handle(msg, &mut ctx);

        assert!(
            matches!(result, StepResult::Suspend(ref req) if req.kind == EffectKind::LlmCall),
            "expected Suspend with LlmCall, got {:?}",
            result
        );

        if let StepResult::Suspend(req) = result {
            let input = &req.input;
            assert_eq!(input["provider"], "openai");
            assert_eq!(input["model"], "gpt-4o-mini");
            let messages = input["messages"].as_array().unwrap();
            assert_eq!(messages.len(), 2);
            assert_eq!(messages[0]["role"], "system");
            assert_eq!(messages[1]["role"], "user");
            assert_eq!(messages[1]["content"], "I cannot reset my password");
        }

        assert_eq!(ctx.intent_count(), 0);
    }

    #[test]
    fn test_drafter_sends_draft() {
        let coordinator = Pid::from_raw(99);
        let mut drafter = DrafterBehavior::new(coordinator);
        // Pre-set waiting so the Effect arm is reached directly.
        drafter.waiting = true;

        let self_pid = Pid::from_raw(2);
        let mut ctx = TurnContext::new(self_pid);

        let draft = "Thank you for reaching out. I understand you're having trouble resetting your password. Please follow these steps...";
        let effect_result = EffectResult::success(
            EffectId::new(),
            serde_json::json!({ "content": draft }),
        );
        let msg = Envelope::effect_result(self_pid, effect_result);

        let result = drafter.handle(msg, &mut ctx);

        assert!(
            matches!(result, StepResult::Continue),
            "expected Continue, got {:?}",
            result
        );

        assert_eq!(ctx.intent_count(), 1);
        let intents = ctx.take_intents();
        match &intents[0] {
            TurnIntent::SendMessage(env) => {
                assert_eq!(env.to, coordinator);
                if let EnvelopePayload::User(Payload::Text(text)) = &env.payload {
                    assert_eq!(text, draft);
                } else {
                    panic!("expected User(Text), got {:?}", env.payload);
                }
            }
            other => panic!("expected SendMessage intent, got {:?}", other),
        }
    }
}
