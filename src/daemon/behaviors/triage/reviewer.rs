use crate::core::behavior::{BehaviorMeta, StepBehavior};
use crate::core::effect::{EffectKind, EffectRequest};
use crate::core::message::{Envelope, EnvelopePayload, Payload};
use crate::core::step_result::StepResult;
use crate::core::turn_context::TurnContext;
use crate::error::Reason;
use crate::pid::Pid;

/// Stateless LLM behavior that reviews a drafted support response for quality.
///
/// Lifecycle:
///   1. Receives a `User(Payload::Text(draft))` message.
///   2. Suspends with an `LlmCall` effect request.
///   3. Receives the `Effect(result)` envelope.
///   4. Sends the review JSON to `coordinator_pid`.
///   5. Returns `Continue` (stays alive for next draft).
pub struct ReviewerBehavior {
    pub coordinator_pid: Pid,
    pub(crate) waiting: bool,
}

impl ReviewerBehavior {
    pub fn new(coordinator_pid: Pid) -> Self {
        Self {
            coordinator_pid,
            waiting: false,
        }
    }

    /// Build the LLM effect input payload for the given draft text.
    fn build_llm_input(&self, text: &str) -> serde_json::Value {
        serde_json::json!({
            "provider": "openai",
            "model": "gpt-4o-mini",
            "messages": [
                {
                    "role": "system",
                    "content": "Review this draft support response for quality. Check: accurate, professional, addresses the issue, actionable. Return ONLY valid JSON: {\"approved\": true/false, \"feedback\": \"string\"}"
                },
                {
                    "role": "user",
                    "content": text
                }
            ]
        })
    }
}

impl StepBehavior for ReviewerBehavior {
    fn init(&mut self, _checkpoint: Option<Vec<u8>>) -> StepResult {
        StepResult::Continue
    }

    fn handle(&mut self, msg: Envelope, ctx: &mut TurnContext) -> StepResult {
        match &msg.payload {
            // Draft text arrives — build LLM call and suspend.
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
            module: "triage::reviewer".to_string(),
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

    fn make_reviewer() -> ReviewerBehavior {
        ReviewerBehavior::new(Pid::from_raw(99))
    }

    #[test]
    fn test_reviewer_suspends_on_draft() {
        let mut reviewer = make_reviewer();
        reviewer.init(None);

        let self_pid = Pid::from_raw(1);
        let mut ctx = TurnContext::new(self_pid);
        let draft = "Thank you for contacting us. We understand your frustration and will resolve this shortly.";
        let msg = Envelope::text(self_pid, draft);

        let result = reviewer.handle(msg, &mut ctx);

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
            assert_eq!(messages[1]["content"], draft);
        }

        assert_eq!(ctx.intent_count(), 0);
    }

    #[test]
    fn test_reviewer_sends_review() {
        let coordinator = Pid::from_raw(99);
        let mut reviewer = ReviewerBehavior::new(coordinator);
        // Pre-set waiting so the Effect arm is reached directly.
        reviewer.waiting = true;

        let self_pid = Pid::from_raw(2);
        let mut ctx = TurnContext::new(self_pid);

        let review = r#"{"approved":true,"feedback":"Response is clear, professional, and actionable."}"#;
        let effect_result = EffectResult::success(
            EffectId::new(),
            serde_json::json!({ "content": review }),
        );
        let msg = Envelope::effect_result(self_pid, effect_result);

        let result = reviewer.handle(msg, &mut ctx);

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
                    assert_eq!(text, review);
                } else {
                    panic!("expected User(Text), got {:?}", env.payload);
                }
            }
            other => panic!("expected SendMessage intent, got {:?}", other),
        }
    }
}
