use crate::core::behavior::{BehaviorMeta, StepBehavior};
use crate::core::effect::{EffectKind, EffectRequest};
use crate::core::message::{Envelope, EnvelopePayload, Payload};
use crate::core::step_result::StepResult;
use crate::core::turn_context::TurnContext;
use crate::error::Reason;
use crate::pid::Pid;

/// Aggregates research sections produced by worker processes and synthesizes
/// them into a final report via a single LLM call.
///
/// Lifecycle:
///   1. Receives a `User(Payload::Text(sections))` message (JSON-formatted sections).
///   2. Suspends with an `LlmCall` effect request using Anthropic Claude.
///   3. Receives the `Effect(result)` envelope.
///   4. Sends the synthesized report to `coordinator_pid`.
///   5. Returns `Done(Reason::Normal)`.
pub struct AggregatorBehavior {
    pub coordinator_pid: Pid,
    pub provider: String,
    pub(crate) waiting: bool,
}

impl AggregatorBehavior {
    pub fn new(coordinator_pid: Pid, provider: impl Into<String>) -> Self {
        Self {
            coordinator_pid,
            provider: provider.into(),
            waiting: false,
        }
    }

    /// Build the LLM effect input payload for the given sections text.
    fn build_llm_input(&self, text: &str) -> serde_json::Value {
        let model = match self.provider.as_str() {
            "anthropic" => "claude-sonnet-4-20250514",
            _ => "gpt-4o-mini",
        };
        serde_json::json!({
            "provider": self.provider,
            "model": model,
            "system": "You are a research synthesis assistant. Given a set of research sections, synthesize them into a cohesive, well-structured report. Preserve key findings, ensure logical flow, and produce a comprehensive summary.",
            "messages": [
                {
                    "role": "user",
                    "content": text
                }
            ]
        })
    }
}

impl StepBehavior for AggregatorBehavior {
    fn init(&mut self, _checkpoint: Option<Vec<u8>>) -> StepResult {
        StepResult::Continue
    }

    fn handle(&mut self, msg: Envelope, ctx: &mut TurnContext) -> StepResult {
        match &msg.payload {
            // Sections text arrives — build LLM synthesis call and suspend.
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
            module: "research::aggregator".to_string(),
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

    fn make_aggregator() -> AggregatorBehavior {
        AggregatorBehavior::new(Pid::from_raw(99), "anthropic")
    }

    #[test]
    fn test_aggregator_suspends_on_sections() {
        let mut aggregator = make_aggregator();
        aggregator.init(None);

        let self_pid = Pid::from_raw(1);
        let mut ctx = TurnContext::new(self_pid);

        let sections_json = serde_json::json!({
            "sections": [
                { "title": "Introduction", "content": "Rust is a systems language." },
                { "title": "History", "content": "Created by Graydon Hoare in 2006." }
            ]
        })
        .to_string();

        let msg = Envelope::text(self_pid, &sections_json);
        let result = aggregator.handle(msg, &mut ctx);

        assert!(
            matches!(result, StepResult::Suspend(ref req) if req.kind == EffectKind::LlmCall),
            "expected Suspend with LlmCall, got {:?}",
            result
        );

        // Verify the effect input structure.
        if let StepResult::Suspend(req) = result {
            let input = &req.input;
            assert_eq!(input["provider"], "anthropic"); // test uses anthropic provider
            assert_eq!(input["model"], "claude-sonnet-4-20250514"); // anthropic → claude model
            assert!(
                input["system"].as_str().is_some(),
                "system prompt should be present"
            );
            let messages = input["messages"].as_array().unwrap();
            assert_eq!(messages.len(), 1);
            assert_eq!(messages[0]["role"], "user");
            assert_eq!(messages[0]["content"], sections_json);
        }

        // No intents emitted during suspend.
        assert_eq!(ctx.intent_count(), 0);
    }

    #[test]
    fn test_aggregator_sends_report_to_coordinator() {
        let coordinator = Pid::from_raw(99);
        let mut aggregator = AggregatorBehavior::new(coordinator, "anthropic");
        // Pre-set waiting so the Effect arm is reached directly.
        aggregator.waiting = true;

        let self_pid = Pid::from_raw(2);
        let mut ctx = TurnContext::new(self_pid);

        let effect_result = EffectResult::success(
            EffectId::new(),
            serde_json::json!({ "content": "This is the synthesized research report." }),
        );
        let msg = Envelope::effect_result(self_pid, effect_result);

        let result = aggregator.handle(msg, &mut ctx);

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
                    assert_eq!(text, "This is the synthesized research report.");
                } else {
                    panic!("expected User(Text), got {:?}", env.payload);
                }
            }
            other => panic!("expected SendMessage intent, got {:?}", other),
        }
    }
}
