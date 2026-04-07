use crate::core::behavior::{BehaviorMeta, StepBehavior};
use crate::core::effect::{EffectKind, EffectRequest};
use crate::core::message::{Envelope, EnvelopePayload, Payload};
use crate::core::step_result::StepResult;
use crate::core::turn_context::TurnContext;
use crate::error::Reason;
use crate::pid::Pid;

const SYSTEM_PROMPT: &str = "Produce a concise architecture report for this Rust crate. \
    Include: overview, module map, key patterns, strengths, areas for improvement.";

/// Receives module summaries and detected patterns, calls the LLM to
/// produce a final architecture report, and forwards it to the coordinator.
///
/// Lifecycle:
///   1. Receives a `User(Payload::Text(text))` message containing summaries
///      and patterns.
///   2. Suspends with an `LlmCall` effect request.
///   3. Receives the `Effect(result)` envelope.
///   4. Sends the extracted report to `coordinator_pid`.
///   5. Returns `Continue` (stays alive for further requests).
pub struct SynthesizerBehavior {
    pub coordinator_pid: Pid,
    pub(crate) waiting: bool,
}

impl SynthesizerBehavior {
    pub fn new(coordinator_pid: Pid) -> Self {
        Self {
            coordinator_pid,
            waiting: false,
        }
    }

    /// Build the LLM effect input payload.
    fn build_llm_input(&self, input_text: &str) -> serde_json::Value {
        serde_json::json!({
            "provider": "openai",
            "model": "gpt-4o-mini",
            "messages": [
                { "role": "system", "content": SYSTEM_PROMPT },
                { "role": "user",   "content": input_text }
            ]
        })
    }
}

impl StepBehavior for SynthesizerBehavior {
    fn init(&mut self, _checkpoint: Option<Vec<u8>>) -> StepResult {
        StepResult::Continue
    }

    fn handle(&mut self, msg: Envelope, ctx: &mut TurnContext) -> StepResult {
        match &msg.payload {
            // Summaries + patterns arrive — build LLM call and suspend.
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
            module: "codeanalysis::synthesizer".to_string(),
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

    fn make_synthesizer() -> SynthesizerBehavior {
        SynthesizerBehavior::new(Pid::from_raw(99))
    }

    #[test]
    fn test_synthesizer_suspends_on_input() {
        let mut synthesizer = make_synthesizer();
        synthesizer.init(None);

        let self_pid = Pid::from_raw(1);
        let mut ctx = TurnContext::new(self_pid);
        let msg = Envelope::text(
            self_pid,
            "Summaries: ...\nPatterns: actor model, arena allocator.",
        );

        let result = synthesizer.handle(msg, &mut ctx);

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
            assert!(
                messages[0]["content"]
                    .as_str()
                    .unwrap()
                    .contains("architecture report"),
                "system prompt should mention architecture report"
            );
        }

        assert_eq!(ctx.intent_count(), 0);
    }

    #[test]
    fn test_synthesizer_sends_report_to_coordinator_and_continues() {
        let coordinator = Pid::from_raw(99);
        let mut synthesizer = SynthesizerBehavior::new(coordinator);
        synthesizer.waiting = true;

        let self_pid = Pid::from_raw(2);
        let mut ctx = TurnContext::new(self_pid);

        let effect_result = EffectResult::success(
            EffectId::new(),
            serde_json::json!({ "content": "This crate implements a BEAM runtime with an actor-based scheduler." }),
        );
        let msg = Envelope::effect_result(self_pid, effect_result);

        let result = synthesizer.handle(msg, &mut ctx);

        assert!(
            matches!(result, StepResult::Continue),
            "expected Continue (stay alive), got {:?}",
            result
        );

        assert_eq!(ctx.intent_count(), 1);
        let intents = ctx.take_intents();
        match &intents[0] {
            TurnIntent::SendMessage(env) => {
                assert_eq!(env.to, coordinator);
                if let EnvelopePayload::User(Payload::Text(text)) = &env.payload {
                    assert_eq!(
                        text,
                        "This crate implements a BEAM runtime with an actor-based scheduler."
                    );
                } else {
                    panic!("expected User(Text), got {:?}", env.payload);
                }
            }
            other => panic!("expected SendMessage intent, got {:?}", other),
        }
    }
}
