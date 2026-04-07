use crate::core::behavior::{BehaviorMeta, StepBehavior};
use crate::core::effect::{EffectKind, EffectRequest};
use crate::core::message::{Envelope, EnvelopePayload, Payload};
use crate::core::step_result::StepResult;
use crate::core::turn_context::TurnContext;
use crate::error::Reason;
use crate::pid::Pid;

const SYSTEM_PROMPT: &str = "Analyze this Rust source file. Summarize: purpose, key types/traits, \
    public API, internal patterns, dependencies. Be specific and technical.";

/// Receives a file name + content, calls the LLM to produce a summary,
/// and forwards the result to the coordinator process.
///
/// Lifecycle:
///   1. Receives a `User(Payload::Text(text))` message containing the
///      file name and content (either as JSON `{"file":"...","content":"..."}`
///      or plain text).
///   2. Suspends with an `LlmCall` effect request.
///   3. Receives the `Effect(result)` envelope.
///   4. Sends the extracted content to `coordinator_pid`.
///   5. Returns `Continue` (stays alive for the next file).
pub struct FileAnalyzerBehavior {
    pub coordinator_pid: Pid,
    pub(crate) waiting: bool,
}

impl FileAnalyzerBehavior {
    pub fn new(coordinator_pid: Pid) -> Self {
        Self {
            coordinator_pid,
            waiting: false,
        }
    }

    /// Build the user-facing prompt from incoming text.
    fn build_user_prompt(text: &str) -> String {
        // Try to parse as JSON {"file": "...", "content": "..."}.
        if let Ok(v) = serde_json::from_str::<serde_json::Value>(text) {
            let file = v.get("file").and_then(|f| f.as_str()).unwrap_or("unknown");
            let content = v.get("content").and_then(|c| c.as_str()).unwrap_or(text);
            return format!("File: {}\n\n{}", file, content);
        }
        text.to_string()
    }

    /// Build the LLM effect input payload.
    fn build_llm_input(&self, user_prompt: &str) -> serde_json::Value {
        serde_json::json!({
            "provider": "openai",
            "model": "gpt-4o-mini",
            "messages": [
                { "role": "system", "content": SYSTEM_PROMPT },
                { "role": "user",   "content": user_prompt }
            ]
        })
    }
}

impl StepBehavior for FileAnalyzerBehavior {
    fn init(&mut self, _checkpoint: Option<Vec<u8>>) -> StepResult {
        StepResult::Continue
    }

    fn handle(&mut self, msg: Envelope, ctx: &mut TurnContext) -> StepResult {
        match &msg.payload {
            // File text arrives — build LLM call and suspend.
            EnvelopePayload::User(Payload::Text(text)) if !self.waiting => {
                let prompt = Self::build_user_prompt(text);
                let input = self.build_llm_input(&prompt);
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
            module: "codeanalysis::analyzer".to_string(),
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

    fn make_analyzer() -> FileAnalyzerBehavior {
        FileAnalyzerBehavior::new(Pid::from_raw(99))
    }

    #[test]
    fn test_analyzer_suspends_on_file_text() {
        let mut analyzer = make_analyzer();
        analyzer.init(None);

        let self_pid = Pid::from_raw(1);
        let mut ctx = TurnContext::new(self_pid);

        let payload = serde_json::json!({
            "file": "src/lib.rs",
            "content": "pub fn hello() -> &'static str { \"world\" }"
        })
        .to_string();
        let msg = Envelope::text(self_pid, payload);

        let result = analyzer.handle(msg, &mut ctx);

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
            assert!(
                messages[1]["content"]
                    .as_str()
                    .unwrap()
                    .contains("src/lib.rs"),
                "user message should include file name"
            );
        }

        assert_eq!(ctx.intent_count(), 0);
    }

    #[test]
    fn test_analyzer_sends_summary_to_coordinator_and_continues() {
        let coordinator = Pid::from_raw(99);
        let mut analyzer = FileAnalyzerBehavior::new(coordinator);
        analyzer.waiting = true;

        let self_pid = Pid::from_raw(2);
        let mut ctx = TurnContext::new(self_pid);

        let effect_result = EffectResult::success(
            EffectId::new(),
            serde_json::json!({ "content": "This file defines the core library entry point." }),
        );
        let msg = Envelope::effect_result(self_pid, effect_result);

        let result = analyzer.handle(msg, &mut ctx);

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
                    assert_eq!(text, "This file defines the core library entry point.");
                } else {
                    panic!("expected User(Text), got {:?}", env.payload);
                }
            }
            other => panic!("expected SendMessage intent, got {:?}", other),
        }
    }
}
