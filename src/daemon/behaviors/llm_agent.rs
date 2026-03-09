use crate::core::behavior::{BehaviorMeta, StepBehavior};
use crate::core::effect::{EffectKind, EffectRequest, EffectResult, EffectStatus};
use crate::core::message::{Envelope, EnvelopePayload, Payload};
use crate::core::step_result::StepResult;
use crate::core::turn_context::TurnContext;
use crate::error::Reason;

/// Multi-turn LLM agent behavior.
///
/// On receiving a user text message, builds a messages array
/// (system prompt + conversation history + new user message),
/// emits an LlmCall effect request, and suspends.
///
/// On receiving an effect result (Succeeded), extracts the
/// content from the output and appends it to conversation
/// history as an assistant message.
pub struct LlmAgent {
    name: String,
    provider: String,
    model: String,
    system_prompt: String,
    tools: Vec<String>,
    history: Vec<serde_json::Value>,
    pending_user_text: Option<String>,
    pending_reply_to: Option<crate::pid::Pid>,
}

impl LlmAgent {
    pub fn new(
        name: impl Into<String>,
        provider: impl Into<String>,
        model: impl Into<String>,
        system_prompt: impl Into<String>,
        tools: Vec<String>,
    ) -> Self {
        Self {
            name: name.into(),
            provider: provider.into(),
            model: model.into(),
            system_prompt: system_prompt.into(),
            tools,
            history: Vec::new(),
            pending_user_text: None,
            pending_reply_to: None,
        }
    }

    /// Build the full messages array for the LLM call.
    fn build_messages(&self, user_text: &str) -> Vec<serde_json::Value> {
        let mut messages = Vec::with_capacity(1 + self.history.len() + 1);

        // System prompt
        messages.push(serde_json::json!({
          "role": "system",
          "content": self.system_prompt,
        }));

        // Conversation history
        messages.extend(self.history.iter().cloned());

        // New user message
        messages.push(serde_json::json!({
          "role": "user",
          "content": user_text,
        }));

        messages
    }

    /// Build the effect request input payload.
    fn build_llm_input(&self, messages: Vec<serde_json::Value>) -> serde_json::Value {
        let mut input = serde_json::json!({
          "provider": self.provider,
          "model": self.model,
          "messages": messages,
        });

        if !self.tools.is_empty() {
            input["tools"] = serde_json::Value::Array(
                self.tools
                    .iter()
                    .map(|t| serde_json::Value::String(t.clone()))
                    .collect(),
            );
        }

        input
    }

    /// Handle a successful effect result: commit the pending
    /// user message and assistant response to history.
    fn handle_effect_success(
        &mut self,
        result: &EffectResult,
        ctx: &mut TurnContext,
    ) -> StepResult {
        // Push the pending user message to history now that we
        // have a successful response.
        if let Some(user_text) = self.pending_user_text.take() {
            self.history.push(serde_json::json!({
              "role": "user",
              "content": user_text,
            }));
        }

        if let Some(ref output) = result.output {
            // Extract content from the output. The LLM effect
            // executor is expected to return either a string or
            // an object with a "content" field.
            let content = if let Some(s) = output.as_str() {
                s.to_string()
            } else if let Some(s) = output.get("content").and_then(|v| v.as_str()) {
                s.to_string()
            } else {
                output.to_string()
            };

            self.history.push(serde_json::json!({
              "role": "assistant",
              "content": content,
            }));

            if let Some(reply_to) = self.pending_reply_to.take() {
                ctx.send_text(reply_to, content);
            }
        } else {
            self.pending_reply_to = None;
        }

        StepResult::Continue
    }
}

impl StepBehavior for LlmAgent {
    fn init(&mut self, checkpoint: Option<Vec<u8>>) -> StepResult {
        if let Some(data) = checkpoint {
            if let Err(e) = self.restore(&data) {
                return StepResult::Fail(Reason::Custom(format!("restore failed: {e}")));
            }
        }
        StepResult::Continue
    }

    fn handle(&mut self, msg: Envelope, _ctx: &mut TurnContext) -> StepResult {
        match &msg.payload {
            // User text message -> build LLM call and suspend
            EnvelopePayload::User(Payload::Text(text)) => {
                let user_text = text.clone();

                // Store pending user text; do NOT push to history yet
                // to avoid duplication (build_messages appends it).
                self.pending_user_text = Some(user_text.clone());
                self.pending_reply_to = msg.from;

                let messages = self.build_messages(&user_text);
                let input = self.build_llm_input(messages);
                let req = EffectRequest::new(EffectKind::LlmCall, input);

                StepResult::Suspend(req)
            }

            // Effect result -> process LLM response
            EnvelopePayload::Effect(result) => match result.status {
                EffectStatus::Succeeded => self.handle_effect_success(result, _ctx),
                EffectStatus::Failed => {
                    self.pending_reply_to = None;
                    let err_msg = result.error.as_deref().unwrap_or("unknown error");
                    StepResult::Fail(Reason::Custom(format!("LLM call failed: {err_msg}")))
                }
                _ => StepResult::Continue,
            },

            // Other payload types -> ignore
            _ => StepResult::Continue,
        }
    }

    fn terminate(&mut self, _reason: &Reason) {}

    fn snapshot(&self) -> Option<Vec<u8>> {
        let state = serde_json::json!({
          "history": self.history,
          "pending_user_text": self.pending_user_text,
          "pending_reply_to": self.pending_reply_to.map(|pid| pid.raw()),
        });
        serde_json::to_vec(&state).ok()
    }

    fn restore(&mut self, state: &[u8]) -> Result<(), String> {
        let value: serde_json::Value =
            serde_json::from_slice(state).map_err(|e| format!("JSON parse error: {e}"))?;

        if let Some(history) = value.get("history") {
            self.history = history.as_array().cloned().unwrap_or_default();
            self.pending_user_text = value
                .get("pending_user_text")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string());
            self.pending_reply_to = value
                .get("pending_reply_to")
                .and_then(|v| v.as_u64())
                .map(crate::pid::Pid::from_raw);
            Ok(())
        } else {
            Err("missing 'history' key in snapshot".into())
        }
    }

    fn meta(&self) -> Option<BehaviorMeta> {
        Some(BehaviorMeta {
            module: format!("llm_agent:{}", self.name),
            version: "1.0.0".to_string(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::effect::{EffectId, EffectKind};
    use crate::pid::Pid;

    fn make_agent() -> LlmAgent {
        LlmAgent::new(
            "researcher",
            "anthropic",
            "claude-sonnet-4",
            "You are a research assistant.",
            vec!["web_fetch".to_string()],
        )
    }

    #[test]
    fn test_llm_agent_init() {
        let mut agent = make_agent();
        let result = agent.init(None);
        assert!(matches!(result, StepResult::Continue));
        assert!(agent.history.is_empty());
    }

    #[test]
    fn test_llm_agent_requests_llm_on_user_message() {
        let mut agent = make_agent();
        agent.init(None);

        let pid = Pid::from_raw(1);
        let mut ctx = TurnContext::new(pid);
        let msg = Envelope::text(pid, "What is Rust?");

        let result = agent.handle(msg, &mut ctx);
        assert!(
            matches!(result, StepResult::Suspend(ref req) if req.kind == EffectKind::LlmCall),
            "expected Suspend with LlmCall effect"
        );

        // Verify the effect request input has the right structure
        if let StepResult::Suspend(req) = result {
            assert_eq!(req.kind, EffectKind::LlmCall);
            let input = &req.input;
            assert_eq!(input["provider"], "anthropic");
            assert_eq!(input["model"], "claude-sonnet-4");
            let messages = input["messages"].as_array().unwrap();
            // system (1) + user (1) = 2
            assert_eq!(messages.len(), 2);
            assert_eq!(messages[0]["role"], "system");
            assert_eq!(messages[1]["role"], "user");
            assert_eq!(messages[1]["content"], "What is Rust?");
            // Tools should be included
            assert!(input.get("tools").is_some());
        }

        // History should be empty; user message is pending
        assert!(agent.history.is_empty());
        assert_eq!(agent.pending_user_text.as_deref(), Some("What is Rust?"));
    }

    #[test]
    fn test_llm_agent_handles_effect_result() {
        let mut agent = make_agent();
        agent.init(None);

        // First, send a user message to set up pending text
        let pid = Pid::from_raw(1);
        let mut ctx = TurnContext::new(pid);
        let msg = Envelope::text(pid, "Hello");
        let _ = agent.handle(msg, &mut ctx);

        // History should be empty; user message is pending
        assert!(agent.history.is_empty());
        assert_eq!(agent.pending_user_text.as_deref(), Some("Hello"));

        // Now simulate effect result with LLM response
        let effect_result = EffectResult::success(
            EffectId::new(),
            serde_json::json!({
              "content": "Hello! How can I help you?"
            }),
        );
        let effect_msg = Envelope::effect_result(pid, effect_result);
        let mut ctx2 = TurnContext::new(pid);
        let result = agent.handle(effect_msg, &mut ctx2);

        assert!(matches!(result, StepResult::Continue));

        // History should have user + assistant (committed together)
        assert_eq!(agent.history.len(), 2);
        assert_eq!(agent.history[0]["role"], "user");
        assert_eq!(agent.history[0]["content"], "Hello");
        assert_eq!(agent.history[1]["role"], "assistant");
        assert_eq!(agent.history[1]["content"], "Hello! How can I help you?");
        // Pending user text should be consumed
        assert!(agent.pending_user_text.is_none());
    }

    #[test]
    fn test_llm_agent_meta() {
        let agent = make_agent();
        let meta = agent.meta().unwrap();
        assert_eq!(meta.module, "llm_agent:researcher");
        assert_eq!(meta.version, "1.0.0");
    }

    #[test]
    fn test_llm_agent_snapshot_restore() {
        let mut agent = make_agent();
        agent.init(None);

        // Add some history
        agent.history.push(serde_json::json!({
          "role": "user",
          "content": "What is Rust?"
        }));
        agent.history.push(serde_json::json!({
          "role": "assistant",
          "content": "Rust is a systems programming language."
        }));

        // Snapshot
        let snapshot = agent.snapshot().expect("snapshot should succeed");

        // Create a new agent and restore
        let mut agent2 = make_agent();
        assert!(agent2.history.is_empty());

        agent2.restore(&snapshot).expect("restore should succeed");
        assert_eq!(agent2.history.len(), 2);
        assert_eq!(agent2.history[0]["role"], "user");
        assert_eq!(agent2.history[0]["content"], "What is Rust?");
        assert_eq!(agent2.history[1]["role"], "assistant");
        assert_eq!(
            agent2.history[1]["content"],
            "Rust is a systems programming language."
        );
    }
}
