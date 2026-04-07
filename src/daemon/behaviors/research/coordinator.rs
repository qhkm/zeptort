use crate::core::behavior::{BehaviorMeta, StepBehavior};
use crate::core::effect::{EffectKind, EffectRequest, EffectStatus};
use crate::core::message::{Envelope, EnvelopePayload, Payload, Signal};
use crate::core::step_result::StepResult;
use crate::core::turn_context::TurnContext;
use crate::error::Reason;
use crate::pid::Pid;

/// State machine phases for the coordinator.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CoordinatorState {
    Init,
    Decomposing,
    WaitingWorkers,
    Aggregating,
    Done,
}

/// Orchestrates a research pipeline: decomposes a topic into subtasks,
/// dispatches them to worker processes, collects results, and forwards
/// the aggregated sections to an aggregator process.
///
/// State machine: Init -> Decomposing -> WaitingWorkers -> Aggregating -> Done
pub struct CoordinatorBehavior {
    pub worker_pids: Vec<Pid>,
    pub aggregator_pid: Pid,
    pub provider: String,
    pub state: CoordinatorState,
    pub topic: String,
    pub results: Vec<String>,
    pub results_collected: usize,
    pub workers_expected: usize,
}

impl CoordinatorBehavior {
    pub fn new(worker_pids: Vec<Pid>, aggregator_pid: Pid, provider: impl Into<String>) -> Self {
        let workers_expected = worker_pids.len();
        Self {
            worker_pids,
            aggregator_pid,
            provider: provider.into(),
            state: CoordinatorState::Init,
            topic: String::new(),
            results: Vec::new(),
            results_collected: 0,
            workers_expected,
        }
    }

    /// Select model based on provider name.
    fn model(&self) -> &str {
        match self.provider.as_str() {
            "anthropic" => "claude-sonnet-4-20250514",
            _ => "gpt-4o-mini",
        }
    }

    /// Build the LLM effect input for decomposing a topic into subtasks.
    fn build_llm_input(&self, topic: &str) -> serde_json::Value {
        serde_json::json!({
            "provider": self.provider,
            "model": self.model(),
            "system": "Decompose into exactly 4 subtasks, return JSON array only",
            "messages": [
                {
                    "role": "user",
                    "content": topic
                }
            ]
        })
    }

    /// Parse subtasks from LLM output. Tries JSON array first, then
    /// markdown code block extraction, then falls back to generating
    /// default subtasks from the topic.
    fn parse_subtasks(&self, content: &str) -> Vec<String> {
        // Try direct JSON array parse.
        if let Ok(arr) = serde_json::from_str::<Vec<String>>(content) {
            if !arr.is_empty() {
                return arr;
            }
        }

        // Try parsing as a JSON Value array (handles mixed types).
        if let Ok(serde_json::Value::Array(arr)) =
            serde_json::from_str::<serde_json::Value>(content)
        {
            let strings: Vec<String> = arr
                .iter()
                .filter_map(|v| v.as_str().map(|s| s.to_string()))
                .collect();
            if !strings.is_empty() {
                return strings;
            }
        }

        // Try extracting from markdown code block.
        if let Some(start) = content.find("```") {
            let after_start = &content[start + 3..];
            // Skip optional language tag on the same line.
            let json_start = after_start.find('\n').map(|i| i + 1).unwrap_or(0);
            let inner = &after_start[json_start..];
            if let Some(end) = inner.find("```") {
                let block = inner[..end].trim();
                if let Ok(arr) = serde_json::from_str::<Vec<String>>(block) {
                    if !arr.is_empty() {
                        return arr;
                    }
                }
            }
        }

        // Fallback: generate 4 default subtasks from the topic.
        vec![
            format!("Research background and history of {}", self.topic),
            format!("Research current state of {}", self.topic),
            format!("Research key challenges in {}", self.topic),
            format!("Research future directions for {}", self.topic),
        ]
    }

    /// Dispatch subtasks to worker processes. Zips worker_pids with
    /// subtasks and sends one text per worker via ctx.send_text.
    fn dispatch_subtasks(&self, subtasks: &[String], ctx: &mut TurnContext) {
        for (pid, subtask) in self.worker_pids.iter().zip(subtasks.iter()) {
            ctx.send_text(*pid, subtask.clone());
        }
    }

    /// Send collected results to the aggregator process as a JSON
    /// object with a "sections" array.
    fn send_to_aggregator(&self, ctx: &mut TurnContext) {
        let payload = serde_json::json!({ "sections": self.results });
        ctx.send_text(self.aggregator_pid, payload.to_string());
    }
}

impl StepBehavior for CoordinatorBehavior {
    fn init(&mut self, _checkpoint: Option<Vec<u8>>) -> StepResult {
        StepResult::Continue
    }

    fn handle(&mut self, msg: Envelope, ctx: &mut TurnContext) -> StepResult {
        // Catch-all for failed effects in any state.
        if let EnvelopePayload::Effect(ref result) = msg.payload {
            if result.status == EffectStatus::Failed {
                let error = result
                    .error
                    .clone()
                    .unwrap_or_else(|| "effect failed".to_string());
                tracing::warn!("coordinator effect failed: {}", error);
                self.state = CoordinatorState::Done;
                return StepResult::Done(Reason::Custom(error));
            }
        }

        match self.state {
            CoordinatorState::Init => match &msg.payload {
                EnvelopePayload::User(Payload::Text(text)) => {
                    // Try to parse as setup JSON.
                    if let Ok(val) = serde_json::from_str::<serde_json::Value>(text) {
                        if val.get("type").and_then(|t| t.as_str()) == Some("setup") {
                            // Extract worker_pids.
                            if let Some(pids) = val.get("worker_pids").and_then(|v| v.as_array()) {
                                self.worker_pids = pids
                                    .iter()
                                    .filter_map(|v| v.as_u64())
                                    .map(Pid::from_raw)
                                    .collect();
                                self.workers_expected = self.worker_pids.len();
                            }
                            // Extract aggregator_pid.
                            if let Some(agg) = val.get("aggregator_pid").and_then(|v| v.as_u64()) {
                                self.aggregator_pid = Pid::from_raw(agg);
                            }
                            return StepResult::Continue;
                        }
                    }

                    // Not a setup message — treat as topic.
                    self.topic = text.clone();
                    self.state = CoordinatorState::Decomposing;
                    let input = self.build_llm_input(text);
                    StepResult::Suspend(EffectRequest::new(EffectKind::LlmCall, input))
                }
                _ => StepResult::Continue,
            },

            CoordinatorState::Decomposing => match &msg.payload {
                EnvelopePayload::Effect(result)
                    if result.status == crate::core::effect::EffectStatus::Succeeded =>
                {
                    // Extract content string from result output.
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

                    let subtasks = self.parse_subtasks(&content);
                    self.dispatch_subtasks(&subtasks, ctx);
                    self.state = CoordinatorState::WaitingWorkers;
                    StepResult::Continue
                }
                _ => StepResult::Continue,
            },

            CoordinatorState::WaitingWorkers => match &msg.payload {
                EnvelopePayload::User(Payload::Text(text)) => {
                    self.results.push(text.clone());
                    self.results_collected += 1;

                    if self.results_collected >= self.workers_expected {
                        self.state = CoordinatorState::Aggregating;
                        self.send_to_aggregator(ctx);
                    }
                    StepResult::Continue
                }
                EnvelopePayload::Signal(Signal::ExitLinked(_pid, _reason)) => {
                    self.workers_expected = self.workers_expected.saturating_sub(1);

                    if self.results_collected >= self.workers_expected
                        && self.results_collected >= 2
                    {
                        self.state = CoordinatorState::Aggregating;
                        self.send_to_aggregator(ctx);
                    } else if self.workers_expected < 2 {
                        self.state = CoordinatorState::Done;
                        return StepResult::Done(Reason::Custom(
                            "insufficient results".to_string(),
                        ));
                    }
                    StepResult::Continue
                }
                _ => StepResult::Continue,
            },

            CoordinatorState::Aggregating => match &msg.payload {
                EnvelopePayload::User(Payload::Text(text)) => {
                    tracing::warn!(
                        "coordinator received aggregator report ({} bytes)",
                        text.len()
                    );
                    self.state = CoordinatorState::Done;
                    StepResult::Done(Reason::Normal)
                }
                _ => StepResult::Continue,
            },

            CoordinatorState::Done => StepResult::Continue,
        }
    }

    fn terminate(&mut self, _reason: &Reason) {}

    fn snapshot(&self) -> Option<Vec<u8>> {
        let snap = serde_json::json!({
            "results": self.results,
            "results_collected": self.results_collected,
            "workers_expected": self.workers_expected,
            "topic": self.topic,
        });
        serde_json::to_vec(&snap).ok()
    }

    fn restore(&mut self, state: &[u8]) -> Result<(), String> {
        let val: serde_json::Value = serde_json::from_slice(state).map_err(|e| e.to_string())?;
        if let Some(arr) = val.get("results").and_then(|v| v.as_array()) {
            self.results = arr
                .iter()
                .filter_map(|v| v.as_str().map(|s| s.to_string()))
                .collect();
        }
        if let Some(n) = val.get("results_collected").and_then(|v| v.as_u64()) {
            self.results_collected = n as usize;
        }
        if let Some(n) = val.get("workers_expected").and_then(|v| v.as_u64()) {
            self.workers_expected = n as usize;
        }
        if let Some(s) = val.get("topic").and_then(|v| v.as_str()) {
            self.topic = s.to_string();
        }
        self.state = CoordinatorState::WaitingWorkers;
        Ok(())
    }

    fn meta(&self) -> Option<BehaviorMeta> {
        Some(BehaviorMeta {
            module: "research::coordinator".to_string(),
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

    fn make_coordinator() -> CoordinatorBehavior {
        let worker_pids = vec![
            Pid::from_raw(10),
            Pid::from_raw(11),
            Pid::from_raw(12),
            Pid::from_raw(13),
        ];
        let aggregator_pid = Pid::from_raw(20);
        CoordinatorBehavior::new(worker_pids, aggregator_pid, "openai")
    }

    #[test]
    fn test_coordinator_handles_setup_then_decomposes() {
        let mut coord = make_coordinator();
        coord.init(None);

        let self_pid = Pid::from_raw(1);
        let mut ctx = TurnContext::new(self_pid);

        // Send setup JSON.
        let setup_json = serde_json::json!({
            "type": "setup",
            "worker_pids": [30, 31, 32, 33],
            "aggregator_pid": 40
        })
        .to_string();

        let msg = Envelope::text(self_pid, &setup_json);
        let result = coord.handle(msg, &mut ctx);
        assert!(
            matches!(result, StepResult::Continue),
            "expected Continue for setup, got {:?}",
            result
        );
        assert_eq!(coord.worker_pids.len(), 4);
        assert_eq!(coord.aggregator_pid, Pid::from_raw(40));

        // Now send the topic — should transition to Decomposing and suspend.
        let topic_msg = Envelope::text(self_pid, "Quantum computing applications");
        let result = coord.handle(topic_msg, &mut ctx);
        assert!(
            matches!(result, StepResult::Suspend(ref req) if req.kind == EffectKind::LlmCall),
            "expected Suspend with LlmCall, got {:?}",
            result
        );
        assert_eq!(coord.state, CoordinatorState::Decomposing);
        assert_eq!(coord.topic, "Quantum computing applications");
    }

    #[test]
    fn test_coordinator_dispatches_subtasks() {
        let mut coord = make_coordinator();
        coord.state = CoordinatorState::Decomposing;
        coord.topic = "Rust programming".to_string();

        let self_pid = Pid::from_raw(1);
        let mut ctx = TurnContext::new(self_pid);

        // Deliver effect result with JSON array of subtasks.
        let subtasks_json = serde_json::json!([
            "History of Rust",
            "Ownership model",
            "Async runtime",
            "Ecosystem and tooling"
        ]);
        let effect_result = EffectResult::success(
            EffectId::new(),
            serde_json::json!({ "content": subtasks_json.to_string() }),
        );
        let msg = Envelope::effect_result(self_pid, effect_result);
        let result = coord.handle(msg, &mut ctx);

        assert!(
            matches!(result, StepResult::Continue),
            "expected Continue after dispatching, got {:?}",
            result
        );
        assert_eq!(coord.state, CoordinatorState::WaitingWorkers);

        // Should have emitted 4 send intents (one per worker).
        assert_eq!(ctx.intent_count(), 4);
        let intents = ctx.take_intents();
        for intent in &intents {
            assert!(
                matches!(intent, TurnIntent::SendMessage(_)),
                "expected SendMessage, got {:?}",
                intent
            );
        }
    }

    #[test]
    fn test_coordinator_collects_results_and_aggregates() {
        let mut coord = make_coordinator();
        coord.state = CoordinatorState::WaitingWorkers;
        coord.topic = "Rust programming".to_string();

        let self_pid = Pid::from_raw(1);
        let mut ctx = TurnContext::new(self_pid);

        // Send 4 worker results.
        for i in 0u64..4 {
            let worker_pid = Pid::from_raw(10 + i);
            let msg =
                Envelope::text(self_pid, format!("Result from worker {}", i)).with_from(worker_pid);
            let result = coord.handle(msg, &mut ctx);
            assert!(
                matches!(result, StepResult::Continue),
                "expected Continue, got {:?}",
                result
            );
        }

        // After 4th result, state should be Aggregating.
        assert_eq!(coord.state, CoordinatorState::Aggregating);
        assert_eq!(coord.results_collected, 4);
        assert_eq!(coord.results.len(), 4);

        // Should have emitted at least 1 intent (send to aggregator).
        assert!(
            ctx.intent_count() > 0,
            "expected intents for aggregator send"
        );
    }

    #[test]
    fn test_coordinator_handles_worker_crash() {
        let mut coord = make_coordinator();
        coord.state = CoordinatorState::WaitingWorkers;
        coord.topic = "Rust programming".to_string();
        coord.results_collected = 2;
        coord.results = vec!["result1".to_string(), "result2".to_string()];

        let self_pid = Pid::from_raw(1);
        let mut ctx = TurnContext::new(self_pid);

        // Send ExitLinked signal (worker crash).
        let crashed_pid = Pid::from_raw(12);
        let signal = Signal::ExitLinked(crashed_pid, Reason::Custom("crashed".to_string()));
        let msg = Envelope::signal(self_pid, signal);

        let result = coord.handle(msg, &mut ctx);
        assert!(
            matches!(result, StepResult::Continue),
            "expected Continue, got {:?}",
            result
        );

        // workers_expected should be decremented.
        assert_eq!(coord.workers_expected, 3);
    }

    #[test]
    fn test_coordinator_fallback_on_malformed_json() {
        let mut coord = make_coordinator();
        coord.state = CoordinatorState::Decomposing;
        coord.topic = "Quantum computing".to_string();

        let self_pid = Pid::from_raw(1);
        let mut ctx = TurnContext::new(self_pid);

        // Deliver effect result with non-JSON content.
        let effect_result = EffectResult::success(
            EffectId::new(),
            serde_json::json!({
                "content": "Here are some subtasks that I think would be useful for research."
            }),
        );
        let msg = Envelope::effect_result(self_pid, effect_result);
        let result = coord.handle(msg, &mut ctx);

        assert!(
            matches!(result, StepResult::Continue),
            "expected Continue after fallback dispatch, got {:?}",
            result
        );
        assert_eq!(coord.state, CoordinatorState::WaitingWorkers);

        // Should still dispatch 4 default subtasks.
        assert_eq!(ctx.intent_count(), 4);
        let intents = ctx.take_intents();
        for intent in &intents {
            match intent {
                TurnIntent::SendMessage(env) => {
                    if let EnvelopePayload::User(Payload::Text(text)) = &env.payload {
                        assert!(
                            text.contains("Quantum computing"),
                            "fallback subtask should reference topic, got: {}",
                            text
                        );
                    } else {
                        panic!("expected text payload in fallback subtask");
                    }
                }
                other => panic!("expected SendMessage, got {:?}", other),
            }
        }
    }
}
