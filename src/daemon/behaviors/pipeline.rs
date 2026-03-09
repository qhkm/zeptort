use crate::core::behavior::{BehaviorMeta, StepBehavior};
use crate::core::message::{Envelope, EnvelopePayload, Payload};
use crate::core::step_result::StepResult;
use crate::core::turn_context::TurnContext;
use crate::error::Reason;

/// Sequential pipeline agent behavior.
///
/// Receives a user text message, then forwards it through a
/// sequence of named steps. Each step is identified by a
/// registered process name. The pipeline sends the input to the
/// first step, waits for a result, then sends that result to the
/// next step, and so on until all steps have been executed.
pub struct PipelineAgent {
    name: String,
    steps: Vec<String>,
    current_step: usize,
    pending_input: Option<String>,
    pending_reply_to: Option<crate::pid::Pid>,
}

impl PipelineAgent {
    pub fn new(name: impl Into<String>, steps: Vec<String>) -> Self {
        Self {
            name: name.into(),
            steps,
            current_step: 0,
            pending_input: None,
            pending_reply_to: None,
        }
    }

    /// Send the current pending input to the step at
    /// `current_step` via named routing.
    fn send_to_current_step(&self, ctx: &mut TurnContext) {
        if let Some(ref input) = self.pending_input {
            if self.current_step < self.steps.len() {
                let step_name = self.steps[self.current_step].clone();
                ctx.send_named(step_name, input.clone());
            }
        }
    }
}

impl StepBehavior for PipelineAgent {
    fn init(&mut self, checkpoint: Option<Vec<u8>>) -> StepResult {
        if let Some(data) = checkpoint {
            if let Err(e) = self.restore(&data) {
                return StepResult::Fail(Reason::Custom(format!("restore failed: {e}")));
            }
        }
        StepResult::Continue
    }

    fn handle(&mut self, msg: Envelope, ctx: &mut TurnContext) -> StepResult {
        // Extract text from any user payload variant.
        let text = match &msg.payload {
            EnvelopePayload::User(Payload::Text(t)) => t.clone(),
            EnvelopePayload::User(Payload::Json(v)) => {
                if let Some(s) = v.as_str() {
                    s.to_string()
                } else {
                    v.to_string()
                }
            }
            EnvelopePayload::User(Payload::Bytes(b)) => String::from_utf8_lossy(b).to_string(),
            // Ignore signals and effect results
            _ => return StepResult::Continue,
        };

        // If no pending input, this is an initial trigger:
        // start the pipeline from step 0.
        if self.pending_input.is_none() {
            if self.steps.is_empty() {
                return StepResult::Continue;
            }

            self.current_step = 0;
            self.pending_input = Some(text);
            self.pending_reply_to = msg.from;
            self.send_to_current_step(ctx);
            StepResult::Wait
        } else if msg.from.is_some() {
            // Step result from the previously invoked stage.
            self.advance_pipeline(text, ctx)
        } else {
            // Ignore unrelated external messages while a pipeline
            // run is still in flight.
            StepResult::Wait
        }
    }

    fn terminate(&mut self, _reason: &Reason) {}

    fn snapshot(&self) -> Option<Vec<u8>> {
        let state = serde_json::json!({
          "current_step": self.current_step,
          "pending_input": self.pending_input,
          "pending_reply_to": self.pending_reply_to.map(|pid| pid.raw()),
        });
        serde_json::to_vec(&state).ok()
    }

    fn restore(&mut self, state: &[u8]) -> Result<(), String> {
        let value: serde_json::Value =
            serde_json::from_slice(state).map_err(|e| format!("JSON parse error: {e}"))?;

        self.current_step = value
            .get("current_step")
            .and_then(|v| v.as_u64())
            .unwrap_or(0) as usize;

        self.pending_input = value
            .get("pending_input")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string());
        self.pending_reply_to = value
            .get("pending_reply_to")
            .and_then(|v| v.as_u64())
            .map(crate::pid::Pid::from_raw);

        Ok(())
    }

    fn meta(&self) -> Option<BehaviorMeta> {
        Some(BehaviorMeta {
            module: format!("pipeline:{}", self.name),
            version: "1.0.0".to_string(),
        })
    }
}

impl PipelineAgent {
    /// Advance to the next step or complete the pipeline.
    fn advance_pipeline(&mut self, step_output: String, ctx: &mut TurnContext) -> StepResult {
        self.current_step += 1;
        self.pending_input = Some(step_output);

        if self.current_step >= self.steps.len() {
            if let Some(reply_to) = self.pending_reply_to.take() {
                ctx.send_text(reply_to, self.pending_input.clone().unwrap_or_default());
            }
            self.current_step = 0;
            self.pending_input = None;
            StepResult::Continue
        } else {
            self.send_to_current_step(ctx);
            StepResult::Wait
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::turn_context::TurnIntent;
    use crate::pid::Pid;

    fn make_pipeline() -> PipelineAgent {
        PipelineAgent::new(
            "test_pipeline",
            vec![
                "step_a".to_string(),
                "step_b".to_string(),
                "step_c".to_string(),
            ],
        )
    }

    #[test]
    fn test_pipeline_sends_to_first_step() {
        let mut pipeline = make_pipeline();
        pipeline.init(None);

        let pid = Pid::from_raw(1);
        let mut ctx = TurnContext::new(pid);
        let msg = Envelope::text(pid, "start input");

        let result = pipeline.handle(msg, &mut ctx);

        // Should return Wait (waiting for step_a result)
        assert!(
            matches!(result, StepResult::Wait),
            "expected Wait after sending to first step"
        );

        // Should have emitted a SendNamed intent to step_a
        let intents = ctx.take_intents();
        assert_eq!(intents.len(), 1);
        match &intents[0] {
            TurnIntent::SendNamed { name, payload } => {
                assert_eq!(name, "step_a");
                assert_eq!(payload, "start input");
            }
            other => panic!("expected SendNamed, got {:?}", other),
        }

        assert_eq!(pipeline.current_step, 0);
        assert_eq!(pipeline.pending_input.as_deref(), Some("start input"));
    }

    #[test]
    fn test_pipeline_snapshot_restore() {
        let mut pipeline = make_pipeline();
        pipeline.init(None);

        // Simulate being mid-pipeline
        pipeline.current_step = 1;
        pipeline.pending_input = Some("intermediate result".to_string());

        // Snapshot
        let snapshot = pipeline.snapshot().expect("snapshot should succeed");

        // Restore into a fresh pipeline
        let mut pipeline2 = make_pipeline();
        assert_eq!(pipeline2.current_step, 0);
        assert!(pipeline2.pending_input.is_none());

        pipeline2
            .restore(&snapshot)
            .expect("restore should succeed");
        assert_eq!(pipeline2.current_step, 1);
        assert_eq!(
            pipeline2.pending_input.as_deref(),
            Some("intermediate result")
        );
    }

    #[test]
    fn test_pipeline_meta() {
        let pipeline = make_pipeline();
        let meta = pipeline.meta().unwrap();
        assert_eq!(meta.module, "pipeline:test_pipeline");
        assert_eq!(meta.version, "1.0.0");
    }

    #[test]
    fn test_pipeline_empty_steps_done_immediately() {
        let mut pipeline = PipelineAgent::new("empty", vec![]);
        pipeline.init(None);

        let pid = Pid::from_raw(1);
        let mut ctx = TurnContext::new(pid);
        let msg = Envelope::text(pid, "hello");

        let result = pipeline.handle(msg, &mut ctx);
        assert!(
            matches!(result, StepResult::Continue),
            "empty pipeline should remain alive when no steps are configured"
        );
    }

    #[test]
    fn test_pipeline_advances_on_json_result() {
        let mut pipeline = make_pipeline();
        pipeline.init(None);

        let pid = Pid::from_raw(1);

        // Start pipeline
        let mut ctx = TurnContext::new(pid);
        let msg = Envelope::text(pid, "input");
        pipeline.handle(msg, &mut ctx);

        // Simulate step_a responding with JSON
        let mut ctx2 = TurnContext::new(pid);
        let step_result =
            Envelope::json(pid, serde_json::json!("step_a output")).with_from(Pid::from_raw(20));
        let result = pipeline.handle(step_result, &mut ctx2);

        // Should advance to step_b and Wait
        assert!(
            matches!(result, StepResult::Wait),
            "expected Wait after advancing to next step"
        );

        let intents = ctx2.take_intents();
        assert_eq!(intents.len(), 1);
        match &intents[0] {
            TurnIntent::SendNamed { name, payload } => {
                assert_eq!(name, "step_b");
                assert_eq!(payload, "step_a output");
            }
            other => panic!("expected SendNamed to step_b, got {:?}", other),
        }

        assert_eq!(pipeline.current_step, 1);
    }

    #[test]
    fn test_pipeline_completes_after_last_step() {
        let mut pipeline = PipelineAgent::new("short", vec!["only_step".to_string()]);
        pipeline.init(None);

        let pid = Pid::from_raw(1);

        // Start pipeline
        let mut ctx = TurnContext::new(pid);
        let msg = Envelope::text(pid, "go");
        pipeline.handle(msg, &mut ctx);

        // Simulate only_step responding
        let mut ctx2 = TurnContext::new(pid);
        let step_result =
            Envelope::json(pid, serde_json::json!("final output")).with_from(Pid::from_raw(30));
        let result = pipeline.handle(step_result, &mut ctx2);

        assert!(
            matches!(result, StepResult::Continue),
            "pipeline should reset after the last step completes"
        );
        assert_eq!(pipeline.current_step, 0);
        assert!(pipeline.pending_input.is_none());
    }

    #[test]
    fn test_pipeline_init_with_checkpoint() {
        let state = serde_json::json!({
          "current_step": 2,
          "pending_input": "restored input",
        });
        let checkpoint = serde_json::to_vec(&state).unwrap();

        let mut pipeline = make_pipeline();
        let result = pipeline.init(Some(checkpoint));

        assert!(matches!(result, StepResult::Continue));
        assert_eq!(pipeline.current_step, 2);
        assert_eq!(pipeline.pending_input.as_deref(), Some("restored input"));
    }
}
