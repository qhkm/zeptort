use crate::core::behavior::{BehaviorMeta, StepBehavior};
use crate::core::effect::{EffectKind, EffectRequest, EffectStatus};
use crate::core::message::{Envelope, EnvelopePayload, Payload};
use crate::core::step_result::StepResult;
use crate::core::turn_context::TurnContext;
use crate::error::Reason;
use crate::pid::Pid;

/// State machine for EscalatorBehavior.
///
/// ```text
/// Idle → WaitingSummary → WaitingApproval
///   ↑                          |
///   +———— (returns to Idle) ←——+
/// ```
enum EscalatorState {
    Idle,
    WaitingSummary,
    WaitingApproval,
}

/// Stateful behavior that escalates a critical ticket for human approval.
///
/// Lifecycle:
///   1. Receives a `User(Payload::Text(text))` message.
///   2. Suspends with an `LlmCall` effect to generate a concise summary.
///   3. Receives the LLM `Effect(result)` — extracts summary, transitions to
///      WaitingApproval, suspends with a `HumanApproval` effect.
///   4. Receives the approval `Effect(result)` delivered directly by the reactor:
///      - Succeeded + `output.approved = true`  → sends "approved" JSON to coordinator.
///      - Succeeded + `output.approved = false` → sends "denied" JSON to coordinator.
///      - Failed (timeout, etc.)               → sends "denied" JSON with error reason.
///   5. Returns `Continue` (stays alive for the next critical ticket).
///
/// NOTE: The reactor does NOT deliver `Deferred` to the process mailbox for
/// `HumanApproval`. The process simply parks in `WaitingApproval` until the
/// reactor delivers `Succeeded` or `Failed`.
pub struct EscalatorBehavior {
    coordinator_pid: Pid,
    state: EscalatorState,
    ticket_text: String,
    summary: String,
}

impl EscalatorBehavior {
    pub fn new(coordinator_pid: Pid) -> Self {
        Self {
            coordinator_pid,
            state: EscalatorState::Idle,
            ticket_text: String::new(),
            summary: String::new(),
        }
    }
}

impl StepBehavior for EscalatorBehavior {
    fn init(&mut self, _cp: Option<Vec<u8>>) -> StepResult {
        StepResult::Continue
    }

    fn handle(&mut self, msg: Envelope, ctx: &mut TurnContext) -> StepResult {
        match (&self.state, &msg.payload) {
            // Receive critical ticket — call LLM for escalation summary.
            (EscalatorState::Idle, EnvelopePayload::User(Payload::Text(text))) => {
                self.ticket_text = text.to_string();
                self.state = EscalatorState::WaitingSummary;
                let input = serde_json::json!({
                    "provider": "openai",
                    "model": "gpt-4o-mini",
                    "messages": [
                        {
                            "role": "system",
                            "content": "Summarize why this ticket is critical and needs immediate human attention. Be concise (2-3 sentences)."
                        },
                        {
                            "role": "user",
                            "content": text.as_str()
                        }
                    ]
                });
                StepResult::Suspend(EffectRequest::new(EffectKind::LlmCall, input))
            }

            // LLM summary received — request human approval. Ignore Streaming chunks.
            (EscalatorState::WaitingSummary, EnvelopePayload::Effect(result))
                if result.status == EffectStatus::Succeeded =>
            {
                self.summary = result
                    .output
                    .as_ref()
                    .and_then(|v| {
                        v.get("content")
                            .and_then(|c| c.as_str())
                            .or_else(|| v.as_str())
                    })
                    .unwrap_or("Critical ticket requires attention")
                    .to_string();
                self.state = EscalatorState::WaitingApproval;
                let input = serde_json::json!({
                    "description": format!(
                        "CRITICAL TICKET: {}\n\nSummary: {}",
                        self.ticket_text, self.summary
                    ),
                });
                StepResult::Suspend(EffectRequest::new(EffectKind::HumanApproval, input))
            }

            // Approval result delivered directly by reactor (no Deferred step).
            //   "approve" → Succeeded with output.approved = true
            //   "deny"    → Succeeded with output.approved = false + output.reason
            //   timeout   → Failed with error "approval timed out"
            (EscalatorState::WaitingApproval, EnvelopePayload::Effect(result)) => {
                let approved = result.status == EffectStatus::Succeeded
                    && result
                        .output
                        .as_ref()
                        .and_then(|v| v.get("approved"))
                        .and_then(|v| v.as_bool())
                        .unwrap_or(false);

                if approved {
                    ctx.send_text(
                        self.coordinator_pid,
                        serde_json::json!({
                            "status": "approved",
                            "ticket": self.ticket_text,
                            "summary": self.summary,
                        })
                        .to_string(),
                    );
                } else {
                    let reason = result
                        .error
                        .as_deref()
                        .or_else(|| {
                            result
                                .output
                                .as_ref()
                                .and_then(|v| v.get("reason"))
                                .and_then(|v| v.as_str())
                        })
                        .unwrap_or("denied or timed out");
                    ctx.send_text(
                        self.coordinator_pid,
                        serde_json::json!({
                            "status": "denied",
                            "ticket": self.ticket_text,
                            "reason": reason,
                        })
                        .to_string(),
                    );
                }

                self.state = EscalatorState::Idle;
                StepResult::Continue // stay alive for next critical ticket
            }

            // All other messages are ignored.
            _ => StepResult::Continue,
        }
    }

    fn terminate(&mut self, _reason: &Reason) {}

    fn meta(&self) -> Option<BehaviorMeta> {
        Some(BehaviorMeta {
            module: "triage::escalator".to_string(),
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

    fn make_escalator() -> EscalatorBehavior {
        EscalatorBehavior::new(Pid::from_raw(99))
    }

    /// Sending a ticket text from Idle should immediately suspend with an LlmCall.
    #[test]
    fn test_escalator_suspends_on_llm_call() {
        let mut esc = make_escalator();
        esc.init(None);

        let self_pid = Pid::from_raw(1);
        let mut ctx = TurnContext::new(self_pid);
        let msg = Envelope::text(
            self_pid,
            "Production database is down and all users are locked out",
        );

        let result = esc.handle(msg, &mut ctx);

        assert!(
            matches!(result, StepResult::Suspend(ref req) if req.kind == EffectKind::LlmCall),
            "expected Suspend(LlmCall), got {:?}",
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
            assert_eq!(
                messages[1]["content"],
                "Production database is down and all users are locked out"
            );
        }

        assert_eq!(ctx.intent_count(), 0);
    }

    /// When in WaitingSummary and an LLM result arrives, the behavior should
    /// suspend with a HumanApproval effect.
    #[test]
    fn test_escalator_suspends_on_approval() {
        let mut esc = make_escalator();
        esc.ticket_text = "Production database is down".to_string();
        esc.state = EscalatorState::WaitingSummary;

        let self_pid = Pid::from_raw(2);
        let mut ctx = TurnContext::new(self_pid);

        let summary = "The database outage is affecting all users and causing complete service unavailability. Immediate intervention is required.";
        let effect_result =
            EffectResult::success(EffectId::new(), serde_json::json!({ "content": summary }));
        let msg = Envelope::effect_result(self_pid, effect_result);

        let result = esc.handle(msg, &mut ctx);

        assert!(
            matches!(result, StepResult::Suspend(ref req) if req.kind == EffectKind::HumanApproval),
            "expected Suspend(HumanApproval), got {:?}",
            result
        );

        if let StepResult::Suspend(req) = result {
            let desc = req.input["description"].as_str().unwrap();
            assert!(
                desc.contains("CRITICAL TICKET:"),
                "missing 'CRITICAL TICKET:' prefix"
            );
            assert!(
                desc.contains("Production database is down"),
                "missing ticket text"
            );
            assert!(desc.contains(summary), "missing summary");
        }

        assert_eq!(ctx.intent_count(), 0);
    }

    /// When the reactor resolves the approval as approved, the behavior should
    /// send an "approved" JSON payload to the coordinator and return Continue.
    #[test]
    fn test_escalator_approved_sends_to_coordinator() {
        let coordinator = Pid::from_raw(99);
        let mut esc = EscalatorBehavior::new(coordinator);
        esc.ticket_text = "Production database is down".to_string();
        esc.summary = "This is critical — all users locked out.".to_string();
        esc.state = EscalatorState::WaitingApproval;

        let self_pid = Pid::from_raw(3);
        let mut ctx = TurnContext::new(self_pid);

        let effect_result = EffectResult {
            effect_id: EffectId::new(),
            status: EffectStatus::Succeeded,
            output: Some(serde_json::json!({ "approved": true })),
            error: None,
        };
        let msg = Envelope::effect_result(self_pid, effect_result);

        let result = esc.handle(msg, &mut ctx);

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
                    let v: serde_json::Value = serde_json::from_str(text).unwrap();
                    assert_eq!(v["status"], "approved");
                    assert_eq!(v["ticket"], "Production database is down");
                } else {
                    panic!("expected User(Text), got {:?}", env.payload);
                }
            }
            other => panic!("expected SendMessage intent, got {:?}", other),
        }
    }

    /// When the reactor resolves the approval as denied, the behavior should
    /// send a "denied" JSON payload to the coordinator and return Continue.
    #[test]
    fn test_escalator_denied_sends_to_coordinator() {
        let coordinator = Pid::from_raw(99);
        let mut esc = EscalatorBehavior::new(coordinator);
        esc.ticket_text = "Production database is down".to_string();
        esc.summary = "This is critical — all users locked out.".to_string();
        esc.state = EscalatorState::WaitingApproval;

        let self_pid = Pid::from_raw(4);
        let mut ctx = TurnContext::new(self_pid);

        let effect_result = EffectResult {
            effect_id: EffectId::new(),
            status: EffectStatus::Succeeded,
            output: Some(serde_json::json!({
                "approved": false,
                "reason": "not critical enough for escalation"
            })),
            error: None,
        };
        let msg = Envelope::effect_result(self_pid, effect_result);

        let result = esc.handle(msg, &mut ctx);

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
                    let v: serde_json::Value = serde_json::from_str(text).unwrap();
                    assert_eq!(v["status"], "denied");
                    assert_eq!(v["ticket"], "Production database is down");
                    assert_eq!(v["reason"], "not critical enough for escalation");
                } else {
                    panic!("expected User(Text), got {:?}", env.payload);
                }
            }
            other => panic!("expected SendMessage intent, got {:?}", other),
        }
    }
}
