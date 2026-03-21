use crate::core::behavior::{BehaviorMeta, StepBehavior};
use crate::core::message::{Envelope, EnvelopePayload, Payload};
use crate::core::step_result::StepResult;
use crate::core::turn_context::TurnContext;
use crate::error::Reason;
use crate::pid::Pid;

/// Extract urgency from LLM classification text.
/// Handles: raw JSON, markdown-wrapped JSON, or plain text with urgency keyword.
fn parse_urgency(text: &str) -> String {
    // Try direct JSON parse
    if let Some(u) = try_extract_urgency(text) {
        return u;
    }
    // Try stripping markdown code block
    let stripped = text
        .trim()
        .strip_prefix("```json")
        .or_else(|| text.trim().strip_prefix("```"))
        .unwrap_or(text)
        .trim()
        .strip_suffix("```")
        .unwrap_or(text)
        .trim();
    if let Some(u) = try_extract_urgency(stripped) {
        return u;
    }
    // Try finding JSON object in the text
    if let Some(start) = text.find('{') {
        if let Some(end) = text.rfind('}') {
            if let Some(u) = try_extract_urgency(&text[start..=end]) {
                return u;
            }
        }
    }
    // Fallback: scan for urgency keywords
    let lower = text.to_lowercase();
    if lower.contains("critical") {
        return "critical".to_string();
    }
    if lower.contains("high") {
        return "high".to_string();
    }
    if lower.contains("medium") {
        return "medium".to_string();
    }
    "low".to_string()
}

fn try_extract_urgency(text: &str) -> Option<String> {
    serde_json::from_str::<serde_json::Value>(text)
        .ok()
        .and_then(|v| {
            v.get("urgency")
                .and_then(|u| u.as_str())
                .map(|s| s.to_lowercase())
        })
}

/// State machine phases for the triage coordinator.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum TriageState {
    Init,
    Classifying,
    Drafting,
    Reviewing,
    Escalating,
    Done,
}

/// Orchestrates a triage pipeline: classifies tickets, routes them
/// through drafting and review (or escalation for critical tickets),
/// and collects per-ticket outcomes.
///
/// Processing is strictly sequential: one ticket at a time.
///
/// State machine:
///   Init -> Classifying -> Drafting -> Reviewing -> Done (per ticket)
///                       \-> Escalating -> Done (for critical tickets)
pub struct TriageCoordinator {
    pub(crate) classifier_pid: Pid,
    pub(crate) drafter_pid: Pid,
    pub(crate) reviewer_pid: Pid,
    pub(crate) escalator_pid: Pid,
    pub(crate) tickets: Vec<String>,
    pub(crate) current_ticket: usize,
    pub(crate) current_classification: String,
    pub(crate) results: Vec<serde_json::Value>,
    pub(crate) state: TriageState,
}

impl TriageCoordinator {
    pub fn new() -> Self {
        Self {
            classifier_pid: Pid::from_raw(0),
            drafter_pid: Pid::from_raw(0),
            reviewer_pid: Pid::from_raw(0),
            escalator_pid: Pid::from_raw(0),
            tickets: Vec::new(),
            current_ticket: 0,
            current_classification: String::new(),
            results: Vec::new(),
            state: TriageState::Init,
        }
    }

    /// Advance to the next ticket. If all tickets are processed,
    /// transition to Done.
    fn advance_ticket(&mut self, ctx: &mut TurnContext) {
        self.current_ticket += 1;
        if self.current_ticket < self.tickets.len() {
            ctx.send_text(
                self.classifier_pid,
                &self.tickets[self.current_ticket],
            );
            self.state = TriageState::Classifying;
        } else {
            self.state = TriageState::Done;
        }
    }
}

impl StepBehavior for TriageCoordinator {
    fn init(&mut self, _checkpoint: Option<Vec<u8>>) -> StepResult {
        StepResult::Continue
    }

    fn handle(&mut self, msg: Envelope, ctx: &mut TurnContext) -> StepResult {
        match self.state {
            TriageState::Init => match &msg.payload {
                EnvelopePayload::User(Payload::Text(text)) => {
                    // Try to parse as setup JSON.
                    if let Ok(val) = serde_json::from_str::<serde_json::Value>(text) {
                        if val.get("type").and_then(|t| t.as_str()) == Some("setup") {
                            if let Some(pid) =
                                val.get("classifier_pid").and_then(|v| v.as_u64())
                            {
                                self.classifier_pid = Pid::from_raw(pid);
                            }
                            if let Some(pid) =
                                val.get("drafter_pid").and_then(|v| v.as_u64())
                            {
                                self.drafter_pid = Pid::from_raw(pid);
                            }
                            if let Some(pid) =
                                val.get("reviewer_pid").and_then(|v| v.as_u64())
                            {
                                self.reviewer_pid = Pid::from_raw(pid);
                            }
                            if let Some(pid) =
                                val.get("escalator_pid").and_then(|v| v.as_u64())
                            {
                                self.escalator_pid = Pid::from_raw(pid);
                            }
                            return StepResult::Continue;
                        }
                    }

                    // Try to parse as JSON array of ticket strings.
                    if let Ok(arr) =
                        serde_json::from_str::<Vec<String>>(text)
                    {
                        if !arr.is_empty() {
                            self.tickets = arr;
                            self.current_ticket = 0;
                            ctx.send_text(
                                self.classifier_pid,
                                &self.tickets[0],
                            );
                            self.state = TriageState::Classifying;
                        }
                    }

                    StepResult::Continue
                }
                _ => StepResult::Continue,
            },

            TriageState::Classifying => match &msg.payload {
                EnvelopePayload::User(Payload::Text(text)) => {
                    self.current_classification = text.clone();

                    // Debug: show raw classification from LLM
                    eprintln!(
                        "[triage] raw classification: {}",
                        &text[..text.len().min(200)]
                    );

                    // Parse urgency from classification JSON.
                    // LLMs often wrap JSON in markdown code blocks or add preamble.
                    let urgency = parse_urgency(text);

                    let ticket = &self.tickets[self.current_ticket];
                    eprintln!(
                        "[triage] ticket {}/{}: urgency={} | {}",
                        self.current_ticket + 1,
                        self.tickets.len(),
                        urgency,
                        &ticket[..ticket.len().min(60)]
                    );

                    if urgency == "critical" {
                        // Send ticket + classification to escalator.
                        let payload = serde_json::json!({
                            "ticket": ticket,
                            "classification": text,
                        });
                        ctx.send_text(self.escalator_pid, payload.to_string());
                        self.state = TriageState::Escalating;
                    } else {
                        // Send ticket + classification to drafter.
                        let payload = serde_json::json!({
                            "ticket": ticket,
                            "classification": text,
                        });
                        ctx.send_text(self.drafter_pid, payload.to_string());
                        self.state = TriageState::Drafting;
                    }

                    StepResult::Continue
                }
                _ => StepResult::Continue,
            },

            TriageState::Drafting => match &msg.payload {
                EnvelopePayload::User(Payload::Text(text)) => {
                    // Send draft to reviewer.
                    ctx.send_text(self.reviewer_pid, text.clone());
                    self.state = TriageState::Reviewing;
                    StepResult::Continue
                }
                _ => StepResult::Continue,
            },

            TriageState::Reviewing => match &msg.payload {
                EnvelopePayload::User(Payload::Text(text)) => {
                    // Store review result.
                    let result = serde_json::json!({
                        "ticket": self.tickets[self.current_ticket],
                        "review": text,
                    });
                    tracing::info!(
                        "ticket {} review complete",
                        self.current_ticket
                    );
                    self.results.push(result);

                    // Advance to next ticket.
                    self.advance_ticket(ctx);
                    if self.state == TriageState::Done {
                        return StepResult::Done(Reason::Normal);
                    }
                    StepResult::Continue
                }
                _ => StepResult::Continue,
            },

            TriageState::Escalating => match &msg.payload {
                EnvelopePayload::User(Payload::Text(text)) => {
                    // Parse escalation result.
                    let status = serde_json::from_str::<serde_json::Value>(text)
                        .ok()
                        .and_then(|v| {
                            v.get("status")
                                .and_then(|s| s.as_str())
                                .map(|s| s.to_string())
                        })
                        .unwrap_or_default();

                    if status == "approved" {
                        // Send ticket to drafter.
                        let ticket = &self.tickets[self.current_ticket];
                        let payload = serde_json::json!({
                            "ticket": ticket,
                            "classification": self.current_classification,
                        });
                        ctx.send_text(self.drafter_pid, payload.to_string());
                        self.state = TriageState::Drafting;
                    } else {
                        // Denied — log and advance.
                        let result = serde_json::json!({
                            "ticket": self.tickets[self.current_ticket],
                            "escalation": "denied",
                        });
                        tracing::info!(
                            "ticket {} escalation denied",
                            self.current_ticket
                        );
                        self.results.push(result);
                        self.advance_ticket(ctx);
                        if self.state == TriageState::Done {
                            return StepResult::Done(Reason::Normal);
                        }
                    }

                    StepResult::Continue
                }
                _ => StepResult::Continue,
            },

            TriageState::Done => StepResult::Done(Reason::Normal),
        }
    }

    fn terminate(&mut self, _reason: &Reason) {}

    fn snapshot(&self) -> Option<Vec<u8>> {
        let snap = serde_json::json!({
            "tickets": self.tickets,
            "current_ticket": self.current_ticket,
            "current_classification": self.current_classification,
            "results": self.results,
        });
        serde_json::to_vec(&snap).ok()
    }

    fn restore(&mut self, state: &[u8]) -> Result<(), String> {
        let val: serde_json::Value =
            serde_json::from_slice(state).map_err(|e| e.to_string())?;
        if let Some(arr) = val.get("tickets").and_then(|v| v.as_array()) {
            self.tickets = arr
                .iter()
                .filter_map(|v| v.as_str().map(|s| s.to_string()))
                .collect();
        }
        if let Some(n) = val.get("current_ticket").and_then(|v| v.as_u64()) {
            self.current_ticket = n as usize;
        }
        if let Some(s) = val
            .get("current_classification")
            .and_then(|v| v.as_str())
        {
            self.current_classification = s.to_string();
        }
        if let Some(arr) = val.get("results").and_then(|v| v.as_array()) {
            self.results = arr.clone();
        }
        self.state = TriageState::Classifying;
        Ok(())
    }

    fn meta(&self) -> Option<BehaviorMeta> {
        Some(BehaviorMeta {
            module: "triage::coordinator".to_string(),
            version: "1.0.0".to_string(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::turn_context::TurnIntent;
    use crate::pid::Pid;

    const CLASSIFIER_PID: u64 = 10;
    const DRAFTER_PID: u64 = 11;
    const REVIEWER_PID: u64 = 12;
    const ESCALATOR_PID: u64 = 13;

    fn make_coordinator() -> TriageCoordinator {
        let mut coord = TriageCoordinator::new();
        coord.classifier_pid = Pid::from_raw(CLASSIFIER_PID);
        coord.drafter_pid = Pid::from_raw(DRAFTER_PID);
        coord.reviewer_pid = Pid::from_raw(REVIEWER_PID);
        coord.escalator_pid = Pid::from_raw(ESCALATOR_PID);
        coord
    }

    #[test]
    fn test_coordinator_setup_and_sends_first_ticket() {
        let mut coord = TriageCoordinator::new();
        coord.init(None);

        let self_pid = Pid::from_raw(1);
        let mut ctx = TurnContext::new(self_pid);

        // Send setup message.
        let setup_json = serde_json::json!({
            "type": "setup",
            "classifier_pid": CLASSIFIER_PID,
            "drafter_pid": DRAFTER_PID,
            "reviewer_pid": REVIEWER_PID,
            "escalator_pid": ESCALATOR_PID,
        })
        .to_string();

        let msg = Envelope::text(self_pid, &setup_json);
        let result = coord.handle(msg, &mut ctx);
        assert!(
            matches!(result, StepResult::Continue),
            "expected Continue for setup, got {:?}",
            result
        );
        assert_eq!(coord.classifier_pid, Pid::from_raw(CLASSIFIER_PID));
        assert_eq!(coord.drafter_pid, Pid::from_raw(DRAFTER_PID));
        assert_eq!(coord.reviewer_pid, Pid::from_raw(REVIEWER_PID));
        assert_eq!(coord.escalator_pid, Pid::from_raw(ESCALATOR_PID));
        assert_eq!(coord.state, TriageState::Init);

        // Send tickets JSON array.
        let tickets_json =
            serde_json::json!(["ticket-A", "ticket-B", "ticket-C"]).to_string();
        let msg = Envelope::text(self_pid, &tickets_json);
        let result = coord.handle(msg, &mut ctx);
        assert!(
            matches!(result, StepResult::Continue),
            "expected Continue after tickets, got {:?}",
            result
        );
        assert_eq!(coord.state, TriageState::Classifying);
        assert_eq!(coord.current_ticket, 0);
        assert_eq!(coord.tickets.len(), 3);

        // Should have sent first ticket to classifier.
        let intents = ctx.take_intents();
        assert_eq!(intents.len(), 1, "expected 1 intent (send to classifier)");
        match &intents[0] {
            TurnIntent::SendMessage(env) => {
                assert_eq!(env.to, Pid::from_raw(CLASSIFIER_PID));
                if let EnvelopePayload::User(Payload::Text(text)) = &env.payload
                {
                    assert_eq!(text, "ticket-A");
                } else {
                    panic!("expected text payload");
                }
            }
            other => panic!("expected SendMessage, got {:?}", other),
        }
    }

    #[test]
    fn test_coordinator_routes_low_to_drafter() {
        let mut coord = make_coordinator();
        coord.state = TriageState::Classifying;
        coord.tickets =
            vec!["ticket-A".to_string(), "ticket-B".to_string()];
        coord.current_ticket = 0;

        let self_pid = Pid::from_raw(1);
        let mut ctx = TurnContext::new(self_pid);

        // Classifier returns low urgency.
        let classification =
            serde_json::json!({"urgency": "low", "category": "billing"})
                .to_string();
        let msg = Envelope::text(self_pid, &classification);
        let result = coord.handle(msg, &mut ctx);

        assert!(
            matches!(result, StepResult::Continue),
            "expected Continue, got {:?}",
            result
        );
        assert_eq!(coord.state, TriageState::Drafting);

        // Should have sent to drafter (not escalator).
        let intents = ctx.take_intents();
        assert_eq!(intents.len(), 1);
        match &intents[0] {
            TurnIntent::SendMessage(env) => {
                assert_eq!(env.to, Pid::from_raw(DRAFTER_PID));
            }
            other => panic!("expected SendMessage, got {:?}", other),
        }
    }

    #[test]
    fn test_coordinator_routes_critical_to_escalator() {
        let mut coord = make_coordinator();
        coord.state = TriageState::Classifying;
        coord.tickets =
            vec!["ticket-A".to_string(), "ticket-B".to_string()];
        coord.current_ticket = 0;

        let self_pid = Pid::from_raw(1);
        let mut ctx = TurnContext::new(self_pid);

        // Classifier returns critical urgency.
        let classification =
            serde_json::json!({"urgency": "critical", "category": "outage"})
                .to_string();
        let msg = Envelope::text(self_pid, &classification);
        let result = coord.handle(msg, &mut ctx);

        assert!(
            matches!(result, StepResult::Continue),
            "expected Continue, got {:?}",
            result
        );
        assert_eq!(coord.state, TriageState::Escalating);

        // Should have sent to escalator (not drafter).
        let intents = ctx.take_intents();
        assert_eq!(intents.len(), 1);
        match &intents[0] {
            TurnIntent::SendMessage(env) => {
                assert_eq!(env.to, Pid::from_raw(ESCALATOR_PID));
            }
            other => panic!("expected SendMessage, got {:?}", other),
        }
    }

    #[test]
    fn test_coordinator_handles_draft_and_review() {
        let mut coord = make_coordinator();
        coord.tickets = vec![
            "ticket-A".to_string(),
            "ticket-B".to_string(),
        ];
        coord.current_ticket = 0;

        let self_pid = Pid::from_raw(1);
        let mut ctx = TurnContext::new(self_pid);

        // -- Drafting phase --
        coord.state = TriageState::Drafting;
        let draft_msg = Envelope::text(self_pid, "Dear customer, here is our response...");
        let result = coord.handle(draft_msg, &mut ctx);
        assert!(
            matches!(result, StepResult::Continue),
            "expected Continue after draft, got {:?}",
            result
        );
        assert_eq!(coord.state, TriageState::Reviewing);

        // Should have sent draft to reviewer.
        let intents = ctx.take_intents();
        assert_eq!(intents.len(), 1);
        match &intents[0] {
            TurnIntent::SendMessage(env) => {
                assert_eq!(env.to, Pid::from_raw(REVIEWER_PID));
            }
            other => panic!("expected SendMessage, got {:?}", other),
        }

        // -- Reviewing phase --
        let review_msg = Envelope::text(
            self_pid,
            r#"{"approved": true, "feedback": "looks good"}"#,
        );
        let result = coord.handle(review_msg, &mut ctx);
        assert!(
            matches!(result, StepResult::Continue),
            "expected Continue after review (more tickets left), got {:?}",
            result
        );
        // Should advance to ticket-B: state = Classifying, current_ticket = 1.
        assert_eq!(coord.state, TriageState::Classifying);
        assert_eq!(coord.current_ticket, 1);
        assert_eq!(coord.results.len(), 1);

        // Should have sent ticket-B to classifier.
        let intents = ctx.take_intents();
        assert_eq!(intents.len(), 1);
        match &intents[0] {
            TurnIntent::SendMessage(env) => {
                assert_eq!(env.to, Pid::from_raw(CLASSIFIER_PID));
                if let EnvelopePayload::User(Payload::Text(text)) = &env.payload
                {
                    assert_eq!(text, "ticket-B");
                } else {
                    panic!("expected text payload");
                }
            }
            other => panic!("expected SendMessage, got {:?}", other),
        }
    }

    #[test]
    fn test_coordinator_handles_escalation_denied() {
        let mut coord = make_coordinator();
        coord.tickets = vec![
            "ticket-A".to_string(),
            "ticket-B".to_string(),
        ];
        coord.current_ticket = 0;
        coord.state = TriageState::Escalating;
        coord.current_classification =
            r#"{"urgency":"critical"}"#.to_string();

        let self_pid = Pid::from_raw(1);
        let mut ctx = TurnContext::new(self_pid);

        // Escalation denied.
        let denied_msg = Envelope::text(
            self_pid,
            r#"{"status": "denied", "reason": "not critical enough"}"#,
        );
        let result = coord.handle(denied_msg, &mut ctx);
        assert!(
            matches!(result, StepResult::Continue),
            "expected Continue (more tickets), got {:?}",
            result
        );

        // Should have advanced to ticket-B.
        assert_eq!(coord.state, TriageState::Classifying);
        assert_eq!(coord.current_ticket, 1);
        assert_eq!(coord.results.len(), 1);

        // Result should record denial.
        assert_eq!(coord.results[0]["escalation"], "denied");

        // Should have sent ticket-B to classifier.
        let intents = ctx.take_intents();
        assert_eq!(intents.len(), 1);
        match &intents[0] {
            TurnIntent::SendMessage(env) => {
                assert_eq!(env.to, Pid::from_raw(CLASSIFIER_PID));
                if let EnvelopePayload::User(Payload::Text(text)) = &env.payload
                {
                    assert_eq!(text, "ticket-B");
                } else {
                    panic!("expected text payload");
                }
            }
            other => panic!("expected SendMessage, got {:?}", other),
        }
    }
}
