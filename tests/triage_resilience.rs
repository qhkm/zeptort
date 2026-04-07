//! Phase 2 mock tests for the triage pipeline.
//!
//! All tests use mock effect delivery (no real LLM calls, no API keys).
//! Run with:
//!   cargo test --test triage_resilience -v

use zeptort::{
    core::{
        effect::{EffectId, EffectResult, EffectStatus},
        message::Envelope,
    },
    daemon::behaviors::triage::{
        classifier::ClassifierBehavior, coordinator::TriageCoordinator, drafter::DrafterBehavior,
        escalator::EscalatorBehavior, reviewer::ReviewerBehavior,
    },
    error::Reason,
    kernel::{
        approval_store::ApprovalStore, process_table::ProcessRuntimeState,
        runtime::SchedulerRuntime,
    },
    pid::Pid,
};

// ────────────────────────────────────────────
// Helpers
// ────────────────────────────────────────────

struct TriagePids {
    coord: Pid,
    classifier: Pid,
    drafter: Pid,
    reviewer: Pid,
    escalator: Pid,
}

fn setup_triage_pipeline(rt: &mut SchedulerRuntime) -> TriagePids {
    let coord = rt.spawn(Box::new(TriageCoordinator::new()));
    let classifier = rt.spawn(Box::new(ClassifierBehavior::new(coord)));
    let drafter = rt.spawn(Box::new(DrafterBehavior::new(coord)));
    let reviewer = rt.spawn(Box::new(ReviewerBehavior::new(coord)));
    let escalator = rt.spawn(Box::new(EscalatorBehavior::new(coord)));

    // Setup message with pids
    let setup = serde_json::json!({
        "type": "setup",
        "classifier_pid": classifier.raw(),
        "drafter_pid": drafter.raw(),
        "reviewer_pid": reviewer.raw(),
        "escalator_pid": escalator.raw(),
    });
    rt.send(Envelope::text(coord, setup.to_string()));

    TriagePids {
        coord,
        classifier,
        drafter,
        reviewer,
        escalator,
    }
}

/// Deliver a mock classification result to the classifier in WaitingEffect state.
fn deliver_classification(rt: &mut SchedulerRuntime, classifier: Pid, urgency: &str) {
    if let Some(ProcessRuntimeState::WaitingEffect(eid)) = rt.process_state(classifier) {
        rt.deliver_effect_result(EffectResult::success(
            EffectId::from_raw(eid),
            serde_json::json!({"content": format!("{{\"urgency\":\"{urgency}\",\"category\":\"general\",\"summary\":\"test\"}}")}),
        ));
    } else {
        panic!(
            "classifier should be in WaitingEffect, got {:?}",
            rt.process_state(classifier)
        );
    }
}

/// Deliver a mock LLM result to a process in WaitingEffect state.
fn deliver_llm_result(rt: &mut SchedulerRuntime, pid: Pid, content: &str) {
    if let Some(ProcessRuntimeState::WaitingEffect(eid)) = rt.process_state(pid) {
        rt.deliver_effect_result(EffectResult::success(
            EffectId::from_raw(eid),
            serde_json::json!({"content": content}),
        ));
    } else {
        panic!(
            "process {:?} should be in WaitingEffect, got {:?}",
            pid,
            rt.process_state(pid)
        );
    }
}

// ────────────────────────────────────────────
// Test 1: Critical ticket approved through escalation
// ────────────────────────────────────────────

#[test]
fn test_critical_ticket_approved() {
    let store = ApprovalStore::new();
    let store_clone = store.clone();
    let mut rt = SchedulerRuntime::with_durability_and_approval(store);

    let pids = setup_triage_pipeline(&mut rt);

    // Send 1 ticket.
    let tickets = serde_json::json!(["Payment charging double"]);
    rt.send(Envelope::text(pids.coord, tickets.to_string()));

    // Tick: coordinator processes setup + ticket, sends to classifier.
    rt.tick();
    // Tick: classifier receives ticket, suspends on LlmCall.
    rt.tick();

    // Deliver "critical" classification.
    deliver_classification(&mut rt, pids.classifier, "critical");
    // Tick: classifier wakes, sends classification to coordinator.
    rt.tick();
    // Tick: coordinator routes to escalator.
    rt.tick();
    // Tick: escalator receives ticket, suspends on LlmCall for summary.
    rt.tick();

    // Deliver LLM summary to escalator.
    deliver_llm_result(
        &mut rt,
        pids.escalator,
        "Payment system double-charging customers. Immediate intervention needed.",
    );
    // Tick: escalator wakes, suspends on HumanApproval.
    rt.tick();

    // Sleep for reactor to park approval.
    std::thread::sleep(std::time::Duration::from_millis(100));

    // Check pending approvals.
    let pending = store_clone.list();
    assert!(
        !pending.is_empty(),
        "should have a pending approval, got empty list"
    );
    let effect_id = pending[0].effect_id.raw();

    // Approve.
    let resolved = rt.resolve_approval(effect_id, "approve", serde_json::json!({}));
    assert!(resolved, "resolve_approval should return true");

    // Sleep for reactor to deliver the approval result.
    std::thread::sleep(std::time::Duration::from_millis(100));
    // Tick: escalator wakes with approved result, sends "approved" to coordinator.
    rt.tick();
    // Tick: coordinator receives "approved", routes to drafter.
    rt.tick();
    // Tick: drafter receives ticket, suspends on LlmCall.
    rt.tick();

    // Deliver draft.
    deliver_llm_result(
        &mut rt,
        pids.drafter,
        "Dear customer, we have identified the double-charge issue...",
    );
    // Tick: drafter wakes, sends draft to coordinator.
    rt.tick();
    // Tick: coordinator receives draft, sends to reviewer.
    rt.tick();
    // Tick: reviewer receives draft, suspends on LlmCall.
    rt.tick();

    // Deliver review.
    deliver_llm_result(
        &mut rt,
        pids.reviewer,
        "{\"approved\":true,\"feedback\":\"Response is thorough.\"}",
    );
    // Tick: reviewer wakes, sends review to coordinator.
    rt.tick();
    // Tick: coordinator receives review, completes (only 1 ticket).
    rt.tick();

    // Assert coordinator completed normally.
    let completed = rt.take_completed();
    let coord_completion = completed.iter().find(|(pid, _)| *pid == pids.coord);
    assert!(
        coord_completion.is_some(),
        "coordinator should have completed; completed: {:?}",
        completed
    );
    assert!(
        matches!(coord_completion.unwrap().1, Reason::Normal),
        "coordinator should complete with Normal, got {:?}",
        coord_completion.unwrap().1
    );
}

// ────────────────────────────────────────────
// Test 2: Critical ticket denied through escalation
// ────────────────────────────────────────────

#[test]
fn test_critical_ticket_denied() {
    let store = ApprovalStore::new();
    let store_clone = store.clone();
    let mut rt = SchedulerRuntime::with_durability_and_approval(store);

    let pids = setup_triage_pipeline(&mut rt);

    // Send 1 ticket.
    let tickets = serde_json::json!(["Payment charging double"]);
    rt.send(Envelope::text(pids.coord, tickets.to_string()));

    // Tick: coordinator processes setup + ticket, sends to classifier.
    rt.tick();
    // Tick: classifier receives ticket, suspends on LlmCall.
    rt.tick();

    // Deliver "critical" classification.
    deliver_classification(&mut rt, pids.classifier, "critical");
    // Tick: classifier wakes, sends classification to coordinator.
    rt.tick();
    // Tick: coordinator routes to escalator.
    rt.tick();
    // Tick: escalator receives ticket, suspends on LlmCall for summary.
    rt.tick();

    // Deliver LLM summary to escalator.
    deliver_llm_result(
        &mut rt,
        pids.escalator,
        "Payment issue flagged as critical.",
    );
    // Tick: escalator wakes, suspends on HumanApproval.
    rt.tick();

    // Sleep for reactor to park approval.
    std::thread::sleep(std::time::Duration::from_millis(100));

    // Check pending approvals.
    let pending = store_clone.list();
    assert!(
        !pending.is_empty(),
        "should have a pending approval, got empty list"
    );
    let effect_id = pending[0].effect_id.raw();

    // Deny.
    let resolved = rt.resolve_approval(
        effect_id,
        "deny",
        serde_json::json!({"reason": "needs eng review"}),
    );
    assert!(resolved, "resolve_approval should return true");

    // Sleep for reactor to deliver the denial result.
    std::thread::sleep(std::time::Duration::from_millis(100));
    // Tick: escalator wakes with denied result, sends "denied" to coordinator.
    rt.tick();
    // Tick: coordinator receives "denied", advances (no draft for denied tickets).
    rt.tick();

    // Coordinator should complete since there was only 1 ticket.
    let completed = rt.take_completed();
    let coord_completion = completed.iter().find(|(pid, _)| *pid == pids.coord);
    assert!(
        coord_completion.is_some(),
        "coordinator should have completed; completed: {:?}",
        completed
    );
    assert!(
        matches!(coord_completion.unwrap().1, Reason::Normal),
        "coordinator should complete with Normal, got {:?}",
        coord_completion.unwrap().1
    );
}

// ────────────────────────────────────────────
// Test 3: Approval timeout — simulate via Failed effect
// ────────────────────────────────────────────

#[test]
fn test_approval_timeout() {
    let store = ApprovalStore::new();
    let store_clone = store.clone();
    let mut rt = SchedulerRuntime::with_durability_and_approval(store);

    let pids = setup_triage_pipeline(&mut rt);

    // Send 1 ticket.
    let tickets = serde_json::json!(["Server on fire"]);
    rt.send(Envelope::text(pids.coord, tickets.to_string()));

    // Tick: coordinator processes setup + ticket, sends to classifier.
    rt.tick();
    // Tick: classifier receives ticket, suspends on LlmCall.
    rt.tick();

    // Deliver "critical" classification.
    deliver_classification(&mut rt, pids.classifier, "critical");
    // Tick: classifier wakes, sends classification to coordinator.
    rt.tick();
    // Tick: coordinator routes to escalator.
    rt.tick();
    // Tick: escalator receives ticket, suspends on LlmCall for summary.
    rt.tick();

    // Deliver LLM summary to escalator.
    deliver_llm_result(&mut rt, pids.escalator, "Server critical failure.");
    // Tick: escalator wakes, suspends on HumanApproval.
    rt.tick();

    // Sleep for reactor to park approval.
    std::thread::sleep(std::time::Duration::from_millis(100));

    // Instead of waiting 60s for real timeout, deliver a Failed effect result
    // directly to simulate the timeout.
    let pending = store_clone.list();
    assert!(
        !pending.is_empty(),
        "should have a pending approval, got empty list"
    );
    let effect_id = pending[0].effect_id.raw();

    // Deliver timeout failure directly.
    rt.deliver_effect_result(EffectResult {
        effect_id: EffectId::from_raw(effect_id),
        status: EffectStatus::Failed,
        output: None,
        error: Some("approval timed out".into()),
    });

    // Tick: escalator wakes with failed result, sends "denied" to coordinator.
    rt.tick();
    // Tick: coordinator receives "denied", advances.
    rt.tick();

    // Coordinator should complete since there was only 1 ticket.
    let completed = rt.take_completed();
    let coord_completion = completed.iter().find(|(pid, _)| *pid == pids.coord);
    assert!(
        coord_completion.is_some(),
        "coordinator should have completed; completed: {:?}",
        completed
    );
    assert!(
        matches!(coord_completion.unwrap().1, Reason::Normal),
        "coordinator should complete with Normal, got {:?}",
        coord_completion.unwrap().1
    );
}

// ────────────────────────────────────────────
// Test 4: Low-urgency ticket routes to drafter (no escalation)
// ────────────────────────────────────────────

#[test]
fn test_low_ticket_routes_to_drafter() {
    let mut rt = SchedulerRuntime::new();

    let pids = setup_triage_pipeline(&mut rt);

    // Send 1 ticket.
    let tickets = serde_json::json!(["How do I change password?"]);
    rt.send(Envelope::text(pids.coord, tickets.to_string()));

    // Tick: coordinator processes setup + ticket, sends to classifier.
    rt.tick();
    // Tick: classifier receives ticket, suspends on LlmCall.
    rt.tick();

    // Deliver "low" classification.
    deliver_classification(&mut rt, pids.classifier, "low");
    // Tick: classifier wakes, sends classification to coordinator.
    rt.tick();
    // Tick: coordinator routes to drafter (NOT escalator).
    rt.tick();
    // Tick: drafter receives ticket, suspends on LlmCall.
    rt.tick();

    // Deliver draft.
    deliver_llm_result(
        &mut rt,
        pids.drafter,
        "To change your password, go to Settings > Security > Change Password.",
    );
    // Tick: drafter wakes, sends draft to coordinator.
    rt.tick();
    // Tick: coordinator receives draft, sends to reviewer.
    rt.tick();
    // Tick: reviewer receives draft, suspends on LlmCall.
    rt.tick();

    // Deliver review.
    deliver_llm_result(
        &mut rt,
        pids.reviewer,
        "{\"approved\":true,\"feedback\":\"Clear and concise.\"}",
    );
    // Tick: reviewer wakes, sends review to coordinator.
    rt.tick();
    // Tick: coordinator receives review, completes.
    rt.tick();

    // Assert coordinator completed normally.
    let completed = rt.take_completed();
    let coord_completion = completed.iter().find(|(pid, _)| *pid == pids.coord);
    assert!(
        coord_completion.is_some(),
        "coordinator should have completed; completed: {:?}",
        completed
    );
    assert!(
        matches!(coord_completion.unwrap().1, Reason::Normal),
        "coordinator should complete with Normal, got {:?}",
        coord_completion.unwrap().1
    );

    // Verify the escalator was never engaged — it should still be in Ready or WaitingMessage.
    let esc_state = rt.process_state(pids.escalator);
    assert!(
        !matches!(esc_state, Some(ProcessRuntimeState::WaitingEffect(_))),
        "escalator should NOT have been used for a low ticket, got {:?}",
        esc_state
    );
}
