//! Phase 1 end-to-end integration test for the triage pipeline.
//!
//! Uses REAL LLM API calls (OpenAI gpt-4o-mini) and will consume tokens/money.
//! Run with:
//!   OPENAI_API_KEY=sk-... \
//!   cargo test --test triage_pipeline -- --ignored --nocapture
//!
//! To just list the test without running it:
//!   cargo test --test triage_pipeline -- --list

use zeptort::{
    core::message::Envelope,
    daemon::behaviors::triage::{
        classifier::ClassifierBehavior, coordinator::TriageCoordinator, drafter::DrafterBehavior,
        escalator::EscalatorBehavior, reviewer::ReviewerBehavior,
    },
    effects::config::ProviderConfig,
    kernel::{approval_store::ApprovalStore, event_bus::RuntimeEvent, runtime::SchedulerRuntime},
};

/// Phase 1 end-to-end test that sends 10 real support tickets through the
/// full triage pipeline with live LLM calls.
///
/// Pipeline:
///   coordinator → classifier → (drafter → reviewer) OR (escalator → human approval)
///
/// Critical tickets trigger human approval which is auto-approved in the tick loop.
/// The coordinator completes with Reason::Normal after all 10 tickets are processed.
#[test]
#[ignore]
fn test_triage_pipeline_end_to_end() {
    let openai_key =
        std::env::var("OPENAI_API_KEY").expect("OPENAI_API_KEY must be set to run this test");

    let config = ProviderConfig {
        anthropic_api_key: None,
        anthropic_base_url: "https://api.anthropic.com/v1".into(),
        openai_api_key: Some(openai_key),
        openai_base_url: "https://api.openai.com/v1".into(),
    };

    let store = ApprovalStore::new();
    let store_clone = store.clone();

    let mut rt = SchedulerRuntime::with_durability_and_approval(store)
        .with_provider_config(config)
        .with_budget_gate(Some(200_000), Some(1_000_000));

    // Spawn all 5 triage agents. Coordinator pids are set via setup message.
    let coord = rt.spawn(Box::new(TriageCoordinator::new()));
    let classifier = rt.spawn(Box::new(ClassifierBehavior::new(coord)));
    let drafter = rt.spawn(Box::new(DrafterBehavior::new(coord)));
    let reviewer = rt.spawn(Box::new(ReviewerBehavior::new(coord)));
    let escalator = rt.spawn(Box::new(EscalatorBehavior::new(coord)));

    // Send setup message so coordinator knows the worker pids.
    let setup = serde_json::json!({
        "type": "setup",
        "classifier_pid": classifier.raw(),
        "drafter_pid": drafter.raw(),
        "reviewer_pid": reviewer.raw(),
        "escalator_pid": escalator.raw(),
    });
    rt.send(Envelope::text(coord, setup.to_string()));

    // Send 10 tickets as a JSON array.
    // Tickets 9 and 10 are deliberately extreme to force "critical" classification.
    let tickets = serde_json::json!([
        "Export button does nothing when I click it",
        "How do I change my password?",
        "App is slow when loading dashboard with many items",
        "Getting 403 error when trying to access team settings",
        "Webhook integration stopped working after yesterday's update",
        "CSV import fails silently on files larger than 10MB",
        "All API requests returning 500 since 3pm, affecting production",
        "Cannot login — authentication service seems down for all users",
        "CRITICAL SECURITY BREACH: Customer data from account A is visible in account B. Multiple users reporting seeing other people's private data including payment info and personal details. This is an active data leak.",
        "URGENT BILLING EMERGENCY: Our payment system is charging every customer double for all transactions since midnight. Thousands of duplicate charges. We need to stop all payments immediately and issue refunds."
    ]);
    rt.send(Envelope::text(coord, tickets.to_string()));

    // Tick loop — up to 1000 ticks with 200 ms sleep between each.
    let mut coordinator_done = false;
    let start = std::time::Instant::now();
    for tick_n in 0..1000 {
        std::thread::sleep(std::time::Duration::from_millis(200));
        let stepped = rt.tick();

        // Log runtime events (effect dispatched/completed, process exits)
        let events = rt.drain_events();
        for (_seq, event) in &events {
            match event {
                RuntimeEvent::EffectDispatched { pid, kind, .. } => {
                    eprintln!("[tick {tick_n}] effect dispatched: pid={pid} kind={kind:?}");
                }
                RuntimeEvent::EffectCompleted {
                    pid, kind, status, ..
                } => {
                    eprintln!(
                        "[tick {tick_n}] effect completed: pid={pid} kind={kind:?} status={status}"
                    );
                }
                RuntimeEvent::EffectBlocked {
                    pid, kind, reason, ..
                } => {
                    eprintln!(
                        "[tick {tick_n}] effect BLOCKED: pid={pid} kind={kind:?} reason={reason}"
                    );
                }
                RuntimeEvent::ProcessExited { pid, reason } => {
                    eprintln!("[tick {tick_n}] process exited: pid={pid} reason={reason:?}");
                }
                _ => {}
            }
        }

        // Auto-approve any pending human approvals (escalated critical tickets).
        let pending = store_clone.list();
        for approval in &pending {
            eprintln!(
                "[tick {tick_n}] auto-approving: effect_id={} description={}",
                approval.effect_id.raw(),
                &approval.description[..approval.description.len().min(80)]
            );
            rt.resolve_approval(approval.effect_id.raw(), "approve", serde_json::json!({}));
        }

        // Check if coordinator has completed.
        let completed = rt.take_completed();
        for (pid, reason) in &completed {
            if *pid == coord {
                let elapsed = start.elapsed();
                eprintln!(
                    "\n=== Triage pipeline completed at tick {tick_n} ({:.1}s) ===",
                    elapsed.as_secs_f64()
                );
                coordinator_done = true;
                assert!(
                    matches!(reason, zeptort::error::Reason::Normal),
                    "coordinator should complete with Normal, got: {reason:?}"
                );
            }
        }

        if coordinator_done {
            break;
        }

        // Periodic heartbeat every 25 ticks (~5s)
        if tick_n > 0 && tick_n % 25 == 0 {
            eprintln!(
                "[tick {tick_n}] heartbeat: {:.1}s elapsed, {stepped} processes stepped this tick",
                start.elapsed().as_secs_f64()
            );
        }
    }

    assert!(
        coordinator_done,
        "coordinator did not complete within 1000 ticks (200 s); pipeline stalled"
    );

    // Budget violations indicate runaway spending — the pipeline
    // should finish well within the 200k-token / 1M-microdollar cap.
    let violations = rt.take_budget_violations();
    assert!(
        violations.is_empty(),
        "unexpected budget violations: {violations:?}"
    );
}
