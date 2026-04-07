//! Phase 1 end-to-end integration test for the research pipeline.
//!
//! Uses REAL LLM API calls and will consume tokens/money.
//! Run with:
//!   ANTHROPIC_API_KEY=sk-... OPENAI_API_KEY=sk-... \
//!   cargo test --test research_pipeline -- --ignored --nocapture
//!
//! To just list the test without running it:
//!   cargo test --test research_pipeline -- --list

use zeptort::{
    core::message::Envelope,
    daemon::behaviors::research::{
        aggregator::AggregatorBehavior, coordinator::CoordinatorBehavior, worker::WorkerBehavior,
    },
    effects::config::ProviderConfig,
    kernel::{event_bus::RuntimeEvent, runtime::SchedulerRuntime},
    pid::Pid,
};

/// End-to-end test that spawns a full research pipeline:
///   1 coordinator → 4 workers → 1 aggregator
///
/// The coordinator decomposes a topic via Claude, dispatches subtasks
/// to workers (which call gpt-4o-mini), collects results, sends them
/// to the aggregator (which synthesises with Claude), and then
/// completes with Reason::Normal.
#[test]
#[ignore]
fn test_research_pipeline_end_to_end() {
    let anthropic_key =
        std::env::var("ANTHROPIC_API_KEY").expect("ANTHROPIC_API_KEY must be set to run this test");
    let openai_key =
        std::env::var("OPENAI_API_KEY").expect("OPENAI_API_KEY must be set to run this test");

    let config = ProviderConfig {
        anthropic_api_key: Some(anthropic_key),
        anthropic_base_url: "https://api.anthropic.com/v1".into(),
        openai_api_key: Some(openai_key),
        openai_base_url: "https://api.openai.com/v1".into(),
    };

    let mut rt = SchedulerRuntime::with_durability()
        .with_provider_config(config)
        .with_budget_gate(Some(100_000), Some(500_000));

    // Spawn coordinator first with empty pids (will be set via setup message).
    // Using openai for all agents since Anthropic account has no credits.
    let coord = rt.spawn(Box::new(CoordinatorBehavior::new(
        vec![],
        Pid::from_raw(0), // placeholder aggregator, replaced by setup message
        "openai",
    )));

    // Spawn 4 workers, each reporting results back to the coordinator.
    let mut worker_pids = Vec::new();
    for _ in 0..4 {
        let wpid = rt.spawn(Box::new(WorkerBehavior::new(coord, "openai")));
        worker_pids.push(wpid);
    }

    // Spawn aggregator, which reports back to the coordinator.
    let agg = rt.spawn(Box::new(AggregatorBehavior::new(coord, "openai")));

    // Link coordinator to all workers so it receives ExitLinked signals
    // if any worker crashes.
    for &wpid in &worker_pids {
        rt.engine_mut().link(coord, wpid);
    }

    // Enable trap_exit on coordinator so it handles ExitLinked signals
    // as messages rather than dying along with a worker.
    rt.engine_mut().set_trap_exit(coord, true);

    // Send setup message so the coordinator knows the real pids.
    let setup = serde_json::json!({
        "type": "setup",
        "worker_pids": worker_pids.iter().map(|p| p.raw()).collect::<Vec<_>>(),
        "aggregator_pid": agg.raw(),
    })
    .to_string();
    rt.send(Envelope::text(coord, &setup));

    // Send the research topic.
    let topic = "Compare Rust async runtimes: Tokio vs async-std vs smol vs glommio";
    rt.send(Envelope::text(coord, topic));

    // Tick loop — up to 500 ticks with 100 ms sleep between each.
    let mut coordinator_done = false;
    let start = std::time::Instant::now();
    for tick_n in 0..500 {
        std::thread::sleep(std::time::Duration::from_millis(100));
        rt.tick();

        // Log runtime events
        for (_seq, event) in rt.drain_events() {
            match &event {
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
                _ => {}
            }
        }

        let completed = rt.take_completed();
        for (pid, reason) in &completed {
            eprintln!("[tick {tick_n}] process {pid} completed: {reason:?}");
            if *pid == coord {
                let elapsed = start.elapsed();
                eprintln!(
                    "\n=== Research pipeline completed at tick {tick_n} ({:.1}s) ===",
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

        if tick_n > 0 && tick_n % 50 == 0 {
            eprintln!(
                "[tick {tick_n}] heartbeat: {:.1}s elapsed",
                start.elapsed().as_secs_f64()
            );
        }
    }

    assert!(
        coordinator_done,
        "coordinator did not complete within 500 ticks (50 s); pipeline stalled"
    );

    // Budget violations indicate runaway spending — the pipeline
    // should finish well within the 100k-token / 500k-microdollar cap.
    let violations = rt.take_budget_violations();
    assert!(
        violations.is_empty(),
        "unexpected budget violations: {violations:?}"
    );
}
