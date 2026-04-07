//! Phase 1 end-to-end integration test for the code-analysis pipeline.
//!
//! Uses REAL LLM API calls (OpenAI gpt-4o-mini) and will consume tokens/money.
//! Run with:
//!   OPENAI_API_KEY=sk-... \
//!   cargo test --test codeanalysis_pipeline -- --ignored --nocapture
//!
//! To just list the test without running it:
//!   cargo test --test codeanalysis_pipeline -- --list

use zeptort::{
    core::message::Envelope,
    daemon::behaviors::codeanalysis::{
        analyzer::FileAnalyzerBehavior, coordinator::AnalysisCoordinator,
        pattern::PatternDetectorBehavior, synthesizer::SynthesizerBehavior,
    },
    effects::config::ProviderConfig,
    kernel::{event_bus::RuntimeEvent, runtime::SchedulerRuntime},
    pid::Pid,
};

/// Phase 1 end-to-end test that sends 4 real serde_json source files through the
/// full code-analysis pipeline with live LLM calls.
///
/// Pipeline:
///   coordinator → 4 analyzers → pattern detector → synthesizer → coordinator
///
/// Each analyzer calls gpt-4o-mini to summarise one source file.
/// The pattern detector identifies cross-cutting patterns across all summaries.
/// The synthesizer produces a final architecture report.
/// The coordinator completes with Reason::Normal when the report arrives.
#[test]
#[ignore]
fn test_codeanalysis_pipeline_end_to_end() {
    let openai_key =
        std::env::var("OPENAI_API_KEY").expect("OPENAI_API_KEY must be set to run this test");

    let config = ProviderConfig {
        anthropic_api_key: None,
        anthropic_base_url: "https://api.anthropic.com/v1".into(),
        openai_api_key: Some(openai_key),
        openai_base_url: "https://api.openai.com/v1".into(),
    };

    let mut rt = SchedulerRuntime::with_durability()
        .with_provider_config(config)
        .with_budget_gate(Some(200_000), Some(1_000_000));

    // Spawn coordinator first (worker pids configured via setup message).
    let coord = rt.spawn(Box::new(AnalysisCoordinator::new()));

    // Spawn 4 analyzers — one per fixture file.
    let analyzers: Vec<Pid> = (0..4)
        .map(|_| rt.spawn(Box::new(FileAnalyzerBehavior::new(coord))))
        .collect();

    // Spawn pattern detector and synthesizer.
    let pattern = rt.spawn(Box::new(PatternDetectorBehavior::new(coord)));
    let synth = rt.spawn(Box::new(SynthesizerBehavior::new(coord)));

    // Link coordinator to all analyzers so it receives ExitLinked signals
    // if any analyzer crashes, then trap those signals as messages.
    for &apid in &analyzers {
        rt.engine_mut().link(coord, apid);
    }
    rt.engine_mut().set_trap_exit(coord, true);

    // Load fixture files from tests/fixtures/serde_json/.
    let manifest_dir = env!("CARGO_MANIFEST_DIR");
    let fixtures = format!("{}/tests/fixtures/serde_json", manifest_dir);
    let files: Vec<serde_json::Value> = vec![
        serde_json::json!({
            "name": "lib.rs",
            "content": std::fs::read_to_string(format!("{}/lib.rs", fixtures)).unwrap()
        }),
        serde_json::json!({
            "name": "error.rs",
            "content": std::fs::read_to_string(format!("{}/error.rs", fixtures)).unwrap()
        }),
        serde_json::json!({
            "name": "map.rs",
            "content": std::fs::read_to_string(format!("{}/map.rs", fixtures)).unwrap()
        }),
        serde_json::json!({
            "name": "value_mod.rs",
            "content": std::fs::read_to_string(format!("{}/value_mod.rs", fixtures)).unwrap()
        }),
    ];

    // Send setup message so the coordinator knows the real worker pids
    // and can distribute files to analyzers immediately.
    let setup = serde_json::json!({
        "type": "setup",
        "analyzer_pids": analyzers.iter().map(|p| p.raw()).collect::<Vec<_>>(),
        "pattern_pid": pattern.raw(),
        "synthesizer_pid": synth.raw(),
        "files": files,
    });
    rt.send(Envelope::text(coord, setup.to_string()));

    // Tick loop — up to 1000 ticks with 200 ms sleep between each.
    let mut coordinator_done = false;
    let start = std::time::Instant::now();
    for tick_n in 0..1000 {
        std::thread::sleep(std::time::Duration::from_millis(200));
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
                    "\n=== Code analysis pipeline completed at tick {tick_n} ({:.1}s) ===",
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

        if tick_n > 0 && tick_n % 25 == 0 {
            eprintln!(
                "[tick {tick_n}] heartbeat: {:.1}s elapsed",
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
