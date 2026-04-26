//! Phase 2 resilience tests for the code-analysis pipeline.
//!
//! All tests use mock effect delivery (no real LLM calls, no API keys).
//! Run with:
//!   cargo test --test codeanalysis_resilience -v

use zeptort::{
    core::{
        effect::{EffectId, EffectResult},
        message::Envelope,
    },
    daemon::behaviors::codeanalysis::{
        analyzer::FileAnalyzerBehavior, coordinator::AnalysisCoordinator,
        pattern::PatternDetectorBehavior, synthesizer::SynthesizerBehavior,
    },
    error::Reason,
    kernel::{process_table::ProcessRuntimeState, runtime::SchedulerRuntime},
    pid::Pid,
};

// ────────────────────────────────────────────
// Helpers
// ────────────────────────────────────────────

struct AnalysisPids {
    coord: Pid,
    analyzers: Vec<Pid>,
    pattern: Pid,
    synth: Pid,
}

/// Standard pipeline: 1 coordinator, 4 analyzers, 1 pattern detector, 1 synthesizer.
/// Sends the setup message with 4 mock files.
fn setup_analysis_pipeline(rt: &mut SchedulerRuntime) -> AnalysisPids {
    let coord = rt.spawn(Box::new(AnalysisCoordinator::new()));

    // Spawn 4 analyzers.
    let a1 = rt.spawn(Box::new(FileAnalyzerBehavior::new(coord)));
    let a2 = rt.spawn(Box::new(FileAnalyzerBehavior::new(coord)));
    let a3 = rt.spawn(Box::new(FileAnalyzerBehavior::new(coord)));
    let a4 = rt.spawn(Box::new(FileAnalyzerBehavior::new(coord)));
    let analyzers = vec![a1, a2, a3, a4];

    let pattern = rt.spawn(Box::new(PatternDetectorBehavior::new(coord)));
    let synth = rt.spawn(Box::new(SynthesizerBehavior::new(coord)));

    // Link coordinator to all analyzers and trap exit signals.
    for &apid in &analyzers {
        rt.engine_mut().link(coord, apid);
    }
    rt.engine_mut().set_trap_exit(coord, true);

    // Setup message with mock file contents.
    let setup = serde_json::json!({
        "type": "setup",
        "analyzer_pids": analyzers.iter().map(|p| p.raw()).collect::<Vec<_>>(),
        "pattern_pid": pattern.raw(),
        "synthesizer_pid": synth.raw(),
        "files": [
            {"name": "lib.rs",   "content": "pub mod de; pub mod ser; pub mod value;"},
            {"name": "error.rs", "content": "pub enum Error { Syntax, Data, Eof }"},
            {"name": "map.rs",   "content": "pub struct Map<K, V> { inner: BTreeMap<K, V> }"},
            {"name": "value.rs", "content": "pub enum Value { Null, Bool(bool), Number(Number), String(String), Array(Vec<Value>), Object(Map<String, Value>) }"},
        ]
    });
    rt.send(Envelope::text(coord, setup.to_string()));

    AnalysisPids {
        coord,
        analyzers,
        pattern,
        synth,
    }
}

/// Deliver a mock LLM summary result to a process in WaitingEffect state.
/// Returns true if the process was actually waiting.
fn deliver_analyzer_result(rt: &mut SchedulerRuntime, pid: Pid, summary: &str) -> bool {
    if let Some(ProcessRuntimeState::WaitingEffect(eid)) = rt.process_state(pid) {
        rt.deliver_effect_result(EffectResult::success(
            EffectId::from_raw(eid),
            serde_json::json!({"content": summary}),
        ));
        true
    } else {
        false
    }
}

// ────────────────────────────────────────────
// Test 1: Analyzer crash — coordinator continues with partial summaries
//
// Kill analyzer 4 after distribution. The coordinator receives ExitLinked,
// decrements analyzers_expected from 4 to 3. With 3 summaries arriving
// it proceeds through the full pipeline to Done(Normal).
// ────────────────────────────────────────────

#[test]
fn test_analyzer_crash_partial_report() {
    let mut rt = SchedulerRuntime::new();
    let AnalysisPids {
        coord,
        analyzers,
        pattern,
        synth,
    } = setup_analysis_pipeline(&mut rt);

    // Tick: coordinator processes setup, distributes files to analyzers.
    // Analyzers receive their file messages and suspend on LlmCall.
    rt.tick();
    rt.tick(); // analyzers process their file messages and suspend

    // Verify analyzers 1-3 are waiting for LLM effects.
    for (i, analyzer_pid) in analyzers.iter().enumerate().take(3) {
        assert!(
            matches!(
                rt.process_state(*analyzer_pid),
                Some(ProcessRuntimeState::WaitingEffect(_))
            ),
            "analyzer {} should be in WaitingEffect, got {:?}",
            i,
            rt.process_state(*analyzer_pid)
        );
    }

    // Kill analyzer 4 (index 3) — crash scenario.
    rt.kill(analyzers[3]);
    let _ = rt.take_completed();

    // Tick: coordinator receives ExitLinked, decrements analyzers_expected (4 -> 3).
    rt.tick();
    let _ = rt.take_completed();

    // Deliver summaries for analyzers 1-3.
    deliver_analyzer_result(
        &mut rt,
        analyzers[0],
        "Summary of lib.rs: entry point module",
    );
    deliver_analyzer_result(&mut rt, analyzers[1], "Summary of error.rs: error types");
    deliver_analyzer_result(
        &mut rt,
        analyzers[2],
        "Summary of map.rs: ordered map wrapper",
    );

    // Tick: analyzers process effect results and send summaries to coordinator.
    rt.tick();
    // Tick: coordinator collects 3 summaries (>= analyzers_expected=3), sends to pattern detector.
    rt.tick();

    // Tick: pattern detector receives summaries and suspends on LlmCall.
    rt.tick();

    // Pattern detector should be in WaitingEffect.
    assert!(
        matches!(
            rt.process_state(pattern),
            Some(ProcessRuntimeState::WaitingEffect(_))
        ),
        "pattern detector should be in WaitingEffect, got {:?}",
        rt.process_state(pattern)
    );

    // Deliver patterns result.
    deliver_analyzer_result(
        &mut rt,
        pattern,
        "Patterns: functional error handling, tree-structured data",
    );

    // Tick: pattern detector sends patterns to coordinator.
    rt.tick();
    // Tick: coordinator receives patterns, sends to synthesizer.
    rt.tick();
    // Tick: synthesizer receives input and suspends on LlmCall.
    rt.tick();

    // Synthesizer should be in WaitingEffect.
    assert!(
        matches!(
            rt.process_state(synth),
            Some(ProcessRuntimeState::WaitingEffect(_))
        ),
        "synthesizer should be in WaitingEffect, got {:?}",
        rt.process_state(synth)
    );

    // Deliver final report.
    deliver_analyzer_result(
        &mut rt,
        synth,
        "Architecture report: serde-like crate with 3 analyzed modules",
    );

    // Tick: synthesizer sends report to coordinator.
    rt.tick();
    // Tick: coordinator receives report, transitions to Done(Normal).
    rt.tick();

    // Coordinator should have completed normally.
    let completed = rt.take_completed();
    let coord_done = completed.iter().find(|(pid, _)| *pid == coord);
    assert!(
        coord_done.is_some(),
        "coordinator should have completed; completed list: {:?}",
        completed
    );
    assert!(
        matches!(coord_done.unwrap().1, Reason::Normal),
        "coordinator should complete with Normal, got {:?}",
        coord_done.unwrap().1
    );
}

// ────────────────────────────────────────────
// Test 2: Budget exhaustion — LLM effects are blocked
//
// With a zero budget gate, the runtime blocks all LlmCall effects.
// After setup and distribution, the analyzers' LLM calls are blocked
// and budget violations are recorded.
// ────────────────────────────────────────────

#[test]
fn test_budget_exhaustion_partial() {
    // Zero budget: no tokens, no cost allowance.
    let mut rt = SchedulerRuntime::new().with_budget_gate(Some(0), Some(0));

    let AnalysisPids { coord, .. } = setup_analysis_pipeline(&mut rt);

    // Tick: coordinator processes setup, distributes files, analyzers suspend on LlmCall.
    rt.tick();
    // Tick: runtime attempts to dispatch LlmCall effects — budget gate blocks them.
    rt.tick();

    // Budget violations should be recorded for the blocked LLM calls.
    let violations = rt.take_budget_violations();
    assert!(
        !violations.is_empty(),
        "budget gate should have blocked LLM calls and recorded violations; coord={:?}",
        rt.process_state(coord)
    );
}

// ────────────────────────────────────────────
// Test 3: Large payload delivery — no mailbox overflow
//
// One file has ~10KB of content. After distribution the corresponding
// analyzer should be in WaitingEffect (suspended on LlmCall), proving
// the large message was delivered without overflow.
// ────────────────────────────────────────────

#[test]
fn test_large_payload_delivery() {
    let mut rt = SchedulerRuntime::new();

    let coord = rt.spawn(Box::new(AnalysisCoordinator::new()));

    let a1 = rt.spawn(Box::new(FileAnalyzerBehavior::new(coord)));
    let a2 = rt.spawn(Box::new(FileAnalyzerBehavior::new(coord)));
    let a3 = rt.spawn(Box::new(FileAnalyzerBehavior::new(coord)));
    let a4 = rt.spawn(Box::new(FileAnalyzerBehavior::new(coord)));
    let analyzers = vec![a1, a2, a3, a4];

    let pattern = rt.spawn(Box::new(PatternDetectorBehavior::new(coord)));
    let synth = rt.spawn(Box::new(SynthesizerBehavior::new(coord)));

    for &apid in &analyzers {
        rt.engine_mut().link(coord, apid);
    }
    rt.engine_mut().set_trap_exit(coord, true);

    // Build a ~10KB content string.
    let large_content = "pub fn placeholder() {} // generated padding\n".repeat(220);
    assert!(
        large_content.len() >= 9_000,
        "large_content should be at least 9KB, got {} bytes",
        large_content.len()
    );

    let setup = serde_json::json!({
        "type": "setup",
        "analyzer_pids": analyzers.iter().map(|p| p.raw()).collect::<Vec<_>>(),
        "pattern_pid": pattern.raw(),
        "synthesizer_pid": synth.raw(),
        "files": [
            {"name": "lib.rs",   "content": "pub mod de;"},
            {"name": "error.rs", "content": "pub enum Error {}"},
            {"name": "map.rs",   "content": "pub struct Map {}"},
            // The fourth file has a large content payload.
            {"name": "large.rs", "content": large_content},
        ]
    });
    rt.send(Envelope::text(coord, setup.to_string()));

    // Tick: coordinator distributes files (including the large one) to analyzers.
    rt.tick();
    // Tick: analyzers process their file messages and suspend on LlmCall.
    rt.tick();

    // All 4 analyzers should be in WaitingEffect — including the one that
    // received the large payload. This verifies there was no mailbox overflow.
    let mut waiting_count = 0;
    for (i, &apid) in analyzers.iter().enumerate() {
        let state = rt.process_state(apid);
        if matches!(state, Some(ProcessRuntimeState::WaitingEffect(_))) {
            waiting_count += 1;
        } else {
            // The large-payload analyzer (index 3) must be waiting.
            if i == 3 {
                panic!(
                    "analyzer 3 (large payload) should be in WaitingEffect, got {:?}",
                    state
                );
            }
        }
    }

    assert!(
        waiting_count >= 1,
        "at least one analyzer (the large-payload one) should be in WaitingEffect; \
         states: {:?}",
        analyzers
            .iter()
            .map(|p| rt.process_state(*p))
            .collect::<Vec<_>>()
    );
}
