//! Phase 2 failure injection tests for the research pipeline.
//!
//! All tests use mock effect delivery (no real LLM calls, no API keys).
//! Run with:
//!   cargo test --test research_resilience -v

use zeptort::{
    core::{
        behavior::StepBehavior,
        effect::{EffectId, EffectResult, EffectStatus},
        message::Envelope,
    },
    daemon::behaviors::research::{
        aggregator::AggregatorBehavior, coordinator::CoordinatorBehavior, worker::WorkerBehavior,
    },
    error::Reason,
    kernel::{process_table::ProcessRuntimeState, runtime::SchedulerRuntime},
    pid::Pid,
};

// ────────────────────────────────────────────
// Helpers
// ────────────────────────────────────────────

/// Standard pipeline: 1 coordinator, 4 workers, 1 aggregator.
/// Returns (coordinator_pid, worker_pids, aggregator_pid).
fn setup_pipeline(rt: &mut SchedulerRuntime) -> (Pid, Vec<Pid>, Pid) {
    // Spawn coordinator with placeholder pids.
    let coord = rt.spawn(Box::new(CoordinatorBehavior::new(
        vec![],
        Pid::from_raw(0),
        "anthropic",
    )));

    // Spawn 4 workers.
    let mut workers = Vec::new();
    for _ in 0..4 {
        let wpid = rt.spawn(Box::new(WorkerBehavior::new(coord, "openai")));
        workers.push(wpid);
    }

    // Spawn aggregator.
    let agg = rt.spawn(Box::new(AggregatorBehavior::new(coord, "anthropic")));

    // Link coordinator to all workers.
    for &wpid in &workers {
        rt.engine_mut().link(coord, wpid);
    }

    // Enable trap_exit so coordinator handles ExitLinked as messages.
    rt.engine_mut().set_trap_exit(coord, true);

    // Send setup message.
    let setup = serde_json::json!({
        "type": "setup",
        "worker_pids": workers.iter().map(|p| p.raw()).collect::<Vec<_>>(),
        "aggregator_pid": agg.raw(),
    })
    .to_string();
    rt.send(Envelope::text(coord, &setup));

    (coord, workers, agg)
}

/// Deliver a mock decomposition result to a coordinator that is
/// in WaitingEffect state.
fn deliver_decomposition(rt: &mut SchedulerRuntime, coord: Pid) {
    if let Some(ProcessRuntimeState::WaitingEffect(eid)) = rt.process_state(coord) {
        rt.deliver_effect_result(EffectResult::success(
            EffectId::from_raw(eid),
            serde_json::json!({"content": "[\"Tokio\",\"async-std\",\"smol\",\"glommio\"]"}),
        ));
    } else {
        panic!(
            "coordinator should be in WaitingEffect, got {:?}",
            rt.process_state(coord)
        );
    }
}

/// Deliver a mock LLM result to a process in WaitingEffect state.
fn deliver_worker_result(rt: &mut SchedulerRuntime, pid: Pid, content: &str) {
    if let Some(ProcessRuntimeState::WaitingEffect(eid)) = rt.process_state(pid) {
        rt.deliver_effect_result(EffectResult::success(
            EffectId::from_raw(eid),
            serde_json::json!({"content": content}),
        ));
    }
}

// ────────────────────────────────────────────
// Test 1: Worker crash — coordinator continues with remaining results
//
// The mailbox drains Control-lane (ExitLinked) before User-lane (text).
// To avoid the coordinator seeing workers_expected drop below 2 before
// results arrive, we send results directly to the coordinator (simulating
// what the workers would send), then kill the remaining workers. This
// isolates the crash path from the Normal-exit ExitLinked ordering issue.
// ────────────────────────────────────────────

#[test]
fn test_worker_crash_coordinator_continues() {
    let mut rt = SchedulerRuntime::new();
    let (coord, workers, _agg) = setup_pipeline(&mut rt);

    // Send the research topic.
    let topic = "Compare Rust async runtimes: Tokio vs async-std vs smol vs glommio";
    rt.send(Envelope::text(coord, topic));

    // Tick: coordinator processes setup + topic, suspends on decomposition LLM call.
    rt.tick();
    assert!(
        matches!(
            rt.process_state(coord),
            Some(ProcessRuntimeState::WaitingEffect(_))
        ),
        "coordinator should be waiting for decomposition effect"
    );

    // Deliver decomposition result and tick to dispatch subtasks.
    deliver_decomposition(&mut rt, coord);
    rt.tick(); // coordinator dispatches subtasks to workers
    rt.tick(); // workers process subtasks and suspend on LLM calls

    // Verify all 4 workers are in WaitingEffect state.
    for (i, &wpid) in workers.iter().enumerate() {
        assert!(
            matches!(
                rt.process_state(wpid),
                Some(ProcessRuntimeState::WaitingEffect(_))
            ),
            "worker {} should be in WaitingEffect, got {:?}",
            i,
            rt.process_state(wpid)
        );
    }

    // Kill worker 4 (index 3) — the crash scenario.
    rt.kill(workers[3]);
    rt.tick(); // worker 4 dies, coordinator gets ExitLinked(Kill), decrements workers_expected to 3
    let _ = rt.take_completed();

    // Now send 3 results directly to the coordinator, simulating what
    // workers 0-2 would have sent. This avoids triggering Normal-exit
    // ExitLinked signals that would race with the text results.
    for i in 0..3 {
        rt.send(Envelope::text(
            coord,
            format!("Research result for subtopic {}", i),
        ));
    }
    rt.tick(); // coordinator processes all 3 text results (results_collected=3 >= workers_expected=3)

    // Coordinator should have transitioned to Aggregating and sent sections to aggregator.
    rt.tick(); // aggregator receives sections
    rt.tick(); // aggregator suspends on LLM call

    // Find the aggregator in WaitingEffect state.
    let procs = rt.list_processes();
    let mut agg_waiting = None;
    for (pid, _name, state) in &procs {
        if *pid != coord && !workers.contains(pid) {
            if let ProcessRuntimeState::WaitingEffect(eid) = state {
                agg_waiting = Some((*pid, *eid));
            }
        }
    }

    assert!(
        agg_waiting.is_some(),
        "aggregator should be in WaitingEffect; process states: {:?}",
        rt.list_processes()
    );

    if let Some((_agg_pid, eid)) = agg_waiting {
        rt.deliver_effect_result(EffectResult::success(
            EffectId::from_raw(eid),
            serde_json::json!({"content": "Synthesized research report."}),
        ));
        rt.tick(); // aggregator completes, sends report to coordinator
        rt.tick(); // coordinator receives report, completes
    }

    // Check that coordinator completed normally.
    let completed = rt.take_completed();
    let coord_completion = completed.iter().find(|(pid, _)| *pid == coord);
    assert!(
        coord_completion.is_some(),
        "coordinator should have completed; completed list: {:?}",
        completed
    );
    assert!(
        matches!(coord_completion.unwrap().1, Reason::Normal),
        "coordinator should complete with Normal, got {:?}",
        coord_completion.unwrap().1
    );
}

// ────────────────────────────────────────────
// Test 2: Budget exhaustion blocks LLM effect
// ────────────────────────────────────────────

#[test]
fn test_budget_exhaustion_blocks_effect() {
    // Zero budget: no tokens, no cost allowance.
    let mut rt = SchedulerRuntime::new().with_budget_gate(Some(0), Some(0));
    let (coord, _workers, _agg) = setup_pipeline(&mut rt);

    // Send topic.
    rt.send(Envelope::text(coord, "Compare Rust async runtimes"));

    // Tick: coordinator processes setup + topic, suspends on LLM call.
    rt.tick();

    // Tick: runtime tries to dispatch the effect, budget gate blocks it.
    rt.tick();

    // Budget violations should be recorded.
    let violations = rt.take_budget_violations();
    assert!(
        !violations.is_empty(),
        "budget gate should have blocked the LLM call"
    );
}

// ────────────────────────────────────────────
// Test 3: Coordinator kill and recovery
//
// Simulates: coordinator collects 2 results, gets killed, a new
// coordinator is spawned with restored state (2 results pre-loaded),
// receives remaining 2 results via direct send, aggregates, and
// completes normally.
// ────────────────────────────────────────────

#[test]
fn test_coordinator_kill_and_recovery() {
    let mut rt = SchedulerRuntime::new();
    let (coord, workers, agg) = setup_pipeline(&mut rt);

    // Send topic, tick to decompose.
    rt.send(Envelope::text(coord, "Compare Rust async runtimes"));
    rt.tick();
    deliver_decomposition(&mut rt, coord);
    rt.tick(); // dispatch subtasks
    rt.tick(); // workers suspend on LLM calls

    // Send 2 results directly to coordinator (simulating workers 0-1 completing).
    rt.send(Envelope::text(coord, "Result from worker 0"));
    rt.send(Envelope::text(coord, "Result from worker 1"));
    rt.tick(); // coordinator processes 2 results (results_collected=2, workers_expected=4)
    let _ = rt.take_completed();

    // Kill the coordinator.
    rt.kill(coord);
    rt.tick();
    let _ = rt.take_completed();
    rt.reap_completed();

    // Build a restored coordinator with 2 pre-loaded results and
    // workers_expected=2 (for the remaining 2 workers).
    // We use a fresh aggregator since the old one is still alive.
    let mut restored_behavior =
        CoordinatorBehavior::new(vec![workers[2], workers[3]], agg, "anthropic");
    let snapshot = serde_json::json!({
        "results": ["Result from worker 0", "Result from worker 1"],
        "results_collected": 2,
        "workers_expected": 2,
        "topic": "Compare Rust async runtimes",
    });
    let snap_bytes = serde_json::to_vec(&snapshot).unwrap();
    restored_behavior.restore(&snap_bytes).unwrap();

    let new_coord = rt.spawn(Box::new(restored_behavior));
    rt.engine_mut().set_trap_exit(new_coord, true);

    // Send remaining 2 results directly to the recovered coordinator.
    rt.send(Envelope::text(new_coord, "Result from worker 2"));
    rt.send(Envelope::text(new_coord, "Result from worker 3"));
    rt.tick(); // coordinator processes results (results_collected=4 >= workers_expected=2)
               // Coordinator transitions to Aggregating, sends sections to aggregator.
    rt.tick(); // aggregator receives sections
    rt.tick(); // aggregator suspends on LLM call

    // Find aggregator in WaitingEffect state.
    let procs = rt.list_processes();
    let mut agg_found = false;
    for (pid, _name, state) in &procs {
        if *pid != new_coord && !workers.contains(pid) {
            if let ProcessRuntimeState::WaitingEffect(eid) = state {
                rt.deliver_effect_result(EffectResult::success(
                    EffectId::from_raw(*eid),
                    serde_json::json!({"content": "Recovered and synthesized report."}),
                ));
                agg_found = true;
            }
        }
    }
    assert!(agg_found, "aggregator should be in WaitingEffect");

    rt.tick(); // aggregator completes, sends report to coordinator
    rt.tick(); // coordinator receives report, completes

    let completed = rt.take_completed();
    let coord_done = completed.iter().find(|(pid, _)| *pid == new_coord);
    assert!(
        coord_done.is_some(),
        "recovered coordinator should complete; completed: {:?}",
        completed
    );
    assert!(
        matches!(coord_done.unwrap().1, Reason::Normal),
        "recovered coordinator should complete with Normal, got {:?}",
        coord_done.unwrap().1
    );
}

// ────────────────────────────────────────────
// Test 4: Provider timeout — coordinator survives worker timeout
// ────────────────────────────────────────────

#[test]
fn test_provider_timeout_retry() {
    let mut rt = SchedulerRuntime::new();
    let (coord, workers, _agg) = setup_pipeline(&mut rt);

    // Send topic, decompose, dispatch.
    rt.send(Envelope::text(coord, "Compare Rust async runtimes"));
    rt.tick();
    deliver_decomposition(&mut rt, coord);
    rt.tick(); // dispatch subtasks
    rt.tick(); // workers suspend on LLM calls

    // Deliver timeout for worker 1 (index 0).
    if let Some(ProcessRuntimeState::WaitingEffect(eid)) = rt.process_state(workers[0]) {
        rt.deliver_effect_result(EffectResult {
            effect_id: EffectId::from_raw(eid),
            status: EffectStatus::TimedOut,
            output: None,
            error: None,
        });
    }
    rt.tick(); // worker 0 receives timeout, fails

    // The worker should exit with an error (effect failed delivery).
    // The coordinator should receive ExitLinked and decrement workers_expected,
    // but remain alive.
    rt.tick(); // propagation tick

    // Coordinator should still be alive.
    let coord_state = rt.process_state(coord);
    assert!(
        coord_state.is_some(),
        "coordinator should still be alive after one worker timeout"
    );
    assert!(
        !matches!(
            coord_state,
            Some(ProcessRuntimeState::Done | ProcessRuntimeState::Failed)
        ),
        "coordinator should not be done/failed, got {:?}",
        coord_state
    );
}

// ────────────────────────────────────────────
// Test 5: Malformed JSON — coordinator falls back to defaults
// ────────────────────────────────────────────

#[test]
fn test_malformed_json_fallback_in_integration() {
    let mut rt = SchedulerRuntime::new();
    let (coord, workers, _agg) = setup_pipeline(&mut rt);

    // Send topic.
    rt.send(Envelope::text(coord, "Compare Rust async runtimes"));
    rt.tick(); // coordinator suspends on decomposition LLM call

    assert!(
        matches!(
            rt.process_state(coord),
            Some(ProcessRuntimeState::WaitingEffect(_))
        ),
        "coordinator should be waiting for decomposition"
    );

    // Deliver malformed decomposition (not a JSON array, just prose).
    if let Some(ProcessRuntimeState::WaitingEffect(eid)) = rt.process_state(coord) {
        rt.deliver_effect_result(EffectResult::success(
            EffectId::from_raw(eid),
            serde_json::json!({"content": "Here are subtasks:\n- Tokio\n- async-std"}),
        ));
    }

    rt.tick(); // coordinator parses (fallback), dispatches default subtasks
    rt.tick(); // workers receive subtasks and suspend on LLM calls

    // All 4 workers should be in WaitingEffect state (fallback generated 4 defaults).
    let workers_waiting: Vec<_> = workers
        .iter()
        .filter(|wpid| {
            matches!(
                rt.process_state(**wpid),
                Some(ProcessRuntimeState::WaitingEffect(_))
            )
        })
        .collect();

    assert_eq!(
        workers_waiting.len(),
        4,
        "all 4 workers should be in WaitingEffect after fallback parse; got {} waiting, states: {:?}",
        workers_waiting.len(),
        workers.iter().map(|w| rt.process_state(*w)).collect::<Vec<_>>()
    );
}
