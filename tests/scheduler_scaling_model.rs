//! Scheduler scaling model tests — validates how 1000 AI agents
//! behave under ZeptoRT's turn-based scheduler.
//!
//! These are the ZeptoRT equivalents of the ZeptoBeam tests that
//! proved BEAM-style reduction counting is irrelevant for agent
//! workloads. Here we verify that ZeptoRT's design fixes those
//! specific problems:
//!
//! 1. Effects are first-class (Suspend, not hidden NIF calls)
//! 2. Budget gates block effects before dispatch, not after
//! 3. All ready processes are stepped per tick (not 1-per-tick)
//! 4. The scheduler is never idle-spinning
//! 5. Effect results wake processes correctly

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;

use zeptort::{
    core::{
        behavior::StepBehavior,
        effect::{EffectKind, EffectRequest, EffectResult, EffectStatus},
        message::{Envelope, EnvelopePayload},
        step_result::StepResult,
        turn_context::TurnContext,
    },
    error::Reason,
    kernel::{
        process_table::ProcessRuntimeState,
        runtime::{BudgetState, SchedulerRuntime},
    },
    pid::Pid,
};

// ────────────────────────────────────────────
// Test behaviors
// ────────────────────────────────────────────

/// Simulates an AI agent: receives a message, suspends with
/// an LLM call effect, handles the result.
struct LlmAgentBehavior {
    waiting: bool,
}

impl StepBehavior for LlmAgentBehavior {
    fn init(&mut self, _cp: Option<Vec<u8>>) -> StepResult {
        StepResult::Continue
    }

    fn handle(&mut self, msg: Envelope, _ctx: &mut TurnContext) -> StepResult {
        match (&self.waiting, &msg.payload) {
            (false, EnvelopePayload::User(_)) => {
                self.waiting = true;
                StepResult::Suspend(EffectRequest::new(
                    EffectKind::LlmCall,
                    serde_json::json!({"prompt": "hello"}),
                ))
            }
            (true, EnvelopePayload::Effect(result)) => {
                self.waiting = false;
                if result.status == EffectStatus::Succeeded {
                    StepResult::Done(Reason::Normal)
                } else {
                    StepResult::Done(Reason::Custom(
                        "effect failed".into(),
                    ))
                }
            }
            _ => StepResult::Continue,
        }
    }

    fn terminate(&mut self, _reason: &Reason) {}
}

/// Simple counter behavior — processes messages without I/O.
struct CounterBehavior {
    count: Arc<AtomicU32>,
}

impl StepBehavior for CounterBehavior {
    fn init(&mut self, _cp: Option<Vec<u8>>) -> StepResult {
        StepResult::Continue
    }
    fn handle(&mut self, _msg: Envelope, _ctx: &mut TurnContext) -> StepResult {
        self.count.fetch_add(1, Ordering::Relaxed);
        StepResult::Continue
    }
    fn terminate(&mut self, _reason: &Reason) {}
}

// ────────────────────────────────────────────
// Test 1: Effect suspension is explicit, not a scheduler hack
//
// In ZeptoBeam: IoRequest breaks the dispatch loop as a side
// effect — the scheduler doesn't model effects as a state.
// In ZeptoRT: Suspend(EffectRequest) is a first-class
// StepResult that transitions the process to WaitingEffect.
// ────────────────────────────────────────────

#[test]
fn test_suspend_is_first_class_process_state() {
    let mut rt = SchedulerRuntime::new();

    let pid = rt.spawn(Box::new(LlmAgentBehavior { waiting: false }));
    rt.send(Envelope::text(pid, "trigger"));

    rt.tick();

    // Process should be in WaitingEffect — a dedicated state,
    // not "Waiting" overloaded for both mailbox-empty and I/O.
    let state = rt.process_state(pid).unwrap();
    assert!(
        matches!(state, ProcessRuntimeState::WaitingEffect(_)),
        "process should be in WaitingEffect, got {:?}",
        state
    );
}

// ────────────────────────────────────────────
// Test 2: All ready processes are stepped in one tick
//
// In ZeptoBeam: one process per tick. 1000 agents = 1000 ticks.
// In ZeptoRT: tick() drains the entire ready queue.
// ────────────────────────────────────────────

#[test]
fn test_all_ready_processes_stepped_in_one_tick() {
    let mut rt = SchedulerRuntime::new();
    let total = Arc::new(AtomicU32::new(0));

    let mut pids = Vec::new();
    for _ in 0..1000 {
        let counter = total.clone();
        let pid = rt.spawn(Box::new(CounterBehavior { count: counter }));
        rt.send(Envelope::text(pid, "work"));
        pids.push(pid);
    }

    // ONE tick should process all 1000
    let stepped = rt.tick();

    assert_eq!(
        stepped, 1000,
        "all 1000 processes should be stepped in a single tick, got {}",
        stepped
    );
    assert_eq!(
        total.load(Ordering::Relaxed),
        1000,
        "all 1000 messages should be processed"
    );
}

// ────────────────────────────────────────────
// Test 3: Scheduler returns 0 (not spin-loops) when idle
//
// In ZeptoBeam: tick() returns false but must be called
// repeatedly in a hot loop while agents wait on I/O.
// In ZeptoRT: tick() returns 0 stepped, and run() breaks
// out of its loop immediately.
//
// Note: newly spawned processes start as Ready (init runs),
// so we first let init run, then verify idle behavior.
// ────────────────────────────────────────────

#[test]
fn test_scheduler_stops_when_idle() {
    let mut rt = SchedulerRuntime::new();

    // Spawn agents, let init() run
    for _ in 0..100 {
        rt.spawn(Box::new(LlmAgentBehavior { waiting: false }));
    }
    rt.tick(); // init() runs, processes go to WaitingMessage

    // Now all agents are waiting — scheduler should be idle
    let stepped = rt.tick();
    assert_eq!(stepped, 0, "no processes should be stepped when all are WaitingMessage");

    // run() should exit immediately (not loop 1000 times)
    let total = rt.run(1000);
    assert_eq!(
        total, 0,
        "run() should exit immediately when no work exists"
    );
}

// ────────────────────────────────────────────
// Test 4: Budget gate blocks effects BEFORE dispatch
//
// In ZeptoBeam: budget is tracked after the fact, outside
// the scheduler. The scheduler dispatches blindly.
// In ZeptoRT: should_block_effect() prevents dispatch and
// delivers a failure result immediately.
// ────────────────────────────────────────────

#[test]
fn test_budget_blocks_effect_before_dispatch() {
    let budget = BudgetState {
        usd_remaining: 0.0,
        token_remaining: 0,
    };

    let mut rt = SchedulerRuntime::new().with_budget(budget);
    let pid = rt.spawn(Box::new(LlmAgentBehavior { waiting: false }));

    rt.send(Envelope::text(pid, "trigger expensive call"));
    rt.tick(); // Agent suspends with LlmCall
    rt.tick(); // Runtime blocks effect, delivers failure

    // Budget violation should be recorded
    let violations = rt.take_budget_violations();
    assert_eq!(
        violations.len(),
        1,
        "budget gate should block the LLM call"
    );
    assert!(matches!(violations[0].effect_kind, EffectKind::LlmCall));

    // Process should have received failure and exited
    let completed = rt.take_completed();
    assert_eq!(completed.len(), 1);
    assert_eq!(completed[0].0, pid);
}

// ────────────────────────────────────────────
// Test 5: Effect result delivery wakes WaitingEffect process
//
// In ZeptoBeam: IoResponse is a regular message, process
// goes from Waiting → Runnable.
// In ZeptoRT: EffectResult is delivered to the specific
// WaitingEffect process, transitioning it to Ready.
// ────────────────────────────────────────────

#[test]
fn test_effect_result_wakes_process() {
    let mut rt = SchedulerRuntime::new();
    let pid = rt.spawn(Box::new(LlmAgentBehavior { waiting: false }));

    rt.send(Envelope::text(pid, "trigger"));
    rt.tick(); // Suspends with effect

    // Verify it's waiting on the effect
    let state = rt.process_state(pid).unwrap();
    assert!(matches!(state, ProcessRuntimeState::WaitingEffect(_)));

    // Manually deliver an effect result (simulating reactor)
    let effect_id = match state {
        ProcessRuntimeState::WaitingEffect(eid) => eid,
        _ => unreachable!(),
    };
    rt.deliver_effect_result(EffectResult::success(
        zeptort::core::effect::EffectId::from_raw(effect_id),
        serde_json::json!({"response": "4"}),
    ));

    // tick should now step the process
    let stepped = rt.tick();
    assert!(stepped > 0, "process should be runnable after effect delivery");

    // Process handled the result and completed
    let completed = rt.take_completed();
    assert_eq!(completed.len(), 1);
    assert!(matches!(completed[0].1, Reason::Normal));
}

// ────────────────────────────────────────────
// Test 6: 1000 agents suspend + resume cycle
//
// The full lifecycle: spawn 1000 → all suspend on LlmCall →
// deliver results → all complete. In ZeptoRT this is 3 ticks,
// not 3000.
// ────────────────────────────────────────────

#[test]
fn test_1000_agents_suspend_resume_cycle() {
    let mut rt = SchedulerRuntime::new();

    let mut pids = Vec::new();
    for _ in 0..1000 {
        let pid = rt.spawn(Box::new(LlmAgentBehavior { waiting: false }));
        rt.send(Envelope::text(pid, "go"));
        pids.push(pid);
    }

    // Tick 1: all 1000 process their message and suspend
    let stepped = rt.tick();
    assert_eq!(stepped, 1000, "all should be stepped in tick 1");

    // All should be WaitingEffect
    let waiting = pids
        .iter()
        .filter(|pid| {
            matches!(
                rt.process_state(**pid),
                Some(ProcessRuntimeState::WaitingEffect(_))
            )
        })
        .count();
    assert_eq!(waiting, 1000, "all 1000 should be WaitingEffect");

    // Deliver effect results to all
    for pid in &pids {
        let state = rt.process_state(*pid).unwrap();
        if let ProcessRuntimeState::WaitingEffect(eid) = state {
            rt.deliver_effect_result(EffectResult::success(
                zeptort::core::effect::EffectId::from_raw(eid),
                serde_json::json!({"response": "done"}),
            ));
        }
    }

    // Tick 2: all 1000 process their effect result and exit
    let stepped = rt.tick();
    assert_eq!(stepped, 1000, "all should be stepped in tick 2");

    let completed = rt.take_completed();
    assert_eq!(completed.len(), 1000, "all 1000 should have completed");

    let normal_exits = completed
        .iter()
        .filter(|(_, reason)| matches!(reason, Reason::Normal))
        .count();
    assert_eq!(normal_exits, 1000, "all should exit normally");
}

// ────────────────────────────────────────────
// Test 7: Reduction preemption works for CPU-heavy agents
//
// Unlike ZeptoBeam where reductions never trigger for IO
// agents, ZeptoRT's max_reductions per tick is still useful
// for the rare CPU-heavy behavior (many messages, no effects).
// Set max_reductions=10 and verify preemption happens.
// ────────────────────────────────────────────

#[test]
fn test_reduction_preemption_still_works_for_cpu_heavy() {
    let mut rt = SchedulerRuntime::new().with_max_reductions(10);
    let count = Arc::new(AtomicU32::new(0));

    let pid = rt.spawn(Box::new(CounterBehavior {
        count: count.clone(),
    }));

    // Queue 100 messages
    for i in 0..100 {
        rt.send(Envelope::text(pid, format!("msg-{i}")));
    }

    // One tick with max_reductions=10 should process at most 10
    rt.tick();

    let processed = count.load(Ordering::Relaxed);
    assert!(
        processed <= 10,
        "max_reductions=10 should preempt after ~10, got {}",
        processed
    );
    assert!(
        processed > 0,
        "should have processed at least 1 message"
    );

    // Run remaining ticks to finish all messages
    rt.run(100);
    assert_eq!(
        count.load(Ordering::Relaxed),
        100,
        "all 100 messages should eventually be processed"
    );
}
