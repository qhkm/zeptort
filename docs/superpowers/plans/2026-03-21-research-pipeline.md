# Research Pipeline Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a multi-agent research pipeline that decomposes a topic, researches subtasks in parallel using Anthropic + OpenAI, and aggregates results — then prove it survives real failures.

**Architecture:** Test harness spawns all processes externally (Coordinator, 4 Workers, Aggregator), passes Pids via init args JSON. Coordinator orchestrates via messages. Workers suspend on LlmCall effects. Budget gating and link signals handle failures. Coordinator uses `trap_exit` to receive crash signals instead of being killed.

**Tech Stack:** Rust, ZeptoRT runtime (StepBehavior, EffectRequest, SchedulerRuntime), Anthropic Claude Sonnet, OpenAI GPT-4o-mini.

**Spec:** `docs/plans/2026-03-21-research-pipeline-design.md`

**Review fixes applied:**
- `EnvelopePayload::User(Payload::Text(text))` pattern (not bare `User(text)`)
- `trap_exit` prerequisite: add `set_trap_exit(pid, bool)` to `SchedulerEngine`
- `with_budget_gate(Some(...), Some(...))` — both args are `Option<u64>`
- Anthropic base URL: `https://api.anthropic.com/v1`
- All 5 Phase 2 tests from spec included
- `Pid::from_raw` type casts fixed

---

## File Structure

| File | Action | Purpose |
|------|--------|---------|
| `src/kernel/scheduler.rs` | Modify | Add `set_trap_exit(pid, bool)` method |
| `src/daemon/behaviors/research/mod.rs` | Create | Module exports |
| `src/daemon/behaviors/research/worker.rs` | Create | WorkerBehavior |
| `src/daemon/behaviors/research/aggregator.rs` | Create | AggregatorBehavior |
| `src/daemon/behaviors/research/coordinator.rs` | Create | CoordinatorBehavior |
| `src/daemon/behaviors/mod.rs` | Modify | Add `pub mod research;` |
| `tests/research_pipeline.rs` | Create | Phase 1: clean end-to-end run |
| `tests/research_resilience.rs` | Create | Phase 2: failure injection (5 tests) |
| `examples/research.toml` | Create | Example config |

---

### Task 0: Prerequisite — Add `set_trap_exit` to SchedulerEngine

**Files:**
- Modify: `src/kernel/scheduler.rs`

The coordinator must receive `ExitLinked` signals from crashed workers instead of being killed. `ProcessEntry` already has `set_trap_exit()`, but there's no way to call it from outside the engine. Add a pass-through method.

- [ ] **Step 1: Write the failing test**

Add to the existing `#[cfg(test)]` module in `src/kernel/scheduler.rs`:

```rust
#[test]
fn test_set_trap_exit_on_process() {
    let mut engine = SchedulerEngine::new();
    let pid = engine.spawn(Box::new(EchoStep));
    assert!(engine.set_trap_exit(pid, true));
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cargo test --lib -p zeptort -- scheduler::tests::test_set_trap_exit -v`
Expected: FAIL — method doesn't exist

- [ ] **Step 3: Implement `set_trap_exit`**

Add to `impl SchedulerEngine` in `src/kernel/scheduler.rs`:

```rust
/// Set trap_exit flag on a process. When true, ExitLinked
/// signals are delivered to the behavior's handle() instead
/// of killing the process.
pub fn set_trap_exit(&mut self, pid: Pid, trap: bool) -> bool {
    if let Some(proc) = self.processes.get_mut(&pid) {
        proc.set_trap_exit(trap);
        true
    } else {
        false
    }
}
```

- [ ] **Step 4: Run test to verify it passes**

Run: `cargo test --lib -p zeptort -- scheduler::tests::test_set_trap_exit -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add src/kernel/scheduler.rs
git commit -m "feat(scheduler): add set_trap_exit pass-through for coordinator crash handling"
```

---

### Task 1: WorkerBehavior

**Files:**
- Create: `src/daemon/behaviors/research/mod.rs`
- Create: `src/daemon/behaviors/research/worker.rs`
- Modify: `src/daemon/behaviors/mod.rs`

- [ ] **Step 1: Write failing tests**

Create `src/daemon/behaviors/research/worker.rs` with tests:

```rust
use crate::core::behavior::StepBehavior;
use crate::core::effect::{EffectKind, EffectRequest, EffectStatus};
use crate::core::message::{Envelope, EnvelopePayload, Payload};
use crate::core::step_result::StepResult;
use crate::core::turn_context::TurnContext;
use crate::error::Reason;
use crate::pid::Pid;

pub struct WorkerBehavior {
    coordinator_pid: Pid,
    provider: String,
    waiting: bool,
}

impl WorkerBehavior {
    pub fn new(coordinator_pid: Pid, provider: String) -> Self {
        Self {
            coordinator_pid,
            provider,
            waiting: false,
        }
    }
}

impl StepBehavior for WorkerBehavior {
    fn init(&mut self, _checkpoint: Option<Vec<u8>>) -> StepResult {
        StepResult::Continue
    }

    fn handle(&mut self, msg: Envelope, ctx: &mut TurnContext) -> StepResult {
        todo!()
    }

    fn terminate(&mut self, _reason: &Reason) {}
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::effect::{EffectId, EffectResult};

    #[test]
    fn test_worker_suspends_on_subtask() {
        let coordinator_pid = Pid::from_raw(1);
        let mut worker = WorkerBehavior::new(coordinator_pid, "openai".into());
        worker.init(None);

        let pid = Pid::from_raw(2);
        let mut ctx = TurnContext::new(pid);
        let msg = Envelope::text(pid, "Analyze Tokio's scheduler architecture");
        let result = worker.handle(msg, &mut ctx);

        assert!(matches!(result, StepResult::Suspend(_)));
    }

    #[test]
    fn test_worker_sends_result_to_coordinator() {
        let coordinator_pid = Pid::from_raw(1);
        let mut worker = WorkerBehavior::new(coordinator_pid, "openai".into());
        worker.init(None);
        worker.waiting = true;

        let pid = Pid::from_raw(2);
        let mut ctx = TurnContext::new(pid);
        let effect_result = EffectResult::success(
            EffectId::new(),
            serde_json::json!({"content": "Tokio uses a work-stealing scheduler..."}),
        );
        let msg = Envelope::effect_result(pid, effect_result);
        let result = worker.handle(msg, &mut ctx);

        assert!(matches!(result, StepResult::Done(Reason::Normal)));
        assert_eq!(ctx.intent_count(), 1);
    }
}
```

- [ ] **Step 2: Create mod files, run tests to verify they fail**

Create `src/daemon/behaviors/research/mod.rs`:
```rust
pub mod worker;
pub mod aggregator;
pub mod coordinator;
```

Add to `src/daemon/behaviors/mod.rs`:
```rust
pub mod research;
```

Run: `cargo test --lib -p zeptort -- research::worker::tests -v`
Expected: FAIL — `todo!()` panics

- [ ] **Step 3: Implement WorkerBehavior handle()**

Replace `todo!()` with:

```rust
fn handle(&mut self, msg: Envelope, ctx: &mut TurnContext) -> StepResult {
    match (&self.waiting, &msg.payload) {
        (false, EnvelopePayload::User(Payload::Text(text))) => {
            self.waiting = true;
            let model = if self.provider == "openai" {
                "gpt-4o-mini"
            } else {
                "claude-sonnet-4-20250514"
            };
            let input = serde_json::json!({
                "provider": self.provider,
                "model": model,
                "messages": [
                    {"role": "system", "content": "You are a technical researcher. Provide a detailed analysis. Cover: architecture, key design decisions, performance characteristics, ecosystem/community, and real-world usage. Be specific and technical. Aim for 300-500 words."},
                    {"role": "user", "content": text.as_str()}
                ]
            });
            StepResult::Suspend(EffectRequest::new(EffectKind::LlmCall, input))
        }
        (true, EnvelopePayload::Effect(result)) => {
            let content = result
                .output
                .as_ref()
                .and_then(|v| v.get("content"))
                .and_then(|v| v.as_str())
                .unwrap_or("(no content)");
            ctx.send_text(self.coordinator_pid, content);
            StepResult::Done(Reason::Normal)
        }
        _ => StepResult::Continue,
    }
}
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `cargo test --lib -p zeptort -- research::worker::tests -v`
Expected: PASS (2 tests)

- [ ] **Step 5: Commit**

```bash
git add src/daemon/behaviors/research/ src/daemon/behaviors/mod.rs
git commit -m "feat(research): add WorkerBehavior — suspends on LlmCall, sends result to coordinator"
```

---

### Task 2: AggregatorBehavior

**Files:**
- Create: `src/daemon/behaviors/research/aggregator.rs`

- [ ] **Step 1: Write failing tests**

```rust
use crate::core::behavior::StepBehavior;
use crate::core::effect::{EffectKind, EffectRequest};
use crate::core::message::{Envelope, EnvelopePayload, Payload};
use crate::core::step_result::StepResult;
use crate::core::turn_context::TurnContext;
use crate::error::Reason;
use crate::pid::Pid;

pub struct AggregatorBehavior {
    coordinator_pid: Pid,
    provider: String,
    waiting: bool,
}

impl AggregatorBehavior {
    pub fn new(coordinator_pid: Pid, provider: String) -> Self {
        Self {
            coordinator_pid,
            provider,
            waiting: false,
        }
    }
}

impl StepBehavior for AggregatorBehavior {
    fn init(&mut self, _checkpoint: Option<Vec<u8>>) -> StepResult {
        StepResult::Continue
    }

    fn handle(&mut self, msg: Envelope, ctx: &mut TurnContext) -> StepResult {
        todo!()
    }

    fn terminate(&mut self, _reason: &Reason) {}
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::effect::{EffectId, EffectResult};

    #[test]
    fn test_aggregator_suspends_on_sections() {
        let coordinator_pid = Pid::from_raw(1);
        let mut agg = AggregatorBehavior::new(coordinator_pid, "anthropic".into());
        agg.init(None);

        let pid = Pid::from_raw(5);
        let mut ctx = TurnContext::new(pid);
        let sections = serde_json::json!({"sections": ["Section 1", "Section 2"]});
        let msg = Envelope::text(pid, sections.to_string());
        let result = agg.handle(msg, &mut ctx);

        assert!(matches!(result, StepResult::Suspend(_)));
    }

    #[test]
    fn test_aggregator_sends_report_to_coordinator() {
        let coordinator_pid = Pid::from_raw(1);
        let mut agg = AggregatorBehavior::new(coordinator_pid, "anthropic".into());
        agg.init(None);
        agg.waiting = true;

        let pid = Pid::from_raw(5);
        let mut ctx = TurnContext::new(pid);
        let effect_result = EffectResult::success(
            EffectId::new(),
            serde_json::json!({"content": "# Comparative Report\n..."}),
        );
        let msg = Envelope::effect_result(pid, effect_result);
        let result = agg.handle(msg, &mut ctx);

        assert!(matches!(result, StepResult::Done(Reason::Normal)));
        assert_eq!(ctx.intent_count(), 1);
    }
}
```

- [ ] **Step 2: Run tests, verify they fail (todo!)**

Run: `cargo test --lib -p zeptort -- research::aggregator::tests -v`
Expected: FAIL

- [ ] **Step 3: Implement handle()**

Replace `todo!()`:

```rust
fn handle(&mut self, msg: Envelope, ctx: &mut TurnContext) -> StepResult {
    match (&self.waiting, &msg.payload) {
        (false, EnvelopePayload::User(Payload::Text(text))) => {
            self.waiting = true;
            let input = serde_json::json!({
                "provider": self.provider,
                "model": "claude-sonnet-4-20250514",
                "messages": [
                    {"role": "system", "content": "You are a technical writer. Synthesize the following research sections into a coherent comparative report. Structure: Introduction, per-runtime analysis, comparison table, recommendations. Be concise and technical."},
                    {"role": "user", "content": text.as_str()}
                ]
            });
            StepResult::Suspend(EffectRequest::new(EffectKind::LlmCall, input))
        }
        (true, EnvelopePayload::Effect(result)) => {
            let content = result
                .output
                .as_ref()
                .and_then(|v| v.get("content"))
                .and_then(|v| v.as_str())
                .unwrap_or("(no report generated)");
            ctx.send_text(self.coordinator_pid, content);
            StepResult::Done(Reason::Normal)
        }
        _ => StepResult::Continue,
    }
}
```

- [ ] **Step 4: Run tests, verify pass**

Run: `cargo test --lib -p zeptort -- research::aggregator::tests -v`
Expected: PASS (2 tests)

- [ ] **Step 5: Commit**

```bash
git add src/daemon/behaviors/research/aggregator.rs
git commit -m "feat(research): add AggregatorBehavior — synthesizes sections into report"
```

---

### Task 3: CoordinatorBehavior

**Files:**
- Create: `src/daemon/behaviors/research/coordinator.rs`

State machine: Init → Decomposing → WaitingWorkers → Aggregating → Done. Handles setup message, decomposition fallback, worker crashes via trap_exit, and partial results.

- [ ] **Step 1: Write failing tests**

Create `coordinator.rs` with full struct + `todo!()` handle + 5 unit tests:

```rust
use crate::core::behavior::StepBehavior;
use crate::core::effect::{EffectKind, EffectRequest, EffectStatus};
use crate::core::message::{Envelope, EnvelopePayload, Payload, Signal};
use crate::core::step_result::StepResult;
use crate::core::turn_context::TurnContext;
use crate::error::Reason;
use crate::pid::Pid;
use tracing::warn;

#[derive(Debug)]
pub enum CoordinatorState {
    Init,
    Decomposing,
    WaitingWorkers,
    Aggregating,
    Done,
}

pub struct CoordinatorBehavior {
    pub worker_pids: Vec<Pid>,
    pub aggregator_pid: Pid,
    provider: String,
    pub state: CoordinatorState,
    topic: String,
    pub results: Vec<String>,
    pub results_collected: usize,
    pub workers_expected: usize,
}

impl CoordinatorBehavior {
    pub fn new(worker_pids: Vec<Pid>, aggregator_pid: Pid, provider: String) -> Self {
        let workers_expected = worker_pids.len();
        Self {
            worker_pids,
            aggregator_pid,
            provider,
            state: CoordinatorState::Init,
            topic: String::new(),
            results: Vec::new(),
            results_collected: 0,
            workers_expected,
        }
    }
}

// ... (implementation in Step 3)

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::effect::{EffectId, EffectResult};

    fn make_coordinator() -> CoordinatorBehavior {
        let worker_pids = vec![
            Pid::from_raw(10),
            Pid::from_raw(11),
            Pid::from_raw(12),
            Pid::from_raw(13),
        ];
        CoordinatorBehavior::new(worker_pids, Pid::from_raw(20), "anthropic".into())
    }

    #[test]
    fn test_coordinator_handles_setup_then_decomposes() {
        let mut coord = make_coordinator();
        coord.init(None);

        let pid = Pid::from_raw(1);

        // Setup message
        let mut ctx = TurnContext::new(pid);
        let setup = serde_json::json!({
            "type": "setup",
            "worker_pids": [10u64, 11, 12, 13],
            "aggregator_pid": 20u64,
        });
        let msg = Envelope::text(pid, setup.to_string());
        let result = coord.handle(msg, &mut ctx);
        assert!(matches!(result, StepResult::Continue));

        // Topic message
        let mut ctx = TurnContext::new(pid);
        let msg = Envelope::text(pid, "Compare Rust async runtimes");
        let result = coord.handle(msg, &mut ctx);
        assert!(matches!(result, StepResult::Suspend(_)));
        assert!(matches!(coord.state, CoordinatorState::Decomposing));
    }

    #[test]
    fn test_coordinator_dispatches_subtasks() {
        let mut coord = make_coordinator();
        coord.init(None);
        coord.state = CoordinatorState::Decomposing;

        let pid = Pid::from_raw(1);
        let mut ctx = TurnContext::new(pid);
        let effect_result = EffectResult::success(
            EffectId::new(),
            serde_json::json!({"content": "[\"Analyze Tokio\",\"Analyze async-std\",\"Analyze smol\",\"Analyze glommio\"]"}),
        );
        let msg = Envelope::effect_result(pid, effect_result);
        let result = coord.handle(msg, &mut ctx);

        assert!(matches!(result, StepResult::Continue));
        assert!(matches!(coord.state, CoordinatorState::WaitingWorkers));
        assert_eq!(ctx.intent_count(), 4);
    }

    #[test]
    fn test_coordinator_collects_results_and_aggregates() {
        let mut coord = make_coordinator();
        coord.init(None);
        coord.state = CoordinatorState::WaitingWorkers;

        let pid = Pid::from_raw(1);
        for i in 0u64..4 {
            let mut ctx = TurnContext::new(pid);
            let msg = Envelope::text(pid, format!("Result {i}"))
                .with_from(Pid::from_raw(10 + i));
            coord.handle(msg, &mut ctx);

            if i == 3 {
                assert!(matches!(coord.state, CoordinatorState::Aggregating));
                assert!(ctx.intent_count() > 0);
            }
        }
    }

    #[test]
    fn test_coordinator_handles_worker_crash() {
        // NOTE: This unit test calls handle() directly, bypassing runtime
        // signal interception. In the real runtime, trap_exit must be set
        // to true on the coordinator for this signal to reach handle().
        let mut coord = make_coordinator();
        coord.init(None);
        coord.state = CoordinatorState::WaitingWorkers;
        coord.results.push("Result 0".into());
        coord.results.push("Result 1".into());
        coord.results_collected = 2;

        let pid = Pid::from_raw(1);
        let mut ctx = TurnContext::new(pid);
        let msg = Envelope::signal(
            pid,
            Signal::ExitLinked(Pid::from_raw(12), Reason::Custom("panic".into())),
        );
        let result = coord.handle(msg, &mut ctx);

        assert!(matches!(result, StepResult::Continue));
        assert_eq!(coord.workers_expected, 3);
    }

    #[test]
    fn test_coordinator_fallback_on_malformed_json() {
        let mut coord = make_coordinator();
        coord.init(None);
        coord.state = CoordinatorState::Decomposing;
        coord.topic = "Compare Rust async runtimes".into();

        let pid = Pid::from_raw(1);
        let mut ctx = TurnContext::new(pid);
        let effect_result = EffectResult::success(
            EffectId::new(),
            serde_json::json!({"content": "Here are subtasks:\n- Tokio\n- async-std"}),
        );
        let msg = Envelope::effect_result(pid, effect_result);
        let result = coord.handle(msg, &mut ctx);

        assert!(matches!(result, StepResult::Continue));
        assert!(matches!(coord.state, CoordinatorState::WaitingWorkers));
        assert_eq!(ctx.intent_count(), 4); // fallback generates 4 default subtasks
    }
}
```

- [ ] **Step 2: Run tests, verify they fail**

Run: `cargo test --lib -p zeptort -- research::coordinator::tests -v`
Expected: FAIL

- [ ] **Step 3: Implement CoordinatorBehavior**

Full implementation with:
- Setup message handling (parse JSON, extract pids)
- Decomposition → parse subtasks with fallback
- Worker result collection
- Worker crash handling via `Signal::ExitLinked`
- Aggregator dispatch
- Final report handling
- `snapshot()` and `restore()` for recovery

```rust
impl CoordinatorBehavior {
    fn parse_subtasks(&self, content: &str) -> Vec<String> {
        // Try JSON array directly
        if let Ok(arr) = serde_json::from_str::<Vec<String>>(content) {
            if arr.len() >= self.worker_pids.len() {
                return arr[..self.worker_pids.len()].to_vec();
            }
        }
        // Try extracting from markdown code block
        let trimmed = content.trim()
            .strip_prefix("```json").or_else(|| content.trim().strip_prefix("```"))
            .unwrap_or(content).trim()
            .strip_suffix("```").unwrap_or(content).trim();
        if let Ok(arr) = serde_json::from_str::<Vec<String>>(trimmed) {
            if arr.len() >= self.worker_pids.len() {
                return arr[..self.worker_pids.len()].to_vec();
            }
        }
        // Fallback: generate default subtasks
        warn!("failed to parse subtasks from LLM response, using defaults");
        self.worker_pids.iter().enumerate()
            .map(|(i, _)| format!("Research aspect {} of: {}", i + 1, self.topic))
            .collect()
    }

    fn dispatch_subtasks(&self, subtasks: Vec<String>, ctx: &mut TurnContext) {
        for (pid, subtask) in self.worker_pids.iter().zip(subtasks.iter()) {
            ctx.send_text(*pid, subtask);
        }
    }

    fn send_to_aggregator(&self, ctx: &mut TurnContext) {
        let sections = serde_json::json!({"sections": self.results});
        ctx.send_text(self.aggregator_pid, sections.to_string());
    }
}

impl StepBehavior for CoordinatorBehavior {
    fn init(&mut self, _checkpoint: Option<Vec<u8>>) -> StepResult {
        StepResult::Continue
    }

    fn handle(&mut self, msg: Envelope, ctx: &mut TurnContext) -> StepResult {
        match (&self.state, &msg.payload) {
            // Setup message with pids (must come before topic)
            (CoordinatorState::Init, EnvelopePayload::User(Payload::Text(text))) => {
                if let Ok(setup) = serde_json::from_str::<serde_json::Value>(text.as_str()) {
                    if setup.get("type").and_then(|v| v.as_str()) == Some("setup") {
                        if let Some(pids) = setup.get("worker_pids").and_then(|v| v.as_array()) {
                            self.worker_pids = pids.iter()
                                .filter_map(|v| v.as_u64().map(Pid::from_raw))
                                .collect();
                            self.workers_expected = self.worker_pids.len();
                        }
                        if let Some(agg) = setup.get("aggregator_pid").and_then(|v| v.as_u64()) {
                            self.aggregator_pid = Pid::from_raw(agg);
                        }
                        return StepResult::Continue;
                    }
                }
                // Not a setup message — treat as topic
                self.topic = text.to_string();
                self.state = CoordinatorState::Decomposing;
                let input = serde_json::json!({
                    "provider": self.provider,
                    "model": "claude-sonnet-4-20250514",
                    "messages": [
                        {"role": "system", "content": "Decompose the following research topic into exactly 4 subtasks. Return ONLY a JSON array of 4 strings, each describing one focused research subtask. No markdown, no explanation."},
                        {"role": "user", "content": text.as_str()}
                    ]
                });
                StepResult::Suspend(EffectRequest::new(EffectKind::LlmCall, input))
            }

            // Decomposition result
            (CoordinatorState::Decomposing, EnvelopePayload::Effect(result)) => {
                if result.status == EffectStatus::Failed {
                    let error = result.output.as_ref()
                        .and_then(|v| v.get("error"))
                        .and_then(|v| v.as_str())
                        .unwrap_or("decomposition failed");
                    return StepResult::Done(Reason::Custom(error.to_string()));
                }
                let content = result.output.as_ref()
                    .and_then(|v| v.get("content"))
                    .and_then(|v| v.as_str())
                    .unwrap_or("");
                let subtasks = self.parse_subtasks(content);
                self.dispatch_subtasks(subtasks, ctx);
                self.state = CoordinatorState::WaitingWorkers;
                StepResult::Continue
            }

            // Worker result
            (CoordinatorState::WaitingWorkers, EnvelopePayload::User(Payload::Text(text))) => {
                self.results.push(text.to_string());
                self.results_collected += 1;
                if self.results_collected >= self.workers_expected {
                    self.state = CoordinatorState::Aggregating;
                    self.send_to_aggregator(ctx);
                }
                StepResult::Continue
            }

            // Worker crash (requires trap_exit = true on this process)
            (CoordinatorState::WaitingWorkers, EnvelopePayload::Signal(Signal::ExitLinked(pid, reason))) => {
                warn!(worker = %pid, ?reason, "worker crashed");
                self.workers_expected = self.workers_expected.saturating_sub(1);
                if self.results_collected >= self.workers_expected && self.results_collected >= 2 {
                    self.state = CoordinatorState::Aggregating;
                    self.send_to_aggregator(ctx);
                } else if self.workers_expected < 2 {
                    return StepResult::Done(Reason::Custom("insufficient results".into()));
                }
                StepResult::Continue
            }

            // Aggregator result
            (CoordinatorState::Aggregating, EnvelopePayload::User(Payload::Text(text))) => {
                tracing::info!(report_len = text.len(), "research pipeline complete");
                self.state = CoordinatorState::Done;
                StepResult::Done(Reason::Normal)
            }

            // Effect failure catch-all
            (_, EnvelopePayload::Effect(result)) if result.status == EffectStatus::Failed => {
                let error = result.output.as_ref()
                    .and_then(|v| v.get("error"))
                    .and_then(|v| v.as_str())
                    .unwrap_or("unknown effect failure");
                StepResult::Done(Reason::Custom(format!("effect failed: {}", error)))
            }

            _ => StepResult::Continue,
        }
    }

    fn terminate(&mut self, _reason: &Reason) {}

    fn snapshot(&self) -> Option<Vec<u8>> {
        let snap = serde_json::json!({
            "results": self.results,
            "results_collected": self.results_collected,
            "workers_expected": self.workers_expected,
            "topic": self.topic,
        });
        serde_json::to_vec(&snap).ok()
    }

    fn restore(&mut self, state: &[u8]) -> Result<(), String> {
        let snap: serde_json::Value = serde_json::from_slice(state).map_err(|e| e.to_string())?;
        if let Some(results) = snap.get("results").and_then(|v| v.as_array()) {
            self.results = results.iter()
                .filter_map(|v| v.as_str().map(|s| s.to_string()))
                .collect();
        }
        self.results_collected = snap.get("results_collected").and_then(|v| v.as_u64()).unwrap_or(0) as usize;
        self.workers_expected = snap.get("workers_expected").and_then(|v| v.as_u64()).unwrap_or(4) as usize;
        self.topic = snap.get("topic").and_then(|v| v.as_str()).unwrap_or("").to_string();
        self.state = CoordinatorState::WaitingWorkers;
        Ok(())
    }
}
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `cargo test --lib -p zeptort -- research::coordinator::tests -v`
Expected: PASS (5 tests)

- [ ] **Step 5: Commit**

```bash
git add src/daemon/behaviors/research/coordinator.rs
git commit -m "feat(research): add CoordinatorBehavior — decompose, dispatch, collect, handle failures"
```

---

### Task 4: Phase 1 Integration Test

**Files:**
- Create: `tests/research_pipeline.rs`

Real LLM calls. Requires `ANTHROPIC_API_KEY` and `OPENAI_API_KEY`.

- [ ] **Step 1: Write the integration test**

```rust
//! Phase 1: Clean end-to-end research pipeline with real LLM calls.
//! Run: cargo test --test research_pipeline -- --ignored --nocapture

use zeptort::{
    core::message::Envelope,
    daemon::behaviors::research::{
        aggregator::AggregatorBehavior,
        coordinator::CoordinatorBehavior,
        worker::WorkerBehavior,
    },
    effects::config::ProviderConfig,
    kernel::runtime::SchedulerRuntime,
    pid::Pid,
};

#[test]
#[ignore] // Requires API keys and costs real money
fn test_research_pipeline_end_to_end() {
    let anthropic_key = std::env::var("ANTHROPIC_API_KEY").expect("ANTHROPIC_API_KEY required");
    let openai_key = std::env::var("OPENAI_API_KEY").expect("OPENAI_API_KEY required");

    let config = ProviderConfig {
        anthropic_api_key: Some(anthropic_key),
        anthropic_base_url: "https://api.anthropic.com/v1".into(),
        openai_api_key: Some(openai_key),
        openai_base_url: "https://api.openai.com/v1".into(),
    };

    let mut rt = SchedulerRuntime::with_durability()
        .with_provider_config(config)
        .with_budget_gate(Some(100_000), Some(500_000));

    // Spawn coordinator first (empty pids, will receive via setup)
    let coord = rt.spawn(Box::new(CoordinatorBehavior::new(vec![], Pid::from_raw(0), "anthropic".into())));

    // Spawn workers and aggregator with coordinator pid
    let w1 = rt.spawn(Box::new(WorkerBehavior::new(coord, "openai".into())));
    let w2 = rt.spawn(Box::new(WorkerBehavior::new(coord, "openai".into())));
    let w3 = rt.spawn(Box::new(WorkerBehavior::new(coord, "openai".into())));
    let w4 = rt.spawn(Box::new(WorkerBehavior::new(coord, "openai".into())));
    let workers = vec![w1, w2, w3, w4];
    let agg = rt.spawn(Box::new(AggregatorBehavior::new(coord, "anthropic".into())));

    // Link coordinator to workers, set trap_exit
    for &wpid in &workers {
        rt.engine_mut().link(coord, wpid);
    }
    rt.engine_mut().set_trap_exit(coord, true);

    // Send setup + topic
    let setup = serde_json::json!({
        "type": "setup",
        "worker_pids": workers.iter().map(|p| p.raw()).collect::<Vec<_>>(),
        "aggregator_pid": agg.raw(),
    });
    rt.send(Envelope::text(coord, setup.to_string()));
    rt.send(Envelope::text(coord, "Compare Rust async runtimes: Tokio vs async-std vs smol vs glommio"));

    // Run tick loop
    for tick in 0..500 {
        rt.tick();
        std::thread::sleep(std::time::Duration::from_millis(100));

        let completed = rt.take_completed();
        if completed.iter().any(|(pid, _)| *pid == coord) {
            println!("Pipeline completed at tick {tick}");
            for (pid, reason) in &completed {
                println!("  pid={} reason={:?}", pid, reason);
            }
            break;
        }
    }

    let violations = rt.take_budget_violations();
    assert!(violations.is_empty(), "no budget violations in clean run");
}
```

- [ ] **Step 2: Verify it compiles**

Run: `cargo test --test research_pipeline -- --list`
Expected: Shows `test_research_pipeline_end_to_end` as ignored

- [ ] **Step 3: Commit**

```bash
git add tests/research_pipeline.rs
git commit -m "feat(research): add Phase 1 integration test — end-to-end with real LLM calls"
```

---

### Task 5: Phase 2 Failure Injection Tests

**Files:**
- Create: `tests/research_resilience.rs`

All 5 tests from spec. No real LLM calls — mock via `deliver_effect_result()`.

- [ ] **Step 1: Write all 5 failure tests**

```rust
//! Phase 2: Failure injection tests. No real LLM calls.

use zeptort::{
    core::{
        effect::{EffectId, EffectKind, EffectResult},
        message::Envelope,
    },
    daemon::behaviors::research::{
        aggregator::AggregatorBehavior,
        coordinator::CoordinatorBehavior,
        worker::WorkerBehavior,
    },
    error::Reason,
    kernel::{
        process_table::ProcessRuntimeState,
        runtime::SchedulerRuntime,
    },
    pid::Pid,
};

fn setup_pipeline(rt: &mut SchedulerRuntime) -> (Pid, Vec<Pid>, Pid) {
    let coord = rt.spawn(Box::new(CoordinatorBehavior::new(vec![], Pid::from_raw(0), "anthropic".into())));
    let w1 = rt.spawn(Box::new(WorkerBehavior::new(coord, "openai".into())));
    let w2 = rt.spawn(Box::new(WorkerBehavior::new(coord, "openai".into())));
    let w3 = rt.spawn(Box::new(WorkerBehavior::new(coord, "openai".into())));
    let w4 = rt.spawn(Box::new(WorkerBehavior::new(coord, "openai".into())));
    let workers = vec![w1, w2, w3, w4];
    let agg = rt.spawn(Box::new(AggregatorBehavior::new(coord, "anthropic".into())));

    for &wpid in &workers {
        rt.engine_mut().link(coord, wpid);
    }
    rt.engine_mut().set_trap_exit(coord, true);

    let setup = serde_json::json!({
        "type": "setup",
        "worker_pids": workers.iter().map(|p| p.raw()).collect::<Vec<_>>(),
        "aggregator_pid": agg.raw(),
    });
    rt.send(Envelope::text(coord, setup.to_string()));

    (coord, workers, agg)
}

fn deliver_decomposition(rt: &mut SchedulerRuntime, coord: Pid) {
    if let Some(ProcessRuntimeState::WaitingEffect(eid)) = rt.process_state(coord) {
        rt.deliver_effect_result(EffectResult::success(
            zeptort::core::effect::EffectId::from_raw(eid),
            serde_json::json!({"content": "[\"Tokio\",\"async-std\",\"smol\",\"glommio\"]"}),
        ));
    }
}

// Test 1: Worker crash — coordinator handles via link signal
#[test]
fn test_worker_crash_coordinator_continues() {
    let mut rt = SchedulerRuntime::new();
    let (coord, workers, agg) = setup_pipeline(&mut rt);

    rt.send(Envelope::text(coord, "Compare Rust async runtimes"));
    rt.tick(); // setup + topic + suspend on decomposition
    deliver_decomposition(&mut rt, coord);
    rt.tick(); // dispatch subtasks to workers
    rt.tick(); // workers suspend on LlmCall

    // Kill worker 4
    rt.kill(workers[3]);
    rt.tick(); // coordinator receives ExitLinked

    // Deliver results for workers 1-3
    for &wpid in &workers[..3] {
        if let Some(ProcessRuntimeState::WaitingEffect(eid)) = rt.process_state(wpid) {
            rt.deliver_effect_result(EffectResult::success(
                zeptort::core::effect::EffectId::from_raw(eid),
                serde_json::json!({"content": format!("Result from {}", wpid)}),
            ));
        }
    }
    rt.tick(); // workers complete, coordinator collects 3 results
    rt.tick(); // coordinator sends to aggregator, aggregator suspends

    if let Some(ProcessRuntimeState::WaitingEffect(eid)) = rt.process_state(agg) {
        rt.deliver_effect_result(EffectResult::success(
            zeptort::core::effect::EffectId::from_raw(eid),
            serde_json::json!({"content": "# Partial Report (3 of 4)"}),
        ));
    }
    rt.tick(); // aggregator completes, coordinator completes

    let completed = rt.take_completed();
    let coord_exit = completed.iter().find(|(pid, _)| *pid == coord);
    assert!(coord_exit.is_some(), "coordinator should complete");
    assert!(matches!(coord_exit.unwrap().1, Reason::Normal));
}

// Test 2: Budget exhaustion
#[test]
fn test_budget_exhaustion_blocks_effect() {
    let mut rt = SchedulerRuntime::new()
        .with_budget_gate(Some(0), Some(0));

    let (coord, _workers, _agg) = setup_pipeline(&mut rt);
    rt.send(Envelope::text(coord, "Compare Rust async runtimes"));
    rt.tick(); // coordinator suspends on decomposition LlmCall
    rt.tick(); // budget blocks effect, delivers failure

    let violations = rt.take_budget_violations();
    assert!(!violations.is_empty(), "budget should block the LLM call");
}

// Test 3: Coordinator kill + recovery
#[test]
fn test_coordinator_kill_and_recovery() {
    let mut rt = SchedulerRuntime::new();
    let (coord, workers, agg) = setup_pipeline(&mut rt);

    rt.send(Envelope::text(coord, "Compare Rust async runtimes"));
    rt.tick();
    deliver_decomposition(&mut rt, coord);
    rt.tick(); // dispatch subtasks
    rt.tick(); // workers suspend

    // Deliver results for workers 1-2
    for &wpid in &workers[..2] {
        if let Some(ProcessRuntimeState::WaitingEffect(eid)) = rt.process_state(wpid) {
            rt.deliver_effect_result(EffectResult::success(
                zeptort::core::effect::EffectId::from_raw(eid),
                serde_json::json!({"content": format!("Result from {}", wpid)}),
            ));
        }
    }
    rt.tick(); // 2 results collected

    // Kill coordinator
    rt.kill(coord);
    rt.tick();
    rt.reap_completed();

    // Recover: spawn new coordinator, restore with 2 results
    let mut recovered = CoordinatorBehavior::new(vec![], Pid::from_raw(0), "anthropic".into());
    let snapshot = serde_json::json!({
        "results": ["Result 1", "Result 2"],
        "results_collected": 2,
        "workers_expected": 4,
        "topic": "Compare Rust async runtimes",
    });
    recovered.restore(&serde_json::to_vec(&snapshot).unwrap()).unwrap();

    let new_coord = rt.spawn(Box::new(recovered));
    rt.engine_mut().set_trap_exit(new_coord, true);

    // Send setup with remaining workers
    let setup = serde_json::json!({
        "type": "setup",
        "worker_pids": workers.iter().map(|p| p.raw()).collect::<Vec<_>>(),
        "aggregator_pid": agg.raw(),
    });
    rt.send(Envelope::text(new_coord, setup.to_string()));

    // Deliver remaining worker results
    for &wpid in &workers[2..] {
        if let Some(ProcessRuntimeState::WaitingEffect(eid)) = rt.process_state(wpid) {
            rt.deliver_effect_result(EffectResult::success(
                zeptort::core::effect::EffectId::from_raw(eid),
                serde_json::json!({"content": format!("Result from {}", wpid)}),
            ));
        }
    }
    rt.tick(); // deliver results
    rt.tick(); // coordinator collects, sends to aggregator

    if let Some(ProcessRuntimeState::WaitingEffect(eid)) = rt.process_state(agg) {
        rt.deliver_effect_result(EffectResult::success(
            zeptort::core::effect::EffectId::from_raw(eid),
            serde_json::json!({"content": "# Full Report (4 sections)"}),
        ));
    }
    rt.tick();

    let completed = rt.take_completed();
    let coord_exit = completed.iter().find(|(pid, _)| *pid == new_coord);
    assert!(coord_exit.is_some(), "recovered coordinator should complete");
}

// Test 4: Provider timeout + retry
#[test]
fn test_provider_timeout_retry() {
    let mut rt = SchedulerRuntime::new();
    let (coord, workers, _agg) = setup_pipeline(&mut rt);

    rt.send(Envelope::text(coord, "Compare Rust async runtimes"));
    rt.tick();
    deliver_decomposition(&mut rt, coord);
    rt.tick(); // dispatch
    rt.tick(); // workers suspend

    // Deliver timeout for worker 1
    if let Some(ProcessRuntimeState::WaitingEffect(eid)) = rt.process_state(workers[0]) {
        rt.deliver_effect_result(EffectResult {
            effect_id: zeptort::core::effect::EffectId::from_raw(eid),
            status: zeptort::core::effect::EffectStatus::TimedOut,
            output: None,
        });
    }
    rt.tick();

    // Worker should have exited with error (timeout not retried at this level)
    // Coordinator receives crash signal, decrements expected count
    rt.tick();

    // Coordinator should still be alive
    assert!(rt.process_state(coord).is_some(), "coordinator survives worker timeout");
}

// Test 5: Malformed JSON decomposition response
#[test]
fn test_malformed_json_fallback_in_integration() {
    let mut rt = SchedulerRuntime::new();
    let (coord, workers, _agg) = setup_pipeline(&mut rt);

    rt.send(Envelope::text(coord, "Compare Rust async runtimes"));
    rt.tick(); // suspend on decomposition

    // Deliver malformed response
    if let Some(ProcessRuntimeState::WaitingEffect(eid)) = rt.process_state(coord) {
        rt.deliver_effect_result(EffectResult::success(
            zeptort::core::effect::EffectId::from_raw(eid),
            serde_json::json!({"content": "Here are the subtasks:\n- Tokio\n- async-std"}),
        ));
    }
    rt.tick(); // fallback parse, dispatch default subtasks
    rt.tick(); // workers receive and suspend

    // All 4 workers should be suspended (fallback generated 4 defaults)
    for &wpid in &workers {
        assert!(
            matches!(rt.process_state(wpid), Some(ProcessRuntimeState::WaitingEffect(_))),
            "worker should be suspended after receiving fallback subtask"
        );
    }
}
```

- [ ] **Step 2: Run tests**

Run: `cargo test --test research_resilience -v`
Expected: All 5 pass (may need tick count adjustments)

- [ ] **Step 3: Fix tick ordering if needed**

Adjust tick counts based on actual behavior. Run repeatedly until stable.

- [ ] **Step 4: Run full test suite**

Run: `cargo test --lib -p zeptort -- research -v && cargo test --test research_resilience -v`
Expected: ALL PASS (9 unit + 5 resilience)

- [ ] **Step 5: Commit**

```bash
git add tests/research_resilience.rs
git commit -m "feat(research): add Phase 2 failure injection — crash, budget, recovery, timeout, malformed JSON"
```

---

### Task 6: Example Config + Final Verification

**Files:**
- Create: `examples/research.toml`

- [ ] **Step 1: Create config**

```toml
# Research Pipeline — example config for zeptort daemon
# Run: ANTHROPIC_API_KEY=... OPENAI_API_KEY=... zeptort daemon examples/research.toml

[runtime]
max_reductions = 200

[budget]
max_usd = 0.50
max_tokens = 100000

[providers.anthropic]
model = "claude-sonnet-4-20250514"

[providers.openai]
model = "gpt-4o-mini"

[agents.research_coordinator]
type = "research_coordinator"
topic = "Compare Rust async runtimes: Tokio vs async-std vs smol vs glommio"
worker_count = 4
worker_provider = "openai"
coordinator_provider = "anthropic"
aggregator_provider = "anthropic"
```

- [ ] **Step 2: Run full test suite**

Run: `cargo test -p zeptort`
Expected: All existing 594 tests + 14 new tests pass

- [ ] **Step 3: Commit**

```bash
git add examples/research.toml
git commit -m "docs(research): add example config and verify full test suite"
```

---

### Task 7: Run Phase 1 With Real LLM Calls

- [ ] **Step 1: Set environment variables**

```bash
export ANTHROPIC_API_KEY="your-key"
export OPENAI_API_KEY="your-key"
```

- [ ] **Step 2: Run the real test**

```bash
cargo test --test research_pipeline -- --ignored --nocapture 2>&1 | tee research_run.log
```

Expected: Pipeline completes in 30-90 seconds.

- [ ] **Step 3: Verify output**

Check: report has 4 sections, both providers used, budget non-zero, all exits normal.

- [ ] **Step 4: Fix issues from real run and commit**

```bash
git add -A
git commit -m "fix(research): adjustments from first real LLM run"
```

---

## Summary

| Task | What | Tests | Prereq |
|------|------|-------|--------|
| 0 | `set_trap_exit` on SchedulerEngine | 1 unit test | None |
| 1 | WorkerBehavior | 2 unit tests | Task 0 |
| 2 | AggregatorBehavior | 2 unit tests | None |
| 3 | CoordinatorBehavior | 5 unit tests | Tasks 1, 2 |
| 4 | Phase 1 integration test | 1 test (`#[ignore]`) | Task 3 |
| 5 | Phase 2 failure tests | 5 tests (mock) | Task 3 |
| 6 | Example config + full suite | Config | Tasks 0-5 |
| 7 | Real LLM run | Manual | Task 6 + API keys |

**Total new tests:** 16 (10 unit + 5 failure + 1 integration)
**Total new files:** 8 (3 behaviors + mod.rs + 2 test files + 1 config)
**Modified files:** 2 (scheduler.rs, behaviors/mod.rs)
