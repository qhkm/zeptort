# Triage Pipeline Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a customer support triage pipeline that classifies 10 tickets, routes critical ones through human approval gates, drafts and reviews responses — proving ZeptoRT's approval system works with a real multi-agent workflow.

**Architecture:** Test harness pre-spawns 5 agent types (Coordinator, Classifier, Drafter, Reviewer, Escalator), passes Pids via setup message. Coordinator processes tickets sequentially. Escalator uses `EffectKind::HumanApproval` with two-step Deferred→Succeeded delivery. Mock tests use `with_durability_and_approval(ApprovalStore)`.

**Tech Stack:** Rust, ZeptoRT (StepBehavior, EffectRequest, HumanApproval, ApprovalStore), OpenAI GPT-4o-mini.

**Spec:** `docs/plans/2026-03-21-triage-pipeline-design.md`

---

## File Structure

| File | Action | Purpose |
|------|--------|---------|
| `src/daemon/behaviors/triage/mod.rs` | Create | Module exports |
| `src/daemon/behaviors/triage/classifier.rs` | Create | Classify ticket urgency via LLM |
| `src/daemon/behaviors/triage/drafter.rs` | Create | Draft support response via LLM |
| `src/daemon/behaviors/triage/reviewer.rs` | Create | Quality-check draft via LLM |
| `src/daemon/behaviors/triage/escalator.rs` | Create | Human approval gate for critical tickets |
| `src/daemon/behaviors/triage/coordinator.rs` | Create | Sequential ticket processing orchestrator |
| `src/daemon/behaviors/mod.rs` | Modify | Add `pub mod triage;` |
| `tests/triage_resilience.rs` | Create | Mock tests: approval, denial, timeout, classification |
| `tests/triage_pipeline.rs` | Create | Clean run with real LLM calls (`#[ignore]`) |
| `tests/triage_http.rs` | Create | Real HTTP approval (`#[ignore]`) |

---

### Task 0: Classifier, Drafter, Reviewer (3 stateless behaviors)

These are structurally identical to WorkerBehavior/AggregatorBehavior — receive text, call LLM, send result back. Batch them in one task.

**Files:**
- Create: `src/daemon/behaviors/triage/mod.rs`
- Create: `src/daemon/behaviors/triage/classifier.rs`
- Create: `src/daemon/behaviors/triage/drafter.rs`
- Create: `src/daemon/behaviors/triage/reviewer.rs`
- Modify: `src/daemon/behaviors/mod.rs`

- [ ] **Step 1: Create module structure with stubs**

`triage/mod.rs`:
```rust
pub mod classifier;
pub mod drafter;
pub mod reviewer;
pub mod escalator;
pub mod coordinator;
```

Add `pub mod triage;` to `src/daemon/behaviors/mod.rs`.

Create placeholder files for `escalator.rs` and `coordinator.rs` (empty or `// TODO`).

- [ ] **Step 2: Write failing tests for Classifier**

In `classifier.rs` — 2 tests:
- `test_classifier_suspends_on_ticket` — send ticket text, expect `StepResult::Suspend` with `EffectKind::LlmCall`
- `test_classifier_sends_classification_to_coordinator` — set waiting=true, deliver effect result with `{"content": "{\"urgency\":\"high\",\"category\":\"auth\",\"summary\":\"login broken\"}"}`, expect `Done(Normal)` + 1 intent

Pattern: same as WorkerBehavior. Constructor: `new(coordinator_pid: Pid)`. System prompt asks for JSON classification.

- [ ] **Step 3: Implement Classifier**

```rust
use crate::core::behavior::StepBehavior;
use crate::core::effect::{EffectKind, EffectRequest};
use crate::core::message::{Envelope, EnvelopePayload, Payload};
use crate::core::step_result::StepResult;
use crate::core::turn_context::TurnContext;
use crate::error::Reason;
use crate::pid::Pid;

pub struct Classifier {
    coordinator_pid: Pid,
    pub(crate) waiting: bool,
}

impl Classifier {
    pub fn new(coordinator_pid: Pid) -> Self {
        Self { coordinator_pid, waiting: false }
    }
}

impl StepBehavior for Classifier {
    fn init(&mut self, _cp: Option<Vec<u8>>) -> StepResult { StepResult::Continue }

    fn handle(&mut self, msg: Envelope, ctx: &mut TurnContext) -> StepResult {
        match (&self.waiting, &msg.payload) {
            (false, EnvelopePayload::User(Payload::Text(text))) => {
                self.waiting = true;
                let input = serde_json::json!({
                    "provider": "openai",
                    "model": "gpt-4o-mini",
                    "messages": [
                        {"role": "system", "content": "Classify this support ticket. Return ONLY valid JSON: {\"urgency\": \"low|medium|high|critical\", \"category\": \"string\", \"summary\": \"one sentence\"}"},
                        {"role": "user", "content": text.as_str()}
                    ]
                });
                StepResult::Suspend(EffectRequest::new(EffectKind::LlmCall, input))
            }
            (true, EnvelopePayload::Effect(result)) => {
                let content = result.output.as_ref()
                    .and_then(|v| v.get("content").and_then(|c| c.as_str()).or_else(|| v.as_str()))
                    .unwrap_or("{}");
                ctx.send_text(self.coordinator_pid, content);
                self.waiting = false;
                StepResult::Continue // stays alive for next ticket
            }
            _ => StepResult::Continue,
        }
    }

    fn terminate(&mut self, _reason: &Reason) {}
}
```

Note: Classifier returns `Continue` (not `Done`) so it stays alive for the next ticket.

- [ ] **Step 4: Implement Drafter and Reviewer (same pattern)**

`drafter.rs` — same structure, different system prompt: "Draft a professional support response..."
`reviewer.rs` — same structure, prompt: "Review this draft support response. Return JSON: {\"approved\": true/false, \"feedback\": \"string\"}"

Both return `Continue` to stay alive for multiple tickets.

- [ ] **Step 5: Run tests, verify all pass**

Run: `cargo test --lib -p zeptort -- triage::classifier::tests triage::drafter::tests triage::reviewer::tests -v`
Expected: 6 tests pass (2 per behavior)

- [ ] **Step 6: Commit**

```bash
git add src/daemon/behaviors/triage/ src/daemon/behaviors/mod.rs
git commit -m "feat(triage): add Classifier, Drafter, Reviewer — stateless LLM behaviors"
```

---

### Task 1: Escalator (human approval behavior)

**Files:**
- Create: `src/daemon/behaviors/triage/escalator.rs`

The novel behavior — suspends on `EffectKind::HumanApproval`.

**CRITICAL NOTE from review:** The reactor does NOT deliver `EffectStatus::Deferred` to the process mailbox. It handles Deferred internally and only delivers the final Succeeded/Failed result when `resolve_approval` is called (or timeout fires). So the Escalator has only 3 states, not 4. Also, `deny` action returns `Succeeded` with `output.approved = false`, NOT `Failed`. Only timeout produces `Failed`.

- [ ] **Step 1: Write failing tests**

3 tests:
- `test_escalator_suspends_on_llm_call` — receives ticket, suspends on LlmCall for summary
- `test_escalator_suspends_on_approval` — after LLM summary, suspends on HumanApproval
- `test_escalator_approved_sends_to_coordinator` — receives Succeeded with `approved: true`, sends "approved" to coordinator
- `test_escalator_denied_sends_to_coordinator` — receives Succeeded with `approved: false`, sends "denied" to coordinator

- [ ] **Step 2: Implement Escalator**

```rust
use crate::core::behavior::StepBehavior;
use crate::core::effect::{EffectKind, EffectRequest, EffectStatus};
use crate::core::message::{Envelope, EnvelopePayload, Payload};
use crate::core::step_result::StepResult;
use crate::core::turn_context::TurnContext;
use crate::error::Reason;
use crate::pid::Pid;

enum EscalatorState {
    Idle,
    WaitingSummary,    // waiting for LLM escalation summary
    WaitingApproval,   // waiting for human approval resolution
}

pub struct Escalator {
    coordinator_pid: Pid,
    state: EscalatorState,
    ticket_text: String,
    summary: String,
}

impl Escalator {
    pub fn new(coordinator_pid: Pid) -> Self {
        Self {
            coordinator_pid,
            state: EscalatorState::Idle,
            ticket_text: String::new(),
            summary: String::new(),
        }
    }
}

impl StepBehavior for Escalator {
    fn init(&mut self, _cp: Option<Vec<u8>>) -> StepResult { StepResult::Continue }

    fn handle(&mut self, msg: Envelope, ctx: &mut TurnContext) -> StepResult {
        match (&self.state, &msg.payload) {
            // Receive critical ticket — call LLM for escalation summary
            (EscalatorState::Idle, EnvelopePayload::User(Payload::Text(text))) => {
                self.ticket_text = text.to_string();
                self.state = EscalatorState::WaitingSummary;
                let input = serde_json::json!({
                    "provider": "openai",
                    "model": "gpt-4o-mini",
                    "messages": [
                        {"role": "system", "content": "Summarize why this ticket is critical and needs immediate human attention. Be concise (2-3 sentences)."},
                        {"role": "user", "content": text.as_str()}
                    ]
                });
                StepResult::Suspend(EffectRequest::new(EffectKind::LlmCall, input))
            }

            // LLM summary received — now request human approval
            (EscalatorState::WaitingSummary, EnvelopePayload::Effect(result)) => {
                self.summary = result.output.as_ref()
                    .and_then(|v| v.get("content").and_then(|c| c.as_str()).or_else(|| v.as_str()))
                    .unwrap_or("Critical ticket requires attention")
                    .to_string();
                self.state = EscalatorState::WaitingApproval;
                let input = serde_json::json!({
                    "description": format!("CRITICAL TICKET: {}\n\nSummary: {}", self.ticket_text, self.summary),
                });
                StepResult::Suspend(EffectRequest::new(EffectKind::HumanApproval, input))
            }

            // Approval result — reactor delivers directly (no Deferred step)
            // "approve" action → Succeeded with output.approved = true
            // "deny" action → Succeeded with output.approved = false
            // timeout → Failed with error "approval timed out"
            (EscalatorState::WaitingApproval, EnvelopePayload::Effect(result)) => {
                let approved = result.status == EffectStatus::Succeeded
                    && result.output.as_ref()
                        .and_then(|v| v.get("approved"))
                        .and_then(|v| v.as_bool())
                        .unwrap_or(false);

                if approved {
                    let response = serde_json::json!({
                        "status": "approved",
                        "ticket": self.ticket_text,
                        "summary": self.summary,
                    });
                    ctx.send_text(self.coordinator_pid, response.to_string());
                } else {
                    let reason = result.error.as_deref()
                        .or_else(|| result.output.as_ref()
                            .and_then(|v| v.get("reason"))
                            .and_then(|v| v.as_str()))
                        .unwrap_or("denied or timed out");
                    let response = serde_json::json!({
                        "status": "denied",
                        "ticket": self.ticket_text,
                        "reason": reason,
                    });
                    ctx.send_text(self.coordinator_pid, response.to_string());
                }
                self.state = EscalatorState::Idle;
                StepResult::Continue // stay alive for next critical ticket
            }

            _ => StepResult::Continue,
        }
    }

    fn terminate(&mut self, _reason: &Reason) {}
}
```

- [ ] **Step 3: Run tests, verify pass**

Run: `cargo test --lib -p zeptort -- triage::escalator::tests -v`
Expected: 4 tests pass

- [ ] **Step 4: Commit**

```bash
git add src/daemon/behaviors/triage/escalator.rs
git commit -m "feat(triage): add Escalator — two-step HumanApproval with Deferred handling"
```

---

### Task 2: TriageCoordinator

**Files:**
- Create: `src/daemon/behaviors/triage/coordinator.rs`

Sequential ticket processor with conditional routing.

- [ ] **Step 1: Write failing tests**

5 tests:
- `test_coordinator_setup_and_first_ticket` — setup message, then tickets JSON, first ticket sent to classifier
- `test_coordinator_routes_low_to_drafter` — classification "low" → sends to drafter
- `test_coordinator_routes_critical_to_escalator` — classification "critical" → sends to escalator
- `test_coordinator_handles_draft_and_review` — draft → reviewer → next ticket
- `test_coordinator_handles_escalation_denied` — escalator "denied" → logs, next ticket

- [ ] **Step 2: Implement TriageCoordinator**

States: `Init, Classifying, Drafting, Reviewing, Escalating, Done`

Fields:
- `classifier_pid, drafter_pid, reviewer_pid, escalator_pid: Pid`
- `tickets: Vec<String>` — the batch
- `current_ticket: usize`
- `current_classification: String`
- `results: Vec<serde_json::Value>` — per-ticket outcomes
- `state: TriageState`

handle() routes based on state + which agent responds. Coordinator knows which agent should reply at each phase.

- [ ] **Step 3: Run tests, verify pass**

Run: `cargo test --lib -p zeptort -- triage::coordinator::tests -v`
Expected: 5 tests pass

- [ ] **Step 4: Run full suite**

Run: `cargo test --lib -p zeptort`
Expected: ~570 tests pass

- [ ] **Step 5: Commit**

```bash
git add src/daemon/behaviors/triage/coordinator.rs
git commit -m "feat(triage): add TriageCoordinator — sequential routing with classification branching"
```

---

### Task 3: Phase 2 Mock Tests (approval, denial, timeout, classification)

**Files:**
- Create: `tests/triage_resilience.rs`

4 tests using `SchedulerRuntime::with_durability_and_approval(ApprovalStore::new())` and manual effect delivery.

- [ ] **Step 1: Write mock tests**

Helper: `setup_triage_pipeline(rt)` — spawns all 5 agents, links, setup message, returns pids.

**Test 1: `test_critical_ticket_approved`**
- Send 1 critical ticket
- Deliver classification result ("critical") → coordinator routes to escalator
- Deliver LLM summary to escalator → escalator suspends on HumanApproval
- **After suspend tick:** call `store.list()` to find effect_id (no Deferred delivery — reactor parks internally)
- Call `rt.resolve_approval(eid, "approve", json!({}))`
- Tick → escalator receives Succeeded with `approved: true`, sends "approved" to coordinator
- Coordinator routes to drafter, then reviewer
- Assert: ticket fully processed

**Test 2: `test_critical_ticket_denied`**
- Same flow but `resolve_approval(eid, "deny", json!({"reason": "needs eng"}))`
- Escalator receives Succeeded with `approved: false` (NOT Failed — deny returns Succeeded)
- Assert: coordinator marks as "escalated"

**Test 3: `test_approval_timeout`**
- Set short timeout (100ms) on escalator's HumanApproval EffectRequest
- Don't resolve — sleep 200ms
- Reactor auto-fires timeout → delivers Failed with error "approval timed out"
- Assert: escalator sends "denied" to coordinator

**Test 4: `test_classification_accuracy`**
- Send all 10 tickets through mock pipeline
- Deliver mock classification results with expected urgencies
- Assert: critical tickets → escalator, low tickets → drafter (routing correctness)

- [ ] **Step 2: Run tests**

Run: `cargo test --test triage_resilience -v`
Expected: 4 tests pass

- [ ] **Step 3: Commit**

```bash
git add tests/triage_resilience.rs
git commit -m "feat(triage): add Phase 2 mock tests — approval, denial, timeout, classification"
```

---

### Task 4: Phase 1 Integration Test (real LLM)

**Files:**
- Create: `tests/triage_pipeline.rs`

`#[ignore]` — requires `OPENAI_API_KEY`.

- [ ] **Step 1: Write integration test**

- Spawns full pipeline with `with_durability_and_approval`
- Sends 10 tickets as JSON array
- Tick loop with sleep
- For critical tickets: auto-approves via `store.list()` + `resolve_approval`
- Asserts: coordinator completes normally, no budget violations

- [ ] **Step 2: Verify it compiles**

Run: `cargo test --test triage_pipeline -- --list`
Expected: 1 test, ignored

- [ ] **Step 3: Commit**

```bash
git add tests/triage_pipeline.rs
git commit -m "feat(triage): add Phase 1 integration test — 10 tickets with real LLM"
```

---

### Task 5: HTTP Approval Test

**Files:**
- Create: `tests/triage_http.rs`

`#[ignore]` — requires API key + manual browser interaction.

- [ ] **Step 1: Write HTTP approval test**

- Start runtime with approval HTTP endpoints
- Send 1 critical ticket through pipeline
- Print approval URL to stdout
- Wait for human to approve/deny in browser
- Assert pipeline completes

- [ ] **Step 2: Commit**

```bash
git add tests/triage_http.rs
git commit -m "feat(triage): add HTTP approval test — manual browser interaction"
```

---

### Task 6: Run Phase 1 With Real LLM Calls

- [ ] **Step 1: Set API key**

```bash
export OPENAI_API_KEY="your-key"
```

- [ ] **Step 2: Run**

```bash
cargo test --test triage_pipeline -- --ignored --nocapture
```

- [ ] **Step 3: Verify and fix issues**

- [ ] **Step 4: Commit fixes**

```bash
git add -A && git commit -m "fix(triage): adjustments from first real LLM run"
```

---

## Summary

| Task | What | Tests |
|------|------|-------|
| 0 | Classifier, Drafter, Reviewer | 6 unit tests |
| 1 | Escalator (approval gate) | 3 unit tests |
| 2 | TriageCoordinator | 5 unit tests |
| 3 | Phase 2 mock tests | 4 integration tests |
| 4 | Phase 1 real LLM test | 1 test (`#[ignore]`) |
| 5 | HTTP approval test | 1 test (`#[ignore]`) |
| 6 | Real LLM run | Manual verification |

**Total new tests:** 20 (14 unit + 4 mock + 2 ignored)
**Total new files:** 9 (5 behaviors + mod.rs + 3 test files)
