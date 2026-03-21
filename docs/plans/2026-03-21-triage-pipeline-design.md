# Customer Support Triage Pipeline — Design Spec

**Date:** 2026-03-21
**Goal:** Prove ZeptoRT's human-in-the-loop approval gates, conditional branching, and batch processing work with real LLM calls.

---

## Overview

A multi-agent pipeline that triages 10 technical support tickets: classifies urgency, routes critical tickets through human approval, drafts responses, and quality-checks them. Tests approval gates (mock + real HTTP), conditional routing, and multi-turn processing.

---

## Pipeline Architecture

```
Ticket arrives
       |
       v
+-------------+
|  Coordinator |  ← Routes based on classification
+------+-------+
       |
       v
+-----------+
| Classifier |  ← GPT-4o-mini: urgency + category
+-----+-----+
      |
      v (branches by urgency)
      |
  +---+---+----------+
  |       |          |
  v       v          v
Low/Med  High     Critical
  |       |          |
  v       v          v
Drafter  Drafter  Escalator
  |       |       (human approval)
  v       v          |
Reviewer Reviewer    +--approved--> Drafter --> Reviewer
  |       |          |
  v       v          +--denied----> "escalated, no response"
Done    Done
```

## Agent Behaviors

### TriageCoordinator

**States:** Init → ProcessingTickets → Done

**Init args:** Receives classifier, drafter, reviewer, escalator Pids via setup message.

**Processing model: strictly sequential.** One ticket at a time. The coordinator does not dispatch ticket N+1 until ticket N is fully resolved (classified, drafted, reviewed, or escalated). This avoids interleaved results from concurrent tickets.

**Flow:**
1. Receives batch of tickets (JSON array) as initial message
2. Sends first ticket to Classifier
3. On classification result: routes based on urgency
   - Low/Medium/High → sends ticket + classification to Drafter
   - Critical → sends ticket + classification to Escalator
4. On draft result: sends to Reviewer
5. On review result: logs final response, moves to next ticket
6. On escalation result (denied): logs "escalated", moves to next ticket
7. After all tickets processed: exits normally

**Tracks:** current ticket index, per-ticket phase (classifying/drafting/reviewing/escalating/done), results.

### Classifier

**Stateless.** Receives ticket text, calls LLM to classify, sends result back.

**Prompt:** "Classify this support ticket. Return JSON: {\"urgency\": \"low|medium|high|critical\", \"category\": \"string\", \"summary\": \"string\"}"

### Drafter

**Stateless.** Receives ticket + classification, calls LLM to draft response, sends draft back.

**Prompt:** "Draft a professional support response for this ticket. Be helpful, specific, and empathetic."

### Escalator

**Stateful (waiting for approval).** Two-step delivery model.

**Flow:**
1. Receives critical ticket
2. Calls LLM to draft escalation summary (first LLM call, returns Suspend)
3. On LLM result: builds approval payload, suspends with `EffectKind::HumanApproval`
4. **First delivery: `EffectStatus::Deferred`** — the reactor parks the approval and returns Deferred immediately. Escalator must handle this as "still waiting" and return `StepResult::Continue` (no action, stay in mailbox-wait state for the real result).
5. **Second delivery: `EffectStatus::Succeeded` or `EffectStatus::Failed`** — this is the actual approval/denial.
6. On Succeeded (approved): sends "approved" + draft to coordinator
7. On Failed (denied or timed out): sends "denied" to coordinator

### Reviewer

**Stateless.** Receives draft response, calls LLM to quality-check, sends review result back.

**Prompt:** "Review this draft support response. Check: accurate, professional, addresses the issue. Return JSON: {\"approved\": true/false, \"feedback\": \"string\"}"

---

## The 10 Test Tickets

| # | Ticket | Expected Urgency |
|---|--------|-----------------|
| 1 | "Export button does nothing when I click it" | Low |
| 2 | "How do I change my password?" | Low |
| 3 | "App is slow when loading dashboard with many items" | Low |
| 4 | "Getting 403 error when trying to access team settings" | Medium |
| 5 | "Webhook integration stopped working after yesterday's update" | Medium |
| 6 | "CSV import fails silently on files larger than 10MB" | Medium |
| 7 | "All API requests returning 500 since 3pm, affecting production" | High |
| 8 | "Cannot login — authentication service seems down for all users" | High |
| 9 | "Customer data is appearing in wrong accounts — possible data leak" | Critical |
| 10 | "Payment processing is charging users double — need immediate fix" | Critical |

**Routing rules:**
- Low/Medium → Drafter → Reviewer → done
- High → Drafter → Reviewer → done (flagged as priority in result)
- Critical → Escalator (human approval) → if approved, Drafter → Reviewer → done. If denied, marked "escalated to engineering."

---

## Human Approval Flow

### Mock (automated tests)

**Runtime constructor:** Must use `SchedulerRuntime::with_durability_and_approval(ApprovalStore::new())`, NOT bare `SchedulerRuntime::new()`. The `resolve_approval` method requires a reactor with an ApprovalStore.

**API signature:** `rt.resolve_approval(effect_id: u64, action: &str, payload: serde_json::Value)` — action is `"approve"` or `"deny"`, not a bool.

**Flow:**
1. Escalator suspends with `EffectKind::HumanApproval`
2. Reactor returns `EffectStatus::Deferred` immediately (first delivery)
3. Test harness calls `rt.resolve_approval(effect_id, "approve", serde_json::json!({}))`
4. Reactor delivers `EffectStatus::Succeeded` (second delivery)
5. Escalator routes accordingly

**Finding the effect_id:** Clone the `ApprovalStore` before passing to runtime. Use `store.list()` to find the pending approval's effect ID after the Deferred delivery.

### HTTP (manual test, `#[ignore]`)
1. Same suspension
2. Runtime HTTP server exposes approval endpoint
3. Test prints URL to terminal
4. Human approves/denies in browser
5. Pipeline continues

### Tests
- `test_critical_ticket_approved` — mock `resolve_approval(eid, "approve", json!({}))` → draft + review produced
- `test_critical_ticket_denied` — mock `resolve_approval(eid, "deny", json!({"reason": "needs engineering"}))` → marked escalated
- `test_approval_timeout` — set short timeout (100ms) on EffectRequest, don't resolve, sleep past timeout → auto-denied
- `test_http_approval_flow` — `#[ignore]`, real HTTP, prints URL for manual approve/deny

---

## Provider Configuration

All agents use OpenAI GPT-4o-mini (Anthropic account has no credits).

---

## Budget Strategy

**Clean run (10 tickets):** `with_budget_gate(Some(200_000), Some(1_000_000))` — 200k tokens, $1.00. Each ticket uses ~4 LLM calls, 10 tickets = ~40 calls with GPT-4o-mini.

**Budget test:** `with_budget_gate(Some(5_000), Some(50_000))` — should fail after 2-3 tickets.

---

## File Structure

```
src/daemon/behaviors/triage/
  mod.rs
  coordinator.rs
  classifier.rs
  drafter.rs
  escalator.rs
  reviewer.rs

tests/
  triage_pipeline.rs      # Clean run, 10 tickets (real LLM, #[ignore])
  triage_resilience.rs    # Mock tests: approval, denial, timeout, classification
  triage_http.rs          # Real HTTP approval (#[ignore], manual)
```

---

## Success Criteria

### Phase 1 — Clean run
- 10 tickets processed end-to-end
- Each ticket: classified → drafted → reviewed
- Critical tickets routed through approval gate
- No critical ticket classified as Low
- No low ticket classified as Critical
- All agents exit normally

### Phase 2 — Failure/approval
- Mock approval: draft + review produced for critical ticket
- Mock denial: ticket marked "escalated", no auto-response
- Approval timeout: auto-denied after configurable timeout
- HTTP endpoint: manual approve/deny works
- Budget exhaustion: partial batch processed, violations recorded

### Not in scope
- Persistent ticket storage
- Real email/Slack integration
- Response quality evaluation beyond "coherent and professional"
- Multi-language support

---

## Prerequisites / Runtime gaps

Need to verify:
1. `EffectKind::HumanApproval` works end-to-end with `resolve_approval()`
2. Approval timeout mechanism (auto-deny after N seconds)
3. HTTP approval endpoints are functional

These features exist in ZeptoRT (approval_http.rs, ApprovalStore) but haven't been tested with a real multi-agent workflow. This pipeline is the first real test.
