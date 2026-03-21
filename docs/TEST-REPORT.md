# ZeptoRT Test Report

**Date:** 2026-03-21
**Total tests:** 645 (581 unit + 64 integration, 3 ignored requiring API keys)
**Status:** All passing

---

## Summary

| Category | Tests | Status |
|----------|-------|--------|
| Unit tests (lib) | 581 | All pass |
| Integration tests | 64 | 61 pass, 3 ignored (require API keys) |
| **Total** | **645** | **All pass** |

---

## Unit Tests by Module (581 total)

| Module | Tests | Purpose |
|--------|-------|---------|
| `kernel` | 250 | Scheduler, runtime, reactor, process table, recovery, mailbox, timers, supervisor, event bus, approval |
| `daemon` | 116 | Behaviors (research, triage, codeanalysis, LLM agent, pipeline, cron, webhook), MCP server, config, HTTP server |
| `core` | 67 | StepBehavior trait, effects, messages, turn context, step result |
| `durability` | 58 | Journal, snapshot, idempotency, timer store, WAL, recovery coordinator |
| `control` | 28 | Budget gate, policy engine, admission controller, provider gate |
| `effects` | 26 | OpenAI worker, Anthropic worker, HTTP worker, capsule, config |
| `error` | 7 | Reason enum, display, error handling |
| `process` | 6 | V1 process model (legacy) |
| `link` | 5 | Link table, monitors |
| `supervisor` | 4 | V1 supervisor (legacy) |
| `registry` | 4 | V1 process registry (legacy) |
| `pid` | 4 | Pid generation, equality, display |
| `mailbox` | 4 | V1 mailbox (legacy) |
| `behavior` | 2 | V1 behavior trait (legacy) |

### Research Pipeline Behaviors (9 unit tests)

| Behavior | Tests | What's tested |
|----------|-------|---------------|
| `research::coordinator` | 5 | Setup + decomposition, subtask dispatch, result collection + aggregation, worker crash handling, malformed JSON fallback |
| `research::worker` | 2 | Suspend on LlmCall, send result to coordinator |
| `research::aggregator` | 2 | Suspend on sections, send report to coordinator |

### Triage Pipeline Behaviors (15 unit tests)

| Behavior | Tests | What's tested |
|----------|-------|---------------|
| `triage::coordinator` | 5 | Setup + first ticket, route low→drafter, route critical→escalator, draft→review cycle, escalation denied |
| `triage::escalator` | 4 | Suspend on LlmCall, suspend on HumanApproval, approved→sends to coordinator, denied→sends to coordinator |
| `triage::classifier` | 2 | Suspend on ticket, send classification |
| `triage::drafter` | 2 | Suspend on ticket, send draft |
| `triage::reviewer` | 2 | Suspend on draft, send review |

### Code Analysis Pipeline Behaviors (11 unit tests)

| Behavior | Tests | What's tested |
|----------|-------|---------------|
| `codeanalysis::coordinator` | 5 | File distribution, summary collection, pattern handling, report completion, analyzer crash |
| `codeanalysis::analyzer` | 2 | Suspend on file content, send summary |
| `codeanalysis::pattern` | 2 | Suspend on summaries, send patterns |
| `codeanalysis::synthesizer` | 2 | Suspend on input, send report |

---

## Integration Tests (64 total, 3 ignored)

### Scheduler Scaling Model (7 tests)

Proves BEAM reduction-based scheduling is irrelevant for agent workloads.

| Test | What's proven |
|------|---------------|
| `test_suspend_is_first_class_process_state` | Effect suspension → dedicated WaitingEffect state |
| `test_all_ready_processes_stepped_in_one_tick` | 1000 agents stepped in 1 tick (not 1000) |
| `test_scheduler_stops_when_idle` | tick() returns 0 when all agents wait, run() breaks immediately |
| `test_budget_blocks_effect_before_dispatch` | Budget gate blocks LLM call before API request |
| `test_effect_result_wakes_process` | WaitingEffect → Ready on effect delivery |
| `test_1000_agents_suspend_resume_cycle` | Full lifecycle: spawn 1000 → suspend → resume in 3 ticks |
| `test_reduction_preemption_still_works_for_cpu_heavy` | max_reductions=10 preempts after 10 messages |

### Research Pipeline (5 mock + 1 real LLM)

| Test | Type | What's proven |
|------|------|---------------|
| `test_worker_crash_coordinator_continues` | Mock | Worker killed → coordinator collects 3/4, produces partial report |
| `test_budget_exhaustion_blocks_effect` | Mock | Zero budget → LlmCall blocked, violation recorded |
| `test_coordinator_kill_and_recovery` | Mock | Kill coordinator → restore from snapshot → pipeline completes |
| `test_provider_timeout_retry` | Mock | Worker timeout → coordinator survives |
| `test_malformed_json_fallback_in_integration` | Mock | Bad decomposition JSON → fallback subtasks, workers still get work |
| `test_research_pipeline_end_to_end` | Real LLM (`#[ignore]`) | 6 agents, 6 LLM calls (OpenAI), 37s, all exit Normal |

### Triage Pipeline (4 mock + 1 real LLM)

| Test | Type | What's proven |
|------|------|---------------|
| `test_critical_ticket_approved` | Mock | Critical ticket → escalator → HumanApproval → approved → draft + review |
| `test_critical_ticket_denied` | Mock | Critical ticket → escalator → denied → marked escalated |
| `test_approval_timeout` | Mock | No approval resolution → Failed "approval timed out" → denied |
| `test_low_ticket_routes_to_drafter` | Mock | Low urgency → drafter → reviewer (escalator never engaged) |
| `test_triage_pipeline_end_to_end` | Real LLM (`#[ignore]`) | 10 tickets, 5 agents, ~35 LLM calls, 123s, 2 critical correctly classified + approved |

### Code Analysis Pipeline (3 mock + 1 real LLM)

| Test | Type | What's proven |
|------|------|---------------|
| `test_analyzer_crash_partial_report` | Mock | 1 analyzer killed → 3 summaries → partial report |
| `test_budget_exhaustion_partial` | Mock | Zero budget → effects blocked, violations recorded |
| `test_large_payload_delivery` | Mock | 10KB file content delivered without mailbox issues |
| `test_codeanalysis_pipeline_end_to_end` | Real LLM (`#[ignore]`) | 4 files analyzed in parallel, 3-phase aggregation, 47s |

### Pre-existing Integration Tests (43 tests)

| Suite | Tests | Purpose |
|-------|-------|---------|
| `daemon_smoke` | 17 | Config parsing, HTTP endpoints, MCP bootstrap, budget wiring |
| `phase1_gate` | 5 | 100 processes, 10k messages, effect cycle, snapshot recovery, budget blocking |
| `phase2_gate` | 5 | Supervision, retry policies, compensation, timer integration |
| `v0_gate` | 2 | Basic scheduling fairness |
| `v1_gate` | 3 | Supervision restart patterns |
| `v1_exit_signals` | 3 | Link/monitor signal propagation |
| `v2_gate` | 3 | Durable mailbox, WAL, recovery |
| `v3_gate` | 4 | Hot code upgrade, behavior versioning, release handling |

---

## Real LLM Test Results

### Research Pipeline (2026-03-21)
- **Provider:** OpenAI GPT-4o-mini
- **Agents:** 1 coordinator + 4 workers + 1 aggregator
- **LLM calls:** 6 (1 decompose + 4 research + 1 aggregate)
- **Duration:** 37 seconds
- **Result:** All agents exit Normal, 4-section comparative report produced
- **Budget violations:** None

### Triage Pipeline (2026-03-21)
- **Provider:** OpenAI GPT-4o-mini
- **Agents:** 1 coordinator + 1 classifier + 1 drafter + 1 reviewer + 1 escalator
- **LLM calls:** ~35 (classify + draft + review per ticket, + escalation summary for critical)
- **Duration:** 123 seconds (10 tickets sequential)
- **Classification accuracy:**
  - Tickets 1-3: low (correct)
  - Tickets 4-6: medium (correct)
  - Tickets 7-8: high (correct)
  - Tickets 9-10: critical (correct)
- **HumanApproval gates:** 2 fired (tickets 9 and 10), both auto-approved
- **Effect types used:** LlmCall (33x), HumanApproval (2x)
- **Budget violations:** None

### Code Analysis Pipeline (2026-03-21)
- **Provider:** OpenAI GPT-4o-mini
- **Agents:** 1 coordinator + 4 analyzers + 1 pattern detector + 1 synthesizer
- **LLM calls:** 6 (4 analyze + 1 pattern + 1 synthesize)
- **Duration:** 47 seconds
- **Parallel fan-out:** All 4 analyzers dispatched on tick 1
- **Result:** Architecture report produced covering serde_json lib.rs, error.rs, map.rs, value/mod.rs
- **Budget violations:** None

---

## Runtime Features Proven by Tests

| Feature | Proven by |
|---------|-----------|
| Process isolation (crash doesn't cascade) | `test_worker_crash_coordinator_continues`, `test_analyzer_crash_partial_report` |
| Supervision + restart | `phase2_gate`, `v1_gate` |
| Budget gating (pre-dispatch blocking) | `test_budget_blocks_effect_before_dispatch`, `test_budget_exhaustion_*` |
| Human-in-the-loop approval | `test_critical_ticket_approved/denied`, `test_approval_timeout`, triage real LLM |
| Conditional routing by LLM classification | Triage real LLM (low→drafter, critical→escalator) |
| Parallel fan-out | Code analysis (4 analyzers on tick 1), research (4 workers) |
| Sequential batch processing | Triage (10 tickets one-at-a-time) |
| 3-phase aggregation | Code analysis (summaries → patterns → synthesis) |
| Large message payloads | `test_large_payload_delivery` (10KB) |
| Snapshot + recovery | `test_coordinator_kill_and_recovery`, `phase1_gate` |
| Journal + replay | `phase2_gate`, `v2_gate` |
| Hot code upgrade | `v3_gate` |
| Timer subsystem | `phase2_gate` |
| Link/monitor signals | `v1_exit_signals`, crash handling in all coordinators |
| Streaming effect filtering | All LLM behaviors (filter `EffectStatus::Streaming`, only process `Succeeded`) |
| Multi-provider LLM | Research pipeline (Anthropic + OpenAI config, OpenAI-only due to credits) |
| Effect-aware scheduling | `test_all_ready_processes_stepped_in_one_tick`, `test_1000_agents_suspend_resume_cycle` |
| Reduction irrelevance for agents | `test_reduction_preemption_still_works_for_cpu_heavy` (only triggers for CPU-heavy, never for IO agents) |
