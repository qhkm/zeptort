# Research Pipeline — First Real Workload Design

**Date:** 2026-03-21
**Goal:** Prove ZeptoRT works with real LLM calls, real failures, real coordination.

---

## Overview

A multi-agent research pipeline that decomposes a technical topic into subtasks, researches each in parallel using different LLM providers, and aggregates results into a final report. Two phases: clean run, then failure injection.

**Topic:** "Compare Rust async runtimes: Tokio vs async-std vs smol vs glommio"

**Why this topic:** Domain the author knows well, natural decomposition into 4 subtasks, output quality is verifiable.

---

## Pipeline Architecture

```
Test harness spawns all processes, sends initial messages
       |
       v
+-------------+
| Coordinator |  <- Anthropic (Claude Sonnet): decomposes into subtasks
+------+------+
       | sends subtasks to workers (Pids known from harness)
       v
+--------+ +--------+ +--------+ +--------+
|Worker 1| |Worker 2| |Worker 3| |Worker 4|
| Tokio  | |async-  | | smol   | |glommio |
|        | | std    | |        | |        |
+---+----+ +---+----+ +---+----+ +---+----+
    |          |          |          |
    | Each: OpenAI (GPT-4o-mini)    |
    +----------+----------+---------+
               | results sent to coordinator
               v
       +-------+-------+
       |  Aggregator   |  <- Anthropic (Claude Sonnet): synthesize report
       +-------+-------+
               |
               v
        Final markdown report
```

**Orchestration model:** The test harness spawns all processes and knows all Pids. The Coordinator receives worker Pids and aggregator Pid via its init args (JSON). This avoids the `ctx.spawn()` limitation (no Pid returned to caller). Workers receive the coordinator Pid in their init args so they can send results back.

**Total LLM calls:** 6 (1 decompose + 4 research + 1 aggregate)
**Estimated cost:** $0.10-0.30
**Estimated runtime:** 30-90 seconds (dominated by LLM latency)

---

## Agent Behaviors

### CoordinatorBehavior

**States:** Init -> Decomposing -> WaitingWorkers -> Aggregating -> Done

**Init args (JSON):**
```json
{
  "topic": "Compare Rust async runtimes...",
  "worker_pids": [1, 2, 3, 4],
  "aggregator_pid": 5,
  "coordinator_provider": "anthropic",
  "aggregator_provider": "anthropic"
}
```

**Flow:**
1. Receives topic string as initial message
2. Suspends with LlmCall effect (Anthropic) to decompose topic into subtasks
3. Parses response into subtask list. Expects JSON array. If LLM returns non-JSON, attempts to extract JSON from markdown code blocks. If still unparseable, falls back to splitting topic into 4 generic subtasks by runtime name.
4. Sends each worker (Pids from init args) its subtask description
5. Collects results as workers reply (tracks count, stores by worker index)
6. When all results collected (or failure threshold reached), sends aggregator the collected results
7. Receives final report from aggregator
8. Exits with `Reason::Normal`, report logged via tracing

**Failure handling:**
- Link signal from crashed worker: log, decrement expected count. If >= 2 results collected, proceed to aggregation with partial results. If < 2, exit with `Reason::Custom("insufficient results")`.
- Budget failure on decomposition: exit with `Reason::Custom("budget exceeded on decomposition")`
- Effect failure on any worker: treat as worker loss, same as crash handling

**Snapshot (for recovery):**
- Snapshots: current state enum, collected results (Vec<String>), results count. Does NOT snapshot Pids — on recovery, the harness re-sends worker/aggregator Pids via a recovery message.

### WorkerBehavior

**States:** Init -> Researching -> Done

**Init args (JSON):**
```json
{
  "coordinator_pid": 0,
  "worker_provider": "openai"
}
```

**Flow:**
1. Receives subtask description from coordinator
2. Suspends with LlmCall effect (OpenAI) with research prompt
3. Sends result back to coordinator Pid (from init args)
4. Exits normally

**Prompt template:**
```
You are a technical researcher. Provide a detailed analysis of:
{subtask}

Cover: architecture, key design decisions, performance characteristics,
ecosystem/community, and real-world usage. Be specific and technical.
Aim for 300-500 words.
```

### AggregatorBehavior

**States:** Init -> Synthesizing -> Done

**Init args (JSON):**
```json
{
  "coordinator_pid": 0,
  "aggregator_provider": "anthropic"
}
```

**Flow:**
1. Receives sections (JSON array of research results) from coordinator
2. Suspends with LlmCall effect (Anthropic) with synthesis prompt
3. Sends final report back to coordinator Pid (from init args)
4. Exits normally

**Prompt template:**
```
You are a technical writer. Synthesize these research sections into
a coherent comparative report on Rust async runtimes.

Sections:
{sections}

Structure: Introduction, per-runtime analysis, comparison table,
recommendations. Be concise and technical.
```

---

## Provider Configuration

| Agent | Provider | Model | Reason |
|-------|----------|-------|--------|
| Coordinator | Anthropic | claude-sonnet-4-20250514 | Good at structured decomposition |
| Workers (x4) | OpenAI | gpt-4o-mini | Cheap, fast, sufficient for focused research |
| Aggregator | Anthropic | claude-sonnet-4-20250514 | Good at synthesis |

API keys from environment: `ANTHROPIC_API_KEY`, `OPENAI_API_KEY`.

---

## Budget Strategy

**Clean run:** `with_budget_gate(100_000, Some(500_000))` — 100k tokens, $0.50 (500,000 microdollars). Generous enough to complete.

**Budget exhaustion test:** `with_budget_gate(5_000, Some(50_000))` — 5k tokens, $0.05. Should fail after 2-3 workers.

Budget is checked by the runtime's `BudgetGate` (two-phase: precheck before dispatch, commit after completion). The `with_budget_gate()` API must be used, not `with_budget()` which only tracks without blocking.

---

## File Structure

```
src/daemon/behaviors/research/
  mod.rs                  # Module exports, re-exports behaviors
  coordinator.rs          # CoordinatorBehavior
  worker.rs               # WorkerBehavior
  aggregator.rs           # AggregatorBehavior

src/daemon/behaviors/mod.rs  # Updated to include `pub mod research;`

examples/
  research.toml           # Config for running via daemon

tests/
  research_pipeline.rs    # Phase 1: clean end-to-end run
  research_resilience.rs  # Phase 2: failure injection tests
```

---

## Phase 1: Clean Run

### Integration test: `research_pipeline.rs`

1. Create `SchedulerRuntime::with_durability()` with real provider config
2. Set budget: `with_budget_gate(100_000, Some(500_000))`
3. Spawn all processes from test harness:
   - 4 WorkerBehaviors (get their Pids)
   - 1 AggregatorBehavior (get its Pid)
   - 1 CoordinatorBehavior with worker_pids + aggregator_pid in init args
4. Link coordinator to all workers (via `rt.engine_mut()` or harness-level linking)
5. Send coordinator the topic message
6. Run tick loop with `thread::sleep(100ms)` between ticks for reactor
7. Assert:
   - All 6 processes completed (1 coordinator + 4 workers + 1 aggregator)
   - All exit with `Reason::Normal`
   - Budget gate shows non-zero token usage and cost
   - Events include 6 EffectCompleted (1 decompose + 4 research + 1 aggregate)
   - No budget violations

### CLI run: `examples/research.toml`

```toml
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

---

## Phase 2: Failure Injection

### Test 1: Worker crash — Coordinator handles it

- Create a `CrashingWorkerBehavior` that panics in `handle()` after receiving its task
- Runtime catches panic via `catch_unwind`, converts to `Reason::Custom("panic: ...")`
- Coordinator detects worker death via link signal (`Signal::ExitLinked`)
- Coordinator decrements expected count, proceeds with 3 results
- Aggregator produces report from 3 sections
- Assert: pipeline completes, coordinator exits normally, report has 3 sections

Note: Supervisor auto-restart is not used here. The Coordinator handles the failure itself via link signals. This matches ZeptoRT's current capability (supervisor records restart intent but doesn't execute re-spawn).

### Test 2: Budget exhaustion

- Set budget: `with_budget_gate(5_000, Some(50_000))`
- Coordinator decomposes (1 LLM call, ~1-2k tokens)
- First 2 workers complete (cheap GPT-4o-mini, ~1-2k tokens each)
- Workers 3-4: budget gate blocks their LlmCall effects, delivers failure
- Workers 3-4 receive effect failure, exit with error
- Coordinator gets link signals for failed workers, collects 2 results
- Proceeds to aggregation with 2 results (meets >= 2 threshold)
- Assert: budget violations recorded, partial report produced, coordinator exits normally

### Test 3: Coordinator kill + recovery

- Start pipeline, let 2 workers complete and deliver results to coordinator
- Kill coordinator: `rt.kill(coordinator_pid)`
- Coordinator exits with `Reason::Killed`
- Respawn coordinator from test harness with same init args
- Send coordinator a recovery message containing the 2 already-collected results
- Coordinator restores to WaitingWorkers state with 2 results
- Remaining 2 workers deliver their results
- Pipeline completes normally
- Assert: all 4 sections in final report

Note: Full snapshot-based recovery (automatic restore from journal) is a stretch goal. The baseline test uses explicit re-creation with known state, proving the behavior's `restore()` path works.

### Test 4: Provider timeout + retry

- Create worker with effect timeout of 2 seconds and retry policy: max 2 retries, exponential backoff starting at 500ms
- Worker's first LLM call times out (2s is likely too short for real API)
- Reactor retries with backoff
- If retry succeeds: worker sends result, pipeline completes
- If all retries fail: worker exits with error, coordinator handles as worker loss
- Assert: retry metrics recorded (effects.retried counter > 0)

### Test 5: Malformed LLM response on decomposition

- Use a mock provider (or set a prompt that's likely to produce non-JSON)
- Coordinator's decomposition LLM call returns markdown-wrapped JSON or plain text
- Coordinator's fallback parser extracts subtasks or generates defaults
- Pipeline continues with fallback subtasks
- Assert: pipeline completes, no crash from parse failure

---

## Success Criteria

### Phase 1 — Clean run
- Pipeline runs end-to-end without crashes
- All 6 LLM calls complete (1 decompose + 4 research + 1 aggregate)
- Both providers used (Anthropic + OpenAI)
- Final report has 4 distinct sections
- Budget tracking shows total tokens and cost
- Total runtime under 2 minutes
- All agents exit normally, no orphaned processes

### Phase 2 — Failure resilience
- Worker crash: coordinator handles via link, partial report produced
- Budget exhaustion: partial report, violations recorded
- Coordinator kill: recovery works, pipeline completes
- Provider timeout: retry fires, pipeline continues or degrades gracefully
- Malformed JSON: fallback parsing, no crash

### Not in scope
- Output quality evaluation (beyond "coherent and structured")
- Streaming token delivery
- Multi-node execution
- Web dashboard
- Supervisor auto-restart (coordinator handles failures directly)

---

## Prerequisites / Runtime gaps

None. All required runtime features exist:
- `SchedulerRuntime::with_durability()` + `with_budget_gate()` + `with_provider_config()`
- `StepBehavior` trait with `handle()`, `snapshot()`, `restore()`
- `EffectRequest::new(EffectKind::LlmCall, ...)` with timeout and retry policy
- `Signal::ExitLinked` for crash detection via links
- `Envelope::text()` for inter-agent messaging
- External spawning via `rt.spawn()` with Pid returned

No runtime changes required for Phase 1. Phase 2 Test 3 (recovery) may benefit from harness-level helpers but does not require core changes.
