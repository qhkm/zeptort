<div align="center">

# zeptort

**Durable turn-based process runtime for AI agents. Journaled effects, snapshot recovery, OTP-style supervision.**

[![Rust](https://img.shields.io/badge/rust-stable-orange.svg)](https://www.rust-lang.org/)
[![Tests](https://img.shields.io/badge/tests-471%20passing-brightgreen.svg)](#)
[![License](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

</div>

---

## What

zeptort is a process runtime where AI agents run as isolated, supervised, durable actors. Every side effect (LLM call, HTTP request, DB query) is declared as an intent, journaled before dispatch, and replayable on crash recovery.

The core insight: **agents don't execute I/O directly. They describe what they want. The runtime decides if, when, and how to execute it.**

```rust
fn handle(&mut self, msg: Envelope, ctx: &mut TurnContext) -> StepResult {
    // Declare intent — runtime journals, budget-checks, policy-checks, then dispatches
    StepResult::Suspend(EffectRequest {
        kind: EffectKind::LlmCall,
        input: json!({ "prompt": "analyze this", "model": "claude-sonnet-4" }),
        retry: RetryPolicy { max_attempts: 3, ..Default::default() },
        idempotency_key: Some(format!("turn-{}", ctx.turn_id)),
        ..Default::default()
    })
}
```

If the process crashes after the LLM call completes but before it processes the result, recovery replays the recorded result from the journal — no re-execution, no double cost.

---

## The Problem

AI agents fail. They hallucinate, loop infinitely, exhaust budgets, panic on unexpected inputs. When one agent in a swarm fails, it often takes down the entire workflow. Worse: if a crash happens after an expensive LLM call, the call re-executes on restart — double cost, possibly different result.

## The Solution

zeptort treats failure as normal and effects as data:

1. **Every effect is journaled** before dispatch — crash recovery replays recorded results
2. **Every effect is budget-checked** before dispatch — no surprise $500 LLM bills
3. **Every process is supervised** — crashed agents restart with exponential backoff
4. **Every turn is atomic** — either fully commits or never happened

---

## Architecture

```
  SchedulerEngine (steps processes synchronously, one turn at a time)
       |
       | tick():
       |   pick next ready process from RunQueue
       |   dequeue message from MultiLaneMailbox (5 priority lanes)
       |   call behavior.handle(envelope, &mut turn_context)
       |   collect TurnIntents
       |   policy check -> budget check -> journal commit
       |   route outbound messages/effects
       |   requeue or park process
       |
       v
  Reactor (background tokio runtime)
       |
       | receives EffectRequest
       | runs async I/O (LLM, HTTP, DB, etc.) with retry + idempotency
       | records EffectResult in journal
       | delivers result back to process mailbox
```

Processes are not tokio tasks. They are `ProcessEntry` structs stepped by the scheduler. All I/O goes through the `Reactor` as declared `EffectRequest` intents.

---

## Features

### Durable Execution
- **Turn-based model**: `handle_message()` returns declared effects, runtime commits atomically
- **SQLite journal**: append-only log with 23 entry types — every lifecycle event recorded
- **Snapshots**: periodic state checkpoints, configurable interval, old-snapshot pruning
- **Crash recovery**: load snapshot, replay journal tail, restore process state without re-executing effects
- **Idempotency**: dedup effects on recovery using idempotency keys

### Effect Pipeline
- **Declared effects**: 16 kinds — LlmCall, Http, DbQuery, HumanApproval, ObjectFetch, VectorSearch, Custom, etc.
- **Budget gating**: per-process token/cost limits checked before dispatch
- **Policy engine**: per-effect-kind rules (allow/deny/require-approval)
- **Retry**: per-effect `RetryPolicy` with exponential backoff and jitter
- **Compensation**: saga-style rollback effects on turn failure
- **Human approval gateway**: HTTP endpoints for human-in-the-loop, timeout auto-deny

### Supervision & Coordination
- **Supervision trees**: OneForOne, OneForAll, RestForOne with exponential backoff and escalation
- **Links & monitors**: bidirectional failure coupling and unidirectional observation
- **Process registry**: name-based lookup with auto-cleanup on exit
- **Selective receive**: tag-based message filtering with control-lane bypass
- **Per-message TTL**: messages expire after configurable duration

### Runtime
- **9-state process model**: Ready, Running, WaitingMessage, WaitingEffect, WaitingTimer, Checkpointing, Suspended, Failed, Done
- **Multi-lane mailbox**: 5 priority lanes (control > supervisor > effect > user > background)
- **Reduction-based fairness**: processes yield after N turns, preventing starvation
- **Behavior versioning**: version metadata in journal, `migrate()` callback for state transformation during recovery
- **Observability**: typed RuntimeEvent bus, atomic metrics counters, tracing spans

---

## Quick Start

```bash
# Clone and build
git clone https://github.com/qhkm/zeptort.git
cd zeptort
cargo build

# Run all tests
cargo test    # 471 tests
```

### Programmatic Usage

```rust
use zeptort::kernel::runtime::SchedulerRuntime;
use zeptort::core::behavior::StepBehavior;

// Create runtime with journal + snapshots
let mut runtime = SchedulerRuntime::new();

// Spawn a process with a custom behavior
let pid = runtime.spawn(Box::new(MyAgentBehavior::new()));

// Run the scheduler loop
while runtime.tick() {
    // Processes execute, effects dispatch, supervision handles failures
}
```

---

## Design Lineage

| Concept | Inspiration | How zeptort adapts it |
|---|---|---|
| Processes + mailboxes | Erlang/BEAM | Isolated state machines communicating via messages |
| Supervision trees | Erlang/OTP | OneForOne, OneForAll, RestForOne with backoff and escalation |
| Durable execution | Temporal | Journal + snapshot recovery, deterministic shell |
| Effect as intent | Temporal Activities | Declare side effects, runtime manages execution |
| Replay from journal | Temporal Event History | Substitute recorded results on replay |
| Budget-aware scheduling | Ray | Budget gates, provider gates, admission control |

---

## Principles

1. **Isolation > Sharing** — private state prevents cascade failures
2. **Messages > Calls** — async communication eliminates deadlocks
3. **Crash > Corrupt** — restart clean rather than recover from undefined state
4. **Supervise > Defend** — let supervisors handle restarts, not application code
5. **Journal > Repeat** — replay recorded results, don't re-execute expensive effects
6. **Declare > Execute** — describe effects as intents; the runtime decides if/when/how

---

## Spec & Docs

- [ZeptoVM Specification](docs/ZEPTOVM-SPEC.md) — 30-section spec covering journal, snapshot, turn commit, recovery, effects, supervision, budget, policy
- [Handler Conventions](docs/HANDLER-CONVENTIONS.md) — replay safety guidelines
- [Gap Analysis](docs/gap-analysis.md) — spec compliance (17/18 done, only multi-node clustering remains)

---

## Related

- [ZeptoClaw](https://github.com/qhkm/zeptoclaw) — the agent framework zeptort orchestrates
- [zeptoPM](https://github.com/qhkm/zeptopm) — PM2-style process manager for AI agents (config-driven, no SDK needed)
- [The Zen of Erlang](https://ferd.ca/the-zen-of-erlang.html) — fault-tolerance philosophy

---

## License

MIT
