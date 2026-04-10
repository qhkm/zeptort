<div align="center">

# ZeptoRT

**Durable turn-based process runtime for AI agents. Journaled effects, snapshot recovery, OTP-style supervision.**

[![Rust](https://img.shields.io/badge/rust-stable-orange.svg)](https://www.rust-lang.org/)
[![Tests](https://img.shields.io/badge/tests-535%20passing-brightgreen.svg)](#)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)

</div>

---

## What

ZeptoRT is a process runtime where AI agents run as isolated, supervised, durable actors. Every side effect (LLM call, HTTP request, DB query) is declared as an intent, journaled before dispatch, and replayable on crash recovery.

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

## The Journey

ZeptoRT didn't start here. It took three iterations to get to this point.

### Attempt 1: Replicate Erlang

We started by building a faithful Erlang/BEAM runtime in Rust — sync scheduler, reduction counting, preemptive scheduling, crossbeam channels bridging to tokio for async I/O. It was a proper BEAM replica with supervision trees, ETS/DETS tables, hot code upgrades, and 342 tests.

The problem: Erlang processes do CPU work between I/O calls — pattern matching, list operations, binary parsing. AI agents don't. They send a prompt, wait 2-30 seconds for an LLM response, then process it. The sync scheduler couldn't `await`, so every LLM call required two thread hops, two channel serializations, and manually splitting handler logic across multiple invocations with correlation IDs. A simple "call LLM, use result" became a state machine.

Reduction counting — the heart of BEAM scheduling — modeled the wrong resource. AI agents don't consume CPU. They consume tokens, dollars, and API quota.

### Attempt 2: Just Make It Async

We rewrote with tokio tasks — one per process, `await` directly in handlers. Natural to write, 4x smaller codebase. But it made the runtime blind. When a process calls `self.llm.chat(prompt).await`, the runtime doesn't know what's happening, what it costs, or whether policy allows it. If the process crashes after the LLM call but before saving the result, the call re-executes on restart — double cost, possibly different answer. No journaling, no replay, no budget enforcement possible.

### Attempt 3: Declare, Don't Execute

The fix: processes don't execute effects. They **describe** them. `StepResult::Suspend(EffectRequest { kind: LlmCall, ... })` tells the runtime "I want to call an LLM." The runtime journals it, budget-checks it, policy-checks it, dispatches it, records the result, and delivers it back.

This is the [Temporal](https://temporal.io/) pattern: deterministic shell + nondeterministic effects. The handler is replayable. The I/O is recorded. Crash recovery substitutes recorded results instead of re-executing.

The tradeoff: handlers become manual state machines (request in one turn, receive result in the next). But every capability that matters — journaling, replay, budget gating, policy enforcement, idempotency, compensation — becomes possible. For AI agents that cost real money per call, this tradeoff is worth it.

---

## The Problem

AI agents fail. They hallucinate, loop infinitely, exhaust budgets, panic on unexpected inputs. When one agent in a swarm fails, it often takes down the entire workflow. Worse: if a crash happens after an expensive LLM call, the call re-executes on restart — double cost, possibly different result.

## The Solution

ZeptoRT treats failure as normal and effects as data:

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

## How to Use

ZeptoRT offers two modes:

### Option 1: Config-driven daemon (no Rust code needed)

```toml
# zeptort.toml
[daemon]
bind = "127.0.0.1:9090"

[[agents]]
name = "researcher"
type = "llm"
provider = "anthropic"
model = "claude-sonnet-4"
system_prompt = "You are a research assistant."
tools = ["web_fetch"]
auto_start = true

[agents.budget]
token_limit = 100000
cost_limit_usd = 5.00
```

```bash
zeptort daemon                    # start all agents
curl localhost:9090/processes     # list running agents
curl -X POST localhost:9090/processes/1/send -d '{"text": "research quantum computing"}'
```

Built-in agent types: `llm`, `http_webhook`, `cron`, `pipeline`. REST control plane included, plus MCP-style JSON-RPC at `POST /mcp`, and sessioned SSE discovery at `GET /mcp/sse` with message posting to the advertised `/mcp/messages?session_id=...` endpoint. The initial SSE bootstrap also advertises notification methods, the `notifications/list` schema-discovery method, and `session_meta` with the idle timeout and reconnect/heartbeat hints. MCP sessions are expired after 90 seconds of message inactivity, so clients should keep using the session-bound message endpoint for requests or `ping` heartbeats. Reconnecting clients can send `Last-Event-ID` to replay retained notification frames; if they are too far behind, the stream emits `resync_required` before the fresh bootstrap. If a session is stale, the JSON-RPC error now includes reconnect metadata in `error.data`. The SSE stream carries daemon/runtime notifications for process, effect, policy, supervisor, budget, and config changes.

#### Run an external agent with `zeptort run`

Start the daemon with a local config:

```bash
cat >/tmp/zeptort-local.toml <<'EOF'
[daemon]
bind = "127.0.0.1:9090"
db_path = "/tmp/zeptort-local.db"

[external_agents]
log_dir = "/tmp/zeptort-agents"
EOF

zeptort daemon --config /tmp/zeptort-local.toml
```

In another terminal, launch `zeptoclaw` under daemon supervision:

```bash
zeptort run --name zeptoclaw-agent -- zeptoclaw agent -m "Say hello in one sentence."
```

Check its status and inspect logs:

```bash
zeptort status zeptoclaw-agent
zeptort status
tail -f /tmp/zeptort-agents/zeptoclaw-agent.log
```

Stop the external agent:

```bash
zeptort halt zeptoclaw-agent
```

### Option 2: Rust library (full control)

```bash
cargo add zeptort
```

```rust
use zeptort::core::behavior::{StepBehavior, BehaviorMeta};
use zeptort::core::message::{Envelope, EnvelopePayload, Payload};
use zeptort::core::step_result::StepResult;
use zeptort::core::effect::{EffectRequest, EffectKind};
use zeptort::core::turn_context::TurnContext;
use zeptort::error::Reason;

struct MyAgent { state: String }

impl StepBehavior for MyAgent {
    fn init(&mut self, _checkpoint: Option<Vec<u8>>) -> StepResult {
        StepResult::Continue
    }

    fn handle(&mut self, msg: Envelope, ctx: &mut TurnContext) -> StepResult {
        match &msg.payload {
            // User message — request LLM call
            EnvelopePayload::User(Payload::Text(text)) => {
                StepResult::Suspend(EffectRequest::new(
                    EffectKind::LlmCall,
                    serde_json::json!({ "prompt": text, "model": "claude-sonnet-4" }),
                ))
            }
            // Effect result — store it
            EnvelopePayload::Effect(result) => {
                if let Some(output) = &result.output {
                    self.state = output.to_string();
                }
                StepResult::Continue
            }
            _ => StepResult::Continue,
        }
    }

    fn terminate(&mut self, _reason: &Reason) {}

    fn snapshot(&self) -> Option<Vec<u8>> {
        Some(self.state.as_bytes().to_vec())
    }

    fn restore(&mut self, state: &[u8]) -> Result<(), String> {
        self.state = String::from_utf8_lossy(state).into();
        Ok(())
    }

    fn meta(&self) -> Option<BehaviorMeta> {
        Some(BehaviorMeta { module: "my_agent".into(), version: "1.0.0".into() })
    }
}
```

```rust
use zeptort::kernel::runtime::SchedulerRuntime;

let mut runtime = SchedulerRuntime::new();
let pid = runtime.spawn(Box::new(MyAgent { state: String::new() }));

runtime.send(pid, "What is the capital of France?");

while runtime.tick() {
    // processes execute, effects dispatch, supervision handles failures
}
```

See [docs/GUIDE.md](docs/GUIDE.md) for the full walkthrough: supervision, durability, budget gating, human approval, behavior versioning, and crash recovery.

### Build & Test

```bash
git clone https://github.com/qhkm/zeptort.git
cd zeptort
cargo build
cargo test    # 535 tests
```

---

## Design Lineage

| Concept | Inspiration | How ZeptoRT adapts it |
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

## Zepto Stack

ZeptoRT is part of the Zepto stack — a modular system for running AI agents in production.

```
ZeptoPM        — orchestration, supervision, retries, job lifecycle
    │
    │  create(spec) + spawn(worker, args, env)
    ▼
ZeptoCapsule   — capsule creation, process isolation, resource enforcement
    │
    │  fork/namespace/microVM + stdio transport
    ▼
ZeptoClaw      — LLM calls, tool use, artifact production
    │
    └── JSON-line IPC over stdin/stdout back to ZeptoPM
```

| Layer | Repo | Role |
|:------|:-----|:-----|
| **ZeptoPM** | [qhkm/zeptopm](https://github.com/qhkm/zeptopm) | Process manager — config-driven daemon, HTTP API, pipelines, orchestration |
| **ZeptoCapsule** | [qhkm/zeptocapsule](https://github.com/qhkm/zeptocapsule) | Sandbox — process/namespace/Firecracker isolation, resource limits, fallback chains |
| **ZeptoRT** | [qhkm/zeptort](https://github.com/qhkm/zeptort) | Durable runtime — journaled effects, snapshot recovery, OTP-style supervision |
| **ZeptoClaw** | [qhkm/zeptoclaw](https://github.com/qhkm/zeptoclaw) | Agent framework — 32 tools, 9 providers, 9 channels, container isolation |

## Related

- [The Zen of Erlang](https://ferd.ca/the-zen-of-erlang.html) — fault-tolerance philosophy

---

## License

Apache 2.0 — see [LICENSE](LICENSE)
