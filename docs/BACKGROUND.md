# Background: How ZeptoRT Came to Be

ZeptoRT didn't start here. It took three attempts to find the right architecture for running AI agents reliably. Each failure taught us something fundamental about what AI agents actually need from a runtime.

---

## Attempt 1: Replicate Erlang/BEAM in Rust (ZeptoBeam)

We started by building a faithful Erlang/BEAM runtime in Rust — a full actor model with everything: reduction-counting preemptive scheduler, crossbeam channels bridging to tokio for async I/O, supervision trees, ETS/DETS tables, hot code upgrades, durable mailboxes, MCP integration, and 343 passing tests across 46,000 lines of Rust. Built in 5 days.

It was a proper BEAM replica:

| BEAM Concept | ZeptoBeam Implementation |
|---|---|
| Process model | `AgentProcess` with mailbox, links, monitors, reductions |
| Scheduler | Reduction-counting (200/slice), 3-tier priority queues, preemptive |
| Supervision | OneForOne, OneForAll, RestForOne with None/Fixed/Exponential backoff |
| ETS | In-memory key-value with Public/Protected/Private access, prefix scan |
| DETS | Disk-backed tables with append-log + compaction, crash recovery |
| Durable mailboxes | WAL-backed, fsync protocol, monotonic ack, truncation |
| Hot code upgrades | Behavior versioning, per-process upgrade, rollback with history |
| Release handling | JSON manifest, transactional apply, compensating rollback |

Plus AI-specific features the BEAM never needed: orchestrator-worker patterns, DAG task dependencies, resource budgets (token + cost tracking), approval gates, dead-letter queues, and MCP JSON-RPC integration.

### Where it broke

**Problem 1: The sync scheduler can't `await`.**

Erlang processes do CPU work between I/O calls — pattern matching, list operations, binary parsing. AI agents don't. They send a prompt, wait 2-30 seconds for an LLM response, then process it.

The sync scheduler couldn't `await`, so every LLM call required two thread hops, two channel serializations, and manually splitting handler logic across multiple invocations with correlation IDs. A simple "call LLM, use result" became a state machine with `IoRequest`/`IoResponse` bridging between the scheduler thread and the tokio thread pool.

**Problem 2: Reduction counting models the wrong resource.**

Reduction counting — the heart of BEAM scheduling — tracks CPU consumption. It's the right fairness model for CPU-bound workloads. But AI agents don't consume CPU. They consume tokens, dollars, and API quota. Scheduling fairness based on reductions is meaningless when the real cost is a $0.03 LLM call that takes 4 seconds of wall clock but zero CPU.

We added budget tracking (token count + cost per model), but it was bolted on top of a reduction-counting scheduler — fundamentally at odds with the core scheduling model.

---

## Attempt 2: Just Make It Async

We rewrote with tokio tasks — one per process, `await` directly in handlers. Natural to write, 4x smaller codebase. A handler could call `self.llm.chat(prompt).await` and it just worked.

But it made the runtime blind. When a process calls `await` on an LLM call, the runtime doesn't know:
- What the call costs
- Whether policy allows it
- How to replay it on crash recovery
- Whether to budget-gate it

If the process crashes after the LLM call completes but before saving the result, the call re-executes on restart — double cost, possibly a different answer. No journaling, no replay, no budget enforcement possible. The runtime had given up all control.

---

## Attempt 3: Declare, Don't Execute (ZeptoRT)

The fix: processes don't execute effects. They **describe** them.

```rust
StepResult::Suspend(EffectRequest {
    kind: EffectKind::LlmCall,
    input: json!({ "prompt": "analyze this", "model": "claude-sonnet-4" }),
    ..Default::default()
})
```

This tells the runtime "I want to call an LLM." The runtime journals it, budget-checks it, policy-checks it, dispatches it, records the result, and delivers it back. On crash recovery, recorded results are replayed — no re-execution.

This is the [Temporal](https://temporal.io/) pattern: deterministic shell + nondeterministic effects. The handler is replayable. The I/O is recorded. Every capability that matters — journaling, replay, budget gating, policy enforcement, idempotency, compensation — becomes possible.

The tradeoff: handlers become manual state machines (request in one turn, receive result in the next). But for AI agents that cost real money per call, this tradeoff is worth it.

---

## What carried over

Not all of ZeptoBeam was thrown away. These concepts survived into ZeptoRT:

| From ZeptoBeam | In ZeptoRT |
|---|---|
| Supervision trees (OneForOne/All/Rest) | Core supervision with escalation |
| Process isolation (crash one, not all) | Same — `catch_unwind` per turn |
| ETS-style key-value | Artifact store (SQLite-backed) |
| Durable mailboxes | SQLite journal (23 entry types) |
| Hot code upgrades | `BehaviorMeta` versioning + `migrate()` callback |
| Reduction counting | Replaced with budget gating (tokens + dollars) |
| Sync scheduler + async bridge | Replaced with turn-based scheduler + async Reactor |
| DAG task dependencies | Pipeline behaviors with step sequencing |
| Resource budgets | Per-process `BudgetGate` checked before every effect |
| Approval gates | Human approval effects with HTTP endpoints |

---

## The lesson

The BEAM is brilliant for what it was designed for — millions of lightweight processes doing small amounts of CPU work between I/O. It's the wrong model for AI agents that do almost no CPU work but consume expensive, slow, nondeterministic external services.

The right abstraction for AI agents isn't "processes that run code" — it's "processes that declare intent and let the runtime handle the rest."

That's ZeptoRT.
