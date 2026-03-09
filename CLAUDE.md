# CLAUDE.md — zeptort

## Project Overview

zeptort is a durable turn-based process runtime for AI agents, written in Rust. It implements an Erlang/OTP-inspired actor model where every side effect is declared, journaled, and replayable.

The core design principle: processes don't execute I/O directly. They return `EffectRequest` intents. The runtime journals them, checks budget/policy, dispatches via reactor, records results, and delivers them back. On crash recovery, recorded results are replayed — no re-execution.

This is the same pattern as Temporal (deterministic shell + nondeterministic effects), adapted for AI agents with budget gating, LLM-aware retry, and OTP-style supervision.

## Build & Test

```bash
cargo build          # build
cargo test           # all 535 tests (493 unit + 42 integration)
cargo test --lib     # unit tests only
cargo test --tests   # integration tests only
```

No nightly toolchain required. Standard Rust edition 2021.

## Architecture

```
src/
├── core/           # Types: StepBehavior, Effect, Message, TurnContext, Timer, Supervisor
├── kernel/         # Engine: Scheduler, Runtime, Reactor, Recovery, TurnExecutor, Metrics
├── durability/     # Persistence: Journal, Snapshot, Idempotency, TimerStore, WAL
├── control/        # Gating: Budget, Admission, ProviderGate
├── daemon/         # Binary: Config, Behaviors (LLM, Webhook, Cron, Pipeline), HTTP Server, Daemon
├── behavior.rs     # Legacy async Behavior trait (v1, kept for compatibility)
├── error.rs        # Reason, Action enums
├── link.rs         # LinkTable (bidirectional links + monitors)
├── mailbox.rs      # Tokio channel-based mailbox (v1)
├── pid.rs          # Pid(u64)
├── process.rs      # spawn_process (v1 tokio-based)
├── registry.rs     # Process registry (v1)
└── supervisor.rs   # Async supervisor (v1)
```

The canonical kernel interface is `StepBehavior` (in `core/behavior.rs`). The top-level `behavior.rs`, `process.rs`, etc. are v1 legacy — still tested but not the recommended path.

## Key Traits

```rust
// The kernel truth — turn-based, sync, declared effects
pub trait StepBehavior: Send + 'static {
    fn init(&mut self, checkpoint: Option<Vec<u8>>) -> StepResult;
    fn handle(&mut self, msg: Envelope, ctx: &mut TurnContext) -> StepResult;
    fn terminate(&mut self, reason: &Reason);
    fn snapshot(&self) -> Option<Vec<u8>> { None }
    fn restore(&mut self, _state: &[u8]) -> Result<(), String> { Ok(()) }
    fn meta(&self) -> Option<BehaviorMeta> { None }
    fn migrate(&self, _old_version: &str, _state: serde_json::Value) -> Option<serde_json::Value> { None }
}
```

## Code Style

- Rust edition 2021
- Standard rustfmt defaults
- Modules use descriptive names, not abbreviations
- Tests colocated in each module via `#[cfg(test)] mod tests`
- Integration tests in `tests/` directory

## Spec & Docs

- `docs/ZEPTOVM-SPEC.md` — 30-section specification (journal, snapshot, turn commit, recovery, effects, supervision, budget, policy)
- `docs/HANDLER-CONVENTIONS.md` — replay safety guidelines for handler authors
- `docs/gap-analysis.md` — spec compliance status (17/18 done)
