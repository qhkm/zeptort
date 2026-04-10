# Changelog

All notable changes to ZeptoRT will be documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.1.0] - 2026-04-10

Initial public release.

### Core Runtime
- Turn-based `StepBehavior` trait — processes declare effects as intents, runtime manages execution
- 9-state process model (Ready, Running, WaitingMessage, WaitingEffect, WaitingTimer, Checkpointing, Suspended, Failed, Done)
- Multi-lane mailbox with 5 priority lanes (control > supervisor > effect > user > background)
- Reduction-based fairness scheduling
- Behavior versioning with `migrate()` callback for state evolution during recovery

### Durable Execution
- SQLite journal with 23 entry types — every lifecycle event recorded
- SHA-256 hash-chained audit trail (tamper-evident)
- Periodic snapshots with configurable interval and old-snapshot pruning
- Crash recovery: load snapshot, replay journal tail, no re-execution of effects
- Idempotency keys for effect deduplication on recovery

### Effect Pipeline
- 16 effect kinds: LlmCall, Http, DbQuery, HumanApproval, ObjectFetch, VectorSearch, CliExec, SandboxExec, Custom, etc.
- Per-process budget gating (token + cost limits checked before dispatch)
- Per-effect-kind policy engine (allow/deny/require-approval)
- Per-effect retry with exponential backoff and jitter
- Saga-style compensation effects on turn failure
- Human approval gateway with HTTP endpoints and timeout auto-deny

### Supervision
- OTP-style supervision trees: OneForOne, OneForAll, RestForOne
- Exponential backoff with escalation
- Bidirectional links and unidirectional monitors
- Process registry with name-based lookup and auto-cleanup

### External Process Supervision (Agent VM Phase 1)
- `zeptort run` — supervise arbitrary external processes (like systemd, but with a durable journal)
- Restart policies: always, on-failure, never
- Exponential backoff between restarts (100ms base, 30s cap)
- Recovery sweep on daemon restart — orphaned agents resurrected from SQLite registry
- Halt is terminal regardless of restart policy

### CLI
- `zeptort daemon` — start the runtime daemon
- `zeptort run` — spawn supervised external process
- `zeptort halt` — stop a supervised process
- `zeptort status` — inspect process state
- `zeptort top` — live TUI dashboard (with `--live` flag)
- `zeptort audit` — verify hash-chained journal integrity

### HTTP API
- REST endpoints for process management, effect dispatch, agent lifecycle
- MCP-style JSON-RPC with SSE discovery
- Optional bearer token authentication
- Health check and metrics endpoints

### Content Security (optional, `shield` feature)
- 39 pattern-based content scans (injection, PII, credentials)
- Block/redact/warn actions per policy configuration
- Field-level redaction by path
- Context-aware scanning by role

### Sandbox Execution (optional, `capsule` feature)
- Process/namespace/Firecracker isolation via zeptocapsule
- Resource limits (wall clock, memory, max PIDs)
- Execution class routing (trusted/standard/untrusted)
- Artifact collection from sandbox workspaces
