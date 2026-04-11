<div align="center">

# ZeptoRT

**Your AI agents crash, lose state, blow budgets, and leave no audit trail. ZeptoRT fixes all four.**

[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)
[![Tests](https://img.shields.io/badge/tests-662%20passing-brightgreen.svg)](#)
[![Rust](https://img.shields.io/badge/rust-stable-orange.svg)](https://www.rust-lang.org/)

</div>

---

ZeptoRT is a **process supervisor and durable runtime for AI agents**. Think systemd meets Temporal, purpose-built for LLM workloads. Supervise any agent binary with automatic restart, crash recovery, budget enforcement, and a tamper-evident audit trail.

**No Rust code required.** Use the CLI to supervise any process — Python scripts, Node agents, Go binaries, anything.

## Quick Start

```bash
# Build from source
git clone https://github.com/qhkm/zeptort.git
cd zeptort && cargo build --release
cp target/release/zeptort ~/.local/bin/

# Start the daemon
zeptort daemon --config zeptort.toml &

# Supervise any agent binary — restarts automatically on crash
zeptort run --name my-agent --restart always --max-restarts 10 \
    -- python my_agent.py

# Watch it live
zeptort top --live

# Kill it — the supervisor brings it back
kill -9 $(zeptort status my-agent | awk '/PID:/{print $2}')
zeptort status my-agent    # running again, restart_count: 1

# Check the tamper-evident audit trail
zeptort audit              # "Hash chain: intact, Entries verified: 42"

# Done
zeptort halt my-agent
```

That's it. Your agent is now supervised with automatic restart, exponential backoff, crash recovery, and a SHA-256 hash-chained audit log.

---

## Why ZeptoRT

AI agents fail. They hallucinate, loop infinitely, exhaust budgets, crash mid-workflow. When they crash after an expensive LLM call, the call re-executes on restart — double cost, possibly different result. Nobody knows what the agent actually did.

| Problem | ZeptoRT |
|---|---|
| Agent crashes, loses all state | **Durable journal** — crash recovery replays recorded results, no re-execution |
| Runaway LLM calls cost $500 overnight | **Budget gating** — per-process token/cost limits checked before every effect |
| No idea what agents did or why | **Hash-chained audit trail** — tamper-evident log of every lifecycle event |
| One agent crash takes down the whole system | **OTP supervision trees** — OneForOne, OneForAll, RestForOne with exponential backoff |

---

## CLI Reference

9 commands. All client commands accept `--addr` and `--token` (or `ZEPTORT_ADDR` / `ZEPTORT_TOKEN` env vars).

### Daemon

```bash
zeptort daemon [--config FILE]    # Start the runtime daemon (default: ./zeptort.toml)
zeptort check [--config FILE]     # Validate config without starting
```

### Process Supervision

```bash
# Supervise any command — Python, Node, Go, shell scripts, anything
zeptort run --name NAME [OPTIONS] -- COMMAND [ARGS...]

Options:
  --restart <POLICY>       never | on-failure | always  (default: on-failure)
  --max-restarts <N>       give up after N restarts      (default: 5)
  --cwd <DIR>              working directory for the child

# Examples
zeptort run --name researcher --restart always --max-restarts 20 -- python agent.py
zeptort run --name worker --restart on-failure -- node worker.js --port 3000
zeptort run --name batch --restart never -- ./run-pipeline.sh
```

### Inspect & Monitor

```bash
zeptort status              # List all supervised agents
zeptort status NAME         # Detail view: state, PID, uptime, restart count, log path
zeptort top                 # One-shot dashboard (table format)
zeptort top --live          # Live-updating TUI dashboard (refreshes every 500ms)
zeptort top --json          # Machine-readable JSON output
zeptort ping                # Health check — "alive (version=0.1.0, uptime_ms=...)"
```

### Control

```bash
zeptort halt NAME           # Graceful stop: SIGTERM → wait grace period → SIGKILL
                            # Terminal — even with --restart always, the agent stays down
zeptort kill --all          # SIGKILL every live agent immediately
```

### Audit

```bash
zeptort audit               # Verify SHA-256 hash chain: "Hash chain: intact, Entries verified: 73"
```

### Environment Variables

| Variable | Description | Default |
|----------|-------------|---------|
| `ZEPTORT_ADDR` | Daemon address (host:port) | `127.0.0.1:9090` |
| `ZEPTORT_TOKEN` | Bearer token for auth | none |

```bash
# Set once, skip --addr/--token on every command
export ZEPTORT_ADDR=10.0.0.5:9090
export ZEPTORT_TOKEN=my-secret-token
zeptort status    # just works
```

### What happens when things go wrong

```
Agent crashes (SIGKILL, panic, OOM)
  → Supervisor detects within 100ms
  → Exponential backoff (100ms → 200ms → 400ms → ... capped at 30s)
  → Restart with preserved restart counter
  → Journal records every event

Daemon itself crashes
  → Recovery sweep finds orphaned agents in SQLite registry
  → Resurrects them with their restart policy intact
  → Hash-chained audit trail survives the crash
```

---

## Config-Driven Daemon

No code needed — define agents in TOML:

```toml
# zeptort.toml
[daemon]
bind = "127.0.0.1:9090"
db_path = "~/.zeptort/zeptort.db"

[daemon.auth]
bearer_token = "your-secret-token"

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

[external_agents]
default_restart_policy = "on-failure"
default_max_restarts = 5
default_backoff = "exponential"
log_dir = "~/.zeptort/agents"
```

```bash
zeptort daemon                      # start all agents
curl localhost:9090/ping            # health check
curl localhost:9090/agents/external # list supervised processes
curl localhost:9090/metrics         # runtime metrics (JSON)
curl localhost:9090/journal/verify  # audit chain status
```

Built-in agent types: `llm`, `http_webhook`, `cron`, `pipeline`.

REST API + MCP-compatible JSON-RPC at `POST /mcp` with SSE discovery at `GET /mcp/sse`.

---

## HTTP API

| Method | Path | Description |
|--------|------|-------------|
| GET | `/ping` | Health check |
| GET | `/metrics` | Runtime metrics |
| GET | `/agents/external` | List all supervised processes |
| GET | `/agents/external/{name}` | Process detail + recent log lines |
| POST | `/agents/external` | Spawn a new supervised process |
| POST | `/agents/external/{name}/halt` | Graceful halt |
| GET | `/journal/verify` | Audit chain verification |
| GET | `/processes` | List kernel processes |
| POST | `/mcp` | MCP JSON-RPC endpoint |
| GET | `/mcp/sse` | MCP SSE discovery |

Optional bearer token auth — all endpoints except `/ping` and `/health`.

---

## Architecture

```
┌─────────────────────────────────────────────────┐
│  zeptort daemon                                  │
│                                                  │
│  ┌──────────────┐    ┌────────────────────────┐ │
│  │ External      │    │ Kernel Runtime          │ │
│  │ Process       │    │                         │ │
│  │ Supervisor    │    │  Scheduler → Reactor    │ │
│  │              │    │  Budget → Policy → Journal│ │
│  │ zeptort run  │    │  Supervision trees       │ │
│  │ → restart    │    │  Snapshot + Recovery     │ │
│  │ → backoff    │    │                         │ │
│  │ → recovery   │    │  StepBehavior processes  │ │
│  └──────────────┘    └────────────────────────┘ │
│                                                  │
│  ┌──────────────────────────────────────────┐   │
│  │ SQLite: journal + snapshots + registry    │   │
│  │ SHA-256 hash chain (tamper-evident)       │   │
│  └──────────────────────────────────────────┘   │
│                                                  │
│  ┌──────────────────────────────────────────┐   │
│  │ HTTP/REST API + MCP JSON-RPC + SSE        │   │
│  └──────────────────────────────────────────┘   │
└─────────────────────────────────────────────────┘
```

Two modes of operation:
- **External process supervisor** (CLI, no Rust needed) — wraps any binary with restart policies, backoff, and audit logging
- **Kernel runtime** (Rust library) — full durable execution with declared effects, journaling, and crash recovery

---

## Features

### Supervision
- Restart policies: `always`, `on-failure`, `never`
- Exponential backoff (100ms base, 30s cap)
- OTP-style supervision trees: OneForOne, OneForAll, RestForOne
- Halt is terminal regardless of restart policy
- Recovery sweep on daemon restart (orphaned agents resurrected from SQLite)

### Durability
- SQLite journal with 23 entry types
- SHA-256 hash-chained audit trail (tamper-evident)
- Periodic snapshots with pruning
- Crash recovery replays recorded results (no re-execution)
- Idempotency keys for effect deduplication

### Budget & Policy
- Per-process token and cost limits
- Per-effect-kind policy (allow/deny/require-approval)
- Human approval gateway with HTTP endpoints
- Budget checked before every effect dispatch

### Observability
- `zeptort top --live` — real-time TUI dashboard
- `zeptort audit` — journal integrity verification
- `/metrics` endpoint with atomic counters
- Structured logging via `tracing` crate
- Web dashboard with live agent cards ([deploy/dashboard/](deploy/dashboard/))

---

## Rust Library (Optional)

For full control, embed ZeptoRT as a Rust library:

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
            EnvelopePayload::User(Payload::Text(text)) => {
                StepResult::Suspend(EffectRequest::new(
                    EffectKind::LlmCall,
                    serde_json::json!({ "prompt": text, "model": "claude-sonnet-4" }),
                ))
            }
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

16 effect kinds: LlmCall, Http, DbQuery, HumanApproval, ObjectFetch, VectorSearch, CliExec, SandboxExec, Custom, and more. See [docs/GUIDE.md](docs/GUIDE.md) for the full walkthrough.

---

## Design Lineage

| Concept | From | How ZeptoRT uses it |
|---|---|---|
| Supervision trees | Erlang/OTP | OneForOne, OneForAll, RestForOne with backoff and escalation |
| Durable execution | Temporal | Journal + snapshot recovery, deterministic shell |
| Effect as intent | Temporal Activities | Declare side effects, runtime manages execution |
| Budget-aware scheduling | Ray | Per-process budget gates, admission control |

---

## Principles

1. **Supervise > Defend** — let supervisors handle restarts, not application code
2. **Journal > Repeat** — replay recorded results, don't re-execute expensive effects
3. **Declare > Execute** — describe effects as intents; the runtime decides if/when/how
4. **Crash > Corrupt** — restart clean rather than recover from undefined state

---

## Docs

- [ZeptoVM Specification](docs/ZEPTOVM-SPEC.md) — 30-section spec
- [Usage Guide](docs/GUIDE.md) — full walkthrough
- [Background: How ZeptoRT Came to Be](docs/BACKGROUND.md) — 3 failed attempts, 46K lines of BEAM-in-Rust, and why "declare, don't execute" won
- [Handler Conventions](docs/HANDLER-CONVENTIONS.md) — replay safety guidelines
- [Gap Analysis](docs/gap-analysis.md) — spec compliance (17/18 done)
- [Changelog](CHANGELOG.md) — version history
- [Contributing](CONTRIBUTING.md) — how to contribute

---

## License

Apache 2.0 — see [LICENSE](LICENSE)
