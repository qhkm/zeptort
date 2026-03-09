# zeptort Daemon Binary Design

> **For Claude:** REQUIRED SUB-SKILL: Use superpowers:writing-plans to create the implementation plan.

**Goal:** Add a `zeptort` binary to the existing crate that loads TOML config, spawns agents using built-in behavior types, and exposes REST + MCP endpoints for full runtime control.

**Architecture:** Single binary with `[[bin]]` target in Cargo.toml. The `daemon/` module lives alongside existing library code. Axum HTTP server serves both REST and MCP (SSE). Config-driven agent spawning with 4 built-in behavior types.

**Tech Stack:** clap (CLI), toml/serde (config), axum (HTTP), tokio (async runtime)

**Date:** 2026-03-09

---

## Config Format

```toml
[daemon]
bind = "127.0.0.1:9090"
db_path = "./zeptort.db"
log_level = "info"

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

[agents.supervision]
max_restarts = 5
backoff = "exponential"

[[agents]]
name = "notifier"
type = "http_webhook"
url = "https://hooks.slack.com/..."
method = "POST"
auto_start = true

[[agents]]
name = "daily-digest"
type = "cron"
schedule = "0 9 * * *"
provider = "anthropic"
model = "claude-haiku-4-5"
prompt = "Summarize yesterday's activity"

[[agents]]
name = "research-pipeline"
type = "pipeline"
steps = ["researcher", "notifier"]
```

## Built-in Behavior Types

| Type | Config fields | What it does |
|------|--------------|-------------|
| `llm` | provider, model, system_prompt, tools, budget | Multi-turn LLM agent via `EffectKind::LlmCall` |
| `http_webhook` | url, method, headers | Forwards messages to HTTP endpoint via `EffectKind::Http` |
| `cron` | schedule, provider/model/prompt OR url | Timer-triggered LLM call or HTTP request |
| `pipeline` | steps (list of agent names) | Sequential: output of step N becomes input of step N+1 |

## HTTP Endpoints (REST)

| Method | Path | Purpose |
|--------|------|---------|
| GET | `/health` | Liveness check |
| GET | `/metrics` | Runtime metrics (processes, effects, turns, budget) |
| GET | `/processes` | List all processes with state |
| GET | `/processes/:pid` | Single process detail (state, mailbox depth, budget remaining) |
| POST | `/processes/:pid/send` | Send message to process |
| POST | `/spawn` | Spawn agent at runtime (JSON body with agent config) |
| POST | `/kill/:pid` | Kill process |
| POST | `/config/reload` | Hot-reload TOML config, diff agents, start/stop |
| GET | `/approvals` | List pending human approvals |
| POST | `/approvals/:id/resolve` | Approve/deny a pending approval |
| GET | `/journal/:pid` | Inspect journal entries for a process |
| GET | `/snapshots/:pid` | List snapshots for a process |

## MCP Server (JSON-RPC 2.0)

Same operations as MCP tools via SSE transport:

- `spawn`, `send`, `kill`, `list_processes`, `get_process`
- `get_metrics`, `reload_config`
- `list_approvals`, `resolve_approval`
- `get_journal`, `get_snapshots`

## CLI

```bash
zeptort daemon                    # start with ./zeptort.toml
zeptort daemon -c agents.toml    # custom config path
zeptort check -c agents.toml     # validate config without starting
```

Uses clap. Three commands for v1.

## File Structure

```
src/
├── main.rs              # CLI entry point (clap)
├── daemon/
│   ├── mod.rs           # Daemon struct — owns runtime, config, server
│   ├── config.rs        # TOML parsing, validation, agent config types
│   ├── behaviors/
│   │   ├── mod.rs
│   │   ├── llm_agent.rs       # LlmAgent: StepBehavior impl
│   │   ├── http_webhook.rs    # HttpWebhook: StepBehavior impl
│   │   ├── cron.rs            # CronAgent: StepBehavior impl
│   │   └── pipeline.rs        # PipelineAgent: StepBehavior impl
│   ├── server.rs        # Axum HTTP server + REST routes
│   ├── mcp.rs           # MCP JSON-RPC handler + SSE transport
│   └── reload.rs        # Config diff + hot-reload logic
```

`Cargo.toml` gets a `[[bin]]` target for `src/main.rs`. Library stays as `[lib]`.

## Signal Handling

- SIGTERM/SIGINT: graceful shutdown — stop accepting, drain turns, flush journal, exit
- SIGHUP: trigger config reload (same as POST `/config/reload`)

## Dependencies to Add

- `clap` — CLI arg parsing
- `toml` — config file parsing
- `tracing-subscriber` — structured logging setup
- `cron` (or similar) — cron schedule parsing for CronAgent
