# zeptort Guide

A step-by-step guide to building agents with zeptort.

---

## 1. Your First Agent

Every agent implements the `StepBehavior` trait. The runtime calls `handle()` once per turn with one message.

```rust
use zeptort::core::behavior::StepBehavior;
use zeptort::core::message::{Envelope, EnvelopePayload, Payload};
use zeptort::core::step_result::StepResult;
use zeptort::core::turn_context::TurnContext;
use zeptort::error::Reason;

struct EchoAgent;

impl StepBehavior for EchoAgent {
    fn init(&mut self, _checkpoint: Option<Vec<u8>>) -> StepResult {
        StepResult::Continue
    }

    fn handle(&mut self, msg: Envelope, ctx: &mut TurnContext) -> StepResult {
        if let EnvelopePayload::User(Payload::Text(text)) = &msg.payload {
            // Echo back to sender
            if let Some(from) = msg.from {
                ctx.send_text(from, &format!("echo: {text}"));
            }
        }
        StepResult::Continue
    }

    fn terminate(&mut self, _reason: &Reason) {}
}
```

Spawn and run it:

```rust
use zeptort::kernel::runtime::SchedulerRuntime;

let mut runtime = SchedulerRuntime::new();
let pid = runtime.spawn(Box::new(EchoAgent));

// Send a message
runtime.send(pid, "hello");

// Run scheduler — returns false when all processes are parked or done
while runtime.tick() {}
```

### StepResult options

| Result | Meaning |
|--------|---------|
| `Continue` | Handled, check mailbox for more messages |
| `Wait` | Mailbox empty, park until a message arrives |
| `Suspend(EffectRequest)` | Request a side effect, park until result arrives |
| `Done(Reason)` | Process exits normally |
| `Fail(Reason)` | Process exits abnormally (triggers supervision) |

---

## 2. Effects — Calling LLMs, HTTP, etc.

Agents never do I/O directly. They declare what they want via `EffectRequest`, and the runtime handles execution.

```rust
use zeptort::core::effect::{EffectRequest, EffectKind, RetryPolicy, BackoffKind};

fn handle(&mut self, msg: Envelope, ctx: &mut TurnContext) -> StepResult {
    match &msg.payload {
        // Step 1: Receive user message, request LLM call
        EnvelopePayload::User(Payload::Text(prompt)) => {
            self.pending_prompt = Some(prompt.clone());
            StepResult::Suspend(EffectRequest {
                effect_id: EffectId::new(),
                kind: EffectKind::LlmCall,
                input: serde_json::json!({
                    "prompt": prompt,
                    "model": "claude-sonnet-4",
                }),
                timeout: Duration::from_secs(30),
                retry: RetryPolicy {
                    max_attempts: 3,
                    backoff: BackoffKind::Exponential { base_ms: 1000, max_ms: 10000 },
                    retry_on: vec![],
                },
                idempotency_key: Some(format!("turn-{}", ctx.turn_id)),
                compensation: None,
            })
        }

        // Step 2: Receive effect result in a later turn
        EnvelopePayload::Effect(result) => {
            match result.status {
                EffectStatus::Succeeded => {
                    self.response = result.output.clone();
                }
                EffectStatus::Failed => {
                    // Handle failure
                }
                _ => {}
            }
            StepResult::Continue
        }

        _ => StepResult::Continue,
    }
}
```

The two-turn pattern (request in turn 1, receive in turn 2) is fundamental. The runtime:

1. Journals the `EffectRequest` before dispatching
2. Checks budget and policy
3. Dispatches to the Reactor (background tokio runtime)
4. Reactor executes with retry and timeout
5. Journals the `EffectResult`
6. Delivers result to the process mailbox
7. Process wakes up, handles the result in a new turn

If the process crashes between steps 5 and 7, recovery replays the recorded result — no re-execution.

### Available effect kinds

`LlmCall`, `Http`, `DbQuery`, `DbWrite`, `CliExec`, `SandboxExec`, `BrowserAutomation`, `PublishEvent`, `HumanApproval`, `HumanInput`, `SleepUntil`, `Spawn`, `ObjectFetch`, `ObjectPut`, `VectorSearch`, `Custom(String)`

---

## 3. Supervision

Supervisors monitor child processes and restart them on failure.

```rust
use zeptort::core::supervisor::{SupervisorSpec, BackoffPolicy, ChildSpec, RestartStrategy};

let spec = SupervisorSpec {
    max_restarts: 5,
    restart_window_ms: 60_000,
    backoff: BackoffPolicy::Exponential { base_ms: 1000, max_ms: 30_000 },
};

// Spawn a supervisor with two children
let supervisor_pid = runtime.spawn_supervisor(spec, vec![
    Box::new(MyAgent::new("agent-a")),
    Box::new(MyAgent::new("agent-b")),
]);
```

### Restart strategies

| Strategy | Behavior |
|----------|----------|
| **OneForOne** | Only restart the crashed child |
| **OneForAll** | Restart all children when one crashes |
| **RestForOne** | Restart the crashed child and all children started after it |

### Backoff policies

| Policy | Behavior |
|--------|----------|
| `Immediate` | Restart instantly |
| `Fixed(ms)` | Wait fixed duration between restarts |
| `Exponential { base_ms, max_ms }` | Double the delay each restart, capped at max |

If `max_restarts` is exceeded within `restart_window_ms`, the supervisor itself fails — escalating to its parent supervisor.

---

## 4. Durability — Journal + Snapshots

Enable persistence so processes survive crashes.

```rust
// Create runtime with SQLite-backed journal and snapshots
let mut runtime = SchedulerRuntime::with_durability("./agents.db");
```

### What gets persisted

- **Journal**: every lifecycle event — spawns, messages, effect requests/results, state patches, timer events
- **Snapshots**: periodic process state checkpoints (triggered every N turns or on demand)

### How recovery works

```
1. Load latest snapshot for the process
2. Check behavior version (journaled at spawn vs current)
   - If mismatch: call behavior.migrate(old_version, state)
   - If no migration possible: fail the process
3. Replay journal entries after the snapshot
4. Deliver any recorded but undelivered effect results
5. Restore timers from TimerStore
6. Resume scheduling
```

### Implementing snapshot/restore

```rust
impl StepBehavior for MyAgent {
    fn snapshot(&self) -> Option<Vec<u8>> {
        // Serialize your state — called periodically by TurnExecutor
        serde_json::to_vec(&self.state).ok()
    }

    fn restore(&mut self, data: &[u8]) -> Result<(), String> {
        // Deserialize state — called during recovery
        self.state = serde_json::from_slice(data)
            .map_err(|e| e.to_string())?;
        Ok(())
    }
}
```

---

## 5. Budget & Policy

### Budget gating

Set per-process limits on token usage and cost:

```rust
use zeptort::control::budget::BudgetGate;

let budget = BudgetGate::new()
    .with_token_limit(100_000)
    .with_cost_limit_microdollars(5_000_000);  // $5.00

runtime.set_budget(pid, budget);
```

When a process requests an effect that would exceed its budget, the effect is not dispatched. Instead, the process receives `EffectResult { status: Failed, error: "budget exceeded" }`.

### Policy engine

Control which effect kinds are allowed per process:

```rust
use zeptort::control::policy::PolicyEngine;

let mut policy = PolicyEngine::new();

// Deny all browser automation effects
policy.add_rule(EffectKind::BrowserAutomation, PolicyDecision::Deny);

// Require human approval for DB writes
policy.add_rule(EffectKind::DbWrite, PolicyDecision::RequireApproval);

runtime.set_policy(pid, policy);
```

---

## 6. Human Approval

Some effects need human sign-off before execution. The approval gateway provides HTTP endpoints.

```rust
// In your behavior — request approval
StepResult::Suspend(EffectRequest {
    kind: EffectKind::HumanApproval,
    input: serde_json::json!({
        "title": "Deploy to production?",
        "description": "Agent wants to run deployment script",
        "context": { "script": "deploy.sh", "target": "prod" },
    }),
    timeout: Duration::from_secs(3600),  // 1 hour to approve, then auto-deny
    ..Default::default()
})
```

The runtime parks the process in `WaitingEffect` state. A human reviews via HTTP:

```bash
# List pending approvals
curl localhost:9090/approvals

# Approve
curl -X POST localhost:9090/approvals/abc123/resolve -d '{"approved": true}'

# Deny
curl -X POST localhost:9090/approvals/abc123/resolve -d '{"approved": false}'
```

If no response within the timeout, the effect auto-denies and the process receives a failure result.

---

## 7. Behavior Versioning

Long-lived agents may need code updates between deployments. zeptort tracks behavior versions in the journal.

```rust
impl StepBehavior for MyAgent {
    fn meta(&self) -> Option<BehaviorMeta> {
        Some(BehaviorMeta {
            module: "my_agent".into(),
            version: "2.0.0".into(),  // bumped from 1.0.0
        })
    }

    fn migrate(&self, old_version: &str, state: serde_json::Value) -> Option<serde_json::Value> {
        match old_version {
            "1.0.0" => {
                // Transform v1 state to v2 format
                let mut new_state = state;
                new_state["migrated_from"] = serde_json::json!("1.0.0");
                new_state["new_field"] = serde_json::json!("default_value");
                Some(new_state)
            }
            _ => None,  // Unknown version — fail the process
        }
    }
}
```

During crash recovery, the runtime compares the version stored in the journal (at spawn time) against the current behavior's version. On mismatch, it calls `migrate()`. If migration returns `None`, the process fails safely rather than running with incompatible state.

---

## 8. Config-Driven Daemon

For users who don't want to write Rust, the `zeptort daemon` runs agents from a TOML config file.

```toml
# zeptort.toml

[daemon]
bind = "127.0.0.1:9090"
db_path = "./zeptort.db"
log_level = "info"

[[agents]]
name = "researcher"
type = "llm"
provider = "anthropic"
model = "claude-sonnet-4"
system_prompt = "You are a research assistant. Search the web and synthesize findings."
tools = ["web_fetch"]
auto_start = true

[agents.budget]
token_limit = 100000
cost_limit_usd = 5.00

[agents.supervision]
max_restarts = 5
backoff = "exponential"

[[agents]]
name = "slack-notifier"
type = "http_webhook"
url = "https://hooks.slack.com/services/..."
method = "POST"
auto_start = true

[[agents]]
name = "daily-digest"
type = "cron"
schedule = "0 9 * * *"
provider = "anthropic"
model = "claude-haiku-4-5"
prompt = "Summarize yesterday's activity from the research agent."

[[agents]]
name = "research-to-slack"
type = "pipeline"
steps = ["researcher", "slack-notifier"]
```

```bash
# Start the daemon
zeptort daemon

# Custom config path
zeptort daemon -c my-agents.toml

# Validate config without starting
zeptort check -c my-agents.toml
```

### Built-in agent types

| Type | Purpose |
|------|---------|
| `llm` | Multi-turn LLM agent with system prompt, tools, and budget |
| `http_webhook` | Forwards messages to an HTTP endpoint |
| `cron` | Timer-triggered LLM call or HTTP request |
| `pipeline` | Sequential chain: output of agent A feeds agent B |

### Runtime control

Once running, interact via REST or MCP:

```bash
# List processes
curl localhost:9090/processes

# Send a message
curl -X POST localhost:9090/processes/1/send \
  -H "Content-Type: application/json" \
  -d '{"text": "research quantum computing advances in 2026"}'

# Spawn a new agent at runtime
curl -X POST localhost:9090/spawn \
  -H "Content-Type: application/json" \
  -d '{"name": "ad-hoc", "type": "llm", "model": "claude-haiku-4-5", "system_prompt": "Quick helper"}'

# Kill a process
curl -X POST localhost:9090/kill/3

# Hot-reload config-managed agents without restart
curl -X POST localhost:9090/config/reload

# Check health and metrics
curl localhost:9090/health
curl localhost:9090/metrics

# MCP initialize
curl -X POST localhost:9090/mcp \
  -H "Content-Type: application/json" \
  -d '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}'
```

`POST /config/reload` reconciles agents declared in the TOML file. Ad-hoc agents created with `POST /spawn` are left running.

For the sessioned MCP transport, open `GET /mcp/sse` first and post JSON-RPC requests to the `/mcp/messages?session_id=...` endpoint advertised by the stream. The initial SSE events also advertise the available notification methods, the `notifications/list` schema-discovery method, and a `session_meta` event with the idle timeout plus reconnect/heartbeat hints. MCP sessions expire after 90 seconds without a message on the session-bound endpoint, so long-lived clients should send regular `ping` calls if they are otherwise idle. Reconnecting clients can send `Last-Event-ID` to replay retained notification frames; if the requested id is outside the retained window, the stream emits `resync_required` before the fresh bootstrap. If a client posts to an expired or unknown session, the daemon returns a JSON-RPC error with reconnect details in `error.data`. The SSE channel then emits daemon/runtime notifications for process lifecycle, effect lifecycle, policy decisions, supervision activity, budget events, approvals, and config reloads.
