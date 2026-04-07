# `zeptort run` MVP Design - External Process Supervision (Phase 1)

**Date:** 2026-04-08  
**Status:** Revised draft  
**Scope:** Launch arbitrary external commands under the daemon, persist their lifecycle, and expose control via CLI (`run`, `status`, `halt`, `kill`, `ping`)

## Motivation

zeptort already has several pieces of an Agent VM:

- durable journal with hash-chain verification
- daemon HTTP control plane
- named processes and restart policies for built-in agents
- top/audit CLI surfaces
- approval and shield foundations

What it does **not** have is a way to supervise an arbitrary external command such as:

```bash
zeptort run --name zeptoclaw -- zeptoclaw chat "research X"
```

That gap matters more than the next layer of polish. Until zeptort can wrap a real external agent process, it is still primarily a runtime for behaviors compiled into the binary.

Phase 1 should therefore prove one thing cleanly:

> zeptort can launch, track, restart, halt, kill, and audit a named external command through the daemon.

That is enough to dogfood zeptoclaw-under-zeptort and enough to justify later phases such as cooperative usage reporting, privacy logs, and proxy-based interception.

## Design Principles

1. **Reuse existing daemon patterns.** This should extend the current daemon/control-plane model, not invent a second runtime architecture.
2. **Do not force external OS processes into `StepBehavior`.** They have different lifecycle semantics from scheduler-managed behaviors.
3. **Background-first MVP.** Live attached terminal streaming is useful, but not necessary to prove the core value.
4. **Persist operator-relevant state.** `status <name>` must still be meaningful after exit and after daemon restart.
5. **Keep Phase 1 honest.** If a capability needs streaming attach, PTY handling, or tricky reattachment semantics, it belongs in the next phase.

## Non-goals

- interactive terminal attachment / PTY management
- stdout/stderr SSE streaming to the CLI
- cooperative token/cost reporting from wrapped processes
- HTTPS proxying / network interception
- approval workflows injected into wrapped external processes
- sandbox isolation (`landlock`, `bubblewrap`, etc.)
- log rotation and retention policies beyond basic append-to-file
- cross-machine clustering or remote execution

Phase 1 is strictly about **external process supervision + persisted lifecycle state + control CLI**.

## User Experience

### CLI Surface

```bash
zeptort run --name <agent-name> [--restart never|on-failure|always] [--cwd <path>] -- <command> [args...]
zeptort status
zeptort status <name>
zeptort halt <name>
zeptort kill --all
zeptort ping
```

All commands target the running daemon:

- default address: `127.0.0.1:9090`
- override: `--addr <host:port>` or `ZEPTORT_ADDR`
- auth: `--token <bearer>` or `ZEPTORT_TOKEN`
- if the daemon is down: print a clear error and exit 1

### `zeptort run` semantics

Example:

```bash
zeptort run --name zeptoclaw --restart on-failure -- zeptoclaw chat "what is rust?"
```

Phase 1 behavior:

1. Parse `--name`, restart policy, optional `--cwd`, then the command after `--`.
2. POST to the daemon.
3. Daemon launches the command as a supervised external process.
4. CLI prints the assigned OS PID, log file path, and returns success immediately.

Example output:

```bash
$ zeptort run --name zeptoclaw -- zeptoclaw chat "what is rust?"
[zeptort] started zeptoclaw
[zeptort] pid: 4821
[zeptort] log: ~/.zeptort/agents/zeptoclaw.log
```

This is intentionally a **background-oriented** launch model. It keeps Phase 1 small and avoids pretending we already have a reliable attached-terminal story.

### `zeptort status`

Summary view:

```bash
$ zeptort status
NAME         PID    STATE       UPTIME    RESTARTS    EXIT
zeptoclaw    4821   running     12m34s    0           -
researcher   5102   running     2m15s     1           -
old-coder    -      exited      -         3           137
```

Detailed view:

```bash
$ zeptort status zeptoclaw
Name:           zeptoclaw
State:          running
PID:            4821
Started:        2026-04-08 01:23:45
Uptime:         12m34s
Restart policy: on-failure
Restarts:       0
Command:        zeptoclaw chat "what is rust?"
Working dir:    /current/user/cwd
Log file:       ~/.zeptort/agents/zeptoclaw.log
Recent output:  (last 5 lines)
  ...
```

### `halt`, `kill`, and `ping`

- `halt <name>` sends SIGTERM, waits for a grace period, then SIGKILL if needed.
- `kill --all` immediately SIGKILLs all supervised external processes.
- `ping` checks daemon liveness and exits 0/1.

## Architecture

### Core choice

Phase 1 should model wrapped commands as **daemon-managed external processes**, not as scheduler `StepBehavior`s.

That means:

- no new `ExternalAgentBehavior`
- no attempt to represent stdout/stderr as behavior messages
- no requirement that external processes participate in the scheduler mailbox/effect loop

Instead, the daemon owns a separate external-process registry with durable metadata and a small control surface.

### New module: `src/daemon/external_process.rs`

This module manages OS child processes launched by the daemon.

```rust
pub struct ExternalProcessSpec {
    name: String,
    command: String,
    args: Vec<String>,
    cwd: PathBuf,
    restart_policy: ExternalRestartPolicy,
    env: HashMap<String, String>,
}

pub enum ExternalRestartPolicy {
    Never,
    OnFailure,
    Always,
}

pub struct ExternalProcessRecord {
    name: String,
    command: String,
    args: Vec<String>,
    cwd: PathBuf,
    pid: Option<u32>,
    state: ExternalProcessState,
    restart_policy: ExternalRestartPolicy,
    restart_count: u32,
    started_at_ms: Option<u64>,
    exited_at_ms: Option<u64>,
    exit_code: Option<i32>,
    signal: Option<i32>,
    log_file: PathBuf,
}

pub enum ExternalProcessState {
    Starting,
    Running,
    Halting,
    Exited,
}
```

Responsibilities:

- spawn `tokio::process::Command`
- redirect stdout/stderr to a per-agent log file
- keep a durable in-daemon registry of named external processes
- update record state on start, exit, halt, kill, and restart
- provide recent-log reads for `status <name>`

### Registry persistence

Phase 1 needs a persisted registry, not just the journal.

Suggested implementation:

- store external process records in SQLite alongside the existing daemon DB
- maintain one row per named external process
- update on lifecycle transitions

Why this matters:

- `status <name>` needs fast lookup for running and exited entries
- the daemon needs restart policy and log-path metadata after restart
- "recently exited" is a query concern, not just an append-only journal concern

### Journal integration

The lifecycle must still be auditable.

Phase 1 should journal external-process lifecycle transitions directly rather than introducing a fake effect model. Suggested journal mapping:

| Event | Journal entry |
|-------|---------------|
| external process registered | `ProcessSpawned` with payload describing external command |
| external process started | `StatePatched` or dedicated payload-bearing lifecycle entry |
| external process exited | `ProcessExited` with exit metadata |
| external process restarted | `ChildRestarted` with restart reason |
| halt requested | `MessageReceived` or a dedicated control payload journal append |
| kill-all requested | one control append per affected process |

The important requirement is not perfect semantic purity. The important requirement is:

- every operator action is journaled
- every externally visible lifecycle transition is journaled
- `zeptort audit` still verifies the hash chain

If this needs a small runtime helper for "append journal entry for external process record", that is acceptable for Phase 1.

### Restart handling

Phase 1 should reuse the daemon's existing restart-loop pattern instead of trying to reuse scheduler supervision types directly.

Rules:

- `never`: never restart
- `on-failure`: restart when exit is abnormal or non-zero
- `always`: restart on any exit

Use a simple per-name restart counter plus backoff, similar to existing daemon-managed agent restart behavior.

### HTTP endpoints

Add external-process endpoints under a dedicated namespace:

```text
POST   /agents/external
GET    /agents/external
GET    /agents/external/{name}
POST   /agents/external/{name}/halt
POST   /agents/external/kill
GET    /ping
```

Request:

```json
{
  "name": "zeptoclaw",
  "command": "zeptoclaw",
  "args": ["chat", "what is rust?"],
  "restart_policy": "on-failure",
  "cwd": "/path/to/project"
}
```

Response:

```json
{
  "name": "zeptoclaw",
  "pid": 4821,
  "state": "running",
  "log_file": "/home/user/.zeptort/agents/zeptoclaw.log"
}
```

Notes:

- keep auth behavior identical to the existing daemon HTTP API
- `GET /agents/external/{name}` should include recent log lines
- Phase 1 does **not** include `/stream`

### CLI implementation

Add new CLI commands:

- `run`
- `status`
- `halt`
- `kill`
- `ping`

These should be regular HTTP clients, similar in spirit to `top` and `audit`, not special daemon/bootstrap logic.

### Configuration

Add a top-level config section for defaults:

```toml
[external_agents]
default_restart_policy = "on-failure"
default_max_restarts = 3
default_backoff = "exponential"
log_dir = "~/.zeptort/agents"
graceful_shutdown_grace_ms = 5000
```

Optional Phase 1 behavior:

- if omitted, use built-in defaults
- CLI flags override config defaults

## Recovery Semantics

If the daemon crashes while external processes are still running, Phase 1 should **not** attempt clever reattachment.

On daemon startup:

1. load persisted external process records
2. any record previously marked `running` or `halting` is treated as no longer attached
3. mark it exited with a daemon-recovery reason
4. apply restart policy from that point

This is not perfect, but it is predictable and implementable.

Explicitly deferred:

- reattach by PID
- orphan cleanup across reboot
- marker-file based orphan killing

## Open Questions

1. **Background-only `run` in Phase 1, or add `--wait`?**  
   Recommendation: background-only for Phase 1. Add attach/wait later.

2. **Should external processes appear in existing `top` output?**  
   Recommendation: yes, but as a clearly separate category or with a type column.

3. **Should `status` retain exited entries forever or keep a recent window?**  
   Recommendation: retain until explicitly pruned in a later phase; simplest for MVP.

4. **Do we inject helper env vars?**  
   Recommendation: yes. At minimum `ZEPTORT_AGENT_NAME` and `ZEPTORT_DAEMON_ADDR`.

## Test Plan

### Unit tests

In `src/daemon/external_process.rs`:

- spawn spec validation
- record transitions `Starting -> Running -> Exited`
- restart policy decisions for `never`, `on-failure`, `always`
- halt flow transitions `Running -> Halting -> Exited`
- recovery mapping from persisted `running` state to post-restart recovered state

### Integration tests

In `tests/external_process_lifecycle.rs`:

- spawn `sleep 1`, verify record becomes exited with code 0
- spawn `false`, verify `on-failure` restarts it
- spawn `sleep 60`, halt via HTTP, verify graceful shutdown path
- spawn multiple processes, kill all, verify all records update
- restart daemon with persisted external record, verify recovery behavior matches spec

### Manual smoke test

```bash
zeptort daemon --config tests/fixtures/external_agent_test.toml &
zeptort run --name echo-agent -- echo "hello from wrapped agent"
zeptort status echo-agent
zeptort run --name sleep-agent -- sleep 30
zeptort status
zeptort halt sleep-agent
zeptort status sleep-agent
zeptort ping
```

## Demo Scenario

End state after Phase 1 ships:

```bash
# Terminal 1
$ zeptort daemon
[INFO] zeptort daemon listening on 127.0.0.1:9090

# Terminal 2
$ zeptort run --name zeptoclaw -- zeptoclaw chat "explain rust ownership in 3 sentences"
[zeptort] started zeptoclaw
[zeptort] pid: 4821
[zeptort] log: ~/.zeptort/agents/zeptoclaw.log

$ zeptort status zeptoclaw
Name:           zeptoclaw
State:          running
PID:            4821
Restart policy: on-failure
Log file:       ~/.zeptort/agents/zeptoclaw.log

# Terminal 3
$ zeptort top --live
ZEPTORT
TYPE       NAME         STATE      UPTIME    RESTARTS
external   zeptoclaw    running    8s        0

$ zeptort audit
✓ journal verified: hash chain intact
```

This is enough for the first dogfood demo: zeptort is supervising a real external agent process, and the operator can inspect and control it through the daemon.

## Estimated Effort

- external process registry and spawn/halt/kill logic: 4-5 hours
- persistence for external records: 2-3 hours
- HTTP endpoints: 2-3 hours
- CLI commands: 3-4 hours
- tests and smoke verification: 4 hours
- docs updates: 1-2 hours

**Total: ~16-20 hours of focused work**

That is still real work, but it is materially smaller and cleaner than a Phase 1 that also includes attached streaming semantics.

## What This Unlocks

Once this ships, later phases become additive:

- **Phase 2:** cooperative usage reporting from wrapped agents
- **Phase 3:** privacy log format and tooling
- **Phase 4:** proxy-based observation/interception
- **Phase 5:** attached streaming / PTY / `run --attach`

The key point is that Phase 1 establishes the right primitive first: **named external process supervision under the daemon**.

## Decision Required Before Implementation

If zeptort is going to be positioned as an Agent VM, this spec is a reasonable first implementation slice.

If approved:

1. Confirm the background-first Phase 1 contract
2. Resolve the four open questions
3. Convert this spec into an implementation task breakdown
4. Execute
