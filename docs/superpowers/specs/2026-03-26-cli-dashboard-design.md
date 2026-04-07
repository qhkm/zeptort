# CLI Dashboard Design

**Date:** 2026-03-26
**Status:** Approved
**Scope:** `zeptort top` and `zeptort audit` CLI subcommands

## Motivation

ZeptoStack has all the internal metrics, journal verification, and shield counters needed for a live operational dashboard, but no way to see them from the command line. AVM has `hyperspace-avm top` as a key demo feature. Adding `zeptort top` closes this UX gap.

## Design

### Subcommands

```
zeptort top                    # one-shot: print dashboard and exit
zeptort top --live             # TUI mode: live-updating (1s refresh)
zeptort top --json             # machine-readable JSON output
zeptort audit                  # run journal hash chain verification
```

All commands connect to the running daemon's HTTP API.
- Default: `http://127.0.0.1:9090`
- Override: `--addr <host:port>` flag or `ZEPTORT_ADDR` env var
- Auth: `--token <bearer>` flag or `ZEPTORT_TOKEN` env var
- If daemon isn't running, print error and exit with code 1.

### Two-Tier Data Strategy

**Tier 1 (this spec): Use existing HTTP endpoints with minimal extensions.**

The dashboard renders data from these endpoints:
- `GET /processes` → pid, name, state
- `GET /metrics` → all registered kernel metrics (counters + gauges; see "Metrics endpoint fix" below)
- `GET /journal/verify` → entries_checked, chain_intact (+ structured error on failure)
- `GET /approvals` → pending approval list (count)

**Metrics endpoint fix (required):** The current `/metrics` handler in `server.rs` only serializes 8 hardcoded counters. The kernel `Metrics` struct already supports a generic `snapshot()` view over all registered metrics, including counters and gauges. Fix: change the handler to serialize that full snapshot as a flat JSON object with dot-notation keys as-is (e.g. `"effects.dispatched": 112`, `"processes.active": 3`). Because gauges are signed, metric values should be treated as `i64` in the HTTP response and CLI client. This is a one-function change in `server.rs`, not a new endpoint.

**Journal verify structured error (required):** The current `/journal/verify` endpoint returns an unstructured error string on chain failure. Fix: return structured fields so the CLI never has to parse the error string. Required broken-chain shape:

```json
{
  "entries_checked": 346,
  "chain_intact": false,
  "broken_entry_id": 347,
  "expected_prefix": "a1b2c3d4",
  "actual_prefix": "e5f6a7b8",
  "error": "chain broken at entry 347"
}
```

Success remains:

```json
{
  "entries_checked": 512,
  "chain_intact": true
}
```

Durability-disabled remains:

```json
{
  "entries_checked": 0,
  "chain_intact": true,
  "message": "durability is not enabled; verification skipped"
}
```

**Tier 2 (future follow-up): New `/status/summary` endpoint** that adds per-process counters, journal entry totals, snapshot counts, supervision stats, effect retries/timeouts/streaming. Not in scope for this spec.

### One-Shot Output Layout (Tier 1)

```
ZeptoRT                                    3 processes

PROCESSES
  PID   NAME         STATE
  1     researcher   Ready
  2     notifier     WaitingEffect
  3     daily        WaitingTimer

EFFECTS
  Dispatched: 112    Completed: 106    Failed: 4

DURABILITY
  Turns committed: 170
  Hash chain: intact (512 entries verified)

SHIELD
  Scanned: 89    Blocked: 3    Redacted: 7

APPROVALS
  Pending: 2    Approved: 5    Denied: 1
```

Rendering rules:
- SHIELD section hidden when all shield.* metrics are zero (feature not active)
- APPROVALS section hidden only when there are no pending approvals and all approval metrics are zero
- Process table sorted by PID ascending
- If daemon returns auth error (401), print "authentication required — use --token" and exit

### JSON Output (`--json`)

```json
{
  "processes": [
    {"pid": 1, "name": "researcher", "state": "Ready"},
    {"pid": 2, "name": "notifier", "state": "WaitingEffect"}
  ],
  "effects": {
    "dispatched": 112,
    "completed": 106,
    "failed": 4
  },
  "durability": {
    "turns_committed": 170,
    "chain_intact": true,
    "entries_verified": 512
  },
  "shield": {
    "scanned": 89,
    "blocked": 3,
    "redacted": 7
  },
  "approvals": {
    "pending": 2,
    "approved": 5,
    "denied": 1
  }
}
```

### Live TUI Mode (`--live`)

Uses `ratatui` + `crossterm`. Feature-gated behind `tui` feature flag. If compiled without `tui`, prints "live mode requires --features tui" and exits.

Refreshes every 1 second by re-fetching from the same HTTP endpoints.

Layout is identical to one-shot but rendered as TUI widgets:
- Header bar: "ZeptoRT" + process count
- Process table: `ratatui::widgets::Table`
- Metrics sections: `ratatui::widgets::Paragraph` inside `Block` borders
- Bottom bar: keybindings (`q` quit, `r` force refresh)

No interactivity beyond quit and refresh in v1.

### Audit Command

```
$ zeptort audit
Hash chain: intact
Entries verified: 512
```

Or on failure:
```
$ zeptort audit
Hash chain: BROKEN at entry 347
Expected: a1b2c3d4...
Got:      e5f6a7b8...
```

Calls `GET /journal/verify` and formats the result.

When durability is not enabled, the endpoint returns `{"entries_checked": 0, "chain_intact": true, "message": "..."}`. The audit command detects the `message` field and prints:
```
Durability not enabled — verification skipped.
```

### Partial Fetch Failures

The one-shot dashboard fetches 4 endpoints. If some fail (e.g., daemon mid-restart):
- Show available sections normally
- For failed sections, print `[unavailable]` instead of the data
- Exit with code 0 (partial data is still useful)
- If ALL endpoints fail, print error and exit with code 1

### Clap Integration

The existing `main.rs` uses `struct Cli { command: Command }` with `enum Command`. Add `Top` and `Audit` to `enum Command` (not a new top-level enum). Gate behind `#[cfg(feature = "cli")]`.

### HTTP Client

```rust
struct DaemonClient {
    base_url: String,  // always "http://{addr}" — addr is host:port
    token: Option<String>,
    client: reqwest::blocking::Client,  // with 5s timeout
}

impl DaemonClient {
    /// addr is "host:port" (e.g., "127.0.0.1:9090"). Client prepends "http://".
    fn new(addr: &str, token: Option<String>) -> Self;
    fn processes(&self) -> Result<Vec<ProcessInfo>, ClientError>;
    fn metrics(&self) -> Result<MetricsResponse, ClientError>;
    fn journal_verify(&self) -> Result<VerifyResponse, ClientError>;
    fn approvals(&self) -> Result<Vec<ApprovalInfo>, ClientError>;
}

/// Typed metrics response — all metrics from kernel Metrics.
/// Fields use dot-notation keys matching the kernel: "effects.dispatched", "shield.blocked", etc.
type MetricsResponse = HashMap<String, i64>;

fn metric(metrics: &MetricsResponse, key: &str) -> i64 {
    metrics.get(key).copied().unwrap_or(0)
}

struct VerifyResponse {
    pub entries_checked: u64,
    pub chain_intact: bool,
    pub broken_entry_id: Option<u64>,
    pub expected_prefix: Option<String>,
    pub actual_prefix: Option<String>,
    pub error: Option<String>,
    pub message: Option<String>,
}

enum ClientError {
    ConnectionRefused,
    Timeout,
    AuthRequired,
    HttpError(u16, String),
    ParseError(String),
}
```

Uses `reqwest::blocking` (synchronous). Timeout: 5 seconds per request. `--addr` accepts `host:port` format; the client prepends `http://`.

### Dependencies

`reqwest` is already a non-optional dependency in `Cargo.toml` (used by LLM HTTP workers). Add the `blocking` feature to the existing entry:

```toml
# Modify existing reqwest line to add "blocking"
reqwest = { version = "0.12", features = ["json", "stream", "blocking"] }

[dependencies.ratatui]
version = "0.29"
optional = true

[dependencies.crossterm]
version = "0.28"
optional = true

[features]
cli = []  # gates mod cli compilation and Top/Audit subcommands, no new deps needed
tui = ["dep:ratatui", "dep:crossterm"]
```

The `cli` feature gates `mod cli` and the `Top`/`Audit` subcommand variants in the binary entry point. `reqwest` is always available. The `tui` feature additionally enables live mode with ratatui/crossterm.

### Binary Entry Point — Tokio Runtime Conflict

**Critical:** `reqwest::blocking` panics if called from inside a tokio runtime. The existing `main.rs` uses `#[tokio::main]`. Fix: restructure main to conditionally enter tokio only for the `Daemon` subcommand.

```rust
fn main() {
    let cli = Cli::parse();
    match cli.command {
        #[cfg(feature = "cli")]
        Command::Top { addr, token, json, live } => {
            // Synchronous — no tokio runtime
            cli::top::run(&addr, token, json, live);
        }
        #[cfg(feature = "cli")]
        Command::Audit { addr, token } => {
            // Synchronous — no tokio runtime
            cli::audit::run(&addr, token);
        }
        Command::Daemon { .. } => {
            // Async — needs tokio runtime
            tokio::runtime::Runtime::new().unwrap().block_on(async {
                // existing daemon startup code
            });
        }
        Command::Check { .. } => {
            // Synchronous
            // existing check code
        }
    }
}
```

This replaces `#[tokio::main]` with manual runtime construction only for the daemon path. `Check`, `Top`, and `Audit` stay synchronous.

### File Layout

```
src/cli/              # NEW directory
├── mod.rs            # CLI subcommand enum, dispatch
├── client.rs         # DaemonClient HTTP client
├── top.rs            # one-shot + --json formatting
├── top_tui.rs        # live TUI mode (behind tui feature)
└── audit.rs          # journal verify command
```

### Binary Entry Point

The existing [src/main.rs](/Users/dr.noranizaahmad/ios/zeptort/src/main.rs) gets extended with clap subcommands. Keep the current `struct Cli { command: Command }` shape; only add `Top` and `Audit` to `enum Command`.

```rust
#[derive(clap::Parser)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(clap::Subcommand)]
enum Command {
    Daemon { /* existing daemon args */ },
    Check { /* existing check args */ },
    #[cfg(feature = "cli")]
    Top {
        #[arg(long, default_value = "127.0.0.1:9090")]
        addr: String,
        #[arg(long, env = "ZEPTORT_TOKEN")]
        token: Option<String>,
        #[arg(long)]
        json: bool,
        #[arg(long)]
        live: bool,
    },
    #[cfg(feature = "cli")]
    Audit {
        #[arg(long, default_value = "127.0.0.1:9090")]
        addr: String,
        #[arg(long, env = "ZEPTORT_TOKEN")]
        token: Option<String>,
    },
}
```

### Testing

**Unit tests (~8):**
- `DaemonClient` methods parse response JSON correctly
- One-shot formatter produces expected layout from mock data
- SHIELD section hidden when metrics are zero
- APPROVALS section hidden when metrics are zero
- JSON output is valid JSON matching expected schema
- Audit formats intact chain correctly
- Audit formats broken chain with entry ID
- `--addr` and `--token` flags parsed correctly

**No integration tests against live daemon** — that's manual testing. The unit tests mock HTTP responses.

### What This Does NOT Cover

- Per-process effect/turn counts (Tier 2 — requires `/status/summary`)
- Supervision stats (links, monitors, restart counts per process)
- Effect retries, timeouts, streaming counts
- Interactive TUI features (process selection, drill-down, log tailing)
- Remote deployment (assumes localhost daemon)

### Files Touched

| File | Change |
|---|---|
| `Cargo.toml` | Add `blocking` to existing `reqwest`; add ratatui/crossterm optional deps; add cli/tui features |
| `src/cli/mod.rs` | NEW: subcommand dispatch |
| `src/cli/client.rs` | NEW: DaemonClient HTTP client |
| `src/cli/top.rs` | NEW: one-shot + JSON formatting |
| `src/cli/top_tui.rs` | NEW: live TUI (behind tui feature) |
| `src/cli/audit.rs` | NEW: journal verify command |
| `src/main.rs` | Extend with clap subcommands and conditional tokio runtime entry |
| `src/main.rs` | Wire in `mod cli;` and extend clap subcommands |
