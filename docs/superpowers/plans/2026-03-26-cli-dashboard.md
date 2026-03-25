# CLI Dashboard Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add `zeptort top` (one-shot + live TUI) and `zeptort audit` CLI subcommands that connect to the running daemon's HTTP API.

**Architecture:** Server-side: fix `/metrics` to serialize full snapshot, fix `/journal/verify` for structured errors. Client-side: new `src/cli/` module with `DaemonClient` (reqwest::blocking), formatters for one-shot/JSON/TUI output, and audit command. Entry point restructured for conditional tokio runtime.

**Tech Stack:** Rust, `reqwest::blocking`, `ratatui` + `crossterm` (optional), `clap`, `serde_json`

**Spec:** `docs/superpowers/specs/2026-03-26-cli-dashboard-design.md`

---

## File Map

### Modified files (server-side fixes)

| File | Change |
|---|---|
| `src/daemon/server.rs` | Fix `/metrics` to use `Metrics::snapshot()`; fix `/journal/verify` structured error |
| `Cargo.toml` | Add `blocking` to reqwest features; add ratatui/crossterm optional; add cli/tui features |
| `src/main.rs` | Replace `#[tokio::main]` with conditional runtime; add Top/Audit subcommands |
| `src/lib.rs` | Add `pub mod cli;` behind `#[cfg(feature = "cli")]` |

### New files (CLI)

| File | Responsibility |
|---|---|
| `src/cli/mod.rs` | Re-exports |
| `src/cli/client.rs` | `DaemonClient` — HTTP client to daemon API |
| `src/cli/top.rs` | One-shot + JSON dashboard formatting |
| `src/cli/top_tui.rs` | Live TUI mode (behind `tui` feature) |
| `src/cli/audit.rs` | Journal verify command |

---

## Task 1: Server-side fixes (metrics + journal verify)

**Files:**
- Modify: `src/daemon/server.rs`

- [ ] **Step 1: Write test for full metrics snapshot endpoint**

In server.rs tests (or a new test), verify that the metrics endpoint returns ALL registered counters, not just 8:

```rust
#[test]
fn test_metrics_returns_full_snapshot() {
    // The Metrics struct registers 26 counters + 2 gauges = 28 entries.
    // The HTTP endpoint should return all of them.
    // Create a Metrics, inc some counters, call snapshot(), verify all keys present.
}
```

- [ ] **Step 2: Fix /metrics handler to use snapshot()**

Replace the hardcoded JSON in the `metrics()` handler:

```rust
async fn metrics(State(state): State<AppState>) -> Json<serde_json::Value> {
    let rt = state.runtime.lock().await;
    let snap = rt.metrics().snapshot();
    let map: serde_json::Map<String, serde_json::Value> = snap
        .into_iter()
        .map(|(k, v)| (k.to_string(), serde_json::Value::Number(v.into())))
        .collect();
    Json(serde_json::Value::Object(map))
}
```

- [ ] **Step 3: Fix /journal/verify for structured error response**

Read the current `journal_verify` handler. Update it to return structured JSON on failure:

```rust
// On success:
Json(json!({"entries_checked": report.entries_checked, "chain_intact": true}))

// On failure (currently returns error string):
Json(json!({
    "entries_checked": /* entries checked before break */,
    "chain_intact": false,
    "error": error_string,
}))
```

Note: The `verify()` method returns `Result<VerifyReport, String>`. The error string contains the entry ID and hash prefixes. For Tier 1, it's acceptable to return the error string in the `error` field and let the CLI parse it if it wants structured fields. Full structured fields (`broken_entry_id`, `expected_prefix`, `actual_prefix`) can be added when `verify()` returns a richer error type.

- [ ] **Step 4: Run all tests**

Run: `cd /Users/dr.noranizaahmad/ios/zeptort && cargo test`
Expected: all pass

- [ ] **Step 5: Commit**

```bash
git add src/daemon/server.rs && git commit -m "fix: /metrics returns full snapshot, /journal/verify returns structured errors"
```

---

## Task 2: Cargo.toml + feature flags

**Files:**
- Modify: `Cargo.toml`

- [ ] **Step 1: Add `blocking` feature to existing reqwest dependency**

Find the reqwest line and add `"blocking"`:
```toml
reqwest = { version = "0.12", features = ["json", "stream", "blocking"] }
```

- [ ] **Step 2: Add optional TUI dependencies**

```toml
ratatui = { version = "0.29", optional = true }
crossterm = { version = "0.28", optional = true }
```

- [ ] **Step 3: Add feature flags**

```toml
[features]
default = []
shield = ["dep:zeptoshield"]
cli = []
tui = ["dep:ratatui", "dep:crossterm"]
```

Note: `shield` feature already exists — just add `cli` and `tui` alongside it.

- [ ] **Step 4: Verify builds**

```bash
cargo check
cargo check --features cli
cargo check --features tui
cargo check --features shield
```

- [ ] **Step 5: Commit**

```bash
git add Cargo.toml && git commit -m "feat: add cli/tui feature flags and blocking reqwest"
```

---

## Task 3: DaemonClient HTTP client

**Files:**
- Create: `src/cli/mod.rs`
- Create: `src/cli/client.rs`
- Modify: `src/lib.rs` (add `pub mod cli`)

- [ ] **Step 1: Create src/cli/mod.rs**

```rust
pub mod client;
pub mod top;
pub mod audit;
#[cfg(feature = "tui")]
pub mod top_tui;
```

- [ ] **Step 2: Add to src/lib.rs**

```rust
#[cfg(feature = "cli")]
pub mod cli;
```

- [ ] **Step 3: Write failing tests for DaemonClient**

In `src/cli/client.rs`:

```rust
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_client_new_prepends_http() {
        let client = DaemonClient::new("127.0.0.1:9090", None);
        assert_eq!(client.base_url, "http://127.0.0.1:9090");
    }

    #[test]
    fn test_client_error_display() {
        let err = ClientError::ConnectionRefused;
        assert!(!format!("{err}").is_empty());
    }

    #[test]
    fn test_metric_helper_returns_zero_for_missing() {
        let metrics: MetricsResponse = std::collections::HashMap::new();
        assert_eq!(metric(&metrics, "nonexistent"), 0);
    }

    #[test]
    fn test_metric_helper_returns_value() {
        let mut metrics: MetricsResponse = std::collections::HashMap::new();
        metrics.insert("effects.dispatched".into(), 42);
        assert_eq!(metric(&metrics, "effects.dispatched"), 42);
    }
}
```

- [ ] **Step 4: Implement DaemonClient**

```rust
use std::collections::HashMap;
use std::fmt;
use serde::Deserialize;

pub type MetricsResponse = HashMap<String, i64>;

pub fn metric(metrics: &MetricsResponse, key: &str) -> i64 {
    metrics.get(key).copied().unwrap_or(0)
}

#[derive(Debug, Deserialize)]
pub struct ProcessInfo {
    pub pid: u64,
    pub name: Option<String>,
    pub state: String,
}

#[derive(Debug, Deserialize)]
pub struct VerifyResponse {
    pub entries_checked: u64,
    pub chain_intact: bool,
    pub error: Option<String>,
    pub message: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct ApprovalInfo {
    pub effect_id: String,
    pub pid: u64,
    pub kind: String,
    pub description: Option<String>,
}

#[derive(Debug)]
pub enum ClientError {
    ConnectionRefused,
    Timeout,
    AuthRequired,
    HttpError(u16, String),
    ParseError(String),
}

impl fmt::Display for ClientError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ConnectionRefused => write!(f, "connection refused — is the daemon running?"),
            Self::Timeout => write!(f, "request timed out"),
            Self::AuthRequired => write!(f, "authentication required — use --token"),
            Self::HttpError(code, msg) => write!(f, "HTTP {code}: {msg}"),
            Self::ParseError(msg) => write!(f, "parse error: {msg}"),
        }
    }
}

pub struct DaemonClient {
    pub base_url: String,
    token: Option<String>,
    client: reqwest::blocking::Client,
}

impl DaemonClient {
    pub fn new(addr: &str, token: Option<String>) -> Self {
        let client = reqwest::blocking::Client::builder()
            .timeout(std::time::Duration::from_secs(5))
            .build()
            .expect("failed to build HTTP client");
        Self {
            base_url: format!("http://{addr}"),
            token,
            client,
        }
    }

    fn get(&self, path: &str) -> Result<reqwest::blocking::Response, ClientError> {
        let url = format!("{}{path}", self.base_url);
        let mut req = self.client.get(&url);
        if let Some(ref token) = self.token {
            req = req.bearer_auth(token);
        }
        let resp = req.send().map_err(|e| {
            if e.is_connect() { ClientError::ConnectionRefused }
            else if e.is_timeout() { ClientError::Timeout }
            else { ClientError::HttpError(0, e.to_string()) }
        })?;
        if resp.status().as_u16() == 401 {
            return Err(ClientError::AuthRequired);
        }
        if !resp.status().is_success() {
            return Err(ClientError::HttpError(
                resp.status().as_u16(),
                resp.text().unwrap_or_default(),
            ));
        }
        Ok(resp)
    }

    pub fn processes(&self) -> Result<Vec<ProcessInfo>, ClientError> {
        let resp = self.get("/processes")?;
        resp.json().map_err(|e| ClientError::ParseError(e.to_string()))
    }

    pub fn metrics(&self) -> Result<MetricsResponse, ClientError> {
        let resp = self.get("/metrics")?;
        resp.json().map_err(|e| ClientError::ParseError(e.to_string()))
    }

    pub fn journal_verify(&self) -> Result<VerifyResponse, ClientError> {
        let resp = self.get("/journal/verify")?;
        resp.json().map_err(|e| ClientError::ParseError(e.to_string()))
    }

    pub fn approvals(&self) -> Result<Vec<ApprovalInfo>, ClientError> {
        let resp = self.get("/approvals")?;
        resp.json().map_err(|e| ClientError::ParseError(e.to_string()))
    }
}
```

- [ ] **Step 5: Run tests**

Run: `cd /Users/dr.noranizaahmad/ios/zeptort && cargo test --features cli -- cli::client`
Expected: all pass

- [ ] **Step 6: Commit**

```bash
git add src/cli/ src/lib.rs && git commit -m "feat: DaemonClient HTTP client for CLI"
```

---

## Task 4: One-shot + JSON dashboard formatting

**Files:**
- Create: `src/cli/top.rs`

- [ ] **Step 1: Write tests for formatter**

```rust
#[cfg(test)]
mod tests {
    use super::*;

    fn mock_processes() -> Vec<ProcessInfo> {
        vec![
            ProcessInfo { pid: 1, name: Some("researcher".into()), state: "Ready".into() },
            ProcessInfo { pid: 2, name: Some("notifier".into()), state: "WaitingEffect".into() },
        ]
    }

    fn mock_metrics() -> MetricsResponse {
        let mut m = MetricsResponse::new();
        m.insert("effects.dispatched".into(), 112);
        m.insert("effects.completed".into(), 106);
        m.insert("effects.failed".into(), 4);
        m.insert("turns.committed".into(), 170);
        m
    }

    fn mock_verify() -> VerifyResponse {
        VerifyResponse { entries_checked: 512, chain_intact: true, error: None, message: None }
    }

    #[test]
    fn test_format_one_shot_contains_header() {
        let output = format_dashboard(&mock_processes(), &mock_metrics(), &Ok(mock_verify()), &[]);
        assert!(output.contains("ZeptoRT"));
        assert!(output.contains("2 processes"));
    }

    #[test]
    fn test_format_one_shot_contains_processes() {
        let output = format_dashboard(&mock_processes(), &mock_metrics(), &Ok(mock_verify()), &[]);
        assert!(output.contains("researcher"));
        assert!(output.contains("Ready"));
    }

    #[test]
    fn test_format_one_shot_contains_effects() {
        let output = format_dashboard(&mock_processes(), &mock_metrics(), &Ok(mock_verify()), &[]);
        assert!(output.contains("Dispatched: 112"));
        assert!(output.contains("Failed: 4"));
    }

    #[test]
    fn test_shield_section_hidden_when_zero() {
        let output = format_dashboard(&mock_processes(), &mock_metrics(), &Ok(mock_verify()), &[]);
        assert!(!output.contains("SHIELD")); // no shield.* metrics set
    }

    #[test]
    fn test_shield_section_shown_when_active() {
        let mut m = mock_metrics();
        m.insert("shield.scanned".into(), 89);
        m.insert("shield.blocked".into(), 3);
        m.insert("shield.redacted".into(), 7);
        let output = format_dashboard(&mock_processes(), &m, &Ok(mock_verify()), &[]);
        assert!(output.contains("SHIELD"));
        assert!(output.contains("Scanned: 89"));
    }

    #[test]
    fn test_json_output_valid() {
        let json = format_json(&mock_processes(), &mock_metrics(), &Ok(mock_verify()), &[]);
        let parsed: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert!(parsed["processes"].is_array());
        assert_eq!(parsed["effects"]["dispatched"], 112);
    }

    #[test]
    fn test_approvals_hidden_when_zero() {
        let output = format_dashboard(&mock_processes(), &mock_metrics(), &Ok(mock_verify()), &[]);
        assert!(!output.contains("APPROVALS"));
    }
}
```

- [ ] **Step 2: Implement formatting functions**

```rust
use crate::cli::client::*;

pub fn run(addr: &str, token: Option<String>, json: bool, live: bool) {
    #[cfg(feature = "tui")]
    if live {
        crate::cli::top_tui::run_tui(addr, token);
        return;
    }
    #[cfg(not(feature = "tui"))]
    if live {
        eprintln!("live mode requires --features tui");
        std::process::exit(1);
    }

    let client = DaemonClient::new(addr, token);

    let processes = client.processes().unwrap_or_else(|e| { eprintln!("{e}"); std::process::exit(1); });
    let metrics = client.metrics().unwrap_or_else(|_| MetricsResponse::new());
    let verify = client.journal_verify();
    let approvals = client.approvals().unwrap_or_default();

    if json {
        println!("{}", format_json(&processes, &metrics, &verify, &approvals));
    } else {
        print!("{}", format_dashboard(&processes, &metrics, &verify, &approvals));
    }
}

pub fn format_dashboard(
    processes: &[ProcessInfo],
    metrics: &MetricsResponse,
    verify: &Result<VerifyResponse, ClientError>,
    approvals: &[ApprovalInfo],
) -> String {
    let mut out = String::new();
    // Header
    out.push_str(&format!("ZeptoRT {:>40}\n\n", format!("{} processes", processes.len())));

    // PROCESSES table
    out.push_str("PROCESSES\n");
    out.push_str("  PID   NAME                 STATE\n");
    for p in processes {
        out.push_str(&format!("  {:<5} {:<20} {}\n",
            p.pid,
            p.name.as_deref().unwrap_or("-"),
            p.state,
        ));
    }

    // EFFECTS
    out.push_str("\nEFFECTS\n");
    out.push_str(&format!("  Dispatched: {}    Completed: {}    Failed: {}\n",
        metric(metrics, "effects.dispatched"),
        metric(metrics, "effects.completed"),
        metric(metrics, "effects.failed"),
    ));

    // DURABILITY
    out.push_str("\nDURABILITY\n");
    out.push_str(&format!("  Turns committed: {}\n", metric(metrics, "turns.committed")));
    match verify {
        Ok(v) if v.message.is_some() => {
            out.push_str(&format!("  Hash chain: {}\n", v.message.as_ref().unwrap()));
        }
        Ok(v) if v.chain_intact => {
            out.push_str(&format!("  Hash chain: intact ({} entries verified)\n", v.entries_checked));
        }
        Ok(v) => {
            out.push_str(&format!("  Hash chain: BROKEN ({})\n", v.error.as_deref().unwrap_or("unknown error")));
        }
        Err(_) => {
            out.push_str("  Hash chain: [unavailable]\n");
        }
    }

    // SHIELD (hidden when all zero)
    let shield_scanned = metric(metrics, "shield.scanned");
    let shield_blocked = metric(metrics, "shield.blocked");
    let shield_redacted = metric(metrics, "shield.redacted");
    if shield_scanned > 0 || shield_blocked > 0 || shield_redacted > 0 {
        out.push_str("\nSHIELD\n");
        out.push_str(&format!("  Scanned: {}    Blocked: {}    Redacted: {}\n",
            shield_scanned, shield_blocked, shield_redacted,
        ));
    }

    // APPROVALS (hidden when all zero)
    let appr_pending = approvals.len() as i64;
    let appr_approved = metric(metrics, "approvals.approved");
    let appr_denied = metric(metrics, "approvals.denied");
    if appr_pending > 0 || appr_approved > 0 || appr_denied > 0 {
        out.push_str("\nAPPROVALS\n");
        out.push_str(&format!("  Pending: {}    Approved: {}    Denied: {}\n",
            appr_pending, appr_approved, appr_denied,
        ));
    }

    out
}

pub fn format_json(
    processes: &[ProcessInfo],
    metrics: &MetricsResponse,
    verify: &Result<VerifyResponse, ClientError>,
    approvals: &[ApprovalInfo],
) -> String {
    let (chain_intact, entries_verified) = match verify {
        Ok(v) => (v.chain_intact, v.entries_checked),
        Err(_) => (false, 0),
    };
    let json = serde_json::json!({
        "processes": processes.iter().map(|p| serde_json::json!({
            "pid": p.pid,
            "name": p.name,
            "state": p.state,
        })).collect::<Vec<_>>(),
        "effects": {
            "dispatched": metric(metrics, "effects.dispatched"),
            "completed": metric(metrics, "effects.completed"),
            "failed": metric(metrics, "effects.failed"),
        },
        "durability": {
            "turns_committed": metric(metrics, "turns.committed"),
            "chain_intact": chain_intact,
            "entries_verified": entries_verified,
        },
        "shield": {
            "scanned": metric(metrics, "shield.scanned"),
            "blocked": metric(metrics, "shield.blocked"),
            "redacted": metric(metrics, "shield.redacted"),
        },
        "approvals": {
            "pending": approvals.len(),
            "approved": metric(metrics, "approvals.approved"),
            "denied": metric(metrics, "approvals.denied"),
        },
    });
    serde_json::to_string_pretty(&json).unwrap()
}
```

- [ ] **Step 3: Run tests**

Run: `cd /Users/dr.noranizaahmad/ios/zeptort && cargo test --features cli -- cli::top`
Expected: all pass

- [ ] **Step 4: Commit**

```bash
git add src/cli/top.rs && git commit -m "feat: one-shot + JSON dashboard formatting"
```

---

## Task 5: Audit command

**Files:**
- Create: `src/cli/audit.rs`

- [ ] **Step 1: Write tests**

```rust
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_format_intact() {
        let resp = VerifyResponse { entries_checked: 512, chain_intact: true, error: None, message: None };
        let output = format_audit(&resp);
        assert!(output.contains("intact"));
        assert!(output.contains("512"));
    }

    #[test]
    fn test_format_broken() {
        let resp = VerifyResponse {
            entries_checked: 346, chain_intact: false,
            error: Some("chain broken at entry 347".into()),
            message: None,
        };
        let output = format_audit(&resp);
        assert!(output.contains("BROKEN"));
    }

    #[test]
    fn test_format_durability_disabled() {
        let resp = VerifyResponse {
            entries_checked: 0, chain_intact: true,
            error: None,
            message: Some("durability is not enabled; verification skipped".into()),
        };
        let output = format_audit(&resp);
        assert!(output.contains("not enabled"));
    }
}
```

- [ ] **Step 2: Implement**

```rust
use crate::cli::client::*;

pub fn run(addr: &str, token: Option<String>) {
    let client = DaemonClient::new(addr, token);
    match client.journal_verify() {
        Ok(resp) => {
            print!("{}", format_audit(&resp));
            if !resp.chain_intact {
                std::process::exit(1);
            }
        }
        Err(e) => {
            eprintln!("{e}");
            std::process::exit(1);
        }
    }
}

pub fn format_audit(resp: &VerifyResponse) -> String {
    if let Some(ref msg) = resp.message {
        return format!("{msg}\n");
    }
    if resp.chain_intact {
        format!("Hash chain: intact\nEntries verified: {}\n", resp.entries_checked)
    } else {
        format!("Hash chain: BROKEN\n{}\n", resp.error.as_deref().unwrap_or("unknown error"))
    }
}
```

- [ ] **Step 3: Run tests**

Run: `cd /Users/dr.noranizaahmad/ios/zeptort && cargo test --features cli -- cli::audit`
Expected: all pass

- [ ] **Step 4: Commit**

```bash
git add src/cli/audit.rs && git commit -m "feat: zeptort audit command"
```

---

## Task 6: Wire into main.rs

**Files:**
- Modify: `src/main.rs`

- [ ] **Step 1: Read current main.rs** to understand exact structure

- [ ] **Step 2: Add Top and Audit to Command enum**

```rust
#[derive(Subcommand)]
enum Command {
    /// Start the daemon
    Daemon {
        #[arg(short, long, default_value = "zeptort.toml")]
        config: PathBuf,
    },
    /// Validate config file
    Check {
        #[arg(short, long, default_value = "zeptort.toml")]
        config: PathBuf,
    },
    /// Show runtime dashboard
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
    /// Verify journal hash chain
    #[cfg(feature = "cli")]
    Audit {
        #[arg(long, default_value = "127.0.0.1:9090")]
        addr: String,
        #[arg(long, env = "ZEPTORT_TOKEN")]
        token: Option<String>,
    },
}
```

- [ ] **Step 3: Replace `#[tokio::main] async fn main()` with `fn main()`**

```rust
fn main() {
    let cli = Cli::parse();
    match cli.command {
        #[cfg(feature = "cli")]
        Command::Top { addr, token, json, live } => {
            zeptort::cli::top::run(&addr, token, json, live);
        }
        #[cfg(feature = "cli")]
        Command::Audit { addr, token } => {
            zeptort::cli::audit::run(&addr, token);
        }
        Command::Daemon { config } => {
            tokio::runtime::Runtime::new()
                .expect("failed to create tokio runtime")
                .block_on(async {
                    // Move existing daemon startup code here
                });
        }
        Command::Check { config } => {
            // Move existing check code here (synchronous)
        }
    }
}
```

The key change: `#[tokio::main] async fn main()` becomes `fn main()` with `tokio::runtime::Runtime::new()` only in the `Daemon` arm. This prevents `reqwest::blocking` from panicking in `Top`/`Audit`.

- [ ] **Step 4: Run all tests**

```bash
cargo test
cargo test --features cli
cargo test --features shield
cargo test --features "cli shield"
```

- [ ] **Step 5: Commit**

```bash
git add src/main.rs && git commit -m "feat: wire Top and Audit subcommands into main.rs"
```

---

## Task 7: Live TUI mode

**Files:**
- Create: `src/cli/top_tui.rs`

- [ ] **Step 1: Implement basic TUI**

```rust
#[cfg(feature = "tui")]
pub fn run_tui(addr: &str, token: Option<String>) {
    use crossterm::{
        event::{self, Event, KeyCode},
        terminal::{self, EnterAlternateScreen, LeaveAlternateScreen},
        ExecutableCommand,
    };
    use ratatui::{prelude::*, widgets::*};
    use std::io;

    let client = crate::cli::client::DaemonClient::new(addr, token);

    // Setup terminal
    terminal::enable_raw_mode().expect("failed to enable raw mode");
    let mut stdout = io::stdout();
    stdout.execute(EnterAlternateScreen).expect("failed to enter alternate screen");
    let backend = CrosstermBackend::new(stdout);
    let mut terminal = Terminal::new(backend).expect("failed to create terminal");

    loop {
        // Fetch data
        let processes = client.processes().unwrap_or_default();
        let metrics = client.metrics().unwrap_or_default();
        let verify = client.journal_verify();
        let approvals = client.approvals().unwrap_or_default();

        // Render
        terminal.draw(|frame| {
            let area = frame.area();
            let text = crate::cli::top::format_dashboard(&processes, &metrics, &verify, &approvals);
            let paragraph = Paragraph::new(text)
                .block(Block::default().borders(Borders::ALL).title("ZeptoRT"));
            frame.render_widget(paragraph, area);
        }).expect("failed to draw");

        // Handle input (poll for 1 second)
        if event::poll(std::time::Duration::from_secs(1)).unwrap_or(false) {
            if let Ok(Event::Key(key)) = event::read() {
                if key.code == KeyCode::Char('q') || key.code == KeyCode::Char('Q') {
                    break;
                }
            }
        }
    }

    // Cleanup
    terminal::disable_raw_mode().expect("failed to disable raw mode");
    io::stdout().execute(LeaveAlternateScreen).expect("failed to leave alternate screen");
}
```

This is a minimal TUI that reuses `format_dashboard()` as a `Paragraph`. A more polished version with proper `Table` widgets is a follow-up.

- [ ] **Step 2: Verify it compiles**

```bash
cargo check --features "cli tui"
```

- [ ] **Step 3: Commit**

```bash
git add src/cli/top_tui.rs && git commit -m "feat: live TUI mode for zeptort top --live"
```

---

## Task 8: Manual smoke test

- [ ] **Step 1: Build with CLI features**

```bash
cargo build --features cli
```

- [ ] **Step 2: Run without daemon (should error)**

```bash
./target/debug/zeptort top --addr 127.0.0.1:9999
# Expected: "connection refused — is the daemon running?"
```

- [ ] **Step 3: Run audit without daemon**

```bash
./target/debug/zeptort audit --addr 127.0.0.1:9999
# Expected: error message, exit code 1
```

- [ ] **Step 4: Final full test run**

```bash
cargo test
cargo test --features cli
cargo test --features shield
cargo test --features "cli shield"
cargo test --features "cli tui"
```

- [ ] **Step 5: Commit any fixes from smoke testing**

---

## Verification Checklist

- [ ] `cargo test` — all existing tests pass (no shield, no cli)
- [ ] `cargo test --features cli` — CLI tests pass
- [ ] `cargo test --features shield` — shield tests pass
- [ ] `cargo test --features "cli shield"` — both together pass
- [ ] `/metrics` endpoint returns ALL registered counters + gauges
- [ ] `/journal/verify` returns structured JSON on success and failure
- [ ] `zeptort top` prints formatted dashboard (when daemon running)
- [ ] `zeptort top --json` prints valid JSON
- [ ] `zeptort audit` prints chain verification result
- [ ] `zeptort top --live` enters TUI mode (when compiled with tui feature)
- [ ] SHIELD section hidden when shield metrics are zero
- [ ] APPROVALS section hidden when no approvals
- [ ] Connection refused gives clear error message
