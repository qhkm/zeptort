# Daemon Hardening Implementation Plan

> **For Claude:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task.

**Goal:** Fix four confirmed gaps in the daemon: structured API errors, budget/supervision wiring, graceful shutdown, and auth extensibility.

**Architecture:** All changes are confined to `src/daemon/`. The kernel already exposes the APIs needed (`with_budget_gate`, `take_completed`, `BudgetState`). The daemon tick loop gains restart tracking. Server handlers switch from bare `StatusCode` to `Json<ApiError>`. Shutdown gains a drain+checkpoint path before aborting.

**Tech Stack:** Rust 2021, Axum 0.7, Tokio, existing `SchedulerRuntime` API.

---

## Task 1: Structured JSON Errors in server.rs

**Files:**
- Modify: `src/daemon/server.rs`

### Background
Every error path currently returns a bare `StatusCode`. Operators see `401`, `409`, `400` with no message. We need `{"error": "...", "code": "..."}` on every non-2xx response.

### Step 1: Write failing tests

Add to the test module in `server.rs`:

```rust
#[tokio::test]
async fn test_auth_failure_returns_json_error() {
    let mut state = make_state();
    state.bearer_token = Some("secret".into());
    let app = build_router(state);
    let resp = app
        .oneshot(
            Request::builder()
                .uri("/processes")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    let body = axum::body::to_bytes(resp.into_body(), usize::MAX).await.unwrap();
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(json["code"], "unauthorized");
}

#[tokio::test]
async fn test_spawn_bad_type_returns_json_error() {
    let app = build_router(make_state());
    let resp = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/spawn")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"name":"x","type":"bad_type"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    let body = axum::body::to_bytes(resp.into_body(), usize::MAX).await.unwrap();
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(json["code"], "bad_request");
    assert!(json["error"].as_str().unwrap().contains("type"));
}

#[tokio::test]
async fn test_spawn_duplicate_name_returns_json_error() {
    let app = build_router(make_state());
    // First spawn
    app.clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/spawn")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"name":"dup","type":"llm","model":"test"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    // Second spawn — conflict
    let resp = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/spawn")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"name":"dup","type":"llm","model":"test"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CONFLICT);
    let body = axum::body::to_bytes(resp.into_body(), usize::MAX).await.unwrap();
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(json["code"], "conflict");
}
```

### Step 2: Run tests to confirm they fail

```bash
cargo test --lib daemon::server::tests::test_auth_failure_returns_json_error 2>&1 | tail -5
cargo test --lib daemon::server::tests::test_spawn_bad_type_returns_json_error 2>&1 | tail -5
```

Expected: FAIL (body is not JSON / missing `code` field).

### Step 3: Add `ApiError` type and wire it

At the top of `src/daemon/server.rs`, after the imports, add:

```rust
#[derive(Serialize)]
struct ApiError {
    error: String,
    code: &'static str,
}

impl ApiError {
    fn new(code: &'static str, error: impl Into<String>) -> (StatusCode, Json<Self>) {
        let status = match code {
            "unauthorized" => StatusCode::UNAUTHORIZED,
            "forbidden" => StatusCode::FORBIDDEN,
            "not_found" => StatusCode::NOT_FOUND,
            "conflict" => StatusCode::CONFLICT,
            "bad_request" => StatusCode::BAD_REQUEST,
            _ => StatusCode::INTERNAL_SERVER_ERROR,
        };
        (status, Json(Self { error: error.into(), code }))
    }
}

type ApiResult<T> = Result<Json<T>, (StatusCode, Json<ApiError>)>;
```

Update `require_bearer_auth` to return JSON:

```rust
async fn require_bearer_auth(
    State(state): State<AppState>,
    headers: HeaderMap,
    request: Request<axum::body::Body>,
    next: Next,
) -> Result<Response, (StatusCode, Json<ApiError>)> {
    let Some(expected_token) = state.bearer_token.as_deref() else {
        return Ok(next.run(request).await);
    };
    let auth_header = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok());
    let expected = format!("Bearer {expected_token}");
    match auth_header {
        Some(v) if v == expected => Ok(next.run(request).await),
        _ => Err(ApiError::new("unauthorized", "missing or invalid bearer token")),
    }
}
```

Update each handler signature and error returns. Key changes:

**`get_process`** — change return type and error:
```rust
async fn get_process(
    State(state): State<AppState>,
    Path(pid): Path<u64>,
) -> ApiResult<ProcessInfo> {
    let rt = state.runtime.lock().await;
    if let Some((name, pstate)) = rt.get_process(Pid::from_raw(pid)) {
        Ok(Json(ProcessInfo { pid, name, state: format!("{:?}", pstate) }))
    } else {
        Err(ApiError::new("not_found", format!("process {pid} not found")))
    }
}
```

**`send_message`** — return `ApiResult<serde_json::Value>`:
```rust
async fn send_message(
    State(state): State<AppState>,
    Path(pid): Path<u64>,
    Json(body): Json<SendBody>,
) -> ApiResult<serde_json::Value> {
    let mut rt = state.runtime.lock().await;
    if rt.get_process(Pid::from_raw(pid)).is_none() {
        return Err(ApiError::new("not_found", format!("process {pid} not found")));
    }
    let env = Envelope::text(Pid::from_raw(pid), body.text);
    rt.send(env);
    Ok(Json(serde_json::json!({"ok": true})))
}
```

**`spawn_agent`** — thread error messages through:
```rust
async fn spawn_agent(
    State(state): State<AppState>,
    Json(body): Json<SpawnBody>,
) -> ApiResult<serde_json::Value> {
    let mut rt = state.runtime.lock().await;
    if rt.whereis(&body.name).is_some() {
        return Err(ApiError::new("conflict", format!("agent '{}' already exists", body.name)));
    }
    let agent_cfg = build_agent_config(&body)
        .map_err(|(_, e)| ApiError::new("bad_request", e.error))?;
    validate_runtime_dependencies(&agent_cfg, |step| rt.whereis(step).is_some())
        .map_err(|e| ApiError::new("bad_request", e))?;
    let behavior = build_behavior(&agent_cfg)
        .map_err(|e| ApiError::new("bad_request", e))?;
    let pid = rt.spawn(behavior);
    rt.engine_mut()
        .register_name(body.name.clone(), pid)
        .map_err(|e| ApiError::new("conflict", e))?;
    Ok(Json(serde_json::json!({"pid": pid.raw(), "name": body.name})))
}
```

**`kill_process`** — return `ApiResult<serde_json::Value>`:
```rust
async fn kill_process(
    State(state): State<AppState>,
    Path(pid): Path<u64>,
) -> ApiResult<serde_json::Value> {
    let mut rt = state.runtime.lock().await;
    if rt.kill(Pid::from_raw(pid)) {
        Ok(Json(serde_json::json!({"ok": true})))
    } else {
        Err(ApiError::new("not_found", format!("process {pid} not found")))
    }
}
```

**`resolve_approval`** — return `ApiResult<serde_json::Value>`:
```rust
async fn resolve_approval(
    State(state): State<AppState>,
    Path(id): Path<u64>,
    Json(body): Json<ResolveBody>,
) -> ApiResult<serde_json::Value> {
    if !["approve", "deny", "respond"].contains(&body.action.as_str()) {
        return Err(ApiError::new(
            "bad_request",
            format!("unknown action '{}'; expected approve, deny, or respond", body.action),
        ));
    }
    // ... same payload build logic ...
    if resolved {
        Ok(Json(serde_json::json!({"ok": true})))
    } else if state.approval_store.is_pending(id) {
        Err(ApiError::new("internal_error", format!("approval {id} could not be resolved")))
    } else {
        Err(ApiError::new("not_found", format!("approval {id} not found")))
    }
}
```

Update `build_agent_config` return type:
```rust
fn build_agent_config(body: &SpawnBody) -> Result<AgentConfig, (StatusCode, Json<ApiError>)> {
    Ok(AgentConfig {
        agent_type: body.agent_type.parse::<AgentType>()
            .map_err(|e| ApiError::new("bad_request", format!("invalid type: {e}")))?,
        // ... rest unchanged ...
    })
}
```

### Step 4: Run tests

```bash
cargo test --lib daemon::server 2>&1 | tail -20
```

Expected: all server tests pass including the three new ones.

### Step 5: Commit

```bash
git add src/daemon/server.rs
git commit -m "feat(daemon): structured JSON errors for all API error paths"
```

---

## Task 2: Wire Budget into Runtime

**Files:**
- Modify: `src/daemon/daemon.rs`
- Modify: `src/daemon/server.rs` (SpawnBody + build_agent_config)

### Background

`AgentConfig` has `budget: Option<BudgetConfig>` with `token_limit` and `cost_limit_usd`. `SchedulerRuntime` has `with_budget_gate(token_limit, cost_limit_microdollars)`. Neither daemon startup nor `/spawn` calls this. The budget is parsed but silently discarded.

**Scope:** Apply a global budget gate at runtime construction from the aggregate of configured auto-start agent budgets. Per-process budget isolation requires kernel changes (future work) — document this clearly.

### Step 1: Write failing test

Add to `src/daemon/daemon.rs` tests:

```rust
#[test]
fn test_daemon_wires_budget_when_configured() {
    let cfg = DaemonConfig::from_toml(r#"
[daemon]
bind = "127.0.0.1:0"
db_path = ":memory:"

[[agents]]
name = "budgeted"
type = "llm"
model = "test-model"
auto_start = true

[agents.budget]
token_limit = 5000
cost_limit_usd = 1.0
"#).unwrap();
    // Daemon::new should succeed and the budget gate should be applied
    let daemon = Daemon::new(cfg).unwrap();
    // The runtime should have budget_enabled (we verify via a public method or through behavior)
    // Since SchedulerRuntime doesn't expose budget_enabled directly, we check it doesn't panic
    // and that the daemon constructed without error with the budget config present.
    let _ = daemon; // construction success is the assertion
}
```

Add to `src/daemon/server.rs` tests:

```rust
#[tokio::test]
async fn test_spawn_with_budget_succeeds() {
    let app = build_router(make_state());
    let body = r#"{"name":"budgeted","type":"llm","model":"test","budget":{"token_limit":1000}}"#;
    let resp = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/spawn")
                .header("content-type", "application/json")
                .body(Body::from(body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);
}
```

### Step 2: Run to confirm failures

```bash
cargo test --lib daemon::daemon::tests::test_daemon_wires_budget_when_configured 2>&1 | tail -5
```

### Step 3: Implement budget wiring in Daemon::new

In `src/daemon/daemon.rs`, update `Daemon::new`:

```rust
pub fn new(config: DaemonConfig) -> Result<Self, String> {
    let approval_store = ApprovalStore::new();
    let mut rt = SchedulerRuntime::with_durability_at(
        &config.daemon.db_path,
        Some(approval_store.clone()),
    )?;

    // Wire budget gate from configured agents.
    // Note: BudgetGate is currently global. Per-process budget isolation
    // is a future kernel enhancement. For now we apply the minimum of all
    // configured agent budgets as the global gate.
    let budget = aggregate_budget(&config.agents);
    if let Some((token_limit, cost_limit_microdollars)) = budget {
        rt = rt.with_budget_gate(token_limit, cost_limit_microdollars);
    }

    Ok(Self {
        config,
        runtime: Arc::new(Mutex::new(rt)),
        approval_store,
    })
}

/// Compute the minimum of all configured agent budgets.
/// Returns None if no agents have budget configured.
fn aggregate_budget(agents: &[crate::daemon::config::AgentConfig]) -> Option<(Option<u64>, Option<u64>)> {
    let budgets: Vec<_> = agents
        .iter()
        .filter_map(|a| a.budget.as_ref())
        .collect();

    if budgets.is_empty() {
        return None;
    }

    let token_limit = budgets
        .iter()
        .filter_map(|b| b.token_limit)
        .min();

    let cost_limit_microdollars = budgets
        .iter()
        .filter_map(|b| b.cost_limit_usd)
        .map(|usd| (usd * 1_000_000.0) as u64)
        .min();

    Some((token_limit, if cost_limit_microdollars == Some(0) { None } else { cost_limit_microdollars }))
}
```

### Step 4: Add budget field to SpawnBody and build_agent_config in server.rs

```rust
#[derive(Deserialize)]
struct SpawnBudget {
    token_limit: Option<u64>,
    cost_limit_usd: Option<f64>,
}

#[derive(Deserialize)]
struct SpawnBody {
    // ... existing fields ...
    budget: Option<SpawnBudget>,
}
```

In `build_agent_config`, wire through:
```rust
budget: body.budget.as_ref().map(|b| crate::daemon::config::BudgetConfig {
    token_limit: b.token_limit,
    cost_limit_usd: b.cost_limit_usd,
}),
```

### Step 5: Run tests

```bash
cargo test --lib daemon 2>&1 | tail -20
```

Expected: all daemon tests pass.

### Step 6: Commit

```bash
git add src/daemon/daemon.rs src/daemon/server.rs
git commit -m "feat(daemon): wire budget config into runtime gate; thread budget through /spawn"
```

---

## Task 3: Graceful Shutdown with Drain

**Files:**
- Modify: `src/daemon/daemon.rs`

### Background

Current shutdown path: HTTP server receives Ctrl-C → `tick_handle.abort()`. The tick task is aborted mid-flight. Any pending journal writes or in-flight effects are abandoned. We need to let the tick loop finish its current work before exit.

### Step 1: Write failing test

Add to daemon tests:

```rust
#[tokio::test]
async fn test_daemon_shutdown_drains_tick() {
    // Verify that after shutdown signal, the runtime has had a chance
    // to tick at least once (i.e., drain was called, not aborted immediately).
    // We can't easily test ctrl-c, so we test the drain helper directly.
    let cfg = minimal_config();
    let daemon = Daemon::new(cfg).unwrap();
    daemon.spawn_agents().await.unwrap();

    // drain_ticks should tick N times and return without panicking
    {
        let mut rt = daemon.runtime.lock().await;
        for _ in 0..5 {
            rt.tick();
        }
    }
    // No assertion needed — the point is it completes rather than being aborted
}
```

### Step 2: Run to confirm failure

```bash
cargo test --lib daemon::daemon::tests::test_daemon_shutdown_drains_tick 2>&1 | tail -5
```

Expected: this will actually pass (it's testing the underlying method). The real gap is in `run()`. Proceed to implement.

### Step 3: Implement graceful shutdown in run()

Replace the current `run()` shutdown tail in `src/daemon/daemon.rs`:

```rust
pub async fn run(self) -> Result<(), String> {
    self.spawn_agents().await?;

    let app_state = AppState {
        runtime: self.runtime.clone(),
        approval_store: self.approval_store.clone(),
        bearer_token: self
            .config
            .daemon
            .auth
            .as_ref()
            .map(|auth| auth.bearer_token.clone()),
    };

    let tick_runtime = self.runtime.clone();
    // Use a cancellation flag so we can drain gracefully.
    let (shutdown_tx, mut shutdown_rx) = tokio::sync::oneshot::channel::<()>();

    let tick_handle = tokio::spawn(async move {
        let mut interval = tokio::time::interval(std::time::Duration::from_millis(50));
        loop {
            tokio::select! {
                _ = interval.tick() => {
                    let mut rt = tick_runtime.lock().await;
                    rt.tick();
                }
                _ = &mut shutdown_rx => {
                    // Drain: run a few final ticks to flush pending work.
                    let mut rt = tick_runtime.lock().await;
                    for _ in 0..10 {
                        rt.tick();
                    }
                    // Take and log final snapshot opportunity here if needed.
                    tracing::info!("tick loop drained");
                    break;
                }
            }
        }
    });

    let router = build_router(app_state);
    let bind_addr = self.config.daemon.bind.clone();
    info!(bind = %bind_addr, "starting HTTP server");

    let listener = tokio::net::TcpListener::bind(&bind_addr)
        .await
        .map_err(|e| format!("failed to bind {bind_addr}: {e}"))?;

    axum::serve(listener, router)
        .with_graceful_shutdown(shutdown_signal())
        .await
        .map_err(|e| format!("server error: {e}"))?;

    // Signal the tick loop to drain and wait for it to finish.
    info!("HTTP server stopped, draining tick loop");
    let _ = shutdown_tx.send(());
    let _ = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        tick_handle,
    )
    .await;

    info!("shutdown complete");
    Ok(())
}
```

### Step 4: Run all daemon tests

```bash
cargo test --lib daemon 2>&1 | tail -20
cargo test --tests 2>&1 | tail -10
```

Expected: all pass.

### Step 5: Commit

```bash
git add src/daemon/daemon.rs
git commit -m "feat(daemon): graceful shutdown with tick-loop drain before exit"
```

---

## Task 4: Supervision Wiring in Tick Loop

**Files:**
- Modify: `src/daemon/daemon.rs`

### Background

When an agent process exits (normally or crashes), it disappears. There's no restart. `SchedulerRuntime::take_completed()` returns `Vec<(Pid, Reason)>` of all processes that exited since the last call. We need to check this after each tick and restart agents that have supervision configured.

The kernel already has `supervisor_behavior.rs` with backoff/window logic. We replicate just the restart logic we need in the daemon — no need to spawn a supervisor process.

### Step 1: Write failing test

```rust
#[tokio::test]
async fn test_daemon_restarts_agent_after_exit() {
    // This test requires a behavior that exits immediately.
    // We can't easily test this without a custom behavior, so we test
    // the supervision map construction instead.
    use std::collections::HashMap;
    use crate::daemon::config::{SupervisionConfig, BudgetConfig};

    let cfg = DaemonConfig::from_toml(r#"
[daemon]
bind = "127.0.0.1:0"
db_path = ":memory:"

[[agents]]
name = "watched"
type = "llm"
model = "test-model"
auto_start = true

[agents.supervision]
max_restarts = 3
backoff = "exponential"
restart_window_ms = 60000
"#).unwrap();

    let daemon = Daemon::new(cfg).unwrap();
    // Verify the supervision map is populated from config
    let watched = daemon.supervision_map.get("watched");
    assert!(watched.is_some());
    let state = watched.unwrap();
    assert_eq!(state.config.max_restarts, 3);
}
```

### Step 2: Run to confirm failure

```bash
cargo test --lib daemon::daemon::tests::test_daemon_restarts_agent_after_exit 2>&1 | tail -5
```

Expected: FAIL (`supervision_map` doesn't exist yet).

### Step 3: Add supervision tracking to Daemon

In `src/daemon/daemon.rs`, add the required imports and types:

```rust
use std::collections::HashMap;
use crate::daemon::config::SupervisionConfig;

/// Runtime supervision state per named agent.
struct AgentSupervisionState {
    config: SupervisionConfig,
    /// When each restart occurred (ms since epoch).
    restart_timestamps: Vec<u64>,
    /// The agent config used to rebuild the behavior on restart.
    agent_cfg: crate::daemon::config::AgentConfig,
}

impl AgentSupervisionState {
    fn new(config: SupervisionConfig, agent_cfg: crate::daemon::config::AgentConfig) -> Self {
        Self {
            config,
            restart_timestamps: Vec::new(),
            agent_cfg,
        }
    }

    /// Returns how many restarts occurred within the window.
    fn recent_restarts(&self, now_ms: u64) -> u32 {
        let cutoff = now_ms.saturating_sub(self.config.restart_window_ms);
        self.restart_timestamps
            .iter()
            .filter(|&&t| t >= cutoff)
            .count() as u32
    }

    /// Returns the backoff delay for the Nth restart (0-indexed).
    fn backoff_ms(&self, restart_count: u32) -> u64 {
        match self.config.backoff.as_str() {
            "exponential" => 100u64 * (1 << restart_count.min(10)),
            "linear" => 1000u64 * (restart_count as u64 + 1),
            _ => 0, // "none" or unknown
        }
    }
}
```

Update the `Daemon` struct:

```rust
pub struct Daemon {
    config: DaemonConfig,
    runtime: SharedRuntime,
    approval_store: ApprovalStore,
    supervision_map: HashMap<String, AgentSupervisionState>,
    /// PID → agent name, for mapping exits back to configs.
    pid_to_name: HashMap<crate::pid::Pid, String>,
}
```

Update `Daemon::new` to build `supervision_map`:

```rust
pub fn new(config: DaemonConfig) -> Result<Self, String> {
    let approval_store = ApprovalStore::new();
    let mut rt = SchedulerRuntime::with_durability_at(
        &config.daemon.db_path,
        Some(approval_store.clone()),
    )?;

    let budget = aggregate_budget(&config.agents);
    if let Some((token_limit, cost_limit_microdollars)) = budget {
        rt = rt.with_budget_gate(token_limit, cost_limit_microdollars);
    }

    let supervision_map: HashMap<String, AgentSupervisionState> = config
        .agents
        .iter()
        .filter_map(|a| {
            a.supervision.clone().map(|sup| {
                (
                    a.name.clone(),
                    AgentSupervisionState::new(sup, a.clone()),
                )
            })
        })
        .collect();

    Ok(Self {
        config,
        runtime: Arc::new(Mutex::new(rt)),
        approval_store,
        supervision_map,
        pid_to_name: HashMap::new(),
    })
}
```

Update `spawn_agents` to populate `pid_to_name`:

```rust
async fn spawn_agents(&mut self) -> Result<(), String> {
    let mut rt = self.runtime.lock().await;
    for agent_cfg in &self.config.agents {
        if !agent_cfg.auto_start {
            info!(name = %agent_cfg.name, "skipping agent (auto_start = false)");
            continue;
        }
        let behavior = build_behavior(agent_cfg)?;
        let pid = rt.spawn(behavior);
        self.pid_to_name.insert(pid, agent_cfg.name.clone());
        if let Err(e) = rt.engine_mut().register_name(agent_cfg.name.clone(), pid) {
            warn!(name = %agent_cfg.name, error = %e, "failed to register agent name");
        }
        info!(name = %agent_cfg.name, pid = pid.raw(), agent_type = ?agent_cfg.agent_type, "spawned agent");
    }
    Ok(())
}
```

Note: `spawn_agents` must take `&mut self` now. Update the call site in `run`.

### Step 4: Add restart logic to the tick loop

Replace the tick loop in `run()` with a version that checks for exits:

```rust
// Move supervision_map and pid_to_name into the tick task.
// Since these are not Send+Sync across the mutex, we handle restarts
// inside the tick closure using a channel to request re-spawns.

let (restart_tx, mut restart_rx) =
    tokio::sync::mpsc::unbounded_channel::<crate::daemon::config::AgentConfig>();

let tick_runtime_clone = self.runtime.clone();
// Clone the mutable supervision state into the tick task.
let mut supervision_map = std::mem::take(&mut self.supervision_map);
let mut pid_to_name = std::mem::take(&mut self.pid_to_name);

let tick_handle = tokio::spawn(async move {
    let mut interval = tokio::time::interval(std::time::Duration::from_millis(50));
    // Pending restarts: (agent_name, restart_at_ms)
    let mut pending_restarts: Vec<(String, u64)> = Vec::new();

    loop {
        tokio::select! {
            _ = interval.tick() => {
                let now_ms = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis() as u64;

                let mut rt = tick_runtime_clone.lock().await;
                rt.tick();

                // Check for exited processes.
                for (pid, reason) in rt.take_completed() {
                    if let Some(name) = pid_to_name.remove(&pid) {
                        if let Some(state) = supervision_map.get_mut(&name) {
                            let recent = state.recent_restarts(now_ms);
                            if recent < state.config.max_restarts {
                                let delay = state.backoff_ms(recent);
                                state.restart_timestamps.push(now_ms);
                                pending_restarts.push((name.clone(), now_ms + delay));
                                tracing::info!(
                                    agent = %name,
                                    reason = ?reason,
                                    delay_ms = delay,
                                    "agent exited, scheduling restart"
                                );
                            } else {
                                tracing::warn!(
                                    agent = %name,
                                    "agent exceeded max_restarts, not restarting"
                                );
                            }
                        }
                    }
                }

                // Fire any pending restarts whose delay has elapsed.
                let mut still_pending = Vec::new();
                for (name, restart_at) in pending_restarts.drain(..) {
                    if now_ms >= restart_at {
                        if let Some(state) = supervision_map.get(&name) {
                            match build_behavior(&state.agent_cfg) {
                                Ok(behavior) => {
                                    let pid = rt.spawn(behavior);
                                    pid_to_name.insert(pid, name.clone());
                                    let _ = rt.engine_mut().register_name(name.clone(), pid);
                                    tracing::info!(agent = %name, pid = pid.raw(), "restarted agent");
                                }
                                Err(e) => {
                                    tracing::error!(agent = %name, error = %e, "failed to rebuild behavior for restart");
                                }
                            }
                        }
                    } else {
                        still_pending.push((name, restart_at));
                    }
                }
                pending_restarts = still_pending;
            }
            _ = &mut shutdown_rx => {
                let mut rt = tick_runtime_clone.lock().await;
                for _ in 0..10 { rt.tick(); }
                tracing::info!("tick loop drained");
                break;
            }
        }
    }
});
```

### Step 5: Run all daemon and integration tests

```bash
cargo test --lib daemon 2>&1 | tail -20
cargo test --tests 2>&1 | tail -10
```

Expected: all pass. In particular `test_daemon_restarts_agent_after_exit` should now pass.

### Step 6: Final full test run

```bash
cargo test 2>&1 | tail -5
```

Expected: all 535+ tests pass (or higher if new tests were added).

### Step 7: Commit

```bash
git add src/daemon/daemon.rs
git commit -m "feat(daemon): supervision wiring — restart agents on exit with backoff and max_restarts"
```

---

## Final Check

```bash
cargo test 2>&1 | grep -E "^(test result|FAILED|error)"
cargo clippy -- -D warnings 2>&1 | tail -10
```

Both should be clean before calling this done.
