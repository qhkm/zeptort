use std::collections::{HashMap, VecDeque};
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Instant;

use axum::{
    extract::{Path, State},
    http::{header, HeaderMap, Request, StatusCode},
    middleware::{self, Next},
    response::{Json, Response},
    routing::{get, post},
    Router,
};
use base64::Engine;
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;

use crate::core::message::Envelope;
use crate::daemon::config::{AgentConfig, AgentType, DaemonConfig, ExternalAgentsConfig};
use crate::daemon::external_process::ExternalProcessManager;
use crate::daemon::factory::{build_behavior, validate_runtime_dependencies};
use crate::daemon::mcp;
use crate::daemon::state::{AgentSupervisionState, ManagedAgentState, SharedManagedAgentState};
use crate::kernel::approval_store::ApprovalStore;
use crate::kernel::runtime::SchedulerRuntime;
use crate::pid::Pid;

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
            "internal_error" => StatusCode::INTERNAL_SERVER_ERROR,
            _ => StatusCode::INTERNAL_SERVER_ERROR,
        };
        (
            status,
            Json(Self {
                error: error.into(),
                code,
            }),
        )
    }
}

type ApiResult<T> = Result<Json<T>, (StatusCode, Json<ApiError>)>;

pub type SharedRuntime = Arc<Mutex<SchedulerRuntime>>;

#[derive(Clone, Copy, Debug)]
pub struct McpSessionState {
    pub last_seen_at: Instant,
}

#[derive(Clone)]
pub struct AppState {
    pub runtime: SharedRuntime,
    pub approval_store: ApprovalStore,
    pub managed_state: SharedManagedAgentState,
    pub external_processes: Arc<ExternalProcessManager>,
    pub external_agent_defaults: ExternalAgentsConfig,
    pub mcp_sessions: Arc<Mutex<HashMap<String, McpSessionState>>>,
    pub mcp_events: tokio::sync::broadcast::Sender<mcp::McpEventFrame>,
    pub mcp_event_seq: Arc<AtomicU64>,
    pub mcp_event_log: Arc<StdMutex<VecDeque<mcp::McpEventFrame>>>,
    pub bearer_token: Option<String>,
}

pub fn build_router(state: AppState) -> Router {
    let protected = Router::new()
        .route("/metrics", get(metrics))
        .route("/processes", get(list_processes))
        .route("/processes/{pid}", get(get_process))
        .route("/processes/{pid}/send", post(send_message))
        .route("/spawn", post(spawn_agent))
        .route("/kill/{pid}", post(kill_process))
        .route("/config/reload", post(reload_config))
        .route("/journal/verify", get(journal_verify))
        .route("/journal/{pid}", get(get_journal))
        .route("/snapshots/{pid}", get(list_snapshots))
        .route("/mcp", post(mcp::handle))
        .route("/mcp/messages", post(mcp::handle_session))
        .route("/mcp/sse", get(mcp::sse))
        .route("/approvals", get(list_approvals))
        .route("/approvals/{id}/resolve", post(resolve_approval))
        // External process supervision (Phase 1 of Agent VM).
        .route("/agents/external", post(spawn_external_agent))
        .route("/agents/external", get(list_external_agents))
        .route("/agents/external/{name}", get(get_external_agent))
        .route("/agents/external/{name}/halt", post(halt_external_agent))
        .route("/agents/external/kill", post(kill_all_external_agents))
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            require_bearer_auth,
        ));

    Router::new()
        .route("/health", get(health))
        .route("/ping", get(ping))
        .merge(protected)
        .with_state(state)
}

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
        .and_then(|value| value.to_str().ok());
    let expected = format!("Bearer {expected_token}");

    match auth_header {
        Some(value) if value == expected => Ok(next.run(request).await),
        _ => Err(ApiError::new(
            "unauthorized",
            "missing or invalid bearer token",
        )),
    }
}

async fn health() -> Json<serde_json::Value> {
    Json(serde_json::json!({"status": "ok"}))
}

async fn metrics(State(state): State<AppState>) -> Json<serde_json::Value> {
    let rt = state.runtime.lock().await;
    let snap = rt.metrics().snapshot();
    let map: serde_json::Map<String, serde_json::Value> = snap
        .into_iter()
        .map(|(k, v)| (k.to_string(), serde_json::Value::Number(v.into())))
        .collect();
    Json(serde_json::Value::Object(map))
}

#[derive(Serialize)]
struct ProcessInfo {
    pid: u64,
    name: Option<String>,
    state: String,
}

async fn list_processes(State(state): State<AppState>) -> Json<Vec<ProcessInfo>> {
    let rt = state.runtime.lock().await;
    let processes = rt.list_processes();
    Json(
        processes
            .into_iter()
            .map(|(pid, name, pstate)| ProcessInfo {
                pid: pid.raw(),
                name,
                state: format!("{:?}", pstate),
            })
            .collect(),
    )
}

async fn get_process(
    State(state): State<AppState>,
    Path(pid): Path<u64>,
) -> ApiResult<ProcessInfo> {
    let rt = state.runtime.lock().await;
    if let Some((name, pstate)) = rt.get_process(Pid::from_raw(pid)) {
        Ok(Json(ProcessInfo {
            pid,
            name,
            state: format!("{:?}", pstate),
        }))
    } else {
        Err(ApiError::new(
            "not_found",
            format!("process {pid} not found"),
        ))
    }
}

#[derive(Deserialize)]
struct SendBody {
    text: String,
}

async fn send_message(
    State(state): State<AppState>,
    Path(pid): Path<u64>,
    body: Result<Json<SendBody>, axum::extract::rejection::JsonRejection>,
) -> ApiResult<serde_json::Value> {
    let Json(body) = body.map_err(|e| ApiError::new("bad_request", e.to_string()))?;
    let mut rt = state.runtime.lock().await;
    if rt.get_process(Pid::from_raw(pid)).is_none() {
        return Err(ApiError::new(
            "not_found",
            format!("process {pid} not found"),
        ));
    }
    let env = Envelope::text(Pid::from_raw(pid), body.text);
    rt.send(env);
    Ok(Json(serde_json::json!({"ok": true})))
}

#[derive(Deserialize)]
struct SpawnBudget {
    token_limit: Option<u64>,
    cost_limit_usd: Option<f64>,
}

#[derive(Deserialize)]
struct SpawnBody {
    name: String,
    #[serde(rename = "type")]
    agent_type: String,
    provider: Option<String>,
    model: Option<String>,
    system_prompt: Option<String>,
    tools: Option<Vec<String>>,
    url: Option<String>,
    method: Option<String>,
    headers: Option<HashMap<String, String>>,
    schedule: Option<String>,
    prompt: Option<String>,
    steps: Option<Vec<String>>,
    budget: Option<SpawnBudget>,
}

#[derive(Serialize)]
struct ReloadResponse {
    ok: bool,
    added: Vec<String>,
    removed: Vec<String>,
    restarted: Vec<String>,
}

#[derive(Serialize)]
pub(crate) struct JournalEntryInfo {
    pub(crate) id: Option<i64>,
    pub(crate) entry_type: String,
    pub(crate) payload_base64: Option<String>,
}

async fn spawn_agent(
    State(state): State<AppState>,
    body: Result<Json<SpawnBody>, axum::extract::rejection::JsonRejection>,
) -> ApiResult<serde_json::Value> {
    let Json(body) = body.map_err(|e| ApiError::new("bad_request", e.to_string()))?;
    let mut rt = state.runtime.lock().await;
    if rt.whereis(&body.name).is_some() {
        return Err(ApiError::new(
            "conflict",
            format!("agent '{}' already exists", body.name),
        ));
    }
    let agent_cfg = build_agent_config(&body)?;
    validate_runtime_dependencies(&agent_cfg, |step| rt.whereis(step).is_some())
        .map_err(|e| ApiError::new("bad_request", e))?;
    let behavior = build_behavior(&agent_cfg).map_err(|e| ApiError::new("bad_request", e))?;
    let pid = rt.spawn(behavior);
    if let Some(budget) = &agent_cfg.budget {
        let (token_limit, cost_limit_microdollars) = budget_limits(budget);
        if token_limit.is_some() || cost_limit_microdollars.is_some() {
            rt.set_pid_budget_gate(pid, token_limit, cost_limit_microdollars);
        }
    }
    rt.engine_mut()
        .register_name(body.name.clone(), pid)
        .map_err(|e| ApiError::new("conflict", e))?;
    Ok(Json(
        serde_json::json!({"pid": pid.raw(), "name": body.name}),
    ))
}

async fn reload_config(State(state): State<AppState>) -> ApiResult<ReloadResponse> {
    let config_path = {
        let managed_state = state.managed_state.lock().await;
        managed_state.config_path.clone()
    };
    let config_path = config_path.ok_or_else(|| {
        ApiError::new(
            "bad_request",
            "config reload is unavailable without a daemon config path",
        )
    })?;
    let new_config = DaemonConfig::from_file(&config_path)
        .map_err(|e| ApiError::new("bad_request", format!("config reload failed: {e}")))?;

    let mut rt = state.runtime.lock().await;
    let mut managed_state = state.managed_state.lock().await;

    let old_agents = managed_state.managed_agents.clone();
    let new_agents = new_config
        .agents
        .iter()
        .cloned()
        .map(|agent| (agent.name.clone(), agent))
        .collect::<HashMap<_, _>>();

    let mut added = Vec::new();
    let mut removed = Vec::new();
    let mut restarted = Vec::new();

    for (name, old_agent) in &old_agents {
        match new_agents.get(name) {
            None => {
                stop_named_agent(&mut rt, &mut managed_state, name);
                removed.push(name.clone());
            }
            Some(new_agent) if old_agent != new_agent => {
                stop_named_agent(&mut rt, &mut managed_state, name);
                if new_agent.auto_start {
                    spawn_named_agent(&mut rt, &mut managed_state, new_agent)
                        .map_err(|e| ApiError::new("bad_request", e))?;
                    restarted.push(name.clone());
                } else if old_agent.auto_start {
                    removed.push(name.clone());
                }
            }
            _ => {}
        }
    }

    for (name, new_agent) in &new_agents {
        if old_agents.contains_key(name) {
            continue;
        }
        if new_agent.auto_start {
            spawn_named_agent(&mut rt, &mut managed_state, new_agent)
                .map_err(|e| ApiError::new("bad_request", e))?;
            added.push(name.clone());
        }
    }

    for _ in 0..4 {
        rt.tick();
    }
    let _ = rt.take_completed();

    managed_state.managed_agents = new_agents;
    managed_state.supervision_map = new_config
        .agents
        .iter()
        .filter_map(|agent| {
            agent.supervision.clone().map(|sup| {
                (
                    agent.name.clone(),
                    AgentSupervisionState::new(sup, agent.clone()),
                )
            })
        })
        .collect();

    Ok(Json(ReloadResponse {
        ok: true,
        added,
        removed,
        restarted,
    }))
}

async fn kill_process(
    State(state): State<AppState>,
    Path(pid): Path<u64>,
) -> ApiResult<serde_json::Value> {
    let mut rt = state.runtime.lock().await;
    if rt.kill(Pid::from_raw(pid)) {
        Ok(Json(serde_json::json!({"ok": true})))
    } else {
        Err(ApiError::new(
            "not_found",
            format!("process {pid} not found"),
        ))
    }
}

async fn get_journal(
    State(state): State<AppState>,
    Path(pid): Path<u64>,
) -> ApiResult<Vec<JournalEntryInfo>> {
    let rt = state.runtime.lock().await;
    let entries = rt
        .replay_journal(Pid::from_raw(pid), 0)
        .map_err(|e| ApiError::new("bad_request", e))?;
    Ok(Json(
        entries
            .into_iter()
            .map(|entry| JournalEntryInfo {
                id: entry.id,
                entry_type: format!("{:?}", entry.entry_type),
                payload_base64: entry
                    .payload
                    .map(|payload| base64::engine::general_purpose::STANDARD.encode(payload)),
            })
            .collect(),
    ))
}

async fn list_snapshots(
    State(state): State<AppState>,
    Path(pid): Path<u64>,
) -> ApiResult<serde_json::Value> {
    let rt = state.runtime.lock().await;
    let snapshots = rt
        .list_snapshots(Pid::from_raw(pid))
        .map_err(|e| ApiError::new("bad_request", e))?;
    Ok(Json(serde_json::json!(snapshots)))
}

async fn journal_verify(State(state): State<AppState>) -> Json<serde_json::Value> {
    let rt = state.runtime.lock().await;
    match rt.verify_journal() {
        Ok(report) => Json(serde_json::json!({
            "entries_checked": report.entries_checked,
            "chain_intact": report.chain_intact,
        })),
        Err(e) if e.contains("durability is not enabled") => Json(serde_json::json!({
            "entries_checked": 0,
            "chain_intact": true,
            "message": "durability is not enabled; verification skipped",
        })),
        Err(e) => Json(serde_json::json!({
            "entries_checked": 0,
            "chain_intact": false,
            "error": e,
        })),
    }
}

async fn list_approvals(State(state): State<AppState>) -> Json<serde_json::Value> {
    let approvals = state.approval_store.list();
    Json(serde_json::json!(approvals))
}

#[derive(Deserialize)]
struct ResolveBody {
    action: String,
    #[serde(default)]
    reason: Option<String>,
    #[serde(default)]
    response: Option<serde_json::Value>,
}

async fn resolve_approval(
    State(state): State<AppState>,
    Path(id): Path<u64>,
    body: Result<Json<ResolveBody>, axum::extract::rejection::JsonRejection>,
) -> ApiResult<serde_json::Value> {
    let Json(body) = body.map_err(|e| ApiError::new("bad_request", e.to_string()))?;
    if !["approve", "deny", "respond"].contains(&body.action.as_str()) {
        return Err(ApiError::new(
            "bad_request",
            format!(
                "unknown action '{}'; expected approve, deny, or respond",
                body.action
            ),
        ));
    }

    let payload = match body.action.as_str() {
        "deny" => serde_json::json!({
          "reason": body.reason.unwrap_or_default(),
        }),
        "respond" => serde_json::json!({
          "response": body.response.unwrap_or(serde_json::Value::Null),
        }),
        _ => serde_json::json!({}),
    };

    let resolved = {
        let rt = state.runtime.lock().await;
        rt.resolve_approval(id, &body.action, payload)
    };
    if resolved {
        Ok(Json(serde_json::json!({"ok": true})))
    } else if state.approval_store.is_pending(id) {
        Err(ApiError::new(
            "internal_error",
            format!("approval {id} could not be resolved"),
        ))
    } else {
        Err(ApiError::new(
            "not_found",
            format!("approval {id} not found"),
        ))
    }
}

fn build_agent_config(body: &SpawnBody) -> Result<AgentConfig, (StatusCode, Json<ApiError>)> {
    Ok(AgentConfig {
        name: body.name.clone(),
        agent_type: body
            .agent_type
            .parse::<AgentType>()
            .map_err(|e| ApiError::new("bad_request", format!("invalid agent type: {e}")))?,
        provider: body.provider.clone(),
        model: body.model.clone(),
        system_prompt: body.system_prompt.clone(),
        tools: body.tools.clone(),
        url: body.url.clone(),
        method: body.method.clone(),
        headers: body.headers.clone(),
        schedule: body.schedule.clone(),
        prompt: body.prompt.clone(),
        steps: body.steps.clone(),
        auto_start: true,
        budget: body
            .budget
            .as_ref()
            .map(|b| crate::daemon::config::BudgetConfig {
                token_limit: b.token_limit,
                cost_limit_usd: b.cost_limit_usd,
            }),
        supervision: None,
    })
}

fn budget_limits(budget: &crate::daemon::config::BudgetConfig) -> (Option<u64>, Option<u64>) {
    let cost_limit_microdollars = budget
        .cost_limit_usd
        .map(|usd| (usd * 1_000_000.0).round() as u64);
    (budget.token_limit, cost_limit_microdollars)
}

fn spawn_named_agent(
    rt: &mut SchedulerRuntime,
    managed_state: &mut ManagedAgentState,
    agent_cfg: &AgentConfig,
) -> Result<Pid, String> {
    validate_runtime_dependencies(agent_cfg, |step| {
        rt.whereis(step).is_some() || managed_state.managed_agents.contains_key(step)
    })?;
    let behavior = build_behavior(agent_cfg)?;
    let pid = rt.spawn(behavior);
    if let Some(budget) = &agent_cfg.budget {
        let (token_limit, cost_limit_microdollars) = budget_limits(budget);
        if token_limit.is_some() || cost_limit_microdollars.is_some() {
            rt.set_pid_budget_gate(pid, token_limit, cost_limit_microdollars);
        }
    }
    rt.engine_mut().register_name(agent_cfg.name.clone(), pid)?;
    managed_state
        .pid_to_name
        .insert(pid, agent_cfg.name.clone());
    Ok(pid)
}

fn stop_named_agent(rt: &mut SchedulerRuntime, managed_state: &mut ManagedAgentState, name: &str) {
    if let Some(pid) = rt.whereis(name) {
        rt.engine_mut().unregister_name(name);
        managed_state.pid_to_name.remove(&pid);
        let _ = rt.kill(pid);
    }
}

// ===========================================================================
// External agent (Phase 1 of Agent VM)
// ===========================================================================

#[derive(Deserialize)]
struct ExternalSpawnBody {
    name: String,
    command: String,
    #[serde(default)]
    args: Vec<String>,
    #[serde(default)]
    cwd: Option<String>,
    #[serde(default)]
    restart_policy: Option<String>,
    #[serde(default)]
    max_restarts: Option<u32>,
    #[serde(default)]
    env: Option<HashMap<String, String>>,
}

#[derive(Serialize)]
struct ExternalSpawnResponse {
    name: String,
    pid: u32,
    state: &'static str,
    log_file: String,
}

#[derive(Serialize)]
struct ExternalAgentSummary {
    name: String,
    state: String,
    pid: Option<u32>,
    command: String,
    args: Vec<String>,
    restart_policy: String,
    restart_count: u32,
    max_restarts: u32,
    started_at_ms: Option<u64>,
    exited_at_ms: Option<u64>,
    exit_code: Option<i32>,
    signal: Option<i32>,
    uptime_ms: u64,
    log_file: String,
}

impl ExternalAgentSummary {
    fn from_record(record: &crate::daemon::external_process::ExternalProcessRecord) -> Self {
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        Self {
            name: record.name.clone(),
            state: record.state.as_str().to_string(),
            pid: record.pid,
            command: record.command.clone(),
            args: record.args.clone(),
            restart_policy: record.restart_policy.to_string(),
            restart_count: record.restart_count,
            max_restarts: record.max_restarts,
            started_at_ms: record.started_at_ms,
            exited_at_ms: record.exited_at_ms,
            exit_code: record.exit_code,
            signal: record.signal,
            uptime_ms: record.uptime_ms(now_ms),
            log_file: record.log_file.to_string_lossy().into_owned(),
        }
    }
}

#[derive(Serialize)]
struct ExternalAgentDetail {
    #[serde(flatten)]
    summary: ExternalAgentSummary,
    recent_log_lines: Vec<String>,
}

async fn spawn_external_agent(
    State(state): State<AppState>,
    body: Result<Json<ExternalSpawnBody>, axum::extract::rejection::JsonRejection>,
) -> ApiResult<ExternalSpawnResponse> {
    let Json(body) = body.map_err(|e| ApiError::new("bad_request", e.to_string()))?;
    let default_policy = state
        .external_agent_defaults
        .default_restart_policy
        .as_str();
    let policy = match body.restart_policy.as_deref() {
        None | Some("") => default_policy
            .parse()
            .map_err(|e: String| ApiError::new("bad_request", e))?,
        Some(other) => other
            .parse()
            .map_err(|e: String| ApiError::new("bad_request", e))?,
    };
    let cwd = body
        .cwd
        .as_ref()
        .map(std::path::PathBuf::from)
        .or_else(|| std::env::current_dir().ok())
        .unwrap_or_else(|| std::path::PathBuf::from("."));
    let spec = crate::daemon::external_process::ExternalProcessSpec {
        name: body.name,
        command: body.command,
        args: body.args,
        cwd,
        restart_policy: policy,
        max_restarts: body
            .max_restarts
            .unwrap_or(state.external_agent_defaults.default_max_restarts),
        env: body.env.unwrap_or_default(),
    };
    let outcome = state
        .external_processes
        .spawn(spec)
        .await
        .map_err(|e| ApiError::new("conflict", e))?;
    Ok(Json(ExternalSpawnResponse {
        name: outcome.name,
        pid: outcome.pid,
        state: "running",
        log_file: outcome.log_file.to_string_lossy().into_owned(),
    }))
}

async fn list_external_agents(
    State(state): State<AppState>,
) -> ApiResult<Vec<ExternalAgentSummary>> {
    let records = state
        .external_processes
        .registry()
        .list()
        .map_err(|e| ApiError::new("internal_error", e))?;
    Ok(Json(
        records
            .iter()
            .map(ExternalAgentSummary::from_record)
            .collect(),
    ))
}

async fn get_external_agent(
    State(state): State<AppState>,
    Path(name): Path<String>,
) -> ApiResult<ExternalAgentDetail> {
    let record = state
        .external_processes
        .registry()
        .get_by_name(&name)
        .map_err(|e| ApiError::new("internal_error", e))?
        .ok_or_else(|| ApiError::new("not_found", format!("external agent '{name}' not found")))?;
    let recent_log_lines = read_tail_lines(&record.log_file, 20).unwrap_or_default();
    Ok(Json(ExternalAgentDetail {
        summary: ExternalAgentSummary::from_record(&record),
        recent_log_lines,
    }))
}

#[derive(Serialize)]
struct ExternalHaltResponse {
    halted: bool,
}

async fn halt_external_agent(
    State(state): State<AppState>,
    Path(name): Path<String>,
) -> ApiResult<ExternalHaltResponse> {
    let halted = state
        .external_processes
        .halt(&name)
        .await
        .map_err(|e| ApiError::new("internal_error", e))?;
    Ok(Json(ExternalHaltResponse { halted }))
}

#[derive(Serialize)]
struct ExternalKillAllResponse {
    killed_count: usize,
}

async fn kill_all_external_agents(
    State(state): State<AppState>,
) -> ApiResult<ExternalKillAllResponse> {
    let killed_count = state.external_processes.kill_all().await;
    Ok(Json(ExternalKillAllResponse { killed_count }))
}

#[derive(Serialize)]
struct PingResponse {
    alive: bool,
    version: &'static str,
    uptime_ms: u64,
}

async fn ping() -> Json<PingResponse> {
    static START: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();
    let start = START.get_or_init(std::time::Instant::now);
    Json(PingResponse {
        alive: true,
        version: env!("CARGO_PKG_VERSION"),
        uptime_ms: start.elapsed().as_millis() as u64,
    })
}

/// Read the last N lines from a log file. Returns an empty vec if the file
/// doesn't exist or can't be read. Lines are returned in chronological order
/// (oldest first within the tail window).
fn read_tail_lines(path: &std::path::Path, max_lines: usize) -> Option<Vec<String>> {
    let contents = std::fs::read_to_string(path).ok()?;
    let lines: Vec<String> = contents.lines().map(String::from).collect();
    let start = lines.len().saturating_sub(max_lines);
    Some(lines[start..].to_vec())
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use std::io::Write;
    use tempfile::NamedTempFile;
    use tower::ServiceExt;

    fn make_test_external_processes() -> Arc<ExternalProcessManager> {
        use crate::daemon::external_process::ExternalProcessRegistry;
        let registry = Arc::new(ExternalProcessRegistry::open(":memory:").unwrap());
        Arc::new(ExternalProcessManager::new(
            registry,
            std::env::temp_dir().join("zeptort_test_agents"),
            5_000,
            None,
        ))
    }

    fn make_state() -> AppState {
        let (mcp_events, _) = tokio::sync::broadcast::channel(128);
        AppState {
            runtime: Arc::new(Mutex::new(SchedulerRuntime::new())),
            approval_store: ApprovalStore::new(),
            managed_state: Arc::new(Mutex::new(ManagedAgentState::default())),
            external_processes: make_test_external_processes(),
            external_agent_defaults: ExternalAgentsConfig::default(),
            mcp_sessions: Arc::new(Mutex::new(HashMap::new())),
            mcp_events,
            mcp_event_seq: Arc::new(AtomicU64::new(1)),
            mcp_event_log: Arc::new(StdMutex::new(VecDeque::new())),
            bearer_token: None,
        }
    }

    fn make_durable_state() -> AppState {
        let approval_store = ApprovalStore::new();
        let (mcp_events, _) = tokio::sync::broadcast::channel(128);
        AppState {
            runtime: Arc::new(Mutex::new(SchedulerRuntime::with_durability_and_approval(
                approval_store.clone(),
            ))),
            approval_store,
            managed_state: Arc::new(Mutex::new(ManagedAgentState::default())),
            external_processes: make_test_external_processes(),
            external_agent_defaults: ExternalAgentsConfig::default(),
            mcp_sessions: Arc::new(Mutex::new(HashMap::new())),
            mcp_events,
            mcp_event_seq: Arc::new(AtomicU64::new(1)),
            mcp_event_log: Arc::new(StdMutex::new(VecDeque::new())),
            bearer_token: None,
        }
    }

    async fn install_managed_agent(state: &AppState, agent_cfg: &AgentConfig) {
        let mut rt = state.runtime.lock().await;
        let mut managed_state = state.managed_state.lock().await;
        managed_state
            .managed_agents
            .insert(agent_cfg.name.clone(), agent_cfg.clone());
        let _ = spawn_named_agent(&mut rt, &mut managed_state, agent_cfg).unwrap();
    }

    #[tokio::test]
    async fn test_health() {
        let app = build_router(make_state());
        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/health")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn test_metrics_endpoint() {
        let app = build_router(make_state());
        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/metrics")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn test_list_processes_empty() {
        let app = build_router(make_state());
        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/processes")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn test_get_process_not_found() {
        let app = build_router(make_state());
        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/processes/99999")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn test_list_approvals_empty() {
        let app = build_router(make_state());
        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/approvals")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn test_kill_missing_process_returns_not_found() {
        let app = build_router(make_state());
        let resp = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/kill/99999")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn test_auth_required_when_token_configured() {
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
    }

    #[tokio::test]
    async fn test_auth_accepts_bearer_token() {
        let mut state = make_state();
        state.bearer_token = Some("secret".into());
        let app = build_router(state);
        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/processes")
                    .header("authorization", "Bearer secret")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn test_health_remains_open_with_auth_enabled() {
        let mut state = make_state();
        state.bearer_token = Some("secret".into());
        let app = build_router(state);
        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/health")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    }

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
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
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
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["code"], "bad_request");
        assert!(!json["error"].as_str().unwrap().is_empty());
    }

    #[tokio::test]
    async fn test_spawn_budget_field_is_accepted_and_stored() {
        let state = make_state();
        let app = build_router(state.clone());
        let body = r#"{"name":"budgeted","type":"llm","model":"test","budget":{"token_limit":100,"cost_limit_usd":0.5}}"#;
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
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let pid = Pid::from_raw(json["pid"].as_u64().unwrap());

        let mut rt = state.runtime.lock().await;
        rt.send(Envelope::text(pid, "go"));
        rt.tick();
        let violations = rt.take_budget_violations();
        assert_eq!(violations.len(), 1);
        assert_eq!(violations[0].pid, pid);
    }

    #[tokio::test]
    async fn test_spawn_duplicate_name_returns_json_error() {
        let app = build_router(make_state());
        // First spawn succeeds
        let first = app
            .clone()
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
        assert_eq!(first.status(), StatusCode::OK);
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
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["code"], "conflict");
    }

    #[tokio::test]
    async fn test_reload_config_replaces_managed_agents() {
        let initial_config = DaemonConfig::from_toml(
            r#"
[daemon]
bind = "127.0.0.1:0"

[[agents]]
name = "alpha"
type = "llm"
model = "test-model"
auto_start = true
"#,
        )
        .unwrap();
        let updated_config = r#"
[daemon]
bind = "127.0.0.1:0"

[[agents]]
name = "beta"
type = "llm"
model = "test-model"
auto_start = true
"#;

        let mut temp = NamedTempFile::new().unwrap();
        write!(
            temp,
            "[daemon]
bind = \"127.0.0.1:0\"

[[agents]]
name = \"alpha\"
type = \"llm\"
model = \"test-model\"
auto_start = true
"
        )
        .unwrap();

        let state = make_state();
        state.managed_state.lock().await.config_path = Some(temp.path().to_path_buf());
        for agent in &initial_config.agents {
            if agent.auto_start {
                install_managed_agent(&state, agent).await;
            }
        }

        std::fs::write(temp.path(), updated_config).unwrap();

        let app = build_router(state.clone());
        let resp = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/config/reload")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["ok"], true);
        assert_eq!(json["added"], serde_json::json!(["beta"]));
        assert_eq!(json["removed"], serde_json::json!(["alpha"]));

        let rt = state.runtime.lock().await;
        assert!(rt.whereis("alpha").is_none());
        assert!(rt.whereis("beta").is_some());
    }

    #[tokio::test]
    async fn test_journal_endpoint_returns_durable_entries() {
        let app = build_router(make_durable_state());
        let spawn = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/spawn")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"name":"journaled","type":"llm","model":"test"}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        let body = axum::body::to_bytes(spawn.into_body(), usize::MAX)
            .await
            .unwrap();
        let spawn_json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let pid = spawn_json["pid"].as_u64().unwrap();

        let resp = app
            .oneshot(
                Request::builder()
                    .uri(format!("/journal/{pid}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert!(!json.as_array().unwrap().is_empty());
    }

    #[tokio::test]
    async fn test_snapshots_endpoint_returns_array() {
        let app = build_router(make_durable_state());
        let spawn = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/spawn")
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"name":"snap","type":"llm","model":"test"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        let body = axum::body::to_bytes(spawn.into_body(), usize::MAX)
            .await
            .unwrap();
        let spawn_json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let pid = spawn_json["pid"].as_u64().unwrap();

        let resp = app
            .oneshot(
                Request::builder()
                    .uri(format!("/snapshots/{pid}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert!(json.is_array());
    }

    #[tokio::test]
    async fn test_journal_verify_without_durability() {
        let app = build_router(make_state());
        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/journal/verify")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["chain_intact"], true);
        assert!(json["message"].as_str().unwrap().contains("durability"));
    }

    #[tokio::test]
    async fn test_journal_verify_with_durability() {
        let app = build_router(make_durable_state());
        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/journal/verify")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["chain_intact"], true);
        assert_eq!(json["entries_checked"], 0);
    }

    // --- TDD tests for /metrics full snapshot ---

    #[tokio::test]
    async fn test_metrics_returns_all_registered_counters_and_gauges() {
        let app = build_router(make_state());
        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/metrics")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let obj = json.as_object().expect("metrics must be a JSON object");

        // Must include ALL pre-registered counters with dot-notation keys
        let expected_counters = [
            "processes.spawned",
            "processes.exited",
            "effects.dispatched",
            "effects.completed",
            "effects.failed",
            "effects.retries",
            "effects.timed_out",
            "turns.committed",
            "timers.scheduled",
            "timers.fired",
            "supervisor.restarts",
            "compensation.triggered",
            "budget.blocked",
            "policy.blocked",
            "scheduler.ticks",
            "messages.expired",
            "artifacts.stored",
            "artifacts.fetched",
            "artifacts.deleted",
            "artifacts.expired",
            "approvals.requested",
            "approvals.approved",
            "approvals.denied",
            "approvals.timed_out",
            "approvals.input_received",
            "shield.scanned",
            "shield.blocked",
            "shield.redacted",
        ];
        for key in &expected_counters {
            assert!(
                obj.contains_key(*key),
                "missing counter key in /metrics response: {key}"
            );
        }

        // Must include gauges too
        let expected_gauges = ["processes.active", "mailbox.depth_total"];
        for key in &expected_gauges {
            assert!(
                obj.contains_key(*key),
                "missing gauge key in /metrics response: {key}"
            );
        }

        // Total keys = counters + gauges
        assert_eq!(
            obj.len(),
            expected_counters.len() + expected_gauges.len(),
            "metrics response should contain exactly all registered counters and gauges"
        );
    }

    #[tokio::test]
    async fn test_metrics_values_are_numbers() {
        let app = build_router(make_state());
        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/metrics")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let obj = json.as_object().unwrap();
        for (key, val) in obj {
            assert!(
                val.is_number(),
                "metric '{key}' should be a number, got: {val}"
            );
        }
    }

    #[tokio::test]
    async fn test_metrics_uses_dot_notation_keys() {
        let app = build_router(make_state());
        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/metrics")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let obj = json.as_object().unwrap();
        for key in obj.keys() {
            assert!(
                key.contains('.'),
                "metric key '{key}' should use dot notation (e.g., 'effects.dispatched')"
            );
        }
        // Must NOT have underscore-style keys from old hardcoded response
        assert!(
            !obj.contains_key("processes_spawned"),
            "should not use underscore keys; use dot notation"
        );
    }

    // --- TDD tests for /journal/verify structured error ---

    #[tokio::test]
    async fn test_journal_verify_error_has_structured_fields() {
        // On error, the response must include entries_checked and chain_intact fields
        // We test the no-durability case which already works, and the success case.
        // The error case is hard to trigger without corrupting journal, but we verify
        // the success and disabled cases have proper structure.
        let app = build_router(make_state());
        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/journal/verify")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        // Durability-disabled case must have all three fields
        assert!(json.get("entries_checked").is_some());
        assert!(json.get("chain_intact").is_some());
        assert!(json.get("message").is_some());
    }

    #[tokio::test]
    async fn test_journal_verify_success_has_entries_checked_and_chain_intact() {
        let app = build_router(make_durable_state());
        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/journal/verify")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert!(json.get("entries_checked").is_some());
        assert!(json.get("chain_intact").is_some());
        // On success, no error field should be present
        assert!(json.get("error").is_none());
    }

    // ---- /ping endpoint ----

    #[tokio::test]
    async fn test_ping_returns_alive() {
        let app = build_router(make_state());
        let resp = app
            .oneshot(Request::builder().uri("/ping").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["alive"], true);
        assert!(json.get("version").is_some());
        assert!(json.get("uptime_ms").is_some());
    }

    // ---- /agents/external endpoints ----

    #[tokio::test]
    async fn test_external_spawn_then_list() {
        let state = make_state();
        let app = build_router(state.clone());

        let body = serde_json::json!({
            "name": "http-spawn-test",
            "command": "/bin/echo",
            "args": ["wrapped"],
            "restart_policy": "never"
        });
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/agents/external")
                    .header("content-type", "application/json")
                    .body(Body::from(serde_json::to_vec(&body).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let spawn_json: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(spawn_json["name"], "http-spawn-test");
        assert!(spawn_json["pid"].as_u64().unwrap() > 0);

        state
            .external_processes
            .wait_until_exited("http-spawn-test", std::time::Duration::from_secs(5))
            .await
            .unwrap();

        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/agents/external")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let list: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        let items = list.as_array().unwrap();
        assert!(items.iter().any(|item| item["name"] == "http-spawn-test"));
    }

    #[tokio::test]
    async fn test_external_spawn_uses_config_defaults_when_request_omits_them() {
        let mut state = make_state();
        state.external_agent_defaults.default_restart_policy = "never".into();
        state.external_agent_defaults.default_max_restarts = 7;
        let app = build_router(state.clone());

        let body = serde_json::json!({
            "name": "http-defaults-test",
            "command": "/bin/echo",
            "args": ["wrapped"]
        });
        let resp = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/agents/external")
                    .header("content-type", "application/json")
                    .body(Body::from(serde_json::to_vec(&body).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        let record = state
            .external_processes
            .registry()
            .get_by_name("http-defaults-test")
            .unwrap()
            .unwrap();
        assert_eq!(
            record.restart_policy,
            crate::daemon::external_process::ExternalRestartPolicy::Never
        );
        assert_eq!(record.max_restarts, 7);
    }

    #[tokio::test]
    async fn test_external_get_returns_detail_with_log_lines() {
        let state = make_state();
        let app = build_router(state.clone());

        let body = serde_json::json!({
            "name": "http-detail-test",
            "command": "/bin/echo",
            "args": ["log-line-1"],
            "restart_policy": "never"
        });
        app.clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/agents/external")
                    .header("content-type", "application/json")
                    .body(Body::from(serde_json::to_vec(&body).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();

        state
            .external_processes
            .wait_until_exited("http-detail-test", std::time::Duration::from_secs(5))
            .await
            .unwrap();

        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/agents/external/http-detail-test")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let detail: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(detail["name"], "http-detail-test");
        assert_eq!(detail["state"], "exited");
        let recent: Vec<String> = detail["recent_log_lines"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap().to_string())
            .collect();
        assert!(
            recent.iter().any(|line| line.contains("log-line-1")),
            "expected log-line-1 in recent lines: {recent:?}"
        );
    }

    #[tokio::test]
    async fn test_external_get_unknown_returns_404() {
        let app = build_router(make_state());
        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/agents/external/nonexistent")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn test_external_halt_then_kill_all() {
        let state = make_state();
        let app = build_router(state.clone());

        for name in ["halt-target-1", "halt-target-2"] {
            let body = serde_json::json!({
                "name": name,
                "command": "/bin/sleep",
                "args": ["60"],
                "restart_policy": "never"
            });
            let resp = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri("/agents/external")
                        .header("content-type", "application/json")
                        .body(Body::from(serde_json::to_vec(&body).unwrap()))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
        }

        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/agents/external/halt-target-1/halt")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let halt_json: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(halt_json["halted"], true);

        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/agents/external/kill")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let kill_json: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert!(kill_json["killed_count"].as_u64().unwrap() >= 1);

        for name in ["halt-target-1", "halt-target-2"] {
            state
                .external_processes
                .wait_until_exited(name, std::time::Duration::from_secs(5))
                .await
                .unwrap();
        }
    }

    #[tokio::test]
    async fn test_external_spawn_invalid_restart_policy_400() {
        let app = build_router(make_state());
        let body = serde_json::json!({
            "name": "bad-policy-test",
            "command": "/bin/echo",
            "restart_policy": "garbage"
        });
        let resp = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/agents/external")
                    .header("content-type", "application/json")
                    .body(Body::from(serde_json::to_vec(&body).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    }
}
