use std::collections::HashMap;
use std::sync::Arc;

use axum::{
    extract::{Path, State},
    http::{header, HeaderMap, Request, StatusCode},
    middleware::{self, Next},
    response::{Json, Response},
    routing::{get, post},
    Router,
};
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;

use crate::core::message::Envelope;
use crate::daemon::config::{AgentConfig, AgentType};
use crate::daemon::factory::{build_behavior, validate_runtime_dependencies};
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
        (status, Json(Self { error: error.into(), code }))
    }
}

type ApiResult<T> = Result<Json<T>, (StatusCode, Json<ApiError>)>;

pub type SharedRuntime = Arc<Mutex<SchedulerRuntime>>;

#[derive(Clone)]
pub struct AppState {
    pub runtime: SharedRuntime,
    pub approval_store: ApprovalStore,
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
        .route("/approvals", get(list_approvals))
        .route("/approvals/{id}/resolve", post(resolve_approval))
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            require_bearer_auth,
        ));

    Router::new()
        .route("/health", get(health))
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
        _ => Err(ApiError::new("unauthorized", "missing or invalid bearer token")),
    }
}

async fn health() -> Json<serde_json::Value> {
    Json(serde_json::json!({"status": "ok"}))
}

async fn metrics(State(state): State<AppState>) -> Json<serde_json::Value> {
    let rt = state.runtime.lock().await;
    let m = rt.metrics();
    Json(serde_json::json!({
      "processes_spawned": m.counter("processes.spawned"),
      "processes_exited": m.counter("processes.exited"),
      "effects_dispatched": m.counter("effects.dispatched"),
      "effects_completed": m.counter("effects.completed"),
      "effects_failed": m.counter("effects.failed"),
      "turns_committed": m.counter("turns.committed"),
      "scheduler_ticks": m.counter("scheduler.ticks"),
      "budget_blocked": m.counter("budget.blocked"),
    }))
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
        Err(ApiError::new("not_found", format!("process {pid} not found")))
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
        return Err(ApiError::new("not_found", format!("process {pid} not found")));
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

async fn spawn_agent(
    State(state): State<AppState>,
    body: Result<Json<SpawnBody>, axum::extract::rejection::JsonRejection>,
) -> ApiResult<serde_json::Value> {
    let Json(body) = body.map_err(|e| ApiError::new("bad_request", e.to_string()))?;
    let mut rt = state.runtime.lock().await;
    if rt.whereis(&body.name).is_some() {
        return Err(ApiError::new("conflict", format!("agent '{}' already exists", body.name)));
    }
    let agent_cfg = build_agent_config(&body)?;
    // Note: agent_cfg.budget is stored on the AgentConfig for future per-process
    // budget isolation (a kernel enhancement). It does NOT retroactively update the
    // global BudgetGate, which is set once at Daemon::new from the static config.
    // TODO: apply per-process gate when kernel supports it.
    validate_runtime_dependencies(&agent_cfg, |step| rt.whereis(step).is_some())
        .map_err(|e| ApiError::new("bad_request", e))?;
    let behavior = build_behavior(&agent_cfg).map_err(|e| ApiError::new("bad_request", e))?;
    let pid = rt.spawn(behavior);
    rt.engine_mut()
        .register_name(body.name.clone(), pid)
        .map_err(|e| ApiError::new("conflict", e))?;
    Ok(Json(
        serde_json::json!({"pid": pid.raw(), "name": body.name}),
    ))
}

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
            format!("unknown action '{}'; expected approve, deny, or respond", body.action),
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
        Err(ApiError::new("internal_error", format!("approval {id} could not be resolved")))
    } else {
        Err(ApiError::new("not_found", format!("approval {id} not found")))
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
        budget: body.budget.as_ref().map(|b| crate::daemon::config::BudgetConfig {
            token_limit: b.token_limit,
            cost_limit_usd: b.cost_limit_usd,
        }),
        supervision: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use tower::ServiceExt;

    fn make_state() -> AppState {
        AppState {
            runtime: Arc::new(Mutex::new(SchedulerRuntime::new())),
            approval_store: ApprovalStore::new(),
            bearer_token: None,
        }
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
        assert!(json["error"].as_str().unwrap().len() > 0);
    }

    #[tokio::test]
    async fn test_spawn_budget_field_is_accepted_and_stored() {
        let app = build_router(make_state());
        let body = r#"{"name":"budgeted","type":"llm","model":"test","budget":{"token_limit":1000,"cost_limit_usd":0.5}}"#;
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
        // Budget field is accepted — spawn succeeds. Gate is managed at daemon startup, not per-spawn.
        assert_eq!(resp.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn test_spawn_duplicate_name_returns_json_error() {
        let app = build_router(make_state());
        // First spawn succeeds
        let first = app.clone()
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
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX).await.unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["code"], "conflict");
    }
}
