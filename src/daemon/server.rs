use std::collections::HashMap;
use std::sync::Arc;

use axum::{
    extract::{Path, State},
    http::StatusCode,
    response::Json,
    routing::{get, post},
    Router,
};
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;

use crate::daemon::behaviors::cron::CronAgent;
use crate::daemon::behaviors::http_webhook::HttpWebhookAgent;
use crate::daemon::behaviors::llm_agent::LlmAgent;
use crate::daemon::behaviors::pipeline::PipelineAgent;
use crate::daemon::config::AgentType;
use crate::core::message::Envelope;
use crate::kernel::approval_store::ApprovalStore;
use crate::kernel::runtime::SchedulerRuntime;
use crate::pid::Pid;

pub type SharedRuntime = Arc<Mutex<SchedulerRuntime>>;

#[derive(Clone)]
pub struct AppState {
    pub runtime: SharedRuntime,
    pub approval_store: ApprovalStore,
}

pub fn build_router(state: AppState) -> Router {
    Router::new()
        .route("/health", get(health))
        .route("/metrics", get(metrics))
        .route("/processes", get(list_processes))
        .route("/processes/{pid}", get(get_process))
        .route("/processes/{pid}/send", post(send_message))
        .route("/spawn", post(spawn_agent))
        .route("/kill/{pid}", post(kill_process))
        .route("/approvals", get(list_approvals))
        .route("/approvals/{id}/resolve", post(resolve_approval))
        .with_state(state)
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
) -> Result<Json<ProcessInfo>, StatusCode> {
    let rt = state.runtime.lock().await;
    if let Some((name, pstate)) = rt.get_process(Pid::from_raw(pid)) {
        Ok(Json(ProcessInfo {
            pid,
            name,
            state: format!("{:?}", pstate),
        }))
    } else {
        Err(StatusCode::NOT_FOUND)
    }
}

#[derive(Deserialize)]
struct SendBody {
    text: String,
}

async fn send_message(
    State(state): State<AppState>,
    Path(pid): Path<u64>,
    Json(body): Json<SendBody>,
) -> StatusCode {
    let mut rt = state.runtime.lock().await;
    if rt.get_process(Pid::from_raw(pid)).is_none() {
        return StatusCode::NOT_FOUND;
    }
    let env = Envelope::text(Pid::from_raw(pid), body.text);
    rt.send(env);
    StatusCode::OK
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
}

async fn spawn_agent(
    State(state): State<AppState>,
    Json(body): Json<SpawnBody>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let mut rt = state.runtime.lock().await;
    if rt.whereis(&body.name).is_some() {
        return Err(StatusCode::CONFLICT);
    }
    let behavior = build_behavior(&body, &rt)?;
    let pid = rt.spawn(behavior);
    rt.engine_mut()
        .register_name(body.name.clone(), pid)
        .map_err(|_| StatusCode::CONFLICT)?;
    Ok(Json(
        serde_json::json!({"pid": pid.raw(), "name": body.name}),
    ))
}

async fn kill_process(State(state): State<AppState>, Path(pid): Path<u64>) -> StatusCode {
    let mut rt = state.runtime.lock().await;
    if rt.kill(Pid::from_raw(pid)) {
        StatusCode::OK
    } else {
        StatusCode::NOT_FOUND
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
    Json(body): Json<ResolveBody>,
) -> StatusCode {
    if !["approve", "deny", "respond"].contains(&body.action.as_str()) {
        return StatusCode::BAD_REQUEST;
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
        StatusCode::OK
    } else if state.approval_store.is_pending(id) {
        StatusCode::INTERNAL_SERVER_ERROR
    } else {
        StatusCode::NOT_FOUND
    }
}

fn build_behavior(
    body: &SpawnBody,
    rt: &SchedulerRuntime,
) -> Result<Box<dyn crate::core::behavior::StepBehavior>, StatusCode> {
    let agent_type = match body.agent_type.as_str() {
        "llm" => AgentType::Llm,
        "http_webhook" => AgentType::HttpWebhook,
        "cron" => AgentType::Cron,
        "pipeline" => AgentType::Pipeline,
        _ => return Err(StatusCode::BAD_REQUEST),
    };

    match agent_type {
        AgentType::Llm => Ok(Box::new(LlmAgent::new(
            body.name.clone(),
            body.provider.clone().unwrap_or_else(|| "anthropic".into()),
            body.model.clone().ok_or(StatusCode::BAD_REQUEST)?,
            body.system_prompt.clone().unwrap_or_default(),
            body.tools.clone().unwrap_or_default(),
        ))),
        AgentType::HttpWebhook => {
            let mut webhook = HttpWebhookAgent::new(
                body.name.clone(),
                body.url.clone().ok_or(StatusCode::BAD_REQUEST)?,
            );
            if let Some(method) = &body.method {
                webhook = webhook.with_method(method.clone());
            }
            if let Some(headers) = &body.headers {
                webhook = webhook.with_headers(headers.clone());
            }
            Ok(Box::new(webhook))
        }
        AgentType::Cron => {
            let mut cron = CronAgent::new(
                body.name.clone(),
                body.schedule.clone().ok_or(StatusCode::BAD_REQUEST)?,
            );
            if let (Some(provider), Some(model), Some(prompt)) =
                (&body.provider, &body.model, &body.prompt)
            {
                cron = cron.with_llm_action(
                    provider.clone(),
                    model.clone(),
                    prompt.clone(),
                );
            } else if let Some(url) = &body.url {
                cron = cron.with_http_action(url.clone());
            } else {
                return Err(StatusCode::BAD_REQUEST);
            }
            Ok(Box::new(cron))
        }
        AgentType::Pipeline => {
            let steps = body.steps.clone().ok_or(StatusCode::BAD_REQUEST)?;
            if steps.is_empty() || steps.iter().any(|step| rt.whereis(step).is_none()) {
                return Err(StatusCode::BAD_REQUEST);
            }
            Ok(Box::new(PipelineAgent::new(body.name.clone(), steps)))
        }
    }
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
}
