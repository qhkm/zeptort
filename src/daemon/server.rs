use std::sync::{Arc, Mutex};

use axum::{
  extract::{Path, State},
  http::StatusCode,
  response::Json,
  routing::{get, post},
  Router,
};
use serde::{Deserialize, Serialize};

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
    .route(
      "/processes/{pid}/send",
      post(send_message),
    )
    .route("/spawn", post(spawn_agent))
    .route("/kill/{pid}", post(kill_process))
    .route("/approvals", get(list_approvals))
    .route(
      "/approvals/{id}/resolve",
      post(resolve_approval),
    )
    .with_state(state)
}

async fn health() -> Json<serde_json::Value> {
  Json(serde_json::json!({"status": "ok"}))
}

async fn metrics(
  State(state): State<AppState>,
) -> Json<serde_json::Value> {
  let rt = state.runtime.lock().unwrap();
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

async fn list_processes(
  State(state): State<AppState>,
) -> Json<Vec<ProcessInfo>> {
  let rt = state.runtime.lock().unwrap();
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
  let rt = state.runtime.lock().unwrap();
  if let Some((name, pstate)) =
    rt.get_process(Pid::from_raw(pid))
  {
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
  let mut rt = state.runtime.lock().unwrap();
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
  model: Option<String>,
  system_prompt: Option<String>,
  provider: Option<String>,
  url: Option<String>,
}

async fn spawn_agent(
  State(state): State<AppState>,
  Json(body): Json<SpawnBody>,
) -> Result<Json<serde_json::Value>, StatusCode> {
  use crate::daemon::behaviors::http_webhook::HttpWebhookAgent;
  use crate::daemon::behaviors::llm_agent::LlmAgent;

  let mut rt = state.runtime.lock().unwrap();
  let behavior: Box<dyn crate::core::behavior::StepBehavior> =
    match body.agent_type.as_str() {
      "llm" => Box::new(LlmAgent::new(
        body.name.clone(),
        body
          .provider
          .unwrap_or_else(|| "anthropic".into()),
        body.model.ok_or(StatusCode::BAD_REQUEST)?,
        body.system_prompt.unwrap_or_default(),
        vec![],
      )),
      "http_webhook" => Box::new(HttpWebhookAgent::new(
        body.name.clone(),
        body.url.ok_or(StatusCode::BAD_REQUEST)?,
      )),
      _ => return Err(StatusCode::BAD_REQUEST),
    };
  let pid = rt.spawn(behavior);
  let _ =
    rt.engine_mut().register_name(body.name.clone(), pid);
  Ok(Json(
    serde_json::json!({"pid": pid.raw(), "name": body.name}),
  ))
}

async fn kill_process(
  State(state): State<AppState>,
  Path(pid): Path<u64>,
) -> StatusCode {
  let mut rt = state.runtime.lock().unwrap();
  rt.kill(Pid::from_raw(pid));
  StatusCode::OK
}

async fn list_approvals(
  State(state): State<AppState>,
) -> Json<serde_json::Value> {
  let approvals = state.approval_store.list();
  Json(serde_json::json!(approvals))
}

#[derive(Deserialize)]
struct ResolveBody {
  approved: bool,
}

async fn resolve_approval(
  State(state): State<AppState>,
  Path(id): Path<u64>,
  Json(body): Json<ResolveBody>,
) -> StatusCode {
  if state.approval_store.resolve(id).is_some() {
    // body.approved would be used to dispatch the result
    // back to the process
    let _ = body.approved;
    StatusCode::OK
  } else {
    StatusCode::NOT_FOUND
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
      runtime: Arc::new(Mutex::new(
        SchedulerRuntime::new(),
      )),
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
}
