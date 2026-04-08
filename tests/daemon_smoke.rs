//! Daemon smoke tests: config parsing + HTTP endpoint integration tests.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::AtomicU64;
use std::sync::Arc;
use std::sync::Mutex as StdMutex;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use tokio::sync::Mutex;
use tower::ServiceExt;

use zeptort::daemon::config::{DaemonConfig, ExternalAgentsConfig};
use zeptort::daemon::external_process::{ExternalProcessManager, ExternalProcessRegistry};
use zeptort::daemon::server::{build_router, AppState};
use zeptort::daemon::state::ManagedAgentState;
use zeptort::kernel::approval_store::ApprovalStore;
use zeptort::kernel::runtime::SchedulerRuntime;

fn make_test_external_processes() -> Arc<ExternalProcessManager> {
    let registry = Arc::new(ExternalProcessRegistry::open(":memory:").unwrap());
    Arc::new(ExternalProcessManager::new(
        registry,
        std::env::temp_dir().join("zeptort_test_agents"),
        5_000,
        None,
    ))
}

fn setup_test_state() -> AppState {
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

fn setup_durable_test_state() -> AppState {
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

// ===========================================================================
// Config parsing tests
// ===========================================================================

#[test]
fn test_config_parse_and_validate() {
    let toml = r#"
[daemon]
bind = "127.0.0.1:0"

[[agents]]
name = "test-llm"
type = "llm"
provider = "anthropic"
model = "claude-sonnet-4"
system_prompt = "test"
auto_start = true

[[agents]]
name = "test-webhook"
type = "http_webhook"
url = "https://example.com/hook"
auto_start = false
"#;
    let config = DaemonConfig::from_toml(toml).unwrap();
    assert_eq!(config.agents.len(), 2);
    assert_eq!(config.daemon.bind, "127.0.0.1:0");
    assert_eq!(config.agents[0].name, "test-llm");
    assert_eq!(config.agents[1].name, "test-webhook");
}

#[test]
fn test_config_rejects_duplicate_names() {
    let toml = r#"
[daemon]
bind = "127.0.0.1:0"

[[agents]]
name = "dup"
type = "llm"
model = "test"

[[agents]]
name = "dup"
type = "llm"
model = "test"
"#;
    let err = DaemonConfig::from_toml(toml).unwrap_err();
    assert!(
        err.contains("duplicate"),
        "expected 'duplicate' in error, got: {err}"
    );
}

#[test]
fn test_config_rejects_llm_without_model() {
    let toml = r#"
[daemon]
bind = "127.0.0.1:0"

[[agents]]
name = "bad-llm"
type = "llm"
"#;
    let err = DaemonConfig::from_toml(toml).unwrap_err();
    assert!(
        err.contains("model"),
        "expected 'model' in error, got: {err}"
    );
}

#[test]
fn test_config_rejects_webhook_without_url() {
    let toml = r#"
[daemon]
bind = "127.0.0.1:0"

[[agents]]
name = "bad-hook"
type = "http_webhook"
"#;
    let err = DaemonConfig::from_toml(toml).unwrap_err();
    assert!(err.contains("url"), "expected 'url' in error, got: {err}");
}

#[test]
fn test_config_defaults() {
    let toml = r#"
[daemon]
bind = "127.0.0.1:9090"
"#;
    let config = DaemonConfig::from_toml(toml).unwrap();
    assert_eq!(config.daemon.db_path, "./zeptort.db");
    assert_eq!(config.daemon.log_level, "info");
    assert!(config.agents.is_empty());
}

#[test]
fn test_config_rejects_pipeline_unknown_step() {
    let toml = r#"
[daemon]
bind = "127.0.0.1:9090"

[[agents]]
name = "pipeline"
type = "pipeline"
steps = ["missing-agent"]
"#;
    let err = DaemonConfig::from_toml(toml).unwrap_err();
    assert!(err.contains("missing-agent"));
}

// ===========================================================================
// HTTP endpoint tests (using tower::ServiceExt::oneshot)
// ===========================================================================

#[tokio::test]
async fn test_health_endpoint() {
    let app = build_router(setup_test_state());
    let req = Request::builder()
        .uri("/health")
        .body(Body::empty())
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(json["status"], "ok");
}

#[tokio::test]
async fn test_processes_empty() {
    let app = build_router(setup_test_state());
    let req = Request::builder()
        .uri("/processes")
        .body(Body::empty())
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert!(json.as_array().unwrap().is_empty());
}

#[tokio::test]
async fn test_spawn_and_list() {
    let state = setup_test_state();

    // Spawn an LLM agent
    let app = build_router(state.clone());
    let spawn_body = serde_json::json!({
        "name": "test-agent",
        "type": "llm",
        "model": "test-model",
        "system_prompt": "you are a test agent"
    });
    let req = Request::builder()
        .method("POST")
        .uri("/spawn")
        .header("content-type", "application/json")
        .body(Body::from(serde_json::to_vec(&spawn_body).unwrap()))
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    let spawn_json: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(spawn_json["name"], "test-agent");
    let pid = spawn_json["pid"].as_u64().unwrap();
    assert!(pid > 0);

    // List processes — should have 1
    let app = build_router(state.clone());
    let req = Request::builder()
        .uri("/processes")
        .body(Body::empty())
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
    let procs = json.as_array().unwrap();
    assert_eq!(procs.len(), 1);
    assert_eq!(procs[0]["pid"], pid);
}

#[tokio::test]
async fn test_spawn_and_kill() {
    let state = setup_test_state();

    // Spawn an agent
    let app = build_router(state.clone());
    let spawn_body = serde_json::json!({
        "name": "killable",
        "type": "llm",
        "model": "test-model"
    });
    let req = Request::builder()
        .method("POST")
        .uri("/spawn")
        .header("content-type", "application/json")
        .body(Body::from(serde_json::to_vec(&spawn_body).unwrap()))
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    let spawn_json: serde_json::Value = serde_json::from_slice(&body).unwrap();
    let pid = spawn_json["pid"].as_u64().unwrap();

    // Kill the agent
    let app = build_router(state.clone());
    let req = Request::builder()
        .method("POST")
        .uri(&format!("/kill/{pid}"))
        .body(Body::empty())
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    // Tick the runtime to process the deferred kill
    {
        let mut rt = state.runtime.lock().await;
        rt.tick();
    }

    // After kill + tick, the process should be in Done state
    let app = build_router(state.clone());
    let req = Request::builder()
        .uri(&format!("/processes/{pid}"))
        .body(Body::empty())
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(
        json["state"], "Done",
        "expected process state 'Done' after kill, got {:?}",
        json["state"]
    );
}

#[tokio::test]
async fn test_spawn_bad_request() {
    let app = build_router(setup_test_state());

    // Missing model for llm type
    let spawn_body = serde_json::json!({
        "name": "bad",
        "type": "llm"
    });
    let req = Request::builder()
        .method("POST")
        .uri("/spawn")
        .header("content-type", "application/json")
        .body(Body::from(serde_json::to_vec(&spawn_body).unwrap()))
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn test_get_process_not_found() {
    let app = build_router(setup_test_state());
    let req = Request::builder()
        .uri("/processes/99999")
        .body(Body::empty())
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn test_metrics_endpoint() {
    let app = build_router(setup_test_state());
    let req = Request::builder()
        .uri("/metrics")
        .body(Body::empty())
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
    // All counters start at 0 — keys use dot notation from metrics snapshot
    assert_eq!(json["processes.spawned"], 0);
    assert_eq!(json["effects.dispatched"], 0);
}

#[tokio::test]
async fn test_approval_resolution_delivers_completion() {
    let state = setup_durable_test_state();
    {
        let mut rt = state.runtime.lock().await;
        let pid = rt.spawn(Box::new(TestApprovalAgent));
        let env = zeptort::core::message::Envelope::text(pid, "approve");
        rt.send(env);
        rt.tick();
    }

    let mut approvals = Vec::new();
    for _ in 0..20 {
        approvals = state.approval_store.list();
        if !approvals.is_empty() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert_eq!(approvals.len(), 1);
    let approval_id = approvals[0].effect_id.raw();

    let app = build_router(state.clone());
    let req = Request::builder()
        .method("POST")
        .uri(format!("/approvals/{approval_id}/resolve"))
        .header("content-type", "application/json")
        .body(Body::from(
            serde_json::to_vec(&serde_json::json!({
                "action": "approve"
            }))
            .unwrap(),
        ))
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    {
        let mut rt = state.runtime.lock().await;
        let mut completed = Vec::new();
        for _ in 0..20 {
            rt.tick();
            completed = rt.take_completed();
            if !completed.is_empty() {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        assert_eq!(completed.len(), 1);
    }
}

struct TestApprovalAgent;
impl zeptort::core::behavior::StepBehavior for TestApprovalAgent {
    fn init(&mut self, _checkpoint: Option<Vec<u8>>) -> zeptort::core::step_result::StepResult {
        zeptort::core::step_result::StepResult::Continue
    }

    fn handle(
        &mut self,
        msg: zeptort::core::message::Envelope,
        _ctx: &mut zeptort::core::turn_context::TurnContext,
    ) -> zeptort::core::step_result::StepResult {
        match msg.payload {
            zeptort::core::message::EnvelopePayload::User(_) => {
                zeptort::core::step_result::StepResult::Suspend(
                    zeptort::core::effect::EffectRequest::new(
                        zeptort::core::effect::EffectKind::HumanApproval,
                        serde_json::json!({
                            "description": "approve deploy"
                        }),
                    ),
                )
            }
            zeptort::core::message::EnvelopePayload::Effect(_) => {
                zeptort::core::step_result::StepResult::Done(zeptort::error::Reason::Normal)
            }
            _ => zeptort::core::step_result::StepResult::Continue,
        }
    }

    fn terminate(&mut self, _reason: &zeptort::error::Reason) {}
}

struct TestEchoAgent;
impl zeptort::core::behavior::StepBehavior for TestEchoAgent {
    fn init(&mut self, _checkpoint: Option<Vec<u8>>) -> zeptort::core::step_result::StepResult {
        zeptort::core::step_result::StepResult::Continue
    }

    fn handle(
        &mut self,
        _msg: zeptort::core::message::Envelope,
        _ctx: &mut zeptort::core::turn_context::TurnContext,
    ) -> zeptort::core::step_result::StepResult {
        zeptort::core::step_result::StepResult::Continue
    }

    fn terminate(&mut self, _reason: &zeptort::error::Reason) {}
}

#[tokio::test]
async fn test_spawn_cron_agent() {
    let state = setup_test_state();
    let app = build_router(state.clone());
    let spawn_body = serde_json::json!({
        "name": "heartbeat",
        "type": "cron",
        "schedule": "*/5 * * * *",
        "url": "https://example.com/health"
    });
    let req = Request::builder()
        .method("POST")
        .uri("/spawn")
        .header("content-type", "application/json")
        .body(Body::from(serde_json::to_vec(&spawn_body).unwrap()))
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
}

#[tokio::test]
async fn test_spawn_pipeline_agent() {
    let state = setup_test_state();
    {
        let mut rt = state.runtime.lock().await;
        let first = rt.spawn(Box::new(TestEchoAgent));
        rt.engine_mut()
            .register_name("first".into(), first)
            .unwrap();
        let second = rt.spawn(Box::new(TestEchoAgent));
        rt.engine_mut()
            .register_name("second".into(), second)
            .unwrap();
    }

    let app = build_router(state.clone());
    let spawn_body = serde_json::json!({
        "name": "pipeline",
        "type": "pipeline",
        "steps": ["first", "second"]
    });
    let req = Request::builder()
        .method("POST")
        .uri("/spawn")
        .header("content-type", "application/json")
        .body(Body::from(serde_json::to_vec(&spawn_body).unwrap()))
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
}

#[tokio::test]
async fn test_kill_missing_process_returns_not_found() {
    let app = build_router(setup_test_state());
    let req = Request::builder()
        .method("POST")
        .uri("/kill/99999")
        .body(Body::empty())
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
}
