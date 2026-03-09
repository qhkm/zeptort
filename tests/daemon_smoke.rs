//! Daemon smoke tests: config parsing + HTTP endpoint integration tests.

use std::sync::{Arc, Mutex};

use axum::body::Body;
use axum::http::{Request, StatusCode};
use tower::ServiceExt;

use zeptort::daemon::config::DaemonConfig;
use zeptort::daemon::server::{build_router, AppState};
use zeptort::kernel::approval_store::ApprovalStore;
use zeptort::kernel::runtime::SchedulerRuntime;

fn setup_test_state() -> AppState {
    AppState {
        runtime: Arc::new(Mutex::new(SchedulerRuntime::new())),
        approval_store: ApprovalStore::new(),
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
    assert!(
        err.contains("url"),
        "expected 'url' in error, got: {err}"
    );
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
    let json: serde_json::Value =
        serde_json::from_slice(&body).unwrap();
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
    let json: serde_json::Value =
        serde_json::from_slice(&body).unwrap();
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
    let spawn_json: serde_json::Value =
        serde_json::from_slice(&body).unwrap();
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
    let json: serde_json::Value =
        serde_json::from_slice(&body).unwrap();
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
    let spawn_json: serde_json::Value =
        serde_json::from_slice(&body).unwrap();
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
        let mut rt = state.runtime.lock().unwrap();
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
    let json: serde_json::Value =
        serde_json::from_slice(&body).unwrap();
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
    let json: serde_json::Value =
        serde_json::from_slice(&body).unwrap();
    // All counters start at 0
    assert_eq!(json["processes_spawned"], 0);
    assert_eq!(json["effects_dispatched"], 0);
}
