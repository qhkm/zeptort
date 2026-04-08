use std::convert::Infallible;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll};

use axum::{
    extract::{Query, State},
    http::HeaderMap,
    response::{
        sse::{Event, KeepAlive, Sse},
        IntoResponse, Json,
    },
};
use base64::Engine;
use futures::stream::{self, BoxStream, Stream, StreamExt};
use serde::{Deserialize, Serialize};

use crate::core::effect::{EffectKind, EffectState, EffectStatus};
use crate::core::message::Envelope;
use crate::daemon::config::{AgentConfig, AgentType};
use crate::daemon::factory::{build_behavior, validate_runtime_dependencies};
use crate::daemon::server::{AppState, JournalEntryInfo, McpSessionState};
use crate::kernel::event_bus::RuntimeEvent;
use crate::pid::Pid;

const MCP_SESSION_IDLE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(90);
const MCP_EVENT_REPLAY_CAPACITY: usize = 256;

#[derive(Clone, Debug)]
pub struct McpEventFrame {
    pub id: u64,
    pub payload: String,
}

#[derive(Deserialize)]
pub struct McpRequest {
    pub jsonrpc: String,
    pub id: Option<serde_json::Value>,
    pub method: String,
    #[serde(default)]
    pub params: serde_json::Value,
}

#[derive(Serialize)]
pub struct McpResponse {
    pub jsonrpc: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<McpError>,
}

#[derive(Serialize)]
pub struct McpError {
    pub code: i32,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<serde_json::Value>,
}

#[derive(Serialize)]
struct McpTool {
    name: &'static str,
    description: &'static str,
    input_schema: serde_json::Value,
}

#[derive(Deserialize)]
struct ToolCallParams {
    name: String,
    #[serde(default)]
    arguments: serde_json::Value,
}

#[derive(Deserialize)]
struct SpawnArgs {
    name: String,
    #[serde(rename = "type")]
    agent_type: String,
    provider: Option<String>,
    model: Option<String>,
    system_prompt: Option<String>,
    tools: Option<Vec<String>>,
    url: Option<String>,
    method: Option<String>,
    headers: Option<std::collections::HashMap<String, String>>,
    schedule: Option<String>,
    prompt: Option<String>,
    steps: Option<Vec<String>>,
    budget: Option<SpawnBudget>,
}

#[derive(Deserialize)]
struct SpawnBudget {
    token_limit: Option<u64>,
    cost_limit_usd: Option<f64>,
}

#[derive(Deserialize)]
struct SendArgs {
    pid: u64,
    text: String,
}

#[derive(Deserialize)]
struct KillArgs {
    pid: u64,
}

#[derive(Deserialize)]
struct GetProcessArgs {
    pid: u64,
}

#[derive(Deserialize)]
struct ResolveApprovalArgs {
    id: u64,
    action: String,
    #[serde(default)]
    reason: Option<String>,
    #[serde(default)]
    response: Option<serde_json::Value>,
}

#[derive(Deserialize)]
struct PidArgs {
    pid: u64,
}

#[derive(Deserialize)]
pub struct SessionQuery {
    session_id: String,
}

struct SessionEventStream {
    session_id: String,
    sessions:
        std::sync::Arc<tokio::sync::Mutex<std::collections::HashMap<String, McpSessionState>>>,
    inner: BoxStream<'static, Result<Event, Infallible>>,
}

impl Stream for SessionEventStream {
    type Item = Result<Event, Infallible>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.inner.as_mut().poll_next(cx)
    }
}

impl Drop for SessionEventStream {
    fn drop(&mut self) {
        let sessions = self.sessions.clone();
        let session_id = self.session_id.clone();
        tokio::spawn(async move {
            sessions.lock().await.remove(&session_id);
        });
    }
}

pub async fn sse(
    headers: HeaderMap,
    State(state): State<AppState>,
) -> Sse<impl futures::Stream<Item = Result<Event, Infallible>>> {
    let session_id = format!(
        "session-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos()
    );
    state.mcp_sessions.lock().await.insert(
        session_id.clone(),
        McpSessionState {
            last_seen_at: std::time::Instant::now(),
        },
    );
    let rx = state.mcp_events.subscribe();
    let event_seq = state.mcp_event_seq.clone();
    let last_event_id = parse_last_event_id(&headers);
    let replay = stream::iter(
        reconnect_events(&state.mcp_event_log, last_event_id, &event_seq)
            .await
            .into_iter()
            .map(Ok),
    );
    let initial = stream::iter(
        initial_sse_events(&session_id, &event_seq)
            .into_iter()
            .map(Ok),
    );
    let updates = stream::unfold(rx, move |mut rx| {
        let event_seq = event_seq.clone();
        async move {
            match rx.recv().await {
                Ok(msg) => Some((Ok(frame_to_sse_event(&msg)), rx)),
                Err(tokio::sync::broadcast::error::RecvError::Lagged(skipped)) => Some((
                    Ok(Event::default()
                        .id(next_event_id(&event_seq).to_string())
                        .event("warning")
                        .data(format!("lagged:{skipped}"))),
                    rx,
                )),
                Err(tokio::sync::broadcast::error::RecvError::Closed) => None,
            }
        }
    });
    let stream = SessionEventStream {
        session_id,
        sessions: state.mcp_sessions.clone(),
        inner: replay.chain(initial).chain(updates).boxed(),
    };
    Sse::new(stream).keep_alive(KeepAlive::default())
}

fn next_event_id(seq: &AtomicU64) -> u64 {
    seq.fetch_add(1, Ordering::Relaxed)
}

fn initial_sse_events(session_id: &str, seq: &AtomicU64) -> Vec<Event> {
    let message_endpoint = format!("/mcp/messages?session_id={session_id}");
    vec![
        Event::default()
            .id(next_event_id(seq).to_string())
            .event("endpoint")
            .data(message_endpoint),
        Event::default()
            .id(next_event_id(seq).to_string())
            .event("session")
            .data(session_id.to_string()),
        Event::default()
            .id(next_event_id(seq).to_string())
            .event("session_meta")
            .data(
                serde_json::json!({
                    "idle_timeout_seconds": MCP_SESSION_IDLE_TIMEOUT.as_secs(),
                    "heartbeat_method": "ping",
                    "renewal": {
                        "strategy": "reconnect",
                        "sse_endpoint": "/mcp/sse"
                    }
                })
                .to_string(),
            ),
        Event::default()
            .id(next_event_id(seq).to_string())
            .event("notifications")
            .data(
                serde_json::json!({
                    "methods": [
                        "notifications/daemon/process_updated",
                        "notifications/daemon/effect_updated",
                        "notifications/daemon/policy_evaluated",
                        "notifications/daemon/supervisor_updated",
                        "notifications/daemon/budget_updated",
                        "notifications/daemon/config_reloaded",
                        "notifications/daemon/approval_updated"
                    ],
                    "schema_method": "notifications/list"
                })
                .to_string(),
            ),
    ]
}

fn parse_last_event_id(headers: &HeaderMap) -> Option<u64> {
    headers
        .get("last-event-id")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok())
}

async fn reconnect_events(
    log: &std::sync::Arc<std::sync::Mutex<std::collections::VecDeque<McpEventFrame>>>,
    last_event_id: Option<u64>,
    seq: &AtomicU64,
) -> Vec<Event> {
    let Some(last_event_id) = last_event_id else {
        return Vec::new();
    };
    let log = log.lock().expect("mcp event log poisoned");
    let Some(oldest_id) = log.front().map(|frame| frame.id) else {
        return Vec::new();
    };
    let latest_id = log.back().map(|frame| frame.id).unwrap_or(oldest_id);
    if last_event_id < oldest_id.saturating_sub(1) {
        return vec![Event::default()
            .id(next_event_id(seq).to_string())
            .event("resync_required")
            .data(
                serde_json::json!({
                    "reason": "last_event_id_out_of_range",
                    "last_event_id": last_event_id,
                    "oldest_available_id": oldest_id,
                    "latest_available_id": latest_id,
                    "reconnect_endpoint": "/mcp/sse"
                })
                .to_string(),
            )];
    }
    log.iter()
        .filter(|frame| frame.id > last_event_id)
        .map(frame_to_sse_event)
        .collect()
}

fn frame_to_sse_event(frame: &McpEventFrame) -> Event {
    Event::default()
        .id(frame.id.to_string())
        .event("message")
        .data(frame.payload.clone())
}

pub async fn handle(
    State(state): State<AppState>,
    Json(request): Json<McpRequest>,
) -> impl IntoResponse {
    let response = match dispatch(state, request).await {
        Ok(resp) => resp,
        Err(resp) => resp,
    };
    Json(response)
}

pub async fn handle_session(
    State(state): State<AppState>,
    Query(query): Query<SessionQuery>,
    Json(request): Json<McpRequest>,
) -> impl IntoResponse {
    let is_known = touch_session(&state.mcp_sessions, &query.session_id).await;
    let response = if is_known {
        match dispatch(state, request).await {
            Ok(resp) => resp,
            Err(resp) => resp,
        }
    } else {
        session_error_response(
            request.id,
            format!("unknown MCP session '{}'", query.session_id),
        )
    };
    Json(response)
}

async fn touch_session(
    sessions: &std::sync::Arc<
        tokio::sync::Mutex<std::collections::HashMap<String, McpSessionState>>,
    >,
    session_id: &str,
) -> bool {
    let mut sessions = sessions.lock().await;
    if let Some(session) = sessions.get_mut(session_id) {
        session.last_seen_at = std::time::Instant::now();
        true
    } else {
        false
    }
}

pub async fn expire_stale_sessions(
    sessions: &std::sync::Arc<
        tokio::sync::Mutex<std::collections::HashMap<String, McpSessionState>>,
    >,
) {
    let now = std::time::Instant::now();
    sessions.lock().await.retain(|_, session| {
        now.saturating_duration_since(session.last_seen_at) <= MCP_SESSION_IDLE_TIMEOUT
    });
}

async fn dispatch(state: AppState, request: McpRequest) -> Result<McpResponse, McpResponse> {
    if request.jsonrpc != "2.0" {
        return Err(error_response(
            request.id,
            -32600,
            "invalid request: jsonrpc must be '2.0'",
        ));
    }

    let id = request.id.clone();
    let result = match request.method.as_str() {
        "initialize" => serde_json::json!({
            "protocolVersion": "2025-03-26",
            "serverInfo": {
                "name": "zeptort",
                "version": env!("CARGO_PKG_VERSION"),
            },
            "capabilities": {
                "tools": {
                    "listChanged": false
                },
                "notifications": {
                    "schemas": notification_schemas()
                }
            }
        }),
        "ping" => serde_json::json!({}),
        "tools/list" => serde_json::json!({ "tools": tool_definitions() }),
        "notifications/list" => serde_json::json!({ "notifications": notification_schemas() }),
        "tools/call" => {
            let params: ToolCallParams = serde_json::from_value(request.params).map_err(|e| {
                error_response(id.clone(), -32602, format!("invalid tool call params: {e}"))
            })?;
            call_tool(state, params)
                .await
                .map_err(|e| error_response(id.clone(), -32000, e))?
        }
        _ => {
            return Err(error_response(
                id,
                -32601,
                format!("method '{}' not found", request.method),
            ))
        }
    };

    Ok(McpResponse {
        jsonrpc: "2.0",
        id,
        result: Some(result),
        error: None,
    })
}

fn error_response(
    id: Option<serde_json::Value>,
    code: i32,
    message: impl Into<String>,
) -> McpResponse {
    error_response_with_data(id, code, message, None)
}

fn error_response_with_data(
    id: Option<serde_json::Value>,
    code: i32,
    message: impl Into<String>,
    data: Option<serde_json::Value>,
) -> McpResponse {
    McpResponse {
        jsonrpc: "2.0",
        id,
        result: None,
        error: Some(McpError {
            code,
            message: message.into(),
            data,
        }),
    }
}

fn session_error_response(
    id: Option<serde_json::Value>,
    message: impl Into<String>,
) -> McpResponse {
    error_response_with_data(
        id,
        -32001,
        message,
        Some(serde_json::json!({
            "reason": "session_expired_or_unknown",
            "reconnect_endpoint": "/mcp/sse",
            "heartbeat_method": "ping",
            "idle_timeout_seconds": MCP_SESSION_IDLE_TIMEOUT.as_secs()
        })),
    )
}

fn tool_definitions() -> Vec<McpTool> {
    vec![
        McpTool {
            name: "list_processes",
            description: "List all runtime processes",
            input_schema: empty_schema(),
        },
        McpTool {
            name: "get_process",
            description: "Get a single process by pid",
            input_schema: serde_json::json!({
                "type":"object",
                "additionalProperties": false,
                "required":["pid"],
                "properties":{"pid":{"type":"integer","minimum":1}}
            }),
        },
        McpTool {
            name: "send",
            description: "Send a text message to a process",
            input_schema: serde_json::json!({
                "type":"object",
                "additionalProperties": false,
                "required":["pid","text"],
                "properties":{
                    "pid":{"type":"integer","minimum":1},
                    "text":{"type":"string","minLength":1}
                }
            }),
        },
        McpTool {
            name: "spawn",
            description: "Spawn an agent dynamically",
            input_schema: serde_json::json!({
                "type":"object",
                "additionalProperties": false,
                "required":["name","type"],
                "properties":{
                    "name":{"type":"string","minLength":1},
                    "type":{"type":"string","enum":["llm","http_webhook","cron","pipeline"]},
                    "provider":{"type":"string"},
                    "model":{"type":"string"},
                    "system_prompt":{"type":"string"},
                    "tools":{"type":"array","items":{"type":"string"}},
                    "url":{"type":"string"},
                    "method":{"type":"string"},
                    "headers":{"type":"object","additionalProperties":{"type":"string"}},
                    "schedule":{"type":"string"},
                    "prompt":{"type":"string"},
                    "steps":{"type":"array","items":{"type":"string"}},
                    "budget":{
                        "type":"object",
                        "additionalProperties": false,
                        "properties":{
                            "token_limit":{"type":"integer","minimum":0},
                            "cost_limit_usd":{"type":"number","minimum":0}
                        }
                    }
                }
            }),
        },
        McpTool {
            name: "kill",
            description: "Kill a process by pid",
            input_schema: serde_json::json!({
                "type":"object",
                "additionalProperties": false,
                "required":["pid"],
                "properties":{"pid":{"type":"integer","minimum":1}}
            }),
        },
        McpTool {
            name: "get_metrics",
            description: "Get runtime metrics",
            input_schema: empty_schema(),
        },
        McpTool {
            name: "reload_config",
            description: "Reload config-managed agents from the daemon config file",
            input_schema: empty_schema(),
        },
        McpTool {
            name: "list_approvals",
            description: "List pending approvals",
            input_schema: empty_schema(),
        },
        McpTool {
            name: "resolve_approval",
            description: "Resolve a pending approval",
            input_schema: serde_json::json!({
                "type":"object",
                "additionalProperties": false,
                "required":["id","action"],
                "properties":{
                    "id":{"type":"integer","minimum":0},
                    "action":{"type":"string","enum":["approve","deny","respond"]},
                    "reason":{"type":"string"},
                    "response":{}
                }
            }),
        },
        McpTool {
            name: "get_journal",
            description: "Read durable journal entries for a process",
            input_schema: serde_json::json!({
                "type":"object",
                "additionalProperties": false,
                "required":["pid"],
                "properties":{"pid":{"type":"integer","minimum":1}}
            }),
        },
        McpTool {
            name: "get_snapshots",
            description: "List durable snapshots for a process",
            input_schema: serde_json::json!({
                "type":"object",
                "additionalProperties": false,
                "required":["pid"],
                "properties":{"pid":{"type":"integer","minimum":1}}
            }),
        },
    ]
}

fn empty_schema() -> serde_json::Value {
    serde_json::json!({
        "type":"object",
        "additionalProperties": false,
        "properties":{}
    })
}

fn notification_schemas() -> serde_json::Value {
    serde_json::json!({
        "notifications/daemon/process_updated": {
            "type": "object",
            "additionalProperties": false,
            "required": ["timestamp_ms", "pid", "change"],
            "properties": {
                "timestamp_ms": {"type": "integer", "minimum": 0},
                "pid": {"type": "integer", "minimum": 1},
                "change": {"type": "string", "enum": ["spawned", "exited", "message_sent", "killed"]},
                "behavior_module": {"type": "string"},
                "behavior_version": {"type": ["string", "null"]},
                "reason": {"type": "string"},
                "name": {"type": "string"}
            }
        },
        "notifications/daemon/effect_updated": {
            "type": "object",
            "additionalProperties": false,
            "required": ["timestamp_ms", "pid", "effect_id", "change"],
            "properties": {
                "timestamp_ms": {"type": "integer", "minimum": 0},
                "pid": {"type": "integer", "minimum": 1},
                "effect_id": {"type": "integer", "minimum": 1},
                "change": {"type": "string", "enum": ["requested", "dispatched", "completed", "state_changed", "blocked"]},
                "kind": effect_kind_schema(),
                "status": effect_status_schema(),
                "new_state": effect_state_schema(),
                "reason": {"type": "string"}
            }
        },
        "notifications/daemon/policy_evaluated": {
            "type": "object",
            "additionalProperties": false,
            "required": ["timestamp_ms", "pid", "effect_id", "kind", "decision"],
            "properties": {
                "timestamp_ms": {"type": "integer", "minimum": 0},
                "pid": {"type": "integer", "minimum": 1},
                "effect_id": {"type": "integer", "minimum": 1},
                "kind": effect_kind_schema(),
                "decision": {"type": "string"}
            }
        },
        "notifications/daemon/supervisor_updated": {
            "type": "object",
            "additionalProperties": false,
            "required": ["timestamp_ms", "child_id", "strategy", "change"],
            "properties": {
                "timestamp_ms": {"type": "integer", "minimum": 0},
                "supervisor_pid": {"type": "integer", "minimum": 1},
                "child_id": {"type": "string", "minLength": 1},
                "strategy": {"type": "string", "enum": ["daemon_config", "one_for_one", "one_for_all", "rest_for_one"]},
                "change": {"type": "string", "enum": ["restart"]}
            }
        },
        "notifications/daemon/budget_updated": {
            "type": "object",
            "additionalProperties": false,
            "required": ["timestamp_ms", "pid", "change", "tokens_used", "limit"],
            "properties": {
                "timestamp_ms": {"type": "integer", "minimum": 0},
                "pid": {"type": "integer", "minimum": 1},
                "change": {"type": "string", "enum": ["exhausted"]},
                "tokens_used": {"type": "integer", "minimum": 0},
                "limit": {"type": "integer", "minimum": 0}
            }
        },
        "notifications/daemon/config_reloaded": {
            "type": "object",
            "additionalProperties": false,
            "required": ["added", "removed", "restarted"],
            "properties": {
                "added": {"type": "array", "items": {"type": "string"}},
                "removed": {"type": "array", "items": {"type": "string"}},
                "restarted": {"type": "array", "items": {"type": "string"}}
            }
        },
        "notifications/daemon/approval_updated": {
            "type": "object",
            "additionalProperties": false,
            "required": ["id", "action"],
            "properties": {
                "id": {"type": "integer", "minimum": 0},
                "action": {"type": "string", "enum": ["approve", "deny", "respond"]}
            }
        }
    })
}

fn effect_kind_schema() -> serde_json::Value {
    serde_json::json!({
        "type": "object",
        "additionalProperties": false,
        "required": ["type"],
        "properties": {
            "type": {
                "type": "string",
                "enum": [
                    "llm_call",
                    "http",
                    "db_query",
                    "db_write",
                    "cli_exec",
                    "sandbox_exec",
                    "browser_automation",
                    "publish_event",
                    "human_approval",
                    "human_input",
                    "sleep_until",
                    "spawn",
                    "object_fetch",
                    "object_put",
                    "object_delete",
                    "vector_search",
                    "custom"
                ]
            },
            "name": {"type": "string"}
        }
    })
}

fn effect_status_schema() -> serde_json::Value {
    serde_json::json!({
        "type": "string",
        "enum": ["succeeded", "failed", "timed_out", "cancelled", "streaming", "deferred"]
    })
}

fn effect_state_schema() -> serde_json::Value {
    serde_json::json!({
        "oneOf": [
            {
                "type": "object",
                "additionalProperties": false,
                "required": ["type"],
                "properties": {"type": {"type": "string", "const": "pending"}}
            },
            {
                "type": "object",
                "additionalProperties": false,
                "required": ["type", "dispatched_at_ms"],
                "properties": {
                    "type": {"type": "string", "const": "dispatched"},
                    "dispatched_at_ms": {"type": "integer", "minimum": 0}
                }
            },
            {
                "type": "object",
                "additionalProperties": false,
                "required": ["type", "attempt", "next_at_ms"],
                "properties": {
                    "type": {"type": "string", "const": "retrying"},
                    "attempt": {"type": "integer", "minimum": 0},
                    "next_at_ms": {"type": "integer", "minimum": 0}
                }
            },
            {
                "type": "object",
                "additionalProperties": false,
                "required": ["type", "chunks_received"],
                "properties": {
                    "type": {"type": "string", "const": "streaming"},
                    "chunks_received": {"type": "integer", "minimum": 0}
                }
            },
            {
                "type": "object",
                "additionalProperties": false,
                "required": ["type", "status"],
                "properties": {
                    "type": {"type": "string", "const": "completed"},
                    "status": effect_status_schema()
                }
            }
        ]
    })
}

async fn call_tool(state: AppState, params: ToolCallParams) -> Result<serde_json::Value, String> {
    match params.name.as_str() {
        "list_processes" => {
            let rt = state.runtime.lock().await;
            Ok(serde_json::json!(rt
                .list_processes()
                .into_iter()
                .map(|(pid, name, pstate)| serde_json::json!({
                    "pid": pid.raw(),
                    "name": name,
                    "state": format!("{:?}", pstate),
                }))
                .collect::<Vec<_>>()))
        }
        "get_process" => {
            let args: GetProcessArgs =
                serde_json::from_value(params.arguments).map_err(|e| e.to_string())?;
            let rt = state.runtime.lock().await;
            let (name, pstate) = rt
                .get_process(Pid::from_raw(args.pid))
                .ok_or_else(|| format!("process {} not found", args.pid))?;
            Ok(serde_json::json!({
                "pid": args.pid,
                "name": name,
                "state": format!("{:?}", pstate),
            }))
        }
        "send" => {
            let args: SendArgs =
                serde_json::from_value(params.arguments).map_err(|e| e.to_string())?;
            let mut rt = state.runtime.lock().await;
            if rt.get_process(Pid::from_raw(args.pid)).is_none() {
                return Err(format!("process {} not found", args.pid));
            }
            rt.send(Envelope::text(Pid::from_raw(args.pid), args.text));
            notify(
                &state,
                "notifications/daemon/process_updated",
                serde_json::json!({"pid": args.pid, "change":"message_sent"}),
            );
            Ok(serde_json::json!({"ok": true}))
        }
        "spawn" => {
            let args: SpawnArgs =
                serde_json::from_value(params.arguments).map_err(|e| e.to_string())?;
            let mut rt = state.runtime.lock().await;
            if rt.whereis(&args.name).is_some() {
                return Err(format!("agent '{}' already exists", args.name));
            }
            let agent_cfg = build_agent_config(args)?;
            validate_runtime_dependencies(&agent_cfg, |step| rt.whereis(step).is_some())?;
            let behavior = build_behavior(&agent_cfg)?;
            let pid = rt.spawn(behavior);
            rt.engine_mut().register_name(agent_cfg.name.clone(), pid)?;
            notify(
                &state,
                "notifications/daemon/process_updated",
                serde_json::json!({"pid": pid.raw(),"name": agent_cfg.name, "change":"spawned"}),
            );
            Ok(serde_json::json!({"pid": pid.raw(), "name": agent_cfg.name}))
        }
        "kill" => {
            let args: KillArgs =
                serde_json::from_value(params.arguments).map_err(|e| e.to_string())?;
            let mut rt = state.runtime.lock().await;
            if rt.kill(Pid::from_raw(args.pid)) {
                notify(
                    &state,
                    "notifications/daemon/process_updated",
                    serde_json::json!({"pid": args.pid, "change":"killed"}),
                );
                Ok(serde_json::json!({"ok": true}))
            } else {
                Err(format!("process {} not found", args.pid))
            }
        }
        "get_metrics" => {
            let rt = state.runtime.lock().await;
            let m = rt.metrics();
            Ok(serde_json::json!({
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
        "reload_config" => {
            let config_path = {
                let managed_state = state.managed_state.lock().await;
                managed_state.config_path.clone().ok_or_else(|| {
                    "config reload is unavailable without a daemon config path".to_string()
                })?
            };
            let new_config = crate::daemon::config::DaemonConfig::from_file(&config_path)?;
            let mut rt = state.runtime.lock().await;
            let mut managed_state = state.managed_state.lock().await;

            let old_agents = managed_state.managed_agents.clone();
            let new_agents = new_config
                .agents
                .iter()
                .cloned()
                .map(|agent| (agent.name.clone(), agent))
                .collect::<std::collections::HashMap<_, _>>();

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
                            spawn_named_agent(&mut rt, &mut managed_state, new_agent)?;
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
                    spawn_named_agent(&mut rt, &mut managed_state, new_agent)?;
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
                            crate::daemon::state::AgentSupervisionState::new(sup, agent.clone()),
                        )
                    })
                })
                .collect();

            notify(
                &state,
                "notifications/daemon/config_reloaded",
                serde_json::json!({"added":added,"removed":removed,"restarted":restarted}),
            );
            Ok(serde_json::json!({
                "ok": true,
                "added": added,
                "removed": removed,
                "restarted": restarted,
            }))
        }
        "list_approvals" => Ok(serde_json::json!(state.approval_store.list())),
        "resolve_approval" => {
            let args: ResolveApprovalArgs =
                serde_json::from_value(params.arguments).map_err(|e| e.to_string())?;
            if !["approve", "deny", "respond"].contains(&args.action.as_str()) {
                return Err(format!(
                    "unknown action '{}'; expected approve, deny, or respond",
                    args.action
                ));
            }
            let payload = match args.action.as_str() {
                "deny" => serde_json::json!({"reason": args.reason.unwrap_or_default()}),
                "respond" => {
                    serde_json::json!({"response": args.response.unwrap_or(serde_json::Value::Null)})
                }
                _ => serde_json::json!({}),
            };
            let rt = state.runtime.lock().await;
            if rt.resolve_approval(args.id, &args.action, payload) {
                notify(
                    &state,
                    "notifications/daemon/approval_updated",
                    serde_json::json!({"id":args.id,"action":args.action}),
                );
                Ok(serde_json::json!({"ok": true}))
            } else {
                Err(format!("approval {} not found", args.id))
            }
        }
        "get_journal" => {
            let args: PidArgs =
                serde_json::from_value(params.arguments).map_err(|e| e.to_string())?;
            let rt = state.runtime.lock().await;
            let entries = rt.replay_journal(Pid::from_raw(args.pid), 0)?;
            Ok(serde_json::json!(entries
                .into_iter()
                .map(|entry| JournalEntryInfo {
                    id: entry.id,
                    entry_type: format!("{:?}", entry.entry_type),
                    payload_base64: entry
                        .payload
                        .map(|payload| base64::engine::general_purpose::STANDARD.encode(payload)),
                })
                .collect::<Vec<_>>()))
        }
        "get_snapshots" => {
            let args: PidArgs =
                serde_json::from_value(params.arguments).map_err(|e| e.to_string())?;
            let rt = state.runtime.lock().await;
            Ok(serde_json::json!(
                rt.list_snapshots(Pid::from_raw(args.pid))?
            ))
        }
        other => Err(format!("unknown tool '{}'", other)),
    }
}

fn notify(state: &AppState, method: &str, params: serde_json::Value) {
    notify_sender(
        &state.mcp_events,
        &state.mcp_event_seq,
        &state.mcp_event_log,
        method,
        params,
    );
}

fn notify_sender(
    sender: &tokio::sync::broadcast::Sender<McpEventFrame>,
    seq: &AtomicU64,
    log: &std::sync::Arc<std::sync::Mutex<std::collections::VecDeque<McpEventFrame>>>,
    method: &str,
    params: serde_json::Value,
) {
    let payload = serde_json::json!({
        "jsonrpc": "2.0",
        "method": method,
        "params": params,
    });
    let frame = McpEventFrame {
        id: next_event_id(seq),
        payload: payload.to_string(),
    };
    {
        let mut log = log.lock().expect("mcp event log poisoned");
        log.push_back(frame.clone());
        if log.len() > MCP_EVENT_REPLAY_CAPACITY {
            let _ = log.pop_front();
        }
    }
    let _ = sender.send(frame);
}

pub fn notify_runtime_event(
    sender: &tokio::sync::broadcast::Sender<McpEventFrame>,
    seq: &AtomicU64,
    log: &std::sync::Arc<std::sync::Mutex<std::collections::VecDeque<McpEventFrame>>>,
    timestamp_ms: u64,
    event: &RuntimeEvent,
) {
    let (method, params) = match event {
        RuntimeEvent::ProcessSpawned {
            pid,
            behavior_module,
            behavior_version,
        } => (
            "notifications/daemon/process_updated",
            serde_json::json!({
                "timestamp_ms": timestamp_ms,
                "pid": pid.raw(),
                "change": "spawned",
                "behavior_module": behavior_module,
                "behavior_version": behavior_version,
            }),
        ),
        RuntimeEvent::ProcessExited { pid, reason } => (
            "notifications/daemon/process_updated",
            serde_json::json!({
                "timestamp_ms": timestamp_ms,
                "pid": pid.raw(),
                "change": "exited",
                "reason": format!("{reason:?}"),
            }),
        ),
        RuntimeEvent::EffectRequested {
            pid,
            effect_id,
            kind,
        } => (
            "notifications/daemon/effect_updated",
            serde_json::json!({
                "timestamp_ms": timestamp_ms,
                "pid": pid.raw(),
                "effect_id": effect_id,
                "change": "requested",
                "kind": effect_kind_json(kind),
            }),
        ),
        RuntimeEvent::EffectDispatched {
            pid,
            effect_id,
            kind,
        } => (
            "notifications/daemon/effect_updated",
            serde_json::json!({
                "timestamp_ms": timestamp_ms,
                "pid": pid.raw(),
                "effect_id": effect_id,
                "change": "dispatched",
                "kind": effect_kind_json(kind),
            }),
        ),
        RuntimeEvent::EffectCompleted {
            pid,
            effect_id,
            kind,
            status,
        } => (
            "notifications/daemon/effect_updated",
            serde_json::json!({
                "timestamp_ms": timestamp_ms,
                "pid": pid.raw(),
                "effect_id": effect_id,
                "change": "completed",
                "kind": effect_kind_json(kind),
                "status": effect_status_json(status),
            }),
        ),
        RuntimeEvent::EffectStateChanged {
            pid,
            effect_id,
            new_state,
        } => (
            "notifications/daemon/effect_updated",
            serde_json::json!({
                "timestamp_ms": timestamp_ms,
                "pid": pid.raw(),
                "effect_id": effect_id,
                "change": "state_changed",
                "new_state": effect_state_json(new_state),
            }),
        ),
        RuntimeEvent::EffectBlocked {
            pid,
            effect_id,
            kind,
            reason,
        } => (
            "notifications/daemon/effect_updated",
            serde_json::json!({
                "timestamp_ms": timestamp_ms,
                "pid": pid.raw(),
                "effect_id": effect_id,
                "change": "blocked",
                "kind": effect_kind_json(kind),
                "reason": reason,
            }),
        ),
        RuntimeEvent::PolicyEvaluated {
            pid,
            effect_id,
            kind,
            decision,
        } => (
            "notifications/daemon/policy_evaluated",
            serde_json::json!({
                "timestamp_ms": timestamp_ms,
                "pid": pid.raw(),
                "effect_id": effect_id,
                "kind": effect_kind_json(kind),
                "decision": decision,
            }),
        ),
        RuntimeEvent::SupervisorRestart {
            supervisor_pid,
            child_id,
            strategy,
        } => (
            "notifications/daemon/supervisor_updated",
            serde_json::json!({
                "timestamp_ms": timestamp_ms,
                "supervisor_pid": supervisor_pid.raw(),
                "child_id": child_id,
                "strategy": strategy,
                "change": "restart",
            }),
        ),
        RuntimeEvent::BudgetExhausted {
            pid,
            tokens_used,
            limit,
        } => (
            "notifications/daemon/budget_updated",
            serde_json::json!({
                "timestamp_ms": timestamp_ms,
                "pid": pid.raw(),
                "change": "exhausted",
                "tokens_used": tokens_used,
                "limit": limit,
            }),
        ),
    };
    notify_sender(sender, seq, log, method, params);
}

pub fn notify_supervisor_restart(
    sender: &tokio::sync::broadcast::Sender<McpEventFrame>,
    seq: &AtomicU64,
    log: &std::sync::Arc<std::sync::Mutex<std::collections::VecDeque<McpEventFrame>>>,
    timestamp_ms: u64,
    child_id: &str,
    strategy: &str,
) {
    notify_sender(
        sender,
        seq,
        log,
        "notifications/daemon/supervisor_updated",
        serde_json::json!({
            "timestamp_ms": timestamp_ms,
            "child_id": child_id,
            "strategy": strategy,
            "change": "restart",
        }),
    );
}

fn effect_kind_json(kind: &EffectKind) -> serde_json::Value {
    match kind {
        EffectKind::LlmCall => serde_json::json!({"type": "llm_call"}),
        EffectKind::Http => serde_json::json!({"type": "http"}),
        EffectKind::DbQuery => serde_json::json!({"type": "db_query"}),
        EffectKind::DbWrite => serde_json::json!({"type": "db_write"}),
        EffectKind::CliExec => serde_json::json!({"type": "cli_exec"}),
        EffectKind::SandboxExec => serde_json::json!({"type": "sandbox_exec"}),
        EffectKind::BrowserAutomation => serde_json::json!({"type": "browser_automation"}),
        EffectKind::PublishEvent => serde_json::json!({"type": "publish_event"}),
        EffectKind::HumanApproval => serde_json::json!({"type": "human_approval"}),
        EffectKind::HumanInput => serde_json::json!({"type": "human_input"}),
        EffectKind::SleepUntil => serde_json::json!({"type": "sleep_until"}),
        EffectKind::Spawn => serde_json::json!({"type": "spawn"}),
        EffectKind::ObjectFetch => serde_json::json!({"type": "object_fetch"}),
        EffectKind::ObjectPut => serde_json::json!({"type": "object_put"}),
        EffectKind::ObjectDelete => serde_json::json!({"type": "object_delete"}),
        EffectKind::VectorSearch => serde_json::json!({"type": "vector_search"}),
        EffectKind::Custom(name) => serde_json::json!({"type": "custom", "name": name}),
    }
}

fn effect_status_json(status: &str) -> serde_json::Value {
    let normalized = match status {
        "Succeeded" => "succeeded",
        "Failed" => "failed",
        "TimedOut" => "timed_out",
        "Cancelled" => "cancelled",
        "Streaming" => "streaming",
        "Deferred" => "deferred",
        other => other,
    };
    serde_json::json!(normalized)
}

fn effect_state_json(state: &EffectState) -> serde_json::Value {
    match state {
        EffectState::Pending => serde_json::json!({"type": "pending"}),
        EffectState::Dispatched { dispatched_at_ms } => serde_json::json!({
            "type": "dispatched",
            "dispatched_at_ms": dispatched_at_ms,
        }),
        EffectState::Retrying {
            attempt,
            next_at_ms,
        } => serde_json::json!({
            "type": "retrying",
            "attempt": attempt,
            "next_at_ms": next_at_ms,
        }),
        EffectState::Streaming { chunks_received } => serde_json::json!({
            "type": "streaming",
            "chunks_received": chunks_received,
        }),
        EffectState::Completed(status) => serde_json::json!({
            "type": "completed",
            "status": effect_status_enum_json(status),
        }),
    }
}

fn effect_status_enum_json(status: &EffectStatus) -> serde_json::Value {
    let value = match status {
        EffectStatus::Succeeded => "succeeded",
        EffectStatus::Failed => "failed",
        EffectStatus::TimedOut => "timed_out",
        EffectStatus::Cancelled => "cancelled",
        EffectStatus::Streaming => "streaming",
        EffectStatus::Deferred => "deferred",
    };
    serde_json::json!(value)
}

fn build_agent_config(args: SpawnArgs) -> Result<AgentConfig, String> {
    Ok(AgentConfig {
        name: args.name,
        agent_type: args.agent_type.parse::<AgentType>()?,
        provider: args.provider,
        model: args.model,
        system_prompt: args.system_prompt,
        tools: args.tools,
        url: args.url,
        method: args.method,
        headers: args.headers,
        schedule: args.schedule,
        prompt: args.prompt,
        steps: args.steps,
        auto_start: true,
        budget: args.budget.map(|b| crate::daemon::config::BudgetConfig {
            token_limit: b.token_limit,
            cost_limit_usd: b.cost_limit_usd,
        }),
        supervision: None,
    })
}

fn spawn_named_agent(
    rt: &mut crate::kernel::runtime::SchedulerRuntime,
    managed_state: &mut crate::daemon::state::ManagedAgentState,
    agent_cfg: &AgentConfig,
) -> Result<Pid, String> {
    validate_runtime_dependencies(agent_cfg, |step| {
        rt.whereis(step).is_some() || managed_state.managed_agents.contains_key(step)
    })?;
    let behavior = build_behavior(agent_cfg)?;
    let pid = rt.spawn(behavior);
    rt.engine_mut().register_name(agent_cfg.name.clone(), pid)?;
    managed_state
        .pid_to_name
        .insert(pid, agent_cfg.name.clone());
    Ok(pid)
}

fn stop_named_agent(
    rt: &mut crate::kernel::runtime::SchedulerRuntime,
    managed_state: &mut crate::daemon::state::ManagedAgentState,
    name: &str,
) {
    if let Some(pid) = rt.whereis(name) {
        rt.engine_mut().unregister_name(name);
        managed_state.pid_to_name.remove(&pid);
        let _ = rt.kill(pid);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::daemon::state::ManagedAgentState;
    use crate::kernel::approval_store::ApprovalStore;
    use crate::kernel::runtime::SchedulerRuntime;
    use axum::{
        body::Body,
        http::{Request, StatusCode},
        routing::{get, post},
        Router,
    };
    use std::collections::VecDeque;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Arc, Mutex as StdMutex};
    use std::time::{Duration, Instant};
    use tokio::sync::Mutex;
    use tower::ServiceExt;

    fn make_state() -> AppState {
        use crate::daemon::external_process::{ExternalProcessManager, ExternalProcessRegistry};
        let approval_store = ApprovalStore::new();
        let (mcp_events, _) = tokio::sync::broadcast::channel(128);
        let external_registry = Arc::new(ExternalProcessRegistry::open(":memory:").unwrap());
        let external_processes = Arc::new(ExternalProcessManager::new(
            external_registry,
            std::env::temp_dir().join("zeptort_test_agents"),
            5_000,
            None,
        ));
        AppState {
            runtime: Arc::new(Mutex::new(SchedulerRuntime::with_durability_and_approval(
                approval_store.clone(),
            ))),
            approval_store,
            managed_state: Arc::new(Mutex::new(ManagedAgentState::default())),
            external_processes,
            external_agent_defaults: crate::daemon::config::ExternalAgentsConfig::default(),
            mcp_sessions: Arc::new(Mutex::new(std::collections::HashMap::new())),
            mcp_events,
            mcp_event_seq: Arc::new(AtomicU64::new(1)),
            mcp_event_log: Arc::new(StdMutex::new(VecDeque::new())),
            bearer_token: None,
        }
    }

    fn app() -> Router {
        Router::new()
            .route("/mcp", post(handle))
            .route("/mcp/messages", post(handle_session))
            .route("/mcp/sse", get(sse))
            .with_state(make_state())
    }

    #[tokio::test]
    async fn test_mcp_initialize() {
        let resp = app()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/mcp")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["result"]["serverInfo"]["name"], "zeptort");
    }

    #[tokio::test]
    async fn test_mcp_tools_call_list_processes() {
        let resp = app()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/mcp")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"list_processes","arguments":{}}}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert!(json["result"].is_array());
    }

    #[tokio::test]
    async fn test_mcp_sse_endpoint() {
        let state = make_state();
        let app = Router::new()
            .route("/mcp", post(handle))
            .route("/mcp/messages", post(handle_session))
            .route("/mcp/sse", get(sse))
            .with_state(state.clone());
        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/mcp/sse")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            resp.headers()
                .get(axum::http::header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok()),
            Some("text/event-stream")
        );
        assert_eq!(state.mcp_sessions.lock().await.len(), 1);
    }

    #[tokio::test]
    async fn test_mcp_session_message_touches_last_seen_at() {
        let state = make_state();
        state.mcp_sessions.lock().await.insert(
            "session-test".to_string(),
            McpSessionState {
                last_seen_at: Instant::now() - Duration::from_secs(5),
            },
        );

        let app = Router::new()
            .route("/mcp/messages", post(handle_session))
            .with_state(state.clone());
        let before = state
            .mcp_sessions
            .lock()
            .await
            .get("session-test")
            .copied()
            .unwrap()
            .last_seen_at;
        let resp = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/mcp/messages?session_id=session-test")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"jsonrpc":"2.0","id":1,"method":"ping","params":{}}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(resp.status(), StatusCode::OK);
        let after = state
            .mcp_sessions
            .lock()
            .await
            .get("session-test")
            .copied()
            .unwrap()
            .last_seen_at;
        assert!(after > before);
    }

    #[tokio::test]
    async fn test_mcp_sse_session_is_removed_after_disconnect() {
        let state = make_state();
        let app = Router::new()
            .route("/mcp", post(handle))
            .route("/mcp/messages", post(handle_session))
            .route("/mcp/sse", get(sse))
            .with_state(state.clone());
        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/mcp/sse")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(state.mcp_sessions.lock().await.len(), 1);

        let mut stream = resp.into_body().into_data_stream();
        let _ = stream.next().await;
        drop(stream);

        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            loop {
                if state.mcp_sessions.lock().await.is_empty() {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("session should be removed after disconnect");
    }

    #[tokio::test]
    async fn test_expire_stale_sessions_removes_idle_entries() {
        let sessions = Arc::new(Mutex::new(std::collections::HashMap::from([
            (
                "stale".to_string(),
                McpSessionState {
                    last_seen_at: Instant::now()
                        - MCP_SESSION_IDLE_TIMEOUT
                        - Duration::from_secs(1),
                },
            ),
            (
                "fresh".to_string(),
                McpSessionState {
                    last_seen_at: Instant::now(),
                },
            ),
        ])));

        expire_stale_sessions(&sessions).await;

        let sessions = sessions.lock().await;
        assert!(!sessions.contains_key("stale"));
        assert!(sessions.contains_key("fresh"));
    }

    #[tokio::test]
    async fn test_mcp_sse_bootstrap_round_trips_to_advertised_message_endpoint() {
        let app = app();
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/mcp/sse")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        let mut stream = resp.into_body().into_data_stream();
        let mut bootstrap = String::new();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.unwrap();
            bootstrap.push_str(&String::from_utf8_lossy(&chunk));
            if bootstrap.contains("event: notifications") {
                break;
            }
        }

        assert!(bootstrap.contains("event: endpoint"));
        assert!(bootstrap.contains("id: 1"));
        assert!(bootstrap.contains("event: session"));
        assert!(bootstrap.contains("id: 2"));
        assert!(bootstrap.contains("event: session_meta"));
        assert!(bootstrap.contains("id: 3"));
        assert!(bootstrap.contains("\"idle_timeout_seconds\":90"));
        assert!(bootstrap.contains("\"heartbeat_method\":\"ping\""));
        assert!(bootstrap.contains("event: notifications"));
        assert!(bootstrap.contains("id: 4"));

        let endpoint_line = bootstrap
            .lines()
            .find(|line| line.starts_with("data: /mcp/messages?session_id="))
            .expect("bootstrap should advertise message endpoint");
        let endpoint = endpoint_line
            .strip_prefix("data: ")
            .expect("endpoint data line should have data prefix");

        let resp = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(endpoint)
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"jsonrpc":"2.0","id":1,"method":"ping","params":{}}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["result"], serde_json::json!({}));
    }

    #[tokio::test]
    async fn test_mcp_sse_replays_missed_messages_from_last_event_id() {
        let state = make_state();
        notify(
            &state,
            "notifications/daemon/process_updated",
            serde_json::json!({"pid": 9, "change": "spawned"}),
        );
        let app = Router::new()
            .route("/mcp", post(handle))
            .route("/mcp/messages", post(handle_session))
            .route("/mcp/sse", get(sse))
            .with_state(state);
        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/mcp/sse")
                    .header("last-event-id", "0")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        let mut stream = resp.into_body().into_data_stream();
        let mut body = String::new();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.unwrap();
            body.push_str(&String::from_utf8_lossy(&chunk));
            if body.contains("event: endpoint") {
                break;
            }
        }

        assert!(body.contains("id: 1"));
        assert!(body.contains("event: message"));
        assert!(body.contains("\"pid\":9"));
        assert!(body.contains("\"change\":\"spawned\""));
    }

    #[tokio::test]
    async fn test_mcp_sse_emits_resync_signal_when_last_event_id_is_too_old() {
        let state = make_state();
        {
            let mut log = state.mcp_event_log.lock().expect("mcp event log poisoned");
            log.push_back(McpEventFrame {
                id: 10,
                payload: serde_json::json!({"jsonrpc":"2.0","method":"notifications/daemon/process_updated","params":{"pid":1}}).to_string(),
            });
        }
        state.mcp_event_seq.store(11, Ordering::Relaxed);
        let app = Router::new()
            .route("/mcp", post(handle))
            .route("/mcp/messages", post(handle_session))
            .route("/mcp/sse", get(sse))
            .with_state(state);
        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/mcp/sse")
                    .header("last-event-id", "1")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        let mut stream = resp.into_body().into_data_stream();
        let mut body = String::new();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.unwrap();
            body.push_str(&String::from_utf8_lossy(&chunk));
            if body.contains("event: endpoint") {
                break;
            }
        }

        assert!(body.contains("event: resync_required"));
        assert!(body.contains("\"oldest_available_id\":10"));
        assert!(body.contains("\"latest_available_id\":10"));
        assert!(body.contains("\"last_event_id\":1"));
    }

    #[tokio::test]
    async fn test_mcp_sse_receives_notification_after_session_tool_mutation() {
        let app = app();
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/mcp/sse")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        let mut stream = resp.into_body().into_data_stream();
        let mut bootstrap = String::new();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.unwrap();
            bootstrap.push_str(&String::from_utf8_lossy(&chunk));
            if bootstrap.contains("event: notifications") {
                break;
            }
        }

        let endpoint_line = bootstrap
            .lines()
            .find(|line| line.starts_with("data: /mcp/messages?session_id="))
            .expect("bootstrap should advertise message endpoint");
        let endpoint = endpoint_line
            .strip_prefix("data: ")
            .expect("endpoint data line should have data prefix")
            .to_string();

        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(&endpoint)
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"spawn","arguments":{"name":"watcher","type":"llm","model":"claude-haiku-4-5","system_prompt":"watch"}}}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        let mut message_frame = String::new();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.unwrap();
            message_frame.push_str(&String::from_utf8_lossy(&chunk));
            if message_frame.contains("event: message")
                && message_frame.contains("notifications/daemon/process_updated")
            {
                break;
            }
        }

        assert!(message_frame.contains("event: message"));
        assert!(message_frame.contains("id: "));
        assert!(message_frame.contains("notifications/daemon/process_updated"));
        assert!(message_frame.contains("\"change\":\"spawned\""));
        assert!(message_frame.contains("\"name\":\"watcher\""));
    }

    #[test]
    fn test_initial_sse_events_advertise_bootstrap_metadata() {
        let seq = AtomicU64::new(1);
        let events = initial_sse_events("session-123", &seq);
        assert_eq!(events.len(), 4);
        let debug = format!("{:?}", events);
        assert!(debug.contains("endpoint"));
        assert!(debug.contains("/mcp/messages?session_id=session-123"));
        assert!(debug.contains("session_meta"));
        assert!(debug.contains("idle_timeout_seconds"));
        assert!(debug.contains("heartbeat_method"));
        assert!(debug.contains("notifications"));
        assert!(debug.contains("notifications/list"));
        assert!(debug.contains("notifications/daemon/effect_updated"));
        assert_eq!(seq.load(Ordering::Relaxed), 5);
    }

    #[tokio::test]
    async fn test_mcp_messages_requires_session() {
        let resp = app()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/mcp/messages?session_id=missing")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"jsonrpc":"2.0","id":1,"method":"ping","params":{}}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["error"]["code"], -32001);
        assert_eq!(
            json["error"]["data"]["reason"],
            "session_expired_or_unknown"
        );
        assert_eq!(json["error"]["data"]["reconnect_endpoint"], "/mcp/sse");
        assert_eq!(json["error"]["data"]["heartbeat_method"], "ping");
        assert_eq!(json["error"]["data"]["idle_timeout_seconds"], 90);
    }

    #[tokio::test]
    async fn test_mcp_tools_list_exposes_strict_schema() {
        let resp = app()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/mcp")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let spawn_tool = json["result"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .find(|tool| tool["name"] == "spawn")
            .unwrap();
        assert_eq!(spawn_tool["input_schema"]["additionalProperties"], false);
        assert!(spawn_tool["input_schema"]["properties"]["type"]["enum"].is_array());
    }

    #[tokio::test]
    async fn test_mcp_initialize_exposes_notification_schemas() {
        let resp = app()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/mcp")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            json["result"]["capabilities"]["notifications"]["schemas"]
                ["notifications/daemon/effect_updated"]["properties"]["kind"]["required"][0],
            "type"
        );
    }

    #[tokio::test]
    async fn test_mcp_notifications_list_returns_schema_map() {
        let resp = app()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/mcp")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"jsonrpc":"2.0","id":1,"method":"notifications/list","params":{}}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            json["result"]["notifications"]["notifications/daemon/supervisor_updated"]
                ["properties"]["strategy"]["enum"][0],
            "daemon_config"
        );
    }

    #[test]
    fn test_notify_runtime_event_emits_process_notification() {
        let (sender, mut receiver) = tokio::sync::broadcast::channel(8);
        let seq = AtomicU64::new(1);
        notify_runtime_event(
            &sender,
            &seq,
            &Arc::new(StdMutex::new(VecDeque::new())),
            1234,
            &RuntimeEvent::ProcessSpawned {
                pid: Pid::from_raw(7),
                behavior_module: "test.behavior".into(),
                behavior_version: Some("1.2.3".into()),
            },
        );

        let payload = receiver.try_recv().unwrap();
        assert_eq!(payload.id, 1);
        let json: serde_json::Value = serde_json::from_str(&payload.payload).unwrap();
        assert_eq!(json["method"], "notifications/daemon/process_updated");
        assert_eq!(json["params"]["pid"], 7);
        assert_eq!(json["params"]["change"], "spawned");
        assert_eq!(json["params"]["behavior_module"], "test.behavior");
        assert_eq!(json["params"]["timestamp_ms"], 1234);
    }

    #[test]
    fn test_notify_supervisor_restart_emits_supervisor_notification() {
        let (sender, mut receiver) = tokio::sync::broadcast::channel(8);
        let seq = AtomicU64::new(1);
        notify_supervisor_restart(
            &sender,
            &seq,
            &Arc::new(StdMutex::new(VecDeque::new())),
            5678,
            "researcher",
            "daemon_config",
        );

        let payload = receiver.try_recv().unwrap();
        assert_eq!(payload.id, 1);
        let json: serde_json::Value = serde_json::from_str(&payload.payload).unwrap();
        assert_eq!(json["method"], "notifications/daemon/supervisor_updated");
        assert_eq!(json["params"]["child_id"], "researcher");
        assert_eq!(json["params"]["strategy"], "daemon_config");
        assert_eq!(json["params"]["timestamp_ms"], 5678);
    }

    #[test]
    fn test_notify_runtime_event_emits_structured_effect_payloads() {
        let (sender, mut receiver) = tokio::sync::broadcast::channel(8);
        let seq = AtomicU64::new(1);
        notify_runtime_event(
            &sender,
            &seq,
            &Arc::new(StdMutex::new(VecDeque::new())),
            2222,
            &RuntimeEvent::EffectStateChanged {
                pid: Pid::from_raw(9),
                effect_id: 41,
                new_state: EffectState::Completed(EffectStatus::Succeeded),
            },
        );

        let payload = receiver.try_recv().unwrap();
        assert_eq!(payload.id, 1);
        let json: serde_json::Value = serde_json::from_str(&payload.payload).unwrap();
        assert_eq!(json["method"], "notifications/daemon/effect_updated");
        assert_eq!(json["params"]["new_state"]["type"], "completed");
        assert_eq!(json["params"]["new_state"]["status"], "succeeded");

        notify_runtime_event(
            &sender,
            &seq,
            &Arc::new(StdMutex::new(VecDeque::new())),
            3333,
            &RuntimeEvent::EffectRequested {
                pid: Pid::from_raw(9),
                effect_id: 42,
                kind: EffectKind::Custom("external_api".into()),
            },
        );
        let payload = receiver.try_recv().unwrap();
        assert_eq!(payload.id, 2);
        let json: serde_json::Value = serde_json::from_str(&payload.payload).unwrap();
        assert_eq!(json["params"]["kind"]["type"], "custom");
        assert_eq!(json["params"]["kind"]["name"], "external_api");
    }
}
