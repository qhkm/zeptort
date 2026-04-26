use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fmt;

pub type MetricsResponse = HashMap<String, i64>;

pub fn metric(metrics: &MetricsResponse, key: &str) -> i64 {
    metrics.get(key).copied().unwrap_or(0)
}

#[derive(Debug, Deserialize, Clone)]
pub struct ProcessInfo {
    pub pid: u64,
    pub name: Option<String>,
    pub state: String,
}

#[derive(Debug, Deserialize, Clone)]
pub struct VerifyResponse {
    pub entries_checked: u64,
    pub chain_intact: bool,
    #[serde(default)]
    pub error: Option<String>,
    #[serde(default)]
    pub message: Option<String>,
}

#[derive(Debug, Deserialize, Clone)]
pub struct ApprovalInfo {
    pub effect_id: String,
    pub pid: u64,
    pub kind: String,
    #[serde(default)]
    pub description: Option<String>,
}

// ---- External agent types (Phase 1 of Agent VM) ----

#[derive(Debug, Serialize, Clone)]
pub struct ExternalSpawnRequest {
    pub name: String,
    pub command: String,
    pub args: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub restart_policy: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_restarts: Option<u32>,
}

#[derive(Debug, Deserialize, Clone)]
pub struct ExternalSpawnResponse {
    pub name: String,
    pub pid: u32,
    pub state: String,
    pub log_file: String,
}

#[derive(Debug, Deserialize, Clone)]
pub struct ExternalAgentSummary {
    pub name: String,
    pub state: String,
    #[serde(default)]
    pub pid: Option<u32>,
    pub command: String,
    #[serde(default)]
    pub args: Vec<String>,
    pub restart_policy: String,
    pub restart_count: u32,
    pub max_restarts: u32,
    #[serde(default)]
    pub started_at_ms: Option<u64>,
    #[serde(default)]
    pub exited_at_ms: Option<u64>,
    #[serde(default)]
    pub exit_code: Option<i32>,
    #[serde(default)]
    pub signal: Option<i32>,
    pub uptime_ms: u64,
    pub log_file: String,
}

#[derive(Debug, Deserialize, Clone)]
pub struct ExternalAgentDetail {
    #[serde(flatten)]
    pub summary: ExternalAgentSummary,
    #[serde(default)]
    pub recent_log_lines: Vec<String>,
}

#[derive(Debug, Deserialize, Clone)]
pub struct ExternalHaltResponse {
    pub halted: bool,
}

#[derive(Debug, Deserialize, Clone)]
pub struct ExternalKillAllResponse {
    pub killed_count: usize,
}

#[derive(Debug, Deserialize, Clone)]
pub struct PingResponse {
    pub alive: bool,
    pub version: String,
    pub uptime_ms: u64,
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
            if e.is_connect() {
                ClientError::ConnectionRefused
            } else if e.is_timeout() {
                ClientError::Timeout
            } else {
                ClientError::HttpError(0, e.to_string())
            }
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
        resp.json()
            .map_err(|e| ClientError::ParseError(e.to_string()))
    }

    pub fn metrics(&self) -> Result<MetricsResponse, ClientError> {
        let resp = self.get("/metrics")?;
        resp.json()
            .map_err(|e| ClientError::ParseError(e.to_string()))
    }

    pub fn journal_verify(&self) -> Result<VerifyResponse, ClientError> {
        let resp = self.get("/journal/verify")?;
        resp.json()
            .map_err(|e| ClientError::ParseError(e.to_string()))
    }

    pub fn approvals(&self) -> Result<Vec<ApprovalInfo>, ClientError> {
        let resp = self.get("/approvals")?;
        resp.json()
            .map_err(|e| ClientError::ParseError(e.to_string()))
    }

    fn post_json<B: Serialize, R: for<'de> Deserialize<'de>>(
        &self,
        path: &str,
        body: &B,
    ) -> Result<R, ClientError> {
        let url = format!("{}{path}", self.base_url);
        let mut req = self.client.post(&url).json(body);
        if let Some(ref token) = self.token {
            req = req.bearer_auth(token);
        }
        let resp = req.send().map_err(|e| {
            if e.is_connect() {
                ClientError::ConnectionRefused
            } else if e.is_timeout() {
                ClientError::Timeout
            } else {
                ClientError::HttpError(0, e.to_string())
            }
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
        resp.json()
            .map_err(|e| ClientError::ParseError(e.to_string()))
    }

    fn post_empty<R: for<'de> Deserialize<'de>>(&self, path: &str) -> Result<R, ClientError> {
        let url = format!("{}{path}", self.base_url);
        let mut req = self.client.post(&url);
        if let Some(ref token) = self.token {
            req = req.bearer_auth(token);
        }
        let resp = req.send().map_err(|e| {
            if e.is_connect() {
                ClientError::ConnectionRefused
            } else if e.is_timeout() {
                ClientError::Timeout
            } else {
                ClientError::HttpError(0, e.to_string())
            }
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
        resp.json()
            .map_err(|e| ClientError::ParseError(e.to_string()))
    }

    // ---- External agent methods (Phase 1 of Agent VM) ----

    pub fn ping(&self) -> Result<PingResponse, ClientError> {
        let resp = self.get("/ping")?;
        resp.json()
            .map_err(|e| ClientError::ParseError(e.to_string()))
    }

    pub fn spawn_external(
        &self,
        req: &ExternalSpawnRequest,
    ) -> Result<ExternalSpawnResponse, ClientError> {
        self.post_json("/agents/external", req)
    }

    pub fn list_external(&self) -> Result<Vec<ExternalAgentSummary>, ClientError> {
        let resp = self.get("/agents/external")?;
        resp.json()
            .map_err(|e| ClientError::ParseError(e.to_string()))
    }

    pub fn get_external(&self, name: &str) -> Result<ExternalAgentDetail, ClientError> {
        let path = format!("/agents/external/{name}");
        let resp = self.get(&path)?;
        resp.json()
            .map_err(|e| ClientError::ParseError(e.to_string()))
    }

    pub fn halt_external(&self, name: &str) -> Result<ExternalHaltResponse, ClientError> {
        let path = format!("/agents/external/{name}/halt");
        self.post_empty(&path)
    }

    pub fn kill_all_external(&self) -> Result<ExternalKillAllResponse, ClientError> {
        self.post_empty("/agents/external/kill")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // ---- TDD: Unit tests for DaemonClient construction ----

    #[test]
    fn test_client_new_prepends_http() {
        let client = DaemonClient::new("127.0.0.1:9090", None);
        assert_eq!(client.base_url, "http://127.0.0.1:9090");
    }

    #[test]
    fn test_client_new_with_token() {
        let client = DaemonClient::new("localhost:8080", Some("secret".into()));
        assert_eq!(client.base_url, "http://localhost:8080");
        // token is private; we verify construction succeeds and base_url is correct
    }

    #[test]
    fn test_client_new_with_none_token() {
        let client = DaemonClient::new("0.0.0.0:3000", None);
        assert_eq!(client.base_url, "http://0.0.0.0:3000");
    }

    // ---- TDD: Unit tests for ClientError Display ----

    #[test]
    fn test_client_error_display_connection_refused() {
        assert_eq!(
            format!("{}", ClientError::ConnectionRefused),
            "connection refused \u{2014} is the daemon running?"
        );
    }

    #[test]
    fn test_client_error_display_timeout() {
        assert_eq!(format!("{}", ClientError::Timeout), "request timed out");
    }

    #[test]
    fn test_client_error_display_auth_required() {
        assert_eq!(
            format!("{}", ClientError::AuthRequired),
            "authentication required \u{2014} use --token"
        );
    }

    #[test]
    fn test_client_error_display_http_error() {
        let err = ClientError::HttpError(404, "not found".into());
        assert_eq!(format!("{err}"), "HTTP 404: not found");
    }

    #[test]
    fn test_client_error_display_parse_error() {
        let err = ClientError::ParseError("invalid json".into());
        assert_eq!(format!("{err}"), "parse error: invalid json");
    }

    // ---- TDD: Unit tests for metric() helper ----

    #[test]
    fn test_metric_helper_returns_zero_for_missing() {
        let metrics: MetricsResponse = HashMap::new();
        assert_eq!(metric(&metrics, "nonexistent"), 0);
    }

    #[test]
    fn test_metric_helper_returns_value() {
        let mut metrics: MetricsResponse = HashMap::new();
        metrics.insert("effects.dispatched".into(), 42);
        assert_eq!(metric(&metrics, "effects.dispatched"), 42);
    }

    #[test]
    fn test_metric_helper_negative_value() {
        let mut metrics: MetricsResponse = HashMap::new();
        metrics.insert("some.counter".into(), -5);
        assert_eq!(metric(&metrics, "some.counter"), -5);
    }

    #[test]
    fn test_metric_helper_zero_value() {
        let mut metrics: MetricsResponse = HashMap::new();
        metrics.insert("zero.counter".into(), 0);
        assert_eq!(metric(&metrics, "zero.counter"), 0);
    }

    // ---- TDD: Deserialization tests for response types ----

    #[test]
    fn test_process_info_deserialize() {
        let json = r#"{"pid": 1, "name": "worker-1", "state": "running"}"#;
        let info: ProcessInfo = serde_json::from_str(json).unwrap();
        assert_eq!(info.pid, 1);
        assert_eq!(info.name, Some("worker-1".into()));
        assert_eq!(info.state, "running");
    }

    #[test]
    fn test_process_info_deserialize_null_name() {
        let json = r#"{"pid": 2, "name": null, "state": "suspended"}"#;
        let info: ProcessInfo = serde_json::from_str(json).unwrap();
        assert_eq!(info.pid, 2);
        assert_eq!(info.name, None);
        assert_eq!(info.state, "suspended");
    }

    #[test]
    fn test_verify_response_deserialize_full() {
        let json =
            r#"{"entries_checked": 100, "chain_intact": true, "error": null, "message": "ok"}"#;
        let resp: VerifyResponse = serde_json::from_str(json).unwrap();
        assert_eq!(resp.entries_checked, 100);
        assert!(resp.chain_intact);
        assert_eq!(resp.error, None);
        assert_eq!(resp.message, Some("ok".into()));
    }

    #[test]
    fn test_verify_response_deserialize_minimal() {
        let json = r#"{"entries_checked": 0, "chain_intact": false}"#;
        let resp: VerifyResponse = serde_json::from_str(json).unwrap();
        assert_eq!(resp.entries_checked, 0);
        assert!(!resp.chain_intact);
        assert_eq!(resp.error, None);
        assert_eq!(resp.message, None);
    }

    #[test]
    fn test_approval_info_deserialize() {
        let json =
            r#"{"effect_id": "eff-001", "pid": 5, "kind": "http", "description": "send email"}"#;
        let info: ApprovalInfo = serde_json::from_str(json).unwrap();
        assert_eq!(info.effect_id, "eff-001");
        assert_eq!(info.pid, 5);
        assert_eq!(info.kind, "http");
        assert_eq!(info.description, Some("send email".into()));
    }

    #[test]
    fn test_approval_info_deserialize_no_description() {
        let json = r#"{"effect_id": "eff-002", "pid": 10, "kind": "llm"}"#;
        let info: ApprovalInfo = serde_json::from_str(json).unwrap();
        assert_eq!(info.effect_id, "eff-002");
        assert_eq!(info.pid, 10);
        assert_eq!(info.kind, "llm");
        assert_eq!(info.description, None);
    }

    // ---- TDD: Connection error test (no daemon running) ----

    #[test]
    fn test_client_connection_refused_on_bad_port() {
        let client = DaemonClient::new("127.0.0.1:1", None);
        let result = client.metrics();
        assert!(result.is_err());
        match result.unwrap_err() {
            ClientError::ConnectionRefused => {} // expected
            other => panic!("expected ConnectionRefused, got: {other}"),
        }
    }
}
