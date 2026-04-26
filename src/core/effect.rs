use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use serde::{Deserialize, Serialize};

static NEXT_EFFECT_ID: AtomicU64 = AtomicU64::new(1);

/// Unique identifier for an effect.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct EffectId(u64);

impl Default for EffectId {
    fn default() -> Self {
        Self::new()
    }
}

impl EffectId {
    pub fn new() -> Self {
        Self(NEXT_EFFECT_ID.fetch_add(1, Ordering::Relaxed))
    }

    pub fn from_raw(raw: u64) -> Self {
        Self(raw)
    }

    pub fn raw(&self) -> u64 {
        self.0
    }
}

impl std::fmt::Display for EffectId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "eff-{}", self.0)
    }
}

/// What kind of side effect this is.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum EffectKind {
    LlmCall,
    Http,
    DbQuery,
    DbWrite,
    CliExec,
    SandboxExec,
    BrowserAutomation,
    PublishEvent,
    HumanApproval,
    HumanInput,
    SleepUntil,
    Spawn,
    ObjectFetch,
    ObjectPut,
    ObjectDelete,
    VectorSearch,
    Custom(String),
}

impl EffectKind {
    /// Returns a stable string identifier for this effect kind,
    /// suitable for use as a policy/config key.
    pub fn policy_key(&self) -> &str {
        match self {
            Self::LlmCall => "LlmCall",
            Self::Http => "Http",
            Self::DbQuery => "DbQuery",
            Self::DbWrite => "DbWrite",
            Self::CliExec => "CliExec",
            Self::SandboxExec => "SandboxExec",
            Self::BrowserAutomation => "BrowserAutomation",
            Self::PublishEvent => "PublishEvent",
            Self::HumanApproval => "HumanApproval",
            Self::HumanInput => "HumanInput",
            Self::SleepUntil => "SleepUntil",
            Self::Spawn => "Spawn",
            Self::ObjectFetch => "ObjectFetch",
            Self::ObjectPut => "ObjectPut",
            Self::ObjectDelete => "ObjectDelete",
            Self::VectorSearch => "VectorSearch",
            Self::Custom(_) => "Custom",
        }
    }
}

/// Backoff strategy for effect retries.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum BackoffKind {
    Fixed(u64),
    Exponential { base_ms: u64, max_ms: u64 },
    ExponentialJitter { base_ms: u64, max_ms: u64 },
}

impl BackoffKind {
    pub fn delay_ms(&self, attempt: u32) -> u64 {
        match self {
            BackoffKind::Fixed(ms) => *ms,
            BackoffKind::Exponential { base_ms, max_ms } => {
                let delay = base_ms.saturating_mul(1u64 << attempt.min(30));
                delay.min(*max_ms)
            }
            BackoffKind::ExponentialJitter { base_ms, max_ms } => {
                let base_delay = base_ms.saturating_mul(1u64 << attempt.min(30));
                let capped = base_delay.min(*max_ms);
                let jitter = (attempt as u64 * 37) % base_ms;
                capped.saturating_add(jitter).min(*max_ms)
            }
        }
    }
}

/// Retry policy for effects.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RetryPolicy {
    pub max_attempts: u32,
    pub backoff: BackoffKind,
    pub retry_on: Vec<String>,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_attempts: 3,
            backoff: BackoffKind::Exponential {
                base_ms: 500,
                max_ms: 30_000,
            },
            retry_on: Vec::new(),
        }
    }
}

/// Describes how to undo/compensate a completed effect.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CompensationSpec {
    pub undo_kind: EffectKind,
    pub undo_input: serde_json::Value,
}

/// A process emits this to request a side effect.
/// This is what gets journaled, policy-checked, and dispatched.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EffectRequest {
    pub effect_id: EffectId,
    pub kind: EffectKind,
    pub input: serde_json::Value,
    pub timeout: Duration,
    pub retry: RetryPolicy,
    pub idempotency_key: Option<String>,
    pub compensation: Option<CompensationSpec>,
}

impl EffectRequest {
    pub fn new(kind: EffectKind, input: serde_json::Value) -> Self {
        Self {
            effect_id: EffectId::new(),
            kind,
            input,
            timeout: Duration::from_secs(60),
            retry: RetryPolicy::default(),
            idempotency_key: None,
            compensation: None,
        }
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    pub fn with_idempotency_key(mut self, key: impl Into<String>) -> Self {
        self.idempotency_key = Some(key.into());
        self
    }

    pub fn with_compensation(mut self, spec: CompensationSpec) -> Self {
        self.compensation = Some(spec);
        self
    }
}

/// Status of an effect after execution.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum EffectStatus {
    Succeeded,
    Failed,
    TimedOut,
    Cancelled,
    Streaming,
    Deferred,
}

/// Lifecycle state of an in-flight effect.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum EffectState {
    /// Queued in scheduler, not yet sent to reactor.
    Pending,
    /// Sent to reactor for execution.
    Dispatched { dispatched_at_ms: u64 },
    /// Execution failed, waiting for backoff before retry.
    Retrying { attempt: u32, next_at_ms: u64 },
    /// Streaming response in progress.
    Streaming { chunks_received: u32 },
    /// Terminal state.
    Completed(EffectStatus),
}

impl EffectState {
    /// Returns true if this is a terminal state.
    pub fn is_terminal(&self) -> bool {
        matches!(self, EffectState::Completed(_))
    }
}

/// Result returned by the effect worker plane.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EffectResult {
    pub effect_id: EffectId,
    pub status: EffectStatus,
    pub output: Option<serde_json::Value>,
    pub error: Option<String>,
}

impl EffectResult {
    pub fn success(effect_id: EffectId, output: serde_json::Value) -> Self {
        Self {
            effect_id,
            status: EffectStatus::Succeeded,
            output: Some(output),
            error: None,
        }
    }

    pub fn failure(effect_id: EffectId, error: impl Into<String>) -> Self {
        Self {
            effect_id,
            status: EffectStatus::Failed,
            output: None,
            error: Some(error.into()),
        }
    }

    pub fn streaming(effect_id: EffectId, delta: serde_json::Value) -> Self {
        Self {
            effect_id,
            status: EffectStatus::Streaming,
            output: Some(delta),
            error: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_effect_id_unique() {
        let a = EffectId::new();
        let b = EffectId::new();
        assert_ne!(a, b);
    }

    #[test]
    fn test_effect_request_builder() {
        let req = EffectRequest::new(EffectKind::LlmCall, serde_json::json!({"prompt": "hello"}))
            .with_timeout(Duration::from_secs(30))
            .with_idempotency_key("call-123");

        assert_eq!(req.kind, EffectKind::LlmCall);
        assert_eq!(req.timeout, Duration::from_secs(30));
        assert_eq!(req.idempotency_key.as_deref(), Some("call-123"));
        assert_eq!(req.retry.max_attempts, 3);
    }

    #[test]
    fn test_effect_result_success() {
        let id = EffectId::new();
        let result = EffectResult::success(id, serde_json::json!("ok"));
        assert_eq!(result.status, EffectStatus::Succeeded);
        assert!(result.output.is_some());
        assert!(result.error.is_none());
    }

    #[test]
    fn test_effect_result_failure() {
        let id = EffectId::new();
        let result = EffectResult::failure(id, "network error");
        assert_eq!(result.status, EffectStatus::Failed);
        assert!(result.output.is_none());
        assert_eq!(result.error.as_deref(), Some("network error"));
    }

    #[test]
    fn test_effect_request_serializable() {
        let req = EffectRequest::new(
            EffectKind::Http,
            serde_json::json!({"url": "https://api.example.com"}),
        );
        let json = serde_json::to_string(&req).unwrap();
        let deserialized: EffectRequest = serde_json::from_str(&json).unwrap();
        assert_eq!(deserialized.kind, EffectKind::Http);
    }

    #[test]
    fn test_effect_kind_custom() {
        let kind = EffectKind::Custom("my-tool".into());
        assert_eq!(kind, EffectKind::Custom("my-tool".into()));
    }

    #[test]
    fn test_backoff_fixed() {
        let b = BackoffKind::Fixed(1000);
        assert_eq!(b.delay_ms(0), 1000);
        assert_eq!(b.delay_ms(5), 1000);
    }

    #[test]
    fn test_backoff_exponential() {
        let b = BackoffKind::Exponential {
            base_ms: 100,
            max_ms: 5000,
        };
        assert_eq!(b.delay_ms(0), 100);
        assert_eq!(b.delay_ms(1), 200);
        assert_eq!(b.delay_ms(2), 400);
        assert_eq!(b.delay_ms(10), 5000);
    }

    #[test]
    fn test_backoff_exponential_jitter() {
        let b = BackoffKind::ExponentialJitter {
            base_ms: 100,
            max_ms: 5000,
        };
        let d0 = b.delay_ms(0);
        let d1 = b.delay_ms(1);
        assert!(d0 >= 100);
        assert!(d1 >= 200);
    }

    #[test]
    fn test_retry_policy_default() {
        let p = RetryPolicy::default();
        assert_eq!(p.max_attempts, 3);
        assert!(p.retry_on.is_empty());
    }

    #[test]
    fn test_effect_result_streaming() {
        let id = EffectId::new();
        let result = EffectResult::streaming(id, serde_json::json!({"delta": "hello"}));
        assert_eq!(result.status, EffectStatus::Streaming);
        assert!(result.output.is_some());
    }

    #[test]
    fn test_effect_state_pending_default() {
        let s = EffectState::Pending;
        assert!(!s.is_terminal());
    }

    #[test]
    fn test_effect_state_dispatched() {
        let s = EffectState::Dispatched {
            dispatched_at_ms: 1000,
        };
        assert!(!s.is_terminal());
    }

    #[test]
    fn test_effect_state_retrying() {
        let s = EffectState::Retrying {
            attempt: 2,
            next_at_ms: 5000,
        };
        assert!(!s.is_terminal());
    }

    #[test]
    fn test_effect_state_streaming() {
        let s = EffectState::Streaming { chunks_received: 3 };
        assert!(!s.is_terminal());
    }

    #[test]
    fn test_effect_state_completed_is_terminal() {
        let s = EffectState::Completed(EffectStatus::Succeeded);
        assert!(s.is_terminal());
        let s2 = EffectState::Completed(EffectStatus::Failed);
        assert!(s2.is_terminal());
    }

    #[test]
    fn test_effect_state_serializable() {
        let s = EffectState::Retrying {
            attempt: 1,
            next_at_ms: 2000,
        };
        let json = serde_json::to_string(&s).unwrap();
        let deser: EffectState = serde_json::from_str(&json).unwrap();
        assert_eq!(deser, s);
    }

    #[test]
    fn test_policy_key_stable_strings() {
        assert_eq!(EffectKind::LlmCall.policy_key(), "LlmCall");
        assert_eq!(EffectKind::Http.policy_key(), "Http");
        assert_eq!(EffectKind::DbQuery.policy_key(), "DbQuery");
        assert_eq!(EffectKind::DbWrite.policy_key(), "DbWrite");
        assert_eq!(EffectKind::CliExec.policy_key(), "CliExec");
        assert_eq!(EffectKind::SandboxExec.policy_key(), "SandboxExec");
        assert_eq!(
            EffectKind::BrowserAutomation.policy_key(),
            "BrowserAutomation"
        );
        assert_eq!(EffectKind::PublishEvent.policy_key(), "PublishEvent");
        assert_eq!(EffectKind::HumanApproval.policy_key(), "HumanApproval");
        assert_eq!(EffectKind::HumanInput.policy_key(), "HumanInput");
        assert_eq!(EffectKind::SleepUntil.policy_key(), "SleepUntil");
        assert_eq!(EffectKind::Spawn.policy_key(), "Spawn");
        assert_eq!(EffectKind::ObjectFetch.policy_key(), "ObjectFetch");
        assert_eq!(EffectKind::ObjectPut.policy_key(), "ObjectPut");
        assert_eq!(EffectKind::ObjectDelete.policy_key(), "ObjectDelete");
        assert_eq!(EffectKind::VectorSearch.policy_key(), "VectorSearch");
        assert_eq!(EffectKind::Custom("anything".into()).policy_key(), "Custom");
    }

    #[test]
    fn test_effect_request_with_compensation() {
        let req = EffectRequest::new(
            EffectKind::Http,
            serde_json::json!({
              "url": "https://api.example.com/charge"
            }),
        )
        .with_compensation(CompensationSpec {
            undo_kind: EffectKind::Http,
            undo_input: serde_json::json!({
              "url": "https://api.example.com/refund"
            }),
        });
        assert!(req.compensation.is_some());
    }
}
