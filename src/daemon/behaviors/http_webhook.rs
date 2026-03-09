use std::collections::HashMap;

use crate::core::behavior::{BehaviorMeta, StepBehavior};
use crate::core::effect::EffectKind;
use crate::core::effect::EffectRequest;
use crate::core::message::{Envelope, EnvelopePayload, Payload};
use crate::core::step_result::StepResult;
use crate::core::turn_context::TurnContext;
use crate::error::Reason;

/// HTTP webhook behavior — forwards incoming text messages
/// to an HTTP endpoint as fire-and-forget requests.
///
/// On receiving a user text message, builds an Http effect
/// request containing the URL, method, headers, and the
/// message text as the body, then suspends.
///
/// On receiving an effect result (any status), returns
/// Continue — the webhook is fire-and-forget.
pub struct HttpWebhookAgent {
    name: String,
    url: String,
    method: String,
    headers: HashMap<String, String>,
    pending_reply_to: Option<crate::pid::Pid>,
}

impl HttpWebhookAgent {
    pub fn new(name: impl Into<String>, url: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            url: url.into(),
            method: "POST".to_string(),
            headers: HashMap::new(),
            pending_reply_to: None,
        }
    }

    pub fn with_method(mut self, method: impl Into<String>) -> Self {
        self.method = method.into();
        self
    }

    pub fn with_headers(mut self, headers: HashMap<String, String>) -> Self {
        self.headers = headers;
        self
    }

    /// Build the effect request input payload for an HTTP call.
    fn build_http_input(&self, body: &str) -> serde_json::Value {
        let mut input = serde_json::json!({
          "url": self.url,
          "method": self.method,
          "body": body,
        });

        if !self.headers.is_empty() {
            input["headers"] = serde_json::json!(self.headers);
        }

        input
    }
}

impl StepBehavior for HttpWebhookAgent {
    fn init(&mut self, _checkpoint: Option<Vec<u8>>) -> StepResult {
        StepResult::Continue
    }

    fn handle(&mut self, msg: Envelope, _ctx: &mut TurnContext) -> StepResult {
        match &msg.payload {
            // User text message -> build HTTP request and suspend
            EnvelopePayload::User(Payload::Text(text)) => {
                self.pending_reply_to = msg.from;
                let input = self.build_http_input(text);
                let req = EffectRequest::new(EffectKind::Http, input);
                StepResult::Suspend(req)
            }

            // Effect result -> forward result to the caller when present
            EnvelopePayload::Effect(result) => {
                if let Some(reply_to) = self.pending_reply_to.take() {
                    let content = result
                        .output
                        .as_ref()
                        .map(|output| output.to_string())
                        .unwrap_or_else(|| "null".to_string());
                    _ctx.send_text(reply_to, content);
                }
                StepResult::Continue
            }

            // Other payload types -> ignore
            _ => StepResult::Continue,
        }
    }

    fn terminate(&mut self, _reason: &Reason) {}

    fn snapshot(&self) -> Option<Vec<u8>> {
        self.pending_reply_to.map(|pid| {
            serde_json::to_vec(&serde_json::json!({
              "pending_reply_to": pid.raw(),
            }))
            .expect("webhook snapshot should serialize")
        })
    }

    fn restore(&mut self, state: &[u8]) -> Result<(), String> {
        let value: serde_json::Value =
            serde_json::from_slice(state).map_err(|e| format!("JSON parse error: {e}"))?;
        self.pending_reply_to = value
            .get("pending_reply_to")
            .and_then(|v| v.as_u64())
            .map(crate::pid::Pid::from_raw);
        Ok(())
    }

    fn meta(&self) -> Option<BehaviorMeta> {
        Some(BehaviorMeta {
            module: format!("http_webhook:{}", self.name),
            version: "1.0.0".to_string(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::effect::{EffectId, EffectKind, EffectResult};
    use crate::pid::Pid;

    fn make_webhook() -> HttpWebhookAgent {
        HttpWebhookAgent::new(
            "slack_notifier",
            "https://hooks.slack.com/services/T00/B00/xxx",
        )
    }

    #[test]
    fn test_webhook_requests_http_effect() {
        let mut webhook = make_webhook();
        webhook.init(None);

        let pid = Pid::from_raw(1);
        let mut ctx = TurnContext::new(pid);
        let msg = Envelope::text(pid, "deploy completed");

        let result = webhook.handle(msg, &mut ctx);
        assert!(
            matches!(
              result,
              StepResult::Suspend(ref req)
                if req.kind == EffectKind::Http
            ),
            "expected Suspend with Http effect"
        );

        // Verify the effect request input structure
        if let StepResult::Suspend(req) = result {
            assert_eq!(req.kind, EffectKind::Http);
            let input = &req.input;
            assert_eq!(input["url"], "https://hooks.slack.com/services/T00/B00/xxx");
            assert_eq!(input["method"], "POST");
            assert_eq!(input["body"], "deploy completed");
            // No custom headers set, so headers should be absent
            assert!(input.get("headers").is_none());
        }
    }

    #[test]
    fn test_webhook_custom_method_and_headers() {
        let mut headers = HashMap::new();
        headers.insert("Authorization".to_string(), "Bearer tok_123".to_string());
        headers.insert("Content-Type".to_string(), "application/json".to_string());

        let mut webhook = HttpWebhookAgent::new("api_notify", "https://api.example.com/webhooks")
            .with_method("PUT")
            .with_headers(headers);

        webhook.init(None);

        let pid = Pid::from_raw(1);
        let mut ctx = TurnContext::new(pid);
        let msg = Envelope::text(pid, r#"{"event":"deploy"}"#);

        let result = webhook.handle(msg, &mut ctx);

        if let StepResult::Suspend(req) = result {
            assert_eq!(req.kind, EffectKind::Http);
            let input = &req.input;
            assert_eq!(input["url"], "https://api.example.com/webhooks");
            assert_eq!(input["method"], "PUT");
            assert_eq!(input["body"], r#"{"event":"deploy"}"#);

            // Verify headers are present
            let hdrs = input.get("headers").unwrap();
            assert_eq!(hdrs["Authorization"], "Bearer tok_123");
            assert_eq!(hdrs["Content-Type"], "application/json");
        } else {
            panic!("expected Suspend with Http effect, got {:?}", result);
        }
    }

    #[test]
    fn test_webhook_effect_result_continues() {
        let mut webhook = make_webhook();
        webhook.init(None);

        let pid = Pid::from_raw(1);
        let mut ctx = TurnContext::new(pid);

        // Simulate an effect result coming back
        let effect_result =
            EffectResult::success(EffectId::new(), serde_json::json!({"status": 200}));
        let msg = Envelope::effect_result(pid, effect_result);
        let result = webhook.handle(msg, &mut ctx);

        assert!(
            matches!(result, StepResult::Continue),
            "expected Continue on effect result (fire-and-forget)"
        );
    }

    #[test]
    fn test_webhook_meta() {
        let webhook = make_webhook();
        let meta = webhook.meta().unwrap();
        assert_eq!(meta.module, "http_webhook:slack_notifier");
        assert_eq!(meta.version, "1.0.0");
    }

    #[test]
    fn test_webhook_snapshot_is_none() {
        let webhook = make_webhook();
        assert!(
            webhook.snapshot().is_none(),
            "idle webhook should return None for snapshot"
        );
    }

    #[test]
    fn test_webhook_init_returns_continue() {
        let mut webhook = make_webhook();
        let result = webhook.init(None);
        assert!(matches!(result, StepResult::Continue));
    }
}
