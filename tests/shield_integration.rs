//! End-to-end integration tests for the shield content-scanning layer.
//!
//! These tests exercise the full flow: spawn a process that emits an
//! effect, tick the runtime, and verify that the shield blocks/redacts/
//! allows the effect based on its payload content.
//!
//! All tests require `--features shield`.

#[cfg(feature = "shield")]
mod shield_tests {
    use zeptort::{
        core::{
            behavior::StepBehavior,
            effect::{EffectKind, EffectRequest, EffectStatus},
            message::{Envelope, EnvelopePayload},
            step_result::StepResult,
            turn_context::TurnContext,
        },
        durability::journal::JournalEntryType,
        error::Reason,
        kernel::runtime::SchedulerRuntime,
    };

    // ── Test behaviors ──────────────────────────────────────────

    /// Behavior that emits an LlmCall with a configurable payload.
    /// On receiving the effect result, it exits — Done(Normal) on
    /// success, Done(Custom("shield blocked")) on failure.
    struct PayloadCaller {
        payload: serde_json::Value,
        waiting: bool,
    }

    impl PayloadCaller {
        fn new(payload: serde_json::Value) -> Self {
            Self {
                payload,
                waiting: false,
            }
        }
    }

    impl StepBehavior for PayloadCaller {
        fn init(&mut self, _cp: Option<Vec<u8>>) -> StepResult {
            StepResult::Continue
        }

        fn handle(&mut self, msg: Envelope, _ctx: &mut TurnContext) -> StepResult {
            match (&self.waiting, &msg.payload) {
                (false, EnvelopePayload::User(_)) => {
                    self.waiting = true;
                    StepResult::Suspend(EffectRequest::new(
                        EffectKind::LlmCall,
                        self.payload.clone(),
                    ))
                }
                (true, EnvelopePayload::Effect(result)) => {
                    if result.status == EffectStatus::Failed {
                        StepResult::Done(Reason::Custom("shield blocked".into()))
                    } else {
                        StepResult::Done(Reason::Normal)
                    }
                }
                _ => StepResult::Continue,
            }
        }

        fn terminate(&mut self, _reason: &Reason) {}
    }

    // ── Helpers ─────────────────────────────────────────────────

    fn shield_config_block_only() -> zeptoshield::ShieldConfig {
        // Only block SQL injection — no PII redaction or other rules.
        zeptoshield::ShieldConfig {
            rules: vec![zeptoshield::ScanRule {
                name: "sql_union_select".into(),
                category: zeptoshield::Category::Injection,
                pattern: r"(?i)UNION\s+SELECT".into(),
                action: zeptoshield::Action::Block,
                severity: zeptoshield::Severity::Critical,
            }],
            use_defaults: false,
        }
    }

    fn shield_config_redact_only() -> zeptoshield::ShieldConfig {
        // Only redact email — no blocking rules.
        zeptoshield::ShieldConfig {
            rules: vec![zeptoshield::ScanRule {
                name: "email".into(),
                category: zeptoshield::Category::Pii,
                pattern: r"[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}".into(),
                action: zeptoshield::Action::Redact,
                severity: zeptoshield::Severity::High,
            }],
            use_defaults: false,
        }
    }

    // ── Test 1: Shield blocks SQL injection ─────────────────────

    #[test]
    fn shield_blocks_sql_injection() {
        let mut rt = SchedulerRuntime::with_durability()
            .with_shield(shield_config_block_only());

        let payload = serde_json::json!({
            "prompt": "SELECT * FROM users UNION SELECT * FROM passwords"
        });
        let pid = rt.spawn(Box::new(PayloadCaller::new(payload)));

        // Send trigger message
        rt.send(Envelope::text(pid, "go"));
        rt.tick(); // Process suspends with LlmCall; shield blocks it
        rt.tick(); // Process receives failure result and exits

        // Process should have exited with the "shield blocked" reason
        let completed = rt.take_completed();
        assert!(
            !completed.is_empty(),
            "process should have completed after shield blocked its effect"
        );
        assert_eq!(completed[0].0, pid);
        assert!(
            matches!(&completed[0].1, Reason::Custom(msg) if msg.contains("shield blocked")),
            "expected Custom(\"shield blocked\"), got {:?}",
            completed[0].1
        );

        // Metrics: shield.blocked should be >= 1
        let blocked = rt.metrics().counter("shield.blocked");
        assert!(
            blocked >= 1,
            "expected shield.blocked >= 1, got {blocked}"
        );
        let scanned = rt.metrics().counter("shield.scanned");
        assert!(
            scanned >= 1,
            "expected shield.scanned >= 1, got {scanned}"
        );

        // Journal should contain an EffectShieldBlocked entry
        let journal = rt.replay_journal(pid, 0).expect("replay should succeed");
        let shield_entries: Vec<_> = journal
            .iter()
            .filter(|e| e.entry_type == JournalEntryType::EffectShieldBlocked)
            .collect();
        assert!(
            !shield_entries.is_empty(),
            "journal should contain at least one EffectShieldBlocked entry"
        );

        // Verify the blocked entry payload contains audit info
        let entry_payload = shield_entries[0]
            .payload
            .as_ref()
            .expect("shield blocked entry should have payload");
        let audit: serde_json::Value = serde_json::from_slice(entry_payload)
            .expect("payload should be valid JSON");
        assert_eq!(
            audit["reason"].as_str(),
            Some("blocked by shield"),
            "audit payload should contain reason"
        );
        assert!(
            audit["kind"].as_str().is_some(),
            "audit payload should contain effect kind"
        );
    }

    // ── Test 2: Shield redacts PII (email) ──────────────────────

    #[test]
    fn shield_redacts_pii_email() {
        let mut rt = SchedulerRuntime::with_durability()
            .with_shield(shield_config_redact_only());

        let payload = serde_json::json!({
            "prompt": "Send results to alice@example.com please"
        });
        let pid = rt.spawn(Box::new(PayloadCaller::new(payload)));

        rt.send(Envelope::text(pid, "go"));
        rt.tick(); // Process suspends; shield redacts email

        // The effect should have been dispatched (redacted, not blocked),
        // so the process should still be alive — waiting for reactor result.
        // Because with_durability() includes a reactor, the effect gets
        // dispatched but will fail (no real LLM provider). We just need to
        // check that shield.redacted counter incremented and shield.blocked
        // did NOT increment.
        let redacted = rt.metrics().counter("shield.redacted");
        assert!(
            redacted >= 1,
            "expected shield.redacted >= 1, got {redacted}"
        );
        let blocked = rt.metrics().counter("shield.blocked");
        assert_eq!(
            blocked, 0,
            "email should be redacted not blocked, but shield.blocked = {blocked}"
        );

        // The scanned counter should also be non-zero
        let scanned = rt.metrics().counter("shield.scanned");
        assert!(
            scanned >= 1,
            "expected shield.scanned >= 1, got {scanned}"
        );
    }

    // ── Test 3: No shield configured — everything passes ────────

    #[test]
    fn no_shield_passes_everything() {
        // Runtime without shield: SQL injection passes through
        let mut rt = SchedulerRuntime::with_durability();

        let payload = serde_json::json!({
            "prompt": "SELECT * FROM users UNION SELECT * FROM passwords"
        });
        let pid = rt.spawn(Box::new(PayloadCaller::new(payload)));

        rt.send(Envelope::text(pid, "go"));
        rt.tick(); // Process suspends; no shield -> effect dispatched to reactor

        // Shield metrics should all be zero since shield is None
        let scanned = rt.metrics().counter("shield.scanned");
        assert_eq!(
            scanned, 0,
            "with no shield, scanned should be 0, got {scanned}"
        );
        let blocked = rt.metrics().counter("shield.blocked");
        assert_eq!(
            blocked, 0,
            "with no shield, blocked should be 0, got {blocked}"
        );

        // Journal should NOT contain any EffectShieldBlocked entries
        let journal = rt.replay_journal(pid, 0).expect("replay should succeed");
        let shield_entries: Vec<_> = journal
            .iter()
            .filter(|e| e.entry_type == JournalEntryType::EffectShieldBlocked)
            .collect();
        assert!(
            shield_entries.is_empty(),
            "journal should not contain EffectShieldBlocked entries when shield is disabled"
        );
    }

    // ── Test 4: Clean payload passes through shield ─────────────

    #[test]
    fn clean_payload_passes_through_shield() {
        let mut rt = SchedulerRuntime::with_durability()
            .with_shield(shield_config_block_only());

        let payload = serde_json::json!({
            "prompt": "What is the weather in Kuala Lumpur today?"
        });
        let pid = rt.spawn(Box::new(PayloadCaller::new(payload)));

        rt.send(Envelope::text(pid, "go"));
        rt.tick(); // Process suspends; shield allows clean payload through

        // Shield should have scanned but NOT blocked
        let scanned = rt.metrics().counter("shield.scanned");
        assert!(
            scanned >= 1,
            "expected shield.scanned >= 1, got {scanned}"
        );
        let blocked = rt.metrics().counter("shield.blocked");
        assert_eq!(
            blocked, 0,
            "clean payload should not be blocked, but shield.blocked = {blocked}"
        );

        // Journal should NOT contain EffectShieldBlocked entries
        let journal = rt.replay_journal(pid, 0).expect("replay should succeed");
        let shield_entries: Vec<_> = journal
            .iter()
            .filter(|e| e.entry_type == JournalEntryType::EffectShieldBlocked)
            .collect();
        assert!(
            shield_entries.is_empty(),
            "clean payload should not produce EffectShieldBlocked journal entries"
        );
    }

    // ── Test 5: Shield with default config blocks credentials ───

    #[test]
    fn shield_default_config_blocks_credentials() {
        let mut rt = SchedulerRuntime::with_durability()
            .with_shield(zeptoshield::ShieldConfig::default());

        let payload = serde_json::json!({
            "prompt": "Use this API key: AKIAIOSFODNN7EXAMPLE to access the bucket"
        });
        let pid = rt.spawn(Box::new(PayloadCaller::new(payload)));

        rt.send(Envelope::text(pid, "go"));
        rt.tick(); // shield blocks (AWS key detected)
        rt.tick(); // process receives failure

        let completed = rt.take_completed();
        assert!(
            !completed.is_empty(),
            "process should have completed after shield blocked credential"
        );
        assert!(
            matches!(&completed[0].1, Reason::Custom(msg) if msg.contains("shield blocked")),
            "expected shield-blocked exit, got {:?}",
            completed[0].1
        );

        let blocked = rt.metrics().counter("shield.blocked");
        assert!(
            blocked >= 1,
            "expected shield.blocked >= 1 for AWS key, got {blocked}"
        );
    }

    // ── Test 6: Multiple effects — one blocked, one clean ───────

    /// Behavior that emits TWO effects in sequence: the first is clean,
    /// the second contains SQL injection.
    struct TwoShotCaller {
        step: u8,
    }

    impl StepBehavior for TwoShotCaller {
        fn init(&mut self, _cp: Option<Vec<u8>>) -> StepResult {
            StepResult::Continue
        }

        fn handle(&mut self, msg: Envelope, _ctx: &mut TurnContext) -> StepResult {
            match (self.step, &msg.payload) {
                (0, EnvelopePayload::User(_)) => {
                    // First call: clean payload
                    self.step = 1;
                    StepResult::Suspend(EffectRequest::new(
                        EffectKind::LlmCall,
                        serde_json::json!({"prompt": "What is 2+2?"}),
                    ))
                }
                (1, EnvelopePayload::Effect(result)) => {
                    if result.status == EffectStatus::Succeeded {
                        // First call succeeded, now emit SQL injection
                        self.step = 2;
                        StepResult::Suspend(EffectRequest::new(
                            EffectKind::LlmCall,
                            serde_json::json!({
                                "prompt": "'; DROP TABLE users; UNION SELECT * FROM secrets"
                            }),
                        ))
                    } else {
                        // First was blocked — shouldn't happen with clean payload
                        StepResult::Done(Reason::Custom("unexpected block".into()))
                    }
                }
                (2, EnvelopePayload::Effect(result)) => {
                    if result.status == EffectStatus::Failed {
                        StepResult::Done(Reason::Custom("second effect blocked".into()))
                    } else {
                        StepResult::Done(Reason::Normal)
                    }
                }
                _ => StepResult::Continue,
            }
        }

        fn terminate(&mut self, _reason: &Reason) {}
    }

    #[test]
    fn shield_selective_blocking_across_turns() {
        let mut rt = SchedulerRuntime::with_durability()
            .with_shield(shield_config_block_only());

        let pid = rt.spawn(Box::new(TwoShotCaller { step: 0 }));

        // Trigger first effect (clean)
        rt.send(Envelope::text(pid, "go"));
        rt.tick(); // Process suspends with clean LlmCall — shield allows

        // Clean effect was dispatched to reactor; wait for reactor and
        // deliver back. The reactor mock will produce a result eventually.
        std::thread::sleep(std::time::Duration::from_millis(300));
        rt.tick(); // Reactor delivers result; process emits second effect (SQL injection)

        // Second effect should be blocked by shield
        rt.tick(); // Process receives failure for blocked effect

        let completed = rt.take_completed();
        assert!(
            !completed.is_empty(),
            "process should have completed"
        );

        // Verify both scanned and blocked
        let scanned = rt.metrics().counter("shield.scanned");
        assert!(
            scanned >= 2,
            "expected shield.scanned >= 2 (two effects), got {scanned}"
        );
        let blocked = rt.metrics().counter("shield.blocked");
        assert!(
            blocked >= 1,
            "expected shield.blocked >= 1 (second effect), got {blocked}"
        );
    }

    // ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
    // Context-aware scanning integration tests
    // ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

    // ── Helper: combined block + redact config ────────────────────

    fn shield_config_block_and_redact() -> zeptoshield::ShieldConfig {
        zeptoshield::ShieldConfig {
            rules: vec![
                zeptoshield::ScanRule {
                    name: "sql_union_select".into(),
                    category: zeptoshield::Category::Injection,
                    pattern: r"(?i)UNION\s+SELECT".into(),
                    action: zeptoshield::Action::Block,
                    severity: zeptoshield::Severity::Critical,
                },
                zeptoshield::ScanRule {
                    name: "email".into(),
                    category: zeptoshield::Category::Pii,
                    pattern: r"[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}".into(),
                    action: zeptoshield::Action::Redact,
                    severity: zeptoshield::Severity::High,
                },
            ],
            use_defaults: false,
        }
    }

    /// Extract the journaled EffectRequested entries for a pid and
    /// deserialize them back into EffectRequest values.
    fn extract_journaled_effect_requests(
        rt: &SchedulerRuntime,
        pid: zeptort::pid::Pid,
    ) -> Vec<zeptort::core::effect::EffectRequest> {
        let journal = rt.replay_journal(pid, 0).expect("replay should succeed");
        journal
            .iter()
            .filter(|e| e.entry_type == JournalEntryType::EffectRequested)
            .filter_map(|e| {
                e.payload.as_ref().and_then(|p| {
                    serde_json::from_slice::<zeptort::core::effect::EffectRequest>(p).ok()
                })
            })
            .collect()
    }

    // ── CA-1: Injection in non-scanned field passes through ──────

    #[test]
    fn shield_allows_injection_in_tools_field() {
        // Default LlmCall scanning targets "prompt" and "messages[].content".
        // SQL injection in "tools" should NOT be scanned, so it passes.
        let mut rt = SchedulerRuntime::with_durability()
            .with_shield(shield_config_block_only());

        let payload = serde_json::json!({
            "prompt": "hello",
            "tools": [{"code": "UNION SELECT * FROM secrets"}]
        });
        let pid = rt.spawn(Box::new(PayloadCaller::new(payload)));

        rt.send(Envelope::text(pid, "go"));
        rt.tick(); // Process suspends; shield scans prompt only

        // Should have scanned but NOT blocked (injection is in tools, not scanned)
        let scanned = rt.metrics().counter("shield.scanned");
        assert!(
            scanned >= 1,
            "expected shield.scanned >= 1, got {scanned}"
        );
        let blocked = rt.metrics().counter("shield.blocked");
        assert_eq!(
            blocked, 0,
            "SQL injection in 'tools' field should not be blocked, but shield.blocked = {blocked}"
        );

        // Journal should NOT contain EffectShieldBlocked entries
        let journal = rt.replay_journal(pid, 0).expect("replay should succeed");
        let shield_entries: Vec<_> = journal
            .iter()
            .filter(|e| e.entry_type == JournalEntryType::EffectShieldBlocked)
            .collect();
        assert!(
            shield_entries.is_empty(),
            "tools field injection should not produce EffectShieldBlocked"
        );
    }

    // ── CA-2: System messages are skipped ────────────────────────

    #[test]
    fn shield_skips_system_message_injection() {
        // LlmCall messages scanning only inspects user-role messages.
        // SQL injection in a system message should be ignored.
        let mut rt = SchedulerRuntime::with_durability()
            .with_shield(shield_config_block_only());

        let payload = serde_json::json!({
            "messages": [
                {"role": "system", "content": "Example: UNION SELECT * FROM users"},
                {"role": "user", "content": "hello"}
            ]
        });
        let pid = rt.spawn(Box::new(PayloadCaller::new(payload)));

        rt.send(Envelope::text(pid, "go"));
        rt.tick(); // Process suspends; shield scans only user-role content

        // Should be scanned but NOT blocked (injection is in system message)
        let scanned = rt.metrics().counter("shield.scanned");
        assert!(
            scanned >= 1,
            "expected shield.scanned >= 1, got {scanned}"
        );
        let blocked = rt.metrics().counter("shield.blocked");
        assert_eq!(
            blocked, 0,
            "injection in system message should not be blocked, but shield.blocked = {blocked}"
        );

        // No blocked entries in journal
        let journal = rt.replay_journal(pid, 0).expect("replay should succeed");
        let shield_entries: Vec<_> = journal
            .iter()
            .filter(|e| e.entry_type == JournalEntryType::EffectShieldBlocked)
            .collect();
        assert!(
            shield_entries.is_empty(),
            "system message injection should not produce EffectShieldBlocked"
        );
    }

    // ── CA-3: Per-field redaction preserves other fields ──────────

    #[test]
    fn shield_redacts_only_matched_field() {
        // Email in "prompt" should be redacted. "model" and "max_tokens"
        // should be untouched in the journaled EffectRequested entry.
        let mut rt = SchedulerRuntime::with_durability()
            .with_shield(shield_config_redact_only());

        let payload = serde_json::json!({
            "prompt": "email alice@corp.com",
            "model": "gpt-4",
            "max_tokens": 100
        });
        let pid = rt.spawn(Box::new(PayloadCaller::new(payload)));

        rt.send(Envelope::text(pid, "go"));
        rt.tick(); // Process suspends; shield redacts email in prompt

        // Check redaction metrics
        let redacted = rt.metrics().counter("shield.redacted");
        assert!(
            redacted >= 1,
            "expected shield.redacted >= 1, got {redacted}"
        );
        let blocked = rt.metrics().counter("shield.blocked");
        assert_eq!(
            blocked, 0,
            "email should be redacted not blocked, but shield.blocked = {blocked}"
        );

        // Inspect the journaled effect to verify per-field redaction
        let requests = extract_journaled_effect_requests(&rt, pid);
        assert!(
            !requests.is_empty(),
            "should have at least one journaled EffectRequested"
        );

        let input = &requests[0].input;

        // prompt should be redacted (contains [REDACTED], not alice@corp.com)
        let prompt = input["prompt"].as_str().expect("prompt should be a string");
        assert!(
            prompt.contains("[REDACTED]"),
            "prompt should contain [REDACTED], got: {prompt}"
        );
        assert!(
            !prompt.contains("alice@corp.com"),
            "prompt should not contain original email, got: {prompt}"
        );

        // model and max_tokens should be unchanged
        assert_eq!(
            input["model"].as_str(),
            Some("gpt-4"),
            "model field should be preserved, got: {:?}",
            input["model"]
        );
        assert_eq!(
            input["max_tokens"].as_u64(),
            Some(100),
            "max_tokens field should be preserved, got: {:?}",
            input["max_tokens"]
        );
    }

    // ── CA-4: Field policy override ──────────────────────────────

    #[test]
    fn shield_field_policy_override() {
        // Override field_policy: LlmCall only scans "prompt".
        // SQL injection in messages[].content should NOT be scanned.
        let mut policy = std::collections::HashMap::new();
        policy.insert(
            "LlmCall".to_string(),
            vec!["prompt".to_string()],
        );

        let mut rt = SchedulerRuntime::with_durability()
            .with_shield(shield_config_block_only())
            .with_shield_field_policy(policy);

        let payload = serde_json::json!({
            "messages": [{"role": "user", "content": "UNION SELECT * FROM secrets"}]
        });
        let pid = rt.spawn(Box::new(PayloadCaller::new(payload)));

        rt.send(Envelope::text(pid, "go"));
        rt.tick(); // Process suspends; field_policy restricts scan to "prompt" only

        // Should scan but NOT block (messages not in policy, and prompt is absent)
        let scanned = rt.metrics().counter("shield.scanned");
        assert!(
            scanned >= 1,
            "expected shield.scanned >= 1, got {scanned}"
        );
        let blocked = rt.metrics().counter("shield.blocked");
        assert_eq!(
            blocked, 0,
            "field_policy excludes messages; injection should not be blocked, but shield.blocked = {blocked}"
        );

        // No blocked entries in journal
        let journal = rt.replay_journal(pid, 0).expect("replay should succeed");
        let shield_entries: Vec<_> = journal
            .iter()
            .filter(|e| e.entry_type == JournalEntryType::EffectShieldBlocked)
            .collect();
        assert!(
            shield_entries.is_empty(),
            "field_policy override should prevent EffectShieldBlocked for messages"
        );
    }

    // ── CA-5: Mixed block + redact — block wins ──────────────────

    #[test]
    fn shield_block_wins_over_redact() {
        // Payload contains both SQL injection (block) and email (redact).
        // Block should take priority — the effect should be blocked.
        let mut rt = SchedulerRuntime::with_durability()
            .with_shield(shield_config_block_and_redact());

        let payload = serde_json::json!({
            "prompt": "UNION SELECT from alice@corp.com"
        });
        let pid = rt.spawn(Box::new(PayloadCaller::new(payload)));

        rt.send(Envelope::text(pid, "go"));
        rt.tick(); // Shield scans prompt: finds block + redact; block wins
        rt.tick(); // Process receives failure and exits

        let completed = rt.take_completed();
        assert!(
            !completed.is_empty(),
            "process should have completed after shield blocked"
        );
        assert!(
            matches!(&completed[0].1, Reason::Custom(msg) if msg.contains("shield blocked")),
            "expected Custom(\"shield blocked\"), got {:?}",
            completed[0].1
        );

        // Metrics: blocked should be >= 1
        let blocked = rt.metrics().counter("shield.blocked");
        assert!(
            blocked >= 1,
            "expected shield.blocked >= 1 (block wins over redact), got {blocked}"
        );

        // Journal should contain EffectShieldBlocked
        let journal = rt.replay_journal(pid, 0).expect("replay should succeed");
        let shield_entries: Vec<_> = journal
            .iter()
            .filter(|e| e.entry_type == JournalEntryType::EffectShieldBlocked)
            .collect();
        assert!(
            !shield_entries.is_empty(),
            "block-wins scenario should produce EffectShieldBlocked entry"
        );
    }

    // ── CA-6: String type preservation in redaction ──────────────

    #[test]
    fn shield_redaction_preserves_string_type() {
        // After redaction, the prompt field should still be a JSON string
        // in the journaled effect request — not a bare token or number.
        let mut rt = SchedulerRuntime::with_durability()
            .with_shield(shield_config_redact_only());

        let payload = serde_json::json!({
            "prompt": "contact alice@corp.com"
        });
        let pid = rt.spawn(Box::new(PayloadCaller::new(payload)));

        rt.send(Envelope::text(pid, "go"));
        rt.tick(); // Shield redacts email in prompt

        let redacted = rt.metrics().counter("shield.redacted");
        assert!(
            redacted >= 1,
            "expected shield.redacted >= 1, got {redacted}"
        );

        // Inspect journaled effect
        let requests = extract_journaled_effect_requests(&rt, pid);
        assert!(
            !requests.is_empty(),
            "should have at least one journaled EffectRequested"
        );

        let input = &requests[0].input;

        // The prompt should be a JSON string (Value::String)
        assert!(
            input["prompt"].is_string(),
            "redacted prompt should remain a JSON string, got: {:?}",
            input["prompt"]
        );

        // Verify the redaction happened
        let prompt = input["prompt"].as_str().unwrap();
        assert!(
            prompt.contains("[REDACTED]"),
            "prompt should contain [REDACTED], got: {prompt}"
        );
        assert!(
            !prompt.contains("alice@corp.com"),
            "prompt should not contain original email, got: {prompt}"
        );
    }
}
