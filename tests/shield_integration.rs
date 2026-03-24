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
}
