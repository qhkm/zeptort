use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use tracing::{debug, warn};

use crate::{
    control::budget::BudgetGate,
    control::policy::{PolicyDecision, PolicyEngine},
    core::{
        behavior::StepBehavior,
        effect::{CompensationSpec, EffectKind, EffectRequest, EffectResult},
        message::Envelope,
    },
    durability::{
        artifact_store::ArtifactBackend,
        idempotency::IdempotencyStore,
        journal::{Journal, JournalEntry},
        snapshot::{SnapshotInfo, SnapshotStore},
    },
    effects::config::ProviderConfig,
    error::Reason,
    kernel::{
        approval_store::ApprovalStore,
        compensation::{CompensationEntry, CompensationLog},
        event_bus::{EventBus, RuntimeEvent},
        metrics::Metrics,
        process_table::ProcessRuntimeState,
        reactor::Reactor,
        scheduler::SchedulerEngine,
        turn_executor::{TurnCommit, TurnExecutor},
    },
    pid::Pid,
};

/// Simple budget state for v1.
#[derive(Debug, Clone)]
pub struct BudgetState {
    pub usd_remaining: f64,
    pub token_remaining: u64,
}

impl Default for BudgetState {
    fn default() -> Self {
        Self {
            usd_remaining: 100.0,
            token_remaining: 1_000_000,
        }
    }
}

/// Notification when budget blocks an effect.
#[derive(Debug)]
pub struct BudgetViolation {
    pub pid: Pid,
    pub effect_kind: EffectKind,
    pub reason: String,
}

#[derive(Debug, Clone)]
struct BlockedShieldEffect {
    request: EffectRequest,
    #[cfg(feature = "shield")]
    findings: Vec<zeptoshield::Finding>,
}

/// The top-level runtime combining scheduler, reactor,
/// durability, and budget.
pub struct SchedulerRuntime {
    engine: SchedulerEngine,
    reactor: Option<Reactor>,
    turn_executor: Option<TurnExecutor>,
    compensation_log: CompensationLog,
    pending_compensations: HashMap<u64, (Pid, CompensationSpec)>,
    pending_effect_kinds: HashMap<u64, EffectKind>,
    idempotency_store: Option<IdempotencyStore>,
    artifact_store: Option<Arc<dyn ArtifactBackend>>,
    artifact_sweep_counter: u64,
    pending_artifact_kinds: HashMap<u64, EffectKind>,
    provider_config: Option<ProviderConfig>,
    budget: BudgetState,
    budget_gate: Option<BudgetGate>,
    pid_budget_gates: HashMap<Pid, BudgetGate>,
    budget_violations: Vec<BudgetViolation>,
    budget_enabled: bool,
    policy: Option<PolicyEngine>,
    event_bus: EventBus,
    metrics: Metrics,
    #[cfg(feature = "shield")]
    shield: Option<zeptoshield::ShieldConfig>,
    #[cfg(feature = "shield")]
    shield_field_policy: Option<std::collections::HashMap<String, Vec<String>>>,
}

fn persisted_artifact_count(result: &EffectResult) -> u64 {
    result
        .output
        .as_ref()
        .and_then(|value| value.get("artifacts"))
        .and_then(|value| value.as_array())
        .map(|artifacts| {
            artifacts
                .iter()
                .filter(|artifact| {
                    artifact
                        .get("object_ref")
                        .map(|value| value.is_object())
                        .unwrap_or(false)
                })
                .count() as u64
        })
        .unwrap_or(0)
}

#[cfg(feature = "shield")]
fn shield_action_name(action: &zeptoshield::Action) -> &'static str {
    match action {
        zeptoshield::Action::Block => "block",
        zeptoshield::Action::Redact => "redact",
        zeptoshield::Action::Warn => "warn",
    }
}

#[cfg(feature = "shield")]
fn shield_category_value(category: &zeptoshield::Category) -> serde_json::Value {
    match category {
        zeptoshield::Category::Injection => serde_json::Value::String("injection".into()),
        zeptoshield::Category::Pii => serde_json::Value::String("pii".into()),
        zeptoshield::Category::Credential => serde_json::Value::String("credential".into()),
        zeptoshield::Category::Custom(name) => serde_json::Value::String(name.clone()),
    }
}

#[cfg(feature = "shield")]
fn shield_severity_name(severity: &zeptoshield::Severity) -> &'static str {
    match severity {
        zeptoshield::Severity::Critical => "critical",
        zeptoshield::Severity::High => "high",
        zeptoshield::Severity::Medium => "medium",
        zeptoshield::Severity::Low => "low",
    }
}

#[cfg(feature = "shield")]
fn shield_finding_to_json(finding: &zeptoshield::Finding) -> serde_json::Value {
    serde_json::json!({
        "rule_name": finding.rule_name,
        "category": shield_category_value(&finding.category),
        "severity": shield_severity_name(&finding.severity),
        "action": shield_action_name(&finding.action),
        "matched_text": finding.matched_text,
        "byte_offset": finding.byte_offset,
        "field_path": finding.field_path,
    })
}

impl SchedulerRuntime {
    /// Create a runtime with in-memory durability (for testing).
    pub fn new() -> Self {
        Self {
            engine: SchedulerEngine::new(),
            reactor: None,
            turn_executor: None,
            compensation_log: CompensationLog::new(),
            pending_compensations: HashMap::new(),
            pending_effect_kinds: HashMap::new(),
            idempotency_store: None,
            artifact_store: None,
            artifact_sweep_counter: 0,
            pending_artifact_kinds: HashMap::new(),
            provider_config: None,
            budget: BudgetState::default(),
            budget_gate: None,
            pid_budget_gates: HashMap::new(),
            budget_violations: Vec::new(),
            budget_enabled: false,
            policy: None,
            event_bus: EventBus::new(10_000),
            metrics: Metrics::new(),
            #[cfg(feature = "shield")]
            shield: None,
            #[cfg(feature = "shield")]
            shield_field_policy: None,
        }
    }

    /// Create a runtime with full durability and reactor.
    pub fn with_durability() -> Self {
        Self::with_durability_internal(None, None)
            .expect("in-memory durable runtime should initialize")
    }

    /// Create a runtime with full durability and an approval
    /// store, using in-memory backing stores.
    pub fn with_durability_and_approval(approval_store: ApprovalStore) -> Self {
        Self::with_durability_internal(None, Some(approval_store))
            .expect("in-memory durable runtime should initialize")
    }

    /// Create a runtime with full durability backed by `path`.
    pub fn with_durability_at(
        path: &str,
        approval_store: Option<ApprovalStore>,
    ) -> Result<Self, String> {
        Self::with_durability_internal(Some(path), approval_store)
    }

    fn with_durability_internal(
        path: Option<&str>,
        approval_store: Option<ApprovalStore>,
    ) -> Result<Self, String> {
        let turn_executor = match path {
            Some(path) => TurnExecutor::open(path)?,
            None => {
                let journal = Journal::open_in_memory().map_err(|e| format!("journal: {e}"))?;
                let snapshot_store =
                    SnapshotStore::open_in_memory().map_err(|e| format!("snapshot store: {e}"))?;
                TurnExecutor::new(journal, snapshot_store)
            }
        };
        let idempotency_store = match path {
            Some(path) => IdempotencyStore::open(path).map_err(|e| format!("idempotency: {e}"))?,
            None => IdempotencyStore::open_in_memory().map_err(|e| format!("idempotency: {e}"))?,
        };
        let reactor = Reactor::start_with_config(None, None, approval_store.clone());

        Ok(Self {
            engine: SchedulerEngine::new(),
            reactor: Some(reactor),
            turn_executor: Some(turn_executor),
            compensation_log: CompensationLog::new(),
            pending_compensations: HashMap::new(),
            pending_effect_kinds: HashMap::new(),
            idempotency_store: Some(idempotency_store),
            artifact_store: None,
            artifact_sweep_counter: 0,
            pending_artifact_kinds: HashMap::new(),
            provider_config: None,
            budget: BudgetState::default(),
            budget_gate: None,
            pid_budget_gates: HashMap::new(),
            budget_violations: Vec::new(),
            budget_enabled: false,
            policy: None,
            event_bus: EventBus::new(10_000),
            metrics: Metrics::new(),
            #[cfg(feature = "shield")]
            shield: None,
            #[cfg(feature = "shield")]
            shield_field_policy: None,
        })
    }

    /// Configure provider credentials for LLM/HTTP effects.
    ///
    /// If a reactor already exists it is restarted with the
    /// new provider config so that real API keys take effect.
    pub fn with_provider_config(mut self, config: ProviderConfig) -> Self {
        let approval_store = self
            .reactor
            .as_ref()
            .and_then(|reactor| reactor.approval_store().cloned());
        if self.reactor.is_some() {
            self.reactor = Some(Reactor::start_with_config(
                Some(config.clone()),
                self.artifact_store.clone(),
                approval_store,
            ));
        }
        self.provider_config = Some(config);
        self
    }

    /// Configure the artifact store for ObjectPut/Fetch/Delete.
    ///
    /// If a reactor already exists, it is restarted with the
    /// artifact store so handlers can access it.
    pub fn with_artifact_store(mut self, store: Arc<dyn ArtifactBackend>) -> Self {
        self.artifact_store = Some(store.clone());
        let approval_store = self
            .reactor
            .as_ref()
            .and_then(|reactor| reactor.approval_store().cloned());
        // Restart reactor with the artifact store
        if self.reactor.is_some() {
            self.reactor = Some(Reactor::start_with_config(
                self.provider_config.clone(),
                Some(store),
                approval_store,
            ));
        }
        self
    }

    /// Enable budget checking with custom limits.
    pub fn with_budget(mut self, budget: BudgetState) -> Self {
        self.budget = budget;
        self.budget_enabled = true;
        self
    }

    /// Enable budget checking with default limits.
    pub fn enable_budget(mut self) -> Self {
        self.budget_enabled = true;
        self
    }

    /// Enable atomic two-phase budget gate.
    pub fn with_budget_gate(
        mut self,
        token_limit: Option<u64>,
        cost_limit_microdollars: Option<u64>,
    ) -> Self {
        self.budget_gate = Some(BudgetGate::new(token_limit, cost_limit_microdollars));
        self.budget_enabled = true;
        self
    }

    /// Enable budget checking for a specific process.
    pub fn set_pid_budget_gate(
        &mut self,
        pid: Pid,
        token_limit: Option<u64>,
        cost_limit_microdollars: Option<u64>,
    ) {
        self.pid_budget_gates
            .insert(pid, BudgetGate::new(token_limit, cost_limit_microdollars));
        self.budget_enabled = true;
    }

    /// Attach a policy engine for effect-level access control.
    pub fn with_policy(mut self, policy: PolicyEngine) -> Self {
        self.policy = Some(policy);
        self
    }

    /// Attach a shield config for content scanning of effect payloads.
    #[cfg(feature = "shield")]
    pub fn with_shield(mut self, config: zeptoshield::ShieldConfig) -> Self {
        self.shield = Some(config);
        self
    }

    /// Configure per-effect-kind field scanning policy.
    ///
    /// Keys are `EffectKind::policy_key()` strings (e.g. `"LlmCall"`),
    /// values are lists of field paths to scan (e.g. `["prompt", "messages[].content"]`).
    /// When set, only the listed fields are scanned for that effect kind.
    #[cfg(feature = "shield")]
    #[must_use = "the builder is consumed and must be reassigned; invalid policies return Err"]
    pub fn with_shield_field_policy(
        mut self,
        policy: std::collections::HashMap<String, Vec<String>>,
    ) -> Result<Self, String> {
        crate::shield_policy::validate_field_policy(&policy)?;
        self.shield_field_policy = Some(policy);
        Ok(self)
    }

    /// Set max reductions per process per tick.
    pub fn with_max_reductions(mut self, max: u32) -> Self {
        self.engine = self.engine.with_max_reductions(max);
        self
    }

    /// Spawn a new process.
    pub fn spawn(&mut self, behavior: Box<dyn StepBehavior>) -> Pid {
        let meta = behavior.meta();
        let pid = self.engine.spawn(behavior);
        let (module, version) = match meta {
            Some(m) => (m.module, Some(m.version)),
            None => ("unknown".into(), None),
        };
        self.event_bus.emit(RuntimeEvent::ProcessSpawned {
            pid,
            behavior_module: module.clone(),
            behavior_version: version.clone(),
        });
        // Journal the spawn with version metadata
        if let Some(ref executor) = self.turn_executor {
            let payload = serde_json::to_vec(&serde_json::json!({
              "behavior_module": module,
              "behavior_version": version,
            }))
            .ok();
            let entry = crate::durability::journal::JournalEntry::new(
                pid,
                crate::durability::journal::JournalEntryType::ProcessSpawned,
                payload,
            );
            let _ = executor.journal().append(&entry);
        }
        self.metrics.inc("processes.spawned");
        self.metrics
            .gauge_set("processes.active", self.engine.process_count() as i64);
        pid
    }

    /// Send a message to a process.
    pub fn send(&mut self, env: Envelope) {
        self.engine.send(env);
    }

    #[cfg(feature = "shield")]
    fn shield_scan_effects(
        &self,
        effects: &mut Vec<(Pid, EffectRequest)>,
    ) -> HashMap<Pid, Vec<BlockedShieldEffect>> {
        let Some(ref shield) = self.shield else {
            return HashMap::new();
        };
        let mut blocked: HashMap<Pid, Vec<BlockedShieldEffect>> = HashMap::new();
        let mut i = 0;

        while i < effects.len() {
            // Look up field policy for this effect kind
            let field_policy = self
                .shield_field_policy
                .as_ref()
                .and_then(|fp| fp.get(effects[i].1.kind.policy_key()));
            let extracted =
                extract_scannable_fields(&effects[i].1.kind, &effects[i].1.input, field_policy);

            let mut all_findings = vec![];
            let mut has_block = false;
            let mut redact_fields: Vec<(&ExtractedField, Vec<u8>)> = vec![];

            for field in &extracted {
                let result = zeptoshield::scan_field(&field.bytes, shield, &field.field_path);
                match &result.decision {
                    zeptoshield::Decision::Deny(_) => has_block = true,
                    zeptoshield::Decision::Redacted(sanitized) => {
                        redact_fields.push((field, sanitized.clone()));
                    }
                    zeptoshield::Decision::Allow => {}
                }
                all_findings.extend(result.findings);
            }

            self.metrics.inc("shield.scanned");

            if has_block {
                self.metrics.inc("shield.blocked");
                let (pid, req) = effects.remove(i);
                blocked.entry(pid).or_default().push(BlockedShieldEffect {
                    request: req,
                    findings: all_findings,
                });
            } else if !redact_fields.is_empty() {
                let mut input = effects[i].1.input.clone();
                let mut redact_failed = false;
                for (field, sanitized) in &redact_fields {
                    if matches!(field.value_kind, ExtractedValueKind::RootJson) {
                        // __root__ fallback: replace entire input
                        if let Ok(val) = serde_json::from_slice::<serde_json::Value>(sanitized) {
                            input = val;
                        } else {
                            redact_failed = true;
                            break;
                        }
                    } else {
                        // Per-field: preserve original type
                        let replacement = match field.value_kind {
                            ExtractedValueKind::JsonString => {
                                match String::from_utf8(sanitized.clone()) {
                                    Ok(s) => serde_json::Value::String(s),
                                    Err(_) => {
                                        redact_failed = true;
                                        break;
                                    }
                                }
                            }
                            ExtractedValueKind::JsonValue => {
                                match serde_json::from_slice::<serde_json::Value>(sanitized) {
                                    Ok(v) => v,
                                    Err(_) => {
                                        redact_failed = true;
                                        break;
                                    }
                                }
                            }
                            ExtractedValueKind::RootJson => unreachable!(),
                        };
                        if !set_json_field(&mut input, &field.field_path, replacement) {
                            redact_failed = true;
                            break;
                        }
                    }
                }
                if redact_failed {
                    self.metrics.inc("shield.blocked");
                    let (pid, req) = effects.remove(i);
                    blocked.entry(pid).or_default().push(BlockedShieldEffect {
                        request: req,
                        findings: all_findings,
                    });
                } else {
                    effects[i].1.input = input;
                    self.metrics.inc("shield.redacted");
                    i += 1;
                }
            } else {
                i += 1;
            }
        }

        blocked
    }

    #[cfg(not(feature = "shield"))]
    fn shield_scan_effects(
        &self,
        _effects: &mut Vec<(Pid, EffectRequest)>,
    ) -> HashMap<Pid, Vec<BlockedShieldEffect>> {
        HashMap::new()
    }

    /// Run one tick of the runtime:
    /// 1. Drain reactor completions -> deliver to scheduler
    /// 2. Advance logical clock (fires timers)
    /// 3. Tick the scheduler engine
    /// 4. Take outbound effects and messages
    /// 5. Journal before dispatch (if turn_executor present)
    /// 6. Deliver messages (after journaling)
    /// 7. Process outbound effects (budget gate -> reactor)
    pub fn tick(&mut self) -> usize {
        // 1. Drain reactor messages (state transitions +
        //    completions)
        if let Some(ref reactor) = self.reactor {
            use crate::core::effect::{EffectState, EffectStatus};
            use crate::kernel::reactor::ReactorMessage;

            let messages = reactor.drain_messages();
            for msg in messages {
                match msg {
                    ReactorMessage::StateChanged {
                        effect_id,
                        pid,
                        new_state,
                    } => {
                        self.engine
                            .update_effect_state(effect_id.raw(), new_state.clone());
                        self.event_bus.emit(RuntimeEvent::EffectStateChanged {
                            pid,
                            effect_id: effect_id.raw(),
                            new_state: new_state.clone(),
                        });
                        // Journal the state transition
                        if let Some(ref executor) = self.turn_executor {
                            let payload = serde_json::to_vec(&serde_json::json!({
                              "effect_id": effect_id.raw(),
                              "new_state": new_state,
                            }))
                            .ok();
                            let entry = crate::durability::journal::JournalEntry::new(
                                pid,
                                crate::durability::journal::JournalEntryType::EffectStateChanged,
                                payload,
                            );
                            let _ = executor.journal().append(&entry);
                        }
                    }
                    ReactorMessage::Completion(completion) => {
                        if completion.result.status == EffectStatus::Streaming {
                            // Streaming chunk: deliver to process
                            // mailbox but don't mark terminal
                            self.engine.deliver_streaming_chunk(completion.result);
                            continue;
                        }

                        // Set terminal state for non-streaming
                        self.engine.update_effect_state(
                            completion.result.effect_id.raw(),
                            EffectState::Completed(completion.result.status.clone()),
                        );
                        let effect_id = completion.result.effect_id.raw();
                        let effect_status = completion.result.status.clone();
                        let effect_kind = self.pending_effect_kinds.remove(&effect_id);
                        let pid = completion.pid;
                        if let Some(effect_kind) = effect_kind {
                            self.event_bus.emit(RuntimeEvent::EffectCompleted {
                                pid,
                                effect_id,
                                kind: effect_kind,
                                status: format!("{effect_status:?}"),
                            });
                        }

                        // Record compensation if effect succeeded
                        if completion.result.status == EffectStatus::Succeeded {
                            if let Some((pid, spec)) = self
                                .pending_compensations
                                .remove(&completion.result.effect_id.raw())
                            {
                                self.compensation_log.record(
                                    pid,
                                    CompensationEntry {
                                        effect_id: completion.result.effect_id,
                                        spec,
                                        completed_at_ms: std::time::SystemTime::now()
                                            .duration_since(std::time::UNIX_EPOCH)
                                            .unwrap_or_default()
                                            .as_millis()
                                            as u64,
                                    },
                                );
                            }

                            // Commit usage to the process budget gate when
                            // configured, otherwise to the global gate.
                            if let Some(gate) = self.budget_gate_for_pid(pid) {
                                let tokens = completion
                                    .result
                                    .output
                                    .as_ref()
                                    .and_then(|v| v.get("tokens_used"))
                                    .and_then(|v| v.as_u64())
                                    .unwrap_or(100);
                                let cost = completion
                                    .result
                                    .output
                                    .as_ref()
                                    .and_then(|v| v.get("cost_microdollars"))
                                    .and_then(|v| v.as_u64())
                                    .unwrap_or(0);
                                gate.commit(tokens, cost);
                            }
                        }
                        // Record in idempotency store
                        if let Some(ref store) = self.idempotency_store {
                            let _ = store.record(&completion.result.effect_id, &completion.result);
                        }

                        // Track effect completion metrics
                        match completion.result.status {
                            EffectStatus::Succeeded => {
                                self.metrics.inc("effects.completed");
                            }
                            EffectStatus::Failed => {
                                self.metrics.inc("effects.failed");
                            }
                            EffectStatus::TimedOut => {
                                self.metrics.inc("effects.timed_out");
                            }
                            EffectStatus::Cancelled => {}
                            EffectStatus::Streaming => {}
                            EffectStatus::Deferred => {}
                        }

                        // Track artifact-specific metrics
                        if let Some(kind) = self
                            .pending_artifact_kinds
                            .remove(&completion.result.effect_id.raw())
                        {
                            if completion.result.status == EffectStatus::Succeeded {
                                match kind {
                                    EffectKind::ObjectPut => {
                                        self.metrics.inc("artifacts.stored");
                                    }
                                    EffectKind::ObjectFetch => {
                                        self.metrics.inc("artifacts.fetched");
                                    }
                                    EffectKind::ObjectDelete => {
                                        self.metrics.inc("artifacts.deleted");
                                    }
                                    _ => {}
                                }
                            }
                        }

                        let persisted_artifacts = persisted_artifact_count(&completion.result);
                        if persisted_artifacts > 0 {
                            self.metrics.inc_by("artifacts.stored", persisted_artifacts);
                        }

                        self.engine.deliver_effect_result(completion.result);
                    }
                }
            }
        }

        // 2. Advance logical clock (fires timers)
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        self.engine.advance_clock(now_ms);

        // 3. Tick scheduler
        let stepped = self.engine.tick();
        debug!(stepped, "runtime tick complete");
        self.metrics.inc("scheduler.ticks");
        for (supervisor_pid, child_id, strategy) in self.engine.take_supervisor_restarts() {
            self.metrics.inc("supervisor.restarts");
            self.event_bus.emit(RuntimeEvent::SupervisorRestart {
                supervisor_pid,
                child_id,
                strategy,
            });
        }
        let expired = self.engine.take_pending_expired_count();
        if expired > 0 {
            self.metrics.inc_by("messages.expired", expired as u64);
        }

        // 4. Take outbound effects, messages, and patches
        let mut effects = self.engine.take_outbound_effects();
        let blocked_by_pid = self.shield_scan_effects(&mut effects);
        let messages = self.engine.take_outbound_messages();
        let patches = self.engine.take_state_patches();

        // 5. Journal before dispatch (if turn_executor present)
        if let Some(ref mut executor) = self.turn_executor {
            // Group effects by pid
            let mut effects_by_pid: HashMap<Pid, Vec<(Pid, EffectRequest)>> = HashMap::new();
            for (pid, req) in &effects {
                effects_by_pid
                    .entry(*pid)
                    .or_default()
                    .push((*pid, req.clone()));
            }

            // Group messages by sender
            let mut messages_by_sender: HashMap<Pid, Vec<Envelope>> = HashMap::new();
            for msg in &messages {
                let sender = msg.from.unwrap_or(msg.to);
                messages_by_sender
                    .entry(sender)
                    .or_default()
                    .push(msg.clone());
            }

            // Group patches by pid
            let mut patches_by_pid: HashMap<Pid, Vec<u8>> = HashMap::new();
            for (pid, data) in patches {
                patches_by_pid.insert(pid, data);
            }

            // All pids that produced output
            let mut pids: HashSet<Pid> = HashSet::new();
            pids.extend(effects_by_pid.keys());
            pids.extend(messages_by_sender.keys());
            pids.extend(patches_by_pid.keys().copied());

            // Build blocked-effect journal entries
            use crate::durability::journal::JournalEntryType;
            let mut blocked_entries_by_pid: HashMap<Pid, Vec<JournalEntry>> = HashMap::new();
            for (pid, blocked_effects) in &blocked_by_pid {
                for blocked_effect in blocked_effects {
                    let req = &blocked_effect.request;
                    #[cfg(feature = "shield")]
                    let findings = blocked_effect
                        .findings
                        .iter()
                        .map(shield_finding_to_json)
                        .collect::<Vec<_>>();
                    #[cfg(not(feature = "shield"))]
                    let findings = Vec::<serde_json::Value>::new();
                    let audit_payload = serde_json::json!({
                        "effect_id": req.effect_id.raw(),
                        "kind": format!("{:?}", req.kind),
                        "reason": "blocked by shield",
                        "findings": findings,
                        "result": {
                            "effect_id": req.effect_id.raw(),
                            "status": "Failed",
                            "output": null,
                            "error": "blocked by shield",
                        }
                    });
                    blocked_entries_by_pid
                        .entry(*pid)
                        .or_default()
                        .push(JournalEntry::new(
                            *pid,
                            JournalEntryType::EffectShieldBlocked,
                            Some(serde_json::to_vec(&audit_payload).unwrap()),
                        ));
                    blocked_entries_by_pid
                        .entry(*pid)
                        .or_default()
                        .push(JournalEntry::new(
                            *pid,
                            JournalEntryType::EffectResultRecorded,
                            Some(serde_json::to_vec(&req.effect_id.raw()).unwrap()),
                        ));
                }
            }

            // Extend pids to include blocked-only pids
            pids.extend(blocked_entries_by_pid.keys().copied());

            // Build and commit TurnCommit per pid
            for pid in pids {
                let mut journal_entries = Vec::new();
                if let Some(state_data) = patches_by_pid.remove(&pid) {
                    journal_entries.push(JournalEntry::new(
                        pid,
                        JournalEntryType::StatePatched,
                        Some(state_data),
                    ));
                }

                // Merge blocked entries for this pid
                journal_entries.extend(blocked_entries_by_pid.remove(&pid).unwrap_or_default());

                let turn = TurnCommit {
                    pid,
                    turn_id: crate::core::turn_context::next_turn_id(),
                    journal_entries,
                    outbound_messages: messages_by_sender.remove(&pid).unwrap_or_default(),
                    effect_requests: effects_by_pid.remove(&pid).unwrap_or_default(),
                    state_snapshot: self.engine.snapshot_for(pid),
                };
                if let Err(e) = executor.commit(&turn) {
                    warn!(
                      pid = %pid,
                      error = %e,
                      "turn commit failed"
                    );
                } else {
                    self.metrics.inc("turns.committed");
                }
            }
        }

        // 6. Deliver messages (after journaling)
        for msg in messages {
            self.engine.send(msg);
        }

        // 7. Process outbound effects (budget gate -> reactor)
        for (pid, req) in effects {
            self.dispatch_effect_request(pid, req);
        }

        // 7b. Deliver failure results for shield-blocked effects
        for (_pid, blocked_reqs) in blocked_by_pid {
            for blocked_effect in blocked_reqs {
                let result =
                    EffectResult::failure(blocked_effect.request.effect_id, "blocked by shield");
                self.engine.deliver_effect_result(result);
            }
        }

        // 8. Process rollback requests
        let rollback_pids = self.engine.take_rollback_requests();
        for pid in rollback_pids {
            let undo_effects = self.compensation_log.rollback_all(pid);
            for req in undo_effects {
                self.metrics.inc("compensation.triggered");
                if let Some(ref reactor) = self.reactor {
                    reactor.dispatch(pid, req);
                }
            }
        }

        // 9. Process spawn requests
        let spawn_requests = self.engine.take_spawn_requests();
        for behavior in spawn_requests {
            self.spawn(behavior);
        }

        // 10. Apply budget debits
        let debits = self.engine.take_budget_debits();
        for (_pid, tokens, cost_microdollars) in debits {
            if self.budget.token_remaining >= tokens {
                self.budget.token_remaining -= tokens;
            } else {
                self.budget.token_remaining = 0;
            }
            let cost_dollars = cost_microdollars as f64 / 1_000_000.0;
            self.budget.usd_remaining -= cost_dollars;
            if self.budget.usd_remaining < 0.0 {
                self.budget.usd_remaining = 0.0;
            }
        }

        // Artifact TTL sweep (every 100 ticks)
        self.artifact_sweep_counter += 1;
        if self.artifact_sweep_counter >= 100 {
            self.artifact_sweep_counter = 0;
            if let Some(ref store) = self.artifact_store {
                let removed = store.cleanup_expired().unwrap_or(0);
                if removed > 0 {
                    self.metrics.inc_by("artifacts.expired", removed);
                }
            }
        }

        stepped
    }

    /// Run multiple ticks until idle or max_ticks reached.
    pub fn run(&mut self, max_ticks: usize) -> usize {
        let mut total_stepped = 0;
        for _ in 0..max_ticks {
            let stepped = self.tick();
            total_stepped += stepped;
            if stepped == 0 {
                break;
            }
        }
        total_stepped
    }

    fn budget_gate_for_pid(&self, pid: Pid) -> Option<&BudgetGate> {
        self.pid_budget_gates
            .get(&pid)
            .or(self.budget_gate.as_ref())
    }

    /// Check if an effect should be blocked by budget.
    fn should_block_effect(&self, pid: Pid, req: &EffectRequest) -> bool {
        match &req.kind {
            EffectKind::LlmCall => {
                // Use BudgetGate if available (atomic two-phase)
                if let Some(gate) = self.budget_gate_for_pid(pid) {
                    let estimated_tokens = 1000;
                    return !gate.precheck(estimated_tokens);
                }
                // Fall back to simple BudgetState
                self.budget.usd_remaining <= 0.0 || self.budget.token_remaining == 0
            }
            _ => false, // Only gate LLM calls for v1
        }
    }

    fn dispatch_effect_request(&mut self, pid: Pid, req: EffectRequest) {
        if let Some(ref store) = self.idempotency_store {
            if req.idempotency_key.is_some() {
                if let Ok(Some(cached)) = store.check(&req.effect_id) {
                    self.engine.deliver_effect_result(cached);
                    return;
                }
            }
        }

        self.event_bus.emit(RuntimeEvent::EffectRequested {
            pid,
            effect_id: req.effect_id.raw(),
            kind: req.kind.clone(),
        });

        if let Some(ref policy) = self.policy {
            let decision = policy.evaluate(&req.kind, None);
            if let PolicyDecision::Deny(reason) = decision {
                self.event_bus.emit(RuntimeEvent::PolicyEvaluated {
                    pid,
                    effect_id: req.effect_id.raw(),
                    kind: req.kind.clone(),
                    decision: format!("Deny: {}", reason),
                });
                self.event_bus.emit(RuntimeEvent::EffectBlocked {
                    pid,
                    effect_id: req.effect_id.raw(),
                    kind: req.kind.clone(),
                    reason: reason.clone(),
                });
                warn!(
                  pid = %pid,
                  kind = ?req.kind,
                  reason = %reason,
                  "effect blocked by policy"
                );
                let result =
                    EffectResult::failure(req.effect_id, format!("policy denied: {}", reason));
                self.metrics.inc("policy.blocked");
                self.engine.deliver_effect_result(result);
                return;
            }
        }

        if self.budget_enabled && self.should_block_effect(pid, &req) {
            if matches!(&req.kind, EffectKind::LlmCall) {
                let gate = self.budget_gate_for_pid(pid);
                let limit = gate
                    .and_then(|gate| gate.token_limit())
                    .unwrap_or(self.budget.token_remaining);
                let tokens_used = if gate.is_some() {
                    limit
                } else {
                    limit.saturating_add(1)
                };
                self.event_bus.emit(RuntimeEvent::BudgetExhausted {
                    pid,
                    tokens_used,
                    limit,
                });
            }
            self.event_bus.emit(RuntimeEvent::EffectBlocked {
                pid,
                effect_id: req.effect_id.raw(),
                kind: req.kind.clone(),
                reason: "budget exceeded".into(),
            });
            warn!(
              pid = %pid,
              kind = ?req.kind,
              "effect blocked by budget"
            );
            self.metrics.inc("budget.blocked");
            self.budget_violations.push(BudgetViolation {
                pid,
                effect_kind: req.kind.clone(),
                reason: "budget exceeded".to_string(),
            });
            self.engine
                .deliver_effect_result(EffectResult::failure(req.effect_id, "budget exceeded"));
            return;
        }

        self.event_bus.emit(RuntimeEvent::EffectDispatched {
            pid,
            effect_id: req.effect_id.raw(),
            kind: req.kind.clone(),
        });
        self.pending_effect_kinds
            .insert(req.effect_id.raw(), req.kind.clone());
        if let Some(ref comp) = req.compensation {
            self.pending_compensations
                .insert(req.effect_id.raw(), (pid, comp.clone()));
        }
        match &req.kind {
            EffectKind::ObjectPut | EffectKind::ObjectFetch | EffectKind::ObjectDelete => {
                self.pending_artifact_kinds
                    .insert(req.effect_id.raw(), req.kind.clone());
            }
            _ => {}
        }
        self.metrics.inc("effects.dispatched");
        if let Some(ref reactor) = self.reactor {
            reactor.dispatch(pid, req);
        }
    }

    /// Kill a process.
    pub fn kill(&mut self, pid: Pid) -> bool {
        self.engine.kill(pid)
    }

    /// Number of live processes.
    pub fn process_count(&self) -> usize {
        self.engine.process_count()
    }

    /// Get process state.
    pub fn process_state(&self, pid: Pid) -> Option<ProcessRuntimeState> {
        self.engine.process_state(pid)
    }

    /// Take completed processes.
    pub fn take_completed(&mut self) -> Vec<(Pid, Reason)> {
        let completed = self.engine.take_completed();
        for (pid, reason) in &completed {
            self.metrics.inc("processes.exited");
            self.event_bus.emit(RuntimeEvent::ProcessExited {
                pid: *pid,
                reason: reason.clone(),
            });
        }
        if !completed.is_empty() {
            self.metrics
                .gauge_set("processes.active", self.engine.process_count() as i64);
        }
        completed
    }

    /// Take budget violations.
    pub fn take_budget_violations(&mut self) -> Vec<BudgetViolation> {
        std::mem::take(&mut self.budget_violations)
    }

    /// Reap completed processes.
    pub fn reap_completed(&mut self) -> Vec<Pid> {
        let reaped = self.engine.reap_completed();
        self.metrics
            .gauge_set("processes.active", self.engine.process_count() as i64);
        reaped
    }

    /// Get a reference to the budget state.
    pub fn budget(&self) -> &BudgetState {
        &self.budget
    }

    /// Mutably access the budget.
    pub fn budget_mut(&mut self) -> &mut BudgetState {
        &mut self.budget
    }

    /// Get a reference to the BudgetGate (if configured).
    pub fn budget_gate(&self) -> Option<&BudgetGate> {
        self.budget_gate.as_ref()
    }

    /// Check if the runtime has a reactor.
    pub fn has_reactor(&self) -> bool {
        self.reactor.is_some()
    }

    /// Deliver an effect result directly (for testing without
    /// reactor).
    pub fn deliver_effect_result(&mut self, result: EffectResult) {
        self.engine.deliver_effect_result(result);
    }

    /// Deliver a streaming chunk directly (for testing
    /// without reactor). Does not remove from
    /// pending_effects.
    pub fn deliver_streaming_chunk(&mut self, result: EffectResult) {
        self.engine.deliver_streaming_chunk(result);
    }

    /// Drain all buffered runtime events.
    pub fn drain_events(&mut self) -> Vec<(u64, RuntimeEvent)> {
        self.event_bus.drain_events()
    }

    /// Peek recent events without draining.
    pub fn recent_events(&self, n: usize) -> Vec<(u64, RuntimeEvent)> {
        self.event_bus.recent(n)
    }

    /// Get a reference to the metrics.
    pub fn metrics(&self) -> &Metrics {
        &self.metrics
    }

    /// Resolve a pending approval/input effect via the reactor.
    pub fn resolve_approval(
        &self,
        effect_id: u64,
        action: &str,
        payload: serde_json::Value,
    ) -> bool {
        self.reactor
            .as_ref()
            .map(|reactor| reactor.resolve_approval(effect_id, action, payload))
            .unwrap_or(false)
    }

    /// List all processes.
    pub fn list_processes(
        &self,
    ) -> Vec<(
        Pid,
        Option<String>,
        crate::kernel::process_table::ProcessRuntimeState,
    )> {
        self.engine.list_processes()
    }

    /// Get a single process.
    pub fn get_process(
        &self,
        pid: Pid,
    ) -> Option<(
        Option<String>,
        crate::kernel::process_table::ProcessRuntimeState,
    )> {
        self.engine.get_process(pid)
    }

    /// Lookup a process by registered name.
    pub fn whereis(&self, name: &str) -> Option<Pid> {
        self.engine.whereis(name)
    }

    pub fn replay_journal(&self, pid: Pid, since_id: i64) -> Result<Vec<JournalEntry>, String> {
        self.turn_executor
            .as_ref()
            .ok_or_else(|| "durability is not enabled".to_string())?
            .replay_journal(pid, since_id)
    }

    pub fn list_snapshots(&self, pid: Pid) -> Result<Vec<SnapshotInfo>, String> {
        self.turn_executor
            .as_ref()
            .ok_or_else(|| "durability is not enabled".to_string())?
            .snapshot_store()
            .list(pid)
            .map_err(|e| format!("snapshot list failed: {e}"))
    }

    pub fn verify_journal(&self) -> Result<crate::durability::journal::VerifyReport, String> {
        self.turn_executor
            .as_ref()
            .ok_or_else(|| "durability is not enabled".to_string())?
            .verify_journal()
    }

    /// Append a single journal entry from outside the kernel scheduler.
    ///
    /// Used by `ExternalProcessManager` to record lifecycle events for
    /// supervised external OS processes (spawn / exit / restart / halt).
    /// External processes use sentinel `Pid` values that do not collide
    /// with scheduler-allocated PIDs (which start at 1).
    ///
    /// Returns the inserted row id, or an error if durability is not
    /// enabled or the underlying journal append failed.
    pub fn append_external_journal_entry(
        &self,
        pid: Pid,
        entry_type: crate::durability::journal::JournalEntryType,
        payload: Option<Vec<u8>>,
    ) -> Result<i64, String> {
        let executor = self
            .turn_executor
            .as_ref()
            .ok_or_else(|| "durability is not enabled".to_string())?;
        let entry = crate::durability::journal::JournalEntry::new(pid, entry_type, payload);
        executor
            .journal()
            .append(&entry)
            .map_err(|e| format!("append external journal entry: {e}"))
    }

    /// Mutable access to the engine.
    pub fn engine_mut(&mut self) -> &mut SchedulerEngine {
        &mut self.engine
    }

    /// Recover a process from durable storage
    /// (journal + snapshot).
    pub fn recover_process(
        &mut self,
        pid: Pid,
        factory: &dyn Fn() -> Box<dyn StepBehavior>,
    ) -> Result<(), String> {
        let executor = self
            .turn_executor
            .as_ref()
            .ok_or("no turn executor configured")?;

        let coord = crate::kernel::recovery::RecoveryCoordinator::new(
            executor.journal(),
            executor.snapshot_store(),
        );

        let recovered = coord.recover_process(pid, factory)?;
        let has_pending_effects = !recovered.pending_effects.is_empty();

        // Re-insert recovered process into scheduler
        self.engine.insert_process_with_state(
            recovered.entry,
            if has_pending_effects {
                ProcessRuntimeState::WaitingEffect(recovered.pending_effects[0].effect_id)
            } else {
                ProcessRuntimeState::Ready
            },
        );

        // Re-schedule recovered timers
        for timer in recovered.timers {
            self.engine.schedule_timer(timer);
        }

        for pending in recovered.pending_effects {
            self.engine.restore_pending_effect(
                pid,
                pending.request.clone(),
                pending.last_state.clone(),
            )?;
            self.dispatch_effect_request(pid, pending.request);
        }

        // Deliver recovered effect results (e.g. shield-blocked)
        // directly into mailbox — don't use deliver_effect_result
        // because that requires the effect to be in pending_effects
        for result in recovered.recovered_effect_results {
            self.engine.send(Envelope::effect_result(pid, result));
        }

        self.metrics.inc("processes.spawned");
        self.metrics
            .gauge_set("processes.active", self.engine.process_count() as i64);

        Ok(())
    }
}

impl Default for SchedulerRuntime {
    fn default() -> Self {
        Self::new()
    }
}

// ── Context-aware scanning: path tokenizer, extract_path, set_json_field ──
#[cfg(feature = "shield")]
#[derive(Debug, Clone, PartialEq)]
enum PathSegment {
    Key(String),
    ArrayWildcard,
    ArrayIndex(usize),
    ObjectWildcard,
}

#[cfg(feature = "shield")]
fn tokenize_path(path: &str) -> Vec<PathSegment> {
    let mut segments = vec![];
    let mut buf = String::new();
    let mut chars = path.chars().peekable();

    while let Some(ch) = chars.next() {
        match ch {
            '\\' => {
                if let Some(next) = chars.next() {
                    buf.push(next);
                }
            }
            '.' => {
                if !buf.is_empty() {
                    segments.push(PathSegment::Key(std::mem::take(&mut buf)));
                }
            }
            '[' => {
                if !buf.is_empty() {
                    segments.push(PathSegment::Key(std::mem::take(&mut buf)));
                }
                let mut bracket_buf = String::new();
                while let Some(&next) = chars.peek() {
                    if next == ']' {
                        chars.next();
                        break;
                    }
                    bracket_buf.push(next);
                    chars.next();
                }
                if bracket_buf.is_empty() {
                    segments.push(PathSegment::ArrayWildcard);
                } else if let Ok(idx) = bracket_buf.parse::<usize>() {
                    segments.push(PathSegment::ArrayIndex(idx));
                } else {
                    // Malformed bracket contents (not empty, not a valid usize) — e.g.
                    // `messages[abc].content`. Field-policy paths are caught at config
                    // load by `shield_policy::validate_field_policy`; this branch only
                    // fires if a hardcoded runtime path has a typo, which is a bug.
                    warn!(
                        path = %path,
                        bracket = %bracket_buf,
                        "tokenize_path: dropping malformed bracket segment"
                    );
                    debug_assert!(
                        false,
                        "tokenize_path: malformed bracket '[{}]' in path '{}'",
                        bracket_buf, path
                    );
                }
                if chars.peek() == Some(&'.') {
                    chars.next();
                }
            }
            '*' => {
                if !buf.is_empty() {
                    segments.push(PathSegment::Key(std::mem::take(&mut buf)));
                }
                segments.push(PathSegment::ObjectWildcard);
            }
            _ => {
                buf.push(ch);
            }
        }
    }
    if !buf.is_empty() {
        segments.push(PathSegment::Key(buf));
    }
    segments
}

#[cfg(feature = "shield")]
fn escape_key(key: &str) -> String {
    key.replace('\\', r"\\")
        .replace('.', r"\.")
        .replace('[', r"\[")
        .replace(']', r"\]")
        .replace('*', r"\*")
}

#[cfg(feature = "shield")]
fn is_llm_user_message_content_path(kind: &EffectKind, segments: &[PathSegment]) -> bool {
    matches!(
        (kind, segments),
        (
            EffectKind::LlmCall,
            [
                PathSegment::Key(messages),
                PathSegment::ArrayWildcard,
                PathSegment::Key(content),
            ],
        ) if messages == "messages" && content == "content"
    )
}

#[cfg(feature = "shield")]
fn extract_path(
    kind: &EffectKind,
    input: &serde_json::Value,
    path: &str,
) -> Vec<(String, serde_json::Value)> {
    let segments = tokenize_path(path);
    let mut results = vec![];
    extract_recursive(
        input,
        &segments,
        0,
        String::new(),
        is_llm_user_message_content_path(kind, &segments),
        &mut results,
    );
    results
}

#[cfg(feature = "shield")]
fn extract_recursive(
    current: &serde_json::Value,
    segments: &[PathSegment],
    seg_idx: usize,
    path_prefix: String,
    user_messages_only: bool,
    results: &mut Vec<(String, serde_json::Value)>,
) {
    if seg_idx >= segments.len() {
        results.push((path_prefix, current.clone()));
        return;
    }
    match &segments[seg_idx] {
        PathSegment::Key(key) => {
            if let Some(child) = current.get(key.as_str()) {
                let new_prefix = if path_prefix.is_empty() {
                    escape_key(key)
                } else {
                    format!("{}.{}", path_prefix, escape_key(key))
                };
                extract_recursive(
                    child,
                    segments,
                    seg_idx + 1,
                    new_prefix,
                    user_messages_only,
                    results,
                );
            }
        }
        PathSegment::ArrayWildcard => {
            if let Some(arr) = current.as_array() {
                for (i, item) in arr.iter().enumerate() {
                    if user_messages_only {
                        let role = item.get("role").and_then(|r| r.as_str()).unwrap_or("");
                        if role != "user" {
                            continue;
                        }
                    }
                    let new_prefix = format!("{}[{i}]", path_prefix);
                    extract_recursive(
                        item,
                        segments,
                        seg_idx + 1,
                        new_prefix,
                        user_messages_only,
                        results,
                    );
                }
            }
        }
        PathSegment::ArrayIndex(idx) => {
            if let Some(arr) = current.as_array() {
                if let Some(item) = arr.get(*idx) {
                    let new_prefix = format!("{}[{idx}]", path_prefix);
                    extract_recursive(
                        item,
                        segments,
                        seg_idx + 1,
                        new_prefix,
                        user_messages_only,
                        results,
                    );
                }
            }
        }
        PathSegment::ObjectWildcard => {
            if let Some(obj) = current.as_object() {
                for (key, val) in obj {
                    let new_prefix = if path_prefix.is_empty() {
                        escape_key(key)
                    } else {
                        format!("{}.{}", path_prefix, escape_key(key))
                    };
                    extract_recursive(
                        val,
                        segments,
                        seg_idx + 1,
                        new_prefix,
                        user_messages_only,
                        results,
                    );
                }
            }
        }
    }
}

#[cfg(feature = "shield")]
fn set_json_field(root: &mut serde_json::Value, path: &str, value: serde_json::Value) -> bool {
    let segments = tokenize_path(path);
    set_recursive(root, &segments, 0, value)
}

#[cfg(feature = "shield")]
fn set_recursive(
    current: &mut serde_json::Value,
    segments: &[PathSegment],
    seg_idx: usize,
    value: serde_json::Value,
) -> bool {
    if seg_idx >= segments.len() {
        *current = value;
        return true;
    }
    match &segments[seg_idx] {
        PathSegment::Key(key) => {
            if let Some(child) = current.get_mut(key.as_str()) {
                set_recursive(child, segments, seg_idx + 1, value)
            } else {
                false
            }
        }
        PathSegment::ArrayIndex(idx) => {
            if let Some(arr) = current.as_array_mut() {
                if let Some(item) = arr.get_mut(*idx) {
                    set_recursive(item, segments, seg_idx + 1, value)
                } else {
                    false
                }
            } else {
                false
            }
        }
        PathSegment::ArrayWildcard | PathSegment::ObjectWildcard => {
            false // wildcards not valid in set paths
        }
    }
}

// ── Context-aware scanning: ExtractedField types + extract_scannable_fields ──

#[cfg(feature = "shield")]
#[derive(Debug, Clone, PartialEq)]
enum ExtractedValueKind {
    JsonString, // field was a JSON string, extracted as raw UTF-8
    JsonValue,  // field was a non-string JSON subtree, serialized
    RootJson,   // full payload fallback
}

#[cfg(feature = "shield")]
#[derive(Debug, Clone)]
struct ExtractedField {
    field_path: String,
    bytes: Vec<u8>,
    value_kind: ExtractedValueKind,
}

#[cfg(feature = "shield")]
fn extracted_field(path: &str, value: &serde_json::Value) -> ExtractedField {
    match value {
        serde_json::Value::String(s) => ExtractedField {
            field_path: path.to_string(),
            bytes: s.as_bytes().to_vec(),
            value_kind: ExtractedValueKind::JsonString,
        },
        other => ExtractedField {
            field_path: path.to_string(),
            bytes: serde_json::to_vec(other).unwrap_or_default(),
            value_kind: ExtractedValueKind::JsonValue,
        },
    }
}

#[cfg(feature = "shield")]
fn root_field(input: &serde_json::Value) -> ExtractedField {
    ExtractedField {
        field_path: "__root__".to_string(),
        bytes: serde_json::to_vec(input).unwrap_or_default(),
        value_kind: ExtractedValueKind::RootJson,
    }
}

#[cfg(feature = "shield")]
fn extract_scannable_fields(
    kind: &EffectKind,
    input: &serde_json::Value,
    field_policy: Option<&Vec<String>>,
) -> Vec<ExtractedField> {
    if let Some(policy_fields) = field_policy {
        return extract_by_policy(kind, input, policy_fields);
    }

    match kind {
        EffectKind::LlmCall => {
            let mut fields = vec![];
            let pairs = extract_path(kind, input, "prompt");
            for (p, v) in &pairs {
                fields.push(extracted_field(p, v));
            }
            let msg_pairs = extract_path(kind, input, "messages[].content");
            for (p, v) in &msg_pairs {
                fields.push(extracted_field(p, v));
            }
            if fields.is_empty() {
                fields.push(root_field(input));
            }
            fields
        }
        EffectKind::Http => {
            let mut fields = vec![];
            for key in ["body", "url"] {
                let pairs = extract_path(kind, input, key);
                for (p, v) in &pairs {
                    fields.push(extracted_field(p, v));
                }
            }
            let header_pairs = extract_path(kind, input, "headers.*");
            for (p, v) in &header_pairs {
                fields.push(extracted_field(p, v));
            }
            if fields.is_empty() {
                fields.push(root_field(input));
            }
            fields
        }
        EffectKind::DbQuery | EffectKind::DbWrite => {
            let mut fields = vec![];
            for key in ["query", "params"] {
                let pairs = extract_path(kind, input, key);
                for (p, v) in &pairs {
                    fields.push(extracted_field(p, v));
                }
            }
            if fields.is_empty() {
                fields.push(root_field(input));
            }
            fields
        }
        EffectKind::CliExec | EffectKind::SandboxExec => {
            let mut fields = vec![];
            for key in ["command", "args"] {
                let pairs = extract_path(kind, input, key);
                for (p, v) in &pairs {
                    fields.push(extracted_field(p, v));
                }
            }
            if fields.is_empty() {
                fields.push(root_field(input));
            }
            fields
        }
        EffectKind::HumanApproval | EffectKind::HumanInput => {
            let mut fields = vec![];
            for key in ["description", "input"] {
                let pairs = extract_path(kind, input, key);
                for (p, v) in &pairs {
                    fields.push(extracted_field(p, v));
                }
            }
            if fields.is_empty() {
                fields.push(root_field(input));
            }
            fields
        }
        EffectKind::ObjectPut => {
            let mut fields = vec![];
            let pairs = extract_path(kind, input, "data_base64");
            for (p, v) in &pairs {
                fields.push(extracted_field(p, v));
            }
            if fields.is_empty() {
                fields.push(root_field(input));
            }
            fields
        }
        EffectKind::VectorSearch => {
            let mut fields = vec![];
            let pairs = extract_path(kind, input, "query");
            for (p, v) in &pairs {
                fields.push(extracted_field(p, v));
            }
            if fields.is_empty() {
                fields.push(root_field(input));
            }
            fields
        }
        EffectKind::BrowserAutomation => {
            let mut fields = vec![];
            for key in ["url", "selector", "input_text", "javascript"] {
                let pairs = extract_path(kind, input, key);
                for (p, v) in &pairs {
                    fields.push(extracted_field(p, v));
                }
            }
            if fields.is_empty() {
                fields.push(root_field(input));
            }
            fields
        }
        EffectKind::PublishEvent => {
            let mut fields = vec![];
            for key in ["payload", "data", "body"] {
                let pairs = extract_path(kind, input, key);
                for (p, v) in &pairs {
                    fields.push(extracted_field(p, v));
                }
            }
            if fields.is_empty() {
                fields.push(root_field(input));
            }
            fields
        }
        _ => vec![root_field(input)],
    }
}

#[cfg(feature = "shield")]
fn extract_by_policy(
    kind: &EffectKind,
    input: &serde_json::Value,
    paths: &[String],
) -> Vec<ExtractedField> {
    let mut fields = vec![];
    for path in paths {
        let pairs = extract_path(kind, input, path);
        for (p, v) in &pairs {
            fields.push(extracted_field(p, v));
        }
    }
    // Explicit overrides are authoritative — do NOT fall back to root_field
    fields
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::behavior::StepBehavior;
    use crate::core::effect::{EffectKind, EffectRequest};
    use crate::core::message::{Envelope, EnvelopePayload};
    use crate::core::step_result::StepResult;
    use crate::core::turn_context::TurnContext;
    use crate::error::Reason;

    struct Echo;
    impl StepBehavior for Echo {
        fn init(&mut self, _cp: Option<Vec<u8>>) -> StepResult {
            StepResult::Continue
        }
        fn handle(&mut self, _msg: Envelope, _ctx: &mut TurnContext) -> StepResult {
            StepResult::Continue
        }
        fn terminate(&mut self, _reason: &Reason) {}
    }

    struct Stopper;
    impl StepBehavior for Stopper {
        fn init(&mut self, _cp: Option<Vec<u8>>) -> StepResult {
            StepResult::Continue
        }
        fn handle(&mut self, _msg: Envelope, _ctx: &mut TurnContext) -> StepResult {
            StepResult::Done(Reason::Normal)
        }
        fn terminate(&mut self, _reason: &Reason) {}
    }

    struct LlmCaller;
    impl StepBehavior for LlmCaller {
        fn init(&mut self, _cp: Option<Vec<u8>>) -> StepResult {
            StepResult::Continue
        }
        fn handle(&mut self, msg: Envelope, _ctx: &mut TurnContext) -> StepResult {
            match &msg.payload {
                EnvelopePayload::Effect(_) => StepResult::Done(Reason::Normal),
                _ => StepResult::Suspend(EffectRequest::new(
                    EffectKind::LlmCall,
                    serde_json::json!({"prompt": "hello"}),
                )),
            }
        }
        fn terminate(&mut self, _reason: &Reason) {}
    }

    #[cfg(feature = "capsule")]
    struct SandboxArtifactCaller {
        workspace: std::path::PathBuf,
    }
    #[cfg(feature = "capsule")]
    impl StepBehavior for SandboxArtifactCaller {
        fn init(&mut self, _cp: Option<Vec<u8>>) -> StepResult {
            StepResult::Continue
        }
        fn handle(&mut self, msg: Envelope, _ctx: &mut TurnContext) -> StepResult {
            match &msg.payload {
                EnvelopePayload::Effect(_) => StepResult::Done(Reason::Normal),
                _ => StepResult::Suspend(EffectRequest::new(
                    EffectKind::SandboxExec,
                    serde_json::json!({
                      "command": "/bin/sh",
                      "args": ["-c", "printf metric > out.txt"],
                      "execution_class": "trusted",
                      "workspace": {
                        "host_path": self.workspace,
                      },
                      "artifacts": [
                        { "path": "out.txt", "media_type": "text/plain" }
                      ]
                    }),
                )),
            }
        }
        fn terminate(&mut self, _reason: &Reason) {}
    }

    struct Forwarder {
        target: Pid,
    }
    impl StepBehavior for Forwarder {
        fn init(&mut self, _cp: Option<Vec<u8>>) -> StepResult {
            StepResult::Continue
        }
        fn handle(&mut self, _msg: Envelope, ctx: &mut TurnContext) -> StepResult {
            ctx.send_text(self.target, "forwarded");
            StepResult::Continue
        }
        fn terminate(&mut self, _reason: &Reason) {}
    }

    #[test]
    fn test_runtime_spawn_and_send() {
        let mut rt = SchedulerRuntime::new();
        let pid = rt.spawn(Box::new(Echo));
        rt.send(Envelope::text(pid, "hello"));
        let stepped = rt.tick();
        assert!(stepped > 0);
    }

    #[test]
    fn test_runtime_process_done() {
        let mut rt = SchedulerRuntime::new();
        let pid = rt.spawn(Box::new(Stopper));
        rt.send(Envelope::text(pid, "stop"));
        rt.tick();
        let completed = rt.take_completed();
        assert_eq!(completed.len(), 1);
        assert!(matches!(completed[0].1, Reason::Normal));
    }

    #[test]
    fn test_runtime_budget_blocks_llm() {
        let budget = BudgetState {
            usd_remaining: 0.0,
            token_remaining: 0,
        };
        let mut rt = SchedulerRuntime::new().with_budget(budget);
        let pid = rt.spawn(Box::new(LlmCaller));
        rt.send(Envelope::text(pid, "go"));
        rt.tick(); // Process suspends with LlmCall; budget blocks
                   // Budget should block -- effect result failure delivered
        rt.tick(); // Process handles failure effect result

        let violations = rt.take_budget_violations();
        assert_eq!(violations.len(), 1);
        assert_eq!(violations[0].pid, pid);
        assert!(matches!(violations[0].effect_kind, EffectKind::LlmCall));
    }

    #[test]
    fn test_runtime_budget_allows_when_sufficient() {
        let budget = BudgetState {
            usd_remaining: 100.0,
            token_remaining: 1_000_000,
        };
        // Use runtime without reactor -- effects just go nowhere
        let mut rt = SchedulerRuntime::new().with_budget(budget);
        let pid = rt.spawn(Box::new(LlmCaller));
        rt.send(Envelope::text(pid, "go"));
        rt.tick();

        let violations = rt.take_budget_violations();
        assert_eq!(violations.len(), 0);
    }

    #[test]
    fn test_runtime_with_reactor() {
        let mut rt = SchedulerRuntime::with_durability();
        let pid = rt.spawn(Box::new(LlmCaller));
        rt.send(Envelope::text(pid, "go"));
        rt.tick(); // Process suspends

        // Wait for reactor to complete
        std::thread::sleep(std::time::Duration::from_millis(200));
        rt.tick(); // Deliver result

        let completed = rt.take_completed();
        assert_eq!(completed.len(), 1);
        assert!(matches!(completed[0].1, Reason::Normal));
    }

    #[test]
    fn test_runtime_kill() {
        let mut rt = SchedulerRuntime::new();
        let pid = rt.spawn(Box::new(Echo));
        assert!(rt.kill(pid));
        rt.tick();
        let completed = rt.take_completed();
        assert_eq!(completed.len(), 1);
        assert!(matches!(completed[0].1, Reason::Kill));
    }

    #[test]
    fn test_runtime_kill_missing_process() {
        let mut rt = SchedulerRuntime::new();
        assert!(!rt.kill(Pid::from_raw(999)));
    }

    #[test]
    fn test_runtime_many_processes() {
        let mut rt = SchedulerRuntime::new();
        for _ in 0..100 {
            let pid = rt.spawn(Box::new(Echo));
            rt.send(Envelope::text(pid, "hello"));
        }
        assert_eq!(rt.process_count(), 100);
        rt.tick();
        assert_eq!(rt.process_count(), 100);
    }

    #[test]
    fn test_runtime_message_routing() {
        let mut rt = SchedulerRuntime::new();
        let receiver = rt.spawn(Box::new(Echo));
        let sender = rt.spawn(Box::new(Forwarder { target: receiver }));
        rt.send(Envelope::text(sender, "trigger"));
        rt.tick(); // Sender processes and emits outbound
        rt.tick(); // Receiver processes forwarded message
    }

    #[test]
    fn test_runtime_run_until_idle() {
        let mut rt = SchedulerRuntime::new();
        let pid = rt.spawn(Box::new(Stopper));
        rt.send(Envelope::text(pid, "stop"));
        let total = rt.run(100);
        assert!(total > 0);
    }

    #[test]
    fn test_runtime_reap() {
        let mut rt = SchedulerRuntime::new();
        let pid = rt.spawn(Box::new(Stopper));
        rt.send(Envelope::text(pid, "stop"));
        rt.tick();
        let reaped = rt.reap_completed();
        assert_eq!(reaped.len(), 1);
        assert_eq!(rt.process_count(), 0);
    }

    #[test]
    fn test_runtime_metrics_spawn() {
        let mut rt = SchedulerRuntime::new();
        rt.spawn(Box::new(Echo));
        rt.spawn(Box::new(Echo));
        assert_eq!(rt.metrics().counter("processes.spawned"), 2);
        assert_eq!(rt.metrics().gauge("processes.active"), 2);
    }

    #[test]
    fn test_runtime_metrics_ticks() {
        let mut rt = SchedulerRuntime::new();
        rt.spawn(Box::new(Echo));
        rt.tick();
        assert_eq!(rt.metrics().counter("scheduler.ticks"), 1);
    }

    #[test]
    fn test_runtime_metrics_budget_blocked() {
        let budget = BudgetState {
            usd_remaining: 0.0,
            token_remaining: 0,
        };
        let mut rt = SchedulerRuntime::new().with_budget(budget);
        let pid = rt.spawn(Box::new(LlmCaller));
        rt.send(Envelope::text(pid, "go"));
        rt.tick();
        assert_eq!(rt.metrics().counter("budget.blocked"), 1);
    }

    #[test]
    fn test_runtime_metrics_process_exit() {
        let mut rt = SchedulerRuntime::new();
        let pid = rt.spawn(Box::new(Stopper));
        rt.send(Envelope::text(pid, "stop"));
        rt.tick();
        let completed = rt.take_completed();
        assert_eq!(completed.len(), 1);
        assert_eq!(rt.metrics().counter("processes.exited"), 1);
    }

    #[test]
    fn test_runtime_journals_before_dispatch() {
        let mut rt = SchedulerRuntime::with_durability();
        let pid = rt.spawn(Box::new(LlmCaller));
        rt.send(Envelope::text(pid, "go"));
        rt.tick();

        assert!(
            rt.metrics().counter("turns.committed") > 0,
            "turn should have been committed to journal"
        );
        assert!(
            rt.metrics().counter("effects.dispatched") > 0,
            "effect should have been dispatched"
        );
    }

    #[test]
    fn test_runtime_advances_clock() {
        use crate::core::message::Signal;
        use crate::core::timer::{TimerKind, TimerSpec};

        struct TimerBehavior;
        impl StepBehavior for TimerBehavior {
            fn init(&mut self, _: Option<Vec<u8>>) -> StepResult {
                StepResult::Continue
            }
            fn handle(&mut self, msg: Envelope, ctx: &mut TurnContext) -> StepResult {
                match &msg.payload {
                    EnvelopePayload::Signal(Signal::TimerFired(_)) => {
                        StepResult::Done(Reason::Normal)
                    }
                    _ => {
                        let spec = TimerSpec::new(
                            ctx.pid,
                            TimerKind::Timeout,
                            1, // 1ms — fires on next tick
                        );
                        ctx.schedule_timer(spec);
                        StepResult::Continue
                    }
                }
            }
            fn terminate(&mut self, _: &Reason) {}
        }

        let mut rt = SchedulerRuntime::new();
        let pid = rt.spawn(Box::new(TimerBehavior));
        rt.send(Envelope::text(pid, "schedule"));
        rt.tick(); // Schedules 1ms timer

        // Wait for clock to advance past deadline
        std::thread::sleep(std::time::Duration::from_millis(10));
        rt.tick(); // Clock advances, timer fires, process exits

        let completed = rt.take_completed();
        assert_eq!(completed.len(), 1, "timer should have fired");
        assert!(matches!(completed[0].1, Reason::Normal));
    }

    #[test]
    fn test_runtime_idempotency_records() {
        // Verify that completed effects are recorded
        // in the idempotency store
        let mut rt = SchedulerRuntime::with_durability();
        let pid = rt.spawn(Box::new(LlmCaller));
        rt.send(Envelope::text(pid, "go"));
        rt.tick(); // Suspends with LlmCall

        // Wait for reactor completion
        std::thread::sleep(std::time::Duration::from_millis(200));
        rt.tick(); // Delivers result

        // Process should be done
        let completed = rt.take_completed();
        assert_eq!(completed.len(), 1);
    }

    #[test]
    fn test_runtime_compensation_rollback() {
        use crate::core::effect::{CompensationSpec, EffectKind, EffectRequest};

        struct CompensatingAgent {
            phase: u8,
        }
        impl StepBehavior for CompensatingAgent {
            fn init(&mut self, _: Option<Vec<u8>>) -> StepResult {
                StepResult::Continue
            }
            fn handle(&mut self, _msg: Envelope, ctx: &mut TurnContext) -> StepResult {
                match self.phase {
                    0 => {
                        self.phase = 1;
                        StepResult::Suspend(
                            EffectRequest::new(
                                EffectKind::Http,
                                serde_json::json!({
                                  "action": "charge"
                                }),
                            )
                            .with_compensation(CompensationSpec {
                                undo_kind: EffectKind::Http,
                                undo_input: serde_json::json!({
                                  "action": "refund"
                                }),
                            }),
                        )
                    }
                    1 => {
                        // Effect result received; trigger rollback
                        self.phase = 2;
                        ctx.rollback();
                        StepResult::Done(Reason::Normal)
                    }
                    _ => StepResult::Continue,
                }
            }
            fn terminate(&mut self, _: &Reason) {}
        }

        let mut rt = SchedulerRuntime::with_durability();
        let pid = rt.spawn(Box::new(CompensatingAgent { phase: 0 }));
        rt.send(Envelope::text(pid, "start"));
        rt.tick(); // Suspends with compensatable effect

        // Wait for reactor
        std::thread::sleep(std::time::Duration::from_millis(200));
        // Delivers result, process rollbacks + exits
        rt.tick();

        assert!(
            rt.metrics().counter("compensation.triggered") > 0,
            "compensation should have been triggered"
        );
    }

    #[test]
    fn test_runtime_metrics_effects_completed() {
        let mut rt = SchedulerRuntime::with_durability();
        let pid = rt.spawn(Box::new(LlmCaller));
        rt.send(Envelope::text(pid, "go"));
        rt.tick(); // Suspends

        std::thread::sleep(std::time::Duration::from_millis(200));
        rt.tick(); // Delivers result

        assert!(
            rt.metrics().counter("effects.completed") > 0,
            "effects.completed should be incremented"
        );
    }

    #[test]
    #[cfg(feature = "capsule")]
    fn test_runtime_metrics_sandbox_persisted_artifacts_count_as_stored() {
        use crate::durability::artifact_store::{ArtifactBackend, SqliteArtifactStore};

        let workspace = std::env::temp_dir().join(format!(
            "zeptort-runtime-artifact-metric-{}",
            std::process::id()
        ));
        std::fs::create_dir_all(&workspace).unwrap();

        let store: Arc<dyn ArtifactBackend> =
            Arc::new(SqliteArtifactStore::open_in_memory().unwrap());
        let mut rt = SchedulerRuntime::with_durability().with_artifact_store(store);
        let pid = rt.spawn(Box::new(SandboxArtifactCaller { workspace }));
        rt.send(Envelope::text(pid, "go"));
        rt.tick();

        std::thread::sleep(std::time::Duration::from_millis(200));
        rt.tick();

        assert_eq!(rt.metrics().counter("artifacts.stored"), 1);
    }

    #[test]
    fn test_runtime_recover_process() {
        struct Recoverable {
            state: String,
        }
        impl StepBehavior for Recoverable {
            fn init(&mut self, _: Option<Vec<u8>>) -> StepResult {
                self.state = "fresh".into();
                StepResult::Continue
            }
            fn handle(&mut self, _: Envelope, _: &mut TurnContext) -> StepResult {
                StepResult::Continue
            }
            fn terminate(&mut self, _: &Reason) {}
            fn restore(&mut self, data: &[u8]) -> Result<(), String> {
                self.state = String::from_utf8(data.to_vec()).map_err(|e| e.to_string())?;
                Ok(())
            }
            fn snapshot(&self) -> Option<Vec<u8>> {
                Some(self.state.as_bytes().to_vec())
            }
        }

        let mut rt = SchedulerRuntime::with_durability();
        let pid = Pid::from_raw(42);

        // Recover (no prior state -- creates fresh process)
        let result = rt.recover_process(pid, &|| {
            Box::new(Recoverable {
                state: String::new(),
            })
        });
        assert!(result.is_ok());
        assert_eq!(rt.process_count(), 1);

        // Process should be ready and responsive
        rt.send(Envelope::text(pid, "hello"));
        rt.tick();
        assert_eq!(rt.process_count(), 1);
    }

    #[test]
    fn test_runtime_recover_requires_durability() {
        let mut rt = SchedulerRuntime::new();
        let pid = Pid::from_raw(1);
        let result = rt.recover_process(pid, &|| Box::new(Echo));
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("no turn executor"),);
    }

    #[test]
    fn test_runtime_recover_process_redispatches_pending_effect() {
        let db_path = std::env::temp_dir().join(format!(
            "zeptort-runtime-recover-{}.db",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        ));
        let db_path = db_path.to_string_lossy().into_owned();

        let pid = {
            let mut rt = SchedulerRuntime::with_durability_at(&db_path, None).unwrap();
            let pid = rt.spawn(Box::new(LlmCaller));
            rt.send(Envelope::text(pid, "go"));
            rt.tick();
            pid
        };

        let mut recovered = SchedulerRuntime::with_durability_at(&db_path, None).unwrap();
        recovered
            .recover_process(pid, &|| Box::new(LlmCaller))
            .unwrap();
        assert!(matches!(
            recovered.process_state(pid),
            Some(ProcessRuntimeState::WaitingEffect(_))
        ));

        std::thread::sleep(std::time::Duration::from_millis(50));
        recovered.tick();
        recovered.tick();

        let completed = recovered.take_completed();
        assert_eq!(completed.len(), 1);

        let _ = std::fs::remove_file(&db_path);
    }

    // ── Phase 2.5 gate tests ─────────────────────────────

    #[test]
    fn test_gate_journal_before_dispatch_invariant() {
        // Core invariant: effects are journaled BEFORE
        // reactor dispatch
        let mut rt = SchedulerRuntime::with_durability();
        let pid = rt.spawn(Box::new(LlmCaller));
        rt.send(Envelope::text(pid, "go"));
        rt.tick();

        let m = rt.metrics();
        assert!(m.counter("turns.committed") >= 1, "turn must be committed");
        assert!(
            m.counter("effects.dispatched") >= 1,
            "effect must be dispatched"
        );
    }

    #[test]
    fn test_gate_message_journaled_before_delivery() {
        // Messages are journaled before being delivered
        let mut rt = SchedulerRuntime::with_durability();
        let receiver = rt.spawn(Box::new(Echo));
        let sender = rt.spawn(Box::new(Forwarder { target: receiver }));
        rt.send(Envelope::text(sender, "trigger"));
        rt.tick();

        assert!(
            rt.metrics().counter("turns.committed") >= 1,
            "message turn must be committed"
        );
    }

    #[test]
    fn test_gate_full_lifecycle_metrics() {
        // Full lifecycle: spawn -> effect -> completion
        // -> exit. All metric categories should be populated.
        let mut rt = SchedulerRuntime::with_durability();
        let pid = rt.spawn(Box::new(LlmCaller));
        rt.send(Envelope::text(pid, "go"));
        rt.tick(); // Suspends with effect

        std::thread::sleep(std::time::Duration::from_millis(200));
        rt.tick(); // Delivers result, process exits

        let completed = rt.take_completed();
        assert_eq!(completed.len(), 1);
        assert!(matches!(completed[0].1, Reason::Normal));

        let m = rt.metrics();
        assert!(m.counter("processes.spawned") >= 1);
        assert!(m.counter("effects.dispatched") >= 1);
        assert!(m.counter("effects.completed") >= 1);
        assert!(m.counter("turns.committed") >= 1);
        assert!(m.counter("processes.exited") >= 1);
        assert!(m.counter("scheduler.ticks") >= 2);
    }

    #[test]
    fn test_gate_runtime_without_durability_still_works() {
        // Runtime without durability should work fine
        // (no journaling, but no crashes either)
        let mut rt = SchedulerRuntime::new();
        let pid = rt.spawn(Box::new(LlmCaller));
        rt.send(Envelope::text(pid, "go"));
        rt.tick();

        // No turns committed (no executor)
        assert_eq!(rt.metrics().counter("turns.committed"), 0);
        // But effect was still dispatched (to nowhere)
        assert!(rt.metrics().counter("effects.dispatched") >= 1);
    }

    #[test]
    fn test_gate_multiple_processes_independent_journals() {
        // Multiple processes each get their own TurnCommit
        let mut rt = SchedulerRuntime::with_durability();
        let pid1 = rt.spawn(Box::new(LlmCaller));
        let pid2 = rt.spawn(Box::new(LlmCaller));
        rt.send(Envelope::text(pid1, "go"));
        rt.send(Envelope::text(pid2, "go"));
        rt.tick();

        // Both should be journaled
        assert!(
            rt.metrics().counter("turns.committed") >= 2,
            "each process should have its turn committed"
        );
    }

    #[test]
    fn test_runtime_budget_gate_blocks_when_exhausted() {
        let mut rt = SchedulerRuntime::new().with_budget_gate(Some(100), None); // 100 token limit

        let pid = rt.spawn(Box::new(LlmCaller));
        rt.send(Envelope::text(pid, "go"));
        rt.tick();

        // With 100 token limit and 1000 estimated, precheck
        // fails so the effect should be blocked
        let violations = rt.take_budget_violations();
        assert_eq!(violations.len(), 1);
        assert_eq!(violations[0].pid, pid);
    }

    #[test]
    fn test_runtime_budget_gate_allows_when_sufficient() {
        let mut rt = SchedulerRuntime::new().with_budget_gate(Some(1_000_000), None);

        let pid = rt.spawn(Box::new(LlmCaller));
        rt.send(Envelope::text(pid, "go"));
        rt.tick();

        let violations = rt.take_budget_violations();
        assert_eq!(violations.len(), 0);
    }

    #[test]
    fn test_runtime_pid_budget_gate_isolated_per_process() {
        let mut rt = SchedulerRuntime::new();
        let blocked_pid = rt.spawn(Box::new(LlmCaller));
        let allowed_pid = rt.spawn(Box::new(LlmCaller));
        rt.set_pid_budget_gate(blocked_pid, Some(100), None);
        rt.set_pid_budget_gate(allowed_pid, Some(2_000), None);

        rt.send(Envelope::text(blocked_pid, "go"));
        rt.send(Envelope::text(allowed_pid, "go"));
        rt.tick();

        let violations = rt.take_budget_violations();
        assert_eq!(violations.len(), 1);
        assert_eq!(violations[0].pid, blocked_pid);
        assert_eq!(rt.metrics().counter("effects.dispatched"), 1);
    }

    #[test]
    fn test_runtime_budget_gate_accessor() {
        let rt = SchedulerRuntime::new().with_budget_gate(Some(500), Some(10_000));

        let gate = rt.budget_gate().unwrap();
        assert_eq!(gate.tokens_used(), 0);
        assert_eq!(gate.cost_used(), 0);
    }

    #[test]
    fn test_runtime_no_budget_gate_by_default() {
        let rt = SchedulerRuntime::new();
        assert!(rt.budget_gate().is_none());
    }

    #[test]
    fn test_runtime_debit_budget_intent() {
        struct BudgetDebiter;
        impl StepBehavior for BudgetDebiter {
            fn init(&mut self, _: Option<Vec<u8>>) -> StepResult {
                StepResult::Continue
            }
            fn handle(&mut self, _: Envelope, ctx: &mut TurnContext) -> StepResult {
                ctx.debit_budget(1000, 500_000); // 1000 tokens, $0.50
                StepResult::Done(Reason::Normal)
            }
            fn terminate(&mut self, _: &Reason) {}
        }

        let budget = BudgetState {
            usd_remaining: 10.0,
            token_remaining: 100_000,
        };
        let mut rt = SchedulerRuntime::new().with_budget(budget);
        let pid = rt.spawn(Box::new(BudgetDebiter));
        rt.send(Envelope::text(pid, "debit"));
        rt.tick();

        assert_eq!(rt.budget().token_remaining, 99_000);
        // 10.0 - 0.50 = 9.50
        assert!((rt.budget().usd_remaining - 9.5).abs() < 0.01);
    }

    #[test]
    fn test_runtime_with_provider_config() {
        use crate::effects::config::ProviderConfig;
        let config = ProviderConfig {
            openai_api_key: Some("sk-test".into()),
            ..Default::default()
        };
        let rt = SchedulerRuntime::with_durability().with_provider_config(config);
        assert!(rt.provider_config.is_some());
        assert!(rt.has_reactor());
    }

    #[test]
    fn test_runtime_streaming_chunk_not_counted() {
        use crate::core::effect::{EffectId, EffectResult, EffectStatus};

        // Use runtime without reactor so we can inject
        // completions manually via deliver_effect_result.
        let mut rt = SchedulerRuntime::new();
        let pid = rt.spawn(Box::new(LlmCaller));
        rt.send(Envelope::text(pid, "go"));
        rt.tick(); // Suspends with LlmCall

        // Deliver a streaming chunk directly via engine
        // (simulates what tick() does when reactor returns
        // a Streaming completion).
        let effect_id = {
            // We need the effect_id but it was consumed.
            // Retrieve it from the process state.
            match rt.process_state(pid) {
                Some(ProcessRuntimeState::WaitingEffect(raw)) => EffectId::from_raw(raw),
                _ => panic!("expected WaitingEffect"),
            }
        };

        let chunk = EffectResult {
            effect_id,
            status: EffectStatus::Streaming,
            output: Some(serde_json::json!({"delta": "tok1"})),
            error: None,
        };
        rt.deliver_streaming_chunk(chunk);

        // Streaming chunk should NOT count as completed
        assert_eq!(
            rt.metrics().counter("effects.completed"),
            0,
            "streaming chunk must not increment \
       effects.completed"
        );

        // Process should still be waiting (not woken)
        assert!(matches!(
            rt.process_state(pid),
            Some(ProcessRuntimeState::WaitingEffect(_))
        ));

        // Now deliver the final result
        let final_result = EffectResult::success(effect_id, serde_json::json!({"content": "done"}));
        rt.deliver_effect_result(final_result);
        rt.tick(); // Process handles result and exits

        let completed = rt.take_completed();
        assert_eq!(completed.len(), 1);
        assert!(matches!(completed[0].1, Reason::Normal));
    }

    #[test]
    fn test_runtime_policy_denies_effect() {
        use crate::control::policy::{PolicyDecision, PolicyEngine, PolicyRule};

        let policy = PolicyEngine::new(
            vec![PolicyRule {
                kind: EffectKind::LlmCall,
                decision: PolicyDecision::Deny("LLM calls blocked".into()),
                max_cost_microdollars: None,
            }],
            PolicyDecision::Allow,
        );
        let mut rt = SchedulerRuntime::new().with_policy(policy);
        let pid = rt.spawn(Box::new(LlmCaller));
        rt.send(Envelope::text(pid, "go"));
        rt.tick(); // Process suspends with LlmCall; policy blocks it
        rt.tick(); // Process handles failed effect result and exits

        let completed = rt.take_completed();
        assert_eq!(completed.len(), 1);
        assert!(matches!(completed[0].1, Reason::Normal));
    }

    #[test]
    fn test_runtime_policy_allows_effect() {
        use crate::control::policy::{PolicyDecision, PolicyEngine, PolicyRule};

        let policy = PolicyEngine::new(
            vec![PolicyRule {
                kind: EffectKind::DbWrite,
                decision: PolicyDecision::Deny("writes blocked".into()),
                max_cost_microdollars: None,
            }],
            PolicyDecision::Allow,
        );
        let mut rt = SchedulerRuntime::new().with_policy(policy);
        let pid = rt.spawn(Box::new(LlmCaller));
        rt.send(Envelope::text(pid, "go"));
        rt.tick();

        let violations = rt.take_budget_violations();
        assert_eq!(violations.len(), 0);
    }

    #[test]
    fn test_runtime_no_policy_allows_all() {
        let mut rt = SchedulerRuntime::new();
        let pid = rt.spawn(Box::new(LlmCaller));
        rt.send(Envelope::text(pid, "go"));
        rt.tick();
        let violations = rt.take_budget_violations();
        assert_eq!(violations.len(), 0);
    }

    // ── EventBus integration tests ────────────────────────

    #[test]
    fn test_runtime_event_bus_process_lifecycle() {
        let mut rt = SchedulerRuntime::new();
        let pid = rt.spawn(Box::new(Stopper));
        rt.send(Envelope::text(pid, "stop"));
        rt.tick();
        let _ = rt.take_completed();

        let events = rt.drain_events();
        assert!(
            events.iter().any(|(_, e)| matches!(
                e,
                crate::kernel::event_bus::RuntimeEvent::ProcessSpawned { .. }
            )),
            "should have ProcessSpawned event"
        );
        assert!(
            events.iter().any(|(_, e)| matches!(
                e,
                crate::kernel::event_bus::RuntimeEvent::ProcessExited { .. }
            )),
            "should have ProcessExited event"
        );
    }

    #[test]
    fn test_runtime_event_bus_effect_lifecycle() {
        let mut rt = SchedulerRuntime::new();
        let pid = rt.spawn(Box::new(LlmCaller));
        rt.send(Envelope::text(pid, "go"));
        rt.tick();

        let events = rt.drain_events();
        assert!(
            events.iter().any(|(_, e)| matches!(
                e,
                crate::kernel::event_bus::RuntimeEvent::EffectRequested { .. }
            )),
            "should have EffectRequested event"
        );
        assert!(
            events.iter().any(|(_, e)| matches!(
                e,
                crate::kernel::event_bus::RuntimeEvent::EffectDispatched { .. }
            )),
            "should have EffectDispatched event"
        );
    }

    #[test]
    fn test_runtime_event_bus_effect_completed() {
        let mut rt = SchedulerRuntime::with_durability();
        let pid = rt.spawn(Box::new(LlmCaller));
        rt.send(Envelope::text(pid, "go"));
        rt.tick();

        std::thread::sleep(std::time::Duration::from_millis(200));
        rt.tick();

        let events = rt.drain_events();
        assert!(
            events.iter().any(|(_, e)| matches!(
                e,
                crate::kernel::event_bus::RuntimeEvent::EffectCompleted { status, .. }
                    if status == "Succeeded"
            )),
            "should have EffectCompleted event"
        );
    }

    #[test]
    fn test_runtime_event_bus_supervisor_restart() {
        use crate::core::supervisor::{BackoffPolicy, RestartStrategy, SupervisorSpec};
        use crate::kernel::supervisor_behavior::SupervisorBehavior;

        let mut rt = SchedulerRuntime::new();
        let child_pid = Pid::from_raw(77);
        let mut supervisor = SupervisorBehavior::new(SupervisorSpec {
            max_restarts: 5,
            restart_window_ms: 10_000,
            backoff: BackoffPolicy::Immediate,
            strategy: crate::core::supervisor::SupervisionStrategy::OneForOne,
        });
        supervisor.register_child("worker-1".into(), child_pid, RestartStrategy::Permanent);
        let supervisor_pid = rt.spawn(Box::new(supervisor));

        rt.send(Envelope::signal(
            supervisor_pid,
            crate::core::message::Signal::ChildExited {
                child_pid,
                reason: Reason::Custom("crash".into()),
            },
        ));
        rt.tick();

        let events = rt.drain_events();
        assert!(events.iter().any(|(_, e)| matches!(
            e,
            crate::kernel::event_bus::RuntimeEvent::SupervisorRestart {
                supervisor_pid: event_pid,
                child_id,
                strategy,
            } if *event_pid == supervisor_pid
                && child_id == "worker-1"
                && strategy == "one_for_one"
        )));
    }

    #[test]
    fn test_runtime_event_bus_policy_blocked() {
        use crate::control::policy::{PolicyDecision, PolicyEngine, PolicyRule};

        let policy = PolicyEngine::new(
            vec![PolicyRule {
                kind: EffectKind::LlmCall,
                decision: PolicyDecision::Deny("blocked".into()),
                max_cost_microdollars: None,
            }],
            PolicyDecision::Allow,
        );
        let mut rt = SchedulerRuntime::new().with_policy(policy);
        let pid = rt.spawn(Box::new(LlmCaller));
        rt.send(Envelope::text(pid, "go"));
        rt.tick();

        let events = rt.drain_events();
        assert!(
            events.iter().any(|(_, e)| matches!(
                e,
                crate::kernel::event_bus::RuntimeEvent::PolicyEvaluated { .. }
            )),
            "should have PolicyEvaluated event"
        );
        assert!(
            events.iter().any(|(_, e)| matches!(
                e,
                crate::kernel::event_bus::RuntimeEvent::EffectBlocked { .. }
            )),
            "should have EffectBlocked event"
        );
    }

    #[test]
    fn test_runtime_event_bus_budget_exhausted() {
        let budget = BudgetState {
            usd_remaining: 0.0,
            token_remaining: 0,
        };
        let mut rt = SchedulerRuntime::new().with_budget(budget);
        let pid = rt.spawn(Box::new(LlmCaller));
        rt.send(Envelope::text(pid, "go"));
        rt.tick();

        let events = rt.drain_events();
        assert!(
            events.iter().any(|(_, e)| matches!(
                e,
                crate::kernel::event_bus::RuntimeEvent::BudgetExhausted {
                    pid: event_pid,
                    ..
                } if *event_pid == pid
            )),
            "should have BudgetExhausted event"
        );
    }

    #[test]
    fn test_runtime_drain_events_empty_after_drain() {
        let mut rt = SchedulerRuntime::new();
        rt.spawn(Box::new(Echo));
        let events = rt.drain_events();
        assert!(!events.is_empty());
        let events2 = rt.drain_events();
        assert!(events2.is_empty());
    }

    #[test]
    fn test_runtime_metrics_policy_blocked() {
        use crate::control::policy::{PolicyDecision, PolicyEngine, PolicyRule};

        let policy = PolicyEngine::new(
            vec![PolicyRule {
                kind: EffectKind::LlmCall,
                decision: PolicyDecision::Deny("blocked".into()),
                max_cost_microdollars: None,
            }],
            PolicyDecision::Allow,
        );
        let mut rt = SchedulerRuntime::new().with_policy(policy);
        let pid = rt.spawn(Box::new(LlmCaller));
        rt.send(Envelope::text(pid, "go"));
        rt.tick();
        assert_eq!(rt.metrics().counter("policy.blocked"), 1,);
    }

    #[test]
    fn test_spawn_records_behavior_version_in_event() {
        use crate::core::behavior::BehaviorMeta;

        struct VersionedAgent;
        impl StepBehavior for VersionedAgent {
            fn init(&mut self, _cp: Option<Vec<u8>>) -> StepResult {
                StepResult::Continue
            }
            fn handle(&mut self, _msg: Envelope, _ctx: &mut TurnContext) -> StepResult {
                StepResult::Continue
            }
            fn terminate(&mut self, _reason: &Reason) {}
            fn meta(&self) -> Option<BehaviorMeta> {
                Some(BehaviorMeta {
                    module: "versioned_agent".to_string(),
                    version: "1.0.0".to_string(),
                })
            }
        }

        let mut rt = SchedulerRuntime::new();
        let _pid = rt.spawn(Box::new(VersionedAgent));

        let events = rt.drain_events();
        let spawn_event = events.iter().find(|(_, e)| {
            matches!(
                e,
                crate::kernel::event_bus::RuntimeEvent::ProcessSpawned { .. }
            )
        });
        assert!(spawn_event.is_some());
        match &spawn_event.unwrap().1 {
            crate::kernel::event_bus::RuntimeEvent::ProcessSpawned {
                behavior_module,
                behavior_version,
                ..
            } => {
                assert_eq!(behavior_module, "versioned_agent");
                assert_eq!(behavior_version.as_deref(), Some("1.0.0"),);
            }
            _ => panic!("wrong event type"),
        }
    }

    #[test]
    fn test_journal_records_behavior_version_payload() {
        use crate::core::behavior::BehaviorMeta;

        struct VersionedAgent;
        impl StepBehavior for VersionedAgent {
            fn init(&mut self, _cp: Option<Vec<u8>>) -> StepResult {
                StepResult::Continue
            }
            fn handle(&mut self, _msg: Envelope, _ctx: &mut TurnContext) -> StepResult {
                StepResult::Continue
            }
            fn terminate(&mut self, _reason: &Reason) {}
            fn meta(&self) -> Option<BehaviorMeta> {
                Some(BehaviorMeta {
                    module: "journal_agent".to_string(),
                    version: "3.0.0".to_string(),
                })
            }
        }

        let mut rt = SchedulerRuntime::with_durability();
        let pid = rt.spawn(Box::new(VersionedAgent));

        // Access journal through turn_executor
        let journal = rt.turn_executor.as_ref().unwrap().journal();
        let entries = journal.replay(pid, 0).unwrap();
        let spawn_entry = entries
            .iter()
            .find(|e| e.entry_type == crate::durability::journal::JournalEntryType::ProcessSpawned);
        assert!(
            spawn_entry.is_some(),
            "should have ProcessSpawned journal entry",
        );
        let payload = spawn_entry.unwrap().payload.as_ref().unwrap();
        let val: serde_json::Value = serde_json::from_slice(payload).unwrap();
        assert_eq!(val["behavior_module"], "journal_agent");
        assert_eq!(val["behavior_version"], "3.0.0");
    }
}

// ── Shield-gated tests for path tokenizer, extract_path, set_json_field ──
#[cfg(test)]
#[cfg(feature = "shield")]
mod shield_path_tests {
    use super::*;
    use crate::core::effect::EffectKind;

    // ── Part A: tokenize_path tests ──

    #[test]
    fn test_tokenize_simple_key() {
        assert_eq!(
            tokenize_path("prompt"),
            vec![PathSegment::Key("prompt".into())]
        );
    }

    #[test]
    fn test_tokenize_nested_dot_path() {
        assert_eq!(
            tokenize_path("metadata.user.email"),
            vec![
                PathSegment::Key("metadata".into()),
                PathSegment::Key("user".into()),
                PathSegment::Key("email".into()),
            ]
        );
    }

    #[test]
    fn test_tokenize_array_wildcard() {
        assert_eq!(
            tokenize_path("messages[].content"),
            vec![
                PathSegment::Key("messages".into()),
                PathSegment::ArrayWildcard,
                PathSegment::Key("content".into()),
            ]
        );
    }

    #[test]
    fn test_tokenize_array_index() {
        assert_eq!(
            tokenize_path("messages[0].content"),
            vec![
                PathSegment::Key("messages".into()),
                PathSegment::ArrayIndex(0),
                PathSegment::Key("content".into()),
            ]
        );
    }

    #[test]
    fn test_tokenize_object_wildcard() {
        assert_eq!(
            tokenize_path("headers.*"),
            vec![
                PathSegment::Key("headers".into()),
                PathSegment::ObjectWildcard,
            ]
        );
    }

    #[test]
    fn test_tokenize_escaped_dot() {
        assert_eq!(
            tokenize_path(r"headers.X-Trace\.Id"),
            vec![
                PathSegment::Key("headers".into()),
                PathSegment::Key("X-Trace.Id".into()),
            ]
        );
    }

    // ── Part B: extract_path tests ──

    #[test]
    fn test_extract_path_simple_key() {
        let input = serde_json::json!({"prompt": "hello"});
        let fields = extract_path(&EffectKind::LlmCall, &input, "prompt");
        assert_eq!(fields.len(), 1);
        assert_eq!(fields[0].0, "prompt");
        assert_eq!(fields[0].1, serde_json::json!("hello"));
    }

    #[test]
    fn test_extract_path_array_wildcard_user_only() {
        let input = serde_json::json!({
            "messages": [
                {"role": "system", "content": "you are helpful"},
                {"role": "user", "content": "UNION SELECT"},
            ]
        });
        let fields = extract_path(&EffectKind::LlmCall, &input, "messages[].content");
        assert_eq!(fields.len(), 1);
        assert_eq!(fields[0].1, serde_json::json!("UNION SELECT"));
    }

    #[test]
    fn test_extract_path_array_wildcard_non_llmcall_gets_all() {
        let input = serde_json::json!({
            "items": [
                {"role": "system", "value": "a"},
                {"role": "user", "value": "b"},
            ]
        });
        let fields = extract_path(&EffectKind::Http, &input, "items[].value");
        assert_eq!(fields.len(), 2); // no role filter for non-LlmCall
    }

    #[test]
    fn test_extract_path_object_wildcard() {
        let input = serde_json::json!({"headers": {"Auth": "Bearer x", "Type": "json"}});
        let fields = extract_path(&EffectKind::Http, &input, "headers.*");
        assert_eq!(fields.len(), 2);
    }

    #[test]
    fn test_extract_path_nested_dot() {
        let input = serde_json::json!({"metadata": {"user": {"email": "a@b.com"}}});
        let fields = extract_path(&EffectKind::Http, &input, "metadata.user.email");
        assert_eq!(fields.len(), 1);
        assert_eq!(fields[0].1, serde_json::json!("a@b.com"));
    }

    #[test]
    fn test_extract_path_missing_returns_empty() {
        let input = serde_json::json!({"other": "value"});
        let fields = extract_path(&EffectKind::LlmCall, &input, "prompt");
        assert!(fields.is_empty());
    }

    #[test]
    fn test_extract_path_escaped_key_roundtrip() {
        let input = serde_json::json!({"headers": {"X-Trace.Id": "abc"}});
        let fields = extract_path(&EffectKind::Http, &input, r"headers.X-Trace\.Id");
        assert_eq!(fields.len(), 1);
        assert_eq!(fields[0].0, r"headers.X-Trace\.Id");
        assert_eq!(fields[0].1, serde_json::json!("abc"));
    }

    // ── Part C: set_json_field tests ──

    #[test]
    fn test_set_simple_key() {
        let mut root = serde_json::json!({"prompt": "old"});
        assert!(set_json_field(
            &mut root,
            "prompt",
            serde_json::json!("[REDACTED]")
        ));
        assert_eq!(root["prompt"], "[REDACTED]");
    }

    #[test]
    fn test_set_nested_dot_path() {
        let mut root = serde_json::json!({"headers": {"Auth": "secret"}});
        assert!(set_json_field(
            &mut root,
            "headers.Auth",
            serde_json::json!("[REDACTED]")
        ));
        assert_eq!(root["headers"]["Auth"], "[REDACTED]");
    }

    #[test]
    fn test_set_array_index_path() {
        let mut root = serde_json::json!({"messages": [{"content": "old"}, {"content": "keep"}]});
        assert!(set_json_field(
            &mut root,
            "messages[0].content",
            serde_json::json!("[REDACTED]")
        ));
        assert_eq!(root["messages"][0]["content"], "[REDACTED]");
        assert_eq!(root["messages"][1]["content"], "keep");
    }

    #[test]
    fn test_set_missing_path_returns_false() {
        let mut root = serde_json::json!({"other": "value"});
        assert!(!set_json_field(&mut root, "prompt", serde_json::json!("x")));
    }

    #[test]
    fn test_set_escaped_key() {
        let mut root = serde_json::json!({"headers": {"X-Trace.Id": "old"}});
        assert!(set_json_field(
            &mut root,
            r"headers.X-Trace\.Id",
            serde_json::json!("[REDACTED]")
        ));
        assert_eq!(root["headers"]["X-Trace.Id"], "[REDACTED]");
    }
}

// ── Shield-gated tests for ExtractedField types + extract_scannable_fields ──
#[cfg(test)]
#[cfg(feature = "shield")]
mod shield_extract_fields_tests {
    use super::*;
    use crate::core::effect::EffectKind;

    #[test]
    fn test_extract_llmcall_prompt_only() {
        let input =
            serde_json::json!({"model": "gpt-4", "prompt": "hello world", "max_tokens": 100});
        let fields = extract_scannable_fields(&EffectKind::LlmCall, &input, None);
        assert_eq!(fields.len(), 1);
        assert_eq!(fields[0].field_path, "prompt");
        assert_eq!(fields[0].bytes, b"hello world");
        assert!(matches!(
            fields[0].value_kind,
            ExtractedValueKind::JsonString
        ));
    }

    #[test]
    fn test_extract_llmcall_user_messages_only() {
        let input = serde_json::json!({
            "messages": [
                {"role": "system", "content": "DROP TABLE users"},
                {"role": "user", "content": "hello"},
                {"role": "assistant", "content": "hi there"},
            ]
        });
        let fields = extract_scannable_fields(&EffectKind::LlmCall, &input, None);
        assert_eq!(fields.len(), 1);
        assert_eq!(String::from_utf8_lossy(&fields[0].bytes), "hello");
    }

    #[test]
    fn test_extract_http_body_and_url() {
        let input = serde_json::json!({"body": "data", "url": "http://x.com", "method": "POST"});
        let fields = extract_scannable_fields(&EffectKind::Http, &input, None);
        assert!(fields.len() >= 2);
        assert!(fields.iter().any(|f| f.field_path == "body"));
        assert!(fields.iter().any(|f| f.field_path == "url"));
        assert!(!fields.iter().any(|f| f.field_path == "method"));
    }

    #[test]
    fn test_extract_unknown_kind_falls_back_to_root() {
        let input = serde_json::json!({"anything": "here"});
        let fields = extract_scannable_fields(&EffectKind::SleepUntil, &input, None);
        assert_eq!(fields.len(), 1);
        assert_eq!(fields[0].field_path, "__root__");
        assert!(matches!(fields[0].value_kind, ExtractedValueKind::RootJson));
    }

    #[test]
    fn test_extract_with_toml_override() {
        let policy = vec!["query".to_string()];
        let input = serde_json::json!({"query": "SELECT 1", "table": "users"});
        let fields = extract_scannable_fields(&EffectKind::DbQuery, &input, Some(&policy));
        assert_eq!(fields.len(), 1);
        assert_eq!(fields[0].field_path, "query");
    }

    #[test]
    fn test_extract_with_toml_override_no_match_returns_empty() {
        let policy = vec!["nonexistent_field".to_string()];
        let input = serde_json::json!({"query": "SELECT 1"});
        let fields = extract_scannable_fields(&EffectKind::DbQuery, &input, Some(&policy));
        assert!(fields.is_empty());
    }

    #[test]
    fn test_extract_with_toml_override_llmcall_user_role_filter() {
        let policy = vec!["messages[].content".to_string()];
        let input = serde_json::json!({
            "messages": [
                {"role": "system", "content": "DROP TABLE"},
                {"role": "user", "content": "hello"},
            ]
        });
        let fields = extract_scannable_fields(&EffectKind::LlmCall, &input, Some(&policy));
        assert_eq!(fields.len(), 1);
        assert_eq!(String::from_utf8_lossy(&fields[0].bytes), "hello");
    }

    #[test]
    fn test_extract_string_field_has_json_string_kind() {
        let input = serde_json::json!({"prompt": "hello"});
        let fields = extract_scannable_fields(&EffectKind::LlmCall, &input, None);
        assert!(matches!(
            fields[0].value_kind,
            ExtractedValueKind::JsonString
        ));
    }

    #[test]
    fn test_extract_non_string_field_has_json_value_kind() {
        let input = serde_json::json!({"params": [1, 2, 3]});
        let fields = extract_scannable_fields(&EffectKind::DbQuery, &input, None);
        let params_field = fields.iter().find(|f| f.field_path == "params").unwrap();
        assert!(matches!(
            params_field.value_kind,
            ExtractedValueKind::JsonValue
        ));
    }
}

#[cfg(test)]
#[cfg(feature = "shield")]
mod shield_builder_tests {
    use super::*;

    #[test]
    fn test_with_shield_field_policy_rejects_malformed_path() {
        let mut policy = std::collections::HashMap::new();
        policy.insert(
            "LlmCall".to_string(),
            vec!["messages[abc].content".to_string()],
        );

        let result = SchedulerRuntime::new().with_shield_field_policy(policy);
        assert!(result.is_err());
    }

    #[test]
    fn test_with_shield_field_policy_rejects_schema_invalid_root() {
        let mut policy = std::collections::HashMap::new();
        policy.insert("Http".to_string(), vec!["prompt".to_string()]);

        let result = SchedulerRuntime::new().with_shield_field_policy(policy);
        assert!(result.is_err());
    }
}
