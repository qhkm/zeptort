use crate::core::effect::EffectRequest;
use crate::core::message::Envelope;
use crate::pid::Pid;

use std::sync::atomic::{AtomicU64, Ordering};

static NEXT_TURN_ID: AtomicU64 = AtomicU64::new(1);

pub type TurnId = u64;

pub fn next_turn_id() -> TurnId {
    NEXT_TURN_ID.fetch_add(1, Ordering::Relaxed)
}

/// An intent emitted by a behavior handler during a turn.
/// Collected by TurnContext, committed atomically by the turn
/// executor.
pub enum TurnIntent {
    SendMessage(Envelope),
    RequestEffect(EffectRequest),
    PatchState(Vec<u8>),
    ScheduleTimer(crate::core::timer::TimerSpec),
    CancelTimer(crate::core::timer::TimerId),
    Rollback,
    Link(Pid),
    Unlink(Pid),
    Monitor(Pid),
    Demonitor(crate::link::MonitorRef),
    SpawnProcess(Box<dyn crate::core::behavior::StepBehavior>),
    DebitBudget { tokens: u64, cost_microdollars: u64 },
    EmitSupervisorRestart { child_id: String, strategy: String },
    RegisterName(String),
    UnregisterName(String),
    SendNamed { name: String, payload: String },
}

impl std::fmt::Debug for TurnIntent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TurnIntent::SendMessage(env) => f.debug_tuple("SendMessage").field(env).finish(),
            TurnIntent::RequestEffect(req) => f.debug_tuple("RequestEffect").field(req).finish(),
            TurnIntent::PatchState(data) => f.debug_tuple("PatchState").field(data).finish(),
            TurnIntent::ScheduleTimer(spec) => f.debug_tuple("ScheduleTimer").field(spec).finish(),
            TurnIntent::CancelTimer(id) => f.debug_tuple("CancelTimer").field(id).finish(),
            TurnIntent::Rollback => write!(f, "Rollback"),
            TurnIntent::Link(pid) => f.debug_tuple("Link").field(pid).finish(),
            TurnIntent::Unlink(pid) => f.debug_tuple("Unlink").field(pid).finish(),
            TurnIntent::Monitor(pid) => f.debug_tuple("Monitor").field(pid).finish(),
            TurnIntent::Demonitor(mref) => f.debug_tuple("Demonitor").field(mref).finish(),
            TurnIntent::SpawnProcess(_) => {
                write!(f, "SpawnProcess(...)")
            }
            TurnIntent::DebitBudget {
                tokens,
                cost_microdollars,
            } => f
                .debug_struct("DebitBudget")
                .field("tokens", tokens)
                .field("cost_microdollars", cost_microdollars)
                .finish(),
            TurnIntent::EmitSupervisorRestart { child_id, strategy } => f
                .debug_struct("EmitSupervisorRestart")
                .field("child_id", child_id)
                .field("strategy", strategy)
                .finish(),
            TurnIntent::RegisterName(name) => f.debug_tuple("RegisterName").field(name).finish(),
            TurnIntent::UnregisterName(name) => {
                f.debug_tuple("UnregisterName").field(name).finish()
            }
            TurnIntent::SendNamed { name, payload } => f
                .debug_struct("SendNamed")
                .field("name", name)
                .field("payload", payload)
                .finish(),
        }
    }
}

/// Context passed to behavior.handle(). Handlers emit intents
/// through this.
pub struct TurnContext {
    pub pid: Pid,
    pub turn_id: TurnId,
    intents: Vec<TurnIntent>,
}

impl TurnContext {
    pub fn new(pid: Pid) -> Self {
        Self {
            pid,
            turn_id: next_turn_id(),
            intents: Vec::new(),
        }
    }

    /// Emit a message to another process.
    pub fn send(&mut self, mut msg: Envelope) {
        msg.from = Some(self.pid);
        self.intents.push(TurnIntent::SendMessage(msg));
    }

    /// Convenience: send a text message to a pid.
    pub fn send_text(&mut self, to: Pid, text: impl Into<String>) {
        self.send(Envelope::text(to, text));
    }

    /// Request an effect (LLM call, HTTP, etc.).
    pub fn request_effect(&mut self, req: EffectRequest) {
        self.intents.push(TurnIntent::RequestEffect(req));
    }

    /// Patch process state (serialized blob).
    pub fn set_state(&mut self, state: Vec<u8>) {
        self.intents.push(TurnIntent::PatchState(state));
    }

    /// Schedule a timer (fires as a signal later).
    pub fn schedule_timer(&mut self, spec: crate::core::timer::TimerSpec) {
        self.intents.push(TurnIntent::ScheduleTimer(spec));
    }

    /// Cancel a previously scheduled timer.
    pub fn cancel_timer(&mut self, id: crate::core::timer::TimerId) {
        self.intents.push(TurnIntent::CancelTimer(id));
    }

    /// Request saga-style rollback of completed compensatable
    /// effects.
    pub fn rollback(&mut self) {
        self.intents.push(TurnIntent::Rollback);
    }

    /// Create a bidirectional link to another process.
    pub fn link(&mut self, target: Pid) {
        self.intents.push(TurnIntent::Link(target));
    }

    /// Remove a bidirectional link to another process.
    pub fn unlink(&mut self, target: Pid) {
        self.intents.push(TurnIntent::Unlink(target));
    }

    /// Monitor another process.
    pub fn monitor(&mut self, target: Pid) {
        self.intents.push(TurnIntent::Monitor(target));
    }

    /// Remove a monitor.
    pub fn demonitor(&mut self, mref: crate::link::MonitorRef) {
        self.intents.push(TurnIntent::Demonitor(mref));
    }

    /// Debit tokens and cost from the runtime budget.
    pub fn debit_budget(&mut self, tokens: u64, cost_microdollars: u64) {
        self.intents.push(TurnIntent::DebitBudget {
            tokens,
            cost_microdollars,
        });
    }

    /// Emit a supervisor restart observability event.
    pub fn emit_supervisor_restart(
        &mut self,
        child_id: impl Into<String>,
        strategy: impl Into<String>,
    ) {
        self.intents.push(TurnIntent::EmitSupervisorRestart {
            child_id: child_id.into(),
            strategy: strategy.into(),
        });
    }

    /// Register the current process under a name.
    pub fn register_name(&mut self, name: String) {
        self.intents.push(TurnIntent::RegisterName(name));
    }

    /// Unregister a name.
    pub fn unregister_name(&mut self, name: String) {
        self.intents.push(TurnIntent::UnregisterName(name));
    }

    /// Send a text message to a named process.
    pub fn send_named(&mut self, name: String, text: String) {
        self.intents.push(TurnIntent::SendNamed {
            name,
            payload: text,
        });
    }

    /// Spawn a new child process with the given behavior.
    pub fn spawn(&mut self, behavior: Box<dyn crate::core::behavior::StepBehavior>) {
        self.intents.push(TurnIntent::SpawnProcess(behavior));
    }

    /// Take all collected intents (consumed by turn executor).
    pub fn take_intents(&mut self) -> Vec<TurnIntent> {
        std::mem::take(&mut self.intents)
    }

    /// How many intents have been emitted.
    pub fn intent_count(&self) -> usize {
        self.intents.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::effect::{EffectKind, EffectRequest};
    use crate::pid::Pid;

    #[test]
    fn test_turn_context_send() {
        let pid = Pid::from_raw(1);
        let mut ctx = TurnContext::new(pid);
        ctx.send_text(Pid::from_raw(2), "hello");
        assert_eq!(ctx.intent_count(), 1);
    }

    #[test]
    fn test_turn_context_request_effect() {
        let pid = Pid::from_raw(1);
        let mut ctx = TurnContext::new(pid);
        let req = EffectRequest::new(EffectKind::LlmCall, serde_json::json!({}));
        ctx.request_effect(req);
        assert_eq!(ctx.intent_count(), 1);
    }

    #[test]
    fn test_turn_context_take_intents() {
        let pid = Pid::from_raw(1);
        let mut ctx = TurnContext::new(pid);
        ctx.send_text(Pid::from_raw(2), "a");
        ctx.send_text(Pid::from_raw(3), "b");
        let intents = ctx.take_intents();
        assert_eq!(intents.len(), 2);
        assert_eq!(ctx.intent_count(), 0);
    }

    #[test]
    fn test_turn_context_send_sets_from() {
        let pid = Pid::from_raw(10);
        let mut ctx = TurnContext::new(pid);
        ctx.send_text(Pid::from_raw(20), "hello");
        let intents = ctx.take_intents();
        assert_eq!(intents.len(), 1);
        if let TurnIntent::SendMessage(ref env) = intents[0] {
            assert_eq!(env.from, Some(pid));
        } else {
            panic!("expected SendMessage intent");
        }
    }

    #[test]
    fn test_turn_id_unique() {
        let a = next_turn_id();
        let b = next_turn_id();
        assert_ne!(a, b);
    }

    #[test]
    fn test_turn_context_register_name() {
        let pid = Pid::from_raw(1);
        let mut ctx = TurnContext::new(pid);
        ctx.register_name("my_worker".into());
        let intents = ctx.take_intents();
        assert_eq!(intents.len(), 1);
        match &intents[0] {
            TurnIntent::RegisterName(name) => {
                assert_eq!(name, "my_worker");
            }
            other => panic!("expected RegisterName, got {:?}", other),
        }
    }

    #[test]
    fn test_turn_context_unregister_name() {
        let pid = Pid::from_raw(1);
        let mut ctx = TurnContext::new(pid);
        ctx.unregister_name("my_worker".into());
        let intents = ctx.take_intents();
        assert_eq!(intents.len(), 1);
        match &intents[0] {
            TurnIntent::UnregisterName(name) => {
                assert_eq!(name, "my_worker");
            }
            other => panic!("expected UnregisterName, got {:?}", other),
        }
    }

    #[test]
    fn test_turn_context_emit_supervisor_restart() {
        let pid = Pid::from_raw(1);
        let mut ctx = TurnContext::new(pid);
        ctx.emit_supervisor_restart("worker-1", "one_for_one");
        let intents = ctx.take_intents();
        assert_eq!(intents.len(), 1);
        match &intents[0] {
            TurnIntent::EmitSupervisorRestart { child_id, strategy } => {
                assert_eq!(child_id, "worker-1");
                assert_eq!(strategy, "one_for_one");
            }
            other => panic!("expected EmitSupervisorRestart, got {:?}", other),
        }
    }

    #[test]
    fn test_turn_context_send_named() {
        let pid = Pid::from_raw(1);
        let mut ctx = TurnContext::new(pid);
        ctx.send_named("worker".into(), "hello".into());
        let intents = ctx.take_intents();
        assert_eq!(intents.len(), 1);
        match &intents[0] {
            TurnIntent::SendNamed { name, payload } => {
                assert_eq!(name, "worker");
                assert_eq!(payload, "hello");
            }
            other => panic!("expected SendNamed, got {:?}", other),
        }
    }
}
