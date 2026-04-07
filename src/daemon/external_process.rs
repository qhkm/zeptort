//! External OS process supervision.
//!
//! This module supervises arbitrary commands launched via `zeptort run`.
//! External processes are NOT modeled as `StepBehavior` — their lifecycle
//! semantics (spawn, SIGCHLD, wait4) are fundamentally different from
//! turn-based actor lifecycle. Instead, the daemon owns a separate registry
//! of named external processes with its own state machine.
//!
//! Phase 1 scope:
//! - spawn / halt / kill primitives
//! - SQLite-backed registry for `status` queries and crash recovery
//! - restart loop with backoff
//! - journal lifecycle events (ProcessSpawned / ProcessExited / ChildRestarted)
//!
//! Out of scope (later phases):
//! - cooperative usage reporting (Phase 2)
//! - privacy log JSONL format (Phase 3)
//! - HTTPS proxy / network interception (Phase 4)
//! - attached terminal / PTY / `run --attach` (Phase 5)

use std::collections::HashMap;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};

/// Restart behavior for an external process.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ExternalRestartPolicy {
    /// Never restart, regardless of exit status.
    Never,
    /// Restart only on abnormal exit (non-zero code or signal).
    OnFailure,
    /// Restart on any exit, including clean exit code 0.
    Always,
}

impl ExternalRestartPolicy {
    /// Decide whether to restart given an exit outcome.
    ///
    /// `exit_code` is the process exit code if the process exited normally,
    /// or `None` if it was terminated by a signal (always treated as failure).
    pub fn should_restart(&self, exit_code: Option<i32>) -> bool {
        match self {
            Self::Never => false,
            Self::Always => true,
            Self::OnFailure => match exit_code {
                Some(0) => false,
                _ => true, // Non-zero or signal-killed → restart.
            },
        }
    }
}

impl std::str::FromStr for ExternalRestartPolicy {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "never" => Ok(Self::Never),
            "on-failure" | "on_failure" | "onfailure" => Ok(Self::OnFailure),
            "always" => Ok(Self::Always),
            other => Err(format!(
                "invalid restart policy '{other}': expected one of never, on-failure, always"
            )),
        }
    }
}

impl std::fmt::Display for ExternalRestartPolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Never => write!(f, "never"),
            Self::OnFailure => write!(f, "on-failure"),
            Self::Always => write!(f, "always"),
        }
    }
}

/// Lifecycle state of a supervised external process.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ExternalProcessState {
    /// Spawn requested, child not yet observed running.
    Starting,
    /// Child is alive (last known good).
    Running,
    /// Halt requested, awaiting graceful shutdown.
    Halting,
    /// Child exited (cleanly, by signal, or by daemon-recovery cleanup).
    Exited,
}

impl ExternalProcessState {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Starting => "starting",
            Self::Running => "running",
            Self::Halting => "halting",
            Self::Exited => "exited",
        }
    }

    pub fn from_str(s: &str) -> Option<Self> {
        match s {
            "starting" => Some(Self::Starting),
            "running" => Some(Self::Running),
            "halting" => Some(Self::Halting),
            "exited" => Some(Self::Exited),
            _ => None,
        }
    }

    /// Whether this state represents a process that may still be alive.
    pub fn is_active(&self) -> bool {
        matches!(self, Self::Starting | Self::Running | Self::Halting)
    }
}

/// Spawn request for a new external process.
///
/// Used as the input to `ExternalProcessManager::spawn`. Created from CLI
/// arguments or HTTP request body and validated before persisting to the
/// registry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExternalProcessSpec {
    pub name: String,
    pub command: String,
    pub args: Vec<String>,
    pub cwd: PathBuf,
    pub restart_policy: ExternalRestartPolicy,
    pub max_restarts: u32,
    pub env: HashMap<String, String>,
}

impl ExternalProcessSpec {
    /// Validate spec fields. Returns Err with a human-readable reason on failure.
    pub fn validate(&self) -> Result<(), String> {
        if self.name.trim().is_empty() {
            return Err("external process name cannot be empty".into());
        }
        if self.name.contains('/') || self.name.contains('\\') {
            return Err(format!(
                "external process name '{}' must not contain path separators",
                self.name
            ));
        }
        if self.command.trim().is_empty() {
            return Err("external process command cannot be empty".into());
        }
        Ok(())
    }
}

/// Persistent record of a supervised external process.
///
/// One row per named external process in the SQLite registry. Updated on
/// every lifecycle transition. Survives daemon restart so `status <name>`
/// remains meaningful for both running and exited entries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExternalProcessRecord {
    pub name: String,
    pub command: String,
    pub args: Vec<String>,
    pub cwd: PathBuf,
    pub state: ExternalProcessState,
    pub restart_policy: ExternalRestartPolicy,
    pub max_restarts: u32,
    pub restart_count: u32,
    pub pid: Option<u32>,
    pub started_at_ms: Option<u64>,
    pub exited_at_ms: Option<u64>,
    pub exit_code: Option<i32>,
    pub signal: Option<i32>,
    pub log_file: PathBuf,
}

impl ExternalProcessRecord {
    /// Create a fresh record from a spec, in the `Starting` state.
    pub fn new(spec: &ExternalProcessSpec, log_file: PathBuf) -> Self {
        Self {
            name: spec.name.clone(),
            command: spec.command.clone(),
            args: spec.args.clone(),
            cwd: spec.cwd.clone(),
            state: ExternalProcessState::Starting,
            restart_policy: spec.restart_policy,
            max_restarts: spec.max_restarts,
            restart_count: 0,
            pid: None,
            started_at_ms: None,
            exited_at_ms: None,
            exit_code: None,
            signal: None,
            log_file,
        }
    }

    /// Mark the record as Running, recording PID and start time.
    pub fn mark_running(&mut self, pid: u32, started_at_ms: u64) {
        self.state = ExternalProcessState::Running;
        self.pid = Some(pid);
        self.started_at_ms = Some(started_at_ms);
        self.exited_at_ms = None;
        self.exit_code = None;
        self.signal = None;
    }

    /// Mark the record as Halting (SIGTERM sent, awaiting grace period).
    pub fn mark_halting(&mut self) {
        if self.state == ExternalProcessState::Running {
            self.state = ExternalProcessState::Halting;
        }
    }

    /// Mark the record as Exited.
    pub fn mark_exited(&mut self, exit_code: Option<i32>, signal: Option<i32>, exited_at_ms: u64) {
        self.state = ExternalProcessState::Exited;
        self.exit_code = exit_code;
        self.signal = signal;
        self.exited_at_ms = Some(exited_at_ms);
    }

    /// Reset PID and exit metadata for a restart attempt. Bumps restart count.
    pub fn prepare_restart(&mut self) {
        self.state = ExternalProcessState::Starting;
        self.pid = None;
        self.exit_code = None;
        self.signal = None;
        self.exited_at_ms = None;
        self.restart_count = self.restart_count.saturating_add(1);
    }

    /// Whether this record has exhausted its restart budget.
    pub fn restart_exhausted(&self) -> bool {
        self.restart_count >= self.max_restarts
    }

    /// Compute uptime in milliseconds from `started_at_ms` to `now_ms`.
    /// Returns 0 if the process never started.
    pub fn uptime_ms(&self, now_ms: u64) -> u64 {
        match (self.state, self.started_at_ms, self.exited_at_ms) {
            (ExternalProcessState::Running | ExternalProcessState::Halting, Some(start), _) => {
                now_ms.saturating_sub(start)
            }
            (ExternalProcessState::Exited, Some(start), Some(end)) => end.saturating_sub(start),
            _ => 0,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_spec() -> ExternalProcessSpec {
        ExternalProcessSpec {
            name: "zeptoclaw".into(),
            command: "echo".into(),
            args: vec!["hello".into()],
            cwd: PathBuf::from("/tmp"),
            restart_policy: ExternalRestartPolicy::OnFailure,
            max_restarts: 3,
            env: HashMap::new(),
        }
    }

    // ---- ExternalRestartPolicy::should_restart ----

    #[test]
    fn never_policy_never_restarts() {
        let p = ExternalRestartPolicy::Never;
        assert!(!p.should_restart(Some(0)));
        assert!(!p.should_restart(Some(1)));
        assert!(!p.should_restart(None));
    }

    #[test]
    fn always_policy_always_restarts() {
        let p = ExternalRestartPolicy::Always;
        assert!(p.should_restart(Some(0)));
        assert!(p.should_restart(Some(1)));
        assert!(p.should_restart(None));
    }

    #[test]
    fn on_failure_skips_clean_exit() {
        let p = ExternalRestartPolicy::OnFailure;
        assert!(!p.should_restart(Some(0)));
    }

    #[test]
    fn on_failure_restarts_nonzero_exit() {
        let p = ExternalRestartPolicy::OnFailure;
        assert!(p.should_restart(Some(1)));
        assert!(p.should_restart(Some(127)));
    }

    #[test]
    fn on_failure_restarts_signal_kill() {
        let p = ExternalRestartPolicy::OnFailure;
        assert!(p.should_restart(None));
    }

    // ---- ExternalRestartPolicy::from_str ----

    #[test]
    fn parse_restart_policy_variants() {
        assert_eq!(
            "never".parse::<ExternalRestartPolicy>().unwrap(),
            ExternalRestartPolicy::Never
        );
        assert_eq!(
            "on-failure".parse::<ExternalRestartPolicy>().unwrap(),
            ExternalRestartPolicy::OnFailure
        );
        assert_eq!(
            "on_failure".parse::<ExternalRestartPolicy>().unwrap(),
            ExternalRestartPolicy::OnFailure
        );
        assert_eq!(
            "always".parse::<ExternalRestartPolicy>().unwrap(),
            ExternalRestartPolicy::Always
        );
        assert!("bogus".parse::<ExternalRestartPolicy>().is_err());
    }

    // ---- ExternalProcessState ----

    #[test]
    fn state_round_trip_via_str() {
        for s in &[
            ExternalProcessState::Starting,
            ExternalProcessState::Running,
            ExternalProcessState::Halting,
            ExternalProcessState::Exited,
        ] {
            assert_eq!(ExternalProcessState::from_str(s.as_str()), Some(*s));
        }
        assert_eq!(ExternalProcessState::from_str("bogus"), None);
    }

    #[test]
    fn is_active_only_for_alive_states() {
        assert!(ExternalProcessState::Starting.is_active());
        assert!(ExternalProcessState::Running.is_active());
        assert!(ExternalProcessState::Halting.is_active());
        assert!(!ExternalProcessState::Exited.is_active());
    }

    // ---- ExternalProcessSpec validation ----

    #[test]
    fn spec_validates_ok() {
        assert!(sample_spec().validate().is_ok());
    }

    #[test]
    fn spec_rejects_empty_name() {
        let mut spec = sample_spec();
        spec.name = "".into();
        assert!(spec.validate().is_err());
    }

    #[test]
    fn spec_rejects_name_with_path_separator() {
        let mut spec = sample_spec();
        spec.name = "foo/bar".into();
        let err = spec.validate().unwrap_err();
        assert!(err.contains("path separators"));
    }

    #[test]
    fn spec_rejects_empty_command() {
        let mut spec = sample_spec();
        spec.command = "".into();
        assert!(spec.validate().is_err());
    }

    // ---- ExternalProcessRecord transitions ----

    #[test]
    fn new_record_starts_in_starting_state() {
        let r = ExternalProcessRecord::new(&sample_spec(), PathBuf::from("/tmp/zeptoclaw.log"));
        assert_eq!(r.state, ExternalProcessState::Starting);
        assert_eq!(r.restart_count, 0);
        assert_eq!(r.pid, None);
        assert_eq!(r.exit_code, None);
    }

    #[test]
    fn mark_running_sets_pid_and_state() {
        let mut r = ExternalProcessRecord::new(&sample_spec(), PathBuf::from("/tmp/x.log"));
        r.mark_running(4321, 100_000);
        assert_eq!(r.state, ExternalProcessState::Running);
        assert_eq!(r.pid, Some(4321));
        assert_eq!(r.started_at_ms, Some(100_000));
    }

    #[test]
    fn mark_halting_only_from_running() {
        let mut r = ExternalProcessRecord::new(&sample_spec(), PathBuf::from("/tmp/x.log"));
        r.mark_halting();
        // Was Starting, not Running — should remain Starting.
        assert_eq!(r.state, ExternalProcessState::Starting);
        r.mark_running(1, 0);
        r.mark_halting();
        assert_eq!(r.state, ExternalProcessState::Halting);
    }

    #[test]
    fn mark_exited_records_outcome() {
        let mut r = ExternalProcessRecord::new(&sample_spec(), PathBuf::from("/tmp/x.log"));
        r.mark_running(99, 1000);
        r.mark_exited(Some(0), None, 5000);
        assert_eq!(r.state, ExternalProcessState::Exited);
        assert_eq!(r.exit_code, Some(0));
        assert_eq!(r.exited_at_ms, Some(5000));
    }

    #[test]
    fn prepare_restart_resets_pid_and_increments_count() {
        let mut r = ExternalProcessRecord::new(&sample_spec(), PathBuf::from("/tmp/x.log"));
        r.mark_running(99, 1000);
        r.mark_exited(Some(1), None, 2000);
        r.prepare_restart();
        assert_eq!(r.state, ExternalProcessState::Starting);
        assert_eq!(r.pid, None);
        assert_eq!(r.exit_code, None);
        assert_eq!(r.restart_count, 1);
    }

    #[test]
    fn restart_exhausted_when_count_meets_max() {
        let mut r = ExternalProcessRecord::new(&sample_spec(), PathBuf::from("/tmp/x.log"));
        assert!(!r.restart_exhausted());
        for _ in 0..3 {
            r.prepare_restart();
        }
        assert_eq!(r.restart_count, 3);
        assert!(r.restart_exhausted());
    }

    #[test]
    fn uptime_running_uses_now_minus_start() {
        let mut r = ExternalProcessRecord::new(&sample_spec(), PathBuf::from("/tmp/x.log"));
        r.mark_running(1, 1_000);
        assert_eq!(r.uptime_ms(5_000), 4_000);
    }

    #[test]
    fn uptime_exited_uses_end_minus_start() {
        let mut r = ExternalProcessRecord::new(&sample_spec(), PathBuf::from("/tmp/x.log"));
        r.mark_running(1, 1_000);
        r.mark_exited(Some(0), None, 3_000);
        assert_eq!(r.uptime_ms(99_999), 2_000);
    }
}
