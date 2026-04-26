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
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::sync::Mutex as AsyncMutex;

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

    fn parse_state(s: &str) -> Option<Self> {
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

impl std::str::FromStr for ExternalProcessState {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse_state(s).ok_or_else(|| format!("unknown state '{s}'"))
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
    pub env: HashMap<String, String>,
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
            env: spec.env.clone(),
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

/// SQLite-backed registry of supervised external processes.
///
/// One row per named external process. Survives daemon restart so `status`
/// queries remain meaningful and recovery can decide what to do with rows
/// that were marked `Running`/`Halting` when the daemon last shut down.
///
/// Schema:
///
/// ```sql
/// CREATE TABLE IF NOT EXISTS external_processes (
///     name             TEXT PRIMARY KEY,
///     command          TEXT NOT NULL,
///     args_json        TEXT NOT NULL,
///     cwd              TEXT NOT NULL,
///     env_json         TEXT NOT NULL DEFAULT '{}',
///     state            TEXT NOT NULL,
///     restart_policy   TEXT NOT NULL,
///     max_restarts     INTEGER NOT NULL,
///     restart_count    INTEGER NOT NULL DEFAULT 0,
///     pid              INTEGER,
///     started_at_ms    INTEGER,
///     exited_at_ms     INTEGER,
///     exit_code        INTEGER,
///     signal           INTEGER,
///     log_file         TEXT NOT NULL
/// );
/// ```
pub struct ExternalProcessRegistry {
    conn: Mutex<Connection>,
}

impl ExternalProcessRegistry {
    /// Open or create a registry at the given SQLite path. Pass `":memory:"`
    /// for an in-memory database (used by tests).
    pub fn open(db_path: impl AsRef<Path>) -> Result<Self, String> {
        let path = db_path.as_ref();
        let conn = if path == Path::new(":memory:") {
            Connection::open_in_memory().map_err(|e| format!("open in-memory: {e}"))?
        } else {
            Connection::open(path).map_err(|e| format!("open {}: {e}", path.display()))?
        };
        Self::ensure_schema(&conn)?;
        Ok(Self {
            conn: Mutex::new(conn),
        })
    }

    fn ensure_schema(conn: &Connection) -> Result<(), String> {
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS external_processes (
                name             TEXT PRIMARY KEY,
                command          TEXT NOT NULL,
                args_json        TEXT NOT NULL,
                cwd              TEXT NOT NULL,
                env_json         TEXT NOT NULL DEFAULT '{}',
                state            TEXT NOT NULL,
                restart_policy   TEXT NOT NULL,
                max_restarts     INTEGER NOT NULL,
                restart_count    INTEGER NOT NULL DEFAULT 0,
                pid              INTEGER,
                started_at_ms    INTEGER,
                exited_at_ms     INTEGER,
                exit_code        INTEGER,
                signal           INTEGER,
                log_file         TEXT NOT NULL
            );",
        )
        .map_err(|e| format!("create external_processes table: {e}"))?;
        Self::ensure_column(
            conn,
            "external_processes",
            "env_json",
            "TEXT NOT NULL DEFAULT '{}'",
        )?;
        Ok(())
    }

    fn ensure_column(
        conn: &Connection,
        table: &str,
        column: &str,
        definition: &str,
    ) -> Result<(), String> {
        let pragma = format!("PRAGMA table_info({table})");
        let mut stmt = conn
            .prepare(&pragma)
            .map_err(|e| format!("prepare {pragma}: {e}"))?;
        let mut rows = stmt.query([]).map_err(|e| format!("query {pragma}: {e}"))?;
        while let Some(row) = rows.next().map_err(|e| format!("row {pragma}: {e}"))? {
            let existing: String = row
                .get(1)
                .map_err(|e| format!("column name {pragma}: {e}"))?;
            if existing == column {
                return Ok(());
            }
        }
        drop(rows);
        drop(stmt);

        let alter = format!("ALTER TABLE {table} ADD COLUMN {column} {definition}");
        conn.execute(&alter, [])
            .map_err(|e| format!("apply schema migration '{alter}': {e}"))?;
        Ok(())
    }

    /// Insert a new record or replace an existing one with the same name.
    pub fn upsert(&self, record: &ExternalProcessRecord) -> Result<(), String> {
        let conn = self.conn.lock().map_err(|_| "registry lock poisoned")?;
        let args_json =
            serde_json::to_string(&record.args).map_err(|e| format!("serialize args: {e}"))?;
        let env_json =
            serde_json::to_string(&record.env).map_err(|e| format!("serialize env: {e}"))?;
        conn.execute(
            "INSERT INTO external_processes
                (name, command, args_json, cwd, env_json, state, restart_policy, max_restarts,
                 restart_count, pid, started_at_ms, exited_at_ms, exit_code, signal, log_file)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)
             ON CONFLICT(name) DO UPDATE SET
                command        = excluded.command,
                args_json      = excluded.args_json,
                cwd            = excluded.cwd,
                env_json       = excluded.env_json,
                state          = excluded.state,
                restart_policy = excluded.restart_policy,
                max_restarts   = excluded.max_restarts,
                restart_count  = excluded.restart_count,
                pid            = excluded.pid,
                started_at_ms  = excluded.started_at_ms,
                exited_at_ms   = excluded.exited_at_ms,
                exit_code      = excluded.exit_code,
                signal         = excluded.signal,
                log_file       = excluded.log_file",
            params![
                record.name,
                record.command,
                args_json,
                record.cwd.to_string_lossy(),
                env_json,
                record.state.as_str(),
                record.restart_policy.to_string(),
                record.max_restarts,
                record.restart_count,
                record.pid,
                record.started_at_ms.map(|v| v as i64),
                record.exited_at_ms.map(|v| v as i64),
                record.exit_code,
                record.signal,
                record.log_file.to_string_lossy(),
            ],
        )
        .map_err(|e| format!("upsert external process: {e}"))?;
        Ok(())
    }

    /// Look up a record by name.
    pub fn get_by_name(&self, name: &str) -> Result<Option<ExternalProcessRecord>, String> {
        let conn = self.conn.lock().map_err(|_| "registry lock poisoned")?;
        let mut stmt = conn
            .prepare(
                "SELECT name, command, args_json, cwd, env_json, state, restart_policy, max_restarts,
                        restart_count, pid, started_at_ms, exited_at_ms, exit_code, signal, log_file
                 FROM external_processes WHERE name = ?1",
            )
            .map_err(|e| format!("prepare get_by_name: {e}"))?;
        let mut rows = stmt
            .query(params![name])
            .map_err(|e| format!("query get_by_name: {e}"))?;
        if let Some(row) = rows.next().map_err(|e| format!("get_by_name row: {e}"))? {
            Ok(Some(row_to_record(row)?))
        } else {
            Ok(None)
        }
    }

    /// List all records ordered by name.
    pub fn list(&self) -> Result<Vec<ExternalProcessRecord>, String> {
        let conn = self.conn.lock().map_err(|_| "registry lock poisoned")?;
        let mut stmt = conn
            .prepare(
                "SELECT name, command, args_json, cwd, env_json, state, restart_policy, max_restarts,
                        restart_count, pid, started_at_ms, exited_at_ms, exit_code, signal, log_file
                 FROM external_processes ORDER BY name",
            )
            .map_err(|e| format!("prepare list: {e}"))?;
        let mut rows = stmt.query([]).map_err(|e| format!("query list: {e}"))?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().map_err(|e| format!("list row: {e}"))? {
            out.push(row_to_record(row)?);
        }
        Ok(out)
    }

    /// Delete a record by name. Returns true if a row was deleted.
    pub fn delete(&self, name: &str) -> Result<bool, String> {
        let conn = self.conn.lock().map_err(|_| "registry lock poisoned")?;
        let n = conn
            .execute(
                "DELETE FROM external_processes WHERE name = ?1",
                params![name],
            )
            .map_err(|e| format!("delete external process: {e}"))?;
        Ok(n > 0)
    }

    /// Recovery sweep: any record currently marked as `Starting`, `Running`,
    /// or `Halting` is treated as orphaned (its child PID is no longer
    /// reachable) and force-marked as `Exited` with a daemon-recovery signal.
    /// Returns the updated records that were swept.
    pub fn sweep_active_to_exited(
        &self,
        now_ms: u64,
    ) -> Result<Vec<ExternalProcessRecord>, String> {
        let conn = self.conn.lock().map_err(|_| "registry lock poisoned")?;
        const RECOVERY_SIGNAL: i32 = -1;
        let mut stmt = conn
            .prepare(
                "SELECT name, command, args_json, cwd, env_json, state, restart_policy, max_restarts,
                        restart_count, pid, started_at_ms, exited_at_ms, exit_code, signal, log_file
                 FROM external_processes
                 WHERE state IN ('starting', 'running', 'halting')",
            )
            .map_err(|e| format!("prepare sweep query: {e}"))?;
        let mut rows = stmt.query([]).map_err(|e| format!("sweep query: {e}"))?;
        let mut records = Vec::new();
        while let Some(row) = rows.next().map_err(|e| format!("sweep row: {e}"))? {
            records.push(row_to_record(row)?);
        }
        drop(rows);
        drop(stmt);
        for record in &mut records {
            record.mark_exited(record.exit_code, Some(RECOVERY_SIGNAL), now_ms);
            conn.execute(
                "UPDATE external_processes
                 SET state = ?1, exited_at_ms = ?2, signal = ?3
                 WHERE name = ?4",
                params![
                    record.state.as_str(),
                    record.exited_at_ms.map(|v| v as i64),
                    record.signal,
                    record.name
                ],
            )
            .map_err(|e| format!("sweep update: {e}"))?;
        }
        Ok(records)
    }
}

/// Halt request kind sent from the manager to a child watcher task.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HaltKind {
    /// SIGTERM, then wait grace period, then SIGKILL if still alive.
    Graceful,
    /// SIGKILL immediately.
    Immediate,
}

/// In-memory handle to a live child process. The watcher task removes
/// the entry when the child exits and is not eligible for a restart;
/// during a restart it updates `pid` and `halt_tx` in place so HTTP halt
/// requests target the new child.
struct LiveChild {
    pid: u32,
    halt_tx: tokio::sync::mpsc::Sender<HaltKind>,
}

/// Result of `ExternalProcessManager::spawn`. Returned to the caller before
/// the watcher task runs to completion.
#[derive(Debug, Clone)]
pub struct SpawnOutcome {
    pub name: String,
    pub pid: u32,
    pub log_file: PathBuf,
}

/// Trait abstracting "append a journal entry for external process lifecycle".
///
/// This avoids a hard dependency from `ExternalProcessManager` on the
/// `SchedulerRuntime` type. Tests can implement a no-op or capturing fake
/// without needing a full runtime. Production wires it to a SharedRuntime
/// via `RuntimeJournalSink`.
#[async_trait]
pub trait ExternalJournalSink: Send + Sync {
    async fn append(
        &self,
        pid: crate::pid::Pid,
        entry_type: crate::durability::journal::JournalEntryType,
        payload: Option<Vec<u8>>,
    );
}

pub fn journal_pid_for_name(name: &str) -> crate::pid::Pid {
    let mut hasher = Sha256::new();
    hasher.update(name.as_bytes());
    let digest = hasher.finalize();
    let mut raw = u64::from_le_bytes(digest[..8].try_into().unwrap());
    raw |= 1u64 << 63;
    if raw == 0 {
        raw = 1u64 << 63;
    }
    crate::pid::Pid::from_raw(raw)
}

/// No-op sink: drops all journal entries. Used by tests that don't care
/// about journal integration.
pub struct NullJournalSink;

#[async_trait]
impl ExternalJournalSink for NullJournalSink {
    async fn append(
        &self,
        _pid: crate::pid::Pid,
        _entry_type: crate::durability::journal::JournalEntryType,
        _payload: Option<Vec<u8>>,
    ) {
    }
}

/// Owns the registry, the live-children map, and per-process watcher tasks.
///
/// One `ExternalProcessManager` instance is created when the daemon starts.
/// It is shared via `Arc` between the HTTP server (which calls `spawn`,
/// `halt`, `kill_all`, `list`, `get`) and the watcher tasks (which update
/// the registry on child exit).
pub struct ExternalProcessManager {
    registry: Arc<ExternalProcessRegistry>,
    live: Arc<AsyncMutex<HashMap<String, LiveChild>>>,
    log_dir: PathBuf,
    grace_ms: u64,
    daemon_addr: Option<String>,
    default_backoff: String,
    journal_sink: Arc<dyn ExternalJournalSink>,
}

impl ExternalProcessManager {
    /// Construct a manager with a no-op journal sink. Useful for tests
    /// and for daemons running without durability enabled.
    pub fn new(
        registry: Arc<ExternalProcessRegistry>,
        log_dir: PathBuf,
        grace_ms: u64,
        daemon_addr: Option<String>,
    ) -> Self {
        Self::new_with_sink(
            registry,
            log_dir,
            grace_ms,
            daemon_addr,
            "exponential".into(),
            Arc::new(NullJournalSink),
        )
    }

    /// Construct a manager with an explicit journal sink. The sink is
    /// invoked once per lifecycle transition (spawn, exit, restart, halt
    /// requested) so the kernel's hash-chained journal covers external
    /// process events too.
    pub fn new_with_sink(
        registry: Arc<ExternalProcessRegistry>,
        log_dir: PathBuf,
        grace_ms: u64,
        daemon_addr: Option<String>,
        default_backoff: String,
        journal_sink: Arc<dyn ExternalJournalSink>,
    ) -> Self {
        Self {
            registry,
            live: Arc::new(AsyncMutex::new(HashMap::new())),
            log_dir,
            grace_ms,
            daemon_addr,
            default_backoff,
            journal_sink,
        }
    }

    /// Get a clone of the underlying registry handle (for HTTP read endpoints).
    pub fn registry(&self) -> Arc<ExternalProcessRegistry> {
        self.registry.clone()
    }

    /// Configured graceful shutdown grace period in milliseconds.
    pub fn grace_ms(&self) -> u64 {
        self.grace_ms
    }

    pub fn default_backoff(&self) -> &str {
        &self.default_backoff
    }

    /// Expand `~/` prefix in the configured log directory to the user's
    /// home directory. Other paths are returned as-is.
    fn expand_log_dir(raw: &Path) -> PathBuf {
        let s = raw.to_string_lossy();
        if let Some(rest) = s.strip_prefix("~/") {
            if let Ok(home) = std::env::var("HOME") {
                return PathBuf::from(home).join(rest);
            }
        }
        raw.to_path_buf()
    }

    /// Spawn a new external process. Persists a record to the registry,
    /// launches the child via `tokio::process::Command`, redirects stdout
    /// and stderr to a log file, and starts a watcher task that supervises
    /// the child (restart, halt, exit).
    ///
    /// Returns the assigned OS PID and log file path. Errors if the spec
    /// is invalid, the log file cannot be created, or the command cannot
    /// be launched.
    pub async fn spawn(&self, spec: ExternalProcessSpec) -> Result<SpawnOutcome, String> {
        spec.validate()?;

        // Reject duplicate active names.
        {
            let live = self.live.lock().await;
            if live.contains_key(&spec.name) {
                return Err(format!("agent '{}' is already running", spec.name));
            }
        }

        let expanded_log_dir = Self::expand_log_dir(&self.log_dir);
        std::fs::create_dir_all(&expanded_log_dir)
            .map_err(|e| format!("create log dir {}: {e}", expanded_log_dir.display()))?;
        let log_file_path = expanded_log_dir.join(format!("{}.log", spec.name));

        let (child, pid) = spawn_os_child(&spec, &log_file_path, self.daemon_addr.as_deref())?;
        let now_ms = current_millis();

        // Persist the new record in Running state.
        let mut record = ExternalProcessRecord::new(&spec, log_file_path.clone());
        record.mark_running(pid, now_ms);
        self.registry.upsert(&record)?;

        // Set up halt channel and live entry.
        let (halt_tx, halt_rx) = tokio::sync::mpsc::channel::<HaltKind>(1);
        {
            let mut live = self.live.lock().await;
            live.insert(spec.name.clone(), LiveChild { pid, halt_tx });
        }

        // Journal the spawn event before kicking off the watcher.
        let spawn_payload = serde_json::json!({
            "event": "external_spawn",
            "name": spec.name,
            "command": spec.command,
            "args": spec.args,
            "pid": pid,
            "started_at_ms": now_ms,
            "restart_policy": spec.restart_policy.to_string(),
            "max_restarts": spec.max_restarts,
        });
        self.journal_sink
            .append(
                journal_pid_for_name(&spec.name),
                crate::durability::journal::JournalEntryType::ProcessSpawned,
                Some(serde_json::to_vec(&spawn_payload).unwrap_or_default()),
            )
            .await;

        // Spawn the watcher task. The watcher owns the Child and is
        // responsible for waiting on exit, processing halt requests, and
        // restarting per the spec's restart_policy.
        let watcher_ctx = WatcherContext {
            registry: self.registry.clone(),
            live: self.live.clone(),
            spec: spec.clone(),
            log_file: log_file_path.clone(),
            grace_ms: self.grace_ms,
            daemon_addr: self.daemon_addr.clone(),
            backoff_strategy: self.default_backoff.clone(),
            journal_sink: self.journal_sink.clone(),
        };
        tokio::spawn(watch_and_supervise(child, halt_rx, watcher_ctx));

        Ok(SpawnOutcome {
            name: spec.name,
            pid,
            log_file: log_file_path,
        })
    }

    pub async fn respawn_recovered(
        &self,
        mut record: ExternalProcessRecord,
    ) -> Result<SpawnOutcome, String> {
        {
            let live = self.live.lock().await;
            if live.contains_key(&record.name) {
                return Err(format!("agent '{}' is already running", record.name));
            }
        }

        let spec = ExternalProcessSpec {
            name: record.name.clone(),
            command: record.command.clone(),
            args: record.args.clone(),
            cwd: record.cwd.clone(),
            restart_policy: record.restart_policy,
            max_restarts: record.max_restarts,
            env: record.env.clone(),
        };
        spec.validate()?;

        record.prepare_restart();
        self.registry.upsert(&record)?;
        let backoff = restart_backoff(&self.default_backoff, record.restart_count);
        if !backoff.is_zero() {
            tokio::time::sleep(backoff).await;
        }

        let log_file_path = record.log_file.clone();
        let (child, pid) = spawn_os_child(&spec, &log_file_path, self.daemon_addr.as_deref())?;
        let started_at = current_millis();
        record.mark_running(pid, started_at);
        self.registry.upsert(&record)?;

        let (halt_tx, halt_rx) = tokio::sync::mpsc::channel::<HaltKind>(1);
        {
            let mut live = self.live.lock().await;
            live.insert(record.name.clone(), LiveChild { pid, halt_tx });
        }

        let restart_payload = serde_json::json!({
            "event": "external_restart",
            "name": record.name,
            "new_pid": pid,
            "restart_count": record.restart_count,
            "restarted_at_ms": started_at,
            "reason": "daemon_recovery",
        });
        self.journal_sink
            .append(
                journal_pid_for_name(&spec.name),
                crate::durability::journal::JournalEntryType::ChildRestarted,
                Some(serde_json::to_vec(&restart_payload).unwrap_or_default()),
            )
            .await;

        let watcher_ctx = WatcherContext {
            registry: self.registry.clone(),
            live: self.live.clone(),
            spec,
            log_file: log_file_path.clone(),
            grace_ms: self.grace_ms,
            daemon_addr: self.daemon_addr.clone(),
            backoff_strategy: self.default_backoff.clone(),
            journal_sink: self.journal_sink.clone(),
        };
        tokio::spawn(watch_and_supervise(child, halt_rx, watcher_ctx));

        Ok(SpawnOutcome {
            name: record.name,
            pid,
            log_file: log_file_path,
        })
    }

    /// Send a graceful halt request (SIGTERM, then SIGKILL after grace
    /// period) to a named live process. Returns Ok(true) if the request
    /// was delivered, Ok(false) if the process is not live (already
    /// exited or never spawned).
    pub async fn halt(&self, name: &str) -> Result<bool, String> {
        self.send_halt(name, HaltKind::Graceful).await
    }

    /// Immediately SIGKILL a named live process.
    pub async fn kill(&self, name: &str) -> Result<bool, String> {
        self.send_halt(name, HaltKind::Immediate).await
    }

    /// Immediately SIGKILL all live processes. Returns the number killed.
    pub async fn kill_all(&self) -> usize {
        let names: Vec<String> = {
            let live = self.live.lock().await;
            live.keys().cloned().collect()
        };
        let mut killed = 0;
        for name in names {
            if self
                .send_halt(&name, HaltKind::Immediate)
                .await
                .unwrap_or(false)
            {
                killed += 1;
            }
        }
        killed
    }

    async fn send_halt(&self, name: &str, kind: HaltKind) -> Result<bool, String> {
        let live = self.live.lock().await;
        let Some(child) = live.get(name) else {
            return Ok(false);
        };
        // Mark as Halting in the registry for graceful requests so status
        // queries reflect the in-progress shutdown.
        if matches!(kind, HaltKind::Graceful) {
            if let Ok(Some(mut record)) = self.registry.get_by_name(name) {
                record.mark_halting();
                let _ = self.registry.upsert(&record);
            }
        }
        child
            .halt_tx
            .send(kind)
            .await
            .map_err(|e| format!("send halt to '{name}': {e}"))?;

        // Journal the operator action.
        let payload = serde_json::json!({
            "event": "external_halt_requested",
            "name": name,
            "kind": match kind {
                HaltKind::Graceful => "graceful",
                HaltKind::Immediate => "immediate",
            },
            "requested_at_ms": current_millis(),
        });
        self.journal_sink
            .append(
                journal_pid_for_name(name),
                crate::durability::journal::JournalEntryType::MessageReceived,
                Some(serde_json::to_vec(&payload).unwrap_or_default()),
            )
            .await;
        Ok(true)
    }

    /// Wait for a named process to no longer be live. Used by tests to
    /// observe exit deterministically. Returns the final record or None
    /// if the process never existed.
    pub async fn wait_until_exited(
        &self,
        name: &str,
        timeout: std::time::Duration,
    ) -> Option<ExternalProcessRecord> {
        let deadline = std::time::Instant::now() + timeout;
        loop {
            {
                let live = self.live.lock().await;
                if !live.contains_key(name) {
                    // Either never existed or already removed.
                    return self.registry.get_by_name(name).ok().flatten();
                }
            }
            if std::time::Instant::now() >= deadline {
                return self.registry.get_by_name(name).ok().flatten();
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    }
}

/// Context plumbed into the per-child watcher task. Holds everything the
/// watcher needs to manage the child's full lifecycle (wait, halt, restart).
struct WatcherContext {
    registry: Arc<ExternalProcessRegistry>,
    live: Arc<AsyncMutex<HashMap<String, LiveChild>>>,
    spec: ExternalProcessSpec,
    log_file: PathBuf,
    grace_ms: u64,
    daemon_addr: Option<String>,
    backoff_strategy: String,
    journal_sink: Arc<dyn ExternalJournalSink>,
}

/// Open the log file in append mode and launch the OS-level child.
/// Used by both initial spawn and restart paths. Returns the spawned
/// `Child` plus its OS PID.
fn spawn_os_child(
    spec: &ExternalProcessSpec,
    log_file_path: &Path,
    daemon_addr: Option<&str>,
) -> Result<(tokio::process::Child, u32), String> {
    let stdout_file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(log_file_path)
        .map_err(|e| format!("open log file {}: {e}", log_file_path.display()))?;
    let stderr_file = stdout_file
        .try_clone()
        .map_err(|e| format!("clone log file handle: {e}"))?;

    let mut command = tokio::process::Command::new(&spec.command);
    command
        .args(&spec.args)
        .current_dir(&spec.cwd)
        .stdin(Stdio::null())
        .stdout(Stdio::from(stdout_file))
        .stderr(Stdio::from(stderr_file))
        .env("ZEPTORT_AGENT_NAME", &spec.name);
    if let Some(addr) = daemon_addr {
        command.env("ZEPTORT_DAEMON_ADDR", addr);
    }
    for (k, v) in &spec.env {
        command.env(k, v);
    }
    let child = command
        .spawn()
        .map_err(|e| format!("spawn command '{}': {e}", spec.command))?;
    let pid = child
        .id()
        .ok_or_else(|| "spawned child has no PID (already exited?)".to_string())?;
    Ok((child, pid))
}

/// Wait for one of: child exit, halt request. On halt, send the appropriate
/// signal and wait for the child to actually exit. Returns the exit status
/// plus a `halted` flag indicating whether the exit was triggered by an
/// operator halt request (in which case the supervisor should NOT restart,
/// regardless of the configured restart policy).
async fn run_until_exit(
    child: &mut tokio::process::Child,
    halt_rx: &mut tokio::sync::mpsc::Receiver<HaltKind>,
    grace_ms: u64,
) -> (std::io::Result<std::process::ExitStatus>, bool) {
    let pid = child.id();
    tokio::select! {
        res = child.wait() => (res, false),
        Some(kind) = halt_rx.recv() => {
            match kind {
                HaltKind::Graceful => {
                    if let Some(pid) = pid {
                        send_sigterm(pid);
                    }
                    let grace = std::time::Duration::from_millis(grace_ms);
                    tokio::select! {
                        res = child.wait() => (res, true),
                        _ = tokio::time::sleep(grace) => {
                            let _ = child.start_kill();
                            let res = child.wait().await;
                            (res, true)
                        }
                    }
                }
                HaltKind::Immediate => {
                    let _ = child.start_kill();
                    let res = child.wait().await;
                    (res, true)
                }
            }
        }
    }
}

fn extract_exit(status: std::io::Result<std::process::ExitStatus>) -> (Option<i32>, Option<i32>) {
    match status {
        Ok(status) => {
            #[cfg(unix)]
            {
                use std::os::unix::process::ExitStatusExt;
                (status.code(), status.signal())
            }
            #[cfg(not(unix))]
            {
                (status.code(), None)
            }
        }
        Err(_) => (None, None),
    }
}

/// Exponential backoff: 100ms * 2^n, capped at 30s.
fn restart_backoff(strategy: &str, restart_count: u32) -> std::time::Duration {
    match strategy {
        "immediate" => std::time::Duration::from_millis(0),
        "linear" => std::time::Duration::from_millis(
            (restart_count as u64 + 1).saturating_mul(1_000).min(30_000),
        ),
        _ => {
            let base_ms: u64 = 100;
            let factor: u64 = 1u64.checked_shl(restart_count.min(20)).unwrap_or(u64::MAX);
            let total_ms = base_ms.saturating_mul(factor).min(30_000);
            std::time::Duration::from_millis(total_ms)
        }
    }
}

/// Top-level watcher task. Owns the child until it exits and is no longer
/// eligible for restart. On restart, re-spawns the child via `spawn_os_child`
/// and updates the in-place LiveChild entry so external halt requests target
/// the new child.
async fn watch_and_supervise(
    initial_child: tokio::process::Child,
    initial_halt_rx: tokio::sync::mpsc::Receiver<HaltKind>,
    ctx: WatcherContext,
) {
    let mut child = initial_child;
    let mut halt_rx = initial_halt_rx;
    let name = ctx.spec.name.clone();

    loop {
        let (exit_status, halted) = run_until_exit(&mut child, &mut halt_rx, ctx.grace_ms).await;
        let now_ms = current_millis();
        let (exit_code, signal) = extract_exit(exit_status);

        // Update registry with exit outcome.
        let record_after_exit = match ctx.registry.get_by_name(&name) {
            Ok(Some(mut record)) => {
                record.mark_exited(exit_code, signal, now_ms);
                if let Err(e) = ctx.registry.upsert(&record) {
                    tracing::warn!(name = %name, error = %e, "failed to persist exit record");
                }
                Some(record)
            }
            Ok(None) => {
                tracing::warn!(name = %name, "record vanished from registry during watch");
                None
            }
            Err(e) => {
                tracing::warn!(name = %name, error = %e, "registry lookup failed");
                None
            }
        };

        // Journal the exit event.
        let exit_payload = serde_json::json!({
            "event": "external_exit",
            "name": name,
            "exit_code": exit_code,
            "signal": signal,
            "exited_at_ms": now_ms,
            "restart_count": record_after_exit.as_ref().map(|r| r.restart_count).unwrap_or(0),
        });
        ctx.journal_sink
            .append(
                journal_pid_for_name(&name),
                crate::durability::journal::JournalEntryType::ProcessExited,
                Some(serde_json::to_vec(&exit_payload).unwrap_or_default()),
            )
            .await;

        // Decide whether to restart. An operator halt is terminal regardless
        // of the configured restart policy — otherwise `zeptort halt` on an
        // agent with `--restart always` is silently ignored: the child dies
        // from SIGTERM, the watcher sees the exit, the policy says "always
        // restart", and the supervisor respawns, burning through the restart
        // budget until it eventually exhausts. Caught during live-demo
        // rehearsal on the Pi when the chaos-monkey script's final halt
        // drove restart_count from 4 to 10 before the supervisor gave up.
        let should_restart = !halted && ctx.spec.restart_policy.should_restart(exit_code);
        let exhausted = record_after_exit
            .as_ref()
            .map(|r| r.restart_exhausted())
            .unwrap_or(true);

        if !should_restart || exhausted {
            // Terminal exit. Remove the live entry and end the watcher task.
            if exhausted && !halted && ctx.spec.restart_policy.should_restart(exit_code) {
                tracing::warn!(
                    name = %name,
                    restart_count = record_after_exit.as_ref().map(|r| r.restart_count).unwrap_or(0),
                    max = ctx.spec.max_restarts,
                    "external process exhausted restart budget; giving up"
                );
            }
            if halted {
                tracing::info!(
                    name = %name,
                    "external process terminated by operator halt; not restarting"
                );
            }
            let mut live = ctx.live.lock().await;
            live.remove(&name);
            return;
        }

        // Restart path: prepare a new record with bumped restart_count, sleep
        // for backoff, then re-spawn.
        let mut prepared = record_after_exit.unwrap();
        prepared.prepare_restart();
        if let Err(e) = ctx.registry.upsert(&prepared) {
            tracing::warn!(name = %name, error = %e, "failed to persist prepare_restart");
        }
        let backoff = restart_backoff(&ctx.backoff_strategy, prepared.restart_count);
        tracing::info!(
            name = %name,
            restart_count = prepared.restart_count,
            backoff_ms = backoff.as_millis() as u64,
            "scheduling external process restart"
        );
        tokio::time::sleep(backoff).await;

        match spawn_os_child(&ctx.spec, &ctx.log_file, ctx.daemon_addr.as_deref()) {
            Ok((new_child, new_pid)) => {
                let started_at = current_millis();
                let mut updated = prepared;
                updated.mark_running(new_pid, started_at);
                if let Err(e) = ctx.registry.upsert(&updated) {
                    tracing::warn!(name = %name, error = %e, "failed to persist restart record");
                }
                // Journal the restart event.
                let restart_payload = serde_json::json!({
                    "event": "external_restart",
                    "name": name,
                    "new_pid": new_pid,
                    "restart_count": updated.restart_count,
                    "restarted_at_ms": started_at,
                });
                ctx.journal_sink
                    .append(
                        journal_pid_for_name(&name),
                        crate::durability::journal::JournalEntryType::ChildRestarted,
                        Some(serde_json::to_vec(&restart_payload).unwrap_or_default()),
                    )
                    .await;
                let (new_halt_tx, new_halt_rx) = tokio::sync::mpsc::channel::<HaltKind>(1);
                {
                    let mut live = ctx.live.lock().await;
                    if let Some(slot) = live.get_mut(&name) {
                        slot.pid = new_pid;
                        slot.halt_tx = new_halt_tx;
                    }
                }
                child = new_child;
                halt_rx = new_halt_rx;
                // Loop back to wait for the new child to exit.
            }
            Err(e) => {
                tracing::error!(name = %name, error = %e, "restart spawn failed; giving up");
                if let Ok(Some(mut record)) = ctx.registry.get_by_name(&name) {
                    record.mark_exited(None, None, current_millis());
                    if let Err(update_err) = ctx.registry.upsert(&record) {
                        tracing::warn!(
                            name = %name,
                            error = %update_err,
                            "failed to persist restart-spawn failure"
                        );
                    }
                }
                let mut live = ctx.live.lock().await;
                live.remove(&name);
                return;
            }
        }
    }
}

/// Send SIGTERM to a PID via libc. No-op on non-Unix targets (where SIGTERM
/// has no equivalent). Errors are logged at warn level.
#[cfg(unix)]
fn send_sigterm(pid: u32) {
    let rc = unsafe { libc::kill(pid as libc::pid_t, libc::SIGTERM) };
    if rc != 0 {
        let err = std::io::Error::last_os_error();
        tracing::warn!(pid, error = %err, "libc::kill SIGTERM failed");
    }
}

#[cfg(not(unix))]
fn send_sigterm(_pid: u32) {
    tracing::warn!("SIGTERM is a no-op on this platform; halt will SIGKILL after grace period");
}

fn current_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn row_to_record(row: &rusqlite::Row<'_>) -> Result<ExternalProcessRecord, String> {
    let name: String = row.get("name").map_err(|e| format!("name: {e}"))?;
    let command: String = row.get("command").map_err(|e| format!("command: {e}"))?;
    let args_json: String = row
        .get("args_json")
        .map_err(|e| format!("args_json: {e}"))?;
    let args: Vec<String> =
        serde_json::from_str(&args_json).map_err(|e| format!("decode args: {e}"))?;
    let cwd: String = row.get("cwd").map_err(|e| format!("cwd: {e}"))?;
    let env_json: String = row.get("env_json").map_err(|e| format!("env_json: {e}"))?;
    let env: HashMap<String, String> =
        serde_json::from_str(&env_json).map_err(|e| format!("decode env: {e}"))?;
    let state_str: String = row.get("state").map_err(|e| format!("state: {e}"))?;
    let state = state_str.parse::<ExternalProcessState>()?;
    let policy_str: String = row
        .get("restart_policy")
        .map_err(|e| format!("restart_policy: {e}"))?;
    let restart_policy: ExternalRestartPolicy = policy_str.parse().map_err(|e: String| e)?;
    let max_restarts: u32 = row
        .get("max_restarts")
        .map_err(|e| format!("max_restarts: {e}"))?;
    let restart_count: u32 = row
        .get("restart_count")
        .map_err(|e| format!("restart_count: {e}"))?;
    let pid: Option<u32> = row.get("pid").map_err(|e| format!("pid: {e}"))?;
    let started_at_ms: Option<i64> = row
        .get("started_at_ms")
        .map_err(|e| format!("started_at_ms: {e}"))?;
    let exited_at_ms: Option<i64> = row
        .get("exited_at_ms")
        .map_err(|e| format!("exited_at_ms: {e}"))?;
    let exit_code: Option<i32> = row
        .get("exit_code")
        .map_err(|e| format!("exit_code: {e}"))?;
    let signal: Option<i32> = row.get("signal").map_err(|e| format!("signal: {e}"))?;
    let log_file: String = row.get("log_file").map_err(|e| format!("log_file: {e}"))?;
    Ok(ExternalProcessRecord {
        name,
        command,
        args,
        cwd: PathBuf::from(cwd),
        env,
        state,
        restart_policy,
        max_restarts,
        restart_count,
        pid,
        started_at_ms: started_at_ms.map(|v| v as u64),
        exited_at_ms: exited_at_ms.map(|v| v as u64),
        exit_code,
        signal,
        log_file: PathBuf::from(log_file),
    })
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
            assert_eq!(s.as_str().parse::<ExternalProcessState>().unwrap(), *s);
        }
        assert!("bogus".parse::<ExternalProcessState>().is_err());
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

    // ---- ExternalProcessRegistry ----

    fn open_test_registry() -> ExternalProcessRegistry {
        ExternalProcessRegistry::open(":memory:").expect("open in-memory registry")
    }

    #[test]
    fn registry_upsert_then_get_round_trip() {
        let reg = open_test_registry();
        let mut record =
            ExternalProcessRecord::new(&sample_spec(), PathBuf::from("/tmp/zeptoclaw.log"));
        record.mark_running(4321, 1_700_000_000_000);
        reg.upsert(&record).unwrap();
        let fetched = reg.get_by_name("zeptoclaw").unwrap().unwrap();
        assert_eq!(fetched.name, "zeptoclaw");
        assert_eq!(fetched.command, "echo");
        assert_eq!(fetched.args, vec!["hello".to_string()]);
        assert_eq!(fetched.state, ExternalProcessState::Running);
        assert_eq!(fetched.pid, Some(4321));
        assert_eq!(fetched.started_at_ms, Some(1_700_000_000_000));
        assert_eq!(fetched.restart_policy, ExternalRestartPolicy::OnFailure);
        assert_eq!(fetched.max_restarts, 3);
    }

    #[test]
    fn registry_upsert_replaces_on_same_name() {
        let reg = open_test_registry();
        let mut record =
            ExternalProcessRecord::new(&sample_spec(), PathBuf::from("/tmp/zeptoclaw.log"));
        reg.upsert(&record).unwrap();
        record.mark_running(1, 100);
        reg.upsert(&record).unwrap();
        record.mark_exited(Some(0), None, 200);
        reg.upsert(&record).unwrap();
        let fetched = reg.get_by_name("zeptoclaw").unwrap().unwrap();
        assert_eq!(fetched.state, ExternalProcessState::Exited);
        assert_eq!(fetched.exit_code, Some(0));
        // Still one row.
        assert_eq!(reg.list().unwrap().len(), 1);
    }

    #[test]
    fn registry_get_returns_none_for_unknown() {
        let reg = open_test_registry();
        assert!(reg.get_by_name("nonexistent").unwrap().is_none());
    }

    #[test]
    fn registry_list_orders_by_name() {
        let reg = open_test_registry();
        let names = ["charlie", "alpha", "bravo"];
        for name in &names {
            let mut spec = sample_spec();
            spec.name = (*name).into();
            let record =
                ExternalProcessRecord::new(&spec, PathBuf::from(format!("/tmp/{name}.log")));
            reg.upsert(&record).unwrap();
        }
        let listed = reg.list().unwrap();
        assert_eq!(
            listed.iter().map(|r| r.name.as_str()).collect::<Vec<_>>(),
            vec!["alpha", "bravo", "charlie"]
        );
    }

    #[test]
    fn registry_delete_removes_row() {
        let reg = open_test_registry();
        let record =
            ExternalProcessRecord::new(&sample_spec(), PathBuf::from("/tmp/zeptoclaw.log"));
        reg.upsert(&record).unwrap();
        assert!(reg.delete("zeptoclaw").unwrap());
        assert!(reg.get_by_name("zeptoclaw").unwrap().is_none());
        // Second delete returns false.
        assert!(!reg.delete("zeptoclaw").unwrap());
    }

    // ---- ExternalProcessManager (async) ----

    fn make_manager(log_dir: PathBuf) -> Arc<ExternalProcessManager> {
        let registry = Arc::new(open_test_registry());
        Arc::new(ExternalProcessManager::new(registry, log_dir, 5_000, None))
    }

    /// Capturing journal sink: collects every event for assertion.
    #[derive(Default)]
    struct CapturingSink {
        events: std::sync::Mutex<
            Vec<(
                crate::durability::journal::JournalEntryType,
                serde_json::Value,
            )>,
        >,
    }

    impl CapturingSink {
        fn snapshot(
            &self,
        ) -> Vec<(
            crate::durability::journal::JournalEntryType,
            serde_json::Value,
        )> {
            self.events.lock().unwrap().clone()
        }
    }

    #[async_trait::async_trait]
    impl ExternalJournalSink for CapturingSink {
        async fn append(
            &self,
            _pid: crate::pid::Pid,
            entry_type: crate::durability::journal::JournalEntryType,
            payload: Option<Vec<u8>>,
        ) {
            let value = payload
                .as_deref()
                .and_then(|bytes| serde_json::from_slice(bytes).ok())
                .unwrap_or(serde_json::Value::Null);
            self.events.lock().unwrap().push((entry_type, value));
        }
    }

    fn make_manager_with_capture(
        log_dir: PathBuf,
    ) -> (Arc<ExternalProcessManager>, Arc<CapturingSink>) {
        let registry = Arc::new(open_test_registry());
        let sink = Arc::new(CapturingSink::default());
        let manager = Arc::new(ExternalProcessManager::new_with_sink(
            registry,
            log_dir,
            5_000,
            None,
            "exponential".into(),
            sink.clone(),
        ));
        (manager, sink)
    }

    #[tokio::test]
    async fn manager_spawn_echo_writes_log_and_exits() {
        let tmp = tempfile::tempdir().unwrap();
        let manager = make_manager(tmp.path().to_path_buf());
        let spec = ExternalProcessSpec {
            name: "echo-test".into(),
            command: "/bin/echo".into(),
            args: vec!["hello-from-zeptort".into()],
            cwd: PathBuf::from("/tmp"),
            restart_policy: ExternalRestartPolicy::Never,
            max_restarts: 0,
            env: HashMap::new(),
        };
        let outcome = manager.spawn(spec).await.unwrap();
        assert!(outcome.pid > 0);

        let final_record = manager
            .wait_until_exited("echo-test", std::time::Duration::from_secs(5))
            .await
            .expect("record exists");
        assert_eq!(final_record.state, ExternalProcessState::Exited);
        assert_eq!(final_record.exit_code, Some(0));

        // Log file should exist and contain the echoed text.
        let log_contents = std::fs::read_to_string(&final_record.log_file).unwrap();
        assert!(
            log_contents.contains("hello-from-zeptort"),
            "log did not contain echoed text: {log_contents}"
        );
    }

    #[tokio::test]
    async fn manager_rejects_duplicate_active_name() {
        let tmp = tempfile::tempdir().unwrap();
        let manager = make_manager(tmp.path().to_path_buf());
        let spec = ExternalProcessSpec {
            name: "dup-test".into(),
            command: "/bin/sleep".into(),
            args: vec!["5".into()],
            cwd: PathBuf::from("/tmp"),
            restart_policy: ExternalRestartPolicy::Never,
            max_restarts: 0,
            env: HashMap::new(),
        };
        manager.spawn(spec.clone()).await.unwrap();
        let err = manager.spawn(spec).await.unwrap_err();
        assert!(err.contains("already running"));
    }

    #[tokio::test]
    async fn manager_halt_terminates_long_running_child() {
        let tmp = tempfile::tempdir().unwrap();
        let manager = make_manager(tmp.path().to_path_buf());
        let spec = ExternalProcessSpec {
            name: "halt-test".into(),
            command: "/bin/sleep".into(),
            args: vec!["60".into()],
            cwd: PathBuf::from("/tmp"),
            restart_policy: ExternalRestartPolicy::Never,
            max_restarts: 0,
            env: HashMap::new(),
        };
        manager.spawn(spec).await.unwrap();

        // Give the child a moment to actually be running before we halt.
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        let halted = manager.halt("halt-test").await.unwrap();
        assert!(halted, "halt request should be delivered");

        let record = manager
            .wait_until_exited("halt-test", std::time::Duration::from_secs(10))
            .await
            .expect("record exists");
        assert_eq!(record.state, ExternalProcessState::Exited);
        // SIGTERM produces signal=15 on Unix; on a clean grace path the
        // child may also have exit_code=Some(0) if the shell wraps it. Just
        // verify the process is no longer running.
        assert!(
            record.exit_code.is_some() || record.signal.is_some(),
            "expected exit_code or signal to be set, got record={record:?}"
        );
    }

    #[tokio::test]
    async fn manager_halt_returns_false_for_unknown_name() {
        let tmp = tempfile::tempdir().unwrap();
        let manager = make_manager(tmp.path().to_path_buf());
        let halted = manager.halt("nonexistent").await.unwrap();
        assert!(!halted);
    }

    #[tokio::test]
    async fn manager_kill_immediate_signal() {
        let tmp = tempfile::tempdir().unwrap();
        let manager = make_manager(tmp.path().to_path_buf());
        let spec = ExternalProcessSpec {
            name: "kill-test".into(),
            command: "/bin/sleep".into(),
            args: vec!["60".into()],
            cwd: PathBuf::from("/tmp"),
            restart_policy: ExternalRestartPolicy::Never,
            max_restarts: 0,
            env: HashMap::new(),
        };
        manager.spawn(spec).await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        let killed = manager.kill("kill-test").await.unwrap();
        assert!(killed);
        let record = manager
            .wait_until_exited("kill-test", std::time::Duration::from_secs(5))
            .await
            .expect("record exists");
        assert_eq!(record.state, ExternalProcessState::Exited);
        // SIGKILL is signal 9 on Unix.
        #[cfg(unix)]
        assert_eq!(record.signal, Some(9));
    }

    #[tokio::test]
    async fn manager_on_failure_policy_restarts_until_max() {
        let tmp = tempfile::tempdir().unwrap();
        let manager = make_manager(tmp.path().to_path_buf());
        let spec = ExternalProcessSpec {
            name: "restart-test".into(),
            command: "/usr/bin/false".into(), // exits 1 immediately
            args: vec![],
            cwd: PathBuf::from("/tmp"),
            restart_policy: ExternalRestartPolicy::OnFailure,
            max_restarts: 2,
            env: HashMap::new(),
        };
        manager.spawn(spec).await.unwrap();
        // After all restarts, the process should give up. Backoff is
        // 100ms * 2^n: restart 1 = 200ms, restart 2 = 400ms. Plus the
        // initial run + 2 restart runs ≈ 700ms total in worst case.
        let record = manager
            .wait_until_exited("restart-test", std::time::Duration::from_secs(15))
            .await
            .expect("record exists");
        assert_eq!(record.state, ExternalProcessState::Exited);
        assert_eq!(record.exit_code, Some(1));
        assert_eq!(
            record.restart_count, 2,
            "expected 2 restarts before giving up, got {}",
            record.restart_count
        );
    }

    #[tokio::test]
    async fn manager_never_policy_does_not_restart() {
        let tmp = tempfile::tempdir().unwrap();
        let manager = make_manager(tmp.path().to_path_buf());
        let spec = ExternalProcessSpec {
            name: "never-restart-test".into(),
            command: "/usr/bin/false".into(),
            args: vec![],
            cwd: PathBuf::from("/tmp"),
            restart_policy: ExternalRestartPolicy::Never,
            max_restarts: 5,
            env: HashMap::new(),
        };
        manager.spawn(spec).await.unwrap();
        let record = manager
            .wait_until_exited("never-restart-test", std::time::Duration::from_secs(5))
            .await
            .expect("record exists");
        assert_eq!(record.exit_code, Some(1));
        assert_eq!(record.restart_count, 0);
    }

    #[tokio::test]
    async fn manager_on_failure_policy_skips_restart_on_clean_exit() {
        let tmp = tempfile::tempdir().unwrap();
        let manager = make_manager(tmp.path().to_path_buf());
        let spec = ExternalProcessSpec {
            name: "clean-exit-test".into(),
            command: "/usr/bin/true".into(), // exits 0
            args: vec![],
            cwd: PathBuf::from("/tmp"),
            restart_policy: ExternalRestartPolicy::OnFailure,
            max_restarts: 5,
            env: HashMap::new(),
        };
        manager.spawn(spec).await.unwrap();
        let record = manager
            .wait_until_exited("clean-exit-test", std::time::Duration::from_secs(5))
            .await
            .expect("record exists");
        assert_eq!(record.exit_code, Some(0));
        assert_eq!(record.restart_count, 0);
    }

    #[tokio::test]
    async fn manager_journals_spawn_and_exit_events() {
        use crate::durability::journal::JournalEntryType;

        let tmp = tempfile::tempdir().unwrap();
        let (manager, sink) = make_manager_with_capture(tmp.path().to_path_buf());
        let spec = ExternalProcessSpec {
            name: "journal-spawn-test".into(),
            command: "/bin/echo".into(),
            args: vec!["hi".into()],
            cwd: PathBuf::from("/tmp"),
            restart_policy: ExternalRestartPolicy::Never,
            max_restarts: 0,
            env: HashMap::new(),
        };
        manager.spawn(spec).await.unwrap();
        manager
            .wait_until_exited("journal-spawn-test", std::time::Duration::from_secs(5))
            .await
            .unwrap();

        let events = sink.snapshot();
        let kinds: Vec<_> = events.iter().map(|(k, _)| k.clone()).collect();
        assert!(
            kinds.contains(&JournalEntryType::ProcessSpawned),
            "missing ProcessSpawned: {kinds:?}"
        );
        assert!(
            kinds.contains(&JournalEntryType::ProcessExited),
            "missing ProcessExited: {kinds:?}"
        );

        // Verify spawn payload contents.
        let spawn_payload = events
            .iter()
            .find(|(k, _)| *k == JournalEntryType::ProcessSpawned)
            .unwrap()
            .1
            .clone();
        assert_eq!(spawn_payload["event"], "external_spawn");
        assert_eq!(spawn_payload["name"], "journal-spawn-test");
        assert_eq!(spawn_payload["command"], "/bin/echo");
        assert!(spawn_payload["pid"].as_u64().unwrap() > 0);

        // Verify exit payload contents.
        let exit_payload = events
            .iter()
            .find(|(k, _)| *k == JournalEntryType::ProcessExited)
            .unwrap()
            .1
            .clone();
        assert_eq!(exit_payload["event"], "external_exit");
        assert_eq!(exit_payload["name"], "journal-spawn-test");
        assert_eq!(exit_payload["exit_code"], 0);
    }

    #[tokio::test]
    async fn manager_journals_restart_event() {
        use crate::durability::journal::JournalEntryType;

        let tmp = tempfile::tempdir().unwrap();
        let (manager, sink) = make_manager_with_capture(tmp.path().to_path_buf());
        let spec = ExternalProcessSpec {
            name: "journal-restart-test".into(),
            command: "/usr/bin/false".into(),
            args: vec![],
            cwd: PathBuf::from("/tmp"),
            restart_policy: ExternalRestartPolicy::OnFailure,
            max_restarts: 1,
            env: HashMap::new(),
        };
        manager.spawn(spec).await.unwrap();
        manager
            .wait_until_exited("journal-restart-test", std::time::Duration::from_secs(15))
            .await
            .unwrap();

        let kinds: Vec<_> = sink.snapshot().iter().map(|(k, _)| k.clone()).collect();
        assert!(
            kinds
                .iter()
                .filter(|&k| *k == JournalEntryType::ProcessSpawned)
                .count()
                == 1,
            "expected 1 ProcessSpawned event, got: {kinds:?}"
        );
        assert!(
            kinds
                .iter()
                .filter(|&k| *k == JournalEntryType::ChildRestarted)
                .count()
                == 1,
            "expected 1 ChildRestarted event, got: {kinds:?}"
        );
        // 2 exits: original + 1 restart
        assert_eq!(
            kinds
                .iter()
                .filter(|&k| *k == JournalEntryType::ProcessExited)
                .count(),
            2
        );
    }

    #[tokio::test]
    async fn manager_journals_halt_request() {
        use crate::durability::journal::JournalEntryType;

        let tmp = tempfile::tempdir().unwrap();
        let (manager, sink) = make_manager_with_capture(tmp.path().to_path_buf());
        let spec = ExternalProcessSpec {
            name: "journal-halt-test".into(),
            command: "/bin/sleep".into(),
            args: vec!["60".into()],
            cwd: PathBuf::from("/tmp"),
            restart_policy: ExternalRestartPolicy::Never,
            max_restarts: 0,
            env: HashMap::new(),
        };
        manager.spawn(spec).await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        manager.halt("journal-halt-test").await.unwrap();
        manager
            .wait_until_exited("journal-halt-test", std::time::Duration::from_secs(10))
            .await
            .unwrap();

        let events = sink.snapshot();
        let halt_event = events
            .iter()
            .find(|(k, v)| {
                *k == JournalEntryType::MessageReceived && v["event"] == "external_halt_requested"
            })
            .expect("expected halt request journal entry");
        assert_eq!(halt_event.1["name"], "journal-halt-test");
        assert_eq!(halt_event.1["kind"], "graceful");
    }

    #[test]
    fn restart_backoff_is_exponential_capped() {
        assert_eq!(
            restart_backoff("exponential", 0),
            std::time::Duration::from_millis(100)
        );
        assert_eq!(
            restart_backoff("exponential", 1),
            std::time::Duration::from_millis(200)
        );
        assert_eq!(
            restart_backoff("exponential", 2),
            std::time::Duration::from_millis(400)
        );
        assert_eq!(
            restart_backoff("exponential", 3),
            std::time::Duration::from_millis(800)
        );
        // 100ms * 2^9 = 51200ms, capped to 30000ms
        assert_eq!(
            restart_backoff("exponential", 9),
            std::time::Duration::from_millis(30_000)
        );
        // Very large value: still capped, no overflow
        assert_eq!(
            restart_backoff("exponential", 100),
            std::time::Duration::from_millis(30_000)
        );
        assert_eq!(
            restart_backoff("linear", 2),
            std::time::Duration::from_millis(3_000)
        );
        assert_eq!(
            restart_backoff("immediate", 10),
            std::time::Duration::from_millis(0)
        );
    }

    #[tokio::test]
    async fn manager_kill_all_terminates_every_live_child() {
        let tmp = tempfile::tempdir().unwrap();
        let manager = make_manager(tmp.path().to_path_buf());
        for i in 0..3 {
            let spec = ExternalProcessSpec {
                name: format!("killall-{i}"),
                command: "/bin/sleep".into(),
                args: vec!["60".into()],
                cwd: PathBuf::from("/tmp"),
                restart_policy: ExternalRestartPolicy::Never,
                max_restarts: 0,
                env: HashMap::new(),
            };
            manager.spawn(spec).await.unwrap();
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        let killed_count = manager.kill_all().await;
        assert_eq!(killed_count, 3);
        for i in 0..3 {
            let name = format!("killall-{i}");
            let record = manager
                .wait_until_exited(&name, std::time::Duration::from_secs(5))
                .await
                .expect("record exists");
            assert_eq!(record.state, ExternalProcessState::Exited);
        }
    }

    #[tokio::test]
    async fn manager_injects_zeptort_env_vars() {
        let tmp = tempfile::tempdir().unwrap();
        let registry = Arc::new(open_test_registry());
        let manager = Arc::new(ExternalProcessManager::new(
            registry,
            tmp.path().to_path_buf(),
            5_000,
            Some("127.0.0.1:9090".into()),
        ));
        let spec = ExternalProcessSpec {
            name: "env-test".into(),
            command: "/bin/sh".into(),
            args: vec![
                "-c".into(),
                "echo NAME=$ZEPTORT_AGENT_NAME ADDR=$ZEPTORT_DAEMON_ADDR".into(),
            ],
            cwd: PathBuf::from("/tmp"),
            restart_policy: ExternalRestartPolicy::Never,
            max_restarts: 0,
            env: HashMap::new(),
        };
        manager.spawn(spec).await.unwrap();
        let record = manager
            .wait_until_exited("env-test", std::time::Duration::from_secs(5))
            .await
            .unwrap();
        assert_eq!(record.exit_code, Some(0));
        let log = std::fs::read_to_string(&record.log_file).unwrap();
        assert!(log.contains("NAME=env-test"), "log: {log}");
        assert!(log.contains("ADDR=127.0.0.1:9090"), "log: {log}");
    }

    #[test]
    fn registry_sweep_marks_active_records_as_exited() {
        let reg = open_test_registry();
        // Three records in different states.
        let mut running = ExternalProcessRecord::new(
            &ExternalProcessSpec {
                name: "running".into(),
                ..sample_spec()
            },
            PathBuf::from("/tmp/r.log"),
        );
        running.mark_running(1, 100);
        let mut halting = ExternalProcessRecord::new(
            &ExternalProcessSpec {
                name: "halting".into(),
                ..sample_spec()
            },
            PathBuf::from("/tmp/h.log"),
        );
        halting.mark_running(2, 100);
        halting.mark_halting();
        let mut exited = ExternalProcessRecord::new(
            &ExternalProcessSpec {
                name: "exited".into(),
                ..sample_spec()
            },
            PathBuf::from("/tmp/e.log"),
        );
        exited.mark_running(3, 100);
        exited.mark_exited(Some(0), None, 200);
        let starting = ExternalProcessRecord::new(
            &ExternalProcessSpec {
                name: "starting".into(),
                ..sample_spec()
            },
            PathBuf::from("/tmp/s.log"),
        );

        reg.upsert(&running).unwrap();
        reg.upsert(&halting).unwrap();
        reg.upsert(&exited).unwrap();
        reg.upsert(&starting).unwrap();

        let swept = reg.sweep_active_to_exited(9999).unwrap();
        let mut swept_names = swept.iter().map(|r| r.name.clone()).collect::<Vec<_>>();
        swept_names.sort();
        assert_eq!(swept_names, vec!["halting", "running", "starting"]);

        // Already-exited record untouched.
        let still_exited = reg.get_by_name("exited").unwrap().unwrap();
        assert_eq!(still_exited.state, ExternalProcessState::Exited);
        assert_eq!(still_exited.exit_code, Some(0));
        assert_eq!(still_exited.signal, None);

        // Swept records: state=Exited, exited_at=9999, signal=-1 (recovery sentinel).
        for name in ["running", "halting", "starting"] {
            let r = reg.get_by_name(name).unwrap().unwrap();
            assert_eq!(r.state, ExternalProcessState::Exited);
            assert_eq!(r.exited_at_ms, Some(9999));
            assert_eq!(r.signal, Some(-1));
        }
    }
}
