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

use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};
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
        .map_err(|e| format!("create external_processes table: {e}"))
    }

    /// Insert a new record or replace an existing one with the same name.
    pub fn upsert(&self, record: &ExternalProcessRecord) -> Result<(), String> {
        let conn = self.conn.lock().map_err(|_| "registry lock poisoned")?;
        let args_json = serde_json::to_string(&record.args)
            .map_err(|e| format!("serialize args: {e}"))?;
        conn.execute(
            "INSERT INTO external_processes
                (name, command, args_json, cwd, state, restart_policy, max_restarts,
                 restart_count, pid, started_at_ms, exited_at_ms, exit_code, signal, log_file)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)
             ON CONFLICT(name) DO UPDATE SET
                command        = excluded.command,
                args_json      = excluded.args_json,
                cwd            = excluded.cwd,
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
                "SELECT name, command, args_json, cwd, state, restart_policy, max_restarts,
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
                "SELECT name, command, args_json, cwd, state, restart_policy, max_restarts,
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
            .execute("DELETE FROM external_processes WHERE name = ?1", params![name])
            .map_err(|e| format!("delete external process: {e}"))?;
        Ok(n > 0)
    }

    /// Recovery sweep: any record currently marked as `Starting`, `Running`,
    /// or `Halting` is treated as orphaned (its child PID is no longer
    /// reachable) and force-marked as `Exited` with a daemon-recovery signal.
    /// Returns the names of records that were swept.
    pub fn sweep_active_to_exited(&self, now_ms: u64) -> Result<Vec<String>, String> {
        let conn = self.conn.lock().map_err(|_| "registry lock poisoned")?;
        // Use a sentinel signal value to mark daemon-recovery cleanup distinct
        // from real signal-kills. We use -1 (not a valid POSIX signal number).
        const RECOVERY_SIGNAL: i32 = -1;
        let mut stmt = conn
            .prepare(
                "SELECT name FROM external_processes
                 WHERE state IN ('starting', 'running', 'halting')",
            )
            .map_err(|e| format!("prepare sweep query: {e}"))?;
        let mut rows = stmt.query([]).map_err(|e| format!("sweep query: {e}"))?;
        let mut names = Vec::new();
        while let Some(row) = rows.next().map_err(|e| format!("sweep row: {e}"))? {
            let name: String = row.get(0).map_err(|e| format!("sweep get name: {e}"))?;
            names.push(name);
        }
        drop(rows);
        drop(stmt);
        for name in &names {
            conn.execute(
                "UPDATE external_processes
                 SET state = 'exited', exited_at_ms = ?1, signal = ?2
                 WHERE name = ?3",
                params![now_ms as i64, RECOVERY_SIGNAL, name],
            )
            .map_err(|e| format!("sweep update: {e}"))?;
        }
        Ok(names)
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

/// In-memory handle to a live child process. Held only while the child is
/// alive — once the watcher task observes exit, it removes the entry.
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
}

impl ExternalProcessManager {
    /// Construct a manager. `log_dir` will be created on first spawn if
    /// it does not exist. `daemon_addr` (if set) is exported as
    /// `ZEPTORT_DAEMON_ADDR` to wrapped processes for Phase 2 cooperative
    /// reporting.
    pub fn new(
        registry: Arc<ExternalProcessRegistry>,
        log_dir: PathBuf,
        grace_ms: u64,
        daemon_addr: Option<String>,
    ) -> Self {
        Self {
            registry,
            live: Arc::new(AsyncMutex::new(HashMap::new())),
            log_dir,
            grace_ms,
            daemon_addr,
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
    /// and stderr to a log file, and starts a watcher task that updates
    /// the registry when the child exits.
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
        let stdout_file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&log_file_path)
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
        if let Some(addr) = &self.daemon_addr {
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

        // Spawn the watcher task. The watcher owns the Child until it exits.
        let registry = self.registry.clone();
        let live_handle = self.live.clone();
        let name_for_watcher = spec.name.clone();
        let grace_ms = self.grace_ms;
        tokio::spawn(watch_child(
            child,
            halt_rx,
            registry,
            live_handle,
            name_for_watcher,
            grace_ms,
        ));

        Ok(SpawnOutcome {
            name: spec.name,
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

async fn watch_child(
    mut child: tokio::process::Child,
    mut halt_rx: tokio::sync::mpsc::Receiver<HaltKind>,
    registry: Arc<ExternalProcessRegistry>,
    live: Arc<AsyncMutex<HashMap<String, LiveChild>>>,
    name: String,
    grace_ms: u64,
) {
    let pid = child.id();

    // Outer loop: we may receive a halt request while the child is still
    // running. After handling it, we go back to waiting on `child.wait()`.
    let exit_status = loop {
        tokio::select! {
            res = child.wait() => {
                break res;
            }
            Some(kind) = halt_rx.recv() => {
                match kind {
                    HaltKind::Graceful => {
                        if let Some(pid) = pid {
                            send_sigterm(pid);
                        }
                        // Wait grace period for the child to exit on its own.
                        let grace = std::time::Duration::from_millis(grace_ms);
                        tokio::select! {
                            res = child.wait() => break res,
                            _ = tokio::time::sleep(grace) => {
                                // Grace period elapsed; force kill.
                                let _ = child.start_kill();
                            }
                        }
                    }
                    HaltKind::Immediate => {
                        let _ = child.start_kill();
                    }
                }
            }
        }
    };

    let now_ms = current_millis();
    let (exit_code, signal) = match exit_status {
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
        Err(e) => {
            tracing::warn!(name = %name, error = %e, "child wait failed");
            (None, None)
        }
    };

    // Update the registry with the exit outcome.
    if let Ok(Some(mut record)) = registry.get_by_name(&name) {
        record.mark_exited(exit_code, signal, now_ms);
        if let Err(e) = registry.upsert(&record) {
            tracing::warn!(name = %name, error = %e, "failed to persist exit record");
        }
    }

    // Remove from live map.
    let mut live = live.lock().await;
    live.remove(&name);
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
    let args_json: String = row.get("args_json").map_err(|e| format!("args_json: {e}"))?;
    let args: Vec<String> =
        serde_json::from_str(&args_json).map_err(|e| format!("decode args: {e}"))?;
    let cwd: String = row.get("cwd").map_err(|e| format!("cwd: {e}"))?;
    let state_str: String = row.get("state").map_err(|e| format!("state: {e}"))?;
    let state = ExternalProcessState::from_str(&state_str)
        .ok_or_else(|| format!("unknown state '{state_str}'"))?;
    let policy_str: String = row
        .get("restart_policy")
        .map_err(|e| format!("restart_policy: {e}"))?;
    let restart_policy: ExternalRestartPolicy =
        policy_str.parse().map_err(|e: String| e)?;
    let max_restarts: u32 = row.get("max_restarts").map_err(|e| format!("max_restarts: {e}"))?;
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
    let exit_code: Option<i32> = row.get("exit_code").map_err(|e| format!("exit_code: {e}"))?;
    let signal: Option<i32> = row.get("signal").map_err(|e| format!("signal: {e}"))?;
    let log_file: String = row.get("log_file").map_err(|e| format!("log_file: {e}"))?;
    Ok(ExternalProcessRecord {
        name,
        command,
        args,
        cwd: PathBuf::from(cwd),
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
        let mut swept_sorted = swept.clone();
        swept_sorted.sort();
        assert_eq!(swept_sorted, vec!["halting", "running", "starting"]);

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
