//! End-to-end integration tests for the Phase 1 Agent VM:
//! external process supervision, registry persistence, restart loop,
//! halt/kill, and recovery sweep across simulated daemon restart.
//!
//! These tests exercise the public API of `ExternalProcessManager` and
//! `ExternalProcessRegistry` directly, without spinning up the full
//! daemon. The HTTP layer is covered separately by tests in
//! `src/daemon/server.rs`.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use zeptort::daemon::external_process::{
    ExternalJournalSink, ExternalProcessManager, ExternalProcessRegistry, ExternalProcessSpec,
    ExternalProcessState, ExternalRestartPolicy, NullJournalSink,
};
use zeptort::durability::journal::JournalEntryType;

fn make_manager(
    sink: Arc<dyn ExternalJournalSink>,
    log_dir: PathBuf,
    registry_path: &str,
) -> Arc<ExternalProcessManager> {
    let registry = Arc::new(ExternalProcessRegistry::open(registry_path).unwrap());
    Arc::new(ExternalProcessManager::new_with_sink(
        registry,
        log_dir,
        2_000,
        Some("127.0.0.1:9090".into()),
        "exponential".into(),
        sink,
    ))
}

fn make_spec(name: &str, command: &str, args: Vec<&str>) -> ExternalProcessSpec {
    ExternalProcessSpec {
        name: name.into(),
        command: command.into(),
        args: args.into_iter().map(String::from).collect(),
        cwd: PathBuf::from("/tmp"),
        restart_policy: ExternalRestartPolicy::Never,
        max_restarts: 0,
        env: HashMap::new(),
    }
}

/// Capturing journal sink for assertion.
#[derive(Default)]
struct CaptureSink {
    events: std::sync::Mutex<Vec<(JournalEntryType, serde_json::Value)>>,
}

#[async_trait::async_trait]
impl ExternalJournalSink for CaptureSink {
    async fn append(
        &self,
        _pid: zeptort::pid::Pid,
        entry_type: JournalEntryType,
        payload: Option<Vec<u8>>,
    ) {
        let value = payload
            .as_deref()
            .and_then(|b| serde_json::from_slice(b).ok())
            .unwrap_or(serde_json::Value::Null);
        self.events.lock().unwrap().push((entry_type, value));
    }
}

impl CaptureSink {
    fn snapshot(&self) -> Vec<(JournalEntryType, serde_json::Value)> {
        self.events.lock().unwrap().clone()
    }
}

#[tokio::test]
async fn lifecycle_spawn_to_natural_exit() {
    let tmp = tempfile::tempdir().unwrap();
    let sink = Arc::new(CaptureSink::default());
    let manager = make_manager(sink.clone(), tmp.path().to_path_buf(), ":memory:");

    let spec = make_spec("life-1", "/bin/echo", vec!["natural-exit"]);
    let outcome = manager.spawn(spec).await.unwrap();
    assert!(outcome.pid > 0);
    let immediate_events: Vec<JournalEntryType> =
        sink.snapshot().into_iter().map(|(t, _)| t).collect();
    assert!(immediate_events.contains(&JournalEntryType::ProcessSpawned));

    let record = manager
        .wait_until_exited("life-1", Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(record.state, ExternalProcessState::Exited);
    assert_eq!(record.exit_code, Some(0));
    assert_eq!(record.restart_count, 0);

    let log = std::fs::read_to_string(&record.log_file).unwrap();
    assert!(log.contains("natural-exit"), "log: {log}");

    let events: Vec<JournalEntryType> = sink.snapshot().into_iter().map(|(t, _)| t).collect();
    assert!(events.contains(&JournalEntryType::ProcessSpawned));
    assert!(events.contains(&JournalEntryType::ProcessExited));
}

#[tokio::test]
async fn lifecycle_on_failure_restart_until_max() {
    let tmp = tempfile::tempdir().unwrap();
    let sink = Arc::new(CaptureSink::default());
    let manager = make_manager(sink.clone(), tmp.path().to_path_buf(), ":memory:");

    let mut spec = make_spec("life-2", "/usr/bin/false", vec![]);
    spec.restart_policy = ExternalRestartPolicy::OnFailure;
    spec.max_restarts = 2;
    manager.spawn(spec).await.unwrap();

    let record = manager
        .wait_until_exited("life-2", Duration::from_secs(15))
        .await
        .unwrap();
    assert_eq!(record.exit_code, Some(1));
    assert_eq!(record.restart_count, 2);

    let restart_events = sink
        .snapshot()
        .into_iter()
        .filter(|(t, _)| *t == JournalEntryType::ChildRestarted)
        .count();
    assert_eq!(restart_events, 2);
}

#[tokio::test]
async fn lifecycle_restart_spawn_failure_marks_record_exited() {
    let tmp = tempfile::tempdir().unwrap();
    let manager = make_manager(
        Arc::new(NullJournalSink),
        tmp.path().to_path_buf(),
        ":memory:",
    );
    let script = tmp.path().join("self-delete.sh");
    std::fs::write(&script, "#!/bin/sh\nrm \"$0\"\nexit 1\n").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mut permissions = std::fs::metadata(&script).unwrap().permissions();
        permissions.set_mode(0o755);
        std::fs::set_permissions(&script, permissions).unwrap();
    }

    let mut spec = make_spec("life-restart-fails", script.to_str().unwrap(), vec![]);
    spec.restart_policy = ExternalRestartPolicy::OnFailure;
    spec.max_restarts = 2;
    manager.spawn(spec).await.unwrap();

    let record = manager
        .wait_until_exited("life-restart-fails", Duration::from_secs(3))
        .await
        .expect("record should remain in registry");
    assert_eq!(record.state, ExternalProcessState::Exited);
    assert!(record.exited_at_ms.is_some());
}

#[tokio::test]
async fn lifecycle_halt_long_running_child() {
    let tmp = tempfile::tempdir().unwrap();
    let sink = Arc::new(CaptureSink::default());
    let manager = make_manager(sink.clone(), tmp.path().to_path_buf(), ":memory:");

    let spec = make_spec("life-3", "/bin/sleep", vec!["60"]);
    manager.spawn(spec).await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let halted = manager.halt("life-3").await.unwrap();
    assert!(halted);

    let record = manager
        .wait_until_exited("life-3", Duration::from_secs(10))
        .await
        .unwrap();
    assert_eq!(record.state, ExternalProcessState::Exited);

    let halt_event = sink.snapshot().into_iter().find(|(t, v)| {
        *t == JournalEntryType::MessageReceived && v["event"] == "external_halt_requested"
    });
    assert!(halt_event.is_some(), "halt event should be journaled");
}

#[tokio::test]
async fn lifecycle_kill_all_terminates_every_live_child() {
    let tmp = tempfile::tempdir().unwrap();
    let manager = make_manager(
        Arc::new(NullJournalSink),
        tmp.path().to_path_buf(),
        ":memory:",
    );

    for i in 0..3 {
        let spec = make_spec(&format!("life-4-{i}"), "/bin/sleep", vec!["60"]);
        manager.spawn(spec).await.unwrap();
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    let killed = manager.kill_all().await;
    assert_eq!(killed, 3);

    for i in 0..3 {
        let r = manager
            .wait_until_exited(&format!("life-4-{i}"), Duration::from_secs(5))
            .await
            .unwrap();
        assert_eq!(r.state, ExternalProcessState::Exited);
    }
}

#[tokio::test]
async fn lifecycle_recovery_sweep_after_simulated_daemon_restart() {
    // Use a file-backed registry so a "second daemon" can re-open it.
    let tmp = tempfile::tempdir().unwrap();
    let log_dir = tmp.path().to_path_buf();
    let registry_path = tmp.path().join("registry.db");
    let registry_path_str = registry_path.to_string_lossy().into_owned();

    // First "daemon" spawns a long-running child and forgets about it
    // (we drop the manager without halting, simulating an abrupt daemon
    // crash). The OS child becomes orphaned but the registry row remains
    // marked as Running.
    {
        let manager = make_manager(
            Arc::new(NullJournalSink),
            log_dir.clone(),
            &registry_path_str,
        );
        let spec = make_spec("life-5", "/bin/sleep", vec!["60"]);
        manager.spawn(spec).await.unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        // Look up the record before dropping the manager so we have its PID
        // (so we can clean up the orphaned OS process at the end of the test).
        let record = manager.registry().get_by_name("life-5").unwrap().unwrap();
        assert_eq!(record.state, ExternalProcessState::Running);
        let pid = record.pid.unwrap();

        // Drop the manager. The OS process is now orphaned. Use libc::kill
        // directly to clean it up so the test doesn't leave a zombie sleep
        // process lingering on the test host.
        drop(manager);
        unsafe {
            libc::kill(pid as libc::pid_t, libc::SIGKILL);
        }
    }

    // Second "daemon" opens the same registry and runs a recovery sweep.
    {
        let registry = Arc::new(ExternalProcessRegistry::open(&registry_path_str).unwrap());
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        let swept = registry.sweep_active_to_exited(now_ms).unwrap();
        assert_eq!(
            swept.iter().map(|r| r.name.as_str()).collect::<Vec<_>>(),
            vec!["life-5"]
        );
        let record = registry.get_by_name("life-5").unwrap().unwrap();
        assert_eq!(record.state, ExternalProcessState::Exited);
        // Sentinel signal -1 indicates daemon-recovery cleanup.
        assert_eq!(record.signal, Some(-1));
    }
}
