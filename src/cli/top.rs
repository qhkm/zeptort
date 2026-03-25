use crate::cli::client::*;
use std::collections::HashMap;

/// Entry point: fetch data from daemon and print dashboard.
pub fn run(addr: &str, token: Option<String>, json: bool, live: bool) {
    if live {
        #[cfg(feature = "tui")]
        {
            crate::cli::top_tui::run_tui(addr, token);
            return;
        }
        #[cfg(not(feature = "tui"))]
        {
            eprintln!("live mode requires --features tui");
            std::process::exit(1);
        }
    }

    let client = DaemonClient::new(addr, token);

    let processes = match client.processes() {
        Ok(p) => p,
        Err(e) => {
            eprintln!("error: {e}");
            std::process::exit(1);
        }
    };

    let metrics = match client.metrics() {
        Ok(m) => m,
        Err(e) => {
            eprintln!("error: {e}");
            std::process::exit(1);
        }
    };

    let verify = client.journal_verify();

    let approvals = match client.approvals() {
        Ok(a) => a,
        Err(_) => vec![],
    };

    if json {
        println!("{}", format_json(&processes, &metrics, &verify, &approvals));
    } else {
        print!("{}", format_dashboard(&processes, &metrics, &verify, &approvals));
    }
}

/// Render a human-readable text dashboard.
pub fn format_dashboard(
    processes: &[ProcessInfo],
    metrics: &MetricsResponse,
    verify: &Result<VerifyResponse, ClientError>,
    approvals: &[ApprovalInfo],
) -> String {
    let mut out = String::new();

    // ── Header ──
    out.push_str(&format!(
        "ZeptoRT{:>width$}\n\n",
        format!("{} processes", processes.len()),
        width = 42 - "ZeptoRT".len()
    ));

    // ── Processes ──
    out.push_str("PROCESSES\n");
    out.push_str("  PID   NAME                 STATE\n");
    for p in processes {
        let name = p.name.as_deref().unwrap_or("-");
        out.push_str(&format!(
            "  {:<6}{:<21}{}\n",
            p.pid, name, p.state
        ));
    }
    out.push('\n');

    // ── Effects ──
    out.push_str("EFFECTS\n");
    out.push_str(&format!(
        "  Dispatched: {}    Completed: {}    Failed: {}\n\n",
        metric(metrics, "effects.dispatched"),
        metric(metrics, "effects.completed"),
        metric(metrics, "effects.failed"),
    ));

    // ── Durability ──
    out.push_str("DURABILITY\n");
    out.push_str(&format!(
        "  Turns committed: {}\n",
        metric(metrics, "turns.committed")
    ));

    match verify {
        Ok(v) => {
            if let Some(ref msg) = v.message {
                out.push_str(&format!("  Hash chain: {msg}\n"));
            } else if v.chain_intact {
                out.push_str(&format!(
                    "  Hash chain: intact ({} entries verified)\n",
                    v.entries_checked
                ));
            } else {
                let err_msg = v
                    .error
                    .as_deref()
                    .unwrap_or("unknown verification failure");
                out.push_str(&format!("  Hash chain: BROKEN ({err_msg})\n"));
            }
        }
        Err(_) => {
            out.push_str("  Hash chain: [unavailable]\n");
        }
    }

    // ── Shield (conditional) ──
    let shield_scanned = metric(metrics, "shield.scanned");
    let shield_blocked = metric(metrics, "shield.blocked");
    let shield_redacted = metric(metrics, "shield.redacted");

    if shield_scanned != 0 || shield_blocked != 0 || shield_redacted != 0 {
        out.push('\n');
        out.push_str("SHIELD\n");
        out.push_str(&format!(
            "  Scanned: {}    Blocked: {}    Redacted: {}\n",
            shield_scanned, shield_blocked, shield_redacted
        ));
    }

    // ── Approvals (conditional) ──
    let pending = approvals.len() as i64;
    let approved = metric(metrics, "approvals.approved");
    let denied = metric(metrics, "approvals.denied");

    if pending != 0 || approved != 0 || denied != 0 {
        out.push('\n');
        out.push_str("APPROVALS\n");
        out.push_str(&format!(
            "  Pending: {}    Approved: {}    Denied: {}\n",
            pending, approved, denied
        ));
    }

    out
}

/// Render a JSON dashboard.
pub fn format_json(
    processes: &[ProcessInfo],
    metrics: &MetricsResponse,
    verify: &Result<VerifyResponse, ClientError>,
    approvals: &[ApprovalInfo],
) -> String {
    let mut root = serde_json::Map::new();

    // Processes
    let procs: Vec<serde_json::Value> = processes
        .iter()
        .map(|p| {
            serde_json::json!({
                "pid": p.pid,
                "name": p.name,
                "state": p.state,
            })
        })
        .collect();
    root.insert("processes".into(), serde_json::Value::Array(procs));

    // Effects
    root.insert(
        "effects".into(),
        serde_json::json!({
            "dispatched": metric(metrics, "effects.dispatched"),
            "completed": metric(metrics, "effects.completed"),
            "failed": metric(metrics, "effects.failed"),
        }),
    );

    // Durability
    let durability = match verify {
        Ok(v) => {
            let mut d = serde_json::Map::new();
            d.insert(
                "turns_committed".into(),
                serde_json::json!(metric(metrics, "turns.committed")),
            );
            d.insert("entries_checked".into(), serde_json::json!(v.entries_checked));
            d.insert("chain_intact".into(), serde_json::json!(v.chain_intact));
            if let Some(ref err) = v.error {
                d.insert("error".into(), serde_json::json!(err));
            }
            if let Some(ref msg) = v.message {
                d.insert("message".into(), serde_json::json!(msg));
            }
            serde_json::Value::Object(d)
        }
        Err(_) => {
            serde_json::json!({
                "turns_committed": metric(metrics, "turns.committed"),
                "available": false,
            })
        }
    };
    root.insert("durability".into(), durability);

    // Shield (always included in JSON)
    root.insert(
        "shield".into(),
        serde_json::json!({
            "scanned": metric(metrics, "shield.scanned"),
            "blocked": metric(metrics, "shield.blocked"),
            "redacted": metric(metrics, "shield.redacted"),
        }),
    );

    // Approvals
    let pending_list: Vec<serde_json::Value> = approvals
        .iter()
        .map(|a| {
            serde_json::json!({
                "effect_id": a.effect_id,
                "pid": a.pid,
                "kind": a.kind,
                "description": a.description,
            })
        })
        .collect();
    root.insert(
        "approvals".into(),
        serde_json::json!({
            "pending": pending_list,
            "approved": metric(metrics, "approvals.approved"),
            "denied": metric(metrics, "approvals.denied"),
        }),
    );

    serde_json::to_string_pretty(&serde_json::Value::Object(root))
        .unwrap_or_else(|_| "{}".into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cli::client::*;
    use std::collections::HashMap;

    fn mock_processes() -> Vec<ProcessInfo> {
        vec![
            ProcessInfo {
                pid: 1,
                name: Some("researcher".into()),
                state: "Ready".into(),
            },
            ProcessInfo {
                pid: 2,
                name: Some("notifier".into()),
                state: "WaitingEffect".into(),
            },
        ]
    }

    fn mock_metrics() -> MetricsResponse {
        let mut m = HashMap::new();
        m.insert("effects.dispatched".into(), 112);
        m.insert("effects.completed".into(), 106);
        m.insert("effects.failed".into(), 4);
        m.insert("turns.committed".into(), 170);
        m
    }

    fn mock_verify_ok() -> Result<VerifyResponse, ClientError> {
        Ok(VerifyResponse {
            entries_checked: 512,
            chain_intact: true,
            error: None,
            message: None,
        })
    }

    #[test]
    fn test_dashboard_header() {
        let out = format_dashboard(&mock_processes(), &mock_metrics(), &mock_verify_ok(), &[]);
        assert!(out.contains("ZeptoRT"));
        assert!(out.contains("2 processes"));
    }

    #[test]
    fn test_dashboard_processes() {
        let out = format_dashboard(&mock_processes(), &mock_metrics(), &mock_verify_ok(), &[]);
        assert!(out.contains("researcher"));
        assert!(out.contains("Ready"));
        assert!(out.contains("notifier"));
    }

    #[test]
    fn test_dashboard_effects() {
        let out = format_dashboard(&mock_processes(), &mock_metrics(), &mock_verify_ok(), &[]);
        assert!(out.contains("Dispatched: 112"));
        assert!(out.contains("Completed: 106"));
        assert!(out.contains("Failed: 4"));
    }

    #[test]
    fn test_dashboard_durability() {
        let out = format_dashboard(&mock_processes(), &mock_metrics(), &mock_verify_ok(), &[]);
        assert!(out.contains("Turns committed: 170"));
        assert!(out.contains("intact (512 entries verified)"));
    }

    #[test]
    fn test_shield_hidden_when_zero() {
        let out = format_dashboard(&mock_processes(), &mock_metrics(), &mock_verify_ok(), &[]);
        assert!(!out.contains("SHIELD"));
    }

    #[test]
    fn test_shield_shown_when_active() {
        let mut m = mock_metrics();
        m.insert("shield.scanned".into(), 89);
        m.insert("shield.blocked".into(), 3);
        m.insert("shield.redacted".into(), 7);
        let out = format_dashboard(&mock_processes(), &m, &mock_verify_ok(), &[]);
        assert!(out.contains("SHIELD"));
        assert!(out.contains("Scanned: 89"));
    }

    #[test]
    fn test_approvals_hidden_when_zero() {
        let out = format_dashboard(&mock_processes(), &mock_metrics(), &mock_verify_ok(), &[]);
        assert!(!out.contains("APPROVALS"));
    }

    #[test]
    fn test_json_output_valid() {
        let json_str = format_json(&mock_processes(), &mock_metrics(), &mock_verify_ok(), &[]);
        let parsed: serde_json::Value =
            serde_json::from_str(&json_str).expect("should be valid JSON");
        assert!(parsed["processes"].is_array());
        assert_eq!(parsed["effects"]["dispatched"], 112);
        assert_eq!(parsed["durability"]["chain_intact"], true);
    }

    #[test]
    fn test_verify_unavailable() {
        let verify_err: Result<VerifyResponse, ClientError> = Err(ClientError::ConnectionRefused);
        let out = format_dashboard(&mock_processes(), &mock_metrics(), &verify_err, &[]);
        assert!(out.contains("[unavailable]"));
    }

    // ── Additional edge-case tests ──

    #[test]
    fn test_verify_broken() {
        let verify = Ok(VerifyResponse {
            entries_checked: 100,
            chain_intact: false,
            error: Some("mismatch at entry 42".into()),
            message: None,
        });
        let out = format_dashboard(&mock_processes(), &mock_metrics(), &verify, &[]);
        assert!(out.contains("BROKEN"));
        assert!(out.contains("mismatch at entry 42"));
    }

    #[test]
    fn test_verify_message_override() {
        let verify = Ok(VerifyResponse {
            entries_checked: 0,
            chain_intact: true,
            error: None,
            message: Some("durability disabled".into()),
        });
        let out = format_dashboard(&mock_processes(), &mock_metrics(), &verify, &[]);
        assert!(out.contains("durability disabled"));
        assert!(!out.contains("intact (0 entries verified)"));
    }

    #[test]
    fn test_approvals_shown_when_pending() {
        let approvals = vec![ApprovalInfo {
            effect_id: "eff-001".into(),
            pid: 1,
            kind: "http".into(),
            description: Some("send email".into()),
        }];
        let out = format_dashboard(&mock_processes(), &mock_metrics(), &mock_verify_ok(), &approvals);
        assert!(out.contains("APPROVALS"));
        assert!(out.contains("Pending: 1"));
    }

    #[test]
    fn test_approvals_shown_when_approved_nonzero() {
        let mut m = mock_metrics();
        m.insert("approvals.approved".into(), 5);
        let out = format_dashboard(&mock_processes(), &m, &mock_verify_ok(), &[]);
        assert!(out.contains("APPROVALS"));
        assert!(out.contains("Approved: 5"));
    }

    #[test]
    fn test_empty_processes() {
        let out = format_dashboard(&[], &mock_metrics(), &mock_verify_ok(), &[]);
        assert!(out.contains("0 processes"));
        assert!(out.contains("PROCESSES"));
    }

    #[test]
    fn test_process_without_name() {
        let procs = vec![ProcessInfo {
            pid: 99,
            name: None,
            state: "Running".into(),
        }];
        let out = format_dashboard(&procs, &mock_metrics(), &mock_verify_ok(), &[]);
        assert!(out.contains("-"));
        assert!(out.contains("Running"));
    }

    #[test]
    fn test_json_verify_unavailable() {
        let verify_err: Result<VerifyResponse, ClientError> = Err(ClientError::Timeout);
        let json_str = format_json(&mock_processes(), &mock_metrics(), &verify_err, &[]);
        let parsed: serde_json::Value = serde_json::from_str(&json_str).unwrap();
        assert_eq!(parsed["durability"]["available"], false);
    }

    #[test]
    fn test_json_approvals_pending_list() {
        let approvals = vec![ApprovalInfo {
            effect_id: "eff-001".into(),
            pid: 3,
            kind: "llm".into(),
            description: None,
        }];
        let json_str = format_json(&mock_processes(), &mock_metrics(), &mock_verify_ok(), &approvals);
        let parsed: serde_json::Value = serde_json::from_str(&json_str).unwrap();
        assert_eq!(parsed["approvals"]["pending"][0]["effect_id"], "eff-001");
        assert_eq!(parsed["approvals"]["pending"][0]["pid"], 3);
    }

    #[test]
    fn test_json_shield_always_present() {
        let json_str = format_json(&mock_processes(), &mock_metrics(), &mock_verify_ok(), &[]);
        let parsed: serde_json::Value = serde_json::from_str(&json_str).unwrap();
        assert!(parsed["shield"].is_object());
        assert_eq!(parsed["shield"]["scanned"], 0);
    }
}
