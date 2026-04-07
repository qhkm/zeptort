//! `zeptort status [<name>]`
//!
//! Without a name: prints a one-row-per-agent summary table of all
//! external processes (running and exited).
//! With a name: prints the detailed view including recent log lines.

use crate::cli::client::{DaemonClient, ExternalAgentDetail, ExternalAgentSummary};

pub fn run(addr: &str, token: Option<String>, name: Option<String>) {
    let client = DaemonClient::new(addr, token);
    match name {
        Some(name) => match client.get_external(&name) {
            Ok(detail) => print!("{}", format_detail(&detail)),
            Err(e) => {
                eprintln!("error: {e}");
                std::process::exit(1);
            }
        },
        None => match client.list_external() {
            Ok(items) => print!("{}", format_summary_table(&items)),
            Err(e) => {
                eprintln!("error: {e}");
                std::process::exit(1);
            }
        },
    }
}

pub fn format_summary_table(items: &[ExternalAgentSummary]) -> String {
    if items.is_empty() {
        return "no external agents\n".to_string();
    }
    let mut out = String::new();
    out.push_str(&format!(
        "{:<20} {:<8} {:<10} {:<12} {:<10} {}\n",
        "NAME", "PID", "STATE", "UPTIME", "RESTARTS", "EXIT"
    ));
    for item in items {
        let pid = item
            .pid
            .map(|p| p.to_string())
            .unwrap_or_else(|| "-".into());
        let uptime = format_duration_ms(item.uptime_ms);
        let restarts = format!("{}/{}", item.restart_count, item.max_restarts);
        let exit = match (item.exit_code, item.signal) {
            (Some(code), _) => code.to_string(),
            (None, Some(sig)) if sig == -1 => "recovered".into(),
            (None, Some(sig)) => format!("sig {sig}"),
            (None, None) => "-".into(),
        };
        out.push_str(&format!(
            "{:<20} {:<8} {:<10} {:<12} {:<10} {}\n",
            truncate(&item.name, 20),
            pid,
            item.state,
            uptime,
            restarts,
            exit
        ));
    }
    out
}

pub fn format_detail(detail: &ExternalAgentDetail) -> String {
    let s = &detail.summary;
    let mut out = String::new();
    out.push_str(&format!("Name:           {}\n", s.name));
    out.push_str(&format!("State:          {}\n", s.state));
    out.push_str(&format!(
        "PID:            {}\n",
        s.pid.map(|p| p.to_string()).unwrap_or_else(|| "-".into())
    ));
    let cmd_line = std::iter::once(s.command.clone())
        .chain(s.args.iter().cloned())
        .collect::<Vec<_>>()
        .join(" ");
    out.push_str(&format!("Command:        {cmd_line}\n"));
    out.push_str(&format!(
        "Restart policy: {} (count {}/{})\n",
        s.restart_policy, s.restart_count, s.max_restarts
    ));
    if let Some(start) = s.started_at_ms {
        out.push_str(&format!("Started:        {}\n", format_unix_ms(start)));
    }
    if let Some(end) = s.exited_at_ms {
        out.push_str(&format!("Exited:         {}\n", format_unix_ms(end)));
    }
    out.push_str(&format!(
        "Uptime:         {}\n",
        format_duration_ms(s.uptime_ms)
    ));
    if let Some(code) = s.exit_code {
        out.push_str(&format!("Exit code:      {code}\n"));
    }
    if let Some(sig) = s.signal {
        let label = if sig == -1 {
            "daemon-recovery".to_string()
        } else {
            sig.to_string()
        };
        out.push_str(&format!("Signal:         {label}\n"));
    }
    out.push_str(&format!("Log file:       {}\n", s.log_file));
    if !detail.recent_log_lines.is_empty() {
        out.push_str("Recent output:\n");
        for line in &detail.recent_log_lines {
            out.push_str(&format!("  {line}\n"));
        }
    }
    out
}

fn format_duration_ms(ms: u64) -> String {
    if ms == 0 {
        return "-".into();
    }
    let secs = ms / 1000;
    if secs < 60 {
        format!("{secs}s")
    } else if secs < 3600 {
        format!("{}m{}s", secs / 60, secs % 60)
    } else {
        format!("{}h{}m", secs / 3600, (secs % 3600) / 60)
    }
}

fn format_unix_ms(ms: u64) -> String {
    // Phase 1: print as a raw integer + a coarse human form. Avoid pulling
    // in chrono just for this.
    let secs = ms / 1000;
    format!("{ms} (epoch_secs={secs})")
}

fn truncate(s: &str, max: usize) -> String {
    if s.len() <= max {
        s.to_string()
    } else {
        format!("{}…", &s[..max - 1])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_summary(name: &str, state: &str, pid: Option<u32>) -> ExternalAgentSummary {
        ExternalAgentSummary {
            name: name.into(),
            state: state.into(),
            pid,
            command: "/bin/echo".into(),
            args: vec!["hello".into()],
            restart_policy: "on-failure".into(),
            restart_count: 0,
            max_restarts: 3,
            started_at_ms: Some(1_700_000_000_000),
            exited_at_ms: None,
            exit_code: None,
            signal: None,
            uptime_ms: 12_345,
            log_file: "/tmp/x.log".into(),
        }
    }

    #[test]
    fn empty_table_message() {
        let out = format_summary_table(&[]);
        assert!(out.contains("no external agents"));
    }

    #[test]
    fn table_includes_header_and_row() {
        let item = sample_summary("zeptoclaw", "running", Some(4321));
        let out = format_summary_table(&[item]);
        assert!(out.contains("NAME"));
        assert!(out.contains("zeptoclaw"));
        assert!(out.contains("4321"));
        assert!(out.contains("running"));
    }

    #[test]
    fn detail_view_lists_command_and_log_lines() {
        let detail = ExternalAgentDetail {
            summary: sample_summary("zeptoclaw", "exited", Some(4321)),
            recent_log_lines: vec!["line1".into(), "line2".into()],
        };
        let out = format_detail(&detail);
        assert!(out.contains("Name:           zeptoclaw"));
        assert!(out.contains("Command:        /bin/echo hello"));
        assert!(out.contains("line1"));
        assert!(out.contains("line2"));
    }

    #[test]
    fn duration_formatter_handles_units() {
        assert_eq!(format_duration_ms(0), "-");
        assert_eq!(format_duration_ms(5_000), "5s");
        assert_eq!(format_duration_ms(125_000), "2m5s");
        assert_eq!(format_duration_ms(7_265_000), "2h1m");
    }

    #[test]
    fn truncate_helper() {
        assert_eq!(truncate("short", 10), "short");
        // 9 chars + ellipsis = 10 visible chars total at max=10.
        assert_eq!(truncate("a-very-long-name", 10), "a-very-lo\u{2026}");
    }
}
