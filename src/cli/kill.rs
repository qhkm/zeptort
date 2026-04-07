//! `zeptort kill --all`
//!
//! Immediately SIGKILL every live external agent. Phase 1 only supports
//! the --all variant; per-name kill is via `halt <name>` (graceful) or
//! by re-running halt with a stricter restart_policy.

use crate::cli::client::DaemonClient;

pub fn run(addr: &str, token: Option<String>, all: bool) {
    if !all {
        eprintln!("error: zeptort kill currently requires --all");
        std::process::exit(2);
    }
    let client = DaemonClient::new(addr, token);
    match client.kill_all_external() {
        Ok(resp) => {
            println!("[zeptort] killed {} agent(s)", resp.killed_count);
        }
        Err(e) => {
            eprintln!("[zeptort] kill --all failed: {e}");
            std::process::exit(1);
        }
    }
}
