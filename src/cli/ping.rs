//! `zeptort ping`
//!
//! Liveness check: exit 0 if the daemon is reachable, 1 otherwise.

use crate::cli::client::DaemonClient;

pub fn run(addr: &str, token: Option<String>) {
    let client = DaemonClient::new(addr, token);
    match client.ping() {
        Ok(resp) => {
            println!(
                "alive (version={}, uptime_ms={})",
                resp.version, resp.uptime_ms
            );
        }
        Err(e) => {
            eprintln!("{e}");
            std::process::exit(1);
        }
    }
}
