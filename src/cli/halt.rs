//! `zeptort halt <name>`
//!
//! Send a graceful halt request (SIGTERM, then SIGKILL after grace period)
//! to a named external agent.

use crate::cli::client::DaemonClient;

pub fn run(addr: &str, token: Option<String>, name: String) {
    let client = DaemonClient::new(addr, token);
    match client.halt_external(&name) {
        Ok(resp) if resp.halted => {
            println!("[zeptort] halt requested for {name}");
        }
        Ok(_) => {
            eprintln!("[zeptort] no live agent named '{name}'");
            std::process::exit(1);
        }
        Err(e) => {
            eprintln!("[zeptort] halt '{name}' failed: {e}");
            std::process::exit(1);
        }
    }
}
