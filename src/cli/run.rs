//! `zeptort run --name <name> -- <command> [args...]`
//!
//! Phase 1 of Agent VM. Spawns an arbitrary command under the daemon's
//! supervision and returns immediately with the assigned PID and log file
//! path. Detached/streaming attach is out of scope for Phase 1.

use crate::cli::client::{DaemonClient, ExternalSpawnRequest};

pub fn run(
    addr: &str,
    token: Option<String>,
    name: String,
    restart_policy: Option<String>,
    cwd: Option<String>,
    max_restarts: Option<u32>,
    command_and_args: Vec<String>,
) {
    if command_and_args.is_empty() {
        eprintln!("error: no command supplied after '--'");
        std::process::exit(2);
    }
    let mut iter = command_and_args.into_iter();
    let command = iter.next().unwrap();
    let args: Vec<String> = iter.collect();
    let cwd = cwd.or_else(|| {
        std::env::current_dir()
            .ok()
            .map(|path| path.to_string_lossy().into_owned())
    });

    let client = DaemonClient::new(addr, token);
    let req = ExternalSpawnRequest {
        name: name.clone(),
        command,
        args,
        cwd,
        restart_policy,
        max_restarts,
    };
    match client.spawn_external(&req) {
        Ok(resp) => {
            println!("[zeptort] started {name}");
            println!("[zeptort] pid: {}", resp.pid);
            println!("[zeptort] log: {}", resp.log_file);
        }
        Err(e) => {
            eprintln!("[zeptort] failed to start '{name}': {e}");
            std::process::exit(1);
        }
    }
}
