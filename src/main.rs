use clap::{Parser, Subcommand};
use std::path::PathBuf;
use tracing_subscriber::EnvFilter;

#[derive(Parser)]
#[command(
    name = "zeptort",
    about = "Durable turn-based process runtime for AI agents"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Start the daemon -- load config, spawn agents, serve HTTP + MCP
    Daemon {
        /// Config file path (default: ./zeptort.toml)
        #[arg(short, long, default_value = "zeptort.toml")]
        config: PathBuf,
    },
    /// Validate config file without starting
    Check {
        /// Config file path
        #[arg(short, long, default_value = "zeptort.toml")]
        config: PathBuf,
    },
    /// Show runtime dashboard
    #[cfg(feature = "cli")]
    Top {
        /// Daemon address (host:port)
        #[arg(long, env = "ZEPTORT_ADDR", default_value = "127.0.0.1:9090")]
        addr: String,
        /// Bearer token for authentication
        #[arg(long, env = "ZEPTORT_TOKEN")]
        token: Option<String>,
        /// Output as JSON
        #[arg(long)]
        json: bool,
        /// Live-updating TUI mode
        #[arg(long)]
        live: bool,
    },
    /// Verify journal hash chain integrity
    #[cfg(feature = "cli")]
    Audit {
        /// Daemon address (host:port)
        #[arg(long, env = "ZEPTORT_ADDR", default_value = "127.0.0.1:9090")]
        addr: String,
        /// Bearer token for authentication
        #[arg(long, env = "ZEPTORT_TOKEN")]
        token: Option<String>,
    },
    /// Launch a wrapped external command under daemon supervision (Agent VM)
    #[cfg(feature = "cli")]
    Run {
        /// Daemon address (host:port)
        #[arg(long, env = "ZEPTORT_ADDR", default_value = "127.0.0.1:9090")]
        addr: String,
        /// Bearer token for authentication
        #[arg(long, env = "ZEPTORT_TOKEN")]
        token: Option<String>,
        /// Logical agent name (must be unique among live agents)
        #[arg(long)]
        name: String,
        /// Restart policy: never | on-failure | always
        #[arg(long)]
        restart: Option<String>,
        /// Working directory for the wrapped command (defaults to current dir)
        #[arg(long)]
        cwd: Option<String>,
        /// Maximum restart attempts before giving up
        #[arg(long)]
        max_restarts: Option<u32>,
        /// Command and arguments. Use `--` to separate from zeptort flags.
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        command: Vec<String>,
    },
    /// List wrapped external agents (or detail one by name)
    #[cfg(feature = "cli")]
    Status {
        /// Daemon address (host:port)
        #[arg(long, env = "ZEPTORT_ADDR", default_value = "127.0.0.1:9090")]
        addr: String,
        /// Bearer token for authentication
        #[arg(long, env = "ZEPTORT_TOKEN")]
        token: Option<String>,
        /// Optional agent name for detailed view
        name: Option<String>,
    },
    /// Halt a wrapped external agent (SIGTERM, then SIGKILL after grace)
    #[cfg(feature = "cli")]
    Halt {
        /// Daemon address (host:port)
        #[arg(long, env = "ZEPTORT_ADDR", default_value = "127.0.0.1:9090")]
        addr: String,
        /// Bearer token for authentication
        #[arg(long, env = "ZEPTORT_TOKEN")]
        token: Option<String>,
        /// Agent name to halt
        name: String,
    },
    /// Kill external agents (use --all to kill every live agent)
    #[cfg(feature = "cli")]
    Kill {
        /// Daemon address (host:port)
        #[arg(long, env = "ZEPTORT_ADDR", default_value = "127.0.0.1:9090")]
        addr: String,
        /// Bearer token for authentication
        #[arg(long, env = "ZEPTORT_TOKEN")]
        token: Option<String>,
        /// Kill every live external agent
        #[arg(long)]
        all: bool,
    },
    /// Check whether the daemon is reachable
    #[cfg(feature = "cli")]
    Ping {
        /// Daemon address (host:port)
        #[arg(long, env = "ZEPTORT_ADDR", default_value = "127.0.0.1:9090")]
        addr: String,
        /// Bearer token for authentication
        #[arg(long, env = "ZEPTORT_TOKEN")]
        token: Option<String>,
    },
}

fn main() {
    let cli = Cli::parse();

    match cli.command {
        Command::Daemon { config } => {
            let cfg = match zeptort::daemon::config::DaemonConfig::from_file(&config) {
                Ok(c) => c,
                Err(e) => {
                    eprintln!("config error: {e}");
                    std::process::exit(1);
                }
            };

            // Init logging
            let filter = EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new(&cfg.daemon.log_level));
            tracing_subscriber::fmt().with_env_filter(filter).init();

            let rt = tokio::runtime::Runtime::new().expect("failed to create tokio runtime");
            rt.block_on(async {
                let daemon = match zeptort::daemon::daemon::Daemon::new(cfg)
                    .map(|daemon| daemon.with_config_path(config.clone()))
                {
                    Ok(daemon) => daemon,
                    Err(e) => {
                        eprintln!("daemon init error: {e}");
                        std::process::exit(1);
                    }
                };
                if let Err(e) = daemon.run().await {
                    eprintln!("daemon error: {e}");
                    std::process::exit(1);
                }
            });
        }
        Command::Check { config } => {
            match zeptort::daemon::config::DaemonConfig::from_file(&config) {
                Ok(cfg) => {
                    println!("config valid: {} agents defined", cfg.agents.len());
                    for agent in &cfg.agents {
                        println!(
                            "  - {} (type: {:?}, auto_start: {})",
                            agent.name, agent.agent_type, agent.auto_start
                        );
                    }
                }
                Err(e) => {
                    eprintln!("config error: {e}");
                    std::process::exit(1);
                }
            }
        }
        #[cfg(feature = "cli")]
        Command::Top {
            addr,
            token,
            json,
            live,
        } => {
            zeptort::cli::top::run(&addr, token, json, live);
        }
        #[cfg(feature = "cli")]
        Command::Audit { addr, token } => {
            zeptort::cli::audit::run(&addr, token);
        }
        #[cfg(feature = "cli")]
        Command::Run {
            addr,
            token,
            name,
            restart,
            cwd,
            max_restarts,
            command,
        } => {
            zeptort::cli::run::run(&addr, token, name, restart, cwd, max_restarts, command);
        }
        #[cfg(feature = "cli")]
        Command::Status { addr, token, name } => {
            zeptort::cli::status::run(&addr, token, name);
        }
        #[cfg(feature = "cli")]
        Command::Halt { addr, token, name } => {
            zeptort::cli::halt::run(&addr, token, name);
        }
        #[cfg(feature = "cli")]
        Command::Kill { addr, token, all } => {
            zeptort::cli::kill::run(&addr, token, all);
        }
        #[cfg(feature = "cli")]
        Command::Ping { addr, token } => {
            zeptort::cli::ping::run(&addr, token);
        }
    }
}
