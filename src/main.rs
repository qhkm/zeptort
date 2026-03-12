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
}

#[tokio::main]
async fn main() {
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
    }
}
