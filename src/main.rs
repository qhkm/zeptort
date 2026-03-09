use clap::{Parser, Subcommand};
use std::path::PathBuf;

#[derive(Parser)]
#[command(name = "zeptort", about = "Durable turn-based process runtime for AI agents")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Start the daemon — load config, spawn agents, serve HTTP + MCP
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
            eprintln!("daemon not yet implemented, config: {}", config.display());
            std::process::exit(1);
        }
        Command::Check { config } => {
            eprintln!("check not yet implemented, config: {}", config.display());
            std::process::exit(1);
        }
    }
}
