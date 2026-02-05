mod client_session;
mod generator;
mod protocol;
mod server;
mod util;

use clap::Parser;
use std::{path::PathBuf, time::Duration};
use tracing::{info, Level};
use tracing_subscriber::EnvFilter;

#[derive(Debug, Parser)]
#[command(name = "quote_server")]
struct Args {
    /// TCP bind address for control plane
    #[arg(long)]
    tcp: String,

    /// UDP bind address for streaming + ping listener
    #[arg(long)]
    udp: String,

    /// Optional tickers file (one ticker per line)
    #[arg(long)]
    tickers_file: Option<PathBuf>,

    /// Quote generation interval
    #[arg(long, default_value_t = 300)]
    interval_ms: u64,

    /// Ping timeout for sessions
    #[arg(long, default_value_t = 5000)]
    ping_timeout_ms: u64,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new(Level::INFO.to_string())),
        )
        .init();

    let args = Args::parse();
    info!(tcp = %args.tcp, udp = %args.udp, "starting quote_server");

    let tickers = util::load_tickers(args.tickers_file.as_deref())
        .unwrap_or_else(|e| {
            tracing::warn!(error = %e, "failed to load tickers file; using defaults");
            util::default_tickers()
        });

    let interval = Duration::from_millis(args.interval_ms);
    let ping_timeout = Duration::from_millis(args.ping_timeout_ms);

    let shutdown = util::shutdown_flag();
    {
        let shutdown = shutdown.clone();
        ctrlc::set_handler(move || {
            shutdown.store(true, std::sync::atomic::Ordering::SeqCst);
        })?;
    }

    server::run(server::ServerConfig {
        tcp_bind: args.tcp,
        udp_bind: args.udp,
        tickers,
        interval,
        ping_timeout,
        shutdown,
    })
}
