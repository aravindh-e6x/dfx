mod catalog;
mod config;
mod engine;
mod error;
mod fragments;
mod handlers;
mod handlers_v2;
mod jobs;
mod models;
mod partitioning;
mod server;
mod staging;
mod storage;

use clap::Parser;
use config::DfxConfig;
use std::path::PathBuf;
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

#[derive(Parser, Debug)]
#[clap(name = "dfx", version, about = "Distributed DataFusion Query Engine")]
struct Args {
    /// Path to configuration file
    #[clap(short, long, default_value = "config/default.yaml")]
    config: PathBuf,
    
    /// Log level (trace, debug, info, warn, error)
    #[clap(long, default_value = "info")]
    log_level: String,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Parse command line arguments
    let args = Args::parse();
    
    // Initialize tracing
    tracing_subscriber::registry()
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| format!("dfx={},tower_http=info", args.log_level).into()),
        )
        .with(tracing_subscriber::fmt::layer())
        .init();
    
    // Load configuration
    let config = if args.config.exists() {
        DfxConfig::from_file(&args.config)
            .map_err(|e| anyhow::anyhow!("Failed to load config: {}", e))?
    } else {
        tracing::warn!("Config file not found at {:?}, using defaults", args.config);
        DfxConfig::default()
    };
    
    tracing::info!("Starting DFX with configuration: {:?}", config);
    
    // Start the server
    server::start_server(config)
        .await
        .map_err(|e| anyhow::anyhow!("Server error: {}", e))?;
    
    Ok(())
}
