use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use clap::Parser;
use edge_collector::{
    opcua_driver::{OpcUaDriver, OpcUaDriverConfig},
    pipeline::{CollectorConfig, EdgeCollector},
};
use tokio::sync::watch;
use tracing::{error, info};
use tracing_subscriber::EnvFilter;

#[derive(Debug, Parser)]
#[command(
    name = "edge-collector",
    about = "Autonomous OT Edge Collector bridging OPC UA sources to the Historian Server"
)]
struct Cli {
    /// Unique identifier for this Edge Collector instance.
    #[arg(long, env = "EDGE_COLLECTOR_ID", default_value = "edge-collector-1")]
    collector_id: String,

    /// Base URL of the Historian Server HTTP API.
    #[arg(long, env = "HISTORIAN_URL", default_value = "http://127.0.0.1:8080")]
    historian_url: String,

    /// OPC UA server endpoint URL (opc.tcp://host:port/).
    #[arg(
        long,
        env = "OPCUA_ENDPOINT",
        default_value = "opc.tcp://127.0.0.1:4840/"
    )]
    opcua_endpoint: String,

    /// Interval in milliseconds for polling updated Tag configuration from the Historian Server.
    #[arg(long, env = "CONFIG_POLL_INTERVAL_MS", default_value_t = 5_000)]
    config_poll_interval_ms: u64,

    /// Maximum number of Samples per compressed HTTP batch upload.
    #[arg(long, env = "BATCH_MAX_SIZE", default_value_t = 100)]
    batch_max_size: usize,

    /// Maximum flush interval in milliseconds for uploading buffered Samples.
    #[arg(long, env = "BATCH_FLUSH_INTERVAL_MS", default_value_t = 1_000)]
    batch_flush_interval_ms: u64,

    /// OPC UA subscription publishing interval in milliseconds.
    #[arg(long, env = "OPCUA_PUBLISHING_INTERVAL_MS", default_value_t = 500)]
    publishing_interval_ms: u64,

    /// Optional Tag ID / Asset Path prefix filter for running multiple concurrent collectors.
    #[arg(long, env = "TAG_PREFIX")]
    tag_prefix: Option<String>,

    /// Path to the local SQLite (WAL mode) Store-and-Forward Buffer file.
    #[arg(
        long,
        env = "EDGE_BUFFER_PATH",
        default_value = "edge-collector-buffer.db"
    )]
    buffer_path: PathBuf,

    /// Maximum disk quota in megabytes for the Store-and-Forward Buffer.
    #[arg(long, env = "MAX_DISK_MB", default_value_t = 256)]
    max_disk_mb: u64,

    /// Interval in milliseconds for posting Collector Health heartbeats to the Historian Server.
    #[arg(long, env = "HEARTBEAT_INTERVAL_MS", default_value_t = 5_000)]
    heartbeat_interval_ms: u64,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new("info,edge_collector=debug")),
        )
        .init();

    let cli = Cli::parse();
    info!(
        collector_id = %cli.collector_id,
        historian_url = %cli.historian_url,
        opcua_endpoint = %cli.opcua_endpoint,
        tag_prefix = ?cli.tag_prefix,
        "starting Edge Collector"
    );

    let driver = Arc::new(OpcUaDriver::new(OpcUaDriverConfig {
        endpoint_url: cli.opcua_endpoint,
        publishing_interval: Duration::from_millis(cli.publishing_interval_ms),
        ..Default::default()
    }));

    let collector = EdgeCollector::new(
        CollectorConfig {
            collector_id: cli.collector_id,
            historian_url: cli.historian_url,
            config_poll_interval: Duration::from_millis(cli.config_poll_interval_ms),
            batch_max_size: cli.batch_max_size,
            batch_flush_interval: Duration::from_millis(cli.batch_flush_interval_ms),
            tag_prefix: cli.tag_prefix,
            buffer_path: cli.buffer_path,
            buffer_max_bytes: cli.max_disk_mb.saturating_mul(1024 * 1024),
            heartbeat_interval: Duration::from_millis(cli.heartbeat_interval_ms),
            ..Default::default()
        },
        driver,
    )?;

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    tokio::spawn(async move {
        let _ = tokio::signal::ctrl_c().await;
        info!("Ctrl-C received; stopping Edge Collector");
        let _ = shutdown_tx.send(true);
    });

    if let Err(err) = collector.run(shutdown_rx).await {
        error!(error = %err, "Edge Collector exited with error");
        return Err(err.into());
    }

    Ok(())
}
