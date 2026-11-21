use chrono::{DateTime, Utc};
use clap::{Args, Parser, Subcommand};
use factory_sim::commands::SimCommand;
use factory_sim::scenario::{Scenario, ScenarioOverrides};
use factory_sim::seeder::{
    days_to_duration_ms, parse_duration_ms, run_seeder, SeedConfig, SeedSpike,
    DEFAULT_SEED_BATCH_SIZE,
};
use factory_sim::server::{FactorySimulator, SimulatorConfig};
use tokio::io::{AsyncBufReadExt, BufReader};
use tracing_subscriber::EnvFilter;

#[derive(Debug, Parser)]
#[command(
    name = "factory-sim",
    version,
    about = "Live OPC UA Factory Simulator and parameterized History Seeder"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Start the live OPC UA Factory Simulator server
    Run(RunArgs),
    /// Bulk-generate and load deterministic synthetic historical Samples into a Historian Server
    Seed(SeedArgs),
}

#[derive(Debug, Args)]
struct RunArgs {
    /// Preset Scenario name (normal, noisy, degraded) or path to a TOML Scenario file
    #[arg(long, default_value = "normal")]
    scenario: String,

    /// Number of simulated Tags to expose (overrides Scenario; no upper limit)
    #[arg(long)]
    tags: Option<usize>,

    /// Sampling cadence in milliseconds (overrides Scenario)
    #[arg(long = "rate-ms")]
    rate_ms: Option<u64>,

    /// Deterministic PRNG seed (overrides Scenario)
    #[arg(long)]
    seed: Option<u64>,

    /// Combined chaos Fault probability per tick in 0.0..=1.0 (overrides Scenario)
    #[arg(long = "chaos-rate")]
    chaos_rate: Option<f64>,

    /// Bad/Uncertain sensor failure probability per tick in 0.0..=1.0 (overrides Scenario)
    #[arg(long = "failure-rate")]
    failure_rate: Option<f64>,

    /// Analog value spike probability per tick in 0.0..=1.0 (overrides Scenario)
    #[arg(long = "spike-rate")]
    spike_rate: Option<f64>,

    /// Communication drop probability per tick in 0.0..=1.0 (overrides Scenario)
    #[arg(long = "drop-rate")]
    drop_rate: Option<f64>,

    /// Bind host for the OPC UA server
    #[arg(long, default_value = "127.0.0.1")]
    host: String,

    /// Bind port for the OPC UA server (0 selects an ephemeral port)
    #[arg(long, default_value_t = 4840)]
    port: u16,
}

#[derive(Debug, Args)]
struct SeedArgs {
    /// Preset Scenario name (normal, noisy, degraded) or path to a TOML Scenario file
    #[arg(long, default_value = "normal")]
    scenario: String,

    /// History span in days (fractional values allowed; no upper limit; overridden by --duration)
    #[arg(long)]
    days: Option<f64>,

    /// Human-readable history span (e.g. 30m, 6h, 7d, 2w; overrides --days)
    #[arg(long)]
    duration: Option<String>,

    /// Number of simulated Tags to seed (overrides Scenario; no upper limit)
    #[arg(long)]
    tags: Option<usize>,

    /// Sampling cadence in milliseconds (overrides Scenario)
    #[arg(long = "rate-ms")]
    rate_ms: Option<u64>,

    /// Deterministic PRNG seed (overrides Scenario)
    #[arg(long)]
    seed: Option<u64>,

    /// Combined chaos Fault probability per tick in 0.0..=1.0 (overrides Scenario)
    #[arg(long = "chaos-rate")]
    chaos_rate: Option<f64>,

    /// Bad/Uncertain sensor failure probability per tick in 0.0..=1.0 (overrides Scenario)
    #[arg(long = "failure-rate")]
    failure_rate: Option<f64>,

    /// Analog value spike probability per tick in 0.0..=1.0 (overrides Scenario)
    #[arg(long = "spike-rate")]
    spike_rate: Option<f64>,

    /// Communication drop probability per tick in 0.0..=1.0 (overrides Scenario)
    #[arg(long = "drop-rate")]
    drop_rate: Option<f64>,

    /// Historian Server base URL
    #[arg(
        long = "historian-url",
        env = "HISTORIAN_URL",
        default_value = "http://127.0.0.1:8080"
    )]
    historian_url: String,

    /// Samples per gzip-compressed HTTP ingest batch
    #[arg(long = "batch-size", default_value_t = DEFAULT_SEED_BATCH_SIZE)]
    batch_size: usize,

    /// Inject a deterministic sharp spike at the midpoint tick: '<tag_id>=<value>' or '<value>'
    #[arg(long = "inject-spike")]
    inject_spike: Option<String>,

    /// Optional RFC 3339 end timestamp for the seeded span (defaults to now UTC)
    #[arg(long = "end-time")]
    end_time: Option<DateTime<Utc>>,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new("info,factory_sim=info,opcua=warn")),
        )
        .init();

    let cli = Cli::parse();
    match cli.command {
        Commands::Run(args) => run_simulator(args).await?,
        Commands::Seed(args) => run_seed(args).await?,
    }
    Ok(())
}

fn parse_inject_spike(raw: &str) -> Result<SeedSpike, String> {
    if let Some((tag_part, val_part)) = raw.split_once('=') {
        let tag_id = tag_part.trim();
        if tag_id.is_empty() {
            return Err("inject-spike tag_id must not be empty".into());
        }
        let value = val_part
            .trim()
            .parse::<f64>()
            .map_err(|_| format!("invalid inject-spike value: '{val_part}'"))?;
        Ok(SeedSpike {
            tag_id: Some(tag_id.to_owned()),
            value,
        })
    } else {
        let value = raw
            .trim()
            .parse::<f64>()
            .map_err(|_| format!("invalid inject-spike value: '{raw}'"))?;
        Ok(SeedSpike {
            tag_id: None,
            value,
        })
    }
}

async fn run_seed(args: SeedArgs) -> Result<(), Box<dyn std::error::Error>> {
    let base_scenario = Scenario::load(&args.scenario)?;
    let scenario = base_scenario.with_overrides(&ScenarioOverrides {
        tags: args.tags,
        rate_ms: args.rate_ms,
        seed: args.seed,
        chaos_rate: args.chaos_rate,
        failure_rate: args.failure_rate,
        spike_rate: args.spike_rate,
        drop_rate: args.drop_rate,
    })?;

    let duration_ms = match (&args.duration, args.days) {
        (Some(dur_str), _) => parse_duration_ms(dur_str)?,
        (None, Some(days)) => days_to_duration_ms(days)?,
        (None, None) => days_to_duration_ms(1.0)?,
    };

    let injected_spike = match &args.inject_spike {
        Some(raw) => Some(parse_inject_spike(raw).map_err(|e| {
            std::io::Error::new(std::io::ErrorKind::InvalidInput, e)
        })?),
        None => None,
    };

    let config = SeedConfig {
        historian_url: args.historian_url,
        scenario: scenario.clone(),
        duration_ms,
        end_time: args.end_time.unwrap_or_else(Utc::now),
        batch_size: args.batch_size,
        injected_spike,
    };

    let started = std::time::Instant::now();
    let report = run_seeder(&config).await?;
    let elapsed = started.elapsed();

    println!(
        "Seeded {} Samples ({} accepted across {} gzip batches) for {} Tags / {} Assets in {:.2}s (window: {} .. {})",
        report.samples_generated,
        report.samples_accepted,
        report.batches_sent,
        report.tags_registered,
        report.assets_registered,
        elapsed.as_secs_f64(),
        report.start_time.to_rfc3339(),
        report.end_time.to_rfc3339(),
    );
    if let (Some(tag), Some(ts)) = (&report.injected_spike_tag, report.injected_spike_timestamp) {
        println!("Injected sharp spike on Tag '{tag}' at {}", ts.to_rfc3339());
    }
    Ok(())
}

async fn run_simulator(args: RunArgs) -> Result<(), Box<dyn std::error::Error>> {
    let base_scenario = Scenario::load(&args.scenario)?;
    let scenario = base_scenario.with_overrides(&ScenarioOverrides {
        tags: args.tags,
        rate_ms: args.rate_ms,
        seed: args.seed,
        chaos_rate: args.chaos_rate,
        failure_rate: args.failure_rate,
        spike_rate: args.spike_rate,
        drop_rate: args.drop_rate,
    })?;

    let sim = FactorySimulator::start(SimulatorConfig {
        host: args.host,
        port: args.port,
        scenario: scenario.clone(),
    })
    .await?;

    println!(
        "Factory Simulator running at {} (scenario={}, tags={}, rate_ms={}, seed={})",
        sim.endpoint_url(),
        scenario.name,
        sim.tags().len(),
        scenario.rate_ms,
        scenario.seed
    );
    println!("Type 'help' for interactive commands, or Ctrl-C to stop.");

    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    let mut stdin_open = true;

    loop {
        if stdin_open {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {
                    println!("\nReceived Ctrl-C, shutting down...");
                    break;
                }
                line_res = lines.next_line() => {
                    match line_res {
                        Ok(Some(line)) => {
                            match SimCommand::parse(&line) {
                                Ok(None) => {}
                                Ok(Some(SimCommand::Quit)) => {
                                    let _ = sim.send_command(SimCommand::Quit).await;
                                    break;
                                }
                                Ok(Some(cmd)) => {
                                    match sim.send_command(cmd).await {
                                        Ok(msg) => println!("{msg}"),
                                        Err(err) => eprintln!("error: {err}"),
                                    }
                                }
                                Err(err) => eprintln!("error: {err}"),
                            }
                        }
                        Ok(None) => {
                            // Stdin closed (e.g. non-interactive launch); keep serving until Ctrl-C.
                            stdin_open = false;
                        }
                        Err(err) => {
                            eprintln!("stdin read error: {err}");
                            stdin_open = false;
                        }
                    }
                }
            }
        } else {
            let _ = tokio::signal::ctrl_c().await;
            println!("\nReceived Ctrl-C, shutting down...");
            break;
        }
    }

    sim.shutdown().await;
    Ok(())
}
