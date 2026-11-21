use clap::{Args, Parser, Subcommand};
use factory_sim::commands::SimCommand;
use factory_sim::scenario::{Scenario, ScenarioOverrides};
use factory_sim::server::{FactorySimulator, SimulatorConfig};
use tokio::io::{AsyncBufReadExt, BufReader};
use tracing_subscriber::EnvFilter;

#[derive(Debug, Parser)]
#[command(
    name = "factory-sim",
    version,
    about = "Live OPC UA Factory Simulator with declarative Scenarios and interactive Faults"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Start the live OPC UA Factory Simulator server
    Run(RunArgs),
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
