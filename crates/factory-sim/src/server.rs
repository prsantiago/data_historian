use crate::commands::SimCommand;
use crate::plant::{PlantEngine, DEFAULT_NAMESPACE_INDEX};
use crate::scenario::Scenario;
use chrono::Utc;
use opcua::server::address_space::Variable;
use opcua::server::diagnostics::NamespaceMetadata;
use opcua::server::node_manager::memory::{simple_node_manager, SimpleNodeManager};
use opcua::server::{Server, ServerBuilder, ServerHandle};
use opcua::types::{DataValue, DateTime as OpcDateTime, NodeId, StatusCode, UAString, Variant};
use shared::{DataType, QualityCode, Sample, SampleValue, Tag};
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tracing::{error, info, warn};

pub const NAMESPACE_URI: &str = "urn:data-historian:factory-sim";
pub const APPLICATION_URI: &str = "urn:data-historian:factory-sim-server";

#[derive(Debug, Error)]
pub enum ServerError {
    #[error("failed to allocate TCP port on {host}: {source}")]
    PortBind {
        host: String,
        #[source]
        source: std::io::Error,
    },
    #[error("failed to build OPC UA server: {0}")]
    Build(String),
    #[error("OPC UA server failed to become ready on {endpoint}")]
    StartupTimeout { endpoint: String },
}

/// Configuration for launching a live `FactorySimulator`.
#[derive(Debug, Clone)]
pub struct SimulatorConfig {
    pub host: String,
    pub port: u16,
    pub scenario: Scenario,
}

impl Default for SimulatorConfig {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".to_owned(),
            port: 4840,
            scenario: Scenario::default(),
        }
    }
}

struct CommandEnvelope {
    cmd: SimCommand,
    reply: oneshot::Sender<Result<String, String>>,
}

/// Handle to a running `FactorySimulator`, used by both the interactive CLI and tests.
pub struct SimulatorHandle {
    endpoint_url: String,
    port: u16,
    namespace_index: u16,
    tags: Vec<Tag>,
    cmd_tx: mpsc::Sender<CommandEnvelope>,
    task: JoinHandle<()>,
}

impl SimulatorHandle {
    pub fn endpoint_url(&self) -> &str {
        &self.endpoint_url
    }

    pub fn port(&self) -> u16 {
        self.port
    }

    pub fn namespace_index(&self) -> u16 {
        self.namespace_index
    }

    pub fn tags(&self) -> &[Tag] {
        &self.tags
    }

    /// Send a live command to the running simulator and await its response.
    pub async fn send_command(&self, cmd: SimCommand) -> Result<String, String> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(CommandEnvelope { cmd, reply: tx })
            .await
            .map_err(|_| "factory simulator is no longer running".to_owned())?;
        rx.await
            .map_err(|_| "factory simulator dropped command reply".to_owned())?
    }

    /// Gracefully shut down the simulator and await task exit.
    pub async fn shutdown(self) {
        let _ = self.send_command(SimCommand::Quit).await;
        let _ = self.task.await;
    }
}

/// Live OPC UA Factory Simulator.
pub struct FactorySimulator;

impl FactorySimulator {
    /// Start the OPC UA Factory Simulator and wait until its endpoint is accepting connections.
    pub async fn start(config: SimulatorConfig) -> Result<SimulatorHandle, ServerError> {
        let port = if config.port == 0 {
            let listener =
                std::net::TcpListener::bind((config.host.as_str(), 0)).map_err(|source| {
                    ServerError::PortBind {
                        host: config.host.clone(),
                        source,
                    }
                })?;
            listener
                .local_addr()
                .map_err(|source| ServerError::PortBind {
                    host: config.host.clone(),
                    source,
                })?
                .port()
        } else {
            config.port
        };

        let endpoint_url = format!("opc.tcp://{}:{port}/", config.host);
        let engine = PlantEngine::new(config.scenario);
        let tags: Vec<Tag> = engine.tags().iter().map(|t| t.tag.clone()).collect();

        // Build the initial OPC UA server synchronously so build errors surface immediately.
        let initial_instance = build_opcua_server(&config.host, port, &tags)?;
        let namespace_index = initial_instance.namespace_index;

        let (cmd_tx, cmd_rx) = mpsc::channel::<CommandEnvelope>(64);
        let (ready_tx, ready_rx) = oneshot::channel::<Result<(), ServerError>>();

        let host_clone = config.host.clone();
        let endpoint_clone = endpoint_url.clone();
        let task = tokio::spawn(async move {
            run_supervisor(
                host_clone,
                port,
                endpoint_clone,
                engine,
                initial_instance,
                cmd_rx,
                ready_tx,
            )
            .await;
        });

        match ready_rx.await {
            Ok(Ok(())) => Ok(SimulatorHandle {
                endpoint_url,
                port,
                namespace_index,
                tags,
                cmd_tx,
                task,
            }),
            Ok(Err(e)) => {
                let _ = task.await;
                Err(e)
            }
            Err(_) => {
                let _ = task.await;
                Err(ServerError::StartupTimeout {
                    endpoint: endpoint_url,
                })
            }
        }
    }
}

struct BuiltServer {
    server: Server,
    handle: ServerHandle,
    node_manager: Arc<SimpleNodeManager>,
    namespace_index: u16,
    node_ids: Vec<NodeId>,
}

fn build_opcua_server(host: &str, port: u16, tags: &[Tag]) -> Result<BuiltServer, ServerError> {
    let (server, handle) = ServerBuilder::new_anonymous("factory-sim")
        .application_uri(APPLICATION_URI)
        .host(host)
        .port(port)
        .with_node_manager(simple_node_manager(
            NamespaceMetadata {
                namespace_uri: NAMESPACE_URI.to_owned(),
                ..Default::default()
            },
            "factory-sim",
        ))
        .trust_client_certs(true)
        .build()
        .map_err(|e| ServerError::Build(e.to_string()))?;

    let node_manager = handle
        .node_managers()
        .get_of_type::<SimpleNodeManager>()
        .ok_or_else(|| ServerError::Build("SimpleNodeManager missing".into()))?;

    let ns = handle
        .get_namespace_index(NAMESPACE_URI)
        .unwrap_or(DEFAULT_NAMESPACE_INDEX);

    let mut node_ids = Vec::with_capacity(tags.len());
    {
        let mut address_space = node_manager.address_space().write();
        let mut created_folders: HashSet<String> = HashSet::new();

        for tag in tags {
            // Build nested OPC UA Folders matching the Tag's Asset Path segments (excluding leaf Tag name).
            let segments: Vec<&str> = tag.asset_path.split('/').collect();
            let mut parent_id = NodeId::objects_folder_id();
            if segments.len() > 1 {
                let mut current_path = String::new();
                for seg in &segments[..segments.len() - 1] {
                    if !current_path.is_empty() {
                        current_path.push('/');
                    }
                    current_path.push_str(seg);
                    let folder_id = NodeId::new(ns, current_path.as_str());
                    if created_folders.insert(current_path.clone()) {
                        let _ = address_space.add_folder(&folder_id, *seg, *seg, &parent_id);
                    }
                    parent_id = folder_id;
                }
            }

            let node_id = NodeId::new(ns, tag.id.as_str());
            let initial_variant = match tag.data_type {
                DataType::Float => Variant::Double(0.0),
                DataType::Integer => Variant::Int64(0),
                DataType::Boolean => Variant::Boolean(false),
                DataType::String => Variant::String(UAString::from("IDLE")),
            };
            let var = Variable::new(&node_id, &tag.name, &tag.name, initial_variant);
            let _ = address_space.add_variables(vec![var], &parent_id);
            node_ids.push(node_id);
        }
    }

    Ok(BuiltServer {
        server,
        handle,
        node_manager,
        namespace_index: ns,
        node_ids,
    })
}

fn push_samples(built: &BuiltServer, samples: &[Sample]) {
    let subscriptions = built.handle.subscriptions().clone();
    let iter = built
        .node_ids
        .iter()
        .zip(samples.iter())
        .map(|(node_id, sample)| (node_id, None, sample_to_data_value(sample)));
    let _ = built.node_manager.set_values(&subscriptions, iter);
}

fn sample_to_data_value(sample: &Sample) -> DataValue {
    let variant = match &sample.value {
        SampleValue::Float(v) => Variant::Double(*v),
        SampleValue::Integer(v) => Variant::Int64(*v),
        SampleValue::Boolean(v) => Variant::Boolean(*v),
        SampleValue::String(v) => Variant::String(UAString::from(v.as_str())),
    };

    let status = match sample.raw_status_code {
        Some(bits) => StatusCode::from(bits),
        None => match sample.quality_code {
            QualityCode::Good => StatusCode::Good,
            QualityCode::Uncertain => StatusCode::UncertainLastUsableValue,
            QualityCode::Bad => StatusCode::BadSensorFailure,
        },
    };

    let dt = OpcDateTime::from(sample.timestamp);
    DataValue::new_at_status(variant, dt, status)
}

async fn wait_for_tcp_ready(host: &str, port: u16, timeout: Duration) -> bool {
    let deadline = tokio::time::Instant::now() + timeout;
    while tokio::time::Instant::now() < deadline {
        if TcpStream::connect((host, port)).await.is_ok() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    false
}

async fn run_supervisor(
    host: String,
    port: u16,
    endpoint_url: String,
    mut engine: PlantEngine,
    initial_built: BuiltServer,
    mut cmd_rx: mpsc::Receiver<CommandEnvelope>,
    ready_tx: oneshot::Sender<Result<(), ServerError>>,
) {
    let tags: Vec<Tag> = engine.tags().iter().map(|t| t.tag.clone()).collect();
    let mut ready_tx = Some(ready_tx);
    let mut next_built = Some(initial_built);
    let mut pending_reconnect_reply: Option<oneshot::Sender<Result<String, String>>> = None;

    'outer: loop {
        let built = match next_built.take() {
            Some(b) => b,
            None => match build_opcua_server(&host, port, &tags) {
                Ok(b) => b,
                Err(e) => {
                    error!("failed to rebuild OPC UA server: {e}");
                    if let Some(reply) = pending_reconnect_reply.take() {
                        let _ = reply.send(Err(e.to_string()));
                    }
                    break 'outer;
                }
            },
        };

        // Seed initial values into the address space before clients connect.
        let initial_samples = engine.step(Utc::now());
        push_samples(&built, &initial_samples);

        let BuiltServer {
            server,
            handle,
            node_manager,
            namespace_index,
            node_ids,
        } = built;

        let server_task = tokio::spawn(async move {
            if let Err(e) = server.run().await {
                warn!("OPC UA server exited with error: {e}");
            }
        });

        let ready = wait_for_tcp_ready(&host, port, Duration::from_secs(5)).await;
        if let Some(tx) = ready_tx.take() {
            if ready {
                let _ = tx.send(Ok(()));
            } else {
                handle.cancel();
                let _ = server_task.await;
                let _ = tx.send(Err(ServerError::StartupTimeout {
                    endpoint: endpoint_url,
                }));
                break 'outer;
            }
        }
        if let Some(reply) = pending_reconnect_reply.take() {
            if ready {
                let _ = reply.send(Ok(format!("OPC UA endpoint reconnected at {endpoint_url}")));
            } else {
                let _ = reply.send(Err(format!(
                    "OPC UA endpoint failed to restart at {endpoint_url}"
                )));
            }
        }

        info!(
            endpoint = %endpoint_url,
            tags = tags.len(),
            rate_ms = engine.scenario().rate_ms,
            seed = engine.scenario().seed,
            "Factory Simulator OPC UA server online"
        );

        let mut tick_interval = tokio::time::interval(Duration::from_millis(engine.scenario().rate_ms));
        tick_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        // Consume the immediate first tick since we already seeded initial values.
        tick_interval.tick().await;

        let live_state = BuiltServerView {
            handle: &handle,
            node_manager: &node_manager,
            node_ids: &node_ids,
            _namespace_index: namespace_index,
        };

        let disconnect_duration: Option<Option<u64>> = loop {
            tokio::select! {
                _ = tick_interval.tick() => {
                    let samples = engine.step(Utc::now());
                    live_state.push(&samples);
                }
                maybe_env = cmd_rx.recv() => {
                    let Some(env) = maybe_env else {
                        handle.cancel();
                        let _ = server_task.await;
                        break 'outer;
                    };
                    match env.cmd {
                        SimCommand::Quit => {
                            handle.cancel();
                            let _ = server_task.await;
                            let _ = env.reply.send(Ok("Factory Simulator shutting down".into()));
                            break 'outer;
                        }
                        SimCommand::Disconnect { duration_ms } => {
                            info!(?duration_ms, "disconnecting OPC UA server");
                            handle.cancel();
                            let _ = server_task.await;
                            let msg = match duration_ms {
                                Some(ms) => format!("OPC UA server disconnected for {ms}ms"),
                                None => "OPC UA server disconnected (type 'reconnect' to restore)".into(),
                            };
                            let _ = env.reply.send(Ok(msg));
                            break Some(duration_ms);
                        }
                        SimCommand::Reconnect => {
                            let _ = env.reply.send(Ok(format!("OPC UA server already online at {endpoint_url}")));
                        }
                        SimCommand::SetRateMs(ms) => {
                            let res = engine.apply_command(&SimCommand::SetRateMs(ms));
                            tick_interval = tokio::time::interval(Duration::from_millis(ms));
                            tick_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                            tick_interval.tick().await;
                            let _ = env.reply.send(res);
                        }
                        other => {
                            let is_fault_change = matches!(
                                other,
                                SimCommand::InjectFault { .. } | SimCommand::ClearFault { .. }
                            );
                            let res = engine.apply_command(&other);
                            if res.is_ok() && is_fault_change {
                                // Push an immediate update so live clients observe the Fault without waiting.
                                let samples = engine.step(Utc::now());
                                live_state.push(&samples);
                            }
                            let _ = env.reply.send(res);
                        }
                    }
                }
            }
        };

        // Offline phase after Disconnect
        if let Some(duration_ms) = disconnect_duration {
            match duration_ms {
                Some(ms) => {
                    let sleep = tokio::time::sleep(Duration::from_millis(ms));
                    tokio::pin!(sleep);
                    loop {
                        tokio::select! {
                            _ = &mut sleep => {
                                info!("disconnect timer elapsed; restarting OPC UA server");
                                break;
                            }
                            maybe_env = cmd_rx.recv() => {
                                let Some(env) = maybe_env else {
                                    break 'outer;
                                };
                                match env.cmd {
                                    SimCommand::Quit => {
                                        let _ = env.reply.send(Ok("Factory Simulator shutting down".into()));
                                        break 'outer;
                                    }
                                    SimCommand::Reconnect => {
                                        pending_reconnect_reply = Some(env.reply);
                                        break;
                                    }
                                    SimCommand::Disconnect { .. } => {
                                        let _ = env.reply.send(Ok("OPC UA server already disconnected".into()));
                                    }
                                    other => {
                                        let res = engine.apply_command(&other);
                                        let _ = env.reply.send(res);
                                    }
                                }
                            }
                        }
                    }
                }
                None => loop {
                    let Some(env) = cmd_rx.recv().await else {
                        break 'outer;
                    };
                    match env.cmd {
                        SimCommand::Quit => {
                            let _ = env.reply.send(Ok("Factory Simulator shutting down".into()));
                            break 'outer;
                        }
                        SimCommand::Reconnect => {
                            pending_reconnect_reply = Some(env.reply);
                            break;
                        }
                        SimCommand::Disconnect { .. } => {
                            let _ = env
                                .reply
                                .send(Ok("OPC UA server already disconnected".into()));
                        }
                        other => {
                            let res = engine.apply_command(&other);
                            let _ = env.reply.send(res);
                        }
                    }
                },
            }
        }
    }
}

struct BuiltServerView<'a> {
    handle: &'a ServerHandle,
    node_manager: &'a Arc<SimpleNodeManager>,
    node_ids: &'a [NodeId],
    _namespace_index: u16,
}

impl<'a> BuiltServerView<'a> {
    fn push(&self, samples: &[Sample]) {
        let subscriptions = self.handle.subscriptions().clone();
        let iter = self
            .node_ids
            .iter()
            .zip(samples.iter())
            .map(|(node_id, sample)| (node_id, None, sample_to_data_value(sample)));
        let _ = self.node_manager.set_values(&subscriptions, iter);
    }
}
