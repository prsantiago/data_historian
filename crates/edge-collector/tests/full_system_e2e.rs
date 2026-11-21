use std::collections::HashSet;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::{Duration as ChronoDuration, Utc};
use edge_collector::{
    buffer::StoreAndForwardBuffer,
    opcua_driver::{OpcUaDriver, OpcUaDriverConfig},
    pipeline::{CollectorConfig, EdgeCollector, DEFAULT_BUFFER_MAX_BYTES},
};
use factory_sim::{
    commands::{FaultKind, FaultTarget, SimCommand},
    scenario::{Scenario, ScenarioOverrides},
    seeder::{days_to_duration_ms, derive_assets_and_tags, run_seeder, SeedConfig, SeedSpike},
    server::{FactorySimulator, SimulatorConfig},
};
use futures::{SinkExt, StreamExt};
use historian_server::{
    api::{build_router, AppState},
    storage::{memory::InMemoryStore, timescale::TimescaleStore},
};
use shared::{
    AssetTreeResponse, CollectorHealth, CollectorStatus, QualityCode, SampleValue,
    SeriesQueryResponse, Tag, WsClientMessage, WsServerMessage,
};
use tempfile::tempdir;
use tokio::net::TcpListener;
use tokio::sync::{oneshot, watch};
use tokio_tungstenite::{connect_async, tungstenite::Message};

/// Underlying storage adapter shared across Historian Server restarts.
/// Uses `TimescaleStore` when `DATABASE_URL` is set, or `InMemoryStore` otherwise.
#[derive(Clone)]
enum TestStorage {
    Timescale(Arc<TimescaleStore>),
    Memory(Arc<InMemoryStore>),
}

impl TestStorage {
    async fn from_env() -> Self {
        match std::env::var("DATABASE_URL") {
            Ok(url) if !url.trim().is_empty() => {
                let store = Arc::new(
                    TimescaleStore::connect(&url)
                        .await
                        .expect("failed to connect to TimescaleDB from DATABASE_URL"),
                );
                Self::Timescale(store)
            }
            _ => Self::Memory(Arc::new(InMemoryStore::new())),
        }
    }

    fn fresh_app_state(&self) -> AppState {
        match self {
            Self::Timescale(store) => AppState {
                ts_store: store.clone(),
                metadata_store: store.clone(),
            },
            Self::Memory(store) => AppState {
                ts_store: store.clone(),
                metadata_store: store.clone(),
            },
        }
    }
}

async fn create_app_state() -> AppState {
    TestStorage::from_env().await.fresh_app_state()
}

struct RunningHistorian {
    addr: SocketAddr,
    base_url: String,
    ws_url: String,
    shutdown_tx: Option<oneshot::Sender<()>>,
    task: tokio::task::JoinHandle<()>,
}

impl RunningHistorian {
    async fn start(state: AppState, bind_addr: SocketAddr) -> Self {
        let router = build_router(state, None);
        let listener = TcpListener::bind(bind_addr)
            .await
            .expect("failed to bind Historian Server listener");
        let addr = listener.local_addr().unwrap();
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();

        let task = tokio::spawn(async move {
            let server = axum::serve(listener, router).with_graceful_shutdown(async {
                let _ = shutdown_rx.await;
            });
            let _ = server.await;
        });

        Self {
            addr,
            base_url: format!("http://{addr}"),
            ws_url: format!("ws://{addr}/api/v1/ws/live"),
            shutdown_tx: Some(shutdown_tx),
            task,
        }
    }

    async fn stop(mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        let _ = self.task.await;
    }
}

async fn register_assets_and_tags_via_http(base_url: &str, tags: &[Tag]) {
    let client = reqwest::Client::new();
    let (assets, linked_tags) = derive_assets_and_tags(tags);

    for asset in &assets {
        let resp = client
            .post(format!("{base_url}/api/v1/assets"))
            .json(asset)
            .send()
            .await
            .unwrap();
        assert!(
            resp.status().is_success() || resp.status() == reqwest::StatusCode::CONFLICT,
            "failed to register asset {}: {}",
            asset.id,
            resp.status()
        );
    }

    for tag in &linked_tags {
        let resp = client
            .post(format!("{base_url}/api/v1/tags"))
            .json(tag)
            .send()
            .await
            .unwrap();
        assert!(
            resp.status().is_success(),
            "failed to register tag {}: {}",
            tag.id,
            resp.status()
        );
    }
}

#[tokio::test]
async fn e2e_live_opcua_to_collector_to_historian_http_and_websocket_flow() {
    let scenario = Scenario::load("normal")
        .unwrap()
        .with_overrides(&ScenarioOverrides {
            tags: Some(12),
            rate_ms: Some(60),
            seed: Some(42),
            failure_rate: Some(0.0),
            drop_rate: Some(0.0),
            fault_rate: Some(0.0),
            ..Default::default()
        })
        .unwrap();

    let sim = FactorySimulator::start(SimulatorConfig {
        host: "127.0.0.1".into(),
        port: 0,
        scenario,
    })
    .await
    .expect("Factory Simulator should start");

    let state = create_app_state().await;
    let historian = RunningHistorian::start(state, "127.0.0.1:0".parse().unwrap()).await;

    let mut tags = sim.tags().to_vec();
    for t in &mut tags {
        t.deadband = 0.0;
    }
    register_assets_and_tags_via_http(&historian.base_url, &tags).await;

    // Connect live WebSocket client before starting the Edge Collector
    let (mut ws_stream, _) = connect_async(&historian.ws_url)
        .await
        .expect("WebSocket should connect to Historian Server");
    ws_stream
        .send(Message::Text(
            serde_json::to_string(&WsClientMessage::SubscribeAllTags)
                .unwrap()
                .into(),
        ))
        .await
        .unwrap();
    ws_stream
        .send(Message::Text(
            serde_json::to_string(&WsClientMessage::SubscribeCollectors)
                .unwrap()
                .into(),
        ))
        .await
        .unwrap();

    let driver = Arc::new(OpcUaDriver::new(OpcUaDriverConfig {
        endpoint_url: sim.endpoint_url().to_owned(),
        publishing_interval: Duration::from_millis(60),
        initial_retry_delay: Duration::from_millis(50),
        max_retry_delay: Duration::from_millis(200),
        keep_alive_interval: Duration::from_secs(2),
        max_failed_keep_alive_count: 3,
    }));

    let dir = tempdir().unwrap();
    let collector = EdgeCollector::new(
        CollectorConfig {
            collector_id: "e2e-live-collector".into(),
            historian_url: historian.base_url.clone(),
            config_poll_interval: Duration::from_secs(30),
            batch_max_size: 20,
            batch_flush_interval: Duration::from_millis(50),
            heartbeat_interval: Duration::from_millis(120),
            tag_prefix: None,
            buffer_path: dir.path().join("e2e-live.db"),
            ..Default::default()
        },
        driver,
    )
    .unwrap();

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let collector_task = tokio::spawn(async move { collector.run(shutdown_rx).await });

    // 1. Verify live Samples and Collector Health arrive over WebSocket
    let mut seen_ws_sample_tags: HashSet<String> = HashSet::new();
    let mut seen_ws_collector_online = false;
    let ws_deadline = tokio::time::Instant::now() + Duration::from_secs(6);

    while tokio::time::Instant::now() < ws_deadline
        && (seen_ws_sample_tags.len() < 4 || !seen_ws_collector_online)
    {
        if let Ok(Some(Ok(Message::Text(text)))) =
            tokio::time::timeout(Duration::from_millis(250), ws_stream.next()).await
        {
            if let Ok(msg) = serde_json::from_str::<WsServerMessage>(&text) {
                match msg {
                    WsServerMessage::Samples { samples } => {
                        for s in samples {
                            seen_ws_sample_tags.insert(s.tag_id);
                        }
                    }
                    WsServerMessage::CollectorHealth { collector } => {
                        if collector.collector_id == "e2e-live-collector"
                            && collector.status == CollectorStatus::Online
                        {
                            seen_ws_collector_online = true;
                        }
                    }
                }
            }
        }
    }

    assert!(
        seen_ws_sample_tags.len() >= 4,
        "expected live WebSocket Samples across Tags, saw: {seen_ws_sample_tags:?}"
    );
    assert!(
        seen_ws_collector_online,
        "expected live WebSocket CollectorHealth Online event"
    );

    // 2. Verify HTTP Asset Tree, Collector Health, and Series Query across mixed types
    let http = reqwest::Client::new();
    let tree: AssetTreeResponse = http
        .get(format!("{}/api/v1/assets/tree", historian.base_url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(!tree.assets.is_empty(), "Asset tree should be populated");

    let collectors: Vec<CollectorHealth> = http
        .get(format!("{}/api/v1/collectors", historian.base_url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let live_collector = collectors
        .iter()
        .find(|c| c.collector_id == "e2e-live-collector")
        .expect("collector should be registered");
    assert_eq!(live_collector.status, CollectorStatus::Online);
    assert!(live_collector.source_connected);

    let now = Utc::now();
    let watched = [
        "PlantA/Line1/Reactor1/Temperature",
        "PlantA/Line1/Reactor1/AgitatorSpeed",
        "PlantA/Line1/PumpStation1/PumpRunning",
        "PlantA/Line1/Reactor1/MachineState",
    ];
    let resp: SeriesQueryResponse = http
        .get(format!("{}/api/v1/query/series", historian.base_url))
        .query(&[
            ("tag_ids", watched.join(",")),
            ("start", (now - ChronoDuration::minutes(5)).to_rfc3339()),
            ("end", (now + ChronoDuration::minutes(1)).to_rfc3339()),
        ])
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    assert_eq!(resp.series.len(), 4);
    for series in &resp.series {
        assert!(
            !series.samples.is_empty(),
            "Tag {} should have stored live Samples",
            series.tag_id
        );
    }

    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(3), collector_task).await;
    historian.stop().await;
    sim.shutdown().await;
}

#[tokio::test]
async fn e2e_historian_server_outage_accumulates_sqlite_backlog_and_drains_with_zero_loss_or_duplicates() {
    let scenario = Scenario::load("normal")
        .unwrap()
        .with_overrides(&ScenarioOverrides {
            tags: Some(4),
            rate_ms: Some(50),
            seed: Some(101),
            failure_rate: Some(0.0),
            drop_rate: Some(0.0),
            fault_rate: Some(0.0),
            ..Default::default()
        })
        .unwrap();

    let sim = FactorySimulator::start(SimulatorConfig {
        host: "127.0.0.1".into(),
        port: 0,
        scenario,
    })
    .await
    .expect("Factory Simulator should start");

    let storage = TestStorage::from_env().await;
    let historian =
        RunningHistorian::start(storage.fresh_app_state(), "127.0.0.1:0".parse().unwrap()).await;
    let fixed_addr = historian.addr;
    let base_url = historian.base_url.clone();

    let tag_id = "PlantA/Line1/Reactor1/Temperature";
    let mut temp_tag = sim
        .tags()
        .iter()
        .find(|t| t.id == tag_id)
        .unwrap()
        .clone();
    temp_tag.deadband = 0.0;
    register_assets_and_tags_via_http(&base_url, &[temp_tag]).await;

    let driver = Arc::new(OpcUaDriver::new(OpcUaDriverConfig {
        endpoint_url: sim.endpoint_url().to_owned(),
        publishing_interval: Duration::from_millis(50),
        initial_retry_delay: Duration::from_millis(50),
        max_retry_delay: Duration::from_millis(200),
        keep_alive_interval: Duration::from_secs(2),
        max_failed_keep_alive_count: 3,
    }));

    let dir = tempdir().unwrap();
    let buffer_path = dir.path().join("e2e-outage.db");
    let collector = EdgeCollector::new(
        CollectorConfig {
            collector_id: "e2e-outage-collector".into(),
            historian_url: base_url.clone(),
            config_poll_interval: Duration::from_secs(30),
            batch_max_size: 25,
            batch_flush_interval: Duration::from_millis(40),
            heartbeat_interval: Duration::from_millis(100),
            retry_initial_backoff: Duration::from_millis(50),
            retry_max_backoff: Duration::from_millis(150),
            request_timeout: Duration::from_secs(2),
            tag_prefix: None,
            buffer_path: buffer_path.clone(),
            ..Default::default()
        },
        driver,
    )
    .unwrap();

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let collector_task = tokio::spawn(async move { collector.run(shutdown_rx).await });

    let http = reqwest::Client::new();
    let run_start = Utc::now() - ChronoDuration::seconds(5);

    // 1. Wait for initial pre-outage Samples to arrive in Historian Server
    let pre_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let pre_outage_samples = loop {
        let resp: SeriesQueryResponse = http
            .get(format!("{base_url}/api/v1/query/series"))
            .query(&[
                ("tag_ids", tag_id),
                ("start", &run_start.to_rfc3339()),
                ("end", &(Utc::now() + ChronoDuration::seconds(5)).to_rfc3339()),
            ])
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if resp.series[0].samples.len() >= 3 {
            break resp.series[0].samples.clone();
        }
        assert!(
            tokio::time::Instant::now() < pre_deadline,
            "timed out waiting for pre-outage Samples"
        );
        tokio::time::sleep(Duration::from_millis(40)).await;
    };

    // 2. Stop Historian Server mid-run while Factory Simulator & Edge Collector keep running
    let outage_start = Utc::now();
    historian.stop().await;

    // Poll the real SQLite WAL Store-and-Forward Buffer until Backlog accumulates
    let inspector = StoreAndForwardBuffer::open(&buffer_path, DEFAULT_BUFFER_MAX_BYTES).unwrap();
    let backlog_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut peak_backlog = 0;
    let buffered_during_outage = loop {
        let stats = inspector.stats().unwrap();
        peak_backlog = peak_backlog.max(stats.backlog_count);
        if stats.backlog_count >= 6 {
            let buffered: Vec<_> = inspector
                .peek_oldest(10_000)
                .unwrap()
                .into_iter()
                .map(|b| b.sample)
                .collect();
            break buffered;
        }
        assert!(
            tokio::time::Instant::now() < backlog_deadline,
            "SQLite Store-and-Forward Backlog did not grow during outage (peak={peak_backlog})"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    let outage_end = Utc::now();

    // 3. Restart Historian Server on the exact same port with a fresh router/server state
    //    sharing the underlying storage adapter (`Arc<InMemoryStore>` or `TimescaleStore`).
    let restarted_historian =
        RunningHistorian::start(storage.fresh_app_state(), fixed_addr).await;

    // Wait for SQLite Backlog to drain completely to zero
    let drain_deadline = tokio::time::Instant::now() + Duration::from_secs(6);
    loop {
        let stats = inspector.stats().unwrap();
        if stats.backlog_count == 0 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < drain_deadline,
            "SQLite Backlog failed to drain after restart (remaining={})",
            stats.backlog_count
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Wait for Collector Health heartbeat to report Online + backlog_count == 0
    let health_deadline = tokio::time::Instant::now() + Duration::from_secs(4);
    loop {
        let collectors: Vec<CollectorHealth> = http
            .get(format!("{base_url}/api/v1/collectors"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if let Some(c) = collectors
            .iter()
            .find(|c| c.collector_id == "e2e-outage-collector")
        {
            if c.status == CollectorStatus::Online && c.backlog_count == 0 {
                break;
            }
        }
        assert!(
            tokio::time::Instant::now() < health_deadline,
            "Collector Health did not recover to Online with 0 Backlog"
        );
        tokio::time::sleep(Duration::from_millis(60)).await;
    }

    // 4. Query Historian Server and verify zero lost Samples during outage and zero duplicates
    let query_end = Utc::now() + ChronoDuration::seconds(5);
    let resp: SeriesQueryResponse = http
        .get(format!("{base_url}/api/v1/query/series"))
        .query(&[
            ("tag_ids", tag_id),
            ("start", &run_start.to_rfc3339()),
            ("end", &query_end.to_rfc3339()),
        ])
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let samples = &resp.series[0].samples;
    assert!(
        samples.len() >= pre_outage_samples.len() + buffered_during_outage.len(),
        "expected at least {} total Samples (pre={} + buffered={}), got {}",
        pre_outage_samples.len() + buffered_during_outage.len(),
        pre_outage_samples.len(),
        buffered_during_outage.len(),
        samples.len()
    );

    // Every pre-outage Sample must still be present
    for expected in &pre_outage_samples {
        assert!(
            samples.contains(expected),
            "pre-outage Sample was lost across server restart: {expected:?}"
        );
    }

    // Every single Sample buffered in SQLite during the outage must be present in the Historian Server
    for expected in &buffered_during_outage {
        assert!(
            samples.contains(expected),
            "Sample buffered in SQLite during outage was lost during Backlog replay: {expected:?}"
        );
    }

    // Zero duplicates and zero outage dropout gaps across the entire chronological series:
    // timestamps must be strictly increasing and continuous across the stop/restart boundary.
    let last_pre_ts = pre_outage_samples.last().unwrap().timestamp;
    let first_buffered_ts = buffered_during_outage.first().unwrap().timestamp;
    assert!(
        (first_buffered_ts - last_pre_ts).num_milliseconds() <= 250,
        "detected Sample gap between last pre-outage Sample ({last_pre_ts}) and first SQLite buffered Sample ({first_buffered_ts})"
    );

    for window in samples.windows(2) {
        assert!(
            window[0].timestamp < window[1].timestamp,
            "duplicate or out-of-order timestamp detected: {:?} vs {:?}",
            window[0].timestamp,
            window[1].timestamp
        );
        let gap_ms = (window[1].timestamp - window[0].timestamp).num_milliseconds();
        assert!(
            gap_ms <= 250,
            "Sample dropout gap ({gap_ms}ms) detected between {:?} and {:?} across outage ({outage_start}..{outage_end})",
            window[0].timestamp,
            window[1].timestamp
        );
    }

    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(3), collector_task).await;
    restarted_historian.stop().await;
    sim.shutdown().await;
}

#[tokio::test]
async fn e2e_live_bad_quality_fault_excludes_bad_from_min_max_and_emits_quality_spans() {
    let scenario = Scenario::load("normal")
        .unwrap()
        .with_overrides(&ScenarioOverrides {
            tags: Some(4),
            rate_ms: Some(50),
            seed: Some(202),
            failure_rate: Some(0.0),
            spike_rate: Some(0.0),
            drop_rate: Some(0.0),
            fault_rate: Some(0.0),
            ..Default::default()
        })
        .unwrap();

    let sim = FactorySimulator::start(SimulatorConfig {
        host: "127.0.0.1".into(),
        port: 0,
        scenario,
    })
    .await
    .expect("Factory Simulator should start");

    let state = create_app_state().await;
    let historian = RunningHistorian::start(state, "127.0.0.1:0".parse().unwrap()).await;

    let tag_id = "PlantA/Line1/Reactor1/Temperature";
    let mut temp_tag = sim
        .tags()
        .iter()
        .find(|t| t.id == tag_id)
        .unwrap()
        .clone();
    temp_tag.deadband = 0.0;
    register_assets_and_tags_via_http(&historian.base_url, &[temp_tag]).await;

    let driver = Arc::new(OpcUaDriver::new(OpcUaDriverConfig {
        endpoint_url: sim.endpoint_url().to_owned(),
        publishing_interval: Duration::from_millis(50),
        initial_retry_delay: Duration::from_millis(50),
        max_retry_delay: Duration::from_millis(200),
        keep_alive_interval: Duration::from_secs(2),
        max_failed_keep_alive_count: 3,
    }));

    let dir = tempdir().unwrap();
    let collector = EdgeCollector::new(
        CollectorConfig {
            collector_id: "e2e-fault-collector".into(),
            historian_url: historian.base_url.clone(),
            config_poll_interval: Duration::from_secs(30),
            batch_max_size: 10,
            batch_flush_interval: Duration::from_millis(30),
            tag_prefix: None,
            buffer_path: dir.path().join("e2e-fault.db"),
            ..Default::default()
        },
        driver,
    )
    .unwrap();

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let collector_task = tokio::spawn(async move { collector.run(shutdown_rx).await });

    let http = reqwest::Client::new();
    let window_start = Utc::now() - ChronoDuration::seconds(5);

    // Wait for baseline Good Samples
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let resp: SeriesQueryResponse = http
            .get(format!("{}/api/v1/query/series", historian.base_url))
            .query(&[
                ("tag_ids", tag_id),
                ("start", &window_start.to_rfc3339()),
                ("end", &(Utc::now() + ChronoDuration::seconds(5)).to_rfc3339()),
            ])
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if resp.series[0].summary.good_count >= 2 {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(40)).await;
    }

    // Inject Bad Quality Code Fault in Factory Simulator
    sim.send_command(SimCommand::InjectFault {
        target: FaultTarget::Tag(tag_id.into()),
        fault: FaultKind::Bad,
    })
    .await
    .unwrap();

    // Wait for Bad Samples to flow into Historian Server
    let bad_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let resp: SeriesQueryResponse = http
            .get(format!("{}/api/v1/query/series", historian.base_url))
            .query(&[
                ("tag_ids", tag_id),
                ("start", &window_start.to_rfc3339()),
                ("end", &(Utc::now() + ChronoDuration::seconds(5)).to_rfc3339()),
            ])
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if resp.series[0].summary.bad_count >= 1 {
            break;
        }
        assert!(tokio::time::Instant::now() < bad_deadline);
        tokio::time::sleep(Duration::from_millis(40)).await;
    }

    // Clear Fault and wait for recovery Good Sample
    sim.send_command(SimCommand::ClearFault {
        target: FaultTarget::Tag(tag_id.into()),
    })
    .await
    .unwrap();

    let recover_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let final_series = loop {
        let resp: SeriesQueryResponse = http
            .get(format!("{}/api/v1/query/series", historian.base_url))
            .query(&[
                ("tag_ids", tag_id),
                ("start", &window_start.to_rfc3339()),
                ("end", &(Utc::now() + ChronoDuration::seconds(5)).to_rfc3339()),
            ])
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let series = resp.series.into_iter().next().unwrap();
        if series
            .summary
            .last
            .as_ref()
            .is_some_and(|s| s.quality_code == QualityCode::Good)
        {
            break series;
        }
        assert!(tokio::time::Instant::now() < recover_deadline);
        tokio::time::sleep(Duration::from_millis(40)).await;
    };

    assert!(final_series.summary.bad_count >= 1);
    assert!(final_series.summary.good_count >= 2);
    assert!(
        final_series
            .quality_spans
            .iter()
            .any(|span| span.quality_code == QualityCode::Bad),
        "expected Bad QualitySpan in query response: {:?}",
        final_series.quality_spans
    );

    // Independently verify summary min/max strictly matches non-Bad Samples
    let non_bad_vals: Vec<f64> = final_series
        .samples
        .iter()
        .filter(|s| s.quality_code != QualityCode::Bad)
        .filter_map(|s| s.value.as_f64())
        .collect();
    let expected_min = non_bad_vals
        .iter()
        .copied()
        .fold(f64::INFINITY, f64::min);
    let expected_max = non_bad_vals
        .iter()
        .copied()
        .fold(f64::NEG_INFINITY, f64::max);
    assert_eq!(final_series.summary.min, Some(expected_min));
    assert_eq!(final_series.summary.max, Some(expected_max));

    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(3), collector_task).await;
    historian.stop().await;
    sim.shutdown().await;
}

#[tokio::test]
async fn e2e_multi_day_history_seeder_downsampling_preserves_spike_and_exports_csv() {
    let state = create_app_state().await;
    let historian = RunningHistorian::start(state, "127.0.0.1:0".parse().unwrap()).await;

    let end_time = Utc::now();
    let spike_value = 777.77;
    let target_tag = "PlantA/Line1/Reactor1/Temperature";

    let scenario = Scenario::load("normal")
        .unwrap()
        .with_overrides(&ScenarioOverrides {
            tags: Some(4),
            rate_ms: Some(300_000), // 5-minute cadence across 14 days = 4,033 ticks * 4 tags = 16,132 samples
            seed: Some(2026),
            failure_rate: Some(0.03),
            spike_rate: Some(0.01),
            ..Default::default()
        })
        .unwrap();

    let report = run_seeder(&SeedConfig {
        historian_url: historian.base_url.clone(),
        scenario,
        duration_ms: days_to_duration_ms(14.0).unwrap(),
        end_time,
        batch_size: 4_000,
        injected_spike: Some(SeedSpike {
            tag_id: Some(target_tag.into()),
            value: spike_value,
        }),
    })
    .await
    .expect("14-day History Seeder should succeed");

    assert_eq!(report.tags_registered, 4);
    assert_eq!(report.samples_generated, report.samples_accepted);
    assert!(report.samples_generated > 15_000);

    let http = reqwest::Client::new();

    // 1. Multi-day Downsampling Bucket query preserves the sharp spike within responsive latency
    let query_started = Instant::now();
    let resp: SeriesQueryResponse = http
        .get(format!("{}/api/v1/query/series", historian.base_url))
        .query(&[
            ("tag_ids", target_tag),
            ("start", &report.start_time.to_rfc3339()),
            ("end", &report.end_time.to_rfc3339()),
            ("max_buckets", "400"),
        ])
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let query_elapsed = query_started.elapsed();

    assert!(
        query_elapsed < Duration::from_secs(2),
        "14-day downsampled query took too long: {query_elapsed:?}"
    );

    let series = &resp.series[0];
    assert!(series.downsampled, "14-day query should be downsampled");
    assert!(
        series.samples.len() <= 400 * 4 + 20,
        "downsampled series exceeded bucket bound: {}",
        series.samples.len()
    );
    assert!(
        series.samples.iter().any(|s| {
            s.quality_code == QualityCode::Good && s.value == SampleValue::Float(spike_value)
        }),
        "Downsampling Buckets must preserve the injected sharp spike ({spike_value})"
    );
    assert_eq!(
        series.summary.max,
        Some(spike_value),
        "summary.max must preserve the sharp spike"
    );
    assert!(
        series.summary.bad_count > 0,
        "expected periodic Bad Quality Code Faults in seeded history"
    );
    assert!(
        !series.quality_spans.is_empty(),
        "expected QualitySpans for seeded Bad Faults"
    );

    // 2. CSV export streams valid RFC 4180 CSV with header, spike value, and Bad Quality Codes
    let csv_resp = http
        .get(format!("{}/api/v1/export/csv", historian.base_url))
        .query(&[
            ("tag_ids", target_tag),
            ("start", &report.start_time.to_rfc3339()),
            ("end", &report.end_time.to_rfc3339()),
        ])
        .send()
        .await
        .unwrap();
    assert_eq!(csv_resp.status(), reqwest::StatusCode::OK);
    let content_type = csv_resp
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .unwrap()
        .to_str()
        .unwrap();
    assert!(content_type.starts_with("text/csv"));

    let csv_text = csv_resp.text().await.unwrap();
    let mut lines = csv_text.lines();
    assert_eq!(
        lines.next(),
        Some("timestamp,asset_path,value,engineering_unit,quality_code")
    );
    assert!(csv_text.contains("777.77"), "CSV must include injected spike");
    assert!(csv_text.contains(",Bad"), "CSV must include Bad Quality Code rows");

    historian.stop().await;
}
