use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use edge_collector::{
    opcua_driver::{OpcUaDriver, OpcUaDriverConfig},
    pipeline::{CollectorConfig, EdgeCollector},
};
use factory_sim::{
    commands::{FaultKind, FaultTarget, SimCommand},
    scenario::{Scenario, ScenarioOverrides},
    server::{FactorySimulator, SimulatorConfig},
};
use historian_server::{
    api::{build_router, AppState},
    storage::{memory::InMemoryStore, MetadataStore, TimeSeriesStore},
};
use shared::{QualityCode, SampleValue};
use tempfile::tempdir;
use tokio::net::TcpListener;
use tokio::sync::watch;

async fn spawn_historian(storage: Arc<InMemoryStore>) -> String {
    let router = build_router(
        AppState {
            ts_store: storage.clone(),
            metadata_store: storage,
        },
        None,
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    format!("http://{addr}")
}

#[tokio::test]
async fn live_factory_sim_to_edge_collector_to_historian_server_streams_mixed_types() {
    let scenario = Scenario::load("normal")
        .unwrap()
        .with_overrides(&ScenarioOverrides {
            tags: Some(12),
            rate_ms: Some(50),
            seed: Some(42),
            failure_rate: Some(0.0),
            drop_rate: Some(0.0),
            chaos_rate: Some(0.0),
            ..Default::default()
        })
        .unwrap();

    let sim = FactorySimulator::start(SimulatorConfig {
        host: "127.0.0.1".into(),
        port: 0,
        scenario,
    })
    .await
    .expect("simulator should start");

    let storage = Arc::new(InMemoryStore::new());
    for mut tag in sim.tags().to_vec() {
        tag.deadband = 0.0;
        storage.upsert_tag(&tag).await.unwrap();
    }
    let historian_url = spawn_historian(storage.clone()).await;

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
            collector_id: "opcua-e2e-collector".into(),
            historian_url,
            config_poll_interval: Duration::from_secs(30),
            batch_max_size: 20,
            batch_flush_interval: Duration::from_millis(40),
            tag_prefix: None,
            buffer_path: dir.path().join("opcua-e2e.db"),
            ..Default::default()
        },
        driver,
    )
    .unwrap();

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let collector_handle = tokio::spawn(async move { collector.run(shutdown_rx).await });

    let watched_tags = [
        "PlantA/Line1/Reactor1/Temperature",     // Float
        "PlantA/Line1/Reactor1/AgitatorSpeed",   // Integer
        "PlantA/Line1/PumpStation1/PumpRunning", // Boolean
        "PlantA/Line1/Reactor1/MachineState",    // String
    ];
    let tag_ids: Vec<String> = watched_tags.iter().map(|s| (*s).to_owned()).collect();

    // Poll until all 4 mixed-type Tags have at least one Sample stored in Historian Server
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let latest = storage.query_latest_samples(&tag_ids).await.unwrap();
        if latest.len() == watched_tags.len() {
            assert!(matches!(
                latest["PlantA/Line1/Reactor1/Temperature"].value,
                SampleValue::Float(_)
            ));
            assert!(matches!(
                latest["PlantA/Line1/Reactor1/AgitatorSpeed"].value,
                SampleValue::Integer(_)
            ));
            assert!(matches!(
                latest["PlantA/Line1/PumpStation1/PumpRunning"].value,
                SampleValue::Boolean(_)
            ));
            assert!(matches!(
                latest["PlantA/Line1/Reactor1/MachineState"].value,
                SampleValue::String(_)
            ));
            for id in &tag_ids {
                assert_eq!(latest[id].quality_code, QualityCode::Good);
                assert!(latest[id].raw_status_code.is_some());
            }
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for mixed-type live OPC UA samples; got {} of {}",
            latest.len(),
            watched_tags.len()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(3), collector_handle).await;
    sim.shutdown().await;
}

#[tokio::test]
async fn live_fault_injection_bypasses_deadband_and_preserves_quality_codes() {
    let scenario = Scenario::load("normal")
        .unwrap()
        .with_overrides(&ScenarioOverrides {
            tags: Some(4),
            rate_ms: Some(50),
            seed: Some(7),
            failure_rate: Some(0.0),
            spike_rate: Some(0.0),
            drop_rate: Some(0.0),
            chaos_rate: Some(0.0),
            ..Default::default()
        })
        .unwrap();

    let sim = FactorySimulator::start(SimulatorConfig {
        host: "127.0.0.1".into(),
        port: 0,
        scenario,
    })
    .await
    .expect("simulator should start");

    let tag_id = "PlantA/Line1/Reactor1/Temperature";
    let storage = Arc::new(InMemoryStore::new());
    let mut temp_tag = sim
        .tags()
        .iter()
        .find(|t| t.id == tag_id)
        .unwrap()
        .clone();
    // Huge deadband & long heartbeat so ONLY Quality Code transitions can pass after baseline!
    temp_tag.deadband = 10_000.0;
    temp_tag.heartbeat_interval_ms = 60_000;
    storage.upsert_tag(&temp_tag).await.unwrap();

    let historian_url = spawn_historian(storage.clone()).await;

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
            collector_id: "opcua-fault-collector".into(),
            historian_url,
            config_poll_interval: Duration::from_secs(30),
            batch_max_size: 10,
            batch_flush_interval: Duration::from_millis(30),
            tag_prefix: None,
            buffer_path: dir.path().join("opcua-fault.db"),
            ..Default::default()
        },
        driver,
    )
    .unwrap();

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let collector_handle = tokio::spawn(async move { collector.run(shutdown_rx).await });

    let wait_for_quality = |expected: QualityCode| {
        let storage = storage.clone();
        async move {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
            loop {
                let latest = storage
                    .query_latest_samples(&[tag_id.to_owned()])
                    .await
                    .unwrap();
                if let Some(sample) = latest.get(tag_id) {
                    if sample.quality_code == expected {
                        return sample.clone();
                    }
                }
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "timed out waiting for quality {expected:?}; latest={latest:?}"
                );
                tokio::time::sleep(Duration::from_millis(40)).await;
            }
        }
    };

    // 1. Baseline Good
    wait_for_quality(QualityCode::Good).await;

    // 2. Inject Bad -> bypasses huge deadband immediately
    sim.send_command(SimCommand::InjectFault {
        target: FaultTarget::Tag(tag_id.into()),
        fault: FaultKind::Bad,
    })
    .await
    .unwrap();
    let bad = wait_for_quality(QualityCode::Bad).await;
    assert_eq!(bad.quality_code, QualityCode::Bad);

    // 3. Inject Uncertain -> bypasses huge deadband immediately
    sim.send_command(SimCommand::InjectFault {
        target: FaultTarget::Tag(tag_id.into()),
        fault: FaultKind::Uncertain,
    })
    .await
    .unwrap();
    let uncertain = wait_for_quality(QualityCode::Uncertain).await;
    assert_eq!(uncertain.quality_code, QualityCode::Uncertain);

    // 4. Clear Fault -> recovers to Good immediately
    sim.send_command(SimCommand::ClearFault {
        target: FaultTarget::Tag(tag_id.into()),
    })
    .await
    .unwrap();
    let recovered = wait_for_quality(QualityCode::Good).await;
    assert_eq!(recovered.quality_code, QualityCode::Good);

    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(3), collector_handle).await;
    sim.shutdown().await;
}

#[tokio::test]
async fn opcua_driver_automatically_reconnects_after_source_drop_and_resumes_streaming() {
    let scenario = Scenario::load("normal")
        .unwrap()
        .with_overrides(&ScenarioOverrides {
            tags: Some(4),
            rate_ms: Some(50),
            seed: Some(99),
            failure_rate: Some(0.0),
            drop_rate: Some(0.0),
            chaos_rate: Some(0.0),
            ..Default::default()
        })
        .unwrap();

    let sim = FactorySimulator::start(SimulatorConfig {
        host: "127.0.0.1".into(),
        port: 0,
        scenario,
    })
    .await
    .expect("simulator should start");

    let tag_id = "PlantA/Line1/Reactor1/Temperature";
    let storage = Arc::new(InMemoryStore::new());
    let mut temp_tag = sim
        .tags()
        .iter()
        .find(|t| t.id == tag_id)
        .unwrap()
        .clone();
    temp_tag.deadband = 0.0;
    storage.upsert_tag(&temp_tag).await.unwrap();

    let historian_url = spawn_historian(storage.clone()).await;

    let driver = Arc::new(OpcUaDriver::new(OpcUaDriverConfig {
        endpoint_url: sim.endpoint_url().to_owned(),
        publishing_interval: Duration::from_millis(50),
        initial_retry_delay: Duration::from_millis(50),
        max_retry_delay: Duration::from_millis(200),
        keep_alive_interval: Duration::from_millis(250),
        max_failed_keep_alive_count: 2,
    }));

    let dir = tempdir().unwrap();
    let collector = EdgeCollector::new(
        CollectorConfig {
            collector_id: "opcua-reconnect-collector".into(),
            historian_url,
            config_poll_interval: Duration::from_secs(30),
            batch_max_size: 10,
            batch_flush_interval: Duration::from_millis(30),
            tag_prefix: None,
            buffer_path: dir.path().join("opcua-reconnect.db"),
            ..Default::default()
        },
        driver,
    )
    .unwrap();

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let collector_handle = tokio::spawn(async move { collector.run(shutdown_rx).await });

    // Wait for initial sample before disconnect
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let latest = storage
            .query_latest_samples(&[tag_id.to_owned()])
            .await
            .unwrap();
        if latest.contains_key(tag_id) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for pre-disconnect sample"
        );
        tokio::time::sleep(Duration::from_millis(40)).await;
    }

    // Drop the OPC UA server for 250ms, then let it restart on the same port
    sim.send_command(SimCommand::Disconnect {
        duration_ms: Some(250),
    })
    .await
    .unwrap();

    // Wait past the disconnect duration, then record watermark timestamp
    tokio::time::sleep(Duration::from_millis(350)).await;
    let watermark = Utc::now();

    // Verify Edge Collector automatically reconnects and streams fresh Samples after watermark
    let reconnect_deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    loop {
        let latest = storage
            .query_latest_samples(&[tag_id.to_owned()])
            .await
            .unwrap();
        if let Some(sample) = latest.get(tag_id) {
            if sample.timestamp > watermark {
                break;
            }
        }
        assert!(
            tokio::time::Instant::now() < reconnect_deadline,
            "timed out waiting for post-reconnect samples after {watermark}; latest={latest:?}"
        );
        tokio::time::sleep(Duration::from_millis(60)).await;
    }

    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(3), collector_handle).await;
    sim.shutdown().await;
}

#[tokio::test]
async fn opcua_driver_survives_starting_before_opcua_server_is_online() {
    // Allocate a free port, drop the listener so nothing is listening yet.
    let port = {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.local_addr().unwrap().port()
    };
    let endpoint_url = format!("opc.tcp://127.0.0.1:{port}/");

    let tag_id = "PlantA/Line1/Reactor1/Temperature";
    let storage = Arc::new(InMemoryStore::new());
    storage
        .upsert_tag(&shared::Tag {
            id: tag_id.into(),
            name: "Reactor Temperature".into(),
            asset_id: None,
            asset_path: tag_id.into(),
            engineering_unit: "°C".into(),
            data_type: shared::DataType::Float,
            interpolation_mode: shared::InterpolationMode::Linear,
            deadband: 0.0,
            heartbeat_interval_ms: 0,
            source_address: format!("ns=2;s={tag_id}"),
        })
        .await
        .unwrap();

    let historian_url = spawn_historian(storage.clone()).await;

    let driver = Arc::new(OpcUaDriver::new(OpcUaDriverConfig {
        endpoint_url,
        publishing_interval: Duration::from_millis(50),
        initial_retry_delay: Duration::from_millis(40),
        max_retry_delay: Duration::from_millis(120),
        keep_alive_interval: Duration::from_secs(2),
        max_failed_keep_alive_count: 3,
    }));

    let dir = tempdir().unwrap();
    let collector = EdgeCollector::new(
        CollectorConfig {
            collector_id: "opcua-early-boot-collector".into(),
            historian_url,
            config_poll_interval: Duration::from_secs(30),
            batch_max_size: 10,
            batch_flush_interval: Duration::from_millis(30),
            tag_prefix: None,
            buffer_path: dir.path().join("opcua-early-boot.db"),
            ..Default::default()
        },
        driver,
    )
    .unwrap();

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let collector_handle = tokio::spawn(async move { collector.run(shutdown_rx).await });

    // Let collector fail initial connect attempts and enter backoff
    tokio::time::sleep(Duration::from_millis(120)).await;

    // Now start factory-sim on that port
    let scenario = Scenario::load("normal")
        .unwrap()
        .with_overrides(&ScenarioOverrides {
            tags: Some(4),
            rate_ms: Some(50),
            seed: Some(11),
            failure_rate: Some(0.0),
            drop_rate: Some(0.0),
            chaos_rate: Some(0.0),
            ..Default::default()
        })
        .unwrap();

    let sim = FactorySimulator::start(SimulatorConfig {
        host: "127.0.0.1".into(),
        port,
        scenario,
    })
    .await
    .expect("simulator should start on reserved port");

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let latest = storage
            .query_latest_samples(&[tag_id.to_owned()])
            .await
            .unwrap();
        if latest.contains_key(tag_id) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "collector did not connect after OPC UA server came online"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(3), collector_handle).await;
    sim.shutdown().await;
}
