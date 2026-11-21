use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use axum::{
    extract::State,
    http::HeaderMap,
    routing::{get, post},
    Json, Router,
};
use chrono::{TimeZone, Utc};
use edge_collector::{
    driver::{DriverError, ProtocolDriver, TagSubscription},
    http_client::COLLECTOR_ID_HEADER,
    pipeline::{CollectorConfig, EdgeCollector},
};
use historian_server::{
    api::{build_router, AppState},
    storage::{memory::InMemoryStore, MetadataStore, TimeSeriesStore},
};
use shared::{
    DataType, IngestBatchRequest, IngestBatchResponse, InterpolationMode, QualityCode, Sample,
    SampleValue, Tag,
};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, watch};
use tower_http::decompression::RequestDecompressionLayer;

struct ScriptedDriver {
    script_rx: Mutex<Option<mpsc::Receiver<Sample>>>,
    observed_subscriptions: Arc<Mutex<Vec<Vec<TagSubscription>>>>,
}

impl ScriptedDriver {
    fn new() -> (Self, mpsc::Sender<Sample>, Arc<Mutex<Vec<Vec<TagSubscription>>>>) {
        let (tx, rx) = mpsc::channel(64);
        let observed = Arc::new(Mutex::new(Vec::new()));
        (
            Self {
                script_rx: Mutex::new(Some(rx)),
                observed_subscriptions: observed.clone(),
            },
            tx,
            observed,
        )
    }
}

#[async_trait]
impl ProtocolDriver for ScriptedDriver {
    async fn run(
        &self,
        mut subscriptions_rx: watch::Receiver<Vec<TagSubscription>>,
        sample_tx: mpsc::Sender<Sample>,
        mut shutdown_rx: watch::Receiver<bool>,
    ) -> Result<(), DriverError> {
        let mut rx = self
            .script_rx
            .lock()
            .unwrap()
            .take()
            .expect("ScriptedDriver::run called once");

        self.observed_subscriptions
            .lock()
            .unwrap()
            .push(subscriptions_rx.borrow().clone());

        loop {
            tokio::select! {
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        break;
                    }
                }
                changed = subscriptions_rx.changed() => {
                    if changed.is_err() {
                        break;
                    }
                    self.observed_subscriptions
                        .lock()
                        .unwrap()
                        .push(subscriptions_rx.borrow().clone());
                }
                maybe_sample = rx.recv() => {
                    match maybe_sample {
                        Some(sample) => {
                            if sample_tx.send(sample).await.is_err() {
                                break;
                            }
                        }
                        None => {
                            // Script finished; wait for shutdown.
                            let _ = shutdown_rx.changed().await;
                            break;
                        }
                    }
                }
            }
        }
        Ok(())
    }
}

async fn spawn_router(router: Router) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    format!("http://{addr}")
}

fn make_tag(id: &str, deadband: f64, heartbeat_ms: u64) -> Tag {
    Tag {
        id: id.to_owned(),
        name: id.to_owned(),
        asset_id: None,
        asset_path: id.to_owned(),
        engineering_unit: "°C".into(),
        data_type: DataType::Float,
        interpolation_mode: InterpolationMode::Linear,
        deadband,
        heartbeat_interval_ms: heartbeat_ms,
        source_address: format!("ns=2;s={id}"),
    }
}

#[tokio::test]
async fn pipeline_applies_deadband_heartbeat_quality_bypass_and_uploads_batches() {
    let storage = Arc::new(InMemoryStore::new());
    let tag = make_tag("PlantA/Line1/Reactor1/Temperature", 1.0, 5_000);
    storage.upsert_tag(&tag).await.unwrap();

    let base_url = spawn_router(build_router(
        AppState {
            ts_store: storage.clone(),
            metadata_store: storage.clone(),
        },
        None,
    ))
    .await;

    let (driver, sample_in, _observed) = ScriptedDriver::new();
    let collector = EdgeCollector::new(
        CollectorConfig {
            collector_id: "collector-seam-1".into(),
            historian_url: base_url,
            config_poll_interval: Duration::from_secs(60),
            batch_max_size: 10,
            batch_flush_interval: Duration::from_millis(30),
            tag_prefix: None,
        },
        Arc::new(driver),
    )
    .unwrap();

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let handle = tokio::spawn(async move { collector.run(shutdown_rx).await });

    // Give collector a moment to fetch initial Tag config
    tokio::time::sleep(Duration::from_millis(40)).await;

    let t0 = Utc.timestamp_opt(1_700_000_000, 0).unwrap();
    let mk = |secs: i64, val: f64, quality: QualityCode| Sample {
        tag_id: tag.id.clone(),
        timestamp: t0 + chrono::Duration::seconds(secs),
        value: SampleValue::Float(val),
        quality_code: quality,
        raw_status_code: None,
    };

    // Scripted Samples:
    // t=0: 70.0 Good  -> FORWARD (baseline)
    // t=1: 70.3 Good  -> DROP (within deadband 1.0)
    // t=2: 70.3 Bad   -> FORWARD (Quality Code bypass)
    // t=3: 70.3 Good  -> FORWARD (Quality Code recovery bypass)
    // t=8: 70.4 Good  -> FORWARD (5s Heartbeat Interval elapsed since t=3)
    // t=9: 72.0 Good  -> FORWARD (delta 1.6 >= 1.0)
    for sample in [
        mk(0, 70.0, QualityCode::Good),
        mk(1, 70.3, QualityCode::Good),
        mk(2, 70.3, QualityCode::Bad),
        mk(3, 70.3, QualityCode::Good),
        mk(8, 70.4, QualityCode::Good),
        mk(9, 72.0, QualityCode::Good),
    ] {
        sample_in.send(sample).await.unwrap();
    }

    // Wait for batch flush
    tokio::time::sleep(Duration::from_millis(120)).await;
    let _ = shutdown_tx.send(true);
    handle.await.unwrap().unwrap();

    let stored = storage
        .query_raw_samples(&tag.id, t0, t0 + chrono::Duration::seconds(20))
        .await
        .unwrap();
    assert_eq!(stored.len(), 5, "expected 5 forwarded samples, got {stored:?}");
    let timestamps: Vec<i64> = stored.iter().map(|s| (s.timestamp - t0).num_seconds()).collect();
    assert_eq!(timestamps, vec![0, 2, 3, 8, 9]);
    assert_eq!(stored[1].quality_code, QualityCode::Bad);
    assert_eq!(stored[2].quality_code, QualityCode::Good);
}

#[tokio::test]
async fn pipeline_reloads_updated_tag_config_and_propagates_subscriptions_to_driver() {
    let storage = Arc::new(InMemoryStore::new());
    let mut tag1 = make_tag("PlantA/Line1/Reactor1/Temperature", 10.0, 60_000);
    storage.upsert_tag(&tag1).await.unwrap();

    let base_url = spawn_router(build_router(
        AppState {
            ts_store: storage.clone(),
            metadata_store: storage.clone(),
        },
        None,
    ))
    .await;

    let (driver, sample_in, observed_subs) = ScriptedDriver::new();
    let collector = EdgeCollector::new(
        CollectorConfig {
            collector_id: "collector-reload".into(),
            historian_url: base_url,
            config_poll_interval: Duration::from_millis(40),
            batch_max_size: 10,
            batch_flush_interval: Duration::from_millis(25),
            tag_prefix: None,
        },
        Arc::new(driver),
    )
    .unwrap();

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let handle = tokio::spawn(async move { collector.run(shutdown_rx).await });

    tokio::time::sleep(Duration::from_millis(50)).await;

    let t0 = Utc.timestamp_opt(1_700_000_000, 0).unwrap();
    // Baseline 70.0 passes; 71.0 is dropped because deadband=10.0
    sample_in
        .send(Sample {
            tag_id: tag1.id.clone(),
            timestamp: t0,
            value: SampleValue::Float(70.0),
            quality_code: QualityCode::Good,
            raw_status_code: None,
        })
        .await
        .unwrap();
    sample_in
        .send(Sample {
            tag_id: tag1.id.clone(),
            timestamp: t0 + chrono::Duration::seconds(1),
            value: SampleValue::Float(71.0),
            quality_code: QualityCode::Good,
            raw_status_code: None,
        })
        .await
        .unwrap();

    tokio::time::sleep(Duration::from_millis(60)).await;

    // Now update tag1 deadband to 0.5 and add tag2 on the Historian Server
    tag1.deadband = 0.5;
    storage.upsert_tag(&tag1).await.unwrap();
    let tag2 = make_tag("PlantA/Line1/Reactor1/Pressure", 0.1, 60_000);
    storage.upsert_tag(&tag2).await.unwrap();

    // Wait for config poll to pick up updated settings
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Now 71.0 (delta 1.0 >= 0.5) MUST pass!
    sample_in
        .send(Sample {
            tag_id: tag1.id.clone(),
            timestamp: t0 + chrono::Duration::seconds(2),
            value: SampleValue::Float(71.0),
            quality_code: QualityCode::Good,
            raw_status_code: None,
        })
        .await
        .unwrap();

    tokio::time::sleep(Duration::from_millis(80)).await;
    let _ = shutdown_tx.send(true);
    handle.await.unwrap().unwrap();

    let stored = storage
        .query_raw_samples(&tag1.id, t0, t0 + chrono::Duration::seconds(10))
        .await
        .unwrap();
    let secs: Vec<i64> = stored.iter().map(|s| (s.timestamp - t0).num_seconds()).collect();
    assert_eq!(secs, vec![0, 2], "t=1 should be suppressed under old deadband=10, t=2 should pass under reloaded deadband=0.5");

    // Verify driver observed the updated subscription list with both tags
    let subs_history = observed_subs.lock().unwrap();
    let latest_subs = subs_history.last().unwrap();
    assert_eq!(latest_subs.len(), 2, "driver should receive both tags after reload");
}

#[tokio::test]
async fn multiple_edge_collectors_run_concurrently_with_distinct_identities() {
    let tags = vec![
        make_tag("PlantA/Line1/Temp", 0.0, 0),
        make_tag("PlantA/Line2/Temp", 0.0, 0),
    ];
    let recorded: Arc<Mutex<Vec<(String, Vec<String>)>>> = Arc::new(Mutex::new(Vec::new()));

    let tags_state = tags.clone();
    let rec_state = recorded.clone();
    let app = Router::new()
        .route(
            "/api/v1/tags",
            get(move || {
                let tags = tags_state.clone();
                async move { Json(tags) }
            }),
        )
        .route(
            "/api/v1/ingest",
            post(
                |State(rec): State<Arc<Mutex<Vec<(String, Vec<String>)>>>>,
                 headers: HeaderMap,
                 Json(payload): Json<IngestBatchRequest>| async move {
                    let cid = headers
                        .get(COLLECTOR_ID_HEADER)
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or_default()
                        .to_owned();
                    let ids: Vec<String> = payload.samples.iter().map(|s| s.tag_id.clone()).collect();
                    let accepted = ids.len();
                    rec.lock().unwrap().push((cid, ids));
                    Json(IngestBatchResponse { accepted })
                },
            ),
        )
        .with_state(rec_state)
        .layer(RequestDecompressionLayer::new());

    let base_url = spawn_router(app).await;

    let (driver1, tx1, _) = ScriptedDriver::new();
    let (driver2, tx2, _) = ScriptedDriver::new();

    let c1 = EdgeCollector::new(
        CollectorConfig {
            collector_id: "collector-line-1".into(),
            historian_url: base_url.clone(),
            config_poll_interval: Duration::from_secs(60),
            batch_max_size: 10,
            batch_flush_interval: Duration::from_millis(25),
            tag_prefix: Some("PlantA/Line1/".into()),
        },
        Arc::new(driver1),
    )
    .unwrap();

    let c2 = EdgeCollector::new(
        CollectorConfig {
            collector_id: "collector-line-2".into(),
            historian_url: base_url,
            config_poll_interval: Duration::from_secs(60),
            batch_max_size: 10,
            batch_flush_interval: Duration::from_millis(25),
            tag_prefix: Some("PlantA/Line2/".into()),
        },
        Arc::new(driver2),
    )
    .unwrap();

    let (sh1_tx, sh1_rx) = watch::channel(false);
    let (sh2_tx, sh2_rx) = watch::channel(false);
    let h1 = tokio::spawn(async move { c1.run(sh1_rx).await });
    let h2 = tokio::spawn(async move { c2.run(sh2_rx).await });

    tokio::time::sleep(Duration::from_millis(40)).await;

    let now = Utc::now();
    tx1.send(Sample {
        tag_id: "PlantA/Line1/Temp".into(),
        timestamp: now,
        value: SampleValue::Float(50.0),
        quality_code: QualityCode::Good,
        raw_status_code: None,
    })
    .await
    .unwrap();
    tx2.send(Sample {
        tag_id: "PlantA/Line2/Temp".into(),
        timestamp: now,
        value: SampleValue::Float(60.0),
        quality_code: QualityCode::Good,
        raw_status_code: None,
    })
    .await
    .unwrap();

    tokio::time::sleep(Duration::from_millis(100)).await;
    let _ = sh1_tx.send(true);
    let _ = sh2_tx.send(true);
    h1.await.unwrap().unwrap();
    h2.await.unwrap().unwrap();

    let rec = recorded.lock().unwrap();
    let seen_collectors: HashSet<&str> = rec.iter().map(|(cid, _)| cid.as_str()).collect();
    assert!(seen_collectors.contains("collector-line-1"));
    assert!(seen_collectors.contains("collector-line-2"));
}
