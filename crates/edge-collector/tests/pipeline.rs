use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    routing::{get, post},
    Json, Router,
};
use chrono::{TimeZone, Utc};
use edge_collector::{
    buffer::StoreAndForwardBuffer,
    driver::{DriverError, ProtocolDriver, TagSubscription},
    http_client::COLLECTOR_ID_HEADER,
    pipeline::{CollectorConfig, EdgeCollector},
};
use historian_server::{
    api::{build_router, AppState},
    storage::{memory::InMemoryStore, MetadataStore, TimeSeriesStore},
};
use shared::{
    CollectorHealth, CollectorHeartbeat, CollectorStatus, DataType, IngestBatchRequest,
    IngestBatchResponse, InterpolationMode, QualityCode, Sample, SampleValue, Tag,
};
use tempfile::tempdir;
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

    let dir = tempdir().unwrap();
    let (driver, sample_in, _observed) = ScriptedDriver::new();
    let collector = EdgeCollector::new(
        CollectorConfig {
            collector_id: "collector-seam-1".into(),
            historian_url: base_url,
            config_poll_interval: Duration::from_secs(60),
            batch_max_size: 10,
            batch_flush_interval: Duration::from_millis(30),
            tag_prefix: None,
            buffer_path: dir.path().join("seam-1.db"),
            ..Default::default()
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

    let dir = tempdir().unwrap();
    let (driver, sample_in, observed_subs) = ScriptedDriver::new();
    let collector = EdgeCollector::new(
        CollectorConfig {
            collector_id: "collector-reload".into(),
            historian_url: base_url,
            config_poll_interval: Duration::from_millis(40),
            batch_max_size: 10,
            batch_flush_interval: Duration::from_millis(25),
            tag_prefix: None,
            buffer_path: dir.path().join("reload.db"),
            ..Default::default()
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

    let dir = tempdir().unwrap();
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
            buffer_path: dir.path().join("line-1.db"),
            ..Default::default()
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
            buffer_path: dir.path().join("line-2.db"),
            ..Default::default()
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

#[tokio::test]
async fn pipeline_retries_on_5xx_and_timeout_until_2xx_ack_with_zero_loss_and_oldest_first_replay() {
    #[derive(Clone)]
    struct ProgrammableReceiver {
        tags: Vec<Tag>,
        attempts: Arc<AtomicUsize>,
        accepted_samples: Arc<Mutex<Vec<Sample>>>,
    }

    let tag = make_tag("PlantA/Line1/Reactor1/Temp", 0.0, 0);
    let state = ProgrammableReceiver {
        tags: vec![tag.clone()],
        attempts: Arc::new(AtomicUsize::new(0)),
        accepted_samples: Arc::new(Mutex::new(Vec::new())),
    };

    let app = Router::new()
        .route(
            "/api/v1/tags",
            get(|State(st): State<ProgrammableReceiver>| async move { Json(st.tags) }),
        )
        .route(
            "/api/v1/ingest",
            post(
                |State(st): State<ProgrammableReceiver>,
                 Json(payload): Json<IngestBatchRequest>| async move {
                    let attempt = st.attempts.fetch_add(1, Ordering::SeqCst);
                    if attempt == 0 {
                        return (StatusCode::SERVICE_UNAVAILABLE, "simulated 503").into_response();
                    }
                    if attempt == 1 {
                        // Simulate slow response exceeding collector HTTP timeout.
                        tokio::time::sleep(Duration::from_millis(250)).await;
                        return (StatusCode::GATEWAY_TIMEOUT, "simulated timeout").into_response();
                    }
                    let count = payload.samples.len();
                    st.accepted_samples.lock().unwrap().extend(payload.samples);
                    (StatusCode::OK, Json(IngestBatchResponse { accepted: count })).into_response()
                },
            ),
        )
        .route(
            "/api/v1/collectors/heartbeat",
            post(|Json(hb): Json<CollectorHeartbeat>| async move {
                Json(CollectorHealth {
                    collector_id: hb.collector_id,
                    status: hb.status,
                    samples_per_sec: hb.samples_per_sec,
                    backlog_count: hb.backlog_count,
                    buffer_disk_bytes: hb.buffer_disk_bytes,
                    source_connected: hb.source_connected,
                    last_ack_at: hb.last_ack_at,
                    last_heartbeat_at: Utc::now(),
                    evicted_samples: hb.evicted_samples,
                })
            }),
        )
        .with_state(state.clone())
        .layer(RequestDecompressionLayer::new());

    let base_url = spawn_router(app).await;
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("retry-saf.db");

    let (driver, sample_in, _) = ScriptedDriver::new();
    let collector = EdgeCollector::new(
        CollectorConfig {
            collector_id: "collector-retry".into(),
            historian_url: base_url,
            config_poll_interval: Duration::from_secs(60),
            batch_max_size: 2,
            batch_flush_interval: Duration::from_millis(20),
            tag_prefix: None,
            buffer_path: db_path.clone(),
            buffer_max_bytes: 1024 * 1024,
            heartbeat_interval: Duration::from_millis(50),
            retry_initial_backoff: Duration::from_millis(20),
            retry_max_backoff: Duration::from_millis(80),
            request_timeout: Duration::from_millis(100),
        },
        Arc::new(driver),
    )
    .unwrap();

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let handle = tokio::spawn(async move { collector.run(shutdown_rx).await });

    tokio::time::sleep(Duration::from_millis(30)).await;

    let t0 = Utc.timestamp_opt(1_700_000_000, 0).unwrap();
    for i in 0..6 {
        sample_in
            .send(Sample {
                tag_id: tag.id.clone(),
                timestamp: t0 + chrono::Duration::seconds(i),
                value: SampleValue::Float(10.0 + i as f64),
                quality_code: QualityCode::Good,
                raw_status_code: None,
            })
            .await
            .unwrap();
    }

    // Wait until all 6 samples are acknowledged after transient 503 + timeout.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(4);
    loop {
        if state.accepted_samples.lock().unwrap().len() >= 6 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for Backlog replay; received {:?}",
            state.accepted_samples.lock().unwrap()
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let _ = shutdown_tx.send(true);
    handle.await.unwrap().unwrap();

    let received = state.accepted_samples.lock().unwrap().clone();
    assert_eq!(received.len(), 6, "zero Samples must be lost");
    let secs: Vec<i64> = received
        .iter()
        .map(|s| (s.timestamp - t0).num_seconds())
        .collect();
    assert_eq!(secs, vec![0, 1, 2, 3, 4, 5], "Backlog must replay oldest-first");

    // SQLite Backlog must be completely drained after 2xx ACKs.
    let buf = StoreAndForwardBuffer::open(&db_path, 1024 * 1024).unwrap();
    assert_eq!(buf.stats().unwrap().backlog_count, 0);
}

#[tokio::test]
async fn pipeline_survives_simulated_process_restart_and_drains_backlog_with_zero_duplicates() {
    let storage = Arc::new(InMemoryStore::new());
    let tag = make_tag("PlantA/Line1/Pump1/Flow", 0.0, 0);
    storage.upsert_tag(&tag).await.unwrap();

    let ingest_enabled = Arc::new(AtomicBool::new(false));
    let ingest_flag = ingest_enabled.clone();
    let storage_for_ingest = storage.clone();
    let storage_for_tags = storage.clone();

    let app = Router::new()
        .route(
            "/api/v1/tags",
            get(move || {
                let st = storage_for_tags.clone();
                async move { Json(st.list_tags().await.unwrap()) }
            }),
        )
        .route(
            "/api/v1/ingest",
            post(move |Json(payload): Json<IngestBatchRequest>| {
                let enabled = ingest_flag.clone();
                let st = storage_for_ingest.clone();
                async move {
                    if !enabled.load(Ordering::SeqCst) {
                        return (StatusCode::SERVICE_UNAVAILABLE, "server down").into_response();
                    }
                    let accepted = st.ingest_samples(&payload.samples).await.unwrap();
                    (StatusCode::OK, Json(IngestBatchResponse { accepted })).into_response()
                }
            }),
        )
        .route(
            "/api/v1/collectors/heartbeat",
            post(|Json(hb): Json<CollectorHeartbeat>| async move {
                Json(CollectorHealth {
                    collector_id: hb.collector_id,
                    status: hb.status,
                    samples_per_sec: hb.samples_per_sec,
                    backlog_count: hb.backlog_count,
                    buffer_disk_bytes: hb.buffer_disk_bytes,
                    source_connected: hb.source_connected,
                    last_ack_at: hb.last_ack_at,
                    last_heartbeat_at: Utc::now(),
                    evicted_samples: hb.evicted_samples,
                })
            }),
        )
        .layer(RequestDecompressionLayer::new());

    let base_url = spawn_router(app).await;
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("crash-restart.db");
    let t0 = Utc.timestamp_opt(1_700_000_000, 0).unwrap();

    // Run 1: Historian Server ingest is down -> Samples accumulate in SQLite on disk.
    {
        let (driver1, tx1, _) = ScriptedDriver::new();
        let c1 = EdgeCollector::new(
            CollectorConfig {
                collector_id: "collector-crash".into(),
                historian_url: base_url.clone(),
                config_poll_interval: Duration::from_secs(60),
                batch_max_size: 2,
                batch_flush_interval: Duration::from_millis(20),
                tag_prefix: None,
                buffer_path: db_path.clone(),
                buffer_max_bytes: 1024 * 1024,
                heartbeat_interval: Duration::from_millis(50),
                retry_initial_backoff: Duration::from_millis(25),
                retry_max_backoff: Duration::from_millis(100),
                request_timeout: Duration::from_secs(2),
            },
            Arc::new(driver1),
        )
        .unwrap();

        let (sh_tx, sh_rx) = watch::channel(false);
        let h1 = tokio::spawn(async move { c1.run(sh_rx).await });
        tokio::time::sleep(Duration::from_millis(30)).await;

        for i in 0..5 {
            tx1.send(Sample {
                tag_id: tag.id.clone(),
                timestamp: t0 + chrono::Duration::seconds(i),
                value: SampleValue::Float(50.0 + i as f64),
                quality_code: QualityCode::Good,
                raw_status_code: None,
            })
            .await
            .unwrap();
        }

        tokio::time::sleep(Duration::from_millis(80)).await;
        let _ = sh_tx.send(true);
        h1.await.unwrap().unwrap();
    }

    // Verify all 5 Samples survived process shutdown on disk in SQLite.
    {
        let buf = StoreAndForwardBuffer::open(&db_path, 1024 * 1024).unwrap();
        assert_eq!(buf.stats().unwrap().backlog_count, 5);
    }

    // Historian Server comes back online; start a fresh Edge Collector instance on the same DB.
    ingest_enabled.store(true, Ordering::SeqCst);
    {
        let (driver2, _tx2, _) = ScriptedDriver::new();
        let c2 = EdgeCollector::new(
            CollectorConfig {
                collector_id: "collector-crash".into(),
                historian_url: base_url,
                config_poll_interval: Duration::from_secs(60),
                batch_max_size: 2,
                batch_flush_interval: Duration::from_millis(20),
                tag_prefix: None,
                buffer_path: db_path.clone(),
                buffer_max_bytes: 1024 * 1024,
                heartbeat_interval: Duration::from_millis(50),
                retry_initial_backoff: Duration::from_millis(20),
                retry_max_backoff: Duration::from_millis(100),
                request_timeout: Duration::from_secs(2),
            },
            Arc::new(driver2),
        )
        .unwrap();

        let (sh_tx, sh_rx) = watch::channel(false);
        let h2 = tokio::spawn(async move { c2.run(sh_rx).await });

        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        loop {
            let stored = storage
                .query_raw_samples(&tag.id, t0, t0 + chrono::Duration::seconds(10))
                .await
                .unwrap();
            if stored.len() == 5 {
                break;
            }
            assert!(tokio::time::Instant::now() < deadline, "timed out draining Backlog after restart");
            tokio::time::sleep(Duration::from_millis(25)).await;
        }

        let _ = sh_tx.send(true);
        h2.await.unwrap().unwrap();
    }

    let stored = storage
        .query_raw_samples(&tag.id, t0, t0 + chrono::Duration::seconds(10))
        .await
        .unwrap();
    assert_eq!(stored.len(), 5);
    let secs: Vec<i64> = stored.iter().map(|s| (s.timestamp - t0).num_seconds()).collect();
    assert_eq!(secs, vec![0, 1, 2, 3, 4]);

    let buf = StoreAndForwardBuffer::open(&db_path, 1024 * 1024).unwrap();
    assert_eq!(buf.stats().unwrap().backlog_count, 0);
}

#[tokio::test]
async fn pipeline_enforces_disk_quota_during_outage_and_reports_collector_health_heartbeats() {
    let storage = Arc::new(InMemoryStore::new());
    let tag = make_tag("PlantA/Line1/Quota/Temp", 0.0, 0);
    storage.upsert_tag(&tag).await.unwrap();

    let ingest_enabled = Arc::new(AtomicBool::new(false));
    let ingest_flag = ingest_enabled.clone();
    let storage_for_ingest = storage.clone();
    let storage_for_tags = storage.clone();
    let storage_for_hb = storage.clone();

    let app = Router::new()
        .route(
            "/api/v1/tags",
            get(move || {
                let st = storage_for_tags.clone();
                async move { Json(st.list_tags().await.unwrap()) }
            }),
        )
        .route(
            "/api/v1/ingest",
            post(move |Json(payload): Json<IngestBatchRequest>| {
                let enabled = ingest_flag.clone();
                let st = storage_for_ingest.clone();
                async move {
                    if !enabled.load(Ordering::SeqCst) {
                        return (StatusCode::SERVICE_UNAVAILABLE, "ingest offline").into_response();
                    }
                    let accepted = st.ingest_samples(&payload.samples).await.unwrap();
                    (StatusCode::OK, Json(IngestBatchResponse { accepted })).into_response()
                }
            }),
        )
        .route(
            "/api/v1/collectors/heartbeat",
            post(move |Json(hb): Json<CollectorHeartbeat>| {
                let st = storage_for_hb.clone();
                async move {
                    let health = CollectorHealth {
                        collector_id: hb.collector_id,
                        status: hb.status,
                        samples_per_sec: hb.samples_per_sec,
                        backlog_count: hb.backlog_count,
                        buffer_disk_bytes: hb.buffer_disk_bytes,
                        source_connected: hb.source_connected,
                        last_ack_at: hb.last_ack_at,
                        last_heartbeat_at: Utc::now(),
                        evicted_samples: hb.evicted_samples,
                    };
                    Json(st.upsert_collector_health(&health).await.unwrap())
                }
            }),
        )
        .layer(RequestDecompressionLayer::new());

    let base_url = spawn_router(app).await;
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("quota-pipeline.db");
    let t0 = Utc.timestamp_opt(1_700_000_000, 0).unwrap();

    let (driver, tx, _) = ScriptedDriver::new();
    let collector = EdgeCollector::new(
        CollectorConfig {
            collector_id: "collector-quota".into(),
            historian_url: base_url,
            config_poll_interval: Duration::from_secs(60),
            batch_max_size: 4,
            batch_flush_interval: Duration::from_millis(20),
            tag_prefix: None,
            buffer_path: db_path.clone(),
            buffer_max_bytes: 1024, // Tiny cap to force oldest-first eviction
            heartbeat_interval: Duration::from_millis(40),
            retry_initial_backoff: Duration::from_millis(25),
            retry_max_backoff: Duration::from_millis(80),
            request_timeout: Duration::from_secs(2),
        },
        Arc::new(driver),
    )
    .unwrap();

    let (sh_tx, sh_rx) = watch::channel(false);
    let handle = tokio::spawn(async move { collector.run(sh_rx).await });
    tokio::time::sleep(Duration::from_millis(30)).await;

    for i in 0..25 {
        tx.send(Sample {
            tag_id: tag.id.clone(),
            timestamp: t0 + chrono::Duration::seconds(i),
            value: SampleValue::Float(i as f64),
            quality_code: QualityCode::Good,
            raw_status_code: None,
        })
        .await
        .unwrap();
    }

    // Wait for heartbeats to report eviction + Backlog while ingest is down.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let collectors = storage.list_collector_health().await.unwrap();
        if let Some(c) = collectors.iter().find(|c| c.collector_id == "collector-quota") {
            if c.evicted_samples > 0 && c.backlog_count > 0 && c.backlog_count < 25 {
                break;
            }
        }
        assert!(tokio::time::Instant::now() < deadline, "timed out waiting for quota eviction heartbeat");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    // Restore ingest and wait for Backlog to drain and status to become Online with last_ack_at.
    ingest_enabled.store(true, Ordering::SeqCst);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let collectors = storage.list_collector_health().await.unwrap();
        if let Some(c) = collectors.iter().find(|c| c.collector_id == "collector-quota") {
            if c.backlog_count == 0 && c.status == CollectorStatus::Online && c.last_ack_at.is_some() {
                assert!(c.source_connected);
                assert!(c.evicted_samples > 0);
                break;
            }
        }
        assert!(tokio::time::Instant::now() < deadline, "timed out waiting for Online heartbeat after Backlog drain");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let _ = sh_tx.send(true);
    handle.await.unwrap().unwrap();
}

#[tokio::test]
async fn pipeline_emits_timer_heartbeat_samples_when_source_stays_completely_silent() {
    let storage = Arc::new(InMemoryStore::new());
    let tag = make_tag("PlantA/Line1/Reactor1/SteadyTemp", 10.0, 120);
    storage.upsert_tag(&tag).await.unwrap();

    let base_url = spawn_router(build_router(
        AppState {
            ts_store: storage.clone(),
            metadata_store: storage.clone(),
        },
        None,
    ))
    .await;

    let dir = tempdir().unwrap();
    let (driver, sample_in, _observed) = ScriptedDriver::new();
    let collector = EdgeCollector::new(
        CollectorConfig {
            collector_id: "collector-steady-hb".into(),
            historian_url: base_url,
            config_poll_interval: Duration::from_secs(60),
            batch_max_size: 10,
            batch_flush_interval: Duration::from_millis(20),
            tag_prefix: None,
            buffer_path: dir.path().join("steady-hb.db"),
            ..Default::default()
        },
        Arc::new(driver),
    )
    .unwrap();

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let handle = tokio::spawn(async move { collector.run(shutdown_rx).await });
    tokio::time::sleep(Duration::from_millis(40)).await;

    let t0 = Utc::now();
    // Send a single baseline Sample and then zero additional Samples from the driver.
    sample_in
        .send(Sample {
            tag_id: tag.id.clone(),
            timestamp: t0,
            value: SampleValue::Float(75.5),
            quality_code: QualityCode::Good,
            raw_status_code: Some(0),
        })
        .await
        .unwrap();

    // Wait for timer-driven Heartbeat Interval (120ms) to fire at least once while source is silent.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let stored = storage
            .query_raw_samples(
                &tag.id,
                t0 - chrono::Duration::seconds(1),
                Utc::now() + chrono::Duration::seconds(5),
            )
            .await
            .unwrap();
        if stored.len() >= 2 {
            assert_eq!(stored[0].value, SampleValue::Float(75.5));
            assert_eq!(stored[1].value, SampleValue::Float(75.5));
            assert!(
                stored[1].timestamp >= stored[0].timestamp + chrono::Duration::milliseconds(100),
                "expected timer heartbeat timestamp > baseline, got {:?} vs {:?}",
                stored[0].timestamp,
                stored[1].timestamp
            );
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for timer-driven Heartbeat Interval Sample; stored={stored:?}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let _ = shutdown_tx.send(true);
    handle.await.unwrap().unwrap();
}

#[tokio::test]
async fn pipeline_starts_collecting_from_sqlite_cached_tags_when_historian_server_is_down_at_boot() {
    let storage = Arc::new(InMemoryStore::new());
    let tag = make_tag("PlantA/Line1/Reactor1/CachedBootTemp", 0.5, 60_000);
    storage.upsert_tag(&tag).await.unwrap();

    let server_online = Arc::new(AtomicBool::new(false));
    let flag_tags = server_online.clone();
    let flag_ingest = server_online.clone();
    let st_tags = storage.clone();
    let st_ingest = storage.clone();

    let app = Router::new()
        .route(
            "/api/v1/tags",
            get(move || {
                let online = flag_tags.clone();
                let st = st_tags.clone();
                async move {
                    if !online.load(Ordering::SeqCst) {
                        return (StatusCode::SERVICE_UNAVAILABLE, "server offline").into_response();
                    }
                    (StatusCode::OK, Json(st.list_tags().await.unwrap())).into_response()
                }
            }),
        )
        .route(
            "/api/v1/ingest",
            post(move |Json(payload): Json<IngestBatchRequest>| {
                let online = flag_ingest.clone();
                let st = st_ingest.clone();
                async move {
                    if !online.load(Ordering::SeqCst) {
                        return (StatusCode::SERVICE_UNAVAILABLE, "server offline").into_response();
                    }
                    let accepted = st.ingest_samples(&payload.samples).await.unwrap();
                    (StatusCode::OK, Json(IngestBatchResponse { accepted })).into_response()
                }
            }),
        )
        .layer(RequestDecompressionLayer::new());

    let base_url = spawn_router(app).await;
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("cached-boot.db");

    // Pre-populate the SQLite cached_tags table from a previous run.
    {
        let buf = StoreAndForwardBuffer::open(&db_path, 1024 * 1024).unwrap();
        buf.save_cached_tags(std::slice::from_ref(&tag)).unwrap();
    }

    // Boot EdgeCollector while Historian Server is completely offline (fetch_tags returns 503).
    let (driver, sample_in, observed_subs) = ScriptedDriver::new();
    let collector = EdgeCollector::new(
        CollectorConfig {
            collector_id: "collector-cached-boot".into(),
            historian_url: base_url,
            config_poll_interval: Duration::from_millis(50),
            batch_max_size: 10,
            batch_flush_interval: Duration::from_millis(20),
            tag_prefix: None,
            buffer_path: db_path.clone(),
            retry_initial_backoff: Duration::from_millis(25),
            retry_max_backoff: Duration::from_millis(100),
            ..Default::default()
        },
        Arc::new(driver),
    )
    .unwrap();

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let handle = tokio::spawn(async move { collector.run(shutdown_rx).await });
    tokio::time::sleep(Duration::from_millis(40)).await;

    // Driver must immediately receive the cached Tag subscription despite Historian Server being down!
    {
        let subs = observed_subs.lock().unwrap();
        assert!(!subs.is_empty());
        assert_eq!(subs[0].len(), 1);
        assert_eq!(subs[0][0].tag_id, tag.id);
    }

    let t0 = Utc.timestamp_opt(1_700_000_000, 0).unwrap();
    // Send 3 Samples while Historian Server is still down (t=0 baseline 70.0, t=1 70.2 suppressed by 0.5 deadband, t=2 71.0 forwarded).
    for (secs, val) in [(0, 70.0), (1, 70.2), (2, 71.0)] {
        sample_in
            .send(Sample {
                tag_id: tag.id.clone(),
                timestamp: t0 + chrono::Duration::seconds(secs),
                value: SampleValue::Float(val),
                quality_code: QualityCode::Good,
                raw_status_code: None,
            })
            .await
            .unwrap();
    }

    tokio::time::sleep(Duration::from_millis(60)).await;

    // Now bring Historian Server online and verify the 2 forwarded Samples drain cleanly.
    server_online.store(true, Ordering::SeqCst);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let stored = storage
            .query_raw_samples(&tag.id, t0, t0 + chrono::Duration::seconds(10))
            .await
            .unwrap();
        if stored.len() == 2 {
            assert_eq!(stored[0].value, SampleValue::Float(70.0));
            assert_eq!(stored[1].value, SampleValue::Float(71.0));
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for cached-boot Backlog to drain; stored={stored:?}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let _ = shutdown_tx.send(true);
    handle.await.unwrap().unwrap();
}

#[tokio::test]
async fn pipeline_retains_and_retries_persist_batch_when_sqlite_enqueue_fails_transiently() {
    let storage = Arc::new(InMemoryStore::new());
    let tag = make_tag("PlantA/Line1/Reactor1/TransientSqliteTemp", 0.0, 0);
    storage.upsert_tag(&tag).await.unwrap();

    let base_url = spawn_router(build_router(
        AppState {
            ts_store: storage.clone(),
            metadata_store: storage.clone(),
        },
        None,
    ))
    .await;

    let dir = tempdir().unwrap();
    let db_path = dir.path().join("transient-sqlite-err.db");

    // Initialize the buffer schema and install a temporary SQLite trigger that forces the first INSERT to fail.
    {
        let _buf = StoreAndForwardBuffer::open(&db_path, 1024 * 1024).unwrap();
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        conn.execute_batch(
            "CREATE TRIGGER fail_insert BEFORE INSERT ON buffered_samples \
             BEGIN SELECT RAISE(ABORT, 'simulated transient disk error'); END;",
        )
        .unwrap();
    }

    let (driver, sample_in, _observed) = ScriptedDriver::new();
    let collector = EdgeCollector::new(
        CollectorConfig {
            collector_id: "collector-sqlite-retry".into(),
            historian_url: base_url,
            config_poll_interval: Duration::from_secs(60),
            batch_max_size: 10,
            batch_flush_interval: Duration::from_millis(20),
            tag_prefix: None,
            buffer_path: db_path.clone(),
            ..Default::default()
        },
        Arc::new(driver),
    )
    .unwrap();

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let handle = tokio::spawn(async move { collector.run(shutdown_rx).await });
    tokio::time::sleep(Duration::from_millis(40)).await;

    let t0 = Utc.timestamp_opt(1_700_000_000, 0).unwrap();
    // Send a single Sample while `fail_insert` trigger is active -> first buffer.enqueue fails!
    sample_in
        .send(Sample {
            tag_id: tag.id.clone(),
            timestamp: t0,
            value: SampleValue::Float(88.8),
            quality_code: QualityCode::Good,
            raw_status_code: None,
        })
        .await
        .unwrap();

    // Give the pipeline time to hit the first failed enqueue attempt.
    tokio::time::sleep(Duration::from_millis(40)).await;

    // Now drop the fault trigger so the next retry succeeds without any new Sample arriving.
    {
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        conn.execute_batch("DROP TRIGGER fail_insert;").unwrap();
    }

    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let stored = storage
            .query_raw_samples(&tag.id, t0, t0 + chrono::Duration::seconds(5))
            .await
            .unwrap();
        if stored.len() == 1 {
            assert_eq!(stored[0].value, SampleValue::Float(88.8));
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "Sample was lost after transient buffer.enqueue failure; stored={stored:?}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let _ = shutdown_tx.send(true);
    handle.await.unwrap().unwrap();
}
