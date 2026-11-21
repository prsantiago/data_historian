use std::sync::{Arc, Mutex};

use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    routing::post,
    Json, Router,
};
use chrono::{TimeZone, Utc};
use edge_collector::http_client::{HistorianHttpClient, HttpClientError, COLLECTOR_ID_HEADER};
use historian_server::{
    api::{build_router, AppState},
    storage::{memory::InMemoryStore, MetadataStore, TimeSeriesStore},
};
use shared::{
    DataType, IngestBatchRequest, IngestBatchResponse, InterpolationMode, QualityCode, Sample,
    SampleValue, Tag,
};
use tokio::net::TcpListener;
use tower_http::decompression::RequestDecompressionLayer;

#[derive(Default)]
struct CapturedRequest {
    collector_id: Option<String>,
    samples: Vec<Sample>,
}

async fn spawn_router(router: Router) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    format!("http://{addr}")
}

#[tokio::test]
async fn upload_batch_sends_gzip_compressed_json_with_collector_identity_header() {
    let captured: Arc<Mutex<Vec<CapturedRequest>>> = Arc::new(Mutex::new(Vec::new()));

    let app = Router::new()
        .route(
            "/api/v1/ingest",
            post(
                |State(cap): State<Arc<Mutex<Vec<CapturedRequest>>>>,
                 headers: HeaderMap,
                 Json(payload): Json<IngestBatchRequest>| async move {
                    let collector_id = headers
                        .get(COLLECTOR_ID_HEADER)
                        .and_then(|v| v.to_str().ok())
                        .map(str::to_owned);
                    let accepted = payload.samples.len();
                    cap.lock().unwrap().push(CapturedRequest {
                        collector_id,
                        samples: payload.samples,
                    });
                    Json(IngestBatchResponse { accepted })
                },
            ),
        )
        .with_state(captured.clone())
        .layer(RequestDecompressionLayer::new());

    let base_url = spawn_router(app).await;
    let client = HistorianHttpClient::new(&base_url, "collector-plant-a").unwrap();

    let samples = vec![Sample {
        tag_id: "PlantA/Line1/Reactor1/Temperature".into(),
        timestamp: Utc.timestamp_opt(1_700_000_000, 0).unwrap(),
        value: SampleValue::Float(74.5),
        quality_code: QualityCode::Good,
        raw_status_code: Some(0),
    }];

    let resp = client.upload_batch(&samples).await.unwrap();
    assert_eq!(resp.accepted, 1);

    let reqs = captured.lock().unwrap();
    assert_eq!(reqs.len(), 1);
    assert_eq!(reqs[0].collector_id.as_deref(), Some("collector-plant-a"));
    // RequestDecompressionLayer strips Content-Encoding after decompressing, or if we check
    // decompression succeeded with valid gzip payload, we also verify raw wire encoding below.
    assert_eq!(reqs[0].samples, samples);
}

#[tokio::test]
async fn upload_batch_wire_payload_is_valid_gzip_and_sets_content_encoding_header() {
    let raw_encoding: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let raw_body: Arc<Mutex<Vec<u8>>> = Arc::new(Mutex::new(Vec::new()));

    let enc_clone = raw_encoding.clone();
    let body_clone = raw_body.clone();
    let app = Router::new().route(
        "/api/v1/ingest",
        post(move |headers: HeaderMap, body: axum::body::Bytes| {
            let enc_clone = enc_clone.clone();
            let body_clone = body_clone.clone();
            async move {
                *enc_clone.lock().unwrap() = headers
                    .get("content-encoding")
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_owned);
                *body_clone.lock().unwrap() = body.to_vec();
                Json(IngestBatchResponse { accepted: 1 })
            }
        }),
    );

    let base_url = spawn_router(app).await;
    let client = HistorianHttpClient::new(&base_url, "collector-gzip-check").unwrap();

    let samples = vec![Sample {
        tag_id: "tag-1".into(),
        timestamp: Utc.timestamp_opt(1_700_000_010, 0).unwrap(),
        value: SampleValue::Integer(42),
        quality_code: QualityCode::Good,
        raw_status_code: None,
    }];
    client.upload_batch(&samples).await.unwrap();

    assert_eq!(raw_encoding.lock().unwrap().as_deref(), Some("gzip"));
    // Gzip magic bytes are 0x1f 0x8b
    let bytes = raw_body.lock().unwrap();
    assert!(bytes.len() >= 2 && bytes[0] == 0x1f && bytes[1] == 0x8b);
}

#[tokio::test]
async fn fetch_tags_and_idempotent_ingest_work_against_real_historian_server() {
    let storage = Arc::new(InMemoryStore::new());
    let tag = Tag {
        id: "PlantA/Line1/Reactor1/Temperature".into(),
        name: "Reactor Temperature".into(),
        asset_id: None,
        asset_path: "PlantA/Line1/Reactor1/Temperature".into(),
        engineering_unit: "°C".into(),
        data_type: DataType::Float,
        interpolation_mode: InterpolationMode::Linear,
        deadband: 0.2,
        heartbeat_interval_ms: 10_000,
        source_address: "ns=2;s=PlantA/Line1/Reactor1/Temperature".into(),
    };
    storage.upsert_tag(&tag).await.unwrap();

    let router = build_router(
        AppState {
            ts_store: storage.clone(),
            metadata_store: storage.clone(),
        },
        None,
    );
    let base_url = spawn_router(router).await;
    let client = HistorianHttpClient::new(&base_url, "collector-1").unwrap();

    // Fetch tags
    let fetched = client.fetch_tags().await.unwrap();
    assert_eq!(fetched, vec![tag.clone()]);

    // Upload the exact same batch twice -> idempotent deduplication in Historian Server
    let t0 = Utc.timestamp_opt(1_700_000_000, 0).unwrap();
    let batch = vec![
        Sample {
            tag_id: tag.id.clone(),
            timestamp: t0,
            value: SampleValue::Float(75.0),
            quality_code: QualityCode::Good,
            raw_status_code: Some(0),
        },
        Sample {
            tag_id: tag.id.clone(),
            timestamp: t0 + chrono::Duration::seconds(1),
            value: SampleValue::Float(76.0),
            quality_code: QualityCode::Good,
            raw_status_code: Some(0),
        },
    ];

    let r1 = client.upload_batch(&batch).await.unwrap();
    let r2 = client.upload_batch(&batch).await.unwrap();
    assert_eq!(r1.accepted, 2);
    assert_eq!(r2.accepted, 2);

    let stored = storage
        .query_raw_samples(&tag.id, t0, t0 + chrono::Duration::seconds(10))
        .await
        .unwrap();
    assert_eq!(stored.len(), 2, "duplicate upload must remain idempotent");
}

#[tokio::test]
async fn upload_batch_surfaces_server_error_status() {
    let app = Router::new().route(
        "/api/v1/ingest",
        post(|| async { (StatusCode::SERVICE_UNAVAILABLE, "overloaded") }),
    );
    let base_url = spawn_router(app).await;
    let client = HistorianHttpClient::new(&base_url, "collector-err").unwrap();

    let err = client
        .upload_batch(&[Sample {
            tag_id: "t".into(),
            timestamp: Utc::now(),
            value: SampleValue::Float(1.0),
            quality_code: QualityCode::Good,
            raw_status_code: None,
        }])
        .await
        .unwrap_err();

    assert!(
        matches!(err, HttpClientError::HttpStatus { status: 503, .. }),
        "expected HttpStatus 503, got {err:?}"
    );
}
