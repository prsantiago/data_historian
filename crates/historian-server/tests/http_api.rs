use std::sync::Arc;

use axum::{
    body::Body,
    http::{Request, StatusCode},
};
use chrono::{Duration, TimeZone, Utc};
use historian_server::{
    api::{build_router, AppState},
    storage::memory::InMemoryStore,
};
use shared::{
    DataType, IngestBatchRequest, IngestBatchResponse, InterpolationMode, QualityCode, Sample,
    SampleValue, SeriesQueryResponse, Tag,
};
use tower::ServiceExt;

fn test_app() -> axum::Router {
    let store = Arc::new(InMemoryStore::new());
    let state = AppState {
        ts_store: store.clone(),
        metadata_store: store,
    };
    build_router(state, None)
}

#[tokio::test]
async fn ingest_and_query_single_tag_deduplicates_and_orders_chronologically() {
    let app = test_app();
    let t0 = Utc.with_ymd_and_hms(2026, 2, 1, 8, 0, 0).unwrap();
    let t1 = t0 + Duration::seconds(1);
    let t2 = t0 + Duration::seconds(2);

    // First batch (out of order)
    let req_body = IngestBatchRequest {
        samples: vec![
            Sample {
                tag_id: "reactor-temp".to_string(),
                timestamp: t2,
                value: SampleValue::Float(75.5),
                quality_code: QualityCode::Good,
                raw_status_code: None,
            },
            Sample {
                tag_id: "reactor-temp".to_string(),
                timestamp: t0,
                value: SampleValue::Float(72.0),
                quality_code: QualityCode::Good,
                raw_status_code: None,
            },
        ],
    };

    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/v1/ingest")
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_vec(&req_body).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let body_bytes = axum::body::to_bytes(res.into_body(), usize::MAX)
        .await
        .unwrap();
    let ingest_resp: IngestBatchResponse = serde_json::from_slice(&body_bytes).unwrap();
    assert_eq!(ingest_resp.accepted, 2);

    // Second batch with duplicate (reactor-temp, t0) and new t1
    let retry_body = IngestBatchRequest {
        samples: vec![
            Sample {
                tag_id: "reactor-temp".to_string(),
                timestamp: t0,
                value: SampleValue::Float(72.0),
                quality_code: QualityCode::Good,
                raw_status_code: None,
            },
            Sample {
                tag_id: "reactor-temp".to_string(),
                timestamp: t1,
                value: SampleValue::Float(73.8),
                quality_code: QualityCode::Good,
                raw_status_code: None,
            },
        ],
    };

    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/v1/ingest")
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_vec(&retry_body).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);

    // Query series over [t0, t2]
    let uri = format!(
        "/api/v1/query/series?tag_ids=reactor-temp&start={}&end={}",
        t0.to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
        t2.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
    );
    let res = app
        .clone()
        .oneshot(Request::builder().uri(&uri).body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);

    let body_bytes = axum::body::to_bytes(res.into_body(), usize::MAX)
        .await
        .unwrap();
    let series_resp: SeriesQueryResponse = serde_json::from_slice(&body_bytes).unwrap();
    assert_eq!(series_resp.series.len(), 1);
    assert_eq!(series_resp.series[0].tag_id, "reactor-temp");
    let samples = &series_resp.series[0].samples;
    assert_eq!(samples.len(), 3);
    assert_eq!(samples[0].timestamp, t0);
    assert_eq!(samples[1].timestamp, t1);
    assert_eq!(samples[2].timestamp, t2);
    assert_eq!(samples[1].value, SampleValue::Float(73.8));
}

#[tokio::test]
async fn create_and_list_tags_via_http_api() {
    let app = test_app();
    let tag = Tag {
        id: "reactor-temp".to_string(),
        name: "Reactor Temperature".to_string(),
        asset_path: "Plant1/Area1/Reactor/Temperature".to_string(),
        engineering_unit: "°C".to_string(),
        data_type: DataType::Float,
        interpolation_mode: InterpolationMode::Linear,
        deadband: 0.1,
        heartbeat_interval_ms: 5_000,
        source_address: "ns=2;s=Reactor.Temp".to_string(),
    };

    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/v1/tags")
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_vec(&tag).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);

    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/tags")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);

    let body_bytes = axum::body::to_bytes(res.into_body(), usize::MAX)
        .await
        .unwrap();
    let tags: Vec<Tag> = serde_json::from_slice(&body_bytes).unwrap();
    assert_eq!(tags, vec![tag]);
}

#[tokio::test]
async fn query_series_rejects_empty_tag_ids_or_invalid_window() {
    let app = test_app();
    let t0 = Utc.with_ymd_and_hms(2026, 2, 1, 8, 0, 0).unwrap();
    let t1 = t0 + Duration::seconds(10);

    // Missing tag_ids
    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!(
                    "/api/v1/query/series?tag_ids=&start={}&end={}",
                    t0.to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
                    t1.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);

    // Inverted window (start > end)
    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!(
                    "/api/v1/query/series?tag_ids=reactor-temp&start={}&end={}",
                    t1.to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
                    t0.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn serves_web_dist_with_spa_fallback_when_present() {
    let temp_dir = std::env::temp_dir().join(format!(
        "historian-web-dist-test-{}",
        Utc::now().timestamp_nanos_opt().unwrap_or_default()
    ));
    std::fs::create_dir_all(&temp_dir).unwrap();
    std::fs::write(
        temp_dir.join("index.html"),
        "<!doctype html><html><body>Trend Workspace</body></html>",
    )
    .unwrap();

    let store = Arc::new(InMemoryStore::new());
    let state = AppState {
        ts_store: store.clone(),
        metadata_store: store,
    };
    let app = build_router(state, Some(temp_dir.clone()));

    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/trends/reactor-temp")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let body = String::from_utf8(
        axum::body::to_bytes(res.into_body(), usize::MAX)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert!(body.contains("Trend Workspace"));

    let health_res = app
        .oneshot(
            Request::builder()
                .uri("/api/v1/health")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(health_res.status(), StatusCode::OK);

    let _ = std::fs::remove_dir_all(&temp_dir);
}
