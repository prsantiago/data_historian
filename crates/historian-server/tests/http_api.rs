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
    Asset, AssetTreeResponse, DataType, IngestBatchRequest, IngestBatchResponse, InterpolationMode,
    QualityCode, Sample, SampleValue, SeriesQueryResponse, Tag, TagWithLatest,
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
        asset_id: None,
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

#[tokio::test]
async fn asset_crud_and_tree_integrity_via_http_api() {
    let app = test_app();

    let site = Asset {
        id: "site-1".to_string(),
        name: "Austin Plant".to_string(),
        parent_id: None,
        asset_path: "AustinPlant".to_string(),
    };
    let area = Asset {
        id: "area-1".to_string(),
        name: "Bottling".to_string(),
        parent_id: Some("site-1".to_string()),
        asset_path: "AustinPlant/Bottling".to_string(),
    };
    let machine = Asset {
        id: "machine-1".to_string(),
        name: "Pump 4".to_string(),
        parent_id: Some("area-1".to_string()),
        asset_path: "AustinPlant/Bottling/Pump4".to_string(),
    };

    for asset in [&site, &area, &machine] {
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/assets")
                    .header("content-type", "application/json")
                    .body(Body::from(serde_json::to_vec(asset).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::CREATED);
    }

    // Duplicate Asset Path rejected with 409 Conflict
    let dup = Asset {
        id: "area-dup".to_string(),
        name: "Bottling Dup".to_string(),
        parent_id: Some("site-1".to_string()),
        asset_path: "AustinPlant/Bottling".to_string(),
    };
    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/v1/assets")
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_vec(&dup).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::CONFLICT);

    // Cycle update rejected with 400 Bad Request
    let mut cyclic_site = site.clone();
    cyclic_site.parent_id = Some("machine-1".to_string());
    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri("/api/v1/assets/site-1")
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_vec(&cyclic_site).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);

    // Attach a Tag to machine-1 and ingest a Sample
    let tag = Tag {
        id: "pump4-flow".to_string(),
        name: "Discharge Flow".to_string(),
        asset_id: Some("machine-1".to_string()),
        asset_path: "AustinPlant/Bottling/Pump4/Flow".to_string(),
        engineering_unit: "L/min".to_string(),
        data_type: DataType::Float,
        interpolation_mode: InterpolationMode::Linear,
        deadband: 0.5,
        heartbeat_interval_ms: 10_000,
        source_address: "ns=2;s=Pump4.Flow".to_string(),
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

    let t0 = Utc.with_ymd_and_hms(2026, 2, 1, 10, 0, 0).unwrap();
    let t1 = t0 + Duration::seconds(5);
    let ingest = IngestBatchRequest {
        samples: vec![
            Sample {
                tag_id: "pump4-flow".to_string(),
                timestamp: t0,
                value: SampleValue::Float(120.0),
                quality_code: QualityCode::Good,
                raw_status_code: None,
            },
            Sample {
                tag_id: "pump4-flow".to_string(),
                timestamp: t1,
                value: SampleValue::Float(135.4),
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
                .body(Body::from(serde_json::to_vec(&ingest).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);

    // Fetch hierarchical Asset tree with latest Samples
    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/assets/tree")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let body = axum::body::to_bytes(res.into_body(), usize::MAX)
        .await
        .unwrap();
    let tree: AssetTreeResponse = serde_json::from_slice(&body).unwrap();
    assert_eq!(tree.assets.len(), 1);
    assert_eq!(tree.assets[0].asset.id, "site-1");
    assert_eq!(tree.assets[0].children.len(), 1);
    assert_eq!(tree.assets[0].children[0].asset.id, "area-1");
    let machine_node = &tree.assets[0].children[0].children[0];
    assert_eq!(machine_node.asset.id, "machine-1");
    assert_eq!(machine_node.tags.len(), 1);
    assert_eq!(machine_node.tags[0].tag.id, "pump4-flow");
    assert_eq!(
        machine_node.tags[0].latest_sample.as_ref().unwrap().value,
        SampleValue::Float(135.4)
    );

    // Deleting an Asset with children returns 409 Conflict
    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("DELETE")
                .uri("/api/v1/assets/area-1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::CONFLICT);

    // Deleting a leaf Asset returns 204 No Content
    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("DELETE")
                .uri("/api/v1/assets/machine-1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::NO_CONTENT);
}

#[tokio::test]
async fn tag_crud_and_duplicate_asset_path_rejection_via_http_api() {
    let app = test_app();

    let tag = Tag {
        id: "valve-state".to_string(),
        name: "Inlet Valve".to_string(),
        asset_id: None,
        asset_path: "Plant1/Area2/Valve1/State".to_string(),
        engineering_unit: "".to_string(),
        data_type: DataType::Boolean,
        interpolation_mode: InterpolationMode::Step,
        deadband: 0.0,
        heartbeat_interval_ms: 30_000,
        source_address: "ns=2;s=Valve1.Open".to_string(),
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

    // Duplicate Tag asset_path for another Tag ID returns 409 Conflict
    let dup = Tag {
        id: "valve-state-2".to_string(),
        ..tag.clone()
    };
    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/v1/tags")
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_vec(&dup).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::CONFLICT);

    // Update Tag via PUT /api/v1/tags/{id}
    let mut updated = tag.clone();
    updated.name = "Main Inlet Valve".to_string();
    updated.heartbeat_interval_ms = 15_000;
    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri("/api/v1/tags/valve-state")
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_vec(&updated).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);

    // GET /api/v1/tags/{id} returns updated Tag
    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/tags/valve-state")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let body = axum::body::to_bytes(res.into_body(), usize::MAX)
        .await
        .unwrap();
    let fetched: TagWithLatest = serde_json::from_slice(&body).unwrap();
    assert_eq!(fetched.tag, updated);
    assert_eq!(fetched.latest_sample, None);

    // DELETE /api/v1/tags/{id}
    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("DELETE")
                .uri("/api/v1/tags/valve-state")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::NO_CONTENT);

    // GET after delete returns 404
    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/tags/valve-state")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn mixed_type_samples_round_trip_via_http_api() {
    let app = test_app();
    let t0 = Utc.with_ymd_and_hms(2026, 2, 1, 12, 0, 0).unwrap();

    let samples = vec![
        Sample {
            tag_id: "tag-float".to_string(),
            timestamp: t0,
            value: SampleValue::Float(98.625),
            quality_code: QualityCode::Good,
            raw_status_code: Some(0),
        },
        Sample {
            tag_id: "tag-int".to_string(),
            timestamp: t0,
            value: SampleValue::Integer(4200),
            quality_code: QualityCode::Good,
            raw_status_code: None,
        },
        Sample {
            tag_id: "tag-bool".to_string(),
            timestamp: t0,
            value: SampleValue::Boolean(true),
            quality_code: QualityCode::Uncertain,
            raw_status_code: Some(0x4000_0000),
        },
        Sample {
            tag_id: "tag-str".to_string(),
            timestamp: t0,
            value: SampleValue::String("STERILIZING".to_string()),
            quality_code: QualityCode::Good,
            raw_status_code: None,
        },
    ];

    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/v1/ingest")
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::to_vec(&IngestBatchRequest {
                        samples: samples.clone(),
                    })
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);

    let uri = format!(
        "/api/v1/query/series?tag_ids=tag-float,tag-int,tag-bool,tag-str&start={}&end={}",
        t0.to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
        t0.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
    );
    let res = app
        .clone()
        .oneshot(Request::builder().uri(&uri).body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);

    let body = axum::body::to_bytes(res.into_body(), usize::MAX)
        .await
        .unwrap();
    let queried: SeriesQueryResponse = serde_json::from_slice(&body).unwrap();
    assert_eq!(queried.series.len(), 4);
    assert_eq!(queried.series[0].samples, vec![samples[0].clone()]);
    assert_eq!(queried.series[1].samples, vec![samples[1].clone()]);
    assert_eq!(queried.series[2].samples, vec![samples[2].clone()]);
    assert_eq!(queried.series[3].samples, vec![samples[3].clone()]);
}
