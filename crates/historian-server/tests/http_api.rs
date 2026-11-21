use std::sync::Arc;

use axum::{
    body::Body,
    http::{Request, StatusCode},
};
use chrono::{Duration, TimeZone, Utc};
use historian_server::{
    api::{build_router, build_router_with_collector_timeout, AppState},
    storage::memory::InMemoryStore,
};
use shared::{
    Asset, AssetTreeResponse, CollectorHealth, CollectorHeartbeat, CollectorStatus, DataType,
    IngestBatchRequest, IngestBatchResponse, InterpolationMode, QualityCode, Sample, SampleValue,
    SeriesQueryResponse, Tag, TagWithLatest,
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

#[tokio::test]
async fn query_series_excludes_bad_samples_from_summary_and_returns_quality_spans() {
    let app = test_app();
    let t0 = Utc.with_ymd_and_hms(2026, 2, 1, 14, 0, 0).unwrap();
    let t = |sec: i64| t0 + Duration::seconds(sec);

    // Mixed quality sequence on "boiler-temp":
    // t+0: Good 50.0
    // t+1: Uncertain 55.0
    // t+2: Bad -9999.0   (must NOT pull min down!)
    // t+3: Bad 99999.0   (must NOT pull max up!)
    // t+4: Good 52.0
    // t+5: Uncertain 58.0
    // t+6: Uncertain 60.0
    // t+7: Bad 0.0       (single-sample Bad gap at the end)
    //
    // All-Bad sequence on "broken-sensor":
    // t+0: Bad -1.0
    // t+2: Bad -2.0
    let batch = IngestBatchRequest {
        samples: vec![
            Sample {
                tag_id: "boiler-temp".to_string(),
                timestamp: t(0),
                value: SampleValue::Float(50.0),
                quality_code: QualityCode::Good,
                raw_status_code: Some(0),
            },
            Sample {
                tag_id: "boiler-temp".to_string(),
                timestamp: t(1),
                value: SampleValue::Float(55.0),
                quality_code: QualityCode::Uncertain,
                raw_status_code: Some(0x4000_0000),
            },
            Sample {
                tag_id: "boiler-temp".to_string(),
                timestamp: t(2),
                value: SampleValue::Float(-9999.0),
                quality_code: QualityCode::Bad,
                raw_status_code: Some(0x8000_0000),
            },
            Sample {
                tag_id: "boiler-temp".to_string(),
                timestamp: t(3),
                value: SampleValue::Float(99999.0),
                quality_code: QualityCode::Bad,
                raw_status_code: Some(0x8000_0000),
            },
            Sample {
                tag_id: "boiler-temp".to_string(),
                timestamp: t(4),
                value: SampleValue::Float(52.0),
                quality_code: QualityCode::Good,
                raw_status_code: Some(0),
            },
            Sample {
                tag_id: "boiler-temp".to_string(),
                timestamp: t(5),
                value: SampleValue::Float(58.0),
                quality_code: QualityCode::Uncertain,
                raw_status_code: Some(0x4000_0000),
            },
            Sample {
                tag_id: "boiler-temp".to_string(),
                timestamp: t(6),
                value: SampleValue::Float(60.0),
                quality_code: QualityCode::Uncertain,
                raw_status_code: Some(0x4000_0000),
            },
            Sample {
                tag_id: "boiler-temp".to_string(),
                timestamp: t(7),
                value: SampleValue::Float(0.0),
                quality_code: QualityCode::Bad,
                raw_status_code: Some(0x8032_0000),
            },
            Sample {
                tag_id: "broken-sensor".to_string(),
                timestamp: t(0),
                value: SampleValue::Float(-1.0),
                quality_code: QualityCode::Bad,
                raw_status_code: Some(0x8000_0000),
            },
            Sample {
                tag_id: "broken-sensor".to_string(),
                timestamp: t(2),
                value: SampleValue::Float(-2.0),
                quality_code: QualityCode::Bad,
                raw_status_code: Some(0x8000_0000),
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
                .body(Body::from(serde_json::to_vec(&batch).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);

    let uri = format!(
        "/api/v1/query/series?tag_ids=boiler-temp,broken-sensor,empty-tag&start={}&end={}",
        t(0).to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
        t(10).to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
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
    assert_eq!(queried.series.len(), 3);

    // 1. boiler-temp: Bad values (-9999.0, 99999.0, 0.0) excluded from min/max.
    let boiler = &queried.series[0];
    assert_eq!(boiler.tag_id, "boiler-temp");
    assert_eq!(boiler.samples.len(), 8);
    assert_eq!(boiler.summary.min, Some(50.0));
    assert_eq!(boiler.summary.max, Some(60.0));
    assert_eq!(boiler.summary.good_count, 2);
    assert_eq!(boiler.summary.uncertain_count, 3);
    assert_eq!(boiler.summary.bad_count, 3);
    let last = boiler.summary.last.as_ref().expect("last sample present");
    assert_eq!(last.timestamp, t(7));
    assert_eq!(last.quality_code, QualityCode::Bad);
    assert_eq!(last.raw_status_code, Some(0x8032_0000));

    // Contiguous non-Good Quality Code spans in chronological order:
    // [t+1..t+1 Uncertain (1)], [t+2..t+3 Bad (2)], [t+5..t+6 Uncertain (2)], [t+7..t+7 Bad (1)]
    assert_eq!(boiler.quality_spans.len(), 4);
    assert_eq!(boiler.quality_spans[0].quality_code, QualityCode::Uncertain);
    assert_eq!(boiler.quality_spans[0].start, t(1));
    assert_eq!(boiler.quality_spans[0].end, t(1));
    assert_eq!(boiler.quality_spans[0].sample_count, 1);

    assert_eq!(boiler.quality_spans[1].quality_code, QualityCode::Bad);
    assert_eq!(boiler.quality_spans[1].start, t(2));
    assert_eq!(boiler.quality_spans[1].end, t(3));
    assert_eq!(boiler.quality_spans[1].sample_count, 2);

    assert_eq!(boiler.quality_spans[2].quality_code, QualityCode::Uncertain);
    assert_eq!(boiler.quality_spans[2].start, t(5));
    assert_eq!(boiler.quality_spans[2].end, t(6));
    assert_eq!(boiler.quality_spans[2].sample_count, 2);

    assert_eq!(boiler.quality_spans[3].quality_code, QualityCode::Bad);
    assert_eq!(boiler.quality_spans[3].start, t(7));
    assert_eq!(boiler.quality_spans[3].end, t(7));
    assert_eq!(boiler.quality_spans[3].sample_count, 1);

    // 2. broken-sensor: all Bad -> min/max must be None, bad_count = 2, single Bad span [t+0..t+2].
    let broken = &queried.series[1];
    assert_eq!(broken.summary.min, None);
    assert_eq!(broken.summary.max, None);
    assert_eq!(broken.summary.good_count, 0);
    assert_eq!(broken.summary.uncertain_count, 0);
    assert_eq!(broken.summary.bad_count, 2);
    assert_eq!(
        broken.summary.last.as_ref().unwrap().quality_code,
        QualityCode::Bad
    );
    assert_eq!(broken.quality_spans.len(), 1);
    assert_eq!(broken.quality_spans[0].quality_code, QualityCode::Bad);
    assert_eq!(broken.quality_spans[0].start, t(0));
    assert_eq!(broken.quality_spans[0].end, t(2));
    assert_eq!(broken.quality_spans[0].sample_count, 2);

    // 3. empty-tag: no Samples -> empty summary and no spans.
    let empty = &queried.series[2];
    assert_eq!(empty.summary.min, None);
    assert_eq!(empty.summary.max, None);
    assert_eq!(empty.summary.last, None);
    assert_eq!(empty.summary.bad_count, 0);
    assert!(empty.quality_spans.is_empty());
}

#[tokio::test]
async fn asset_tree_exposes_latest_quality_code_per_tag() {
    let app = test_app();
    let t0 = Utc.with_ymd_and_hms(2026, 2, 1, 15, 0, 0).unwrap();

    let site = Asset {
        id: "site-q".to_string(),
        name: "Quality Site".to_string(),
        parent_id: None,
        asset_path: "QualitySite".to_string(),
    };
    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/v1/assets")
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_vec(&site).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::CREATED);

    let tags = [
        ("tag-good", "Good Tag", QualityCode::Good),
        ("tag-uncertain", "Uncertain Tag", QualityCode::Uncertain),
        ("tag-bad", "Bad Tag", QualityCode::Bad),
    ];

    for (id, name, _) in &tags {
        let tag = Tag {
            id: (*id).to_string(),
            name: (*name).to_string(),
            asset_id: Some("site-q".to_string()),
            asset_path: format!("QualitySite/{id}"),
            engineering_unit: "°C".to_string(),
            data_type: DataType::Float,
            interpolation_mode: InterpolationMode::Linear,
            deadband: 0.0,
            heartbeat_interval_ms: 0,
            source_address: format!("ns=2;s={id}"),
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
    }

    let ingest = IngestBatchRequest {
        samples: tags
            .iter()
            .map(|(id, _, quality)| Sample {
                tag_id: (*id).to_string(),
                timestamp: t0,
                value: SampleValue::Float(42.0),
                quality_code: *quality,
                raw_status_code: None,
            })
            .collect(),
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
    let site_tags = &tree.assets[0].tags;
    for (id, _, expected_quality) in &tags {
        let found = site_tags
            .iter()
            .find(|t| t.tag.id == *id)
            .expect("tag in asset tree");
        assert_eq!(
            found.latest_sample.as_ref().unwrap().quality_code,
            *expected_quality
        );
    }
}

#[tokio::test]
async fn query_series_respects_max_buckets_threshold_and_preserves_spikes() {
    let app = test_app();
    let t0 = Utc.with_ymd_and_hms(2026, 3, 10, 0, 0, 0).unwrap();
    let total = 200usize;
    let spike_idx = 83usize;
    let bad_idx = 120usize;

    let samples: Vec<Sample> = (0..total)
        .map(|i| {
            let ts = t0 + Duration::minutes((i as i64) * 15);
            let (val, quality) = if i == spike_idx {
                (495.0, QualityCode::Good)
            } else if i == bad_idx {
                (-9999.0, QualityCode::Bad)
            } else {
                (50.0 + (i % 10) as f64, QualityCode::Good)
            };
            Sample {
                tag_id: "kiln-temp".to_string(),
                timestamp: ts,
                value: SampleValue::Float(val),
                quality_code: quality,
                raw_status_code: None,
            }
        })
        .collect();

    let end = t0 + Duration::minutes(((total - 1) as i64) * 15);

    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/v1/ingest")
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::to_vec(&IngestBatchRequest { samples }).unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);

    let start_str = t0.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let end_str = end.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);

    // Under threshold (max_buckets=100 -> 400 >= 200) returns raw Samples
    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!(
                    "/api/v1/query/series?tag_ids=kiln-temp&start={start_str}&end={end_str}&max_buckets=100"
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let body = axum::body::to_bytes(res.into_body(), usize::MAX)
        .await
        .unwrap();
    let raw_resp: SeriesQueryResponse = serde_json::from_slice(&body).unwrap();
    assert!(!raw_resp.series[0].downsampled);
    assert_eq!(raw_resp.series[0].samples.len(), total);

    // Over threshold (max_buckets=10 -> 40 < 200) returns Downsampling Buckets with spike preserved
    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!(
                    "/api/v1/query/series?tag_ids=kiln-temp&start={start_str}&end={end_str}&max_buckets=10"
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let body = axum::body::to_bytes(res.into_body(), usize::MAX)
        .await
        .unwrap();
    let bucketed_resp: SeriesQueryResponse = serde_json::from_slice(&body).unwrap();
    let s = &bucketed_resp.series[0];
    assert!(s.downsampled);
    assert!(s.samples.len() < total);
    let spike_ts = t0 + Duration::minutes((spike_idx as i64) * 15);
    assert!(s
        .samples
        .iter()
        .any(|p| p.timestamp == spike_ts && p.value == SampleValue::Float(495.0)));
    assert!(s
        .samples
        .iter()
        .any(|p| p.quality_code == QualityCode::Bad));
    assert_eq!(s.summary.max, Some(495.0));
    assert_eq!(s.summary.min, Some(50.0));
    assert_eq!(s.summary.bad_count, 1);

    // max_buckets=0 rejected with 400 Bad Request
    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!(
                    "/api/v1/query/series?tag_ids=kiln-temp&start={start_str}&end={end_str}&max_buckets=0"
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn export_csv_streams_valid_csv_with_iso_timestamps_asset_paths_units_and_quality_codes() {
    let app = test_app();

    let temp_tag = Tag {
        id: "reactor-temp".to_string(),
        name: "Reactor Temp".to_string(),
        asset_id: None,
        asset_path: "PlantA/Reactor/Temp".to_string(),
        engineering_unit: "°C".to_string(),
        data_type: DataType::Float,
        interpolation_mode: InterpolationMode::Linear,
        deadband: 0.1,
        heartbeat_interval_ms: 5_000,
        source_address: "ns=2;s=Reactor.Temp".to_string(),
    };
    let status_tag = Tag {
        id: "reactor-status".to_string(),
        name: "Reactor Status".to_string(),
        asset_id: None,
        asset_path: "PlantA/Reactor/Status".to_string(),
        engineering_unit: "".to_string(),
        data_type: DataType::String,
        interpolation_mode: InterpolationMode::Step,
        deadband: 0.0,
        heartbeat_interval_ms: 10_000,
        source_address: "ns=2;s=Reactor.Status".to_string(),
    };

    for tag in [&temp_tag, &status_tag] {
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/tags")
                    .header("content-type", "application/json")
                    .body(Body::from(serde_json::to_vec(tag).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
    }

    let t0 = Utc.with_ymd_and_hms(2026, 3, 15, 9, 30, 0).unwrap();
    let t1 = t0 + Duration::seconds(5);
    let t2 = t0 + Duration::seconds(10);

    let batch = IngestBatchRequest {
        samples: vec![
            Sample {
                tag_id: "reactor-temp".to_string(),
                timestamp: t0,
                value: SampleValue::Float(182.5),
                quality_code: QualityCode::Good,
                raw_status_code: None,
            },
            Sample {
                tag_id: "reactor-status".to_string(),
                timestamp: t1,
                value: SampleValue::String("FAULT, \"HIGH\"".to_string()),
                quality_code: QualityCode::Uncertain,
                raw_status_code: Some(0x4000_0000),
            },
            Sample {
                tag_id: "reactor-temp".to_string(),
                timestamp: t2,
                value: SampleValue::Float(0.0),
                quality_code: QualityCode::Bad,
                raw_status_code: Some(0x8000_0000),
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
                .body(Body::from(serde_json::to_vec(&batch).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);

    let start_str = t0.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let end_str = t2.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);

    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!(
                    "/api/v1/export/csv?tag_ids=reactor-temp,reactor-status&start={start_str}&end={end_str}"
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);

    let content_type = res
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    assert!(content_type.starts_with("text/csv"));

    let content_disp = res
        .headers()
        .get("content-disposition")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    assert!(content_disp.contains("attachment"));
    assert!(content_disp.contains(".csv"));

    let body = String::from_utf8(
        axum::body::to_bytes(res.into_body(), usize::MAX)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();

    let lines: Vec<&str> = body.lines().collect();
    assert_eq!(lines.len(), 4);
    assert_eq!(
        lines[0],
        "timestamp,asset_path,value,engineering_unit,quality_code"
    );
    assert_eq!(
        lines[1],
        "2026-03-15T09:30:00Z,PlantA/Reactor/Temp,182.5,°C,Good"
    );
    assert_eq!(
        lines[2],
        "2026-03-15T09:30:05Z,PlantA/Reactor/Status,\"FAULT, \"\"HIGH\"\"\",,Uncertain"
    );
    assert_eq!(
        lines[3],
        "2026-03-15T09:30:10Z,PlantA/Reactor/Temp,0,°C,Bad"
    );

    // Invalid params rejected with 400
    let bad_res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!(
                    "/api/v1/export/csv?tag_ids=&start={start_str}&end={end_str}"
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_res.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn collector_heartbeat_registers_health_and_marks_stale_collectors_offline() {
    let store = Arc::new(InMemoryStore::new());
    let state = AppState {
        ts_store: store.clone(),
        metadata_store: store,
    };
    let app = build_router_with_collector_timeout(state, None, Duration::milliseconds(60));

    let ack_time = Utc::now();
    let heartbeat = CollectorHeartbeat {
        collector_id: "edge-line-1".to_string(),
        status: CollectorStatus::ReplayingBacklog,
        samples_per_sec: 128.5,
        backlog_count: 54,
        buffer_disk_bytes: 32_768,
        source_connected: true,
        last_ack_at: Some(ack_time),
        evicted_samples: 0,
    };

    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/v1/collectors/heartbeat")
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_vec(&heartbeat).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);

    // Immediately listing collectors reports the live ReplayingBacklog status.
    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/collectors")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let body = axum::body::to_bytes(res.into_body(), usize::MAX)
        .await
        .unwrap();
    let collectors: Vec<CollectorHealth> = serde_json::from_slice(&body).unwrap();
    assert_eq!(collectors.len(), 1);
    assert_eq!(collectors[0].collector_id, "edge-line-1");
    assert_eq!(collectors[0].status, CollectorStatus::ReplayingBacklog);
    assert_eq!(collectors[0].backlog_count, 54);
    assert_eq!(collectors[0].buffer_disk_bytes, 32_768);
    assert!(collectors[0].source_connected);

    // Wait past the stale threshold -> Historian Server marks collector Offline automatically.
    tokio::time::sleep(std::time::Duration::from_millis(80)).await;

    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/collectors")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let body = axum::body::to_bytes(res.into_body(), usize::MAX)
        .await
        .unwrap();
    let stale: Vec<CollectorHealth> = serde_json::from_slice(&body).unwrap();
    assert_eq!(stale.len(), 1);
    assert_eq!(stale[0].status, CollectorStatus::Offline);
    assert_eq!(stale[0].samples_per_sec, 0.0);
}
