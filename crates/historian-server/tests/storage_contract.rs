use chrono::{DateTime, Duration, TimeZone, Utc};
use historian_server::storage::{
    memory::InMemoryStore, timescale::TimescaleStore, MetadataStore, TimeSeriesStore,
};
use shared::{DataType, InterpolationMode, QualityCode, Sample, SampleValue, Tag};

fn sample_float(tag_id: &str, ts: DateTime<Utc>, val: f64, quality: QualityCode) -> Sample {
    Sample {
        tag_id: tag_id.to_string(),
        timestamp: ts,
        value: SampleValue::Float(val),
        quality_code: quality,
        raw_status_code: None,
    }
}

async fn run_idempotent_batch_write_contract<S: TimeSeriesStore>(store: &S, tag_id: &str) {
    let t0 = Utc.with_ymd_and_hms(2026, 1, 15, 10, 0, 0).unwrap();
    let t1 = t0 + Duration::seconds(1);
    let t2 = t0 + Duration::seconds(2);

    let first_batch = vec![
        sample_float(tag_id, t0, 42.5, QualityCode::Good),
        sample_float(tag_id, t1, 43.0, QualityCode::Good),
    ];
    store.ingest_samples(&first_batch).await.unwrap();

    // Retry overlapping batch with duplicate (tag_id, t1) and one new sample t2.
    let retry_batch = vec![
        sample_float(tag_id, t1, 43.0, QualityCode::Good),
        sample_float(tag_id, t2, 44.2, QualityCode::Good),
    ];
    store.ingest_samples(&retry_batch).await.unwrap();

    let rows = store.query_raw_samples(tag_id, t0, t2).await.unwrap();
    assert_eq!(rows.len(), 3, "duplicate (tag_id, timestamp) must not create duplicate rows");
    assert_eq!(rows[0].timestamp, t0);
    assert_eq!(rows[1].timestamp, t1);
    assert_eq!(rows[2].timestamp, t2);
    assert_eq!(rows[2].value, SampleValue::Float(44.2));
}

async fn run_out_of_order_insertion_contract<S: TimeSeriesStore>(store: &S, tag_id: &str) {
    let t0 = Utc.with_ymd_and_hms(2026, 1, 15, 11, 0, 0).unwrap();
    let t1 = t0 + Duration::seconds(5);
    let t2 = t0 + Duration::seconds(10);

    let out_of_order = vec![
        sample_float(tag_id, t2, 30.0, QualityCode::Good),
        sample_float(tag_id, t0, 10.0, QualityCode::Good),
        sample_float(tag_id, t1, 20.0, QualityCode::Good),
    ];
    store.ingest_samples(&out_of_order).await.unwrap();

    let rows = store.query_raw_samples(tag_id, t0, t2).await.unwrap();
    let timestamps: Vec<DateTime<Utc>> = rows.iter().map(|s| s.timestamp).collect();
    assert_eq!(timestamps, vec![t0, t1, t2]);
    let values: Vec<SampleValue> = rows.into_iter().map(|s| s.value).collect();
    assert_eq!(
        values,
        vec![
            SampleValue::Float(10.0),
            SampleValue::Float(20.0),
            SampleValue::Float(30.0),
        ]
    );
}

async fn run_time_range_and_tag_isolation_contract<S: TimeSeriesStore>(
    store: &S,
    tag_a: &str,
    tag_b: &str,
) {
    let t0 = Utc.with_ymd_and_hms(2026, 1, 15, 12, 0, 0).unwrap();
    let t1 = t0 + Duration::seconds(10);
    let t2 = t0 + Duration::seconds(20);
    let t3 = t0 + Duration::seconds(30);

    let batch = vec![
        sample_float(tag_a, t0, 1.0, QualityCode::Good),
        sample_float(tag_a, t1, 2.0, QualityCode::Good),
        sample_float(tag_a, t2, 3.0, QualityCode::Good),
        sample_float(tag_a, t3, 4.0, QualityCode::Good),
        sample_float(tag_b, t1, 99.0, QualityCode::Good),
    ];
    store.ingest_samples(&batch).await.unwrap();

    let rows = store.query_raw_samples(tag_a, t1, t2).await.unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].timestamp, t1);
    assert_eq!(rows[0].value, SampleValue::Float(2.0));
    assert_eq!(rows[1].timestamp, t2);
    assert_eq!(rows[1].value, SampleValue::Float(3.0));
}

async fn run_mixed_types_and_quality_contract<S: TimeSeriesStore>(store: &S, tag_id: &str) {
    let t0 = Utc.with_ymd_and_hms(2026, 1, 15, 13, 0, 0).unwrap();
    let batch = vec![
        Sample {
            tag_id: tag_id.to_string(),
            timestamp: t0,
            value: SampleValue::Float(12.34),
            quality_code: QualityCode::Good,
            raw_status_code: Some(0),
        },
        Sample {
            tag_id: tag_id.to_string(),
            timestamp: t0 + Duration::seconds(1),
            value: SampleValue::Integer(-42),
            quality_code: QualityCode::Uncertain,
            raw_status_code: Some(0x4000_0000),
        },
        Sample {
            tag_id: tag_id.to_string(),
            timestamp: t0 + Duration::seconds(2),
            value: SampleValue::Boolean(true),
            quality_code: QualityCode::Bad,
            raw_status_code: Some(0x8000_0000),
        },
        Sample {
            tag_id: tag_id.to_string(),
            timestamp: t0 + Duration::seconds(3),
            value: SampleValue::String("RUNNING".to_string()),
            quality_code: QualityCode::Good,
            raw_status_code: None,
        },
    ];

    store.ingest_samples(&batch).await.unwrap();
    let rows = store
        .query_raw_samples(tag_id, t0, t0 + Duration::seconds(3))
        .await
        .unwrap();
    assert_eq!(rows, batch);
}

async fn run_metadata_tag_contract<S: MetadataStore>(store: &S, tag_id: &str) {
    let tag = Tag {
        id: tag_id.to_string(),
        name: "Reactor Temperature".to_string(),
        asset_path: format!("PlantA/Line1/Reactor/{tag_id}"),
        engineering_unit: "°C".to_string(),
        data_type: DataType::Float,
        interpolation_mode: InterpolationMode::Linear,
        deadband: 0.25,
        heartbeat_interval_ms: 10_000,
        source_address: "ns=2;s=Reactor.Temp".to_string(),
    };

    let saved = store.upsert_tag(&tag).await.unwrap();
    assert_eq!(saved, tag);

    let fetched = store.get_tag(tag_id).await.unwrap();
    assert_eq!(fetched.as_ref(), Some(&tag));

    let all = store.list_tags().await.unwrap();
    assert!(all.iter().any(|t| t.id == tag_id));
}

#[tokio::test]
async fn in_memory_storage_contract() {
    let store = InMemoryStore::new();
    run_idempotent_batch_write_contract(&store, "tag-idem").await;
    run_out_of_order_insertion_contract(&store, "tag-ooo").await;
    run_time_range_and_tag_isolation_contract(&store, "tag-a", "tag-b").await;
    run_mixed_types_and_quality_contract(&store, "tag-mixed").await;
    run_metadata_tag_contract(&store, "tag-meta").await;
}

#[tokio::test]
#[ignore = "requires DATABASE_URL pointing to a running TimescaleDB instance (run via `just test-timescale`)"]
async fn timescale_storage_contract() {
    let database_url = std::env::var("DATABASE_URL")
        .expect("DATABASE_URL must be set to run TimescaleDB storage contract tests");
    let store = TimescaleStore::connect(&database_url)
        .await
        .expect("failed to connect to TimescaleDB");

    // Use a unique run suffix so repeated runs against a persistent DB stay isolated.
    let run_id = Utc::now().timestamp_micros();
    run_idempotent_batch_write_contract(&store, &format!("ts-idem-{run_id}")).await;
    run_out_of_order_insertion_contract(&store, &format!("ts-ooo-{run_id}")).await;
    run_time_range_and_tag_isolation_contract(
        &store,
        &format!("ts-a-{run_id}"),
        &format!("ts-b-{run_id}"),
    )
    .await;
    run_mixed_types_and_quality_contract(&store, &format!("ts-mixed-{run_id}")).await;
    run_metadata_tag_contract(&store, &format!("ts-meta-{run_id}")).await;
}
