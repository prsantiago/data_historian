use chrono::{DateTime, Duration, TimeZone, Utc};
use historian_server::storage::{
    memory::InMemoryStore, timescale::TimescaleStore, MetadataStore, StorageError, TimeSeriesStore,
};
use shared::{
    Asset, CollectorHealth, CollectorStatus, DataType, InterpolationMode, QualityCode, Sample,
    SampleValue, Tag,
};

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

async fn run_quality_code_fidelity_contract<S: TimeSeriesStore>(
    store: &S,
    tag_transitions: &str,
    tag_latest_bad: &str,
) {
    let t0 = Utc.with_ymd_and_hms(2026, 1, 15, 13, 30, 0).unwrap();
    let t1 = t0 + Duration::seconds(1);
    let t2 = t0 + Duration::seconds(2);
    let t3 = t0 + Duration::seconds(3);

    // Same Tag transitioning Good -> Uncertain -> Bad -> Good with optional raw OPC UA status codes.
    let batch = vec![
        Sample {
            tag_id: tag_transitions.to_string(),
            timestamp: t0,
            value: SampleValue::Float(65.0),
            quality_code: QualityCode::Good,
            raw_status_code: Some(0x0000_0000),
        },
        Sample {
            tag_id: tag_transitions.to_string(),
            timestamp: t1,
            value: SampleValue::Float(66.5),
            quality_code: QualityCode::Uncertain,
            raw_status_code: Some(0x4000_0000),
        },
        Sample {
            tag_id: tag_transitions.to_string(),
            timestamp: t2,
            value: SampleValue::Float(-9999.0),
            quality_code: QualityCode::Bad,
            raw_status_code: Some(0x8000_0000),
        },
        Sample {
            tag_id: tag_transitions.to_string(),
            timestamp: t3,
            value: SampleValue::Float(67.2),
            quality_code: QualityCode::Good,
            raw_status_code: None,
        },
        // Separate Tag whose latest Sample is Bad (sensor fault).
        Sample {
            tag_id: tag_latest_bad.to_string(),
            timestamp: t0,
            value: SampleValue::Float(100.0),
            quality_code: QualityCode::Good,
            raw_status_code: Some(0),
        },
        Sample {
            tag_id: tag_latest_bad.to_string(),
            timestamp: t1,
            value: SampleValue::Float(0.0),
            quality_code: QualityCode::Bad,
            raw_status_code: Some(0x8032_0000),
        },
    ];

    store.ingest_samples(&batch).await.unwrap();

    let rows = store.query_raw_samples(tag_transitions, t0, t3).await.unwrap();
    assert_eq!(rows.len(), 4);
    assert_eq!(rows[0].quality_code, QualityCode::Good);
    assert_eq!(rows[0].raw_status_code, Some(0x0000_0000));
    assert_eq!(rows[1].quality_code, QualityCode::Uncertain);
    assert_eq!(rows[1].raw_status_code, Some(0x4000_0000));
    assert_eq!(rows[2].quality_code, QualityCode::Bad);
    assert_eq!(rows[2].raw_status_code, Some(0x8000_0000));
    assert_eq!(rows[3].quality_code, QualityCode::Good);
    assert_eq!(rows[3].raw_status_code, None);

    // query_latest_samples must preserve Bad Quality Code and raw_status_code.
    let latest = store
        .query_latest_samples(&[tag_transitions.to_string(), tag_latest_bad.to_string()])
        .await
        .unwrap();
    let latest_bad = latest.get(tag_latest_bad).expect("latest sample for bad tag");
    assert_eq!(latest_bad.quality_code, QualityCode::Bad);
    assert_eq!(latest_bad.raw_status_code, Some(0x8032_0000));
    assert_eq!(latest_bad.timestamp, t1);

    // Idempotent upsert at an existing (tag_id, timestamp) updates quality_code & raw_status_code.
    let corrected = vec![Sample {
        tag_id: tag_transitions.to_string(),
        timestamp: t1,
        value: SampleValue::Float(66.5),
        quality_code: QualityCode::Bad,
        raw_status_code: Some(0x8001_0000),
    }];
    store.ingest_samples(&corrected).await.unwrap();
    let updated_rows = store.query_raw_samples(tag_transitions, t1, t1).await.unwrap();
    assert_eq!(updated_rows.len(), 1);
    assert_eq!(updated_rows[0].quality_code, QualityCode::Bad);
    assert_eq!(updated_rows[0].raw_status_code, Some(0x8001_0000));
}

async fn run_latest_samples_contract<S: TimeSeriesStore>(
    store: &S,
    tag_float: &str,
    tag_string: &str,
    tag_empty: &str,
) {
    let t0 = Utc.with_ymd_and_hms(2026, 1, 15, 14, 0, 0).unwrap();
    let batch = vec![
        Sample {
            tag_id: tag_float.to_string(),
            timestamp: t0,
            value: SampleValue::Float(10.0),
            quality_code: QualityCode::Good,
            raw_status_code: None,
        },
        Sample {
            tag_id: tag_float.to_string(),
            timestamp: t0 + Duration::seconds(15),
            value: SampleValue::Float(25.5),
            quality_code: QualityCode::Uncertain,
            raw_status_code: Some(0x4000_0000),
        },
        Sample {
            tag_id: tag_string.to_string(),
            timestamp: t0 + Duration::seconds(5),
            value: SampleValue::String("IDLE".to_string()),
            quality_code: QualityCode::Good,
            raw_status_code: None,
        },
        Sample {
            tag_id: tag_string.to_string(),
            timestamp: t0 + Duration::seconds(20),
            value: SampleValue::String("RUNNING".to_string()),
            quality_code: QualityCode::Good,
            raw_status_code: None,
        },
    ];
    store.ingest_samples(&batch).await.unwrap();

    let latest = store
        .query_latest_samples(&[
            tag_float.to_string(),
            tag_string.to_string(),
            tag_empty.to_string(),
        ])
        .await
        .unwrap();

    assert_eq!(latest.len(), 2);
    assert_eq!(
        latest.get(tag_float).unwrap().value,
        SampleValue::Float(25.5)
    );
    assert_eq!(
        latest.get(tag_float).unwrap().timestamp,
        t0 + Duration::seconds(15)
    );
    assert_eq!(
        latest.get(tag_string).unwrap().value,
        SampleValue::String("RUNNING".to_string())
    );
    assert!(!latest.contains_key(tag_empty));
}

async fn run_metadata_asset_crud_and_integrity_contract<S: MetadataStore>(
    store: &S,
    prefix: &str,
) {
    let site_id = format!("{prefix}-site");
    let area_id = format!("{prefix}-area");
    let machine_id = format!("{prefix}-machine");
    let dup_id = format!("{prefix}-dup");

    let site = Asset {
        id: site_id.clone(),
        name: "Plant Alpha".to_string(),
        parent_id: None,
        asset_path: format!("{prefix}/PlantAlpha"),
    };
    let area = Asset {
        id: area_id.clone(),
        name: "Packaging".to_string(),
        parent_id: Some(site_id.clone()),
        asset_path: format!("{prefix}/PlantAlpha/Packaging"),
    };
    let machine = Asset {
        id: machine_id.clone(),
        name: "Filler 1".to_string(),
        parent_id: Some(area_id.clone()),
        asset_path: format!("{prefix}/PlantAlpha/Packaging/Filler1"),
    };

    assert_eq!(store.create_asset(&site).await.unwrap(), site);
    assert_eq!(store.create_asset(&area).await.unwrap(), area);
    assert_eq!(store.create_asset(&machine).await.unwrap(), machine);

    // Get & list
    assert_eq!(store.get_asset(&machine_id).await.unwrap(), Some(machine.clone()));
    let all_assets = store.list_assets().await.unwrap();
    assert!(all_assets.iter().any(|a| a.id == site_id));
    assert!(all_assets.iter().any(|a| a.id == area_id));
    assert!(all_assets.iter().any(|a| a.id == machine_id));

    // Duplicate asset_path rejected with Conflict
    let dup_path_asset = Asset {
        id: dup_id.clone(),
        name: "Duplicate".to_string(),
        parent_id: Some(site_id.clone()),
        asset_path: area.asset_path.clone(),
    };
    assert!(matches!(
        store.create_asset(&dup_path_asset).await,
        Err(StorageError::Conflict(_))
    ));

    // Nonexistent parent_id rejected with InvalidInput
    let orphan = Asset {
        id: format!("{prefix}-orphan"),
        name: "Orphan".to_string(),
        parent_id: Some("does-not-exist".to_string()),
        asset_path: format!("{prefix}/Orphan"),
    };
    assert!(matches!(
        store.create_asset(&orphan).await,
        Err(StorageError::InvalidInput(_))
    ));

    // Update Asset name and path
    let mut updated_machine = machine.clone();
    updated_machine.name = "Filler 1A".to_string();
    updated_machine.asset_path = format!("{prefix}/PlantAlpha/Packaging/Filler1A");
    assert_eq!(
        store.update_asset(&updated_machine).await.unwrap(),
        updated_machine
    );

    // Cycle detection: setting site's parent to its descendant machine must fail
    let mut cyclic_site = site.clone();
    cyclic_site.parent_id = Some(machine_id.clone());
    assert!(matches!(
        store.update_asset(&cyclic_site).await,
        Err(StorageError::InvalidInput(_))
    ));

    // Attach a Tag to the leaf Asset
    let tag_id = format!("{prefix}-temp");
    let tag = Tag {
        id: tag_id.clone(),
        name: "Filler Temp".to_string(),
        asset_id: Some(machine_id.clone()),
        asset_path: format!("{prefix}/PlantAlpha/Packaging/Filler1A/Temp"),
        engineering_unit: "°C".to_string(),
        data_type: DataType::Float,
        interpolation_mode: InterpolationMode::Linear,
        deadband: 0.2,
        heartbeat_interval_ms: 5_000,
        source_address: "ns=2;s=Filler1.Temp".to_string(),
    };
    store.upsert_tag(&tag).await.unwrap();

    // Deleting a parent Asset with children is rejected
    assert!(matches!(
        store.delete_asset(&area_id).await,
        Err(StorageError::Conflict(_))
    ));

    // Deleting a leaf Asset succeeds and clears asset_id on attached Tag
    assert!(store.delete_asset(&machine_id).await.unwrap());
    assert_eq!(store.get_asset(&machine_id).await.unwrap(), None);
    let detached_tag = store.get_tag(&tag_id).await.unwrap().unwrap();
    assert_eq!(detached_tag.asset_id, None);

    // Deleting remaining Assets bottom-up succeeds
    assert!(store.delete_asset(&area_id).await.unwrap());
    assert!(store.delete_asset(&site_id).await.unwrap());
    assert!(!store.delete_asset(&site_id).await.unwrap());
    assert!(store.delete_tag(&tag_id).await.unwrap());
}

async fn run_metadata_tag_contract<S: MetadataStore>(store: &S, tag_id: &str) {
    let tag = Tag {
        id: tag_id.to_string(),
        name: "Reactor Temperature".to_string(),
        asset_id: None,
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

    // Duplicate Tag asset_path for a different Tag ID must be rejected
    let dup_tag = Tag {
        id: format!("{tag_id}-dup"),
        name: "Duplicate Path Tag".to_string(),
        asset_id: None,
        asset_path: tag.asset_path.clone(),
        engineering_unit: "°C".to_string(),
        data_type: DataType::Float,
        interpolation_mode: InterpolationMode::Linear,
        deadband: 0.0,
        heartbeat_interval_ms: 0,
        source_address: "ns=2;s=Reactor.TempDup".to_string(),
    };
    assert!(matches!(
        store.upsert_tag(&dup_tag).await,
        Err(StorageError::Conflict(_))
    ));

    // Nonexistent asset_id rejected
    let bad_asset_tag = Tag {
        id: format!("{tag_id}-bad-asset"),
        name: "Bad Asset Tag".to_string(),
        asset_id: Some("nonexistent-asset".to_string()),
        asset_path: format!("PlantA/Line1/Reactor/{tag_id}-bad"),
        engineering_unit: "bar".to_string(),
        data_type: DataType::Float,
        interpolation_mode: InterpolationMode::Step,
        deadband: 0.0,
        heartbeat_interval_ms: 0,
        source_address: "ns=2;s=Bad".to_string(),
    };
    assert!(matches!(
        store.upsert_tag(&bad_asset_tag).await,
        Err(StorageError::InvalidInput(_))
    ));

    // Update & Delete Tag
    let mut updated = tag.clone();
    updated.engineering_unit = "K".to_string();
    updated.interpolation_mode = InterpolationMode::Step;
    updated.deadband = 0.5;
    assert_eq!(store.upsert_tag(&updated).await.unwrap(), updated);

    assert!(store.delete_tag(tag_id).await.unwrap());
    assert_eq!(store.get_tag(tag_id).await.unwrap(), None);
    assert!(!store.delete_tag(tag_id).await.unwrap());
}

async fn run_collector_health_contract<S: MetadataStore>(store: &S, collector_id: &str) {
    let t0 = Utc.with_ymd_and_hms(2026, 2, 1, 10, 0, 0).unwrap();
    let initial = CollectorHealth {
        collector_id: collector_id.to_string(),
        status: CollectorStatus::ReplayingBacklog,
        samples_per_sec: 42.5,
        backlog_count: 120,
        buffer_disk_bytes: 65_536,
        source_connected: true,
        last_ack_at: Some(t0),
        last_heartbeat_at: t0,
        evicted_samples: 3,
    };

    let saved = store.upsert_collector_health(&initial).await.unwrap();
    assert_eq!(saved, initial);

    let list = store.list_collector_health().await.unwrap();
    let found = list
        .iter()
        .find(|c| c.collector_id == collector_id)
        .expect("collector health should be listed");
    assert_eq!(found, &initial);

    let updated = CollectorHealth {
        status: CollectorStatus::Online,
        backlog_count: 0,
        samples_per_sec: 15.0,
        last_heartbeat_at: t0 + Duration::seconds(5),
        ..initial
    };
    let saved_updated = store.upsert_collector_health(&updated).await.unwrap();
    assert_eq!(saved_updated, updated);

    let list_after = store.list_collector_health().await.unwrap();
    let found_after = list_after
        .iter()
        .find(|c| c.collector_id == collector_id)
        .expect("updated collector health should be listed");
    assert_eq!(found_after.status, CollectorStatus::Online);
    assert_eq!(found_after.backlog_count, 0);
}

#[tokio::test]
async fn in_memory_storage_contract() {
    let store = InMemoryStore::new();
    run_idempotent_batch_write_contract(&store, "tag-idem").await;
    run_out_of_order_insertion_contract(&store, "tag-ooo").await;
    run_time_range_and_tag_isolation_contract(&store, "tag-a", "tag-b").await;
    run_mixed_types_and_quality_contract(&store, "tag-mixed").await;
    run_quality_code_fidelity_contract(&store, "tag-qual-trans", "tag-qual-bad").await;
    run_latest_samples_contract(&store, "tag-latest-f", "tag-latest-s", "tag-latest-empty").await;
    run_metadata_asset_crud_and_integrity_contract(&store, "mem").await;
    run_metadata_tag_contract(&store, "tag-meta").await;
    run_collector_health_contract(&store, "collector-mem-1").await;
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
    run_quality_code_fidelity_contract(
        &store,
        &format!("ts-qual-trans-{run_id}"),
        &format!("ts-qual-bad-{run_id}"),
    )
    .await;
    run_latest_samples_contract(
        &store,
        &format!("ts-latest-f-{run_id}"),
        &format!("ts-latest-s-{run_id}"),
        &format!("ts-latest-empty-{run_id}"),
    )
    .await;
    run_metadata_asset_crud_and_integrity_contract(&store, &format!("ts-{run_id}")).await;
    run_metadata_tag_contract(&store, &format!("ts-meta-{run_id}")).await;
    run_collector_health_contract(&store, &format!("collector-ts-{run_id}")).await;
}
