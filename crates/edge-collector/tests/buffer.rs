use chrono::{Duration, TimeZone, Utc};
use edge_collector::buffer::StoreAndForwardBuffer;
use shared::{DataType, InterpolationMode, QualityCode, Sample, SampleValue, Tag};
use tempfile::tempdir;

fn make_sample(tag_id: &str, secs: i64, val: f64, quality: QualityCode) -> Sample {
    let t0 = Utc.timestamp_opt(1_700_000_000, 0).unwrap();
    Sample {
        tag_id: tag_id.to_owned(),
        timestamp: t0 + Duration::seconds(secs),
        value: SampleValue::Float(val),
        quality_code: quality,
        raw_status_code: None,
    }
}

#[test]
fn sqlite_buffer_uses_wal_mode_and_survives_reopen_in_oldest_first_order() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("saf.db");

    {
        let buf = StoreAndForwardBuffer::open(&db_path, 10 * 1024 * 1024).unwrap();
        assert_eq!(buf.journal_mode().unwrap().to_lowercase(), "wal");

        let outcome = buf
            .enqueue(&[
                make_sample("tag-1", 0, 10.0, QualityCode::Good),
                make_sample("tag-1", 1, 11.0, QualityCode::Uncertain),
                make_sample("tag-1", 2, 12.0, QualityCode::Bad),
            ])
            .unwrap();
        assert_eq!(outcome.enqueued, 3);
        assert_eq!(outcome.evicted, 0);
        assert_eq!(buf.stats().unwrap().backlog_count, 3);
    }

    // Reopen after simulated process restart: Backlog must be intact and oldest-first.
    let buf = StoreAndForwardBuffer::open(&db_path, 10 * 1024 * 1024).unwrap();
    let batch = buf.peek_oldest(2).unwrap();
    assert_eq!(batch.len(), 2);
    assert_eq!(batch[0].sample.value, SampleValue::Float(10.0));
    assert_eq!(batch[1].sample.value, SampleValue::Float(11.0));

    // Only remove explicitly acknowledged rows.
    let acked = buf.ack_through(batch[1].seq).unwrap();
    assert_eq!(acked, 2);
    assert_eq!(buf.stats().unwrap().backlog_count, 1);

    let remaining = buf.peek_oldest(10).unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].sample.value, SampleValue::Float(12.0));
    assert_eq!(remaining[0].sample.quality_code, QualityCode::Bad);
}

#[test]
fn sqlite_buffer_enforces_disk_quota_by_evicting_oldest_samples() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("quota.db");

    // Small quota (~1 KB) so 25 samples must trigger oldest-first eviction.
    let buf = StoreAndForwardBuffer::open(&db_path, 1024).unwrap();

    let mut total_evicted = 0u64;
    for i in 0..25 {
        let outcome = buf
            .enqueue(&[make_sample("tag-quota", i, i as f64, QualityCode::Good)])
            .unwrap();
        total_evicted += outcome.evicted;
    }

    assert!(total_evicted > 0, "expected quota enforcement to evict oldest samples");
    let stats = buf.stats().unwrap();
    assert!(
        stats.backlog_count > 0 && stats.backlog_count < 25,
        "expected bounded backlog, got {}",
        stats.backlog_count
    );
    assert!(
        stats.logical_bytes <= 1024,
        "expected logical bytes <= 1024, got {}",
        stats.logical_bytes
    );

    // Verify oldest samples were evicted and newest sample (24.0) was retained.
    let retained = buf.peek_oldest(100).unwrap();
    let last_val = retained.last().unwrap().sample.value.clone();
    assert_eq!(last_val, SampleValue::Float(24.0));
    let first_val = retained.first().unwrap().sample.value.clone();
    assert_ne!(
        first_val,
        SampleValue::Float(0.0),
        "oldest sample should have been evicted"
    );
}

#[test]
fn sqlite_buffer_persists_and_reloads_cached_tag_configs_across_reopen() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("cached-tags.db");

    let tags = vec![
        Tag {
            id: "PlantA/Line1/Temp".into(),
            name: "Line 1 Temp".into(),
            asset_id: None,
            asset_path: "PlantA/Line1/Temp".into(),
            engineering_unit: "°C".into(),
            data_type: DataType::Float,
            interpolation_mode: InterpolationMode::Linear,
            deadband: 0.5,
            heartbeat_interval_ms: 10_000,
            source_address: "ns=2;s=PlantA/Line1/Temp".into(),
        },
        Tag {
            id: "PlantA/Line1/PumpRunning".into(),
            name: "Pump Running".into(),
            asset_id: None,
            asset_path: "PlantA/Line1/PumpRunning".into(),
            engineering_unit: "".into(),
            data_type: DataType::Boolean,
            interpolation_mode: InterpolationMode::Step,
            deadband: 0.0,
            heartbeat_interval_ms: 30_000,
            source_address: "ns=2;s=PlantA/Line1/PumpRunning".into(),
        },
    ];

    {
        let buf = StoreAndForwardBuffer::open(&db_path, 1024 * 1024).unwrap();
        assert!(buf.load_cached_tags().unwrap().is_empty());
        buf.save_cached_tags(&tags).unwrap();
    }

    let reopened = StoreAndForwardBuffer::open(&db_path, 1024 * 1024).unwrap();
    let loaded = reopened.load_cached_tags().unwrap();
    assert_eq!(loaded.len(), 2);
    assert_eq!(loaded[0], tags[1]);
    assert_eq!(loaded[1], tags[0]);
}
