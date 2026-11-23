use chrono::{Duration, TimeZone, Utc};
use edge_collector::deadband::{DeadbandFilter, DeadbandMode, TagFilterConfig};
use shared::{DataType, InterpolationMode, QualityCode, Sample, SampleValue, Tag};

fn sample_float(tag_id: &str, secs: i64, value: f64, quality: QualityCode) -> Sample {
    Sample {
        tag_id: tag_id.to_owned(),
        timestamp: Utc.timestamp_opt(1_700_000_000 + secs, 0).unwrap(),
        value: SampleValue::Float(value),
        quality_code: quality,
        raw_status_code: None,
    }
}

fn sample_int(tag_id: &str, secs: i64, value: i64, quality: QualityCode) -> Sample {
    Sample {
        tag_id: tag_id.to_owned(),
        timestamp: Utc.timestamp_opt(1_700_000_000 + secs, 0).unwrap(),
        value: SampleValue::Integer(value),
        quality_code: quality,
        raw_status_code: None,
    }
}

fn sample_bool(tag_id: &str, secs: i64, value: bool, quality: QualityCode) -> Sample {
    Sample {
        tag_id: tag_id.to_owned(),
        timestamp: Utc.timestamp_opt(1_700_000_000 + secs, 0).unwrap(),
        value: SampleValue::Boolean(value),
        quality_code: quality,
        raw_status_code: None,
    }
}

fn sample_str(tag_id: &str, secs: i64, value: &str, quality: QualityCode) -> Sample {
    Sample {
        tag_id: tag_id.to_owned(),
        timestamp: Utc.timestamp_opt(1_700_000_000 + secs, 0).unwrap(),
        value: SampleValue::String(value.to_owned()),
        quality_code: quality,
        raw_status_code: None,
    }
}

#[test]
fn absolute_deadband_suppresses_noise_and_forwards_threshold_crossings() {
    let mut filter = DeadbandFilter::new();
    filter.set_tag_config(
        "temp",
        TagFilterConfig {
            mode: DeadbandMode::Absolute(0.5),
            heartbeat_interval_ms: 0,
        },
    );

    // First sample always passes to establish baseline
    assert!(filter.should_forward(&sample_float("temp", 0, 70.0, QualityCode::Good)));
    // Within deadband (|70.2 - 70.0| = 0.2 <= 0.5) -> dropped
    assert!(!filter.should_forward(&sample_float("temp", 1, 70.2, QualityCode::Good)));
    // Exact boundary (|70.5 - 70.0| = 0.5 <= 0.5) -> MUST be suppressed
    assert!(!filter.should_forward(&sample_float("temp", 2, 70.5, QualityCode::Good)));
    // Strictly exceeds threshold (|70.51 - 70.0| = 0.51 > 0.5) -> forwarded, baseline moves to 70.51
    assert!(filter.should_forward(&sample_float("temp", 3, 70.51, QualityCode::Good)));
    // Exact negative boundary relative to 70.51: 70.01 is delta 0.50 <= 0.5 -> dropped
    assert!(!filter.should_forward(&sample_float("temp", 4, 70.01, QualityCode::Good)));
    // 69.9 is delta 0.61 > 0.5 -> forwarded
    assert!(filter.should_forward(&sample_float("temp", 5, 69.9, QualityCode::Good)));

    // Integer Tag strict boundary check
    filter.set_tag_config(
        "rpm",
        TagFilterConfig {
            mode: DeadbandMode::Absolute(10.0),
            heartbeat_interval_ms: 0,
        },
    );
    assert!(filter.should_forward(&sample_int("rpm", 0, 1000, QualityCode::Good)));
    assert!(!filter.should_forward(&sample_int("rpm", 1, 1010, QualityCode::Good)));
    assert!(filter.should_forward(&sample_int("rpm", 2, 1011, QualityCode::Good)));
}

#[test]
fn due_heartbeats_re_emits_last_baseline_sample_when_no_new_sample_arrives() {
    let mut filter = DeadbandFilter::new();
    filter.set_tag_config(
        "temp",
        TagFilterConfig {
            mode: DeadbandMode::Absolute(5.0),
            heartbeat_interval_ms: 10_000,
        },
    );

    let t0 = Utc.timestamp_opt(1_700_000_000, 0).unwrap();
    let baseline = Sample {
        tag_id: "temp".into(),
        timestamp: t0,
        value: SampleValue::Float(75.0),
        quality_code: QualityCode::Good,
        raw_status_code: Some(0),
    };
    assert!(filter.should_forward(&baseline));

    // Before 10s have elapsed, no heartbeat is due.
    assert!(filter
        .due_heartbeats(t0 + Duration::milliseconds(9_999))
        .is_empty());

    // At 10s with no new Samples arriving, due_heartbeats emits the baseline Sample at `now`.
    let t_hb1 = t0 + Duration::milliseconds(10_000);
    let emitted = filter.due_heartbeats(t_hb1);
    assert_eq!(emitted.len(), 1);
    assert_eq!(emitted[0].tag_id, "temp");
    assert_eq!(emitted[0].timestamp, t_hb1);
    assert_eq!(emitted[0].value, SampleValue::Float(75.0));
    assert_eq!(emitted[0].quality_code, QualityCode::Good);
    assert_eq!(emitted[0].raw_status_code, Some(0));

    // Timer resets after emission; not due again until t0 + 20_000ms.
    assert!(filter
        .due_heartbeats(t0 + Duration::milliseconds(19_999))
        .is_empty());
    let t_hb2 = t0 + Duration::milliseconds(20_000);
    let emitted2 = filter.due_heartbeats(t_hb2);
    assert_eq!(emitted2.len(), 1);
    assert_eq!(emitted2[0].timestamp, t_hb2);
}

#[test]
fn heartbeat_interval_forces_sample_through_after_quiet_duration() {
    let mut filter = DeadbandFilter::new();
    filter.set_tag_config(
        "temp",
        TagFilterConfig {
            mode: DeadbandMode::Absolute(5.0),
            heartbeat_interval_ms: 10_000, // 10 seconds
        },
    );

    let t0 = Utc.timestamp_opt(1_700_000_000, 0).unwrap();
    let mk = |ms: i64, val: f64| Sample {
        tag_id: "temp".into(),
        timestamp: t0 + Duration::milliseconds(ms),
        value: SampleValue::Float(val),
        quality_code: QualityCode::Good,
        raw_status_code: None,
    };

    assert!(filter.should_forward(&mk(0, 75.0)));
    assert!(!filter.should_forward(&mk(5_000, 75.1)));
    assert!(!filter.should_forward(&mk(9_999, 75.2)));
    // At 10_000ms, Heartbeat Interval elapsed -> forced through!
    assert!(filter.should_forward(&mk(10_000, 75.2)));
    // Quiet window resets to 10_000ms
    assert!(!filter.should_forward(&mk(19_999, 75.3)));
    assert!(filter.should_forward(&mk(20_000, 75.3)));
}

#[test]
fn quality_code_transition_always_bypasses_deadband_immediately() {
    let mut filter = DeadbandFilter::new();
    filter.set_tag_config(
        "temp",
        TagFilterConfig {
            mode: DeadbandMode::Absolute(100.0), // huge deadband
            heartbeat_interval_ms: 60_000,
        },
    );

    // Baseline Good at 75.0
    assert!(filter.should_forward(&sample_float("temp", 0, 75.0, QualityCode::Good)));
    // Same value & quality -> dropped
    assert!(!filter.should_forward(&sample_float("temp", 1, 75.0, QualityCode::Good)));
    // Good -> Uncertain with identical value -> MUST bypass immediately
    assert!(filter.should_forward(&sample_float("temp", 2, 75.0, QualityCode::Uncertain)));
    // Repeated Uncertain with same value -> dropped
    assert!(!filter.should_forward(&sample_float("temp", 3, 75.0, QualityCode::Uncertain)));
    // Uncertain -> Bad with identical value -> MUST bypass immediately
    assert!(filter.should_forward(&sample_float("temp", 4, 75.0, QualityCode::Bad)));
    // Bad -> Good with identical value -> MUST bypass immediately
    assert!(filter.should_forward(&sample_float("temp", 5, 75.0, QualityCode::Good)));
}

#[test]
fn non_numeric_value_changes_bypass_deadband_while_identical_values_wait_for_heartbeat() {
    let mut filter = DeadbandFilter::new();
    filter.set_tag_config(
        "pump",
        TagFilterConfig {
            mode: DeadbandMode::Absolute(10.0),
            heartbeat_interval_ms: 5_000,
        },
    );
    filter.set_tag_config(
        "state",
        TagFilterConfig {
            mode: DeadbandMode::Absolute(10.0),
            heartbeat_interval_ms: 5_000,
        },
    );

    // Boolean
    assert!(filter.should_forward(&sample_bool("pump", 0, false, QualityCode::Good)));
    assert!(!filter.should_forward(&sample_bool("pump", 1, false, QualityCode::Good)));
    assert!(filter.should_forward(&sample_bool("pump", 2, true, QualityCode::Good)));
    assert!(!filter.should_forward(&sample_bool("pump", 3, true, QualityCode::Good)));
    // Heartbeat at t=7 (5s after t=2)
    assert!(filter.should_forward(&sample_bool("pump", 7, true, QualityCode::Good)));

    // String
    assert!(filter.should_forward(&sample_str("state", 0, "IDLE", QualityCode::Good)));
    assert!(!filter.should_forward(&sample_str("state", 1, "IDLE", QualityCode::Good)));
    assert!(filter.should_forward(&sample_str("state", 2, "RUNNING", QualityCode::Good)));
    assert!(!filter.should_forward(&sample_str("state", 3, "RUNNING", QualityCode::Good)));
    assert!(filter.should_forward(&sample_str("state", 4, "FAULT", QualityCode::Good)));
}

#[test]
fn updating_tags_reloads_deadband_and_heartbeat_without_losing_baseline_state() {
    let mut filter = DeadbandFilter::new();
    let mut tag = Tag {
        id: "temp".into(),
        name: "Temp".into(),
        asset_id: None,
        asset_path: "PlantA/Temp".into(),
        engineering_unit: "°C".into(),
        data_type: DataType::Float,
        interpolation_mode: InterpolationMode::Linear,
        deadband: 5.0,
        heartbeat_interval_ms: 60_000,
        source_address: "ns=2;s=PlantA/Temp".into(),
    };
    filter.update_from_tags(&[tag.clone()]);

    assert!(filter.should_forward(&sample_float("temp", 0, 70.0, QualityCode::Good)));
    assert!(!filter.should_forward(&sample_float("temp", 1, 71.0, QualityCode::Good)));

    // Tighten deadband from 5.0 to 0.5 via config reload
    tag.deadband = 0.5;
    filter.update_from_tags(&[tag]);

    // Against preserved baseline 70.0: 70.2 is still < 0.5 -> dropped
    assert!(!filter.should_forward(&sample_float("temp", 2, 70.2, QualityCode::Good)));
    // 70.6 is >= 0.5 -> forwarded!
    assert!(filter.should_forward(&sample_float("temp", 3, 70.6, QualityCode::Good)));
}
