use chrono::{Duration, TimeZone, Utc};
use factory_sim::commands::{FaultKind, FaultTarget, SimCommand};
use factory_sim::plant::PlantEngine;
use factory_sim::scenario::{Scenario, ScenarioOverrides};
use shared::{DataType, QualityCode, SampleValue};
use std::collections::HashSet;

#[test]
fn plant_generates_multi_asset_mixed_types_and_scales_without_limits() {
    let scenario = Scenario::load("normal")
        .unwrap()
        .with_overrides(&ScenarioOverrides {
            tags: Some(35),
            ..Default::default()
        })
        .unwrap();

    let engine = PlantEngine::new(scenario);
    let tags = engine.tags();
    assert_eq!(tags.len(), 35);

    let unique_ids: HashSet<&str> = tags.iter().map(|t| t.tag.id.as_str()).collect();
    assert_eq!(unique_ids.len(), 35);

    assert!(tags.iter().any(|t| t.tag.data_type == DataType::Float));
    assert!(tags.iter().any(|t| t.tag.data_type == DataType::Integer));
    assert!(tags.iter().any(|t| t.tag.data_type == DataType::Boolean));
    assert!(tags.iter().any(|t| t.tag.data_type == DataType::String));

    // Multiple distinct parent Assets exist
    let assets: HashSet<&str> = tags
        .iter()
        .map(|t| {
            t.tag
                .asset_path
                .rsplit_once('/')
                .map(|(asset, _)| asset)
                .unwrap()
        })
        .collect();
    assert!(assets.len() >= 4);
}

#[test]
fn identical_seed_and_scenario_produce_repeatable_samples_and_faults() {
    let scenario = Scenario::load("degraded").unwrap();
    let mut engine_a = PlantEngine::new(scenario.clone());
    let mut engine_b = PlantEngine::new(scenario.clone());

    let mut other_seed = scenario.clone();
    other_seed.seed = scenario.seed + 1;
    let mut engine_c = PlantEngine::new(other_seed);

    let t0 = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
    let mut seq_a = Vec::new();
    let mut seq_b = Vec::new();
    let mut seq_c = Vec::new();

    for i in 0..40 {
        let ts = t0 + Duration::milliseconds(i * scenario.rate_ms as i64);
        seq_a.push(engine_a.step(ts));
        seq_b.push(engine_b.step(ts));
        seq_c.push(engine_c.step(ts));
    }

    assert_eq!(seq_a, seq_b, "identical seed+scenario must be deterministic");
    assert_ne!(seq_a, seq_c, "different seeds must diverge");
}

#[test]
fn interactive_commands_parse_cleanly() {
    assert_eq!(
        SimCommand::parse("set failure-rate 0.25").unwrap(),
        Some(SimCommand::SetFailureRate(0.25))
    );
    assert_eq!(
        SimCommand::parse("set spike-rate 0.1").unwrap(),
        Some(SimCommand::SetSpikeRate(0.1))
    );
    assert_eq!(
        SimCommand::parse("set fault-rate 0.05").unwrap(),
        Some(SimCommand::SetFaultRate(0.05))
    );
    assert!(SimCommand::help_text().contains("set fault-rate"));
    assert!(SimCommand::help_text().contains("Freeze Tag value at current Sample"));
    assert!(!SimCommand::help_text().contains("reading"));
    assert_eq!(
        SimCommand::parse("fault bad PlantA/Line1/Reactor1/Temperature").unwrap(),
        Some(SimCommand::InjectFault {
            target: FaultTarget::Tag("PlantA/Line1/Reactor1/Temperature".into()),
            fault: FaultKind::Bad,
        })
    );
    assert_eq!(
        SimCommand::parse("fault uncertain all").unwrap(),
        Some(SimCommand::InjectFault {
            target: FaultTarget::All,
            fault: FaultKind::Uncertain,
        })
    );
    assert_eq!(
        SimCommand::parse("fault spike PlantA/Line1/Reactor1/Pressure 120.5").unwrap(),
        Some(SimCommand::InjectFault {
            target: FaultTarget::Tag("PlantA/Line1/Reactor1/Pressure".into()),
            fault: FaultKind::Spike(Some(120.5)),
        })
    );
    assert_eq!(
        SimCommand::parse("fault freeze PlantA/Line1/Reactor1/Temperature").unwrap(),
        Some(SimCommand::InjectFault {
            target: FaultTarget::Tag("PlantA/Line1/Reactor1/Temperature".into()),
            fault: FaultKind::Freeze,
        })
    );
    assert_eq!(
        SimCommand::parse("clear all").unwrap(),
        Some(SimCommand::ClearFault {
            target: FaultTarget::All,
        })
    );
    assert_eq!(
        SimCommand::parse("disconnect 500").unwrap(),
        Some(SimCommand::Disconnect {
            duration_ms: Some(500),
        })
    );
    assert_eq!(
        SimCommand::parse("reconnect").unwrap(),
        Some(SimCommand::Reconnect)
    );
    assert_eq!(SimCommand::parse("   ").unwrap(), None);
    assert!(SimCommand::parse("not-a-valid-command").is_err());
}

#[test]
fn targeted_faults_and_live_rate_changes_affect_subsequent_steps() {
    let scenario = Scenario::load("normal")
        .unwrap()
        .with_overrides(&ScenarioOverrides {
            failure_rate: Some(0.0),
            spike_rate: Some(0.0),
            fault_rate: Some(0.0),
            drop_rate: Some(0.0),
            ..Default::default()
        })
        .unwrap();

    let mut engine = PlantEngine::new(scenario);
    let temp_id = engine.tags()[0].tag.id.clone();
    let t0 = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();

    // Baseline is Good
    let s0 = engine.step(t0);
    assert_eq!(s0[0].quality_code, QualityCode::Good);

    // Inject Bad Quality Code Fault
    engine
        .apply_command(&SimCommand::InjectFault {
            target: FaultTarget::Tag(temp_id.clone()),
            fault: FaultKind::Bad,
        })
        .unwrap();
    let s1 = engine.step(t0 + Duration::seconds(1));
    assert_eq!(s1[0].quality_code, QualityCode::Bad);

    // Inject Uncertain Quality Code Fault
    engine
        .apply_command(&SimCommand::InjectFault {
            target: FaultTarget::Tag(temp_id.clone()),
            fault: FaultKind::Uncertain,
        })
        .unwrap();
    let s2 = engine.step(t0 + Duration::seconds(2));
    assert_eq!(s2[0].quality_code, QualityCode::Uncertain);

    // Clear Fault -> returns to Good
    engine
        .apply_command(&SimCommand::ClearFault {
            target: FaultTarget::Tag(temp_id.clone()),
        })
        .unwrap();
    let s3 = engine.step(t0 + Duration::seconds(3));
    assert_eq!(s3[0].quality_code, QualityCode::Good);

    // Freeze Fault holds the exact value across ticks
    engine
        .apply_command(&SimCommand::InjectFault {
            target: FaultTarget::Tag(temp_id.clone()),
            fault: FaultKind::Freeze,
        })
        .unwrap();
    let s4 = engine.step(t0 + Duration::seconds(4));
    let s5 = engine.step(t0 + Duration::seconds(5));
    let s6 = engine.step(t0 + Duration::seconds(6));
    assert_eq!(s4[0].value, s5[0].value);
    assert_eq!(s5[0].value, s6[0].value);

    // Clear freeze, inject Spike with magnitude +500.0
    engine
        .apply_command(&SimCommand::ClearFault {
            target: FaultTarget::Tag(temp_id.clone()),
        })
        .unwrap();
    let baseline = match engine.step(t0 + Duration::seconds(7))[0].value {
        SampleValue::Float(v) => v,
        _ => panic!("expected float"),
    };
    engine
        .apply_command(&SimCommand::InjectFault {
            target: FaultTarget::Tag(temp_id.clone()),
            fault: FaultKind::Spike(Some(500.0)),
        })
        .unwrap();
    let spiked = match engine.step(t0 + Duration::seconds(8))[0].value {
        SampleValue::Float(v) => v,
        _ => panic!("expected float"),
    };
    assert!(
        spiked > baseline + 400.0,
        "expected spike ({spiked}) to exceed baseline ({baseline}) + 400"
    );

    // Live scenario parameter update: failure_rate = 1.0 makes next tick non-Good
    engine
        .apply_command(&SimCommand::SetFailureRate(1.0))
        .unwrap();
    let degraded = engine.step(t0 + Duration::seconds(9));
    assert!(degraded
        .iter()
        .all(|s| s.quality_code == QualityCode::Bad || s.quality_code == QualityCode::Uncertain));
}
