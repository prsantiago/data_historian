use factory_sim::scenario::{Scenario, ScenarioOverrides};

#[test]
fn preset_scenarios_load_with_distinct_profiles() {
    let normal = Scenario::load("normal").expect("normal preset should load");
    let noisy = Scenario::load("noisy").expect("noisy preset should load");
    let degraded = Scenario::load("degraded").expect("degraded preset should load");

    assert_eq!(normal.name, "normal");
    assert_eq!(noisy.name, "noisy");
    assert_eq!(degraded.name, "degraded");

    assert!(normal.tags >= 8);
    assert!(normal.rate_ms > 0);
    assert!(noisy.jitter_scale > normal.jitter_scale);
    assert!(noisy.spike_rate > normal.spike_rate);
    assert!(degraded.failure_rate > normal.failure_rate);
    assert!(degraded.drop_rate > normal.drop_rate);
}

#[test]
fn custom_toml_scenario_loads_from_file_and_merges_cli_overrides() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("custom.toml");
    std::fs::write(
        &path,
        r#"
name = "pilot-line"
tags = 24
rate_ms = 500
seed = 99
jitter_scale = 1.5
fault_rate = 0.02
failure_rate = 0.05
spike_rate = 0.03
drop_rate = 0.01
"#,
    )
    .expect("write toml");

    let loaded = Scenario::load(path.to_str().unwrap()).expect("load custom toml");
    assert_eq!(loaded.name, "pilot-line");
    assert_eq!(loaded.tags, 24);
    assert_eq!(loaded.rate_ms, 500);
    assert_eq!(loaded.seed, 99);
    assert!((loaded.jitter_scale - 1.5).abs() < f64::EPSILON);
    assert!((loaded.fault_rate - 0.02).abs() < f64::EPSILON);

    let merged = loaded
        .with_overrides(&ScenarioOverrides {
            tags: Some(250),
            rate_ms: Some(25),
            seed: Some(7),
            fault_rate: Some(0.1),
            failure_rate: Some(0.2),
            spike_rate: Some(0.15),
            drop_rate: Some(0.05),
        })
        .expect("overrides should be valid");

    assert_eq!(merged.tags, 250);
    assert_eq!(merged.rate_ms, 25);
    assert_eq!(merged.seed, 7);
    assert!((merged.fault_rate - 0.1).abs() < f64::EPSILON);
    assert!((merged.failure_rate - 0.2).abs() < f64::EPSILON);
    assert!((merged.spike_rate - 0.15).abs() < f64::EPSILON);
    assert!((merged.drop_rate - 0.05).abs() < f64::EPSILON);
}

#[test]
fn invalid_scenario_parameters_are_rejected() {
    let base = Scenario::default();
    assert!(base
        .clone()
        .with_overrides(&ScenarioOverrides {
            tags: Some(0),
            ..Default::default()
        })
        .is_err());
    assert!(base
        .clone()
        .with_overrides(&ScenarioOverrides {
            rate_ms: Some(0),
            ..Default::default()
        })
        .is_err());
    assert!(base
        .with_overrides(&ScenarioOverrides {
            failure_rate: Some(1.5),
            ..Default::default()
        })
        .is_err());
}
