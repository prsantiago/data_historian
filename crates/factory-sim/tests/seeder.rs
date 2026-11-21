use std::sync::Arc;

use chrono::{Duration, TimeZone, Utc};
use factory_sim::{
    scenario::{Scenario, ScenarioOverrides},
    seeder::{
        days_to_duration_ms, derive_assets_and_tags, parse_duration_ms, run_seeder, SeedConfig,
        SeedSpike,
    },
};
use historian_server::{
    api::{build_router, AppState},
    storage::{memory::InMemoryStore, MetadataStore, TimeSeriesStore},
};
use shared::{QualityCode, SampleValue};
use tokio::net::TcpListener;

async fn spawn_historian(storage: Arc<InMemoryStore>) -> String {
    let router = build_router(
        AppState {
            ts_store: storage.clone(),
            metadata_store: storage,
        },
        None,
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    format!("http://{addr}")
}

#[test]
fn parses_arbitrary_durations_and_days_without_hardcoded_limits() {
    assert_eq!(parse_duration_ms("500ms").unwrap(), 500);
    assert_eq!(parse_duration_ms("30s").unwrap(), 30_000);
    assert_eq!(parse_duration_ms("15m").unwrap(), 900_000);
    assert_eq!(parse_duration_ms("6h").unwrap(), 21_600_000);
    assert_eq!(parse_duration_ms("7d").unwrap(), 7 * 86_400_000);
    assert_eq!(parse_duration_ms("365d").unwrap(), 365 * 86_400_000);
    assert_eq!(parse_duration_ms("2w").unwrap(), 14 * 86_400_000);
    assert_eq!(days_to_duration_ms(0.5).unwrap(), 43_200_000);
    assert_eq!(days_to_duration_ms(120.0).unwrap(), 120 * 86_400_000);

    assert!(parse_duration_ms("").is_err());
    assert!(parse_duration_ms("0d").is_err());
    assert!(parse_duration_ms("-5d").is_err());
    assert!(parse_duration_ms("7x").is_err());
    assert!(days_to_duration_ms(0.0).is_err());
    assert!(days_to_duration_ms(-1.0).is_err());
    assert!(days_to_duration_ms(f64::NAN).is_err());
}

#[test]
fn derives_ordered_asset_hierarchy_and_scales_to_arbitrary_tag_counts() {
    let scenario = Scenario::load("normal")
        .unwrap()
        .with_overrides(&ScenarioOverrides {
            tags: Some(150),
            ..Default::default()
        })
        .unwrap();
    let engine = factory_sim::plant::PlantEngine::new(scenario);
    let raw_tags: Vec<_> = engine.tags().iter().map(|st| st.tag.clone()).collect();

    let (assets, linked_tags) = derive_assets_and_tags(&raw_tags);
    assert_eq!(linked_tags.len(), 150);
    assert!(!assets.is_empty());

    // Every parent_id must appear earlier in `assets` than its child
    let mut seen = std::collections::HashSet::new();
    for asset in &assets {
        if let Some(parent_id) = &asset.parent_id {
            assert!(
                seen.contains(parent_id),
                "parent '{parent_id}' must precede child '{}'",
                asset.id
            );
        }
        seen.insert(asset.id.clone());
    }

    // Every Tag must be linked to an existing Asset
    for tag in &linked_tags {
        let asset_id = tag
            .asset_id
            .as_ref()
            .expect("Tag should be linked to parent Asset");
        assert!(
            seen.contains(asset_id),
            "Tag '{}' references missing Asset '{asset_id}'",
            tag.id
        );
    }
}

#[tokio::test]
async fn seeder_registers_assets_and_tags_and_loads_deterministic_multi_day_history() {
    let end_time = Utc.with_ymd_and_hms(2026, 5, 1, 0, 0, 0).unwrap();
    let scenario = Scenario::load("normal")
        .unwrap()
        .with_overrides(&ScenarioOverrides {
            tags: Some(6),
            rate_ms: Some(3_600_000), // 1h cadence across 7 days = 169 ticks * 6 tags = 1014 samples
            seed: Some(12345),
            failure_rate: Some(0.05),
            spike_rate: Some(0.02),
            ..Default::default()
        })
        .unwrap();

    // Run 1
    let store_a = Arc::new(InMemoryStore::new());
    let url_a = spawn_historian(store_a.clone()).await;
    let config_a = SeedConfig {
        historian_url: url_a.clone(),
        scenario: scenario.clone(),
        duration_ms: days_to_duration_ms(7.0).unwrap(),
        end_time,
        batch_size: 250,
        injected_spike: Some(SeedSpike {
            tag_id: Some("PlantA/Line1/Reactor1/Temperature".into()),
            value: 987.5,
        }),
    };
    let report_a = run_seeder(&config_a).await.expect("seeder run 1 should succeed");
    assert!(report_a.assets_registered > 0);
    assert_eq!(report_a.tags_registered, 6);
    assert_eq!(report_a.samples_generated, 169 * 6);
    assert_eq!(report_a.samples_accepted, 169 * 6);
    assert!(report_a.batches_sent >= 4);
    assert_eq!(
        report_a.injected_spike_tag.as_deref(),
        Some("PlantA/Line1/Reactor1/Temperature")
    );

    // Re-running against the same Historian Server is idempotent (no 409 Asset conflict failure)
    let report_a_rerun = run_seeder(&config_a)
        .await
        .expect("re-running seeder against existing Assets/Tags should be idempotent");
    assert_eq!(report_a_rerun.samples_generated, report_a.samples_generated);

    // Run 2 with identical seed into a fresh Historian Server must produce bit-identical Samples
    let store_b = Arc::new(InMemoryStore::new());
    let url_b = spawn_historian(store_b.clone()).await;
    let config_b = SeedConfig {
        historian_url: url_b,
        ..config_a
    };
    let report_b = run_seeder(&config_b).await.expect("seeder run 2 should succeed");
    assert_eq!(report_b.samples_generated, report_a.samples_generated);

    let tag_id = "PlantA/Line1/Reactor1/Temperature";
    let start_time = end_time - Duration::days(7);
    let samples_a = store_a
        .query_raw_samples(tag_id, start_time, end_time)
        .await
        .unwrap();
    let samples_b = store_b
        .query_raw_samples(tag_id, start_time, end_time)
        .await
        .unwrap();
    assert_eq!(samples_a.len(), 169);
    assert_eq!(samples_a, samples_b, "identical seed must be deterministic");

    // Verify injected sharp spike is present as a Good Sample
    assert!(
        samples_a.iter().any(|s| {
            s.quality_code == QualityCode::Good && s.value == SampleValue::Float(987.5)
        }),
        "injected sharp spike must be stored with Good Quality Code"
    );

    // Verify Assets and Tags are registered cleanly in MetadataStore
    let assets = store_a.list_assets().await.unwrap();
    let tags = store_a.list_tags().await.unwrap();
    assert!(!assets.is_empty());
    assert_eq!(tags.len(), 6);
    assert!(tags.iter().all(|t| t.asset_id.is_some()));
}

#[tokio::test]
async fn factory_sim_seed_cli_subcommand_loads_history_into_live_historian_server() {
    let store = Arc::new(InMemoryStore::new());
    let historian_url = spawn_historian(store.clone()).await;

    let bin = env!("CARGO_BIN_EXE_factory-sim");
    let output = tokio::process::Command::new(bin)
        .args([
            "seed",
            "--days",
            "3",
            "--tags",
            "4",
            "--rate-ms",
            "3600000",
            "--seed",
            "77",
            "--scenario",
            "normal",
            "--inject-spike",
            "PlantA/Line1/Reactor1/Temperature=420.5",
            "--historian-url",
            &historian_url,
            "--batch-size",
            "100",
        ])
        .output()
        .await
        .expect("failed to execute factory-sim binary");

    assert!(
        output.status.success(),
        "factory-sim seed exited with {:?}\nstdout:\n{}\nstderr:\n{}",
        output.status.code(),
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );

    let tags = store.list_tags().await.unwrap();
    assert_eq!(tags.len(), 4);

    let now = Utc::now();
    let start = now - Duration::days(4);
    let temp_samples = store
        .query_raw_samples("PlantA/Line1/Reactor1/Temperature", start, now + Duration::minutes(1))
        .await
        .unwrap();
    // 3 days at 1h cadence = 73 ticks
    assert_eq!(temp_samples.len(), 73);
    assert!(temp_samples.iter().any(|s| {
        s.quality_code == QualityCode::Good && s.value == SampleValue::Float(420.5)
    }));
}
