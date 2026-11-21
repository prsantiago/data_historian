//! Parameterized History Seeder for bulk-loading deterministic synthetic Samples
//! into a Historian Server over HTTP (gzip-compressed batches).

use std::collections::HashSet;
use std::io::Write;
use std::time::Duration as StdDuration;

use chrono::{DateTime, Duration, Utc};
use flate2::write::GzEncoder;
use flate2::Compression;
use reqwest::header::{CONTENT_ENCODING, CONTENT_TYPE};
use reqwest::StatusCode;
use shared::{
    Asset, DataType, IngestBatchRequest, IngestBatchResponse, QualityCode, Sample, SampleValue, Tag,
};
use thiserror::Error;

use crate::plant::PlantEngine;
use crate::scenario::Scenario;

/// Default number of Samples per gzip-compressed HTTP ingest batch.
pub const DEFAULT_SEED_BATCH_SIZE: usize = 5_000;

#[derive(Debug, Error)]
pub enum SeederError {
    #[error("invalid seeder parameter: {0}")]
    InvalidConfig(String),
    #[error("HTTP transport error: {0}")]
    Http(#[from] reqwest::Error),
    #[error("Historian Server returned HTTP {status} for {endpoint}: {body}")]
    HttpStatus {
        endpoint: String,
        status: u16,
        body: String,
    },
    #[error("failed to serialize or compress batch payload: {0}")]
    Serialization(String),
}

/// Optional deterministic sharp spike injected into the seeded history.
#[derive(Debug, Clone, PartialEq)]
pub struct SeedSpike {
    /// Target Tag ID; when `None`, targets the first `Float` Tag in the Scenario catalog.
    pub tag_id: Option<String>,
    /// Exact numeric spike value written with `Good` Quality Code at the midpoint tick.
    pub value: f64,
}

/// Configuration for running the History Seeder against a Historian Server.
#[derive(Debug, Clone)]
pub struct SeedConfig {
    pub historian_url: String,
    pub scenario: Scenario,
    pub duration_ms: u64,
    pub end_time: DateTime<Utc>,
    pub batch_size: usize,
    pub injected_spike: Option<SeedSpike>,
}

/// Summary report returned after History Seeder execution completes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeedReport {
    pub assets_registered: usize,
    pub tags_registered: usize,
    pub samples_generated: usize,
    pub samples_accepted: usize,
    pub batches_sent: usize,
    pub start_time: DateTime<Utc>,
    pub end_time: DateTime<Utc>,
    pub injected_spike_tag: Option<String>,
    pub injected_spike_timestamp: Option<DateTime<Utc>>,
}

/// Convert a positive finite number of days into milliseconds (no upper limit).
pub fn days_to_duration_ms(days: f64) -> Result<u64, SeederError> {
    if !days.is_finite() || days <= 0.0 {
        return Err(SeederError::InvalidConfig(format!(
            "days must be finite and > 0 (got {days})"
        )));
    }
    let ms = (days * 86_400_000.0).round();
    if !ms.is_finite() || ms < 1.0 || ms > u64::MAX as f64 {
        return Err(SeederError::InvalidConfig(format!(
            "days out of supported millisecond range: {days}"
        )));
    }
    Ok(ms as u64)
}

/// Parse a human-readable duration string (`ms`, `s`, `m`, `h`, `d`, `w`) into milliseconds.
pub fn parse_duration_ms(raw: &str) -> Result<u64, SeederError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(SeederError::InvalidConfig(
            "duration must not be empty".into(),
        ));
    }

    let (num_str, multiplier_ms) = if let Some(v) = trimmed.strip_suffix("ms") {
        (v, 1.0)
    } else if let Some(v) = trimmed.strip_suffix('s') {
        (v, 1_000.0)
    } else if let Some(v) = trimmed.strip_suffix('m') {
        (v, 60_000.0)
    } else if let Some(v) = trimmed.strip_suffix('h') {
        (v, 3_600_000.0)
    } else if let Some(v) = trimmed.strip_suffix('d') {
        (v, 86_400_000.0)
    } else if let Some(v) = trimmed.strip_suffix('w') {
        (v, 7.0 * 86_400_000.0)
    } else {
        return Err(SeederError::InvalidConfig(format!(
            "invalid duration '{raw}': expected suffix ms, s, m, h, d, or w"
        )));
    };

    let value = num_str.trim().parse::<f64>().map_err(|_| {
        SeederError::InvalidConfig(format!("invalid numeric value in duration '{raw}'"))
    })?;
    if !value.is_finite() || value <= 0.0 {
        return Err(SeederError::InvalidConfig(format!(
            "duration must be finite and > 0 (got '{raw}')"
        )));
    }

    let ms = (value * multiplier_ms).round();
    if !ms.is_finite() || ms < 1.0 || ms > u64::MAX as f64 {
        return Err(SeederError::InvalidConfig(format!(
            "duration '{raw}' out of supported millisecond range"
        )));
    }
    Ok(ms as u64)
}

/// Derive a parent-first ordered `Asset` hierarchy from Tag `asset_path` values
/// and return the Assets together with Tags linked to their owning `asset_id`.
pub fn derive_assets_and_tags(tags: &[Tag]) -> (Vec<Asset>, Vec<Tag>) {
    let mut seen_assets: HashSet<String> = HashSet::new();
    let mut assets: Vec<Asset> = Vec::new();
    let mut linked_tags: Vec<Tag> = Vec::with_capacity(tags.len());

    for tag in tags {
        let segments: Vec<&str> = tag
            .asset_path
            .split('/')
            .filter(|seg| !seg.is_empty())
            .collect();

        let mut parent_id: Option<String> = None;
        if segments.len() > 1 {
            // All segments except the final Tag leaf form the Asset hierarchy.
            let mut path_acc = String::new();
            for &seg in &segments[..segments.len() - 1] {
                if !path_acc.is_empty() {
                    path_acc.push('/');
                }
                path_acc.push_str(seg);

                if seen_assets.insert(path_acc.clone()) {
                    assets.push(Asset {
                        id: path_acc.clone(),
                        name: seg.to_owned(),
                        parent_id: parent_id.clone(),
                        asset_path: path_acc.clone(),
                    });
                }
                parent_id = Some(path_acc.clone());
            }
        }

        let mut linked = tag.clone();
        linked.asset_id = parent_id;
        linked_tags.push(linked);
    }

    (assets, linked_tags)
}

/// Execute the History Seeder: register Assets and Tags in the Historian Server,
/// then deterministically generate and bulk-ingest gzip-compressed Sample batches.
pub async fn run_seeder(config: &SeedConfig) -> Result<SeedReport, SeederError> {
    let base_url = config.historian_url.trim_end_matches('/');
    if base_url.is_empty() {
        return Err(SeederError::InvalidConfig(
            "historian_url must not be empty".into(),
        ));
    }
    if config.duration_ms == 0 {
        return Err(SeederError::InvalidConfig(
            "duration_ms must be >= 1".into(),
        ));
    }
    if config.batch_size == 0 {
        return Err(SeederError::InvalidConfig(
            "batch_size must be >= 1".into(),
        ));
    }
    config
        .scenario
        .validate()
        .map_err(|e| SeederError::InvalidConfig(e.to_string()))?;

    let client = reqwest::Client::builder()
        .connect_timeout(StdDuration::from_secs(10))
        .timeout(StdDuration::from_secs(60))
        .build()?;

    let mut engine = PlantEngine::new(config.scenario.clone());
    let raw_tags: Vec<Tag> = engine.tags().iter().map(|st| st.tag.clone()).collect();
    let (assets, linked_tags) = derive_assets_and_tags(&raw_tags);

    // 1. Register Assets parent-first (idempotent on HTTP 409 Conflict).
    for asset in &assets {
        let url = format!("{base_url}/api/v1/assets");
        let resp = client.post(&url).json(asset).send().await?;
        let status = resp.status();
        if !status.is_success() && status != StatusCode::CONFLICT {
            let body = resp.text().await.unwrap_or_default();
            return Err(SeederError::HttpStatus {
                endpoint: url,
                status: status.as_u16(),
                body,
            });
        }
    }

    // 2. Register Tags idempotently via upsert.
    for tag in &linked_tags {
        let url = format!("{base_url}/api/v1/tags");
        let resp = client.post(&url).json(tag).send().await?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(SeederError::HttpStatus {
                endpoint: url,
                status: status.as_u16(),
                body,
            });
        }
    }

    // 3. Resolve optional injected spike target.
    let resolved_spike_tag: Option<(String, f64)> = match &config.injected_spike {
        Some(spike) => {
            if !spike.value.is_finite() {
                return Err(SeederError::InvalidConfig(
                    "injected spike value must be finite".into(),
                ));
            }
            let target_id = match &spike.tag_id {
                Some(id) => {
                    if !linked_tags.iter().any(|t| t.id == *id) {
                        return Err(SeederError::InvalidConfig(format!(
                            "injected spike Tag '{id}' does not exist in seeded catalog"
                        )));
                    }
                    id.clone()
                }
                None => linked_tags
                    .iter()
                    .find(|t| t.data_type == DataType::Float)
                    .or_else(|| linked_tags.first())
                    .map(|t| t.id.clone())
                    .ok_or_else(|| {
                        SeederError::InvalidConfig("no Tags available for injected spike".into())
                    })?,
            };
            Some((target_id, spike.value))
        }
        None => None,
    };

    // 4. Generate Samples chronologically from start_time..=end_time and upload gzip batches.
    let rate_ms = config.scenario.rate_ms;
    let total_ticks = (config.duration_ms / rate_ms) + 1;
    let start_time = config.end_time - Duration::milliseconds(config.duration_ms as i64);
    let spike_tick = total_ticks / 2;
    let mut injected_spike_timestamp: Option<DateTime<Utc>> = None;

    let mut batch: Vec<Sample> = Vec::with_capacity(config.batch_size + linked_tags.len());
    let mut samples_generated: usize = 0;
    let mut samples_accepted: usize = 0;
    let mut batches_sent: usize = 0;

    let ingest_url = format!("{base_url}/api/v1/ingest");

    for tick in 0..total_ticks {
        let offset_ms = (tick * rate_ms).min(config.duration_ms);
        let ts = start_time + Duration::milliseconds(offset_ms as i64);
        let mut tick_samples = engine.step(ts);

        if tick == spike_tick {
            if let Some((ref target_tag, spike_val)) = resolved_spike_tag {
                for sample in &mut tick_samples {
                    if sample.tag_id == *target_tag {
                        sample.value = SampleValue::Float(spike_val);
                        sample.quality_code = QualityCode::Good;
                        injected_spike_timestamp = Some(ts);
                        break;
                    }
                }
            }
        }

        samples_generated += tick_samples.len();
        batch.extend(tick_samples);

        if batch.len() >= config.batch_size {
            let ack = post_gzip_batch(&client, &ingest_url, &batch).await?;
            samples_accepted += ack.accepted;
            batches_sent += 1;
            batch.clear();
        }
    }

    if !batch.is_empty() {
        let ack = post_gzip_batch(&client, &ingest_url, &batch).await?;
        samples_accepted += ack.accepted;
        batches_sent += 1;
        batch.clear();
    }

    Ok(SeedReport {
        assets_registered: assets.len(),
        tags_registered: linked_tags.len(),
        samples_generated,
        samples_accepted,
        batches_sent,
        start_time,
        end_time: config.end_time,
        injected_spike_tag: resolved_spike_tag.map(|(id, _)| id),
        injected_spike_timestamp,
    })
}

async fn post_gzip_batch(
    client: &reqwest::Client,
    ingest_url: &str,
    samples: &[Sample],
) -> Result<IngestBatchResponse, SeederError> {
    let payload = IngestBatchRequest {
        samples: samples.to_vec(),
    };
    let json_bytes =
        serde_json::to_vec(&payload).map_err(|e| SeederError::Serialization(e.to_string()))?;

    let mut encoder = GzEncoder::new(Vec::new(), Compression::fast());
    encoder
        .write_all(&json_bytes)
        .map_err(|e| SeederError::Serialization(e.to_string()))?;
    let compressed = encoder
        .finish()
        .map_err(|e| SeederError::Serialization(e.to_string()))?;

    let resp = client
        .post(ingest_url)
        .header(CONTENT_TYPE, "application/json")
        .header(CONTENT_ENCODING, "gzip")
        .body(compressed)
        .send()
        .await?;

    let status = resp.status();
    if !status.is_success() {
        let body = resp.text().await.unwrap_or_default();
        return Err(SeederError::HttpStatus {
            endpoint: ingest_url.to_owned(),
            status: status.as_u16(),
            body,
        });
    }

    let ack = resp.json::<IngestBatchResponse>().await?;
    Ok(ack)
}
