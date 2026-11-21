pub mod memory;
pub mod timescale;

use std::collections::HashMap;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use shared::{Asset, CollectorHealth, QualityCode, QualitySpan, Sample, SeriesSummary, Tag, TagId};
use thiserror::Error;

/// Maximum representative Samples emitted per Downsampling Bucket for valid values (`First`, `Min`, `Max`, `Last`).
pub const M4_POINTS_PER_BUCKET: usize = 4;

#[derive(Debug, Error)]
pub enum StorageError {
    #[error("conflict: {0}")]
    Conflict(String),
    #[error("not found: {0}")]
    NotFound(String),
    #[error("invalid input: {0}")]
    InvalidInput(String),
    #[error("storage backend error: {0}")]
    Backend(String),
}

/// Result of querying a Tag's time-series over `[start, end]` with optional Downsampling Buckets.
#[derive(Debug, Clone, PartialEq)]
pub struct DownsampledSeries {
    pub samples: Vec<Sample>,
    pub downsampled: bool,
    pub summary: SeriesSummary,
    pub quality_spans: Vec<QualitySpan>,
}

/// Computes `SeriesSummary` from raw chronological Samples, excluding `Bad` Quality Code
/// Samples from numeric `min`/`max` calculations.
pub(crate) fn compute_series_summary(samples: &[Sample]) -> SeriesSummary {
    let mut min: Option<f64> = None;
    let mut max: Option<f64> = None;
    let mut good_count = 0usize;
    let mut uncertain_count = 0usize;
    let mut bad_count = 0usize;

    for sample in samples {
        match sample.quality_code {
            QualityCode::Good => good_count += 1,
            QualityCode::Uncertain => uncertain_count += 1,
            QualityCode::Bad => bad_count += 1,
        }

        if sample.quality_code != QualityCode::Bad {
            if let Some(v) = sample.value.as_f64().filter(|v| v.is_finite()) {
                min = Some(match min {
                    Some(cur) => cur.min(v),
                    None => v,
                });
                max = Some(match max {
                    Some(cur) => cur.max(v),
                    None => v,
                });
            }
        }
    }

    SeriesSummary {
        min,
        max,
        last: samples.last().cloned(),
        good_count,
        uncertain_count,
        bad_count,
    }
}

/// Computes contiguous non-`Good` (`Bad` or `Uncertain`) Quality Code spans from chronological Samples.
pub(crate) fn compute_quality_spans(samples: &[Sample]) -> Vec<QualitySpan> {
    let mut spans: Vec<QualitySpan> = Vec::new();
    let mut active: Option<QualitySpan> = None;

    for sample in samples {
        match sample.quality_code {
            QualityCode::Good => {
                if let Some(span) = active.take() {
                    spans.push(span);
                }
            }
            quality @ (QualityCode::Bad | QualityCode::Uncertain) => match &mut active {
                Some(span) if span.quality_code == quality => {
                    span.end = sample.timestamp;
                    span.sample_count += 1;
                }
                _ => {
                    if let Some(prev) = active.take() {
                        spans.push(prev);
                    }
                    active = Some(QualitySpan {
                        quality_code: quality,
                        start: sample.timestamp,
                        end: sample.timestamp,
                        sample_count: 1,
                    });
                }
            },
        }
    }

    if let Some(span) = active {
        spans.push(span);
    }

    spans
}

/// Computes the ceiling bucket width in microseconds for slicing `[start, end]` into `max_buckets`.
/// Returns `None` if `start >= end` or `max_buckets == 0`.
pub(crate) fn bucket_width_micros(
    start: DateTime<Utc>,
    end: DateTime<Utc>,
    max_buckets: usize,
) -> Option<i64> {
    if max_buckets == 0 || start >= end {
        return None;
    }
    let span_us = (end - start).num_microseconds()?;
    if span_us <= 0 {
        return None;
    }
    let width = ((span_us as u128) + (max_buckets as u128) - 1) / (max_buckets as u128);
    Some(width.max(1) as i64)
}

/// Strict storage adapter trait for time-series Samples (ADR-0001).
#[async_trait]
pub trait TimeSeriesStore: Send + Sync {
    /// Persists a batch of Samples idempotently (no duplicate `(tag_id, timestamp)` rows).
    async fn ingest_samples(&self, samples: &[Sample]) -> Result<usize, StorageError>;

    /// Returns persisted Samples for `tag_id` within `[start, end]` inclusive in chronological order.
    async fn query_raw_samples(
        &self,
        tag_id: &str,
        start: DateTime<Utc>,
        end: DateTime<Utc>,
    ) -> Result<Vec<Sample>, StorageError>;

    /// Returns Samples for `tag_id` within `[start, end]` inclusive, reducing into
    /// `Min`/`Max`/`First`/`Last` Downsampling Buckets when `max_buckets` is set and the raw
    /// Sample count exceeds `max_buckets * 4`, while preserving brief spikes and `Bad` Quality Code gaps.
    async fn query_series(
        &self,
        tag_id: &str,
        start: DateTime<Utc>,
        end: DateTime<Utc>,
        max_buckets: Option<usize>,
    ) -> Result<DownsampledSeries, StorageError>;

    /// Returns the latest Sample (by timestamp) for each requested Tag ID that has at least one Sample.
    async fn query_latest_samples(
        &self,
        tag_ids: &[TagId],
    ) -> Result<HashMap<TagId, Sample>, StorageError>;
}

/// Strict storage adapter trait for Tag and Asset metadata (ADR-0001).
#[async_trait]
pub trait MetadataStore: Send + Sync {
    async fn create_asset(&self, asset: &Asset) -> Result<Asset, StorageError>;
    async fn get_asset(&self, asset_id: &str) -> Result<Option<Asset>, StorageError>;
    async fn list_assets(&self) -> Result<Vec<Asset>, StorageError>;
    async fn update_asset(&self, asset: &Asset) -> Result<Asset, StorageError>;
    async fn delete_asset(&self, asset_id: &str) -> Result<bool, StorageError>;

    async fn upsert_tag(&self, tag: &Tag) -> Result<Tag, StorageError>;
    async fn get_tag(&self, tag_id: &str) -> Result<Option<Tag>, StorageError>;
    async fn list_tags(&self) -> Result<Vec<Tag>, StorageError>;
    async fn delete_tag(&self, tag_id: &str) -> Result<bool, StorageError>;

    async fn upsert_collector_health(
        &self,
        health: &CollectorHealth,
    ) -> Result<CollectorHealth, StorageError>;
    async fn get_collector_health(
        &self,
        collector_id: &str,
    ) -> Result<Option<CollectorHealth>, StorageError>;
    async fn list_collector_health(&self) -> Result<Vec<CollectorHealth>, StorageError>;
}
