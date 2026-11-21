pub mod memory;
pub mod timescale;

use std::collections::HashMap;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use shared::{Asset, CollectorHealth, Sample, Tag, TagId};
use thiserror::Error;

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
    async fn list_collector_health(&self) -> Result<Vec<CollectorHealth>, StorageError>;
}
