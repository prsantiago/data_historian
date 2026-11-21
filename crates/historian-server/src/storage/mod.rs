pub mod memory;
pub mod timescale;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use shared::{Sample, Tag};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum StorageError {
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
}

/// Strict storage adapter trait for Tag and Asset metadata (ADR-0001).
#[async_trait]
pub trait MetadataStore: Send + Sync {
    async fn upsert_tag(&self, tag: &Tag) -> Result<Tag, StorageError>;
    async fn get_tag(&self, tag_id: &str) -> Result<Option<Tag>, StorageError>;
    async fn list_tags(&self) -> Result<Vec<Tag>, StorageError>;
}
