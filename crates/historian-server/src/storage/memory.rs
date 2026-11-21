use std::collections::{BTreeMap, HashMap};
use std::sync::RwLock;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use shared::{Sample, Tag, TagId};

use super::{MetadataStore, StorageError, TimeSeriesStore};

#[derive(Debug, Default)]
pub struct InMemoryStore {
    samples: RwLock<HashMap<TagId, BTreeMap<DateTime<Utc>, Sample>>>,
    tags: RwLock<BTreeMap<TagId, Tag>>,
}

impl InMemoryStore {
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl TimeSeriesStore for InMemoryStore {
    async fn ingest_samples(&self, samples: &[Sample]) -> Result<usize, StorageError> {
        let mut guard = self
            .samples
            .write()
            .map_err(|e| StorageError::Backend(format!("lock poisoned: {e}")))?;

        for sample in samples {
            guard
                .entry(sample.tag_id.clone())
                .or_default()
                .insert(sample.timestamp, sample.clone());
        }

        Ok(samples.len())
    }

    async fn query_raw_samples(
        &self,
        tag_id: &str,
        start: DateTime<Utc>,
        end: DateTime<Utc>,
    ) -> Result<Vec<Sample>, StorageError> {
        if start > end {
            return Ok(Vec::new());
        }

        let guard = self
            .samples
            .read()
            .map_err(|e| StorageError::Backend(format!("lock poisoned: {e}")))?;

        let Some(series) = guard.get(tag_id) else {
            return Ok(Vec::new());
        };

        Ok(series.range(start..=end).map(|(_, s)| s.clone()).collect())
    }
}

#[async_trait]
impl MetadataStore for InMemoryStore {
    async fn upsert_tag(&self, tag: &Tag) -> Result<Tag, StorageError> {
        let mut guard = self
            .tags
            .write()
            .map_err(|e| StorageError::Backend(format!("lock poisoned: {e}")))?;
        guard.insert(tag.id.clone(), tag.clone());
        Ok(tag.clone())
    }

    async fn get_tag(&self, tag_id: &str) -> Result<Option<Tag>, StorageError> {
        let guard = self
            .tags
            .read()
            .map_err(|e| StorageError::Backend(format!("lock poisoned: {e}")))?;
        Ok(guard.get(tag_id).cloned())
    }

    async fn list_tags(&self) -> Result<Vec<Tag>, StorageError> {
        let guard = self
            .tags
            .read()
            .map_err(|e| StorageError::Backend(format!("lock poisoned: {e}")))?;
        Ok(guard.values().cloned().collect())
    }
}
