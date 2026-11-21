use std::collections::{BTreeMap, HashMap};
use std::sync::RwLock;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use shared::{Asset, AssetId, CollectorHealth, CollectorId, Sample, Tag, TagId};

use super::{MetadataStore, StorageError, TimeSeriesStore};

#[derive(Debug, Default)]
pub struct InMemoryStore {
    samples: RwLock<HashMap<TagId, BTreeMap<DateTime<Utc>, Sample>>>,
    assets: RwLock<BTreeMap<AssetId, Asset>>,
    tags: RwLock<BTreeMap<TagId, Tag>>,
    collectors: RwLock<BTreeMap<CollectorId, CollectorHealth>>,
}

impl InMemoryStore {
    pub fn new() -> Self {
        Self::default()
    }
}

fn creates_asset_cycle(
    assets: &BTreeMap<AssetId, Asset>,
    asset_id: &str,
    new_parent_id: Option<&str>,
) -> bool {
    let mut current = new_parent_id;
    while let Some(pid) = current {
        if pid == asset_id {
            return true;
        }
        current = assets.get(pid).and_then(|a| a.parent_id.as_deref());
    }
    false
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

    async fn query_latest_samples(
        &self,
        tag_ids: &[TagId],
    ) -> Result<HashMap<TagId, Sample>, StorageError> {
        if tag_ids.is_empty() {
            return Ok(HashMap::new());
        }

        let guard = self
            .samples
            .read()
            .map_err(|e| StorageError::Backend(format!("lock poisoned: {e}")))?;

        let mut latest = HashMap::new();
        for tag_id in tag_ids {
            if let Some(series) = guard.get(tag_id) {
                if let Some((_, sample)) = series.iter().next_back() {
                    latest.insert(tag_id.clone(), sample.clone());
                }
            }
        }
        Ok(latest)
    }
}

#[async_trait]
impl MetadataStore for InMemoryStore {
    async fn create_asset(&self, asset: &Asset) -> Result<Asset, StorageError> {
        let mut assets = self
            .assets
            .write()
            .map_err(|e| StorageError::Backend(format!("lock poisoned: {e}")))?;

        if assets.contains_key(&asset.id) {
            return Err(StorageError::Conflict(format!(
                "asset id '{}' already exists",
                asset.id
            )));
        }

        if assets.values().any(|a| a.asset_path == asset.asset_path) {
            return Err(StorageError::Conflict(format!(
                "asset_path '{}' already exists",
                asset.asset_path
            )));
        }

        if let Some(parent_id) = asset.parent_id.as_deref() {
            if parent_id == asset.id {
                return Err(StorageError::InvalidInput(
                    "asset cannot be its own parent".to_string(),
                ));
            }
            if !assets.contains_key(parent_id) {
                return Err(StorageError::InvalidInput(format!(
                    "parent asset '{}' does not exist",
                    parent_id
                )));
            }
        }

        assets.insert(asset.id.clone(), asset.clone());
        Ok(asset.clone())
    }

    async fn get_asset(&self, asset_id: &str) -> Result<Option<Asset>, StorageError> {
        let assets = self
            .assets
            .read()
            .map_err(|e| StorageError::Backend(format!("lock poisoned: {e}")))?;
        Ok(assets.get(asset_id).cloned())
    }

    async fn list_assets(&self) -> Result<Vec<Asset>, StorageError> {
        let assets = self
            .assets
            .read()
            .map_err(|e| StorageError::Backend(format!("lock poisoned: {e}")))?;
        let mut list: Vec<Asset> = assets.values().cloned().collect();
        list.sort_by(|a, b| a.asset_path.cmp(&b.asset_path).then_with(|| a.id.cmp(&b.id)));
        Ok(list)
    }

    async fn update_asset(&self, asset: &Asset) -> Result<Asset, StorageError> {
        let mut assets = self
            .assets
            .write()
            .map_err(|e| StorageError::Backend(format!("lock poisoned: {e}")))?;

        if !assets.contains_key(&asset.id) {
            return Err(StorageError::NotFound(format!(
                "asset '{}' not found",
                asset.id
            )));
        }

        if assets
            .values()
            .any(|a| a.id != asset.id && a.asset_path == asset.asset_path)
        {
            return Err(StorageError::Conflict(format!(
                "asset_path '{}' already exists",
                asset.asset_path
            )));
        }

        if let Some(parent_id) = asset.parent_id.as_deref() {
            if !assets.contains_key(parent_id) {
                return Err(StorageError::InvalidInput(format!(
                    "parent asset '{}' does not exist",
                    parent_id
                )));
            }
            if creates_asset_cycle(&assets, &asset.id, Some(parent_id)) {
                return Err(StorageError::InvalidInput(
                    "cannot set parent_id to self or a descendant asset".to_string(),
                ));
            }
        }

        assets.insert(asset.id.clone(), asset.clone());
        Ok(asset.clone())
    }

    async fn delete_asset(&self, asset_id: &str) -> Result<bool, StorageError> {
        let mut assets = self
            .assets
            .write()
            .map_err(|e| StorageError::Backend(format!("lock poisoned: {e}")))?;
        let mut tags = self
            .tags
            .write()
            .map_err(|e| StorageError::Backend(format!("lock poisoned: {e}")))?;

        if !assets.contains_key(asset_id) {
            return Ok(false);
        }

        if assets
            .values()
            .any(|a| a.parent_id.as_deref() == Some(asset_id))
        {
            return Err(StorageError::Conflict(format!(
                "cannot delete asset '{}' because it has child assets",
                asset_id
            )));
        }

        assets.remove(asset_id);
        for tag in tags.values_mut() {
            if tag.asset_id.as_deref() == Some(asset_id) {
                tag.asset_id = None;
            }
        }
        Ok(true)
    }

    async fn upsert_tag(&self, tag: &Tag) -> Result<Tag, StorageError> {
        let assets = self
            .assets
            .read()
            .map_err(|e| StorageError::Backend(format!("lock poisoned: {e}")))?;
        let mut tags = self
            .tags
            .write()
            .map_err(|e| StorageError::Backend(format!("lock poisoned: {e}")))?;

        if let Some(asset_id) = tag.asset_id.as_deref() {
            if !assets.contains_key(asset_id) {
                return Err(StorageError::InvalidInput(format!(
                    "asset '{}' does not exist",
                    asset_id
                )));
            }
        }

        if tags
            .values()
            .any(|existing| existing.id != tag.id && existing.asset_path == tag.asset_path)
        {
            return Err(StorageError::Conflict(format!(
                "tag asset_path '{}' already exists",
                tag.asset_path
            )));
        }

        tags.insert(tag.id.clone(), tag.clone());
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
        let mut list: Vec<Tag> = guard.values().cloned().collect();
        list.sort_by(|a, b| a.asset_path.cmp(&b.asset_path).then_with(|| a.id.cmp(&b.id)));
        Ok(list)
    }

    async fn delete_tag(&self, tag_id: &str) -> Result<bool, StorageError> {
        let mut guard = self
            .tags
            .write()
            .map_err(|e| StorageError::Backend(format!("lock poisoned: {e}")))?;
        Ok(guard.remove(tag_id).is_some())
    }

    async fn upsert_collector_health(
        &self,
        health: &CollectorHealth,
    ) -> Result<CollectorHealth, StorageError> {
        let mut guard = self
            .collectors
            .write()
            .map_err(|e| StorageError::Backend(format!("lock poisoned: {e}")))?;
        guard.insert(health.collector_id.clone(), health.clone());
        Ok(health.clone())
    }

    async fn list_collector_health(&self) -> Result<Vec<CollectorHealth>, StorageError> {
        let guard = self
            .collectors
            .read()
            .map_err(|e| StorageError::Backend(format!("lock poisoned: {e}")))?;
        Ok(guard.values().cloned().collect())
    }
}
