use std::collections::{BTreeMap, HashMap};
use std::sync::{RwLock, RwLockReadGuard, RwLockWriteGuard};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use shared::{Asset, AssetId, CollectorHealth, CollectorId, QualityCode, Sample, Tag, TagId};

use super::{
    bucket_width_micros, compute_quality_spans, compute_series_summary, DownsampledSeries,
    MetadataStore, StorageError, TimeSeriesStore, M4_POINTS_PER_BUCKET,
};

type SampleSeriesMap = HashMap<TagId, BTreeMap<DateTime<Utc>, Sample>>;

#[derive(Debug, Default)]
pub struct InMemoryStore {
    samples: RwLock<SampleSeriesMap>,
    assets: RwLock<BTreeMap<AssetId, Asset>>,
    tags: RwLock<BTreeMap<TagId, Tag>>,
    collectors: RwLock<BTreeMap<CollectorId, CollectorHealth>>,
}

fn read_lock<T>(lock: &RwLock<T>) -> Result<RwLockReadGuard<'_, T>, StorageError> {
    lock.read()
        .map_err(|e| StorageError::Backend(format!("lock poisoned: {e}")))
}

fn write_lock<T>(lock: &RwLock<T>) -> Result<RwLockWriteGuard<'_, T>, StorageError> {
    lock.write()
        .map_err(|e| StorageError::Backend(format!("lock poisoned: {e}")))
}

impl InMemoryStore {
    pub fn new() -> Self {
        Self::default()
    }

    fn read_samples(&self) -> Result<RwLockReadGuard<'_, SampleSeriesMap>, StorageError> {
        read_lock(&self.samples)
    }

    fn write_samples(&self) -> Result<RwLockWriteGuard<'_, SampleSeriesMap>, StorageError> {
        write_lock(&self.samples)
    }

    fn read_assets(&self) -> Result<RwLockReadGuard<'_, BTreeMap<AssetId, Asset>>, StorageError> {
        read_lock(&self.assets)
    }

    fn write_assets(&self) -> Result<RwLockWriteGuard<'_, BTreeMap<AssetId, Asset>>, StorageError> {
        write_lock(&self.assets)
    }

    fn read_tags(&self) -> Result<RwLockReadGuard<'_, BTreeMap<TagId, Tag>>, StorageError> {
        read_lock(&self.tags)
    }

    fn write_tags(&self) -> Result<RwLockWriteGuard<'_, BTreeMap<TagId, Tag>>, StorageError> {
        write_lock(&self.tags)
    }

    fn read_collectors(
        &self,
    ) -> Result<RwLockReadGuard<'_, BTreeMap<CollectorId, CollectorHealth>>, StorageError> {
        read_lock(&self.collectors)
    }

    fn write_collectors(
        &self,
    ) -> Result<RwLockWriteGuard<'_, BTreeMap<CollectorId, CollectorHealth>>, StorageError> {
        write_lock(&self.collectors)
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
        let mut guard = self.write_samples()?;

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

        let guard = self.read_samples()?;

        let Some(series) = guard.get(tag_id) else {
            return Ok(Vec::new());
        };

        Ok(series.range(start..=end).map(|(_, s)| s.clone()).collect())
    }

    async fn query_series(
        &self,
        tag_id: &str,
        start: DateTime<Utc>,
        end: DateTime<Utc>,
        max_buckets: Option<usize>,
    ) -> Result<DownsampledSeries, StorageError> {
        if max_buckets == Some(0) {
            return Err(StorageError::InvalidInput(
                "max_buckets must be >= 1".to_string(),
            ));
        }

        let raw = self.query_raw_samples(tag_id, start, end).await?;
        let summary = compute_series_summary(&raw);
        let quality_spans = compute_quality_spans(&raw);

        let Some(max_b) = max_buckets else {
            return Ok(DownsampledSeries {
                samples: raw,
                downsampled: false,
                summary,
                quality_spans,
            });
        };

        if raw.len() <= max_b.saturating_mul(M4_POINTS_PER_BUCKET) {
            return Ok(DownsampledSeries {
                samples: raw,
                downsampled: false,
                summary,
                quality_spans,
            });
        }

        let Some(width_us) = bucket_width_micros(start, end, max_b) else {
            return Ok(DownsampledSeries {
                samples: raw,
                downsampled: false,
                summary,
                quality_spans,
            });
        };

        #[derive(Default)]
        struct BucketAcc<'a> {
            first_valid: Option<&'a Sample>,
            last_valid: Option<&'a Sample>,
            min_valid: Option<(f64, &'a Sample)>,
            max_valid: Option<(f64, &'a Sample)>,
            first_bad: Option<&'a Sample>,
            last_bad: Option<&'a Sample>,
        }

        let max_bucket_idx = (max_b - 1) as i64;
        let mut buckets: BTreeMap<i64, BucketAcc<'_>> = BTreeMap::new();

        for sample in &raw {
            let offset_us = (sample.timestamp - start).num_microseconds().unwrap_or(0).max(0);
            let bucket_idx = (offset_us / width_us).min(max_bucket_idx);
            let acc = buckets.entry(bucket_idx).or_default();

            if sample.quality_code == QualityCode::Bad {
                if acc.first_bad.is_none() {
                    acc.first_bad = Some(sample);
                }
                acc.last_bad = Some(sample);
            } else {
                if acc.first_valid.is_none() {
                    acc.first_valid = Some(sample);
                }
                acc.last_valid = Some(sample);

                if let Some(v) = sample.value.as_f64().filter(|v| v.is_finite()) {
                    if acc.min_valid.map_or(true, |(cur, _)| v < cur) {
                        acc.min_valid = Some((v, sample));
                    }
                    if acc.max_valid.map_or(true, |(cur, _)| v > cur) {
                        acc.max_valid = Some((v, sample));
                    }
                }
            }
        }

        let mut selected: BTreeMap<DateTime<Utc>, Sample> = BTreeMap::new();
        for acc in buckets.into_values() {
            for candidate in [
                acc.first_valid,
                acc.last_valid,
                acc.min_valid.map(|(_, s)| s),
                acc.max_valid.map(|(_, s)| s),
                acc.first_bad,
                acc.last_bad,
            ]
            .into_iter()
            .flatten()
            {
                selected
                    .entry(candidate.timestamp)
                    .or_insert_with(|| candidate.clone());
            }
        }

        Ok(DownsampledSeries {
            samples: selected.into_values().collect(),
            downsampled: true,
            summary,
            quality_spans,
        })
    }

    async fn query_latest_samples(
        &self,
        tag_ids: &[TagId],
    ) -> Result<HashMap<TagId, Sample>, StorageError> {
        if tag_ids.is_empty() {
            return Ok(HashMap::new());
        }

        let guard = self.read_samples()?;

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
        let mut assets = self.write_assets()?;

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
        let assets = self.read_assets()?;
        Ok(assets.get(asset_id).cloned())
    }

    async fn list_assets(&self) -> Result<Vec<Asset>, StorageError> {
        let assets = self.read_assets()?;
        let mut list: Vec<Asset> = assets.values().cloned().collect();
        list.sort_by(|a, b| a.asset_path.cmp(&b.asset_path).then_with(|| a.id.cmp(&b.id)));
        Ok(list)
    }

    async fn update_asset(&self, asset: &Asset) -> Result<Asset, StorageError> {
        let mut assets = self.write_assets()?;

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
        let mut assets = self.write_assets()?;
        let mut tags = self.write_tags()?;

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
        let assets = self.read_assets()?;
        let mut tags = self.write_tags()?;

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
        let guard = self.read_tags()?;
        Ok(guard.get(tag_id).cloned())
    }

    async fn list_tags(&self) -> Result<Vec<Tag>, StorageError> {
        let guard = self.read_tags()?;
        let mut list: Vec<Tag> = guard.values().cloned().collect();
        list.sort_by(|a, b| a.asset_path.cmp(&b.asset_path).then_with(|| a.id.cmp(&b.id)));
        Ok(list)
    }

    async fn delete_tag(&self, tag_id: &str) -> Result<bool, StorageError> {
        let mut guard = self.write_tags()?;
        Ok(guard.remove(tag_id).is_some())
    }

    async fn upsert_collector_health(
        &self,
        health: &CollectorHealth,
    ) -> Result<CollectorHealth, StorageError> {
        let mut guard = self.write_collectors()?;
        guard.insert(health.collector_id.clone(), health.clone());
        Ok(health.clone())
    }

    async fn get_collector_health(
        &self,
        collector_id: &str,
    ) -> Result<Option<CollectorHealth>, StorageError> {
        let guard = self.read_collectors()?;
        Ok(guard.get(collector_id).cloned())
    }

    async fn list_collector_health(&self) -> Result<Vec<CollectorHealth>, StorageError> {
        let guard = self.read_collectors()?;
        Ok(guard.values().cloned().collect())
    }
}
