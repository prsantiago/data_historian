use std::collections::HashMap;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use shared::{
    Asset, CollectorHealth, CollectorStatus, DataType, InterpolationMode, QualityCode, Sample,
    SampleValue, Tag, TagId,
};
use sqlx::{PgPool, Row};

use super::{MetadataStore, StorageError, TimeSeriesStore};

/// TimescaleDB implementation of `TimeSeriesStore` and `MetadataStore` (ADR-0001).
/// All PostgreSQL/TimescaleDB SQL and `sqlx` types are strictly confined to this module.
#[derive(Debug, Clone)]
pub struct TimescaleStore {
    pool: PgPool,
}

impl TimescaleStore {
    pub async fn connect(database_url: &str) -> Result<Self, StorageError> {
        let pool = PgPool::connect(database_url)
            .await
            .map_err(|e| StorageError::Backend(format!("failed to connect to TimescaleDB: {e}")))?;
        let store = Self { pool };
        store.run_migrations().await?;
        Ok(store)
    }

    pub async fn run_migrations(&self) -> Result<(), StorageError> {
        sqlx::migrate!("./migrations")
            .run(&self.pool)
            .await
            .map_err(|e| StorageError::Backend(format!("failed to run migrations: {e}")))
    }
}

fn map_write_err(context: &str, err: sqlx::Error) -> StorageError {
    if let sqlx::Error::Database(db_err) = &err {
        match db_err.code().as_deref() {
            Some("23505") => {
                return StorageError::Conflict(format!("{context}: {}", db_err.message()));
            }
            Some("23503") => {
                return StorageError::InvalidInput(format!("{context}: {}", db_err.message()));
            }
            _ => {}
        }
    }
    StorageError::Backend(format!("{context}: {err}"))
}

fn map_delete_err(context: &str, err: sqlx::Error) -> StorageError {
    if let sqlx::Error::Database(db_err) = &err {
        if db_err.code().as_deref() == Some("23503") {
            return StorageError::Conflict(format!("{context}: {}", db_err.message()));
        }
    }
    StorageError::Backend(format!("{context}: {err}"))
}

fn quality_to_str(q: QualityCode) -> &'static str {
    match q {
        QualityCode::Good => "Good",
        QualityCode::Uncertain => "Uncertain",
        QualityCode::Bad => "Bad",
    }
}

fn str_to_quality(s: &str) -> Result<QualityCode, StorageError> {
    match s {
        "Good" => Ok(QualityCode::Good),
        "Uncertain" => Ok(QualityCode::Uncertain),
        "Bad" => Ok(QualityCode::Bad),
        other => Err(StorageError::Backend(format!(
            "unknown quality_code in database: {other}"
        ))),
    }
}

fn data_type_to_str(dt: DataType) -> &'static str {
    match dt {
        DataType::Float => "float",
        DataType::Integer => "integer",
        DataType::Boolean => "boolean",
        DataType::String => "string",
    }
}

fn str_to_data_type(s: &str) -> Result<DataType, StorageError> {
    match s {
        "float" => Ok(DataType::Float),
        "integer" => Ok(DataType::Integer),
        "boolean" => Ok(DataType::Boolean),
        "string" => Ok(DataType::String),
        other => Err(StorageError::Backend(format!(
            "unknown data_type in database: {other}"
        ))),
    }
}

fn interpolation_to_str(mode: InterpolationMode) -> &'static str {
    match mode {
        InterpolationMode::Linear => "linear",
        InterpolationMode::Step => "step",
    }
}

fn str_to_interpolation(s: &str) -> Result<InterpolationMode, StorageError> {
    match s {
        "linear" => Ok(InterpolationMode::Linear),
        "step" => Ok(InterpolationMode::Step),
        other => Err(StorageError::Backend(format!(
            "unknown interpolation_mode in database: {other}"
        ))),
    }
}

fn collector_status_to_str(status: CollectorStatus) -> &'static str {
    match status {
        CollectorStatus::Online => "Online",
        CollectorStatus::ReplayingBacklog => "ReplayingBacklog",
        CollectorStatus::Offline => "Offline",
    }
}

fn str_to_collector_status(s: &str) -> Result<CollectorStatus, StorageError> {
    match s {
        "Online" => Ok(CollectorStatus::Online),
        "ReplayingBacklog" => Ok(CollectorStatus::ReplayingBacklog),
        "Offline" => Ok(CollectorStatus::Offline),
        other => Err(StorageError::Backend(format!(
            "unknown collector status in database: {other}"
        ))),
    }
}

fn row_to_collector_health(row: &sqlx::postgres::PgRow) -> Result<CollectorHealth, StorageError> {
    let status_str: String = row.get("status");
    let backlog_count: i64 = row.get("backlog_count");
    let buffer_disk_bytes: i64 = row.get("buffer_disk_bytes");
    let evicted_samples: i64 = row.get("evicted_samples");

    Ok(CollectorHealth {
        collector_id: row.get("collector_id"),
        status: str_to_collector_status(&status_str)?,
        samples_per_sec: row.get("samples_per_sec"),
        backlog_count: backlog_count.max(0) as u64,
        buffer_disk_bytes: buffer_disk_bytes.max(0) as u64,
        source_connected: row.get("source_connected"),
        last_ack_at: row.get("last_ack_at"),
        last_heartbeat_at: row.get("last_heartbeat_at"),
        evicted_samples: evicted_samples.max(0) as u64,
    })
}

fn row_to_sample(row: &sqlx::postgres::PgRow) -> Result<Sample, StorageError> {
    let value_type: String = row.get("value_type");
    let value = match value_type.as_str() {
        "float" => SampleValue::Float(
            row.get::<Option<f64>, _>("value_float")
                .ok_or_else(|| StorageError::Backend("missing value_float for float sample".into()))?,
        ),
        "integer" => SampleValue::Integer(
            row.get::<Option<i64>, _>("value_int")
                .ok_or_else(|| StorageError::Backend("missing value_int for integer sample".into()))?,
        ),
        "boolean" => SampleValue::Boolean(
            row.get::<Option<bool>, _>("value_bool")
                .ok_or_else(|| StorageError::Backend("missing value_bool for boolean sample".into()))?,
        ),
        "string" => SampleValue::String(
            row.get::<Option<String>, _>("value_string")
                .ok_or_else(|| StorageError::Backend("missing value_string for string sample".into()))?,
        ),
        other => {
            return Err(StorageError::Backend(format!(
                "unknown value_type in database: {other}"
            )))
        }
    };

    let quality_str: String = row.get("quality_code");
    let raw_status: Option<i64> = row.get("raw_status_code");

    Ok(Sample {
        tag_id: row.get("tag_id"),
        timestamp: row.get("timestamp"),
        value,
        quality_code: str_to_quality(&quality_str)?,
        raw_status_code: raw_status.map(|v| v as u32),
    })
}

fn row_to_asset(row: &sqlx::postgres::PgRow) -> Asset {
    Asset {
        id: row.get("id"),
        name: row.get("name"),
        parent_id: row.get("parent_id"),
        asset_path: row.get("asset_path"),
    }
}

fn row_to_tag(row: &sqlx::postgres::PgRow) -> Result<Tag, StorageError> {
    let data_type: String = row.get("data_type");
    let interpolation_mode: String = row.get("interpolation_mode");
    let heartbeat_interval_ms: i64 = row.get("heartbeat_interval_ms");

    Ok(Tag {
        id: row.get("id"),
        name: row.get("name"),
        asset_id: row.get("asset_id"),
        asset_path: row.get("asset_path"),
        engineering_unit: row.get("engineering_unit"),
        data_type: str_to_data_type(&data_type)?,
        interpolation_mode: str_to_interpolation(&interpolation_mode)?,
        deadband: row.get("deadband"),
        heartbeat_interval_ms: heartbeat_interval_ms.max(0) as u64,
        source_address: row.get("source_address"),
    })
}

#[async_trait]
impl TimeSeriesStore for TimescaleStore {
    async fn ingest_samples(&self, samples: &[Sample]) -> Result<usize, StorageError> {
        if samples.is_empty() {
            return Ok(0);
        }

        // Deduplicate within the same batch on (tag_id, timestamp) so PostgreSQL
        // ON CONFLICT DO UPDATE never hits the same key twice in one statement.
        let mut deduped: HashMap<(&str, DateTime<Utc>), &Sample> =
            HashMap::with_capacity(samples.len());
        for sample in samples {
            deduped.insert((sample.tag_id.as_str(), sample.timestamp), sample);
        }

        let len = deduped.len();
        let mut tag_ids = Vec::with_capacity(len);
        let mut timestamps = Vec::with_capacity(len);
        let mut value_types = Vec::with_capacity(len);
        let mut value_floats: Vec<Option<f64>> = Vec::with_capacity(len);
        let mut value_ints: Vec<Option<i64>> = Vec::with_capacity(len);
        let mut value_bools: Vec<Option<bool>> = Vec::with_capacity(len);
        let mut value_strings: Vec<Option<String>> = Vec::with_capacity(len);
        let mut quality_codes = Vec::with_capacity(len);
        let mut raw_status_codes: Vec<Option<i64>> = Vec::with_capacity(len);

        for sample in deduped.values() {
            tag_ids.push(sample.tag_id.clone());
            timestamps.push(sample.timestamp);
            match &sample.value {
                SampleValue::Float(v) => {
                    value_types.push("float");
                    value_floats.push(Some(*v));
                    value_ints.push(None);
                    value_bools.push(None);
                    value_strings.push(None);
                }
                SampleValue::Integer(v) => {
                    value_types.push("integer");
                    value_floats.push(None);
                    value_ints.push(Some(*v));
                    value_bools.push(None);
                    value_strings.push(None);
                }
                SampleValue::Boolean(v) => {
                    value_types.push("boolean");
                    value_floats.push(None);
                    value_ints.push(None);
                    value_bools.push(Some(*v));
                    value_strings.push(None);
                }
                SampleValue::String(v) => {
                    value_types.push("string");
                    value_floats.push(None);
                    value_ints.push(None);
                    value_bools.push(None);
                    value_strings.push(Some(v.clone()));
                }
            }
            quality_codes.push(quality_to_str(sample.quality_code));
            raw_status_codes.push(sample.raw_status_code.map(i64::from));
        }

        sqlx::query(
            r#"
            INSERT INTO samples (
                tag_id,
                timestamp,
                value_type,
                value_float,
                value_int,
                value_bool,
                value_string,
                quality_code,
                raw_status_code
            )
            SELECT * FROM UNNEST(
                $1::text[],
                $2::timestamptz[],
                $3::text[],
                $4::double precision[],
                $5::bigint[],
                $6::boolean[],
                $7::text[],
                $8::text[],
                $9::bigint[]
            )
            ON CONFLICT (tag_id, timestamp) DO UPDATE SET
                value_type = EXCLUDED.value_type,
                value_float = EXCLUDED.value_float,
                value_int = EXCLUDED.value_int,
                value_bool = EXCLUDED.value_bool,
                value_string = EXCLUDED.value_string,
                quality_code = EXCLUDED.quality_code,
                raw_status_code = EXCLUDED.raw_status_code
            "#,
        )
        .bind(&tag_ids)
        .bind(&timestamps)
        .bind(&value_types)
        .bind(&value_floats)
        .bind(&value_ints)
        .bind(&value_bools)
        .bind(&value_strings)
        .bind(&quality_codes)
        .bind(&raw_status_codes)
        .execute(&self.pool)
        .await
        .map_err(|e| StorageError::Backend(format!("failed to ingest samples: {e}")))?;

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

        let rows = sqlx::query(
            r#"
            SELECT
                tag_id,
                timestamp,
                value_type,
                value_float,
                value_int,
                value_bool,
                value_string,
                quality_code,
                raw_status_code
            FROM samples
            WHERE tag_id = $1 AND timestamp >= $2 AND timestamp <= $3
            ORDER BY timestamp ASC
            "#,
        )
        .bind(tag_id)
        .bind(start)
        .bind(end)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| StorageError::Backend(format!("failed to query samples: {e}")))?;

        rows.iter().map(row_to_sample).collect()
    }

    async fn query_latest_samples(
        &self,
        tag_ids: &[TagId],
    ) -> Result<HashMap<TagId, Sample>, StorageError> {
        if tag_ids.is_empty() {
            return Ok(HashMap::new());
        }

        let rows = sqlx::query(
            r#"
            SELECT DISTINCT ON (tag_id)
                tag_id,
                timestamp,
                value_type,
                value_float,
                value_int,
                value_bool,
                value_string,
                quality_code,
                raw_status_code
            FROM samples
            WHERE tag_id = ANY($1::text[])
            ORDER BY tag_id, timestamp DESC
            "#,
        )
        .bind(tag_ids)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| StorageError::Backend(format!("failed to query latest samples: {e}")))?;

        let mut latest = HashMap::with_capacity(rows.len());
        for row in &rows {
            let sample = row_to_sample(row)?;
            latest.insert(sample.tag_id.clone(), sample);
        }
        Ok(latest)
    }
}

#[async_trait]
impl MetadataStore for TimescaleStore {
    async fn create_asset(&self, asset: &Asset) -> Result<Asset, StorageError> {
        if asset.parent_id.as_deref() == Some(asset.id.as_str()) {
            return Err(StorageError::InvalidInput(
                "asset cannot be its own parent".to_string(),
            ));
        }

        let row = sqlx::query(
            r#"
            INSERT INTO assets (id, name, parent_id, asset_path)
            VALUES ($1, $2, $3, $4)
            RETURNING id, name, parent_id, asset_path
            "#,
        )
        .bind(&asset.id)
        .bind(&asset.name)
        .bind(&asset.parent_id)
        .bind(&asset.asset_path)
        .fetch_one(&self.pool)
        .await
        .map_err(|e| map_write_err("failed to create asset", e))?;

        Ok(row_to_asset(&row))
    }

    async fn get_asset(&self, asset_id: &str) -> Result<Option<Asset>, StorageError> {
        let row = sqlx::query(
            r#"
            SELECT id, name, parent_id, asset_path
            FROM assets
            WHERE id = $1
            "#,
        )
        .bind(asset_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| StorageError::Backend(format!("failed to fetch asset: {e}")))?;

        Ok(row.as_ref().map(row_to_asset))
    }

    async fn list_assets(&self) -> Result<Vec<Asset>, StorageError> {
        let rows = sqlx::query(
            r#"
            SELECT id, name, parent_id, asset_path
            FROM assets
            ORDER BY asset_path ASC, id ASC
            "#,
        )
        .fetch_all(&self.pool)
        .await
        .map_err(|e| StorageError::Backend(format!("failed to list assets: {e}")))?;

        Ok(rows.iter().map(row_to_asset).collect())
    }

    async fn update_asset(&self, asset: &Asset) -> Result<Asset, StorageError> {
        if let Some(parent_id) = asset.parent_id.as_deref() {
            if parent_id == asset.id {
                return Err(StorageError::InvalidInput(
                    "asset cannot be its own parent".to_string(),
                ));
            }
            let creates_cycle: bool = sqlx::query_scalar(
                r#"
                WITH RECURSIVE ancestors AS (
                    SELECT id, parent_id FROM assets WHERE id = $1
                    UNION ALL
                    SELECT a.id, a.parent_id
                    FROM assets a
                    INNER JOIN ancestors anc ON a.id = anc.parent_id
                )
                SELECT EXISTS(SELECT 1 FROM ancestors WHERE id = $2)
                "#,
            )
            .bind(parent_id)
            .bind(&asset.id)
            .fetch_one(&self.pool)
            .await
            .map_err(|e| StorageError::Backend(format!("failed to validate asset hierarchy: {e}")))?;

            if creates_cycle {
                return Err(StorageError::InvalidInput(
                    "cannot set parent_id to self or a descendant asset".to_string(),
                ));
            }
        }

        let row = sqlx::query(
            r#"
            UPDATE assets
            SET name = $2, parent_id = $3, asset_path = $4
            WHERE id = $1
            RETURNING id, name, parent_id, asset_path
            "#,
        )
        .bind(&asset.id)
        .bind(&asset.name)
        .bind(&asset.parent_id)
        .bind(&asset.asset_path)
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| map_write_err("failed to update asset", e))?;

        row.as_ref()
            .map(row_to_asset)
            .ok_or_else(|| StorageError::NotFound(format!("asset '{}' not found", asset.id)))
    }

    async fn delete_asset(&self, asset_id: &str) -> Result<bool, StorageError> {
        let result = sqlx::query("DELETE FROM assets WHERE id = $1")
            .bind(asset_id)
            .execute(&self.pool)
            .await
            .map_err(|e| map_delete_err("failed to delete asset", e))?;

        Ok(result.rows_affected() > 0)
    }

    async fn upsert_tag(&self, tag: &Tag) -> Result<Tag, StorageError> {
        let row = sqlx::query(
            r#"
            INSERT INTO tags (
                id,
                name,
                asset_id,
                asset_path,
                engineering_unit,
                data_type,
                interpolation_mode,
                deadband,
                heartbeat_interval_ms,
                source_address
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
            ON CONFLICT (id) DO UPDATE SET
                name = EXCLUDED.name,
                asset_id = EXCLUDED.asset_id,
                asset_path = EXCLUDED.asset_path,
                engineering_unit = EXCLUDED.engineering_unit,
                data_type = EXCLUDED.data_type,
                interpolation_mode = EXCLUDED.interpolation_mode,
                deadband = EXCLUDED.deadband,
                heartbeat_interval_ms = EXCLUDED.heartbeat_interval_ms,
                source_address = EXCLUDED.source_address
            RETURNING
                id, name, asset_id, asset_path, engineering_unit, data_type,
                interpolation_mode, deadband, heartbeat_interval_ms, source_address
            "#,
        )
        .bind(&tag.id)
        .bind(&tag.name)
        .bind(&tag.asset_id)
        .bind(&tag.asset_path)
        .bind(&tag.engineering_unit)
        .bind(data_type_to_str(tag.data_type))
        .bind(interpolation_to_str(tag.interpolation_mode))
        .bind(tag.deadband)
        .bind(tag.heartbeat_interval_ms as i64)
        .bind(&tag.source_address)
        .fetch_one(&self.pool)
        .await
        .map_err(|e| map_write_err("failed to upsert tag", e))?;

        row_to_tag(&row)
    }

    async fn get_tag(&self, tag_id: &str) -> Result<Option<Tag>, StorageError> {
        let row = sqlx::query(
            r#"
            SELECT
                id, name, asset_id, asset_path, engineering_unit, data_type,
                interpolation_mode, deadband, heartbeat_interval_ms, source_address
            FROM tags
            WHERE id = $1
            "#,
        )
        .bind(tag_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| StorageError::Backend(format!("failed to fetch tag: {e}")))?;

        row.as_ref().map(row_to_tag).transpose()
    }

    async fn list_tags(&self) -> Result<Vec<Tag>, StorageError> {
        let rows = sqlx::query(
            r#"
            SELECT
                id, name, asset_id, asset_path, engineering_unit, data_type,
                interpolation_mode, deadband, heartbeat_interval_ms, source_address
            FROM tags
            ORDER BY asset_path ASC, id ASC
            "#,
        )
        .fetch_all(&self.pool)
        .await
        .map_err(|e| StorageError::Backend(format!("failed to list tags: {e}")))?;

        rows.iter().map(row_to_tag).collect()
    }

    async fn delete_tag(&self, tag_id: &str) -> Result<bool, StorageError> {
        let result = sqlx::query("DELETE FROM tags WHERE id = $1")
            .bind(tag_id)
            .execute(&self.pool)
            .await
            .map_err(|e| StorageError::Backend(format!("failed to delete tag: {e}")))?;

        Ok(result.rows_affected() > 0)
    }

    async fn upsert_collector_health(
        &self,
        health: &CollectorHealth,
    ) -> Result<CollectorHealth, StorageError> {
        let row = sqlx::query(
            r#"
            INSERT INTO collector_health (
                collector_id,
                status,
                samples_per_sec,
                backlog_count,
                buffer_disk_bytes,
                source_connected,
                last_ack_at,
                last_heartbeat_at,
                evicted_samples
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
            ON CONFLICT (collector_id) DO UPDATE SET
                status = EXCLUDED.status,
                samples_per_sec = EXCLUDED.samples_per_sec,
                backlog_count = EXCLUDED.backlog_count,
                buffer_disk_bytes = EXCLUDED.buffer_disk_bytes,
                source_connected = EXCLUDED.source_connected,
                last_ack_at = EXCLUDED.last_ack_at,
                last_heartbeat_at = EXCLUDED.last_heartbeat_at,
                evicted_samples = EXCLUDED.evicted_samples
            RETURNING
                collector_id, status, samples_per_sec, backlog_count, buffer_disk_bytes,
                source_connected, last_ack_at, last_heartbeat_at, evicted_samples
            "#,
        )
        .bind(&health.collector_id)
        .bind(collector_status_to_str(health.status))
        .bind(health.samples_per_sec)
        .bind(health.backlog_count as i64)
        .bind(health.buffer_disk_bytes as i64)
        .bind(health.source_connected)
        .bind(health.last_ack_at)
        .bind(health.last_heartbeat_at)
        .bind(health.evicted_samples as i64)
        .fetch_one(&self.pool)
        .await
        .map_err(|e| StorageError::Backend(format!("failed to upsert collector health: {e}")))?;

        row_to_collector_health(&row)
    }

    async fn list_collector_health(&self) -> Result<Vec<CollectorHealth>, StorageError> {
        let rows = sqlx::query(
            r#"
            SELECT
                collector_id, status, samples_per_sec, backlog_count, buffer_disk_bytes,
                source_connected, last_ack_at, last_heartbeat_at, evicted_samples
            FROM collector_health
            ORDER BY collector_id ASC
            "#,
        )
        .fetch_all(&self.pool)
        .await
        .map_err(|e| StorageError::Backend(format!("failed to list collector health: {e}")))?;

        rows.iter().map(row_to_collector_health).collect()
    }
}
