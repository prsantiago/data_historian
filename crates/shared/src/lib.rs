use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// Canonical identifier for a Tag.
pub type TagId = String;

/// Canonical identifier for an Asset.
pub type AssetId = String;

/// Canonical identifier for an Edge Collector instance.
pub type CollectorId = String;

/// Operational trustworthiness status attached to every Sample.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum QualityCode {
    Good,
    Uncertain,
    Bad,
}

impl QualityCode {
    pub fn as_str(self) -> &'static str {
        match self {
            QualityCode::Good => "Good",
            QualityCode::Uncertain => "Uncertain",
            QualityCode::Bad => "Bad",
        }
    }
}

impl std::fmt::Display for QualityCode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for QualityCode {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "Good" => Ok(QualityCode::Good),
            "Uncertain" => Ok(QualityCode::Uncertain),
            "Bad" => Ok(QualityCode::Bad),
            other => Err(format!("unknown quality_code: {other}")),
        }
    }
}

/// Supported industrial data types for a Tag.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DataType {
    Float,
    Integer,
    Boolean,
    String,
}

/// Per-Tag rule defining how values behave between recorded Samples.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum InterpolationMode {
    Linear,
    Step,
}

/// Typed value carried by a Sample.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", content = "value", rename_all = "lowercase")]
pub enum SampleValue {
    Float(f64),
    Integer(i64),
    Boolean(bool),
    String(String),
}

impl SampleValue {
    pub fn as_f64(&self) -> Option<f64> {
        match self {
            SampleValue::Float(v) => Some(*v),
            SampleValue::Integer(v) => Some(*v as f64),
            SampleValue::Boolean(v) => Some(if *v { 1.0 } else { 0.0 }),
            SampleValue::String(_) => None,
        }
    }
}

/// A single recorded observation of a Tag.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Sample {
    pub tag_id: TagId,
    pub timestamp: DateTime<Utc>,
    pub value: SampleValue,
    pub quality_code: QualityCode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raw_status_code: Option<u32>,
}

/// A physical or logical industrial entity (site, area, line, machine) that owns Tags or child Assets.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Asset {
    pub id: AssetId,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_id: Option<AssetId>,
    pub asset_path: String,
}

/// A named measurement or state channel mapped to a single source point on an industrial machine.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Tag {
    pub id: TagId,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub asset_id: Option<AssetId>,
    pub asset_path: String,
    pub engineering_unit: String,
    pub data_type: DataType,
    pub interpolation_mode: InterpolationMode,
    #[serde(default)]
    pub deadband: f64,
    #[serde(default)]
    pub heartbeat_interval_ms: u64,
    #[serde(default)]
    pub source_address: String,
}

/// A Tag enriched with its latest recorded Sample (if any).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TagWithLatest {
    #[serde(flatten)]
    pub tag: Tag,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latest_sample: Option<Sample>,
}

/// Hierarchical Asset node returned by the Asset tree endpoint.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AssetTreeNode {
    pub asset: Asset,
    pub children: Vec<AssetTreeNode>,
    pub tags: Vec<TagWithLatest>,
}

/// Response payload for `GET /api/v1/assets/tree`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AssetTreeResponse {
    pub assets: Vec<AssetTreeNode>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unassigned_tags: Vec<TagWithLatest>,
}

/// Request payload for `POST /api/v1/ingest`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct IngestBatchRequest {
    pub samples: Vec<Sample>,
}

/// Response payload for `POST /api/v1/ingest`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IngestBatchResponse {
    pub accepted: usize,
}

/// Summary statistics for a queried Tag series, excluding `Bad` Quality Code Samples
/// from numeric `min` and `max` calculations.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct SeriesSummary {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last: Option<Sample>,
    #[serde(default)]
    pub good_count: usize,
    #[serde(default)]
    pub uncertain_count: usize,
    #[serde(default)]
    pub bad_count: usize,
}

/// A contiguous time interval during which a Tag reported a non-`Good` Quality Code
/// (`Bad` or `Uncertain`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QualitySpan {
    pub quality_code: QualityCode,
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
    pub sample_count: usize,
}

/// Series data returned for a single Tag in `GET /api/v1/query/series`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TagSeries {
    pub tag_id: TagId,
    pub samples: Vec<Sample>,
    #[serde(default)]
    pub downsampled: bool,
    #[serde(default)]
    pub summary: SeriesSummary,
    #[serde(default)]
    pub quality_spans: Vec<QualitySpan>,
}

/// Response payload for `GET /api/v1/query/series`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SeriesQueryResponse {
    pub series: Vec<TagSeries>,
}

/// Operational connectivity state of an Edge Collector.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CollectorStatus {
    Online,
    ReplayingBacklog,
    Offline,
}

/// Heartbeat payload posted periodically by an Edge Collector (`POST /api/v1/collectors/heartbeat`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CollectorHeartbeat {
    pub collector_id: CollectorId,
    pub status: CollectorStatus,
    pub samples_per_sec: f64,
    pub backlog_count: u64,
    pub buffer_disk_bytes: u64,
    pub source_connected: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_ack_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub evicted_samples: u64,
}

/// Persisted and reported operational health of an Edge Collector (`GET /api/v1/collectors`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CollectorHealth {
    pub collector_id: CollectorId,
    pub status: CollectorStatus,
    pub samples_per_sec: f64,
    pub backlog_count: u64,
    pub buffer_disk_bytes: u64,
    pub source_connected: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_ack_at: Option<DateTime<Utc>>,
    pub last_heartbeat_at: DateTime<Utc>,
    #[serde(default)]
    pub evicted_samples: u64,
}

/// Subscription control message sent by a WebSocket client to `/api/v1/ws`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum WsClientMessage {
    SubscribeTags { tag_ids: Vec<TagId> },
    UnsubscribeTags { tag_ids: Vec<TagId> },
    SubscribeAllTags,
    UnsubscribeAllTags,
    SubscribeCollectors,
    UnsubscribeCollectors,
}

/// Real-time push event sent by the Historian Server over `/api/v1/ws`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum WsServerMessage {
    Samples { samples: Vec<Sample> },
    CollectorHealth { collector: CollectorHealth },
}
