use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// Canonical identifier for a Tag.
pub type TagId = String;

/// Operational trustworthiness status attached to every Sample.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum QualityCode {
    Good,
    Uncertain,
    Bad,
}

/// Supported industrial data types for a Tag.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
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

/// A named measurement or state channel mapped to a single source point on an industrial machine.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Tag {
    pub id: TagId,
    pub name: String,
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

/// Series data returned for a single Tag in `GET /api/v1/query/series`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TagSeries {
    pub tag_id: TagId,
    pub samples: Vec<Sample>,
}

/// Response payload for `GET /api/v1/query/series`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SeriesQueryResponse {
    pub series: Vec<TagSeries>,
}
