//! Plain concrete HTTP client for Historian Server communication (ADR-0003).
//!
//! Fetches assigned Tag metadata (`GET /api/v1/tags`) and uploads gzip-compressed
//! Sample batches (`POST /api/v1/ingest`) with collector identity headers.

use std::io::Write;
use std::time::Duration;

use flate2::write::GzEncoder;
use flate2::Compression;
use reqwest::header::{HeaderMap, HeaderValue, CONTENT_ENCODING, CONTENT_TYPE};
use shared::{
    CollectorHealth, CollectorHeartbeat, IngestBatchRequest, IngestBatchResponse, Sample, Tag,
};
use thiserror::Error;

/// HTTP header carrying the unique identity of an Edge Collector instance.
pub const COLLECTOR_ID_HEADER: &str = "x-collector-id";

#[derive(Debug, Error)]
pub enum HttpClientError {
    #[error("invalid collector configuration: {0}")]
    InvalidConfig(String),
    #[error("failed to serialize or compress request payload: {0}")]
    Serialization(String),
    #[error("HTTP transport error: {0}")]
    Transport(#[from] reqwest::Error),
    #[error("Historian Server returned HTTP {status}: {body}")]
    HttpStatus { status: u16, body: String },
}

/// Concrete HTTP client for communicating with a Historian Server.
#[derive(Debug, Clone)]
pub struct HistorianHttpClient {
    base_url: String,
    collector_id: String,
    client: reqwest::Client,
}

impl HistorianHttpClient {
    pub fn new(
        base_url: impl Into<String>,
        collector_id: impl Into<String>,
    ) -> Result<Self, HttpClientError> {
        Self::with_timeout(base_url, collector_id, Duration::from_secs(15))
    }

    pub fn with_timeout(
        base_url: impl Into<String>,
        collector_id: impl Into<String>,
        request_timeout: Duration,
    ) -> Result<Self, HttpClientError> {
        let base_url = base_url.into().trim_end_matches('/').to_owned();
        if base_url.is_empty() {
            return Err(HttpClientError::InvalidConfig(
                "historian base_url must not be empty".into(),
            ));
        }
        let collector_id = collector_id.into();
        if collector_id.trim().is_empty() {
            return Err(HttpClientError::InvalidConfig(
                "collector_id must not be empty".into(),
            ));
        }

        let mut default_headers = HeaderMap::new();
        let id_header = HeaderValue::from_str(&collector_id).map_err(|e| {
            HttpClientError::InvalidConfig(format!("invalid collector_id header value: {e}"))
        })?;
        default_headers.insert(COLLECTOR_ID_HEADER, id_header);

        let connect_timeout = request_timeout.min(Duration::from_secs(5));
        let client = reqwest::Client::builder()
            .default_headers(default_headers)
            .connect_timeout(connect_timeout)
            .timeout(request_timeout)
            .build()?;

        Ok(Self {
            base_url,
            collector_id,
            client,
        })
    }

    pub fn collector_id(&self) -> &str {
        &self.collector_id
    }

    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    /// Fetch the current Tag catalog from the Historian Server (`GET /api/v1/tags`).
    pub async fn fetch_tags(&self) -> Result<Vec<Tag>, HttpClientError> {
        let url = format!("{}/api/v1/tags", self.base_url);
        let resp = self.client.get(&url).send().await?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(HttpClientError::HttpStatus {
                status: status.as_u16(),
                body,
            });
        }
        let tags = resp.json::<Vec<Tag>>().await?;
        Ok(tags)
    }

    /// Upload a batch of Samples as a gzip-compressed JSON payload (`POST /api/v1/ingest`).
    pub async fn upload_batch(
        &self,
        samples: &[Sample],
    ) -> Result<IngestBatchResponse, HttpClientError> {
        if samples.is_empty() {
            return Ok(IngestBatchResponse { accepted: 0 });
        }

        let payload = IngestBatchRequest {
            samples: samples.to_vec(),
        };
        let json_bytes = serde_json::to_vec(&payload)
            .map_err(|e| HttpClientError::Serialization(e.to_string()))?;

        let mut encoder = GzEncoder::new(Vec::new(), Compression::fast());
        encoder
            .write_all(&json_bytes)
            .map_err(|e| HttpClientError::Serialization(e.to_string()))?;
        let compressed = encoder
            .finish()
            .map_err(|e| HttpClientError::Serialization(e.to_string()))?;

        let url = format!("{}/api/v1/ingest", self.base_url);
        let resp = self
            .client
            .post(&url)
            .header(CONTENT_TYPE, "application/json")
            .header(CONTENT_ENCODING, "gzip")
            .body(compressed)
            .send()
            .await?;

        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(HttpClientError::HttpStatus {
                status: status.as_u16(),
                body,
            });
        }

        let ack = resp.json::<IngestBatchResponse>().await?;
        Ok(ack)
    }

    /// Post an operational health heartbeat (`POST /api/v1/collectors/heartbeat`).
    pub async fn post_heartbeat(
        &self,
        heartbeat: &CollectorHeartbeat,
    ) -> Result<CollectorHealth, HttpClientError> {
        let url = format!("{}/api/v1/collectors/heartbeat", self.base_url);
        let resp = self.client.post(&url).json(heartbeat).send().await?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(HttpClientError::HttpStatus {
                status: status.as_u16(),
                body,
            });
        }
        let health = resp.json::<CollectorHealth>().await?;
        Ok(health)
    }
}
