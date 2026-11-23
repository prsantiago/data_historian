//! Pluggable industrial Protocol Driver boundary (ADR-0004).
//!
//! All protocol-specific details (such as OPC UA sessions, NodeIds, and StatusCodes)
//! remain strictly behind `ProtocolDriver` so Deadband filtering and HTTP batching
//! stay completely protocol-agnostic.

use async_trait::async_trait;
use shared::{DataType, Sample, TagId};
use thiserror::Error;
use tokio::sync::{mpsc, watch};

/// Protocol-agnostic mapping of a Historian Tag to its industrial source address.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct TagSubscription {
    pub tag_id: TagId,
    pub source_address: String,
    pub data_type: DataType,
}

#[derive(Debug, Error)]
pub enum DriverError {
    #[error("invalid protocol driver configuration: {0}")]
    InvalidConfig(String),
    #[error("protocol driver fatal error: {0}")]
    Fatal(String),
}

/// Pluggable industrial communications module inside an Edge Collector.
#[async_trait]
pub trait ProtocolDriver: Send + Sync {
    /// Run the driver until `shutdown_rx` signals `true` or `sample_tx` closes.
    ///
    /// Implementations must:
    /// - Subscribe to / read the Tags advertised via `subscriptions_rx` and react to updates.
    /// - Emit `Sample`s with native `QualityCode`s onto `sample_tx`.
    /// - Automatically reconnect with backoff if the industrial source drops or restarts.
    async fn run(
        &self,
        subscriptions_rx: watch::Receiver<Vec<TagSubscription>>,
        sample_tx: mpsc::Sender<Sample>,
        shutdown_rx: watch::Receiver<bool>,
    ) -> Result<(), DriverError>;

    /// Report whether the underlying industrial protocol source is currently connected.
    fn is_connected(&self) -> bool {
        true
    }
}
