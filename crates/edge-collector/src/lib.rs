//! Edge Collector crate — autonomous industrial data collector.
//!
//! Bridges industrial sources behind a pluggable `ProtocolDriver` trait (ADR-0004),
//! applies per-Tag Deadband and Heartbeat Interval filtering, and uploads compressed
//! Sample batches to the Historian Server over plain HTTP (ADR-0003).

pub mod buffer;
pub mod deadband;
pub mod driver;
pub mod http_client;
pub mod opcua_driver;
pub mod pipeline;
