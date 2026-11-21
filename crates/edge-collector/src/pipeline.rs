//! Autonomous Edge Collector pipeline orchestrating Tag config polling,
//! Protocol Driver ingestion, Deadband filtering, and compressed HTTP batch uploads.

use std::sync::Arc;
use std::time::Duration;

use shared::{Sample, Tag};
use thiserror::Error;
use tokio::sync::{mpsc, watch};
use tracing::{debug, info, warn};

use crate::deadband::DeadbandFilter;
use crate::driver::{DriverError, ProtocolDriver, TagSubscription};
use crate::http_client::{HistorianHttpClient, HttpClientError};

/// Runtime configuration for an `EdgeCollector` instance.
#[derive(Debug, Clone)]
pub struct CollectorConfig {
    pub collector_id: String,
    pub historian_url: String,
    pub config_poll_interval: Duration,
    pub batch_max_size: usize,
    pub batch_flush_interval: Duration,
    /// Optional Tag ID / Asset Path prefix filter for partitioning Tags across multiple collectors.
    pub tag_prefix: Option<String>,
}

impl Default for CollectorConfig {
    fn default() -> Self {
        Self {
            collector_id: "edge-collector-1".into(),
            historian_url: "http://127.0.0.1:8080".into(),
            config_poll_interval: Duration::from_secs(5),
            batch_max_size: 100,
            batch_flush_interval: Duration::from_secs(1),
            tag_prefix: None,
        }
    }
}

#[derive(Debug, Error)]
pub enum CollectorError {
    #[error("HTTP client error: {0}")]
    Http(#[from] HttpClientError),
    #[error("protocol driver error: {0}")]
    Driver(#[from] DriverError),
}

/// Autonomous Edge Collector process pipeline.
pub struct EdgeCollector {
    config: CollectorConfig,
    http_client: HistorianHttpClient,
    driver: Arc<dyn ProtocolDriver>,
}

impl EdgeCollector {
    pub fn new(
        config: CollectorConfig,
        driver: Arc<dyn ProtocolDriver>,
    ) -> Result<Self, CollectorError> {
        let http_client = HistorianHttpClient::new(&config.historian_url, &config.collector_id)?;
        Ok(Self {
            config,
            http_client,
            driver,
        })
    }

    /// Run the Edge Collector pipeline until `shutdown_rx` transitions to `true`.
    pub async fn run(self, mut shutdown_rx: watch::Receiver<bool>) -> Result<(), CollectorError> {
        let mut deadband = DeadbandFilter::new();
        let initial_tags = match self.http_client.fetch_tags().await {
            Ok(tags) => self.filter_assigned_tags(tags),
            Err(err) => {
                warn!(
                    collector_id = %self.config.collector_id,
                    error = %err,
                    "initial Tag config fetch failed; will retry on config poll interval"
                );
                Vec::new()
            }
        };

        deadband.update_from_tags(&initial_tags);
        let mut current_subs = tags_to_subscriptions(&initial_tags);
        info!(
            collector_id = %self.config.collector_id,
            assigned_tags = current_subs.len(),
            "Edge Collector initialized"
        );

        let (subs_tx, subs_rx) = watch::channel(current_subs.clone());
        let (sample_tx, mut sample_rx) = mpsc::channel::<Sample>(4096);

        let driver = self.driver.clone();
        let driver_shutdown_rx = shutdown_rx.clone();
        let driver_task = tokio::spawn(async move {
            driver.run(subs_rx, sample_tx, driver_shutdown_rx).await
        });

        let batch_max = self.config.batch_max_size.max(1);
        let mut pending_batch: Vec<Sample> = Vec::with_capacity(batch_max);

        let mut flush_ticker = tokio::time::interval(self.config.batch_flush_interval);
        flush_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        flush_ticker.tick().await;

        let mut config_ticker = tokio::time::interval(self.config.config_poll_interval);
        config_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        config_ticker.tick().await;

        loop {
            tokio::select! {
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        info!(collector_id = %self.config.collector_id, "Edge Collector shutting down");
                        break;
                    }
                }
                maybe_sample = sample_rx.recv() => {
                    match maybe_sample {
                        Some(sample) => {
                            if deadband.should_forward(&sample) {
                                pending_batch.push(sample);
                                if pending_batch.len() >= batch_max {
                                    self.flush_batch(&mut pending_batch).await;
                                }
                            }
                        }
                        None => {
                            debug!(collector_id = %self.config.collector_id, "driver sample channel closed");
                            break;
                        }
                    }
                }
                _ = flush_ticker.tick() => {
                    if !pending_batch.is_empty() {
                        self.flush_batch(&mut pending_batch).await;
                    }
                }
                _ = config_ticker.tick() => {
                    match self.http_client.fetch_tags().await {
                        Ok(tags) => {
                            let assigned = self.filter_assigned_tags(tags);
                            deadband.update_from_tags(&assigned);
                            let next_subs = tags_to_subscriptions(&assigned);
                            if next_subs != current_subs {
                                info!(
                                    collector_id = %self.config.collector_id,
                                    previous_tags = current_subs.len(),
                                    new_tags = next_subs.len(),
                                    "reloaded updated Tag subscriptions"
                                );
                                current_subs = next_subs;
                                let _ = subs_tx.send(current_subs.clone());
                            }
                        }
                        Err(err) => {
                            warn!(
                                collector_id = %self.config.collector_id,
                                error = %err,
                                "failed to poll Tag config from Historian Server; keeping active config"
                            );
                        }
                    }
                }
            }
        }

        // Drain any remaining samples already buffered in the channel and flush before exit.
        while let Ok(sample) = sample_rx.try_recv() {
            if deadband.should_forward(&sample) {
                pending_batch.push(sample);
            }
        }
        if !pending_batch.is_empty() {
            self.flush_batch(&mut pending_batch).await;
        }

        match driver_task.await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(e)) => Err(CollectorError::Driver(e)),
            Err(join_err) => Err(CollectorError::Driver(DriverError::Fatal(format!(
                "protocol driver task panicked: {join_err}"
            )))),
        }
    }

    fn filter_assigned_tags(&self, tags: Vec<Tag>) -> Vec<Tag> {
        tags.into_iter()
            .filter(|tag| !tag.source_address.trim().is_empty())
            .filter(|tag| match &self.config.tag_prefix {
                Some(prefix) => {
                    tag.id.starts_with(prefix.as_str())
                        || tag.asset_path.starts_with(prefix.as_str())
                }
                None => true,
            })
            .collect()
    }

    async fn flush_batch(&self, batch: &mut Vec<Sample>) {
        if batch.is_empty() {
            return;
        }
        match self.http_client.upload_batch(batch).await {
            Ok(resp) => {
                debug!(
                    collector_id = %self.config.collector_id,
                    sent = batch.len(),
                    accepted = resp.accepted,
                    "uploaded Sample batch"
                );
                batch.clear();
            }
            Err(err) => {
                warn!(
                    collector_id = %self.config.collector_id,
                    pending = batch.len(),
                    error = %err,
                    "failed to upload Sample batch to Historian Server"
                );
                // Keep batch for next flush attempt (bounded in-memory until SQLite Store-and-Forward in #6).
                if batch.len() > 10_000 {
                    let drop_count = batch.len() - 10_000;
                    batch.drain(0..drop_count);
                }
            }
        }
    }
}

fn tags_to_subscriptions(tags: &[Tag]) -> Vec<TagSubscription> {
    let mut subs: Vec<TagSubscription> = tags
        .iter()
        .map(|t| TagSubscription {
            tag_id: t.id.clone(),
            source_address: t.source_address.clone(),
        })
        .collect();
    subs.sort();
    subs
}
