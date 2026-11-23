//! Autonomous Edge Collector pipeline orchestrating Tag config polling,
//! Protocol Driver ingestion, Deadband filtering, durable SQLite Store-and-Forward
//! buffering, oldest-first Backlog replay with exponential backoff, and Collector
//! Health heartbeats (ADR-0003).

use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use shared::{CollectorHeartbeat, CollectorStatus, Sample, Tag};
use thiserror::Error;
use tokio::sync::{mpsc, watch, Notify};
use tracing::{debug, info, warn};

use crate::buffer::{BufferError, StoreAndForwardBuffer};
use crate::deadband::DeadbandFilter;
use crate::driver::{DriverError, ProtocolDriver, TagSubscription};
use crate::http_client::{HistorianHttpClient, HttpClientError};

/// Default maximum disk quota for the SQLite Store-and-Forward Buffer (256 MB).
pub const DEFAULT_BUFFER_MAX_BYTES: u64 = 256 * 1024 * 1024;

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
    /// Filesystem path to the local SQLite (WAL mode) Store-and-Forward Buffer.
    pub buffer_path: PathBuf,
    /// Maximum disk quota in bytes for the Store-and-Forward Buffer before oldest-first eviction.
    pub buffer_max_bytes: u64,
    /// Interval between Collector Health heartbeats posted to the Historian Server.
    pub heartbeat_interval: Duration,
    /// Initial retry backoff delay after a failed batch upload.
    pub retry_initial_backoff: Duration,
    /// Maximum retry backoff delay for exponential backoff during outages.
    pub retry_max_backoff: Duration,
    /// Per-request HTTP timeout when communicating with the Historian Server.
    pub request_timeout: Duration,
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
            buffer_path: PathBuf::from("edge-collector-buffer.db"),
            buffer_max_bytes: DEFAULT_BUFFER_MAX_BYTES,
            heartbeat_interval: Duration::from_secs(5),
            retry_initial_backoff: Duration::from_millis(250),
            retry_max_backoff: Duration::from_secs(30),
            request_timeout: Duration::from_secs(15),
        }
    }
}

#[derive(Debug, Error)]
pub enum CollectorError {
    #[error("HTTP client error: {0}")]
    Http(#[from] HttpClientError),
    #[error("protocol driver error: {0}")]
    Driver(#[from] DriverError),
    #[error("Store-and-Forward Buffer error: {0}")]
    Buffer(#[from] BufferError),
}

struct CollectorTelemetry {
    evicted_samples: AtomicU64,
    replaying_backlog: AtomicBool,
    last_ack_at: Mutex<Option<DateTime<Utc>>>,
    rate_window: Mutex<VecDeque<(Instant, usize)>>,
    started_at: Instant,
}

impl CollectorTelemetry {
    fn new(initial_replaying: bool) -> Self {
        Self {
            evicted_samples: AtomicU64::new(0),
            replaying_backlog: AtomicBool::new(initial_replaying),
            last_ack_at: Mutex::new(None),
            rate_window: Mutex::new(VecDeque::new()),
            started_at: Instant::now(),
        }
    }

    fn record_evictions(&self, count: u64) {
        if count > 0 {
            self.evicted_samples.fetch_add(count, Ordering::Relaxed);
        }
    }

    fn record_ack(&self, sample_count: usize) {
        let now = Instant::now();
        if let Ok(mut guard) = self.last_ack_at.lock() {
            *guard = Some(Utc::now());
        }
        if let Ok(mut window) = self.rate_window.lock() {
            window.push_back((now, sample_count));
            prune_rate_window(&mut window, now);
        }
    }

    fn samples_per_sec(&self) -> f64 {
        let now = Instant::now();
        let Ok(mut window) = self.rate_window.lock() else {
            return 0.0;
        };
        prune_rate_window(&mut window, now);
        let total: usize = window.iter().map(|(_, count)| *count).sum();
        if total == 0 {
            return 0.0;
        }
        let elapsed = now
            .duration_since(self.started_at)
            .as_secs_f64()
            .clamp(1.0, 10.0);
        total as f64 / elapsed
    }

    fn last_ack_at(&self) -> Option<DateTime<Utc>> {
        self.last_ack_at.lock().ok().and_then(|g| *g)
    }

    fn evicted_samples(&self) -> u64 {
        self.evicted_samples.load(Ordering::Relaxed)
    }

    fn is_replaying(&self) -> bool {
        self.replaying_backlog.load(Ordering::Relaxed)
    }

    fn set_replaying(&self, replaying: bool) {
        self.replaying_backlog.store(replaying, Ordering::Relaxed);
    }
}

fn prune_rate_window(window: &mut VecDeque<(Instant, usize)>, now: Instant) {
    let cutoff = Duration::from_secs(10);
    while let Some((ts, _)) = window.front() {
        if now.duration_since(*ts) > cutoff {
            window.pop_front();
        } else {
            break;
        }
    }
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
        let http_client = HistorianHttpClient::with_timeout(
            &config.historian_url,
            &config.collector_id,
            config.request_timeout,
        )?;
        Ok(Self {
            config,
            http_client,
            driver,
        })
    }

    /// Run the Edge Collector pipeline until `shutdown_rx` transitions to `true`.
    pub async fn run(self, mut shutdown_rx: watch::Receiver<bool>) -> Result<(), CollectorError> {
        let buffer = Arc::new(StoreAndForwardBuffer::open(
            &self.config.buffer_path,
            self.config.buffer_max_bytes,
        )?);
        let initial_backlog = buffer.stats()?.backlog_count;
        let telemetry = Arc::new(CollectorTelemetry::new(initial_backlog > 0));

        let mut deadband = DeadbandFilter::new();
        let initial_tags = match self.http_client.fetch_tags().await {
            Ok(tags) => {
                let assigned = self.filter_assigned_tags(tags);
                if let Err(err) = buffer.save_cached_tags(&assigned) {
                    warn!(
                        collector_id = %self.config.collector_id,
                        error = %err,
                        "failed to persist Tag config to local SQLite cache"
                    );
                }
                assigned
            }
            Err(err) => {
                let cached = match buffer.load_cached_tags() {
                    Ok(tags) => self.filter_assigned_tags(tags),
                    Err(cache_err) => {
                        warn!(
                            collector_id = %self.config.collector_id,
                            error = %cache_err,
                            "failed to load cached Tag config from SQLite"
                        );
                        Vec::new()
                    }
                };
                warn!(
                    collector_id = %self.config.collector_id,
                    cached_tags = cached.len(),
                    error = %err,
                    "initial Tag config fetch failed; starting from SQLite cached Tag config and retrying on poll interval"
                );
                cached
            }
        };

        deadband.update_from_tags(&initial_tags);
        let mut current_subs = tags_to_subscriptions(&initial_tags);
        info!(
            collector_id = %self.config.collector_id,
            assigned_tags = current_subs.len(),
            initial_backlog,
            buffer_path = %self.config.buffer_path.display(),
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
        let upload_notify = Arc::new(Notify::new());
        let heartbeat_notify = Arc::new(Notify::new());

        // Spawn dedicated oldest-first Backlog upload worker with exponential backoff.
        let upload_task = {
            let buffer = buffer.clone();
            let http_client = self.http_client.clone();
            let telemetry = telemetry.clone();
            let upload_notify = upload_notify.clone();
            let heartbeat_notify = heartbeat_notify.clone();
            let collector_id = self.config.collector_id.clone();
            let flush_interval = self.config.batch_flush_interval;
            let initial_backoff = self.config.retry_initial_backoff.max(Duration::from_millis(5));
            let max_backoff = self.config.retry_max_backoff.max(initial_backoff);
            let mut upload_shutdown_rx = shutdown_rx.clone();

            tokio::spawn(async move {
                run_upload_worker(
                    collector_id,
                    buffer,
                    http_client,
                    telemetry,
                    batch_max,
                    flush_interval,
                    initial_backoff,
                    max_backoff,
                    upload_notify,
                    heartbeat_notify,
                    &mut upload_shutdown_rx,
                )
                .await;
            })
        };

        // Spawn periodic Collector Health heartbeat reporter.
        let heartbeat_task = {
            let buffer = buffer.clone();
            let http_client = self.http_client.clone();
            let telemetry = telemetry.clone();
            let driver = self.driver.clone();
            let heartbeat_notify = heartbeat_notify.clone();
            let collector_id = self.config.collector_id.clone();
            let interval = self.config.heartbeat_interval.max(Duration::from_millis(20));
            let mut hb_shutdown_rx = shutdown_rx.clone();

            tokio::spawn(async move {
                run_heartbeat_worker(
                    collector_id,
                    buffer,
                    http_client,
                    telemetry,
                    driver,
                    batch_max,
                    interval,
                    heartbeat_notify,
                    &mut hb_shutdown_rx,
                )
                .await;
            })
        };

        let mut config_ticker = tokio::time::interval(self.config.config_poll_interval);
        config_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        config_ticker.tick().await;

        let mut heartbeat_eval_ticker = tokio::time::interval(Duration::from_millis(25));
        heartbeat_eval_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        heartbeat_eval_ticker.tick().await;

        let mut persist_batch: Vec<Sample> = Vec::with_capacity(batch_max);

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
                                persist_batch.push(sample);
                            }
                            while persist_batch.len() < batch_max {
                                match sample_rx.try_recv() {
                                    Ok(next) => {
                                        if deadband.should_forward(&next) {
                                            persist_batch.push(next);
                                        }
                                    }
                                    Err(_) => break,
                                }
                            }
                            flush_persist_batch(
                                &self.config.collector_id,
                                &buffer,
                                &telemetry,
                                &upload_notify,
                                &mut persist_batch,
                            );
                        }
                        None => {
                            debug!(collector_id = %self.config.collector_id, "driver sample channel closed");
                            break;
                        }
                    }
                }
                _ = heartbeat_eval_ticker.tick() => {
                    let due = deadband.due_heartbeats(Utc::now());
                    if !due.is_empty() {
                        persist_batch.extend(due);
                    }
                    if !persist_batch.is_empty() {
                        flush_persist_batch(
                            &self.config.collector_id,
                            &buffer,
                            &telemetry,
                            &upload_notify,
                            &mut persist_batch,
                        );
                    }
                }
                _ = config_ticker.tick() => {
                    match self.http_client.fetch_tags().await {
                        Ok(tags) => {
                            let assigned = self.filter_assigned_tags(tags);
                            if let Err(err) = buffer.save_cached_tags(&assigned) {
                                warn!(
                                    collector_id = %self.config.collector_id,
                                    error = %err,
                                    "failed to update cached Tag config in SQLite"
                                );
                            }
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

        // Durably persist any remaining samples already buffered in the channel before exiting.
        while let Ok(sample) = sample_rx.try_recv() {
            if deadband.should_forward(&sample) {
                persist_batch.push(sample);
            }
        }
        if !persist_batch.is_empty() {
            flush_persist_batch(
                &self.config.collector_id,
                &buffer,
                &telemetry,
                &upload_notify,
                &mut persist_batch,
            );
        }

        let _ = upload_task.await;
        let _ = heartbeat_task.await;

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
}

#[allow(clippy::too_many_arguments)]
async fn run_upload_worker(
    collector_id: String,
    buffer: Arc<StoreAndForwardBuffer>,
    http_client: HistorianHttpClient,
    telemetry: Arc<CollectorTelemetry>,
    batch_max: usize,
    flush_interval: Duration,
    initial_backoff: Duration,
    max_backoff: Duration,
    upload_notify: Arc<Notify>,
    heartbeat_notify: Arc<Notify>,
    shutdown_rx: &mut watch::Receiver<bool>,
) {
    let mut backoff = initial_backoff;
    let mut flush_ticker = tokio::time::interval(flush_interval.max(Duration::from_millis(10)));
    flush_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        if *shutdown_rx.borrow() {
            break;
        }

        // Drain oldest-first batches continuously while the Historian Server ACKs them.
        loop {
            if *shutdown_rx.borrow() {
                return;
            }

            let batch = match buffer.peek_oldest(batch_max) {
                Ok(b) => b,
                Err(err) => {
                    warn!(collector_id = %collector_id, error = %err, "failed to read Store-and-Forward Buffer");
                    break;
                }
            };

            if batch.is_empty() {
                if telemetry.is_replaying() {
                    telemetry.set_replaying(false);
                    heartbeat_notify.notify_one();
                }
                break;
            }

            let max_seq = batch.last().expect("non-empty batch").seq;
            let samples: Vec<Sample> = batch.into_iter().map(|b| b.sample).collect();

            match http_client.upload_batch(&samples).await {
                Ok(ack) => {
                    if let Err(err) = buffer.ack_through(max_seq) {
                        warn!(
                            collector_id = %collector_id,
                            max_seq,
                            error = %err,
                            "failed to delete acknowledged Samples from Store-and-Forward Buffer"
                        );
                        break;
                    }
                    backoff = initial_backoff;
                    telemetry.record_ack(samples.len());
                    debug!(
                        collector_id = %collector_id,
                        sent = samples.len(),
                        accepted = ack.accepted,
                        "uploaded and acknowledged Sample batch"
                    );

                    if let Ok(stats) = buffer.stats() {
                        if stats.backlog_count == 0 {
                            if telemetry.is_replaying() {
                                telemetry.set_replaying(false);
                            }
                            heartbeat_notify.notify_one();
                            break;
                        }
                    }
                }
                Err(err) => {
                    telemetry.set_replaying(true);
                    warn!(
                        collector_id = %collector_id,
                        retry_in_ms = backoff.as_millis() as u64,
                        error = %err,
                        "Historian Server upload failed; retaining Backlog in SQLite and backing off"
                    );
                    let sleep = tokio::time::sleep(backoff);
                    tokio::pin!(sleep);
                    tokio::select! {
                        _ = &mut sleep => {}
                        _ = shutdown_rx.changed() => {
                            if *shutdown_rx.borrow() {
                                return;
                            }
                        }
                    }
                    backoff = (backoff * 2).min(max_backoff);
                    break;
                }
            }
        }

        tokio::select! {
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    break;
                }
            }
            _ = upload_notify.notified() => {}
            _ = flush_ticker.tick() => {}
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_heartbeat_worker(
    collector_id: String,
    buffer: Arc<StoreAndForwardBuffer>,
    http_client: HistorianHttpClient,
    telemetry: Arc<CollectorTelemetry>,
    driver: Arc<dyn ProtocolDriver>,
    batch_max: usize,
    interval: Duration,
    heartbeat_notify: Arc<Notify>,
    shutdown_rx: &mut watch::Receiver<bool>,
) {
    let mut ticker = tokio::time::interval(interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        if *shutdown_rx.borrow() {
            break;
        }

        if let Ok(stats) = buffer.stats() {
            let status = if stats.backlog_count > 0
                && (telemetry.is_replaying() || stats.backlog_count > batch_max as u64)
            {
                CollectorStatus::ReplayingBacklog
            } else {
                CollectorStatus::Online
            };

            let heartbeat = CollectorHeartbeat {
                collector_id: collector_id.clone(),
                status,
                samples_per_sec: telemetry.samples_per_sec(),
                backlog_count: stats.backlog_count,
                buffer_disk_bytes: stats.disk_bytes,
                source_connected: driver.is_connected(),
                last_ack_at: telemetry.last_ack_at(),
                evicted_samples: telemetry.evicted_samples(),
            };

            if let Err(err) = http_client.post_heartbeat(&heartbeat).await {
                debug!(
                    collector_id = %collector_id,
                    error = %err,
                    "failed to post Collector Health heartbeat"
                );
            }
        }

        tokio::select! {
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    break;
                }
            }
            _ = heartbeat_notify.notified() => {}
            _ = ticker.tick() => {}
        }
    }
}

fn flush_persist_batch(
    collector_id: &str,
    buffer: &StoreAndForwardBuffer,
    telemetry: &CollectorTelemetry,
    upload_notify: &Notify,
    persist_batch: &mut Vec<Sample>,
) {
    if persist_batch.is_empty() {
        return;
    }
    match buffer.enqueue(persist_batch) {
        Ok(outcome) => {
            telemetry.record_evictions(outcome.evicted);
            persist_batch.clear();
            upload_notify.notify_one();
        }
        Err(err) => {
            warn!(
                collector_id = %collector_id,
                retained_samples = persist_batch.len(),
                error = %err,
                "failed to persist Samples to Store-and-Forward Buffer; retaining batch in memory for retry"
            );
        }
    }
}

fn tags_to_subscriptions(tags: &[Tag]) -> Vec<TagSubscription> {
    let mut subs: Vec<TagSubscription> = tags
        .iter()
        .map(|t| TagSubscription {
            tag_id: t.id.clone(),
            source_address: t.source_address.clone(),
            data_type: t.data_type,
        })
        .collect();
    subs.sort();
    subs
}
