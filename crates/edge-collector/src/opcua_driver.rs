//! OPC UA implementation of `ProtocolDriver` (ADR-0004).
//!
//! All `async-opcua` (`opcua::*`) types, sessions, subscriptions, and reconnect
//! mechanics are strictly encapsulated inside this module.

use std::collections::HashMap;
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use chrono::Utc;
use futures::TryStreamExt;
use opcua::client::{ClientBuilder, DataChangeCallback, IdentityToken, Session, SessionPollResult};
use opcua::crypto::SecurityPolicy;
use opcua::types::{
    DataValue, MessageSecurityMode, MonitoredItemCreateRequest, NodeId, TimestampsToReturn,
    UserTokenPolicy, Variant,
};
use shared::{DataType, QualityCode, Sample, SampleValue, TagId};
use tokio::sync::{mpsc, watch};
use tracing::{debug, info, warn};

use crate::driver::{DriverError, ProtocolDriver, TagSubscription};

/// Configuration for the OPC UA `ProtocolDriver`.
#[derive(Debug, Clone)]
pub struct OpcUaDriverConfig {
    pub endpoint_url: String,
    pub publishing_interval: Duration,
    pub initial_retry_delay: Duration,
    pub max_retry_delay: Duration,
    pub keep_alive_interval: Duration,
    pub max_failed_keep_alive_count: u64,
}

impl Default for OpcUaDriverConfig {
    fn default() -> Self {
        Self {
            endpoint_url: "opc.tcp://127.0.0.1:4840/".into(),
            publishing_interval: Duration::from_millis(500),
            initial_retry_delay: Duration::from_secs(1),
            max_retry_delay: Duration::from_secs(30),
            keep_alive_interval: Duration::from_secs(5),
            max_failed_keep_alive_count: 3,
        }
    }
}

/// OPC UA Protocol Driver with automatic reconnect and exponential backoff.
pub struct OpcUaDriver {
    config: OpcUaDriverConfig,
    connected: Arc<AtomicBool>,
    last_values: Arc<Mutex<HashMap<TagId, SampleValue>>>,
}

impl OpcUaDriver {
    pub fn new(config: OpcUaDriverConfig) -> Self {
        Self {
            config,
            connected: Arc::new(AtomicBool::new(false)),
            last_values: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    async fn connect_session(
        &self,
    ) -> Result<(Arc<Session>, tokio::task::JoinHandle<()>), String> {
        let mut client = ClientBuilder::new()
            .application_name("edge-collector")
            .application_uri("urn:data-historian:edge-collector")
            .trust_server_certs(true)
            .session_retry_limit(0)
            .keep_alive_interval(self.config.keep_alive_interval)
            .max_failed_keep_alive_count(self.config.max_failed_keep_alive_count)
            .client()
            .map_err(|errs| format!("invalid OPC UA client config: {errs:?}"))?;

        let (session, event_loop) = client
            .connect_to_matching_endpoint(
                (
                    self.config.endpoint_url.as_str(),
                    SecurityPolicy::None.to_str(),
                    MessageSecurityMode::None,
                    UserTokenPolicy::anonymous(),
                ),
                IdentityToken::Anonymous,
            )
            .await
            .map_err(|e| format!("OPC UA connect failed: {e}"))?;

        let endpoint = self.config.endpoint_url.clone();
        let connected = self.connected.clone();
        let ev_task = tokio::spawn(async move {
            let stream = event_loop.enter();
            tokio::pin!(stream);
            while let Ok(Some(event)) = stream.try_next().await {
                match event {
                    SessionPollResult::ConnectionLost(code) => {
                        connected.store(false, Ordering::SeqCst);
                        warn!(endpoint = %endpoint, status = %code, "OPC UA connection lost");
                    }
                    SessionPollResult::ReconnectFailed(code) => {
                        connected.store(false, Ordering::SeqCst);
                        warn!(endpoint = %endpoint, status = %code, "OPC UA reconnect attempt failed");
                    }
                    SessionPollResult::Reconnected(mode) => {
                        connected.store(true, Ordering::SeqCst);
                        info!(endpoint = %endpoint, ?mode, "OPC UA session reconnected");
                    }
                    _ => {}
                }
            }
            connected.store(false, Ordering::SeqCst);
            debug!(endpoint = %endpoint, "OPC UA session event loop exited");
        });

        session.wait_for_connection().await;
        self.connected.store(true, Ordering::SeqCst);
        Ok((session, ev_task))
    }

    async fn subscribe_tags(
        &self,
        session: &Session,
        subs: &[TagSubscription],
        raw_tx: mpsc::UnboundedSender<Sample>,
    ) -> Result<Option<u32>, String> {
        if subs.is_empty() {
            return Ok(None);
        }

        let mut node_to_tag: HashMap<NodeId, (TagId, DataType)> =
            HashMap::with_capacity(subs.len());
        let mut items: Vec<MonitoredItemCreateRequest> = Vec::with_capacity(subs.len());

        for sub in subs {
            match NodeId::from_str(&sub.source_address) {
                Ok(node_id) => {
                    node_to_tag.insert(node_id.clone(), (sub.tag_id.clone(), sub.data_type));
                    items.push(MonitoredItemCreateRequest::from(node_id));
                }
                Err(err) => {
                    warn!(
                        tag_id = %sub.tag_id,
                        source_address = %sub.source_address,
                        error = ?err,
                        "skipping Tag with unparseable OPC UA NodeId"
                    );
                }
            }
        }

        if items.is_empty() {
            return Ok(None);
        }

        let map = Arc::new(node_to_tag);
        let last_values = self.last_values.clone();
        let sub_id = session
            .create_subscription(
                self.config.publishing_interval,
                10,
                30,
                0,
                0,
                true,
                DataChangeCallback::new(move |dv: DataValue, item| {
                    let node_id = &item.item_to_monitor().node_id;
                    if let Some((tag_id, data_type)) = map.get(node_id) {
                        if let Some(sample) =
                            data_value_to_sample(tag_id, *data_type, dv, &last_values)
                        {
                            if let Err(err) = raw_tx.send(sample) {
                                warn!(
                                    tag_id = %tag_id,
                                    error = %err,
                                    "failed to forward OPC UA Sample from callback; receiver closed"
                                );
                            }
                        }
                    }
                }),
            )
            .await
            .map_err(|e| format!("create_subscription failed: {e}"))?;

        session
            .create_monitored_items(sub_id, TimestampsToReturn::Both, items)
            .await
            .map_err(|e| format!("create_monitored_items failed: {e}"))?;

        info!(
            endpoint = %self.config.endpoint_url,
            subscription_id = sub_id,
            monitored_tags = subs.len(),
            "subscribed to OPC UA Tags"
        );
        Ok(Some(sub_id))
    }
}

#[async_trait]
impl ProtocolDriver for OpcUaDriver {
    fn is_connected(&self) -> bool {
        self.connected.load(Ordering::SeqCst)
    }

    async fn run(
        &self,
        mut subscriptions_rx: watch::Receiver<Vec<TagSubscription>>,
        sample_tx: mpsc::Sender<Sample>,
        mut shutdown_rx: watch::Receiver<bool>,
    ) -> Result<(), DriverError> {
        let mut backoff = self.config.initial_retry_delay;
        let (raw_tx, mut raw_rx) = mpsc::unbounded_channel::<Sample>();
        let forward_tx = sample_tx.clone();
        let forward_task = tokio::spawn(async move {
            while let Some(sample) = raw_rx.recv().await {
                match forward_tx.try_send(sample) {
                    Ok(()) => {}
                    Err(mpsc::error::TrySendError::Full(sample)) => {
                        warn!(
                            tag_id = %sample.tag_id,
                            "Edge Collector sample channel full; applying async backpressure instead of dropping Sample"
                        );
                        if forward_tx.send(sample).await.is_err() {
                            warn!("Edge Collector sample channel closed while applying backpressure");
                            break;
                        }
                    }
                    Err(mpsc::error::TrySendError::Closed(_)) => {
                        debug!("Edge Collector sample channel closed");
                        break;
                    }
                }
            }
        });

        'reconnect: loop {
            if *shutdown_rx.borrow() || sample_tx.is_closed() {
                break 'reconnect;
            }

            let (session, mut ev_task) = match self.connect_session().await {
                Ok(pair) => {
                    backoff = self.config.initial_retry_delay;
                    info!(endpoint = %self.config.endpoint_url, "OPC UA Protocol Driver connected");
                    pair
                }
                Err(err) => {
                    warn!(
                        endpoint = %self.config.endpoint_url,
                        retry_in_ms = backoff.as_millis() as u64,
                        error = %err,
                        "OPC UA connection failed; retrying with backoff"
                    );
                    let sleep = tokio::time::sleep(backoff);
                    tokio::pin!(sleep);
                    tokio::select! {
                        _ = &mut sleep => {}
                        _ = shutdown_rx.changed() => {
                            if *shutdown_rx.borrow() {
                                break 'reconnect;
                            }
                        }
                    }
                    backoff = (backoff * 2).min(self.config.max_retry_delay);
                    continue 'reconnect;
                }
            };

            let initial_subs = subscriptions_rx.borrow_and_update().clone();
            let mut active_sub_id = match self
                .subscribe_tags(&session, &initial_subs, raw_tx.clone())
                .await
            {
                Ok(id) => id,
                Err(err) => {
                    warn!(
                        endpoint = %self.config.endpoint_url,
                        error = %err,
                        "failed to subscribe initial OPC UA Tags; reconnecting"
                    );
                    let _ = session.disconnect().await;
                    let _ = ev_task.await;
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(self.config.max_retry_delay);
                    continue 'reconnect;
                }
            };

            loop {
                tokio::select! {
                    _ = shutdown_rx.changed() => {
                        if *shutdown_rx.borrow() {
                            let _ = session.disconnect().await;
                            let _ = ev_task.await;
                            break 'reconnect;
                        }
                    }
                    changed = subscriptions_rx.changed() => {
                        if changed.is_err() {
                            let _ = session.disconnect().await;
                            let _ = ev_task.await;
                            break 'reconnect;
                        }
                        let updated_subs = subscriptions_rx.borrow_and_update().clone();
                        if let Some(old_id) = active_sub_id.take() {
                            let _ = session.delete_subscription(old_id).await;
                        }
                        match self.subscribe_tags(&session, &updated_subs, raw_tx.clone()).await {
                            Ok(id) => active_sub_id = id,
                            Err(err) => {
                                warn!(
                                    endpoint = %self.config.endpoint_url,
                                    error = %err,
                                    "failed to reload OPC UA subscriptions; reconnecting"
                                );
                                let _ = session.disconnect().await;
                                let _ = ev_task.await;
                                continue 'reconnect;
                            }
                        }
                    }
                    _ = &mut ev_task => {
                        if *shutdown_rx.borrow() {
                            break 'reconnect;
                        }
                        warn!(
                            endpoint = %self.config.endpoint_url,
                            "OPC UA session event loop ended unexpectedly; reconnecting"
                        );
                        tokio::time::sleep(backoff).await;
                        backoff = (backoff * 2).min(self.config.max_retry_delay);
                        continue 'reconnect;
                    }
                }
            }
        }

        drop(raw_tx);
        let _ = forward_task.await;
        Ok(())
    }
}

fn default_value_for_type(data_type: DataType) -> SampleValue {
    match data_type {
        DataType::Float => SampleValue::Float(0.0),
        DataType::Integer => SampleValue::Integer(0),
        DataType::Boolean => SampleValue::Boolean(false),
        DataType::String => SampleValue::String(String::new()),
    }
}

fn data_value_to_sample(
    tag_id: &str,
    data_type: DataType,
    dv: DataValue,
    last_values: &Mutex<HashMap<TagId, SampleValue>>,
) -> Option<Sample> {
    let status = dv.status();
    let quality_code = if status.is_good() {
        QualityCode::Good
    } else if status.is_uncertain() {
        QualityCode::Uncertain
    } else {
        QualityCode::Bad
    };

    let timestamp = dv
        .source_timestamp
        .or(dv.server_timestamp)
        .map(|t| t.as_chrono())
        .unwrap_or_else(Utc::now);

    let value = match dv.value {
        Some(Variant::Double(v)) => SampleValue::Float(v),
        Some(Variant::Float(v)) => SampleValue::Float(v as f64),
        Some(Variant::Int64(v)) => SampleValue::Integer(v),
        Some(Variant::Int32(v)) => SampleValue::Integer(v as i64),
        Some(Variant::Int16(v)) => SampleValue::Integer(v as i64),
        Some(Variant::SByte(v)) => SampleValue::Integer(v as i64),
        Some(Variant::UInt64(v)) => SampleValue::Integer(v as i64),
        Some(Variant::UInt32(v)) => SampleValue::Integer(v as i64),
        Some(Variant::UInt16(v)) => SampleValue::Integer(v as i64),
        Some(Variant::Byte(v)) => SampleValue::Integer(v as i64),
        Some(Variant::Boolean(v)) => SampleValue::Boolean(v),
        Some(Variant::String(s)) => SampleValue::String(s.as_ref().to_owned()),
        None | Some(Variant::Empty) if quality_code != QualityCode::Good => last_values
            .lock()
            .ok()
            .and_then(|g| g.get(tag_id).cloned())
            .unwrap_or_else(|| default_value_for_type(data_type)),
        other => {
            debug!(tag_id, variant = ?other, "ignoring unsupported OPC UA Variant");
            return None;
        }
    };

    if quality_code != QualityCode::Bad {
        if let Ok(mut guard) = last_values.lock() {
            guard.insert(tag_id.to_owned(), value.clone());
        }
    }

    Some(Sample {
        tag_id: tag_id.to_owned(),
        timestamp,
        value,
        quality_code,
        raw_status_code: Some(status.bits()),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use opcua::types::{DateTime as OpcDateTime, StatusCode};

    #[test]
    fn bad_data_value_with_no_variant_preserves_last_known_value_or_tag_data_type() {
        let last_values: Mutex<HashMap<TagId, SampleValue>> = Mutex::new(HashMap::new());
        let dt = OpcDateTime::now();

        // 1. Float Tag: first receives Good 78.4, then Bad with no value (None) -> preserves 78.4 instead of fake 0.0
        let good_float = DataValue::new_at_status(Variant::Double(78.4), dt, StatusCode::Good);
        let s1 = data_value_to_sample("temp", DataType::Float, good_float, &last_values).unwrap();
        assert_eq!(s1.value, SampleValue::Float(78.4));
        assert_eq!(s1.quality_code, QualityCode::Good);

        let mut bad_empty = DataValue::null();
        bad_empty.status = Some(StatusCode::BadSensorFailure);
        bad_empty.source_timestamp = Some(dt);
        let s2 = data_value_to_sample("temp", DataType::Float, bad_empty.clone(), &last_values)
            .unwrap();
        assert_eq!(s2.quality_code, QualityCode::Bad);
        assert_eq!(
            s2.value,
            SampleValue::Float(78.4),
            "Bad Sample without Variant must preserve last known value instead of injecting 0.0"
        );

        // 2. Boolean Tag with no prior value -> preserves Boolean type rather than Float(0.0)
        let s_bool =
            data_value_to_sample("pump", DataType::Boolean, bad_empty.clone(), &last_values)
                .unwrap();
        assert_eq!(s_bool.quality_code, QualityCode::Bad);
        assert_eq!(s_bool.value, SampleValue::Boolean(false));

        // 3. Integer Tag with prior value 1450 -> preserves Integer(1450)
        let good_int = DataValue::new_at_status(Variant::Int64(1450), dt, StatusCode::Good);
        let _ = data_value_to_sample("rpm", DataType::Integer, good_int, &last_values).unwrap();
        let s_int =
            data_value_to_sample("rpm", DataType::Integer, bad_empty, &last_values).unwrap();
        assert_eq!(s_int.quality_code, QualityCode::Bad);
        assert_eq!(s_int.value, SampleValue::Integer(1450));
    }
}
