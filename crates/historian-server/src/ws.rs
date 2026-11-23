use std::collections::HashSet;
use std::sync::Arc;

use axum::{
    extract::ws::{Message, WebSocket, WebSocketUpgrade},
    response::Response,
};
use futures_util::{SinkExt, StreamExt};
use shared::{CollectorHealth, Sample, TagId, WsClientMessage, WsServerMessage};
use tokio::sync::broadcast;
use tracing::{debug, warn};

const BROADCAST_CAPACITY: usize = 512;

#[derive(Debug, Clone)]
pub enum LiveEvent {
    Samples(Arc<Vec<Sample>>),
    CollectorHealth(CollectorHealth),
}

/// Broadcast hub fanning out newly ingested Samples and Edge Collector health updates
/// to subscribed WebSocket clients.
#[derive(Clone)]
pub struct LiveHub {
    tx: broadcast::Sender<LiveEvent>,
}

impl Default for LiveHub {
    fn default() -> Self {
        Self::new()
    }
}

impl LiveHub {
    pub fn new() -> Self {
        let (tx, _) = broadcast::channel(BROADCAST_CAPACITY);
        Self { tx }
    }

    pub fn publish_samples(&self, samples: Vec<Sample>) {
        if samples.is_empty() {
            return;
        }
        let _ = self.tx.send(LiveEvent::Samples(Arc::new(samples)));
    }

    pub fn publish_collector_health(&self, collector: CollectorHealth) {
        let _ = self.tx.send(LiveEvent::CollectorHealth(collector));
    }

    pub fn subscribe(&self) -> broadcast::Receiver<LiveEvent> {
        self.tx.subscribe()
    }

    pub fn receiver_count(&self) -> usize {
        self.tx.receiver_count()
    }
}

#[derive(Default)]
struct ClientSubscriptions {
    tag_ids: HashSet<TagId>,
    all_tags: bool,
    collectors: bool,
}

impl ClientSubscriptions {
    fn apply(&mut self, msg: WsClientMessage) {
        match msg {
            WsClientMessage::SubscribeTags { tag_ids } => {
                for id in tag_ids {
                    if !id.trim().is_empty() {
                        self.tag_ids.insert(id);
                    }
                }
            }
            WsClientMessage::UnsubscribeTags { tag_ids } => {
                for id in tag_ids {
                    self.tag_ids.remove(&id);
                }
            }
            WsClientMessage::SubscribeAllTags => {
                self.all_tags = true;
            }
            WsClientMessage::UnsubscribeAllTags => {
                self.all_tags = false;
            }
            WsClientMessage::SubscribeCollectors => {
                self.collectors = true;
            }
            WsClientMessage::UnsubscribeCollectors => {
                self.collectors = false;
            }
        }
    }

    fn filter_event(&self, event: LiveEvent) -> Option<WsServerMessage> {
        match event {
            LiveEvent::Samples(samples) => {
                if self.all_tags {
                    return Some(WsServerMessage::Samples {
                        samples: (*samples).clone(),
                    });
                }
                if self.tag_ids.is_empty() {
                    return None;
                }
                let matched: Vec<Sample> = samples
                    .iter()
                    .filter(|s| self.tag_ids.contains(&s.tag_id))
                    .cloned()
                    .collect();
                if matched.is_empty() {
                    None
                } else {
                    Some(WsServerMessage::Samples { samples: matched })
                }
            }
            LiveEvent::CollectorHealth(collector) => {
                if self.collectors {
                    Some(WsServerMessage::CollectorHealth { collector })
                } else {
                    None
                }
            }
        }
    }
}

pub fn handle_ws_upgrade(ws: WebSocketUpgrade, hub: LiveHub) -> Response {
    ws.on_upgrade(move |socket| run_ws_session(socket, hub))
}

async fn run_ws_session(socket: WebSocket, hub: LiveHub) {
    let (mut ws_tx, mut ws_rx) = socket.split();
    let mut rx = hub.subscribe();
    let mut subs = ClientSubscriptions::default();

    loop {
        tokio::select! {
            incoming = ws_rx.next() => {
                match incoming {
                    Some(Ok(Message::Text(text))) => {
                        match serde_json::from_str::<WsClientMessage>(&text) {
                            Ok(cmd) => subs.apply(cmd),
                            Err(err) => {
                                debug!(%err, "ignoring invalid WebSocket client message");
                            }
                        }
                    }
                    Some(Ok(Message::Ping(payload))) => {
                        if ws_tx.send(Message::Pong(payload)).await.is_err() {
                            break;
                        }
                    }
                    Some(Ok(Message::Close(_))) | None => break,
                    Some(Ok(_)) => {}
                    Some(Err(err)) => {
                        debug!(%err, "WebSocket receive error; closing session");
                        break;
                    }
                }
            }
            event = rx.recv() => {
                match event {
                    Ok(live_event) => {
                        if let Some(msg) = subs.filter_event(live_event) {
                            match serde_json::to_string(&msg) {
                                Ok(json) => {
                                    if ws_tx.send(Message::Text(json.into())).await.is_err() {
                                        break;
                                    }
                                }
                                Err(err) => {
                                    warn!(%err, "failed to serialize WebSocket server message");
                                }
                            }
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(skipped)) => {
                        warn!(skipped, "WebSocket client lagged behind live broadcast channel");
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
        }
    }
}
