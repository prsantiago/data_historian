use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration as StdDuration;

use chrono::{Duration, TimeZone, Utc};
use futures_util::{SinkExt, StreamExt};
use historian_server::{
    api::{build_router_with_collector_timeout, AppState},
    storage::memory::InMemoryStore,
};
use shared::{
    CollectorHeartbeat, CollectorStatus, IngestBatchRequest, QualityCode, Sample, SampleValue,
    WsClientMessage, WsServerMessage,
};
use tokio::net::TcpListener;
use tokio::time::timeout;
use tokio_tungstenite::{connect_async, tungstenite::Message};

async fn spawn_test_server(collector_stale_after: Duration) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let store = Arc::new(InMemoryStore::new());
    let state = AppState {
        ts_store: store.clone(),
        metadata_store: store,
    };
    let router = build_router_with_collector_timeout(state, None, collector_stale_after);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    (addr, handle)
}

async fn send_ws_json<S>(ws: &mut S, msg: &WsClientMessage)
where
    S: SinkExt<Message> + Unpin,
    S::Error: std::fmt::Debug,
{
    let text = serde_json::to_string(msg).unwrap();
    ws.send(Message::Text(text.into())).await.unwrap();
}

async fn recv_ws_json<S>(ws: &mut S, wait: StdDuration) -> Option<WsServerMessage>
where
    S: StreamExt<Item = Result<Message, tokio_tungstenite::tungstenite::Error>> + Unpin,
{
    let frame = timeout(wait, ws.next()).await.ok()??.ok()?;
    match frame {
        Message::Text(text) => Some(serde_json::from_str(&text).unwrap()),
        _ => None,
    }
}

#[tokio::test]
async fn websocket_streams_only_subscribed_tags_and_respects_unsubscribe() {
    let (addr, server_handle) = spawn_test_server(Duration::seconds(15)).await;
    let ws_url = format!("ws://{addr}/api/v1/ws/live");
    let (mut ws, _) = connect_async(&ws_url).await.expect("connect to /api/v1/ws/live");

    send_ws_json(
        &mut ws,
        &WsClientMessage::SubscribeTags {
            tag_ids: vec!["reactor-temp".to_string()],
        },
    )
    .await;

    // Allow subscription message to be processed before ingesting.
    tokio::time::sleep(StdDuration::from_millis(25)).await;

    let t0 = Utc.with_ymd_and_hms(2026, 2, 1, 9, 0, 0).unwrap();
    let batch = IngestBatchRequest {
        samples: vec![
            Sample {
                tag_id: "reactor-temp".to_string(),
                timestamp: t0,
                value: SampleValue::Float(74.2),
                quality_code: QualityCode::Good,
                raw_status_code: None,
            },
            Sample {
                tag_id: "pump-pressure".to_string(),
                timestamp: t0,
                value: SampleValue::Float(3.8),
                quality_code: QualityCode::Good,
                raw_status_code: None,
            },
        ],
    };

    let http = reqwest::Client::new();
    let resp = http
        .post(format!("http://{addr}/api/v1/ingest"))
        .json(&batch)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::OK);

    let msg = recv_ws_json(&mut ws, StdDuration::from_secs(2))
        .await
        .expect("should receive subscribed Sample over WebSocket");
    match msg {
        WsServerMessage::Samples { samples } => {
            assert_eq!(samples.len(), 1);
            assert_eq!(samples[0].tag_id, "reactor-temp");
            assert_eq!(samples[0].value, SampleValue::Float(74.2));
        }
        other => panic!("expected Samples message, got {other:?}"),
    }

    // Unsubscribe and confirm no further Samples arrive for reactor-temp.
    send_ws_json(
        &mut ws,
        &WsClientMessage::UnsubscribeTags {
            tag_ids: vec!["reactor-temp".to_string()],
        },
    )
    .await;
    tokio::time::sleep(StdDuration::from_millis(25)).await;

    let batch2 = IngestBatchRequest {
        samples: vec![Sample {
            tag_id: "reactor-temp".to_string(),
            timestamp: t0 + Duration::seconds(1),
            value: SampleValue::Float(75.0),
            quality_code: QualityCode::Good,
            raw_status_code: None,
        }],
    };
    let resp2 = http
        .post(format!("http://{addr}/api/v1/ingest"))
        .json(&batch2)
        .send()
        .await
        .unwrap();
    assert_eq!(resp2.status(), reqwest::StatusCode::OK);

    let unexpected = recv_ws_json(&mut ws, StdDuration::from_millis(150)).await;
    assert!(
        unexpected.is_none(),
        "unsubscribed client should not receive Samples, got {unexpected:?}"
    );

    server_handle.abort();
}

#[tokio::test]
async fn websocket_subscribe_all_tags_receives_every_ingested_tag() {
    let (addr, server_handle) = spawn_test_server(Duration::seconds(15)).await;
    let ws_url = format!("ws://{addr}/api/v1/ws");
    let (mut ws, _) = connect_async(&ws_url).await.unwrap();

    send_ws_json(&mut ws, &WsClientMessage::SubscribeAllTags).await;
    tokio::time::sleep(StdDuration::from_millis(25)).await;

    let t0 = Utc.with_ymd_and_hms(2026, 2, 1, 9, 5, 0).unwrap();
    let batch = IngestBatchRequest {
        samples: vec![
            Sample {
                tag_id: "tag-a".to_string(),
                timestamp: t0,
                value: SampleValue::Float(10.0),
                quality_code: QualityCode::Good,
                raw_status_code: None,
            },
            Sample {
                tag_id: "tag-b".to_string(),
                timestamp: t0,
                value: SampleValue::Boolean(true),
                quality_code: QualityCode::Bad,
                raw_status_code: Some(0x8000_0000),
            },
        ],
    };

    let http = reqwest::Client::new();
    let resp = http
        .post(format!("http://{addr}/api/v1/ingest"))
        .json(&batch)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::OK);

    let msg = recv_ws_json(&mut ws, StdDuration::from_secs(2))
        .await
        .expect("should receive all Samples");
    match msg {
        WsServerMessage::Samples { samples } => {
            assert_eq!(samples.len(), 2);
            assert_eq!(samples[0].tag_id, "tag-a");
            assert_eq!(samples[1].tag_id, "tag-b");
            assert_eq!(samples[1].quality_code, QualityCode::Bad);
        }
        other => panic!("expected Samples, got {other:?}"),
    }

    server_handle.abort();
}

#[tokio::test]
async fn websocket_streams_collector_heartbeats_and_offline_transitions() {
    let (addr, server_handle) = spawn_test_server(Duration::milliseconds(150)).await;
    let ws_url = format!("ws://{addr}/api/v1/ws");

    let (mut ws_sub, _) = connect_async(&ws_url).await.unwrap();
    let (mut ws_unsub, _) = connect_async(&ws_url).await.unwrap();

    send_ws_json(&mut ws_sub, &WsClientMessage::SubscribeCollectors).await;
    tokio::time::sleep(StdDuration::from_millis(25)).await;

    let http = reqwest::Client::new();
    let hb1 = CollectorHeartbeat {
        collector_id: "edge-line-1".to_string(),
        status: CollectorStatus::Online,
        samples_per_sec: 12.5,
        backlog_count: 0,
        buffer_disk_bytes: 16_384,
        source_connected: true,
        last_ack_at: Some(Utc::now()),
        evicted_samples: 0,
    };
    let resp = http
        .post(format!("http://{addr}/api/v1/collectors/heartbeat"))
        .json(&hb1)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::OK);

    let msg1 = recv_ws_json(&mut ws_sub, StdDuration::from_secs(2))
        .await
        .expect("subscribed client should receive Online heartbeat");
    match msg1 {
        WsServerMessage::CollectorHealth { collector } => {
            assert_eq!(collector.collector_id, "edge-line-1");
            assert_eq!(collector.status, CollectorStatus::Online);
            assert_eq!(collector.samples_per_sec, 12.5);
            assert_eq!(collector.backlog_count, 0);
        }
        other => panic!("expected CollectorHealth, got {other:?}"),
    }

    // Unsubscribed client must not receive collector health events.
    let unsub_msg = recv_ws_json(&mut ws_unsub, StdDuration::from_millis(80)).await;
    assert!(unsub_msg.is_none());

    // Post ReplayingBacklog update.
    let hb2 = CollectorHeartbeat {
        collector_id: "edge-line-1".to_string(),
        status: CollectorStatus::ReplayingBacklog,
        samples_per_sec: 48.0,
        backlog_count: 120,
        buffer_disk_bytes: 65_536,
        source_connected: true,
        last_ack_at: Some(Utc::now()),
        evicted_samples: 2,
    };
    let resp2 = http
        .post(format!("http://{addr}/api/v1/collectors/heartbeat"))
        .json(&hb2)
        .send()
        .await
        .unwrap();
    assert_eq!(resp2.status(), reqwest::StatusCode::OK);

    let msg2 = recv_ws_json(&mut ws_sub, StdDuration::from_secs(2))
        .await
        .expect("subscribed client should receive ReplayingBacklog heartbeat");
    match msg2 {
        WsServerMessage::CollectorHealth { collector } => {
            assert_eq!(collector.status, CollectorStatus::ReplayingBacklog);
            assert_eq!(collector.backlog_count, 120);
            assert_eq!(collector.samples_per_sec, 48.0);
        }
        other => panic!("expected CollectorHealth, got {other:?}"),
    }

    // Wait for staleness timeout to trigger live Offline transition broadcast.
    let msg3 = recv_ws_json(&mut ws_sub, StdDuration::from_secs(2))
        .await
        .expect("subscribed client should receive live Offline transition");
    match msg3 {
        WsServerMessage::CollectorHealth { collector } => {
            assert_eq!(collector.collector_id, "edge-line-1");
            assert_eq!(collector.status, CollectorStatus::Offline);
            assert_eq!(collector.samples_per_sec, 0.0);
        }
        other => panic!("expected CollectorHealth Offline, got {other:?}"),
    }

    // Unsubscribe and verify no further collector updates are pushed.
    send_ws_json(&mut ws_sub, &WsClientMessage::UnsubscribeCollectors).await;
    tokio::time::sleep(StdDuration::from_millis(25)).await;

    let resp3 = http
        .post(format!("http://{addr}/api/v1/collectors/heartbeat"))
        .json(&hb1)
        .send()
        .await
        .unwrap();
    assert_eq!(resp3.status(), reqwest::StatusCode::OK);

    let after_unsub = recv_ws_json(&mut ws_sub, StdDuration::from_millis(120)).await;
    assert!(after_unsub.is_none());

    server_handle.abort();
}
