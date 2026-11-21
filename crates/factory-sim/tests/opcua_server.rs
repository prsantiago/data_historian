use factory_sim::commands::{FaultKind, FaultTarget, SimCommand};
use factory_sim::scenario::{Scenario, ScenarioOverrides};
use factory_sim::server::{FactorySimulator, SimulatorConfig};
use opcua::client::{ClientBuilder, IdentityToken, Session};
use opcua::crypto::SecurityPolicy;
use opcua::types::{
    DataValue, MessageSecurityMode, NodeId, ReadValueId, StatusCode, TimestampsToReturn,
    UserTokenPolicy, Variant,
};
use std::sync::Arc;
use std::time::Duration;
use tokio::task::JoinHandle;

async fn connect_test_client(
    endpoint_url: &str,
) -> Result<(Arc<Session>, JoinHandle<StatusCode>), String> {
    let mut client = ClientBuilder::new()
        .application_name("factory-sim-test-client")
        .application_uri("urn:data-historian:factory-sim-test-client")
        .trust_server_certs(true)
        .session_retry_limit(0)
        .client()
        .map_err(|e| format!("client builder failed: {e:?}"))?;

    let (session, event_loop) = client
        .connect_to_matching_endpoint(
            (
                endpoint_url,
                SecurityPolicy::None.to_str(),
                MessageSecurityMode::None,
                UserTokenPolicy::anonymous(),
            ),
            IdentityToken::Anonymous,
        )
        .await
        .map_err(|e| format!("connect failed: {e}"))?;

    let ev_handle = event_loop.spawn();
    session.wait_for_connection().await;
    Ok((session, ev_handle))
}

async fn read_node(session: &Session, ns: u16, id: &str) -> DataValue {
    let read_ids = [ReadValueId::new_value(NodeId::new(ns, id))];
    let mut vals = session
        .read(&read_ids, TimestampsToReturn::Both, 0.0)
        .await
        .expect("OPC UA read should succeed");
    vals.remove(0)
}

#[tokio::test]
async fn live_opcua_client_reads_mixed_type_tags_and_live_updates() {
    let scenario = Scenario::load("normal")
        .unwrap()
        .with_overrides(&ScenarioOverrides {
            tags: Some(12),
            rate_ms: Some(50),
            seed: Some(42),
            failure_rate: Some(0.0),
            drop_rate: Some(0.0),
            fault_rate: Some(0.0),
            ..Default::default()
        })
        .unwrap();

    let sim = FactorySimulator::start(SimulatorConfig {
        host: "127.0.0.1".into(),
        port: 0,
        scenario,
    })
    .await
    .expect("simulator should start");

    let (session, ev_handle) = connect_test_client(sim.endpoint_url())
        .await
        .expect("client should connect");
    let ns = sim.namespace_index();

    // Float tag
    let temp = read_node(&session, ns, "PlantA/Line1/Reactor1/Temperature").await;
    assert!(temp.status().is_good(), "status={}", temp.status());
    let first_temp = match temp.value {
        Some(Variant::Double(v)) => v,
        other => panic!("expected Double for Temperature, got {other:?}"),
    };

    // Integer tag
    let speed = read_node(&session, ns, "PlantA/Line1/Reactor1/AgitatorSpeed").await;
    assert!(speed.status().is_good());
    assert!(
        matches!(speed.value, Some(Variant::Int64(_))),
        "expected Int64 for AgitatorSpeed, got {:?}",
        speed.value
    );

    // Boolean tag
    let pump = read_node(&session, ns, "PlantA/Line1/PumpStation1/PumpRunning").await;
    assert!(pump.status().is_good());
    assert!(
        matches!(pump.value, Some(Variant::Boolean(_))),
        "expected Boolean for PumpRunning, got {:?}",
        pump.value
    );

    // String tag
    let state = read_node(&session, ns, "PlantA/Line1/Reactor1/MachineState").await;
    assert!(state.status().is_good());
    match &state.value {
        Some(Variant::String(s)) => {
            let text = s.as_ref();
            assert!(
                matches!(text, "IDLE" | "RUNNING" | "FAULT"),
                "unexpected machine state: {text}"
            );
        }
        other => panic!("expected String for MachineState, got {other:?}"),
    }

    // Verify live updates change the timestamp/value over time
    tokio::time::sleep(Duration::from_millis(160)).await;
    let temp2 = read_node(&session, ns, "PlantA/Line1/Reactor1/Temperature").await;
    let second_temp = match temp2.value {
        Some(Variant::Double(v)) => v,
        other => panic!("expected Double, got {other:?}"),
    };
    assert!(
        (second_temp - first_temp).abs() > 0.0 || temp2.source_timestamp != temp.source_timestamp,
        "expected live update on Temperature"
    );

    let _ = session.disconnect().await;
    let _ = ev_handle.await;
    sim.shutdown().await;
}

#[tokio::test]
async fn live_fault_injection_propagates_bad_uncertain_spike_freeze_and_clear() {
    let scenario = Scenario::load("normal")
        .unwrap()
        .with_overrides(&ScenarioOverrides {
            tags: Some(12),
            rate_ms: Some(40),
            seed: Some(7),
            failure_rate: Some(0.0),
            spike_rate: Some(0.0),
            fault_rate: Some(0.0),
            drop_rate: Some(0.0),
            ..Default::default()
        })
        .unwrap();

    let sim = FactorySimulator::start(SimulatorConfig {
        host: "127.0.0.1".into(),
        port: 0,
        scenario,
    })
    .await
    .expect("simulator should start");

    let (session, ev_handle) = connect_test_client(sim.endpoint_url())
        .await
        .expect("client should connect");
    let ns = sim.namespace_index();
    let tag_id = "PlantA/Line1/Reactor1/Temperature";

    // Baseline Good
    let base_dv = read_node(&session, ns, tag_id).await;
    assert!(base_dv.status().is_good());
    let baseline = match base_dv.value {
        Some(Variant::Double(v)) => v,
        other => panic!("expected Double, got {other:?}"),
    };

    // Inject Bad Quality Code Fault
    sim.send_command(SimCommand::InjectFault {
        target: FaultTarget::Tag(tag_id.into()),
        fault: FaultKind::Bad,
    })
    .await
    .unwrap();
    let bad_dv = read_node(&session, ns, tag_id).await;
    assert!(
        bad_dv.status().is_bad(),
        "expected Bad status, got {}",
        bad_dv.status()
    );

    // Inject Uncertain Quality Code Fault
    sim.send_command(SimCommand::InjectFault {
        target: FaultTarget::Tag(tag_id.into()),
        fault: FaultKind::Uncertain,
    })
    .await
    .unwrap();
    let unc_dv = read_node(&session, ns, tag_id).await;
    assert!(
        unc_dv.status().is_uncertain(),
        "expected Uncertain status, got {}",
        unc_dv.status()
    );

    // Clear Fault -> Good again
    sim.send_command(SimCommand::ClearFault {
        target: FaultTarget::Tag(tag_id.into()),
    })
    .await
    .unwrap();
    let good_dv = read_node(&session, ns, tag_id).await;
    assert!(
        good_dv.status().is_good(),
        "expected Good status after clear, got {}",
        good_dv.status()
    );

    // Inject Spike Fault (+500)
    sim.send_command(SimCommand::InjectFault {
        target: FaultTarget::Tag(tag_id.into()),
        fault: FaultKind::Spike(Some(500.0)),
    })
    .await
    .unwrap();
    let spike_dv = read_node(&session, ns, tag_id).await;
    let spiked_val = match spike_dv.value {
        Some(Variant::Double(v)) => v,
        other => panic!("expected Double, got {other:?}"),
    };
    assert!(
        spiked_val > baseline + 400.0,
        "expected spike ({spiked_val}) > baseline ({baseline}) + 400"
    );

    // Clear spike, inject Freeze Fault
    sim.send_command(SimCommand::ClearFault {
        target: FaultTarget::Tag(tag_id.into()),
    })
    .await
    .unwrap();
    sim.send_command(SimCommand::InjectFault {
        target: FaultTarget::Tag(tag_id.into()),
        fault: FaultKind::Freeze,
    })
    .await
    .unwrap();
    let frozen_1 = read_node(&session, ns, tag_id).await.value;
    tokio::time::sleep(Duration::from_millis(140)).await;
    let frozen_2 = read_node(&session, ns, tag_id).await.value;
    assert_eq!(frozen_1, frozen_2, "frozen tag must hold exact value");

    let _ = session.disconnect().await;
    let _ = ev_handle.await;
    sim.shutdown().await;
}

#[tokio::test]
async fn disconnect_and_reconnect_stops_and_restores_opcua_endpoint() {
    let scenario = Scenario::load("normal")
        .unwrap()
        .with_overrides(&ScenarioOverrides {
            tags: Some(4),
            rate_ms: Some(50),
            seed: Some(12),
            failure_rate: Some(0.0),
            drop_rate: Some(0.0),
            fault_rate: Some(0.0),
            ..Default::default()
        })
        .unwrap();

    let sim = FactorySimulator::start(SimulatorConfig {
        host: "127.0.0.1".into(),
        port: 0,
        scenario,
    })
    .await
    .expect("simulator should start");

    let endpoint = sim.endpoint_url().to_owned();
    let ns = sim.namespace_index();

    // Initial connection works
    let (session, ev_handle) = connect_test_client(&endpoint)
        .await
        .expect("initial connect should succeed");
    let dv = read_node(&session, ns, "PlantA/Line1/Reactor1/Temperature").await;
    assert!(dv.status().is_good());
    let _ = session.disconnect().await;
    let _ = ev_handle.await;

    // Disconnect the OPC UA server
    sim.send_command(SimCommand::Disconnect { duration_ms: None })
        .await
        .unwrap();

    // Connecting while disconnected must fail
    let offline_connect = connect_test_client(&endpoint).await;
    assert!(
        offline_connect.is_err(),
        "client connect should fail while simulator is disconnected"
    );

    // Reconnect brings the OPC UA server back on the exact same port
    sim.send_command(SimCommand::Reconnect).await.unwrap();

    let (session2, ev_handle2) = connect_test_client(&endpoint)
        .await
        .expect("reconnect should succeed after simulator comes back online");
    let dv2 = read_node(&session2, ns, "PlantA/Line1/Reactor1/Temperature").await;
    assert!(dv2.status().is_good());

    let _ = session2.disconnect().await;
    let _ = ev_handle2.await;
    sim.shutdown().await;
}

#[tokio::test]
async fn deterministic_seeded_opcua_servers_produce_identical_values() {
    let scenario = Scenario::load("degraded")
        .unwrap()
        .with_overrides(&ScenarioOverrides {
            tags: Some(12),
            rate_ms: Some(60_000),
            seed: Some(2026),
            ..Default::default()
        })
        .unwrap();

    let sim_a = FactorySimulator::start(SimulatorConfig {
        host: "127.0.0.1".into(),
        port: 0,
        scenario: scenario.clone(),
    })
    .await
    .expect("sim_a should start");

    let sim_b = FactorySimulator::start(SimulatorConfig {
        host: "127.0.0.1".into(),
        port: 0,
        scenario,
    })
    .await
    .expect("sim_b should start");

    let (sess_a, ev_a) = connect_test_client(sim_a.endpoint_url()).await.unwrap();
    let (sess_b, ev_b) = connect_test_client(sim_b.endpoint_url()).await.unwrap();

    let ns_a = sim_a.namespace_index();
    let ns_b = sim_b.namespace_index();

    for tag in sim_a.tags() {
        let dv_a = read_node(&sess_a, ns_a, &tag.id).await;
        let dv_b = read_node(&sess_b, ns_b, &tag.id).await;
        assert_eq!(dv_a.value, dv_b.value, "value mismatch for {}", tag.id);
        assert_eq!(dv_a.status(), dv_b.status(), "status mismatch for {}", tag.id);
    }

    let _ = sess_a.disconnect().await;
    let _ = ev_a.await;
    let _ = sess_b.disconnect().await;
    let _ = ev_b.await;
    sim_a.shutdown().await;
    sim_b.shutdown().await;
}

#[tokio::test]
async fn timed_disconnect_automatically_recovers_opcua_endpoint() {
    let scenario = Scenario::load("normal")
        .unwrap()
        .with_overrides(&ScenarioOverrides {
            tags: Some(4),
            rate_ms: Some(50),
            seed: Some(9),
            failure_rate: Some(0.0),
            drop_rate: Some(0.0),
            fault_rate: Some(0.0),
            ..Default::default()
        })
        .unwrap();

    let sim = FactorySimulator::start(SimulatorConfig {
        host: "127.0.0.1".into(),
        port: 0,
        scenario,
    })
    .await
    .expect("simulator should start");

    let endpoint = sim.endpoint_url().to_owned();
    let ns = sim.namespace_index();

    sim.send_command(SimCommand::Disconnect {
        duration_ms: Some(150),
    })
    .await
    .unwrap();

    // Wait for automatic recovery
    let mut recovered = None;
    for _ in 0..20 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        if let Ok(conn) = connect_test_client(&endpoint).await {
            recovered = Some(conn);
            break;
        }
    }

    let (session, ev_handle) = recovered.expect("simulator should auto-recover after timed disconnect");
    let dv = read_node(&session, ns, "PlantA/Line1/Reactor1/Temperature").await;
    assert!(dv.status().is_good());

    let _ = session.disconnect().await;
    let _ = ev_handle.await;
    sim.shutdown().await;
}
