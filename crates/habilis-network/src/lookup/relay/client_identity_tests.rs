//! What a relay of ours sees of the engine: each way the engine reaches a relay carries the
//! identity of the process. The rule itself is in `habilis_network_iroh_webrtc_transport`.

use std::future::{self, Future};
use std::net::Ipv4Addr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use n0_future::task;
use tokio::time;

use iroh::endpoint::{Builder, presets};
use iroh::{Endpoint, EndpointAddr, RelayMode, RelayUrl};
use iroh_relay::server::{Access, AccessControl, ClientRequest, RelayConfig, Server, ServerConfig};

use super::{
    ClientIdentity, RENDEZVOUS_RELAY_LADDER_URLS, move_relay_in_place, one_rung_mode, relay_config,
    relay_rung_reachable,
};
use crate::lookup::{TransportHandles, build_endpoint_keeping_mdns};
use crate::protocol::meshes::{LookupOpts, RelayChoice};
use habilis_network_iroh_webrtc_transport::test_override;

fn identity() -> ClientIdentity {
    ClientIdentity::new("agent-gossip", "0.21.0").expect("a valid identity")
}

fn url(raw: &str) -> RelayUrl {
    raw.parse().expect("a literal relay URL parses")
}

/// A relay access that lets everyone in and keeps the `User-Agent` of each connect.
#[derive(Debug, Default)]
struct Recorder {
    agents: Mutex<Vec<Option<String>>>,
}

impl AccessControl for Recorder {
    fn on_connect(&self, request: &ClientRequest) -> impl Future<Output = Access> + Send {
        let header = request.headers().get("user-agent");
        let agent: Option<String> = header
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        self.agents.lock().expect("the recorder lock").push(agent);
        future::ready(Access::Allow)
    }
}

impl Recorder {
    fn agents(&self) -> Vec<Option<String>> {
        self.agents.lock().expect("the recorder lock").clone()
    }
}

/// A plain-HTTP relay on this machine that reports each connect to a recorder.
async fn recording_relay() -> (RelayUrl, Server, Arc<Recorder>) {
    // The relay server holds the access hook, and the test reads it.
    let recorder = Arc::new(Recorder::default());
    let mut config = ServerConfig::default();
    let mut relay = RelayConfig::new((Ipv4Addr::LOCALHOST, 0));
    relay.access = Arc::clone(&recorder) as _;
    config.relay = Some(relay);
    config.quic = None;
    let server = Server::spawn(config).await.expect("the relay spawns");
    let address = server.http_addr().expect("the relay has an HTTP address");
    (url(&format!("http://{address}/")), server, recorder)
}

async fn online(builder: Builder) -> Endpoint {
    let endpoint = builder.bind().await.expect("bind the endpoint");
    time::timeout(Duration::from_secs(15), endpoint.online())
        .await
        .expect("the endpoint is online within 15 s");
    endpoint
}

/// **Every endpoint of a session sends the identity once the setter ran.**
///
/// Two endpoints, one of them moved to a second relay in place as a failover does it: each
/// `/relay` upgrade the relays count carries the identity.
#[test]
fn every_relay_connect_of_a_session_carries_the_identity() {
    let guard = ::habilis_network_test_tracing::init();
    let _set = test_override::set(Some(identity()));
    ::habilis_network_test_tracing::run(guard, async {
        let (first, _first_server, first_recorder) = recording_relay().await;
        let (second, _second_server, second_recorder) = recording_relay().await;
        let one_builder: Builder =
            super::endpoint_builder(presets::Minimal).relay_mode(one_rung_mode(Some(&first)));
        let one = online(one_builder).await;
        let other_builder: Builder =
            super::endpoint_builder(presets::Minimal).relay_mode(one_rung_mode(Some(&first)));
        let other = online(other_builder).await;
        move_relay_in_place(&one, &first, &second).await;
        time::timeout(Duration::from_secs(15), async {
            while second_recorder.agents().is_empty() {
                time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("the endpoint connects to the relay it moved to");
        let expected = Some("agent-gossip/0.21.0".to_owned());
        for (name, agents) in [
            ("first", first_recorder.agents()),
            ("second", second_recorder.agents()),
        ] {
            assert!(!agents.is_empty(), "the {name} relay saw a connect");
            assert!(
                agents.iter().all(|agent| *agent == expected),
                "every connect to the {name} relay carries the identity: {agents:?}"
            );
        }
        one.close().await;
        other.close().await;
    });
}

/// **A relay that the map of the endpoint holds, with the config of the ladder, carries the
/// identity.**
///
/// The configs of the ladder have no identity of their own, so the function of the builder is
/// what gives it. The map has 2 relays, as the ladder has many, and the endpoint homes on one.
#[test]
fn a_relay_of_a_ladder_like_map_carries_the_identity() {
    let guard = ::habilis_network_test_tracing::init();
    let _set = test_override::set(Some(identity()));
    ::habilis_network_test_tracing::run(guard, async {
        let (first, _first_server, first_recorder) = recording_relay().await;
        let (second, _second_server, second_recorder) = recording_relay().await;
        let map = RelayMode::Custom(
            [relay_config(&first), relay_config(&second)]
                .into_iter()
                .collect(),
        );
        let builder: Builder = super::endpoint_builder(presets::Minimal).relay_mode(map);
        let endpoint = online(builder).await;
        let agents: Vec<Option<String>> =
            [first_recorder.agents(), second_recorder.agents()].concat();
        let expected = Some("agent-gossip/0.21.0".to_owned());
        assert!(!agents.is_empty(), "a relay of the map saw a connect");
        assert!(
            agents.iter().all(|agent| *agent == expected),
            "every connect to a relay of the map carries the identity: {agents:?}"
        );
        endpoint.close().await;
    });
}

/// **A peer endpoint of the engine carries the identity.**
///
/// The other tests start from `endpoint_builder` itself. This one starts from the function
/// that every peer of the engine binds with, so a builder there that forgets the identity
/// fails it.
#[test]
fn a_peer_endpoint_of_the_engine_carries_the_identity() {
    let guard = ::habilis_network_test_tracing::init();
    let _set = test_override::set(Some(identity()));
    ::habilis_network_test_tracing::run(guard, async {
        let (relay, _server, recorder) = recording_relay().await;
        let lookups = LookupOpts::new(RelayChoice::Custom(vec![relay]));
        let (endpoint, _mdns) = build_endpoint_keeping_mdns(
            &lookups,
            None,
            None,
            Vec::new(),
            TransportHandles::default(),
        )
        .await
        .expect("a peer endpoint");
        time::timeout(Duration::from_secs(15), endpoint.online())
            .await
            .expect("the peer endpoint is online within 15 s");
        let expected = Some("agent-gossip/0.21.0".to_owned());
        let agents = recorder.agents();
        assert!(!agents.is_empty(), "the relay saw a connect");
        assert!(
            agents.iter().all(|agent| *agent == expected),
            "every connect of the peer endpoint carries the identity: {agents:?}"
        );
        endpoint.close().await;
    });
}

/// **With no identity set, no connect carries a `User-Agent` of ours.**
#[test]
fn no_relay_connect_carries_an_identity_before_the_setter_runs() {
    let guard = ::habilis_network_test_tracing::init();
    let _unset = test_override::set(None);
    ::habilis_network_test_tracing::run(guard, async {
        let (relay, _server, recorder) = recording_relay().await;
        let builder: Builder =
            super::endpoint_builder(presets::Minimal).relay_mode(one_rung_mode(Some(&relay)));
        let endpoint = online(builder).await;
        let agents = recorder.agents();
        assert!(!agents.is_empty(), "the relay saw a connect");
        let carries_identity = |agent: &Option<String>| {
            agent
                .as_deref()
                .is_some_and(|agent| agent.starts_with("agent-gossip/"))
        };
        assert!(
            !agents.iter().any(carries_identity),
            "no connect carries the identity: {agents:?}"
        );
        endpoint.close().await;
    });
}

/// What the relay of a peer sees when a dialer that does not hold that relay in its map dials a
/// peer homed there. The dialer is homed on a second relay.
async fn agents_seen_on_the_relay_of_an_unmapped_dial() -> Vec<Option<String>> {
    const ALPN: &[u8] = b"habilis-network/test-identity-dial";
    let (relay_a, _server_a, recorder_a) = recording_relay().await;
    let (relay_b, _server_b, _recorder_b) = recording_relay().await;
    let producer_builder: Builder = Endpoint::builder(presets::Minimal)
        .relay_mode(one_rung_mode(Some(&relay_a)))
        .alpns(vec![ALPN.to_vec()]);
    let producer = online(producer_builder).await;
    let consumer_builder: Builder =
        super::endpoint_builder(presets::Minimal).relay_mode(one_rung_mode(Some(&relay_b)));
    let consumer = online(consumer_builder).await;
    let accepting = producer.clone();
    let accept = task::spawn(async move {
        if let Some(incoming) = accepting.accept().await
            && let Ok(connection) = incoming.await
        {
            connection.closed().await;
        }
    });
    let before = recorder_a.agents().len();
    let address = EndpointAddr::new(producer.id()).with_relay_url(relay_a);
    let dialed = time::timeout(Duration::from_secs(15), consumer.connect(address, ALPN)).await;
    assert!(
        matches!(dialed, Ok(Ok(_))),
        "the dial across 2 relays failed: {dialed:?}"
    );
    consumer.close().await;
    producer.close().await;
    accept.abort();
    recorder_a.agents().split_off(before)
}

/// **A dial to a relay of ours that is not in the map of the dialer carries the identity.**
#[test]
fn a_dial_to_an_unmapped_relay_of_ours_carries_the_identity() {
    let guard = ::habilis_network_test_tracing::init();
    let _set = test_override::set(Some(identity()));
    ::habilis_network_test_tracing::run(guard, async {
        let agents = agents_seen_on_the_relay_of_an_unmapped_dial().await;
        let expected = Some("agent-gossip/0.21.0".to_owned());
        assert!(
            agents.contains(&expected),
            "the relay of the peer saw the identity of the dialer: {agents:?}"
        );
    });
}

/// **With no identity set, a dial to an unmapped relay carries none.**
#[test]
fn a_dial_to_an_unmapped_relay_carries_no_identity_when_none_is_set() {
    let guard = ::habilis_network_test_tracing::init();
    let _unset = test_override::set(None);
    ::habilis_network_test_tracing::run(guard, async {
        let agents = agents_seen_on_the_relay_of_an_unmapped_dial().await;
        let carries_identity = |agent: &Option<String>| {
            agent
                .as_deref()
                .is_some_and(|agent| agent.starts_with("agent-gossip/"))
        };
        assert!(
            !agents.iter().any(carries_identity),
            "no connect carries the identity: {agents:?}"
        );
    });
}

/// **A probe of a rung connects with the identity.**
///
/// The walk of the ladder and the watch of the return probe each rung from a throwaway
/// endpoint, and the relay counts each of them as a client.
#[test]
fn a_probe_of_a_rung_connects_with_the_identity() {
    let guard = ::habilis_network_test_tracing::init();
    let _set = test_override::set(Some(identity()));
    ::habilis_network_test_tracing::run(guard, async {
        let (relay, _server, recorder) = recording_relay().await;
        let reachable = relay_rung_reachable(&relay, Duration::from_secs(15), None).await;
        assert!(reachable, "the probe reaches the relay");
        let expected = Some("agent-gossip/0.21.0".to_owned());
        let agents = recorder.agents();
        assert!(
            agents.contains(&expected),
            "the probe of the rung carried the identity: {agents:?}"
        );
    });
}
