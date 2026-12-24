//! Every relay connect of the engine to a relay of ours carries the identity of the app.

use std::future::{self, Future};
use std::net::Ipv4Addr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::time;

use habilis_network_iroh_webrtc_transport::test_override;
use iroh::endpoint::presets;
use iroh::{Endpoint, RelayUrl};
use iroh_relay::server::{Access, AccessControl, ClientRequest, RelayConfig, Server, ServerConfig};

use super::{ClientIdentity, move_relay_in_place, one_rung_mode, relay_rung_reachable};

fn identity() -> ClientIdentity {
    ClientIdentity::new("agent-gossip", "0.21.0").expect("a valid identity")
}

/// The token of [`identity`] on this engine.
fn token() -> String {
    format!(
        "agent-gossip/0.21.0 habilis-network/{}",
        env!("CARGO_PKG_VERSION")
    )
}

fn url(raw: &str) -> RelayUrl {
    raw.parse().expect("a literal relay URL parses")
}

/// A relay access that lets everyone in and keeps the auth token of each connect.
#[derive(Debug, Default)]
struct Recorder {
    tokens: Mutex<Vec<Option<String>>>,
}

impl AccessControl for Recorder {
    fn on_connect(&self, request: &ClientRequest) -> impl Future<Output = Access> + Send {
        let token = request.auth_token();
        self.tokens.lock().expect("the recorder lock").push(token);
        future::ready(Access::Allow)
    }
}

impl Recorder {
    fn tokens(&self) -> Vec<Option<String>> {
        self.tokens.lock().expect("the recorder lock").clone()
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

async fn online(relay: &RelayUrl) -> Endpoint {
    let endpoint = Endpoint::builder(presets::Minimal)
        .relay_mode(one_rung_mode(Some(relay)))
        .bind()
        .await
        .expect("bind the endpoint");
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
        let one = online(&first).await;
        let other = online(&first).await;
        move_relay_in_place(&one, &first, &second).await;
        time::timeout(Duration::from_secs(15), async {
            while second_recorder.tokens().is_empty() {
                time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("the endpoint connects to the relay it moved to");
        let expected = Some(token());
        for (name, tokens) in [
            ("first", first_recorder.tokens()),
            ("second", second_recorder.tokens()),
        ] {
            assert!(!tokens.is_empty(), "the {name} relay saw a connect");
            assert!(
                tokens.iter().all(|token| *token == expected),
                "every connect to the {name} relay carries the identity: {tokens:?}"
            );
        }
        one.close().await;
        other.close().await;
    });
}

/// **With no identity set, no connect carries a token.**
#[test]
fn no_relay_connect_carries_an_identity_before_the_setter_runs() {
    let guard = ::habilis_network_test_tracing::init();
    let _unset = test_override::set(None);
    ::habilis_network_test_tracing::run(guard, async {
        let (relay, _server, recorder) = recording_relay().await;
        let endpoint = online(&relay).await;
        let tokens = recorder.tokens();
        assert!(!tokens.is_empty(), "the relay saw a connect");
        assert!(
            tokens.iter().all(Option::is_none),
            "no connect carries a token: {tokens:?}"
        );
        endpoint.close().await;
    });
}

/// **A probe of a rung connects with the identity.**
///
/// The measurement of the list and the watch of the return probe each rung from a throwaway
/// endpoint, and the relay counts each of them as a client.
#[test]
fn a_probe_of_a_rung_connects_with_the_identity() {
    let guard = ::habilis_network_test_tracing::init();
    let _set = test_override::set(Some(identity()));
    ::habilis_network_test_tracing::run(guard, async {
        let (relay, _server, recorder) = recording_relay().await;
        let reachable = relay_rung_reachable(&relay, Duration::from_secs(15), None).await;
        assert!(reachable, "the probe reaches the relay");
        let expected = Some(token());
        let tokens = recorder.tokens();
        assert!(
            tokens.contains(&expected),
            "the probe of the rung carried the identity: {tokens:?}"
        );
    });
}
