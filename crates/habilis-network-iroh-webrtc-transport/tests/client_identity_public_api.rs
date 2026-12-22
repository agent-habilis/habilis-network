//! An app that depends on this crate alone gets the identity through the public API: it calls
//! `set_client_identity` once, builds its endpoint with `endpoint_builder(preset)`, and a relay of
//! ours sees the identity as the `User-Agent` of the upgrade. A plain builder sends none. The relay
//! of the test is on this machine, so the test makes it one of ours with the seam that this crate
//! exposes under `test-hooks`. The seam leaves the identity itself to `set_client_identity`.

use std::future::{self, Future};
use std::net::Ipv4Addr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use habilis_network_iroh_webrtc_transport::iroh::endpoint::{Builder, presets};
use habilis_network_iroh_webrtc_transport::iroh::{Endpoint, RelayMode, RelayUrl};
use habilis_network_iroh_webrtc_transport::{
    ClientIdentity, endpoint_builder, relay_config, set_client_identity, test_override,
};
use iroh_relay::server::{Access, AccessControl, ClientRequest, RelayConfig, Server, ServerConfig};
use tokio::time;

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
    // The relay task and the test both hold the recorder.
    let recorder = Arc::new(Recorder::default());
    let mut config = ServerConfig::default();
    let mut relay = RelayConfig::new((Ipv4Addr::LOCALHOST, 0));
    relay.access = Arc::clone(&recorder) as _;
    config.relay = Some(relay);
    config.quic = None;
    let server = Server::spawn(config).await.expect("the relay spawns");
    let address = server.http_addr().expect("the relay has an HTTP address");
    let url = format!("http://{address}/")
        .parse()
        .expect("the relay URL parses");
    (url, server, recorder)
}

/// The agents that the relay saw when an endpoint from `make` went online on it.
async fn agents_seen_by_a_relay(make: impl FnOnce(RelayMode) -> Builder) -> Vec<Option<String>> {
    let (url, _server, recorder) = recording_relay().await;
    let mode = RelayMode::Custom([relay_config(&url)].into_iter().collect());
    let endpoint = make(mode).bind().await.expect("bind the endpoint");
    time::timeout(Duration::from_secs(15), endpoint.online())
        .await
        .expect("the endpoint is online within 15 s");
    endpoint.close().await;
    recorder.agents()
}

fn set_the_identity() {
    set_client_identity(ClientIdentity::new("agent-tunnel", "1.2.3").expect("a valid identity"));
}

/// **`set_client_identity` and `endpoint_builder(preset)` put the identity on the relay.**
#[test]
fn the_relay_sees_the_identity_of_an_endpoint_from_endpoint_builder() {
    let guard = ::habilis_network_test_tracing::init();
    set_the_identity();
    let _ours = test_override::loopback_relay_is_ours();
    ::habilis_network_test_tracing::run(guard, async {
        let agents =
            agents_seen_by_a_relay(|mode| endpoint_builder(presets::Minimal).relay_mode(mode))
                .await;
        let expected = Some("agent-tunnel/1.2.3".to_owned());
        assert!(!agents.is_empty(), "the relay saw a connect");
        assert!(
            agents.iter().all(|agent| *agent == expected),
            "every connect carries the identity: {agents:?}"
        );
    });
}

/// **Control: a plain builder sends none**, though the identity is set.
#[test]
fn a_plain_builder_sends_no_identity_though_it_is_set() {
    let guard = ::habilis_network_test_tracing::init();
    set_the_identity();
    let _ours = test_override::loopback_relay_is_ours();
    ::habilis_network_test_tracing::run(guard, async {
        let agents =
            agents_seen_by_a_relay(|mode| Endpoint::builder(presets::Minimal).relay_mode(mode))
                .await;
        assert!(!agents.is_empty(), "the relay saw a connect");
        assert!(
            agents.iter().all(Option::is_none),
            "a plain builder sends no identity: {agents:?}"
        );
    });
}
