//! An app that builds its own endpoint gets the identity through the public API alone: a builder
//! that went through `with_client_identity` sends it to a relay of ours, and a plain builder sends
//! none. The relay of the test is on this machine, so the test makes it one of ours with the seam
//! that the transport crate exposes under `test-hooks`.

#![cfg(all(feature = "host", not(target_arch = "wasm32")))]

use std::future::{self, Future};
use std::net::Ipv4Addr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use habilis_network::net::{TransportHandles, build_endpoint, build_peer_endpoint};
use habilis_network::protocol::meshes::{LookupOpts, RelayChoice};
use habilis_network::{ClientIdentity, endpoint_builder, with_client_identity};
use habilis_network_iroh_webrtc_transport::{relay_config, test_override};
use iroh::endpoint::{Builder, presets};
use iroh::{Endpoint, RelayMode, RelayUrl};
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

/// **A builder of the app, made with `with_client_identity`, carries the identity.**
#[test]
fn a_builder_of_the_app_carries_the_identity() {
    let guard = ::habilis_network_test_tracing::init();
    let identity = ClientIdentity::new("agent-share", "0.3.0").expect("a valid identity");
    let _set = test_override::set(Some(identity));
    ::habilis_network_test_tracing::run(guard, async {
        let agents = agents_seen_by_a_relay(|mode| {
            with_client_identity(Endpoint::builder(presets::Minimal)).relay_mode(mode)
        })
        .await;
        let expected = Some("agent-share/0.3.0".to_owned());
        assert!(!agents.is_empty(), "the relay saw a connect");
        assert!(
            agents.iter().all(|agent| *agent == expected),
            "every connect carries the identity: {agents:?}"
        );
    });
}

/// **A builder from `endpoint_builder(preset)` carries the identity.**
#[test]
fn a_builder_from_endpoint_builder_carries_the_identity() {
    let guard = ::habilis_network_test_tracing::init();
    let identity = ClientIdentity::new("agent-share", "0.3.0").expect("a valid identity");
    let _set = test_override::set(Some(identity));
    ::habilis_network_test_tracing::run(guard, async {
        let agents =
            agents_seen_by_a_relay(|mode| endpoint_builder(presets::Minimal).relay_mode(mode))
                .await;
        let expected = Some("agent-share/0.3.0".to_owned());
        assert!(!agents.is_empty(), "the relay saw a connect");
        assert!(
            agents.iter().all(|agent| *agent == expected),
            "every connect carries the identity: {agents:?}"
        );
    });
}

/// The agents that a relay saw when the endpoint that `build` made went online on it.
async fn agents_seen_by_a_built_endpoint<F, Fut>(build: F) -> Vec<Option<String>>
where
    F: FnOnce(LookupOpts) -> Fut,
    Fut: Future<Output = Endpoint>,
{
    let (url, _server, recorder) = recording_relay().await;
    let endpoint = build(LookupOpts::new(RelayChoice::Custom(vec![url]))).await;
    time::timeout(Duration::from_secs(15), endpoint.online())
        .await
        .expect("the endpoint is online within 15 s");
    endpoint.close().await;
    recorder.agents()
}

fn assert_all_carry(agents: &[Option<String>], what: &str) {
    let expected = Some("agent-share/0.3.0".to_owned());
    assert!(!agents.is_empty(), "the relay saw a connect of {what}");
    assert!(
        agents.iter().all(|agent| *agent == expected),
        "every connect of {what} carries the identity: {agents:?}"
    );
}

/// **The endpoint that the engine builds for a node sends the identity to the relay.**
#[test]
fn net_build_endpoint_carries_the_identity() {
    let guard = ::habilis_network_test_tracing::init();
    let identity = ClientIdentity::new("agent-share", "0.3.0").expect("a valid identity");
    let _set = test_override::set(Some(identity));
    ::habilis_network_test_tracing::run(guard, async {
        let agents = agents_seen_by_a_built_endpoint(|lookups| async move {
            build_endpoint(
                &lookups,
                None,
                None,
                Vec::new(),
                TransportHandles::default(),
            )
            .await
            .expect("build_endpoint")
        })
        .await;
        assert_all_carry(&agents, "build_endpoint");
    });
}

/// **The endpoint that the engine builds for a peer sends the identity to the relay.**
#[test]
fn net_build_peer_endpoint_carries_the_identity() {
    let guard = ::habilis_network_test_tracing::init();
    let identity = ClientIdentity::new("agent-share", "0.3.0").expect("a valid identity");
    let _set = test_override::set(Some(identity));
    ::habilis_network_test_tracing::run(guard, async {
        let agents = agents_seen_by_a_built_endpoint(|lookups| async move {
            build_peer_endpoint(&lookups)
                .await
                .expect("build_peer_endpoint")
        })
        .await;
        assert_all_carry(&agents, "build_peer_endpoint");
    });
}

/// **Control: a builder that skipped `with_client_identity` sends none**, though the identity is
/// set. The setter alone does not reach an endpoint.
#[test]
fn a_plain_builder_carries_no_identity_though_it_is_set() {
    let guard = ::habilis_network_test_tracing::init();
    let identity = ClientIdentity::new("agent-share", "0.3.0").expect("a valid identity");
    let _set = test_override::set(Some(identity));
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
