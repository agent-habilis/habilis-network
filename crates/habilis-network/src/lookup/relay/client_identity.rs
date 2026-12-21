//! The identity that the engine sends to its own relays.

use std::sync::OnceLock;

pub use iroh::ClientIdentity;
use iroh::endpoint::{Builder, presets};
use iroh::{Endpoint, RelayUrl};

/// The domain of the relays that carry our identity. A host matches when it is this domain or a
/// subdomain of it. No other relay gets the identity, n0's included.
const OUR_RELAY_DOMAIN: &str = "agent-habilis.com";

/// The identity that the app set, once.
static CLIENT_IDENTITY: OnceLock<ClientIdentity> = OnceLock::new();

/// Set the identity that this process sends to our own relays, as `User-Agent: <name>/<version>`
/// on the `WebSocket` upgrade of each relay connection. Call it once at startup, before the first
/// endpoint is built. A second call keeps the first identity.
///
/// A relay that is not under `agent-habilis.com` never gets the identity, so a custom relay and
/// the n0 relays see no header.
///
/// # Examples
///
/// ```
/// use habilis_network::{ClientIdentity, set_client_identity};
///
/// if let Ok(identity) = ClientIdentity::new("agent-gossip", "0.21.0") {
///     set_client_identity(identity);
/// }
/// ```
pub fn set_client_identity(identity: ClientIdentity) {
    if CLIENT_IDENTITY.set(identity).is_err() {
        tracing::debug!(
            target: "habilis_network::lookup",
            "the client identity is already set, so the new one is ignored"
        );
    }
}

/// The identity of the process for a dial to `url`: the one the app set, when `url` is one of our
/// relays, else none.
fn identity_for(url: &RelayUrl) -> Option<ClientIdentity> {
    identity().filter(|_| is_our_relay(url))
}

/// The endpoint builder of the engine: the `Minimal` preset, and the identity of the process on
/// each relay of ours that the endpoint connects to, mapped or not. A dial to a relay that the
/// address of a peer names but the relay map does not hold goes through the same rule as a relay of
/// the map. Every endpoint of the engine that can reach a relay starts from this builder, so a
/// new one cannot forget the identity.
pub(crate) fn endpoint_builder() -> Builder {
    Endpoint::builder(presets::Minimal).relay_client_identity_fn(identity_for)
}

/// Whether `url` is an `https` URL whose host is `agent-habilis.com` or one of its subdomains. A
/// trailing dot and the case of the host do not matter. An `http` URL never counts: the header
/// would cross the network in clear text.
pub(super) fn is_our_relay(url: &RelayUrl) -> bool {
    let Some(host) = url.host_str() else {
        return false;
    };
    #[cfg(test)]
    if test_override::loopback_is_ours() && matches!(host, "127.0.0.1" | "localhost") {
        return true;
    }
    let host = host.trim_end_matches('.').to_ascii_lowercase();
    let in_our_domain = host == OUR_RELAY_DOMAIN
        || host
            .strip_suffix(OUR_RELAY_DOMAIN)
            .is_some_and(|rest| rest.ends_with('.'));
    url.scheme() == "https" && in_our_domain
}

#[cfg(not(test))]
fn identity() -> Option<ClientIdentity> {
    CLIENT_IDENTITY.get().cloned()
}

#[cfg(test)]
fn identity() -> Option<ClientIdentity> {
    test_override::identity()
}

/// A per-thread identity for a test, because the process holds one identity for good. It makes
/// the loopback relay of the test ours too, so a test can see what a relay of ours gets.
#[cfg(test)]
pub(super) mod test_override {
    use std::cell::RefCell;

    use super::ClientIdentity;

    /// What this thread sees as the identity of the process.
    #[derive(Debug, Clone)]
    enum Override {
        /// The real setting.
        Real,
        /// No identity.
        Unset,
        /// This identity.
        Set(ClientIdentity),
    }

    thread_local! {
        static OVERRIDE: RefCell<Override> = const { RefCell::new(Override::Real) };
    }

    /// Holds the override until it drops.
    #[derive(Debug)]
    pub(in crate::lookup) struct Guard;

    impl Drop for Guard {
        fn drop(&mut self) {
            OVERRIDE.with(|cell| *cell.borrow_mut() = Override::Real);
        }
    }

    /// Make this thread see `identity` (or none) as the identity of the process.
    pub(in crate::lookup) fn set(identity: Option<ClientIdentity>) -> Guard {
        let value = identity.map_or(Override::Unset, Override::Set);
        OVERRIDE.with(|cell| *cell.borrow_mut() = value);
        Guard
    }

    /// The identity of this thread: the override, or the real setting.
    pub(super) fn identity() -> Option<ClientIdentity> {
        match OVERRIDE.with(|cell| cell.borrow().clone()) {
            Override::Real => super::CLIENT_IDENTITY.get().cloned(),
            Override::Unset => None,
            Override::Set(identity) => Some(identity),
        }
    }

    pub(super) fn loopback_is_ours() -> bool {
        OVERRIDE.with(|cell| !matches!(*cell.borrow(), Override::Real))
    }
}

#[cfg(test)]
mod tests {
    use std::future::{self, Future};
    use std::net::Ipv4Addr;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use n0_future::task;
    use tokio::time;

    use iroh::endpoint::{Builder, presets};
    use iroh::{Endpoint, EndpointAddr, RelayMode, RelayUrl};
    use iroh_relay::server::{
        Access, AccessControl, ClientRequest, RelayConfig, Server, ServerConfig,
    };

    use super::{ClientIdentity, test_override};
    use crate::lookup::relay::{
        RENDEZVOUS_RELAY_LADDER_URLS, move_relay_in_place, one_rung_mode, relay_config,
        relay_rung_reachable,
    };
    use crate::lookup::{TransportHandles, build_endpoint_keeping_mdns};
    use crate::protocol::meshes::{LookupOpts, RelayChoice};

    fn identity() -> ClientIdentity {
        ClientIdentity::new("agent-gossip", "0.21.0").expect("a valid identity")
    }

    fn url(raw: &str) -> RelayUrl {
        raw.parse().expect("a literal relay URL parses")
    }

    /// **Only the `https` hosts under `agent-habilis.com` are ours.**
    #[test]
    fn the_allowlist_takes_our_hosts_and_nothing_else() {
        let ours = [
            "https://agent-habilis.com/",
            "https://nyc-relay1.agent-habilis.com/",
            "https://nyc-relay1.agent-habilis.com./",
            "https://NYC-RELAY1.Agent-Habilis.COM/",
            "https://a.b.agent-habilis.com:8443/relay",
        ];
        for raw in ours {
            assert!(super::is_our_relay(&url(raw)), "{raw} is one of our relays");
        }
        for rung in &RENDEZVOUS_RELAY_LADDER_URLS[..3] {
            assert!(super::is_our_relay(rung), "{rung} is a rung of our fleet");
        }
        let theirs = [
            "https://evil-agent-habilis.com/",
            "https://agent-habilis.com.evil.com/",
            "https://relay.habilis.network/",
            "https://example.com/",
            "http://127.0.0.1:3340/",
            "http://nyc-relay1.agent-habilis.com/",
            "http://agent-habilis.com:3340/",
        ];
        for raw in theirs {
            assert!(!super::is_our_relay(&url(raw)), "{raw} is not ours");
        }
        for rung in &RENDEZVOUS_RELAY_LADDER_URLS[3..] {
            assert!(!super::is_our_relay(rung), "{rung} is a relay of n0");
        }
    }

    /// **The identity goes to our relays and to no other, and only once it is set.**
    #[test]
    fn the_identity_is_for_our_relays_only_and_only_once_it_is_set() {
        {
            let _unset = test_override::set(None);
            for rung in RENDEZVOUS_RELAY_LADDER_URLS.iter() {
                assert_eq!(
                    super::identity_for(rung),
                    None,
                    "{rung} gets none while it is unset"
                );
            }
        }
        let _set = test_override::set(Some(identity()));
        let rungs = RENDEZVOUS_RELAY_LADDER_URLS.iter();
        for (index, rung) in rungs.enumerate() {
            let expected = (index < 3).then(identity);
            assert_eq!(super::identity_for(rung), expected, "rung {index}: {rung}");
        }
        assert_eq!(
            super::identity_for(&url("https://example.com/")),
            None,
            "a custom relay of another domain gets none"
        );
        assert_eq!(
            super::identity_for(&url("https://custom.agent-habilis.com/")),
            Some(identity()),
            "a custom relay under our domain gets it"
        );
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
                super::endpoint_builder().relay_mode(one_rung_mode(Some(&first)));
            let one = online(one_builder).await;
            let other_builder: Builder =
                super::endpoint_builder().relay_mode(one_rung_mode(Some(&first)));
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
            let builder: Builder = super::endpoint_builder().relay_mode(map);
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
                super::endpoint_builder().relay_mode(one_rung_mode(Some(&relay)));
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
            super::endpoint_builder().relay_mode(one_rung_mode(Some(&relay_b)));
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
}
