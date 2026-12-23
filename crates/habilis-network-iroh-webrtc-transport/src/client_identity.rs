//! The identity that a process sends to our own relays. This crate owns the rule beside the relay
//! ladder, so an app that builds its own endpoint takes the same rule as the engine: the
//! allowlist exists once.

#[cfg(any(test, feature = "test-hooks"))]
pub mod test_override;

use std::sync::OnceLock;

pub use iroh::ClientIdentity;
use iroh::endpoint::Builder;
use iroh::endpoint::presets::Preset;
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
/// use habilis_network_iroh_webrtc_transport::{ClientIdentity, set_client_identity};
///
/// if let Ok(identity) = ClientIdentity::new("agent-gossip", "0.21.0") {
///     set_client_identity(identity);
/// }
/// ```
pub fn set_client_identity(identity: ClientIdentity) {
    if CLIENT_IDENTITY.set(identity).is_err() {
        tracing::debug!(
            target: "habilis_network_iroh_webrtc_transport",
            "the client identity is already set, so the new one is ignored"
        );
    }
}

/// The identity of the process for a dial to `url`: the one the app set, when `url` is one of our
/// relays, else none.
fn identity_for(url: &RelayUrl) -> Option<ClientIdentity> {
    identity().filter(|_| is_our_relay(url))
}

/// Make `builder` send the identity of the process to each relay of ours that the endpoint
/// connects to, mapped or not. A dial to a relay that the address of a peer names but the relay
/// map does not hold goes through the same rule as a relay of the map.
///
/// **Every endpoint that can reach a relay must be built with this function**, or from
/// [`endpoint_builder`]. An endpoint built without it sends no identity, whatever
/// [`set_client_identity`] was given: the setter only stores the identity, and this function is
/// what hands it to the endpoint. An app that builds its own endpoint, with its own preset and its
/// own transports, calls it on its builder.
///
/// # Examples
///
/// ```
/// use habilis_network_iroh_webrtc_transport::iroh::Endpoint;
/// use habilis_network_iroh_webrtc_transport::iroh::endpoint::presets;
/// use habilis_network_iroh_webrtc_transport::with_client_identity;
///
/// let builder = with_client_identity(Endpoint::builder(presets::Minimal));
/// # let _ = builder;
/// ```
pub fn with_client_identity(builder: Builder) -> Builder {
    builder.relay_client_identity_fn(identity_for)
}

/// The endpoint builder of a member: `Endpoint::builder(preset)` with [`with_client_identity`]
/// applied. **Every endpoint that can reach a relay is built with this function**, or with
/// [`with_client_identity`] on a builder that the caller assembled. The engine starts each of its
/// endpoints here, so a new one cannot forget the identity.
///
/// # Examples
///
/// ```
/// use habilis_network_iroh_webrtc_transport::endpoint_builder;
/// use habilis_network_iroh_webrtc_transport::iroh::endpoint::presets;
///
/// let builder = endpoint_builder(presets::Minimal);
/// # let _ = builder;
/// ```
pub fn endpoint_builder(preset: impl Preset) -> Builder {
    with_client_identity(Endpoint::builder(preset))
}

/// Whether `url` is an `https` URL whose host is `agent-habilis.com` or one of its subdomains. A
/// trailing dot and the case of the host do not matter. An `http` URL never counts: the header
/// would cross the network in clear text.
fn is_our_relay(url: &RelayUrl) -> bool {
    let Some(host) = url.host_str() else {
        return false;
    };
    #[cfg(any(test, feature = "test-hooks"))]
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

#[cfg(not(any(test, feature = "test-hooks")))]
fn identity() -> Option<ClientIdentity> {
    CLIENT_IDENTITY.get().cloned()
}

#[cfg(any(test, feature = "test-hooks"))]
fn identity() -> Option<ClientIdentity> {
    test_override::identity()
}

#[cfg(test)]
mod tests {
    use iroh::RelayUrl;

    use super::{ClientIdentity, identity_for, is_our_relay, test_override};
    use crate::RENDEZVOUS_RELAY_LADDER;

    fn identity() -> ClientIdentity {
        ClientIdentity::new("agent-gossip", "0.21.0").expect("a valid identity")
    }

    fn url(raw: &str) -> RelayUrl {
        raw.parse().expect("a literal relay URL parses")
    }

    fn rungs() -> Vec<RelayUrl> {
        RENDEZVOUS_RELAY_LADDER
            .iter()
            .map(|rung| url(rung.url()))
            .collect()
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
            assert!(is_our_relay(&url(raw)), "{raw} is one of our relays");
        }
        let rungs = rungs();
        for rung in &rungs[..3] {
            assert!(is_our_relay(rung), "{rung} is a rung of our fleet");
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
            assert!(!is_our_relay(&url(raw)), "{raw} is not ours");
        }
        for rung in &rungs[3..] {
            assert!(!is_our_relay(rung), "{rung} is a relay of n0");
        }
    }

    /// **The loopback relay is ours only under the seam of the tests.**
    #[test]
    fn the_loopback_relay_is_ours_only_under_the_seam() {
        let loopback = url("http://127.0.0.1:3340/");
        assert!(!is_our_relay(&loopback), "a loopback relay is not ours");
        {
            let _ours = test_override::loopback_relay_is_ours();
            assert!(is_our_relay(&loopback), "the seam makes it ours");
        }
        assert!(!is_our_relay(&loopback), "the seam ends with its guard");
    }

    /// **The identity goes to our relays and to no other, and only once it is set.**
    #[test]
    fn the_identity_is_for_our_relays_only_and_only_once_it_is_set() {
        let rungs = rungs();
        {
            let _unset = test_override::set(None);
            for rung in &rungs {
                assert_eq!(
                    identity_for(rung),
                    None,
                    "{rung} gets none while it is unset"
                );
            }
        }
        let _set = test_override::set(Some(identity()));
        let numbered = rungs.iter().enumerate();
        for (index, rung) in numbered {
            let expected = (index < 3).then(identity);
            assert_eq!(identity_for(rung), expected, "rung {index}: {rung}");
        }
        assert_eq!(
            identity_for(&url("https://example.com/")),
            None,
            "a custom relay of another domain gets none"
        );
        assert_eq!(
            identity_for(&url("https://custom.agent-habilis.com/")),
            Some(identity()),
            "a custom relay under our domain gets it"
        );
    }
}
