//! What a process tells our own relays about itself: the app, and the habilis-network version under
//! it. This crate owns the rule, so an app that builds its own endpoint takes the same rule as the
//! engine: the allowlist exists once.
//!
//! It goes as the auth token of the relay connection, which `iroh` sends as a header, and as a
//! query parameter from a browser. The token is not a secret and gives no access: our relays count
//! their clients with it.

mod invalid_client_identity;
#[cfg(any(test, feature = "test-hooks"))]
pub mod test_override;

use std::fmt;
use std::sync::OnceLock;

use iroh::{RelayConfig, RelayUrl};

pub use invalid_client_identity::InvalidClientIdentity;

/// The domain of the relays that get the token. A host matches when it is this domain or a
/// subdomain of it. No other relay gets the token, n0's included.
const OUR_RELAY_DOMAIN: &str = "agent-habilis.com";

/// The product name of the engine in the token.
const ENGINE: &str = "habilis-network";

/// The version of the engine in the token. Every crate of the workspace has the same one.
const ENGINE_VERSION: &str = env!("CARGO_PKG_VERSION");

/// Longest name of an app, in bytes.
const MAX_NAME_LEN: usize = 32;

/// Longest `<name>/<version>`, in bytes.
const MAX_LEN: usize = 64;

/// The identity that the app set, once.
static CLIENT_IDENTITY: OnceLock<ClientIdentity> = OnceLock::new();

/// The name and the version of an app, as our relays count it: `<name>/<X.Y.Z>`.
///
/// # Examples
///
/// ```
/// use habilis_network_iroh_webrtc_transport::ClientIdentity;
///
/// let identity = ClientIdentity::new("agent-gossip", "0.21.0")?;
/// assert_eq!(identity.to_string(), "agent-gossip/0.21.0");
/// assert!(ClientIdentity::new("agent-gossip", "0.22.0-rc.1").is_err());
/// # Ok::<(), habilis_network_iroh_webrtc_transport::InvalidClientIdentity>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ClientIdentity(String);

impl ClientIdentity {
    /// The identity of the app `name` at `version`.
    ///
    /// # Errors
    ///
    /// - [`InvalidClientIdentity::Name`] when `name` does not match `^[a-z][a-z0-9-]{0,31}$`.
    /// - [`InvalidClientIdentity::Version`] when `version` is not `X.Y.Z` of decimal numbers with no
    ///   leading zero, so a prerelease has no identity.
    /// - [`InvalidClientIdentity::TooLong`] when both together pass 64 bytes.
    pub fn new(name: &str, version: &str) -> Result<Self, InvalidClientIdentity> {
        if !is_valid_name(name) {
            return Err(InvalidClientIdentity::Name);
        }
        if !is_valid_version(version) {
            return Err(InvalidClientIdentity::Version);
        }
        let identity = format!("{name}/{version}");
        if identity.len() > MAX_LEN {
            return Err(InvalidClientIdentity::TooLong);
        }
        Ok(Self(identity))
    }

    /// The token of this app on this engine.
    fn token(&self) -> String {
        format!("{self} {ENGINE}/{ENGINE_VERSION}")
    }
}

impl fmt::Display for ClientIdentity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

fn is_valid_name(name: &str) -> bool {
    let is_name_byte = |byte: u8| matches!(byte, b'a'..=b'z' | b'0'..=b'9' | b'-');
    let starts_with_letter = name.starts_with(|first: char| first.is_ascii_lowercase());
    name.len() <= MAX_NAME_LEN && starts_with_letter && name.bytes().all(is_name_byte)
}

fn is_valid_version(version: &str) -> bool {
    let is_number = |part: &str| {
        let has_leading_zero = part.len() > 1 && part.starts_with('0');
        let is_decimal = part.bytes().all(|byte| byte.is_ascii_digit());
        !part.is_empty() && is_decimal && !has_leading_zero
    };
    version.split('.').count() == 3 && version.split('.').all(is_number)
}

/// Set the identity that this process sends to our own relays. Call it once at startup, before the
/// first endpoint is built. A second call keeps the first identity.
///
/// The engine adds its own version, so a relay sees `agent-gossip/0.21.0 habilis-network/0.9.5`. A
/// relay that is not under `agent-habilis.com` never gets it, n0's and a custom one included.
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

/// `config`, with the identity of the process as its auth token when it is one of our relays.
///
/// **Every relay config that an endpoint gets goes through this function**: `iroh` reads the token
/// from the relay map. The engine does it for its own endpoints, and an app that builds its own
/// endpoint does it for each relay of its map. A dial to the relay of a peer that the map does not
/// hold carries no token.
///
/// # Examples
///
/// ```
/// use habilis_network_iroh_webrtc_transport::iroh::{RelayConfig, RelayMode, RelayUrl};
/// use habilis_network_iroh_webrtc_transport::with_client_identity;
///
/// let relay: RelayUrl = "https://nyc-relay1.agent-habilis.com/".parse()?;
/// let mode = RelayMode::Custom([with_client_identity(RelayConfig::from(relay))].into_iter().collect());
/// # let _ = mode;
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[must_use]
pub fn with_client_identity(config: RelayConfig) -> RelayConfig {
    match identity() {
        Some(identity) if is_our_relay(&config.url) => config.with_auth_token(identity.token()),
        Some(_) | None => config,
    }
}

/// Whether `url` is an `https` URL whose host is `agent-habilis.com` or one of its subdomains. A
/// trailing dot and the case of the host do not matter. An `http` URL never counts: the token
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
    use iroh::{RelayConfig, RelayUrl};

    use super::{
        ClientIdentity, InvalidClientIdentity, is_our_relay, test_override, with_client_identity,
    };

    fn identity() -> ClientIdentity {
        ClientIdentity::new("agent-gossip", "0.21.0").expect("a valid identity")
    }

    fn url(raw: &str) -> RelayUrl {
        raw.parse().expect("a literal relay URL parses")
    }

    fn token_for(raw: &str) -> Option<String> {
        with_client_identity(RelayConfig::from(url(raw))).auth_token
    }

    #[test]
    fn a_name_and_a_version_outside_the_format_are_refused() {
        let long = "a".repeat(33);
        for name in [
            "",
            "Agent",
            "1agent",
            "-agent",
            "agent gossip",
            "agent/gossip",
            "agént",
            &long,
        ] {
            assert_eq!(
                ClientIdentity::new(name, "1.0.0"),
                Err(InvalidClientIdentity::Name),
                "{name:?}"
            );
        }
        for version in [
            "",
            "1.0",
            "1.0.0.0",
            "01.0.0",
            "1.0.",
            "1.0.0-rc1",
            "v1.0.0",
            "1.0.0 ",
            "1.0.0\r\n",
        ] {
            assert_eq!(
                ClientIdentity::new("agent", version),
                Err(InvalidClientIdentity::Version),
                "{version:?}"
            );
        }
        assert_eq!(
            ClientIdentity::new("agent", &format!("1.0.{}", "1".repeat(64))),
            Err(InvalidClientIdentity::TooLong),
            "the whole identity is bounded too"
        );
    }

    /// **Only the `https` hosts under `agent-habilis.com` are ours.**
    #[test]
    fn the_allowlist_takes_our_hosts_and_nothing_else() {
        for raw in [
            "https://agent-habilis.com/",
            "https://nyc-relay1.agent-habilis.com/",
            "https://nyc-relay1.agent-habilis.com./",
            "https://NYC-RELAY1.Agent-Habilis.COM/",
            "https://a.b.agent-habilis.com:8443/relay",
        ] {
            assert!(is_our_relay(&url(raw)), "{raw} is one of our relays");
        }
        for raw in [
            "https://evil-agent-habilis.com/",
            "https://agent-habilis.com.evil.com/",
            "https://use1-1.relay.n0.iroh.link/",
            "https://example.com/",
            "http://127.0.0.1:3340/",
            "http://nyc-relay1.agent-habilis.com/",
            "http://agent-habilis.com:3340/",
        ] {
            assert!(!is_our_relay(&url(raw)), "{raw} is not ours");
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

    /// **The token names the app and the engine, and it goes to our relays only, once it is set.**
    #[test]
    fn the_token_is_for_our_relays_only_and_only_once_it_is_set() {
        let ours = "https://nyc-relay1.agent-habilis.com/";
        {
            let _unset = test_override::set(None);
            assert_eq!(token_for(ours), None, "nothing is sent while it is unset");
        }
        let _set = test_override::set(Some(identity()));
        let expected = format!(
            "agent-gossip/0.21.0 habilis-network/{}",
            env!("CARGO_PKG_VERSION")
        );
        assert_eq!(token_for(ours), Some(expected), "our relay gets the token");
        for other in ["https://use1-1.relay.n0.iroh.link/", "https://example.com/"] {
            assert_eq!(token_for(other), None, "{other} gets none");
        }
    }
}
