use habilis_network_iroh_webrtc_transport::iroh_base::RelayUrl;

/// The relays that a chat peer uses when nobody names one. It copies `DEFAULT_RELAY_LIST` of
/// `habilis-network`: a dependency on the engine for 3 URLs would build all of it, for the browser
/// too. Change both together.
const DEFAULT_RELAYS: [&str; 3] = [
    "https://nyc-relay1.agent-habilis.com/",
    "https://ams-relay1.agent-habilis.com/",
    "https://sfo-relay1.agent-habilis.com/",
];

/// The relays that a chat peer uses when nobody names one.
///
/// # Panics
/// Panics if a constant of the list is no relay URL.
pub fn default_relays() -> impl Iterator<Item = RelayUrl> {
    DEFAULT_RELAYS
        .iter()
        .map(|url| url.parse().expect("a constant relay URL parses"))
}
