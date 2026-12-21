//! The relay configs of the default ladder, and the relay mode that holds all of them.

use std::sync::LazyLock;

use iroh::{RelayConfig, RelayMode, RelayUrl};

use super::{DEFAULT_QAD_PORT, DefaultRung, RENDEZVOUS_RELAY_LADDER};

/// The relay config of each rung of the default ladder, parsed once.
static LADDER_RELAY_CONFIGS: LazyLock<Vec<RelayConfig>> = LazyLock::new(parse_ladder);

/// Parses every rung of the default ladder.
fn parse_ladder() -> Vec<RelayConfig> {
    RENDEZVOUS_RELAY_LADDER.iter().map(rung_config).collect()
}

/// Parses the URL of `rung` and adds the QUIC address discovery port of its path.
fn rung_config(rung: &DefaultRung) -> RelayConfig {
    let url: RelayUrl = rung
        .url()
        .parse()
        .expect("RENDEZVOUS_RELAY_LADDER entries are valid relay URL constants");
    config_with_qad(url, rung.path().qad_port())
}

/// The configs that [`default_relay_mode`] holds, one for each rung and in the order of the ladder.
///
/// # Examples
///
/// There is one config for each rung.
///
/// ```
/// use habilis_network_iroh_webrtc_transport::{RENDEZVOUS_RELAY_LADDER, ladder_relay_configs};
///
/// assert_eq!(ladder_relay_configs().len(), RENDEZVOUS_RELAY_LADDER.len());
/// ```
#[must_use]
pub fn ladder_relay_configs() -> &'static [RelayConfig] {
    &LADDER_RELAY_CONFIGS
}

/// The relay mode that holds every rung of the default ladder, each with the QUIC address discovery
/// that its relay answers.
///
/// iroh homes by latency, not by ladder order. It ignores the order of the map and picks the relay
/// with the lowest latency. Ordered homing, where an endpoint homes on the first reachable rung of
/// the ladder (rendezvous), needs `habilis_network`. It follows the ladder and puts one rung alone
/// in its map.
///
/// # Examples
///
/// The mode holds one relay for each rung.
///
/// ```
/// use habilis_network_iroh_webrtc_transport::{RENDEZVOUS_RELAY_LADDER, default_relay_mode};
/// use iroh::RelayMode;
///
/// let RelayMode::Custom(map) = default_relay_mode() else {
///     panic!("the default ladder is a custom relay mode");
/// };
/// assert_eq!(map.len(), RENDEZVOUS_RELAY_LADDER.len());
/// ```
#[must_use]
pub fn default_relay_mode() -> RelayMode {
    RelayMode::Custom(LADDER_RELAY_CONFIGS.iter().cloned().collect())
}

/// The relay config of one relay, with the QUIC address discovery that the relay answers. An
/// endpoint that asks a relay for QUIC address discovery that it does not answer holds its first
/// net report until the 3 s probe timeout of iroh, and has no home relay until then.
///
/// The setting belongs to the relay, so it follows the URL: a rung of the default ladder takes its
/// [`RungPath`](super::RungPath) wherever a ladder names it, a one-rung custom ladder of the beacon too. A custom
/// ladder is URLs only, on the wire and in the API, so a custom rung that the default ladder does
/// not name takes the rule of its scheme. An `https://` rung asks for QUIC address discovery on
/// the default port. An `http://` rung has no TLS, and QUIC needs TLS, so it asks for none.
#[must_use]
pub fn relay_config(url: &RelayUrl) -> RelayConfig {
    if let Some(config) = LADDER_RELAY_CONFIGS
        .iter()
        .find(|config| config.url == *url)
    {
        return config.clone();
    }
    let qad_port = (url.scheme() == "https").then_some(DEFAULT_QAD_PORT);
    config_with_qad(url.clone(), qad_port)
}

/// The relay config of `url`, with QUIC address discovery on `qad_port`, or none. The QUIC config
/// of iroh has no public constructor here, so the port is set on the one that `RelayConfig::from`
/// makes.
fn config_with_qad(url: RelayUrl, qad_port: Option<u16>) -> RelayConfig {
    let mut config = RelayConfig::from(url);
    let template = config.quic.take();
    config.quic = qad_port.and_then(|port| {
        template.map(|mut quic| {
            quic.port = port;
            quic
        })
    });
    config
}

#[cfg(test)]
mod tests {
    use iroh::RelayUrl;
    use iroh::defaults::DEFAULT_RELAY_QUIC_PORT;

    use super::{
        DEFAULT_QAD_PORT, RENDEZVOUS_RELAY_LADDER, default_relay_mode, ladder_relay_configs,
        relay_config,
    };
    use iroh::RelayMode;

    /// The port of this crate is the port of iroh. The always-compiled part names it with no `iroh`,
    /// so only this test ties the two.
    #[test]
    fn the_default_qad_port_is_the_default_relay_port_of_iroh() {
        assert_eq!(
            DEFAULT_QAD_PORT, DEFAULT_RELAY_QUIC_PORT,
            "the QAD port of this crate is the default relay port of iroh"
        );
    }

    /// A direct rung asks for QUIC address discovery on its port, and a tunnel rung asks for none.
    #[test]
    fn each_rung_config_takes_the_path_of_its_rung() {
        let pairs = RENDEZVOUS_RELAY_LADDER.iter().zip(ladder_relay_configs());
        for (rung, config) in pairs {
            let rung_url: RelayUrl = rung.url().parse().expect("a relay url");
            assert_eq!(
                config.url, rung_url,
                "the config follows the URL of its rung"
            );
            let asked_port = config.quic.as_ref().map(|quic| quic.port);
            assert_eq!(asked_port, rung.path().qad_port(), "{}", rung.url());
        }
    }

    /// `relay_config` of a rung of the ladder is the config of that rung.
    #[test]
    fn the_config_of_a_ladder_url_is_the_config_of_its_rung() {
        for config in ladder_relay_configs() {
            assert_eq!(
                relay_config(&config.url).quic.map(|quic| quic.port),
                config.quic.as_ref().map(|quic| quic.port),
                "{}",
                config.url
            );
        }
    }

    /// A custom `https://` relay asks for QUIC address discovery on the default port, and an
    /// `http://` relay asks for none.
    #[test]
    fn a_custom_relay_takes_the_qad_rule_of_its_scheme() {
        let https: RelayUrl = "https://relay.example.test/".parse().expect("a relay url");
        let http: RelayUrl = "http://relay.example.test/".parse().expect("a relay url");
        assert_eq!(
            relay_config(&https).quic.map(|quic| quic.port),
            Some(DEFAULT_QAD_PORT),
            "an https relay asks for QAD on the default port"
        );
        assert!(
            relay_config(&http).quic.is_none(),
            "an http relay has no TLS, so it asks for no QAD"
        );
    }

    /// The mode has one relay for each rung, found by the URL of the rung.
    #[test]
    fn the_default_relay_mode_holds_every_rung() {
        let RelayMode::Custom(map) = default_relay_mode() else {
            panic!("the default ladder is a custom relay mode");
        };
        assert_eq!(
            map.len(),
            RENDEZVOUS_RELAY_LADDER.len(),
            "the mode holds one relay for each rung"
        );
        for config in ladder_relay_configs() {
            assert!(map.contains(&config.url), "{}", config.url);
        }
    }
}
