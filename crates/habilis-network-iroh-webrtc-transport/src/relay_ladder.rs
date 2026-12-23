//! The default relay ladder: the relays that every member of habilis-network uses when its
//! operator names none. This crate owns the ladder. `habilis_network` re-exports it, and a
//! consumer that builds its own endpoint takes [`default_relay_mode`] instead of keeping a relay
//! list of its own.

mod default_rung;
#[cfg(any(feature = "native", feature = "web"))]
mod relay_configs;
mod rung_path;

pub use default_rung::DefaultRung;
#[cfg(any(feature = "native", feature = "web"))]
pub use relay_configs::{default_relay_mode, ladder_relay_configs, relay_config};
pub use rung_path::RungPath;

/// The UDP port on which a direct relay answers QUIC address discovery. It is the port that iroh
/// names `DEFAULT_RELAY_QUIC_PORT`; a test pins the two together, so that this always-compiled
/// part needs no `iroh`.
pub const DEFAULT_QAD_PORT: u16 = 7842;

/// The default relay **ladder** — n0's prod relay set, in fixed
/// preference order. The beacon homes on the first reachable rung
/// (`select_bootstrap_rung`) and the joiner pre-registers
/// `rendezvous_id` at that same rung — `EndpointAddr::new(rendezvous_id)
/// .with_relay_url(rung)` — for a **zero-address-lookup** relay-direct
/// dial: a creator-independent bootstrap that needs no address lookup to
/// reach the rendezvous.
///
/// Rungs 0..3 are our relays, 1 URL for each relay host and path. That must
/// stay so: iroh opens one relay session per URL, a dial to a peer homed on
/// another rung opens a session on that rung too, and a relay drops the older
/// session of an endpoint id, so 2 URLs of one relay process make an endpoint
/// drop its own session. Rung 0 is direct: it answers QUIC address discovery,
/// so a member homed on it learns its public address. Rungs 1 and 2 are
/// tunnels, and a tunnel host has no direct name: the tunnel carries no UDP,
/// so they answer no QUIC address discovery, and an endpoint that asked them
/// for it would wait 3 s for its first net report. Rungs 3..7 are iroh
/// `defaults::prod`, which are direct.
///
/// Hardcoded, **not** `defaults::prod::default_relay_map()`, so members on
/// different iroh versions still agree on the *same* ladder. Relay infra is
/// versioned and not cross-compatible (sendme #121): an iroh bump can move
/// `defaults::prod` off these hosts. `pinned_ladder_matches_iroh_prod` is
/// the tripwire: it fails on such a move so we review the n0 rungs before
/// the bump ships.
pub const RENDEZVOUS_RELAY_LADDER: &[DefaultRung] = &[
    // No trailing-dot FQDN on any rung. Safari rejects the certificate of a
    // dotted host, so a browser member could reach none of them. Our tunnel
    // rungs have a second reason: the tunnel routes by exact Host header and
    // 404s the dotted form (including the /relay websocket upgrade).
    DefaultRung {
        url: "https://nyc-relay1.agent-habilis.com/",
        path: DIRECT,
    },
    DefaultRung {
        url: "https://nyc-relay2.agent-habilis.com/",
        path: RungPath::Tunnel,
    },
    DefaultRung {
        url: "https://slz-relay1.agent-habilis.com/",
        path: RungPath::Tunnel,
    },
    DefaultRung {
        url: "https://use1-1.relay.n0.iroh.link/",
        path: DIRECT,
    },
    DefaultRung {
        url: "https://usw1-1.relay.n0.iroh.link/",
        path: DIRECT,
    },
    DefaultRung {
        url: "https://euc1-1.relay.n0.iroh.link/",
        path: DIRECT,
    },
    DefaultRung {
        url: "https://aps1-1.relay.n0.iroh.link/",
        path: DIRECT,
    },
];

/// The path of a direct rung of the default ladder: QUIC address discovery on the default port.
const DIRECT: RungPath = RungPath::Direct {
    qad_port: DEFAULT_QAD_PORT,
};
