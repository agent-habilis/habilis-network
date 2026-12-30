//! The lookup layer: building the iroh endpoint for a mesh mode and
//! wiring the selected lookups onto it. Each lookup mechanism lives in
//! its own submodule — [`mdns`] (LAN multicast), [`dht`] (mainline DHT),
//! and [`relay`] (the relay list + bootstrap-rung selection/failover).

mod await_close;
mod build_mesh;
mod gate_policy;

mod address_book;

mod underlay_leg;

mod peer;

mod probe;
mod probe_answer;

mod lan;
mod lan_event;
#[cfg(all(test, feature = "host", feature = "mdns"))]
mod lan_feed_tests;
mod mdns_handle;
mod nic;
mod prefix;
mod subnet_binds;

mod endpoint;

#[cfg(feature = "iroh-test-utils")]
mod bind;
#[cfg(feature = "host")]
mod capability;
#[cfg(all(feature = "host", feature = "dht"))]
mod dht;
mod endpoint_role;
mod error;
mod home_policy;
#[cfg(all(feature = "host", feature = "mdns"))]
mod mdns;
mod relay;
mod transport_handles;
mod transport_opts;
#[cfg(all(test, feature = "host", feature = "mdns"))]
mod wire_vectors;

// Only the `host` loopback bind names a socket address; a browser has no IP
// stack to bind one on.

/// A local relay server every side of a test can reach: plain HTTP, so the
/// engine dials `ws://` with no TLS — and so can a **browser**, which owns
/// its own trust store and refuses a self-signed certificate with no
/// override (`iroh::test_utils::run_relay_server` is https-only). No QUIC
/// address discovery: a tab has no UDP, and the tests that use this force
/// the relay to be the only path anyway.
#[cfg(all(any(test, feature = "iroh-test-utils"), not(target_arch = "wasm32")))]
#[cfg_attr(
    not(feature = "iroh-test-utils"),
    expect(
        unreachable_pub,
        reason = "`net` re-exports it only with `iroh-test-utils`"
    )
)]
pub mod test_relay;

pub(crate) use await_close::await_close;
#[cfg(feature = "iroh-test-utils")]
pub use bind::Bind;
#[cfg(feature = "host")]
pub use capability::{NetworkCapability, probe as capability_probe};
pub use endpoint_role::EndpointRole;
pub use error::EndpointError;
pub use home_policy::HomePolicy;
pub use relay::{
    ClientIdentity, DEFAULT_RELAY_LIST, DefaultRelay, InvalidClientIdentity, RelayPath,
    probe_relay_list, relay_list, set_client_identity,
};
pub(crate) use relay::{
    Generation, RungChange, RungDecision, RungRefresh, StoppableTask, plan_rung_refresh,
    relay_connects, relay_is_connected, select_bootstrap_rung, spawn_relay_monitor,
};
pub use transport_handles::TransportHandles;
pub use transport_opts::TransportOpts;
pub(crate) use transport_opts::{bind_only, binds_loopback_only, stays_on_this_host};

#[cfg(all(feature = "multihop", not(feature = "host")))]
pub(crate) use peer::browser_handle_config;
#[cfg(all(feature = "host", test))]
pub(crate) use peer::build_peer_multihop;
#[cfg(feature = "multihop")]
pub(crate) use peer::build_peer_multihop_with;
#[cfg(feature = "multihop")]
pub use peer::multihop_handle_config;
pub use peer::{build_peer_endpoint, build_peer_webrtc};
pub(crate) use peer::{build_peer_webrtc_with, build_webrtc_handle, check_injected_against_mesh};

#[cfg(all(feature = "host", feature = "dht"))]
pub(crate) use dht::read_record;
pub use probe::probe_connect;
pub(crate) use probe_answer::{ProbeAnswer, answer_of_connect_error, probe_answer};

pub use endpoint::build_endpoint;

pub(crate) use build_mesh::build_mesh;
#[cfg(all(feature = "iroh-test-utils", not(target_arch = "wasm32")))]
pub(crate) use build_mesh::stall_router;
pub(crate) use gate_policy::GatePolicy;

pub use address_book::{AddressBook, add_peer_addr, address_book};
pub(crate) use address_book::{read_book_of_member, replace_peer_addr};

#[cfg(all(feature = "host", feature = "iroh-test-utils"))]
pub use underlay_leg::set_underlay_leg_off;
#[cfg(feature = "multihop")]
pub(crate) use underlay_leg::underlay_cap;

pub(crate) use endpoint::install_transports;
pub(crate) use lan::{build_endpoint_keeping_mdns, lan_contacts};
pub(crate) use lan_event::LanEvent;
pub use mdns_handle::MdnsHandle;

#[cfg(test)]
mod tests;
