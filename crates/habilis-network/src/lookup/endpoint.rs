// Only the `host` loopback bind names a socket address; a browser has no IP
// stack to bind one on.

use anyhow::Result;
use iroh::{Endpoint, SecretKey};

use crate::protocol::meshes::LookupOpts;

use iroh::endpoint;
/// Install on `builder` every custom transport and hook a mesh node needs: the
/// multi-hop transport (with its address lookup and backup path selector), the
/// `WebRTC` transport with its selector, and the connection hook that records
/// the endpoint's connections in the admission table.
///
/// The one definition of that wiring. [`build_endpoint`] calls it, and so does
/// [`InjectedEndpoint::bind`](crate::runtime::InjectedEndpoint::bind), so an
/// injected endpoint and an engine-built one cannot drift. Without the hook the
/// table sees none of the endpoint's connections: the relay policy is not kept on
/// the gossip connections that the node dials, and a slot whose connection is gone
/// is never pruned.
///
/// The builder is consumed here, so no caller can add a `path_selector` or a
/// `hooks` call after it: both are single slots, and the last call wins.
#[must_use]
pub(crate) fn install_transports(
    mut builder: endpoint::Builder,
    transports: super::TransportHandles,
) -> endpoint::Builder {
    // Register the multi-hop custom transport (plus its address lookup + backup
    // path selector) so a `connect` to a peer with no direct path rides the
    // multihop path. The handle's app id must match this endpoint's key — the
    // caller (`build_peer_multihop`) pins the same secret.
    #[cfg(feature = "multihop")]
    if let Some(handle) = transports.multihop {
        builder = builder.preset(handle);
    }
    // WebRTC is additive: it joins UDP and relay as another candidate path
    // rather than replacing them. Two native peers are better served by iroh's
    // own hole-punching; this is the browser's only path, and a fallback for
    // NATs that defeat hole-punching but not ICE.
    if let Some(handle) = transports.webrtc {
        if transports.options.webrtc {
            builder = builder.add_custom_transport(handle.transport());
            // MUST come after `builder.preset(handle)` for multihop above: there
            // is a single `path_selector` slot and the last call wins. Safe only
            // because both selectors rank by the same ladder (UDP, WebRTC,
            // multihop, relay), whichever one is installed. Do not "tidy" this
            // above the preset.
            builder = builder.path_selector(handle.path_selector());
        } else if cfg!(feature = "iroh-test-utils") {
            // Tests only: a mesh whose list leaves out `webrtc` still takes the
            // selector, without the transport, so that a test can take UDP paths
            // away from one node to others (`Blocking::BlockUdpTo`). Without it
            // such a node uses iroh's own selector, which the hook cannot reach.
            builder = builder.path_selector(handle.path_selector());
        }
    }
    if let Some(admission) = transports.admission {
        builder = builder.hooks(admission.connection_hook());
    }
    builder
}

/// The memory windows of a QUIC connection, on every endpoint of the engine, the multihop underlay
/// and the blob endpoint included (decision D11). They are generous on purpose: the count of direct
/// connections is the real limit, and these only keep one connection from growing without bound.
/// The idle timeout of a path is set to the constant that the wait of a send reads. Keep-alive, the
/// idle timeout of the connection, multipath, stream counts and datagrams stay at the iroh defaults.
pub(crate) fn quic_limits() -> endpoint::QuicTransportConfig {
    use crate::util::tuning::{
        QUIC_CONNECTION_RECEIVE_WINDOW, QUIC_PATH_IDLE_TIMEOUT, QUIC_SEND_WINDOW,
        QUIC_STREAM_RECEIVE_WINDOW,
    };
    use iroh::endpoint::{QuicTransportConfig, VarInt};

    let windows = QuicTransportConfig::builder()
        .stream_receive_window(VarInt::from_u32(QUIC_STREAM_RECEIVE_WINDOW))
        .receive_window(VarInt::from_u32(QUIC_CONNECTION_RECEIVE_WINDOW))
        .send_window(QUIC_SEND_WINDOW);
    windows
        .default_path_max_idle_timeout(QUIC_PATH_IDLE_TIMEOUT)
        .build()
}

/// The limits of a connection to a door: anyone who holds the id of the mesh can open one, and it
/// carries 1 byte in and 32 out. 1 bidirectional stream, no other stream and no datagram.
pub(crate) fn door_quic_limits() -> endpoint::QuicTransportConfig {
    use crate::util::tuning::{DOOR_IDLE_TIMEOUT, DOOR_WINDOW};
    use iroh::endpoint::{QuicTransportConfig, VarInt};

    let streams = QuicTransportConfig::builder()
        .max_concurrent_bidi_streams(VarInt::from_u32(1))
        .max_concurrent_uni_streams(VarInt::from_u32(0));
    let windows = streams
        .stream_receive_window(VarInt::from_u32(DOOR_WINDOW))
        .receive_window(VarInt::from_u32(DOOR_WINDOW))
        .send_window(u64::from(DOOR_WINDOW));
    let limits = windows.datagram_receive_buffer_size(None);
    // An idle time of seconds fits the range of the type, which is that of a QUIC integer.
    let idle = DOOR_IDLE_TIMEOUT.try_into().ok();
    limits.max_idle_timeout(idle).build()
}

/// # Errors
/// Returns an error if the inputs are invalid or the operation fails.
///
/// # Examples
///
/// It builds an endpoint with the lookups and the transports that a node asks for. The doc test compiles it but does not run it.
///
/// ```no_run
/// use habilis_network::net::{EndpointError, TransportHandles, build_endpoint};
/// use habilis_network::iroh::Endpoint;
/// use habilis_network::protocol::meshes::LookupOpts;
///
/// # async fn demo(lookups: &LookupOpts, transports: TransportHandles) -> Result<Endpoint, EndpointError> {
/// build_endpoint(lookups, None, None, Vec::new(), transports).await
/// # }
/// ```
pub async fn build_endpoint(
    lookups: &LookupOpts,
    secret_key: Option<SecretKey>,
    bind_port: Option<u16>,
    alpns: Vec<Vec<u8>>,
    transports: super::TransportHandles,
) -> Result<Endpoint, super::EndpointError> {
    build_endpoint_checked(lookups, secret_key, bind_port, alpns, transports)
        .await
        .map_err(super::EndpointError::internal)
}

async fn build_endpoint_checked(
    lookups: &LookupOpts,
    secret_key: Option<SecretKey>,
    bind_port: Option<u16>,
    alpns: Vec<Vec<u8>>,
    transports: super::TransportHandles,
) -> Result<Endpoint> {
    Ok(
        super::build_endpoint_keeping_mdns(lookups, secret_key, bind_port, alpns, transports)
            .await?
            .0,
    )
}
