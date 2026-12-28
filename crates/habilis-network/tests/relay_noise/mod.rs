//! The warnings of a local relay about a client that left while the relay still took it in.

/// A node closes an endpoint whenever it is done with one: a probe of a relay, a dial that it
/// gives up on, or all of them when it leaves. When the handshake with a relay runs at that moment,
/// the relay says so. The endpoint is closed as it should be, so this is noise of the relay. A test
/// cannot wait it out: it does not see these endpoints, and a full relay is dialed again and again.
/// A raw client that sends the upgrade request and then closes gets each of these WARNs.
pub(crate) fn allow_a_relay_client_that_left_mid_handshake() {
    // The client closed with the challenge unread, which resets the connection.
    habilis_network_test_tracing::allow_warn(
        "iroh_relay::server::http_server",
        "error accepting upgraded connection: WebSocket error: Connection reset by peer",
    );
    // The client closed before the challenge reached it.
    habilis_network_test_tracing::allow_warn(
        "iroh_relay::server::http_server",
        "error accepting upgraded connection: Handshake stream ended prematurely",
    );
    // The same, seen at the write of the challenge.
    habilis_network_test_tracing::allow_warn(
        "iroh_relay::server::http_server",
        "error accepting upgraded connection: WebSocket error: Broken pipe",
    );
    // The client closed before the relay set the options of its socket.
    habilis_network_test_tracing::allow_warn(
        "iroh_relay::server::streams",
        "Failed to set TCP socket to NO_DELAY",
    );
    // The same at the other end: the server closed before the HTTPS probe of a relay set the
    // option. A raw listener that resets each connection gets it.
    habilis_network_test_tracing::allow_warn(
        "hyper_util::client::legacy::connect::http",
        "tcp set_nodelay error: Invalid argument",
    );
}
