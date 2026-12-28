//! The warnings about a connection to a local relay that one side closed while the other still set
//! it up.

mod left_peer;

pub(crate) use left_peer::allow_a_relay_client_that_left_mid_handshake;
