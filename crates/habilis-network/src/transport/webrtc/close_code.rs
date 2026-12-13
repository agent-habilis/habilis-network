//! The application close codes of the transport plane, in one list.
//!
//! A code is wire-load-bearing only weakly: a peer that does not know it sees a
//! closed connection and retries. But two meanings on one number would be a
//! silent bug, so every code of the plane
//! lives here and a test holds them apart. Each ALPN reads its own subset.

/// We are at our direct-peer ceiling.
///
/// Distinct from a failure so the dialer can tell "no room" from "ICE broke"
/// and back off instead of re-offering every tick.
pub(crate) const CAP_REFUSED: u32 = 1;
/// The negotiation failed.
pub(crate) const SIGNAL_FAILED: u32 = 2;
/// The negotiation ran out of time, or the Router is shutting down.
pub(crate) const SIGNAL_ABORTED: u32 = 3;
/// A gossip connection whose path may not carry payload.
pub(crate) const GOSSIP_RELAY_REFUSED: u32 = 4;
/// A unicast connection whose path may not carry payload.
pub(crate) const UNICAST_RELAY_REFUSED: u32 = 5;
/// A unicast connection nothing sent on for the idle timeout: closed by the
/// pool on the dial side, by the acceptor on the other.
pub(crate) const IDLE: u32 = 8;
/// A signal from an endpoint that is not a neighbor of the underlay. Its only sender is
/// `underlay_webrtc`, which exists with the `multihop` feature.
#[cfg(any(feature = "multihop", test))]
pub(crate) const NOT_A_NEIGHBOR: u32 = 9;
/// A direct connection closed because the node is at its ceiling of direct
/// connections and this one was the least recently used. The dialer backs off
/// before it dials this peer on its own again: a send still dials at once.
pub(crate) const EVICTED: u32 = 11;
/// A unicast connection that the acceptor closed to make room in its unproven pool (security
/// assessment E7): the pool was at [`crate::util::consts::UNPROVEN_CONNECTION_CAP`] and this
/// connection, still unproven, was accepted least recently among them.
pub(crate) const UNPROVEN_EVICTED: u32 = 12;
/// An unproven unicast connection that delivered no frame passing the signature and the mesh
/// proof within its grace period (security assessment E7).
pub(crate) const UNPROVEN_TIMED_OUT: u32 = 13;
/// A newcomer the acceptor refused instead of registering in its unproven pool (review round 2,
/// R3): the pool was at its cap and the oldest entry had not yet had its own 1 s to prove
/// itself, so evicting it to make room would cut that time short.
pub(crate) const UNPROVEN_POOL_REFUSED: u32 = 14;

#[cfg(test)]
mod tests {
    use super::{
        CAP_REFUSED, EVICTED, GOSSIP_RELAY_REFUSED, IDLE, NOT_A_NEIGHBOR, SIGNAL_ABORTED,
        SIGNAL_FAILED, UNICAST_RELAY_REFUSED, UNPROVEN_EVICTED, UNPROVEN_POOL_REFUSED,
        UNPROVEN_TIMED_OUT,
    };
    use std::collections::HashSet;

    #[test]
    fn no_two_codes_share_a_number() {
        let _guard = ::habilis_network_test_tracing::init();
        let all = [
            CAP_REFUSED,
            SIGNAL_FAILED,
            SIGNAL_ABORTED,
            GOSSIP_RELAY_REFUSED,
            UNICAST_RELAY_REFUSED,
            IDLE,
            NOT_A_NEIGHBOR,
            EVICTED,
            UNPROVEN_EVICTED,
            UNPROVEN_TIMED_OUT,
            UNPROVEN_POOL_REFUSED,
        ];
        let distinct: HashSet<_> = all.into_iter().collect();
        assert_eq!(
            distinct.len(),
            all.len(),
            "every close code has its own number"
        );
    }
}
