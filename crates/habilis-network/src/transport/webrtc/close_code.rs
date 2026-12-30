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
// TODO(pure): 4 is `CLOSE_RETIRED` of upstream gossip.
pub(crate) const GOSSIP_RELAY_REFUSED: u32 = 12;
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
/// An offer of ours to the peer runs, and we have the lower id: our offer is the round of the pair, and the peer gets no
/// answer to its own.
pub(crate) const SIGNAL_CROSSED: u32 = 13;

#[cfg(test)]
mod tests {
    use super::{
        CAP_REFUSED, EVICTED, GOSSIP_RELAY_REFUSED, IDLE, NOT_A_NEIGHBOR, SIGNAL_ABORTED,
        SIGNAL_CROSSED, SIGNAL_FAILED, UNICAST_RELAY_REFUSED,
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
            SIGNAL_CROSSED,
        ];
        let distinct: HashSet<_> = all.into_iter().collect();
        assert_eq!(
            distinct.len(),
            all.len(),
            "every close code has its own number"
        );
    }
}
