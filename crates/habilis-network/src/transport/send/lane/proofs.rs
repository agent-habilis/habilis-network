//! Kani proofs of the lane of a directed frame, for every set of facts.

use crate::transport::send::lane::{Lane, LaneFacts};

/// An unknown endpoint is the only way to be unreachable; a relay-only pair is never unicast; unicast is a known,
/// not relay-only peer of a meshed node, and multihop is the same peer of a node that is not meshed.
#[kani::proof]
fn the_lane_of_a_frame_follows_the_endpoint_the_relay_and_the_mesh() {
    let facts = LaneFacts {
        endpoint_known: kani::any(),
        relay_only: kani::any(),
        meshed: kani::any(),
    };

    let lane = Lane::of(facts);

    assert_eq!(
        lane == Lane::Unreachable,
        !facts.endpoint_known,
        "a frame is unreachable exactly when no endpoint is known"
    );
    assert_eq!(
        lane == Lane::RelayOnly,
        facts.endpoint_known && facts.relay_only,
        "a known peer whose only path is the relay is relay-only"
    );
    assert_eq!(
        lane == Lane::Unicast,
        facts.endpoint_known && !facts.relay_only && facts.meshed,
        "a known peer that is not relay-only is unicast when this node is meshed"
    );
    assert_eq!(
        lane == Lane::Multihop,
        facts.endpoint_known && !facts.relay_only && !facts.meshed,
        "a known peer that is not relay-only is multihop when this node is not meshed"
    );
    kani::cover!(lane == Lane::Unicast, "unicast");
    kani::cover!(lane == Lane::Multihop, "multihop");
    kani::cover!(lane == Lane::RelayOnly, "relay-only");
    kani::cover!(lane == Lane::Unreachable, "unreachable");
}
