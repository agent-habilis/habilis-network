//! Kani proofs of the plan of the underlay sessions, for every want and every set of neighbors.

use crate::transport::UdpTransport;
use crate::transport::probe::PathKind;
use crate::transport::underlay_webrtc::plan::UnderlayWant;

/// A symbolic application path, or none.
fn any_kind() -> Option<PathKind> {
    let kind: u8 = kani::any();
    kani::assume(kind < 4);
    match kind {
        0 => Some(PathKind::Udp),
        1 => Some(PathKind::WebRtc),
        2 => Some(PathKind::Relay),
        _ => None,
    }
}

/// A neighbor that is dialed is kept: `Dial` is a want that no rule detaches, and a session goes only for a
/// neighbor on UDP whose underlay address has an IP address, at a node with `udp`.
#[kani::proof]
fn a_neighbor_that_is_dialed_is_never_detached() {
    let kind = any_kind();
    let has_ip: bool = kani::any();
    let local_udp = if kani::any() {
        UdpTransport::Present
    } else {
        UdpTransport::Absent
    };

    let want = UnderlayWant::of(kind, has_ip, local_udp);

    assert_eq!(
        want == UnderlayWant::Drop,
        local_udp == UdpTransport::Present && has_ip && kind == Some(PathKind::Udp),
        "a session is dropped only when the underlay reaches the neighbor over UDP already"
    );
    if kind == Some(PathKind::WebRtc) || !has_ip || local_udp == UdpTransport::Absent {
        assert_eq!(
            want,
            UnderlayWant::Dial,
            "a neighbor that has no other path is dialed"
        );
    }
    kani::cover!(want == UnderlayWant::Dial, "dial");
    kani::cover!(want == UnderlayWant::Keep, "keep");
    kani::cover!(want == UnderlayWant::Drop, "drop");
    kani::cover!(
        want == UnderlayWant::Dial && kind == Some(PathKind::Udp),
        "a neighbor on UDP with no IP address is dialed"
    );
}
