//! Kani proofs of what `ensure_direct` does with a peer.

use std::cell::Cell;

use crate::daemon::state::DirectState;
use crate::transport::probe::grafts::{self, DirectPlan, LaneSession, PeerFacts};

/// The plan of `ensure_direct` for every reading of a peer. The relay carries payload: graft, no record.
/// A pair that needs the lane is grafted when its session is attached and waits otherwise; any other pair is
/// grafted when it is proven direct, waits when a probe is in flight, and is probed only when it is
/// unknown or relay-only and the node has a place. A late reading never demotes a proven peer: no plan writes
/// `RelayOnly`, and a proven pair that needs no lane is never made to wait or to probe. The question of a place
/// is asked only when the plan reaches it.
#[kani::proof]
fn ensure_direct_grafts_a_proven_peer_waits_for_a_probe_or_session_and_probes_only_with_room() {
    let known: Option<DirectState> = kani::any();
    let relay_allowed: bool = kani::any();
    let needs_webrtc: bool = kani::any();
    let session: LaneSession = kani::any();
    let has_session = session == LaneSession::Attached;
    let has_room: bool = kani::any();
    let asked = Cell::new(false);
    let facts = PeerFacts {
        known,
        relay_allowed,
        needs_webrtc,
        session,
    };

    let plan = grafts::direct_plan(facts, || {
        asked.set(true);
        has_room
    });

    if relay_allowed {
        assert_eq!(
            plan,
            DirectPlan::GraftOnRelay,
            "the relay carries payload: graft at once"
        );
    }
    if !relay_allowed && needs_webrtc {
        assert_eq!(
            plan == DirectPlan::GraftProven,
            has_session,
            "a pair that needs the lane is grafted exactly when its session is attached"
        );
    }
    if !relay_allowed && !needs_webrtc && known == Some(DirectState::Direct) {
        assert_eq!(
            plan,
            DirectPlan::GraftProven,
            "a proven pair that needs no lane is grafted"
        );
    }
    if let DirectPlan::Wait { want_session } = plan {
        assert_eq!(
            want_session, needs_webrtc,
            "a session is asked for exactly when the pair needs the lane"
        );
        assert!(
            needs_webrtc || matches!(known, Some(DirectState::Pending(_))),
            "a pair that waits has a session coming or a probe in flight: Pending names its owner"
        );
        assert!(
            session != LaneSession::NoHandle || !needs_webrtc,
            "a lane pair with no handle never waits: nothing could move it"
        );
    }
    if plan == DirectPlan::Probe {
        assert!(
            !needs_webrtc
                && !matches!(known, Some(DirectState::Pending(_)))
                && known != Some(DirectState::Direct)
                && has_room,
            "a probe runs only for an unknown or relay-only IP pair with a place"
        );
    }
    assert_eq!(
        plan == DirectPlan::NoLane,
        !relay_allowed && needs_webrtc && session == LaneSession::NoHandle,
        "a lane pair that no handle can serve keeps no record"
    );
    assert_eq!(
        asked.get(),
        matches!(plan, DirectPlan::Probe | DirectPlan::NoRoom),
        "the question of a place is asked only when the plan reaches it"
    );
    kani::cover!(
        plan == DirectPlan::GraftProven && needs_webrtc,
        "a lane pair grafted on its session is reachable"
    );
    kani::cover!(
        matches!(plan, DirectPlan::Wait { want_session: true }) && known.is_none(),
        "a lane pair that waits for a session with no record is reachable"
    );
    kani::cover!(
        plan == DirectPlan::NoLane,
        "a lane pair with no handle is reachable"
    );
    kani::cover!(plan == DirectPlan::Probe, "a probe is reachable");
    kani::cover!(
        plan == DirectPlan::NoRoom,
        "a peer at the ceiling is reachable"
    );
    kani::cover!(
        matches!(
            plan,
            DirectPlan::Wait {
                want_session: false
            }
        ),
        "a wait for a probe in flight is reachable"
    );
}
