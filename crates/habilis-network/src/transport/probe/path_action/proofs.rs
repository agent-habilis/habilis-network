//! Kani proofs of what a change of the selected path asks of the race.

use crate::transport::probe::PathKind;
use crate::transport::probe::path_action::PathAction;
use crate::transport::webrtc::session_policy;

/// A selected path that is a direct one is proven, except UDP under a session, which detaches; a path below a
/// session (the relay, multihop, or none) races again, and the session flag only matters on UDP.
#[kani::proof]
fn the_race_answers_each_selected_path_by_its_rank() {
    let selected: Option<PathKind> = kani::any();
    let has_session: bool = kani::any();

    let action = super::path_action(selected, has_session);

    let below_a_session = matches!(selected, None | Some(PathKind::Relay | PathKind::Multihop));
    assert_eq!(
        action == PathAction::Rerace,
        below_a_session,
        "the race runs again exactly when the selected path ranks below a session"
    );
    assert_eq!(
        action == PathAction::Detach,
        selected == Some(PathKind::Udp) && has_session,
        "a session detaches exactly when UDP is selected under it"
    );
    assert_eq!(
        action == PathAction::Proven,
        !below_a_session && !(selected == Some(PathKind::Udp) && has_session),
        "a direct path with no session to detach is proven"
    );
    kani::cover!(action == PathAction::Detach, "UDP is back under a session");
    kani::cover!(
        action == PathAction::Proven && selected == Some(PathKind::WebRtc),
        "a session path is proven"
    );
    kani::cover!(
        action == PathAction::Rerace && selected == Some(PathKind::Multihop),
        "multihop races for a lane"
    );
}

/// The race and the policy do not contradict each other. No selected path is left out on purpose: a cold or
/// idled-out pool reads as no path, `path_action` races again, and `wants_session` keeps a `proven` pair
/// quiet so that the race does not start again on every alive tick. A pair on a path that ranks below a session
/// (relay or multihop) that asks to race again wants a session, whatever the proof says, and a pair that
/// went back to UDP, that does not need the lane, has its session detached and wants none.
#[kani::proof]
fn the_race_and_the_session_policy_agree() {
    let kind: PathKind = kani::any();
    let proven: bool = kani::any();
    let has_session: bool = kani::any();

    let action = super::path_action(Some(kind), has_session);

    if matches!(kind, PathKind::Relay | PathKind::Multihop) {
        assert_eq!(
            action,
            PathAction::Rerace,
            "a path below a session races again"
        );
        assert!(
            session_policy::wants_session(false, Some(kind), proven),
            "a pair that races again wants a session, a stale proof included"
        );
    }
    if kind == PathKind::Udp && has_session {
        assert_eq!(
            action,
            PathAction::Detach,
            "UDP under a session detaches it"
        );
        assert!(
            !session_policy::wants_session(false, Some(kind), proven),
            "a pair on UDP that does not need the lane wants no session: no round starts again"
        );
    }
    kani::cover!(
        action == PathAction::Rerace && proven,
        "a stale proof on a path below a session"
    );
}
