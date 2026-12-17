//! Kani proofs of one step of the probe: the race action and what to dial.

use std::net::{IpAddr, Ipv4Addr, SocketAddr};

use iroh::TransportAddr;

use crate::transport::probe::PathKind;
use crate::transport::probe::path_action::path_action;
use crate::transport::probe::step::{StepInput, step};

/// The route, when the topology has one: any address does, since the step only moves it.
fn any_route() -> Option<TransportAddr> {
    let present: bool = kani::any();
    present.then(|| TransportAddr::Ip(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 1)))
}

/// The step carries the action of `path_action`, and a nudge only to a pair that can still climb: a pair on
/// UDP or a session is dialled with nothing, the route goes only to a pair on the relay or on no path, and
/// the session address goes with a session.
#[kani::proof]
fn a_step_nudges_only_a_pair_that_can_climb_and_with_the_right_addresses() {
    let kind: PathKind = kani::any();
    let has_session: bool = kani::any();
    let route = any_route();
    let has_route = route.is_some();

    let answer = step(StepInput {
        kind,
        has_session,
        route,
    });

    assert_eq!(
        answer.action,
        path_action(kind, has_session),
        "the step answers with the action of the race"
    );
    let (dialled, route_goes) = match kind {
        PathKind::Ip | PathKind::WebRtc => (false, false),
        PathKind::Relay | PathKind::None => (has_session || has_route, has_route),
        PathKind::Multihop => (has_session, false),
    };
    assert_eq!(
        answer.nudge.is_some(),
        dialled,
        "a pair on UDP or a session is not dialled; one on the relay or on no path is dialled with \
         a session or a route; one on multihop only with a session"
    );
    if let Some(nudge) = &answer.nudge {
        assert_eq!(
            nudge.session, has_session,
            "the nudge carries the session address exactly with a session"
        );
        assert_eq!(
            nudge.route.is_some(),
            route_goes,
            "the route goes only to a pair on the relay or on no path"
        );
    }
    kani::cover!(
        answer
            .nudge
            .as_ref()
            .is_some_and(|nudge| nudge.route.is_some() && nudge.session),
        "one dial with both addresses"
    );
    kani::cover!(
        kind == PathKind::Multihop && answer.nudge.is_none(),
        "a pair on multihop with no session needs no route"
    );
}
