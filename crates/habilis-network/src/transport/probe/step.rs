//! One step of the probe: its input and what it decides.

use super::nudge_addrs::NudgeAddrs;
use super::path_action;
use super::path_action::PathAction;
use super::path_kind::PathKind;

/// What [`step`] reads, by name: the kind of the selected path, whether the pair has a session,
/// and the multihop route that the topology has now (`None` if it has none).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StepInput {
    pub(crate) kind: Option<PathKind>,
    pub(crate) has_session: bool,
    pub(crate) route: Option<iroh::TransportAddr>,
}

/// The answer to a pair whose selected path is `kind`: the race action and what
/// to dial to help iroh climb the ladder. Pure; the one place that decides both.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Step {
    pub(crate) action: PathAction,
    pub(crate) nudge: Option<NudgeAddrs>,
}

/// Pure: [`Step`] for a pair on `kind`, with `has_session` and the multihop
/// `route` that the topology has now (`None` if it has none).
///
/// A pair on the relay needs the route in a dial: iroh runs the address lookup
/// only while no path or the relay is selected, and the lookup answers only if
/// the topology has a route at that moment, so an address that the lookup missed
/// is never learned later without one. A pair with a session needs the session
/// address in a dial to move its connection onto the session's path. A pair
/// already on multihop needs no route.
pub(crate) fn step(input: StepInput) -> Step {
    let StepInput {
        kind,
        has_session,
        route,
    } = input;
    let action = path_action(kind, has_session);
    let route = match kind {
        None | Some(PathKind::Relay) => route,
        Some(PathKind::Udp | PathKind::WebRtc | PathKind::Multihop) => None,
    };
    let climbing = matches!(kind, None | Some(PathKind::Relay | PathKind::Multihop));
    let nudge = (climbing && (has_session || route.is_some())).then_some(NudgeAddrs {
        session: has_session,
        route,
    });
    Step { action, nudge }
}

#[cfg(kani)]
mod proofs;
