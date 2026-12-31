//! The policy of when a `WebRTC` session is wanted, kept, or detached.

use super::lane_needs;
use super::offer::Offer;
use super::udp_transport::UdpTransport;
use crate::daemon::handler_ctx::HandlerCtx;

use iroh::{EndpointAddr, EndpointId};

use crate::transport::LOG_TARGET;

use crate::daemon::state;
use crate::transport::probe;

/// Whether a pair needs the lane: **either** end lacking UDP is enough. The
/// remote is judged by its advertised address, this node by what it knows
/// about itself.
///
/// # Examples
///
/// It says whether a pair of peers needs a `WebRTC` lane, because neither side reaches the other over UDP. The doc test compiles it but does not run it.
///
/// ```no_run
/// use habilis_network::iroh::EndpointAddr;
/// use habilis_network::net::direct::{UdpTransport, pair_needs_lane};
///
/// # fn demo(remote: &EndpointAddr, udp: UdpTransport) -> bool {
/// pair_needs_lane(remote, udp)
/// # }
/// ```
#[must_use]
pub fn pair_needs_lane(remote: &EndpointAddr, local_has_udp_transport: UdpTransport) -> bool {
    lane_needs::needs_webrtc_lane(remote)
        || lane_needs::local_needs_webrtc_lane(local_has_udp_transport)
}

/// Whether a pair runs a `WebRTC` round: a pair that needs the lane always
/// does; a pair with UDP on both ends races the UDP punch, until UDP wins.
/// A UDP pair already `proven` direct with no session has proved its UDP
/// path, so a cold or idled-out pool (which reads as "UDP not selected")
/// does not start the race again on every alive tick.
///
/// `kind` is the selected path of the pair, if known. A pair on multihop is proven
/// off the relay, but it has no lane of its own: a session ranks above multihop,
/// so `proven` does not count while the pair rides it.
pub(crate) fn wants_session(
    pair_needs_lane: bool,
    kind: Option<probe::PathKind>,
    proven: bool,
) -> bool {
    let udp_selected = kind == Some(probe::PathKind::Udp);
    let proven = proven && !proof_is_stale(kind, proven);
    pair_needs_lane || !(udp_selected || proven)
}

/// What this node reads of a pair when it considers a session with the peer. One value, read once, so that
/// the whole decision is [`session_plan`] and the caller does what it says.
#[derive(Debug, Clone, Copy)]
pub(crate) struct PairFacts {
    /// The gate that stops a pair before any session is weighed.
    pub(crate) gate: Gate,
    /// Either end lacks UDP, so the lane is the only direct path of the pair.
    pub(crate) needs_lane: bool,
    /// The selected path of the pair, if known.
    pub(crate) kind: Option<probe::PathKind>,
    /// The pair was proven direct.
    pub(crate) proven: bool,
    /// Which end of the pair this node is, by id.
    pub(crate) role: Role,
    /// A frame is held for the peer, or a graft or a sweep wants the session.
    pub(crate) wanted: bool,
    /// Whether this node has a link to a member.
    pub(crate) member_link: MemberLink,
    /// Whether a session of the pair is attached.
    pub(crate) session: Session,
}

/// What a pass does to the want of a member before it offers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PassWant {
    /// The pass marks an unprompted want first, as the 2 probe passes do.
    Marked,
    /// The pass marks nothing, as the retry of the sessions does.
    Unmarked,
}

/// The gate that stops a pair before any session is weighed. A pinned pair is first, then a cold one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(kani, derive(kani::Arbitrary))]
pub(crate) enum Gate {
    /// The peer rides multihop and nothing else, at the ceiling that pinned it.
    Pinned,
    /// The pair is cold: no send yet (see `retry::held_back`).
    HeldBack,
    /// Neither: the pair is weighed.
    Open,
}

/// Which end of a pair this node is. The lower id dials.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(kani, derive(kani::Arbitrary))]
pub(crate) enum Role {
    /// The lower id: it dials.
    Lower,
    /// The higher id: it waits to be dialled.
    Higher,
}

/// Whether this node has a gossip link to a member. A link to the rendezvous is none.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(kani, derive(kani::Arbitrary))]
pub(crate) enum MemberLink {
    /// At least 1 link to a member is up.
    Up,
    /// No link to a member is up.
    Absent,
}

/// Whether a session of a pair is attached.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(kani, derive(kani::Arbitrary))]
pub(crate) enum Session {
    /// A session is attached.
    Attached,
    /// No session is attached.
    Absent,
}

/// Why a node leaves a pair alone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Leave {
    /// The pair is pinned to multihop.
    Pinned,
    /// The pair is cold: it stays where it is until the next send.
    HeldBack,
    /// The pair is proven direct and no session is wanted.
    ProvenDirect,
    /// The higher id waits to be dialled, so that one offer crosses per pair.
    WaitsForTheOffer,
}

/// What a node does about the session of a pair.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SessionPlan {
    /// Do nothing.
    Leave(Leave),
    /// UDP is selected for a pair that does not need the lane: no offer, and a session that is
    /// attached is detached if the admission table reads UDP on every connection.
    LeaveUnderUdp,
    /// Offer a session. `demote` takes back the proof of a direct path that reads as the relay when no
    /// session is attached, and `nudge` moves the connection that reads as the relay onto the session
    /// that is attached.
    Offer {
        offer: Offer,
        demote: bool,
        nudge: bool,
    },
}

/// The decision of a node about a session with a peer, from what it reads of the pair. Every gate that
/// reads no shared state is here: the order of the gates is the order of this function.
pub(crate) fn session_plan(facts: PairFacts) -> SessionPlan {
    match facts.gate {
        Gate::Pinned => return SessionPlan::Leave(Leave::Pinned),
        Gate::HeldBack => return SessionPlan::Leave(Leave::HeldBack),
        Gate::Open => {}
    }
    if !wants_session(facts.needs_lane, facts.kind, facts.proven) {
        return if facts.kind == Some(probe::PathKind::Udp) {
            SessionPlan::LeaveUnderUdp
        } else {
            SessionPlan::Leave(Leave::ProvenDirect)
        };
    }
    if waits_for_the_offer(facts) {
        return SessionPlan::Leave(Leave::WaitsForTheOffer);
    }
    let reads_as_relay = reads_below_a_session(facts.kind, facts.proven);
    let attached = facts.session == Session::Attached;
    let demote = reads_as_relay && !attached;
    let offer = if facts.needs_lane {
        Offer::Lane
    } else if demote {
        Offer::AfterLoss
    } else {
        Offer::UdpRace
    };
    SessionPlan::Offer {
        offer,
        demote,
        nudge: reads_as_relay && attached,
    }
}

/// Detach the session of `peer` when UDP is selected again for a pair that does not need the
/// lane. Only the lower id has a path watcher, and only on a pooled connection that a send
/// opened (decision D4), so a pair that only gossips has no one to report UDP's return. The
/// reading of the admission table is the sign, and it must hold for every live connection of
/// the pair: a connection that still rides the session keeps it. Returns whether a session was
/// detached.
pub(crate) fn detach_session_under_udp(
    state: &mut state::EventLoopState,
    peer: EndpointId,
    needs_lane: bool,
) -> bool {
    let Some(handle) = &state.webrtc else {
        return false;
    };
    if needs_lane
        || state.pair_path_kind(peer) != Some(probe::PathKind::Udp)
        || state.webrtc_admission.any_connection_not_udp(peer)
        || !handle.detach(&peer)
    {
        return false;
    }
    tracing::info!(
        target: LOG_TARGET,
        %peer,
        detector = "admission",
        "udp selected again; webrtc session detached"
    );
    probe::mark_proven(state, peer);
    true
}

/// [`detach_session_under_udp`] for every session holder, on the fast ticker: the alive tick
/// (30 s) would leave a session under a selected UDP path for that long.
pub(crate) fn detach_sessions_under_udp(
    state: &mut state::EventLoopState,
    context: &HandlerCtx<'_>,
) {
    let Some(handle) = &state.webrtc else {
        return;
    };
    if handle.session_count() == 0 {
        return;
    }
    let members = state.member_addresses();
    let holders: Vec<(EndpointId, bool)> = members
        .iter()
        .filter(|address| address.id != context.rendezvous_id && handle.has_session(&address.id))
        .map(|address| {
            (
                address.id,
                pair_needs_lane(address, state.local_udp_transport),
            )
        })
        .collect();
    for (peer, needs_lane) in holders {
        detach_session_under_udp(state, peer, needs_lane);
    }
}

/// Whether the proof of a direct path is stale: the pair was `proven` direct, and its selected
/// path now reads as the relay or as multihop, both below a session. Only a path
/// watcher takes a proof back, and only the lower id has one, so the reading of the admission
/// table is the only sign of the loss that a pair can have.
pub(crate) fn proof_is_stale(kind: Option<probe::PathKind>, proven: bool) -> bool {
    proven
        && matches!(
            kind,
            Some(probe::PathKind::Multihop | probe::PathKind::Relay)
        )
}

/// Whether a `proven` pair reads as the relay: a path that a session replaces and that no
/// peer-to-peer transport carries.
pub(crate) fn reads_below_a_session(kind: Option<probe::PathKind>, proven: bool) -> bool {
    proven && kind == Some(probe::PathKind::Relay)
}

/// Whether this node leaves the offer of a session to its peer. The higher id waits to be
/// dialled, so that one offer crosses per pair, unless it wants the session, it has no
/// link to a member, or its proof of a direct path is stale.
///
/// A node with no link must not wait: a peer at its ceiling holds back each offer that nobody
/// asked for, and it can be the only peer that this node reaches.
///
/// The proof is stale when the pair was `proven` direct and the selected path reads as the
/// relay. Only the lower id has a path watcher (`ensure_watchers`), so a higher id that sends
/// is the only one that can see the direct path go, and nobody else would offer. A crossing
/// is settled in favour of the lower id (see `WebRtcSignalAcceptor::accept`).
pub(crate) fn waits_for_the_offer(facts: PairFacts) -> bool {
    facts.role == Role::Higher
        && !facts.wanted
        && facts.member_link == MemberLink::Up
        && !proof_is_stale(facts.kind, facts.proven)
}

/// Whether *this* node's rendezvous graft must wait for a data-channel
/// session: a lane-needing node on a lookup-only mesh. With the relay allowed
/// as a transport nothing needs holding.
pub(crate) fn node_graft_needs_session(
    relay_transport: bool,
    has_udp_transport: UdpTransport,
) -> bool {
    !relay_transport && lane_needs::local_needs_webrtc_lane(has_udp_transport)
}

#[cfg(kani)]
mod proofs;

#[cfg(test)]
mod tests {
    use super::{Gate, Leave, MemberLink, PairFacts, Role, Session, SessionPlan, session_plan};
    use crate::transport::probe::PathKind;
    use crate::transport::webrtc::offer::Offer;

    /// The plan of the lower id with an open gate, for each path, proof and session, by hand.
    #[test]
    fn the_lower_id_plans_each_pair_as_the_table_says() {
        const fn offers(offer: Offer) -> SessionPlan {
            SessionPlan::Offer {
                offer,
                demote: false,
                nudge: false,
            }
        }
        const fn demotes(offer: Offer) -> SessionPlan {
            SessionPlan::Offer {
                offer,
                demote: true,
                nudge: false,
            }
        }
        const fn nudges(offer: Offer) -> SessionPlan {
            SessionPlan::Offer {
                offer,
                demote: false,
                nudge: true,
            }
        }
        const RACE: SessionPlan = offers(Offer::UdpRace);
        const LANE: SessionPlan = offers(Offer::Lane);
        const UDP: SessionPlan = SessionPlan::LeaveUnderUdp;
        const DONE: SessionPlan = SessionPlan::Leave(Leave::ProvenDirect);
        let _guard = ::habilis_network_test_tracing::init();
        // The path and the proof, then the plan with no session and with one: first for a pair with UDP on both ends,
        // then for a pair that needs the lane.
        let table = [
            (None, false, [RACE, RACE], [LANE, LANE]),
            (None, true, [DONE, DONE], [LANE, LANE]),
            (Some(PathKind::Udp), false, [UDP, UDP], [LANE, LANE]),
            (Some(PathKind::Udp), true, [UDP, UDP], [LANE, LANE]),
            (Some(PathKind::WebRtc), false, [RACE, RACE], [LANE, LANE]),
            (Some(PathKind::WebRtc), true, [DONE, DONE], [LANE, LANE]),
            (Some(PathKind::Multihop), false, [RACE, RACE], [LANE, LANE]),
            (Some(PathKind::Multihop), true, [RACE, RACE], [LANE, LANE]),
            (Some(PathKind::Relay), false, [RACE, RACE], [LANE, LANE]),
            (
                Some(PathKind::Relay),
                true,
                [demotes(Offer::AfterLoss), nudges(Offer::UdpRace)],
                [demotes(Offer::Lane), nudges(Offer::Lane)],
            ),
        ];
        for (kind, proven, with_udp, with_lane) in table {
            for (needs_lane, row) in [(false, with_udp), (true, with_lane)] {
                let plans = [Session::Absent, Session::Attached].map(|session| {
                    session_plan(PairFacts {
                        gate: Gate::Open,
                        needs_lane,
                        kind,
                        proven,
                        role: Role::Lower,
                        wanted: false,
                        member_link: MemberLink::Up,
                        session,
                    })
                });
                assert_eq!(plans, row, "{kind:?}, proven {proven}, lane {needs_lane}");
            }
        }
    }

    /// A closed gate comes before every other fact, and the higher id waits only with no reason of its own.
    #[test]
    fn a_closed_gate_and_the_wait_of_the_higher_id_come_before_an_offer() {
        let _guard = ::habilis_network_test_tracing::init();
        let higher = PairFacts {
            gate: Gate::Open,
            needs_lane: true,
            kind: Some(PathKind::Relay),
            proven: false,
            role: Role::Higher,
            wanted: false,
            member_link: MemberLink::Up,
            session: Session::Absent,
        };
        let wants_it = PairFacts {
            wanted: true,
            ..higher
        };
        for (facts, plan) in [
            (higher, SessionPlan::Leave(Leave::WaitsForTheOffer)),
            (
                wants_it,
                SessionPlan::Offer {
                    offer: Offer::Lane,
                    demote: false,
                    nudge: false,
                },
            ),
            (
                PairFacts {
                    gate: Gate::Pinned,
                    ..wants_it
                },
                SessionPlan::Leave(Leave::Pinned),
            ),
            (
                PairFacts {
                    gate: Gate::HeldBack,
                    ..wants_it
                },
                SessionPlan::Leave(Leave::HeldBack),
            ),
        ] {
            assert_eq!(session_plan(facts), plan, "{facts:?}");
        }
    }
}
