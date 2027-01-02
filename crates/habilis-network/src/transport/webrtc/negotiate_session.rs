//! Negotiating one `WebRTC` session with a peer.

use super::offer::{Origin, Place};
use super::session_policy::{self, Gate, Leave, MemberLink, PassWant, Role, Session, SessionPlan};
use super::{nudge_acceptor, offer, retry};
use crate::daemon::handler_ctx::HandlerCtx;
use crate::transport::admission::RoundEpoch;

use iroh::{EndpointAddr, EndpointId};

use crate::transport::LOG_TARGET;
use crate::transport::ceiling::DialReason;

use crate::daemon::state;
use crate::daemon::state::{DirectState, LaneAsker};
use crate::util::clock;

/// Offer a session to `peer`, if the pair needs one and nothing holds it back. Returns the epoch of
/// the round that this call admitted, or `None` if it admitted none.
pub(crate) fn negotiate_session(
    state: &mut state::EventLoopState,
    context: &HandlerCtx<'_>,
    peer: EndpointId,
    address: EndpointAddr,
) -> Option<RoundEpoch> {
    negotiate_session_from(state, context, peer, address, Origin::Member)
}

/// [`negotiate_session`] for a round that `origin` asks for.
pub(crate) fn negotiate_session_from(
    state: &mut state::EventLoopState,
    context: &HandlerCtx<'_>,
    peer: EndpointId,
    address: EndpointAddr,
    origin: Origin,
) -> Option<RoundEpoch> {
    let Some(handle) = state.webrtc.clone() else {
        // No transport registered: the beacon, or a multihop peer.
        return None;
    };
    // The facts are read once, and the plan is the whole decision of the gates that read no shared
    // state: a pinned peer rides multihop and nothing else; a cold pair stays where it is until the next
    // send; a pair where both ends run UDP races the punch (the data channel gives 6x less throughput at
    // 36x the latency, docs/architecture.md section 11), so it is worth a JSEP round only while UDP has not
    // won, and a round that finishes after it is detached (`spawn_offer_round`). **Either** end lacking UDP
    // makes the lane the only direct path of the pair, so both are read: the lower id dials, and when a
    // browser is the lower id it is the browser that decides. The higher id waits to be dialled, so one
    // offer crosses per pair, unless this node wants the session or has no link to a member (see `WebRtcSignalAcceptor::accept` for
    // the offers that cross).
    let facts = pair_facts(state, context.endpoint.id(), &address, PassWant::Unmarked);
    let (offer, demote, nudge) = match session_policy::session_plan(facts) {
        SessionPlan::Leave(Leave::Pinned) => {
            tracing::debug!(target: LOG_TARGET, %peer, "pinned to multihop; no session");
            return None;
        }
        SessionPlan::Leave(Leave::HeldBack) => {
            tracing::debug!(target: LOG_TARGET, %peer, "no send yet; leaving this pair alone");
            return None;
        }
        SessionPlan::Leave(Leave::ProvenDirect) => {
            tracing::debug!(
                target: LOG_TARGET,
                %peer,
                kind = ?facts.kind,
                "pair proven direct; leaving it on iroh's own transports"
            );
            return None;
        }
        SessionPlan::Leave(Leave::WaitsForTheOffer) => return None,
        SessionPlan::LeaveUnderUdp => {
            if !session_policy::detach_session_under_udp(state, peer, facts.needs_lane) {
                tracing::debug!(
                    target: LOG_TARGET,
                    %peer,
                    "udp already selected; leaving this pair on iroh's own transports"
                );
            }
            return None;
        }
        SessionPlan::Offer {
            offer,
            demote,
            nudge,
        } => (offer, demote, nudge),
    };
    // A pair that reads as the relay is not direct, whatever the proof says: take the proof back, so that
    // a frame is parked for the session and not refused on the relay. Not while a session is attached: a
    // session carries the pair whatever one connection reads (a connection opened before the attach reads
    // the relay until a path event moves it), so the connection that reads as relay is nudged onto the
    // session, and the proof stands.
    if nudge {
        state
            .nudges
            .nudge(context.endpoint, nudge_acceptor::session_address(peer));
    }
    if demote {
        state.direct.insert(peer, DirectState::RelayOnly);
        tracing::info!(
            target: LOG_TARGET,
            %peer,
            detector = "admission",
            "direct path lost; racing again"
        );
    }
    // Every other gate — already have a session, already negotiating, at the
    // cap, cooling off after a refusal — is one synchronous decision under one
    // lock. That is what lets in-flight rounds count against the cap: this
    // function is called in a tight loop by `retry_sessions` with nothing
    // awaited between calls, so a check that read only `session_count()` saw
    // the same zero twenty times and spawned twenty dials.
    let guard = match state.webrtc_admission.try_admit_offer(peer, &handle) {
        Ok(guard) => guard,
        Err(reason) => {
            tracing::debug!(target: LOG_TARGET, %peer, ?reason, "not negotiating");
            return None;
        }
    };

    let round = guard.epoch();
    let place = match origin {
        Origin::Door => Place::Door,
        Origin::Member => Place::Member(offer_reason(state, peer)),
    };
    let admitted = offer::Admitted {
        guard,
        offer,
        place,
    };
    offer::spawn_offer_round(state, context, address, handle, admitted);
    Some(round)
}

/// What the plan of a session with the peer of `address` reads. `want` says if the caller marks a want before it offers.
fn pair_facts(
    state: &state::EventLoopState,
    local: EndpointId,
    address: &EndpointAddr,
    want: PassWant,
) -> session_policy::PairFacts {
    let peer = address.id;
    let needs_lane = session_policy::pair_needs_lane(address, state.local_udp_transport);
    let kind = state.pair_path_kind(peer);
    let gate = if state.webrtc_admission.is_pinned(peer) {
        Gate::Pinned
    } else if retry::held_back_with(state, address, want) {
        Gate::HeldBack
    } else {
        Gate::Open
    };
    let member_link = if state.has_member_link() {
        MemberLink::Up
    } else {
        MemberLink::Absent
    };
    let sessions = state.webrtc.as_ref();
    let has_session = sessions.is_some_and(|handle| handle.has_session(&peer));
    session_policy::PairFacts {
        gate,
        needs_lane,
        kind,
        proven: state.direct.get(&peer) == Some(&DirectState::Direct),
        role: if local > peer {
            Role::Higher
        } else {
            Role::Lower
        },
        wanted: want == PassWant::Marked || state.lane_session_wanted(peer, clock::Instant::now()),
        member_link,
        session: if has_session {
            Session::Attached
        } else {
            Session::Absent
        },
    }
}

/// Whether [`negotiate_session`] starts a round with the member of `address` now, after the pass did what `want`
/// says. A pass asks it before it gives a place away. The plan of the round answers, so a new gate of the plan holds
/// here too. The 2 waits and the round of the admission are read beside it, and the admission reads them again.
pub(crate) fn offers_now(
    state: &state::EventLoopState,
    local: EndpointId,
    address: &EndpointAddr,
    want: PassWant,
) -> bool {
    let plan = session_policy::session_plan(pair_facts(state, local, address, want));
    let admission = &state.webrtc_admission;
    matches!(plan, SessionPlan::Offer { .. })
        && !admission.holds_round(address.id)
        && !admission.offer_waits(&address.id)
}

/// Whether the session of an offer to `peer` may evict at the ceiling: a send asked for it or uses a
/// connection of the peer, or the peer is a gossip neighbor. An answer to the peer is no such send.
pub(crate) fn offer_reason(state: &state::EventLoopState, peer: EndpointId) -> DialReason {
    let asked: bool = state.lane_asker(peer, clock::Instant::now()) == Some(LaneAsker::Send)
        || state.unicast_pool.used_connection(peer).is_some()
        || state.linked_endpoints.contains(&peer);
    if asked {
        DialReason::Demand
    } else {
        DialReason::Unprompted
    }
}
