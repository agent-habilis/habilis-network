//! Negotiating one `WebRTC` session with a peer.

use super::offer::Origin;
use super::session_policy::{self, Gate, Leave, PairFacts, Role, Session, SessionPlan};
use super::{nudge_acceptor, offer, retry};
use crate::daemon::handler_ctx::HandlerCtx;
use crate::transport::admission::RoundEpoch;

use iroh::{EndpointAddr, EndpointId};

use crate::transport::LOG_TARGET;
use crate::transport::ceiling::DialReason;

use crate::daemon::state;
use crate::daemon::state::DirectState;
use crate::util::clock;

use n0_future::task;

/// What this node reads of the pair with the peer at `address` now. `None` with no transport registered: the
/// beacon, or a multihop peer.
pub(crate) fn facts_of(
    state: &state::EventLoopState,
    context: &HandlerCtx<'_>,
    address: &EndpointAddr,
) -> Option<PairFacts> {
    let handle = state.webrtc.as_ref()?;
    let peer = address.id;
    // The facts are read here, and the plan is the whole decision of the gates that read no shared
    // state: a pinned peer rides multihop and nothing else; a cold pair stays where it is until the next
    // send; a pair where both ends run UDP races the punch (the data channel gives 6x less throughput at
    // 36x the latency, docs/architecture.md section 11), so it is worth a JSEP round only while UDP has not
    // won, and a round that finishes after it is detached (`spawn_offer_round`). **Either** end lacking IP
    // makes the lane the only direct path of the pair, so both are read: the lower id dials, and when a
    // browser is the lower id it is the browser that decides. The higher id waits to be dialled, so one
    // offer crosses per pair, unless a frame is held for the peer (see `WebRtcSignalAcceptor::accept` for
    // the offers that cross).
    let local = context.endpoint.id();
    let gate = if state.webrtc_admission.is_pinned(peer) {
        Gate::Pinned
    } else if retry::held_back(state, address) {
        Gate::HeldBack
    } else {
        Gate::Open
    };
    Some(PairFacts {
        gate,
        needs_lane: session_policy::pair_needs_lane(address, state.local_udp_transport),
        kind: state.pair_path_kind(peer),
        proven: state.direct.get(&peer) == Some(&DirectState::Direct),
        role: if local > peer {
            Role::Higher
        } else {
            Role::Lower
        },
        frame_held: state.lane_session_wanted(peer, clock::Instant::now()),
        session: if handle.has_session(&peer) {
            Session::Attached
        } else {
            Session::Absent
        },
    })
}

/// The pair with `peer` reads as the relay, so its proof of a direct path is stale.
pub(crate) fn take_proof_back(state: &mut state::EventLoopState, peer: EndpointId) {
    state.direct.insert(peer, DirectState::RelayOnly);
    tracing::info!(
        target: LOG_TARGET,
        %peer,
        detector = "admission",
        "direct path lost; racing again"
    );
}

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
    let handle = state.webrtc.clone()?;
    let facts = facts_of(state, context, &address)?;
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
        let endpoint = context.endpoint.clone();
        task::spawn(async move { nudge_acceptor::nudge_session(&endpoint, peer).await });
    }
    if demote {
        take_proof_back(state, peer);
    }
    // A record with no address holds nothing to dial. The frame that brings the address comes back here.
    if address.is_empty() {
        tracing::debug!(target: LOG_TARGET, %peer, "no address yet; no offer");
        return None;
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

    let now = clock::Instant::now();
    let demanded = state.lane_session_demanded(peer, now);
    let sent_lately = state.unicast_pool.used_connection(peer).is_some();
    let linked = state.linked_endpoints.contains(&peer);
    let reason = if demanded || sent_lately || linked {
        DialReason::Demand
    } else {
        DialReason::Unprompted
    };
    let round = guard.epoch();
    let admitted = offer::Admitted {
        guard,
        offer,
        origin,
        reason,
    };
    offer::spawn_offer_round(state, context, address, handle, admitted);
    Some(round)
}
