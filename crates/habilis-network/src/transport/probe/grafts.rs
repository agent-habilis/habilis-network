//! Grafting a peer once its direct path is proven.

use std::sync::Arc;

use super::candidacy::Pass;
use super::direct_outcome::DirectOutcome;
use super::graft_request::{GraftRequest, GraftTarget};
use super::{graft_request, lanes, regraft};

use iroh::EndpointId;

use crate::daemon::handler_ctx::HandlerCtx;
use crate::daemon::state::{DirectState, EventLoopState};
use crate::transport::ceiling::DialReason;
use crate::transport::payload_path::{PROBE_DEADLINE, wait_direct_in};
use crate::transport::webrtc::offer::Origin;
use crate::transport::webrtc::session_policy::PassWant;
use crate::transport::{RoundEpoch, webrtc};
use crate::util::clock::Instant;

use crate::transport;
use iroh_gossip as api;
use n0_future::task;
/// Pure: may a peer be grafted, from what is known right now? A `WebRTC`
/// pair needs its session attached; an IP pair needs a proven direct path.
pub(crate) fn may_graft(known_direct: bool, has_session: bool, needs_webrtc: bool) -> bool {
    if needs_webrtc {
        has_session
    } else {
        known_direct
    }
}

/// What `ensure_direct` does with a peer, from what is known of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DirectPlan {
    /// The relay may carry payload: graft, and keep no record of the path.
    GraftOnRelay,
    /// The path is proven (a probe said so, or a session is attached): record it `Direct` and graft.
    GraftProven,
    /// Wait for the proof: record `Pending` for a peer with no record, and ask for a session when the pair
    /// needs the lane.
    Wait { want_session: bool },
    /// The pair needs the lane and the node has no `WebRTC` handle: nothing can move it, so it keeps no record.
    NoLane,
    /// The node is at its ceiling and probes nobody: no record, no graft.
    NoRoom,
    /// Record `Pending` and run a probe.
    Probe,
}

/// What this node holds of the `WebRTC` session of a peer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(kani, derive(kani::Arbitrary))]
pub(crate) enum LaneSession {
    /// The node has no `WebRTC` handle at all, so no session can ever be made.
    NoHandle,
    /// The node has a handle and no session of the peer is attached.
    Absent,
    /// A session of the peer is attached.
    Attached,
}

/// What `ensure_direct` reads of a peer. A struct with a name for each, so that a swap of the two bools cannot compile.
#[derive(Debug, Clone, Copy)]
pub(crate) struct PeerFacts {
    /// What the node knows of the direct path of the peer, if anything.
    pub(crate) known: Option<DirectState>,
    /// The relay may carry payload.
    pub(crate) relay_allowed: bool,
    /// Either end of the pair lacks IP, so the lane is the only direct path.
    pub(crate) needs_webrtc: bool,
    /// What the node holds of the `WebRTC` session of the peer.
    pub(crate) session: LaneSession,
}

/// The decision of [`ensure_direct`] from the facts of a peer. `room` says whether the node has a place
/// for a probe, and is read only when the plan reaches that question.
pub(crate) fn direct_plan(facts: PeerFacts, room: impl FnOnce() -> bool) -> DirectPlan {
    let PeerFacts {
        known,
        relay_allowed,
        needs_webrtc,
        session,
    } = facts;
    if relay_allowed {
        return DirectPlan::GraftOnRelay;
    }
    if may_graft(
        known == Some(DirectState::Direct),
        session == LaneSession::Attached,
        needs_webrtc,
    ) {
        return DirectPlan::GraftProven;
    }
    if needs_webrtc && session == LaneSession::NoHandle {
        return DirectPlan::NoLane;
    }
    if needs_webrtc || known == Some(DirectState::Pending) {
        return DirectPlan::Wait {
            want_session: needs_webrtc,
        };
    }
    if room() {
        DirectPlan::Probe
    } else {
        DirectPlan::NoRoom
    }
}

/// What [`ensure_direct`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Ensured {
    /// The peer may be grafted now.
    Graft,
    /// A probe or a `WebRTC` round runs: the loop grafts on what follows it. Carries the epoch of
    /// the round that this call admitted, if it admitted one.
    Dialing(Option<RoundEpoch>),
    /// Nothing was dialled. The alive tick may try later.
    Nothing,
}

/// Get `peer` ready for its graft. Anything but [`Ensured::Graft`] means that it may not be grafted
/// now; the loop grafts on the [`DirectOutcome`] that follows, or the alive tick retries.
pub(crate) fn ensure_direct(
    state: &mut EventLoopState,
    context: &HandlerCtx<'_>,
    peer: EndpointId,
    peer_addr: &iroh::EndpointAddr,
) -> Ensured {
    ensure_direct_from(state, context, peer, peer_addr, Origin::Member)
}

/// [`ensure_direct`] for a `peer` that `origin` asks for: a round that it starts keeps the origin.
pub(crate) fn ensure_direct_from(
    state: &mut EventLoopState,
    context: &HandlerCtx<'_>,
    peer: EndpointId,
    peer_addr: &iroh::EndpointAddr,
    origin: Origin,
) -> Ensured {
    let relay_allowed = state.relay_transport.relay_allowed();
    let needs_webrtc = webrtc::lane_needs::needs_webrtc_lane(peer_addr)
        || webrtc::lane_needs::local_needs_webrtc_lane(state.local_udp_transport);
    let session = match &state.webrtc {
        None => LaneSession::NoHandle,
        Some(handle) if handle.has_session(&peer) => LaneSession::Attached,
        Some(_) => LaneSession::Absent,
    };
    // A `Pending` that waits for nothing is no record: the peer is as one that nobody asked yet.
    let recorded = state.direct.get(&peer).copied();
    let known =
        recorded.filter(|known| *known != DirectState::Pending || state.proof_is_awaited(peer));
    // At its ceiling the node probes nobody: a probe evicts nobody, and a verdict that it did not
    // run is none. The alive tick asks again when a unit is free.
    let room = || state.unicast_pool.has_room_for_unprompted_dial(peer);
    let facts = PeerFacts {
        known,
        relay_allowed,
        needs_webrtc,
        session,
    };
    match direct_plan(facts, room) {
        DirectPlan::GraftOnRelay => return Ensured::Graft,
        DirectPlan::GraftProven => {
            state.direct.insert(peer, DirectState::Direct);
            return Ensured::Graft;
        }
        DirectPlan::Wait { want_session } => {
            // A browser peer proves itself through `negotiate_session`; an IP peer's probe is already
            // running. A graft is the one proactive reason for a session (the exception of plan D4 for
            // gossip links), as a held frame is: a cold pair that nobody sends to would stay `Pending`
            // for ever, and no member would link to another.
            state.direct.entry(peer).or_insert(DirectState::Pending);
            if want_session {
                state.want_lane_session_for(peer, DialReason::Unprompted, Instant::now());
                let admitted = webrtc::negotiate_session::negotiate_session_from(
                    state,
                    context,
                    peer,
                    peer_addr.clone(),
                    origin,
                );
                // A round can be refused: at the cap, cooling off, or a round that holds the pair
                // already, such as the offer of the peer. A session that attached in the meantime
                // refuses it too, and its attach grafts.
                let attached = state
                    .webrtc
                    .as_ref()
                    .is_some_and(|handle| handle.has_session(&peer));
                return if admitted.is_some() || attached {
                    Ensured::Dialing(admitted)
                } else {
                    Ensured::Nothing
                };
            }
            return Ensured::Dialing(None);
        }
        DirectPlan::NoLane => {
            tracing::debug!(
                target: transport::LOG_TARGET,
                %peer,
                "a pair that needs the lane has no WebRTC handle to serve it: left alone"
            );
            return Ensured::Nothing;
        }
        DirectPlan::NoRoom => {
            tracing::debug!(
                target: transport::LOG_TARGET,
                local = %context.endpoint.id().fmt_short(),
                %peer,
                holders = %state.unicast_pool.unit_holders(),
                "no probe at the ceiling"
            );
            return Ensured::Nothing;
        }
        DirectPlan::Probe => {}
    }
    state.direct.insert(peer, DirectState::Pending);
    let running = Arc::new(()); // The probe and then its verdict own it: the state sees when both are gone.
    state
        .direct_probes
        .retain(|_, probe| probe.strong_count() > 0);
    state.direct_probes.insert(peer, Arc::downgrade(&running));
    let pool = state.unicast_pool.clone();
    let tx = state.direct_proven.clone();
    task::spawn(async move {
        let direct = match pool.probe_connection(peer).await {
            Ok(connection) => wait_direct_in(&connection, PROBE_DEADLINE, &pool.gate()).await,
            Err(error) => {
                tracing::debug!(target: transport::LOG_TARGET, %peer, %error, "direct-path probe could not connect");
                false
            }
        };
        // The graft that follows a proven path forms its link inside the probe
        // hold, and the probe's own connection goes after it unless a send took it.
        pool.probe_done(peer).await;
        let _ = tx.send(DirectOutcome {
            peer,
            direct,
            answered: false,
            running: Some(running),
            round: None,
        });
    });
    Ensured::Dialing(None)
}

/// Apply a probe's verdict: a proven peer is grafted, an unproven one is
/// recorded `RelayOnly` for the alive tick to retry, unless it proved itself
/// another way while the probe ran.
pub(crate) async fn on_outcome(
    outcome: DirectOutcome,
    state: &mut EventLoopState,
    context: &HandlerCtx<'_>,
) {
    if outcome.of_a_probe_that_is_gone(state)
        || outcome.of_a_round_that_is_gone(state)
        || !outcome.applies(state, Instant::now())
    {
        return;
    }
    let DirectOutcome { peer, direct, .. } = outcome;
    if direct {
        // The probe is new information: a refusal of the peer before it no longer holds.
        state.note_path_proven(peer);
        graft_proven(state, context, peer).await;
    } else if state.demote_unproven(peer) {
        // No path to wait for: a `Join` of this peer waits no longer.
        state.later_rungs.join_wanted.remove(&peer);
        state.door_links.take_join(peer);
        tracing::info!(target: transport::LOG_TARGET, %peer, "no direct path within the probe deadline; peer stays relay-only");
    } else {
        tracing::debug!(target: transport::LOG_TARGET, %peer, "late probe verdict ignored; the peer is no longer pending");
    }
}

/// Ask gossip for the link to `peer`, in the way [`graft_request()`] says.
pub(crate) async fn request_graft(
    state: &mut EventLoopState,
    context: &HandlerCtx<'_>,
    peer: EndpointId,
    paced: bool,
) -> Result<(), api::Error> {
    let request = graft_request(
        state,
        GraftTarget {
            peer,
            rendezvous: context.rendezvous_id,
        },
        context.max_connections,
        Instant::now(),
        paced,
    );
    tracing::debug!(
        target: transport::LOG_TARGET,
        local = %context.endpoint.id().fmt_short(),
        %peer,
        ?request,
        paced,
        "graft request"
    );
    match request {
        GraftRequest::Join => context.sender.join_peers(vec![peer]).await,
        GraftRequest::Neighbor => context.sender.neighbor_peers(vec![peer]).await,
        GraftRequest::Skip => Ok(()),
    }
}

/// Record `peer` as `Direct`, graft it if it is not linked already and there
/// is room, and flush any frame parked for it. The path is known when this runs: a probe
/// that proves it calls `EventLoopState::note_path_proven` first (`on_outcome`), which also drops
/// the refusal of the peer. The other callers (the fill tick, the retry, the regraft) have no new
/// proof, so the refusal stays.
pub(crate) async fn graft_proven(
    state: &mut EventLoopState,
    context: &HandlerCtx<'_>,
    peer: EndpointId,
) {
    state.note_path_known(peer);
    // A session to the rendezvous that attached after this node let go of it
    // must not graft it again: every graft of the rendezvous waits for
    // `rendezvous_wanted`.
    if peer == context.rendezvous_id && !state.rendezvous_wanted() {
        return;
    }
    // The rendezvous is asked for at the cap too: a member at its cap may return to it and hold it,
    // and the link takes no unit (see `Ceiling::set_rendezvous`). Without it, once every member
    // let go of the rendezvous, nobody could return and a late joiner saw an empty mesh.
    // A `Join` that waited for its path goes out at the cap too: a member with a full view accepts
    // a `Join`, and without it the two groups stay apart.
    let room = state.linked_endpoints.len() < context.max_connections
        || state.later_rungs.join_wanted.contains(&peer)
        || state.door_links.join_waits(peer);
    if !state.linked_endpoints.contains(&peer) && (peer == context.rendezvous_id || room) {
        state.note_relink(peer, Instant::now());
        if let Err(error) = request_graft(state, context, peer, true).await {
            tracing::warn!(target: transport::LOG_TARGET, %peer, %error, "graft request failed");
        }
    }
}

/// The alive-tick retry: every known peer that is neither linked nor mid-probe
/// gets another `ensure_direct`, subject to the relink cooldown. While the relay
/// may carry payload there is no probe to hold a graft, so the tick fills the
/// active view instead, one member per tick (see `fill_active_view`): a low
/// priority request, which a full member refuses, or a `Join` where `graft_request` says so. The
/// rendezvous is skipped: it accepts no unicast, so it cannot be probed; its
/// link is gated on the beacon's side.
///
/// With `distrust_links` (the re-bridge after a resume or starvation) every
/// link and proven path is stale by definition, so linked peers are retried
/// too and their `Direct` verdicts are forgotten first, or `ensure_direct`
/// would trust the pre-sleep answer.
pub(crate) async fn retry_direct(
    state: &mut EventLoopState,
    context: &HandlerCtx<'_>,
    distrust_links: bool,
) {
    // Every alive tick, so that the clock of a starved node does not outlive its cause.
    let now = Instant::now();
    state.note_link_count(context.max_connections, now);
    state.settle_graft_backoff(now);
    if state.relay_transport.relay_allowed() {
        regraft::fill_active_view(state, context).await;
        return;
    }
    // The lane offers are paced: a browser pays an ICE gathering budget per round. The members
    // left out are not touched, so that no `Pending` mark hides them from the next pass.
    if state.linked_endpoints.is_empty() {
        tracing::debug!(
            target: transport::LOG_TARGET,
            local = %context.endpoint.id().fmt_short(),
            members = %regraft::candidate_reasons(
                state,
                context.rendezvous_id,
                now,
                Pass::Retry { distrust_links },
            ),
            "retry with no link"
        );
    }
    let (lane, rest): (Vec<_>, Vec<_>) = regraft::retry_candidates(
        state,
        context.rendezvous_id,
        context.max_connections,
        distrust_links,
    )
    .into_iter()
    .partition(|address| lanes::is_lane_offer(state, address));
    for address in rest {
        lanes::retry_one(state, context, address, distrust_links).await;
    }
    for address in lanes::plan_lane_offers(state, context, lane, PassWant::Marked) {
        lanes::retry_one(state, context, address, distrust_links).await;
    }
}

#[cfg(kani)]
mod proofs;

#[cfg(test)]
mod tests {
    use super::{DirectPlan, LaneSession, PeerFacts, direct_plan};

    #[test]
    fn a_lane_pair_with_no_webrtc_handle_is_not_made_to_wait_for_a_session_that_cannot_come() {
        let facts = PeerFacts {
            known: None,
            relay_allowed: false,
            needs_webrtc: true,
            session: LaneSession::NoHandle,
        };
        let plan = direct_plan(facts, || true);

        assert_eq!(
            plan,
            DirectPlan::NoLane,
            "no handle moves a Pending pair, so it must not be marked"
        );
    }
}
