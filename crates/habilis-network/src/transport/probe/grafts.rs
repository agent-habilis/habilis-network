//! Grafting a peer once its direct path is proven.

use super::candidacy::Pass;
use super::direct_outcome::{DirectOutcome, PathNews, ProbeReport};
use super::graft_request::{GraftRequest, GraftTarget};
use super::{graft_request, lanes, regraft};

use iroh::EndpointId;

use crate::daemon::handler_ctx::HandlerCtx;
use crate::daemon::state::{DirectState, EventLoopState};
use crate::transport::payload_path::{PROBE_DEADLINE, wait_direct_in};
use crate::transport::webrtc::offer::Origin;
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
    /// Wait for the proof, and ask for a session when the pair needs the lane.
    Wait { want_session: bool },
    /// The pair needs the lane and the node has no `WebRTC` handle: nothing can move it, so it keeps no record.
    NoLane,
    /// Record `Pending` and run a probe, if the node has a place for one. With no place: no record, no graft.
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

/// The decision of [`ensure_direct`] from the facts of a peer.
pub(crate) fn direct_plan(facts: PeerFacts) -> DirectPlan {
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
    if needs_webrtc || matches!(known, Some(DirectState::Pending(_))) {
        return DirectPlan::Wait {
            want_session: needs_webrtc,
        };
    }
    DirectPlan::Probe
}

/// What the state holds of `peer`, for [`direct_plan`].
fn peer_facts(
    state: &EventLoopState,
    peer: EndpointId,
    peer_addr: &iroh::EndpointAddr,
) -> PeerFacts {
    let needs_webrtc =
        webrtc::session_policy::pair_needs_lane(peer_addr, state.local_udp_transport);
    let session = match &state.webrtc {
        None => LaneSession::NoHandle,
        Some(handle) if handle.has_session(&peer) => LaneSession::Attached,
        Some(_) => LaneSession::Absent,
    };
    PeerFacts {
        known: state.direct.get(&peer).copied(),
        relay_allowed: state.relay_transport.relay_allowed(),
        needs_webrtc,
        session,
    }
}

/// Whether [`ensure_direct`] would start a probe of `peer` now.
pub(crate) fn would_probe(
    state: &EventLoopState,
    peer: EndpointId,
    peer_addr: &iroh::EndpointAddr,
) -> bool {
    direct_plan(peer_facts(state, peer, peer_addr)) == DirectPlan::Probe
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
    match direct_plan(peer_facts(state, peer, peer_addr)) {
        DirectPlan::GraftOnRelay => return Ensured::Graft,
        DirectPlan::GraftProven => {
            state.direct.insert(peer, DirectState::Direct);
            return Ensured::Graft;
        }
        DirectPlan::Wait { want_session } => {
            // A browser peer proves itself through `negotiate_session`; an IP peer's probe is already
            // running. A graft is the one proactive reason for a session (the exception of plan D4 for
            // gossip links), as a held frame is: a cold pair that nobody sends to would stay without a
            // session for ever, and no member would link to another. The pair gets no `Pending` mark: a
            // round that fails sends no verdict, so nothing would end it, and it would hide the member
            // from the passes that offer again.
            if want_session {
                // With no place the node offers to nobody, as it probes nobody below. Only a member that a frame waits
                // for gets its offer then, and the graft does not renew that want.
                let now = Instant::now();
                if state.webrtc_admission.session_fits_without_eviction(peer) {
                    state.want_unprompted_lane_session(peer, now);
                } else if !state.lane_session_wanted(peer, now) {
                    tracing::debug!(
                        target: transport::LOG_TARGET,
                        local = %context.endpoint.id().fmt_short(),
                        %peer,
                        holders = %state.webrtc_admission.holders(),
                        "no place for a session"
                    );
                    return Ensured::Nothing;
                }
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
        DirectPlan::Probe => {}
    }
    // With no place the node probes nobody: a probe evicts nobody, and a verdict that it did not
    // run is none. The alive tick asks again when a unit is free.
    let Some(place) = state.unicast_pool.probe_place(peer) else {
        tracing::debug!(
            target: transport::LOG_TARGET,
            local = %context.endpoint.id().fmt_short(),
            %peer,
            holders = %state.unicast_pool.unit_holders(),
            "no place for a probe"
        );
        return Ensured::Nothing;
    };
    let probe = state.start_probe(peer);
    let report = ProbeReport::new(peer, probe, state.direct_proven.clone());
    let pool = state.unicast_pool.clone();
    task::spawn(async move {
        let direct = match pool.probe_from(place).await {
            Ok(connection) => wait_direct_in(&connection, PROBE_DEADLINE, &pool.gate()).await,
            Err(error) => {
                tracing::debug!(target: transport::LOG_TARGET, %peer, %error, "direct-path probe could not connect");
                false
            }
        };
        // The graft that follows a proven path forms its link inside the probe
        // hold, and the probe's own connection goes after it unless a send took it.
        pool.probe_done(peer).await;
        report.end(direct);
    });
    Ensured::Dialing(None)
}

/// Apply news of a direct path: a proven peer is grafted, and a peer whose probe saw no direct path is
/// recorded `RelayOnly` for the alive tick to retry.
pub(crate) async fn on_outcome(
    outcome: DirectOutcome,
    state: &mut EventLoopState,
    context: &HandlerCtx<'_>,
) {
    let DirectOutcome { peer, news } = outcome;
    if !outcome.applies(state, Instant::now()) {
        tracing::debug!(target: transport::LOG_TARGET, %peer, ?news, "path news ignored");
        return;
    }
    if let PathNews::ProbeEnded { direct: false, .. } = news {
        state.direct.insert(peer, DirectState::RelayOnly);
        // No path to wait for: a `Join` of this peer waits no longer.
        state.later_rungs.join_wanted.remove(&peer);
        state.door_links.take_join(peer);
        tracing::info!(target: transport::LOG_TARGET, %peer, "no direct path within the probe deadline; peer stays relay-only");
        return;
    }
    // The news is new information: a refusal of the peer before it no longer holds.
    state.note_path_proven(peer);
    graft_proven(state, context, peer).await;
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
    // left out are not touched: the next pass picks them.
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
    let (lane, others): (Vec<_>, Vec<_>) = regraft::retry_candidates(
        state,
        context.rendezvous_id,
        context.max_connections,
        distrust_links,
    )
    .into_iter()
    .partition(|address| lanes::is_lane_offer(state, address));
    for address in lanes::order_retries(state, others) {
        lanes::retry_one(state, context, address, distrust_links).await;
    }
    for address in lanes::plan_lane_offers(&state.webrtc_admission, lane) {
        lanes::retry_one(state, context, address, distrust_links).await;
    }
}

#[cfg(kani)]
mod proofs;

#[cfg(test)]
mod tests {
    #[cfg(feature = "host")]
    use super::DirectOutcome;
    use super::{DirectPlan, LaneSession, PeerFacts, direct_plan};
    #[cfg(feature = "host")]
    use crate::daemon::state::DirectState;
    #[cfg(feature = "host")]
    use crate::testing;
    #[cfg(feature = "host")]
    use crate::transport::SignalAdmission;
    #[cfg(feature = "host")]
    use iroh::{EndpointAddr, EndpointId};
    #[cfg(feature = "host")]
    use std::time::Duration;
    #[cfg(feature = "host")]
    use tokio::{sync::mpsc, time};

    #[test]
    fn a_lane_pair_with_no_webrtc_handle_is_not_made_to_wait_for_a_session_that_cannot_come() {
        let facts = PeerFacts {
            known: None,
            relay_allowed: false,
            needs_webrtc: true,
            session: LaneSession::NoHandle,
        };
        let plan = direct_plan(facts);

        assert_eq!(
            plan,
            DirectPlan::NoLane,
            "no handle moves a Pending pair, so it must not be marked"
        );
    }

    /// **A probe that did not dial gives no verdict, and each member gets its probe.** A pass marked every member and
    /// started a task for each, then the ceiling refused the dials above its free units, and each refused probe
    /// marked its member `RelayOnly`. The next pass went in the order of the ids again, so members that are gone took
    /// every unit in each pass.
    #[cfg(feature = "host")]
    #[test]
    fn members_that_are_gone_do_not_keep_the_units_from_the_others() {
        for outage in [false, true] {
            ::habilis_network_test_tracing::run(
                ::habilis_network_test_tracing::init(),
                probe_members_that_are_gone(outage),
            );
        }
    }

    /// **A probe after an outage measures the network of now.** A dial of before the outage says nothing of it: the
    /// probe that joined such a dial took its failure, and the probe that came after it met its cooldown. The member
    /// then read `RelayOnly`, though no dial had tried it.
    #[cfg(feature = "host")]
    #[test]
    fn a_probe_after_an_outage_makes_its_own_dial() {
        for before in [DialBefore::Runs, DialBefore::Failed] {
            ::habilis_network_test_tracing::run(
                ::habilis_network_test_tracing::init(),
                probe_after_an_outage(before),
            );
        }
    }

    /// Where the dial of the first probe is when the outage is found.
    #[cfg(feature = "host")]
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum DialBefore {
        Runs,
        Failed,
    }

    /// The next report of a probe. A probe ends in 18 s at the latest: 3 s for its dial and 15 s for a direct path. The
    /// limit of 1 min is time of the paused clock, which moves by itself when each task waits, so it fires only for a
    /// probe that never reports.
    #[cfg(feature = "host")]
    async fn next_report(ended: &mut mpsc::UnboundedReceiver<DirectOutcome>) -> DirectOutcome {
        time::timeout(Duration::from_mins(1), ended.recv())
            .await
            .expect("no report of a probe in 1 min")
            .expect("a probe always ends")
    }

    #[cfg(feature = "host")]
    async fn probe_after_an_outage(before: DialBefore) {
        let node = testing::LaneNode::with_udp().await;
        let context = node.context();
        let (tx, mut ended) = mpsc::unbounded_channel();
        let mut state = node.state();
        state.webrtc = None;
        state.direct_proven = tx;
        let member = testing::endpoint_id(100);
        let gone = EndpointAddr::new(member).with_ip_addr(([127, 0, 0, 1], 9).into());
        state.peer_endpoints.insert(testing::nick("member"), gone);
        state.known_endpoints.insert(member);
        time::pause();

        super::retry_direct(&mut state, &context, false).await;
        let dialed = async {
            while state.unicast_pool.dials_to(member) == 0 {
                time::sleep(Duration::from_millis(1)).await;
            }
        };
        let dialed = time::timeout(super::PROBE_DEADLINE, dialed).await;
        dialed.expect("the first probe dials the member");
        if before == DialBefore::Failed {
            let outcome = next_report(&mut ended).await;
            super::on_outcome(outcome, &mut state, &context).await;
        }
        state.note_outage();
        super::retry_direct(&mut state, &context, true).await;
        assert_eq!(
            state.direct_counts().pending,
            1,
            "{before:?}: the outage lets the member be probed again"
        );
        while state.direct_counts().pending > 0 {
            let outcome = next_report(&mut ended).await;
            super::on_outcome(outcome, &mut state, &context).await;
        }

        let dials = state.unicast_pool.dials_to(member);
        assert_eq!(
            dials, 2,
            "{before:?}: the probe after the outage read the end of the dial of before"
        );
        time::resume();
        node.stop_gossip().await;
        node.endpoint.close().await;
    }

    /// 4 passes of a node with 16 free units over 64 members that are gone. With `outage`, each member had a proof
    /// before, and the first pass is the one of the re-bridge.
    #[cfg(feature = "host")]
    async fn probe_members_that_are_gone(outage: bool) {
        const UNITS: usize = 16;
        const PASSES: usize = 4;

        let node = testing::LaneNode::with_udp().await;
        let context = node.context();
        let (tx, mut ended) = mpsc::unbounded_channel();
        let mut state = node.state();
        state.webrtc = None;
        state.direct_proven = tx;
        state.webrtc_admission = SignalAdmission::new(UNITS);
        state
            .unicast_pool
            .set_admission(state.webrtc_admission.clone());
        let members: Vec<EndpointId> = (100..164).map(testing::endpoint_id).collect();
        assert_eq!(members.len(), UNITS * PASSES, "a unit for each, in turn");
        for id in &members {
            let gone = EndpointAddr::new(*id).with_ip_addr(([127, 0, 0, 1], 9).into());
            let nickname = testing::nick(&format!("member-{}", id.fmt_short()));
            state.peer_endpoints.insert(nickname, gone);
            state.known_endpoints.insert(*id);
        }
        if outage {
            let proofs = members.iter().map(|id| (*id, DirectState::Direct));
            state.direct.extend(proofs);
            state.note_outage();
        }
        time::pause();

        for pass in 1..=PASSES {
            super::retry_direct(&mut state, &context, outage && pass == 1).await;
            let started = state.direct_counts().pending;
            assert_eq!(
                started, UNITS,
                "outage {outage}, pass {pass}: the probes that started"
            );
            for _ in 0..started {
                let outcome = next_report(&mut ended).await;
                super::on_outcome(outcome, &mut state, &context).await;
            }
            for id in &members {
                let measured = state.unicast_pool.dials_to(*id) > 0;
                let verdict = state.direct.get(id);
                assert_eq!(
                    verdict.is_some(),
                    measured,
                    "outage {outage}, pass {pass}: {verdict:?}"
                );
            }
        }
        for id in &members {
            let dials = state.unicast_pool.dials_to(*id);
            assert_eq!(dials, 1, "one probe for each member in {PASSES} passes");
        }
        time::resume();
        node.stop_gossip().await;
        node.endpoint.close().await;
    }
}
