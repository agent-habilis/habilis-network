//! Beacon **policy**: who co-hosts the rendezvous, when they claim it, and how
//! a rival claim is re-checked.
//!
//! The mechanism lives in `crate::beacon`; this is the decision layer above it.
//! Split out of `event_loop` because it was the single hardest thing to hold in
//! mind while reading that file — nine functions spread across four claim
//! sites, interleaved with the tick arms they have nothing to do with.

#[cfg(all(feature = "iroh-test-utils", not(target_arch = "wasm32")))]
use crate::daemon::state::TestHold;
use crate::daemon::state::{DirectState, HealAnchor, HolderNews, RendezvousFlag};
use tokio::sync::oneshot;

use std::mem;
use std::time::Duration;

use iroh::{EndpointAddr, EndpointId, RelayUrl};

use super::claim_gate::{ClaimGate, Probe, Reading};
use super::config::CoHostPolicy;
use super::handler_ctx::HandlerCtx;
use super::state::EventLoopState;
use super::takeover::Refusal;
use crate::beacon;
use crate::gossip::event::NodeEvent;
use crate::util::clock::Instant;
use crate::util::jitter::Spread;

use crate::gossip::heal;
use crate::lookup;
use crate::transport::{probe, webrtc};
use crate::util::tuning;
/// Close the co-hosted rendezvous endpoint before this loop's stack unwinds.
///
/// The `Rendezvous` is a loop local, and letting it merely *drop* aborts its
/// tasks while leaving the endpoint open — iroh then logs `Endpoint dropped
/// without calling Endpoint::close. Aborting ungracefully.` and tears the
/// socket down without the QUIC close. Every co-hosting member hits this on
/// every departure, which in a public mesh is every member.
///
/// A graceful close is not just quieter: it is the same courtesy
/// [`beacon::Rendezvous::shed`] pays mid-run, so peers holding a link to our
/// beacon see an immediate `NeighborDown` rather than waiting out the QUIC
/// idle timeout on a corpse.
///
/// Not in `shutdown()` — the loop owns the `Rendezvous`. The CLI's `exit_on_quit` path
/// `process::exit`s only after the loop has run this, so the peers of the beacon see it close
/// at once.
///
/// An outstanding probe-before-claim goes the same way, and for the same
/// reason: its throwaway endpoint is just as capable of reaching `Drop` open.
/// So does the startup rung probe, which walks the relay list on endpoints
/// of its own, and so do the rung probes that are still out: each closes a
/// prober endpoint of its own, which a departure would drop open. The
/// endpoints of the node close with them. All of these close
/// concurrently, so the whole release costs one close budget, and 2 when the router of the node
/// does not end (see `OwnedEndpoints::close_within`). `NODE_LEAVE` adds the 2 steps of
/// `Loop::finish` that follow it.
pub(super) async fn release_rendezvous(
    rendezvous: &mut Option<beacon::Rendezvous>,
    probe: &mut Option<beacon::RivalProbe>,
    pending_bind: &mut Option<beacon::RendezvousBind>,
    holder_prober: &mut beacon::HolderProber,
    rung_probe: &mut Option<lookup::StoppableTask>,
    rungs: &mut beacon::RungWatch,
    owned: super::shutdown::OwnedEndpoints,
) {
    let (rendezvous, probe, pending_bind, rung_probe) = (
        rendezvous.take(),
        probe.take(),
        pending_bind.take(),
        rung_probe.take(),
    );
    tokio::join!(
        async {
            if let Some(rung_probe) = rung_probe {
                rung_probe.stop_and_wait().await;
            }
        },
        async {
            if let Some(rendezvous) = rendezvous {
                rendezvous.shed_and_wait().await;
            }
        },
        async {
            if let Some(pending_bind) = pending_bind {
                pending_bind.abort_and_close().await;
            }
        },
        async {
            if let Some(probe) = probe {
                probe.abort_and_close().await;
            }
            holder_prober.close().await;
        },
        rungs.finish(),
        owned.close(),
    );
}
/// Whether a co-hosting member probes the rendezvous before claiming it —
/// the single source of truth for the `ask_first` argument passed to
/// `beacon::ensure` from every claim site (startup, heal tick, reclaim
/// window). Only `Eager` (the mesh origin) skips the probe: a brand-new
/// mesh has no peers to self-collide with. Every other policy probes, so
/// it never binds a duplicate of a rendezvous a peer already serves — the
/// directory advertiser's shared `rendezvous_id` (`EagerProbed`) or a
/// survivor mid-failover (`Deferred`). Exhaustive on purpose: a new variant
/// must make this decision explicitly rather than defaulting to "probe".
pub(super) fn probes_before_claim(cohost: CoHostPolicy) -> bool {
    match cohost {
        CoHostPolicy::Eager => false,
        CoHostPolicy::EagerProbed | CoHostPolicy::Deferred | CoHostPolicy::Never => true,
    }
}
/// Whether this member claims the rendezvous **at startup** (t=0) rather
/// than deferring to the heal gate ([`may_cohost`]) or never co-hosting.
/// The eager policies claim immediately so a beacon exists before any
/// joiner/discoverer subscribes; whether that claim probes first is the
/// orthogonal [`probes_before_claim`] axis.
pub(super) fn claims_at_startup(cohost: CoHostPolicy) -> bool {
    match cohost {
        CoHostPolicy::Eager | CoHostPolicy::EagerProbed => true,
        CoHostPolicy::Deferred | CoHostPolicy::Never => false,
    }
}
/// May this member co-host the rendezvous yet? See [`CoHostPolicy`].
/// `Never` never co-hosts (a pure consumer); `Eager`/`EagerProbed` always
/// may; a `Deferred` member only once `meshed`, or after
/// `cohost_grace` for an empty mesh (then probe-gated in
/// `beacon::ensure`). Pure + cheap; never blocks `ready`.
pub(super) fn may_cohost(cohost: CoHostPolicy, meshed: bool, wait: StartupWait) -> bool {
    match cohost {
        CoHostPolicy::Never => false,
        CoHostPolicy::Eager | CoHostPolicy::EagerProbed => true,
        CoHostPolicy::Deferred => meshed || wait.since_start >= wait.grace,
    }
}

/// How long the event loop has run, and how long a joiner waits for peers before it co-hosts on an empty mesh.
/// A struct with a name for each, so that a swap of the two cannot compile.
#[derive(Debug, Clone, Copy)]
pub(super) struct StartupWait {
    /// The time since the event loop started.
    pub(super) since_start: Duration,
    /// The grace of an empty mesh.
    pub(super) grace: Duration,
}

impl StartupWait {
    /// The wait of an event loop that started at `started`, read now.
    pub(super) fn of(started: Instant) -> Self {
        Self {
            since_start: started.elapsed(),
            grace: tuning::cohost_grace(),
        }
    }
}
/// Does this member read the busy rungs of a private ladder by itself? A member that is not meshed
/// and may not co-host yet has no walk that acts on a probe report, and its book offers only the
/// rungs that were read as ours: the read finds the rung of the beacon. It holds for every policy
/// that may not co-host, a `discover` session (`Never`) included: the session dials the beacon and
/// has no other way to learn its rung.
pub(super) fn reads_ladder_while_unmeshed(facts: LadderFacts) -> bool {
    let walk_acts = may_cohost(facts.cohost, facts.meshed, facts.wait) && facts.reclaim_open;
    !facts.meshed && !facts.holds_beacon && !walk_acts && facts.ladder_len > 0
}

/// What a member reads of its rendezvous ladder when it decides to read the busy rungs itself. A struct with
/// a name for each, so that a swap of the bools cannot compile.
#[derive(Debug, Clone, Copy)]
pub(super) struct LadderFacts {
    /// The policy that governs the session.
    pub(super) cohost: CoHostPolicy,
    /// The member is meshed.
    pub(super) meshed: bool,
    /// How long the loop has run.
    pub(super) wait: StartupWait,
    /// The rungs of the ladder: none on a public mesh.
    pub(super) ladder_len: usize,
    /// The member holds the beacon.
    pub(super) holds_beacon: bool,
    /// The reclaim window is open.
    pub(super) reclaim_open: bool,
}
/// The co-host decision inputs a heal/reclaim tick needs: which policy
/// governs this session, the rendezvous params to (re)claim under, and
/// (for the unmeshed-joiner grace `maybe_cohost` alone reads) when the
/// event loop started.
#[derive(Debug, Clone)]
pub(super) struct CohostArm<'params> {
    pub(super) policy: CoHostPolicy,
    pub(super) params: &'params beacon::RendezvousParams,
    pub(super) started: Instant,
}

impl CohostArm<'_> {
    /// Whether this member may serve the rendezvous now ([`may_cohost`]).
    pub(super) fn may_host(&self, state: &EventLoopState) -> bool {
        let wait = StartupWait::of(self.started);
        may_cohost(self.policy, state.overlay.is_meshed(), wait)
    }
}

/// Heal-tick co-host: stand up the beacon if this member may serve it
/// now (`may_cohost`). Claim-if-free in private; in public a non-`Eager`
/// member probes first (`beacon::ensure`) so it never registers a
/// duplicate rendezvous that would capture its own bootstrap dial.
#[cfg(test)]
pub(super) async fn maybe_cohost(
    state: &mut EventLoopState,
    context: &HandlerCtx<'_>,
    arm: &CohostArm<'_>,
    current: &mut Option<beacon::Rendezvous>,
    probe: &mut Option<beacon::RivalProbe>,
) {
    maybe_cohost_inner(state, context, arm, current, probe, None).await;
}

/// Heal-tick co-host for the live event loop: spawns public binds off-loop into `pending_bind` and
/// skips starting any new probe or bind while a bind is already in flight.
pub(super) async fn maybe_cohost_with_bind(
    state: &mut EventLoopState,
    context: &HandlerCtx<'_>,
    arm: &CohostArm<'_>,
    current: &mut Option<beacon::Rendezvous>,
    probe: &mut Option<beacon::RivalProbe>,
    pending_bind: &mut Option<beacon::RendezvousBind>,
) {
    maybe_cohost_inner(state, context, arm, current, probe, Some(pending_bind)).await;
}

async fn maybe_cohost_inner(
    state: &mut EventLoopState,
    context: &HandlerCtx<'_>,
    arm: &CohostArm<'_>,
    current: &mut Option<beacon::Rendezvous>,
    probe: &mut Option<beacon::RivalProbe>,
    pending_bind: Option<&mut Option<beacon::RendezvousBind>>,
) {
    if state.claims_are_held() {
        return;
    }
    if pending_bind.as_deref().is_some_and(Option::is_some) {
        return;
    }
    // A loopback holder above the first rung yields it when a lower rung answers as our mesh. The
    // public shed is on a timer that backs off; here the question is positive and cheap, so it
    // is asked on every heal tick, and nothing is asked of a holder on the first rung. The
    // answer is a reading in `state.rungs`, which the walk after the shed reads as ours.
    //
    // The same tick asks whether the rung that this holder serves still answers: a beacon that
    // stopped answering keeps its rung, nobody else claims it, and the members that joined
    // through it hold other links. It sheds at the second check that does not answer, never at
    // the first, and claims again.
    if let Some(held) = current.as_ref()
        && !arm.params.bind_ports.is_empty()
        && let Some(own) = held.rung_in(&arm.params.bind_ports)
        && let Some(&own_port) = arm.params.bind_ports.get(own)
    {
        let node = context.endpoint.id();
        let stopped = state.rungs.own_rung_failed(arm.params, node, own_port);
        let yields = own > 0
            && state
                .rungs
                .lower_rung_that_answers(arm.params, node, own)
                .is_some();
        if stopped || yields {
            state.rungs.own_check_done();
            shed_beacon(state, arm.params, current);
            return;
        }
    }
    if arm.may_host(state) {
        // A member that keeps finding the rival probes less often; the reclaim window is not held back.
        // A probe in the window of a wake can read a network that is not back yet.
        let would_probe = arm.params.bind_ports.is_empty() && probes_before_claim(arm.policy);
        let now = Instant::now();
        let waits = !state.probe_backoff.due(now) || state.just_woke(now);
        if would_probe && probe.is_none() && waits {
            return;
        }
        let held = if may_probe_to_claim(state, Instant::now()) {
            if arm.params.answers_jsep()
                && !probes_before_claim(arm.policy)
                && let Some(slot) = pending_bind
            {
                if beacon::releasable(current) {
                    *slot = Some(beacon::spawn_public_bind(
                        arm.params,
                        context.endpoint.id(),
                        beacon::BindKind::Claim,
                    ));
                }
                beacon::Held::Idle
            } else {
                beacon::walk_ladder(
                    arm.params,
                    context.endpoint,
                    &state.address_book,
                    current,
                    probes_before_claim(arm.policy).then(|| state.claim_readings.ask()),
                    probe,
                    &mut state.rungs,
                )
                .await
            }
        } else {
            // A holder is known, so the ladder is not walked. If the link to it is lost, it may
            // have moved to another rung, and the book names the rung that was read last.
            if !state.rendezvous_flags.contains(&RendezvousFlag::Linked) {
                beacon::refresh_holder_rung(
                    arm.params,
                    context.endpoint,
                    &state.address_book,
                    &mut state.rungs,
                )
                .await;
            }
            beacon::Held::Idle
        };
        match held {
            beacon::Held::Claimed => {
                arm_holder_probe(state, arm.policy, arm.params);
                // The new rendezvous never dials us; the reclaim tick re-grafts it.
                state.arm_reclaim(Instant::now());
                offer_to_the_new_holder(state, context);
            }
            beacon::Held::Rival => state.note_holder_outside_mesh(None, Instant::now()),
            beacon::Held::NoRung => note_no_rung_free(state, context, arm.params.bind_ports.len()),
            beacon::Held::Idle => {}
        }
    }
}
/// Every rung of the ladder is held by another process, so no member can serve the rendezvous and
/// the room cannot be joined through it until one lets go. Said once per repeat interval, however
/// often the walk runs: to the log, and to the sink so that the app can tell its user.
fn note_no_rung_free(state: &mut EventLoopState, context: &HandlerCtx<'_>, ports: usize) {
    let now = Instant::now();
    let repeat = tuning::NO_RUNG_REPEAT;
    if state
        .no_rung_noted_at
        .is_some_and(|at| now.saturating_duration_since(at) < repeat)
    {
        return;
    }
    state.no_rung_noted_at = Some(now);
    tracing::warn!(
        target: "habilis_network::beacon",
        ports,
        "no rendezvous port is free: other processes hold every port of this room"
    );
    context.sink.emit(NodeEvent::Info(format!(
        "no rendezvous port is free: other processes hold all {ports} ports of this room"
    )));
}

/// Offer to our new beacon at once, to the address that the claim just registered. The round of
/// this member that was started while nobody held the rendezvous was ended by
/// [`arm_holder_probe`]. A session with the beacon before ours that this node does not want ends.
pub(super) fn offer_to_the_new_holder(state: &mut EventLoopState, context: &HandlerCtx<'_>) {
    webrtc::rendezvous::release_unwanted_session(state, context);
    webrtc::rendezvous::offer_rendezvous_off_tick(state, context);
}

/// A probe found a holder of the rendezvous that is not us ("staying peer"), and `answer` can name it and its beacon. A
/// round or a session with another beacon is over, so the offer is made anew, as at a claim. The first held reading, and
/// the first one after a free reading, ends only a round that reached nobody: it can have started while nobody held the
/// rendezvous. The same beacon as before ends no round and no session that waits for its link: they are with that beacon.
/// A session that this node does not want ends at each reading.
///
/// It is also a holder that no member of our mesh may be known to host: the member then owes a
/// return to it ([`EventLoopState::note_holder_outside_mesh`]).
pub(super) fn note_rival_holds(
    state: &mut EventLoopState,
    context: &HandlerCtx<'_>,
    answer: beacon::WhoAnswer,
) {
    match state.holder_reading.note_held(answer.beacon_of_rival()) {
        HolderNews::Changed => {
            state.cancel_rendezvous_round();
            webrtc::rendezvous::detach_session_of_the_old_beacon(state, context);
        }
        HolderNews::Appeared => state.cancel_unreached_rendezvous_round(),
        HolderNews::Same => state.webrtc_admission.forget_refusal(context.rendezvous_id),
    }
    webrtc::rendezvous::release_unwanted_session(state, context);
    if !webrtc::rendezvous::holds_session(state, context) {
        webrtc::rendezvous::offer_rendezvous_off_tick(state, context);
    }
    state.note_holder_outside_mesh(answer.rival(), Instant::now());
}

/// What the answer of a probe before a claim says, with the holders that we know and the refusals before it. Only a
/// public mesh counts refusals: the ports of a private ladder arbitrate at the bind. An ask with no way has no cause,
/// so it is never a refusal. A dial that failed on this side ended before the time of the ask, so it is no free reading,
/// and it counts with the refusals.
fn probe_reading(
    state: &mut EventLoopState,
    answer: beacon::WhoAnswer,
    now: Instant,
    public: bool,
) -> Probe {
    if verdict_after_known_holders(beacon::holder_is_there(answer), state, now) {
        return Probe::FoundRival;
    }
    if answer == beacon::WhoAnswer::NoWay {
        return Probe::ReadNothing;
    }
    let ended_early = matches!(
        answer.cause(),
        Some(beacon::Cause::DialOrAlpnRefused | beacon::Cause::DialFailed)
    );
    if public && ended_early {
        return match state.takeover.note_refusal(now) {
            Refusal::TooEarly => Probe::Refused,
            Refusal::LongEnough => Probe::RefusedLongEnough,
        };
    }
    Probe::ReadFree
}

/// What the answer of a probe before a claim lets this member do, read at `now`. The state keeps the
/// reading, the refusals and the wait of the next probe.
///
/// One free verdict is not enough to claim: one probe can read "free" while a live holder is slow to
/// answer (a lost datagram, a holder in the middle of a bind), and claiming on it stands up a second
/// copy of the id. Two frees in a row cut those odds, and a genuinely dead beacon costs one extra
/// probe. This reason is read, not measured. The second probe starts at the next reclaim tick when the
/// first one, started at `asked_at`, started in the reclaim window, and else at the next heal tick that may claim.
///
/// Both ticks start probes, and every claim on a probe passes here, so the grace of a joiner is asked here:
/// until it `may_host`, each free reading is a first one, and refusals claim nothing. On a private ladder no
/// probe comes before a claim: the bind of the port takes the rung or finds it taken.
///
/// A probe that had no way to a holder is no reading: it moves no wait, and the next probe is a first one.
/// A refused dial of a public mesh is no free reading either, and the next probe comes soon.
pub(super) fn gate_of_verdict(
    state: &mut EventLoopState,
    answer: beacon::WhoAnswer,
    asked_at: Instant,
    now: Instant,
    spread: Spread,
    may_host: bool,
    public: bool,
) -> ClaimGate {
    let found = probe_reading(state, answer, now, public);
    let probe = if found == Probe::RefusedLongEnough && !may_host {
        Probe::Refused
    } else {
        found
    };
    if matches!(probe, Probe::FoundRival | Probe::ReadFree) {
        state
            .probe_backoff
            .note_verdict(probe == Probe::FoundRival, now, spread);
    }
    if probe == Probe::Refused {
        state.takeover.probe_again_after(now);
    }
    let before = if may_host && state.claim_readings.read_free {
        Reading::Free
    } else {
        Reading::NoneKept
    };
    let gate = ClaimGate::after(probe, before);
    // A free reading alone does not end the refusals: the two in turn would never claim.
    if matches!(gate, ClaimGate::StayPeer | ClaimGate::Claim) {
        state.takeover.end_refusals();
    }
    state.claim_readings.read_free = gate.reading_after() == Reading::Free;
    state.claim_readings.second_is_due =
        state.claim_readings.read_free && state.reclaim_until.is_some_and(|end| asked_at < end);
    if state.claim_readings.read_free {
        state.holder_reading.note_free();
    }
    gate
}

/// Fast event-driven failover: while the post-`NeighborDown` reclaim
/// window is open, retry the rendezvous claim so a survivor takes the
/// freed port in ~1s instead of waiting for the 15s heal tick. A no-op
/// outside the window (just an `Instant` compare) and idempotent once
/// the rendezvous is held. `Never` consumers never reclaim; everyone
/// else probes first (`!Eager`) so a survivor that already took over
/// isn't displaced by a colliding duplicate.
///
/// Reclaiming the identity is only half of what the window is for. The
/// other half is the *symmetric* loss: the beacon is alive and what we lost
/// is our own gossip link to it — to somebody else's beacon, or to one we
/// hold, which never dials its own peer (`beacon::claim`). `ensure` then
/// returns `false`. If that ended the tick, we would stay off the mesh until
/// the heal arm's re-graft came round, up to 15s later. On a loopback mesh
/// that is the whole bootstrap: a peer whose rendezvous link drops in the
/// first milliseconds would see an empty roster for 15s, and a two-peer mesh
/// would never form in time. So the re-graft rides this ticker too.
pub(super) async fn maybe_reclaim(
    state: &mut EventLoopState,
    context: &HandlerCtx<'_>,
    arm: &CohostArm<'_>,
    current: &mut Option<beacon::Rendezvous>,
    probe: &mut Option<beacon::RivalProbe>,
    pending_bind: &mut Option<beacon::RendezvousBind>,
) {
    reclaim(state, context, arm, current, probe, pending_bind, None).await;
}

/// A report of a probe of a rung, and the claim walk that the loop does at once.
pub(super) async fn apply_rung_report(
    state: &mut EventLoopState,
    context: &HandlerCtx<'_>,
    arm: &CohostArm<'_>,
    current: &mut Option<beacon::Rendezvous>,
    probe: &mut Option<beacon::RivalProbe>,
    pending_bind: &mut Option<beacon::RendezvousBind>,
    report: beacon::RungReport,
) {
    let watched_since = state.rungs.note_watched(report, Instant::now());
    reclaim(
        state,
        context,
        arm,
        current,
        probe,
        pending_bind,
        watched_since,
    )
    .await;
}

/// [`maybe_reclaim`]. `watched_since` is the start of a watch of silence that ended just now.
async fn reclaim(
    state: &mut EventLoopState,
    context: &HandlerCtx<'_>,
    arm: &CohostArm<'_>,
    current: &mut Option<beacon::Rendezvous>,
    probe: &mut Option<beacon::RivalProbe>,
    pending_bind: &mut Option<beacon::RendezvousBind>,
    watched_since: Option<Instant>,
) {
    if state.claims_are_held() || pending_bind.is_some() {
        return;
    }
    let now = Instant::now();
    state.note_known_holder(now);
    let may_claim = arm.policy != CoHostPolicy::Never;
    let in_window = may_claim && state.reclaim_until.is_some_and(|end| now < end);
    let asks = may_claim && state.reclaim_asks_at(now);
    // The window says when the watch of a silent rung can start: the end of a watch that started
    // in it gives 1 claim, after the window too.
    let watch_ended = may_claim
        && watched_since.is_some_and(|since| state.reclaim_until.is_some_and(|end| since < end));
    if asks || watch_ended {
        let held = if may_probe_to_claim(state, now) {
            if arm.params.answers_jsep() && !probes_before_claim(arm.policy) {
                if beacon::releasable(current) {
                    *pending_bind = Some(beacon::spawn_public_bind(
                        arm.params,
                        context.endpoint.id(),
                        beacon::BindKind::Claim,
                    ));
                }
                beacon::Held::Idle
            } else {
                beacon::walk_ladder(
                    arm.params,
                    context.endpoint,
                    &state.address_book,
                    current,
                    probes_before_claim(arm.policy).then(|| state.claim_readings.ask()),
                    probe,
                    &mut state.rungs,
                )
                .await
            }
        } else {
            beacon::Held::Idle
        };
        match held {
            beacon::Held::Claimed => {
                arm_holder_probe(state, arm.policy, arm.params);
                offer_to_the_new_holder(state, context);
                return;
            }
            beacon::Held::Rival => state.note_holder_outside_mesh(None, Instant::now()),
            beacon::Held::NoRung => note_no_rung_free(state, context, arm.params.bind_ports.len()),
            beacon::Held::Idle => {}
        }
    }
    if (in_window || state.just_woke(now))
        && regrafts_rendezvous(
            state.rendezvous_flags.contains(&RendezvousFlag::Linked),
            state.rendezvous_wanted(),
        )
        && webrtc::rendezvous::rendezvous_graftable(state)
    {
        tracing::info!(
            target: "habilis_network::gossip",
            "reclaim tick: re-graft the rendezvous (link lost)"
        );
        heal::tick_heal(arm.params.id, context.sender).await;
    }
}

/// Waits for the close of a beacon that was shed, so that the run does not end with the close of its
/// endpoint in flight. A receiver whose task was cancelled ends the wait too.
pub(super) async fn wait_for_shed_close(state: &mut EventLoopState) {
    if let Some(closed) = state.beacon_closing.take() {
        let _ = closed.await;
    }
    for closed in mem::take(&mut state.doors_closing) {
        let _ = closed.await;
    }
}

/// Close the doors of a beacon that is about to be shed, and keep the close for the end of the run.
pub(super) fn close_the_doors(state: &mut EventLoopState, held: &mut beacon::Rendezvous) {
    // The closes that ended are dropped here, so that the list does not grow.
    state
        .doors_closing
        .retain_mut(|closed| matches!(closed.try_recv(), Err(oneshot::error::TryRecvError::Empty)));
    state.doors_closing.extend(held.close_doors_beside());
}

/// Waits for the closes of the endpoints that read the busy rungs at setup, so that the run does
/// not end with one of them in flight. Each is bounded where it was spawned, and a receiver whose
/// task was cancelled ends its wait too.
pub(super) async fn wait_for_prober_closes(closes: Vec<oneshot::Receiver<()>>) {
    for closed in closes {
        let _ = closed.await;
    }
}

/// Let go of the beacon at once and read the ladder again: the endpoint is closed, the address of
/// the shed beacon leaves the book, and the reclaim window opens, so that the next walk reads
/// whoever holds a rung (and claims the lowest free one when nobody does).
fn shed_beacon(
    state: &mut EventLoopState,
    params: &beacon::RendezvousParams,
    rendezvous: &mut Option<beacon::Rendezvous>,
) {
    let Some(mut held) = rendezvous.take() else {
        return;
    };
    close_the_doors(state, &mut held);
    tracing::info!(
        target: "habilis_network::gossip",
        "beacon shed: a lower rung of the ladder answers as our mesh"
    );
    let released = held
        .rung_in(&params.bind_ports)
        .map(|index| params.bind_ports[index]);
    state.beacon_closing = Some(held.shed_then());
    state.end_later_rung_asks();
    state.next_holder_probe = None;
    state.cancel_rendezvous_round();
    forget_the_shed_rung(state, params, released);
    state.rendezvous_flags.remove(&RendezvousFlag::Linked);
    state.forget_rendezvous_verdict();
    state.arm_reclaim(Instant::now());
}

/// The book after the beacon was shed on the rung `released`. A shed is evidence about one rung:
/// the rung that the beacon was on is not ours any more, and so is a rung that a reading took back
/// (`RungWatch::not_ours_rungs`). Every other rung of the ladder stays, as at the heal registration:
/// a rung that was read as ours and that nobody read since is no evidence against it. The endpoint
/// forgets the released rung at the next heal tick (`RungWatch::take_retired`). A public mesh has
/// no ladder: the entry holds the addresses of the beacon that was shed and what the mesh
/// registered by itself (a relay rung), which is written back.
fn forget_the_shed_rung(
    state: &mut EventLoopState,
    params: &beacon::RendezvousParams,
    released: Option<u16>,
) {
    if let Some(port) = released {
        state.rungs.release_rung(port);
    }
    if params.bind_ports.is_empty() {
        state.address_book.forget(params.id);
    } else {
        let not_ours = state.rungs.not_ours_rungs();
        beacon::forget_rungs_in_book(params, &state.address_book, |port| {
            released == Some(port) || not_ours.contains(&port)
        });
    }
    super::setup::register_rendezvous(&state.address_book, params, &state.rungs.offered_rungs());
}

/// Tests only: make the beacon stop answering, if a test asked for it (`Beacons::StallBeacon`).
#[cfg(all(feature = "iroh-test-utils", not(target_arch = "wasm32")))]
pub(super) fn stall_on_request(
    state: &mut EventLoopState,
    rendezvous: Option<&beacon::Rendezvous>,
) {
    if state.test_holds.remove(&TestHold::Stall)
        && let Some(held) = rendezvous
    {
        tracing::info!(
            target: "habilis_network::gossip",
            "beacon stalled at the request of a test"
        );
        held.stall();
    }
}

/// Tests only: shed the beacon now, if a test asked for it (`Beacons::ShedBeacon`), as the check
/// of the lower rungs does after its decision.
#[cfg(all(feature = "iroh-test-utils", not(target_arch = "wasm32")))]
pub(super) fn shed_on_request(
    state: &mut EventLoopState,
    params: &beacon::RendezvousParams,
    rendezvous: &mut Option<beacon::Rendezvous>,
    pending_bind: &mut Option<beacon::RendezvousBind>,
) {
    if state.test_holds.remove(&TestHold::Shed) {
        if let Some(pending) = pending_bind.as_mut() {
            pending.mark_stale();
        }
        shed_beacon(state, params, rendezvous);
    }
}

/// Whether a reclaim tick that did not claim should re-graft.
///
/// Only when the link is lost: a peer that still holds a live link must not
/// dial again — both heal legs dial `GOSSIP_ALPN`, which the beacon's gossip
/// adopts, superseding the healthy link and flapping it once per tick.
/// Holding the beacon is no exception: our own rendezvous never dials us
/// (`beacon::claim`), so our side re-grafts it like any other. That is the
/// condition [`super::heal::run_heal`] gates its own re-graft on; this one
/// just gets there sooner.
///
/// And only a node that wants the rendezvous: one with enough links to others
/// let it go on purpose, and a graft here would undo that.
fn regrafts_rendezvous(rendezvous_linked: bool, rendezvous_wanted: bool) -> bool {
    !rendezvous_linked && rendezvous_wanted
}
/// Whether the holder of this session's beacon asks, every heal tick, who serves the rendezvous:
/// every co-host of a **public** mesh, the creator included. The relay serves the newest claim, so
/// only the older holder can read a claim that came after it, and the creator is the oldest holder
/// of a mesh: a creator that asked nothing would never read a joiner that claimed on a free reading
/// by error, and the two would stay 2 groups. An ask sheds nothing, so the reason that once kept
/// the creator out (a shed would churn the only beacon of a cold mesh) does not hold.
///
/// Not `Never` (it claims nothing) and not a loopback mesh. A port ladder arbitrates atomically at
/// bind time, but the identity probe that follows a failed bind can read a loaded host wrongly,
/// and two holders then serve one mesh. The loopback repair is a holder above the first rung that
/// asks, on every heal tick, whether a lower rung answers as our mesh, and that yields on a
/// positive answer only (`maybe_cohost`, `beacon::lower_rung_that_answers`).
pub(crate) fn rival_recheck_applies(policy: CoHostPolicy, public: bool) -> bool {
    public
        && match policy {
            CoHostPolicy::Eager | CoHostPolicy::EagerProbed | CoHostPolicy::Deferred => true,
            CoHostPolicy::Never => false,
        }
}

/// The policy of a node after its holder yielded to a rival. The creator owns the rendezvous from
/// t=0 and claims it with no probe, but a creator that yielded is a claimant like any other: its
/// next claim reads the id first, or it would bind again at once on its next reclaim tick, take
/// the newest claim from the rival that it just yielded to, and the contest would go round again.
pub(super) fn cohost_after_a_yield(policy: CoHostPolicy) -> CoHostPolicy {
    match policy {
        CoHostPolicy::Eager => CoHostPolicy::EagerProbed,
        CoHostPolicy::EagerProbed | CoHostPolicy::Deferred | CoHostPolicy::Never => policy,
    }
}
/// Whether a member that does not hold the rendezvous may probe it in order to claim it. Not
/// while it knows a holder: its own shed makes the shared id read free for a moment, and a claim
/// on that reading stands up the second holder again. Not while the answer of a door holds the
/// claim back: the holder that it names is on its way. And not while its takeover waits.
pub(super) fn may_probe_to_claim(state: &EventLoopState, now: Instant) -> bool {
    !state.rival_holder_known(now)
        && !state.door_links.holds_claim(now)
        && !state.takeover.holds_probe()
}

/// A probe that was already in flight when a holder became known must not decide a claim.
pub(super) fn verdict_after_known_holders(
    found_rival: bool,
    state: &EventLoopState,
    now: Instant,
) -> bool {
    found_rival || state.rival_holder_known(now)
}

/// Arm the probe of the holder after a claim, and end the round of this member that was started
/// while nobody held the rendezvous: that round cannot find the beacon just claimed. The one funnel
/// that every claim passes. A claim again passes it too, so it does not reset the contest: the
/// count of claims against a rival must survive a claim. A contest starts clean with each beacon that
/// is not claimed again, on another relay, and after a freeze of the process.
pub(super) fn arm_holder_probe(
    state: &mut EventLoopState,
    policy: CoHostPolicy,
    params: &beacon::RendezvousParams,
) {
    state.cancel_rendezvous_round();
    if !rival_recheck_applies(policy, params.bind_ports.is_empty()) {
        return;
    }
    state.next_holder_probe = Some(Instant::now() + tuning::heal_interval());
}

/// Start the probe of the holder when it is due: it asks who serves the rendezvous on the rung of
/// its own beacon. One period after the start, the next one is due, whether or not this one could
/// start.
pub(super) async fn start_holder_probe_if_due(
    state: &mut EventLoopState,
    arm: &CohostArm<'_>,
    rendezvous: Option<&beacon::Rendezvous>,
    probe: &mut Option<beacon::RivalProbe>,
    holder_prober: &mut beacon::HolderProber,
    prober_closes: &mut Vec<oneshot::Receiver<()>>,
    node: EndpointId,
) {
    let Some(rendezvous) = rendezvous else {
        return;
    };
    if probe.is_some() || !rival_recheck_applies(arm.policy, arm.params.bind_ports.is_empty()) {
        return;
    }
    if state
        .next_holder_probe
        .is_none_or(|deadline| Instant::now() < deadline)
    {
        return;
    }
    state.next_holder_probe = Some(Instant::now() + tuning::heal_interval());
    let own = rendezvous.endpoint.addr().addrs;
    // The lookups of an endpoint can be read until it closes: a closed beacon has no ask to make.
    if let Ok(services) = rendezvous.endpoint.address_lookup() {
        let slot = holder_prober.prepare(arm.params.bootstrap_relay.as_ref(), prober_closes);
        *probe = beacon::spawn_holder_probe_with(
            arm.params,
            node,
            rendezvous.contest.ask(),
            own,
            services.clone(),
            Some(slot),
        )
        .await;
    }
}

/// Whether the state that the answer of `ask` goes to is still the one that the ask started for. An
/// answer comes seconds after its ask, and says nothing about a state that started anew.
fn is_awaited(
    ask: beacon::Ask,
    state: &EventLoopState,
    rendezvous: Option<&beacon::Rendezvous>,
) -> bool {
    let of_now: Option<beacon::Ask> = match ask.purpose {
        beacon::ProbePurpose::BeforeClaim => Some(state.claim_readings.ask()),
        beacon::ProbePurpose::OfHolder => rendezvous.map(|held| held.contest.ask()),
        beacon::ProbePurpose::OfLaterRung => Some(state.later_rungs.ask()),
    };
    of_now == Some(ask)
}

/// The answer of an ask that ended, if it [`is_awaited`]. The heal tick of a wake ends the state that the asks of the
/// rendezvous started for, so between a sleep and that tick nothing awaits their answers either. The endpoint that the
/// probe of the holder keeps between its asks goes with an answer that is dropped, as with each one that is not `Ours`.
pub(super) fn awaited_answer(
    outcome: beacon::AskOutcome,
    state: &EventLoopState,
    rendezvous: Option<&beacon::Rendezvous>,
    holder_prober: &mut beacon::HolderProber,
    prober_closes: &mut Vec<oneshot::Receiver<()>>,
) -> Option<(beacon::ProbePurpose, beacon::WhoAnswer)> {
    let slept = state.heal_anchor.slept_before(&HealAnchor::now());
    let read = outcome.read(|ask| {
        let of_the_wake = slept && ask.purpose != beacon::ProbePurpose::OfLaterRung;
        !of_the_wake && is_awaited(ask, state, rendezvous)
    });
    if read.is_none() {
        holder_prober.retire(prober_closes);
    }
    read
}

/// End the ask that runs when it is not awaited any more ([`is_awaited`]), so that the next one does
/// not wait for it. [`awaited_answer`] would drop its answer.
pub(super) fn end_an_ask_not_awaited(
    probe: &mut Option<beacon::RivalProbe>,
    state: &EventLoopState,
    rendezvous: Option<&beacon::Rendezvous>,
    holder_prober: &mut beacon::HolderProber,
    prober_closes: &mut Vec<oneshot::Receiver<()>>,
) {
    if probe
        .as_ref()
        .is_none_or(|running| is_awaited(running.ask, state, rendezvous))
    {
        return;
    }
    beacon::end_ask(probe, prober_closes);
    holder_prober.retire(prober_closes);
}

/// Start the ask of the holder on a later rung of the relay ladder when it is due
/// ([`beacon::LaterRungs`]). It waits while another probe runs.
pub(super) async fn start_later_rung_probe_if_due(
    state: &mut EventLoopState,
    arm: &CohostArm<'_>,
    holds: bool,
    probe: &mut Option<beacon::RivalProbe>,
    node: EndpointId,
) {
    if !holds {
        state.end_later_rung_asks();
        return;
    }
    // A `Join` whose session round failed waits for nothing. The record of a failed round outlives
    // the round, so the `Join` is kept while a probe or a later round is out.
    let mut wanted = mem::take(&mut state.later_rungs.join_wanted);
    wanted.retain(|holder| {
        state.seeks_path(*holder) || !state.webrtc_admission.has_failed_round(holder)
    });
    state.later_rungs.join_wanted = wanted;
    if probe.is_some() || !rival_recheck_applies(arm.policy, arm.params.bind_ports.is_empty()) {
        return;
    }
    let ladder: Vec<RelayUrl> = lookup::relay_list(&arm.params.lookups.relay_lookup).collect();
    let own = arm.params.bootstrap_relay.as_ref();
    if let Some(rung) = state.later_rungs.take_due(&ladder, own, Instant::now()) {
        *probe =
            beacon::spawn_later_rung_probe(arm.params, node, state.later_rungs.ask(), rung).await;
    }
}

/// `holder` with every relay of `ladder` as a place to dial it.
fn address_on_every_relay(holder: EndpointId, ladder: &[RelayUrl]) -> EndpointAddr {
    let bare = EndpointAddr::new(holder);
    ladder
        .iter()
        .cloned()
        .fold(bare, EndpointAddr::with_relay_url)
}

/// The address to link `peer` by, when all that is known of it is that it is on one of the relays
/// of `relayed`.
///
/// An address with relays and no IP address reads as a browser (`needs_webrtc_lane`), and this one
/// says nothing about the peer. So the peer is first one of unknown transports, which is probed
/// over UDP. When that found no direct path, the peer can be a browser, so the next ask hands over
/// the relays, and the plan offers a session. With no `WebRTC` handle there is no session to offer,
/// so the next ask probes again.
pub(super) fn address_to_try(
    state: &mut EventLoopState,
    peer: EndpointId,
    relayed: EndpointAddr,
) -> EndpointAddr {
    let probed_in_vain = state.direct.get(&peer) == Some(&DirectState::RelayOnly);
    if probed_in_vain {
        state.direct.remove(&peer);
    }
    if probed_in_vain && state.webrtc.is_some() {
        relayed
    } else {
        EndpointAddr::new(peer)
    }
}

/// The answer of the ask on a later rung. A holder there that is not in our mesh has a group of its
/// own, so we link to it, and the two groups are one mesh. Both holders stay: a joiner that our
/// relay refuses needs the one on the later rung. The link is a `Join`, which a member with a full
/// view accepts too. On a mesh whose relay carries no payload, the graft waits for a direct path
/// (`probe::ensure_direct`).
///
/// The answer names the holder and no address. Its beacon is on the rung that was asked, and the
/// holder itself can be on another relay of the ladder, so it is dialled with every relay of the
/// ladder: iroh sends the first packets of a connection to each of them.
pub(super) async fn apply_later_rung_answer(
    state: &mut EventLoopState,
    context: &HandlerCtx<'_>,
    answer: beacon::WhoAnswer,
) {
    let Some(rung) = state.later_rungs.take_asked() else {
        return;
    };
    let beacon::WhoAnswer::Rival(holder, _) = answer else {
        return;
    };
    if state.holder_is_in_mesh(holder) {
        state.later_rungs.join_wanted.remove(&holder);
        return;
    }
    tracing::info!(
        target: "habilis_network::beacon",
        node = %context.endpoint.id().fmt_short(),
        holder = %holder.fmt_short(),
        rung = %rung,
        "a holder on a later relay rung is outside our mesh: linking to it"
    );
    let address = address_on_every_relay(holder, state.later_rungs.ladder());
    lookup::add_peer_addr(&state.address_book, address.clone());
    let known = address_to_try(state, holder, address);
    // A session round writes no mark on the holder, so for the bare address the plan says to probe
    // beside a round that runs. That probe ends the wait for the `Join` when it finds no path
    // (`probe::on_outcome`), while the round can still bring one. Only this caller holds the probe
    // back: the others ask for members of the mesh, and no `Join` waits for those.
    let round_runs =
        state.webrtc_admission.negotiating(holder) && probe::would_probe(state, holder, &known);
    let joins = !round_runs
        && probe::ensure_direct(state, context, holder, &known) == probe::Ensured::Graft;
    if !joins {
        // Only a path that is waited for keeps the `Join`: with no room and no lane, nothing does. A
        // session that is wanted counts here before its round starts.
        if state.seeks_path(holder) || state.lane_session_wanted(holder, Instant::now()) {
            state.later_rungs.join_wanted.insert(holder);
        }
        return;
    }
    state.later_rungs.join_wanted.remove(&holder);
    if let Err(error) = context.sender.join_peers(vec![holder]).await {
        tracing::warn!(
            target: "habilis_network::beacon",
            %error,
            holder = %holder.fmt_short(),
            "the link to the holder on a later rung was not asked for"
        );
    }
}

/// The answer of the probe of the holder. The contest decides: stay, claim again (make before
/// break: the new beacon binds first and the old one closes in the same step), or yield to the
/// rival. An answer that comes after the beacon went is about nothing and is dropped. It returns the
/// policy of the node after the answer: a holder that yielded is a claimant like any other
/// (`cohost_after_a_yield`), and the loop must keep what this returns.
#[cfg(test)]
#[must_use = "the policy after a yield is what the node claims by: the loop must keep it"]
pub(super) async fn apply_holder_answer(
    state: &mut EventLoopState,
    context: &HandlerCtx<'_>,
    arm: &CohostArm<'_>,
    rendezvous: &mut Option<beacon::Rendezvous>,
    answer: beacon::WhoAnswer,
) -> CoHostPolicy {
    apply_holder_answer_inner(state, context, arm, rendezvous, answer, None).await
}

/// Apply a holder probe answer on the live event loop: spawns `Newest::Rebind` off-loop into
/// `pending_bind` while keeping `rendezvous` populated (make-before-break), and marks any
/// in-flight bind stale on `YieldTo`.
#[must_use = "the policy after a yield is what the node claims by: the loop must keep it"]
pub(super) async fn apply_holder_answer_with_bind(
    state: &mut EventLoopState,
    context: &HandlerCtx<'_>,
    arm: &CohostArm<'_>,
    rendezvous: &mut Option<beacon::Rendezvous>,
    pending_bind: &mut Option<beacon::RendezvousBind>,
    answer: beacon::WhoAnswer,
) -> CoHostPolicy {
    apply_holder_answer_inner(state, context, arm, rendezvous, answer, Some(pending_bind)).await
}

async fn apply_holder_answer_inner(
    state: &mut EventLoopState,
    context: &HandlerCtx<'_>,
    arm: &CohostArm<'_>,
    rendezvous: &mut Option<beacon::Rendezvous>,
    answer: beacon::WhoAnswer,
    pending_bind: Option<&mut Option<beacon::RendezvousBind>>,
) -> CoHostPolicy {
    let Some(held) = rendezvous.as_mut() else {
        return arm.policy;
    };
    let mut policy = arm.policy;
    let node = context.endpoint.id();
    let action = held.contest.on_answer(node, answer);
    beacon::log_holder_probe(node, answer, action);
    match action {
        beacon::ContestAction::Stay => {}
        beacon::ContestAction::ClaimAgain => {
            let newest = beacon::how_to_be_newest(arm.params.bootstrap_relay.as_ref());
            match newest {
                beacon::Newest::Republish => republish_the_record(rendezvous, node),
                beacon::Newest::Rebind => {
                    if arm.params.answers_jsep()
                        && let Some(slot) = pending_bind
                    {
                        if slot.is_none() {
                            *slot = Some(beacon::spawn_public_bind(
                                arm.params,
                                node,
                                beacon::BindKind::Rebind,
                            ));
                        }
                    } else {
                        rebind_the_beacon(state, context, arm, rendezvous).await;
                    }
                }
            }
        }
        beacon::ContestAction::YieldTo(rival) => {
            tracing::info!(
                target: "habilis_network::beacon",
                node = %node.fmt_short(),
                rival = %rival.fmt_short(),
                "beacon yielded: another member serves the rendezvous"
            );
            if let Some(slot) = pending_bind
                && let Some(in_flight) = slot.as_mut()
            {
                in_flight.mark_stale();
            }
            release_to_rival(state, arm, rendezvous);
            policy = cohost_after_a_yield(arm.policy);
        }
    }
    policy
}

/// Install the endpoint bound off-loop by [`beacon::spawn_public_bind`], or close it bounded if
/// the bind became stale while in flight (e.g. `shed_beacon`, `release_to_rival`, or
/// `claims_are_held`). For [`beacon::BindKind::Rebind`], replaces the live beacon atomically and
/// sheds the old one into `state.beacon_closing` (make-before-break).
pub(super) fn apply_bind_outcome(
    state: &mut EventLoopState,
    context: &HandlerCtx<'_>,
    arm: &CohostArm<'_>,
    rendezvous: &mut Option<beacon::Rendezvous>,
    prober_closes: &mut Vec<oneshot::Receiver<()>>,
    outcome: beacon::BindOutcome,
) {
    let node = context.endpoint.id();
    let discarded = outcome.stale
        || state.claims_are_held()
        || match outcome.kind {
            beacon::BindKind::Claim => {
                state.door_links.holds_claim(Instant::now()) || !beacon::releasable(rendezvous)
            }
            beacon::BindKind::Rebind => rendezvous.is_none(),
        };
    let Some((endpoint, lane)) = outcome.built else {
        if !discarded {
            beacon::log_claim_missed(node, beacon::Miss::NoBind);
        }
        return;
    };
    if discarded {
        prober_closes.push(beacon::spawn_bounded_endpoint_close(endpoint));
        return;
    }
    let doors = match outcome.kind {
        beacon::BindKind::Claim => None,
        // The new beacon takes the doors of the one that it replaces, open as they are.
        beacon::BindKind::Rebind => rendezvous.as_mut().and_then(|old| old.doors.take()),
    };
    let mut built = beacon::claim::finish_public_claim(
        arm.params,
        context.endpoint,
        &state.address_book,
        &state.rungs,
        endpoint,
        lane,
        doors,
    );
    match outcome.kind {
        beacon::BindKind::Claim => {
            *rendezvous = Some(built);
        }
        beacon::BindKind::Rebind => {
            if let Some(old) = rendezvous.take() {
                built.contest = beacon::HolderContest::carried_from(&old.contest);
                if let Some(previous) = state.beacon_closing.replace(old.shed_then()) {
                    prober_closes.push(previous);
                }
            }
            *rendezvous = Some(built);
        }
    }
    arm_holder_probe(state, arm.policy, arm.params);
    state.arm_reclaim(Instant::now());
    offer_to_the_new_holder(state, context);
}

/// Bind a new beacon and close the old one in the same step: on a relay the claim is the session of
/// the beacon, so the holder becomes the newest claim with a new session.
async fn rebind_the_beacon(
    state: &mut EventLoopState,
    context: &HandlerCtx<'_>,
    arm: &CohostArm<'_>,
    rendezvous: &mut Option<beacon::Rendezvous>,
) {
    let held = beacon::claim::claim_again(
        arm.params,
        context.endpoint,
        &state.address_book,
        rendezvous,
        &mut state.rungs,
        &mut state.beacon_closing,
    )
    .await;
    if held == beacon::Held::Claimed {
        arm_holder_probe(state, arm.policy, arm.params);
        state.arm_reclaim(Instant::now());
        offer_to_the_new_holder(state, context);
    } else if let Some(miss) = beacon::Miss::of(held) {
        beacon::log_claim_missed(context.endpoint.id(), miss);
    }
}

/// Publish the record of the rendezvous again from the same endpoint: with no relay rung the claim is
/// the record of the id in the DHT. No new socket, no new address and no dropped link follow. A put
/// that fails leaves the holder as it is: the next answers ask again, and there is no rebind.
fn republish_the_record(rendezvous: &mut Option<beacon::Rendezvous>, node: EndpointId) {
    let Some(held) = rendezvous.as_mut() else {
        return;
    };
    match held.republish() {
        Ok(()) => {
            tracing::info!(
                target: "habilis_network::beacon",
                node = %node.fmt_short(),
                "beacon record published again"
            );
        }
        Err(error) => {
            tracing::warn!(
                target: "habilis_network::beacon",
                node = %node.fmt_short(),
                %error,
                "beacon record not published again"
            );
        }
    }
}

/// Let go of the beacon for a rival that keeps the rendezvous, and read the ladder again: the
/// endpoint closes, the address of the beacon leaves the book, and the reclaim window opens, so that
/// the next walk reads the rival and the overlays merge.
fn release_to_rival(
    state: &mut EventLoopState,
    arm: &CohostArm<'_>,
    rendezvous: &mut Option<beacon::Rendezvous>,
) {
    // `shed`, not a plain drop: the graceful endpoint close turns the
    // peer's link to its own dead beacon into an immediate
    // `NeighborDown` instead of a zombie that only dies at the QUIC idle
    // timeout — the zombie both stalls the post-shed re-graft and leaves
    // a poisoned pool entry under the shared id.
    let mut released: Option<u16> = None;
    if let Some(mut held) = rendezvous.take() {
        close_the_doors(state, &mut held);
        released = held
            .rung_in(&arm.params.bind_ports)
            .map(|index| arm.params.bind_ports[index]);
        state.beacon_closing = Some(held.shed_then());
    }
    state.end_later_rung_asks();
    state.next_holder_probe = None;
    // A round that was running against our own beacon now has nothing to find.
    state.cancel_rendezvous_round();
    // The book still names the beacon just shed; the next holder writes its own address.
    forget_the_shed_rung(state, arm.params, released);
    // Don't wait for that `NeighborDown` either — clear the link flag now
    // (mirroring the hard resume edge), or a yielding node's heal ticks
    // idle on "rendezvous linked" instead of grafting the rival's beacon.
    state.rendezvous_flags.remove(&RendezvousFlag::Linked);
    // We just released the identity to re-probe it, so the reading that
    // stood before the release answers a question we have re-asked.
    state.forget_rendezvous_verdict();
    // Arm the fast burst explicitly rather than waiting for our own
    // beacon's `NeighborDown` to do it — the re-probe (and the re-claim
    // when no rival exists) then runs within ~RECLAIM_INTERVAL.
    state.arm_reclaim(Instant::now());
}

#[cfg(kani)]
mod proofs;

#[cfg(test)]
mod tests {
    use super::super::config::CoHostPolicy;
    use super::super::state::RivalFlag;
    use super::{
        claims_at_startup, probes_before_claim, regrafts_rendezvous, rival_recheck_applies,
    };
    use crate::daemon::state::Overlay;
    use crate::transport::BeaconBegun;
    use std::time::Duration;

    use crate::beacon::claim;
    use crate::daemon::cohost_arm::{LadderFacts, StartupWait};
    use crate::daemon::handler_ctx::HandlerCtx;
    use crate::daemon::state::{DirectState, HealAnchor};
    use crate::daemon::{cohost_arm, config, door_links, state, takeover};
    use crate::gossip::app::{AppClass, InboundApp, NodeApp};
    use crate::gossip::event::SilentSink;
    use crate::protocol::identity::Identity;
    use crate::protocol::messages::Authored;
    use crate::protocol::{MeshId, Nickname, UnixSecs, meshes};
    use crate::transport::probe::{GraftRequest, GraftTarget, graft_request};
    use crate::transport::{MeshSender, PayloadPath, probe};
    use crate::util::jitter::Spread;
    use crate::util::{clock, tuning};
    use crate::{beacon, gossip, lookup, protocol, testing};
    use iroh::endpoint::{Connection, presets};
    use iroh::protocol::{AcceptError, ProtocolHandler};
    use iroh_gossip::net::Gossip;
    use iroh_gossip::proto;
    use n0_future::task;
    use std::collections::BTreeSet;
    use std::{future, net};
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::{mpsc, oneshot};
    use tokio::time;

    /// A shed takes out of the book the rung that the beacon was on, and nothing else on evidence
    /// that it is not ours: a rung that was read as ours before, and that nobody read since, stays,
    /// as the heal registration keeps it. The rung that was released is queued for the endpoint.
    #[test]
    fn a_shed_forgets_the_rung_it_released_and_keeps_the_rung_that_was_read_as_ours() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut params = public_params();
        params.bind_ports = vec![41_001, 41_002];
        let at = |port: u16| {
            iroh::EndpointAddr::new(params.id)
                .with_ip_addr(net::SocketAddr::from((net::Ipv4Addr::LOCALHOST, port)))
        };
        let mut state = testing::fresh_state();
        state.rungs.clear_foreign(41_001);
        state.rungs.clear_foreign(41_002);
        lookup::add_peer_addr(&state.address_book, at(41_001));
        lookup::add_peer_addr(&state.address_book, at(41_002));
        state.rungs.expire_ours();

        cohost_arm::forget_the_shed_rung(&mut state, &params, Some(41_001));

        let info = state.address_book.info_of(params.id);
        let mut booked: Vec<u16> = Vec::new();
        if let Some(info) = info {
            booked = info.ip_addrs().map(net::SocketAddr::port).collect();
        }
        assert_eq!(
            booked,
            vec![41_002],
            "the book keeps the rung that was read as ours, and only that one"
        );
        assert_eq!(
            state.rungs.take_retired(),
            vec![41_001],
            "the endpoint is told to forget the rung that was released"
        );
    }

    /// A `discover` session never co-hosts and dials the beacon, and its book offers only the
    /// rungs that were read as ours, so it reads the ladder while it is not meshed, as a joiner.
    #[test]
    fn a_discover_session_reads_the_ladder_while_it_is_not_meshed() {
        let _guard = ::habilis_network_test_tracing::init();
        let started = clock::Instant::now();
        assert!(
            cohost_arm::reads_ladder_while_unmeshed(LadderFacts {
                cohost: CoHostPolicy::Never,
                meshed: false,
                wait: StartupWait::of(started),
                ladder_len: 8,
                holds_beacon: false,
                reclaim_open: false
            }),
            "a discover session that is not meshed reads the ladder"
        );
        assert!(
            !cohost_arm::reads_ladder_while_unmeshed(LadderFacts {
                cohost: CoHostPolicy::Never,
                meshed: true,
                wait: StartupWait::of(started),
                ladder_len: 8,
                holds_beacon: false,
                reclaim_open: false
            }),
            "a meshed session reads no ladder"
        );
        assert!(
            !cohost_arm::reads_ladder_while_unmeshed(LadderFacts {
                cohost: CoHostPolicy::Never,
                meshed: false,
                wait: StartupWait::of(started),
                ladder_len: 0,
                holds_beacon: false,
                reclaim_open: false
            }),
            "a public mesh has no ladder"
        );
        assert!(
            cohost_arm::reads_ladder_while_unmeshed(LadderFacts {
                cohost: CoHostPolicy::Deferred,
                meshed: false,
                wait: StartupWait::of(started),
                ladder_len: 8,
                holds_beacon: false,
                reclaim_open: false
            }),
            "a deferred joiner that is not meshed reads the ladder"
        );
        assert!(
            !cohost_arm::reads_ladder_while_unmeshed(LadderFacts {
                cohost: CoHostPolicy::Eager,
                meshed: false,
                wait: StartupWait::of(started),
                ladder_len: 8,
                holds_beacon: false,
                reclaim_open: true
            }),
            "an eager member walks the ladder while the reclaim window is open"
        );
    }

    /// An eager joiner walks the ladder only while the reclaim window is open (6 s). After that
    /// no walk acts on a probe report until the heal tick, 15 s later, and the book offers only the
    /// rungs read as ours: a probe that timed out on a loaded host left the joiner with no address
    /// for the 30 s that iroh-gossip waits before it warns. It reads the ladder by itself then.
    #[test]
    fn an_eager_joiner_without_a_proven_rung_reads_the_ladder_when_the_walk_is_over() {
        let _guard = ::habilis_network_test_tracing::init();
        let started = clock::Instant::now();
        assert!(
            cohost_arm::reads_ladder_while_unmeshed(LadderFacts {
                cohost: CoHostPolicy::Eager,
                meshed: false,
                wait: StartupWait::of(started),
                ladder_len: 8,
                holds_beacon: false,
                reclaim_open: false
            }),
            "the walk is over: the joiner reads the ladder"
        );
        assert!(
            !cohost_arm::reads_ladder_while_unmeshed(LadderFacts {
                cohost: CoHostPolicy::Eager,
                meshed: false,
                wait: StartupWait::of(started),
                ladder_len: 8,
                holds_beacon: false,
                reclaim_open: true
            }),
            "the walk acts while the reclaim window is open"
        );
        assert!(
            !cohost_arm::reads_ladder_while_unmeshed(LadderFacts {
                cohost: CoHostPolicy::Eager,
                meshed: false,
                wait: StartupWait::of(started),
                ladder_len: 8,
                holds_beacon: true,
                reclaim_open: false
            }),
            "a member that holds the beacon does not read its own rung"
        );
    }

    /// The answer of the beacon `number`, which another member serves.
    fn served_by_another(number: beacon::BeaconNumber) -> beacon::WhoAnswer {
        beacon::WhoAnswer::Rival(testing::endpoint_id(8), number)
    }

    /// Public-mesh rendezvous parameters: the ask of the holder applies to them.
    fn public_params() -> beacon::RendezvousParams {
        let secret = iroh::SecretKey::generate();
        beacon::RendezvousParams {
            doors: beacon::DoorPlan::none(),
            topic_id: proto::TopicId::from_bytes([7u8; 32]),
            id: secret.public(),
            secret,
            bind_ports: Vec::new(),
            lookups: meshes::LookupOpts::loopback(),
            relay_transport: PayloadPath::DirectOnly,
            bootstrap_relay: None,
            rung_tx: mpsc::unbounded_channel().0,
            beacon_begun: BeaconBegun::default(),
            bind_options: lookup::TransportOpts::default(),
        }
    }

    /// An endpoint on loopback, closed at the end of the test whatever the test does with it.
    async fn loopback_endpoint() -> iroh::Endpoint {
        let endpoint = lookup::build_endpoint(
            &meshes::LookupOpts::loopback(),
            None,
            None,
            Vec::new(),
            lookup::TransportHandles::default(),
        )
        .await
        .expect("loopback endpoint");
        let closer = endpoint.clone();
        habilis_network_test_tracing::at_end(async move { closer.close().await });
        endpoint
    }

    /// A member for the tests of the holder probe: its endpoint, the pieces of a handler context, its
    /// state, and the beacon that it holds.
    struct Member {
        endpoint: iroh::Endpoint,
        /// Its actor ends with it, and `sender` sends to that actor.
        _gossip: Gossip,
        sender: MeshSender,
        mesh: MeshId,
        author: Nickname,
        identity: Identity,
        sink: SilentSink,
        state: state::EventLoopState,
        rendezvous: Option<beacon::Rendezvous>,
    }

    impl Member {
        async fn new(params: &beacon::RendezvousParams) -> Self {
            Self::with_endpoint(params, loopback_endpoint().await).await
        }

        async fn with_endpoint(
            params: &beacon::RendezvousParams,
            endpoint: iroh::Endpoint,
        ) -> Self {
            let gossip = Gossip::builder().spawn(endpoint.clone());
            let (gossip_sender, _receiver) = gossip
                .subscribe(params.topic_id, Vec::new())
                .await
                .expect("subscribe without a bootstrap")
                .split();
            // These tests have no peers: a `Join` must fail each time, not only when the actor is gone by then.
            gossip.shutdown().await.expect("the gossip actor stops");
            let mut state = testing::fresh_state();
            state.rungs = beacon::RungWatch::detached();
            Self {
                endpoint,
                _gossip: gossip,
                sender: MeshSender::new(gossip_sender),
                mesh: MeshId::from("test"),
                author: testing::nick("member"),
                identity: Identity::generate(),
                sink: SilentSink,
                state,
                rendezvous: None,
            }
        }

        /// The answer of the ask on a later relay, given as the loop gives it.
        async fn apply_later(
            &mut self,
            params: &beacon::RendezvousParams,
            answer: beacon::WhoAnswer,
        ) {
            let context = HandlerCtx {
                sender: &self.sender,
                endpoint: &self.endpoint,
                mesh: &self.mesh,
                author: &self.author,
                identity: &self.identity,
                our_pubkey: self.identity.author_key(),
                max_connections: 16,
                rendezvous_id: params.id,
                external_msg_tx: None,
                sink: &self.sink,
            };
            super::apply_later_rung_answer(&mut self.state, &context, answer).await;
        }

        /// The verdict of a probe, given as the loop gives it.
        async fn apply_outcome(
            &mut self,
            params: &beacon::RendezvousParams,
            outcome: probe::DirectOutcome,
        ) {
            let context = HandlerCtx {
                sender: &self.sender,
                endpoint: &self.endpoint,
                mesh: &self.mesh,
                author: &self.author,
                identity: &self.identity,
                our_pubkey: self.identity.author_key(),
                max_connections: 16,
                rendezvous_id: params.id,
                external_msg_tx: None,
                sink: &self.sink,
            };
            probe::on_outcome(outcome, &mut self.state, &context).await;
        }

        /// The graft of a proven `peer`, at a member that wants `max_connections` links.
        async fn graft_proven(
            &mut self,
            params: &beacon::RendezvousParams,
            peer: iroh::EndpointId,
            max_connections: usize,
        ) {
            let context = HandlerCtx {
                sender: &self.sender,
                endpoint: &self.endpoint,
                mesh: &self.mesh,
                author: &self.author,
                identity: &self.identity,
                our_pubkey: self.identity.author_key(),
                max_connections,
                rendezvous_id: params.id,
                external_msg_tx: None,
                sink: &self.sink,
            };
            probe::graft_proven(&mut self.state, &context, peer).await;
        }

        async fn claim(&mut self, params: &beacon::RendezvousParams) {
            let book = lookup::address_book(&self.endpoint);
            let claimed = claim::claim(params, &self.endpoint, &book, &mut self.rendezvous).await;
            assert!(claimed, "the member claims the rendezvous");
        }

        /// [`Self::claim`], then wait until the new beacon is connected to its relay. A claim returns
        /// before that, and a relay serves the connection of an id that it registered last (while that
        /// one is connected), so 2 claims in a row reach the relay in either order unless each one
        /// waits.
        async fn claim_and_reach_the_relay(&mut self, params: &beacon::RendezvousParams) {
            self.claim(params).await;
            let held = self
                .rendezvous
                .as_ref()
                .expect("the beacon that was claimed");
            time::timeout(Duration::from_secs(5), held.endpoint.online())
                .await
                .expect("the beacon reaches its relay");
        }

        /// The probe of the holder, as the loop runs it: ask who serves the id on the own rung from a
        /// throwaway endpoint, then give the answer to the contest.
        async fn ask_and_apply(&mut self, params: &beacon::RendezvousParams) {
            use iroh::endpoint::presets;
            use iroh::{EndpointAddr, RelayMode};

            let rung = params.bootstrap_relay.clone().expect("a rung");
            let prober: iroh::Endpoint = iroh::Endpoint::builder(presets::Minimal)
                .relay_mode(RelayMode::custom([rung.clone()]))
                .bind()
                .await
                .expect("a prober");
            let target = EndpointAddr::new(params.id).with_relay_url(rung);
            let answer =
                beacon::ask_who(&prober, target, self.endpoint.id(), tuning::HEAL_PROBE).await;
            prober.close().await;
            self.apply(params, answer).await;
        }

        /// The answer of the probe of the holder, given to the contest as the loop gives it.
        async fn apply(&mut self, params: &beacon::RendezvousParams, answer: beacon::WhoAnswer) {
            self.apply_as(CoHostPolicy::EagerProbed, params, answer)
                .await;
        }

        /// [`Self::apply`] as the loop runs it: a claim again binds off the loop, and its end comes later. With `ends`,
        /// the old beacon ends by itself before that.
        async fn apply_off_loop(
            &mut self,
            params: &beacon::RendezvousParams,
            answer: beacon::WhoAnswer,
            ends: bool,
        ) {
            let context = HandlerCtx {
                sender: &self.sender,
                endpoint: &self.endpoint,
                mesh: &self.mesh,
                author: &self.author,
                identity: &self.identity,
                our_pubkey: self.identity.author_key(),
                max_connections: 16,
                rendezvous_id: params.id,
                external_msg_tx: None,
                sink: &self.sink,
            };
            let arm = super::CohostArm {
                policy: CoHostPolicy::EagerProbed,
                params,
                started: clock::Instant::now(),
            };
            let (state, held) = (&mut self.state, &mut self.rendezvous);
            let mut bind = None;
            let answered = super::apply_holder_answer_with_bind(
                state, &context, &arm, held, &mut bind, answer,
            );
            let _policy = Box::pin(answered).await;
            if bind.is_some() {
                if ends {
                    end_by_itself(held.as_ref().expect("the old beacon")).await;
                }
                let bound = beacon::bind_outcome(&mut bind).await;
                super::apply_bind_outcome(state, &context, &arm, held, &mut Vec::new(), bound);
            }
        }

        /// The beacon ends by itself, and the same walk of the ladder binds the next one.
        async fn end_and_bind_the_next(&mut self, params: &beacon::RendezvousParams) {
            let ended = self.rendezvous.as_ref().expect("the beacon that ends");
            let endpoint = ended.endpoint.clone();
            end_by_itself(ended).await;
            let walked = beacon::walk_ladder(
                params,
                &self.endpoint,
                &self.state.address_book,
                &mut self.rendezvous,
                None,
                &mut None,
                &mut self.state.rungs,
            )
            .await;
            assert_eq!(walked, beacon::Held::Claimed, "the next beacon is bound");
            while !endpoint.is_closed() {
                time::sleep(Duration::from_millis(1)).await;
            }
        }

        async fn close(&mut self) {
            if let Some(held) = self.rendezvous.take() {
                held.shed_and_wait().await;
            }
            super::wait_for_shed_close(&mut self.state).await;
            self.endpoint.close().await;
        }

        /// [`Self::apply`] for a node of the policy `policy`; it gives the policy that the node has
        /// after the answer.
        async fn apply_as(
            &mut self,
            policy: CoHostPolicy,
            params: &beacon::RendezvousParams,
            answer: beacon::WhoAnswer,
        ) -> CoHostPolicy {
            let context = HandlerCtx {
                sender: &self.sender,
                endpoint: &self.endpoint,
                mesh: &self.mesh,
                author: &self.author,
                identity: &self.identity,
                our_pubkey: self.identity.author_key(),
                max_connections: 16,
                rendezvous_id: params.id,
                external_msg_tx: None,
                sink: &self.sink,
            };
            let arm = super::CohostArm {
                policy,
                params,
                started: clock::Instant::now(),
            };
            super::apply_holder_answer(
                &mut self.state,
                &context,
                &arm,
                &mut self.rendezvous,
                answer,
            )
            .await
        }

        /// The end of a bind off the loop, given as the loop gives it.
        async fn finish_bind(
            &mut self,
            params: &beacon::RendezvousParams,
            outcome: beacon::BindOutcome,
        ) {
            let context = HandlerCtx {
                sender: &self.sender,
                endpoint: &self.endpoint,
                mesh: &self.mesh,
                author: &self.author,
                identity: &self.identity,
                our_pubkey: self.identity.author_key(),
                max_connections: 16,
                rendezvous_id: params.id,
                external_msg_tx: None,
                sink: &self.sink,
            };
            let arm = super::CohostArm {
                policy: CoHostPolicy::Eager,
                params,
                started: clock::Instant::now(),
            };
            let mut closes = Vec::new();
            super::apply_bind_outcome(
                &mut self.state,
                &context,
                &arm,
                &mut self.rendezvous,
                &mut closes,
                outcome,
            );
            super::wait_for_prober_closes(closes).await;
        }

        fn sockets(&self) -> Vec<net::SocketAddr> {
            self.rendezvous
                .as_ref()
                .map(|held| held.endpoint.bound_sockets())
                .unwrap_or_default()
        }
    }

    /// **The count of claims against a rival survives a claim again, so the bound acts.**
    ///
    /// On a relay that keeps the older claim served, a holder with the lower id reads the same rival
    /// each period. It claims again `CLAIMS_BEFORE_YIELD` times, and then yields. If a claim reset the
    /// count, it would claim for ever and the 2 groups would never merge.
    #[test]
    fn a_holder_that_keeps_reading_the_same_higher_rival_yields_after_its_claims() {
        use crate::lookup::test_relay;
        use crate::protocol::meshes::{LookupOpts, RelayChoice};

        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (relay, _server) = test_relay::spawn_plain().await.expect("a local relay");
            let mut params = public_params();
            params.lookups = LookupOpts::new(RelayChoice::Custom(vec![relay.clone()]));
            params.bootstrap_relay = Some(relay);
            let mut holder = Member::new(&params).await;
            holder.claim(&params).await;
            let mut rival = iroh::SecretKey::generate().public();
            while rival < holder.endpoint.id() {
                rival = iroh::SecretKey::generate().public();
            }
            let answer = beacon::WhoAnswer::Rival(rival, beacon::BeaconNumber(1));

            let first = holder.sockets();
            holder.apply(&params, answer).await;
            assert!(
                holder.rendezvous.is_some(),
                "the first read: claim again, not yield"
            );
            let second = holder.sockets();
            assert_ne!(first, second, "the first read made a new claim");
            holder.apply(&params, answer).await;
            assert!(
                holder.rendezvous.is_some(),
                "the second read: claim again, not yield"
            );
            assert_ne!(second, holder.sockets(), "the second read made a new claim");
            holder.apply(&params, answer).await;
            assert!(
                holder.rendezvous.is_none(),
                "the third read of the same rival: the holder yields"
            );
            super::wait_for_shed_close(&mut holder.state).await;
            holder.endpoint.close().await;
        });
    }

    /// **A holder with no relay rung publishes its record again, and keeps its beacon.**
    ///
    /// 3 `Unknown` answers make the contest say `ClaimAgain`. With no relay rung the claim is the record
    /// of the id, so the holder publishes it again from the same endpoint: the sockets of the beacon
    /// stay, no link drops, and the log says that the record was published again.
    #[test]
    fn a_holder_with_no_relay_rung_publishes_again_and_keeps_its_beacon() {
        let (capture, _guard) = testing::LogCapture::start(tracing::Level::INFO);
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let params = public_params();
            let mut holder = Member::new(&params).await;
            holder.claim(&params).await;
            let node = holder.endpoint.id().fmt_short().to_string();
            let unknown = beacon::WhoAnswer::Unknown(beacon::Cause::NoConnection);
            let before = holder.sockets();

            holder.apply(&params, unknown).await;
            holder.apply(&params, unknown).await;
            holder.apply(&params, unknown).await;

            assert!(holder.rendezvous.is_some(), "the holder keeps its beacon");
            assert_eq!(
                before,
                holder.sockets(),
                "the third unknown answer made a new beacon: the record was not published again"
            );
            let logs = capture.text();
            assert!(
                logs.lines().any(|logged| {
                    logged.contains("beacon record published again") && logged.contains(&node)
                }),
                "no line says that the record was published again: {logs}"
            );
            let held = holder.rendezvous.take().expect("the beacon");
            held.shed_and_wait().await;
            holder.endpoint.close().await;
        });
    }

    /// **A claim again tracks the close of the old beacon, so that a shutdown waits for it.**
    ///
    /// On a relay the holder binds a new beacon and closes the old one in the same step. The close of
    /// the old endpoint is bounded and takes up to about 3 s; a run that ends before it is done leaves
    /// the endpoint dropped without a close. The other 2 ways to shed a beacon keep the receiver of the
    /// close in `beacon_closing`, and the end of the run waits for it: this one must do the same.
    #[test]
    fn a_claim_again_keeps_the_close_of_the_old_beacon_for_the_end_of_the_run() {
        use crate::lookup::test_relay;
        use crate::protocol::meshes::{LookupOpts, RelayChoice};

        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (relay, _server) = test_relay::spawn_plain().await.expect("a local relay");
            let mut params = public_params();
            params.lookups = LookupOpts::new(RelayChoice::Custom(vec![relay.clone()]));
            params.bootstrap_relay = Some(relay);
            let mut holder = Member::new(&params).await;
            holder.claim(&params).await;
            let old: iroh::Endpoint = holder
                .rendezvous
                .as_ref()
                .expect("a beacon")
                .endpoint
                .clone();
            let unknown = beacon::WhoAnswer::Unknown(beacon::Cause::NoConnection);
            let before = holder.sockets();

            holder.apply(&params, unknown).await;
            holder.apply(&params, unknown).await;
            holder.apply(&params, unknown).await;

            assert_ne!(before, holder.sockets(), "the third unknown claims again");
            assert!(
                holder.state.beacon_closing.is_some(),
                "the close of the old beacon is not tracked: the end of the run cannot wait for it"
            );
            super::wait_for_shed_close(&mut holder.state).await;
            assert!(
                old.is_closed(),
                "the end of the run waited for the close, and the old endpoint is still open"
            );
            let held = holder.rendezvous.take().expect("the beacon");
            held.shed_and_wait().await;
            holder.endpoint.close().await;
        });
    }

    /// **A claim whose bind ends while the answer of a door holds it is dropped.** The holder that the door named is
    /// on its way.
    #[test]
    fn a_claim_that_binds_in_the_hold_of_a_door_makes_no_beacon() {
        use crate::lookup::test_relay;
        use crate::protocol::meshes::{LookupOpts, RelayChoice};

        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (relay, _server) = test_relay::spawn_plain().await.expect("a local relay");
            let mut params = public_params();
            params.lookups = LookupOpts::new(RelayChoice::Custom(vec![relay.clone()]));
            params.bootstrap_relay = Some(relay);
            for holds in [false, true] {
                let mut member = Member::new(&params).await;
                if holds {
                    a_door_names_a_holder(&mut member.state);
                }
                let built =
                    beacon::build_public_rendezvous_endpoint(&params, member.endpoint.id()).await;
                assert!(built.is_some(), "the bind ends");
                let outcome = beacon::BindOutcome {
                    kind: beacon::BindKind::Claim,
                    built,
                    stale: false,
                };

                member.finish_bind(&params, outcome).await;

                assert_eq!(
                    member.rendezvous.is_none(),
                    holds,
                    "held by a door {holds}: no beacon"
                );
                if let Some(beacon) = member.rendezvous.take() {
                    beacon.shed_and_wait().await;
                }
                member.endpoint.close().await;
            }
        });
    }

    /// **A rebind that the loop finishes keeps the doors of the beacon, and opens no second set.**
    #[test]
    fn a_rebind_that_the_loop_finishes_keeps_the_doors() {
        use crate::beacon::door_tests::{
            ANSWERS, OPENS, client, connect, door_of, knock, mesh_with, relays,
        };

        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (urls, _servers) = relays(2).await;
            let mesh = mesh_with(&urls);
            let (knocks, _queue) = mpsc::channel(32);
            let mut params = public_params();
            params.doors = beacon::DoorPlan::of(&mesh, knocks);
            let mut holder = Member::new(&params).await;
            holder.claim(&params).await;
            let joiner = client(&urls[0], &urls).await;
            let holder_id = holder.endpoint.id();
            for url in &urls {
                let answer = knock(&joiner, door_of(&mesh, url), OPENS).await;
                assert_eq!(answer, Some(holder_id), "up on {url}");
            }
            // A door that closed and opened again would have closed these.
            let mut held = Vec::new();
            for url in &urls {
                let connection = connect(&joiner, door_of(&mesh, url), ANSWERS).await;
                held.push(connection.expect("a connection that the door holds"));
            }
            let before = holder.sockets();

            let built = beacon::build_public_rendezvous_endpoint(&params, holder_id).await;
            let outcome = beacon::BindOutcome {
                kind: beacon::BindKind::Rebind,
                built,
                stale: false,
            };
            holder.finish_bind(&params, outcome).await;

            assert_ne!(before, holder.sockets(), "the beacon is a new one");
            super::wait_for_shed_close(&mut holder.state).await;
            assert!(
                held.iter()
                    .all(|connection| connection.close_reason().is_none()),
                "no door was closed"
            );
            for url in &urls {
                let answer = knock(&joiner, door_of(&mesh, url), ANSWERS).await;
                assert_eq!(answer, Some(holder_id), "answers on {url} after the rebind");
            }
            assert_eq!(params.doors.opened(), 1, "no second set was opened");
            joiner.close().await;
            let beacon = holder.rendezvous.take().expect("the beacon");
            beacon.shed_and_wait().await;
            holder.endpoint.close().await;
        });
    }

    /// **A claim does not clear the count of answers with no proof.**
    ///
    /// 2 `Unknown`, a claim that the funnel of every claim sees, and 1 more `Unknown` make 3 in a
    /// row: the holder claims again, as if the claim had not come between.
    #[test]
    fn a_claim_between_unknown_answers_does_not_clear_their_count() {
        use crate::lookup::test_relay;
        use crate::protocol::meshes::{LookupOpts, RelayChoice};

        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (relay, _server) = test_relay::spawn_plain().await.expect("a local relay");
            let mut params = public_params();
            params.lookups = LookupOpts::new(RelayChoice::Custom(vec![relay.clone()]));
            params.bootstrap_relay = Some(relay);
            let mut holder = Member::new(&params).await;
            holder.claim(&params).await;
            let unknown = beacon::WhoAnswer::Unknown(beacon::Cause::NoConnection);
            let before = holder.sockets();

            holder.apply(&params, unknown).await;
            holder.apply(&params, unknown).await;
            assert_eq!(before, holder.sockets(), "2 unknown answers claim nothing");
            super::arm_holder_probe(&mut holder.state, CoHostPolicy::EagerProbed, &params);
            holder.apply(&params, unknown).await;

            assert_ne!(
                before,
                holder.sockets(),
                "the third unknown answer in a row claims again"
            );
            let held = holder.rendezvous.take().expect("the beacon");
            held.shed_and_wait().await;
            holder.endpoint.close().await;
        });
    }

    /// What starts a state anew that the answer of an ask goes to.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Anew {
        /// The rung changes, and the beacon is shed.
        Rehome,
        /// The beacon moves to another rung in place, and serves on.
        Moved,
        /// The process slept, and no heal tick has run since.
        Sleep,
        /// The process was frozen.
        Freeze,
        /// The link to the rendezvous comes up.
        LinkUp,
        /// The link to the rendezvous goes down.
        LinkDown,
        /// The word of the last holder that is known ends.
        LastWord,
        /// The holder yields to a rival.
        Yield,
        /// The holder sheds its beacon.
        Shed,
        /// The beacon ended by itself, and the same walk of the ladder binds the next one.
        NextClaim,
    }

    impl Anew {
        const EACH: [Self; 10] = [
            Self::Rehome,
            Self::Moved,
            Self::Sleep,
            Self::Freeze,
            Self::LinkUp,
            Self::LinkDown,
            Self::LastWord,
            Self::Yield,
            Self::Shed,
            Self::NextClaim,
        ];

        /// The asks whose answer still counts after it.
        fn keeps(self) -> &'static [beacon::ProbePurpose] {
            use beacon::ProbePurpose::{BeforeClaim, OfHolder, OfLaterRung};
            match self {
                Self::Rehome | Self::Yield | Self::Shed => &[],
                // A member that holds a beacon asks nothing before a claim, so the first ask of these 2
                // cannot run. The holder that was found on a later relay is still there.
                Self::Moved | Self::NextClaim => &[BeforeClaim, OfLaterRung],
                Self::Sleep | Self::Freeze => &[OfLaterRung],
                // A holder links to its own rendezvous too, so the link says nothing about its beacon.
                Self::LinkUp | Self::LinkDown | Self::LastWord => &[OfHolder, OfLaterRung],
            }
        }
    }

    /// An app that takes no part in what a test looks at.
    struct NoApp;

    #[async_trait::async_trait]
    impl NodeApp for NoApp {
        fn classify(&self, _message: &Authored) -> AppClass {
            AppClass::VALID
        }

        async fn on_app_frame(
            &mut self,
            _frame: InboundApp<'_>,
            _state: &mut state::EventLoopState,
            _ctx: &HandlerCtx<'_>,
        ) -> bool {
            false
        }
    }

    impl Member {
        /// `anew` happens, through the code that the loop runs for it.
        async fn meet(&mut self, params: &mut beacon::RendezvousParams, anew: Anew) {
            use crate::daemon::event_loop::tick_gap::TickGap;
            use crate::daemon::heal;
            use iroh_gossip::api::Event;

            let now = clock::Instant::now();
            let from = self.rendezvous.as_ref().map(|held| held.generation);
            let rung = |change| lookup::RungDecision {
                from,
                rung: Some("https://second.invalid/".parse().expect("a test URL")),
                change,
            };
            let context = HandlerCtx {
                sender: &self.sender,
                endpoint: &self.endpoint,
                mesh: &self.mesh,
                author: &self.author,
                identity: &self.identity,
                our_pubkey: self.identity.author_key(),
                max_connections: 16,
                rendezvous_id: params.id,
                external_msg_tx: None,
                sink: &self.sink,
            };
            let state = &mut self.state;
            let held = &mut self.rendezvous;
            match anew {
                Anew::Rehome => {
                    let decision = rung(lookup::RungChange::Rehome);
                    heal::apply_rung_change(state, params, held, decision);
                }
                Anew::Moved => {
                    let decision = rung(lookup::RungChange::Moved);
                    heal::apply_rung_change(state, params, held, decision);
                }
                Anew::Sleep => {
                    state.heal_anchor.wall = state.heal_anchor.wall - Duration::from_hours(1);
                }
                Anew::Freeze => {
                    let gap = TickGap {
                        mono: Duration::ZERO,
                        wall: Duration::from_hours(1),
                    };
                    heal::run_heal(gap, state, &context, params, held.as_mut(), &mut None).await;
                }
                Anew::LinkUp => {
                    let event = Some(Ok(Event::NeighborUp(params.id)));
                    gossip::handle_gossip_event(event, state, &mut NoApp, &context).await;
                }
                Anew::LinkDown => {
                    let event = Some(Ok(Event::NeighborDown(params.id)));
                    gossip::handle_gossip_event(event, state, &mut NoApp, &context).await;
                }
                Anew::LastWord => {
                    state.forget_key(protocol::AuthorKey::from(HOLDER_KEY));
                    state.note_known_holder(now);
                }
                Anew::Yield => {
                    let arm = super::CohostArm {
                        policy: CoHostPolicy::Eager,
                        params,
                        started: now,
                    };
                    super::release_to_rival(state, &arm, held);
                }
                Anew::Shed => super::shed_beacon(state, params, held),
                Anew::NextClaim => Box::pin(self.end_and_bind_the_next(params)).await,
            }
        }

        /// A member that knows a holder, as the word of one that ends needs.
        fn knows_a_holder(&mut self) {
            let key = protocol::AuthorKey::from(HOLDER_KEY);
            let now = clock::Instant::now();
            self.state.heard.insert(key, now);
            self.state.note_rival_beacon_flag(
                testing::endpoint_id(5),
                key,
                testing::endpoint_id(7),
                RivalFlag {
                    proven: true,
                    held: true,
                },
                now,
            );
            self.state.note_known_holder(now);
        }

        /// The ask for each reason that starts now.
        fn asks(&self) -> [beacon::Ask; 3] {
            let held = self.rendezvous.as_ref().expect("the beacon of the member");
            [
                self.state.claim_readings.ask(),
                held.contest.ask(),
                self.state.later_rungs.ask(),
            ]
        }

        /// `answer` comes for `ask`, and the loop reads it.
        async fn read(
            &self,
            ask: beacon::Ask,
            answer: beacon::WhoAnswer,
        ) -> Option<(beacon::ProbePurpose, beacon::WhoAnswer)> {
            let mut probe = Some(beacon::RivalProbe::answered(ask, answer));
            super::awaited_answer(
                beacon::probe_outcome_closed(&mut probe).await,
                &self.state,
                self.rendezvous.as_ref(),
                &mut beacon::HolderProber::default(),
                &mut Vec::new(),
            )
        }
    }

    /// **An answer counts only for the state that its ask started for.**
    ///
    /// An answer comes seconds after its ask. When the state that it goes to started anew in that time,
    /// the answer says nothing about the new one. Each other answer still counts.
    #[test]
    fn an_answer_counts_only_for_the_state_that_its_ask_started_for() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            ::habilis_network_test_tracing::expect_warn(
                "habilis_network::gossip",
                "rendezvous re-graft request failed",
            );
            ::habilis_network_test_tracing::expect_warn(
                "habilis_network::gossip",
                "presence/plumbing broadcast failed",
            );
            ::habilis_network_test_tracing::expect_warn(
                "habilis_network::gossip",
                "heal: hard re-bootstrap edge",
            );
            let answer = beacon::WhoAnswer::Unknown(beacon::Cause::NoConnection);
            let mut wrong = Vec::new();
            for anew in Anew::EACH {
                let mut params = public_params();
                let mut member = Member::new(&params).await;
                member.rendezvous = Some(beacon::Rendezvous::for_test(loopback_endpoint().await));
                member.knows_a_holder();
                let asks = member.asks();

                member.meet(&mut params, anew).await;

                for ask in asks {
                    let counts = member.read(ask, answer).await.is_some();
                    if counts != anew.keeps().contains(&ask.purpose) {
                        wrong.push((anew, ask.purpose, counts));
                    }
                }
                member.close().await;
            }
            assert_eq!(
                wrong,
                [],
                "the answers that count, and must not, or the other way"
            );
        });
    }

    /// **The answer of a later relay names the holder there, whatever our own beacon did by then.**
    ///
    /// It moved to another rung, the process was frozen, or it ended and the same turn bound the next one.
    /// The answer is still about the relay that was asked, so the member links to the holder on it.
    #[test]
    fn the_answer_of_a_later_relay_stays_true_when_our_beacon_changes() {
        use iroh::address_lookup::EndpointInfo;

        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                ::habilis_network_test_tracing::expect_warn(
                    "habilis_network::gossip",
                    "heal: hard re-bootstrap edge",
                );
                for anew in [Anew::Moved, Anew::Freeze, Anew::NextClaim] {
                    let mut params = public_params();
                    let mut member = Member::new(&params).await;
                    lookup_only_with_webrtc(&mut member);
                    let beacon = beacon::Rendezvous::for_test(loopback_endpoint().await);
                    member.rendezvous = Some(beacon);
                    let (proven, mut verdicts) = mpsc::unbounded_channel();
                    member.state.direct_proven = proven;
                    let mut now = clock::Instant::now();
                    ask_the_second_relay(&mut member.state, &unserved_list(), &mut now);
                    let ask = member.state.later_rungs.ask();
                    let holder = iroh::SecretKey::generate().public();
                    let there = beacon::WhoAnswer::Rival(holder, beacon::BeaconNumber(1));

                    member.meet(&mut params, anew).await;
                    let read = member.read(ask, there).await;
                    let (_purpose, answer) = read.expect("the answer still counts");
                    member.apply_later(&params, answer).await;

                    let waits = member.state.later_rungs.join_wanted.contains(&holder);
                    let known = member.state.address_book.info_of(holder);
                    let relays = known.map(EndpointInfo::into_endpoint_addr);
                    let on_the_asked = relays.is_some_and(|address| {
                        address.relay_urls().any(|url| *url == unserved_list()[1])
                    });
                    let _verdict = time::timeout(Duration::from_secs(30), verdicts.recv()).await;
                    member.state.webrtc_admission.close();
                    member.close().await;
                    assert!(waits, "the member does not want the link after {anew:?}");
                    assert!(
                        on_the_asked,
                        "the holder is not dialled on the relay that was asked, after {anew:?}"
                    );
                }
            },
        );
    }

    /// Each place that starts an ask starts it for the state that its answer goes to.
    #[test]
    fn each_ask_starts_for_the_state_that_its_answer_goes_to() {
        use crate::lookup::test_relay;

        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            ::habilis_network_test_tracing::expect_warn(
                "habilis_network::gossip",
                "rendezvous re-graft request failed",
            );
            let (first, _first) = test_relay::spawn_plain().await.expect("a local relay");
            let (second, _second) = test_relay::spawn_plain().await.expect("a local relay");
            let list = [first, second];
            let mut params = public_params();
            params.lookups = meshes::LookupOpts::new(meshes::RelayChoice::Custom(list.to_vec()));
            params.bootstrap_relay = list.first().cloned();
            let mut member = Member::new(&params).await;
            let node = member.endpoint.id();
            let held = beacon::Rendezvous::for_test(loopback_endpoint().await);
            let started = clock::Instant::now();
            let arm = super::CohostArm {
                policy: CoHostPolicy::EagerProbed,
                params: &params,
                started,
            };
            let (mut before_claim, mut of_holder, mut of_later_rung) = (None, None, None);

            let context = HandlerCtx {
                sender: &member.sender,
                endpoint: &member.endpoint,
                mesh: &member.mesh,
                author: &member.author,
                identity: &member.identity,
                our_pubkey: member.identity.author_key(),
                max_connections: 16,
                rendezvous_id: params.id,
                external_msg_tx: None,
                sink: &member.sink,
            };
            let state = &mut member.state;
            state.arm_reclaim(started);
            let (unheld, unbound) = (&mut None, &mut None);
            super::maybe_reclaim(state, &context, &arm, unheld, &mut before_claim, unbound).await;
            state.next_holder_probe = Some(started);
            super::start_holder_probe_if_due(
                state,
                &arm,
                Some(&held),
                &mut of_holder,
                &mut beacon::HolderProber::default(),
                &mut Vec::new(),
                node,
            )
            .await;
            let long_ago = started.checked_sub(tuning::LATER_RUNG_ASK_INTERVAL);
            let first_ask = long_ago.expect("the clock is older than one interval");
            let early = state.later_rungs.take_due(&list, list.first(), first_ask);
            super::start_later_rung_probe_if_due(state, &arm, true, &mut of_later_rung, node).await;

            let mut started_for = Vec::new();
            for probe in [&before_claim, &of_holder, &of_later_rung] {
                started_for.push(probe.as_ref().map(|running| running.ask));
            }
            let running: Vec<beacon::RivalProbe> = [before_claim, of_holder, of_later_rung]
                .into_iter()
                .flatten()
                .collect();
            for probe in running {
                probe.abort_and_close().await;
            }
            member.rendezvous = Some(held);
            let of_now = member.asks();
            member.close().await;
            assert_eq!(early, None, "the first call only arms the ask");
            assert_eq!(
                started_for,
                of_now.map(Some),
                "each ask starts, and for the state of now"
            );
        });
    }

    /// An ask that nothing awaits any more ends at once: its place is free for the next one, and its
    /// endpoint closes. A state that starts anew again and again leaves no row of finished closes. An
    /// ask that is awaited goes on.
    #[test]
    fn an_ask_that_nothing_awaits_ends_and_frees_its_place() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let mut params = public_params();
            params.bootstrap_relay = unserved_list().first().cloned();
            let node = iroh::SecretKey::generate().public();
            let mut state = testing::fresh_state();
            let mut kept = beacon::HolderProber::default();
            let mut closes = Vec::new();
            let mut most = 0;
            for _ in 0..4 {
                let ask = state.claim_readings.ask();
                let mut probe = beacon::spawn_rival_probe(&params, node, ask).await;
                let endpoints = probe.as_ref().map(|running| running.endpoints.clone());
                let endpoints = endpoints.expect("an ask");

                super::end_an_ask_not_awaited(&mut probe, &state, None, &mut kept, &mut closes);
                assert!(probe.is_some(), "an ask that is awaited goes on");
                state.forget_rendezvous_verdict();
                super::end_an_ask_not_awaited(&mut probe, &state, None, &mut kept, &mut closes);

                assert!(probe.is_none(), "the next ask can start");
                most = most.max(closes.len());
                let every_close = async {
                    for endpoint in &endpoints {
                        endpoint.closed().await;
                    }
                };
                time::timeout(tuning::RENDEZVOUS_CLOSE, every_close)
                    .await
                    .expect("the endpoint of the ask closes");
                // The task tells the end of the close after the endpoint is closed.
                time::sleep(Duration::from_millis(100)).await;
            }
            super::wait_for_prober_closes(closes).await;
            assert_eq!(
                most, 1,
                "a close that is done leaves the list at the next one"
            );
        });
    }

    /// The endpoint that the probe of the holder keeps, and the one that an ask gives back, close with
    /// an answer that is dropped.
    #[test]
    fn a_dropped_answer_closes_the_endpoints_of_the_probe_of_the_holder() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let state = testing::fresh_state();
            let rung = unserved_list().first().cloned();
            let ended: beacon::HolderContest = beacon::HolderContest::default();
            let old = ended.ask();
            for kept in [true, false] {
                let endpoint = loopback_endpoint().await;
                let mut prober = beacon::HolderProber::default();
                let mut closes = Vec::new();
                if kept {
                    prober.store(rung.clone(), endpoint.clone(), &mut closes);
                } else {
                    let slot = prober.prepare(rung.as_ref(), &mut closes);
                    let beacon::ProberSlot::Bind(back) = slot else {
                        panic!("an endpoint is kept, and none was given");
                    };
                    let given = back.send((rung.clone(), endpoint.clone()));
                    assert!(given.is_ok(), "the ask gives its endpoint back");
                }
                let mut probe = Some(beacon::RivalProbe::answered(old, beacon::WhoAnswer::Ours));
                let outcome = beacon::probe_outcome_closed(&mut probe).await;

                let read = super::awaited_answer(outcome, &state, None, &mut prober, &mut closes);

                super::wait_for_prober_closes(closes).await;
                assert_eq!(read, None, "no beacon awaits the answer");
                assert!(endpoint.is_closed(), "the endpoint is open, kept: {kept}");
            }
        });
    }

    /// **The next beacon after one that ended by itself starts a new contest.**
    ///
    /// A holder claims the rendezvous again 2 times against a rival with a higher id, and its beacon ends.
    /// The count was about that beacon, so the next one claims again and does not yield.
    #[test]
    fn the_beacon_after_one_that_ended_starts_a_new_contest() {
        use crate::lookup::test_relay;

        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (relay, _server) = test_relay::spawn_plain().await.expect("a local relay");
            let mut params = public_params();
            let custom = meshes::RelayChoice::Custom(vec![relay.clone()]);
            params.lookups = meshes::LookupOpts::new(custom);
            params.bootstrap_relay = Some(relay);
            let mut holder = Member::new(&params).await;
            holder.claim(&params).await;
            let rival = an_id_above(holder.endpoint.id());
            let answer = beacon::WhoAnswer::Rival(rival, beacon::BeaconNumber(1));
            holder.apply(&params, answer).await;
            holder.apply(&params, answer).await;
            assert!(holder.rendezvous.is_some(), "the holder claims 2 times");

            Box::pin(holder.end_and_bind_the_next(&params)).await;
            holder.apply(&params, answer).await;

            let holds = holder.rendezvous.is_some();
            holder.close().await;
            assert!(
                holds,
                "the next beacon yields for the answers to the one before"
            );
        });
    }

    /// **A claim again gives the contest to the new beacon.**
    ///
    /// A holder reads the same rival with a higher id each time. It binds a new beacon 2 times and then
    /// yields, whether the bind runs in the turn of the answer or off the loop. It is the same when the old beacon ends
    /// by itself during the bind: the claim again is the next claim of the same contest. An answer to an ask about an
    /// old beacon does not count for the new one.
    #[test]
    fn a_claim_again_gives_the_contest_to_the_new_beacon() {
        use crate::lookup::test_relay;

        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (relay, _server) = test_relay::spawn_plain().await.expect("a local relay");
            for (off_loop, ends) in [(false, false), (true, false), (true, true)] {
                let mut params = public_params();
                let custom = meshes::RelayChoice::Custom(vec![relay.clone()]);
                params.lookups = meshes::LookupOpts::new(custom);
                params.bootstrap_relay = Some(relay.clone());
                let mut holder = Member::new(&params).await;
                holder.claim(&params).await;
                let rival = an_id_above(holder.endpoint.id());
                let answer = beacon::WhoAnswer::Rival(rival, beacon::BeaconNumber(1));

                let mut beacons = Vec::new();
                let mut late = Vec::new();
                while let Some(held) = holder.rendezvous.as_ref()
                    && beacons.len() < 6
                {
                    assert_ne!(
                        beacons.last(),
                        Some(&held.generation),
                        "a new beacon is bound"
                    );
                    beacons.push(held.generation);
                    let asked = held.contest.ask();
                    if off_loop {
                        Box::pin(holder.apply_off_loop(&params, answer, ends)).await;
                    } else {
                        holder.apply(&params, answer).await;
                    }
                    late.push(holder.read(asked, answer).await);
                }

                holder.close().await;
                assert_eq!(
                    beacons.len(),
                    3,
                    "the holder yields after 2 new beacons, off the loop: {off_loop}, ended: {ends}"
                );
                assert!(
                    late.iter().all(Option::is_none),
                    "an answer about the old beacon counts for the new one, off the loop: {off_loop}"
                );
            }
        });
    }

    /// The task of `held` ends, and no path of the member let go of it.
    async fn end_by_itself(held: &beacon::Rendezvous) {
        held.task.abort();
        while !held.task.is_finished() {
            time::sleep(Duration::from_millis(1)).await;
        }
    }

    /// An id that loses the rendezvous against `own`.
    fn an_id_above(own: iroh::EndpointId) -> iroh::EndpointId {
        loop {
            let id = iroh::SecretKey::generate().public();
            if id > own {
                return id;
            }
        }
    }

    /// **Two holders of one rendezvous id end with one, and the lower id keeps it.**
    ///
    /// On a relay that serves the newest claim, in both orders of the first claims. A holder that is
    /// not served and has the lower id claims again, make before break; the other reads the rival and
    /// yields. The loop of asks is the one of the event loop, without its timers.
    #[test]
    fn two_holders_of_one_rendezvous_end_with_one_and_the_lower_id_keeps_it() {
        use crate::lookup::test_relay;
        use crate::protocol::meshes::{LookupOpts, RelayChoice};

        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            // The second claim of one id displaces the first on the relay, and the relay tells the
            // session that it displaced. A handover does the same by design.
            ::habilis_network_test_tracing::expect_warn(
                "iroh::socket::transports::relay::actor",
                "Another endpoint connected with the same endpoint id",
            );
            let (relay, _server) = test_relay::spawn_plain().await.expect("a local relay");
            for lower_claims_first in [true, false] {
                let mut params = public_params();
                params.lookups = LookupOpts::new(RelayChoice::Custom(vec![relay.clone()]));
                params.bootstrap_relay = Some(relay.clone());
                let first = Member::new(&params).await;
                let second = Member::new(&params).await;
                let (mut lower, mut higher) = if first.endpoint.id() < second.endpoint.id() {
                    (first, second)
                } else {
                    (second, first)
                };
                if lower_claims_first {
                    lower.claim_and_reach_the_relay(&params).await;
                    higher.claim_and_reach_the_relay(&params).await;
                } else {
                    higher.claim_and_reach_the_relay(&params).await;
                    lower.claim_and_reach_the_relay(&params).await;
                }

                let mut rounds = 0;
                let mut claimed_again = 0;
                while lower.rendezvous.is_some() && higher.rendezvous.is_some() {
                    assert!(rounds < 6, "the contest did not end in 6 rounds");
                    let before = lower.rendezvous.as_ref().map(|held| held.endpoint.clone());
                    lower.ask_and_apply(&params).await;
                    // A node has 1 live endpoint of the id after a claim again: the old one closed in
                    // the same step as the new one bound.
                    if let (Some(old), Some(held)) = (before, lower.rendezvous.as_ref())
                        && old.bound_sockets() != held.endpoint.bound_sockets()
                    {
                        for _ in 0..100 {
                            if old.is_closed() {
                                break;
                            }
                            time::sleep(Duration::from_millis(50)).await;
                        }
                        assert!(
                            old.is_closed(),
                            "the old endpoint closed after the claim again"
                        );
                        assert!(!held.endpoint.is_closed(), "the new endpoint is live");
                        // As after the first claims: the new beacon must reach the relay before the
                        // next ask, or the relay can still serve the rival and the lower id claims again.
                        time::timeout(Duration::from_secs(5), held.endpoint.online())
                            .await
                            .expect("the beacon of the claim again reaches its relay");
                        claimed_again += 1;
                    }
                    higher.ask_and_apply(&params).await;
                    rounds += 1;
                }
                assert_eq!(
                    claimed_again,
                    u32::from(lower_claims_first),
                    "the lower id claims again once, when it is not served"
                );
                assert!(
                    lower.rendezvous.is_some(),
                    "the lower id keeps the rendezvous (it claimed first: {lower_claims_first})"
                );
                assert!(
                    higher.rendezvous.is_none(),
                    "the higher id yielded (the lower claimed first: {lower_claims_first})"
                );
                // The node that claimed again closed its old endpoint: one endpoint of the id.
                let held = lower.rendezvous.take().expect("the beacon of the lower id");
                held.shed_and_wait().await;
                super::wait_for_shed_close(&mut higher.state).await;
                lower.endpoint.close().await;
                higher.endpoint.close().await;
            }
        });
    }

    /// A member that knows a holder and holds nothing does not probe to claim: its own shed makes
    /// the shared id read free for a moment, and a claim on that reading stands up the second
    /// holder again. The holder's `PeerInfo` without the flag ends it.
    #[test]
    fn a_known_holder_keeps_us_from_probing_to_claim() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = testing::fresh_state();
        let own = iroh::SecretKey::generate().public();
        let holder = iroh::SecretKey::generate().public();
        let now = clock::Instant::now();
        assert!(
            super::may_probe_to_claim(&state, now),
            "no holder known: probe"
        );
        state
            .heard
            .insert(protocol::AuthorKey::from([9u8; 32]), now);

        state.note_rival_beacon_flag(
            own,
            protocol::AuthorKey::from([9u8; 32]),
            holder,
            RivalFlag {
                proven: true,
                held: true,
            },
            now,
        );
        assert!(!super::may_probe_to_claim(&state, now), "a holder is known");

        state.note_rival_beacon_flag(
            own,
            protocol::AuthorKey::from([9u8; 32]),
            holder,
            RivalFlag {
                proven: true,
                held: false,
            },
            now,
        );
        assert!(
            super::may_probe_to_claim(&state, now),
            "it let go: probe again"
        );
    }

    /// A door names a holder outside of the mesh of `state`, and the answer holds the claim.
    fn a_door_names_a_holder(state: &mut state::EventLoopState) {
        let answer = beacon::DoorAnswer {
            holder: testing::endpoint_id(2),
            room: beacon::HolderRoom::Free,
        };
        door_links::take_door_answer(state, testing::endpoint_id(9), false, None, Some(answer));
        let now = clock::Instant::now();
        assert!(state.door_links.holds_claim(now), "no hold");
    }

    /// The holder that a door named is on its way, so the member does not probe to claim until the hold ends.
    #[test]
    fn the_answer_of_a_door_keeps_us_from_probing_to_claim() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = testing::fresh_state();
        let before = clock::Instant::now();
        assert!(
            super::may_probe_to_claim(&state, before),
            "before the answer"
        );

        a_door_names_a_holder(&mut state);

        let now = clock::Instant::now();
        assert!(!super::may_probe_to_claim(&state, now), "in the hold");
        let after = now + tuning::DOOR_CLAIM_HOLD;
        assert!(super::may_probe_to_claim(&state, after), "after the hold");
    }

    /// A probe that was already out when the holder became known reads the id as free. It must
    /// not decide a claim.
    #[test]
    fn a_probe_that_read_free_does_not_claim_while_a_holder_is_known() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = testing::fresh_state();
        let own = iroh::SecretKey::generate().public();
        let holder = iroh::SecretKey::generate().public();
        let now = clock::Instant::now();
        state
            .heard
            .insert(protocol::AuthorKey::from([9u8; 32]), now);
        assert!(
            !super::verdict_after_known_holders(false, &state, now),
            "a probe that reads free does not claim while a holder is known"
        );

        state.note_rival_beacon_flag(
            own,
            protocol::AuthorKey::from([9u8; 32]),
            holder,
            RivalFlag {
                proven: true,
                held: true,
            },
            now,
        );

        assert!(
            super::verdict_after_known_holders(false, &state, now),
            "free is read as held"
        );
        assert!(
            super::verdict_after_known_holders(true, &state, now),
            "the verdict after a known holder is still taken"
        );
    }

    /// The way of one member to a relay: a port that forwards to it until the way is cut.
    struct OwnWay {
        url: iroh::RelayUrl,
        forwards: task::JoinHandle<()>,
    }

    impl OwnWay {
        /// A way that holds each byte for `delay` in each direction.
        async fn to(relay: &iroh::RelayUrl, delay: Duration) -> Self {
            let listener = TcpListener::bind((net::Ipv4Addr::LOCALHOST, 0))
                .await
                .expect("a free loopback port");
            let port = listener.local_addr().expect("the bound address").port();
            let onward = (net::Ipv4Addr::LOCALHOST, relay.port().expect("a port"));
            let forwards = task::spawn(async move {
                let mut streams = task::JoinSet::new();
                while let Ok((near, _from)) = listener.accept().await {
                    streams.spawn(async move {
                        if let Ok(far) = TcpStream::connect(onward).await {
                            let (near_read, near_write) = near.into_split();
                            let (far_read, far_write) = far.into_split();
                            let there = carry(near_read, far_write, delay);
                            let back = carry(far_read, near_write, delay);
                            tokio::join!(there, back);
                        }
                    });
                }
            });
            let url: iroh::RelayUrl = format!("http://127.0.0.1:{port}/")
                .parse()
                .expect("a relay URL");
            Self { url, forwards }
        }

        async fn cut(self) {
            self.forwards.abort();
            let _ = self.forwards.await;
        }
    }

    /// Carry each byte of `from` into `into`, `delay` after it came.
    async fn carry(mut from: OwnedReadHalf, mut into: OwnedWriteHalf, delay: Duration) {
        let (held, mut due) = mpsc::unbounded_channel();
        let read = async move {
            let mut bytes = vec![0; 65536];
            while let Ok(count @ 1..) = from.read(&mut bytes).await {
                let _ = held.send((time::Instant::now() + delay, bytes[..count].to_vec()));
            }
        };
        let write = async move {
            while let Some((at, bytes)) = due.recv().await {
                time::sleep_until(at).await;
                let _ = into.write_all(&bytes).await;
            }
        };
        tokio::join!(read, write);
    }

    /// The answer of one ask before a claim, from the member with this `state`.
    async fn answer_of_one_ask(
        params: &beacon::RendezvousParams,
        state: &state::EventLoopState,
    ) -> beacon::WhoAnswer {
        let ask = state.claim_readings.ask();
        let mut probe = beacon::spawn_rival_probe(params, testing::endpoint_id(4), ask).await;
        assert!(probe.is_some(), "the ask starts");
        let (_ask, answer) = beacon::probe_outcome_closed(&mut probe).await.into_parts();
        answer
    }

    /// The gate that one ask before a claim gives to the member with this `state`.
    async fn gate_of_one_ask(
        params: &beacon::RendezvousParams,
        state: &mut state::EventLoopState,
    ) -> super::ClaimGate {
        let answer = answer_of_one_ask(params, state).await;
        let public = params.bind_ports.is_empty();
        super::gate_of_verdict(
            state,
            answer,
            clock::Instant::now(),
            clock::Instant::now(),
            Spread::new(0.0),
            true,
            public,
        )
    }

    /// A holder of a new rendezvous that lives on a relay of this host.
    struct LiveHolder {
        params: beacon::RendezvousParams,
        beacon: Option<beacon::Rendezvous>,
    }

    /// The params of the rendezvous of `secret` for a member whose only lookup is the relay `rung`.
    fn rendezvous_on(rung: iroh::RelayUrl, secret: iroh::SecretKey) -> beacon::RendezvousParams {
        beacon::RendezvousParams {
            id: secret.public(),
            secret,
            lookups: meshes::LookupOpts::new(meshes::RelayChoice::Custom(vec![rung.clone()])),
            bootstrap_relay: Some(rung),
            ..public_params()
        }
    }

    impl LiveHolder {
        async fn on(relay: iroh::RelayUrl) -> Self {
            let params = rendezvous_on(relay, iroh::SecretKey::generate());
            let holder = loopback_endpoint().await;
            let book = lookup::address_book(&holder);
            let mut beacon = None;
            assert!(
                claim::claim(&params, &holder, &book, &mut beacon).await,
                "the holder stands up"
            );
            Self { params, beacon }
        }

        /// The params of a member that reaches the relay of the holder over `rung`.
        fn asked_over(&self, rung: iroh::RelayUrl) -> beacon::RendezvousParams {
            rendezvous_on(rung, self.params.secret.clone())
        }

        /// Whether the holder served until now. It ends here.
        async fn served(mut self) -> bool {
            let Some(held) = self.beacon.take() else {
                return false;
            };
            let serves = !held.endpoint.is_closed();
            held.shed_and_wait().await;
            serves
        }
    }

    /// The test must see that the relay of an ask does not connect.
    fn expect_a_dead_relay() {
        ::habilis_network_test_tracing::expect_warn(
            "iroh::socket::transports::relay::actor",
            "Failed to connect to relay server",
        );
        ::habilis_network_test_tracing::expect_warn(
            "iroh::net_report::reportgen",
            "probe failed: Failed to run HTTPS probe",
        );
    }

    /// A relay that never answers: a port of this host that nobody listens on.
    fn dead_relay() -> iroh::RelayUrl {
        let url: Result<iroh::RelayUrl, _> = "http://127.0.0.1:9/".parse();
        url.expect("a relay URL")
    }

    /// **The time of an ask counts from the connection of its relay.** The relay of the asker connects after 2 round
    /// trips of its slow way, and the holder answers the dial after a third one: later than 1 budget from the start of
    /// the ask, and sooner than 1 budget from the connection of the relay.
    #[test]
    fn an_ask_over_a_slow_relay_finds_the_holder() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (relay, _server) = lookup::test_relay::spawn_plain()
                .await
                .expect("a local relay");
            let way = OwnWay::to(&relay, Duration::from_millis(900)).await;
            let holder = LiveHolder::on(relay).await;
            let asker = holder.asked_over(way.url.clone());
            let mut state = testing::fresh_state();

            let gate = gate_of_one_ask(&asker, &mut state).await;

            way.cut().await;
            assert!(holder.served().await, "the holder serves until the end");
            assert_eq!(
                gate,
                super::ClaimGate::StayPeer,
                "the ask over a slow way finds the holder"
            );
        });
    }

    /// Another program with the key of a rendezvous. It serves none of our protocols, so it refuses each dial.
    struct OtherProgram {
        endpoint: iroh::Endpoint,
        accepts: task::JoinHandle<()>,
    }

    impl OtherProgram {
        async fn on(relay: &iroh::RelayUrl, secret: &iroh::SecretKey) -> Self {
            let relays = iroh::RelayMap::from(relay.clone());
            let builder = iroh::Endpoint::builder(presets::Minimal)
                .secret_key(secret.clone())
                .relay_mode(iroh::RelayMode::Custom(relays));
            let served = vec![b"another-program/1".to_vec()];
            let bound = builder.clear_ip_transports().alpns(served).bind().await;
            let endpoint = bound.expect("the other program binds");
            endpoint.online().await;
            let listener = endpoint.clone();
            let accepts = task::spawn(async move {
                while let Some(incoming) = listener.accept().await {
                    let _ = incoming.await;
                }
            });
            Self { endpoint, accepts }
        }

        async fn stop(self) {
            self.endpoint.close().await;
            let _ = self.accepts.await;
        }
    }

    /// What an ask reads when the program at the id refuses it: over the relay itself, and over a way to that relay that
    /// holds each byte for `delay`.
    async fn answers_beside_another_program(
        delay: Duration,
    ) -> (beacon::WhoAnswer, beacon::WhoAnswer) {
        let (relay, _server) = lookup::test_relay::spawn_plain()
            .await
            .expect("a local relay");
        let near = rendezvous_on(relay.clone(), iroh::SecretKey::generate());
        let program = OtherProgram::on(&relay, &near.secret).await;
        let way = OwnWay::to(&relay, delay).await;
        let far = rendezvous_on(way.url.clone(), near.secret.clone());
        let state = testing::fresh_state();

        let answers = (
            answer_of_one_ask(&near, &state).await,
            answer_of_one_ask(&far, &state).await,
        );

        way.cut().await;
        program.stop().await;
        answers
    }

    /// **A refusal is a word of the far side, so it proves a way to it.** Over a fast relay the refusal is back before
    /// the asker knows that its relay is connected. It is a refusal then too, and not an ask with no way.
    #[test]
    fn an_ask_that_another_program_refuses_reads_a_refusal() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let answers =
                Box::pin(answers_beside_another_program(Duration::from_millis(200))).await;

            let refused = beacon::WhoAnswer::Unknown(beacon::Cause::DialOrAlpnRefused);
            assert_eq!(
                answers,
                (refused, refused),
                "the refusal over a fast relay, and over a slow one"
            );
        });
    }

    /// **A joiner beside another program that refuses our protocol takes the role.** It claims at the first heal tick
    /// after its grace: the refusals went on for long enough by then.
    #[test]
    fn a_joiner_beside_another_program_claims_after_its_grace() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (answer, _slow) = Box::pin(answers_beside_another_program(Duration::ZERO)).await;
            let mut member = FreeAsker::joiner(tuning::BEACON_COHOST_GRACE);
            member.finds = answer;
            member.takes = Duration::ZERO;

            let claim = member
                .asks_before_a_claim_within(tuning::heal_interval() + tuning::RECLAIM_INTERVAL * 2);

            assert!(claim.is_some(), "no claim after {} asks", member.asks);
            assert!(
                member.now - member.started >= tuning::BEACON_COHOST_GRACE,
                "a claim in the grace"
            );
        });
    }

    /// **An ask that hears no word says "nobody" only when its relay connected in its time.** Nobody serves the id. The
    /// relay connects after 4 times the delay of its way: at once, in the time of the ask, and after it.
    #[test]
    fn an_ask_that_hears_no_word_reads_nobody_only_with_a_relay() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (relay, _server) = lookup::test_relay::spawn_plain()
                .await
                .expect("a local relay");
            let secret = iroh::SecretKey::generate();
            let after = async |delay| {
                let way = OwnWay::to(&relay, delay).await;
                let params = rendezvous_on(way.url.clone(), secret.clone());
                let answer = answer_of_one_ask(&params, &testing::fresh_state()).await;
                way.cut().await;
                answer
            };

            let answers = tokio::join!(
                after(Duration::ZERO),
                after(Duration::from_millis(900)),
                after(Duration::from_millis(1400)),
            );

            let nobody = beacon::WhoAnswer::Unknown(beacon::Cause::NoConnection);
            assert_eq!(
                answers,
                (nobody, nobody, beacon::WhoAnswer::NoWay),
                "a relay that connects at once, after 3.6 s and after 5.6 s"
            );
        });
    }

    /// **A dial that ends on this side is no word of the far side.** The id has no address and nothing can resolve it, so
    /// the dial fails at once. With a way that says so, and with a relay that is not connected yet it is no reading.
    #[cfg(feature = "iroh-test-utils")]
    #[test]
    fn a_dial_that_fails_on_this_side_is_no_refusal() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (relay, _server) = lookup::test_relay::spawn_plain()
                .await
                .expect("a local relay");
            let way = OwnWay::to(&relay, Duration::from_millis(200)).await;
            let mut on_a_relay = rendezvous_on(way.url.clone(), iroh::SecretKey::generate());
            on_a_relay.bind_options = on_a_relay.bind_options.bind(lookup::Bind::Loopback);
            let on_no_relay = beacon::RendezvousParams {
                bootstrap_relay: None,
                ..on_a_relay.clone()
            };
            let contest: beacon::HolderContest = beacon::HolderContest::default();
            let mut answers = Vec::new();
            for params in [&on_no_relay, &on_a_relay] {
                let nowhere = iroh::EndpointAddr::new(params.id);
                let node = testing::endpoint_id(4);
                let mut probe = beacon::spawn_probe_at(params, node, contest.ask(), nowhere).await;
                let (_ask, answer) = beacon::probe_outcome_closed(&mut probe).await.into_parts();
                answers.push(answer);
            }

            way.cut().await;
            assert_eq!(
                answers,
                [
                    beacon::WhoAnswer::Unknown(beacon::Cause::DialFailed),
                    beacon::WhoAnswer::NoWay
                ],
                "with a way that needs no relay, and before the relay is connected"
            );
        });
    }

    /// What a member holds after one answer to an ask before a claim.
    #[derive(Debug, PartialEq, Eq)]
    struct Moved {
        gate: super::ClaimGate,
        /// Whether a free reading is kept for the next ask.
        keeps_a_free_reading: bool,
        /// Whether the next ask follows after the wait of a refused one.
        follows_a_refusal: bool,
        /// Whether the wait that an earlier holder left is over.
        ends_the_back_off: bool,
    }

    /// **Each way that an ask can end moves what the table in `docs/architecture.md` says, and nothing else.** The member
    /// kept a free reading before, and it waits because it found a holder before that.
    #[test]
    fn each_end_of_an_ask_moves_its_own_state() {
        use beacon::{Cause, WhoAnswer};

        let _guard = ::habilis_network_test_tracing::init();
        let now = clock::Instant::now();
        let after = |answer| {
            let mut state = testing::fresh_state();
            state.claim_readings.read_free = true;
            state
                .probe_backoff
                .note_verdict(true, now, Spread::new(0.0));
            assert!(!state.probe_backoff.due(now), "the premise: it waits");
            let gate =
                super::gate_of_verdict(&mut state, answer, now, now, Spread::new(0.0), true, true);
            Moved {
                gate,
                keeps_a_free_reading: state.claim_readings.read_free,
                follows_a_refusal: state.takeover.holds_probe(),
                ends_the_back_off: state.probe_backoff.due(now),
            }
        };
        let held = |gate| Moved {
            gate,
            keeps_a_free_reading: false,
            follows_a_refusal: false,
            ends_the_back_off: false,
        };
        let free = || Moved {
            ends_the_back_off: true,
            ..held(super::ClaimGate::Claim)
        };
        let refused = || Moved {
            follows_a_refusal: true,
            ..held(super::ClaimGate::ProbeAgain)
        };
        let rival = WhoAnswer::Rival(testing::endpoint_id(7), beacon::BeaconNumber(1));

        for (answer, moved) in [
            (rival, held(super::ClaimGate::StayPeer)),
            (
                WhoAnswer::Reached(Cause::NoFrame),
                held(super::ClaimGate::StayPeer),
            ),
            (
                WhoAnswer::Reached(Cause::ProbeTaskEnded),
                held(super::ClaimGate::StayPeer),
            ),
            (WhoAnswer::Ours, free()),
            (WhoAnswer::Unknown(Cause::NoConnection), free()),
            (WhoAnswer::Unknown(Cause::DialOrAlpnRefused), refused()),
            (WhoAnswer::Unknown(Cause::DialFailed), refused()),
            (WhoAnswer::NoWay, held(super::ClaimGate::ProbeAgain)),
        ] {
            assert_eq!(after(answer), moved, "after {answer:?}");
        }
    }

    /// A mesh with a lookup beside the relay finds a holder with no relay, so 2 asks that find nobody claim, also when
    /// the relay is dead.
    #[cfg(all(feature = "iroh-test-utils", feature = "mdns"))]
    #[test]
    fn a_member_with_a_lookup_beside_a_dead_relay_claims() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            expect_a_dead_relay();
            let mut params = rendezvous_on(dead_relay(), iroh::SecretKey::generate());
            params.lookups = params.lookups.mdns(true);
            params.bind_options = params.bind_options.bind(lookup::Bind::Loopback);
            let mut state = testing::fresh_state();

            let first = gate_of_one_ask(&params, &mut state).await;
            let second = gate_of_one_ask(&params, &mut state).await;

            assert_eq!(
                (first, second),
                (
                    super::ClaimGate::WaitForSecondReading,
                    super::ClaimGate::Claim
                ),
                "2 asks through the lookup read the rendezvous free"
            );
        });
    }

    /// The ask of a holder goes to the relay of its beacon only. When that relay does not connect, the ask is no
    /// reading, whatever lookups the mesh has, and the holder keeps its beacon.
    #[test]
    fn a_holder_whose_relay_does_not_connect_reads_nothing() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            expect_a_dead_relay();
            let mut params = rendezvous_on(dead_relay(), iroh::SecretKey::generate());
            params.lookups = params.lookups.mdns(true);
            #[cfg(feature = "iroh-test-utils")]
            {
                params.bind_options = params.bind_options.bind(lookup::Bind::Loopback);
            }
            let member = testing::endpoint_id(4);
            let mut contest = beacon::HolderContest::default();
            let endpoint = loopback_endpoint().await;
            let services = endpoint.address_lookup().expect("an open endpoint").clone();

            let mut probe = beacon::spawn_holder_probe(
                &params,
                member,
                contest.ask(),
                BTreeSet::new(),
                services,
            )
            .await;
            assert!(probe.is_some(), "the ask starts");
            let (_ask, answer) = beacon::probe_outcome_closed(&mut probe).await.into_parts();

            assert_eq!(answer, beacon::WhoAnswer::NoWay, "the ask had no way");
            for _ in 0..10 {
                assert_eq!(
                    contest.on_answer(member, answer),
                    beacon::ContestAction::Stay,
                    "an ask with no way moves the contest"
                );
            }
        });
    }

    /// A probe with no way to a holder is no reading. The free reading before it does not count for a claim, and the
    /// wait of the next probe stays as it is.
    #[test]
    fn a_probe_with_no_way_starts_the_count_again_and_moves_no_wait() {
        let _guard = ::habilis_network_test_tracing::init();
        let nobody = beacon::WhoAnswer::Unknown(beacon::Cause::NoConnection);
        let no_way = beacon::WhoAnswer::NoWay;
        let somebody = beacon::WhoAnswer::Reached(beacon::Cause::NoFrame);
        let now = clock::Instant::now();
        let mut state = testing::fresh_state();
        let mut gate = |answer| {
            super::gate_of_verdict(&mut state, answer, now, now, Spread::new(0.0), true, true)
        };

        let gates = [nobody, no_way, nobody, nobody].map(&mut gate);
        gate(somebody);
        gate(no_way);

        assert_eq!(
            gates,
            [
                super::ClaimGate::WaitForSecondReading,
                super::ClaimGate::ProbeAgain,
                super::ClaimGate::WaitForSecondReading,
                super::ClaimGate::Claim,
            ],
            "a claim needs 2 free readings with nothing between them"
        );
        assert!(
            !state.probe_backoff.due(now),
            "the wait after a holder was found stays"
        );
    }

    /// **A joiner in its grace claims nothing on refusals, and it claims when the grace ends.** The row of refusals
    /// goes on through the grace, so the joiner does not wait for a second row.
    #[test]
    fn a_joiner_in_its_grace_claims_on_refusals_only_after_the_grace() {
        let _guard = ::habilis_network_test_tracing::init();
        let refused = beacon::WhoAnswer::Unknown(beacon::Cause::DialOrAlpnRefused);
        let start = clock::Instant::now();
        let mut state = testing::fresh_state();
        let mut gate = |second: u64, may_host: bool| {
            let now = start + Duration::from_secs(second);
            super::gate_of_verdict(
                &mut state,
                refused,
                now,
                now,
                Spread::new(0.0),
                may_host,
                true,
            )
        };

        for second in 0..=8 {
            assert_eq!(
                gate(second, false),
                super::ClaimGate::ProbeAgain,
                "in the grace, at {second} s"
            );
        }
        assert_eq!(
            gate(9, true),
            super::ClaimGate::Claim,
            "the grace ended, and the row is older than 5 s"
        );
    }

    /// **An ask that had no network of its own is no reading.** The holder lives and its relay lives. The way of the
    /// asker to that relay is cut, so its asks say nothing about the holder, and they give no claim.
    #[test]
    fn an_ask_with_no_network_of_its_own_gives_no_claim() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (relay, _server) = lookup::test_relay::spawn_plain()
                .await
                .expect("a local relay");
            let way = OwnWay::to(&relay, Duration::ZERO).await;
            let holder = LiveHolder::on(relay).await;
            let asker_params = holder.asked_over(way.url.clone());
            let mut state = testing::fresh_state();

            let with_network = gate_of_one_ask(&asker_params, &mut state).await;
            way.cut().await;
            expect_a_dead_relay();
            let first = gate_of_one_ask(&asker_params, &mut state).await;
            let second = gate_of_one_ask(&asker_params, &mut state).await;
            let holder_lives = holder.served().await;

            assert_eq!(
                with_network,
                super::ClaimGate::StayPeer,
                "an ask over a way that works finds the holder"
            );
            assert!(holder_lives, "the holder serves until the end");
            assert_ne!(
                (first, second),
                (
                    super::ClaimGate::WaitForSecondReading,
                    super::ClaimGate::Claim
                ),
                "2 asks with no network claim beside a holder that lives"
            );
        });
    }

    /// A member that holds nothing, on the ticks of its loop. The test moves the clock. Nobody serves the rendezvous, so
    /// each ask takes its whole time and reads free.
    struct FreeAsker {
        state: state::EventLoopState,
        grace: Duration,
        started: clock::Instant,
        now: clock::Instant,
        next_heal: clock::Instant,
        /// The ask that runs.
        asking: Option<RunningAsk>,
        /// What each ask finds.
        finds: beacon::WhoAnswer,
        /// How long an ask runs. The close of its endpoint comes after its answer, and the next ask does not wait for it.
        takes: Duration,
        asks: u32,
        /// How long the process slept. Only the wall clock moved.
        slept: Duration,
        wall_at_start: UnixSecs,
    }

    /// An ask of [`FreeAsker`].
    #[derive(Clone, Copy)]
    struct RunningAsk {
        ask: beacon::Ask,
        asked_at: clock::Instant,
    }

    /// The key that signs for the holder of [`FreeAsker`].
    const HOLDER_KEY: [u8; 32] = [9u8; 32];

    impl FreeAsker {
        /// A member of a mesh that has let go of the rendezvous. Its next heal tick comes `to_heal` from now.
        fn new(to_heal: Duration) -> Self {
            let mut state = testing::fresh_state();
            state.overlay = Overlay::Meshed;
            state.rendezvous_release_links = 1;
            state.linked_endpoints.insert(testing::endpoint_id(1));
            Self::with_state(state, Duration::ZERO, to_heal)
        }

        /// A member that starts now and has no link. The start of the loop opens the reclaim window.
        fn joiner(grace: Duration) -> Self {
            let mut member =
                Self::with_state(testing::fresh_state(), grace, tuning::heal_interval());
            member.state.arm_reclaim(member.now);
            member
        }

        fn with_state(state: state::EventLoopState, grace: Duration, to_heal: Duration) -> Self {
            let HealAnchor { mono: now, wall } = state.heal_anchor;
            Self {
                state,
                grace,
                started: now,
                now,
                next_heal: now + to_heal,
                asking: None,
                finds: beacon::WhoAnswer::Unknown(beacon::Cause::NoConnection),
                takes: tuning::HEAL_PROBE,
                asks: 0,
                slept: Duration::ZERO,
                wall_at_start: wall,
            }
        }

        /// The same, with asks that end at once and find `finds`.
        fn failing_at_once(to_heal: Duration, finds: beacon::WhoAnswer) -> Self {
            Self {
                finds,
                takes: Duration::ZERO,
                ..Self::new(to_heal)
            }
        }

        /// A frame of the holder comes now. It says that the member holds the rendezvous.
        fn hears_the_holder(&mut self) {
            let key = protocol::AuthorKey::from(HOLDER_KEY);
            self.state.heard.insert(key, self.now);
            self.state.note_rival_beacon_flag(
                testing::endpoint_id(5),
                key,
                testing::endpoint_id(7),
                RivalFlag {
                    proven: true,
                    held: true,
                },
                self.now,
            );
        }

        /// One step of the loop: the clock moves by one reclaim tick, and the arms that are due run in the order of
        /// the loop. Gives the gate of an ask that ended.
        fn step(&mut self) -> Option<super::ClaimGate> {
            self.now += tuning::RECLAIM_INTERVAL;
            let wait = StartupWait {
                since_start: self.now - self.started,
                grace: self.grace,
            };
            let meshed = self.state.overlay.is_meshed();
            let may_host = super::may_cohost(CoHostPolicy::Deferred, meshed, wait);
            self.asking = self
                .asking
                .take_if(|running| super::is_awaited(running.ask, &self.state, None));
            let takes = self.takes;
            if let Some(ended) = self
                .asking
                .take_if(|running| self.now >= running.asked_at + takes)
            {
                let spread = Spread::new(0.0);
                let gate = super::gate_of_verdict(
                    &mut self.state,
                    self.finds,
                    ended.asked_at,
                    self.now,
                    spread,
                    may_host,
                    true,
                );
                return Some(gate);
            }
            let heals = self.heals();
            self.state.note_known_holder(self.now);
            let mut asks = self.state.reclaim_asks_at(self.now);
            let due = self
                .state
                .takeover
                .take_due(self.now, clock::SystemTime::now());
            if heals || due == Some(takeover::Due::Probe) {
                let waits =
                    !self.state.probe_backoff.due(self.now) || self.state.just_woke(self.now);
                asks |= may_host && !waits;
            }
            if asks && self.asking.is_none() && super::may_probe_to_claim(&self.state, self.now) {
                self.asks += 1;
                self.asking = Some(RunningAsk {
                    ask: self.state.claim_readings.ask(),
                    asked_at: self.now,
                });
            }
            None
        }

        /// Whether the heal tick runs in this step: in its phase, and at once after a sleep.
        fn heals(&mut self) -> bool {
            let ran = self.now - self.started;
            let clocks = HealAnchor {
                mono: self.now,
                wall: self.wall_at_start + ran + self.slept,
            };
            let slept = self.state.heal_anchor.slept_before(&clocks);
            if slept {
                self.state.arm_after_wake(self.now);
            }
            let due = self.now >= self.next_heal;
            if due {
                self.next_heal += tuning::heal_interval();
            }
            if slept || due {
                self.state.heal_anchor = clocks;
            }
            slept || due
        }

        /// Runs the loop to its last tick in the window of a wake.
        fn sits_out_the_wake(&mut self) {
            let end = self.state.wake_until.expect("the window of a wake");
            while self.now + tuning::RECLAIM_INTERVAL < end {
                assert_eq!(self.step(), None, "an ask ends in the window of a wake");
            }
        }

        /// Runs the loop until the member claims, for `bound` at most. Gives the asks that the claim took, and nothing
        /// when it did not claim in time.
        fn asks_before_a_claim_within(&mut self, bound: Duration) -> Option<u32> {
            let (deadline, before) = (self.now + bound, self.asks);
            while self.now < deadline {
                if self.step() == Some(super::ClaimGate::Claim) {
                    return Some(self.asks - before);
                }
            }
            None
        }
    }

    /// The longest time from the end of the word of the last holder to the claim: 2 asks that find nobody, and a reclaim
    /// tick before each. An ask of [`FreeAsker`] ends at a tick, so one of 5 s takes 5.2 s.
    const CLAIM_BOUND: Duration = Duration::from_millis(11_200);

    /// Each phase of the heal tick, in steps of a second.
    fn heal_phases() -> impl Iterator<Item = Duration> {
        (0..tuning::heal_interval().as_secs()).map(Duration::from_secs)
    }

    /// An ask with no way to a holder is no refused dial. However long such asks go on, they claim nothing. A row of
    /// refused dials claims.
    #[test]
    fn asks_with_no_way_claim_nothing_and_refused_dials_do() {
        let _guard = ::habilis_network_test_tracing::init();
        let refused = beacon::WhoAnswer::Unknown(beacon::Cause::DialOrAlpnRefused);
        for to_heal in heal_phases() {
            let claims = |finds| {
                let mut member = FreeAsker::failing_at_once(to_heal, finds);
                let claim = member.asks_before_a_claim_within(tuning::heal_interval() * 10);
                assert!(member.asks > 1, "the premise: the member asks again");
                claim.is_some()
            };

            assert!(claims(refused), "refused dials, a heal tick in {to_heal:?}");
            assert!(
                !claims(beacon::WhoAnswer::NoWay),
                "asks with no way claim, with a heal tick in {to_heal:?}"
            );
        }
    }

    /// An ask with no way can end at once. The next one waits for the next heal tick, so a member with no network does
    /// not ask in a loop.
    #[test]
    fn a_member_with_no_way_asks_once_in_a_heal_interval() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut member =
            FreeAsker::failing_at_once(tuning::heal_interval(), beacon::WhoAnswer::NoWay);

        let claim = member.asks_before_a_claim_within(tuning::heal_interval() * 10);

        assert_eq!((claim, member.asks), (None, 10), "10 heal ticks, 10 asks");
    }

    /// A holder says goodbye. The member claims after 2 asks, whatever the time to its next heal tick.
    #[test]
    fn a_member_claims_after_two_asks_when_the_holder_says_goodbye() {
        let _guard = ::habilis_network_test_tracing::init();
        for to_heal in heal_phases() {
            let mut member = FreeAsker::new(to_heal);
            member.hears_the_holder();
            member.step();

            member
                .state
                .forget_key(protocol::AuthorKey::from(HOLDER_KEY));

            assert_eq!(
                member.asks_before_a_claim_within(CLAIM_BOUND),
                Some(2),
                "the claim after a goodbye waits for more than 2 asks, with a heal tick in {to_heal:?}"
            );
        }
    }

    /// A member asks, hears of a holder, and the holder says goodbye before that ask ends. The ask ran before the
    /// arbitration of now, so it is no reading of it: the claim takes 2 asks more. The reclaim tick that sees the end of
    /// the word still finds the old ask in the place, so the first of the 2 starts at the tick after it.
    #[test]
    fn an_ask_from_before_the_goodbye_is_no_reading_after_it() {
        let _guard = ::habilis_network_test_tracing::init();
        for to_heal in heal_phases() {
            let mut member = FreeAsker::new(to_heal);
            member.state.arm_reclaim(member.now);
            member.step();
            assert_eq!(member.asks, 1, "the premise: an ask runs");
            member.hears_the_holder();
            member.step();
            member
                .state
                .forget_key(protocol::AuthorKey::from(HOLDER_KEY));

            assert_eq!(
                member.asks_before_a_claim_within(CLAIM_BOUND + tuning::RECLAIM_INTERVAL),
                Some(2),
                "the claim after a goodbye takes 2 asks of its own, with a heal tick in {to_heal:?}"
            );
        }
    }

    /// The slowest ask: its relay connects at the end of the time that it has, and the time of the holder counts from there.
    const SLOWEST_ASK: Duration = tuning::HEAL_PROBE.saturating_add(tuning::HOLDER_ANSWER);

    /// The window of a goodbye is over when a slow first ask ends. The second ask starts at the next reclaim tick.
    #[test]
    fn the_second_ask_after_a_goodbye_does_not_wait_for_a_heal_tick() {
        let _guard = ::habilis_network_test_tracing::init();
        let slowest = (SLOWEST_ASK + tuning::RECLAIM_INTERVAL) * 2;
        for to_heal in heal_phases() {
            let mut member = FreeAsker::new(to_heal);
            member.takes = SLOWEST_ASK;
            member.hears_the_holder();
            member.step();

            member
                .state
                .forget_key(protocol::AuthorKey::from(HOLDER_KEY));

            assert_eq!(
                member.asks_before_a_claim_within(slowest + tuning::RECLAIM_INTERVAL),
                Some(2),
                "the second ask after a slow first one waits, with a heal tick in {to_heal:?}"
            );
        }
    }

    /// The link to the rendezvous ends just after the goodbye of its holder, and opens its own window. The window of the
    /// goodbye stays open for the second ask.
    #[test]
    fn a_lost_link_does_not_end_the_window_of_a_goodbye() {
        let _guard = ::habilis_network_test_tracing::init();
        for to_heal in heal_phases() {
            let mut member = FreeAsker::new(to_heal);
            member.hears_the_holder();
            member.step();
            member
                .state
                .forget_key(protocol::AuthorKey::from(HOLDER_KEY));
            member.step();

            assert_eq!(
                member.asks, 1,
                "the first ask starts at the tick after the goodbye"
            );

            member.state.arm_reclaim(member.now);

            let claims = member.asks_before_a_claim_within(CLAIM_BOUND).is_some();
            assert_eq!(
                (claims, member.asks),
                (true, 2),
                "the link that ended after the goodbye closes the window early, with a heal tick in {to_heal:?}"
            );
        }
    }

    /// A joiner reads the rendezvous as free in the window of its start. Its second ask starts at the next reclaim tick,
    /// so a relay that connects slowly costs 2 longer asks, and no heal tick.
    #[test]
    fn the_second_ask_of_a_joiner_does_not_wait_for_a_heal_tick() {
        let _guard = ::habilis_network_test_tracing::init();
        for connects_in in [0, 1_000, 1_300, 2_000, 4_900].map(Duration::from_millis) {
            let mut member = FreeAsker::joiner(tuning::BEACON_COHOST_GRACE);
            member.takes = tuning::HEAL_PROBE.max(connects_in + tuning::HOLDER_ANSWER);
            let bound = (member.takes + tuning::RECLAIM_INTERVAL * 2) * 2;

            assert_eq!(
                member.asks_before_a_claim_within(bound),
                Some(2),
                "the claim of a joiner whose relay connects in {connects_in:?}"
            );
        }
    }

    /// The window of a start gives 2 asks. The third one waits for the heal tick, also when the grace of the joiner made
    /// the second reading a first one again.
    #[test]
    fn the_window_of_a_start_gives_two_asks() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut member = FreeAsker::joiner(Duration::from_mins(1));
        while member.now + tuning::RECLAIM_INTERVAL < member.next_heal {
            member.step();
        }
        assert_eq!(member.asks, 2, "asks before the first heal tick");
    }

    /// A free reading of a heal tick is not one of a claim window, so the second ask waits for the next heal tick.
    #[test]
    fn a_free_reading_of_a_heal_tick_waits_for_the_next_one() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut member = FreeAsker::new(Duration::ZERO);
        while member.asks == 0 {
            member.step();
        }
        while member.now + tuning::RECLAIM_INTERVAL < member.next_heal {
            member.step();
        }
        assert_eq!(member.asks, 1, "asks before the next heal tick");
        assert_eq!(
            member.asks_before_a_claim_within(CLAIM_BOUND),
            Some(1),
            "the asks that the claim still takes at the heal tick"
        );
    }

    /// A joiner with no link claims only after its grace, whichever tick starts its asks: here the reclaim window stays
    /// open for the whole grace.
    #[test]
    fn a_joiner_with_no_link_does_not_claim_in_its_grace() {
        let _guard = ::habilis_network_test_tracing::init();
        let grace = Duration::from_mins(1);
        let mut member = FreeAsker::joiner(grace);
        while member.now + tuning::RECLAIM_INTERVAL < member.started + grace {
            member.state.arm_reclaim(member.now);
            assert_ne!(
                member.step(),
                Some(super::ClaimGate::Claim),
                "a joiner claims in its grace, after {} asks",
                member.asks
            );
        }
        assert!(member.asks > 1, "the open window started no second ask");

        assert!(
            member.asks_before_a_claim_within(CLAIM_BOUND).is_some(),
            "a joiner does not claim after its grace"
        );
    }

    /// A holder says nothing any more. The member claims after 2 asks from the end of its word, whatever the time to its
    /// next heal tick.
    #[test]
    fn a_member_claims_after_two_asks_when_the_word_of_the_holder_ends() {
        let _guard = ::habilis_network_test_tracing::init();
        for to_heal in heal_phases() {
            let mut member = FreeAsker::new(to_heal);
            member.hears_the_holder();

            assert_eq!(
                member.asks_before_a_claim_within(Duration::from_secs(45) + CLAIM_BOUND),
                Some(2),
                "the claim after the last frame waits for more than 2 asks, with a heal tick in {to_heal:?}"
            );
        }
    }

    /// The process wakes, and the word of the holder ends a second later. The window of the wake walks no claim, so the 2
    /// asks start when it is over.
    #[test]
    fn a_word_that_ends_in_the_window_of_a_wake_opens_the_claim_window_after_it() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut member = FreeAsker::new(tuning::heal_interval());
        member.hears_the_holder();
        member.now += Duration::from_secs(44);
        member.next_heal = member.now + tuning::heal_interval();
        member.state.arm_after_wake(member.now);

        member.sits_out_the_wake();
        assert_eq!(member.asks, 0, "asks in the window of a wake");
        member.step();
        assert_eq!(member.asks, 1, "asks at the first tick after the window");
        assert_eq!(
            member.asks_before_a_claim_within(CLAIM_BOUND),
            Some(1),
            "the asks that the claim still takes"
        );
    }

    /// The process sleeps, and the word of the holder is old when it wakes. The monotonic clock stood still, so the heal
    /// tick comes in its phase. The first tick of any kind opens the window of the wake, and nothing asks before its end.
    #[test]
    fn the_first_tick_after_a_wake_opens_the_window_of_the_wake() {
        let _guard = ::habilis_network_test_tracing::init();
        for to_heal in heal_phases() {
            let mut member = FreeAsker::new(to_heal);
            member.hears_the_holder();
            member.now += Duration::from_secs(44);
            member.next_heal = member.now + to_heal;
            member.slept = Duration::from_hours(1);
            let woke = member.now;

            member.step();
            assert!(
                member.state.just_woke(woke + tuning::heal_interval()),
                "the first tick does not open the window, with a heal tick in {to_heal:?}"
            );
            member.sits_out_the_wake();
            assert_eq!(member.asks, 0, "asks in the window of the wake");
            assert_eq!(
                member.asks_before_a_claim_within(CLAIM_BOUND + tuning::RECLAIM_INTERVAL),
                Some(2),
                "the asks from the end of the window to the claim, with a heal tick in {to_heal:?}"
            );
        }
    }

    /// The word of a holder counts from one of its frames to the next, and while we have a link to it.
    #[test]
    fn a_member_asks_nothing_while_the_word_of_a_holder_counts() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut member = FreeAsker::new(Duration::ZERO);
        for _beat in 0..20 {
            member.hears_the_holder();
            let next_frame = member.now + tuning::ALIVE_INTERVAL;
            while member.now < next_frame {
                member.step();
            }
        }
        assert_eq!(
            member.asks, 0,
            "a holder that sends its frames is asked for"
        );

        let holder = testing::endpoint_id(7);
        member.state.linked_endpoints.insert(holder);
        assert_eq!(
            member.asks_before_a_claim_within(Duration::from_mins(5)),
            None,
            "a holder that we have a link to lost its word"
        );
        member.state.linked_endpoints.remove(&holder);
        assert_eq!(
            member.asks_before_a_claim_within(CLAIM_BOUND),
            Some(2),
            "the word of a holder with no link and no frame still counts"
        );
    }

    /// A free reading from before a holder was known is not the first of the 2 that a claim needs after it.
    #[test]
    fn a_free_reading_from_before_a_holder_does_not_count_after_it() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut member = FreeAsker::new(Duration::ZERO);
        while member.step().is_none() {}
        assert_eq!(member.asks, 1, "the first ask read the rendezvous as free");
        member.hears_the_holder();
        member.step();

        member
            .state
            .forget_key(protocol::AuthorKey::from(HOLDER_KEY));

        assert_eq!(
            member.asks_before_a_claim_within(CLAIM_BOUND),
            Some(2),
            "an old free reading counts for the claim after the holder"
        );
    }

    /// An ask that names a member of our mesh owes no return to it, also when its word does not count any more. An ask that
    /// names a stranger, or nobody, owes one.
    #[test]
    fn an_answer_that_names_a_member_of_our_mesh_owes_no_return() {
        let _guard = ::habilis_network_test_tracing::init();
        let owes_after = |named: Option<iroh::EndpointId>| {
            let mut member = FreeAsker::new(Duration::ZERO);
            member.hears_the_holder();
            let later = member.now + Duration::from_mins(1);
            member.state.note_holder_outside_mesh(named, later);
            member.state.rendezvous_comeback_until.is_some()
        };
        assert!(
            !owes_after(Some(testing::endpoint_id(7))),
            "a holder of our mesh is owed a return"
        );
        assert!(
            owes_after(Some(testing::endpoint_id(8))),
            "a holder outside our mesh is owed nothing"
        );
        assert!(
            owes_after(None),
            "a holder with no name is owed nothing while no word counts"
        );
    }

    /// Regression for a two-peer loopback mesh that never formed: a peer
    /// whose rendezvous link dropped in the first milliseconds after
    /// joining waited for the 15s heal tick to re-graft, and the mesh
    /// missed its window. The reclaim tick now re-grafts — but only when
    /// there is a link to regain, whoever holds the beacon.
    #[test]
    fn a_reclaim_tick_regrafts_only_when_the_link_is_lost() {
        let _guard = ::habilis_network_test_tracing::init();
        assert!(
            regrafts_rendezvous(false, true),
            "link lost: the case that stalled, and the only way a beacon we hold gets linked"
        );
        assert!(
            !regrafts_rendezvous(false, false),
            "a link let go of on purpose must stay let go of"
        );
        assert!(
            !regrafts_rendezvous(true, true),
            "a live link must not be re-dialled — both heal legs dial GOSSIP_ALPN, and the \
             beacon adopting the new one flaps the healthy link once per tick"
        );
    }

    /// Our rendezvous never dials us, so a fresh claim is linked only by our
    /// own re-graft. The reclaim tick does that within `RECLAIM_INTERVAL`,
    /// but only while its window is open, and a heal-tick claim happens with
    /// no window open: without one, the link waits for the next heal tick.
    #[test]
    fn a_heal_tick_claim_opens_the_reclaim_window() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            use iroh_gossip::net::Gossip;

            use super::{CohostArm, maybe_cohost};
            use crate::daemon::handler_ctx::HandlerCtx;
            use crate::gossip::event::SilentSink;
            use crate::protocol::MeshId;
            use crate::protocol::identity::Identity;
            use crate::protocol::meshes::LookupOpts;
            use crate::testing::{fresh_state, nick};
            use crate::transport::MeshSender;
            use crate::util::clock::Instant;

            let port = testing::free_rung_port();
            let secret = iroh::SecretKey::generate();
            let params = beacon::RendezvousParams {
                doors: beacon::DoorPlan::none(),
                topic_id: proto::TopicId::from_bytes([5u8; 32]),
                id: secret.public(),
                secret,
                bind_ports: vec![port],
                lookups: LookupOpts::loopback(),
                relay_transport: PayloadPath::DirectOnly,
                bootstrap_relay: None,
                rung_tx: mpsc::unbounded_channel().0,
                beacon_begun: BeaconBegun::default(),
                bind_options: lookup::TransportOpts::default(),
            };

            let endpoint = lookup::build_endpoint(
                &LookupOpts::loopback(),
                None,
                None,
                Vec::new(),
                lookup::TransportHandles::default(),
            )
            .await
            .expect("loopback endpoint");
            let gossip = Gossip::builder().spawn(endpoint.clone());
            let (gossip_sender, _receiver) = gossip
                .subscribe(params.topic_id, Vec::new())
                .await
                .expect("subscribe without a bootstrap")
                .split();
            let sender = MeshSender::new(gossip_sender);
            let mesh = MeshId::from("test");
            let author = nick("holder");
            let identity = Identity::generate();
            let our_pubkey = identity.author_key();
            let sink = SilentSink;
            let context = HandlerCtx {
                sender: &sender,
                endpoint: &endpoint,
                mesh: &mesh,
                author: &author,
                identity: &identity,
                our_pubkey,
                max_connections: 16,
                rendezvous_id: params.id,
                external_msg_tx: None,
                sink: &sink,
            };

            let mut state = fresh_state();
            state.overlay = Overlay::Meshed;
            assert!(
                state.reclaim_until.is_none(),
                "no window is open before the tick"
            );
            let mut rendezvous = None;
            let mut probe = None;
            let arm = CohostArm {
                policy: CoHostPolicy::Deferred,
                params: &params,
                started: Instant::now(),
            };
            maybe_cohost(&mut state, &context, &arm, &mut rendezvous, &mut probe).await;
            let claimed = rendezvous.is_some();
            let window_open = state.reclaim_until.is_some();

            if let Some(held) = rendezvous.take() {
                held.shed_and_wait().await;
            }
            endpoint.close().await;
            assert!(claimed, "a meshed Deferred member claims a free rung");
            assert!(
                window_open,
                "a heal-tick claim left the reclaim window closed: our rendezvous never dials us, so nothing links it until the next heal tick"
            );
        });
    }

    /// One heal-tick claim attempt of a meshed `Deferred` member while somebody else holds the only
    /// rung of the ladder. `configure` sets the member's state before the tick. Returns the state
    /// after it, and whether the member still holds no beacon.
    async fn heal_tick_beside_a_foreign_holder(
        configure: impl FnOnce(&mut state::EventLoopState),
    ) -> (state::EventLoopState, bool) {
        use iroh_gossip::net::Gossip;

        use super::{CohostArm, maybe_cohost};
        use crate::daemon::handler_ctx::HandlerCtx;
        use crate::gossip::event::SilentSink;
        use crate::protocol::MeshId;
        use crate::protocol::identity::Identity;
        use crate::protocol::meshes::LookupOpts;
        use crate::testing::{fresh_state, nick};
        use crate::transport::MeshSender;
        use crate::util::clock::Instant;

        let port = testing::free_rung_port();
        let secret = iroh::SecretKey::generate();
        let params = beacon::RendezvousParams {
            doors: beacon::DoorPlan::none(),
            topic_id: proto::TopicId::from_bytes([6u8; 32]),
            id: secret.public(),
            secret,
            bind_ports: vec![port],
            lookups: LookupOpts::loopback(),
            relay_transport: PayloadPath::DirectOnly,
            bootstrap_relay: None,
            rung_tx: mpsc::unbounded_channel().0,
            beacon_begun: BeaconBegun::default(),
            bind_options: lookup::TransportOpts::default(),
        };

        // The holder: another member of the same room, on the only rung.
        let holder_endpoint = loopback_endpoint().await;
        let holder_book = lookup::address_book(&holder_endpoint);
        let mut held = None;
        let mut holder_probe = None;
        assert!(
            claim::ensure(
                &params,
                &holder_endpoint,
                &holder_book,
                &mut held,
                None,
                &mut holder_probe,
            )
            .await,
            "the holder claims the free rung"
        );

        let endpoint = loopback_endpoint().await;
        let gossip = Gossip::builder().spawn(endpoint.clone());
        let (gossip_sender, _receiver) = gossip
            .subscribe(params.topic_id, Vec::new())
            .await
            .expect("subscribe without a bootstrap")
            .split();
        let sender = MeshSender::new(gossip_sender);
        let mesh = MeshId::from("test");
        let author = nick("member");
        let identity = Identity::generate();
        let our_pubkey = identity.author_key();
        let sink = SilentSink;
        let context = HandlerCtx {
            sender: &sender,
            endpoint: &endpoint,
            mesh: &mesh,
            author: &author,
            identity: &identity,
            our_pubkey,
            max_connections: 16,
            rendezvous_id: params.id,
            external_msg_tx: None,
            sink: &sink,
        };

        let mut state = fresh_state();
        state.overlay = Overlay::Meshed;
        configure(&mut state);
        let (reports, mut arrivals) = mpsc::unbounded_channel();
        state.rungs = beacon::RungWatch::new(reports);
        let mut rendezvous = None;
        let mut probe = None;
        let arm = CohostArm {
            policy: CoHostPolicy::Deferred,
            params: &params,
            started: Instant::now(),
        };
        // The walk asks the probe tasks and returns; the loop notes their reports and walks
        // again. This does what the loop does.
        for _ in 0..4 {
            maybe_cohost(&mut state, &context, &arm, &mut rendezvous, &mut probe).await;
            if !state.rungs.waiting() {
                break;
            }
            match time::timeout(Duration::from_secs(5), arrivals.recv()).await {
                Ok(Some(report)) => state.rungs.note(report, Instant::now()),
                Ok(None) | Err(_) => break,
            }
        }
        let holds_nothing = rendezvous.is_none();

        if let Some(cohosted) = rendezvous.take() {
            cohosted.shed_and_wait().await;
        }
        if let Some(held) = held.take() {
            held.shed_and_wait().await;
        }
        state.rungs.finish().await;
        endpoint.close().await;
        holder_endpoint.close().await;
        (state, holds_nothing)
    }

    /// The one-by-one path: the holder left, a joiner took the free rung, and the old members
    /// have links enough to have let go of the rendezvous. Their ladder walk reads "ours" and used
    /// to return nothing, so nothing was owed and nothing was grafted, for ever. Now a member that
    /// reads a holder that none of its mesh hosts owes a return.
    #[test]
    fn a_released_member_that_reads_a_holder_outside_its_mesh_owes_a_return() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (state, holds_nothing) = Box::pin(heal_tick_beside_a_foreign_holder(|state| {
                state.rendezvous_release_links = 1;
                state.linked_endpoints.insert(testing::endpoint_id(1));
            }))
            .await;

            assert!(holds_nothing, "the rung is served: the member stays a peer");
            assert!(
                state.rendezvous_wanted(),
                "the walk read a holder that none of the mesh hosts, and nothing was owed: the member \
                 has links enough, so no graft ever follows"
            );
        });
    }

    /// The healthy case, read on every heal tick by every released member: the holder is a member
    /// of the mesh and its flag is known. Nothing is owed.
    #[test]
    fn a_released_member_that_knows_the_holder_of_its_mesh_owes_nothing() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (state, holds_nothing) = Box::pin(heal_tick_beside_a_foreign_holder(|state| {
                state.rendezvous_release_links = 1;
                state.linked_endpoints.insert(testing::endpoint_id(1));
                let holder = protocol::AuthorKey::from([9u8; 32]);
                state.heard.insert(holder, clock::Instant::now());
                state.rival_holders.insert(holder, testing::endpoint_id(2));
            }))
            .await;

            assert!(holds_nothing, "the released member holds nothing");
            assert!(
                state.rendezvous_comeback_until.is_none(),
                "the released member has no comeback window"
            );
            assert!(
                !state.rendezvous_wanted(),
                "the released member does not want the rendezvous"
            );
        });
    }

    /// A joiner that has fewer links than the release count wants the rendezvous anyway. It owes
    /// nothing, and so its first visit is not made a dwell longer.
    #[test]
    fn a_joiner_under_the_release_count_owes_no_return() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (state, holds_nothing) = Box::pin(heal_tick_beside_a_foreign_holder(|_| {})).await;

            assert!(
                holds_nothing,
                "a joiner under the release count holds nothing"
            );
            assert!(
                state.rendezvous_comeback_until.is_none(),
                "a joiner under the release count owes no return"
            );
        });
    }

    /// Every rung of the ladder is held by another process: nobody can serve the rendezvous and
    /// the room cannot be joined. The member says so once per repeat interval, to its log and to
    /// its sink, however often the walk runs.
    #[test]
    fn a_ladder_that_is_taken_whole_is_said_once_per_repeat_interval() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            use iroh_gossip::net::Gossip;

            use super::{CohostArm, maybe_cohost};
            use crate::daemon::handler_ctx::HandlerCtx;
            use crate::gossip::event::CountingSink;
            use crate::protocol::MeshId;
            use crate::protocol::identity::Identity;
            use crate::protocol::meshes::LookupOpts;
            use crate::testing::{fresh_state, nick};
            use crate::transport::MeshSender;
            use crate::util::clock::Instant;

            ::habilis_network_test_tracing::expect_warn(
                "habilis_network::beacon",
                "no rendezvous port is free: other processes hold every port of this room",
            );

            let port = testing::free_rung_port();
            let params_of = |seed: u8| {
                let secret = iroh::SecretKey::generate();
                beacon::RendezvousParams {
                    doors: beacon::DoorPlan::none(),
                    topic_id: proto::TopicId::from_bytes([seed; 32]),
                    id: secret.public(),
                    secret,
                    bind_ports: vec![port],
                    lookups: LookupOpts::loopback(),
                    relay_transport: PayloadPath::DirectOnly,
                    bootstrap_relay: None,
                    rung_tx: mpsc::unbounded_channel().0,
                    beacon_begun: BeaconBegun::default(),
                    bind_options: lookup::TransportOpts::default(),
                }
            };
            let params = params_of(6);

            // The beacon of another mesh holds the only rung.
            let other = params_of(9);
            let other_endpoint = loopback_endpoint().await;
            let other_book = lookup::address_book(&other_endpoint);
            let mut other_held = None;
            let mut other_probe = None;
            assert!(
                claim::ensure(
                    &other,
                    &other_endpoint,
                    &other_book,
                    &mut other_held,
                    None,
                    &mut other_probe,
                )
                .await,
                "the other mesh claims the free rung"
            );

            let endpoint = loopback_endpoint().await;
            let gossip = Gossip::builder().spawn(endpoint.clone());
            let (gossip_sender, _receiver) = gossip
                .subscribe(params.topic_id, Vec::new())
                .await
                .expect("subscribe without a bootstrap")
                .split();
            let sender = MeshSender::new(gossip_sender);
            let mesh = MeshId::from("test");
            let author = nick("member");
            let identity = Identity::generate();
            let our_pubkey = identity.author_key();
            let sink = CountingSink::new();
            let context = HandlerCtx {
                sender: &sender,
                endpoint: &endpoint,
                mesh: &mesh,
                author: &author,
                identity: &identity,
                our_pubkey,
                max_connections: 16,
                rendezvous_id: params.id,
                external_msg_tx: None,
                sink: &sink,
            };

            let mut state = fresh_state();
            state.overlay = Overlay::Meshed;
            let (reports, mut arrivals) = mpsc::unbounded_channel();
            state.rungs = beacon::RungWatch::new(reports);
            let mut rendezvous = None;
            let mut probe = None;
            let arm = CohostArm {
                policy: CoHostPolicy::Deferred,
                params: &params,
                started: Instant::now(),
            };
            // The walk asks the probe task and returns; the loop notes its report and walks again.
            for _ in 0..4 {
                maybe_cohost(&mut state, &context, &arm, &mut rendezvous, &mut probe).await;
                if !state.rungs.waiting() {
                    break;
                }
                match time::timeout(Duration::from_secs(5), arrivals.recv()).await {
                    Ok(Some(report)) => state.rungs.note(report, Instant::now()),
                    Ok(None) | Err(_) => break,
                }
            }
            let said = sink.count();
            maybe_cohost(&mut state, &context, &arm, &mut rendezvous, &mut probe).await;
            let again = sink.count();
            let repeat = tuning::NO_RUNG_REPEAT + Duration::from_secs(1);
            state.no_rung_noted_at = state.no_rung_noted_at.and_then(|at| at.checked_sub(repeat));
            maybe_cohost(&mut state, &context, &arm, &mut rendezvous, &mut probe).await;
            let later = sink.count();

            if let Some(held) = other_held.take() {
                held.shed_and_wait().await;
            }
            state.rungs.finish().await;
            other_endpoint.close().await;
            endpoint.close().await;
            assert_eq!(said, 1, "a ladder that is taken whole is said");
            assert_eq!(
                again, 1,
                "a second walk inside the repeat interval says nothing"
            );
            assert_eq!(later, 2, "the repeat interval later it is said again");
        });
    }

    /// The state of one holder on a two-rung ladder, and the means to run a heal tick on it. The
    /// first rung is taken by a beacon of another mesh while this member walks, so that it binds
    /// the second; the first rung is then free, or served by another member of this mesh.
    struct HolderOnTheSecondRung {
        params: beacon::RendezvousParams,
        endpoint: iroh::Endpoint,
        rendezvous: Option<beacon::Rendezvous>,
        probe: Option<beacon::RivalProbe>,
        first_port: u16,
        state: state::EventLoopState,
        arrivals: mpsc::UnboundedReceiver<beacon::RungReport>,
    }

    impl HolderOnTheSecondRung {
        async fn new() -> Self {
            let free_port = || {
                let socket = net::UdpSocket::bind((net::Ipv4Addr::LOCALHOST, 0))
                    .expect("a free loopback port");
                socket.local_addr().expect("a free loopback port").port()
            };
            let (first_port, second_port) = (free_port(), free_port());
            let secret = iroh::SecretKey::generate();
            let params = beacon::RendezvousParams {
                doors: beacon::DoorPlan::none(),
                topic_id: proto::TopicId::from_bytes([8u8; 32]),
                id: secret.public(),
                secret,
                bind_ports: vec![first_port, second_port],
                lookups: meshes::LookupOpts::loopback(),
                relay_transport: PayloadPath::DirectOnly,
                bootstrap_relay: None,
                rung_tx: mpsc::unbounded_channel().0,
                beacon_begun: BeaconBegun::default(),
                bind_options: lookup::TransportOpts::default(),
            };
            // A beacon of another mesh holds the first rung: this member reads it as foreign and
            // binds the second.
            let other_secret = iroh::SecretKey::generate();
            let other = beacon::RendezvousParams {
                doors: beacon::DoorPlan::none(),
                topic_id: proto::TopicId::from_bytes([9u8; 32]),
                id: other_secret.public(),
                secret: other_secret,
                bind_ports: vec![first_port],
                lookups: meshes::LookupOpts::loopback(),
                relay_transport: PayloadPath::DirectOnly,
                bootstrap_relay: None,
                rung_tx: mpsc::unbounded_channel().0,
                beacon_begun: BeaconBegun::default(),
                bind_options: lookup::TransportOpts::default(),
            };
            let other_endpoint = loopback_endpoint().await;
            let other_book = lookup::address_book(&other_endpoint);
            let mut other_beacon = None;
            let mut other_probe = None;
            assert!(
                claim::ensure(
                    &other,
                    &other_endpoint,
                    &other_book,
                    &mut other_beacon,
                    None,
                    &mut other_probe,
                )
                .await,
                "the other mesh claims the first rung"
            );

            let endpoint = loopback_endpoint().await;
            let book = lookup::address_book(&endpoint);
            let mut rendezvous = None;
            let mut probe = None;
            assert!(
                claim::ensure(&params, &endpoint, &book, &mut rendezvous, None, &mut probe).await,
                "the member walks past the foreign rung and binds the second"
            );
            if let Some(held) = other_beacon.take() {
                held.shed_and_wait().await;
            }
            other_endpoint.close().await;
            let mut state = testing::fresh_state();
            state.overlay = Overlay::Meshed;
            let (reports, arrivals) = mpsc::unbounded_channel();
            state.rungs = beacon::RungWatch::new(reports);
            Self {
                params,
                endpoint,
                rendezvous,
                probe,
                first_port,
                state,
                arrivals,
            }
        }

        /// A member of this mesh takes the first rung, which the foreign beacon left free.
        async fn another_member_takes_the_first_rung(
            &self,
        ) -> (iroh::Endpoint, beacon::Rendezvous) {
            let member = loopback_endpoint().await;
            let book = lookup::address_book(&member);
            let mut beacon = None;
            let mut probe = None;
            assert!(
                claim::ensure(&self.params, &member, &book, &mut beacon, None, &mut probe).await,
                "a member of the mesh binds the first rung"
            );
            (member, beacon.expect("it holds the beacon"))
        }

        /// One heal tick of this holder.
        async fn heal_tick(&mut self) {
            use iroh_gossip::net::Gossip;

            use super::{CohostArm, maybe_cohost};
            use crate::daemon::handler_ctx::HandlerCtx;
            use crate::gossip::event::SilentSink;
            use crate::protocol::MeshId;
            use crate::protocol::identity::Identity;
            use crate::testing;
            use crate::transport::MeshSender;
            use crate::util::clock::Instant;

            let gossip = Gossip::builder().spawn(self.endpoint.clone());
            let (gossip_sender, _receiver) = gossip
                .subscribe(self.params.topic_id, Vec::new())
                .await
                .expect("subscribe without a bootstrap")
                .split();
            let sender = MeshSender::new(gossip_sender);
            let mesh = MeshId::from("test");
            let author = testing::nick("holder");
            let identity = Identity::generate();
            let our_pubkey = identity.author_key();
            let sink = SilentSink;
            let context = HandlerCtx {
                sender: &sender,
                endpoint: &self.endpoint,
                mesh: &mesh,
                author: &author,
                identity: &identity,
                our_pubkey,
                max_connections: 16,
                rendezvous_id: self.params.id,
                external_msg_tx: None,
                sink: &sink,
            };
            let arm = CohostArm {
                policy: CoHostPolicy::Deferred,
                params: &self.params,
                started: Instant::now(),
            };
            // The check and the walk ask the probe tasks and return; the loop notes their reports
            // and walks again. This does what the loop does.
            for _ in 0..4 {
                maybe_cohost(
                    &mut self.state,
                    &context,
                    &arm,
                    &mut self.rendezvous,
                    &mut self.probe,
                )
                .await;
                if !self.state.rungs.waiting() {
                    break;
                }
                match time::timeout(Duration::from_secs(5), self.arrivals.recv()).await {
                    Ok(Some(report)) => self.state.rungs.note(report, Instant::now()),
                    Ok(None) | Err(_) => break,
                }
            }
        }

        async fn close(mut self) {
            // A shed closes its endpoint on a task of its own. A test that ends before that task
            // does lets iroh log "Endpoint dropped without calling `Endpoint::close`".
            if let Some(closed) = self.state.beacon_closing.take() {
                let _ = closed.await;
            }
            if let Some(held) = self.rendezvous.take() {
                held.shed_and_wait().await;
            }
            self.state.rungs.finish().await;
            self.endpoint.close().await;
        }
    }

    /// The rung of a beacon that was shed is not ours any more: another mesh whose ladder shares the
    /// port can bind it, and each heal tick registers what the watch offers. A rung that stays in
    /// `ours` after the shed goes back into the book with the next registration.
    #[test]
    fn a_shed_beacon_leaves_its_rung_out_of_what_the_book_offers() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let mut holder = HolderOnTheSecondRung::new().await;
            let shed_rung = holder.params.bind_ports[1];
            // The loop binds through its own watch, which then reads the rung of its beacon as ours.
            holder.state.rungs.clear_foreign(shed_rung);
            let (lower_endpoint, lower_beacon) = holder.another_member_takes_the_first_rung().await;

            holder.heal_tick().await;

            let shed = holder.rendezvous.is_none();
            let offered = holder.state.rungs.offered_rungs();
            Box::pin(holder.close()).await;
            lower_beacon.shed_and_wait().await;
            lower_endpoint.close().await;
            assert!(shed, "the holder on the second rung did not shed");
            assert!(
                !offered.contains(&shed_rung),
                "the rung {shed_rung} of the shed beacon is still offered: {offered:?}"
            );
        });
    }

    /// A holder on a rung above a live one yields it. A split of two beacons on one ladder came
    /// from a rung probe that timed out, and nothing on a loopback ladder ever repaired it: the
    /// holder on the higher rung stayed for ever.
    #[test]
    fn a_holder_on_a_higher_rung_sheds_when_a_lower_rung_answers_as_our_mesh() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let mut holder = HolderOnTheSecondRung::new().await;
            let (lower_endpoint, lower_beacon) = holder.another_member_takes_the_first_rung().await;

            holder.heal_tick().await;

            let shed = holder.rendezvous.is_none();
            Box::pin(holder.close()).await;
            lower_beacon.shed_and_wait().await;
            lower_endpoint.close().await;
            assert!(
                shed,
                "a member of our mesh serves the first rung, and the holder on the second kept its bind"
            );
        });
    }

    /// Silence is not an answer. A lower rung that nobody serves, or whose listener says nothing,
    /// never makes the holder shed: a wrong reading of a loaded host would otherwise take the
    /// beacon away from every member that joined through it.
    #[test]
    fn a_lower_rung_that_does_not_answer_never_makes_the_holder_shed() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let mut holder = HolderOnTheSecondRung::new().await;
            for _ in 0..2 {
                holder.heal_tick().await;
                assert!(holder.rendezvous.is_some(), "the first rung is free");
            }
            let silent = net::UdpSocket::bind((net::Ipv4Addr::LOCALHOST, holder.first_port))
                .expect("the first rung, taken by a socket that says nothing");
            for _ in 0..2 {
                holder.heal_tick().await;
                assert!(
                    holder.rendezvous.is_some(),
                    "the first rung is silent: nothing answers, and silence is no reading"
                );
            }
            drop(silent);
            Box::pin(holder.close()).await;
        });
    }

    /// A beacon that stopped answering keeps its rung. The holder notices at the second check
    /// that does not answer, and not at the first: a busy moment must not take a healthy beacon
    /// from the members that joined through it.
    #[cfg(all(feature = "iroh-test-utils", not(target_arch = "wasm32")))]
    #[test]
    fn a_holder_whose_beacon_stops_answering_sheds_at_the_second_check_and_not_the_first() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            use habilis_network_test_tracing;

            let mut holder = HolderOnTheSecondRung::new().await;
            holder
                .rendezvous
                .as_ref()
                .expect("the holder holds its rung")
                .stall();

            holder.heal_tick().await;
            let kept_at_the_first = holder.rendezvous.is_some();
            holder.state.rungs.expire_readings();
            holder.heal_tick().await;
            let shed_at_the_second = holder.rendezvous.is_none();
            for _ in 0..100 {
                if habilis_network_test_tracing::saw_warn(
                    "iroh::protocol",
                    "peer doesn't support any known protocol",
                ) {
                    break;
                }
                time::sleep(Duration::from_millis(50)).await;
            }

            Box::pin(holder.close()).await;
            assert!(
                kept_at_the_first,
                "one check that does not answer shed the beacon"
            );
            assert!(
                shed_at_the_second,
                "the beacon stopped answering at two checks and was kept"
            );
        });
    }

    /// A member of a loopback mesh of 2 rungs whose probe reports the test takes by hand.
    struct LoneOnALadder {
        params: beacon::RendezvousParams,
        member: Member,
        arrivals: mpsc::UnboundedReceiver<beacon::RungReport>,
    }

    impl LoneOnALadder {
        /// A ladder of `first_port` and a free second rung.
        async fn new(first_port: u16) -> Self {
            Self::on(first_port, testing::free_rung_port()).await
        }

        async fn on(first_port: u16, second_port: u16) -> Self {
            let secret = iroh::SecretKey::generate();
            let params = beacon::RendezvousParams {
                doors: beacon::DoorPlan::none(),
                topic_id: proto::TopicId::from_bytes([10u8; 32]),
                id: secret.public(),
                secret,
                bind_ports: vec![first_port, second_port],
                lookups: meshes::LookupOpts::loopback(),
                relay_transport: PayloadPath::DirectOnly,
                bootstrap_relay: None,
                rung_tx: mpsc::unbounded_channel().0,
                beacon_begun: BeaconBegun::default(),
                bind_options: lookup::TransportOpts::default(),
            };
            let mut member = Member::new(&params).await;
            let (reports, arrivals) = mpsc::unbounded_channel();
            member.state.rungs = beacon::RungWatch::new(reports);
            Self {
                params,
                member,
                arrivals,
            }
        }

        /// A reclaim tick of the loop, or with `report`, the arrival of that report.
        async fn turn(&mut self, report: Option<beacon::RungReport>) {
            let member = &mut self.member;
            let context = HandlerCtx {
                sender: &member.sender,
                endpoint: &member.endpoint,
                mesh: &member.mesh,
                author: &member.author,
                identity: &member.identity,
                our_pubkey: member.identity.author_key(),
                max_connections: 16,
                rendezvous_id: self.params.id,
                external_msg_tx: None,
                sink: &member.sink,
            };
            let arm = cohost_arm::CohostArm {
                policy: CoHostPolicy::Deferred,
                params: &self.params,
                started: clock::Instant::now(),
            };
            let (state, rendezvous) = (&mut member.state, &mut member.rendezvous);
            match report {
                Some(report) => {
                    Box::pin(cohost_arm::apply_rung_report(
                        state, &context, &arm, rendezvous, &mut None, &mut None, report,
                    ))
                    .await;
                }
                None => {
                    Box::pin(cohost_arm::maybe_reclaim(
                        state, &context, &arm, rendezvous, &mut None, &mut None,
                    ))
                    .await;
                }
            }
        }

        async fn apply_next_report(&mut self) {
            let report = time::timeout(Duration::from_secs(10), self.arrivals.recv())
                .await
                .expect("a probe of a rung reports")
                .expect("the watch is alive");
            Box::pin(self.turn(Some(report))).await;
        }

        /// A second probe of `port`, a whole reclaim window after its first report.
        fn silent_for_a_window(&mut self, port: u16) {
            self.member
                .state
                .rungs
                .age_silence(port, tuning::RECLAIM_WINDOW);
            self.member
                .state
                .rungs
                .ask(&self.params, self.member.endpoint.id(), port, true);
        }

        /// The re-grafts of the rendezvous that the member asked for.
        fn regrafts(&self) -> usize {
            self.member
                .sender
                .asked_to_join()
                .iter()
                .filter(|&&peer| peer == self.params.id)
                .count()
        }

        async fn close(mut self) {
            if let Some(held) = self.member.rendezvous.take() {
                held.shed_and_wait().await;
            }
            self.member.state.rungs.finish().await;
            self.member.endpoint.close().await;
        }
    }

    fn silent_socket() -> (net::UdpSocket, u16) {
        let socket =
            net::UdpSocket::bind((net::Ipv4Addr::LOCALHOST, 0)).expect("a free loopback port");
        let port = socket.local_addr().expect("a free loopback port").port();
        (socket, port)
    }

    /// The reclaim window says when the watch of a silent rung can start. A watch that started in it
    /// claims when it ends, after the window: the claim does not wait for a heal tick.
    #[test]
    fn a_watch_of_silence_that_started_in_the_window_claims_when_it_ends() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            ::habilis_network_test_tracing::expect_warn(
                "habilis_network::gossip",
                "rendezvous re-graft request failed",
            );
            let (_silent, port) = silent_socket();
            let mut joiner = LoneOnALadder::new(port).await;
            joiner.member.state.arm_reclaim(clock::Instant::now());
            Box::pin(joiner.turn(None)).await;
            Box::pin(joiner.apply_next_report()).await;

            joiner.silent_for_a_window(port);
            // The window is over, and the watch started before its end.
            joiner.member.state.reclaim_until = Some(clock::Instant::now());
            Box::pin(joiner.apply_next_report()).await;

            let claimed = joiner.member.rendezvous.is_some();
            Box::pin(joiner.close()).await;
            assert!(
                claimed,
                "the first rung is silent for a whole window, and the member did not claim the second"
            );
        });
    }

    #[test]
    fn a_watch_of_silence_that_started_after_the_window_does_not_claim_when_it_ends() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (_silent, port) = silent_socket();
            let mut joiner = LoneOnALadder::new(port).await;
            joiner.member.state.reclaim_until =
                clock::Instant::now().checked_sub(tuning::RECLAIM_WINDOW + Duration::from_secs(1));
            joiner
                .member
                .state
                .rungs
                .ask(&joiner.params, joiner.member.endpoint.id(), port, true);
            Box::pin(joiner.apply_next_report()).await;

            joiner.silent_for_a_window(port);
            Box::pin(joiner.apply_next_report()).await;

            let claimed = joiner.member.rendezvous.is_some();
            Box::pin(joiner.close()).await;
            assert!(!claimed, "no window was open when the watch started");
        });
    }

    /// The end of a watch is 1 event: after it, a reclaim tick outside the window asks for no
    /// re-graft of the rendezvous, though the rung stays silent.
    #[test]
    fn the_end_of_a_watch_of_silence_gives_1_claim_and_no_later_re_graft() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            ::habilis_network_test_tracing::expect_warn(
                "habilis_network::gossip",
                "rendezvous re-graft request failed",
            );
            // Both rungs are silent, so the claim has no rung to take.
            ::habilis_network_test_tracing::expect_warn(
                "habilis_network::beacon",
                "no rendezvous port is free",
            );
            let (_first, first_port) = silent_socket();
            let (_second, second_port) = silent_socket();
            let mut joiner = LoneOnALadder::on(first_port, second_port).await;
            joiner.member.state.arm_reclaim(clock::Instant::now());
            Box::pin(joiner.turn(None)).await;
            Box::pin(joiner.apply_next_report()).await;
            Box::pin(joiner.apply_next_report()).await;
            Box::pin(joiner.turn(None)).await;
            let in_the_window = joiner.regrafts();

            joiner.silent_for_a_window(first_port);
            joiner.silent_for_a_window(second_port);
            joiner.member.state.reclaim_until = Some(clock::Instant::now());
            Box::pin(joiner.apply_next_report()).await;
            Box::pin(joiner.apply_next_report()).await;
            let at_the_end_of_the_watch = joiner.regrafts();
            // A claim that finds each port held says so.
            let claimed_at_the_end = joiner.member.state.no_rung_noted_at.is_some();
            for _ in 0..10 {
                Box::pin(joiner.turn(None)).await;
            }
            let after = joiner.regrafts();

            Box::pin(joiner.close()).await;
            assert!(
                in_the_window > 0,
                "a lone member re-grafts inside the window"
            );
            assert!(claimed_at_the_end, "the end of the watch tried no claim");
            assert_eq!(
                after, at_the_end_of_the_watch,
                "a reclaim tick after the window re-grafts"
            );
        });
    }

    /// An endpoint that refuses our protocol is another service: the next rung is claimed at its
    /// first answer.
    #[test]
    fn a_rung_that_refuses_our_protocol_is_passed_at_its_first_answer() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            ::habilis_network_test_tracing::expect_warn(
                "habilis_network::gossip",
                "rendezvous re-graft request failed",
            );
            let port = testing::free_rung_port();
            let other = lookup::build_endpoint(
                &meshes::LookupOpts::loopback(),
                None,
                Some(port),
                vec![b"habilis-mesh/other/1".to_vec()],
                lookup::TransportHandles::default(),
            )
            .await
            .expect("an endpoint of another service");
            let accepting = other.clone();
            let accept = task::spawn(async move {
                while let Some(incoming) = accepting.accept().await {
                    if let Ok(accepted) = incoming.accept() {
                        let _ = accepted.await;
                    }
                }
            });
            let mut joiner = LoneOnALadder::new(port).await;
            joiner.member.state.arm_reclaim(clock::Instant::now());
            Box::pin(joiner.turn(None)).await;
            Box::pin(joiner.apply_next_report()).await;

            let claimed = joiner.member.rendezvous.is_some();
            Box::pin(joiner.close()).await;
            other.close().await;
            let _ = accept.await;
            assert!(
                claimed,
                "another service holds the first rung, and the member did not claim the second at once"
            );
        });
    }

    /// The run ends after the close of a shed beacon, not during it. The close of the endpoint runs on
    /// a task of its own, and a host that ends the loop and drops its runtime would cut it short:
    /// the peers of the shed beacon wait for the idle timeout, and iroh logs an ERROR. The close is
    /// a task that ends after a delay here, so that the wait is the only thing that can cover it.
    #[test]
    fn the_end_of_the_run_waits_for_the_close_of_a_shed_beacon() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            const CLOSE_TAKES: Duration = Duration::from_millis(200);
            let mut state = testing::fresh_state();
            let (done, closed) = oneshot::channel();
            state.beacon_closing = Some(closed);
            task::spawn(async move {
                time::sleep(CLOSE_TAKES).await;
                let _ = done.send(());
            });
            let started = time::Instant::now();

            super::wait_for_shed_close(&mut state).await;

            assert!(
                started.elapsed() >= CLOSE_TAKES,
                "the end of the run returned before the close of the shed beacon was done"
            );
            assert!(
                state.beacon_closing.is_none(),
                "the wait leaves the close of the beacon in the state"
            );
        });
    }

    /// The run ends after the closes of the endpoints that read the busy rungs at setup. Closing
    /// one that dialed a silent rung takes seconds, and a host that ends the loop and drops its
    /// runtime cuts a close that nothing waits for short: iroh logs an ERROR for the endpoint.
    #[test]
    fn the_end_of_the_run_waits_for_the_closes_of_the_rung_probers() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            const CLOSE_TAKES: Duration = Duration::from_millis(200);
            let (done, closed) = oneshot::channel();
            task::spawn(async move {
                time::sleep(CLOSE_TAKES).await;
                let _ = done.send(());
            });
            let started = time::Instant::now();

            super::wait_for_prober_closes(vec![closed]).await;

            assert!(
                started.elapsed() >= CLOSE_TAKES,
                "the end of the run returned before the close of a rung prober was done"
            );
        });
    }

    /// A prober close that was cancelled never answers, and the end of the run must not wait for it.
    #[test]
    fn the_end_of_the_run_does_not_wait_for_a_prober_close_that_was_cancelled() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (done, closed): (oneshot::Sender<()>, _) = oneshot::channel();
            drop(done);

            time::timeout(
                Duration::from_secs(5),
                super::wait_for_prober_closes(vec![closed]),
            )
            .await
            .expect("the wait ends when the close task is gone");
        });
    }

    /// A close task that was cancelled never answers, and the end of the run must not wait for it.
    #[test]
    fn the_end_of_the_run_does_not_wait_for_a_close_that_was_cancelled() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let mut state = testing::fresh_state();
            let (done, closed): (oneshot::Sender<()>, _) = oneshot::channel();
            state.beacon_closing = Some(closed);
            drop(done);

            time::timeout(
                Duration::from_secs(5),
                super::wait_for_shed_close(&mut state),
            )
            .await
            .expect("the wait ends when the close task is gone");
        });
    }

    /// A beacon that answers is never shed by the check of its own rung, however many ticks
    /// read it: the count of checks that did not answer starts again at every answer.
    #[test]
    fn a_holder_whose_beacon_answers_is_kept_by_the_check_of_its_own_rung() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let mut holder = HolderOnTheSecondRung::new().await;

            for _ in 0..3 {
                holder.heal_tick().await;
                holder.state.rungs.expire_readings();
            }

            let kept = holder.rendezvous.is_some();
            Box::pin(holder.close()).await;
            assert!(kept, "a beacon that answers was shed by its own check");
        });
    }

    /// A holder that shed because a lower rung answered stays a peer of that rung, even when its
    /// own probe of the rung then reads silence. A host that stays slow made the probe of the
    /// walk read "not ours" over and over: the walk bound the rung it had just shed, the check of
    /// the next tick shed it again, and the member flapped for ever without ever merging.
    #[cfg(all(feature = "iroh-test-utils", not(target_arch = "wasm32")))]
    #[test]
    fn a_holder_that_shed_for_a_live_lower_rung_stays_a_peer_when_its_probe_is_silent() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let mut holder = HolderOnTheSecondRung::new().await;
            let (lower_endpoint, lower_beacon) = holder.another_member_takes_the_first_rung().await;
            beacon::set_blind_rung_probes(holder.endpoint.id(), true);

            holder.heal_tick().await;
            let shed = holder.rendezvous.is_none();
            // The close of the shed beacon is done before the walk, or it would find its own rung
            // still bound and read that as a foreign squat.
            if let Some(closed) = holder.state.beacon_closing.take() {
                let _ = closed.await;
            }
            holder.heal_tick().await;
            let peer = holder.rendezvous.is_none();

            beacon::set_blind_rung_probes(holder.endpoint.id(), false);
            Box::pin(holder.close()).await;
            lower_beacon.shed_and_wait().await;
            lower_endpoint.close().await;
            assert!(shed, "the first tick reads the lower rung and sheds");
            assert!(
                peer,
                "the walk that followed read the rung that had just answered as foreign, and bound the rung it shed"
            );
        });
    }

    /// The book kept the address of every beacon that this process held under the id, so a dial to
    /// the id tried the ports of beacons that were gone (the N=2 round: a claim-time offer that hung
    /// for the whole connect bound while the next offer took 37 ms). A release takes the entry out.
    #[test]
    fn a_release_takes_the_address_of_the_released_beacon_out_of_the_book() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let params = public_params();
            let arm = super::CohostArm {
                policy: CoHostPolicy::EagerProbed,
                params: &params,
                started: clock::Instant::now(),
            };
            let endpoint = loopback_endpoint().await;
            let mut state = testing::fresh_state();
            let old_beacon = iroh::EndpointAddr::new(params.id)
                .with_ip_addr("127.0.0.1:4000".parse().expect("addr"));
            lookup::add_peer_addr(&state.address_book, old_beacon);
            let mut rendezvous = Some(beacon::Rendezvous::for_test(endpoint));

            super::release_to_rival(&mut state, &arm, &mut rendezvous);
            assert!(rendezvous.is_none(), "the beacon was released");

            assert!(
                state.address_book.info_of(params.id).is_none(),
                "the book still names the beacon that was shed"
            );
        });
    }

    /// Every claim passes `arm_holder_probe`, the verdict arm of the event loop among them,
    /// and the claim of the split round came through that arm: it ends the round that ran against
    /// the missing holder.
    #[test]
    fn the_claim_funnel_ends_the_round_that_ran_against_the_missing_holder() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let params = public_params();
            let endpoint = loopback_endpoint().await;
            let mut state = testing::fresh_state();
            state.rendezvous_id = Some(params.id);
            let hub = lookup::build_webrtc_handle(endpoint.id());
            let held_round = state
                .webrtc_admission
                .try_admit(params.id, &hub)
                .expect("a free slot");
            let epoch = held_round.epoch();
            let task = task::spawn(async move {
                let _held_round = held_round;
                let forever: future::Pending<()> = future::pending();
                forever.await;
            });
            state
                .webrtc_admission
                .track(params.id, epoch, task.abort_handle());
            assert_eq!(
                state.webrtc_admission.in_flight(),
                1,
                "one admission slot is in flight after the claim funnel"
            );

            super::arm_holder_probe(&mut state, CoHostPolicy::EagerProbed, &params);

            let round_running = state.webrtc_admission.in_flight() != 0;
            endpoint.close().await;
            assert!(
                !round_running,
                "the round that ran against the missing holder still holds the slot of the rendezvous"
            );
        });
    }

    /// An offer to the rendezvous that started while nobody held it never finds the beacon that
    /// this member claims next, and held the slot for the whole round deadline (observed: a
    /// split of two members that stayed 25 s or more with `not negotiating with the rendezvous
    /// reason=InFlight`). The claim ends it.
    #[test]
    fn a_claim_ends_the_offer_that_ran_against_the_missing_holder() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            use iroh_gossip::net::Gossip;

            use super::{CohostArm, maybe_cohost};
            use crate::daemon::handler_ctx::HandlerCtx;
            use crate::gossip::event::SilentSink;
            use crate::protocol::MeshId;
            use crate::protocol::identity::Identity;
            use crate::protocol::meshes::LookupOpts;
            use crate::testing::{fresh_state, nick};
            use crate::transport::MeshSender;
            use crate::util::clock::Instant;

            let port = testing::free_rung_port();
            let secret = iroh::SecretKey::generate();
            let params = beacon::RendezvousParams {
                doors: beacon::DoorPlan::none(),
                topic_id: proto::TopicId::from_bytes([5u8; 32]),
                id: secret.public(),
                secret,
                bind_ports: vec![port],
                lookups: LookupOpts::loopback(),
                relay_transport: PayloadPath::DirectOnly,
                bootstrap_relay: None,
                rung_tx: mpsc::unbounded_channel().0,
                beacon_begun: BeaconBegun::default(),
                bind_options: lookup::TransportOpts::default(),
            };

            let endpoint = lookup::build_endpoint(
                &LookupOpts::loopback(),
                None,
                None,
                Vec::new(),
                lookup::TransportHandles::default(),
            )
            .await
            .expect("loopback endpoint");
            let gossip = Gossip::builder().spawn(endpoint.clone());
            let (gossip_sender, _receiver) = gossip
                .subscribe(params.topic_id, Vec::new())
                .await
                .expect("subscribe without a bootstrap")
                .split();
            let sender = MeshSender::new(gossip_sender);
            let mesh = MeshId::from("test");
            let author = nick("holder");
            let identity = Identity::generate();
            let our_pubkey = identity.author_key();
            let sink = SilentSink;
            let context = HandlerCtx {
                sender: &sender,
                endpoint: &endpoint,
                mesh: &mesh,
                author: &author,
                identity: &identity,
                our_pubkey,
                max_connections: 16,
                rendezvous_id: params.id,
                external_msg_tx: None,
                sink: &sink,
            };

            let mut state = fresh_state();
            state.overlay = Overlay::Meshed;
            state.rendezvous_id = Some(params.id);
            let hub = lookup::build_webrtc_handle(endpoint.id());
            let held_round = state
                .webrtc_admission
                .try_admit(params.id, &hub)
                .expect("a free slot");
            let epoch = held_round.epoch();
            let task = task::spawn(async move {
                let _held_round = held_round;
                let forever: future::Pending<()> = future::pending();
                forever.await;
            });
            state
                .webrtc_admission
                .track(params.id, epoch, task.abort_handle());
            let mut rendezvous = None;
            let mut probe = None;
            let arm = CohostArm {
                policy: CoHostPolicy::Deferred,
                params: &params,
                started: Instant::now(),
            };
            maybe_cohost(&mut state, &context, &arm, &mut rendezvous, &mut probe).await;
            let claimed = rendezvous.is_some();
            let offer_running = state.webrtc_admission.in_flight() != 0;

            if let Some(held) = rendezvous.take() {
                held.shed_and_wait().await;
            }
            endpoint.close().await;
            assert!(claimed, "a meshed Deferred member claims a free rung");
            assert!(
                !offer_running,
                "the offer that ran against the missing holder still holds the slot of the rendezvous: every offer to our new beacon is refused InFlight until the round deadline"
            );
        });
    }

    /// A member whose probe finds the holder (the N=3 round: "staying peer" at 48.69 s) did not
    /// claim, so the claim funnel never ran for it: its round from before the holder stays until
    /// the connect bound. The held verdict ends it.
    #[test]
    fn a_held_verdict_ends_the_round_that_ran_against_the_missing_holder() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            use iroh_gossip::net::Gossip;

            use crate::daemon::handler_ctx::HandlerCtx;
            use crate::gossip::event::SilentSink;
            use crate::protocol::MeshId;
            use crate::protocol::identity::Identity;
            use crate::protocol::meshes::LookupOpts;
            use crate::testing::{fresh_state, nick};
            use crate::transport::MeshSender;

            let port: u16 = net::UdpSocket::bind((net::Ipv4Addr::LOCALHOST, 0))
                .and_then(|socket| socket.local_addr())
                .expect("a free loopback port")
                .port();
            let secret = iroh::SecretKey::generate();
            let params = beacon::RendezvousParams {
                doors: beacon::DoorPlan::none(),
                topic_id: proto::TopicId::from_bytes([5u8; 32]),
                id: secret.public(),
                secret,
                bind_ports: vec![port],
                lookups: LookupOpts::loopback(),
                relay_transport: PayloadPath::DirectOnly,
                bootstrap_relay: None,
                rung_tx: mpsc::unbounded_channel().0,
                beacon_begun: BeaconBegun::default(),
                bind_options: lookup::TransportOpts::default(),
            };

            let endpoint = lookup::build_endpoint(
                &LookupOpts::loopback(),
                None,
                None,
                Vec::new(),
                lookup::TransportHandles::default(),
            )
            .await
            .expect("loopback endpoint");
            let gossip = Gossip::builder().spawn(endpoint.clone());
            let (gossip_sender, _receiver) = gossip
                .subscribe(params.topic_id, Vec::new())
                .await
                .expect("subscribe without a bootstrap")
                .split();
            let sender = MeshSender::new(gossip_sender);
            let mesh = MeshId::from("test");
            let author = nick("holder");
            let identity = Identity::generate();
            let our_pubkey = identity.author_key();
            let sink = SilentSink;
            let context = HandlerCtx {
                sender: &sender,
                endpoint: &endpoint,
                mesh: &mesh,
                author: &author,
                identity: &identity,
                our_pubkey,
                max_connections: 16,
                rendezvous_id: params.id,
                external_msg_tx: None,
                sink: &sink,
            };

            let mut state = fresh_state();
            state.rendezvous_id = Some(params.id);
            let hub = lookup::build_webrtc_handle(endpoint.id());
            let held_round = state
                .webrtc_admission
                .try_admit(params.id, &hub)
                .expect("a free slot");
            let epoch = held_round.epoch();
            let task = task::spawn(async move {
                let _held_round = held_round;
                let forever: future::Pending<()> = future::pending();
                forever.await;
            });
            state
                .webrtc_admission
                .track(params.id, epoch, task.abort_handle());
            assert_eq!(
                state.webrtc_admission.in_flight(),
                1,
                "one admission slot is in flight after the held verdict"
            );

            let unnamed = beacon::WhoAnswer::Reached(beacon::Cause::NoFrame);
            super::note_rival_holds(&mut state, &context, unnamed);

            let round_running = state.webrtc_admission.in_flight() != 0;
            endpoint.close().await;
            assert!(
                !round_running,
                "the round that ran against the missing holder still holds the slot of the rendezvous"
            );
        });
    }

    /// What a node read of the rendezvous before it reads a beacon.
    #[derive(Debug, Clone, Copy)]
    enum ReadBefore {
        Nothing,
        Beacon(beacon::BeaconNumber),
        /// This beacon, and then the rendezvous was free.
        BeaconThenFree(beacon::BeaconNumber),
    }

    /// Whether a round of this node with the rendezvous still runs after the reading `now`. The beacon of `before` was
    /// read before the round started, and a free reading came while it ran. `reached`: the signal connection of the
    /// round is up.
    async fn round_survives(before: ReadBefore, reached: bool, now: beacon::BeaconNumber) -> bool {
        use iroh_gossip::net::Gossip;

        use crate::daemon::handler_ctx::HandlerCtx;
        use crate::gossip::event::SilentSink;
        use crate::protocol::MeshId;
        use crate::protocol::identity::Identity;
        use crate::protocol::meshes::LookupOpts;
        use crate::testing::{endpoint_id, fresh_state, nick};
        use crate::transport::MeshSender;

        let endpoint = lookup::build_endpoint(
            &LookupOpts::loopback(),
            None,
            None,
            Vec::new(),
            lookup::TransportHandles::default(),
        )
        .await
        .expect("loopback endpoint");
        let gossip = Gossip::builder().spawn(endpoint.clone());
        let topic = proto::TopicId::from_bytes([5u8; 32]);
        let (gossip_sender, _receiver) = gossip
            .subscribe(topic, Vec::new())
            .await
            .expect("subscribe without a bootstrap")
            .split();
        let sender = MeshSender::new(gossip_sender);
        let mesh = MeshId::from("test");
        let author = nick("joiner");
        let identity = Identity::generate();
        let our_pubkey = identity.author_key();
        let sink = SilentSink;
        let rendezvous_id = endpoint_id(9);
        let context = HandlerCtx {
            sender: &sender,
            endpoint: &endpoint,
            mesh: &mesh,
            author: &author,
            identity: &identity,
            our_pubkey,
            max_connections: 16,
            rendezvous_id,
            external_msg_tx: None,
            sink: &sink,
        };
        let mut state = fresh_state();
        state.rendezvous_id = Some(rendezvous_id);
        if let ReadBefore::Beacon(old) | ReadBefore::BeaconThenFree(old) = before {
            super::note_rival_holds(&mut state, &context, served_by_another(old));
        }

        let hub = lookup::build_webrtc_handle(endpoint.id());
        let round = state
            .webrtc_admission
            .try_admit_offer(rendezvous_id, &hub)
            .expect("a free slot");
        if reached {
            round.note_reached();
        }
        if matches!(before, ReadBefore::BeaconThenFree(_)) {
            state.holder_reading.note_free();
        }
        super::note_rival_holds(&mut state, &context, served_by_another(now));

        let survives = state.webrtc_admission.in_flight() != 0;
        drop(round);
        endpoint.close().await;
        survives
    }

    /// **Only news about the beacon ends a round with the rendezvous.** A joiner reads the rendezvous again and again
    /// while its round runs. The beacon that it read before is no news, so its round goes on. Another beacon ends the
    /// round, also when the rendezvous was free in between. The first held reading, and the first one after a free
    /// reading, ends the round only if that round reached nobody.
    #[test]
    fn a_round_with_the_rendezvous_ends_only_when_the_beacon_is_another_one() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (first, second) = (beacon::BeaconNumber(1), beacon::BeaconNumber(2));
            let (nothing, one) = (ReadBefore::Nothing, ReadBefore::Beacon(first));
            let freed = ReadBefore::BeaconThenFree(first);
            for (before, reached, now, survives) in [
                (one, false, first, true),
                (one, true, first, true),
                (one, false, second, false),
                (one, true, second, false),
                (nothing, true, first, true),
                (nothing, false, first, false),
                (freed, true, first, true),
                (freed, false, first, false),
                (freed, true, second, false),
                (freed, false, second, false),
            ] {
                assert_eq!(
                    round_survives(before, reached, now).await,
                    survives,
                    "read before: {before:?}, the round reached the rendezvous: {reached}, read now: {now:?}"
                );
            }
        });
    }

    /// An endpoint with the key given and no IP socket: it is reached through `relay` or over a `WebRTC` session.
    async fn endpoint_on_the_relay(
        key: iroh::SecretKey,
        relay: &iroh::RelayUrl,
    ) -> (
        iroh::Endpoint,
        habilis_network_iroh_webrtc_transport::WebRtcHandle,
    ) {
        use iroh::endpoint::{Builder, presets};

        let hub = lookup::build_webrtc_handle(key.public());
        let builder: Builder = iroh::Endpoint::builder(presets::Minimal)
            .secret_key(key)
            .clear_ip_transports()
            .relay_mode(iroh::RelayMode::custom([relay.clone()]));
        let endpoint: iroh::Endpoint = builder
            .add_custom_transport(hub.transport())
            .bind()
            .await
            .expect("an endpoint on the relay");
        endpoint.online().await;
        (endpoint, hub)
    }

    /// A beacon that takes an offer, tells `offered`, and never answers.
    #[derive(Debug, Clone)]
    struct SilentBeacon {
        offered: mpsc::UnboundedSender<()>,
    }

    impl ProtocolHandler for SilentBeacon {
        async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
            let _ = self.offered.send(());
            connection.closed().await;
            Ok(())
        }
    }

    /// What the first beacon of a member does before the member binds the next one.
    #[derive(Debug, Clone, Copy)]
    enum FirstBeacon {
        /// It takes the offer of the joiner and is gone with no goodbye.
        Silent,
        /// It takes the offer and says goodbye.
        Closed,
        /// It answers, so the joiner holds a session with it that has no link yet.
        Attached,
    }

    /// Whether a joiner whose round is with the beacon of a member gets a session with the next beacon of the same
    /// member within 5 s of the reading that names it.
    async fn joins_the_next_beacon(before: FirstBeacon) -> bool {
        use iroh::protocol::Router;
        use iroh_gossip::net::Gossip;

        use crate::daemon::handler_ctx::HandlerCtx;
        use crate::gossip::event::SilentSink;
        use crate::lookup::test_relay;
        use crate::protocol::MeshId;
        use crate::protocol::identity::Identity;
        use crate::testing::{self, fresh_state, nick};
        use crate::transport::{
            IceProfile, MeshSender, SignalAdmission, UdpTransport, WebRtcSignalAcceptor,
        };

        let (relay, _server) = test_relay::spawn_plain().await.expect("a local relay");
        let key = iroh::SecretKey::generate();
        let answering = |beacon: &iroh::Endpoint, hub| {
            WebRtcSignalAcceptor::new(
                hub,
                beacon.clone(),
                lookup::address_book(beacon),
                beacon.id(),
                SignalAdmission::new(tuning::MAX_CONNECTIONS),
                IceProfile { host_only: true },
            )
        };
        let (offered_tx, mut offered) = mpsc::unbounded_channel();
        let (first, first_hub) = endpoint_on_the_relay(key.clone(), &relay).await;
        let silent = SilentBeacon {
            offered: offered_tx,
        };
        let first_router = Router::builder(first.clone());
        let first_router = match before {
            FirstBeacon::Silent | FirstBeacon::Closed => {
                testing::serve_signal(first_router, silent)
            }
            FirstBeacon::Attached => {
                testing::serve_signal(first_router, answering(&first, first_hub))
            }
        };
        let first_router = first_router.spawn();

        let (endpoint, hub) = endpoint_on_the_relay(iroh::SecretKey::generate(), &relay).await;
        let gossip = Gossip::builder().spawn(endpoint.clone());
        let topic = proto::TopicId::from_bytes([5u8; 32]);
        let (gossip_sender, _receiver) = gossip
            .subscribe(topic, Vec::new())
            .await
            .expect("subscribe without a bootstrap")
            .split();
        let sender = MeshSender::new(gossip_sender);
        let mesh = MeshId::from("test");
        let author = nick("joiner");
        let identity = Identity::generate();
        let our_pubkey = identity.author_key();
        let sink = SilentSink;
        let rendezvous_id = key.public();
        let context = HandlerCtx {
            sender: &sender,
            endpoint: &endpoint,
            mesh: &mesh,
            author: &author,
            identity: &identity,
            our_pubkey,
            max_connections: 16,
            rendezvous_id,
            external_msg_tx: None,
            sink: &sink,
        };
        let mut state = fresh_state();
        state.rendezvous_id = Some(rendezvous_id);
        state.webrtc = Some(hub.clone());
        state.webrtc_ice = IceProfile { host_only: true };
        state.local_udp_transport = UdpTransport::Absent;
        state.address_book = lookup::address_book(&endpoint);
        lookup::add_peer_addr(
            &state.address_book,
            iroh::EndpointAddr::new(rendezvous_id).with_relay_url(relay.clone()),
        );
        super::note_rival_holds(
            &mut state,
            &context,
            served_by_another(beacon::BeaconNumber(1)),
        );
        match before {
            FirstBeacon::Silent => offered.recv().await.expect("the first beacon is offered"),
            FirstBeacon::Closed => {
                offered.recv().await.expect("the first beacon is offered");
                first_router.shutdown().await.expect("the router stops");
            }
            FirstBeacon::Attached => {
                while !hub.has_session(&rendezvous_id) {
                    time::sleep(Duration::from_millis(10)).await;
                }
            }
        }
        let (second, second_hub) = endpoint_on_the_relay(key, &relay).await;
        let signal = answering(&second, second_hub.clone());
        let second_router = testing::serve_signal(Router::builder(second.clone()), signal).spawn();
        super::note_rival_holds(
            &mut state,
            &context,
            served_by_another(beacon::BeaconNumber(2)),
        );
        let joined = time::timeout(Duration::from_secs(5), async {
            while !second_hub.has_session(&endpoint.id()) {
                time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;

        endpoint.close().await;
        let _ = first_router.shutdown().await;
        let _ = second_router.shutdown().await;
        joined.is_ok()
    }

    /// **A round is with one beacon, not with one member.** A member that binds its beacon anew serves the same 2 ids,
    /// and its old beacon answers nothing. The joiner offers to the new beacon at once, whatever it had with the old one.
    #[test]
    fn a_joiner_offers_to_the_next_beacon_of_the_same_member_at_once() {
        for before in [
            FirstBeacon::Silent,
            FirstBeacon::Closed,
            FirstBeacon::Attached,
        ] {
            ::habilis_network_test_tracing::run_multi_thread(
                ::habilis_network_test_tracing::init(),
                4,
                async move {
                    // The relay tells the older endpoint of an id. A beacon that closed is gone before the next one connects.
                    if !matches!(before, FirstBeacon::Closed) {
                        ::habilis_network_test_tracing::expect_warn(
                            "iroh::socket::transports::relay::actor",
                            "Another endpoint connected with the same endpoint id",
                        );
                    }
                    assert!(
                        Box::pin(joins_the_next_beacon(before)).await,
                        "the joiner waits for a beacon that is gone: {before:?}"
                    );
                },
            );
        }
    }

    /// A moment at which a node looks at its session with the rendezvous.
    #[derive(Debug, Clone, Copy)]
    enum Look {
        /// It reads the same beacon again.
        HeldReading,
        /// It claimed the rendezvous itself.
        OwnClaim,
        HealTick,
    }

    /// Whether a joiner that has a link to a member keeps its session with the rendezvous at `look`. The session has no
    /// link yet, and the joiner wanted no more than that 1 link.
    async fn keeps_an_unwanted_session(look: Look) -> bool {
        use crate::lookup::AddressBook;
        use iroh::protocol::Router;

        use crate::daemon::event_loop::tick_gap::TickGap;
        use crate::daemon::heal;
        use crate::testing::{self, LaneNode, endpoint_id};
        use crate::transport::{IceProfile, SignalAdmission, WebRtcSignalAcceptor};

        let host = LaneNode::with_udp().await;
        let signal = WebRtcSignalAcceptor::new(
            host.handle.clone(),
            host.endpoint.clone(),
            AddressBook::default(),
            host.endpoint.id(),
            SignalAdmission::new(tuning::MAX_CONNECTIONS),
            IceProfile { host_only: true },
        );
        let router = testing::serve_signal(Router::builder(host.endpoint.clone()), signal).spawn();
        let joiner = LaneNode::with_udp().await;
        let mut context = joiner.context();
        context.rendezvous_id = host.endpoint.id();
        let has_session = || joiner.handle.has_session(&host.endpoint.id());
        let mut state = joiner.state();
        state.rendezvous_id = Some(context.rendezvous_id);
        state.webrtc_ice = IceProfile { host_only: true };
        lookup::add_peer_addr(&state.address_book, host.endpoint.addr());
        state
            .rendezvous_flags
            .insert(state::RendezvousFlag::OfferFallback);
        let same = served_by_another(beacon::BeaconNumber(1));
        super::note_rival_holds(&mut state, &context, same);
        let attached = time::timeout(Duration::from_secs(5), async {
            while !has_session() {
                time::sleep(Duration::from_millis(10)).await;
            }
        });
        attached.await.expect("the joiner gets its session");
        super::note_rival_holds(&mut state, &context, same);
        assert!(
            has_session(),
            "a session that waits for its link is left alone while the node wants it"
        );

        state.rendezvous_release_links = 1;
        state.linked_endpoints.insert(endpoint_id(1));
        match look {
            Look::HeldReading => super::note_rival_holds(&mut state, &context, same),
            Look::OwnClaim => super::offer_to_the_new_holder(&mut state, &context),
            Look::HealTick => {
                let gap = TickGap {
                    mono: Duration::ZERO,
                    wall: Duration::ZERO,
                };
                heal::run_heal(gap, &mut state, &context, &public_params(), None, &mut None).await;
            }
        }
        let kept = has_session();

        joiner.stop_gossip().await;
        joiner.endpoint.close().await;
        router.shutdown().await.expect("the router stops");
        kept
    }

    /// **A node keeps a session with the rendezvous only while it wants the rendezvous.** A joiner can get its links to
    /// members before the link of that session. The session then holds a slot of the beacon for nothing, so it ends when
    /// the node looks at it next. A held reading names the same beacon as before, and it ends the session too.
    #[test]
    fn a_session_with_the_rendezvous_that_nobody_wants_ends_at_the_next_look() {
        for look in [Look::HeldReading, Look::OwnClaim, Look::HealTick] {
            ::habilis_network_test_tracing::run_multi_thread(
                ::habilis_network_test_tracing::init(),
                2,
                async move {
                    assert!(
                        !Box::pin(keeps_an_unwanted_session(look)).await,
                        "nobody wants the session, and it holds a slot of the beacon: {look:?}"
                    );
                },
            );
        }
    }

    #[test]
    fn directory_advertiser_claims_at_startup_with_probe() {
        // An advertiser must co-host the shared rendezvous from t=0 *and*
        // probe-first, so a second advertiser into the same directory defers
        // instead of binding a duplicate (which partitions the directory in
        // public mode — only one mesh is discoverable). The probe assertion
        // guards against the no-probe `Eager` policy (claims, doesn't probe).
        let _guard = ::habilis_network_test_tracing::init();
        let advertiser = config::DIRECTORY_ADVERTISER_COHOST;
        assert!(claims_at_startup(advertiser), "must claim at t=0");
        assert!(
            probes_before_claim(advertiser),
            "must probe before claiming"
        );

        // The mesh origin (`create`) claims at startup but skips the probe;
        // joiners and consumers don't claim at startup at all.
        assert!(
            claims_at_startup(CoHostPolicy::Eager),
            "an eager directory advertiser claims at startup"
        );
        assert!(
            !probes_before_claim(CoHostPolicy::Eager),
            "an eager policy does not probe before the claim"
        );
        assert!(
            !claims_at_startup(CoHostPolicy::Deferred),
            "a deferred policy does not claim at startup"
        );
        assert!(
            !claims_at_startup(CoHostPolicy::Never),
            "a never policy does not claim at startup"
        );
    }

    /// **The creator of a public mesh arms the ask of the holder.** A joiner that claims on a free
    /// reading while the creator holds is the newer claim, so the relay serves the joiner, and only
    /// the older holder, the creator, can read it. A creator that arms no ask never reads the
    /// rival, and nothing repairs the pair.
    #[test]
    fn a_creator_arms_the_ask_of_the_holder() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let params = public_params();
            let mut holder = Member::new(&params).await;
            super::arm_holder_probe(&mut holder.state, CoHostPolicy::Eager, &params);
            let armed = holder.state.next_holder_probe.is_some();
            holder.endpoint.close().await;
            assert!(
                armed,
                "the creator of a public mesh arms no ask of the holder, so it never reads a rival that claimed after it"
            );
        });
    }

    /// **A creator that yielded claims like any other member.** The creator claims with no probe,
    /// since it owns the id at t=0. After it yielded to a rival, the same rule would bind it again
    /// at its next reclaim tick, with no read of the id, and it would take the newest claim back.
    #[test]
    fn a_creator_that_yielded_probes_before_it_claims_again() {
        let _guard = ::habilis_network_test_tracing::init();
        assert!(
            !probes_before_claim(CoHostPolicy::Eager),
            "a creator claims at t=0 with no probe"
        );
        assert!(
            probes_before_claim(super::cohost_after_a_yield(CoHostPolicy::Eager)),
            "a creator that yielded probes before its next claim"
        );
        for policy in [
            CoHostPolicy::EagerProbed,
            CoHostPolicy::Deferred,
            CoHostPolicy::Never,
        ] {
            assert_eq!(
                super::cohost_after_a_yield(policy),
                policy,
                "a yield changes no other policy"
            );
        }
    }

    /// **The holder that yields changes the policy of its node.** The loop gives the answer of the
    /// probe to `apply_holder_answer` and keeps the policy that the arm holds afterwards, so a
    /// creator that yields to a rival with a lower id is an `EagerProbed` node from then on; a
    /// creator that claims again (a rival with a higher id) stays the creator.
    #[test]
    fn a_creator_that_yields_to_a_rival_changes_its_policy() {
        use crate::lookup::test_relay;
        use crate::protocol::meshes::{LookupOpts, RelayChoice};

        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (relay, _server) = test_relay::spawn_plain().await.expect("a local relay");
            let mut params = public_params();
            params.lookups = LookupOpts::new(RelayChoice::Custom(vec![relay.clone()]));
            params.bootstrap_relay = Some(relay);
            let mut holder = Member::new(&params).await;
            holder.claim(&params).await;
            let own = holder.endpoint.id();
            let mut lower = iroh::SecretKey::generate().public();
            while lower >= own {
                lower = iroh::SecretKey::generate().public();
            }
            let mut higher = iroh::SecretKey::generate().public();
            while higher <= own {
                higher = iroh::SecretKey::generate().public();
            }

            let claims_again = holder
                .apply_as(
                    CoHostPolicy::Eager,
                    &params,
                    beacon::WhoAnswer::Rival(higher, beacon::BeaconNumber(1)),
                )
                .await;
            assert_eq!(
                claims_again,
                CoHostPolicy::Eager,
                "a creator that claims again against a rival with a higher id stays the creator"
            );
            let yields = holder
                .apply_as(
                    CoHostPolicy::Eager,
                    &params,
                    beacon::WhoAnswer::Rival(lower, beacon::BeaconNumber(1)),
                )
                .await;
            assert_eq!(
                yields,
                CoHostPolicy::EagerProbed,
                "a creator that yielded to a rival with a lower id is a probed claimant from then on"
            );
            if let Some(held) = holder.rendezvous.take() {
                held.shed_and_wait().await;
            }
            holder.endpoint.close().await;
        });
    }

    #[test]
    fn rival_recheck_gates_on_probed_claims_and_public() {
        // The shed exists for claimants that took the identity on the word of
        // a probe and can therefore have raced each other into a same-id
        // split: directory advertisers and topic joiners (`EagerProbed`)…
        let _guard = ::habilis_network_test_tracing::init();
        assert!(
            rival_recheck_applies(CoHostPolicy::EagerProbed, true),
            "an eager-probe policy with probed claims applies the rival recheck"
        );
        // …and ordinary joiners (`Deferred`): a survivor of a departed origin
        // claims on a probe like anyone else, and with the shed off nothing
        // else re-arbitrates the duplicate beacons that follow. See `rival_recheck_applies`.
        assert!(
            rival_recheck_applies(CoHostPolicy::Deferred, true),
            "a deferred policy applies the rival recheck when public"
        );
        // The loopback ladder has no timed re-check: a second beacon on a loopback
        // mesh is repaired by the lower-rung check and the own-rung check of the
        // holder (`maybe_cohost`), not by a shed on a timer.
        assert!(
            !rival_recheck_applies(CoHostPolicy::EagerProbed, false),
            "the rival recheck is off for an eager-probe policy without probed claims"
        );
        assert!(
            !rival_recheck_applies(CoHostPolicy::Deferred, false),
            "the rival recheck is off for a deferred policy that is not public"
        );
        // The creator is the oldest holder, so it is the one that can read a joiner that claimed
        // after it (`a_creator_arms_the_ask_of_the_holder`). A consumer claims nothing.
        assert!(
            rival_recheck_applies(CoHostPolicy::Eager, true),
            "the rival recheck applies to the creator of a public mesh"
        );
        assert!(
            !rival_recheck_applies(CoHostPolicy::Never, true),
            "the rival recheck is off for a never policy"
        );
    }

    /// **A rung that the monitor of a retired beacon decided is not applied.**
    ///
    /// A beacon that was shed ends its monitor, and a decision that the monitor published at the
    /// same time can still reach the loop. The loop must not re-home the beacon that it holds now
    /// on it: that beacon has a monitor of its own.
    #[test]
    fn a_rung_decision_of_a_retired_monitor_is_ignored() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let rung_of = |host: &str| -> iroh::RelayUrl {
                format!("https://{host}.example/")
                    .parse()
                    .expect("a test host forms a valid https URL")
            };
            let mut params = public_params();
            params.bootstrap_relay = Some(rung_of("second"));
            let mut state = testing::fresh_state();
            let beacon = beacon::Rendezvous::for_test(loopback_endpoint().await);
            let retired = lookup::Generation::next();
            let decision = lookup::RungDecision {
                from: Some(retired),
                rung: Some(rung_of("first")),
                change: lookup::RungChange::Rehome,
            };
            let mut rendezvous = Some(beacon);

            super::super::heal::apply_rung_change(
                &mut state,
                &mut params,
                &mut rendezvous,
                decision,
            );

            assert_eq!(
                params.bootstrap_relay,
                Some(rung_of("second")),
                "a retired monitor moved the rung of the beacon that it did not watch"
            );
            let held = rendezvous
                .take()
                .expect("a retired monitor shed the beacon that it did not watch");
            held.shed_and_wait().await;
        });
    }

    /// **The rung that the monitor of the held beacon decided, or the startup probe, is applied.**
    #[test]
    fn a_rung_decision_of_the_held_beacon_or_of_the_startup_probe_is_applied() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let rung_of = |host: &str| -> iroh::RelayUrl {
                format!("https://{host}.example/")
                    .parse()
                    .expect("a test host forms a valid https URL")
            };
            for from_monitor in [true, false] {
                let mut params = public_params();
                params.bootstrap_relay = Some(rung_of("second"));
                let mut state = testing::fresh_state();
                let endpoint = loopback_endpoint().await;
                let beacon = beacon::Rendezvous::for_test(endpoint.clone());
                let from = from_monitor.then_some(beacon.generation);
                let decision = lookup::RungDecision {
                    from,
                    rung: Some(rung_of("first")),
                    change: lookup::RungChange::Rehome,
                };
                let mut rendezvous = Some(beacon);

                super::super::heal::apply_rung_change(
                    &mut state,
                    &mut params,
                    &mut rendezvous,
                    decision,
                );
                endpoint.close().await;

                assert_eq!(
                    params.bootstrap_relay,
                    Some(rung_of("first")),
                    "the rung is applied (from the monitor: {from_monitor})"
                );
                assert!(
                    rendezvous.is_none(),
                    "the beacon is shed for a re-home (from the monitor: {from_monitor})"
                );
            }
        });
    }

    /// **A failover that follows a move in place is applied, whatever the loop read in between.**
    ///
    /// The beacon on rung 1 returns to rung 0 and connects, and its monitor publishes `Moved(0)`.
    /// Rung 0 fails before the loop reads that, and the monitor publishes `Rehome(1)`. The loop
    /// must see both, in order: the move sets the rung of the beacon to 0, and the failover to 1
    /// then differs from it and sheds the beacon. A channel that keeps the last value only lost the
    /// move, compared `Rehome(1)` with the rung 1 that was registered before, found no change, and
    /// left the beacon on the failed rung 0 with no monitor to publish again.
    #[test]
    fn a_move_in_place_and_a_failover_that_the_loop_reads_together_shed_the_beacon() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let rung_of = |host: &str| -> iroh::RelayUrl {
                format!("https://{host}.example/")
                    .parse()
                    .expect("a test host forms a valid https URL")
            };
            let mut params = public_params();
            params.bootstrap_relay = Some(rung_of("second"));
            let mut state = testing::fresh_state();
            let beacon = beacon::Rendezvous::for_test(loopback_endpoint().await);
            let generation = beacon.generation;
            let (tx, mut rx): (
                mpsc::UnboundedSender<lookup::RungDecision>,
                mpsc::UnboundedReceiver<lookup::RungDecision>,
            ) = mpsc::unbounded_channel();
            tx.send(lookup::RungDecision {
                from: Some(generation),
                rung: Some(rung_of("first")),
                change: lookup::RungChange::Moved,
            })
            .expect("the receiver is alive");
            tx.send(lookup::RungDecision {
                from: Some(generation),
                rung: Some(rung_of("second")),
                change: lookup::RungChange::Rehome,
            })
            .expect("the receiver is alive");
            let mut rendezvous = Some(beacon);

            while let Ok(decision) = rx.try_recv() {
                super::super::heal::apply_rung_change(
                    &mut state,
                    &mut params,
                    &mut rendezvous,
                    decision,
                );
            }

            assert_eq!(
                params.bootstrap_relay,
                Some(rung_of("second")),
                "the failover rung is the one of the next claim"
            );
            let shed = rendezvous.is_none();
            if let Some(held) = rendezvous.take() {
                held.shed_and_wait().await;
            }
            assert!(
                shed,
                "the beacon stayed on the failed rung 0: the failover was compared with a rung that the move had not set"
            );
        });
    }

    /// **The move in place of a retired monitor does not take the place of the failover that the
    /// replacement published before it.**
    ///
    /// A beacon that is shed drops the stop of its monitor, which may still be in the await of its
    /// move in place. The replacement beacon fails over and publishes `Rehome`, and the old monitor
    /// then publishes its `Moved`. A channel that kept the last value only held the `Moved` of the
    /// retired generation, which the loop ignores, and the `Rehome` was lost, with no monitor left
    /// to publish it again. The loop reads both: it ignores the old one and applies the failover.
    #[test]
    fn a_retired_move_after_a_failover_does_not_hide_the_failover() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let rung_of = |host: &str| -> iroh::RelayUrl {
                format!("https://{host}.example/")
                    .parse()
                    .expect("a test host forms a valid https URL")
            };
            let mut params = public_params();
            params.bootstrap_relay = Some(rung_of("first"));
            let mut state = testing::fresh_state();
            let beacon = beacon::Rendezvous::for_test(loopback_endpoint().await);
            let (tx, mut rx): (
                mpsc::UnboundedSender<lookup::RungDecision>,
                mpsc::UnboundedReceiver<lookup::RungDecision>,
            ) = mpsc::unbounded_channel();
            tx.send(lookup::RungDecision {
                from: Some(beacon.generation),
                rung: Some(rung_of("second")),
                change: lookup::RungChange::Rehome,
            })
            .expect("the receiver is alive");
            tx.send(lookup::RungDecision {
                from: Some(lookup::Generation::next()),
                rung: Some(rung_of("first")),
                change: lookup::RungChange::Moved,
            })
            .expect("the receiver is alive");
            let mut rendezvous = Some(beacon);

            while let Ok(decision) = rx.try_recv() {
                super::super::heal::apply_rung_change(
                    &mut state,
                    &mut params,
                    &mut rendezvous,
                    decision,
                );
            }

            assert_eq!(
                params.bootstrap_relay,
                Some(rung_of("second")),
                "the failover of the held beacon was lost behind the move of a retired one"
            );
            let shed = rendezvous.is_none();
            if let Some(held) = rendezvous.take() {
                held.shed_and_wait().await;
            }
            assert!(shed, "the beacon was not re-homed on the failover rung");
        });
    }

    /// **A beacon that moved its own relay in place is followed by the loop, not shed.**
    ///
    /// The beacon serves on, so nothing of a new claim applies: the beacon stays held, the contest of
    /// the holder goes on, and the reading of the rendezvous stays. The loop only follows
    /// the rung: the parameters of the next claim, and the address that joiners are given.
    #[test]
    fn a_beacon_that_moved_in_place_is_followed_not_shed() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let rung_of = |host: &str| -> iroh::RelayUrl {
                format!("https://{host}.example/")
                    .parse()
                    .expect("a test host forms a valid https URL")
            };
            let mut params = public_params();
            params.bootstrap_relay = Some(rung_of("second"));
            let mut state = testing::fresh_state();
            state.claim_readings.read_free = true;
            let beacon = beacon::Rendezvous::for_test(loopback_endpoint().await);
            let decision = lookup::RungDecision {
                from: Some(beacon.generation),
                rung: Some(rung_of("first")),
                change: lookup::RungChange::Moved,
            };
            let mut rendezvous = Some(beacon);

            super::super::heal::apply_rung_change(
                &mut state,
                &mut params,
                &mut rendezvous,
                decision,
            );

            assert_eq!(
                params.bootstrap_relay,
                Some(rung_of("first")),
                "the next claim homes on the rung that the beacon moved to"
            );
            let info = state.address_book.info_of(params.id);
            let first_rung = rung_of("first");
            assert!(
                info.is_some_and(|info| info
                    .into_endpoint_addr()
                    .relay_urls()
                    .any(|url| *url == first_rung)),
                "joiners are not given the rung that the beacon moved to"
            );
            assert!(
                state.claim_readings.read_free,
                "a move in place forgot the reading of the rendezvous"
            );
            let held = rendezvous
                .take()
                .expect("the loop shed a beacon that moved in place");
            held.shed_and_wait().await;
        });
    }

    /// The protocol that a holder of these tests takes connections on.
    const HOLDER_ALPN: &[u8] = b"test/holder";

    /// An endpoint that is connected to `relay` and to no other relay.
    async fn relay_endpoint(relay: &iroh::RelayUrl) -> iroh::Endpoint {
        use iroh::RelayMode;
        use iroh::endpoint::{Builder, presets};

        let builder: Builder = iroh::Endpoint::builder(presets::Minimal)
            .relay_mode(RelayMode::custom([relay.clone()]))
            .alpns(vec![HOLDER_ALPN.to_vec()]);
        let endpoint: iroh::Endpoint = builder.bind().await.expect("an endpoint on a local relay");
        let closer = endpoint.clone();
        habilis_network_test_tracing::at_end(async move { closer.close().await });
        time::timeout(Duration::from_secs(5), endpoint.online())
            .await
            .expect("the endpoint reaches its relay");
        endpoint
    }

    /// Make an ask on the relay after the first one of `list` the one that waits for its answer. Each
    /// call is one interval later than the one before it, by `now`.
    fn ask_the_second_relay(
        state: &mut state::EventLoopState,
        list: &[iroh::RelayUrl],
        now: &mut clock::Instant,
    ) {
        // The first call of a state arms the first ask; a later one is not due at the same time.
        let early = state.later_rungs.take_due(list, list.first(), *now);
        *now += tuning::LATER_RUNG_ASK_INTERVAL;
        let asked = state.later_rungs.take_due(list, list.first(), *now);
        assert_eq!(early, None, "no ask is due before its interval");
        assert_eq!(asked.as_ref(), list.get(1), "the second relay is asked");
    }

    /// **A holder is dialled on the relay where it is, which need not be the relay of its beacon.**
    ///
    /// The ask goes to the second relay of the list, where the beacon of the holder is. The holder
    /// itself is connected to the third relay only.
    #[test]
    fn a_holder_that_is_not_on_the_relay_of_its_beacon_is_reached() {
        reaches_a_holder_on(2);
    }

    /// **A holder on the first relay of the list is reached**, though its beacon is on the second.
    #[test]
    fn a_holder_on_the_first_relay_is_reached() {
        reaches_a_holder_on(0);
    }

    /// Answer for a holder that is connected to the relay `home` of 3 and to no other, asked on the
    /// second, and dial it.
    fn reaches_a_holder_on(home: usize) {
        use crate::lookup::test_relay;

        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async move {
                let (first, _first) = test_relay::spawn_plain().await.expect("a local relay");
                let (second, _second) = test_relay::spawn_plain().await.expect("a local relay");
                let (third, _third) = test_relay::spawn_plain().await.expect("a local relay");
                let list = [first, second, third];
                let holder = relay_endpoint(list.get(home).expect("a relay of the list")).await;
                let accepting = holder.clone();
                let _accepts = task::spawn(async move {
                    while let Some(incoming) = accepting.accept().await {
                        if let Ok(connection) = incoming.await {
                            connection.closed().await;
                        }
                    }
                });
                let params = public_params();
                let asker = relay_endpoint(list.first().expect("a relay of the list")).await;
                let book = lookup::address_book(&asker);
                let mut member = Member::with_endpoint(&params, asker).await;
                member.state.address_book = book;
                let mut now = clock::Instant::now();
                ask_the_second_relay(&mut member.state, &list, &mut now);

                let answer = beacon::WhoAnswer::Rival(holder.id(), beacon::BeaconNumber(1));
                member.apply_later(&params, answer).await;

                let dial = member.endpoint.connect(holder.id(), HOLDER_ALPN);
                let connected = time::timeout(Duration::from_secs(10), dial).await;
                assert!(
                    matches!(connected, Ok(Ok(_))),
                    "the holder is not reached: {connected:?}"
                );
            },
        );
    }

    /// **The answer of a later relay reads as a peer of unknown transports, and as a browser only
    /// after no direct path was found.** It names relays and no IP address, which says nothing about
    /// the holder.
    #[test]
    fn a_holder_on_a_later_relay_is_probed_first_and_offered_a_session_after() {
        use crate::transport::{UdpTransport, UnicastPool};
        use habilis_network_iroh_webrtc_transport::{WebRtcHandle, WebRtcTransport};

        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let relay = |raw: &str| -> iroh::RelayUrl {
                    raw.parse().expect("a literal https URL parses")
                };
                let list = [relay("https://a.invalid/"), relay("https://b.invalid/")];
                let params = public_params();
                let mut member = Member::new(&params).await;
                let id = member.endpoint.id();
                member.state.webrtc = Some(WebRtcHandle::new(WebRtcTransport::new(id)));
                member.state.local_udp_transport = UdpTransport::Present;
                member.state.relay_transport = PayloadPath::DirectOnly;
                member.state.unicast_pool = UnicastPool::new(member.endpoint.clone(), false);
                let holder = iroh::SecretKey::generate().public();
                let answer = beacon::WhoAnswer::Rival(holder, beacon::BeaconNumber(1));

                let mut now = clock::Instant::now();
                ask_the_second_relay(&mut member.state, &list, &mut now);
                member.apply_later(&params, answer).await;
                assert!(
                    !member
                        .state
                        .lane_session_wanted(holder, clock::Instant::now()),
                    "a holder of unknown transports is probed over UDP, with no session"
                );

                let verdict = no_direct_path(&member, holder);
                member.apply_outcome(&params, verdict).await;
                ask_the_second_relay(&mut member.state, &list, &mut now);
                member.apply_later(&params, answer).await;
                assert!(
                    member
                        .state
                        .lane_session_wanted(holder, clock::Instant::now()),
                    "a holder with no direct path can be a browser: it is offered a session"
                );
                let target = GraftTarget {
                    peer: holder,
                    rendezvous: params.id,
                };
                let request =
                    graft_request(&mut member.state, target, 16, clock::Instant::now(), true);
                assert_eq!(
                    request,
                    GraftRequest::Join,
                    "the link that waited for its path is still asked with a Join"
                );
                member.state.webrtc_admission.close();
            },
        );
    }

    /// The verdict of the probe of `holder` that runs now: no direct path.
    fn no_direct_path(member: &Member, holder: iroh::EndpointId) -> probe::DirectOutcome {
        let Some(DirectState::Pending(probe)) = member.state.direct.get(&holder).copied() else {
            panic!("no probe of the holder runs");
        };
        let news = probe::PathNews::ProbeEnded {
            probe,
            direct: false,
        };
        probe::DirectOutcome { peer: holder, news }
    }

    /// The state of a member on a lookup-only mesh with a `WebRTC` handle and UDP.
    fn lookup_only_with_webrtc(member: &mut Member) {
        use crate::transport::{UdpTransport, UnicastPool};
        use habilis_network_iroh_webrtc_transport::{WebRtcHandle, WebRtcTransport};

        let id = member.endpoint.id();
        member.state.webrtc = Some(WebRtcHandle::new(WebRtcTransport::new(id)));
        member.state.local_udp_transport = UdpTransport::Present;
        member.state.relay_transport = PayloadPath::DirectOnly;
        member.state.unicast_pool = UnicastPool::new(member.endpoint.clone(), false);
    }

    /// 2 relays that nothing serves, for the tests that dial nobody.
    fn unserved_list() -> [iroh::RelayUrl; 2] {
        let relay =
            |raw: &str| -> iroh::RelayUrl { raw.parse().expect("a literal https URL parses") };
        [relay("https://a.invalid/"), relay("https://b.invalid/")]
    }

    /// The request that a graft of `holder` makes now.
    fn graft_of(
        member: &mut Member,
        holder: iroh::EndpointId,
        rendezvous: iroh::EndpointId,
    ) -> GraftRequest {
        let target = GraftTarget {
            peer: holder,
            rendezvous,
        };
        graft_request(&mut member.state, target, 16, clock::Instant::now(), false)
    }

    /// A member with no address of its own and no `WebRTC` handle: no lane can serve its pairs.
    async fn member_with_no_lane(
        params: &beacon::RendezvousParams,
        relay: &iroh::RelayUrl,
    ) -> Member {
        use crate::transport::UdpTransport;
        use iroh::RelayMode;
        use iroh::endpoint::{Builder, presets};

        let builder: Builder = iroh::Endpoint::builder(presets::Minimal)
            .relay_mode(RelayMode::custom([relay.clone()]))
            .clear_ip_transports();
        let endpoint: iroh::Endpoint = builder.bind().await.expect("an endpoint on a local relay");
        let closer = endpoint.clone();
        habilis_network_test_tracing::at_end(async move { closer.close().await });
        time::timeout(Duration::from_secs(5), endpoint.online())
            .await
            .expect("the endpoint reaches its relay");
        let mut member = Member::with_endpoint(params, endpoint).await;
        member.state.local_udp_transport = UdpTransport::Absent;
        member.state.relay_transport = PayloadPath::DirectOnly;
        member
    }

    /// **A holder whose session round failed is probed or offered a session again.**
    ///
    /// A round that fails leaves no verdict, and a later answer must not wait for one for ever.
    #[test]
    fn a_failed_session_round_does_not_end_the_asks() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let list = unserved_list();
                let params = public_params();
                let mut member = Member::new(&params).await;
                lookup_only_with_webrtc(&mut member);
                let (proven, mut verdicts) = mpsc::unbounded_channel();
                member.state.direct_proven = proven;
                let holder = iroh::SecretKey::generate().public();
                let answer = beacon::WhoAnswer::Rival(holder, beacon::BeaconNumber(1));
                let mut now = clock::Instant::now();

                ask_the_second_relay(&mut member.state, &list, &mut now);
                member.apply_later(&params, answer).await;
                // The loop reads the verdict, and the probe is over.
                let first = time::timeout(Duration::from_secs(30), verdicts.recv()).await;
                let first = first.expect("the first answer probes").expect("a verdict");
                member.apply_outcome(&params, first).await;
                ask_the_second_relay(&mut member.state, &list, &mut now);
                member.apply_later(&params, answer).await;
                // The round of the second answer fails.
                assert!(
                    member.state.webrtc_admission.cancel_round(holder),
                    "the second answer offers a session"
                );
                member.state.webrtc_admission.note_round_failed(holder);

                // The third probes and offers nothing, and the fourth offers again: they take turns.
                ask_the_second_relay(&mut member.state, &list, &mut now);
                member.apply_later(&params, answer).await;
                assert!(
                    !member.state.webrtc_admission.cancel_round(holder),
                    "the third answer offers a session and probes nothing"
                );
                // The loop reads the verdict, and the probe is over.
                let third = time::timeout(Duration::from_secs(30), verdicts.recv()).await;
                let third = third.expect("the third answer probes").expect("a verdict");
                member.apply_outcome(&params, third).await;
                ask_the_second_relay(&mut member.state, &list, &mut now);
                member.apply_later(&params, answer).await;
                assert!(
                    member.state.webrtc_admission.cancel_round(holder),
                    "the fourth answer offers a session"
                );
                assert!(verdicts.try_recv().is_err(), "and probes nothing");
                member.state.webrtc_admission.close();
            },
        );
    }

    /// The next answer about `holder`, which must probe it.
    async fn the_next_answer_probes(
        member: &mut Member,
        params: &beacon::RendezvousParams,
        holder: iroh::EndpointId,
        now: &mut clock::Instant,
    ) -> probe::DirectOutcome {
        let (proven, mut verdicts) = mpsc::unbounded_channel();
        member.state.direct_proven = proven;
        ask_the_second_relay(&mut member.state, &unserved_list(), now);
        member
            .apply_later(
                params,
                beacon::WhoAnswer::Rival(holder, beacon::BeaconNumber(1)),
            )
            .await;
        let verdict = time::timeout(Duration::from_secs(30), verdicts.recv()).await;
        let verdict = verdict.expect("the answer probes nobody: the holder waits for ever");
        verdict.expect("a verdict")
    }

    /// The next answer about `holder`, which must offer it a session. The round then ends, with no word of it.
    async fn the_next_answer_offers(
        member: &mut Member,
        params: &beacon::RendezvousParams,
        holder: iroh::EndpointId,
        now: &mut clock::Instant,
    ) {
        ask_the_second_relay(&mut member.state, &unserved_list(), now);
        member
            .apply_later(
                params,
                beacon::WhoAnswer::Rival(holder, beacon::BeaconNumber(1)),
            )
            .await;
        assert!(
            member.state.webrtc_admission.cancel_round(holder),
            "the answer offers a session"
        );
    }

    /// **A holder that waits for nothing is probed again**: a round that ends without a success and
    /// without a failure leaves no probe and no round in flight.
    #[test]
    fn a_holder_with_nothing_in_flight_is_probed_again() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let params = public_params();
                let mut member = Member::new(&params).await;
                lookup_only_with_webrtc(&mut member);
                let holder = iroh::SecretKey::generate().public();
                let mut now = clock::Instant::now();
                let first = the_next_answer_probes(&mut member, &params, holder, &mut now).await;
                member.apply_outcome(&params, first).await;
                the_next_answer_offers(&mut member, &params, holder, &mut now).await;

                the_next_answer_probes(&mut member, &params, holder, &mut now).await;
                member.state.webrtc_admission.close();
            },
        );
    }

    /// **The asks of a node that lost its beacon and holds again reach the holder that it left
    /// waiting for a session.**
    #[test]
    fn a_holder_left_pending_by_an_earlier_holding_is_probed_again() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let params = public_params();
                let mut member = Member::new(&params).await;
                lookup_only_with_webrtc(&mut member);
                let holder = iroh::SecretKey::generate().public();
                let mut now = clock::Instant::now();
                let first = the_next_answer_probes(&mut member, &params, holder, &mut now).await;
                member.apply_outcome(&params, first).await;
                the_next_answer_offers(&mut member, &params, holder, &mut now).await;
                member.state.webrtc_admission.note_round_failed(holder);

                let arm = super::CohostArm {
                    policy: CoHostPolicy::EagerProbed,
                    params: &params,
                    started: clock::Instant::now(),
                };
                let node = member.endpoint.id();
                super::start_later_rung_probe_if_due(
                    &mut member.state,
                    &arm,
                    false,
                    &mut None,
                    node,
                )
                .await;

                the_next_answer_probes(&mut member, &params, holder, &mut now).await;
                member.state.webrtc_admission.close();
            },
        );
    }

    /// **The `Join` that waited for a path goes out at a full view too**: a member with a full
    /// view accepts a `Join`, and this is how the holder's link to the other group is made.
    #[test]
    fn the_join_of_a_holder_goes_out_at_a_full_view() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                // The gossip of a test member is gone once it is built, so a `Join` cannot be sent.
                habilis_network_test_tracing::expect_warn(
                    "habilis_network::transport",
                    "graft request failed",
                );
                let params = public_params();
                let mut member = Member::new(&params).await;
                let holder = iroh::SecretKey::generate().public();
                member.state.later_rungs.join_wanted.insert(holder);

                // A view that wants no link is full.
                member.graft_proven(&params, holder, 0).await;

                assert!(
                    !member.state.later_rungs.join_wanted.contains(&holder),
                    "the Join was not asked for"
                );
                assert_eq!(
                    member.sender.asked_to_join(),
                    [holder],
                    "the graft at a full view is a Join"
                );
            },
        );
    }

    /// A member whose first answer about `holder` probed it in vain, and the verdict of the
    /// probe: the `Join` waits.
    async fn probed_holder(
        params: &beacon::RendezvousParams,
        holder: iroh::EndpointId,
        now: &mut clock::Instant,
    ) -> (Member, probe::DirectOutcome) {
        let mut member = Member::new(params).await;
        lookup_only_with_webrtc(&mut member);
        let (proven, mut verdicts) = mpsc::unbounded_channel();
        member.state.direct_proven = proven;
        ask_the_second_relay(&mut member.state, &unserved_list(), now);
        member
            .apply_later(
                params,
                beacon::WhoAnswer::Rival(holder, beacon::BeaconNumber(1)),
            )
            .await;
        assert!(
            member.state.later_rungs.join_wanted.contains(&holder),
            "the premise: the Join waits for the probe"
        );
        let verdict = time::timeout(Duration::from_secs(30), verdicts.recv()).await;
        let outcome = verdict.expect("a verdict in time").expect("a verdict");
        (member, outcome)
    }

    #[test]
    fn a_probe_that_fails_ends_the_wait_for_the_join() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let params = public_params();
                let holder = iroh::SecretKey::generate().public();
                let mut now = clock::Instant::now();
                let (mut member, outcome) =
                    Box::pin(probed_holder(&params, holder, &mut now)).await;

                member.apply_outcome(&params, outcome).await;

                assert!(
                    !member.state.later_rungs.join_wanted.contains(&holder),
                    "a later graft would still ask with a Join"
                );
                member.state.webrtc_admission.close();
            },
        );
    }

    #[test]
    fn a_session_round_that_fails_ends_the_wait_for_the_join() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let params = public_params();
                let holder = iroh::SecretKey::generate().public();
                let mut now = clock::Instant::now();
                let (mut member, outcome) =
                    Box::pin(probed_holder(&params, holder, &mut now)).await;
                member.apply_outcome(&params, outcome).await;
                the_next_answer_offers(&mut member, &params, holder, &mut now).await;
                let arm = super::CohostArm {
                    policy: CoHostPolicy::EagerProbed,
                    params: &params,
                    started: clock::Instant::now(),
                };
                let node = member.endpoint.id();
                super::start_later_rung_probe_if_due(
                    &mut member.state,
                    &arm,
                    true,
                    &mut None,
                    node,
                )
                .await;
                let waits = member.state.later_rungs.join_wanted.contains(&holder);

                member.state.webrtc_admission.note_round_failed(holder);
                super::start_later_rung_probe_if_due(
                    &mut member.state,
                    &arm,
                    true,
                    &mut None,
                    node,
                )
                .await;

                assert!(waits, "with no failed round, the Join still waits");
                assert!(
                    !member.state.later_rungs.join_wanted.contains(&holder),
                    "a later graft would still ask with a Join"
                );
                member.state.webrtc_admission.close();
            },
        );
    }

    /// **The `Join` waits for a session round as it waits for a probe.** The round writes no mark on the holder. The
    /// failed round of an earlier answer is on record, and the next answer finds the round still out.
    #[test]
    fn the_join_of_a_holder_waits_for_its_session_round() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let params = public_params();
                let holder = iroh::SecretKey::generate().public();
                let answer = beacon::WhoAnswer::Rival(holder, beacon::BeaconNumber(1));
                let mut now = clock::Instant::now();
                let (mut member, first) = Box::pin(probed_holder(&params, holder, &mut now)).await;
                member.apply_outcome(&params, first).await;
                the_next_answer_offers(&mut member, &params, holder, &mut now).await;
                member.state.webrtc_admission.note_round_failed(holder);
                let third = the_next_answer_probes(&mut member, &params, holder, &mut now).await;
                member.apply_outcome(&params, third).await;

                ask_the_second_relay(&mut member.state, &unserved_list(), &mut now);
                member.apply_later(&params, answer).await;
                let offered = member.state.later_rungs.join_wanted.contains(&holder);
                let arm = super::CohostArm {
                    policy: CoHostPolicy::EagerProbed,
                    params: &params,
                    started: clock::Instant::now(),
                };
                let node = member.endpoint.id();
                super::start_later_rung_probe_if_due(
                    &mut member.state,
                    &arm,
                    true,
                    &mut None,
                    node,
                )
                .await;
                let after_a_tick = member.state.later_rungs.join_wanted.contains(&holder);
                ask_the_second_relay(&mut member.state, &unserved_list(), &mut now);
                member.apply_later(&params, answer).await;

                assert!(offered, "the answer that offers a session keeps the Join");
                assert!(after_a_tick, "the round is out, and its Join was dropped");
                assert!(
                    member.state.later_rungs.join_wanted.contains(&holder),
                    "the next answer finds the round out, and dropped the Join"
                );
                assert!(
                    !member.state.probe_in_flight(holder),
                    "the next answer probes a holder whose round is out"
                );
                assert!(
                    member.state.webrtc_admission.cancel_round(holder),
                    "the premise: the round is still out"
                );
                member.state.webrtc_admission.close();
            },
        );
    }

    /// **A session that is wanted keeps the `Join` before its round starts.**
    #[test]
    fn the_join_of_a_holder_waits_for_a_session_that_is_wanted() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let params = public_params();
                let holder = iroh::SecretKey::generate().public();
                let answer = beacon::WhoAnswer::Rival(holder, beacon::BeaconNumber(1));
                let mut now = clock::Instant::now();
                let (mut member, first) = Box::pin(probed_holder(&params, holder, &mut now)).await;
                member.apply_outcome(&params, first).await;
                // The table starts no round with a peer that is denied.
                member.state.webrtc_admission.deny(holder, true);

                ask_the_second_relay(&mut member.state, &unserved_list(), &mut now);
                member.apply_later(&params, answer).await;

                assert!(!member.state.seeks_path(holder), "the premise: no round");
                assert!(
                    member.state.later_rungs.join_wanted.contains(&holder),
                    "the answer that wants a session dropped the Join"
                );
                member.state.webrtc_admission.close();
            },
        );
    }

    /// **A round that runs holds back no link that needs no wait.** The relay carries payload here, and the holder
    /// offered a session of its own, which this node answers.
    #[test]
    fn a_holder_that_offers_a_session_is_joined_at_once_over_the_relay() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                // The gossip of a test member ends after it is built, so a `Join` can fail.
                habilis_network_test_tracing::expect_warn(
                    "habilis_network::beacon",
                    "was not asked for",
                );
                let params = public_params();
                let holder = iroh::SecretKey::generate().public();
                let mut now = clock::Instant::now();
                let mut member = Member::new(&params).await;
                lookup_only_with_webrtc(&mut member);
                member.state.relay_transport = PayloadPath::RelayAllowed;
                let handle = member.state.webrtc.clone().expect("a `WebRTC` handle");
                let admission = member.state.webrtc_admission.clone();
                let round = admission.try_admit(holder, &handle).expect("a free table");

                ask_the_second_relay(&mut member.state, &unserved_list(), &mut now);
                member
                    .apply_later(
                        &params,
                        beacon::WhoAnswer::Rival(holder, beacon::BeaconNumber(1)),
                    )
                    .await;

                assert!(
                    member.state.webrtc_admission.negotiating(holder),
                    "the premise: the round runs"
                );
                assert!(
                    !member.state.later_rungs.join_wanted.contains(&holder),
                    "the link waits for a round that it does not need"
                );
                assert_eq!(
                    member.sender.asked_to_join(),
                    [holder],
                    "the answer asks for the link to the holder"
                );
                drop(round);
                member.state.webrtc_admission.close();
            },
        );
    }

    /// The failed round of an earlier answer stays on record. It does not end the wait while the
    /// probe of a later answer runs, or while its verdict is not yet read.
    #[test]
    fn an_old_failed_round_does_not_end_the_wait_of_a_later_probe() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let params = public_params();
                let holder = iroh::SecretKey::generate().public();
                let answer = beacon::WhoAnswer::Rival(holder, beacon::BeaconNumber(1));
                let mut now = clock::Instant::now();
                let (mut member, outcome) =
                    Box::pin(probed_holder(&params, holder, &mut now)).await;
                let (proven, mut verdicts) = mpsc::unbounded_channel();
                member.state.direct_proven = proven;
                let list = unserved_list();
                let arm = super::CohostArm {
                    policy: CoHostPolicy::EagerProbed,
                    params: &params,
                    started: clock::Instant::now(),
                };
                let node = member.endpoint.id();

                member.apply_outcome(&params, outcome).await;
                ask_the_second_relay(&mut member.state, &list, &mut now);
                member.apply_later(&params, answer).await;
                assert!(
                    member.state.webrtc_admission.cancel_round(holder),
                    "the premise: the second answer offers a session"
                );
                member.state.webrtc_admission.note_round_failed(holder);
                ask_the_second_relay(&mut member.state, &list, &mut now);
                member.apply_later(&params, answer).await;

                super::start_later_rung_probe_if_due(
                    &mut member.state,
                    &arm,
                    true,
                    &mut None,
                    node,
                )
                .await;
                assert!(
                    member.state.later_rungs.join_wanted.contains(&holder),
                    "the probe is out, and its Join was dropped"
                );

                let verdict = time::timeout(Duration::from_secs(30), verdicts.recv()).await;
                let later = verdict.expect("a verdict in time").expect("a verdict");
                super::start_later_rung_probe_if_due(
                    &mut member.state,
                    &arm,
                    true,
                    &mut None,
                    node,
                )
                .await;
                assert!(
                    member.state.later_rungs.join_wanted.contains(&holder),
                    "the verdict is not read, and the Join was dropped"
                );

                member.apply_outcome(&params, later).await;
                assert!(
                    !member.state.later_rungs.join_wanted.contains(&holder),
                    "a later graft would still ask with a Join"
                );
                member.state.webrtc_admission.close();
            },
        );
    }

    /// The 3 ways a member that runs on lets go of its beacon.
    #[derive(Debug, Clone, Copy)]
    enum LetGo {
        Rehome,
        LowerRung,
        Rival,
    }

    const EVERY_LET_GO: [LetGo; 3] = [LetGo::Rehome, LetGo::LowerRung, LetGo::Rival];

    /// Let go of a beacon that `member` holds, as `way` does it.
    async fn let_go(member: &mut Member, params: &mut beacon::RendezvousParams, way: LetGo) {
        let beacon = beacon::Rendezvous::for_test(loopback_endpoint().await);
        let mut rendezvous = Some(beacon);
        match way {
            LetGo::Rehome => {
                let decision = lookup::RungDecision {
                    from: None,
                    rung: Some("https://moved.example/".parse().expect("a test URL")),
                    change: lookup::RungChange::Rehome,
                };
                super::super::heal::apply_rung_change(
                    &mut member.state,
                    params,
                    &mut rendezvous,
                    decision,
                );
            }
            LetGo::LowerRung => {
                super::shed_beacon(&mut member.state, params, &mut rendezvous);
            }
            LetGo::Rival => {
                let arm = super::CohostArm {
                    policy: CoHostPolicy::EagerProbed,
                    params,
                    started: clock::Instant::now(),
                };
                super::release_to_rival(&mut member.state, &arm, &mut rendezvous);
            }
        }
        assert!(rendezvous.is_none(), "the premise: {way:?} lets go");
    }

    #[test]
    fn an_answer_that_comes_after_the_beacon_is_let_go_is_dropped() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                for way in EVERY_LET_GO {
                    let mut params = public_params();
                    let holder = iroh::SecretKey::generate().public();
                    let mut member = Member::new(&params).await;
                    lookup_only_with_webrtc(&mut member);
                    let mut now = clock::Instant::now();
                    ask_the_second_relay(&mut member.state, &unserved_list(), &mut now);

                    let_go(&mut member, &mut params, way).await;
                    member
                        .apply_later(
                            &params,
                            beacon::WhoAnswer::Rival(holder, beacon::BeaconNumber(1)),
                        )
                        .await;

                    assert!(
                        !member.state.direct.contains_key(&holder),
                        "{way:?}: the holder is linked by an ask of a beacon that is gone"
                    );
                    assert!(
                        !member.state.later_rungs.join_wanted.contains(&holder),
                        "{way:?}: a Join waits"
                    );
                    member.state.webrtc_admission.close();
                }
            },
        );
    }

    #[test]
    fn the_wait_for_a_join_ends_as_the_beacon_is_let_go() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                for way in EVERY_LET_GO {
                    let mut params = public_params();
                    let holder = iroh::SecretKey::generate().public();
                    let mut member = Member::new(&params).await;
                    member.state.later_rungs.join_wanted.insert(holder);

                    let_go(&mut member, &mut params, way).await;

                    assert!(
                        !member.state.later_rungs.join_wanted.contains(&holder),
                        "{way:?}: a proven path would still send the Join"
                    );
                }
            },
        );
    }

    #[test]
    fn a_holder_that_is_in_the_mesh_again_ends_the_wait_for_the_join() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let params = public_params();
                let holder = iroh::SecretKey::generate().public();
                let mut member = Member::new(&params).await;
                member.state.later_rungs.join_wanted.insert(holder);
                let own = member.endpoint.id();

                // Its `PeerInfo` says that it holds the rendezvous, so the gossip reaches it.
                member.state.note_rival_beacon_flag(
                    own,
                    Identity::generate().author_key(),
                    holder,
                    RivalFlag {
                        held: true,
                        proven: true,
                    },
                    clock::Instant::now(),
                );

                assert!(
                    !member.state.later_rungs.join_wanted.contains(&holder),
                    "a later graft would still ask with a Join"
                );
            },
        );
    }

    /// **The `Join` of a holder ends with its wait**: with the link, however it came, with the
    /// `Join` that was sent at once, and when the node holds nothing. A graft of the peer after
    /// that only fills a view, so it evicts nobody.
    #[test]
    fn a_later_graft_of_a_holder_is_a_neighbor_request() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                // The gossip of a test member is gone once it is built, so a `Join` cannot be sent.
                habilis_network_test_tracing::expect_warn(
                    "habilis_network::beacon",
                    "was not asked for",
                );
                let list = unserved_list();
                let params = public_params();
                let holder = iroh::SecretKey::generate().public();
                let answer = beacon::WhoAnswer::Rival(holder, beacon::BeaconNumber(1));
                let mut now = clock::Instant::now();

                let mut linked = Member::new(&params).await;
                lookup_only_with_webrtc(&mut linked);
                ask_the_second_relay(&mut linked.state, &list, &mut now);
                linked.apply_later(&params, answer).await;
                linked.state.link(holder);
                assert_eq!(
                    graft_of(&mut linked, holder, params.id),
                    GraftRequest::Neighbor,
                    "the holder linked by another way"
                );

                let mut sent = Member::new(&params).await;
                lookup_only_with_webrtc(&mut sent);
                ask_the_second_relay(&mut sent.state, &list, &mut now);
                sent.apply_later(&params, answer).await;
                sent.state.relay_transport = PayloadPath::RelayAllowed;
                ask_the_second_relay(&mut sent.state, &list, &mut now);
                sent.apply_later(&params, answer).await;
                assert_eq!(
                    graft_of(&mut sent, holder, params.id),
                    GraftRequest::Neighbor,
                    "the Join went out at once"
                );
                assert_eq!(
                    sent.sender.asked_to_join(),
                    [holder],
                    "the second answer sends the one Join"
                );

                let mut shed = Member::new(&params).await;
                lookup_only_with_webrtc(&mut shed);
                ask_the_second_relay(&mut shed.state, &list, &mut now);
                shed.apply_later(&params, answer).await;
                let arm = super::CohostArm {
                    policy: CoHostPolicy::EagerProbed,
                    params: &params,
                    started: clock::Instant::now(),
                };
                let node = shed.endpoint.id();
                super::start_later_rung_probe_if_due(&mut shed.state, &arm, false, &mut None, node)
                    .await;
                assert_eq!(
                    graft_of(&mut shed, holder, params.id),
                    GraftRequest::Neighbor,
                    "the node holds nothing"
                );

                let (relay, _server) = lookup::test_relay::spawn_plain()
                    .await
                    .expect("a local relay");
                let mut laneless = member_with_no_lane(&params, &relay).await;
                ask_the_second_relay(&mut laneless.state, &list, &mut now);
                laneless.apply_later(&params, answer).await;
                assert_eq!(
                    graft_of(&mut laneless, holder, params.id),
                    GraftRequest::Neighbor,
                    "nothing waits for a holder that no lane can serve"
                );
                linked.state.webrtc_admission.close();
                sent.state.webrtc_admission.close();
                shed.state.webrtc_admission.close();
            },
        );
    }
}
