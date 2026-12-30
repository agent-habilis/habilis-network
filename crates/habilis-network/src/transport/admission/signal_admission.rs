//! The admission gate of the signalling plane.
use crate::lookup::EndpointError;
use crate::transport::{ceiling, probe, webrtc};

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use iroh::EndpointId;
use iroh::endpoint::{Connection, WeakConnectionHandle};
use n0_future::task::AbortHandle;

use crate::util::bounded_fifo_set::BoundedFifoSet;
use crate::util::clock::Instant;
use crate::util::jitter::Spread;
use crate::util::tuning;

use super::{
    AdmissionGuard, BeaconBegun, BusyGuard, Claim, ConnectionHook, Inner, LedgerView, NewRest,
    Preempted, Refusal, RefusalBackoff, RoundEpoch, RoundFailure, Sessions, Side, Slot, sampler,
};
use tokio::sync::mpsc;

/// How long an answer counts. Longer than one retry round of an offer or a probe, which the
/// heal and alive ticks drive, so a member that is still there counts again in time, and one
/// that left stops counting.
pub(crate) const ANSWER_HOLDS: Duration = Duration::from_secs(60);

use crate::transport;
use iroh::endpoint::ConnectionError;
use n0_future::{task, time};
use tokio::sync::{Notify, Notify as tokio_Notify};
/// The one place a direct-peer slot is granted, for both roles.
///
/// # Examples
///
/// A signal admission decides which peers may open a `WebRTC` session through the signal. The doc test compiles it but does not run it.
///
/// ```no_run
/// use habilis_network::net::direct::SignalAdmission;
///
/// # fn demo(admission: SignalAdmission) {
/// let _ = admission;
/// # }
/// ```
#[derive(Debug, Clone)]
pub struct SignalAdmission {
    // the table and the sampler share the inner state
    pub(crate) inner: Arc<Mutex<Inner>>,
    pub(crate) cap: usize,
    /// The mesh lets no payload ride the relay, so the hook keeps watch over the paths
    /// of the connections (see [`ConnectionHook`]). Set once the router, which knows the
    /// mesh policy, is built.
    pub(crate) watch_paths: Arc<AtomicBool>,
    /// Woken when a round ends, offered or answered, so that the event loop can offer the
    /// sessions that the budget kept back (see [`Self::slot_freed`]).
    pub(crate) freed: Arc<tokio_Notify>,
    /// Wakes each caller that waits for the end of a round (see [`Self::round_over`]). It is not `freed`, which keeps
    /// one permit for the one loop that spends the budget.
    pub(crate) round_ended: Arc<tokio_Notify>,
}

impl SignalAdmission {
    /// The table of the sessions of the underlay. A session there is a route edge, not a cache
    /// entry: at the cap it refuses a newcomer and evicts nobody, so a route that other members use
    /// does not end because a node learned of one more. Above the cap a pair has no session and
    /// routes through others.
    #[must_use]
    pub fn new_route_table(cap: usize) -> Self {
        let table = Self::new(cap);
        table.lock().ceiling = ceiling::Ceiling::refusing(cap);
        table
    }

    /// The table of the beacon of a public rendezvous: it answers offers and makes none. The link to its `holder` joins
    /// the rendezvous to the mesh, so it is held like the link to the rendezvous in the table of a member
    /// (see [`Self::set_rendezvous`]).
    #[must_use]
    pub(crate) fn of_the_beacon(holder: EndpointId) -> Self {
        let table = Self::new(tuning::MAX_CONNECTIONS);
        {
            let mut inner = table.lock();
            inner.refused = RefusalBackoff::of_an_answerer();
            inner.we_evicted = None;
            inner.ceiling.set_rendezvous(holder);
        }
        table
    }

    /// Whether a table that refuses at its ceiling refuses `peer` now: it holds no unit, and the units
    /// and the rounds in flight fill the cap.
    fn refuses_at_cap(&self, inner: &Inner, peer: EndpointId) -> bool {
        if !inner.ceiling.refuses() || inner.ceiling.holds(peer) {
            return false;
        }
        let own_round = usize::from(inner.negotiating(peer));
        inner.ceiling.units() + inner.places_of_rounds() - own_round >= self.cap
    }

    /// How many new rounds the table admits now: the cap less the units and the rounds in flight.
    #[cfg(any(feature = "multihop", test))]
    #[must_use]
    pub(crate) fn room(&self) -> usize {
        let mut inner = self.lock();
        // A session that ended still holds its unit until a sample reaps it: the loop asks for room
        // right after a session ends, and must see the unit free.
        inner.sample();
        self.cap
            .saturating_sub(inner.ceiling.units() + inner.places_of_rounds())
    }

    /// An admission table with a ceiling of `cap` direct connections and none in use.
    #[must_use]
    pub fn new(cap: usize) -> Self {
        Self {
            // the table and the sampler share the inner state
            inner: Arc::new(Mutex::new(Inner {
                slots: HashMap::new(),
                epoch_floor: RoundEpoch::FIRST,
                given_up: BoundedFifoSet::new(tuning::GIVEN_UP_ROUNDS),
                refused: RefusalBackoff::default(),
                answered_at: None,
                rendezvous: None,
                own_beacon: BeaconBegun::default(),
                hub: None,
                sampler_running: false,
                wake_is_out: false,
                closed: false,
                ceiling: ceiling::Ceiling::new(cap),
                evicted_by: ceiling::EvictionBackoff::default(),
                we_evicted: Some(ceiling::EvictionBackoff::default()),
                denied: HashSet::new(),
                proven_sink: None,
                relay_refused_sink: None,
                path_sink: None,
                pair_moved_sink: None,
                local: None,
                #[cfg(test)]
                rounds_begun: 0,
            })),
            cap,
            // the flag is shared by the table and the hook
            watch_paths: Arc::new(AtomicBool::new(false)),
            // the slot-freed signal is shared with the pool that waits on it
            freed: Arc::new(tokio_Notify::new()),
            // each caller that waits for a round shares the wake with the table
            round_ended: Arc::new(tokio_Notify::new()),
        }
    }

    /// The cap this table enforces: D, the most `WebRTC` sessions the node holds.
    #[must_use]
    pub fn cap(&self) -> usize {
        self.cap
    }

    /// Whether the hook watches the paths of the connections: on when the mesh lets no
    /// payload ride the relay.
    pub(crate) fn watch_paths(&self, on: bool) {
        self.watch_paths.store(on, Ordering::Relaxed);
    }

    #[cfg(any(test, all(feature = "iroh-test-utils", not(target_arch = "wasm32"))))]
    /// Tests only: whether the hook recorded a live connection to `peer`.
    pub(crate) fn has_live_connection(&self, peer: EndpointId) -> bool {
        self.lock().slots.get(&peer).is_some_and(|slot| {
            let mut live = slot.conns.iter().filter_map(WeakConnectionHandle::upgrade);
            live.any(|connection| connection.close_reason().is_none())
        })
    }

    /// The peers whose session nothing has held for `window` (see
    /// [`Inner::take_idle`]). Each is handed back once, and the caller detaches
    /// it.
    pub(crate) fn idle_sessions(&self, now: Instant, window: Duration) -> Vec<EndpointId> {
        self.lock().take_idle(now, window)
    }

    /// The selected path of `peer`, read from the live connections that the hook
    /// recorded for it: the gossip link, the pooled unicast connection, and the inbound
    /// ones. iroh selects a path per connection, so the best of them stands for the pair
    /// (see [`best_kind`](probe::best_kind)): a link that is still on the relay
    /// can sit beside one that is already direct. A pair that only gossips has no pooled
    /// connection, and this is how the engine sees it. `None` if the peer has no live
    /// connection with a selected path. On the underlay a peer that has a relay link beside a
    /// session reads as the session (`[Relay, WebRtc]` reads `WebRtc`), whatever connection
    /// came first.
    pub(crate) fn selected_kind(&self, peer: EndpointId) -> Option<probe::PathKind> {
        let handles: Vec<WeakConnectionHandle> = {
            let inner = self.lock();
            inner
                .slots
                .get(&peer)
                .map(|slot| slot.conns.clone())
                .unwrap_or_default()
        };
        let connections = handles.iter().filter_map(WeakConnectionHandle::upgrade);
        let live = connections.filter(|connection| connection.close_reason().is_none());
        let kinds = live.map(|connection| probe::selected_kind(&connection));
        probe::best_kind(kinds)
    }

    /// Whether any live connection of `peer` with a selected path reads below IP: the relay, a
    /// session or a route (see [`any_not_ip`](probe::any_not_ip)).
    pub(crate) fn any_connection_not_ip(&self, peer: EndpointId) -> bool {
        let handles: Vec<WeakConnectionHandle> = {
            let inner = self.lock();
            inner
                .slots
                .get(&peer)
                .map(|slot| slot.conns.clone())
                .unwrap_or_default()
        };
        let connections = handles.iter().filter_map(WeakConnectionHandle::upgrade);
        let live = connections.filter(|connection| connection.close_reason().is_none());
        let kinds = live.map(|connection| probe::selected_kind(&connection));
        probe::any_not_ip(kinds)
    }

    /// The endpoint hook that reports every connection to this table. Install
    /// it on the endpoint builder, before bind.
    #[must_use]
    pub fn connection_hook(&self) -> ConnectionHook {
        ConnectionHook {
            admission: self.clone(),
        }
    }

    /// Tests only: a round that answers `peer`, for a slot that no round holds. The accept claims with
    /// [`Self::try_admit_answer`].
    #[cfg(test)]
    pub(crate) fn try_admit<Handle>(
        &self,
        peer: EndpointId,
        handle: &Handle,
    ) -> Result<AdmissionGuard, Refusal>
    where
        Handle: Sessions + Clone,
    {
        self.try_admit_at(peer, handle, Instant::now())
    }

    /// Tests only: [`Self::try_admit`] at the time `now`.
    #[cfg(test)]
    pub(crate) fn try_admit_at<Handle>(
        &self,
        peer: EndpointId,
        handle: &Handle,
        now: Instant,
    ) -> Result<AdmissionGuard, Refusal>
    where
        Handle: Sessions + Clone,
    {
        self.admit(peer, handle, now, Side::Answering, Claim::Free)
    }

    /// Claim the slot of `peer` for the answer to its offer. The newest offer of a peer is its round, so it takes the
    /// slot from the answer to an older one, and from the offer of this node when `peer` has the lower id than `local`.
    ///
    /// The claim is one step: the round that yields ends only when the offer is admitted, and nobody else takes the
    /// slot between the two. Each round has an epoch, so the guard of the round that yielded releases nothing.
    ///
    /// # Errors
    /// A [`Refusal`] saying which gate closed. All of them are "not now": none is a fault, and all but `ShuttingDown`
    /// clear on their own. A refused offer ends no round.
    pub(crate) fn try_admit_answer<Handle>(
        &self,
        peer: EndpointId,
        handle: &Handle,
        local: EndpointId,
    ) -> Result<AdmissionGuard, Refusal>
    where
        Handle: Sessions + Clone,
    {
        let claim = if peer < local {
            Claim::FromAnyRound
        } else {
            Claim::FromAnswer
        };
        self.admit(peer, handle, Instant::now(), Side::Answering, claim)
    }

    /// The one way to a slot, offered or answered. Synchronous by design: the whole decision happens under one lock with
    /// nothing awaited inside, which is what lets in-flight rounds be counted against the cap without a lock ever
    /// crossing a suspension point.
    pub(crate) fn admit<Handle>(
        &self,
        peer: EndpointId,
        handle: &Handle,
        now: Instant,
        side: Side,
        claim: Claim,
    ) -> Result<AdmissionGuard, Refusal>
    where
        Handle: Sessions + Clone,
    {
        let mut inner = self.lock();
        if inner.closed {
            return Err(Refusal::ShuttingDown);
        }
        // Our own offer needs no round while the pair has a session. A peer that offers can have lost its half: the answer
        // finds out, and replaces the session.
        // Nesting the transport's own lock is safe: it is a leaf, with no path
        // back into us.
        if side == Side::Offering && handle.has_session(&peer) {
            return Err(Refusal::HaveSession);
        }
        let yields = inner
            .slots
            .get(&peer)
            .is_some_and(|slot| slot.yields_to(claim));
        match inner.round_refusal(peer, side, now) {
            Some(Refusal::InFlight) if yields => {}
            Some(refusal) => return Err(refusal),
            None => {}
        }
        // Only the offer of the peer: our own offer, from a frame that is held for it, is a send.
        let evicted_lately = inner
            .we_evicted
            .as_ref()
            .is_some_and(|we_evicted| we_evicted.holds(&peer, now));
        if side == Side::Answering && evicted_lately {
            return Err(Refusal::Evicted);
        }
        // The remote side of a pinned pair is not pinned on its own side, and offers. A session
        // would take a unit, or evict a peer, at the ceiling that pinned the pair.
        if side == Side::Answering && inner.ceiling.pinned(peer) {
            return Err(Refusal::Pinned);
        }
        // At the cap, a sample first: a session that ended frees its unit only when it is reaped.
        if self.refuses_at_cap(&inner, peer) {
            inner.sample();
        }
        if self.refuses_at_cap(&inner, peer) {
            return Err(Refusal::AtCapacity);
        }
        if inner.hub.is_none() {
            // the table keeps the hub as a shared trait object
            inner.hub = Some(Arc::new(handle.clone()));
        }
        let yielded = inner.slot(peer).yield_to(claim);
        if matches!(yielded, Preempted::GivenUp(_)) {
            inner.give_up_admitted(peer);
        }
        let epoch = inner.slot(peer).begin(side);
        #[cfg(test)]
        {
            inner.rounds_begun += 1;
        }
        drop(inner);
        if let Preempted::GivenUp(task) = yielded {
            if let Some(abort) = task {
                abort.abort();
            }
            tracing::debug!(target: transport::LOG_TARGET, peer = %peer.fmt_short(), "gave up our round for the next offer of the peer");
            self.round_ended.notify_waiters();
        }
        Ok(AdmissionGuard {
            admission: self.clone(),
            peer,
            epoch,
        })
    }

    /// Claim the slot of `peer` for an offer of this node. It takes the slot from no round. It gives the slot up only to
    /// the offer of a peer with a lower id, see [`Self::try_admit_answer`].
    pub(crate) fn try_admit_offer<Handle>(
        &self,
        peer: EndpointId,
        handle: &Handle,
    ) -> Result<AdmissionGuard, Refusal>
    where
        Handle: Sessions + Clone,
    {
        self.try_admit_offer_at(peer, handle, Instant::now())
    }

    pub(crate) fn try_admit_offer_at<Handle>(
        &self,
        peer: EndpointId,
        handle: &Handle,
        now: Instant,
    ) -> Result<AdmissionGuard, Refusal>
    where
        Handle: Sessions + Clone,
    {
        self.admit(peer, handle, now, Side::Offering, Claim::Free)
    }

    /// The identity of `peer` has a new holder, or none: a round of this node that was started
    /// against the previous holder cannot find the new one, and holds the slot for the whole round
    /// deadline. End it, so that the next offer is made at once, and forget the wait that the
    /// refusals of the previous holder earned. The round that was ended holds no slot any more, so whatever its
    /// task still notes is dropped (see [`AdmissionGuard`]). Returns whether a round was ended.
    pub(crate) fn cancel_round(&self, peer: EndpointId) -> bool {
        self.cancel_round_if(peer, |_slot| true)
    }

    /// [`Self::cancel_round`] for a beacon that is no other one than before: a round that reached somebody reached
    /// that beacon, and stays. A round with no signal connection can have started while nobody held the identity.
    pub(crate) fn cancel_unreached_round(&self, peer: EndpointId) -> bool {
        self.cancel_round_if(peer, |slot| !slot.reached)
    }

    fn cancel_round_if(&self, peer: EndpointId, ends: impl FnOnce(&Slot) -> bool) -> bool {
        let mut inner = self.lock();
        inner.refused.forget(&peer);
        let Some(slot) = inner
            .slots
            .get_mut(&peer)
            .filter(|slot| slot.state.is_held() && ends(slot))
        else {
            return false;
        };
        if let Some(abort) = slot.end_round() {
            abort.abort();
        }
        inner.give_up_admitted(peer);
        drop(inner);
        tracing::debug!(target: transport::LOG_TARGET, peer = %peer.fmt_short(), "cancelled the signalling round of a peer whose holder changed");
        self.note_round_ended();
        true
    }

    /// The signal connection of the round `epoch` with `peer` is up, from [`AdmissionGuard::note_reached`].
    pub(crate) fn note_reached(&self, peer: EndpointId, epoch: RoundEpoch) {
        if let Some(slot) = self.lock().slots.get_mut(&peer) {
            slot.note_reached(epoch);
        }
    }

    /// The round `epoch` with `peer` failed, from [`AdmissionGuard::share_failure`]. The error is there before the lock
    /// goes, so a caller that finds the next failure in the slot reads this one first.
    pub(crate) fn share_failure(&self, peer: EndpointId, epoch: RoundEpoch, error: &EndpointError) {
        let mut inner = self.lock();
        let slot = inner.slots.get_mut(&peer);
        if let Some(failure) = slot.and_then(|slot| slot.fail(epoch)) {
            failure.note(error);
        }
    }

    /// Take back the round `round` of `peer`: cancel it if it still runs, and detach the session of
    /// the peer, which it attached. Does nothing once a later round took the slot, or the round was
    /// given up: what the peer holds now is not of this round.
    pub(crate) fn take_back_round<Handle: Sessions>(
        &self,
        peer: EndpointId,
        round: RoundEpoch,
        handle: &Handle,
    ) {
        let mut inner = self.lock();
        // Also with no slot, or a later round in it: a success of this round can still wait.
        inner.given_up.insert((peer, round));
        let Some(slot) = inner
            .slots
            .get_mut(&peer)
            .filter(|slot| slot.epoch == round)
        else {
            return;
        };
        let held = slot.state.is_held();
        // Also for a round that ended: its epoch is stale from here on.
        if let Some(abort) = slot.end_round() {
            abort.abort();
        }
        // An aborted round never reaches its error branch, so this records no wait of its own.
        inner.refused.forget(&peer);
        // Under the lock, so that no round is admitted between the check and this. The lock of the
        // transport is a leaf.
        let _ = handle.detach(&peer);
        drop(inner);
        if held {
            self.note_round_ended();
        }
    }

    /// Record the task holding `peer`'s slot, so shutdown can cancel it.
    ///
    /// Separate from the claim because the slot must be claimed *before* the
    /// task is spawned — that ordering is what bounds the task count — and the
    /// abort handle does not exist until after.
    ///
    /// `epoch` names the round, from [`AdmissionGuard::epoch`]. A round that was given up before
    /// its task was recorded has its task aborted here.
    pub(crate) fn track(&self, peer: EndpointId, epoch: RoundEpoch, abort: AbortHandle) {
        let mut inner = self.lock();
        let unrecorded = match inner.slots.get_mut(&peer) {
            Some(slot) => slot.track(epoch, abort),
            None => Some(abort),
        };
        if let Some(cancelled) = unrecorded {
            cancelled.abort();
        }
    }

    /// Tests only: `peer` refused us at its cap, with no round that says so (see [`AdmissionGuard::note_refused`]).
    #[cfg(test)]
    pub(crate) fn note_refused(&self, peer: EndpointId) {
        self.lock().refused.note(peer, Instant::now());
    }

    /// Tests only: the underlay of `peer` turned us away, with no round that says so (see
    /// [`AdmissionGuard::note_not_a_neighbor`]).
    #[cfg(test)]
    pub(crate) fn note_not_a_neighbor(&self, peer: EndpointId) -> bool {
        self.lock().refused.note_stranger(peer, Instant::now())
    }

    /// Forget that peers turned our offers away as not a neighbor, and the wait that a second
    /// turn-away earned: this node just sent its link vector, and the vector is what they lacked.
    #[cfg(any(feature = "multihop", test))]
    pub(crate) fn forget_not_a_neighbor(&self) {
        self.lock().refused.forget_strangers(Instant::now());
    }

    /// Tests only: a round with `peer` ended in a session, with no round that says so (see
    /// [`AdmissionGuard::note_session_for`]).
    #[cfg(test)]
    pub(crate) fn note_success(&self, peer: EndpointId) {
        let victims = self
            .lock()
            .session_attached(peer, ceiling::DialReason::Demand);
        victims.end();
    }

    /// The round `round` with `peer` ended in a session, from [`AdmissionGuard::note_session_for`]. Only while that
    /// round holds the slot; returns whether it did, see [`Inner::holds_or_drops`].
    #[must_use]
    pub(super) fn note_success_of_round(
        &self,
        peer: EndpointId,
        round: RoundEpoch,
        reason: ceiling::DialReason,
    ) -> bool {
        let mut inner = self.lock();
        if !inner.holds_or_drops(peer, round) {
            return false;
        }
        let victims = inner.session_attached(peer, reason);
        drop(inner);
        victims.end();
        true
    }

    /// [`Self::note_success_of_round`] for a session that may evict nobody, from
    /// [`AdmissionGuard::note_session_of_door`]: registers it only if it fits, and returns whether it did. The check
    /// and the registration are under one lock, and so is the detach of a session that did not fit. A stale round is
    /// [`Inner::holds_or_drops`]'s to drop.
    #[must_use]
    pub(super) fn note_success_without_eviction(
        &self,
        peer: EndpointId,
        round: RoundEpoch,
    ) -> bool {
        let mut inner = self.lock();
        if !inner.holds_or_drops(peer, round) {
            return false;
        }
        // A session that ended holds its unit until a sample reaps it.
        if !inner.ceiling.registers_without_eviction(peer) {
            inner.sample();
        }
        if !inner.ceiling.registers_without_eviction(peer) {
            // The peer took the round, so it is not refusing us.
            inner.refused.forget(&peer);
            // Under the lock, so that it is this round's session. The lock of the transport is a
            // leaf.
            if let Some(hub) = &inner.hub {
                let _ = hub.detach(&peer);
            }
            tracing::debug!(target: transport::LOG_TARGET, %peer, "no room for the session of a knock: detached");
            return false;
        }
        let victims = inner.session_attached(peer, ceiling::DialReason::Demand);
        drop(inner);
        victims.end();
        true
    }

    /// Drop what the ended rounds with `peer` said, and the wait that its refusals earned: the peer at that
    /// address is not the one that refused (a new holder of the rendezvous id), or the endpoint is gone.
    pub(crate) fn forget_refusal(&self, peer: EndpointId) {
        self.lock().refused.forget(&peer);
    }

    /// `peer` is the rendezvous identity of the mesh, and `begun` says whether this run has
    /// begun to bind a beacon for it. Wired before the first claim.
    pub(crate) fn watch_own_beacon(&self, peer: EndpointId, begun: BeaconBegun) {
        let mut inner = self.lock();
        inner.rendezvous = Some(peer);
        inner.own_beacon = begun;
    }

    /// Whether this run has begun to bind a beacon, see [`Self::watch_own_beacon`].
    pub(crate) fn began_beacon(&self) -> bool {
        self.lock().own_beacon.is_set()
    }

    /// Whether a remote endpoint answered in the last [`ANSWER_HOLDS`] before `now`.
    pub(crate) fn saw_answer(&self, now: Instant) -> bool {
        self.lock()
            .answered_at
            .is_some_and(|noted| now.saturating_duration_since(noted) < ANSWER_HOLDS)
    }

    /// Tests only: a round with `peer` failed, with no round that says so (see [`AdmissionGuard::note_failed`]).
    #[cfg(test)]
    pub(crate) fn note_round_failed(&self, peer: EndpointId) {
        let rest = self.lock().refused.note_failed(peer, Instant::now());
        if let Some(rest) = rest {
            self.end_rest_later(peer, rest);
        }
    }

    /// Read at `now` which sessions ended since the last call. Each one gives its unit back, and a short one is a failed
    /// round, see [`LastRound::Session`](super::LastRound::Session).
    pub(crate) fn note_ended_sessions(&self, now: Instant) {
        let mut rests = Vec::new();
        let mut inner = self.lock();
        let Some(hub) = inner.hub.clone() else {
            return;
        };
        inner.sample();
        let ended: Vec<(EndpointId, Instant)> = inner
            .refused
            .with_session()
            .filter(|(peer, _)| !hub.has_session(peer))
            .collect();
        for (peer, since) in ended {
            let rest = inner.refused.session_ended(peer, now);
            let lived = now.saturating_duration_since(since);
            tracing::debug!(target: transport::LOG_TARGET, %peer, lived_ms = lived.as_millis(), rests = rest.is_some(), "a session ended");
            rests.extend(rest.map(|rest| (peer, rest)));
        }
        drop(inner);
        for (peer, rest) in rests {
            self.end_rest_later(peer, rest);
        }
    }

    /// The network of this node changed (an outage, or a new own address that says so): the rounds that failed before it
    /// say nothing about the paths of now. The peers that rest are offered again at once, and the next failure starts
    /// at the first step of the wait.
    pub(crate) fn note_network_changed(&self) {
        self.lock().refused.network_changed(Instant::now());
        self.freed.notify_one();
    }

    /// `peer` names another address. That ends the longest rest after its failed rounds, and no shorter one: the peer
    /// says it, and it can say it at any time.
    pub(crate) fn note_peer_moved(&self, peer: EndpointId) {
        let ended = self.lock().refused.peer_moved(peer, Instant::now());
        if ended {
            self.freed.notify_one();
        }
    }

    /// End `rest` of `peer` after its window, and wake the loop, so that the peer is offered again.
    pub(crate) fn end_rest_later(&self, peer: EndpointId, rest: NewRest) {
        let admission = self.clone();
        task::spawn(async move {
            time::sleep(rest.window).await;
            let ended = Instant::now();
            admission.lock().refused.end_rest(peer, rest.since, ended);
            admission.freed.notify_one();
        });
    }

    /// Wake the loop after [`tuning::FAILED_ROUND_RETRY`], as the end of a round does, so that it offers to the members
    /// that need a session. One wake is out at a time: its pass reads each member that the node heard before it.
    pub(crate) fn offer_again_soon(&self) {
        let mut inner = self.lock();
        if inner.wake_is_out {
            return;
        }
        inner.wake_is_out = true;
        drop(inner);
        let admission = self.clone();
        task::spawn(async move {
            time::sleep(tuning::FAILED_ROUND_RETRY).await;
            admission.lock().wake_is_out = false;
            admission.freed.notify_one();
        });
    }

    /// Whether the transport holds a session with `peer`.
    pub(crate) fn has_session(&self, peer: &EndpointId) -> bool {
        let inner = self.lock();
        inner.hub.as_ref().is_some_and(|hub| hub.has_session(peer))
    }

    /// Whether `peer` rests after a round that failed: the pass at the end of a round leaves it out, until
    /// [`Self::end_rest_later`] ends the rest.
    pub(crate) fn is_resting(&self, peer: &EndpointId) -> bool {
        self.lock().refused.rests(peer, Instant::now())
    }

    /// Whether an offer of this node to `peer` can start a round now: the table refuses none with the peer, and the
    /// pair is not pinned to multihop, which the plan of a session leaves alone. This reads the reasons of the peer
    /// alone. A table that is closed refuses each peer, and only a route table ([`Self::new_route_table`]) refuses at
    /// its cap.
    pub(crate) fn can_offer(&self, peer: EndpointId) -> bool {
        let inner = self.lock();
        let refusal = inner.round_refusal(peer, Side::Offering, Instant::now());
        refusal.is_none() && !inner.ceiling.pinned(peer)
    }

    /// Whether a `WebRTC` negotiation round with `peer` has failed, or was refused, since its last success. A peer
    /// that no round was tried with for [`tuning::CAP_REFUSAL_COOLDOWN_MAX`] counts as untried.
    pub(crate) fn has_failed_round(&self, peer: &EndpointId) -> bool {
        self.lock().refused.has_failed(peer, Instant::now())
    }

    /// When the last round with `peer` ended, whatever its end: the order of the offers. `None` for a peer that no
    /// round was tried with, and it comes first.
    pub(crate) fn last_round_end(&self, peer: &EndpointId) -> Option<Instant> {
        self.lock().refused.last_end(peer)
    }

    /// Drop what the ended rounds left of each peer that `is_member` does not name. The release of an endpoint drops
    /// it too (see [`Self::forget_refusal`]), but a round that runs then notes its end after the release.
    pub(crate) fn retain_rounds(&self, is_member: impl Fn(&EndpointId) -> bool) {
        self.lock().refused.retain(is_member);
    }

    /// How many rounds the table admitted, offered and answered.
    #[cfg(all(test, feature = "host"))]
    pub(crate) fn rounds_begun(&self) -> usize {
        self.lock().rounds_begun
    }

    /// How many peers have an entry that says how their ended rounds went.
    #[cfg(test)]
    pub(crate) fn remembered_rounds(&self) -> usize {
        self.lock().refused.len()
    }

    /// Cancel every round in flight and refuse all later admissions.
    ///
    /// Called from `ProtocolHandler::shutdown`, which the Router awaits before
    /// closing the endpoint — so aborting rather than draining is the right
    /// semantic: an in-flight negotiation has nothing left to attach to.
    ///
    /// Each aborted task drops its `AdmissionGuard`, which is what empties the
    /// table; nothing here removes entries itself.
    pub(crate) fn close(&self) {
        let mut inner = self.lock();
        inner.closed = true;
        inner.release_pins();
        for slot in inner.slots.values() {
            if let Some(abort) = slot.state.running() {
                abort.abort();
            }
        }
    }

    /// Whether a round with `peer` holds a slot right now, in either role.
    pub(crate) fn negotiating(&self, peer: EndpointId) -> bool {
        self.lock().negotiating(peer)
    }

    /// Woken once, with a stored permit, after any round ended: several ends in a row wake it
    /// once, and the pass that follows spends the whole budget that they freed, so one wake is
    /// enough. The end of a round that failed counts as much as one that attached, and no
    /// `DirectOutcome` is sent for it: a round writes no `Pending` mark, so there is none to end.
    pub(crate) fn slot_freed(&self) -> Arc<Notify> {
        Arc::clone(&self.freed)
    }

    pub(crate) fn release(&self, peer: EndpointId, epoch: RoundEpoch) {
        let ended: bool = {
            let mut inner = self.lock();
            inner
                .slots
                .get_mut(&peer)
                .is_some_and(|slot| slot.release(epoch))
        };
        if ended {
            self.note_round_ended();
        }
    }

    /// A round let its slot go: wake the loop, and each caller that waits for a round.
    fn note_round_ended(&self) {
        self.freed.notify_one();
        self.round_ended.notify_waiters();
    }

    /// Wait until no round with `peer` runs, offered or answered. An offer that was given up for the offer of the peer is
    /// not over, because the answer to that one is the round of the pair now.
    ///
    /// # Errors
    /// The error of the round, if it failed: the one that its own caller gets.
    pub(crate) async fn round_over(&self, peer: EndpointId) -> Result<(), EndpointError> {
        let mut waited: Option<RoundFailure> = None;
        loop {
            // Made before the look at the slot, so an end between the look and the wait wakes it too.
            let ended = self.round_ended.notified();
            let running = self.running_round(peer);
            // Read after the look at the slot: a round that holds it no more has said all that it says.
            if let Some(error) = waited.as_ref().and_then(RoundFailure::error) {
                return Err(error);
            }
            if running.is_none() {
                return Ok(());
            }
            waited = running;
            ended.await;
        }
    }

    /// The round that holds the slot of `peer`, if one does, by its failure to come.
    fn running_round(&self, peer: EndpointId) -> Option<RoundFailure> {
        let inner = self.lock();
        let slot = inner.slots.get(&peer);
        slot.filter(|slot| slot.state.is_held())
            .map(|slot| slot.failure.clone())
    }

    pub(crate) fn in_flight(&self) -> usize {
        self.lock().rounds_in_flight()
    }

    /// Put a connection under its peer, and start the sampler if it is not
    /// running.
    pub(crate) fn note_connection(&self, connection: &Connection) {
        let peer = connection.remote_id();
        let handle = connection.weak_handle();
        let mut inner = self.lock();
        if inner.closed {
            return;
        }
        inner.slot(peer).conns.push(handle);
        let own_beacon = inner.own_beacon.is_set() && inner.rendezvous == Some(peer);
        if !own_beacon {
            inner.answered_at = Some(Instant::now());
        }
        let evictions: ceiling::Admission = if connection.alpn() != transport::UNICAST_ALPN {
            ceiling::Admission::default()
        } else if connection.side().is_client() {
            inner.ceiling.register_quic(peer, Instant::now())
        } else {
            inner.ceiling.register_inbound(peer, Instant::now())
        };
        inner.sync_pin(peer, "inbound connection");
        let victims = inner.take_victims(&evictions, "a connection");
        if !inner.sampler_running {
            inner.sampler_running = true;
            sampler::spawn_sampler(Arc::downgrade(&self.inner), tuning::SLOT_SWEEP);
        }
        drop(inner);
        if connection.alpn() == transport::UNICAST_ALPN {
            self.watch_for_eviction(connection.clone());
        }
        victims.end();
    }

    /// The paths of each open connection of `peer` but the one with `except` as its stable id, for
    /// the gate of an acceptor. The paths are read after the table is let go.
    pub(crate) fn facts_of_other_connections(
        &self,
        peer: EndpointId,
        except: usize,
    ) -> Vec<Vec<transport::payload_path::PathFact>> {
        let connections: Vec<Connection> = {
            let inner = self.lock();
            inner.slots.get(&peer).map_or_else(Vec::new, |slot| {
                slot.conns
                    .iter()
                    .filter_map(WeakConnectionHandle::upgrade)
                    .collect()
            })
        };
        let open: Vec<&Connection> = connections
            .iter()
            .filter(|connection| {
                connection.close_reason().is_none() && connection.stable_id() != except
            })
            .collect();
        open.into_iter()
            .map(transport::payload_path::PathFact::of)
            .collect()
    }

    /// Whether `peer` is pinned to multihop: a dial planned it, or its pinned connection is open.
    pub(crate) fn is_pinned(&self, peer: EndpointId) -> bool {
        self.lock().ceiling.pinned(peer)
    }

    /// Whether `peer` holds an extra: a connection or a session that took no unit (see
    /// [`ceiling::Ceiling::is_extra`]).
    pub(crate) fn is_extra(&self, peer: EndpointId) -> bool {
        self.lock().ceiling.is_extra(peer)
    }

    /// Whether `peer` holds a demoted direct unicast connection above the ceiling (see
    /// [`ceiling::Ceiling::is_demoted_quic`]).
    pub(crate) fn is_demoted_quic(&self, peer: EndpointId) -> bool {
        self.lock().ceiling.is_demoted_quic(peer)
    }

    /// The pinned peers that hold their connection now.
    pub(crate) fn pinned_peers(&self) -> Vec<EndpointId> {
        self.lock().ceiling.pinned_connected()
    }

    /// `peer` is the rendezvous of the mesh: a member at its ceiling may still return to it and hold
    /// it. The link takes no unit, no admission evicts it, and a visit is never refused for the
    /// ceiling (see [`ceiling::Ceiling::set_rendezvous`]).
    pub(crate) fn set_rendezvous(&self, peer: EndpointId) {
        self.lock().ceiling.set_rendezvous(peer);
    }

    /// The endpoint that this table serves, once `set_local` named it.
    pub(crate) fn local(&self) -> Option<EndpointId> {
        self.lock().local
    }

    /// The short ids of the peers that hold a connection or a session, for a debug line.
    pub(crate) fn holders(&self) -> String {
        let inner = self.lock();
        let quic: Vec<EndpointId> = inner.ceiling.quic_peers();
        let session: Vec<EndpointId> = inner.ceiling.session_peers();
        format!(
            "quic=[{}] session=[{}]",
            short_list(&quic),
            short_list(&session)
        )
    }

    /// The endpoint that this table serves. The pin of a peer reaches its path selector.
    pub(crate) fn set_local(&self, local: EndpointId) {
        self.lock().local = Some(local);
    }

    /// How a new dial to `peer` goes, decided under the lock of the table so that parallel dials
    /// cannot all take the last unit. `route` says whether multihop reaches the peer. A pinned peer
    /// reaches the path selector of the endpoint before the dial starts.
    pub(crate) fn plan_dial(
        &self,
        peer: EndpointId,
        route: bool,
        reason: ceiling::DialReason,
    ) -> ceiling::DialPlan {
        let mut inner = self.lock();
        let plan = inner.ceiling.plan_dial(peer, route, reason);
        inner.sync_pin(peer, "plan_dial");
        plan
    }

    /// Whether a dial that no send asked for may take a unit for `peer` now (see
    /// [`ceiling::Ceiling::has_room`]). It reserves nothing.
    #[cfg(test)]
    pub(crate) fn has_room(&self, peer: EndpointId) -> bool {
        self.lock().ceiling.has_room(peer)
    }

    /// Whether what the round `round` of `peer` made still counts: no take-back and no later round
    /// gave the slot a new epoch. A slot that the sample dropped says nothing, so it counts.
    pub(crate) fn is_live_round(&self, peer: EndpointId, round: RoundEpoch) -> bool {
        self.lock()
            .slots
            .get(&peer)
            .is_none_or(|slot| slot.epoch.holds(round))
    }

    /// Whether a success of the round `round` of `peer` that waits for the event loop is stale: the
    /// round was given up, which also a slot that the sample dropped cannot hide, or it is not
    /// live, see [`Self::is_live_round`].
    pub(crate) fn is_stale_round(&self, peer: EndpointId, round: RoundEpoch) -> bool {
        let given_up = self.lock().given_up.contains(&(peer, round));
        given_up || !self.is_live_round(peer, round)
    }

    /// Whether a signalling round with `peer` runs.
    pub(crate) fn holds_round(&self, peer: EndpointId) -> bool {
        self.negotiating(peer)
    }

    /// Whether a new session with `peer` fits without an eviction: [`ceiling::Ceiling::has_room`], with
    /// the rounds in flight counted as units. A round holds no unit until its session registers, so
    /// `has_room` alone lets every peer of a pass through, and the sessions then evict each other.
    /// A pass that offers to many peers asks this again after each offer, and stops at the free
    /// units.
    pub(crate) fn session_fits_without_eviction(&self, peer: EndpointId) -> bool {
        let inner = self.lock();
        inner.ceiling.has_room_for(peer, inner.places_of_rounds())
    }

    /// Reserve a unit for a dial that no send asked for, or refuse it when the ceiling is full (see
    /// [`ceiling::Ceiling::reserve_proactive`]).
    pub(crate) fn reserve_proactive(&self, peer: EndpointId) -> bool {
        self.lock().ceiling.reserve_proactive(peer)
    }

    /// [`Self::reserve_proactive`] for a probe. A peer that evicted our connection lately gets no probe, unless it
    /// holds a unit of this node now.
    pub(crate) fn reserve_probe(&self, peer: EndpointId) -> bool {
        let mut inner = self.lock();
        let evicted = inner.evicted_by.holds(&peer, Instant::now());
        (!evicted || inner.ceiling.holds(peer)) && inner.ceiling.reserve_proactive(peer)
    }

    /// The dial of `peer` that [`Self::plan_dial`] planned ended without a connection.
    pub(crate) fn release_dial(&self, peer: EndpointId) {
        let mut inner = self.lock();
        inner.ceiling.release_dial(peer);
        inner.sync_pin(peer, "release_dial");
    }

    /// When `conn` closes, whatever the reason, the peer leaves the ledger unless it holds another
    /// unicast connection: a unit ends with its last connection. When the peer closes it with the
    /// `EVICTED` code, note that too, so that no proactive dial goes back to that peer for a while.
    pub(crate) fn watch_for_eviction(&self, connection: Connection) {
        let admission = self.clone();
        task::spawn(async move {
            let reason = connection.closed().await;
            let peer = connection.remote_id();
            let mut inner = admission.lock();
            inner.drop_quic_without_connection(peer);
            // The connection that this peer opened may have been the one that kept the selector
            // pin off: read the pin again.
            inner.sync_pin(peer, "connection closed");
            if let ConnectionError::ApplicationClosed(close) = reason
                && close.error_code.into_inner() == u64::from(webrtc::close_code::EVICTED)
            {
                let spread = Spread::new(rand::Rng::random_range(&mut rand::rng(), -1.0..=1.0));
                inner.evicted_by.note(peer, Instant::now(), spread);
            }
        });
    }

    /// A send or a stream is in flight on the connection of `peer`: the ledger does not
    /// evict it until the guard is dropped.
    pub(crate) fn busy(&self, peer: EndpointId) -> BusyGuard {
        let mark = self.lock().ceiling.busy_begin(peer);
        BusyGuard {
            admission: self.clone(),
            peer,
            mark,
        }
    }

    /// When the ledger last saw `peer` used, for a test.
    #[cfg(test)]
    pub(crate) fn last_use(&self, peer: EndpointId) -> Option<Instant> {
        self.lock().ceiling.last_use(peer)
    }

    /// Whether a send or a stream is in flight on `peer`, for a test.
    #[cfg(test)]
    pub(crate) fn is_busy(&self, peer: EndpointId) -> bool {
        self.lock()
            .ceiling
            .unused_for(peer, Instant::now())
            .is_none()
    }

    /// Note an eviction by `peer`, for a test that does not run the eviction.
    #[cfg(test)]
    pub(crate) fn note_evicted(&self, peer: EndpointId) {
        self.lock()
            .evicted_by
            .note(peer, Instant::now(), Spread::ZERO);
    }

    /// Tests only: refuse every round with `peer`, the ones this node offers and the ones it
    /// answers, or lift the refusal. A test uses it to keep two members from forming a direct
    /// session, so that their traffic has to take the multihop route. A test that keeps a pair
    /// apart denies each member on the other's node: the refusal is one-sided.
    #[cfg(any(test, feature = "iroh-test-utils"))]
    pub(crate) fn deny(&self, peer: EndpointId, denied: bool) {
        let mut inner = self.lock();
        if denied {
            inner.denied.insert(peer);
        } else {
            inner.denied.remove(&peer);
        }
    }

    /// Whether a test denied `peer`. The underlay tick reads it, so it exists where the
    /// underlay does.
    #[cfg(any(feature = "multihop", test))]
    pub(crate) fn is_denied(&self, peer: EndpointId) -> bool {
        self.lock().denied.contains(&peer)
    }

    /// Whether `peer` evicted our connection lately, so that no proactive dial goes to it.
    pub(crate) fn evicted_recently(&self, peer: EndpointId) -> bool {
        self.lock().evicted_by.holds(&peer, Instant::now())
    }

    /// The gossip neighbors changed. A session counts only while its peer is not one, so a
    /// peer that stops being a neighbor can take the ceiling over.
    pub(crate) fn set_neighbors(&self, neighbors: &HashSet<EndpointId>) {
        let mut inner = self.lock();
        let evictions = inner.ceiling.set_neighbors(neighbors, Instant::now());
        for peer in neighbors {
            inner.sync_pin(*peer, "set_neighbors");
        }
        let victims = inner.take_victims(&evictions, "a gossip neighbor");
        drop(inner);
        victims.end();
    }

    /// The event loop's channel for the sessions that this node answered.
    pub(crate) fn set_proven_sink(&self, sink: mpsc::UnboundedSender<probe::DirectOutcome>) {
        self.lock().proven_sink = Some(sink);
    }

    /// The event loop's channel for the dialed gossip links that left a direct path.
    pub(crate) fn set_path_sink(&self, sink: mpsc::UnboundedSender<probe::PathChange>) {
        self.lock().path_sink = Some(sink);
    }

    /// The event loop's channel for the connections that took a direct path or left one.
    pub(crate) fn set_pair_moved_sink(&self, sink: mpsc::UnboundedSender<probe::PairMoved>) {
        self.lock().pair_moved_sink = Some(sink);
    }

    pub(crate) fn pair_moved_sink(&self) -> Option<mpsc::UnboundedSender<probe::PairMoved>> {
        self.lock().pair_moved_sink.clone()
    }

    pub(crate) fn set_relay_refused_sink(&self, sink: mpsc::UnboundedSender<probe::RelayRefused>) {
        self.lock().relay_refused_sink = Some(sink);
    }

    pub(crate) fn relay_refused_sink(&self) -> Option<mpsc::UnboundedSender<probe::RelayRefused>> {
        self.lock().relay_refused_sink.clone()
    }

    pub(crate) fn path_sink(&self) -> Option<mpsc::UnboundedSender<probe::PathChange>> {
        self.lock().path_sink.clone()
    }

    /// A session to `peer` attached on the answering side. The loop flushes the frames held for the
    /// peer, if there are any: the offering side does the same on its own attach.
    pub(crate) fn report_answered(&self, peer: EndpointId, round: RoundEpoch) {
        if let Some(sink) = &self.lock().proven_sink {
            let _ = sink.send(probe::DirectOutcome {
                peer,
                news: probe::PathNews::Answered(round),
            });
        }
    }

    /// The ledger of direct connections, read at one instant.
    pub(crate) fn ledger(&self) -> LedgerView {
        let inner = self.lock();
        let ceiling = &inner.ceiling;
        let units: usize = ceiling.units();
        let over_ceiling: usize = ceiling.over_ceiling();
        let connections: usize = ceiling.connections();
        let total_cap: usize = ceiling.total_cap();
        let quic_peers: Vec<EndpointId> = ceiling.quic_peers();
        let session_peers: Vec<EndpointId> = ceiling.session_peers();
        let pinned: Vec<EndpointId> = ceiling.pinned_connected();
        let held: Vec<EndpointId> = quic_peers.iter().chain(&session_peers).copied().collect();
        let extras: Vec<EndpointId> = held
            .into_iter()
            .filter(|peer| ceiling.is_extra(*peer))
            .collect();
        LedgerView {
            local: inner.local,
            cap: self.cap,
            units,
            over_ceiling,
            connections,
            total_cap,
            quic_peers,
            session_peers,
            pinned,
            extras,
        }
    }

    /// How many peers the node holds a direct connection to, against the ceiling.
    pub(crate) fn direct_units(&self) -> usize {
        self.lock().ceiling.units()
    }

    /// How many direct connections the node is over its ceiling by, because every other
    /// candidate was busy when a newcomer came.
    pub(crate) fn over_ceiling(&self) -> usize {
        self.lock().ceiling.over_ceiling()
    }

    pub(crate) fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().expect("signal admission poisoned")
    }
}

/// The short ids of `peers`, joined by commas.
fn short_list(peers: &[EndpointId]) -> String {
    let mut shorts: Vec<String> = Vec::new();
    for peer in peers {
        shorts.push(peer.fmt_short().to_string());
    }
    shorts.join(",")
}
