//! The admission gate of the signalling plane.
use crate::topology::{OpenPath, OwnNet};
use crate::transport::{ceiling, probe, webrtc};

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use iroh::EndpointId;
use iroh::endpoint::{Connection, WeakConnectionHandle};
use n0_future::task::AbortHandle;
use n0_future::time;

use crate::util::bounded_fifo_set::BoundedFifoSet;
use crate::util::clock::Instant;
use crate::util::jitter::Spread;
use crate::util::tuning;

use super::{
    AdmissionGuard, BeaconBegun, BusyGuard, Claim, ConnectionHook, Inner, LedgerView, Refusal,
    RefusalBackoff, RoundEpoch, Sessions, Side, sampler,
};
use tokio::sync::mpsc;

/// How long an answer counts. Longer than one retry round of an offer or a probe, which the
/// heal and alive ticks drive, so a member that is still there counts again in time, and one
/// that left stops counting.
pub(crate) const ANSWER_HOLDS: Duration = Duration::from_secs(60);

use crate::transport;
use iroh::endpoint::ConnectionError;
use n0_future::task;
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
    /// The mesh lets no payload ride the relay, so the hook keeps watch over the
    /// gossip connections that this node dialed (see [`ConnectionHook`]). Set once
    /// the router, which knows the mesh policy, is built.
    pub(crate) watch_dialed_gossip: Arc<AtomicBool>,
    /// Woken when a round ends, offered or answered, so that the event loop can offer the
    /// sessions that the budget kept back (see [`Self::slot_freed`]).
    pub(crate) freed: Arc<tokio_Notify>,
    /// Wakes each caller that waits for the slot of a peer (see [`Self::round_over`]). It is not `freed`, which keeps one
    /// wake for the event loop.
    pub(crate) slot_changes: Arc<tokio_Notify>,
    /// Woken when the wait after a failed round ends (see [`Self::wake_when_due`]).
    pub(crate) due: Arc<tokio_Notify>,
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

    /// Whether a table that refuses at its ceiling refuses `peer` now: it holds no unit, and the units
    /// and the rounds in flight fill the cap.
    fn refuses_at_cap(&self, inner: &Inner, peer: EndpointId) -> bool {
        let taken = inner.ceiling.units() + inner.rounds_in_flight();
        inner.ceiling.refuses() && !inner.ceiling.holds(peer) && taken >= self.cap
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
            .saturating_sub(inner.ceiling.units() + inner.rounds_in_flight())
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
                pace: super::OfferPace::default(),
                failed_rounds: HashSet::new(),
                answered_at: None,
                rendezvous: None,
                own_beacon: BeaconBegun::default(),
                hub: None,
                sampler_running: false,
                closed: false,
                ceiling: ceiling::Ceiling::new(cap),
                evicted_by: ceiling::EvictionBackoff::default(),
                we_evicted: ceiling::EvictionBackoff::default(),
                denied: HashSet::new(),
                proven_sink: None,
                relay_refused_sink: None,
                path_sink: None,
                local: None,
            })),
            cap,
            // the flag is shared by the table and the gossip watch
            watch_dialed_gossip: Arc::new(AtomicBool::new(false)),
            // the slot-freed signal is shared with the pool that waits on it
            freed: Arc::new(tokio_Notify::new()),
            // each clone of the table wakes the same waiters
            slot_changes: Arc::new(tokio_Notify::new()),
            // the retry signal is shared with the event loop that waits on it
            due: Arc::new(tokio_Notify::new()),
        }
    }

    /// The cap this table enforces: D, the most `WebRTC` sessions the node holds.
    #[must_use]
    pub fn cap(&self) -> usize {
        self.cap
    }

    /// Whether the hook keeps the relay policy on the gossip connections that
    /// this node dials: on when the mesh lets no payload ride the relay.
    pub(crate) fn watch_dialed_gossip(&self, on: bool) {
        self.watch_dialed_gossip.store(on, Ordering::Relaxed);
    }

    #[cfg(all(feature = "iroh-test-utils", not(target_arch = "wasm32")))]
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
                .map_or_default(|slot| slot.conns.clone())
        };
        let connections = handles.iter().filter_map(WeakConnectionHandle::upgrade);
        let live = connections.filter(|connection| connection.close_reason().is_none());
        let kinds = live.filter_map(|connection| probe::selected_kind(&connection));
        probe::best_kind(kinds)
    }

    /// Every open path of every live connection of `peer`, with its place as `own`, the
    /// addresses of this computer, tells it.
    pub(crate) fn open_paths(&self, peer: EndpointId, own: Option<&[OwnNet]>) -> Vec<OpenPath> {
        let (handles, hub) = {
            let inner = self.lock();
            let handles: Vec<WeakConnectionHandle> = inner
                .slots
                .get(&peer)
                .map_or_default(|slot| slot.conns.clone());
            // the hub is asked once the table is unlocked
            (handles, inner.hub.clone())
        };
        let places = probe::Places {
            own,
            session: hub.and_then(|hub| hub.selected_remote(&peer)),
        };
        let connections = handles.iter().filter_map(WeakConnectionHandle::upgrade);
        let live = connections.filter(|connection| connection.close_reason().is_none());
        live.flat_map(|connection| probe::open_paths(&connection, &places))
            .collect()
    }

    /// Whether any live connection of `peer` with a selected path reads below UDP: the relay, a
    /// session or a route (see [`any_not_udp`](probe::any_not_udp)).
    pub(crate) fn any_connection_not_udp(&self, peer: EndpointId) -> bool {
        let handles: Vec<WeakConnectionHandle> = {
            let inner = self.lock();
            inner
                .slots
                .get(&peer)
                .map_or_default(|slot| slot.conns.clone())
        };
        let connections = handles.iter().filter_map(WeakConnectionHandle::upgrade);
        let live = connections.filter(|connection| connection.close_reason().is_none());
        let kinds = live.filter_map(|connection| probe::selected_kind(&connection));
        probe::any_not_udp(kinds)
    }

    /// The endpoint hook that reports every connection to this table. Install
    /// it on the endpoint builder, before bind.
    #[must_use]
    pub fn connection_hook(&self) -> ConnectionHook {
        ConnectionHook {
            admission: self.clone(),
        }
    }

    /// Tests only: claim a negotiation slot for the answer to an offer of `peer` that crosses no offer of this node.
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
        self.admit(peer, handle, now, Claim::Answer)
    }

    /// Claim a negotiation slot for `peer`.
    ///
    /// Synchronous by design: the whole decision happens under one lock with
    /// nothing awaited inside, which is what lets in-flight rounds be counted
    /// against the cap without a lock ever crossing a suspension point.
    ///
    /// # Errors
    /// A [`Refusal`] saying which gate closed. All of them are "not now" — none
    /// is a fault, and all but `ShuttingDown` clear on their own.
    pub(crate) fn admit<Handle>(
        &self,
        peer: EndpointId,
        handle: &Handle,
        now: Instant,
        claim: Claim,
    ) -> Result<AdmissionGuard, Refusal>
    where
        Handle: Sessions + Clone,
    {
        let mut inner = self.lock();
        self.admit_locked(&mut inner, peer, handle, now, claim)
    }

    /// Claim the slot of `peer` for the answer to its offer.
    ///
    /// When this node offers to `peer` too, the two offers cross, and one of them is the round of the pair. With
    /// `peer_wins` the offer of this node is given up for the answer, unless it has made its session. A round that
    /// answers is never given up. When the answer is refused for another reason, the offer of this node goes on: it is
    /// the only round that the pair has.
    ///
    /// The lock of the sessions is not this one. A session of our offer that attaches after the check below goes to the
    /// round that was given up, and the hub then refuses the session of the answer: that round fails.
    ///
    /// It is one step under one lock, so no other offer of this node takes the slot between the two rounds. Each round
    /// has an epoch, and a guard releases the slot only if its round still holds it: the guard of the offer that was
    /// given up drops later, and does not release the slot of the answer.
    pub(crate) fn try_admit_answer<Handle>(
        &self,
        peer: EndpointId,
        handle: &Handle,
        peer_wins: bool,
    ) -> Result<AdmissionGuard, Refusal>
    where
        Handle: Sessions + Clone,
    {
        let now = Instant::now();
        let mut inner = self.lock();
        // The peer offers, so it has room: a wait that its refusal of our offers earned is over. Without this we turn
        // its offer away with no cap code, and it offers again at once.
        inner.refused.forget(&peer);
        let crosses = inner
            .slots
            .get(&peer)
            .is_some_and(|slot| slot.state.is_offering());
        let claim = if peer_wins && crosses && !handle.has_session(&peer) {
            Claim::AnswerOfWinner
        } else {
            Claim::Answer
        };
        let admitted = self.admit_locked(&mut inner, peer, handle, now, claim);
        drop(inner);
        if claim == Claim::AnswerOfWinner && admitted.is_ok() {
            tracing::debug!(target: transport::LOG_TARGET, peer = %peer.fmt_short(), "gave up our offer for the offer of the lower id");
            self.slot_changes.notify_waiters();
        }
        admitted
    }

    fn admit_locked<Handle>(
        &self,
        inner: &mut Inner,
        peer: EndpointId,
        handle: &Handle,
        now: Instant,
        claim: Claim,
    ) -> Result<AdmissionGuard, Refusal>
    where
        Handle: Sessions + Clone,
    {
        if inner.closed {
            return Err(Refusal::ShuttingDown);
        }
        if inner.denied.contains(&peer) {
            return Err(Refusal::Denied);
        }
        let takes_over = claim == Claim::AnswerOfWinner;
        if !takes_over
            && inner
                .slots
                .get(&peer)
                .is_some_and(|slot| slot.state.is_held())
        {
            return Err(Refusal::InFlight);
        }
        // Nesting the transport's own lock is safe: it is a leaf, with no path
        // back into us.
        if handle.has_session(&peer) {
            return Err(Refusal::HaveSession);
        }
        if inner.refused.on_cooldown(&peer, now) {
            return Err(Refusal::Cooling);
        }
        // Never for an offer of the peer: two sides that wait for each other never meet.
        // A loss that the sample has not seen yet.
        if claim.is_paced() {
            inner.pace.lose(&peer, now);
        }
        if claim.is_paced() && inner.pace.waits(&peer, now) {
            return Err(Refusal::Cooling);
        }
        // Only the offer of the peer: our own offer, from a frame that is held for it, is a send.
        // A sample first: a session that ended frees its place only when it is reaped.
        if claim.side() == Side::Answering && inner.refuses_evicted(peer, now) {
            inner.sample();
        }
        if claim.side() == Side::Answering && inner.refuses_evicted(peer, now) {
            return Err(Refusal::Evicted);
        }
        // The remote side of a pinned pair is not pinned on its own side, and offers. A session
        // would take a unit, or evict a peer, at the ceiling that pinned the pair.
        if claim.side() != Side::Offering && inner.ceiling.pinned(peer) {
            return Err(Refusal::Pinned);
        }
        // At the cap, a sample first: a session that ended frees its unit only when it is reaped.
        // An answer that takes the slot of an offer brings no new round.
        if !takes_over && self.refuses_at_cap(inner, peer) {
            inner.sample();
        }
        if !takes_over && self.refuses_at_cap(inner, peer) {
            return Err(Refusal::AtCapacity);
        }
        if inner.hub.is_none() {
            // the table keeps the hub as a shared trait object
            inner.hub = Some(Arc::new(handle.clone()));
        }
        if takes_over {
            let step = inner.slot(peer).pace_step;
            inner.give_up_offer(peer);
            inner.pace.put_back(&peer, step);
        }
        let epoch = inner.slot(peer).begin(claim.side());
        if claim.is_paced() {
            let step = inner.pace.note(peer, now);
            inner.slot(peer).pace_step = step;
        }
        Ok(AdmissionGuard {
            admission: self.clone(),
            peer,
            epoch,
        })
    }

    /// Claim the slot of `peer` for a round that this node offers, not one that it answers. Only such
    /// a round can be given up for an offer of the peer, see [`Self::try_admit_answer`].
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
        self.admit(peer, handle, now, Claim::Offer)
    }

    /// Claim the slot of `peer` for an offer that a user of this node waits for. It does not wait for the pace of the mesh.
    /// Like each offer it is given up for the offer of a peer with a lower id, see [`Self::try_admit_answer`].
    pub(crate) fn try_admit_open<Handle>(
        &self,
        peer: EndpointId,
        handle: &Handle,
    ) -> Result<AdmissionGuard, Refusal>
    where
        Handle: Sessions + Clone,
    {
        self.admit(peer, handle, Instant::now(), Claim::Open)
    }

    /// Claim the slot of `peer` for an offer of this node that no offer of the peer may give up: the
    /// rendezvous and the underlay. It waits like [`Self::try_admit_offer`].
    pub(crate) fn try_admit_paced<Handle>(
        &self,
        peer: EndpointId,
        handle: &Handle,
    ) -> Result<AdmissionGuard, Refusal>
    where
        Handle: Sessions + Clone,
    {
        self.admit(peer, handle, Instant::now(), Claim::PacedOffer)
    }

    /// A round with `peer` failed: wake the offerers when the wait for the next one ends, so that
    /// the retry does not wait for the alive tick.
    pub(crate) fn wake_when_due(&self, peer: EndpointId) {
        let Some(due) = self.lock().pace.due(&peer) else {
            return;
        };
        let wake = Arc::clone(&self.due);
        task::spawn(async move {
            time::sleep(due.saturating_duration_since(Instant::now())).await;
            wake.notify_one();
        });
    }

    // the handle is shared with the event loop that waits for the retry
    pub(crate) fn retry_due(&self) -> Arc<Notify> {
        Arc::clone(&self.due)
    }

    /// `peer` left or is a new endpoint: it starts over.
    pub(crate) fn forget_pace(&self, peer: EndpointId) {
        self.lock().pace.forget(&peer);
    }

    /// Whether an offer to `peer`, which has no session, is refused now because its wait runs. The admission refuses an
    /// offer by time for these 2 reasons only. A pass that gives a place away asks `webrtc::negotiate_session::offers_now`,
    /// which reads the gates of the plan too.
    pub(crate) fn offer_waits(&self, peer: &EndpointId) -> bool {
        let now = Instant::now();
        let inner = self.lock();
        inner.refused.on_cooldown(peer, now) || inner.pace.would_wait(peer, now)
    }

    /// Tests only: the wait for the next offer to `peer` is the longest one, and it began at `began`.
    #[cfg(test)]
    pub(crate) fn wait_longest_since(&self, peer: EndpointId, began: Instant) {
        let mut inner = self.lock();
        for _ in 0..8 {
            inner.pace.note(peer, began);
        }
    }

    /// Whether an offer of this node to `peer` holds the slot: the round is open, and a fresh offer of
    /// the peer crosses it.
    pub(crate) fn is_offering_to(&self, peer: EndpointId) -> bool {
        self.lock()
            .slots
            .get(&peer)
            .is_some_and(|slot| slot.state.is_offering())
    }

    /// Tests only: give the offer of this node to `peer` up, with no answer in its place. Whether it had one.
    #[cfg(test)]
    pub(crate) fn preempt_offer(&self, peer: EndpointId) -> bool {
        let given_up = self.lock().give_up_offer(peer);
        self.slot_changes.notify_waiters();
        given_up
    }

    /// The identity of `peer` has a new holder, or none: a round of this node that was started
    /// against the previous holder cannot find the new one, and holds the slot for the whole round
    /// deadline. End it, so that the next offer is made at once, and forget the wait that the
    /// refusals of the previous holder earned. An aborted round never reaches its error branch, so
    /// this records no wait of its own. Returns whether a round was ended.
    pub(crate) fn cancel_round(&self, peer: EndpointId) -> bool {
        let mut inner = self.lock();
        inner.refused.forget(&peer);
        inner.pace.forget(&peer);
        let Some(slot) = inner
            .slots
            .get_mut(&peer)
            .filter(|slot| slot.state.is_held())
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

    /// `peer` left: end its round if one runs, and give up the last one, also when it ended, because its success can
    /// still wait for the event loop. The wait after a refusal stays, see [`Self::forget_failed_round`].
    pub(crate) fn give_up_rounds_of(&self, peer: EndpointId) {
        let mut inner = self.lock();
        inner.give_up_admitted(peer);
        let Some(slot) = inner
            .slots
            .get_mut(&peer)
            .filter(|slot| slot.state.is_held())
        else {
            return;
        };
        if let Some(abort) = slot.end_round() {
            abort.abort();
        }
        drop(inner);
        self.note_round_ended();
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
    /// its task was recorded, or whose table closed before that, has its task aborted here.
    pub(crate) fn track(&self, peer: EndpointId, epoch: RoundEpoch, abort: AbortHandle) {
        let mut inner = self.lock();
        let closed = inner.closed;
        let unrecorded = match inner.slots.get_mut(&peer) {
            Some(slot) if !closed => slot.track(epoch, abort),
            Some(_) | None => Some(abort),
        };
        if let Some(cancelled) = unrecorded {
            cancelled.abort();
        }
    }

    /// Note that `peer` refused us at its cap; stop offering for a while, longer
    /// each time in a row.
    pub(crate) fn note_refused(&self, peer: EndpointId) {
        self.lock().refused.note(peer, Instant::now());
    }

    /// Note that the underlay of `peer` turned our offer away as not a neighbor. Whether to offer
    /// again soon: only the first time in a row. A second one waits like a refusal at the cap,
    /// and a success starts the row over.
    #[cfg(any(feature = "multihop", test))]
    pub(crate) fn note_not_a_neighbor(&self, peer: EndpointId) -> bool {
        self.lock().refused.note_stranger(peer, Instant::now())
    }

    /// Forget that peers turned our offers away as not a neighbor, and the wait that a second
    /// turn-away earned: this node just sent its link vector, and the vector is what they lacked.
    #[cfg(any(feature = "multihop", test))]
    pub(crate) fn forget_not_a_neighbor(&self) {
        self.lock().refused.forget_strangers();
    }

    /// A round with `peer` ended in a session: it is no longer refusing us, so
    /// its wait starts over.
    #[cfg(test)]
    pub(crate) fn note_success(&self, peer: EndpointId) {
        let mut inner = self.lock();
        inner.refused.forget(&peer);
        inner.failed_rounds.remove(&peer);
        inner.pace.attach(peer, Instant::now());
        let evictions = inner.ceiling.register_session(peer, Instant::now());
        let victims = inner.take_victims(&evictions, "a session");
        drop(inner);
        victims.end();
    }

    /// The round `round` with `peer` ended in a session: it is no longer refusing us, so its wait
    /// starts over, and the session is registered. Only while that round holds the slot; returns
    /// whether it did, see [`Inner::holds_or_drops`]. At the ceiling it evicts only when `reason` is
    /// [`ceiling::DialReason::Demand`].
    pub(crate) fn note_success_of_round(
        &self,
        peer: EndpointId,
        round: RoundEpoch,
        reason: ceiling::DialReason,
    ) -> bool {
        let mut inner = self.lock();
        if !inner.holds_or_drops(peer, round) {
            return false;
        }
        inner.refused.forget(&peer);
        inner.failed_rounds.remove(&peer);
        inner.pace.attach(peer, Instant::now());
        let evictions = match reason {
            ceiling::DialReason::Demand => inner.ceiling.register_session(peer, Instant::now()),
            ceiling::DialReason::Unprompted => inner
                .ceiling
                .register_unprompted_session(peer, Instant::now()),
        };
        let victims = inner.take_victims(&evictions, "a session");
        drop(inner);
        victims.end();
        true
    }

    /// Drop the wait that `peer`'s refusals earned, because the peer at that
    /// address is not the one that refused: a new holder of the rendezvous id.
    pub(crate) fn forget_refusal(&self, peer: EndpointId) {
        let mut inner = self.lock();
        inner.refused.forget(&peer);
        inner.failed_rounds.remove(&peer);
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

    /// Record that a `WebRTC` negotiation round with `peer` failed (ICE, signaling, or timeout).
    #[cfg(test)]
    pub(crate) fn note_round_failed(&self, peer: EndpointId) {
        self.lock().failed_rounds.insert(peer);
    }

    /// Record that the negotiation round `round` with `peer` failed (ICE, signaling, or timeout),
    /// only while it holds the slot: the record of a round that was given up would stay, and ids
    /// are free.
    pub(crate) fn note_round_failed_of(&self, peer: EndpointId, round: RoundEpoch) {
        let mut inner = self.lock();
        if inner
            .slots
            .get(&peer)
            .is_some_and(|slot| slot.epoch.holds(round))
        {
            inner.failed_rounds.insert(peer);
        }
    }

    /// `peer` is gone: ids are free, so the record of its failed round goes with it. The wait after a
    /// refusal stays, because a peer that comes back in the same process has the same id.
    pub(crate) fn forget_failed_round(&self, peer: &EndpointId) {
        self.lock().failed_rounds.remove(peer);
    }

    /// Whether a `WebRTC` negotiation round with `peer` has failed since its last success.
    pub(crate) fn has_failed_round(&self, peer: &EndpointId) -> bool {
        self.lock().failed_rounds.contains(peer)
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
        drop(inner);
        // A round that runs in the future of its caller has no task to abort: it gives up by itself.
        self.slot_changes.notify_waiters();
    }

    /// Whether [`Self::close`] ran: the table admits no round any more.
    pub(crate) fn is_closed(&self) -> bool {
        self.lock().closed
    }

    /// Whether `peer` is currently on the `WebRTC` refusal cooldown.
    pub(crate) fn on_refusal_cooldown(&self, peer: &EndpointId) -> bool {
        self.lock().refused.on_cooldown(peer, Instant::now())
    }

    /// Woken once, with a stored permit, after any round ended: several ends in a row wake it
    /// once, and the pass that follows spends the whole budget that they freed, so one wake is
    /// enough. The end of a round that failed counts as much as one that attached, and no
    /// `DirectOutcome` is sent for it, because a verdict of `direct: false` would mark a lane peer
    /// relay-only.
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

    /// A round let its slot go: wake the event loop, and each caller that waits for the slot.
    fn note_round_ended(&self) {
        self.freed.notify_one();
        self.slot_changes.notify_waiters();
    }

    /// Wait until no round with `peer` runs, offered or answered.
    pub(crate) async fn round_over(&self, peer: EndpointId) {
        self.slot_changed(|| !self.holds_round(peer)).await;
    }

    /// Wait until `done` holds. It is read again after each change of a slot.
    pub(crate) async fn slot_changed(&self, done: impl Fn() -> bool) {
        loop {
            // Made before the look at the slot, so a change between the look and the wait wakes it too.
            let changed = self.slot_changes.notified();
            if done() {
                return;
            }
            changed.await;
        }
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

    /// Whether a round with `peer` holds a slot right now, in either role.
    pub(crate) fn holds_round(&self, peer: EndpointId) -> bool {
        self.lock()
            .slots
            .get(&peer)
            .is_some_and(|slot| slot.state.is_held())
    }

    /// Whether a new session with `peer` fits without an eviction: [`Self::has_room`], with the
    /// rounds in flight counted as units. A round holds no unit until its session registers, so
    /// `has_room` alone lets every peer of a pass through, and the sessions then evict each other.
    /// A pass that offers to many peers asks this again after each offer, and stops at the free
    /// units.
    pub(crate) fn session_fits_without_eviction(&self, peer: EndpointId) -> bool {
        let inner = self.lock();
        inner.ceiling.has_room_for(peer, inner.rounds_in_flight())
    }

    /// Reserve a unit for a dial that no send asked for, or refuse it when the ceiling is full (see
    /// [`ceiling::Ceiling::reserve_proactive`]).
    pub(crate) fn reserve_proactive(&self, peer: EndpointId) -> bool {
        self.lock().ceiling.reserve_proactive(peer)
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

    /// Note an eviction of `peer` at `at`, for a test that does not run the eviction.
    #[cfg(test)]
    pub(crate) fn note_eviction_of(&self, peer: EndpointId, at: Instant) {
        self.lock().we_evicted.note(peer, at, Spread::ZERO);
    }

    /// End the waits of the offers to `peer`, for a test that does not sleep through them. The record
    /// of the failed round stays.
    #[cfg(test)]
    pub(crate) fn end_waits(&self, peer: EndpointId) {
        let mut inner = self.lock();
        inner.refused.forget(&peer);
        inner.pace.forget(&peer);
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
                direct: true,
                answered: true,
                running: None,
                round: Some(round),
            });
        }
    }

    /// [`Self::note_success_of_round`] for a session that may evict nobody: registers it only if it fits, and
    /// returns whether it did. The check and the registration are under one lock, and so is the
    /// detach of a session that did not fit. A stale round is [`Inner::holds_or_drops`]'s to drop.
    #[must_use]
    pub(crate) fn note_success_without_eviction(
        &self,
        peer: EndpointId,
        round: RoundEpoch,
    ) -> bool {
        let mut inner = self.lock();
        if !inner.holds_or_drops(peer, round) {
            return false;
        }
        inner.refused.forget(&peer);
        inner.failed_rounds.remove(&peer);
        // A session that ended holds its unit until a sample reaps it.
        if !inner.ceiling.registers_without_eviction(peer) {
            inner.sample();
        }
        if !inner.ceiling.registers_without_eviction(peer) {
            // Under the lock, so that it is this round's session. The lock of the transport is a
            // leaf.
            if let Some(hub) = &inner.hub {
                let _ = hub.detach(&peer);
            }
            tracing::debug!(target: transport::LOG_TARGET, %peer, "no room for the session of a knock: detached");
            return false;
        }
        inner.pace.attach(peer, Instant::now());
        let evictions = inner.ceiling.register_session(peer, Instant::now());
        let victims = inner.take_victims(&evictions, "a session");
        drop(inner);
        victims.end();
        true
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
