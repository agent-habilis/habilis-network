//! The state behind the admission gate.
use crate::transport::{ceiling, probe};

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use iroh::EndpointId;
use iroh::endpoint::WeakConnectionHandle;

use crate::util::bounded_fifo_set::BoundedFifoSet;
use crate::util::clock::Instant;
use crate::util::jitter::Spread;

use super::{BeaconBegun, Refusal, RefusalBackoff, RoundEpoch, Sessions, Slot, Victims};
use tokio::sync::mpsc;

use crate::transport;
use iroh_gossip as net;
use std::fmt;

/// What a table keeps of a round that ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EndedRounds {
    Kept,
    /// For the table of the beacon: it offers to nobody and strangers reach it, so it keeps nothing.
    Forgotten,
}

#[derive(Clone)]
pub(crate) struct Inner {
    pub(crate) slots: HashMap<EndpointId, Slot>,
    /// The highest epoch of a slot that the sample dropped. A new slot starts at it, so that no
    /// round gets the number of a round before it.
    pub(crate) epoch_floor: RoundEpoch,
    /// The rounds that were given up, by take-back, by the offer of the peer, or for a new holder of
    /// its identity. A slot can be sampled away, and a success of such a round is still stale.
    pub(crate) given_up: BoundedFifoSet<(EndpointId, RoundEpoch)>,
    /// What the ended rounds with each peer said, and how long our next offer to it waits.
    pub(crate) refused: RefusalBackoff,
    pub(crate) pace: super::OfferPace,
    /// Peers whose `WebRTC` negotiation round failed (ICE, signaling, or timeout); cleared on
    /// session success or refusal reset.
    pub(crate) failed_rounds: HashSet<EndpointId>,
    /// When the last round with each peer ended, whatever its end: the order of the offers.
    pub(crate) last_ends: HashMap<EndpointId, Instant>,
    pub(crate) ended_rounds: EndedRounds,
    /// When a remote endpoint last completed a handshake with this one, our own beacon apart.
    pub(crate) answered_at: Option<Instant>,
    /// The rendezvous identity of the mesh, and whether this run has begun to bind it.
    pub(crate) rendezvous: Option<EndpointId>,
    pub(crate) own_beacon: BeaconBegun,
    /// The hub whose sessions the cap counts, learned at the first admission.
    pub(crate) hub: Option<Arc<dyn Sessions>>,
    pub(crate) sampler_running: bool,
    /// Whether the wake of `SignalAdmission::offer_again_soon` is still to come.
    pub(crate) wake_is_out: bool,
    pub(crate) closed: bool,
    /// The direct connections of the node against the ceiling, see [`crate::transport::ceiling`].
    pub(crate) ceiling: ceiling::Ceiling,
    /// The peers that closed a connection of ours with the `EVICTED` code.
    pub(crate) evicted_by: ceiling::EvictionBackoff,
    /// Where an answered session is reported to the event loop, set once the loop has its channel.
    pub(crate) proven_sink: Option<mpsc::UnboundedSender<probe::DirectOutcome>>,
    /// Where the relay watch of a dialed gossip link reports to the event loop, set with the sink above.
    pub(crate) path_sink: Option<mpsc::UnboundedSender<probe::PathChange>>,
    /// Where the close of a dialed gossip link by a peer that refuses it as relay-only is reported to
    /// the event loop, set with the sinks above.
    pub(crate) relay_refused_sink: Option<mpsc::UnboundedSender<probe::RelayRefused>>,
    /// Where the watch of each connection reports that it took a direct path or left one, set with the
    /// sinks above.
    pub(crate) pair_moved_sink: Option<mpsc::UnboundedSender<probe::PairMoved>>,
    /// The peers that we evicted. A peer whose session we detach has no connection to read the code
    /// on, so we refuse its offer for the same minute instead. `None` for the beacon: it can be the only
    /// way into the mesh for a joiner, so it refuses no peer for that.
    pub(crate) we_evicted: Option<ceiling::EvictionBackoff>,
    /// The peers that a test denied (see `SignalAdmission::deny`). Empty in a product build:
    /// only `deny` fills it.
    pub(crate) denied: HashSet<EndpointId>,
    /// The endpoint that this table serves, so that the pin of a peer reaches the path selector of
    /// that endpoint. Set once by the pool.
    pub(crate) local: Option<EndpointId>,
    /// How many rounds the table admitted.
    #[cfg(test)]
    pub(crate) rounds_begun: usize,
}

impl fmt::Debug for Inner {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut debug = formatter.debug_struct("Inner");
        debug.field("peers", &self.slots.len());
        debug.field("closed", &self.closed);
        debug.finish_non_exhaustive()
    }
}

impl Inner {
    /// Give the path selector of the endpoint the pin of `peer` as the ledger holds it now. `site`
    /// names the caller, for the line that a change of the pin writes.
    pub(crate) fn sync_pin(&self, peer: EndpointId, site: &'static str) {
        let Some(local) = self.local else {
            return;
        };
        // The selector keeps one selected path for each remote. A peer that holds a live direct
        // connection that it opened to us has a direct path, so the selector must not hold the
        // remote to multihop: the pin of the ledger stays and the selector pin goes.
        let pinned = self.ceiling.pinned(peer) && !self.holds_inbound(peer);
        if pinned != habilis_network_iroh_transport_util::is_pinned(local, peer) {
            tracing::debug!(
                target: transport::LOG_TARGET,
                local = %local.fmt_short(),
                peer = %peer.fmt_short(),
                pinned,
                site,
                "the pin of a peer changed"
            );
        }
        if pinned {
            habilis_network_iroh_transport_util::pin(local, peer);
        } else {
            habilis_network_iroh_transport_util::unpin(local, peer);
        }
    }

    /// Whether `peer` holds an open connection that it opened to us, of any protocol.
    fn holds_inbound(&self, peer: EndpointId) -> bool {
        self.slots.get(&peer).is_some_and(|slot| {
            slot.conns
                .iter()
                .filter_map(WeakConnectionHandle::upgrade)
                .any(|connection| {
                    connection.close_reason().is_none() && !connection.side().is_client()
                })
        })
    }

    /// Release every pin of this table from the path selector.
    pub(crate) fn release_pins(&mut self) {
        let Some(local) = self.local else {
            return;
        };
        for peer in self.ceiling.pins() {
            habilis_network_iroh_transport_util::unpin(local, peer);
        }
        self.ceiling.clear_pins();
    }

    pub(crate) fn slot(&mut self, peer: EndpointId) -> &mut Slot {
        let floor = self.epoch_floor;
        self.slots
            .entry(peer)
            .or_insert_with(|| Slot::starting_at(floor))
    }

    /// Whether the round `round` of `peer` still holds the slot, for what it attached. `abort`
    /// does not stop a poll that runs already, so a round that was given up can still attach a
    /// session: it is detached here, under the lock, unless a later round was admitted, whose
    /// session it can be. That one stays, and the ledger counts it, so that the idle sweep and
    /// the ceiling can end it: only if it evicts nobody, as the round can be a door's.
    pub(crate) fn holds_or_drops(&mut self, peer: EndpointId, round: RoundEpoch) -> bool {
        let slot = self.slots.get(&peer);
        if slot.is_some_and(|slot| slot.epoch.holds(round)) {
            return true;
        }
        let later_round = slot.is_some_and(|slot| slot.admitted > round);
        if let Some(hub) = &self.hub {
            // The lock of the transport is a leaf.
            if !later_round {
                let _ = hub.detach(&peer);
            } else if hub.has_session(&peer) && self.ceiling.registers_without_eviction(peer) {
                let _ = self.ceiling.register_session(peer, Instant::now());
            }
        }
        false
    }

    /// The session of `peer` is attached: the peer is no longer refusing us, so its wait starts over, and the session
    /// takes its unit in the ledger. It evicts for it at the ceiling only when `reason` is
    /// [`ceiling::DialReason::Demand`]. The caller ends the victims once it has dropped the lock.
    pub(crate) fn session_attached(
        &mut self,
        peer: EndpointId,
        reason: ceiling::DialReason,
    ) -> Victims {
        let now = Instant::now();
        self.refused.forget(&peer);
        self.failed_rounds.remove(&peer);
        self.pace.attach(peer, now);
        self.note_round_end(peer, now);
        let evictions = match reason {
            ceiling::DialReason::Demand => self.ceiling.register_session(peer, now),
            ceiling::DialReason::Unprompted => self.ceiling.register_unprompted_session(peer, now),
        };
        self.take_victims(&evictions, "a session")
    }

    /// A round with `peer` ended at `now`, see [`Self::last_ends`].
    pub(crate) fn note_round_end(&mut self, peer: EndpointId, now: Instant) {
        if self.ended_rounds == EndedRounds::Kept {
            self.last_ends.insert(peer, now);
        }
    }

    /// A round with `peer` failed at `now`.
    pub(crate) fn note_failure(&mut self, peer: EndpointId, now: Instant) {
        if self.ended_rounds == EndedRounds::Kept {
            self.failed_rounds.insert(peer);
        }
        self.note_round_end(peer, now);
    }

    /// Forget what the ended rounds with `peer` said.
    pub(crate) fn forget_rounds(&mut self, peer: &EndpointId) {
        self.refused.forget(peer);
        self.failed_rounds.remove(peer);
        self.last_ends.remove(peer);
    }

    /// Remember the last round that was admitted to the slot of `peer` as given up.
    pub(crate) fn give_up_admitted(&mut self, peer: EndpointId) {
        if let Some(slot) = self.slots.get(&peer) {
            self.given_up.insert((peer, slot.admitted));
        }
    }

    /// Whether a round with `peer` runs, offered or answered.
    pub(crate) fn negotiating(&self, peer: EndpointId) -> bool {
        self.slots
            .get(&peer)
            .is_some_and(|slot| slot.state.is_held())
    }

    /// Why no round with `peer` can start now, offered or answered, for what the table knows of the peer alone, and
    /// for `has_session` when the caller asked the transport.
    pub(crate) fn round_refusal(
        &self,
        peer: EndpointId,
        has_session: bool,
        now: Instant,
    ) -> Option<Refusal> {
        if self.denied.contains(&peer) {
            Some(Refusal::Denied)
        } else if self.negotiating(peer) {
            Some(Refusal::InFlight)
        } else if has_session {
            Some(Refusal::HaveSession)
        } else if self.refused.on_cooldown(&peer, now) {
            Some(Refusal::Cooling)
        } else {
            None
        }
    }

    /// The rounds in flight that take a place at the cap for themselves. A peer that holds a unit keeps that place
    /// through its round.
    pub(crate) fn places_of_rounds(&self) -> usize {
        let rounds = self.slots.iter().filter(|(_, slot)| slot.state.is_held());
        rounds
            .filter(|(peer, _)| !self.ceiling.holds(**peer))
            .count()
    }

    pub(crate) fn rounds_in_flight(&self) -> usize {
        self.slots
            .values()
            .filter(|slot| slot.state.is_held())
            .count()
    }

    /// The peers whose session was last used `window` ago or more, each handed back once. The
    /// last use is the one of the ledger, so a session goes a window after its last use, and no
    /// later. A round in flight holds the peer, and so does a live gossip connection: a gossip
    /// neighbor never idles out. A peer that is handed back starts a new window, in case the caller
    /// keeps its session.
    pub(crate) fn take_idle(&mut self, now: Instant, window: Duration) -> Vec<EndpointId> {
        self.sample();
        let Some(hub) = &self.hub else {
            return Vec::new();
        };
        let mut idle = Vec::new();
        for peer in self.ceiling.session_peers() {
            let held: bool = self.slots.get(&peer).is_some_and(|slot| {
                let mut gossip = slot.conns.iter().filter_map(WeakConnectionHandle::upgrade);
                let on_gossip = gossip.any(|connection| connection.alpn() == net::ALPN);
                slot.state.is_held() || on_gossip
            });
            if held || !hub.has_session(&peer) {
                continue;
            }
            let window = if self.ceiling.is_extra(peer) {
                window.min(ceiling::EXTRA_IDLE)
            } else {
                window
            };
            if self
                .ceiling
                .unused_for(peer, now)
                .is_some_and(|unused| unused >= window)
            {
                self.ceiling.touch(peer, now);
                idle.push(peer);
            }
        }
        idle.sort_unstable();
        idle
    }

    /// The connections and the sessions of the peers that `evictions` names, and the end of
    /// their units in the ledger: the caller ends them once it has dropped the lock. `cause` says
    /// what made the ceiling evict, for the log line of the eviction.
    pub(crate) fn take_victims(
        &mut self,
        evictions: &ceiling::Admission,
        cause: &'static str,
    ) -> Victims {
        let shorts = evictions.newcomers.iter().map(iroh::PublicKey::fmt_short);
        let newcomers: Vec<String> = shorts.map(|short| short.to_string()).collect();
        let local: String = match self.local {
            Some(id) => id.fmt_short().to_string(),
            None => "unknown".to_owned(),
        };
        let mut victims = Victims {
            cause,
            newcomers: newcomers.join(","),
            local,
            ..Victims::default()
        };
        for peer in &evictions.evict {
            self.ceiling.unregister_quic(*peer);
            self.sync_pin(*peer, "eviction");
            self.ceiling.unregister_session(*peer);
            self.pace.lose(peer, Instant::now());
            let spread = Spread::new(rand::Rng::random_range(&mut rand::rng(), -1.0..=1.0));
            if let Some(we_evicted) = &mut self.we_evicted {
                we_evicted.note(*peer, Instant::now(), spread);
            }
            if let Some(hub) = self.hub.as_ref().filter(|hub| hub.has_session(peer)) {
                victims.sessions.push((*peer, Arc::clone(hub)));
            }
            let Some(slot) = self.slots.get(peer) else {
                continue;
            };
            victims.conns.extend(
                slot.conns
                    .iter()
                    .filter_map(WeakConnectionHandle::upgrade)
                    .filter(|connection| {
                        connection.close_reason().is_none()
                            && connection.alpn() == transport::UNICAST_ALPN
                    }),
            );
        }
        victims
    }

    /// End the unit of the unicast connections of `peer` in the ledger if it holds none that is
    /// alive.
    pub(crate) fn drop_quic_without_connection(&mut self, peer: EndpointId) {
        let alive: bool = self.slots.get(&peer).is_some_and(|slot| {
            slot.conns
                .iter()
                .filter_map(WeakConnectionHandle::upgrade)
                .any(|connection| {
                    connection.close_reason().is_none()
                        && connection.alpn() == transport::UNICAST_ALPN
                })
        });
        if !alive {
            self.ceiling.unregister_quic(peer);
            self.sync_pin(peer, "connection gone");
        }
    }

    /// Drop the connections that are gone, and the slots nothing holds.
    pub(crate) fn sample(&mut self) {
        self.sample_at(Instant::now());
    }

    /// [`Self::sample`] with the time that a lost session is read at.
    pub(crate) fn sample_at(&mut self, now: Instant) {
        for slot in self.slots.values_mut() {
            slot.conns.retain(|handle| {
                handle
                    .upgrade()
                    .is_some_and(|connection| connection.close_reason().is_none())
            });
        }
        for peer in self.ceiling.quic_peers() {
            self.drop_quic_without_connection(peer);
        }
        let hub = &self.hub;
        if let Some(hub) = hub {
            let live = hub.live_peers();
            for peer in self.ceiling.session_peers() {
                if !live.contains(&peer) {
                    self.ceiling.unregister_session(peer);
                    self.pace.lose(&peer, now);
                }
            }
        }
        let floor = &mut self.epoch_floor;
        self.slots.retain(|peer, slot| {
            let session = hub.as_ref().is_some_and(|hub| hub.has_session(peer));
            let kept = slot.state.is_held() || !slot.conns.is_empty() || session;
            if !kept {
                *floor = (*floor).max(slot.epoch);
            }
            kept
        });
    }
}
