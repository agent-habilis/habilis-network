//! A session slot table where a half-built session cannot be observed and a
//! dead session cannot evict its replacement.
//!
//! Payload-generic and free of every `WebRTC` type on purpose: the browser
//! backend cannot be tested — `RTCPeerConnection` does not exist in node and CI
//! runs no webdriver — so the logic that needs testing is pulled out here,
//! into the crate's always-compiled half, where `cargo test` reaches it.
//!
//! # The two failures this exists to make impossible
//!
//! **A phantom slot.** Attaching has to happen *before* the data channel opens,
//! because the browser gives you no inbound buffer: a QUIC Initial that arrives
//! before `onmessage` is installed is gone. So the window between "inserted"
//! and "usable" is real, and the browser hub used to hold it open with a plain
//! insert — a negotiation that then failed to open its channel left the entry
//! behind forever, because a channel that never opened never fires `onclose`
//! either. The entry counted toward the direct-peer total, answered
//! `has_session` so the pair was never retried, and told QUIC it was a valid
//! send address while silently dropping every datagram.
//!
//! [`Reservation`] and [`SessionGuard`] close that by construction. Failure is
//! a `Drop`, not a cleanup branch — which matters because these futures are
//! driven from `spawn_local` and a dropped future runs no cleanup you wrote.
//!
//! **A stale removal.** The self-removal hook a session installs on its own
//! data channel outlives the session if that session is ever replaced. Every
//! removal here is therefore generation-scoped: a hook can only remove the slot
//! it was born into, never the one that took its place.
//!
//! # Reserved is not live
//!
//! [`Registry::is_live`], [`Registry::live_len`] and [`Registry::with_live`]
//! ignore reserved slots, and callers must route "is there a usable path"
//! questions through them. Telling QUIC that a reserved slot is a valid send
//! address would hand it a channel with no pump behind it. [`Registry::reserve`]
//! is the only method that treats reserved and live alike, because for
//! admission they are the same answer: someone already has this peer.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use iroh_base::EndpointId;
use tokio::sync::Notify;

use crate::HeldSessions;

use std::marker::PhantomData;
use std::{mem, sync};
/// One peer's slot: reserved while `value` is `None`, live once it is `Some`.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Slot<T> {
    pub(crate) generation: u64,
    pub(crate) value: Option<T>,
}

/// Session slots keyed by remote peer, with generation-scoped removal.
#[derive(Debug)]
pub(crate) struct Registry<T> {
    slots: Mutex<SlotTable<T, HashMap<EndpointId, Slot<T>>>>,
    /// Woken each time a live session leaves the registry, whatever removed it: a detach, the
    /// close hook of the session, or a clear. A holder that builds on the set of live sessions
    /// reads it again then.
    // the registry and each holder that waits for a session end share the wake
    ended: Arc<Notify>,
}

impl<T> Registry<T> {
    // the registry is shared by the transport and its sessions
    pub(crate) fn new() -> Arc<Self> {
        // the registry is shared by the transport and its sessions
        Arc::new(Self {
            slots: Mutex::new(SlotTable::new(HashMap::new())),
            // the registry and each holder that waits for a session end share the wake
            ended: Arc::new(Notify::new()),
        })
    }

    /// The wake that rings each time a live session leaves the registry.
    // the registry and each holder that waits for a session end share the wake
    pub(crate) fn ended(&self) -> Arc<Notify> {
        Arc::clone(&self.ended)
    }

    /// Ring the wake: a live session left.
    fn ring_ended(&self) {
        self.ended.notify_one();
    }

    /// Claim `remote`'s slot, or `None` if anyone already holds it.
    ///
    /// Refuses against reserved *and* live slots: an in-flight attach owns the
    /// peer just as much as a finished one.
    pub(crate) fn reserve(self: &Arc<Self>, remote: EndpointId) -> Option<Reservation<T>> {
        let generation = self.lock().reserve(remote)?;
        Some(Reservation {
            registry: Arc::clone(self),
            remote,
            generation,
        })
    }

    pub(crate) fn is_live(&self, remote: &EndpointId) -> bool {
        self.lock().is_live(remote)
    }

    pub(crate) fn live_len(&self) -> usize {
        self.lock().map.live_count()
    }

    pub(crate) fn live_ids(&self) -> Vec<EndpointId> {
        let slots = self.lock();
        let usable = slots.map.iter().filter(|(_, slot)| slot.value.is_some());
        usable.map(|(id, _)| *id).collect()
    }

    /// Every live session, by its generation.
    pub(crate) fn held(&self) -> HeldSessions {
        let slots = self.lock();
        let live = slots.map.iter().filter(|(_, slot)| slot.value.is_some());
        HeldSessions::new(live.map(|(id, slot)| (*id, slot.generation)).collect())
    }

    /// Drop `remote`'s session if it is the one that `held` names. Returns whether it was.
    pub(crate) fn remove_held(&self, remote: &EndpointId, held: &HeldSessions) -> bool {
        held.generation_of(remote)
            .is_some_and(|generation| self.remove_if_generation(remote, generation))
    }

    /// Run `f` against `remote`'s payload, if it is live.
    ///
    /// A closure rather than a returned reference: the lock cannot outlive the
    /// call, so no caller can accidentally hold it across an await.
    pub(crate) fn with_live<R>(
        &self,
        remote: &EndpointId,
        read: impl FnOnce(&T) -> R,
    ) -> Option<R> {
        let slots = self.lock();
        let slot = slots.map.get(remote).and_then(|slot| slot.value.as_ref());
        slot.map(read)
    }

    /// Drop `remote`'s slot whatever its generation. Returns whether the slot
    /// removed was live.
    ///
    /// This is the caller-initiated detach. It also takes a reservation, so a
    /// shutdown cannot leave one stranded.
    pub(crate) fn remove(&self, remote: &EndpointId) -> bool {
        let live = self.lock().remove(remote);
        if live {
            self.ring_ended();
        }
        live
    }

    pub(crate) fn remove_if_generation(&self, remote: &EndpointId, generation: u64) -> bool {
        let live = self.lock().remove_if_generation(remote, generation);
        if live {
            self.ring_ended();
        }
        live
    }

    pub(crate) fn clear(&self) -> usize {
        let live = self.lock().clear();
        if live > 0 {
            self.ring_ended();
        }
        live
    }

    /// [`Self::clear`], with `last` run on each live payload under the same lock, so that no
    /// session attaches between the two.
    #[cfg(all(feature = "native", feature = "test-hooks"))]
    pub(crate) fn clear_after(&self, last: impl Fn(&T)) -> usize {
        let mut slots = self.lock();
        let payloads = slots.map.values().filter_map(|slot| slot.value.as_ref());
        payloads.for_each(last);
        let live = slots.clear();
        drop(slots);
        if live > 0 {
            self.ring_ended();
        }
        live
    }

    fn lock(&self) -> sync::MutexGuard<'_, SlotTable<T, HashMap<EndpointId, Slot<T>>>> {
        self.slots.lock().expect("session registry poisoned")
    }
}

/// A claimed but unfilled slot. Dropping it releases the claim.
/// What the table asks of the map that holds its slots, so a proof can give it an array in place of a
/// hash map.
pub(crate) trait SlotMap<Value> {
    /// How a peer is named.
    type Key: Copy;
    fn get(&self, key: &Self::Key) -> Option<&Slot<Value>>;
    fn get_mut(&mut self, key: &Self::Key) -> Option<&mut Slot<Value>>;
    fn insert(&mut self, key: Self::Key, slot: Slot<Value>);
    fn remove(&mut self, key: &Self::Key) -> Option<Slot<Value>>;
    fn clear(&mut self);
    fn live_count(&self) -> usize;
}

impl<Value> SlotMap<Value> for HashMap<EndpointId, Slot<Value>> {
    type Key = EndpointId;

    fn get(&self, key: &EndpointId) -> Option<&Slot<Value>> {
        HashMap::get(self, key)
    }

    fn get_mut(&mut self, key: &EndpointId) -> Option<&mut Slot<Value>> {
        HashMap::get_mut(self, key)
    }

    fn insert(&mut self, key: EndpointId, slot: Slot<Value>) {
        HashMap::insert(self, key, slot);
    }

    fn remove(&mut self, key: &EndpointId) -> Option<Slot<Value>> {
        HashMap::remove(self, key)
    }

    fn clear(&mut self) {
        HashMap::clear(self);
    }

    fn live_count(&self) -> usize {
        self.values().filter(|slot| slot.value.is_some()).count()
    }
}

/// The rules of the registry, over any map of slots: a peer holds one slot, which is a reservation until
/// a value fills it; a slot carries the generation it was reserved at; only the generation that made a
/// slot can fill it or release it.
#[derive(Debug)]
pub(crate) struct SlotTable<Value, Map> {
    map: Map,
    next_generation: u64,
    value: PhantomData<Value>,
}

impl<Value, Map: SlotMap<Value>> SlotTable<Value, Map> {
    pub(crate) fn new(map: Map) -> Self {
        Self {
            map,
            next_generation: 0,
            value: PhantomData,
        }
    }

    /// Hold a slot for `key` and return its generation, or `None` when the peer has one already.
    pub(crate) fn reserve(&mut self, key: Map::Key) -> Option<u64> {
        if self.map.get(&key).is_some() {
            return None;
        }
        let generation = self.next_generation;
        self.next_generation = self.next_generation.wrapping_add(1);
        self.map.insert(
            key,
            Slot {
                generation,
                value: None,
            },
        );
        Some(generation)
    }

    /// Fill the slot of `key` reserved at `generation`, or say that it cannot be filled: it is gone, it
    /// belongs to a newer generation, or it is filled already.
    pub(crate) fn fulfil(&mut self, key: &Map::Key, generation: u64, value: Value) -> bool {
        let Some(slot) = self.map.get_mut(key) else {
            return false;
        };
        if slot.generation != generation || slot.value.is_some() {
            return false;
        }
        slot.value = Some(value);
        true
    }

    /// Whether `key` holds a filled slot.
    pub(crate) fn is_live(&self, key: &Map::Key) -> bool {
        self.map.get(key).is_some_and(|slot| slot.value.is_some())
    }

    /// Release the slot of `key`, and say whether it was filled.
    pub(crate) fn remove(&mut self, key: &Map::Key) -> bool {
        self.map
            .remove(key)
            .is_some_and(|slot| slot.value.is_some())
    }

    /// Release the slot of `key` only if it is the one reserved at `generation`, and say whether it was
    /// filled. A newer slot of the same peer is left alone.
    pub(crate) fn remove_if_generation(&mut self, key: &Map::Key, generation: u64) -> bool {
        let Some(slot) = self.map.get(key) else {
            return false;
        };
        if slot.generation != generation {
            return false;
        }
        self.remove(key)
    }

    /// Release every slot, and say how many were filled.
    pub(crate) fn clear(&mut self) -> usize {
        let live = self.map.live_count();
        self.map.clear();
        live
    }
}

#[derive(Debug, Clone)]
#[must_use = "dropping a reservation releases the peer's slot"]
pub(crate) struct Reservation<T> {
    // the guard keeps the registry alive while the slot is held
    registry: Arc<Registry<T>>,
    remote: EndpointId,
    generation: u64,
}

impl<T> Reservation<T> {
    pub(crate) fn generation(&self) -> u64 {
        self.generation
    }

    /// Put the session in the slot, handing the release obligation to the
    /// returned guard.
    ///
    /// `None` when the reservation is no longer the slot's owner: it was
    /// retired while outstanding, or a newer one replaced it. That is exactly
    /// the case a reservation exists for — a driver that failed and retired its
    /// own generation while the spawn was still returning. Re-inserting there
    /// would record a session nothing is driving; instead `value` drops here,
    /// running whatever teardown it owns.
    pub(crate) fn fulfil(self, value: T) -> Option<SessionGuard<T>> {
        let registry = Arc::clone(&self.registry);
        let remote = self.remote;
        let generation = self.generation;
        // Take the reservation apart without running its `Drop`, which would
        // release the very slot we are about to fill.
        mem::forget(self);

        if !registry.lock().fulfil(&remote, generation, value) {
            return None;
        }
        Some(SessionGuard {
            registry,
            remote,
            generation,
            committed: false,
        })
    }
}

impl<T> Drop for Reservation<T> {
    fn drop(&mut self) {
        self.registry
            .remove_if_generation(&self.remote, self.generation);
    }
}

/// A live-but-unproven session. Dropping it uncommitted tears the session down.
///
/// Held across the wait for the data channel to open. Committing says the
/// channel is carrying traffic and the registry now owns the session outright;
/// dropping says it never got there, and the payload's own `Drop` — closing the
/// channel and the peer connection — runs on the way out.
#[derive(Debug, Clone)]
#[must_use = "an uncommitted session guard tears the session down when dropped"]
pub(crate) struct SessionGuard<T> {
    // the guard keeps the registry alive while the slot is held
    registry: Arc<Registry<T>>,
    remote: EndpointId,
    generation: u64,
    committed: bool,
}

impl<T> SessionGuard<T> {
    pub(crate) fn remote(&self) -> EndpointId {
        self.remote
    }

    /// This session and no other, for a later [`Registry::remove_held`].
    pub(crate) fn session(&self) -> HeldSessions {
        HeldSessions::new(HashMap::from([(self.remote, self.generation)]))
    }

    /// The generation this session was attached under.
    ///
    /// Test-only: production hooks capture the generation from the
    /// [`Reservation`], before the guard exists.
    #[cfg(test)]
    pub(crate) fn generation(&self) -> u64 {
        self.generation
    }

    /// Keep the session: the registry owns it from here.
    pub(crate) fn commit(mut self) {
        self.committed = true;
    }
}

impl<T> Drop for SessionGuard<T> {
    fn drop(&mut self) {
        if self.committed {
            return;
        }
        self.registry
            .remove_if_generation(&self.remote, self.generation);
    }
}

#[cfg(kani)]
mod proofs;

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::rc::Rc;
    use std::sync::Arc;

    use std::collections::HashMap;

    use super::{EndpointId, Registry, Slot, SlotTable};
    fn peer(byte: u8) -> EndpointId {
        iroh_base::SecretKey::from_bytes(&[byte; 32]).public()
    }

    /// Flips a shared flag when dropped, so a test can prove the payload's own
    /// teardown ran — which in production is what closes the peer connection.
    struct Probe(Rc<Cell<bool>>);

    impl Drop for Probe {
        fn drop(&mut self) {
            self.0.set(true);
        }
    }

    fn probe() -> (Probe, Rc<Cell<bool>>) {
        let dropped = Rc::new(Cell::new(false));
        (Probe(Rc::clone(&dropped)), dropped)
    }

    // `Registry::new` hands out the registry that the transport and its sessions share
    fn probe_registry() -> Arc<Registry<Probe>> {
        Registry::new()
    }

    /// Whether `ended` rang since it was last read.
    async fn rang(ended: &super::Notify) -> bool {
        use std::time::Duration;
        use tokio::time;
        time::timeout(Duration::from_millis(50), ended.notified())
            .await
            .is_ok()
    }

    /// The wake rings when a live session leaves, by a detach, by its own close, or by a clear;
    /// a reservation that is released was never live, and rings nothing.
    #[test]
    fn the_wake_rings_when_a_live_session_leaves_and_not_for_a_reservation() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            // `Registry::new` hands out the registry that the transport and its sessions share
            let registry: Arc<Registry<u8>> = Registry::new();
            let ended = registry.ended();

            drop(registry.reserve(peer(1)).expect("first reserve"));
            assert!(!rang(&ended).await, "a released reservation was never live");

            let first = registry.reserve(peer(1)).expect("reserve");
            first.fulfil(1).expect("slot is ours").commit();
            assert!(registry.remove(&peer(1)), "the live session is detached");
            assert!(rang(&ended).await, "a detach of a live session");

            let second = registry.reserve(peer(2)).expect("reserve");
            let generation = second.generation();
            second.fulfil(2).expect("slot is ours").commit();
            assert!(
                registry.remove_if_generation(&peer(2), generation),
                "the close hook of the session removes it"
            );
            assert!(rang(&ended).await, "the close of a live session");

            let third = registry.reserve(peer(3)).expect("reserve");
            third.fulfil(3).expect("slot is ours").commit();
            assert_eq!(registry.clear(), 1, "one live session is cleared");
            assert!(rang(&ended).await, "a clear of a live session");
            assert!(!rang(&ended).await, "nothing more left");
        });
    }

    /// The held sessions name a session and not its peer: a reservation is none, and the session that the peer opened
    /// after them stays.
    #[test]
    fn only_a_session_that_was_held_then_is_removed() {
        let _guard = ::habilis_network_test_tracing::init();
        let registry = probe_registry();
        let attach = || {
            let slot = registry.reserve(peer(1)).expect("reserve");
            slot.fulfil(probe().0).expect("slot is ours").commit();
        };

        let slot = registry.reserve(peer(1)).expect("reserve");
        let before = registry.held();
        let guard = slot.fulfil(probe().0).expect("slot is ours");
        let own = guard.session();
        guard.commit();
        assert_eq!(own, registry.held(), "the guard names its own session");
        assert!(
            !registry.remove_held(&peer(1), &before),
            "the session came up after"
        );

        let held = registry.held();
        assert!(registry.remove(&peer(1)), "the session is replaced");
        attach();
        assert!(
            !registry.remove_held(&peer(1), &held),
            "another session of the same peer"
        );
        assert!(registry.is_live(&peer(1)), "the new session stays");

        assert!(
            registry.remove_held(&peer(1), &registry.held()),
            "the held session is removed"
        );
    }

    /// The ids of the live sessions are the ones that were filled: a reservation is not listed, and a detached session leaves the list.
    #[test]
    fn the_live_ids_are_the_filled_slots_only() {
        let _guard = ::habilis_network_test_tracing::init();
        let registry = probe_registry();
        let reservation = registry.reserve(peer(1)).expect("reserve");
        let live = registry.reserve(peer(2)).expect("reserve");
        live.fulfil(probe().0).expect("slot is ours").commit();

        assert_eq!(
            registry.live_ids(),
            [peer(2)],
            "only the filled slot is listed"
        );

        assert!(registry.remove(&peer(2)), "the live session is detached");
        assert!(
            registry.live_ids().is_empty(),
            "a detached session is not listed"
        );
        drop(reservation);
    }

    /// A slot is filled by the generation that reserved it and only once: another generation does not fill it, whether it is empty or
    /// not, and a second fill of the right generation is refused.
    #[test]
    fn a_slot_is_filled_only_by_its_generation_and_only_once() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut table: SlotTable<u8, HashMap<EndpointId, Slot<u8>>> =
            SlotTable::new(HashMap::new());
        let key = peer(1);
        let generation = table.reserve(key).expect("reserve");

        assert!(
            !table.fulfil(&key, generation + 1, 9),
            "another generation, empty slot"
        );
        assert!(!table.is_live(&key), "the refused fill left the slot empty");
        assert!(
            table.fulfil(&key, generation, 1),
            "the generation that reserved it"
        );
        assert!(
            !table.fulfil(&key, generation, 2),
            "a second fill of the same generation"
        );
        assert!(
            !table.fulfil(&key, generation + 1, 3),
            "another generation, filled slot"
        );
        assert!(
            !table.fulfil(&peer(2), generation, 4),
            "a peer with no slot"
        );
    }

    #[test]
    fn a_reservation_is_not_live() {
        let _guard = ::habilis_network_test_tracing::init();
        let registry = probe_registry();
        let reservation = registry.reserve(peer(1)).expect("first reserve");
        assert!(!registry.is_live(&peer(1)), "a reservation is not live");
        assert_eq!(
            registry.live_len(),
            0,
            "no live session is counted for a reservation"
        );
        drop(reservation);
    }

    #[test]
    fn dropping_a_reservation_frees_the_slot() {
        let _guard = ::habilis_network_test_tracing::init();
        let registry = probe_registry();
        drop(registry.reserve(peer(1)).expect("first reserve"));
        assert!(
            registry.reserve(peer(1)).is_some(),
            "the slot must be claimable again"
        );
    }

    #[test]
    fn reserve_refuses_while_reserved_and_while_live() {
        let _guard = ::habilis_network_test_tracing::init();
        let registry = probe_registry();
        let reservation = registry.reserve(peer(1)).expect("first reserve");
        assert!(registry.reserve(peer(1)).is_none(), "reserved");

        let guard = reservation.fulfil(probe().0).expect("slot is ours");
        assert!(registry.reserve(peer(1)).is_none(), "live");
        guard.commit();
        assert!(registry.reserve(peer(1)).is_none(), "still live");
    }

    #[test]
    fn dropping_an_uncommitted_guard_removes_the_slot_and_drops_the_payload() {
        let _guard = ::habilis_network_test_tracing::init();
        let registry = Registry::new();
        let (payload, dropped) = probe();
        let reserved = registry.reserve(peer(1)).expect("first reserve");
        let guard = reserved.fulfil(payload).expect("slot is ours");

        assert!(
            registry.is_live(&peer(1)),
            "the peer reads live after dropping an uncommitted guard"
        );
        drop(guard);

        assert!(!registry.is_live(&peer(1)), "the slot must be gone");
        assert!(dropped.get(), "the payload's own teardown must have run");
    }

    #[test]
    fn a_committed_guard_leaves_the_session_live() {
        let _guard = ::habilis_network_test_tracing::init();
        let registry = Registry::new();
        let (payload, dropped) = probe();
        let reserved = registry.reserve(peer(1)).expect("first reserve");
        let guard = reserved.fulfil(payload).expect("slot is ours");
        guard.commit();

        assert!(
            registry.is_live(&peer(1)),
            "a committed guard leaves the session live"
        );
        assert_eq!(
            registry.live_len(),
            1,
            "one live session is counted after the commit"
        );
        assert!(!dropped.get(), "committing must not tear the session down");
    }

    /// The booby trap: a session that lost a duplicate race, or whose channel
    /// died late, must not take out the session that replaced it.
    #[test]
    fn a_stale_guard_does_not_evict_a_newer_session() {
        let _guard = ::habilis_network_test_tracing::init();
        let registry = Registry::new();

        let (first, first_dropped) = probe();
        let claimed = registry.reserve(peer(1)).expect("first reserve");
        let stale = claimed.fulfil(first).expect("slot is ours");
        registry.remove(&peer(1));
        assert!(
            first_dropped.get(),
            "the first session is dropped when its guard goes stale"
        );

        let (second, second_dropped) = probe();
        let reserved = registry.reserve(peer(1)).expect("second reserve");
        let guard = reserved.fulfil(second).expect("slot is ours");
        guard.commit();

        drop(stale);

        assert!(registry.is_live(&peer(1)), "the newer session must survive");
        assert!(
            !second_dropped.get(),
            "a stale guard does not evict the newer session"
        );
    }

    /// The same guarantee for the close/error hook a session installs on its
    /// own data channel, which is what actually fires in production.
    #[test]
    fn a_stale_close_hook_is_a_no_op() {
        let _guard = ::habilis_network_test_tracing::init();
        let registry = Registry::new();
        let stale_generation = {
            let reserved = registry.reserve(peer(1)).expect("first reserve");
            let guard = reserved.fulfil(probe().0).expect("slot is ours");
            let generation = guard.generation();
            guard.commit();
            generation
        };
        registry.remove(&peer(1));
        let reserved = registry.reserve(peer(1)).expect("second reserve");
        let guard = reserved.fulfil(probe().0).expect("slot is ours");
        guard.commit();

        assert!(
            !registry.remove_if_generation(&peer(1), stale_generation),
            "a stale close hook is a no-op"
        );
        assert!(registry.is_live(&peer(1)), "the newer session must survive");
    }

    #[test]
    fn with_live_skips_a_reservation() {
        let _guard = ::habilis_network_test_tracing::init();
        let registry = probe_registry();
        let reservation = registry.reserve(peer(1)).expect("first reserve");
        assert!(
            registry.with_live(&peer(1), |_| ()).is_none(),
            "with_live skips a reservation"
        );

        let guard = reservation.fulfil(probe().0).expect("slot is ours");
        assert!(
            registry.with_live(&peer(1), |_| ()).is_some(),
            "with_live reaches a committed session"
        );
        guard.commit();
    }

    #[test]
    fn clear_takes_reservations_too_and_counts_only_live_ones() {
        let _guard = ::habilis_network_test_tracing::init();
        let registry = probe_registry();
        let reservation = registry.reserve(peer(1)).expect("reserve one");
        let reserved = registry.reserve(peer(2)).expect("reserve two");
        let guard = reserved.fulfil(probe().0).expect("slot is ours");
        guard.commit();

        assert_eq!(registry.clear(), 1, "only the live one counts");
        assert!(registry.reserve(peer(1)).is_some(), "no slot left stranded");
        drop(reservation);
    }
}
