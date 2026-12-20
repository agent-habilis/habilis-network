//! At most 1 nudge dial in flight for each peer. A change that comes during a dial is dialed
//! when that dial ends.
//!
//! The attach of a session dials its peer on its own, on both sides, and does not pass this gate:
//! a new session is never left without its dial because an older one still runs.

use std::collections::{BTreeSet, HashMap};
use std::mem;
use std::sync::{Arc, Mutex, MutexGuard};

use iroh::{Endpoint, EndpointAddr, EndpointId, TransportAddr};
use n0_future::task;

use super::nudge_acceptor;

#[derive(Debug, Default, Clone)]
pub(crate) struct NudgeGate {
    // The gate is cloned into each dial task, and all clones share 1 table.
    in_flight: Arc<Mutex<InFlight>>,
}

#[derive(Debug, Default)]
struct InFlight {
    last_dial: u64,
    by_peer: HashMap<EndpointId, Slot>,
}

#[derive(Debug)]
struct Slot {
    dial: u64,
    running: EndpointAddr,
    /// For the dial after the running one: the session address, and the IP and relay addresses
    /// that the last call named. A later call replaces the named ones, it does not add to them.
    session_waits: bool,
    named_waits: BTreeSet<TransportAddr>,
}

impl Slot {
    fn keep(&mut self, address: &EndpointAddr) {
        let session = session_address_of(address.id);
        if address.addrs.contains(&session) && !self.running.addrs.contains(&session) {
            self.session_waits = true;
        }
        let named: BTreeSet<TransportAddr> = address
            .addrs
            .iter()
            .filter(|named| !is_custom(named))
            .cloned()
            .collect();
        if !named.is_empty() {
            self.named_waits = if named.is_subset(&self.running.addrs) {
                BTreeSet::new()
            } else {
                named
            };
        }
    }

    fn take_waiting(&mut self) -> Option<EndpointAddr> {
        let mut waiting = mem::take(&mut self.named_waits);
        if mem::take(&mut self.session_waits) {
            waiting.insert(session_address_of(self.running.id));
        }
        (!waiting.is_empty()).then(|| EndpointAddr::from_parts(self.running.id, waiting))
    }
}

fn is_custom(address: &TransportAddr) -> bool {
    matches!(address, TransportAddr::Custom(_))
}

fn without_other_custom(mut address: EndpointAddr) -> EndpointAddr {
    let session = session_address_of(address.id);
    address
        .addrs
        .retain(|named| !is_custom(named) || *named == session);
    address
}

fn session_address_of(peer: EndpointId) -> TransportAddr {
    TransportAddr::Custom(habilis_network_iroh_webrtc_transport::custom_addr(peer))
}

/// Frees its peer when dropped: at the end of the dials, at an abort and at a panic.
#[derive(Debug)]
struct NudgePermit {
    gate: NudgeGate,
    peer: EndpointId,
    dial: u64,
}

impl NudgeGate {
    /// Dials the nudge of `address` in a task. While a dial to that peer runs, no second one
    /// starts: what the running dial does not name waits for 1 dial after it. Of the custom
    /// addresses, a dial takes only the one of the session.
    pub(crate) fn nudge(&self, endpoint: &Endpoint, address: EndpointAddr) {
        let address = without_other_custom(address);
        if address.addrs.is_empty() {
            return;
        }
        let Some(permit) = self.start(&address) else {
            return;
        };
        let endpoint = endpoint.clone();
        task::spawn(async move {
            let mut next = Some(address);
            while let Some(dial) = next {
                nudge_acceptor::nudge_addr(&endpoint, dial).await;
                next = permit.next();
            }
        });
    }

    pub(crate) fn forget(&self, peer: &EndpointId) {
        self.lock().by_peer.remove(peer);
    }

    fn start(&self, address: &EndpointAddr) -> Option<NudgePermit> {
        let mut in_flight = self.lock();
        let InFlight { last_dial, by_peer } = &mut *in_flight;
        if let Some(slot) = by_peer.get_mut(&address.id) {
            slot.keep(address);
            return None;
        }
        *last_dial += 1;
        by_peer.insert(
            address.id,
            Slot {
                dial: *last_dial,
                running: address.clone(),
                session_waits: false,
                named_waits: BTreeSet::new(),
            },
        );
        Some(NudgePermit {
            gate: self.clone(),
            peer: address.id,
            dial: *last_dial,
        })
    }

    fn lock(&self) -> MutexGuard<'_, InFlight> {
        self.in_flight.lock().expect("nudge gate poisoned")
    }
}

impl NudgePermit {
    /// The address of the next dial, or `None` and the peer is free. Both in 1 lock, so that no
    /// call can add an address between the check and the end.
    fn next(&self) -> Option<EndpointAddr> {
        let mut in_flight = self.gate.lock();
        let slot = in_flight.by_peer.get_mut(&self.peer)?;
        // After a `forget`, the slot can belong to a later dial.
        if slot.dial != self.dial {
            return None;
        }
        if let Some(address) = slot.take_waiting() {
            slot.running = address.clone();
            return Some(address);
        }
        in_flight.by_peer.remove(&self.peer);
        None
    }
}

impl Drop for NudgePermit {
    fn drop(&mut self) {
        let mut in_flight = self.gate.lock();
        if in_flight
            .by_peer
            .get(&self.peer)
            .is_some_and(|slot| slot.dial == self.dial)
        {
            in_flight.by_peer.remove(&self.peer);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::future;

    use iroh::{EndpointAddr, EndpointId};
    use n0_future::task;

    use super::super::nudge_acceptor;
    use super::{NudgeGate, without_other_custom};

    fn address(peer: EndpointId, relay: &str) -> EndpointAddr {
        EndpointAddr::new(peer).with_relay_url(relay.parse().expect("a relay url"))
    }

    #[test]
    fn the_same_address_asks_for_no_second_dial() {
        let peer = iroh::SecretKey::generate().public();
        let gate = NudgeGate::default();
        let first = address(peer, "https://first.example");
        let permit = gate.start(&first).expect("first");
        assert!(gate.start(&first).is_none(), "a dial runs");
        assert!(permit.next().is_none(), "no second dial is waiting");
    }

    #[test]
    fn calls_during_a_dial_give_1_more_with_the_session_and_the_last_named_address() {
        let peer = iroh::SecretKey::generate().public();
        let gate = NudgeGate::default();
        let first = address(peer, "https://first.example");
        let changed = address(peer, "https://changed.example");
        let newer = address(peer, "https://newer.example");
        let newest = address(peer, "https://newest.example");
        let session = nudge_acceptor::session_address(peer);
        let permit = gate.start(&first).expect("first");
        for call in [&changed, &session, &newer, &newest] {
            assert!(gate.start(call).is_none(), "a dial runs");
        }
        let next = permit.next().expect("a second dial");
        let wanted = newest.addrs.union(&session.addrs).cloned().collect();
        assert_eq!(
            next.addrs, wanted,
            "the second dial takes the newest address and the session"
        );
        assert!(permit.next().is_none(), "and no third one");
    }

    #[test]
    fn a_dial_takes_no_custom_address_but_the_one_of_the_session() {
        let peer = iroh::SecretKey::generate().public();
        let gate = NudgeGate::default();
        let session = nudge_acceptor::session_address(peer);
        let permit = gate
            .start(&address(peer, "https://first.example"))
            .expect("first");
        assert!(gate.start(&session).is_none(), "a dial runs");
        for _ in 0..3 {
            let mut call = address(peer, "https://changed.example");
            call.addrs.extend(
                nudge_acceptor::session_address(iroh::SecretKey::generate().public()).addrs,
            );
            assert!(gate.start(&call).is_none(), "a dial runs");
            assert_eq!(
                without_other_custom(call),
                address(peer, "https://changed.example"),
                "the other session address is removed"
            );
        }
        let next = permit.next().expect("a second dial");
        let wanted = address(peer, "https://changed.example")
            .addrs
            .union(&session.addrs)
            .cloned()
            .collect();
        assert_eq!(
            next.addrs, wanted,
            "the second dial takes the changed address and the session"
        );
    }

    #[test]
    fn a_change_back_to_the_dialed_address_waits_for_nothing() {
        let peer = iroh::SecretKey::generate().public();
        let gate = NudgeGate::default();
        let first = address(peer, "https://first.example");
        let permit = gate.start(&first).expect("first");
        assert!(
            gate.start(&address(peer, "https://changed.example"))
                .is_none(),
            "a dial runs"
        );
        assert!(gate.start(&first).is_none(), "a dial runs");
        assert!(permit.next().is_none(), "the running dial names it");
    }

    #[test]
    fn a_forgotten_dial_does_not_free_the_later_one() {
        let peer = iroh::SecretKey::generate().public();
        let gate = NudgeGate::default();
        let address = EndpointAddr::new(peer);
        let old = gate.start(&address).expect("first");
        gate.forget(&peer);
        let _new = gate.start(&address).expect("after the forget");
        drop(old);
        assert!(gate.start(&address).is_none(), "the later dial still runs");
    }

    #[test]
    fn an_aborted_dial_frees_its_peer() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let peer = iroh::SecretKey::generate().public();
                let gate = NudgeGate::default();
                let address = EndpointAddr::new(peer);
                let permit = gate.start(&address).expect("first");
                let dial = task::spawn(async move {
                    let _permit = permit;
                    let never: future::Pending<()> = future::pending();
                    never.await;
                });
                dial.abort();
                assert!(dial.await.is_err(), "the task was aborted");
                assert!(gate.start(&address).is_some(), "the peer is free");
            },
        );
    }
}
