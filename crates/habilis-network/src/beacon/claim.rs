use crate::lookup::AddressBook;
use iroh::Endpoint;
use tokio::sync::{mpsc, oneshot};

use crate::lookup::{add_peer_addr, build_mesh, replace_peer_addr};
use crate::util::tuning;

use super::rung_ladder::{holder_entry, rung_of, settle_on_rung};
#[cfg(test)]
use super::{Ask, RivalProbe, walk_ladder};
use super::{
    BEACON_WHO_ALPN, BeaconWho, Doors, Held, HolderContest, Rendezvous, RendezvousLane,
    RendezvousParams, RungWatch, Walk, rendezvous_bind,
};

use crate::{lookup, transport};
use iroh_gossip::api::Event;
use n0_future::task;
#[cfg(test)]
use n0_future::time;
#[cfg(test)]
use std::time::Duration;
/// [`walk_ladder`] for a test that has no loop: it waits for the probe tasks that the walk
/// asked for, and walks again, until the walk has nothing left to wait for.
#[cfg(test)]
pub(crate) async fn ensure_holder(
    params: &RendezvousParams,
    peer: &Endpoint,
    peer_book: &AddressBook,
    current: &mut Option<Rendezvous>,
    ask_first: Option<Ask>,
    probe: &mut Option<RivalProbe>,
) -> Held {
    use crate::util::clock::Instant;
    use crate::util::tuning::RECLAIM_WINDOW;
    let (reports, mut arrivals) = mpsc::unbounded_channel();
    let mut rungs = RungWatch::new(reports);
    loop {
        let held = walk_ladder(
            params, peer, peer_book, current, ask_first, probe, &mut rungs,
        )
        .await;
        if held != Held::Idle || !rungs.waiting() {
            // After the test body, so that the walk keeps its own timing.
            habilis_network_test_tracing::at_end(async move { rungs.finish().await });
            return held;
        }
        if let Ok(Some(report)) =
            time::timeout(RECLAIM_WINDOW + Duration::from_secs(4), arrivals.recv()).await
        {
            rungs.note(report, Instant::now());
        } else {
            habilis_network_test_tracing::at_end(async move { rungs.finish().await });
            return held;
        }
    }
}

/// [`ensure_holder`], as the bool of "did this call stand up a new rendezvous".
#[cfg(test)]
pub(crate) async fn ensure(
    params: &RendezvousParams,
    peer: &Endpoint,
    peer_book: &AddressBook,
    current: &mut Option<Rendezvous>,
    ask_first: Option<Ask>,
    probe: &mut Option<RivalProbe>,
) -> bool {
    ensure_holder(params, peer, peer_book, current, ask_first, probe).await == Held::Claimed
}

/// Bind the rendezvous endpoint and stand the beacon up on it. The rival
/// question is already settled by the time this runs — either it never
/// applied (private ladder, eager origin) or [`claim_after_probe`] answered
/// it.
#[cfg(test)]
pub(crate) async fn claim(
    params: &RendezvousParams,
    peer: &Endpoint,
    peer_book: &AddressBook,
    current: &mut Option<Rendezvous>,
) -> bool {
    claim_holder(params, peer, peer_book, current, &mut RungWatch::detached()).await
        == Held::Claimed
}

/// Claim the rendezvous again, make before break: the new beacon binds first, and the old one is
/// closed in the same step, so that the node never has 2 live endpoints of the id for longer than
/// the claim takes. When the new claim fails, the old beacon stays. The close of the old beacon is
/// bounded and runs on its own task: `closing` keeps its receiver, so that the end of the run waits
/// for it, as it does for every other beacon that is shed.
///
/// The new beacon binds with no probe before it, as the first claim of a beacon does after its
/// probe. A probe here would reach the old beacon, or the rival, and read the id as held, and
/// nothing would ever bind. The probe of the holder has already read who serves the id.
pub(crate) async fn claim_again(
    params: &RendezvousParams,
    peer: &Endpoint,
    peer_book: &AddressBook,
    current: &mut Option<Rendezvous>,
    rungs: &mut RungWatch,
    closing: &mut Option<oneshot::Receiver<()>>,
) -> Held {
    let mut old = current.take();
    let mut doors = old.as_mut().and_then(|old| old.doors.take());
    let held = claim_holder_keeping(params, peer, peer_book, current, rungs, &mut doors).await;
    if let Some(old) = old.as_mut() {
        // A claim that failed gives the doors back to the beacon that stays.
        old.doors = doors;
    }
    let claimed = held == Held::Claimed;
    if let (Some(new), Some(old)) = (current.as_mut(), old.as_ref()) {
        new.contest = HolderContest::carried_from(&old.contest);
    }
    match old {
        Some(old) if claimed => {
            // The slot holds one close. A close that is still pending ends first: it is bounded, and
            // the next claim again comes 3 asks later.
            if let Some(pending) = closing.replace(old.shed_then()) {
                drop(pending.await);
            }
        }
        Some(old) => *current = Some(old),
        None => {}
    }
    held
}

/// `claim`, with what the walk read when it did not bind.
pub(crate) async fn claim_holder(
    params: &RendezvousParams,
    peer: &Endpoint,
    peer_book: &AddressBook,
    current: &mut Option<Rendezvous>,
    rungs: &mut RungWatch,
) -> Held {
    claim_holder_keeping(params, peer, peer_book, current, rungs, &mut None).await
}

/// [`claim_holder`], with the doors of a beacon that this one takes over. They are taken out of
/// `kept` only when the claim binds.
async fn claim_holder_keeping(
    params: &RendezvousParams,
    peer: &Endpoint,
    peer_book: &AddressBook,
    current: &mut Option<Rendezvous>,
    rungs: &mut RungWatch,
    kept: &mut Option<Doors>,
) -> Held {
    let (endpoint, lane) =
        match rendezvous_bind::build_rendezvous_endpoint(params, peer, peer_book, rungs).await {
            Walk::Bound(endpoint, lane) => (endpoint, lane),
            // Private: a rung is taken by the beacon of our own mesh. Joiners reach it by an
            // identity-checked dial; whether this member must go to it is the caller's to say.
            Walk::Rival(port) => {
                rungs.clear_foreign(port);
                settle_on_rung(params, peer, peer_book, port).await;
                return Held::Rival;
            }
            Walk::NoRung => return Held::NoRung,
            // Public: the endpoint build failed. Private: a rung is read, or waits for its probe.
            // Nothing to do; the next tick retries.
            Walk::Nothing => return Held::Idle,
        };

    match rung_of(&endpoint, &params.bind_ports) {
        // A ladder: this node dials its own beacon by the id, and the endpoint tries every address
        // that it knows for the id. A rung that it did not bind can be held by an endpoint of
        // another identity, which fails the dial as a whole. The ladder was registered whole at
        // start, when no rung was busy yet.
        Some(index) => settle_on_rung(params, peer, peer_book, params.bind_ports[index]).await,
        None => replace_peer_addr(
            peer_book,
            holder_entry(endpoint.addr(), params, &rungs.offered_rungs()),
        ),
    }
    let doors = kept.take();
    *current = Some(stand_up_rendezvous(
        params, peer, peer_book, endpoint, lane, doors,
    ));
    Held::Claimed
}

/// Complete a public rendezvous claim synchronously on the event loop once the endpoint has been
/// bound off-loop by [`super::spawn_public_bind`].
pub(crate) fn finish_public_claim(
    params: &RendezvousParams,
    peer: &Endpoint,
    peer_book: &AddressBook,
    rungs: &RungWatch,
    endpoint: Endpoint,
    lane: RendezvousLane,
    kept: Option<Doors>,
) -> Rendezvous {
    replace_peer_addr(
        peer_book,
        holder_entry(endpoint.addr(), params, &rungs.offered_rungs()),
    );
    stand_up_rendezvous(params, peer, peer_book, endpoint, lane, kept)
}

/// Wire gossip, router, address book, and relay monitor onto an already-bound rendezvous endpoint.
fn stand_up_rendezvous(
    params: &RendezvousParams,
    peer: &Endpoint,
    peer_book: &AddressBook,
    endpoint: Endpoint,
    lane: RendezvousLane,
    kept: Option<Doors>,
) -> Rendezvous {
    let table = lane.as_ref().map(|(_, admission)| admission.clone());
    let doors = kept.or_else(|| params.doors.open(peer.id(), params.bind_options));
    let (gossip, router, book) = build_mesh(
        endpoint.clone(),
        tuning::MAX_CONNECTIONS,
        None,
        lane.map(|(handle, admission)| {
            (
                handle,
                admission,
                transport::IceProfile {
                    host_only: lookup::stays_on_this_host(
                        params.lookups.is_loopback(),
                        params.bind_options,
                    ),
                },
            )
        }),
        transport::PathGate::SelectedOnly,
        habilis_network_iroh_transport_util::ProtocolSet::default()
            .protocol(BEACON_WHO_ALPN.to_vec(), BeaconWho::new(peer.id())),
        lookup::GatePolicy {
            relay_transport: params.relay_transport.relay_allowed(),
            needs_session: false,
        },
    );

    add_peer_addr(&book, peer.addr());
    // Only the member reads the `PeerInfo` of the others, so its beacon finds them in the book of the member.
    lookup::read_book_of_member(&endpoint, peer_book);
    let topic_id = params.topic_id;
    let list: Vec<_> = lookup::relay_list(&params.lookups.relay_lookup).collect();
    let monitors_relay = !params.lookups.is_loopback() && !list.is_empty();
    let monitor_endpoint = endpoint.clone();
    let monitor_home = params.bootstrap_relay.clone();
    let monitor_rung_tx = params.rung_tx.clone();
    let generation = lookup::Generation::next();
    let rendezvous_endpoint = endpoint.clone();
    let (arrivals_tx, arrivals) = mpsc::channel(32);

    let task = task::spawn(async move {
        use futures_util::StreamExt as _;

        let _endpoint = endpoint;
        let _router = router;

        let Ok(topic) = gossip.subscribe(topic_id, Vec::new()).await else {
            return;
        };
        let _gossip = gossip;
        let (_sender, mut receiver) = topic.split();
        while let Some(event) = receiver.next().await {
            let Ok(Event::NeighborUp(id) | Event::NeighborDown(id)) = &event else {
                continue;
            };
            // The table evicts no gossip neighbor, so it must know them.
            if let Some(table) = &table {
                table.set_neighbors(&receiver.neighbors().collect());
            }
            if matches!(event, Ok(Event::NeighborUp(_))) {
                let _ = arrivals_tx.try_send(*id);
            }
        }
    });

    let monitor = monitors_relay.then(|| {
        lookup::spawn_relay_monitor(
            monitor_endpoint,
            list,
            monitor_rung_tx,
            monitor_home,
            generation,
        )
    });

    tracing::info!(target: "habilis_network::beacon", node = %peer.id().fmt_short(), "beacon role active: serving the rendezvous");
    Rendezvous {
        task,
        monitor,
        endpoint: rendezvous_endpoint,
        arrivals,
        released: false,
        republished: 0,
        contest: HolderContest::default(),
        generation,
        doors,
    }
}
