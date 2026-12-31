//! The mDNS leg of the lookup layer: same-LAN multicast publish/resolve
//! of the seed-derived `rendezvous_id`. Wired only when `--mdns` is in
//! the allowlist; it accelerates same-LAN bootstrap and is one of the
//! independently-sufficient reliability layers (see the lookup glossary
//! in AGENTS.md).

use anyhow::{Context, Result};
use std::collections::HashMap;

use futures_util::{FutureExt as _, Stream, StreamExt as _, stream};
use iroh::address_lookup::{AddressLookup, EndpointData, Error, Item};
use iroh::{Endpoint, EndpointAddr, EndpointId};
use iroh_mdns_address_lookup::{DiscoveryEvent, MdnsAddressLookup};
use n0_future::boxed::BoxStream;
use tokio::sync::{mpsc, watch};
use tokio::task::unconstrained;

use super::LanEvent;
use super::mdns_handle::{MdnsHandle, Present};
use crate::util::requests::Requests;

use iroh::endpoint_info;
use n0_future::task;

/// The mDNS service name of the mesh. It is not the default of iroh, so the LAN carries no record of
/// other iroh programs to a member.
pub(crate) const MDNS_SERVICE: &str = "habilisnetv1";

/// Wire the LAN mDNS address-lookup onto a bound endpoint. In iroh 1.0 the
/// provider is a companion crate built from the endpoint id and added to the
/// endpoint's address-lookup services.
///
/// The lookup tells a subscriber each record once: one that subscribes later never hears it, and one
/// whose channel is full loses it. So the subscription starts here, and its reader only writes down
/// what is on the LAN now. A sighting that a pending resolve takes goes to the resolve alone, so the
/// endpoint gets the lookup inside [`Heard`], which hands each resolve to the same reader.
pub(super) async fn wire(endpoint: &Endpoint) -> Result<MdnsHandle> {
    let builder = MdnsAddressLookup::builder().service_name(MDNS_SERVICE);
    let lookup = builder
        .build(endpoint.id())
        .context("building mDNS address-lookup")?;
    let events = lookup.subscribe().await;
    let (resolves, from_endpoint) = mpsc::channel(64);
    let (present, handle) = watch::channel(HashMap::new());
    task::spawn(write_down(events, Requests(Some(from_endpoint)), present));
    let services = endpoint
        .address_lookup()
        .map_err(|err| anyhow::anyhow!("{err:?}"))
        .context("endpoint has no address-lookup services for mDNS")?;
    services.add(Heard { lookup, resolves });
    tracing::debug!("mDNS address-lookup wired (LAN multicast publish + resolve)");
    Ok(MdnsHandle { present: handle })
}

/// What a resolve of the lookup answers.
type Found = Result<Item, Error>;

/// A resolve that runs: the answers of the lookup, and the caller that waits for them.
struct Resolve {
    items: BoxStream<Found>,
    caller: mpsc::Sender<Found>,
}

/// The answers of 1 resolve, each with the caller that waits for it. It ends when the lookup ends
/// the resolve, about 10 s after it began.
type Answers = stream::BoxStream<'static, (Found, mpsc::Sender<Found>)>;

fn answers(resolve: Resolve) -> Answers {
    let Resolve { items, caller } = resolve;
    Box::pin(items.map(move |found| (found, caller.clone())))
}

fn note((found, caller): (Found, mpsc::Sender<Found>), present: &watch::Sender<Present>) {
    if let Ok(item) = &found {
        let info = item.endpoint_info().clone();
        present.send_modify(|all| {
            all.insert(info.endpoint_id, info);
        });
    }
    // A caller that reads no more needs no answer.
    let _ = caller.try_send(found);
}

/// The 1 reader of the lookup. It reads the resolves itself, so that it can keep their order with
/// the events: the lookup answers a resolve before it says that the record expired, and a record
/// that is noted after its end would stay for good.
async fn write_down(
    mut events: impl Stream<Item = DiscoveryEvent> + Unpin,
    mut from_endpoint: Requests<Resolve>,
    present: watch::Sender<Present>,
) {
    let mut resolving: stream::SelectAll<Answers> = stream::SelectAll::new();
    loop {
        tokio::select! {
            event = events.next() => match event {
                Some(DiscoveryEvent::Discovered { endpoint_info, .. }) => {
                    present.send_modify(|all| {
                        all.insert(endpoint_info.endpoint_id, endpoint_info);
                    });
                }
                Some(DiscoveryEvent::Expired { endpoint_id }) => {
                    // Each answer that the lookup gave before this event is ready now.
                    while let Some(resolve) = from_endpoint.try_recv() {
                        resolving.push(answers(resolve));
                    }
                    while let Some(Some(found)) = unconstrained(resolving.next()).now_or_never() {
                        note(found, &present);
                    }
                    present.send_if_modified(|all| all.remove(&endpoint_id).is_some());
                }
                Some(_) => {}
                // The endpoint dropped the lookup.
                None => break,
            },
            Some(resolve) = from_endpoint.recv() => resolving.push(answers(resolve)),
            Some(found) = resolving.next(), if !resolving.is_empty() => note(found, &present),
        }
    }
}

/// The mDNS lookup as the endpoint holds it.
#[derive(Debug)]
struct Heard {
    lookup: MdnsAddressLookup,
    resolves: mpsc::Sender<Resolve>,
}

impl AddressLookup for Heard {
    fn publish(&self, data: &EndpointData) {
        self.lookup.publish(data);
    }

    fn resolve(&self, endpoint_id: EndpointId) -> Option<BoxStream<Result<Item, Error>>> {
        let items = self.lookup.resolve(endpoint_id)?;
        let (caller, receiver) = mpsc::channel(8);
        if let Err(refused) = self.resolves.try_send(Resolve { items, caller }) {
            // The reader is far behind: this resolve works, and its answers are not noted.
            return Some(refused.into_inner().items);
        }
        let found = stream::unfold(receiver, |mut receiver| async move {
            receiver.recv().await.map(|item| (item, receiver))
        });
        Some(Box::pin(found))
    }
}

/// Whether a record's user data is our mesh's member tag.
pub(crate) fn is_member_tag(user_data: Option<&endpoint_info::UserData>, tag: &str) -> bool {
    user_data.is_some_and(|data| data.to_string() == tag)
}

/// Drop what the loop already knows. A `Seen` passes when the id is new or its addresses changed
/// (a repeat of the same record is the mDNS refresh, not news); a `Gone` passes only for an id that
/// was passed before, so an `Expired` for any other endpoint of the LAN ends here.
pub(crate) fn news_only(
    event: LanEvent,
    known: &mut HashMap<EndpointId, EndpointAddr>,
) -> Option<LanEvent> {
    match event {
        LanEvent::Seen(address) => {
            if known.get(&address.id) == Some(&address) {
                return None;
            }
            known.insert(address.id, address.clone());
            Some(LanEvent::Seen(address))
        }
        LanEvent::Gone(id) => known.remove(&id).map(|_| LanEvent::Gone(id)),
    }
}

/// The members of our mesh that the LAN announces, other than `own`, as a small channel that the
/// event loop reads: the records whose user data is `tag`. Beacons, probes and endpoints of other
/// meshes carry no tag, or another one. A task of its own compares what is on the LAN with what the
/// loop knows, so a loop that reads late or slowly loses no member.
pub(crate) fn spawn_lan_contacts(
    handle: &MdnsHandle,
    tag: String,
    own: EndpointId,
) -> mpsc::Receiver<LanEvent> {
    let mut present = handle.present.clone();
    let (sender, receiver) = mpsc::channel(32);
    task::spawn(async move {
        let mut known = HashMap::new();
        loop {
            let now = present.borrow_and_update().clone();
            let absent = known.keys().filter(|id| !now.contains_key(*id));
            let gone: Vec<LanEvent> = absent.copied().map(LanEvent::Gone).collect();
            let ours = now.into_values().filter(|info| {
                info.endpoint_id != own && is_member_tag(info.data.user_data(), &tag)
            });
            let seen: Vec<LanEvent> = ours
                .map(|info| LanEvent::Seen(info.into_endpoint_addr()))
                .collect();
            let news: Vec<LanEvent> = gone.into_iter().chain(seen).collect();
            for event in news {
                let Some(event) = news_only(event, &mut known) else {
                    continue;
                };
                if sender.send(event).await.is_err() {
                    return;
                }
            }
            tokio::select! {
                changed = present.changed() => if changed.is_err() { return },
                () = sender.closed() => return,
            }
        }
    });
    receiver
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::time::Duration;

    use futures_util::{StreamExt as _, stream};
    use iroh::address_lookup::{EndpointData, EndpointInfo, Item};
    use iroh::endpoint_info::UserData;
    use iroh::{EndpointId, SecretKey};
    use iroh_mdns_address_lookup::DiscoveryEvent;
    use n0_future::{task, time};
    use tokio::sync::{mpsc, watch};
    use tokio::task::yield_now;
    use tokio::time::pause;

    use crate::util::requests::Requests;

    use super::{LanEvent, MdnsHandle, Present, Resolve, spawn_lan_contacts, write_down};

    fn member(port: u16, tag: &str) -> EndpointInfo {
        let address = iroh::TransportAddr::Ip(([10, 0, 0, 1], port).into());
        let user_data: UserData = tag.parse().expect("the tag fits");
        let data = EndpointData::from_iter([address]).with_user_data(user_data);
        EndpointInfo {
            endpoint_id: SecretKey::generate().public(),
            data,
        }
    }

    fn lan() -> (watch::Sender<Present>, MdnsHandle) {
        let (present, handle) = watch::channel(Present::new());
        (present, MdnsHandle { present: handle })
    }

    async fn next(events: &mut mpsc::Receiver<LanEvent>) -> Option<LanEvent> {
        time::timeout(Duration::from_secs(1), events.recv())
            .await
            .ok()
            .flatten()
    }

    #[test]
    fn a_mesh_that_comes_late_and_reads_late_gets_each_member_once() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let (present, handle) = lan();
                let ours: Vec<EndpointInfo> = (0..500).map(|port| member(port, "ours")).collect();
                let other = member(9000, "other");
                let everyone: Vec<&EndpointInfo> = ours.iter().chain([&other]).collect();
                for info in everyone {
                    present.send_modify(|all| {
                        all.insert(info.endpoint_id, info.clone());
                    });
                }
                let own = SecretKey::generate().public();

                let mut events = spawn_lan_contacts(&handle, "ours".to_string(), own);
                time::sleep(Duration::from_millis(100)).await;

                let mut seen = HashSet::new();
                while let Some(event) = next(&mut events).await {
                    let LanEvent::Seen(address) = event else {
                        panic!("nothing left the LAN");
                    };
                    assert!(seen.insert(address.id), "told twice");
                }
                let expected: HashSet<EndpointId> =
                    ours.iter().map(|info| info.endpoint_id).collect();
                assert_eq!(seen, expected, "the members that the LAN told");
            },
        );
    }

    /// The actor of the lookup answers a resolve before it says that the record expired. The
    /// record must not stay on the picture of the LAN, however late both are read.
    #[test]
    fn a_resolved_record_that_expired_does_not_stay() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                for _ in 0..100 {
                    let info = member(1, "ours");
                    let (present, handle) = watch::channel(Present::new());
                    let (resolves, from_endpoint) = mpsc::channel(4);
                    let (caller, mut answered) = mpsc::channel(4);
                    let item = Item::new(info.clone(), "mdns", None);
                    let items = stream::iter([Ok(item)]).chain(stream::pending());
                    let resolve = Resolve {
                        items: Box::pin(items),
                        caller,
                    };
                    assert!(resolves.try_send(resolve).is_ok(), "room");
                    let expired = DiscoveryEvent::Expired {
                        endpoint_id: info.endpoint_id,
                    };
                    let events = stream::iter([expired]).chain(stream::pending());

                    let writer =
                        task::spawn(write_down(events, Requests(Some(from_endpoint)), present));
                    let answer = time::timeout(Duration::from_secs(1), answered.recv()).await;

                    assert!(
                        matches!(answer, Ok(Some(Ok(_)))),
                        "the caller got no answer"
                    );
                    let left = async {
                        while !handle.borrow().is_empty() {
                            yield_now().await;
                        }
                    };
                    time::timeout(Duration::from_millis(200), left)
                        .await
                        .expect("a peer that left is on the LAN");
                    writer.abort();
                }
            },
        );
    }

    #[test]
    fn a_member_whose_record_expires_is_gone() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let (present, handle) = lan();
                let info = member(1, "ours");
                let id = info.endpoint_id;
                let own = SecretKey::generate().public();
                let mut events = spawn_lan_contacts(&handle, "ours".to_string(), own);
                present.send_modify(|all| {
                    all.insert(id, info);
                });
                assert!(
                    matches!(next(&mut events).await, Some(LanEvent::Seen(_))),
                    "the member that appeared was not seen"
                );

                present.send_modify(|all| {
                    all.remove(&id);
                });

                assert_eq!(
                    next(&mut events).await,
                    Some(LanEvent::Gone(id)),
                    "the member whose record expired is not gone"
                );
            },
        );
    }

    /// The lookup stream of a resolve ends only when its caller channel closes.
    #[test]
    fn a_resolve_that_is_sent_as_the_reader_ends_closes_its_answers() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            pause();
            let (present, _handle) = watch::channel(Present::new());
            let (resolves, from_endpoint) = mpsc::channel(4);
            let place = resolves.reserve().await.expect("the channel is open");
            write_down(stream::empty(), Requests(Some(from_endpoint)), present).await;
            let (caller, mut answers) = mpsc::channel(4);
            place.send(Resolve {
                items: Box::pin(stream::empty()),
                caller,
            });

            let end = time::timeout(Duration::from_secs(5), answers.recv()).await;

            assert!(
                matches!(end, Ok(None)),
                "the channel of the late resolve was never closed"
            );
        });
    }
}
