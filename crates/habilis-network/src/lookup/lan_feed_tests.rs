//! What the LAN arm must not lose, on a real LAN. Run them 1 at a time: each floods or reads the
//! same multicast group.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use iroh::address_lookup::memory::MemoryLookup;
use iroh::address_lookup::{AddressLookup as _, EndpointData};
use iroh::endpoint::Connection;
use iroh::protocol::{AcceptError, ProtocolHandler, Router};
use iroh::{Endpoint, EndpointId, SecretKey, TransportAddr};
use iroh_gossip::{self as api, self as proto, ALPN as GOSSIP_ALPN, Event, Gossip};
use iroh_mdns_address_lookup::{DiscoveryEvent, MdnsAddressLookup};
use n0_future::{StreamExt as _, task, time};
use tokio::sync::mpsc;

use super::{LanEvent, MdnsHandle, TransportHandles, lan, mdns};
use crate::protocol::meshes::{LookupOpts, RelayChoice};

const OTHER_ALPN: &[u8] = b"habilis-network/test/no-link";

async fn lan_endpoint() -> (Endpoint, MdnsHandle) {
    let local_options = LookupOpts::new(RelayChoice::Disabled).mdns(true);
    let (endpoint, handle) = super::build_endpoint_keeping_mdns(
        &local_options,
        None,
        None,
        Vec::new(),
        TransportHandles::default(),
    )
    .await
    .expect("a LAN endpoint");
    (endpoint, handle.expect("mDNS is wired"))
}

fn contacts(
    handle: &MdnsHandle,
    topic: &proto::TopicId,
    own: &Endpoint,
) -> mpsc::Receiver<LanEvent> {
    mdns::spawn_lan_contacts(handle, lan::lan_member_tag(topic), own.id())
}

fn record(topic: &proto::TopicId, port: u16) -> EndpointData {
    EndpointData::from_iter([TransportAddr::Ip(([127, 0, 0, 1], port).into())])
        .with_user_data(lan::lan_member_tag(topic).parse().expect("the tag fits"))
}

/// A record on the LAN with the member tag of `topic`, and no endpoint behind it. It is announced
/// once, so it makes 1 sighting.
fn announce(id: EndpointId, topic: &proto::TopicId) -> MdnsAddressLookup {
    let builder = MdnsAddressLookup::builder().service_name(mdns::MDNS_SERVICE);
    let lookup = builder.build(id).expect("an announcer");
    lookup.publish(&record(topic, 4433));
    lookup
}

async fn seen(events: &mut mpsc::Receiver<LanEvent>, want: usize) -> HashSet<EndpointId> {
    let mut ids = HashSet::new();
    let read = async {
        while ids.len() < want {
            match events.recv().await {
                Some(LanEvent::Seen(address)) => {
                    ids.insert(address.id);
                }
                Some(_) => {}
                None => break,
            }
        }
    };
    let _ = time::timeout(Duration::from_secs(15), read).await;
    ids
}

/// The lookup holds 20 events for a subscriber and drops the rest, and it never sends a record
/// twice. A second lookup whose subscriber reads at once is the witness of what the LAN said.
#[test]
#[ignore = "needs a host that sends mDNS multicast: run with --ignored --test-threads=1"]
fn a_reader_that_stalls_ends_with_what_the_lan_says() {
    ::habilis_network_test_tracing::run_multi_thread(
        ::habilis_network_test_tracing::init(),
        2,
        async {
            const PEERS: usize = 30;
            let topic = proto::TopicId::from_bytes([32u8; 32]);
            let (first, handle) = lan_endpoint().await;
            let witness_builder = MdnsAddressLookup::builder().service_name(mdns::MDNS_SERVICE);
            let witness = witness_builder
                .build(SecretKey::generate().public())
                .expect("a witness");
            let mut said = witness.subscribe().await;
            // The reader task writes what it hears, and this test reads it at the end.
            let heard = Arc::new(Mutex::new(HashMap::new()));
            let writer = Arc::clone(&heard);
            let tag = lan::lan_member_tag(&topic);
            let witness_reader = task::spawn(async move {
                while let Some(event) = said.next().await {
                    if let DiscoveryEvent::Discovered { endpoint_info, .. } = event
                        && mdns::is_member_tag(endpoint_info.data.user_data(), &tag)
                    {
                        let address = endpoint_info.into_endpoint_addr();
                        writer.lock().expect("no panic").insert(address.id, address);
                    }
                }
            });
            let mut events = contacts(&handle, &topic, &first);

            let announcers: Vec<_> = (0..PEERS)
                .map(|_| announce(SecretKey::generate().public(), &topic))
                .collect();
            // 6 records of each peer, so far more events than a channel holds.
            for port in 4434..4439 {
                time::sleep(Duration::from_secs(5)).await;
                for lookup in &announcers {
                    lookup.publish(&record(&topic, port));
                }
            }
            time::sleep(Duration::from_secs(10)).await;

            let mut told = HashMap::new();
            while let Ok(Some(event)) = time::timeout(Duration::from_secs(3), events.recv()).await {
                if let LanEvent::Seen(address) = event {
                    told.insert(address.id, address);
                }
            }
            let announced = heard.lock().expect("no panic").clone();
            assert!(
                announced.len() > PEERS / 2,
                "the witness heard {}",
                announced.len()
            );
            let missed = announced
                .iter()
                .filter(|(id, address)| told.get(*id) != Some(*address));
            let behind = missed.count();
            assert_eq!(
                behind,
                0,
                "of {} peers that the LAN announced",
                announced.len()
            );
            witness_reader.abort();
            first.close().await;
        },
    );
}

#[test]
#[ignore = "needs a host that sends mDNS multicast: run with --ignored --test-threads=1"]
fn a_first_sighting_that_a_pending_resolve_takes_is_reported() {
    ::habilis_network_test_tracing::run_multi_thread(
        ::habilis_network_test_tracing::init(),
        2,
        async {
            let topic = proto::TopicId::from_bytes([33u8; 32]);
            let (first, handle) = lan_endpoint().await;
            let mut events = contacts(&handle, &topic, &first);
            let peer = SecretKey::generate().public();
            let services = first.address_lookup().expect("lookup services");
            let mut items = Box::pin(services.resolve(peer));
            let resolve = task::spawn(async move { while items.next().await.is_some() {} });
            // The resolve is at the actor of the lookup before the peer says a word.
            time::sleep(Duration::from_millis(500)).await;

            let announcer = announce(peer, &topic);

            assert!(
                seen(&mut events, 1).await.contains(&peer),
                "the pending resolve took the sighting and it was not reported"
            );
            resolve.abort();
            drop(announcer);
            first.close().await;
        },
    );
}

/// A mesh member on an endpoint: gossip on the topic, and the book that a join reads.
struct Member {
    book: MemoryLookup,
    sender: api::GossipSender,
    receiver: api::GossipReceiver,
    _router: Router,
}

async fn member(endpoint: &Endpoint, topic: proto::TopicId) -> Member {
    let gossip = Gossip::builder().spawn(endpoint.clone());
    let router_builder = Router::builder(endpoint.clone());
    let router_builder = router_builder
        .accept(GOSSIP_ALPN, gossip.clone())
        .accept(OTHER_ALPN, Ignore);
    let router = router_builder.spawn();
    let topic_handle = gossip
        .subscribe(topic, Vec::new())
        .await
        .expect("subscribe without a bootstrap");
    let (sender, receiver) = topic_handle.split();
    Member {
        book: super::address_book(endpoint),
        sender,
        receiver,
        _router: router,
    }
}

/// What the mesh does with a LAN member: it puts the address in the book and asks for a link.
async fn links(
    member: &mut Member,
    events: &mut mpsc::Receiver<LanEvent>,
    peer: EndpointId,
) -> bool {
    let link = async {
        loop {
            tokio::select! {
                Some(event) = events.recv() => {
                    if let LanEvent::Seen(address) = event {
                        let id = address.id;
                        member.book.add_endpoint_info(address);
                        member.sender.join_peers(vec![id]).await.expect("join request");
                    }
                }
                Some(Ok(event)) = member.receiver.next() => {
                    if matches!(event, Event::NeighborUp(id) if id == peer) {
                        return;
                    }
                }
            }
        }
    };
    time::timeout(Duration::from_secs(20), link).await.is_ok()
}

#[derive(Debug, Clone)]
struct Ignore;

impl ProtocolHandler for Ignore {
    async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
        connection.closed().await;
        Ok(())
    }
}

#[test]
#[ignore = "needs a host that sends mDNS multicast: run with --ignored --test-threads=1"]
fn a_peer_known_before_the_mesh_subscribes_gets_its_link() {
    ::habilis_network_test_tracing::run_multi_thread(
        ::habilis_network_test_tracing::init(),
        2,
        async {
            let topic = proto::TopicId::from_bytes([34u8; 32]);
            let (first, handle) = lan_endpoint().await;
            let (second, _second_handle) = lan_endpoint().await;
            lan::tag_as_member(&first, &topic).expect("the tag fits");
            lan::tag_as_member(&second, &topic).expect("the tag fits");
            let mut here = member(&first, topic).await;
            let _there = member(&second, topic).await;
            time::sleep(Duration::from_secs(4)).await;

            let mut events = contacts(&handle, &topic, &first);

            assert!(
                links(&mut here, &mut events, second.id()).await,
                "the peer known before the subscribe got no link"
            );
            first.close().await;
            second.close().await;
        },
    );
}

/// A dial that is not a gossip join resolves the peer: the resolve takes the sighting, and its
/// connection makes no gossip link. The LAN arm must still hear of the peer.
#[test]
#[ignore = "needs a host that sends mDNS multicast: run with --ignored --test-threads=1"]
fn a_peer_that_another_dial_resolved_gets_its_link() {
    ::habilis_network_test_tracing::run_multi_thread(
        ::habilis_network_test_tracing::init(),
        2,
        async {
            let topic = proto::TopicId::from_bytes([35u8; 32]);
            let (first, handle) = lan_endpoint().await;
            lan::tag_as_member(&first, &topic).expect("the tag fits");
            let mut here = member(&first, topic).await;
            let mut events = contacts(&handle, &topic, &first);
            let secret = SecretKey::generate();
            let peer = secret.public();
            let dialer = first.clone();
            let dial = task::spawn(async move { dialer.connect(peer, OTHER_ALPN).await });
            time::sleep(Duration::from_millis(500)).await;

            let local_options = LookupOpts::new(RelayChoice::Disabled).mdns(true);
            let (second, _second_handle) = super::build_endpoint_keeping_mdns(
                &local_options,
                Some(secret),
                None,
                Vec::new(),
                TransportHandles::default(),
            )
            .await
            .expect("a LAN endpoint");
            lan::tag_as_member(&second, &topic).expect("the tag fits");
            let _there = member(&second, topic).await;
            let connection = dial
                .await
                .expect("no panic")
                .expect("the dial resolves the peer");

            assert!(
                links(&mut here, &mut events, peer).await,
                "the peer that another dial resolved got no link"
            );
            drop(connection);
            first.close().await;
            second.close().await;
        },
    );
}

/// A node that announces under the default mDNS name of iroh is not on the LAN of the mesh.
#[test]
#[ignore = "needs a host that sends mDNS multicast: run with --ignored --test-threads=1"]
fn a_record_under_the_default_iroh_name_is_not_heard() {
    ::habilis_network_test_tracing::run_multi_thread(
        ::habilis_network_test_tracing::init(),
        2,
        async {
            let topic = proto::TopicId::from_bytes([34u8; 32]);
            let (first, handle) = lan_endpoint().await;
            let mut events = contacts(&handle, &topic, &first);
            let outsider = SecretKey::generate().public();
            let default_name = MdnsAddressLookup::builder()
                .build(outsider)
                .expect("an announcer");
            default_name.publish(&record(&topic, 4433));
            let ours = SecretKey::generate().public();
            let announcer = announce(ours, &topic);

            let found = seen(&mut events, 2).await;

            assert!(!found.contains(&outsider), "the default iroh name is heard");
            assert!(found.contains(&ours), "the control announcer is not heard");
            drop((default_name, announcer));
            first.close().await;
        },
    );
}
