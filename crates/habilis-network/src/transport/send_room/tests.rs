use std::sync::mpsc as std_mpsc;
use std::time::Duration;
use std::{iter, thread};

use bytes::Bytes;
use iroh::SecretKey;
use iroh::address_lookup::memory::MemoryLookup;
use iroh::endpoint::presets;
use iroh::protocol::Router;
use iroh_gossip::{
    ALPN, Event, Gossip, GossipReceiver, GossipSender, SendRoom as TopicSendRoom, TopicId,
};
use n0_future::future::poll_once;
use tokio::runtime::{Builder as RuntimeBuilder, Runtime};
use tokio::sync::{mpsc, oneshot};
use tokio::time::{sleep, timeout};

use super::{People, SendRoom, SendRoomWatch, StalledPeer, judge};
use crate::beacon::{DoorPlan, RendezvousParams, claim};
use crate::lookup::{self, TransportOpts};
use crate::member_role::MemberRole;
use crate::protocol::identity::Identity;
use crate::protocol::meshes::LookupOpts;
use crate::protocol::messages::{MessageBody, WireFrame};
use crate::protocol::{AppTag, BuildMsgParams, MeshId, Nickname, build_msg_bytes};
use crate::transport::{BeaconBegun, MeshSender, PayloadPath, SendError};

const WAIT: Duration = Duration::from_secs(20);

fn person(nickname: &str) -> StalledPeer {
    StalledPeer {
        key: Identity::generate().author_key(),
        nickname: Nickname::try_new(nickname).expect("a valid nickname"),
    }
}

/// A frame of the engine's own traffic, as presence. The gossip drops a body that it has seen,
/// so the bytes are random.
fn plumbing(bytes: usize) -> WireFrame {
    let content: Vec<u8> = iter::repeat_with(rand::random).take(bytes).collect();
    WireFrame::fixture_raw(Bytes::from(content))
}

/// A frame that writes to the mesh, as an app broadcast or a State slice.
fn write() -> WireFrame {
    let body: String = iter::repeat_with(rand::random)
        .take(3)
        .map(|word: u32| word.to_string())
        .collect();
    let (mesh, author) = (
        MeshId::from("test"),
        Nickname::try_new("alice").expect("a valid nickname"),
    );
    let params = BuildMsgParams::new(
        AppTag::try_new("app_msg").expect("a valid app tag"),
        &mesh,
        &author,
        MessageBody::from(body.as_str()),
    );
    let (frame, _) = build_msg_bytes(params, &Identity::generate()).expect("a small frame");
    frame
}

struct Node {
    endpoint: iroh::Endpoint,
    gossip: Gossip,
    router: Router,
    book: MemoryLookup,
}

async fn node() -> Node {
    let book = MemoryLookup::new();
    let endpoint: iroh::Endpoint = iroh::Endpoint::builder(presets::Minimal)
        .bind()
        .await
        .expect("bind a local endpoint");
    endpoint
        .address_lookup()
        .expect("open endpoint")
        .add(book.clone());
    let gossip = Gossip::builder().spawn(endpoint.clone());
    let router: Router = Router::builder(endpoint.clone())
        .accept(ALPN, gossip.clone())
        .spawn();
    Node {
        endpoint,
        gossip,
        router,
        book,
    }
}

async fn alone(node: &Node, topic: u8) -> (GossipSender, GossipReceiver) {
    let topic = node
        .gossip
        .subscribe(TopicId::from_bytes([topic; 32]), vec![])
        .await
        .expect("subscribe");
    topic.split()
}

/// A member on its own runtime and thread, which stops while the test holds it.
struct Peer {
    address: iroh::EndpointAddr,
    hold: std_mpsc::Sender<Hold>,
}

/// A request to stop: the peer says that it did, and waits for the release.
struct Hold {
    stopped: std_mpsc::Sender<()>,
    release: std_mpsc::Receiver<()>,
}

async fn peer(topic: u8) -> Peer {
    peer_with(topic, None).await
}

/// [`peer`], which also links to the beacon at the given address, and says when it did.
async fn peer_with(topic: u8, beacon: Option<(iroh::EndpointAddr, oneshot::Sender<()>)>) -> Peer {
    let (hold, requests): (std_mpsc::Sender<Hold>, _) = std_mpsc::channel();
    let (ready, started) = oneshot::channel();
    thread::spawn(move || {
        let runtime: Runtime = RuntimeBuilder::new_current_thread()
            .enable_all()
            .build()
            .expect("a runtime");
        runtime.block_on(async move {
            use n0_future::StreamExt as _;

            let node = node().await;
            let (sender, mut receiver) = alone(&node, topic).await;
            let mut beacon_up = None;
            if let Some((address, up)) = beacon {
                let id = address.id;
                node.book.add_endpoint_info(address);
                sender.join_peers(vec![id]).await.expect("join");
                beacon_up = Some((id, up));
            }
            drop(ready.send(node.endpoint.addr()));
            loop {
                match requests.try_recv() {
                    Ok(asked) => {
                        asked.stopped.send(()).expect("the test waits");
                        // Blocks the whole runtime, its endpoint too.
                        let _released = asked.release.recv();
                    }
                    Err(std_mpsc::TryRecvError::Empty) => {}
                    Err(std_mpsc::TryRecvError::Disconnected) => break,
                }
                if let Ok(Some(Ok(Event::NeighborUp(id)))) =
                    timeout(Duration::from_millis(5), receiver.next()).await
                    && let Some((_, up)) = beacon_up.take_if(|(wanted, _)| *wanted == id)
                {
                    up.send(()).expect("the test waits");
                }
            }
            node.router.shutdown().await.expect("shutdown");
        });
    });
    Peer {
        address: started.await.expect("the peer started"),
        hold,
    }
}

impl Peer {
    /// Stops the peer until the returned handle drops.
    fn hold(&self) -> std_mpsc::Sender<()> {
        let (release, released) = std_mpsc::channel();
        let (stopped, stop) = std_mpsc::channel();
        let hold = Hold {
            stopped,
            release: released,
        };
        self.hold.send(hold).expect("the peer runs");
        stop.recv_timeout(WAIT).expect("the peer stopped");
        release
    }
}

/// A sender on `topic` of `node` with `peer` as its neighbor.
async fn linked(node: &Node, peer: &Peer, topic: u8) -> (MeshSender, GossipReceiver) {
    node.book.add_endpoint_info(peer.address.clone());
    let topic = TopicId::from_bytes([topic; 32]);
    let joined = node.gossip.subscribe_and_join(topic, vec![peer.address.id]);
    let (sender, receiver) = timeout(WAIT, joined)
        .await
        .expect("joined in time")
        .expect("joined")
        .split();
    (MeshSender::new(sender), receiver)
}

/// Waits for the gossip link to `peer`.
async fn linked_to(receiver: &mut GossipReceiver, peer: iroh::EndpointId) {
    use n0_future::StreamExt as _;

    let up = async {
        loop {
            if let Some(Ok(Event::NeighborUp(id))) = receiver.next().await
                && id == peer
            {
                break;
            }
        }
    };
    timeout(WAIT, up).await.expect("a link in time");
}

/// Waits until the room is as `wanted` says.
async fn until(watch: &mut SendRoomWatch, wanted: impl Fn(&SendRoom) -> bool) -> SendRoom {
    let wait = async {
        loop {
            let room = watch.current();
            if wanted(&room) {
                return room;
            }
            watch.changed().await.expect("an open mesh");
        }
    };
    timeout(WAIT, wait).await.expect("the room in time")
}

/// Broadcasts until the node has no room.
async fn fill(sender: &MeshSender, watch: &mut SendRoomWatch) {
    for _ in 0..2000 {
        sender.broadcast(plumbing(3000)).await.expect("broadcast");
        // Longer than the node takes to take a broadcast in.
        let room = until(watch, |room| room.has_room);
        if timeout(Duration::from_millis(500), room).await.is_err() {
            return;
        }
    }
    panic!("the node always had room");
}

fn traced(test: impl Future<Output = ()>) {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), test);
}

#[test]
fn a_held_peer_gives_no_room_and_room_again_when_it_reads() {
    traced(async {
        let node = node().await;
        let peer = peer(1).await;
        let (sender, _receiver) = linked(&node, &peer, 1).await;
        let mut watch = sender.send_room();
        until(&mut watch, |room| room.has_room).await;
        let release = peer.hold();
        fill(&sender, &mut watch).await;
        drop(release);
        until(&mut watch, |room| room.has_room).await;
        node.router.shutdown().await.expect("shutdown");
    });
}

#[test]
fn the_watch_follows_a_resubscribe() {
    traced(async {
        let node = node().await;
        let peer = peer(2).await;
        let (mut sender, _receiver) = linked(&node, &peer, 2).await;
        let mut watch = sender.send_room();
        let release = peer.hold();
        fill(&sender, &mut watch).await;

        let (fresh, _fresh_receiver) = alone(&node, 3).await;
        sender.replace_gossip(fresh);
        until(&mut watch, |room| room.has_room).await;
        sender.broadcast(plumbing(10)).await.expect("broadcast");
        assert!(
            !watch.current().has_room,
            "of the new topic, not yet taken in"
        );
        until(&mut watch, |room| room.has_room).await;

        sender.close_room();
        let closed = timeout(WAIT, async {
            while watch.changed().await.is_ok() {
                watch.current();
            }
        });
        closed.await.expect("closed in time");
        assert!(!watch.current().has_room, "a closed mesh");
        drop(release);
        node.router.shutdown().await.expect("shutdown");
    });
}

/// The count of the node has State and presence too, so the app keeps none of its own.
#[test]
fn a_room_from_before_a_broadcast_of_any_clone_is_no_room() {
    traced(async {
        let node = node().await;
        let (gossip, _receiver) = alone(&node, 4).await;
        let sender = MeshSender::new(gossip);
        let mut watch = sender.send_room();
        assert!(watch.current().has_room, "nothing was broadcast");
        for frame in [write(), plumbing(10)] {
            let effect = frame.effect();
            sender.clone().broadcast(frame).await.expect("broadcast");
            // The gossip actor runs on this thread, so it did not take the frame in yet.
            assert!(!watch.current().has_room, "{effect:?}");
            until(&mut watch, |room| room.has_room).await;
        }
        node.router.shutdown().await.expect("shutdown");
    });
}

/// A write that an observer is refused is handed to nobody.
#[test]
fn a_refused_write_of_an_observer_leaves_the_room() {
    traced(async {
        let node = node().await;
        let (gossip, _receiver) = alone(&node, 5).await;
        let sender = MeshSender::new(gossip).acting_as(MemberRole::Observer);
        let mut watch = sender.send_room();
        let refused = sender.broadcast(write()).await;
        assert!(matches!(refused, Err(SendError::Observer)), "{refused:?}");
        assert!(watch.current().has_room, "nothing was handed in");
        sender.broadcast(plumbing(10)).await.expect("broadcast");
        assert!(!watch.current().has_room, "its presence counts");
        until(&mut watch, |room| room.has_room).await;
        node.router.shutdown().await.expect("shutdown");
    });
}

/// An endpoint with no member, as the rendezvous, is no person.
#[test]
fn a_stalled_member_has_its_name_and_an_unknown_endpoint_is_not_listed() {
    let endpoint = |seed| SecretKey::from_bytes(&[seed; 32]).public();
    let (known, unknown) = (endpoint(1), endpoint(2));
    let bob = person("bob");
    let people = People::from([(known, bob.clone())]);
    let mut topic = TopicSendRoom::default();
    topic.stalled = vec![unknown, known];
    let stalled = judge(&topic, 0, &people).stalled;
    assert_eq!(stalled, [bob], "the known one alone");
}

/// The whole way, with a peer that takes nothing for the 10 s of the gossip.
#[test]
fn a_peer_that_takes_nothing_is_listed_by_name_and_the_node_has_room() {
    traced(async {
        let node = node().await;
        let peer = peer(6).await;
        let (sender, _receiver) = linked(&node, &peer, 6).await;
        let bob = person("bob");
        sender.name_people(People::from([(peer.address.id, bob.clone())]));
        let mut watch = sender.send_room();
        let release = peer.hold();
        fill(&sender, &mut watch).await;
        let room = until(&mut watch, |room| !room.stalled.is_empty()).await;
        assert_eq!(room.stalled, [bob], "by its name");
        assert!(room.has_room, "a stalled member does not count");
        drop(release);
        node.router.shutdown().await.expect("shutdown");
    });
}

/// A second subscription of a live topic counts from where the topic is, not from 0.
#[test]
fn a_sender_of_a_live_topic_starts_from_its_count() {
    traced(async {
        let node = node().await;
        let (first, _first_events) = alone(&node, 7).await;
        let first = MeshSender::new(first);
        let mut of_first = first.send_room();
        for _ in 0..3 {
            first.broadcast(plumbing(10)).await.expect("broadcast");
        }
        until(&mut of_first, |room| room.has_room).await;

        let (second, _second_events) = alone(&node, 7).await;
        let second = MeshSender::new(second);
        let mut of_second = second.send_room();
        assert!(of_second.current().has_room, "the count before it");
        second.broadcast(plumbing(10)).await.expect("broadcast");
        assert!(!of_second.current().has_room, "not yet taken in");
        until(&mut of_second, |room| room.has_room).await;
        node.router.shutdown().await.expect("shutdown");
    });
}

/// A broadcast that fails, or that its caller gives up before the gossip has it, is not
/// waited for.
#[test]
fn a_broadcast_that_did_not_get_to_the_gossip_is_not_counted() {
    traced(async {
        let node = node().await;
        let (gossip, _receiver) = alone(&node, 8).await;
        let sender = MeshSender::new(gossip);
        let mut watch = sender.send_room();
        let too_large = sender.broadcast(plumbing(10_000)).await;
        assert!(too_large.is_err(), "{too_large:?}");
        assert!(watch.current().has_room, "a failed broadcast");

        // The gossip actor runs on this thread, so its channel fills up.
        let mut given_up = false;
        for _ in 0..10_000 {
            let mut broadcast = Box::pin(sender.broadcast(plumbing(10)));
            let Some(sent) = poll_once(&mut broadcast).await else {
                given_up = true;
                break;
            };
            sent.expect("broadcast");
        }
        assert!(given_up, "the channel never filled");
        until(&mut watch, |room| room.has_room).await;
        node.router.shutdown().await.expect("shutdown");
    });
}

/// Between the end of a subscription and the next one there is no room, and the watch goes on.
#[test]
fn a_topic_that_is_down_gives_no_room_and_keeps_the_watch() {
    traced(async {
        let node = node().await;
        let (gossip, _receiver) = alone(&node, 9).await;
        let mut sender = MeshSender::new(gossip);
        let mut watch = sender.send_room();
        assert!(watch.current().has_room, "a live topic");
        sender.topic_down();
        assert!(!watch.current().has_room, "no topic");
        let waits = timeout(Duration::from_millis(200), watch.changed()).await;
        assert!(waits.is_err(), "{waits:?}");

        let (fresh, _fresh_receiver) = alone(&node, 10).await;
        sender.replace_gossip(fresh);
        until(&mut watch, |room| room.has_room).await;

        drop(sender);
        let gone = timeout(WAIT, async {
            while watch.changed().await.is_ok() {
                watch.current();
            }
        });
        gone.await.expect("an error once the sender is gone");
        assert!(!watch.current().has_room, "no sender");
        node.router.shutdown().await.expect("shutdown");
    });
}

/// The host and a slow joiner, both linked to the beacon of the topic: the joiner stays eager at
/// the host, so the host has no room while the joiner takes nothing. A beacon that got bodies was
/// a second source for the joiner, which pruned one of the two, by which copy came first.
#[test]
fn a_slow_joiner_gives_no_room_beside_the_beacon() {
    traced(async {
        // With bodies at the beacon the joiner pruned the host in 1 round of 5 or more: 20 rounds
        // miss that fault in about 1 run of 100.
        for topic in 20..40 {
            slow_joiner_round(topic).await;
        }
    });
}

async fn slow_joiner_round(topic: u8) {
    let secret = SecretKey::generate();
    let params = RendezvousParams {
        doors: DoorPlan::none(),
        topic_id: TopicId::from_bytes([topic; 32]),
        id: secret.public(),
        secret,
        bind_ports: vec![0],
        lookups: LookupOpts::loopback(),
        bind_options: TransportOpts::default(),
        relay_transport: PayloadPath::DirectOnly,
        bootstrap_relay: None,
        rung_tx: mpsc::unbounded_channel().0,
        beacon_begun: BeaconBegun::default(),
    };
    let node = node().await;
    let book = lookup::address_book(&node.endpoint);
    let mut beacon = None;
    assert!(
        claim::claim(&params, &node.endpoint, &book, &mut beacon).await,
        "the beacon binds"
    );
    let beacon = beacon.expect("the beacon");

    node.book.add_endpoint_info(beacon.endpoint.addr());
    let (sender, mut receiver) = alone(&node, topic).await;
    let sender = MeshSender::new(sender);
    sender.join_peers(vec![params.id]).await.expect("join");
    linked_to(&mut receiver, params.id).await;

    // The joiner knows the beacon alone, as a real one does, while the host sends.
    let (up, peer_at_beacon) = oneshot::channel();
    let joining = peer_with(topic, Some((beacon.endpoint.addr(), up)));
    tokio::pin!(joining);
    let peer = loop {
        tokio::select! {
            peer = &mut joining => break peer,
            () = sleep(Duration::from_millis(5)) => {
                sender.broadcast(plumbing(3000)).await.expect("broadcast");
            }
        }
    };
    linked_to(&mut receiver, peer.address.id).await;
    timeout(WAIT, peer_at_beacon)
        .await
        .expect("in time")
        .expect("the joiner links to the beacon");
    // A node prunes one of two sources of a frame: give the joiner frames to do it with.
    for _ in 0..20 {
        sender.broadcast(plumbing(3000)).await.expect("broadcast");
        sleep(Duration::from_millis(20)).await;
    }

    let mut watch = sender.send_room();
    until(&mut watch, |room| room.has_room).await;
    let release = peer.hold();
    fill(&sender, &mut watch).await;
    drop(release);
    until(&mut watch, |room| room.has_room).await;
    beacon.shed_and_wait().await;
    node.router.shutdown().await.expect("shutdown");
}
