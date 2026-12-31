//! A frame that a node signed reaches one member by `deliver_to`, and no other member receives it.
//!
//! Alice splits a body into 2 shards. She broadcasts shard 0, so Bob and Carol hold the first half. Bob
//! misses shard 1: Alice never sends it to the mesh. She then repairs it for Bob alone with `deliver_to`.
//! Bob completes the group and surfaces the message once. Carol holds shard 0 as a partial group, and she
//! never gets shard 1, so she never completes the group and surfaces nothing. A repair by `deliver` would
//! flood shard 1, and Carol would surface the message too.
//!
//! The engine of Bob tells his app what to ask: the lacking shard once the group stops growing, and
//! that the group is whole once it is.

#![cfg(all(feature = "host", feature = "iroh-test-utils"))]

use std::ops::RangeInclusive;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use habilis_network::embed::{
    AppClass, EventLoopState, HandlerCtx, InboundApp, NodeApp, NodeDriver, NodeEvent, NodeSink,
};
use habilis_network::ops::{deliver_to, send_app};
use habilis_network::protocol::messages::Authored;
use habilis_network::protocol::reassembly::RepairTicket;
use habilis_network::protocol::{
    AppFrameParams, AppTag, AuthorKey, LookupOpts, Message, MessageBody, MessageKind, Nickname,
    PresenceSubtype, Shard, ShardGroup, Verified,
};
use habilis_network::runtime::{Node, SetupKind, SetupParams, derive_topic_mesh_with, setup_mesh};
use tokio::sync::{Notify, oneshot};
use tokio::time::{self, Instant};

/// How long Alice may take to know the endpoint of Bob after she saw him join: the presence of a
/// member and its `PeerInfo` are two frames.
const ENDPOINT_BOUND: Duration = Duration::from_secs(45);

/// How long Bob has to complete the group after the repair.
const REPAIR_BOUND: Duration = Duration::from_secs(20);

/// How long the test waits after Bob completes the group, for a copy that a flood would deliver late.
const FLOOD_WAIT: Duration = Duration::from_secs(5);

const GROUP: &str = "550e8400-e29b-41d4-a716-446655440000";

enum Request {
    Key(oneshot::Sender<AuthorKey>),
    /// Broadcast shard 0.
    Flood(oneshot::Sender<()>),
    /// Repair shard 1 for the member with this key alone, and say how `deliver_to` ended. It
    /// fails while the node knows no endpoint of the member: the presence of a member can come
    /// before its `PeerInfo`, so the test asks again.
    Repair(AuthorKey, oneshot::Sender<Result<(), String>>),
    /// How many partial groups the member holds: a group that waits for a shard.
    PartialGroups(oneshot::Sender<usize>),
}

/// Records the body of each message that the engine surfaces to the app, after the reassembly.
struct Recorder {
    // The node's loop writes it, and the test reads it.
    received: Arc<Mutex<Vec<String>>>,
    // The node's loop writes it, and the test reads it.
    asks: Arc<Mutex<Vec<Ask>>>,
}

/// What an ask says: the held and total shards, and the missing ranges.
type Ask = (u32, u32, Vec<RangeInclusive<u32>>);

#[habilis_network::async_trait]
impl NodeApp for Recorder {
    fn classify(&self, _message: &Authored) -> AppClass {
        AppClass::BEAT.union(AppClass::VALID)
    }

    async fn on_app_frame(
        &mut self,
        frame: InboundApp<'_>,
        _state: &mut EventLoopState,
        _ctx: &HandlerCtx<'_>,
    ) -> bool {
        self.received
            .lock()
            .expect("no poison")
            .push(frame.message.body.to_string());
        false
    }

    async fn on_shard_asks(
        &mut self,
        asks: Vec<RepairTicket>,
        _state: &mut EventLoopState,
        _ctx: &HandlerCtx<'_>,
    ) {
        let told = asks
            .into_iter()
            .map(|ask| (ask.held, ask.total, ask.missing));
        self.asks.lock().expect("no poison").extend(told);
    }
}

fn shard_frame(context: &HandlerCtx<'_>, index: u32, text: &str) -> Verified {
    let group = ShardGroup::parse_uuid(GROUP).expect("a valid group");
    Message::new_app(
        context.mesh,
        context.author,
        AppFrameParams::new(
            AppTag::try_new("app_msg").expect("a valid app tag"),
            None,
            None,
            MessageBody::from(text),
        ),
    )
    .shard(Some(Shard::new(group, 2).index(index)))
    .sign(context.identity)
}

#[habilis_network::async_trait]
impl NodeDriver for Recorder {
    type Session = Request;
    type Http = ();
    type Ipc = serde_json::Value;

    async fn handle_session(
        &mut self,
        request: Self::Session,
        state: &mut EventLoopState,
        context: &HandlerCtx<'_>,
    ) -> bool {
        match request {
            Request::Key(response) => {
                let _ = response.send(state.identity().author_key());
                false
            }
            Request::Flood(done) => {
                let _flood = send_app(state, context, shard_frame(context, 0, "first half, "))
                    .await
                    .expect("shard 0 is broadcast");
                let _ = done.send(());
                true
            }
            Request::Repair(requester, done) => {
                let second = shard_frame(context, 1, "second half");
                // The verdict of the repair is Bob's surfacing, which the test reads.
                let sent = deliver_to(&requester, &second, state).await;
                let _ = done.send(sent.map(|_| ()).map_err(|error| format!("{error:?}")));
                true
            }
            Request::PartialGroups(response) => {
                let _ = response.send(state.reassembly_mut().size().0);
                false
            }
        }
    }
}

/// Records every `joined` presence the engine surfaces.
#[derive(Default)]
struct Joined {
    peers: Mutex<Vec<Nickname>>,
    changed: Notify,
}

impl NodeSink for Joined {
    fn emit(&self, event: NodeEvent) {
        if let NodeEvent::Presence { message, .. } = event
            && let MessageKind::Presence {
                subtype: PresenceSubtype::Joined,
            } = message.kind
        {
            self.peers
                .lock()
                .expect("no poison")
                .push(message.author.clone());
            self.changed.notify_waiters();
        }
    }
}

impl Joined {
    async fn wait_for(&self, nick: &Nickname, deadline: Duration) -> bool {
        let seen = || self.peers.lock().expect("no poison").contains(nick);
        let wait = async {
            loop {
                let changed = self.changed.notified();
                if seen() {
                    return;
                }
                changed.await;
            }
        };
        time::timeout(deadline, wait).await.is_ok() || seen()
    }
}

fn nick(name: &str) -> Nickname {
    Nickname::try_new(name).expect("valid nickname")
}

/// A member, the sink that it emits into, and the bodies that it surfaced.
struct Member {
    node: Node<Recorder>,
    // The node emits into the sink, and the test reads it.
    saw: Arc<Joined>,
    // The node's app writes the bodies, and the test reads them.
    received: Arc<Mutex<Vec<String>>>,
    // The node's app writes the asks, and the test reads them.
    asks: Arc<Mutex<Vec<Ask>>>,
}

impl Member {
    async fn spawn(topic: &str, name: &str) -> Self {
        // Shared with the node that emits into it, and read by the test.
        let saw = Arc::new(Joined::default());
        // Shared with the app of the node, and read by the test.
        let received = Arc::new(Mutex::new(Vec::new()));
        let mesh =
            derive_topic_mesh_with(topic, LookupOpts::loopback()).expect("derive a loopback mesh");
        let config = setup_mesh(
            SetupKind::Topic {
                mesh,
                topic_string: topic.to_owned(),
            },
            SetupParams::new(nick(name), Arc::clone(&saw)).max_connections(16),
        )
        .await
        .expect("setup_mesh on a loopback mesh must not touch the network");
        // Shared with the app of the node, and read by the test.
        let asks = Arc::new(Mutex::new(Vec::new()));
        let app = Recorder {
            received: Arc::clone(&received),
            asks: Arc::clone(&asks),
        };
        Self {
            node: Node::spawn(config, app, None),
            saw,
            received,
            asks,
        }
    }

    async fn key(&self) -> AuthorKey {
        let (tx, rx) = oneshot::channel();
        self.node
            .send(Request::Key(tx))
            .await
            .expect("the key request reaches the loop");
        rx.await.expect("the loop answers")
    }

    async fn partial_groups(&self) -> usize {
        let (tx, rx) = oneshot::channel();
        self.node
            .send(Request::PartialGroups(tx))
            .await
            .expect("the request reaches the loop");
        rx.await.expect("the loop answers")
    }

    fn surfaced(&self) -> Vec<String> {
        self.received.lock().expect("no poison").clone()
    }
}

/// The count of surfaced messages once it is at least `want`, or when the bound runs out.
async fn surfaced_within(member: &Member, want: usize, bound: Duration) -> usize {
    let started = Instant::now();
    loop {
        let count = member.surfaced().len();
        if count >= want || started.elapsed() > bound {
            return count;
        }
        time::sleep(Duration::from_millis(100)).await;
    }
}

/// Whether `member` was told to send `ask` within the bound.
async fn asked_within(member: &Member, ask: &Ask, bound: Duration) -> bool {
    let started = Instant::now();
    loop {
        let told = member.asks.lock().expect("no poison").contains(ask);
        if told || started.elapsed() > bound {
            return told;
        }
        time::sleep(Duration::from_millis(100)).await;
    }
}

/// The partial groups of a member once it holds `want`, or when the bound runs out.
async fn partial_groups_within(member: &Member, want: usize, bound: Duration) -> usize {
    let started = Instant::now();
    loop {
        let count = member.partial_groups().await;
        if count >= want || started.elapsed() > bound {
            return count;
        }
        time::sleep(Duration::from_millis(100)).await;
    }
}

/// Ask `alice` to repair shard 1 for `requester` until `deliver_to` succeeds, or `bound` passes.
/// Returns the last error when it does not.
async fn repaired_within(
    alice: &Member,
    requester: &AuthorKey,
    bound: Duration,
) -> Result<(), String> {
    let started = Instant::now();
    loop {
        let (tx, rx) = oneshot::channel();
        alice
            .node
            .send(Request::Repair(*requester, tx))
            .await
            .expect("the repair reaches the loop");
        let outcome = rx.await.expect("the loop answers");
        if outcome.is_ok() || started.elapsed() >= bound {
            return outcome;
        }
        time::sleep(Duration::from_millis(250)).await;
    }
}

#[test]
fn a_repaired_shard_reaches_the_requester_alone() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(guard, 4, async {
        let nonce: u64 = rand::random();
        let topic = format!("deliver-to-{nonce}");

        let alice = Member::spawn(&topic, "alice").await;
        let bob = Member::spawn(&topic, "bob").await;
        let carol = Member::spawn(&topic, "carol").await;
        for (member, name) in [(&bob, "bob"), (&carol, "carol")] {
            assert!(
                member
                    .saw
                    .wait_for(&nick("alice"), Duration::from_secs(45))
                    .await,
                "{name} never saw alice join"
            );
        }
        assert!(
            alice
                .saw
                .wait_for(&nick("bob"), Duration::from_secs(45))
                .await,
            "alice never saw bob join"
        );

        let (flood_tx, flood_rx) = oneshot::channel();
        alice
            .node
            .send(Request::Flood(flood_tx))
            .await
            .expect("the flood reaches the loop");
        flood_rx.await.expect("alice broadcasts shard 0");
        let requester = bob.key().await;
        assert!(
            asked_within(&bob, &(1, 2, vec![RangeInclusive::new(1, 1)]), REPAIR_BOUND).await,
            "bob was never told to ask for shard 1"
        );
        assert!(
            repaired_within(&alice, &requester, ENDPOINT_BOUND)
                .await
                .is_ok(),
            "alice never repaired shard 1 for bob: she knew no endpoint of bob within the bound"
        );

        let at_carol = partial_groups_within(&carol, 1, REPAIR_BOUND).await;
        assert_eq!(
            at_carol, 1,
            "carol holds shard 0 as a partial group within the bound, and a flooded shard 1 would have completed it"
        );
        let at_bob = surfaced_within(&bob, 1, REPAIR_BOUND).await;
        assert_eq!(
            at_bob, 1,
            "bob surfaces the repaired message within the bound"
        );
        assert!(
            asked_within(&bob, &(2, 2, Vec::new()), REPAIR_BOUND).await,
            "bob was never told to say that he holds the whole group"
        );
        time::sleep(FLOOD_WAIT).await;

        assert_eq!(
            bob.surfaced(),
            ["first half, second half"],
            "bob surfaces the whole body once, and a late copy adds none"
        );
        assert!(
            carol.surfaced().is_empty(),
            "carol never gets shard 1, so she surfaces nothing: {:?}",
            carol.surfaced()
        );
        assert_eq!(
            carol.partial_groups().await,
            1,
            "carol still holds shard 0 and waits for shard 1"
        );

        alice.node.leave().await.expect("alice leaves");
        bob.node.leave().await.expect("bob leaves");
        carol.node.leave().await.expect("carol leaves");
    });
}
