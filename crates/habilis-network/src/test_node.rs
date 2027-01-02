//! A node with a real [`EventLoopState`] and no network, for the tests of an app.
//!
//! Each directed frame of the node goes to the test as a [`Sent`]. The test decides whether the frame
//! reaches another node, and which [`SendVerdict`] its sender hears. A frame that comes in takes the
//! receive path of a unicast frame: signature, repeat filter, roster, seal and app.
//!
//! A broadcast of a [`TestNode`] reaches nobody: its gossip topic has no peer.

use std::fmt;
use std::net::SocketAddr;
use std::sync::Arc;

use bytes::Bytes;
use iroh::address_lookup::memory;
use iroh::endpoint::presets;
use iroh::{Endpoint, EndpointAddr, EndpointId, SecretKey};
use iroh_gossip::{Gossip, TopicId};
use tokio::sync::{mpsc, oneshot};

use crate::daemon::handler_ctx::HandlerCtx;
use crate::daemon::state::{
    EventLoopState, FrameOverheads, MeshChunks, MeshSecrets, RunKeys, StateInit,
};
use crate::gossip;
use crate::gossip::app::NodeApp;
use crate::gossip::event::NodeSink;
use crate::lifecycle::{self, PathSign};
use crate::protocol::identity::Identity;
use crate::protocol::messages::{Message, MessageBody};
use crate::protocol::{AuthorKey, MeshId, Nickname};
use crate::transport::{self, MeshSender, SendVerdict, proven_endpoints};
use crate::util::clock::Instant;
use crate::util::tuning;

/// Who sent a [`Sent`] frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum SentKind {
    /// A directed send of the app. Its sender holds a handle and hears the verdict.
    App,
    /// A frame that the engine sends by itself: an answer, a digest, a backfill, a farewell.
    Courtesy,
}

/// A directed frame that a [`TestNode`] sent.
#[derive(Debug)]
#[non_exhaustive]
pub struct Sent {
    /// Who sent the frame.
    pub kind: SentKind,
    /// The endpoint that the frame is for.
    pub to: EndpointId,
    /// The frame, as it goes on the wire.
    pub bytes: Bytes,
    /// Answers the send. A verdict that is dropped closes the handle of the sender, as a send task
    /// that ended with no outcome does.
    ///
    /// The sender of a courtesy frame (an answer of the engine, a farewell) waits for no verdict,
    /// so a send of its verdict returns an error.
    pub verdict: oneshot::Sender<SendVerdict>,
}

pub(crate) type WireSink = mpsc::UnboundedSender<Sent>;

pub(crate) fn hand_over(
    wire: &WireSink,
    kind: SentKind,
    to: EndpointId,
    bytes: Bytes,
) -> oneshot::Receiver<SendVerdict> {
    let (verdict, outcome) = oneshot::channel();
    let sent = Sent {
        kind,
        to,
        bytes,
        verdict,
    };
    if let Err(lost) = wire.send(sent) {
        tracing::debug!(target: "habilis_network::gossip", to = %lost.0.to, "the test node is gone");
    }
    outcome
}

/// The handles that a node needs and that no directed frame goes through: 1 local endpoint and 1
/// gossip topic with no peer. The nodes of a test share it.
#[derive(Debug, Clone)]
pub struct TestIo {
    endpoint: Endpoint,
    sender: MeshSender,
    _gossip: Gossip,
}

impl TestIo {
    /// Bind the endpoint and open the topic. The runtime that runs this must live as long as the
    /// nodes.
    ///
    /// # Panics
    /// The endpoint does not bind, or the topic does not open.
    pub async fn bind() -> Self {
        let endpoint = Endpoint::builder(presets::Minimal).bind().await;
        let endpoint = endpoint.expect("a local endpoint binds");
        let gossip = Gossip::builder().spawn(endpoint.clone());
        let topic = gossip
            .subscribe(TopicId::from_bytes([6u8; 32]), Vec::new())
            .await
            .expect("a new topic opens");
        let (sender, _receiver) = topic.split();
        Self {
            endpoint,
            sender: MeshSender::new(sender),
            _gossip: gossip,
        }
    }

    /// Close the endpoint. An endpoint that is only dropped logs an error.
    pub async fn close(&self) {
        self.endpoint.close().await;
    }
}

/// 1 member of a mesh that the test carries the frames of.
///
/// # Examples
///
/// ```no_run
/// use habilis_network::embed::SilentSink;
/// use habilis_network::protocol::{MeshId, Nickname};
/// use habilis_network::test_node::{TestIo, TestNode};
///
/// # async fn demo() {
/// let io = TestIo::bind().await;
/// let mesh = MeshId::from("test");
/// let node = TestNode::new(&io, mesh, Nickname::from("alice"), SilentSink);
/// assert_eq!(node.hello().len(), 2);
/// # }
/// ```
pub struct TestNode {
    state: EventLoopState,
    wire: mpsc::UnboundedReceiver<Sent>,
    io: TestIo,
    mesh: MeshId,
    nickname: Nickname,
    // shared with the state, which signs with the same key
    identity: Arc<Identity>,
    endpoint_key: SecretKey,
    sink: Box<dyn NodeSink>,
}

impl fmt::Debug for TestNode {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut debug = formatter.debug_struct("TestNode");
        debug.field("nickname", &self.nickname);
        debug.field("mesh", &self.mesh);
        debug.finish_non_exhaustive()
    }
}

impl TestNode {
    /// A node of `mesh` with a fresh identity and an empty roster. `sink` gets its events.
    ///
    /// # Panics
    /// The chunk store in memory does not open.
    #[must_use]
    pub fn new(
        io: &TestIo,
        mesh: MeshId,
        nickname: Nickname,
        sink: impl NodeSink + 'static,
    ) -> Self {
        // shared with the state, which signs with the same key
        let identity = Arc::new(Identity::generate());
        let mut state = EventLoopState::new(
            StateInit {
                #[cfg(feature = "host")]
                state_file: None,
                chunks: MeshChunks::open(None).expect("a store in memory reads no disk"),
                overheads: FrameOverheads::of(&mesh, &nickname),
                keys: RunKeys {
                    member_new: false,
                    session: Arc::clone(&identity),
                    member: Some(Arc::clone(&identity)),
                    run: 1,
                    key_lock: None,
                    keys_state: None,
                },
                secrets: MeshSecrets::default(),
                webrtc_admission: transport::SignalAdmission::new(tuning::MAX_CONNECTIONS),
                address_book: memory::MemoryLookup::new(),
                webrtc_ice: transport::IceProfile::default(),
            },
            Instant::now(),
        );
        let (wire_sink, wire) = mpsc::unbounded_channel();
        state.test_wire = Some(wire_sink);
        let endpoint_key = SecretKey::from_bytes(identity.author_key().as_bytes());
        Self {
            state,
            wire,
            io: io.clone(),
            mesh,
            nickname,
            identity,
            endpoint_key,
            sink: Box::new(sink),
        }
    }

    /// The author key of the node, the address of a directed frame for it.
    #[must_use]
    pub fn key(&self) -> AuthorKey {
        self.identity.author_key()
    }

    /// The endpoint that the frames of the node come from.
    #[must_use]
    pub fn endpoint_id(&self) -> EndpointId {
        self.endpoint_key.public()
    }

    /// The next directed frame that the node sent, or `None` when there is none now.
    pub fn take_sent(&mut self) -> Option<Sent> {
        self.wire.try_recv().ok()
    }

    /// The frames by which another node learns this one: its arrival and its address.
    ///
    /// # Panics
    /// A fresh frame does not serialize.
    #[must_use]
    pub fn hello(&self) -> [Bytes; 2] {
        let address = EndpointAddr::new(self.endpoint_id())
            .with_ip_addr(SocketAddr::from(([127, 0, 0, 1], 9)));
        let proof = proven_endpoints::sign(&self.endpoint_key, &self.mesh, &self.key());
        let seal = self.identity.seal_public();
        let body = gossip::peer_info_json(&address, proof, false, &seal, self.state.role);
        let joined = self
            .state
            .own_joined(&self.mesh, &self.nickname)
            .serialize();
        let joined = joined
            .expect("a presence frame is under the cap")
            .into_bytes();
        let card = MessageBody::from(body.to_string().as_str());
        let info = Message::new_peer_info(&self.mesh, &self.nickname, card);
        [joined, self.signed(info)]
    }

    /// The keepalive frame of this node.
    ///
    /// # Panics
    /// A fresh frame does not serialize.
    #[must_use]
    pub fn alive(&self) -> Bytes {
        self.signed(Message::new_alive(&self.mesh, &self.nickname))
    }

    /// The frame by which another node learns that this one left.
    ///
    /// # Panics
    /// A fresh frame does not serialize.
    #[must_use]
    pub fn goodbye(&self) -> Bytes {
        self.signed(Message::new_left(&self.mesh, &self.nickname))
    }

    fn signed(&self, message: Message) -> Bytes {
        let frame = message.sign(&self.identity).serialize();
        frame
            .expect("a presence frame is under the cap")
            .into_bytes()
    }

    /// Run `hook` with the state and the context of the node, as its event loop does.
    pub async fn run<T>(
        &mut self,
        hook: impl AsyncFnOnce(&mut EventLoopState, &HandlerCtx<'_>) -> T,
    ) -> T {
        let context = HandlerCtx {
            sender: &self.io.sender,
            endpoint: &self.io.endpoint,
            mesh: &self.mesh,
            author: &self.nickname,
            identity: &self.identity,
            our_pubkey: self.identity.author_key(),
            max_connections: tuning::MAX_CONNECTIONS,
            rendezvous_id: self.io.endpoint.id(),
            external_msg_tx: None,
            sink: &*self.sink,
        };
        hook(&mut self.state, &context).await
    }

    /// Take `frame` as a unicast frame from the endpoint `from`.
    pub async fn receive(&mut self, app: &mut impl NodeApp, from: EndpointId, frame: Bytes) {
        self.run(async |state, context| {
            state.unicast_arrival = Some(from);
            gossip::ingest_from(frame, state, app, context).await;
            state.unicast_arrival = None;
            // as the event loop: a frame of an endpoint shows a path to it
            let sign = Some(PathSign::Unicast(from));
            lifecycle::retry_deferred_asks(state, context, sign).await;
        })
        .await;
    }
}

#[cfg(test)]
mod tests {
    use super::{SentKind, TestIo, TestNode};
    use crate::daemon::handler_ctx::HandlerCtx;
    use crate::daemon::state::EventLoopState;
    use crate::gossip;
    use crate::gossip::app::{AppClass, InboundApp, NodeApp};
    use crate::gossip::event::SilentSink;
    use crate::protocol::messages::{AppFrameParams, Authored, Message, MessageBody, MessageKind};
    use crate::protocol::{AppTag, Channel, MeshId, Nickname};
    use crate::transport::{Delivered, SendVerdict, deliver, deliver_to};

    #[derive(Default)]
    struct Recorder {
        bodies: Vec<String>,
    }

    #[async_trait::async_trait]
    impl NodeApp for Recorder {
        fn classify(&self, _message: &Authored) -> AppClass {
            AppClass::VALID
        }

        async fn on_app_frame(
            &mut self,
            frame: InboundApp<'_>,
            _state: &mut EventLoopState,
            _context: &HandlerCtx<'_>,
        ) -> bool {
            self.bodies.push(frame.message.body.as_str().to_owned());
            false
        }
    }

    #[test]
    fn a_directed_frame_goes_to_the_test_and_its_sender_hears_each_verdict() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let io = TestIo::bind().await;
            let node = |name: &str| {
                TestNode::new(&io, MeshId::from("test"), Nickname::from(name), SilentSink)
            };
            let (mut alice, mut bob) = (node("alice"), node("bob"));
            let mut app = Recorder::default();
            for frame in bob.hello() {
                alice.receive(&mut app, bob.endpoint_id(), frame).await;
            }
            for frame in alice.hello() {
                bob.receive(&mut app, alice.endpoint_id(), frame).await;
            }
            while alice.take_sent().is_some() {}

            let cases = [
                ("first", SendVerdict::Delivered, true),
                (
                    "second",
                    SendVerdict::NotDelivered("lost".to_owned()),
                    false,
                ),
                (
                    "third",
                    SendVerdict::Unconfirmed("no answer".to_owned()),
                    true,
                ),
            ];
            for (body, verdict, arrives) in cases {
                let to = bob.key();
                let outcome = alice
                    .run(async |state, context| {
                        let params = AppFrameParams::new(
                            AppTag::try_new("app_msg").expect("a valid app tag"),
                            Some(to),
                            None,
                            MessageBody::from(body),
                        );
                        let message = Message::new_app(context.mesh, context.author, params)
                            .sign(context.identity);
                        let bytes = message.serialize().expect("a small frame");
                        deliver(&message, bytes, state, context.sender).await
                    })
                    .await
                    .expect("bob has an address");
                let Delivered::Pending(outcome) = outcome else {
                    panic!("a directed frame has a handle");
                };
                let sent = alice.take_sent().expect("the frame came to the test");
                assert_eq!(sent.to, bob.endpoint_id(), "the frame is for bob");
                assert_eq!(sent.kind, SentKind::App, "the app sent it");
                if arrives {
                    bob.receive(&mut app, alice.endpoint_id(), sent.bytes).await;
                }
                sent.verdict
                    .send(verdict.clone())
                    .expect("alice waits for it");
                let heard = outcome.await.expect("a verdict was sent");
                assert_eq!(heard.to_string(), verdict.to_string(), "{body}");
            }
            assert_eq!(
                app.bodies,
                ["first", "third"],
                "the lost frame never arrives"
            );
            io.close().await;
        });
    }

    /// The test node of a member named `name` on 1 mesh.
    fn member(io: &TestIo, name: &str) -> TestNode {
        TestNode::new(io, MeshId::from("test"), Nickname::from(name), SilentSink)
    }

    async fn greet(node: &mut TestNode, other: &TestNode, app: &mut Recorder) {
        for frame in other.hello() {
            node.receive(app, other.endpoint_id(), frame).await;
        }
    }

    #[test]
    fn a_frame_for_one_key_goes_to_the_test() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let io = TestIo::bind().await;
            let (mut alice, mut bob) = (member(&io, "alice"), member(&io, "bob"));
            let mut app = Recorder::default();
            greet(&mut alice, &bob, &mut app).await;
            greet(&mut bob, &alice, &mut app).await;
            while alice.take_sent().is_some() {}
            let params = AppFrameParams::new(
                AppTag::try_new("app_msg").expect("a valid app tag"),
                None,
                None,
                MessageBody::from("again"),
            );
            let message =
                Message::new_app(&alice.mesh, &alice.nickname, params).sign(&alice.identity);
            let to = bob.key();

            let outcome = alice
                .run(async |state, _context| deliver_to(&to, &message, state).await)
                .await
                .expect("bob has an address");

            assert!(
                matches!(outcome, Delivered::Pending(_)),
                "a directed frame has a handle"
            );
            let sent = alice.take_sent().expect("the frame came to the test");
            assert_eq!(sent.to, bob.endpoint_id(), "the frame is for bob alone");
            assert_eq!(sent.kind, SentKind::App, "the app sent it");
            let frame = message.serialize().expect("a small frame").into_bytes();
            assert_eq!(sent.bytes, frame, "the signed frame goes out unchanged");
            io.close().await;
        });
    }

    #[test]
    fn an_answer_of_the_engine_goes_to_the_test() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let io = TestIo::bind().await;
            let (mut alice, mut bob) = (member(&io, "alice"), member(&io, "bob"));
            let mut app = Recorder::default();
            greet(&mut alice, &bob, &mut app).await;
            greet(&mut bob, &alice, &mut app).await;
            while bob.take_sent().is_some() {}
            let signed = |message: Message| {
                let frame = message.sign(&alice.identity).serialize();
                frame.expect("a small frame")
            };
            let body = MessageBody::from(r#"{"version":1,"value":{"n":1}}"#);
            let slice = signed(Message::new_channel_event(
                &alice.mesh,
                &alice.nickname,
                body,
                Channel::State,
            ));
            let pull = MessageKind::SlicePull {
                to: bob.key(),
                channel: Channel::State,
                keys: vec![alice.key()],
            };
            let pull = signed(Message::new_frame(
                &alice.mesh,
                &alice.nickname,
                pull,
                MessageBody::from("{}"),
            ));
            let slice_bytes = slice.clone().into_bytes();
            bob.receive(&mut app, alice.endpoint_id(), slice_bytes.clone())
                .await;
            while bob.take_sent().is_some() {}
            bob.receive(&mut app, alice.endpoint_id(), pull.into_bytes())
                .await;
            let answer = bob.take_sent().expect("the answer of the pull");
            assert_eq!(answer.to, alice.endpoint_id(), "it goes to the asker");
            assert_eq!(answer.bytes, slice_bytes, "it is the pulled slice");
            assert_eq!(answer.kind, SentKind::Courtesy, "the engine sent it");

            bob.run(async |state, _context| gossip::unicast_farewell(state, &slice))
                .await;
            let farewell = bob.take_sent().expect("the farewell to alice");
            assert_eq!(farewell.to, alice.endpoint_id(), "alice is the live peer");
            io.close().await;
        });
    }

    #[test]
    fn a_second_member_under_one_nickname_is_refused() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let io = TestIo::bind().await;
            let mut alice = member(&io, "alice");
            let (first, second) = (member(&io, "bob"), member(&io, "bob"));
            let mut app = Recorder::default();
            greet(&mut alice, &first, &mut app).await;
            greet(&mut alice, &second, &mut app).await;
            assert!(
                alice.state.peers.contains(&first.key()),
                "the first member of the nickname is a peer"
            );
            assert!(
                !alice.state.peers.contains(&second.key()),
                "another member key under that nickname is no peer"
            );
            io.close().await;
        });
    }

    #[test]
    fn a_node_counts_the_digest_pages_of_the_longest_nickname() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let io = TestIo::bind().await;
            let short = member(&io, "a");
            let long = member(&io, &"😀".repeat(32));
            assert_eq!(
                short.state.docs.max_pages(Channel::State),
                long.state.docs.max_pages(Channel::State),
                "a holder of a longer nickname has more pages, and its digest is taken"
            );
            io.close().await;
        });
    }
}
