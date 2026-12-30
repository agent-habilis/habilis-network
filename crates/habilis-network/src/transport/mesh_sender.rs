#[cfg(test)]
use std::sync::Mutex;
use std::sync::{Arc, RwLock};

use iroh::EndpointId;
use iroh_gossip::{Error as ApiError, GossipSender};

use crate::daemon::state::WireOutTally;
use crate::lifecycle::AliveClock;
use crate::protocol::AuthorKey;
use crate::protocol::messages::{MessageId, WireFrame};

/// The mesh's outbound broadcast plane: a thin wrapper over the gossip sender
/// that survives a topic resubscribe (`gossip::heal`) via `MeshSender::replace_gossip`,
/// so the ~ten existing `.broadcast()` call sites hold a stable handle across
/// the swap.
///
/// A clone shares the handle.
///
/// # Examples
///
/// A mesh sender broadcasts wire frames to the mesh. The doc test compiles it but does not run it.
///
/// ```no_run
/// use habilis_network::ops::MeshSender;
/// use habilis_network::protocol::messages::WireFrame;
///
/// # async fn demo(sender: &MeshSender, frame: WireFrame) {
/// let _ = sender.broadcast(frame).await;
/// # }
/// ```
#[derive(Debug, Clone)]
pub struct MeshSender {
    // the sender is shared by the mesh handles, which swap the gossip under it
    gossip: Arc<RwLock<GossipSender>>,
    /// Where the sent frames are counted: the tally of the loop that owns this sender. A sender
    /// that no loop owns counts into a tally that nobody reads.
    tally: WireOutTally,
    /// Tracks the last own-signed undirected live broadcast so the keepalive timer has one owner.
    alive_clock: AliveClock,
    /// The bytes of every broadcast frame, in order, so a test can count what a node puts on the
    /// wire.
    #[cfg(test)]
    tap: Arc<Mutex<Vec<Vec<u8>>>>, // shared with every clone of the sender, so a test counts them all
    /// The peers that a `Join` was asked for, in order.
    #[cfg(test)]
    joins: Arc<Mutex<Vec<EndpointId>>>, // shared with every clone of the sender, so a test reads them all
}

impl MeshSender {
    pub(crate) fn new(gossip: GossipSender) -> Self {
        Self {
            // the sender is shared by the mesh handles, which swap the gossip under it
            gossip: Arc::new(RwLock::new(gossip)),
            tally: WireOutTally::default(),
            alive_clock: AliveClock::detached(),
            #[cfg(test)]
            tap: Arc::default(),
            #[cfg(test)]
            joins: Arc::default(),
        }
    }

    /// Count the frames of this sender into `tally`, the tally of the loop that owns it.
    #[must_use]
    pub(crate) fn counting(mut self, tally: WireOutTally) -> Self {
        self.tally = tally;
        self
    }

    /// Record own-signed undirected live broadcasts into `clock`, the keepalive clock of the loop
    /// that owns this sender.
    #[must_use]
    pub(crate) fn alive_clock(mut self, clock: AliveClock) -> Self {
        self.alive_clock = clock;
        self
    }

    /// The frames broadcast so far, as they went on the wire.
    #[cfg(test)]
    pub(crate) fn broadcast_frames(&self) -> Vec<Vec<u8>> {
        self.tap.lock().expect("the tap lock").clone()
    }

    /// The peers that a `Join` was asked for so far, also when the gossip was gone.
    #[cfg(test)]
    pub(crate) fn asked_to_join(&self) -> Vec<EndpointId> {
        self.joins.lock().expect("the joins lock").clone()
    }

    /// The current gossip handle. Cloned out of the lock, so no lock is held
    /// across the `await` of a send.
    fn current(&self) -> GossipSender {
        self.gossip.read().expect("gossip sender lock").clone()
    }

    /// Broadcast over gossip. Same signature as [`GossipSender::broadcast`], so
    /// call sites are unchanged.
    /// # Errors
    /// The gossip topic has been closed, or the send buffer is full.
    pub async fn broadcast(&self, message: WireFrame) -> Result<(), ApiError> {
        let live_broadcast: Option<(AuthorKey, MessageId)> = message
            .live_broadcast_author()
            .zip(message.live_broadcast_id().cloned());
        let bytes = message.into_bytes();
        #[cfg(test)]
        let recorded = bytes.to_vec();
        self.current().broadcast(bytes.clone()).await?;
        if let Some((author, id)) = live_broadcast {
            self.alive_clock.note_broadcast(author, id);
        }
        self.tally.note(&bytes);
        // The tap holds only the frames that were sent, or a test counts bytes that never left.
        #[cfg(test)]
        if let Ok(mut tap) = self.tap.lock() {
            tap.push(recorded);
        }
        Ok(())
    }

    pub(crate) async fn join_peers(&self, peers: Vec<EndpointId>) -> Result<(), ApiError> {
        #[cfg(test)]
        if let Ok(mut joins) = self.joins.lock() {
            joins.extend(&peers);
        }
        self.current().join_peers(peers).await
    }

    /// Ask `peers` for a link with low priority: a peer with a full view refuses
    /// and keeps its neighbors, where a [`Self::join_peers`] evicts one.
    pub(crate) async fn neighbor_peers(&self, peers: Vec<EndpointId>) -> Result<(), ApiError> {
        self.current().neighbor_peers(peers).await
    }

    /// Leave `peers` on purpose: gossip tells each that we are not coming back,
    /// so it does not dial us to refill its view, and closes the link itself.
    pub(crate) async fn leave_peers(&self, peers: Vec<EndpointId>) -> Result<(), ApiError> {
        self.current().leave_peers(peers).await
    }

    /// Swap the inner gossip sender after a topic resubscribe (`gossip::heal`).
    pub(crate) fn replace_gossip(&mut self, gossip: GossipSender) {
        *self.gossip.write().expect("gossip sender lock") = gossip;
    }
}

#[cfg(test)]
mod tests {
    use iroh::endpoint::presets;
    use iroh_gossip as proto;
    use iroh_gossip::Gossip;

    use super::MeshSender;
    use crate::daemon::state::{WireOutTally, app_frame_with_tag};
    use crate::protocol::messages::WireFrame;

    /// A broadcast is counted in the tally of its own sender, once, under the tag of the frame, and
    /// not in the tally of another loop.
    #[test]
    fn a_broadcast_is_counted_in_the_sent_bytes() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let endpoint = iroh::Endpoint::builder(presets::Minimal)
                .bind()
                .await
                .expect("bind a local endpoint");
            let gossip = Gossip::builder().spawn(endpoint.clone());
            let topic = gossip
                .subscribe(proto::TopicId::from_bytes([6u8; 32]), vec![])
                .await
                .expect("subscribe to a peerless topic");
            let (gossip_sender, _receiver) = topic.split();
            let ours = WireOutTally::default();
            let other = WireOutTally::default();
            let sender = MeshSender::new(gossip_sender).counting(ours.clone());
            let bytes = app_frame_with_tag("broadcast_count_probe");
            let frame = WireFrame::fixture_raw(bytes::Bytes::from(bytes.clone()));
            sender
                .broadcast(frame)
                .await
                .expect("a peerless broadcast is accepted");
            let counted = ours.tag_bytes("broadcast_count_probe");
            assert_eq!(counted, bytes.len() as u64, "the one frame, once");
            assert_eq!(
                other.tag_bytes("broadcast_count_probe"),
                0,
                "the tally of another loop does not take the bytes"
            );
            endpoint.close().await;
        });
    }

    #[cfg(not(target_arch = "wasm32"))]
    #[test]
    fn only_own_undirected_live_broadcasts_advance_the_alive_clock() {
        use std::time::Duration;

        use tokio::time as tokio_time;

        use crate::lifecycle::AliveClock;
        use crate::protocol::identity::Identity;
        use crate::protocol::messages::{
            AppFrameParams, AppTag, MessageBody, MessageId, MessageKind,
        };
        use crate::protocol::{AuthorKey, MeshId, Message};
        use crate::testing;

        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            tokio_time::pause();
            let endpoint = iroh::Endpoint::builder(presets::Minimal)
                .bind()
                .await
                .expect("bind a local endpoint");
            let gossip = Gossip::builder().spawn(endpoint.clone());
            let topic = gossip
                .subscribe(proto::TopicId::from_bytes([7u8; 32]), vec![])
                .await
                .expect("subscribe to a peerless topic");
            let (gossip_sender, _receiver) = topic.split();
            let own = Identity::generate();
            let foreign = Identity::generate();
            let clock = AliveClock::new(own.author_key());
            let sender = MeshSender::new(gossip_sender).alive_clock(clock.clone());
            let mesh = MeshId::from("test");
            let author = testing::nick("alice");
            let peer = AuthorKey::from([8u8; 32]);
            let tag = AppTag::try_new("chat").expect("valid tag");

            let initial = clock.last();
            tokio_time::advance(Duration::from_secs(10)).await;

            let serialize_for = |message: Message, signer: &Identity| {
                let verified = message.sign(signer);
                verified.serialize().expect("serialize frame")
            };

            // Non-live own frames, directed own frames, foreign live frames, and raw fixtures must
            // all leave the alive clock untouched.
            let directed_params =
                AppFrameParams::new(tag.clone(), Some(peer), None, MessageBody::from("direct"));
            let non_resetting = [
                serialize_for(
                    Message::new_peer_info(&mesh, &author, MessageBody::from("{}")),
                    &own,
                ),
                serialize_for(
                    Message::new_frame(&mesh, &author, MessageKind::State, MessageBody::from("{}")),
                    &own,
                ),
                serialize_for(
                    Message::new_frame(&mesh, &author, MessageKind::Meta, MessageBody::from("{}")),
                    &own,
                ),
                serialize_for(Message::new_left(&mesh, &author), &own),
                serialize_for(
                    Message::new_pong(&mesh, &author, peer, &MessageId::random()),
                    &own,
                ),
                serialize_for(Message::new_app(&mesh, &author, directed_params), &own),
                serialize_for(Message::new_alive(&mesh, &testing::nick("bob")), &foreign),
                WireFrame::fixture_raw(bytes::Bytes::from_static(b"raw")),
            ];
            for frame in non_resetting {
                sender
                    .broadcast(frame)
                    .await
                    .expect("peerless broadcast succeeds");
                assert_eq!(
                    clock.last(),
                    initial,
                    "non-live, directed, or foreign broadcast must not advance the alive clock"
                );
            }

            // Own undirected live broadcast advances the alive clock to now.
            let broadcast_params =
                AppFrameParams::new(tag, None, None, MessageBody::from("broadcast"));
            let own_live = serialize_for(Message::new_app(&mesh, &author, broadcast_params), &own);
            sender
                .broadcast(own_live)
                .await
                .expect("peerless broadcast succeeds");
            assert_eq!(
                clock.last(),
                initial + Duration::from_secs(10),
                "own undirected live broadcast must advance the alive clock"
            );

            endpoint.close().await;
        });
    }

    #[cfg(all(debug_assertions, not(target_arch = "wasm32")))]
    #[test]
    #[should_panic(expected = "fresh message id")]
    fn broadcasting_the_same_own_live_frame_twice_panics_in_debug() {
        use crate::lifecycle::AliveClock;
        use crate::protocol::identity::Identity;
        use crate::protocol::{MeshId, Message};
        use crate::testing;

        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let endpoint = iroh::Endpoint::builder(presets::Minimal)
                .bind()
                .await
                .expect("bind a local endpoint");
            let closer = endpoint.clone();
            ::habilis_network_test_tracing::at_end(async move {
                closer.close().await;
            });
            let gossip = Gossip::builder().spawn(endpoint.clone());
            let topic = gossip
                .subscribe(proto::TopicId::from_bytes([8u8; 32]), vec![])
                .await
                .expect("subscribe to a peerless topic");
            let (gossip_sender, _receiver) = topic.split();
            let own = Identity::generate();
            let clock = AliveClock::new(own.author_key());
            let sender = MeshSender::new(gossip_sender).alive_clock(clock);
            let mesh = MeshId::from("test");
            let author = testing::nick("alice");
            let joined = Message::new_joined(&mesh, &author)
                .sign(&own)
                .serialize()
                .expect("serialize joined");

            sender
                .broadcast(joined.clone())
                .await
                .expect("first peerless broadcast succeeds");
            let _ = sender.broadcast(joined).await;
        });
    }
}
