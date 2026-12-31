use std::mem;
#[cfg(test)]
use std::sync::Mutex;
use std::sync::{Arc, RwLock};

use tokio::sync::watch;

use iroh::EndpointId;
use iroh_gossip::{Error as ApiError, GossipSender};

use crate::daemon::state::WireOutTally;
use crate::member_role::MemberRole;
use crate::protocol::messages::WireFrame;
use crate::transport::SendError;
use crate::transport::send_room::{LiveTopic, People, SendRoomWatch, TopicNow};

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
    gossip: Arc<RwLock<Topic>>,
    /// Where the sent frames are counted: the tally of the loop that owns this sender. A sender
    /// that no loop owns counts into a tally that nobody reads.
    tally: WireOutTally,
    role: MemberRole,
    /// The topic of now, for each [`SendRoomWatch`].
    // Each clone of the sender tells the same watches.
    topics: Arc<watch::Sender<TopicNow>>,
    /// The names of the stalled endpoints, see [`MeshSender::name_people`].
    // The loop names them on its clone, and every watch reads them.
    people: Arc<watch::Sender<People>>,
    /// The bytes of every broadcast frame, in order, so a test can count what a node puts on the
    /// wire.
    #[cfg(test)]
    tap: Arc<Mutex<Vec<Vec<u8>>>>, // shared with every clone of the sender, so a test counts them all
}

impl MeshSender {
    pub(crate) fn new(gossip: GossipSender) -> Self {
        let topic = Topic::new(gossip);
        Self {
            // Shared by every clone, as the gossip below.
            topics: Arc::new(watch::Sender::new(TopicNow::Live(topic.live()))),
            people: Arc::default(),
            // the sender is shared by the mesh handles, which swap the gossip under it
            gossip: Arc::new(RwLock::new(topic)),
            tally: WireOutTally::default(),
            role: MemberRole::default(),
            #[cfg(test)]
            tap: Arc::default(),
        }
    }

    /// Count the frames of this sender into `tally`, the tally of the loop that owns it.
    #[must_use]
    pub(crate) fn counting(mut self, tally: WireOutTally) -> Self {
        self.tally = tally;
        self
    }

    /// The frames broadcast so far, as they went on the wire.
    #[cfg(test)]
    pub(crate) fn broadcast_frames(&self) -> Vec<Vec<u8>> {
        self.tap.lock().expect("the tap lock").clone()
    }

    fn topic(&self) -> Topic {
        self.gossip.read().expect("gossip sender lock").clone()
    }

    /// The current gossip handle. Cloned out of the lock, so no lock is held
    /// across the `await` of a send.
    fn current(&self) -> GossipSender {
        self.topic().gossip
    }

    /// The sender of a node with `role`: the sender of an observer refuses every write.
    #[must_use]
    pub(crate) fn acting_as(mut self, role: MemberRole) -> Self {
        self.role = role;
        self
    }

    /// A watch of the room for the next broadcast. It lives through a resubscribe.
    #[must_use]
    pub fn send_room(&self) -> SendRoomWatch {
        SendRoomWatch::new(self.topics.subscribe(), self.people.subscribe())
    }

    /// Say which member each stalled endpoint is.
    pub(crate) fn name_people(&self, people: People) {
        self.people.send_if_modified(|old| {
            let changed = *old != people;
            *old = people;
            changed
        });
    }

    /// The subscription ended, and no new one is there yet.
    pub(crate) fn topic_down(&self) {
        self.topics.send_if_modified(|now| {
            let was_live = matches!(now, TopicNow::Live(_));
            if was_live {
                *now = TopicNow::Down;
            }
            was_live
        });
    }

    /// End each watch of the room: the mesh is closed.
    pub(crate) fn close_room(&self) {
        self.topics.send_replace(TopicNow::Closed);
    }

    /// Broadcast over gossip.
    ///
    /// # Errors
    /// [`SendError::Observer`] for a write of an observer. Else the gossip topic has been closed,
    /// or the send buffer is full.
    pub async fn broadcast(&self, message: WireFrame) -> Result<(), SendError> {
        if self.role.refuses(message.effect()) {
            return Err(SendError::Observer);
        }
        let bytes = message.into_bytes();
        #[cfg(test)]
        let recorded = bytes.to_vec();
        let topic = self.topic();
        // Counted before the gossip takes it in, so no room is read as the room after it.
        let handed = Handing::count(&topic.handed);
        let sent: Result<(), ApiError> = topic.gossip.broadcast(bytes.clone()).await;
        sent.map_err(|error| SendError::internal(error.into()))?;
        handed.done();
        self.tally.note(&bytes);
        // The tap holds only the frames that were sent, or a test counts bytes that never left.
        #[cfg(test)]
        if let Ok(mut tap) = self.tap.lock() {
            tap.push(recorded);
        }
        Ok(())
    }

    pub(crate) async fn join_peers(&self, peers: Vec<EndpointId>) -> Result<(), ApiError> {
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
        let topic = Topic::new(gossip);
        let live = topic.live();
        *self.gossip.write().expect("gossip sender lock") = topic;
        self.topics.send_replace(TopicNow::Live(live));
    }
}

/// A gossip sender, and the count of the broadcasts that it got.
#[derive(Debug, Clone)]
struct Topic {
    gossip: GossipSender,
    // Shared by every clone of the sender, which all count into the one topic.
    handed: Arc<watch::Sender<u64>>,
}

impl Topic {
    fn new(gossip: GossipSender) -> Self {
        Self {
            gossip,
            handed: Arc::default(),
        }
    }

    /// What a watch needs of the topic. The base is read now: a subscription of a topic that
    /// the node has gets its count as it is.
    fn live(&self) -> LiveTopic {
        let mut room = self.gossip.send_room();
        LiveTopic {
            base: room.current().admitted,
            room,
            handed: self.handed.subscribe(),
        }
    }
}

/// A broadcast on its way to the gossip. It is taken off the count again if it does not get
/// there: the send failed, or its caller gave up.
struct Handing<'topic> {
    handed: &'topic watch::Sender<u64>,
}

impl<'topic> Handing<'topic> {
    fn count(handed: &'topic watch::Sender<u64>) -> Self {
        // Not `send_modify`: a count that grows gives no room, so it wakes nobody.
        handed.send_if_modified(|count| {
            *count += 1;
            false
        });
        Self { handed }
    }

    fn done(self) {
        mem::forget(self);
    }
}

impl Drop for Handing<'_> {
    fn drop(&mut self) {
        self.handed.send_modify(|count| *count -= 1);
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
}
