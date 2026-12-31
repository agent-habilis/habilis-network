//! The room of the mesh: what a sender with much to send reads to pace itself.

use std::collections::HashMap;
use std::error::Error;
use std::{fmt, future};

use iroh::EndpointId;
use iroh_gossip::{SendRoom as TopicSendRoom, SendRoomWatch as TopicRoomWatch};
use tokio::sync::watch;

use crate::protocol::{AuthorKey, Nickname};

/// A member that no longer counts for [`SendRoom::has_room`], because it takes data too slowly.
/// It stays a member, and it gets each broadcast as before.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct StalledPeer {
    /// Its author key.
    pub key: AuthorKey,
    /// Its nickname.
    pub nickname: Nickname,
}

impl StalledPeer {
    pub(crate) fn new(key: AuthorKey, nickname: Nickname) -> Self {
        Self { key, nickname }
    }
}

/// The room for the next broadcast of this node, at the members that get it first.
///
/// A broadcast that finds no room is not refused. It goes out after a short wait, and a full
/// queue drops it. So a sender of much data waits for room between its broadcasts.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct SendRoom {
    /// Whether the node has room. It is `false` while the node has not yet taken in each
    /// broadcast that any clone of the sender handed to it, so a value from before a broadcast
    /// is never read as the room after it. It is also `false` while the node has no live topic:
    /// between the end of a subscription and the next one, and once the mesh is closed. Stalled
    /// members do not count, and a node with no neighbor has room.
    ///
    /// One limit: right after a resubscribe of the same topic it can be `true` too early, by up
    /// to the 64 frames that the channel of the topic holds.
    pub has_room: bool,
    /// The stalled members that the node knows by name. A stalled endpoint that no member owns,
    /// as the rendezvous, is not listed.
    pub stalled: Vec<StalledPeer>,
}

/// The mesh is closed: no broadcast of it goes out anymore.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct SendRoomClosed;

impl fmt::Display for SendRoomClosed {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("the mesh is closed")
    }
}

impl Error for SendRoomClosed {}

/// The members that an endpoint id stands for.
pub(crate) type People = HashMap<EndpointId, StalledPeer>;

/// The room of 1 gossip topic. A resubscribe makes a new one.
#[derive(Debug, Clone)]
pub(crate) struct LiveTopic {
    pub(crate) room: TopicRoomWatch,
    /// The broadcasts that the topic had taken in when the sender got it.
    pub(crate) base: u64,
    /// The broadcasts that the clones of the sender handed to it since.
    pub(crate) handed: watch::Receiver<u64>,
}

/// The topic of a sender now.
#[derive(Debug, Clone)]
pub(crate) enum TopicNow {
    Live(LiveTopic),
    /// The subscription ended, and no new one is there yet.
    Down,
    /// The mesh is closed, or the sender is gone.
    Closed,
}

/// Follows the [`SendRoom`] of a mesh, see [`MeshSender::send_room`](super::MeshSender::send_room).
/// It goes on over a resubscribe.
#[derive(Debug, Clone)]
pub struct SendRoomWatch {
    topics: watch::Receiver<TopicNow>,
    people: watch::Receiver<People>,
    topic: TopicNow,
    /// Whether the gossip topic ended and nobody said so yet.
    dead: bool,
}

/// What the app reads, from what the topic says. `sent` is the count that the topic is at once it
/// took in all that was handed to it.
fn judge(topic: &TopicSendRoom, sent: u64, people: &People) -> SendRoom {
    let known = topic.stalled.iter().filter_map(|id| people.get(id));
    SendRoom {
        has_room: topic.has_room && topic.admitted >= sent,
        stalled: known.cloned().collect(),
    }
}

impl SendRoomWatch {
    pub(crate) fn new(
        mut topics: watch::Receiver<TopicNow>,
        people: watch::Receiver<People>,
    ) -> Self {
        let topic = topics.borrow_and_update().clone();
        Self {
            topics,
            people,
            topic,
            dead: false,
        }
    }

    /// Takes the topic of now.
    fn follow(&mut self) {
        match self.topics.has_changed() {
            Ok(false) => {}
            Ok(true) => {
                self.topic = self.topics.borrow_and_update().clone();
                self.dead = false;
            }
            // Each sender is gone.
            Err(_) => self.topic = TopicNow::Closed,
        }
    }

    /// The endpoints that the topic counts as stalled now, known or not.
    pub(crate) fn stalled_endpoints(&mut self) -> Vec<EndpointId> {
        self.follow();
        match &mut self.topic {
            TopicNow::Live(topic) => topic.room.current().stalled,
            TopicNow::Down | TopicNow::Closed => Vec::new(),
        }
    }

    /// Waits until the stalled endpoints are not `known`, and returns them. It pends for good
    /// once the mesh is closed. Safe to cancel.
    pub(crate) async fn stalled_changed(&mut self, known: &[EndpointId]) -> Vec<EndpointId> {
        loop {
            let stalled = self.stalled_endpoints();
            if stalled != known {
                return stalled;
            }
            if self.changed().await.is_err() {
                return future::pending().await;
            }
        }
    }

    /// Returns the room now, and marks it as seen for [`Self::changed`].
    pub fn current(&mut self) -> SendRoom {
        self.follow();
        let people = self.people.borrow_and_update();
        let TopicNow::Live(topic) = &mut self.topic else {
            return SendRoom {
                has_room: false,
                stalled: Vec::new(),
            };
        };
        let sent = topic.base + *topic.handed.borrow_and_update();
        let mut room = judge(&topic.room.current(), sent, &people);
        room.has_room &= !self.dead;
        room
    }

    /// Waits until something of the room may not be as [`Self::current`] returned it. Between
    /// 2 subscriptions it waits for the next one.
    ///
    /// # Errors
    ///
    /// Returns [`SendRoomClosed`] once the sender is gone for good: the mesh is closed. Then
    /// [`Self::current`] says no room and lists nobody as stalled, and a new watch comes from a
    /// new mesh.
    pub async fn changed(&mut self) -> Result<(), SendRoomClosed> {
        let dead = self.dead;
        let topic = match &mut self.topic {
            TopicNow::Live(topic) => Some(topic),
            TopicNow::Down => None,
            TopicNow::Closed => return Err(SendRoomClosed),
        };
        let Some(topic) = topic else {
            self.topics.changed().await.map_err(|_| SendRoomClosed)?;
            // Not seen yet: `follow` takes it.
            self.topics.mark_changed();
            return Ok(());
        };
        tokio::select! {
            swapped = self.topics.changed() => {
                swapped.map_err(|_| SendRoomClosed)?;
                self.topics.mark_changed();
            }
            ended = topic.room.changed(), if !dead => self.dead = ended.is_err(),
            // Only a sender that gave up a broadcast, or handed one in, changes it.
            Ok(()) = topic.handed.changed() => {}
            Ok(()) = self.people.changed() => {}
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
