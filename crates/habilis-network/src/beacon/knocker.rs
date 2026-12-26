//! The joiner side of the doors: a knock on every door at once, off the event loop.

use std::time::Duration;

use iroh::{Endpoint, EndpointAddr, EndpointId};
use n0_future::task::JoinSet;
use n0_future::time;

use crate::util::clock::Instant;
use crate::util::tuning::{DOOR_ANSWER, DOOR_KNOCK_SPACING};

use super::DoorSite;
use super::knock::{DOOR_ALPN, Lane};

/// The rounds of knocks of a member that never linked to another one.
#[derive(Debug, Default)]
pub(crate) struct Knocker {
    /// The knocks of the round that runs. Dropped, it ends them.
    round: JoinSet<Option<EndpointId>>,
    last: Option<Instant>,
    /// The member linked to another one, so it knocks no more.
    linked: bool,
}

impl Knocker {
    /// Knock on every door of `sites` from `endpoint`, if a round is due: none runs, the last
    /// one is [`DOOR_KNOCK_SPACING`] old, and the member never linked.
    pub(crate) fn knock(&mut self, endpoint: &Endpoint, sites: &[DoorSite], lane: Lane) {
        let now = Instant::now();
        let spaced = self
            .last
            .is_none_or(|at| now.saturating_duration_since(at) >= DOOR_KNOCK_SPACING);
        if self.linked || !spaced || !self.round.is_empty() || sites.is_empty() {
            return;
        }
        self.last = Some(now);
        for site in sites {
            // The address is given to the dial and not added to the book: a door is no peer.
            let door = EndpointAddr::new(site.secret.public()).with_relay_url(site.relay.clone());
            let endpoint = endpoint.clone();
            self.round
                .spawn(async move { ask(&endpoint, door, lane, DOOR_ANSWER).await });
        }
    }

    /// The member linked to another one: the rounds end for good.
    pub(crate) fn note_linked(&mut self) {
        if !self.linked {
            self.linked = true;
            self.round = JoinSet::new();
        }
    }

    /// Whether an answer is still to come.
    pub(crate) fn is_waiting(&self) -> bool {
        !self.round.is_empty()
    }

    /// The next knock that ends: the holder that its door named, or `None` for no whole answer.
    pub(crate) async fn answer(&mut self) -> Option<EndpointId> {
        self.round.join_next().await?.ok().flatten()
    }
}

/// 1 knock: the lane byte out, the id of the holder back, all within `within`.
async fn ask(
    endpoint: &Endpoint,
    door: EndpointAddr,
    lane: Lane,
    within: Duration,
) -> Option<EndpointId> {
    let knock = async {
        let connection = endpoint.connect(door, DOOR_ALPN).await.ok()?;
        let (mut send, mut recv) = connection.open_bi().await.ok()?;
        send.write_all(&lane.frame()).await.ok()?;
        send.finish().ok()?;
        let frame = recv.read_to_end(33).await.ok()?;
        connection.close(0u32.into(), b"knocked");
        let bytes = <[u8; 32]>::try_from(frame).ok()?;
        EndpointId::from_bytes(&bytes).ok()
    };
    time::timeout(within, knock).await.ok().flatten()
}
