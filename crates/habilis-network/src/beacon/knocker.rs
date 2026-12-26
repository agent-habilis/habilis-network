//! The joiner side of the doors: a knock on every door at once, off the event loop.

use std::time::Duration;

use iroh::{Endpoint, EndpointAddr, EndpointId};
use n0_future::task::JoinSet;
use n0_future::time;

use crate::util::clock::Instant;
use crate::util::tuning::{DOOR_ANSWER, DOOR_KNOCK_MAX_SPACING, DOOR_KNOCK_SPACING};

use super::DoorSite;
use super::knock::{DOOR_ALPN, Lane};

/// The rounds of knocks of a member with no link to another one.
#[derive(Debug, Default)]
pub(crate) struct Knocker {
    /// The knocks of the round that runs. Dropped, it ends them.
    round: JoinSet<Option<EndpointId>>,
    last: Option<Instant>,
    /// How long the next round waits after the last one.
    spacing: Duration,
}

impl Knocker {
    /// Knock on every door of `sites` from `endpoint`, if a round is due: none runs, and the last
    /// one is old enough. A member that stays alone knocks less and less often.
    pub(crate) fn knock(&mut self, endpoint: &Endpoint, sites: &[DoorSite], lane: Lane) {
        let now = Instant::now();
        let spaced = self
            .last
            .is_none_or(|at| now.saturating_duration_since(at) >= self.spacing);
        if !spaced || !self.round.is_empty() || sites.is_empty() {
            return;
        }
        self.spacing = next_spacing(self.last.map(|_| self.spacing));
        self.last = Some(now);
        for site in sites {
            // The address is given to the dial and not added to the book: a door is no peer.
            let door = EndpointAddr::new(site.secret.public()).with_relay_url(site.relay.clone());
            let endpoint = endpoint.clone();
            self.round
                .spawn(async move { ask(&endpoint, door, lane, DOOR_ANSWER).await });
        }
    }

    /// End the round that runs. The next one comes at once, and the waits start short again.
    pub(crate) fn stop(&mut self) {
        if self.last.take().is_some() {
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

/// The wait after a round, from the one before it: none for the first round.
fn next_spacing(previous: Option<Duration>) -> Duration {
    previous.map_or(DOOR_KNOCK_SPACING, |spacing| {
        spacing.saturating_mul(2).min(DOOR_KNOCK_MAX_SPACING)
    })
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

#[cfg(test)]
mod tests {
    use std::time::Duration;

    #[test]
    fn a_member_that_stays_alone_knocks_up_to_1_round_a_minute() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut spacing = None;
        let waits: Vec<u64> = (0..7)
            .map(|_| {
                let next = super::next_spacing(spacing);
                spacing = Some(next);
                next.as_secs()
            })
            .collect();

        assert_eq!(waits, [3, 6, 12, 24, 48, 60, 60], "the waits in seconds");
        assert_eq!(
            super::next_spacing(None),
            Duration::from_secs(3),
            "a new loss starts short"
        );
    }
}
