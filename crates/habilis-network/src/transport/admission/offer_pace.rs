//! The wait between two offers of this node to one peer.

use std::collections::HashMap;
use std::time::Duration;

use iroh::EndpointId;

use super::refusal_backoff::Backoff;
use crate::util::clock::Instant;
use crate::util::tuning::ALIVE_INTERVAL;

const FIRST: Duration = Duration::from_secs(1);
/// A session that lived this long worked: its loss is news, not one more failure of the row.
const WORKED: Duration = Duration::from_secs(20);
/// The period of the alive tick, which offers again anyway.
const MAX: Duration = ALIVE_INTERVAL;

/// Each offer doubles the wait before the next one, whatever its end: a session that attaches and
/// fails at once must not start the row again. The row starts over after a session that lived for
/// [`WORKED`], or when a peer needed no offer for [`MAX`] after its wait.
#[derive(Debug, Default, Clone)]
pub(crate) struct OfferPace {
    by_peer: HashMap<EndpointId, Backoff>,
    /// When the session of the last offer attached, until its loss.
    attached: HashMap<EndpointId, Instant>,
}

impl OfferPace {
    pub(crate) fn waits(&self, peer: &EndpointId, now: Instant) -> bool {
        self.by_peer.get(peer).is_some_and(|pace| now < pace.until)
    }

    pub(crate) fn attach(&mut self, peer: EndpointId, now: Instant) {
        if self.by_peer.contains_key(&peer) {
            self.attached.insert(peer, now);
        }
    }

    /// The session with `peer` is gone. One that lived for [`WORKED`] ends the row.
    pub(crate) fn lose(&mut self, peer: &EndpointId, now: Instant) {
        if let Some(at) = self.attached.remove(peer)
            && now.saturating_duration_since(at) >= WORKED
        {
            self.by_peer.remove(peer);
        }
    }

    pub(crate) fn note(&mut self, peer: EndpointId, now: Instant) {
        self.by_peer
            .retain(|_, pace| now.saturating_duration_since(pace.until) < MAX);
        let window = self
            .by_peer
            .get(&peer)
            .map_or(FIRST, |previous| (previous.window * 2).min(MAX));
        let until = now + window;
        self.by_peer.insert(peer, Backoff { until, window });
        self.attached
            .retain(|attached, _| self.by_peer.contains_key(attached));
    }

    pub(crate) fn due(&self, peer: &EndpointId) -> Option<Instant> {
        self.by_peer.get(peer).map(|pace| pace.until)
    }

    pub(crate) fn forget(&mut self, peer: &EndpointId) {
        self.by_peer.remove(peer);
        self.attached.remove(peer);
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::OfferPace;
    use crate::util::clock::Instant;

    /// A trigger each 100 ms (a lane pass or a send) for as long as the row lasts: the seconds at
    /// which an offer goes out are 4 in the first 10, 5 in the first 30, and then 2 in a minute.
    #[test]
    fn offers_to_a_peer_that_keeps_failing_go_out_on_a_fixed_schedule() {
        let peer = iroh::SecretKey::generate().public();
        let mut pace = OfferPace::default();
        let started = Instant::now();
        let mut offered_at = Vec::new();
        for tenth in 0..=1210 {
            let now = started + Duration::from_millis(tenth * 100);
            if !pace.waits(&peer, now) {
                pace.note(peer, now);
                offered_at.push(tenth / 10);
            }
        }
        assert_eq!(
            offered_at,
            [0, 1, 3, 7, 15, 31, 61, 91, 121],
            "the seconds at which the pace lets an offer pass"
        );
    }
}
