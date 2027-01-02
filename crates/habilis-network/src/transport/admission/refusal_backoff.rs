//! The backoff that spaces out the refusals of one peer.

use std::collections::HashMap;
use std::time::Duration;

use iroh::EndpointId;

use crate::transport::backoff_ladder;
use crate::util::clock::Instant;
use crate::util::tuning;

/// How long to leave a peer alone after it answered "at my cap", and how that
/// grows.
///
/// Without a wait the retry tick re-offers every 30s and every refused round
/// still costs *us* a full candidate-gathering budget before the refusal
/// arrives. The wait is per peer: the first refusal waits
/// [`tuning::CAP_REFUSAL_COOLDOWN`], each further one in a row doubles it up
/// to [`tuning::CAP_REFUSAL_COOLDOWN_MAX`], and a success resets it. One
/// rule serves both kinds of peer: the rendezvous frees a slot soon after, so
/// the first short wait finds it, while a member whose sessions are all busy
/// gossip links does not, and the wait grows to a size that makes the cost of a
/// refused round small.
#[derive(Debug, Default, Clone)]
pub(crate) struct RefusalBackoff {
    pub(crate) by_peer: HashMap<EndpointId, Backoff>,
    /// The peers that turned an offer away as not a neighbor. Apart from [`Self::by_peer`], because a
    /// vector of this node ends these waits and makes no room at a peer that is full.
    #[cfg(any(feature = "multihop", test))]
    pub(crate) strangers: HashMap<EndpointId, Stranger>,
}

/// The turn-aways of one peer as not a neighbor: when the last one was, and the wait that a second
/// one in a row earned.
#[cfg(any(feature = "multihop", test))]
#[derive(Debug, Clone, Copy)]
pub(crate) struct Stranger {
    at: Instant,
    wait: Option<Backoff>,
}

#[cfg(any(feature = "multihop", test))]
impl Stranger {
    /// Whether a turn-away at `now` is one in a row with the last one.
    fn is_recent(&self, now: Instant) -> bool {
        now.saturating_duration_since(self.at) < tuning::CAP_REFUSAL_COOLDOWN_MAX
    }

    /// Whether nothing of the record counts any more. A first turn-away keeps an earlier wait, so the wait can be long
    /// over while the turn-away is recent.
    fn is_forgotten(&self, now: Instant) -> bool {
        !self.is_recent(now) && self.wait.is_none_or(|wait| wait.is_forgotten(now))
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct Backoff {
    pub(crate) until: Instant,
    pub(crate) window: Duration,
}

impl Backoff {
    fn ladder() -> backoff_ladder::Ladder {
        backoff_ladder::Ladder::new(tuning::CAP_REFUSAL_COOLDOWN_MAX)
    }

    /// The wait that a refusal at `now` earns after `previous`: the first one, or the last one doubled.
    fn after(previous: Option<Self>, now: Instant) -> Self {
        let window = previous.map_or(tuning::CAP_REFUSAL_COOLDOWN, |previous| {
            Self::ladder().doubled(previous.window)
        });
        Self {
            until: now + window,
            window,
        }
    }

    /// Whether the wait ended more than a longest wait ago, so that the maps stay bounded by the
    /// peers refused lately.
    fn is_forgotten(&self, now: Instant) -> bool {
        Self::ladder().is_forgotten(now.saturating_duration_since(self.until))
    }
}

impl RefusalBackoff {
    pub(crate) fn note(&mut self, peer: EndpointId, now: Instant) {
        self.by_peer.retain(|_, wait| !wait.is_forgotten(now));
        let previous = self.by_peer.get(&peer).copied();
        self.by_peer.insert(peer, Backoff::after(previous, now));
    }

    pub(crate) fn on_cooldown(&self, peer: &EndpointId, now: Instant) -> bool {
        let runs = |wait: Option<Backoff>| wait.is_some_and(|wait| now < wait.until);
        // Only the multihop transport turns an offer away as not a neighbor.
        #[cfg(any(feature = "multihop", test))]
        if runs(self.strangers.get(peer).and_then(|stranger| stranger.wait)) {
            return true;
        }
        runs(self.by_peer.get(peer).copied())
    }

    pub(crate) fn forget(&mut self, peer: &EndpointId) {
        self.by_peer.remove(peer);
        #[cfg(any(feature = "multihop", test))]
        self.strangers.remove(peer);
    }

    /// Forget every turn-away as not a neighbor, and the wait that a second one earned. The wait of a
    /// refusal at the cap stays.
    #[cfg(any(feature = "multihop", test))]
    pub(crate) fn forget_strangers(&mut self) {
        self.strangers.clear();
    }

    /// `peer` turned an offer away as not a neighbor: its underlay does not hold our link vector
    /// yet. Whether the offer is tried again soon. The first turn-away in a row is a race of two
    /// vectors that cross, and the next offer wins it. A second one in a row (the earlier one is
    /// not older than the longest wait) waits, and the wait grows as the one of a refusal at the cap.
    #[cfg(any(feature = "multihop", test))]
    pub(crate) fn note_stranger(&mut self, peer: EndpointId, now: Instant) -> bool {
        self.strangers
            .retain(|_, stranger| !stranger.is_forgotten(now));
        let known = self.strangers.get(&peer).copied();
        let is_first = !known.is_some_and(|stranger| stranger.is_recent(now));
        let earned = known.and_then(|stranger| stranger.wait);
        let wait = if is_first {
            earned
        } else {
            Some(Backoff::after(earned, now))
        };
        self.strangers.insert(peer, Stranger { at: now, wait });
        is_first
    }
}
