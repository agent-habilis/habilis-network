//! The wait before a peer that refused a graft is asked again.
//!
//! A `Neighbor` request is low priority: a peer with a full active view refuses it and says
//! nothing. The engine sees no refusal, only that no `NeighborUp` came. A node that arrives late
//! then asks the same full peers every alive tick, and each ask costs a connection. This type
//! reads the silence as the answer: a request that brought no link in
//! [`GRAFT_REFUSED_AFTER`] was refused, and the peer is left alone for a wait that doubles
//! with each refusal in a row.
//!
//! Every graft is held by it, the `PeerInfo` graft too: a request that goes out during the wait
//! would otherwise end in silence again and double the step by itself. A starved node still asks
//! every peer when its fallback is due, once per `STARVED`: those asks are expected.
//!
//! The backoff is one-sided on purpose. A peer that frees a slot asks us itself, so a wait of
//! 15 minutes is not a risk to liveness. It is kept apart from the refusals of session offers
//! (`RefusalBackoff` in `admission.rs`) and from the eviction backoff (`EvictionBackoff` in
//! `ceiling.rs`): those are other protocols with other causes.
//!
//! The starved fallback, a `Join` once per `STARVED`, ignores this backoff. A `Join` is
//! never refused. It is also the only way out when a peer holds a tombstone for this node (it saw a
//! `Disconnect` with `left = true`): such a peer refuses every `Neighbor` request for ever, so the
//! backoff alone would leave the node without that peer for good.

use std::collections::HashMap;
use std::time::Duration;

use iroh::EndpointId;

use super::backoff_ladder;
use crate::util::clock::Instant;
use crate::util::jitter::{self, JitterFraction, Spread};
use crate::util::tuning::{GRAFT_BACKOFF_FIRST, GRAFT_BACKOFF_MAX, GRAFT_REFUSED_AFTER, STARVED};

/// The jitter on a wait, as a fraction either way, so that the nodes that were refused together
/// do not ask again together.
const JITTER: JitterFraction = JitterFraction::new(0.2);

#[derive(Debug, Clone, Copy)]
struct Entry {
    /// When the first `Neighbor` request of the open ask went out and no answer was read yet.
    asked_at: Option<Instant>,
    /// Until when the peer is left alone.
    until: Option<Instant>,
    /// When the last refusal was read. It counts as a refusal for `STARVED` ([`GraftBackoff::has_refusal`]).
    refused_at: Option<Instant>,
    /// The wait that the next refusal earns, before the jitter.
    step: Duration,
}

#[derive(Debug, Default, Clone)]
pub(crate) struct GraftBackoff {
    by_peer: HashMap<EndpointId, Entry>,
}

impl GraftBackoff {
    /// A `Neighbor` request went out to `peer` at `now`.
    ///
    /// A request during the wait is not recorded: its silence is no new refusal, and it must not
    /// double the step. A request while an earlier one is still open keeps the time of the first.
    ///
    /// A peer that was quiet for longer than the longest wait starts again at the first wait.
    pub(crate) fn asked(&mut self, peer: EndpointId, now: Instant) {
        let first = GRAFT_BACKOFF_FIRST;
        let longest = GRAFT_BACKOFF_MAX;
        let entry = self.by_peer.entry(peer).or_insert(Entry {
            asked_at: None,
            until: None,
            refused_at: None,
            step: first,
        });
        if entry.until.is_some_and(|until| now < until) {
            return;
        }
        if entry.until.is_some_and(|until| {
            backoff_ladder::Ladder::new(longest).is_forgotten(now.saturating_duration_since(until))
        }) {
            entry.step = first;
            entry.until = None;
            entry.refused_at = None;
        }
        // An ask that no link answered yet is one question: a new ask of the same peer does not
        // restart its clock, or a peer that is asked again before `GRAFT_REFUSED_AFTER` ends is
        // never read as refused.
        entry.asked_at.get_or_insert(now);
    }

    /// Read the answers: every peer that was asked at least [`GRAFT_REFUSED_AFTER`] ago and
    /// is not linked refused. `spread` is in `-1.0..=1.0` and scales the jitter of the wait.
    /// Returns the peers that were read as refusing now, with their wait.
    pub(crate) fn settle(
        &mut self,
        now: Instant,
        is_linked: impl Fn(&EndpointId) -> bool,
        spread: Spread,
    ) -> Vec<(EndpointId, Duration)> {
        let mut refused = Vec::new();
        let refused_after = GRAFT_REFUSED_AFTER;
        let longest = GRAFT_BACKOFF_MAX;
        for (peer, entry) in &mut self.by_peer {
            let Some(asked_at) = entry.asked_at else {
                continue;
            };
            if is_linked(peer) {
                entry.asked_at = None;
            } else if now.saturating_duration_since(asked_at) >= refused_after {
                let wait = jitter::jittered(entry.step, JITTER, spread);
                entry.until = Some(now + wait);
                entry.refused_at = Some(now);
                entry.step = backoff_ladder::Ladder::new(longest).doubled(entry.step);
                entry.asked_at = None;
                refused.push((*peer, wait));
            }
        }
        refused
    }

    /// How many peers the backoff holds a record of. A record stays until the link to its peer comes
    /// up or the peer has a new address, so this is the gauge of a collection that lives as long as
    /// the node.
    pub(crate) fn len(&self) -> usize {
        self.by_peer.len()
    }

    /// Whether a peer refused a `Neighbor` request within the last `STARVED` before `now`. An
    /// older refusal does not count: the peer may have a free slot now, and its wait can be longer
    /// than `STARVED`, so the record that outlives it would hold the answer true for ever. A link
    /// to the peer, or a new address of it, drops the record ([`Self::reset`]).
    pub(crate) fn has_refusal(&self, now: Instant) -> bool {
        self.by_peer.values().any(|entry| {
            entry
                .refused_at
                .is_some_and(|at| now.saturating_duration_since(at) < STARVED)
        })
    }

    /// Whether `peer` is left alone at `now`.
    pub(crate) fn is_blocked(&self, peer: &EndpointId, now: Instant) -> bool {
        self.by_peer
            .get(peer)
            .and_then(|entry| entry.until)
            .is_some_and(|until| now < until)
    }

    /// The link to `peer` came up, or the peer has a new address: it did not refuse, or it is not
    /// the peer that refused. The wait starts over.
    pub(crate) fn reset(&mut self, peer: EndpointId) {
        self.by_peer.remove(&peer);
    }

    /// An outage was found. In an outage each peer is silent, so the silence was no refusal: no wait and no open ask
    /// of before counts.
    pub(crate) fn clear(&mut self) {
        self.by_peer.clear();
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::{Duration, EndpointId, GRAFT_BACKOFF_MAX, GraftBackoff, Instant};
    use crate::testing;
    use crate::util::jitter::Spread;

    fn at(start: Instant, secs: u64) -> Instant {
        start + Duration::from_secs(secs)
    }

    fn unlinked(_: &EndpointId) -> bool {
        false
    }

    /// A request that brought no link in 20 s was refused, and the peer is left alone for 60 s.
    #[test]
    fn a_refused_request_blocks_the_peer_for_a_minute() {
        let _guard = ::habilis_network_test_tracing::init();
        let (start, peer) = (Instant::now(), testing::endpoint_id(1));
        let mut backoff = GraftBackoff::default();
        backoff.asked(peer, start);

        backoff.settle(at(start, 19), unlinked, Spread::ZERO);
        assert!(
            !backoff.is_blocked(&peer, at(start, 19)),
            "not yet read as refused"
        );

        backoff.settle(at(start, 21), unlinked, Spread::ZERO);
        assert!(
            backoff.is_blocked(&peer, at(start, 21 + 59)),
            "a refused request blocks the peer for a minute"
        );
        assert!(
            !backoff.is_blocked(&peer, at(start, 21 + 61)),
            "the block lifts after a minute"
        );
        assert!(
            !backoff.is_blocked(&testing::endpoint_id(2), at(start, 22)),
            "only that peer"
        );
    }

    /// Each refusal in a row doubles the wait, up to 15 minutes.
    #[test]
    fn each_refusal_in_a_row_doubles_the_wait_up_to_fifteen_minutes() {
        let _guard = ::habilis_network_test_tracing::init();
        let (start, peer) = (Instant::now(), testing::endpoint_id(1));
        let mut backoff = GraftBackoff::default();
        let mut now = start;
        let mut waits = Vec::new();
        for _ in 0..7 {
            backoff.asked(peer, now);
            now = at(now, 21);
            backoff.settle(now, unlinked, Spread::ZERO);
            let mut wait = 0;
            while backoff.is_blocked(&peer, at(now, wait)) {
                wait += 1;
            }
            waits.push(wait);
            now = at(now, wait);
        }
        assert_eq!(
            waits,
            [60, 120, 240, 480, 900, 900, 900],
            "each refusal in a row doubles the wait up to fifteen minutes"
        );
    }

    /// A link that comes up, even 15 s after the request, is not a refusal: the wait starts over.
    #[test]
    fn a_link_that_comes_up_after_the_request_is_not_backed_off() {
        let _guard = ::habilis_network_test_tracing::init();
        let (start, peer) = (Instant::now(), testing::endpoint_id(1));
        let mut backoff = GraftBackoff::default();
        backoff.asked(peer, start);
        backoff.reset(peer);

        backoff.settle(at(start, 40), unlinked, Spread::ZERO);
        assert!(
            !backoff.is_blocked(&peer, at(start, 40)),
            "a link that comes up after the request is not backed off"
        );
    }

    /// A peer that is linked when the answers are read did not refuse, whatever order the events
    /// came in.
    #[test]
    fn a_linked_peer_is_not_read_as_a_refusal() {
        let _guard = ::habilis_network_test_tracing::init();
        let (start, peer) = (Instant::now(), testing::endpoint_id(1));
        let linked: HashSet<EndpointId> = [peer].into();
        let mut backoff = GraftBackoff::default();
        backoff.asked(peer, start);

        backoff.settle(at(start, 30), |id| linked.contains(id), Spread::ZERO);
        assert!(
            !backoff.is_blocked(&peer, at(start, 30)),
            "a linked peer is not read as a refusal"
        );
    }

    /// The link coming up, or a new address, takes the doubled wait back to a minute.
    #[test]
    fn a_reset_starts_the_wait_over() {
        let _guard = ::habilis_network_test_tracing::init();
        let (start, peer) = (Instant::now(), testing::endpoint_id(1));
        let mut backoff = GraftBackoff::default();
        backoff.asked(peer, start);
        backoff.settle(at(start, 21), unlinked, Spread::ZERO);
        backoff.asked(peer, at(start, 90));
        backoff.settle(at(start, 111), unlinked, Spread::ZERO);
        assert!(
            backoff.is_blocked(&peer, at(start, 111 + 100)),
            "the second wait is 120 s"
        );

        backoff.reset(peer);
        assert!(
            !backoff.is_blocked(&peer, at(start, 111 + 100)),
            "a reset lifts the block at once"
        );
        backoff.asked(peer, at(start, 300));
        backoff.settle(at(start, 321), unlinked, Spread::ZERO);
        assert!(
            backoff.is_blocked(&peer, at(start, 321 + 59)),
            "a reset starts a new wait from its first step"
        );
        assert!(
            !backoff.is_blocked(&peer, at(start, 321 + 61)),
            "back to 60 s"
        );
    }

    /// The wait has a jitter of 20 percent either way.
    #[test]
    fn the_wait_has_a_jitter_of_twenty_percent() {
        let _guard = ::habilis_network_test_tracing::init();
        let (start, peer) = (Instant::now(), testing::endpoint_id(1));
        for (spread, secs) in [(-1.0, 48), (1.0, 72)] {
            let mut backoff = GraftBackoff::default();
            backoff.asked(peer, start);
            backoff.settle(at(start, 21), unlinked, Spread::new(spread));
            assert!(
                backoff.is_blocked(&peer, at(start, 21 + secs - 1)),
                "spread {spread}"
            );
            assert!(
                !backoff.is_blocked(&peer, at(start, 21 + secs + 1)),
                "spread {spread}"
            );
        }
    }

    /// An ask that no link answered is one question. A peer that is asked again at each alive
    /// tick (15 s) is read as refused 20 s after the first ask, not after the last one: a clock
    /// that restarts with each ask never reaches 20 s, and a silent peer is never read as refused.
    #[test]
    fn an_ask_repeated_each_tick_is_read_as_refused_twenty_seconds_after_the_first() {
        let _guard = ::habilis_network_test_tracing::init();
        let (start, peer) = (Instant::now(), testing::endpoint_id(1));
        let mut backoff = GraftBackoff::default();
        for tick in 0..=2_u64 {
            let now = at(start, tick * 15);
            backoff.settle(now, unlinked, Spread::ZERO);
            backoff.asked(peer, now);
        }
        assert!(
            backoff.has_refusal(at(start, 30)),
            "the ask of t = 0 is 30 s old, with no link: refused"
        );
        assert!(
            backoff.is_blocked(&peer, at(start, 31)),
            "the refused peer waits"
        );
    }

    /// A request that goes out during the wait is not a new ask: its silence must not double the
    /// step, or an unlimited caller would extend the wait it should respect.
    #[test]
    fn an_ask_during_the_wait_does_not_extend_it() {
        let _guard = ::habilis_network_test_tracing::init();
        let (start, peer) = (Instant::now(), testing::endpoint_id(1));
        let mut backoff = GraftBackoff::default();
        backoff.asked(peer, start);
        backoff.settle(at(start, 21), unlinked, Spread::ZERO);
        backoff.asked(peer, at(start, 30));
        backoff.settle(at(start, 60), unlinked, Spread::ZERO);
        backoff.asked(peer, at(start, 21 + 61));
        backoff.settle(at(start, 21 + 61 + 21), unlinked, Spread::ZERO);
        assert!(
            backoff.is_blocked(&peer, at(start, 21 + 61 + 21 + 100)),
            "the second wait is 120 s"
        );
        assert!(
            !backoff.is_blocked(&peer, at(start, 21 + 61 + 21 + 121)),
            "an ask during the wait does not extend it"
        );
    }

    /// A peer that was quiet for longer than the longest wait starts again at the first wait.
    #[test]
    fn a_step_decays_after_a_quiet_time_longer_than_the_longest_wait() {
        let _guard = ::habilis_network_test_tracing::init();
        let (start, peer) = (Instant::now(), testing::endpoint_id(1));
        let mut backoff = GraftBackoff::default();
        let mut now = start;
        for _ in 0..4 {
            backoff.asked(peer, now);
            now = at(now, 21);
            backoff.settle(now, unlinked, Spread::ZERO);
            now = at(now, 500);
        }
        // The wait of 480 s ended long ago.
        now += GRAFT_BACKOFF_MAX + Duration::from_secs(1);
        backoff.asked(peer, now);
        backoff.settle(at(now, 21), unlinked, Spread::ZERO);
        assert!(
            backoff.is_blocked(&peer, at(now, 21 + 59)),
            "a step decays after a quiet time longer than the longest wait"
        );
        assert!(!backoff.is_blocked(&peer, at(now, 21 + 61)), "back to 60 s");
    }

    /// A refusal is read once: the same silence does not extend the wait.
    #[test]
    fn a_refusal_is_read_once() {
        let _guard = ::habilis_network_test_tracing::init();
        let (start, peer) = (Instant::now(), testing::endpoint_id(1));
        let mut backoff = GraftBackoff::default();
        backoff.asked(peer, start);
        backoff.settle(at(start, 21), unlinked, Spread::ZERO);
        backoff.settle(at(start, 40), unlinked, Spread::ZERO);
        backoff.settle(at(start, 70), unlinked, Spread::ZERO);
        assert!(
            !backoff.is_blocked(&peer, at(start, 21 + 61)),
            "a refusal is read once"
        );
    }
}
