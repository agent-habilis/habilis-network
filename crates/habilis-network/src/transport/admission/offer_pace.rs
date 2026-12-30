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

/// What the offer of a round changed in the row of its peer.
#[derive(Debug, Clone, Copy)]
pub(crate) enum PaceStep {
    /// The round made no step: an answer, or an offer that does not wait for the pace.
    NoStep,
    /// The round started the row.
    Started,
    /// The round moved the row on from this wait.
    MovedFrom(Backoff),
}

/// Each offer doubles the wait before the next one, whatever its end: a session that attaches and
/// fails at once must not start the row again. The row starts over after a session that lived for
/// [`WORKED`], or when a peer needed no offer for [`MAX`] after its wait.
#[derive(Debug, Default, Clone)]
pub(crate) struct OfferPace {
    by_peer: HashMap<EndpointId, Backoff>,
    /// When the session of the last offer attached, until its loss.
    attached: HashMap<EndpointId, Instant>,
}

/// Whether a session that attached at `at` worked, when it is lost at `now`.
fn has_worked(at: Instant, now: Instant) -> bool {
    now.saturating_duration_since(at) >= WORKED
}

impl OfferPace {
    pub(crate) fn waits(&self, peer: &EndpointId, now: Instant) -> bool {
        self.by_peer.get(peer).is_some_and(|row| now < row.until)
    }

    /// What [`Self::waits`] says after [`Self::lose`], with no change: the question of a pass that only plans.
    pub(crate) fn would_wait(&self, peer: &EndpointId, now: Instant) -> bool {
        let attached = self.attached.get(peer);
        self.waits(peer, now) && !attached.is_some_and(|at| has_worked(*at, now))
    }

    pub(crate) fn attach(&mut self, peer: EndpointId, now: Instant) {
        if self.by_peer.contains_key(&peer) {
            self.attached.insert(peer, now);
        }
    }

    /// The session with `peer` is gone. One that lived for [`WORKED`] ends the row.
    pub(crate) fn lose(&mut self, peer: &EndpointId, now: Instant) {
        if let Some(at) = self.attached.remove(peer)
            && has_worked(at, now)
        {
            self.by_peer.remove(peer);
        }
    }

    /// An offer goes out: the row goes 1 step forward. Gives what [`Self::put_back`] needs.
    pub(crate) fn note(&mut self, peer: EndpointId, now: Instant) -> PaceStep {
        self.by_peer
            .retain(|_, row| now.saturating_duration_since(row.until) < MAX);
        let before = self.by_peer.get(&peer).copied();
        let window = before.map_or(FIRST, |previous| (previous.window * 2).min(MAX));
        let until = now + window;
        self.by_peer.insert(peer, Backoff { until, window });
        self.attached
            .retain(|attached, _| self.by_peer.contains_key(attached));
        before.map_or(PaceStep::Started, PaceStep::MovedFrom)
    }

    /// The offer that made `step` gave way to the one of the peer, so it was not one more try: the row is again as it
    /// was before that offer. The peer paces the offer that won. A row that was forgotten in the meantime stays so.
    pub(crate) fn put_back(&mut self, peer: &EndpointId, step: PaceStep) {
        match step {
            PaceStep::NoStep => {}
            PaceStep::Started => {
                self.by_peer.remove(peer);
            }
            PaceStep::MovedFrom(before) => {
                if let Some(row) = self.by_peer.get_mut(peer) {
                    *row = before;
                }
            }
        }
    }

    pub(crate) fn due(&self, peer: &EndpointId) -> Option<Instant> {
        self.by_peer.get(peer).map(|row| row.until)
    }

    pub(crate) fn forget(&mut self, peer: &EndpointId) {
        self.by_peer.remove(peer);
        self.attached.remove(peer);
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::{OfferPace, PaceStep};
    use crate::util::clock::Instant;

    /// **An offer that gave way leaves the row as it was before it**, the wait and its end, whatever the length of the
    /// row: with no row, below the longest wait, and at the longest wait.
    #[test]
    fn an_offer_that_gave_way_leaves_the_row_as_it_was_before() {
        let peer = iroh::SecretKey::generate().public();
        for (offers, wait) in [
            (0, None),
            (1, Some(1)),
            (5, Some(16)),
            (6, Some(30)),
            (8, Some(30)),
        ] {
            let mut pace = OfferPace::default();
            let mut now = Instant::now();
            for _ in 0..offers {
                pace.note(peer, now);
                now = pace.due(&peer).expect("a row");
            }
            let row = |rows: &OfferPace| rows.by_peer.get(&peer).map(|row| (row.window, row.until));
            let before = row(&pace);
            assert_eq!(
                before.map(|(window, _)| window),
                wait.map(Duration::from_secs),
                "the row after {offers} offers"
            );

            let step = pace.note(peer, now + Duration::from_secs(2));
            pace.put_back(&peer, step);

            assert_eq!(
                row(&pace),
                before,
                "the row after {offers} offers and a crossed one"
            );
        }
    }

    /// The offers that failed before the crossed one still count: the row does not start over.
    #[test]
    fn an_offer_that_gave_way_takes_only_its_own_step_back() {
        let peer = iroh::SecretKey::generate().public();
        let mut pace = OfferPace::default();
        let started = Instant::now();
        pace.note(peer, started);
        let second = started + Duration::from_secs(1);
        let crossed = pace.note(peer, second);
        pace.put_back(&peer, PaceStep::NoStep);
        assert!(
            pace.waits(&peer, second),
            "a round that made no step takes one back"
        );

        pace.put_back(&peer, crossed);

        assert!(
            !pace.waits(&peer, second),
            "the crossed offer earned a wait"
        );
        pace.note(peer, second);
        let due = pace.due(&peer).expect("the row goes on");
        assert_eq!(
            due - second,
            Duration::from_secs(2),
            "the wait of the second offer"
        );
    }

    /// **The question of a plan has the answer of the admission**, which takes the loss of the session first, in each
    /// state of a row.
    #[test]
    fn the_question_of_a_plan_agrees_with_the_admission() {
        let peer = iroh::SecretKey::generate().public();
        let started = Instant::now();
        for (state, offers, attached, seconds, expected) in [
            ("no row", 0, false, 0, false),
            ("the wait runs", 6, false, 25, true),
            ("the wait is over", 6, false, 30, false),
            ("a session that did not work yet", 6, true, 19, true),
            ("a session that worked", 6, true, 20, false),
        ] {
            let mut pace = OfferPace::default();
            for _ in 0..offers {
                pace.note(peer, started);
            }
            if attached {
                pace.attach(peer, started);
            }
            let now = started + Duration::from_secs(seconds);
            let mut admission = pace.clone();
            admission.lose(&peer, now);

            assert_eq!(pace.would_wait(&peer, now), expected, "{state}: the plan");
            assert_eq!(
                admission.waits(&peer, now),
                expected,
                "{state}: the admission"
            );
        }
    }

    /// The row of a peer that left is gone, and an offer of before does not bring it back.
    #[test]
    fn an_offer_that_gave_way_brings_no_forgotten_row_back() {
        let peer = iroh::SecretKey::generate().public();
        let mut pace = OfferPace::default();
        let started = Instant::now();
        pace.note(peer, started);
        let crossed = pace.note(peer, started + Duration::from_secs(1));
        pace.forget(&peer);

        pace.put_back(&peer, crossed);

        assert!(pace.due(&peer).is_none(), "the row of before the leave");
    }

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
