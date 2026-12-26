//! Which later rung of the relay ladder a holder asks next.
//!
//! A relay that is full keeps its clients and refuses new ones. A joiner that it refuses goes to the
//! next rung that takes it, finds nobody there and claims the rendezvous. It cannot reach the first
//! relay, so only the holder on that relay can find the joiner. The holder asks the rungs after its
//! own, one for each ask. The rungs below its own need no ask: a member on a later rung returns to a
//! lower one by itself (`RELAY_RETURN_PROBE_INTERVAL`).

use std::collections::HashSet;

use iroh::{EndpointId, RelayUrl};

use super::{Ask, ProbePurpose};
use crate::lookup::Generation;
use crate::util::clock::Instant;
use crate::util::tuning::LATER_RUNG_ASK_INTERVAL;

/// The asks of a holder on the later rungs. The default is a member that holds nothing: its first
/// ask comes one interval after it holds.
#[derive(Debug)]
pub(crate) struct LaterRungs {
    generation: Generation,
    next: Option<Instant>,
    round: usize,
    asked: Option<RelayUrl>,
    ladder: Vec<RelayUrl>,
    /// The holders whose link is a `Join` that still waits for a path. They end with the holding, as
    /// all of this does.
    pub(crate) join_wanted: HashSet<EndpointId>,
}

impl Default for LaterRungs {
    fn default() -> Self {
        Self {
            generation: Generation::next(),
            next: None,
            round: 0,
            asked: None,
            ladder: Vec::new(),
            join_wanted: HashSet::new(),
        }
    }
}

impl LaterRungs {
    /// The ask whose answer goes to these.
    pub(crate) fn ask(&self) -> Ask {
        Ask {
            purpose: ProbePurpose::OfLaterRung,
            state: self.generation,
        }
    }

    /// The rung to ask at `now`, for a holder on `own`. `None` when no ask is due, or when no rung
    /// comes after `own`. A rung that is returned counts as asked.
    pub(crate) fn take_due(
        &mut self,
        ladder: &[RelayUrl],
        own: Option<&RelayUrl>,
        now: Instant,
    ) -> Option<RelayUrl> {
        let next = *self.next.get_or_insert(now + LATER_RUNG_ASK_INTERVAL);
        if now < next {
            return None;
        }
        self.next = Some(now + LATER_RUNG_ASK_INTERVAL);
        let rung = later_rung(ladder, own?, self.round)?.clone();
        self.round = self.round.wrapping_add(1);
        self.asked = Some(rung.clone());
        self.ladder = ladder.to_vec();
        Some(rung)
    }

    /// The ladder of the ask that was made last: the relays that the members of the mesh share.
    pub(crate) fn ladder(&self) -> &[RelayUrl] {
        &self.ladder
    }

    /// The rung of the ask that was answered.
    pub(crate) fn take_asked(&mut self) -> Option<RelayUrl> {
        self.asked.take()
    }
}

/// The rung that the ask number `round` goes to: the rung after `own` on every other ask, because a
/// joiner that `own` refused is there in most cases, and the rungs after that one in turn on the
/// asks between.
fn later_rung<'ladder, Rung: PartialEq>(
    ladder: &'ladder [Rung],
    own: &Rung,
    round: usize,
) -> Option<&'ladder Rung> {
    let position = ladder.iter().position(|rung| rung == own)?;
    let (nearest, rest) = ladder.get(position + 1..)?.split_first()?;
    if round.is_multiple_of(2) || rest.is_empty() {
        return Some(nearest);
    }
    rest.get((round / 2) % rest.len())
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use iroh::RelayUrl;

    use super::{LaterRungs, later_rung};
    use crate::util::clock::Instant;
    use crate::util::tuning::LATER_RUNG_ASK_INTERVAL;

    fn rungs_asked(ladder: &[u8], own: u8, rounds: usize) -> Vec<Option<u8>> {
        (0..rounds)
            .map(|round| later_rung(ladder, &own, round).copied())
            .collect()
    }

    #[test]
    fn every_other_ask_goes_to_the_next_rung_and_the_others_take_turns() {
        let _guard = ::habilis_network_test_tracing::init();
        let asked = rungs_asked(&[0, 1, 2, 3], 0, 6);
        assert_eq!(
            asked,
            [Some(1), Some(2), Some(1), Some(3), Some(1), Some(2)],
            "rung 1 on every other ask, rungs 2 and 3 in turn"
        );
    }

    #[test]
    fn a_holder_never_asks_its_own_rung_or_a_lower_one() {
        let _guard = ::habilis_network_test_tracing::init();
        assert_eq!(rungs_asked(&[0, 1, 2], 1, 3), [Some(2); 3], "only rung 2");
        assert_eq!(rungs_asked(&[0, 1, 2], 2, 2), [None; 2], "the last rung");
        assert_eq!(
            rungs_asked(&[0, 1, 2], 9, 2),
            [None; 2],
            "not on the ladder"
        );
        assert_eq!(rungs_asked(&[0], 0, 2), [None; 2], "a ladder of one rung");
    }

    #[test]
    fn the_first_ask_comes_one_interval_after_the_claim_and_then_one_for_each_interval() {
        let _guard = ::habilis_network_test_tracing::init();
        let urls = ["https://a.example/", "https://b.example/"];
        let ladder: [RelayUrl; 2] = urls.map(|url| {
            let rung: RelayUrl = url.parse().expect("a literal https URL parses");
            rung
        });
        let start = Instant::now();
        let just_before = LATER_RUNG_ASK_INTERVAL.saturating_sub(Duration::from_millis(1));
        let mut rungs = LaterRungs::default();
        let mut ask = |at: Instant| rungs.take_due(&ladder, ladder.first(), at);

        assert_eq!(ask(start), None, "the claim is new");
        assert_eq!(ask(start + just_before), None, "the interval still runs");
        let first = start + LATER_RUNG_ASK_INTERVAL;
        assert_eq!(ask(first).as_ref(), ladder.get(1), "the first ask is due");
        assert_eq!(ask(first + just_before), None, "one ask for each interval");
        assert_eq!(
            ask(first + LATER_RUNG_ASK_INTERVAL).as_ref(),
            ladder.get(1),
            "the second ask is due"
        );
        assert_eq!(rungs.take_asked().as_ref(), ladder.get(1), "the asked rung");
        assert_eq!(rungs.take_asked(), None, "an answer is read once");
    }
}
