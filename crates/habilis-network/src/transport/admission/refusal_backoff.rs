//! What the ended rounds with each peer said, and how long our next offer to it waits.

use std::collections::HashMap;

use iroh::EndpointId;

use super::{LastRound, NewRest, RoundEvent};
use crate::util::clock::Instant;

/// How long to leave a peer alone after a round that ended with no session, and how that grows.
///
/// Without a wait the retry tick re-offers every 30s to a peer that is at its cap, and every refused round
/// still costs *us* a full candidate-gathering budget before the refusal
/// arrives. The wait is per peer: the first refusal waits
/// [`tuning::CAP_REFUSAL_COOLDOWN`](crate::util::tuning::CAP_REFUSAL_COOLDOWN), each further one in a row doubles
/// it up to [`tuning::CAP_REFUSAL_COOLDOWN_MAX`](crate::util::tuning::CAP_REFUSAL_COOLDOWN_MAX), and a success
/// resets it. One rule serves both kinds of peer: the rendezvous frees a slot soon after, so
/// the first short wait finds it, while a member whose sessions are all busy
/// gossip links does not, and the wait grows to a size that makes the cost of a
/// refused round small.
///
/// A round that failed for no reason that lasts makes the peer rest only, see [`LastRound`].
///
/// An entry lives as long as its peer is a member: [`Self::retain`] and [`Self::forget`] are the 2 ends of it.
#[derive(Debug, Default, Clone)]
pub(crate) struct RefusalBackoff {
    by_peer: HashMap<EndpointId, EndedRounds>,
    /// This node makes no offer from this table, so nothing reads how a round ended, and no entry is kept.
    answers_only: bool,
}

/// What the ended rounds with one peer left: 2 facts, and each one ends for reasons of its own.
#[derive(Debug, Clone, Copy)]
struct EndedRounds {
    /// When the last one ended, whatever its end. It is the place of the peer in the order of our offers, so nothing
    /// takes it back: a peer that looked untried again would come before the peers that wait for their turn.
    last_end: Instant,
    /// What they said, as long as that counts.
    said: Option<LastRound>,
}

impl RefusalBackoff {
    /// The table of a node that answers offers and makes none.
    pub(crate) fn of_an_answerer() -> Self {
        Self {
            answers_only: true,
            ..Self::default()
        }
    }

    /// What the last round with `peer` says at `now`. Every read goes through it, so that no read sees a word that a
    /// transition at the same time does not see.
    fn last(&self, peer: &EndpointId, now: Instant) -> Option<LastRound> {
        let said = self.by_peer.get(peer).and_then(|rounds| rounds.said);
        LastRound::next(said, RoundEvent::TimePassed, now)
    }

    /// A round with `peer` ended at `now`, and `said` is what counts from now on. Gives what counts. The one writer
    /// of the end.
    fn end_round(
        &mut self,
        peer: EndpointId,
        said: Option<LastRound>,
        now: Instant,
    ) -> Option<LastRound> {
        if self.answers_only {
            return None;
        }
        let last_end = now;
        self.by_peer.insert(peer, EndedRounds { last_end, said });
        said
    }

    /// A round with `peer` ended at `now`, as `event` says.
    fn round_ended(
        &mut self,
        peer: EndpointId,
        event: RoundEvent,
        now: Instant,
    ) -> Option<LastRound> {
        let said = LastRound::next(self.last(&peer, now), event, now);
        self.end_round(peer, said, now)
    }

    /// `event` happened to `peer`, and it is no end of a round.
    fn apply(&mut self, peer: EndpointId, event: RoundEvent, now: Instant) {
        if let Some(rounds) = self.by_peer.get_mut(&peer) {
            rounds.said = LastRound::next(rounds.said, event, now);
        }
    }

    /// `event` happened to every peer, and it is no end of a round.
    fn apply_to_all(&mut self, event: RoundEvent, now: Instant) {
        for rounds in self.by_peer.values_mut() {
            rounds.said = LastRound::next(rounds.said, event, now);
        }
    }

    /// When the last round with `peer` ended, whatever its end. `None` for a peer that no round was tried with.
    pub(crate) fn last_end(&self, peer: &EndpointId) -> Option<Instant> {
        self.by_peer.get(peer).map(|rounds| rounds.last_end)
    }

    /// Keep the entries of the peers that `is_member` names.
    pub(crate) fn retain(&mut self, is_member: impl Fn(&EndpointId) -> bool) {
        self.by_peer.retain(|peer, _| is_member(peer));
    }

    /// A round with `peer` ended in a session: see [`LastRound::Session`].
    pub(crate) fn note_session(&mut self, peer: EndpointId, now: Instant) {
        self.round_ended(peer, RoundEvent::SessionAttached, now);
    }

    /// The peers whose last round ended in a session with an end that was not told yet, and when each one attached.
    pub(crate) fn with_session(&self) -> impl Iterator<Item = (EndpointId, Instant)> {
        self.by_peer
            .iter()
            .filter_map(|(peer, rounds)| Some((*peer, rounds.said?.session_since()?)))
    }

    /// The session of `peer` ended. Gives the rest when one starts now, as [`Self::note_failed`] does.
    pub(crate) fn session_ended(&mut self, peer: EndpointId, now: Instant) -> Option<NewRest> {
        self.apply(peer, RoundEvent::SessionEnded, now);
        match self.last(&peer, now) {
            Some(last @ LastRound::Failed { since, window, .. }) if last.rests() => {
                Some(NewRest { since, window })
            }
            Some(
                LastRound::Failed { .. }
                | LastRound::TurnedAway { .. }
                | LastRound::Refused { .. }
                | LastRound::Session { .. },
            )
            | None => None,
        }
    }

    /// `peer` refused our offer at its cap.
    pub(crate) fn note(&mut self, peer: EndpointId, now: Instant) {
        self.round_ended(peer, RoundEvent::CapRefused, now);
    }

    /// A round with `peer` failed for no reason that lasts. Gives the rest when one starts now: the caller ends it
    /// with [`Self::end_rest`].
    pub(crate) fn note_failed(&mut self, peer: EndpointId, now: Instant) -> Option<NewRest> {
        let rested = self.rests(&peer, now);
        match self.round_ended(peer, RoundEvent::Failed, now) {
            Some(last @ LastRound::Failed { since, window, .. }) if last.rests() && !rested => {
                Some(NewRest { since, window })
            }
            Some(
                LastRound::Failed { .. }
                | LastRound::TurnedAway { .. }
                | LastRound::Refused { .. }
                | LastRound::Session { .. },
            )
            | None => None,
        }
    }

    /// The rest of `peer` that started at `since` ended.
    pub(crate) fn end_rest(&mut self, peer: EndpointId, since: Instant, now: Instant) {
        self.apply(peer, RoundEvent::RestEnded { since }, now);
    }

    /// `peer` turned an offer away as not a neighbor: its underlay does not hold our link vector
    /// yet. Whether the offer is tried again soon: only the first time in a row.
    #[cfg(any(feature = "multihop", test))]
    pub(crate) fn note_stranger(&mut self, peer: EndpointId, now: Instant) -> bool {
        self.round_ended(peer, RoundEvent::TurnedAway, now)
            .is_some_and(|last| !last.waits(now))
    }

    /// Our link vector went out, to every peer: it is what those that turned us away lacked.
    #[cfg(any(feature = "multihop", test))]
    pub(crate) fn forget_strangers(&mut self, now: Instant) {
        self.apply_to_all(RoundEvent::VectorSent, now);
    }

    /// The network of this node changed: see [`RoundEvent::NetworkChanged`].
    pub(crate) fn network_changed(&mut self, now: Instant) {
        self.apply_to_all(RoundEvent::NetworkChanged, now);
    }

    /// `peer` names another address: see [`RoundEvent::PeerMoved`]. Whether that ended its rest.
    pub(crate) fn peer_moved(&mut self, peer: EndpointId, now: Instant) -> bool {
        let rested = self.rests(&peer, now);
        self.apply(peer, RoundEvent::PeerMoved, now);
        rested && !self.rests(&peer, now)
    }

    /// Another node holds the identity of `peer`, or its endpoint is released: no round was tried with it.
    pub(crate) fn forget(&mut self, peer: &EndpointId) {
        self.by_peer.remove(peer);
    }

    /// Whether our next offer to `peer` still waits at `now`.
    pub(crate) fn on_cooldown(&self, peer: &EndpointId, now: Instant) -> bool {
        self.last(peer, now).is_some_and(|last| last.waits(now))
    }

    /// Whether `peer` rests after a round that failed: the pass at the end of a round leaves it out.
    pub(crate) fn rests(&self, peer: &EndpointId, now: Instant) -> bool {
        self.last(peer, now).is_some_and(|last| last.rests())
    }

    /// Whether a round with `peer` ended with no session since it started over, and not so long ago that it says
    /// nothing any more.
    pub(crate) fn has_failed(&self, peer: &EndpointId, now: Instant) -> bool {
        self.last(peer, now).is_some_and(|last| last.has_failed())
    }

    /// How many peers have an entry.
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.by_peer.len()
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use std::collections::HashMap;
    use std::time::Duration;

    use proptest::prelude::{Just, Strategy};
    use proptest::{collection, prop_assert, prop_assert_eq, prop_oneof, proptest};

    use super::{NewRest, RefusalBackoff};
    use crate::util::clock::Instant;
    use crate::util::tuning;
    use crate::{proptest_support, testing};

    /// What a row of events does to the map.
    #[derive(Debug, Clone, Copy)]
    enum Step {
        CapRefused,
        Failed,
        TurnedAway,
        VectorSent,
        RestEnded,
        NetworkChanged,
        PeerMoved,
        StartedOver,
        Session,
    }

    /// A peer, what happens to it, and how many seconds after the step before.
    fn arb_step() -> impl Strategy<Value = (u8, Step, u64)> {
        let step = prop_oneof![
            Just(Step::CapRefused),
            Just(Step::Failed),
            Just(Step::TurnedAway),
            Just(Step::VectorSent),
            Just(Step::RestEnded),
            Just(Step::NetworkChanged),
            Just(Step::PeerMoved),
            Just(Step::StartedOver),
            Just(Step::Session),
        ];
        (0_u8..6, step, prop_oneof![0_u64..3, 0_u64..400])
    }

    /// A rest that nobody ended is over at the limit, and a failure after it starts a rest of its own, which its
    /// caller has to end.
    #[test]
    fn a_failure_after_a_rest_that_nobody_ended_starts_a_new_rest() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut backoff = RefusalBackoff::default();
        let peer = testing::endpoint_id(1);
        let first = Instant::now();
        let later = first + tuning::CAP_REFUSAL_COOLDOWN_MAX;
        let first_rest = backoff.note_failed(peer, first);
        let window = tuning::FAILED_ROUND_RETRY;
        assert_eq!(
            first_rest,
            Some(NewRest {
                since: first,
                window
            }),
            "the first failure starts a rest"
        );
        assert!(backoff.rests(&peer, first), "the peer rests");
        assert!(
            !backoff.rests(&peer, later),
            "the rest is over at the limit"
        );

        let second_rest = backoff.note_failed(peer, later);
        assert_eq!(
            second_rest,
            Some(NewRest {
                since: later,
                window
            }),
            "the failure starts a rest of its own"
        );
        backoff.end_rest(peer, later, later);

        assert!(!backoff.rests(&peer, later), "the second rest ended");
    }

    proptest! {
        #![proptest_config(proptest_support::config())]

        /// Whatever the order of the events: a peer that started over has no entry, a failed round never ends or
        /// shortens a wait, and the place of each peer in the order of the offers is the end of its last round. An
        /// event between 2 rounds, a session, or time gives no peer another place.
        #[test]
        fn prop_any_row_of_events_keeps_the_place_of_each_peer_and_the_waits_whole(
            steps in collection::vec(arb_step(), 1..60),
        ) {
            let _guard = ::habilis_network_test_tracing::init();
            let mut backoff = RefusalBackoff::default();
            let mut rests: HashMap<u8, Instant> = HashMap::new();
            let mut last_end: HashMap<u8, Instant> = HashMap::new();
            let mut now = Instant::now();
            for (number, step, after) in steps {
                now += Duration::from_secs(after);
                let peer = testing::endpoint_id(number);
                let half = now + tuning::CAP_REFUSAL_COOLDOWN / 2;
                let waited = (backoff.on_cooldown(&peer, now), backoff.on_cooldown(&peer, half));
                match step {
                    Step::CapRefused => {
                        backoff.note(peer, now);
                        prop_assert!(backoff.on_cooldown(&peer, now), "a refusal at the cap makes us wait");
                    }
                    Step::Failed => {
                        if let Some(rest) = backoff.note_failed(peer, now) {
                            let bounds = tuning::FAILED_ROUND_RETRY..=tuning::FAILED_ROUND_RETRY_MAX;
                            prop_assert!(bounds.contains(&rest.window), "a rest is as long as {:?}", rest.window);
                            rests.insert(number, rest.since);
                        }
                        let waits = (backoff.on_cooldown(&peer, now), backoff.on_cooldown(&peer, half));
                        prop_assert_eq!(waits, waited, "a failed round leaves the wait as it is");
                        prop_assert!(backoff.has_failed(&peer, now), "the round is remembered");
                    }
                    Step::TurnedAway => {
                        let soon = backoff.note_stranger(peer, now);
                        prop_assert_eq!(soon, !backoff.on_cooldown(&peer, now), "either soon, or a wait");
                    }
                    Step::VectorSent => backoff.forget_strangers(now),
                    Step::RestEnded => {
                        if let Some(since) = rests.remove(&number) {
                            backoff.end_rest(peer, since, now);
                            prop_assert!(!backoff.rests(&peer, now), "the rest that ended is over");
                        }
                    }
                    Step::NetworkChanged => {
                        backoff.network_changed(now);
                        prop_assert!(!backoff.rests(&peer, now), "the paths of before make nobody rest");
                        prop_assert_eq!(backoff.on_cooldown(&peer, now), waited.0, "a refusal stays");
                    }
                    Step::PeerMoved => {
                        let rested = backoff.rests(&peer, now);
                        let ended = backoff.peer_moved(peer, now);
                        prop_assert_eq!(ended, rested && !backoff.rests(&peer, now), "it says what it did");
                        prop_assert!(!backoff.peer_moved(peer, now), "a second move ends nothing");
                        prop_assert_eq!(backoff.on_cooldown(&peer, now), waited.0, "a refusal stays");
                    }
                    Step::StartedOver => {
                        backoff.forget(&peer);
                        let left = (
                            backoff.has_failed(&peer, now),
                            backoff.rests(&peer, now),
                            backoff.on_cooldown(&peer, now),
                        );
                        prop_assert_eq!(left, (false, false, false), "nothing is left");
                    }
                    Step::Session => {
                        backoff.note_session(peer, now);
                        prop_assert!(!backoff.has_failed(&peer, now), "a session ends what the rounds said");
                    }
                }
                match step {
                    Step::CapRefused | Step::Failed | Step::TurnedAway | Step::Session => {
                        last_end.insert(number, now);
                    }
                    Step::StartedOver => {
                        last_end.remove(&number);
                    }
                    Step::VectorSent | Step::RestEnded | Step::NetworkChanged | Step::PeerMoved => {}
                }
                for other in 0..6 {
                    let place = backoff.last_end(&testing::endpoint_id(other));
                    prop_assert_eq!(place, last_end.get(&other).copied(), "the place of peer {}", other);
                }
            }
        }
    }
}
