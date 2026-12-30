//! What the ended rounds with one peer said.

use std::time::Duration;

use crate::transport::backoff_ladder::Ladder;
use crate::util::clock::Instant;
use crate::util::tuning;

/// What the last ended round with a peer said. A peer with no value has no failed round since its last session, or
/// since the last time that it started over.
///
/// [`next`](Self::next) is the one place that changes it. A peer starts over when it has a session, when another
/// node holds its identity, or when its endpoint is released: then the value goes, whatever it is. When the last round
/// ended is another fact, and it is not here: it stays for as long as the peer is a member.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LastRound {
    /// The round failed for no reason that lasts: ICE, signaling, or timeout.
    Failed {
        /// When the rest after the failure started.
        since: Instant,
        /// How long the rest is: the next one in a row is twice as long.
        window: Duration,
        /// Whether the rest still runs.
        rest: Rest,
    },
    /// The peer turned our offer away as not a neighbor, once. That is a race of two link vectors that cross, and
    /// the next offer wins it.
    TurnedAway {
        /// When it was.
        at: Instant,
        /// How long the rest of the failure before it was, if the round before it failed. The next failure is one
        /// more in that row.
        after: Option<Duration>,
    },
    /// The peer refused our offer for a reason that lasts, and our next one waits.
    Refused {
        /// When the wait ends.
        until: Instant,
        /// How long the wait is: the next one in a row is twice as long.
        window: Duration,
        /// What the peer refused for.
        by: RefusedFor,
    },
    /// The round ended in a session. A session that only attached proves little, so the row of failures before it
    /// ends when the session lived for [`tuning::SESSION_LIVED_AFTER`].
    Session {
        /// When it attached.
        since: Instant,
        /// How long the rest of the failure before it was, if the round before it failed.
        after: Option<Duration>,
    },
}

/// A rest that a failure started. Its caller ends it after the window, with [`RoundEvent::RestEnded`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use = "the peer rests until its caller ends the rest"]
pub(crate) struct NewRest {
    /// When the rest started.
    pub(crate) since: Instant,
    /// How long it is.
    pub(crate) window: Duration,
}

/// Whether a peer whose last round failed still rests.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Rest {
    /// The pass leaves the peer out: the end of the failed round is what runs the pass.
    Resting,
    /// The pass offers to the peer again.
    Over,
}

/// Why a peer refuses our offers for longer than one round.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RefusedFor {
    /// The peer is at its cap.
    Cap,
    /// The peer turned us away as not a neighbor twice in a row: it lacks our link vector.
    NotANeighbor,
}

/// What happened to the rounds with a peer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RoundEvent {
    /// The peer refused our offer at its cap.
    CapRefused,
    /// A round failed for no reason that lasts.
    Failed,
    /// The peer turned our offer away as not a neighbor.
    #[cfg_attr(
        not(any(feature = "multihop", test)),
        expect(dead_code, reason = "only an underlay has neighbors")
    )]
    TurnedAway,
    /// Our link vector went out: it is what a peer that turned us away lacked.
    #[cfg_attr(
        not(any(feature = "multihop", test)),
        expect(dead_code, reason = "only an underlay sends link vectors")
    )]
    VectorSent,
    /// Time went by with no other event. What the last round said counts for
    /// [`tuning::CAP_REFUSAL_COOLDOWN_MAX`] after it, or after the end of its wait: the paths and the load of the
    /// peer can be others by then.
    TimePassed,
    /// The round ended in a session.
    SessionAttached,
    /// The session of the peer ended, whatever ended it.
    SessionEnded,
    /// The rest that started at `since` ended.
    RestEnded {
        /// The start of the rest.
        since: Instant,
    },
    /// The network of this node changed: an outage ended, or a new own address says so. A round that failed on the
    /// paths of before says nothing about the paths of now. What a peer refused for is not a path, and stays.
    NetworkChanged,
    /// The peer names another address. That is the word of the peer, so it counts for less than
    /// [`Self::NetworkChanged`]: it ends the longest wait only. A shorter one ends soon by itself.
    PeerMoved,
}

impl LastRound {
    /// What `event` at `now` makes of `last`.
    pub(crate) fn next(last: Option<Self>, event: RoundEvent, now: Instant) -> Option<Self> {
        let last = last.filter(|last| !last.is_forgotten(now));
        match event {
            RoundEvent::TimePassed => last,
            RoundEvent::CapRefused => Some(Self::refused(last, RefusedFor::Cap, now)),
            RoundEvent::Failed => Some(match last {
                Some(waiting @ Self::Refused { until, .. }) if now < until => waiting,
                Some(
                    resting @ Self::Failed {
                        rest: Rest::Resting,
                        ..
                    },
                ) => resting,
                None
                | Some(
                    Self::Failed {
                        rest: Rest::Over, ..
                    }
                    | Self::TurnedAway { .. }
                    | Self::Refused { .. }
                    | Self::Session { .. },
                ) => Self::failed(last, now),
            }),
            RoundEvent::TurnedAway => Some(match last {
                Some(
                    Self::TurnedAway { .. }
                    | Self::Refused {
                        by: RefusedFor::NotANeighbor,
                        ..
                    },
                ) => Self::refused(last, RefusedFor::NotANeighbor, now),
                Some(waiting @ Self::Refused { until, .. }) if now < until => waiting,
                Some(
                    Self::Failed { window, .. }
                    | Self::Session {
                        after: Some(window),
                        ..
                    },
                ) => Self::TurnedAway {
                    at: now,
                    after: Some(window),
                },
                None | Some(Self::Refused { .. } | Self::Session { after: None, .. }) => {
                    Self::TurnedAway {
                        at: now,
                        after: None,
                    }
                }
            }),
            RoundEvent::SessionAttached => Some(Self::Session {
                since: now,
                after: last
                    .and_then(|last| last.without_its_session(now))
                    .and_then(Self::last_rest),
            }),
            RoundEvent::SessionEnded => last.and_then(|last| last.without_its_session(now)),
            RoundEvent::VectorSent => last.and_then(|last| match last {
                Self::TurnedAway { at, after } => after.map(|window| Self::Failed {
                    since: at,
                    window,
                    rest: Rest::Over,
                }),
                Self::Refused {
                    by: RefusedFor::NotANeighbor,
                    ..
                } => None,
                Self::Failed { .. }
                | Self::Session { .. }
                | Self::Refused {
                    by: RefusedFor::Cap,
                    ..
                } => Some(last),
            }),
            RoundEvent::RestEnded { since: ended } => last.map(|last| match last {
                Self::Failed { since, window, .. } if since == ended => Self::Failed {
                    since,
                    window,
                    rest: Rest::Over,
                },
                Self::Failed { .. }
                | Self::TurnedAway { .. }
                | Self::Refused { .. }
                | Self::Session { .. } => last,
            }),
            RoundEvent::NetworkChanged => last.and_then(|last| last.without_failures(|_| true)),
            RoundEvent::PeerMoved => last.and_then(|last| {
                last.without_failures(|window| window >= tuning::FAILED_ROUND_RETRY_MAX)
            }),
        }
    }

    /// This without its failures, if their last rest has a window that `ends` says to end.
    fn without_failures(self, ends: impl Fn(Duration) -> bool) -> Option<Self> {
        match self {
            Self::Failed { window, .. } if ends(window) => None,
            Self::TurnedAway {
                at,
                after: Some(window),
            } if ends(window) => Some(Self::TurnedAway { at, after: None }),
            Self::Session {
                since,
                after: Some(window),
            } if ends(window) => Some(Self::Session { since, after: None }),
            Self::Failed { .. }
            | Self::TurnedAway { .. }
            | Self::Refused { .. }
            | Self::Session { .. } => Some(self),
        }
    }

    /// How long the last rest in the row of failures is, if the row still counts.
    fn last_rest(self) -> Option<Duration> {
        match self {
            Self::Failed { window, .. } => Some(window),
            Self::TurnedAway { after, .. } | Self::Session { after, .. } => after,
            Self::Refused { .. } => None,
        }
    }

    /// This after the end of the session. One that lived ends the row of failures, and a shorter one is one more failure.
    fn without_its_session(self, now: Instant) -> Option<Self> {
        let Self::Session { since, .. } = self else {
            return Some(self);
        };
        let lived = now.saturating_duration_since(since) >= tuning::SESSION_LIVED_AFTER;
        (!lived).then(|| Self::failed(Some(self), now))
    }

    /// A failure at `now` that starts a rest: the first one rests for [`tuning::FAILED_ROUND_RETRY`], and each
    /// further one in a row rests twice as long, up to [`tuning::FAILED_ROUND_RETRY_MAX`].
    fn failed(last: Option<Self>, now: Instant) -> Self {
        let window = last
            .and_then(Self::last_rest)
            .map_or(tuning::FAILED_ROUND_RETRY, |window| {
                Ladder::new(tuning::FAILED_ROUND_RETRY_MAX).doubled(window)
            });
        Self::Failed {
            since: now,
            window,
            rest: Rest::Resting,
        }
    }

    /// A refusal at `now`: the first one waits [`tuning::CAP_REFUSAL_COOLDOWN`], and each further one in a row
    /// waits twice as long, up to [`tuning::CAP_REFUSAL_COOLDOWN_MAX`].
    fn refused(last: Option<Self>, by: RefusedFor, now: Instant) -> Self {
        let window = match last {
            Some(Self::Refused { window, .. }) => {
                Ladder::new(tuning::CAP_REFUSAL_COOLDOWN_MAX).doubled(window)
            }
            None | Some(Self::Failed { .. } | Self::TurnedAway { .. } | Self::Session { .. }) => {
                tuning::CAP_REFUSAL_COOLDOWN
            }
        };
        Self::Refused {
            until: now + window,
            window,
            by,
        }
    }

    /// Whether our next offer to the peer still waits at `now`.
    pub(crate) fn waits(&self, now: Instant) -> bool {
        match self {
            Self::Refused { until, .. } => now < *until,
            Self::Failed { .. } | Self::TurnedAway { .. } | Self::Session { .. } => false,
        }
    }

    /// Whether the round ended with no session.
    pub(crate) fn has_failed(&self) -> bool {
        self.session_since().is_none()
    }

    /// When the session attached, if the round ended in one and its end was not told yet.
    pub(crate) fn session_since(&self) -> Option<Instant> {
        match self {
            Self::Session { since, .. } => Some(*since),
            Self::Failed { .. } | Self::TurnedAway { .. } | Self::Refused { .. } => None,
        }
    }

    /// Whether the rest after a failure still runs.
    pub(crate) fn rests(&self) -> bool {
        match self {
            Self::Failed { rest, .. } => *rest == Rest::Resting,
            Self::TurnedAway { .. } | Self::Refused { .. } | Self::Session { .. } => false,
        }
    }

    /// Whether nothing happened with the peer for so long that this says nothing about it any more.
    fn is_forgotten(&self, now: Instant) -> bool {
        let quiet_since = match self {
            Self::Failed { since, .. } | Self::Session { since, .. } => *since,
            Self::TurnedAway { at, .. } => *at,
            Self::Refused { until, .. } => *until,
        };
        Ladder::new(tuning::CAP_REFUSAL_COOLDOWN_MAX)
            .is_forgotten(now.saturating_duration_since(quiet_since))
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use std::time::Duration;

    use super::{LastRound, RefusedFor, Rest, RoundEvent};
    use crate::util::clock::Instant;
    use crate::util::tuning;

    fn failed(since: Instant, window: Duration, rest: Rest) -> LastRound {
        LastRound::Failed {
            since,
            window,
            rest,
        }
    }

    fn turned_away(at: Instant, after: Option<Duration>) -> LastRound {
        LastRound::TurnedAway { at, after }
    }

    /// A state, and what each event makes of it: cap refusal, failure, turn-away, vector, its rest ended, the rest of
    /// another failure ended, the network changed, the peer moved.
    type Row = (&'static str, Option<LastRound>, [Option<LastRound>; 8]);

    /// Check each cell of `table` at `now`, for the states since `since`.
    fn assert_table(table: &[Row], since: Instant, now: Instant) {
        let events = [
            RoundEvent::CapRefused,
            RoundEvent::Failed,
            RoundEvent::TurnedAway,
            RoundEvent::VectorSent,
            RoundEvent::RestEnded { since },
            RoundEvent::RestEnded {
                since: since + Duration::from_millis(1),
            },
            RoundEvent::NetworkChanged,
            RoundEvent::PeerMoved,
        ];
        for (name, state, row) in table {
            let cells = events.into_iter().zip(row);
            for (event, expected) in cells {
                assert_eq!(
                    LastRound::next(*state, event, now),
                    *expected,
                    "{event:?} in the state `{name}`"
                );
            }
        }
    }

    /// Each event in each state with no refusal that lasts.
    #[test]
    fn each_event_in_each_state_has_the_next_state_of_the_table() {
        let _guard = ::habilis_network_test_tracing::init();
        let since = Instant::now();
        let now = since + tuning::CAP_REFUSAL_COOLDOWN;
        let (first, max) = (tuning::FAILED_ROUND_RETRY, tuning::FAILED_ROUND_RETRY_MAX);
        let rest = |window| Some(failed(since, window, Rest::Resting));
        let over = |window| Some(failed(since, window, Rest::Over));
        let fails = |window| Some(failed(now, window, Rest::Resting));
        let (rest_1, over_1, rest_max, over_max) = (rest(first), over(first), rest(max), over(max));
        let turned = Some(turned_away(since, None));
        let turned_after = |window| Some(turned_away(since, Some(window)));
        let (turned_1, turned_max) = (turned_after(first), turned_after(max));

        let none = None;
        let (fail_1, fail_2, fail_max) = (fails(first), fails(first * 2), fails(max));
        let away = Some(turned_away(now, None));
        let away_after = |window| Some(turned_away(now, Some(window)));
        let (away_1, away_max) = (away_after(first), away_after(max));
        let window = tuning::CAP_REFUSAL_COOLDOWN;
        let until = now + window;
        let refused = |by| Some(LastRound::Refused { until, window, by });
        let (cap, away_2) = (refused(RefusedFor::Cap), refused(RefusedFor::NotANeighbor));
        let table = [
            (
                "none",
                none,
                [cap, fail_1, away, none, none, none, none, none],
            ),
            (
                "resting",
                rest_1,
                [cap, rest_1, away_1, rest_1, over_1, rest_1, none, rest_1],
            ),
            (
                "rest over",
                over_1,
                [cap, fail_2, away_1, over_1, over_1, over_1, none, over_1],
            ),
            (
                "longest rest",
                rest_max,
                [
                    cap, rest_max, away_max, rest_max, over_max, rest_max, none, none,
                ],
            ),
            (
                "longest rest over",
                over_max,
                [
                    cap, fail_max, away_max, over_max, over_max, over_max, none, none,
                ],
            ),
            (
                "turned away",
                turned,
                [cap, fail_1, away_2, none, turned, turned, turned, turned],
            ),
            (
                "turned away after a failure",
                turned_1,
                [
                    cap, fail_2, away_2, over_1, turned_1, turned_1, turned, turned_1,
                ],
            ),
            (
                "turned away after the longest rest",
                turned_max,
                [
                    cap, fail_max, away_2, over_max, turned_max, turned_max, turned, turned,
                ],
            ),
        ];
        assert_table(&table, since, now);
    }

    /// Each event after a refusal. A refusal whose wait runs and one whose wait ended are 2 states, for each of the 2
    /// reasons. No round of ours starts while a wait runs, so a refusal and a turn-away do not reach the 2 states of a
    /// wait that runs: these 4 cells are there for the total function only.
    #[test]
    fn each_event_after_a_refusal_has_the_next_state_of_the_table() {
        let _guard = ::habilis_network_test_tracing::init();
        let since = Instant::now();
        let first = tuning::CAP_REFUSAL_COOLDOWN;
        let now = since + first;
        let refused = |until, window, by| Some(LastRound::Refused { until, window, by });
        let (cap, neighbor) = (RefusedFor::Cap, RefusedFor::NotANeighbor);
        let soon = now + Duration::from_secs(1);
        let (cap_runs, cap_over) = (refused(soon, first, cap), refused(since, first, cap));
        let away_runs = refused(soon, first, neighbor);
        let away_over = refused(since, first, neighbor);

        let none = None;
        let fail_1 = Some(failed(now, tuning::FAILED_ROUND_RETRY, Rest::Resting));
        let away = Some(turned_away(now, None));
        let next = |by| refused(now + first * 2, first * 2, by);
        let (cap_2, away_2) = (next(cap), next(neighbor));
        let table = [
            (
                "cap, waits",
                cap_runs,
                [
                    cap_2, cap_runs, cap_runs, cap_runs, cap_runs, cap_runs, cap_runs, cap_runs,
                ],
            ),
            (
                "cap, wait ended",
                cap_over,
                [
                    cap_2, fail_1, away, cap_over, cap_over, cap_over, cap_over, cap_over,
                ],
            ),
            (
                "neighbor, waits",
                away_runs,
                [
                    cap_2, away_runs, away_2, none, away_runs, away_runs, away_runs, away_runs,
                ],
            ),
            (
                "neighbor, wait ended",
                away_over,
                [
                    cap_2, fail_1, away_2, none, away_over, away_over, away_over, away_over,
                ],
            ),
        ];
        assert_table(&table, since, now);
    }

    /// A session that attached or ended, in each state. A session that lived ends the row of failures. A shorter one is
    /// one more failure.
    #[test]
    fn a_session_that_lived_ends_the_row_of_failures_and_a_short_one_is_a_failure() {
        let _guard = ::habilis_network_test_tracing::init();
        let since = Instant::now();
        let short = since + Duration::from_secs(1);
        let lived = since + tuning::SESSION_LIVED_AFTER;
        let (first, max) = (tuning::FAILED_ROUND_RETRY, tuning::FAILED_ROUND_RETRY_MAX);
        let session = |attached, after| {
            Some(LastRound::Session {
                since: attached,
                after,
            })
        };
        let refused = Some(LastRound::Refused {
            until: since,
            window: tuning::CAP_REFUSAL_COOLDOWN,
            by: RefusedFor::Cap,
        });
        let over = |window| Some(failed(since, window, Rest::Over));
        let before_a_session = [
            ("none", None, None),
            ("rest over", over(first), Some(first)),
            ("longest rest over", over(max), Some(max)),
            ("turned away", Some(turned_away(since, None)), None),
            (
                "turned away after a failure",
                Some(turned_away(since, Some(first))),
                Some(first),
            ),
            ("refused", refused, None),
            (
                "a session that ended early",
                session(since, None),
                Some(first),
            ),
        ];
        for (name, last, after) in before_a_session {
            assert_eq!(
                LastRound::next(last, RoundEvent::SessionAttached, short),
                session(short, after),
                "a session after `{name}`"
            );
        }
        let rests = |window| Some(failed(short, window, Rest::Resting));
        let ended = [
            ("the first", None, rests(first)),
            ("the second", Some(first), rests(first * 2)),
            ("one after the longest rest", Some(max), rests(max)),
        ];
        for (name, after, next) in ended {
            let end = |now| LastRound::next(session(since, after), RoundEvent::SessionEnded, now);
            assert_eq!(end(short), next, "the end of a short session, {name}");
            assert_eq!(end(lived), None, "the end of a session that lived, {name}");
        }
        for no_session in [None, over(first), refused] {
            assert_eq!(
                LastRound::next(no_session, RoundEvent::SessionEnded, short),
                no_session,
                "the end of a session that the state does not know"
            );
        }
    }

    /// What a round said counts for the longest wait. Then the peer is one that no round was tried with: each event
    /// makes of it what it makes of no value.
    #[test]
    fn what_a_round_said_ends_with_the_longest_wait() {
        let _guard = ::habilis_network_test_tracing::init();
        let start = Instant::now();
        let limit = tuning::CAP_REFUSAL_COOLDOWN_MAX;
        let refused = |by| LastRound::Refused {
            until: start,
            window: tuning::CAP_REFUSAL_COOLDOWN,
            by,
        };
        let states = [
            failed(start, tuning::FAILED_ROUND_RETRY, Rest::Resting),
            failed(start, tuning::FAILED_ROUND_RETRY, Rest::Over),
            turned_away(start, None),
            turned_away(start, Some(tuning::FAILED_ROUND_RETRY)),
            refused(RefusedFor::Cap),
            refused(RefusedFor::NotANeighbor),
        ];
        let events = [
            RoundEvent::CapRefused,
            RoundEvent::Failed,
            RoundEvent::TurnedAway,
            RoundEvent::VectorSent,
            RoundEvent::RestEnded { since: start },
            RoundEvent::NetworkChanged,
            RoundEvent::PeerMoved,
            RoundEvent::TimePassed,
        ];
        for state in states {
            let last = Some(state);
            let before = start + limit.saturating_sub(Duration::from_secs(1));
            assert_eq!(
                LastRound::next(last, RoundEvent::TimePassed, before),
                last,
                "it counts until the limit"
            );
            for event in events {
                assert_eq!(
                    LastRound::next(last, event, start + limit),
                    LastRound::next(None, event, start + limit),
                    "{event:?} after the limit in the state {last:?}"
                );
            }
        }
    }
}
