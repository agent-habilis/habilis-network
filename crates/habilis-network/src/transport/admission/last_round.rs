//! What the ended rounds with one peer said.

use std::time::Duration;

use crate::transport::backoff_ladder::Ladder;
use crate::util::clock::Instant;
use crate::util::tuning;

/// What the last ended round with a peer said. A peer with no value has no failed round since its last session, or
/// since the last time that it started over.
///
/// [`next`](Self::next) is the one place that changes it. A peer starts over when it has a session, when another
/// node holds its identity, or when its endpoint is released: then the value goes, whatever it is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LastRound {
    /// The round failed for no reason that lasts: ICE, signaling, or timeout.
    Failed {
        /// When the rest after the failure started.
        since: Instant,
        /// Whether the rest still runs.
        rest: Rest,
    },
    /// The peer turned our offer away as not a neighbor, once. That is a race of two link vectors that cross, and
    /// the next offer wins it.
    TurnedAway {
        /// When it was.
        at: Instant,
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
    /// The rest that started at `since` ended.
    RestEnded {
        /// The start of the rest.
        since: Instant,
    },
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
                    | Self::Refused { .. },
                ) => Self::Failed {
                    since: now,
                    rest: Rest::Resting,
                },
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
                None | Some(Self::Failed { .. } | Self::Refused { .. }) => {
                    Self::TurnedAway { at: now }
                }
            }),
            RoundEvent::VectorSent => last.filter(|last| match last {
                Self::TurnedAway { .. }
                | Self::Refused {
                    by: RefusedFor::NotANeighbor,
                    ..
                } => false,
                Self::Failed { .. }
                | Self::Refused {
                    by: RefusedFor::Cap,
                    ..
                } => true,
            }),
            RoundEvent::RestEnded { since: ended } => last.map(|last| match last {
                Self::Failed { since, .. } if since == ended => Self::Failed {
                    since,
                    rest: Rest::Over,
                },
                Self::Failed { .. } | Self::TurnedAway { .. } | Self::Refused { .. } => last,
            }),
        }
    }

    /// A refusal at `now`: the first one waits [`tuning::CAP_REFUSAL_COOLDOWN`], and each further one in a row
    /// waits twice as long, up to [`tuning::CAP_REFUSAL_COOLDOWN_MAX`].
    fn refused(last: Option<Self>, by: RefusedFor, now: Instant) -> Self {
        let window = match last {
            Some(Self::Refused { window, .. }) => {
                Ladder::new(tuning::CAP_REFUSAL_COOLDOWN_MAX).doubled(window)
            }
            None | Some(Self::Failed { .. } | Self::TurnedAway { .. }) => {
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
            Self::Failed { .. } | Self::TurnedAway { .. } => false,
        }
    }

    /// Whether the rest after a failure still runs.
    pub(crate) fn rests(&self) -> bool {
        match self {
            Self::Failed { rest, .. } => *rest == Rest::Resting,
            Self::TurnedAway { .. } | Self::Refused { .. } => false,
        }
    }

    /// Whether nothing happened with the peer for so long that this says nothing about it any more.
    fn is_forgotten(&self, now: Instant) -> bool {
        let quiet_since = match self {
            Self::Failed { since, .. } => *since,
            Self::TurnedAway { at } => *at,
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

    /// Each event in each state. The states are at `now`: a refusal whose wait runs and one whose wait ended are 2
    /// states, for each of the 2 reasons. No round of ours starts while a wait runs, so a refusal and a turn-away
    /// do not reach the 2 states of a wait that runs: these 4 cells are there for the total function only.
    #[test]
    fn each_event_in_each_state_has_the_next_state_of_the_table() {
        let _guard = ::habilis_network_test_tracing::init();
        let first = tuning::CAP_REFUSAL_COOLDOWN;
        let second = Duration::from_secs(1);
        let start = Instant::now();
        let now = start + first * 2;
        let failed = |since, rest| Some(LastRound::Failed { since, rest });
        let refused = |until, window, by| Some(LastRound::Refused { until, window, by });
        let away = |at| Some(LastRound::TurnedAway { at });
        let (cap, neighbor) = (RefusedFor::Cap, RefusedFor::NotANeighbor);

        let since = start + first;
        let none = None;
        let resting = failed(since, Rest::Resting);
        let over = failed(since, Rest::Over);
        let turned = away(since);
        let cap_waits = refused(now + second, first, cap);
        let cap_ended = refused(since, first, cap);
        let neighbor_waits = refused(now + second, first, neighbor);
        let neighbor_ended = refused(since, first, neighbor);

        let new_rest = failed(now, Rest::Resting);
        let first_cap = refused(now + first, first, cap);
        let next_cap = refused(now + first * 2, first * 2, cap);
        let first_neighbor = refused(now + first, first, neighbor);
        let next_neighbor = refused(now + first * 2, first * 2, neighbor);

        let ended = RoundEvent::RestEnded { since };
        let other_ended = RoundEvent::RestEnded { since: start };
        // state, then what each event makes of it: cap refusal, failure, turn-away, vector, its rest ended, the
        // rest of an earlier failure ended
        let table = [
            (
                "none",
                none,
                [first_cap, new_rest, away(now), none, none, none],
            ),
            (
                "resting",
                resting,
                [first_cap, resting, away(now), resting, over, resting],
            ),
            (
                "rest over",
                over,
                [first_cap, new_rest, away(now), over, over, over],
            ),
            (
                "turned away",
                turned,
                [first_cap, new_rest, first_neighbor, none, turned, turned],
            ),
            (
                "cap, waits",
                cap_waits,
                [
                    next_cap, cap_waits, cap_waits, cap_waits, cap_waits, cap_waits,
                ],
            ),
            (
                "cap, wait ended",
                cap_ended,
                [
                    next_cap,
                    new_rest,
                    away(now),
                    cap_ended,
                    cap_ended,
                    cap_ended,
                ],
            ),
            (
                "neighbor, waits",
                neighbor_waits,
                [
                    next_cap,
                    neighbor_waits,
                    next_neighbor,
                    none,
                    neighbor_waits,
                    neighbor_waits,
                ],
            ),
            (
                "neighbor, wait ended",
                neighbor_ended,
                [
                    next_cap,
                    new_rest,
                    next_neighbor,
                    none,
                    neighbor_ended,
                    neighbor_ended,
                ],
            ),
        ];
        let events = [
            RoundEvent::CapRefused,
            RoundEvent::Failed,
            RoundEvent::TurnedAway,
            RoundEvent::VectorSent,
            ended,
            other_ended,
        ];
        for (name, state, row) in table {
            let cells = events.into_iter().zip(row);
            for (event, expected) in cells {
                assert_eq!(
                    LastRound::next(state, event, now),
                    expected,
                    "{event:?} in the state `{name}`"
                );
            }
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
        let failed = |rest| LastRound::Failed { since: start, rest };
        let states = [
            failed(Rest::Resting),
            failed(Rest::Over),
            LastRound::TurnedAway { at: start },
            refused(RefusedFor::Cap),
            refused(RefusedFor::NotANeighbor),
        ];
        let events = [
            RoundEvent::CapRefused,
            RoundEvent::Failed,
            RoundEvent::TurnedAway,
            RoundEvent::VectorSent,
            RoundEvent::RestEnded { since: start },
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
