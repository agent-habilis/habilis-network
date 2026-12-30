//! When the inbound gate gives up a connection whose cells it keeps refusing.

use std::time::Duration;

use n0_future::time::Instant;

/// The accepting end can read no direct path on a connection that its writer sends on, and nothing tells the
/// writer. So the receiver closes the connection, and the writer dials again. A refused cell closes the
/// connection when the first refusal is `after` or more ago, no cell was admitted since, and no gap between 2
/// refusals was longer than `gap_limit`. The 2 spans differ because a stalled connection retransmits with gaps
/// that are longer than `after`.
#[derive(Debug, Clone, Copy)]
pub(super) struct InboundGuard {
    after: Duration,
    gap_limit: Duration,
    state: State,
}

#[derive(Debug, Clone, Copy)]
enum State {
    /// No refused cell since the start or since the last admitted cell.
    Clear,
    Refusing(Refusals),
    /// The guard said close.
    Closed,
}

/// The refused cells with no admitted cell and no gap between them.
#[derive(Debug, Clone, Copy)]
struct Refusals {
    since: Instant,
    last: Instant,
    cells: u64,
}

/// What the receiver does with the connection after 1 cell.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Verdict {
    Keep,
    /// Said 1 time for a connection.
    Close {
        refused: u64,
        lasted: Duration,
    },
}

impl InboundGuard {
    pub(super) fn new(after: Duration, gap_limit: Duration) -> Self {
        Self {
            after,
            gap_limit,
            state: State::Clear,
        }
    }

    pub(super) fn note(&mut self, now: Instant, admitted: bool) -> Verdict {
        let previous = match self.state {
            State::Closed => return Verdict::Keep,
            State::Refusing(refusals) => Some(refusals),
            State::Clear => None,
        };
        if admitted {
            self.state = State::Clear;
            return Verdict::Keep;
        }
        let run: Refusals = previous
            .filter(|run| now.saturating_duration_since(run.last) <= self.gap_limit)
            .map_or(
                Refusals {
                    since: now,
                    last: now,
                    cells: 1,
                },
                |run| Refusals {
                    last: now,
                    cells: run.cells.saturating_add(1),
                    ..run
                },
            );
        let lasted = now.saturating_duration_since(run.since);
        if lasted < self.after {
            self.state = State::Refusing(run);
            return Verdict::Keep;
        }
        self.state = State::Closed;
        Verdict::Close {
            refused: run.cells,
            lasted,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use n0_future::time::Instant;

    use super::{InboundGuard, Verdict};

    const AFTER: Duration = Duration::from_secs(5);
    const GAP_LIMIT: Duration = Duration::from_secs(20);

    /// The verdicts of `cells`, each at its number of seconds after 1 instant.
    fn verdicts(cells: &[(u64, bool)]) -> Vec<Verdict> {
        let start = Instant::now();
        let mut guard = InboundGuard::new(AFTER, GAP_LIMIT);
        cells
            .iter()
            .map(|&(seconds, admitted)| guard.note(start + Duration::from_secs(seconds), admitted))
            .collect()
    }

    fn close(refused: u64, seconds: u64) -> Verdict {
        Verdict::Close {
            refused,
            lasted: Duration::from_secs(seconds),
        }
    }

    #[test]
    fn refusals_close_at_the_time_and_not_before() {
        let _guard = ::habilis_network_test_tracing::init();
        assert_eq!(
            verdicts(&[(0, false), (2, false), (4, false), (5, false)]),
            [Verdict::Keep, Verdict::Keep, Verdict::Keep, close(4, 5)],
            "closed at 5 s"
        );
    }

    #[test]
    fn an_admitted_cell_starts_the_time_again() {
        let _guard = ::habilis_network_test_tracing::init();
        assert_eq!(
            verdicts(&[(0, false), (2, true), (3, false), (7, false), (8, false)])[2..],
            [Verdict::Keep, Verdict::Keep, close(3, 5)],
            "5 s are counted from the cell at 3 s"
        );
    }

    #[test]
    fn retransmits_with_long_gaps_close() {
        let _guard = ::habilis_network_test_tracing::init();
        assert_eq!(
            verdicts(&[(0, false), (8, false)]),
            [Verdict::Keep, close(2, 8)],
            "a gap of 8 s is under the limit"
        );
        assert_eq!(
            verdicts(&[(0, false), (20, false)]),
            [Verdict::Keep, close(2, 20)],
            "a gap of the limit still counts"
        );
    }

    #[test]
    fn a_gap_over_the_limit_starts_the_time_again() {
        let _guard = ::habilis_network_test_tracing::init();
        assert_eq!(
            verdicts(&[(0, false), (21, false), (23, false), (26, false)]),
            [Verdict::Keep, Verdict::Keep, Verdict::Keep, close(3, 5)],
            "the cell at 0 s is too old at 21 s"
        );
    }

    #[test]
    fn a_connection_closes_1_time() {
        let _guard = ::habilis_network_test_tracing::init();
        assert_eq!(
            verdicts(&[(0, false), (5, false), (6, false)])[1..],
            [close(2, 5), Verdict::Keep],
            "the cells that were in the stream say nothing more"
        );
    }
}
