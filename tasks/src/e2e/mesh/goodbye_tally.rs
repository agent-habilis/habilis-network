//! How many reloads of the sweep lost the `left` of the old tab.
//!
//! The `left` is a race against the end of the page: the browser can end the page about 3 ms
//! after `pagehide`, before the first packet has left. About 8 in 100 reloads on an idle machine
//! lose it, so one miss is not a failure of the row. The sweep prints the rate and fails the row
//! when 2 in 5 of the reloads or more miss: 6 of the 15 reload cells. A goodbye that is never
//! sent always does, and so does a drop to about 40%, which 8 of 15 would let through.

use std::fmt;

/// The fewest misses that can fail a row, so that a run of one or two cells never fails on a
/// race.
const FEWEST_MISSES_TO_FAIL: usize = 3;

#[derive(Default)]
pub(super) struct GoodbyeTally {
    reloads: usize,
    delivered: usize,
}

impl GoodbyeTally {
    pub(super) fn record(&mut self, delivered: bool) {
        self.reloads += 1;
        self.delivered += usize::from(delivered);
    }

    fn missed(&self) -> usize {
        self.reloads - self.delivered
    }

    /// `true` when 2 in 5 of the reloads or more missed, and at least `FEWEST_MISSES_TO_FAIL`.
    pub(super) fn too_many_missed(&self) -> bool {
        self.missed() >= FEWEST_MISSES_TO_FAIL && self.missed() * 5 >= self.reloads * 2
    }
}

impl fmt::Display for GoodbyeTally {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let percent = (self.delivered * 100)
            .checked_div(self.reloads)
            .unwrap_or(100);
        write!(
            formatter,
            "goodbye delivered {} of {} reloads ({percent}%)",
            self.delivered, self.reloads
        )
    }
}

#[cfg(test)]
mod tests {
    use super::GoodbyeTally;

    fn tally(reloads: usize, missed: usize) -> GoodbyeTally {
        let mut tally = GoodbyeTally::default();
        for index in 0..reloads {
            tally.record(index >= missed);
        }
        tally
    }

    #[test]
    fn no_miss_and_a_few_misses_do_not_fail_the_row() {
        assert!(!tally(15, 0).too_many_missed());
        assert!(!tally(15, 1).too_many_missed());
        assert!(!tally(15, 5).too_many_missed());
    }

    #[test]
    fn two_in_five_missed_fails_the_row() {
        assert!(tally(15, 6).too_many_missed());
        assert!(tally(15, 15).too_many_missed());
    }

    #[test]
    fn a_run_of_one_or_two_cells_never_fails_on_a_miss() {
        assert!(!tally(1, 1).too_many_missed());
        assert!(!tally(2, 2).too_many_missed());
        assert!(tally(4, 3).too_many_missed());
    }

    #[test]
    fn the_summary_names_the_rate() {
        assert_eq!(
            tally(15, 1).to_string(),
            "goodbye delivered 14 of 15 reloads (93%)"
        );
        assert_eq!(
            GoodbyeTally::default().to_string(),
            "goodbye delivered 0 of 0 reloads (100%)"
        );
    }
}
