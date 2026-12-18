//! Kani proofs of the ledger of suspends, on a clock of whole seconds.

use std::time::Duration;

use crate::lifecycle::suspend_ledger::{Gap, SuspendLedger};
use crate::util::moment::Moment;

/// A moment of the proofs' clock, in seconds.
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd)]
struct Tick(u8);

impl Moment for Tick {
    fn since(self, earlier: Self) -> Duration {
        Duration::from_secs(u64::from(self.0.saturating_sub(earlier.0)))
    }
}

/// The window of confirmation of the proofs, in seconds.
const WINDOW: Duration = Duration::from_secs(3);

/// The gap of `missed` against the window of the proofs.
fn gap(missed: Duration) -> Gap {
    Gap {
        missed,
        window: WINDOW,
    }
}

/// A gap longer than the window, in seconds, that the proofs can note.
fn any_gap() -> Duration {
    let seconds: u8 = kani::any_where(|seconds: &u8| *seconds > 3 && *seconds < 8);
    Duration::from_secs(u64::from(seconds))
}

/// A second gap noted inside the window of the first keeps the time of the first and adds to it, so the
/// window is never extended; a gap of the window or less is not noted.
#[kani::proof]
fn a_second_gap_never_extends_the_window_and_noise_is_not_noted() {
    let first_at: u8 = kani::any_where(|at: &u8| *at < 100);
    let later: u8 = kani::any_where(|later: &u8| *later < 10);
    let mut ledger: SuspendLedger<Tick> = SuspendLedger::default();
    let (first, second) = (any_gap(), any_gap());

    ledger.note(Tick(first_at), gap(WINDOW));
    assert!(ledger.pending.is_none(), "a gap of the window is noise");
    ledger.note(Tick(first_at), gap(first));
    ledger.note(Tick(first_at + later), gap(second));

    let pending = ledger.pending.expect("a gap past the window is noted");
    if later <= 3 {
        assert_eq!(
            pending.at,
            Tick(first_at),
            "a second gap in the window keeps the first time"
        );
        assert_eq!(pending.missed, first + second, "the gaps add up");
    } else {
        assert_eq!(
            pending.at,
            Tick(first_at + later),
            "a gap past the window starts a new one"
        );
        assert_eq!(pending.missed, second, "and replaces the stretch");
    }
    kani::cover!(later <= 3, "inside the window");
    kani::cover!(later > 3, "past the window");
}

/// A stretch that no live peer vouched for ages nobody: it is not in the sum of any peer, and a frame that
/// disagrees or comes late confirms nothing. Only a frame inside the window that agrees confirms it, once.
#[kani::proof]
#[kani::unwind(4)]
fn an_unconfirmed_stretch_ages_nobody_and_a_confirmed_one_is_given_once() {
    let at: u8 = kani::any_where(|at: &u8| *at < 10);
    let seen: u8 = kani::any_where(|seen: &u8| *seen >= at && *seen < 16);
    let heard: u8 = kani::any_where(|heard: &u8| *heard < 16);
    let agrees: bool = kani::any();
    let mut ledger: SuspendLedger<Tick> = SuspendLedger::default();
    let gap = any_gap();
    ledger.note(
        Tick(at),
        Gap {
            missed: gap,
            window: WINDOW,
        },
    );

    assert_eq!(
        ledger.missed_since(Tick(heard)),
        Duration::ZERO,
        "a pending stretch ages nobody"
    );
    let given = ledger.confirm(Tick(seen), agrees, WINDOW);

    let in_window = seen - at <= 3;
    assert_eq!(
        given.is_some(),
        in_window && agrees,
        "a stretch is confirmed by an agreeing frame in the window"
    );
    if let Some(missed) = given {
        assert_eq!(missed, gap, "the confirmation gives the whole stretch");
        assert!(
            ledger.pending.is_none(),
            "a confirmed stretch is no longer pending"
        );
        let again = ledger.confirm(Tick(seen), true, WINDOW);
        assert!(again.is_none(), "a stretch is given once");
        let sum = ledger.missed_since(Tick(heard));
        assert_eq!(
            sum,
            if heard < at { gap } else { Duration::ZERO },
            "a peer last heard before it is older by it, once"
        );
    } else {
        assert!(
            ledger.confirmed.is_empty(),
            "nothing confirmed, nothing to age by"
        );
        assert_eq!(
            ledger.missed_since(Tick(heard)),
            Duration::ZERO,
            "an unconfirmed stretch ages nobody"
        );
    }
    kani::cover!(given.is_some(), "a confirmation");
    kani::cover!(given.is_none() && in_window, "a frame that disagrees");
    kani::cover!(given.is_none() && !in_window, "a frame that comes late");
}
