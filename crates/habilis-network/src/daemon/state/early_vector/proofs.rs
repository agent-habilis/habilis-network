//! Kani proofs of the pace of the early link vectors, on a clock of whole seconds in a `u8`.

use std::ops::Add;
use std::time::Duration;

use crate::daemon::state::early_vector::EarlyVector;

/// A moment of the proofs' clock, in seconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Tick(u8);

impl Add<Duration> for Tick {
    type Output = Self;

    fn add(self, gap: Duration) -> Self {
        Self(
            self.0
                .saturating_add(u8::try_from(gap.as_secs()).unwrap_or(u8::MAX)),
        )
    }
}

/// The gap between two vectors in the proofs, in seconds.
const GAP: u8 = 3;

/// A vector goes out for a change only when the gap has passed since the last one that went out; a change inside
/// the gap is not sent but is due exactly at the end of the gap, and a second change inside the same gap makes
/// no second due moment: the changes of a gap are one vector.
#[kani::proof]
#[kani::unwind(4)]
fn a_change_inside_the_gap_waits_for_its_end_and_changes_inside_it_are_one_vector() {
    let mut pace: EarlyVector<Tick> = EarlyVector::new(Duration::from_secs(u64::from(GAP)));
    let sent_at: u8 = kani::any();
    kani::assume(sent_at <= 100);
    pace.sent(Tick(sent_at));
    let first: u8 = kani::any();
    let second: u8 = kani::any();
    kani::assume(first >= sent_at && first <= second && second <= 120);

    let first_out = pace.admit(Tick(first));
    let due_after_first = pace.due();
    let second_out = pace.admit(Tick(second));
    let due_after_second = pace.due();

    assert_eq!(
        first_out,
        first >= sent_at + GAP,
        "a change goes out only when the gap since the last vector has passed"
    );
    if !first_out {
        assert_eq!(
            due_after_first,
            Some(Tick(sent_at + GAP)),
            "a change inside the gap is due at the end of the gap"
        );
        if !second_out {
            assert_eq!(
                due_after_second, due_after_first,
                "a second change inside the same gap makes no second due moment"
            );
        }
        assert_eq!(
            second_out,
            second >= sent_at + GAP,
            "and it goes out once the gap is over"
        );
    }
    kani::cover!(!first_out && !second_out, "two changes inside one gap");
    kani::cover!(
        !first_out && second_out,
        "a change held, a later one after the gap"
    );
    kani::cover!(first_out, "a change after the gap");
}

/// Handling the due change starts a gap that ends where the held change was due: nothing is due then, and the
/// next change inside it waits again.
#[kani::proof]
fn handling_the_due_change_starts_a_gap_that_ends_at_its_due_moment() {
    let mut pace: EarlyVector<Tick> = EarlyVector::new(Duration::from_secs(u64::from(GAP)));
    let sent_at: u8 = kani::any();
    kani::assume(sent_at <= 100);
    pace.sent(Tick(sent_at));
    let inside: u8 = kani::any();
    kani::assume(inside >= sent_at && inside < sent_at + GAP);
    assert!(!pace.admit(Tick(inside)), "a change inside the gap is held");
    assert!(
        pace.due() == Some(Tick(sent_at + GAP)),
        "the held change is due where the gap ends"
    );
    assert!(
        pace.admit(Tick(sent_at + GAP)),
        "the held change goes out at its due moment"
    );

    pace.take_due();

    assert_eq!(
        pace.due(),
        None,
        "nothing is due once the due change is handled"
    );
    assert!(
        !pace.admit(Tick(inside)),
        "a change in the new gap waits again"
    );
    kani::cover!(inside == sent_at, "a change at the very start of a gap");
}
