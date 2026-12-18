//! Kani proofs of the cooldown, on a clock of whole seconds and a table on an array.

use std::time::Duration;

use crate::cooldown::Cooldown;
use crate::moment::Moment;
use crate::table::vec_table::VecTable;

/// A moment of the proofs' clock, in seconds.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Tick(u8);

impl Moment for Tick {
    fn since(self, earlier: Self) -> Duration {
        Duration::from_secs(u64::from(self.0.saturating_sub(earlier.0)))
    }
}

/// The window of the proofs, in seconds.
const WINDOW: u8 = 3;

type Throttle = Cooldown<u8, Tick, VecTable<u8, Tick>>;

/// After a key is noted, it is on cooldown at the moment it was noted and until the window ends, and not after; and
/// every other key noted before is dropped when it is past its window, so the table holds only the keys of one window.
#[kani::proof]
#[kani::unwind(5)]
fn a_noted_key_is_on_cooldown_exactly_for_the_window_and_old_keys_are_dropped() {
    let mut throttle = Throttle::new(Duration::from_secs(u64::from(WINDOW)));
    let first_at: u8 = kani::any();
    let second_at: u8 = kani::any();
    let after: u8 = kani::any();
    kani::assume(first_at <= second_at && second_at <= 100 && after <= 10);

    throttle.note(0, Tick(first_at));
    throttle.note(1, Tick(second_at));

    let probe = second_at + after;
    assert!(
        throttle.on_cooldown(&1, Tick(second_at)),
        "a key is on cooldown at the moment that it was noted"
    );
    assert_eq!(
        throttle.on_cooldown(&1, Tick(probe)),
        after < WINDOW,
        "a key is on cooldown exactly while less than a window has passed"
    );
    if second_at - first_at >= WINDOW {
        assert_eq!(
            throttle.len(),
            1,
            "a key past its window is dropped when another is noted"
        );
    } else {
        assert!(
            throttle.on_cooldown(&0, Tick(second_at)),
            "a note cleared another key that was inside its window"
        );
        assert_eq!(
            throttle.on_cooldown(&0, Tick(probe)),
            probe - first_at < WINDOW,
            "an older key is on cooldown for its own window, from its own note"
        );
    }
    kani::cover!(after < WINDOW, "a key inside its window");
    kani::cover!(after >= WINDOW, "a key past its window");
    kani::cover!(second_at - first_at >= WINDOW, "an old key that is dropped");
}
