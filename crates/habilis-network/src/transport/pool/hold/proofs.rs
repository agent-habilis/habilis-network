//! Kani proofs of how long a pooled connection is held.

use std::time::Duration;

use crate::transport::pool::asker::Asker;
use crate::transport::pool::hold::{Hold, HoldStep, Stamps};
use crate::util::moment::Moment;

/// A second on a clock that starts at zero, so a proof needs no `Instant`.
#[derive(Clone, Copy, PartialEq, Eq)]
struct Second(u32);

impl Moment for Second {
    fn since(self, earlier: Self) -> Duration {
        Duration::from_secs(u64::from(self.0.saturating_sub(earlier.0)))
    }
}

/// The hold after the end of a probe: a connection that only the probe holds moves to `Probed` at the time
/// it ended, a connection that a send took stays `Used`, and a hold that ended stays as it ended, so a send
/// is never closed by the hold of a probe.
#[kani::proof]
fn the_end_of_a_probe_never_turns_a_connection_in_use_into_a_probe_hold() {
    let ended: u32 = kani::any();
    let was: u8 = kani::any_where(|which: &u8| *which < 4);
    let earlier: u32 = kani::any();
    let hold: Hold<Second> = match was {
        0 => Hold::Used,
        1 => Hold::Probing,
        2 => Hold::Answered,
        _ => Hold::Probed(Second(earlier)),
    };

    let after = hold.after(HoldStep::ProbeEnded(Second(ended)));

    match was {
        0 => assert!(after == Hold::Used, "a connection in use stays in use"),
        1 => assert!(
            after == Hold::Probed(Second(ended)),
            "a probe that ends holds from then"
        ),
        2 => assert!(
            after == Hold::Answered,
            "a connection that answered stays so"
        ),
        _ => assert!(
            after == Hold::Probed(Second(earlier)),
            "a hold that ended stays as it ended"
        ),
    }
    kani::cover!(was == 0, "a connection in use is reachable");
    kani::cover!(was == 1, "a probe that ends is reachable");
}

/// When a connection closes: a probed one `probe_hold` after its probe ended, whatever the time of its last use;
/// a held or probing one `window` after its last use. The window is asked only for the second kind.
#[kani::proof]
fn a_connection_closes_a_probe_hold_after_the_probe_or_a_window_after_its_last_use() {
    let now = Second(kani::any_where(|now: &u32| *now <= 1000));
    let last_used = Second(kani::any_where(|used: &u32| *used <= 1000));
    let ended = Second(kani::any_where(|ended: &u32| *ended <= 1000));
    let probe_hold = Duration::from_secs(kani::any_where(|hold: &u64| *hold <= 1000));
    let window = Duration::from_secs(kani::any_where(|window: &u64| *window <= 1000));
    let asked = std::cell::Cell::new(false);
    let which: u8 = kani::any_where(|which: &u8| *which < 4);
    let hold: Hold<Second> = match which {
        0 => Hold::Used,
        1 => Hold::Probing,
        2 => Hold::Answered,
        _ => Hold::Probed(ended),
    };

    let idle = hold.is_idle(Stamps { now, last_used }, probe_hold, || {
        asked.set(true);
        window
    });

    if which == 3 {
        assert_eq!(
            idle,
            now.since(ended) >= probe_hold,
            "a probed connection closes a probe hold after the probe"
        );
        assert!(
            !asked.get(),
            "the window is not asked for a probed connection"
        );
    } else {
        assert_eq!(
            idle,
            now.since(last_used) >= window,
            "a connection that a send holds closes after its window"
        );
        assert!(asked.get(), "the window is asked");
    }
    kani::cover!(
        which == 3 && idle,
        "a probed connection that closes is reachable"
    );
    kani::cover!(
        which != 3 && !idle,
        "a connection in use that stays is reachable"
    );
}

/// Only a send of this node turns a hold into `Used`, and a hold that is `Used` stays so. A connection that answered
/// becomes only that, so a peer cannot make it look like a need of this node.
#[kani::proof]
fn only_a_send_makes_a_hold_used_and_it_never_goes_back() {
    let which: u8 = kani::any_where(|which: &u8| *which < 4);
    let hold: Hold<Second> = match which {
        0 => Hold::Used,
        1 => Hold::Probing,
        2 => Hold::Answered,
        _ => Hold::Probed(Second(kani::any())),
    };
    let kind: u8 = kani::any_where(|kind: &u8| *kind < 4);
    let step = match kind {
        0 => HoldStep::Taken(Asker::Send),
        1 => HoldStep::Taken(Asker::Courtesy),
        2 => HoldStep::Taken(Asker::Probe),
        _ => HoldStep::ProbeEnded(Second(kani::any())),
    };

    let after = hold.after(step);

    assert_eq!(
        after.is_sent(),
        which == 0 || kind == 0,
        "a send of this node, now or before, is the only way to a used hold"
    );
    if which == 2 && kind != 0 {
        assert!(
            after == Hold::Answered,
            "an answered hold moved with no send"
        );
    }
    kani::cover!(
        which == 2 && kind == 0,
        "a send takes an answered connection"
    );
    kani::cover!(
        which == 1 && kind == 1,
        "an answer takes a probed connection"
    );
}
