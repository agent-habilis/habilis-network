//! Kani proofs of when a member of the LAN is asked to be a neighbor.

use std::time::Duration;

use crate::gossip::lan::lan_grafts::{
    AskStep, GRAFT_WINDOW, Known, MAX_ASKS_PER_MEMBER, MAX_LAN_GRAFTS_PER_MINUTE, RETRY_FIRST,
    RETRY_STEADY, ask_step, window_has_room,
};

/// A linked member is never asked, a request whose wait is not over is never made, and a request that is
/// made is counted as one more than the last.
#[kani::proof]
fn a_linked_member_is_never_asked_and_a_wait_is_never_cut_short() {
    let seconds: u16 = kani::any();
    let again: u32 = kani::any();
    let linked: bool = kani::any();
    let known = Known {
        since: Duration::from_secs(u64::from(seconds)),
        again,
    };

    let step = ask_step(Some(known), linked);

    if linked {
        assert_eq!(step, AskStep::Reset, "a neighbor member resets its wait");
    }
    if let AskStep::Ask { again: next } = step {
        let wait = if again == 0 {
            RETRY_FIRST
        } else {
            RETRY_STEADY
        };
        assert!(
            !linked && known.since >= wait,
            "a request is made only for a member that is not linked and whose wait is over"
        );
        assert_eq!(
            next,
            again.saturating_add(1),
            "a request that is made counts one more than the last"
        );
    }
    kani::cover!(
        matches!(step, AskStep::Ask { .. }),
        "a member that is asked again"
    );
    kani::cover!(
        !linked && step == AskStep::Wait,
        "a member whose wait is not over"
    );
    kani::cover!(step == AskStep::Reset, "a member that became a neighbor");
}

/// A member that was never asked is asked once, unless it is linked.
#[kani::proof]
fn a_new_member_is_asked_unless_it_is_linked() {
    let linked: bool = kani::any();

    let step = ask_step(None, linked);

    assert_eq!(
        step == AskStep::Ask { again: 0 },
        !linked,
        "a new member is asked exactly when it is not linked"
    );
    kani::cover!(linked, "a new member that is already linked");
    kani::cover!(!linked, "a new member that is asked");
}

/// A request that the window admits leaves the window within both caps: at most eight requests of the
/// minute, and at most two of one member. The window is one step of the induction: it holds the caps before
/// and after the admitted request.
#[kani::proof]
#[kani::unwind(10)]
fn an_admitted_request_keeps_the_window_within_both_caps() {
    let mut recent: [(Duration, u8); 9] = [(Duration::ZERO, 0); 9];
    let mut index = 0;
    while index < 9 {
        let seconds: u8 = kani::any();
        let member: u8 = kani::any();
        kani::assume(member < 3);
        recent[index] = (Duration::from_secs(u64::from(seconds)), member);
        index += 1;
    }
    let member: u8 = kani::any();
    kani::assume(member < 3);
    let inside = |age: &Duration| *age < GRAFT_WINDOW;
    let all = recent.iter().filter(|(age, _)| inside(age)).count();
    let own = recent
        .iter()
        .filter(|(age, asked)| inside(age) && *asked == member)
        .count();
    kani::assume(all <= MAX_LAN_GRAFTS_PER_MINUTE && own <= MAX_ASKS_PER_MEMBER);

    let room = window_has_room(recent, &member);

    if room {
        assert!(
            all < MAX_LAN_GRAFTS_PER_MINUTE && own < MAX_ASKS_PER_MEMBER,
            "a request is admitted only under both caps, so one more stays within them"
        );
    }
    kani::cover!(
        room && own == 1,
        "a member that already holds one request is admitted"
    );
    kani::cover!(
        !room && own == MAX_ASKS_PER_MEMBER,
        "a member at its cap is refused"
    );
    kani::cover!(
        !room && all == MAX_LAN_GRAFTS_PER_MINUTE && own == 0,
        "a member with no request is refused for the cap of the minute"
    );
}
