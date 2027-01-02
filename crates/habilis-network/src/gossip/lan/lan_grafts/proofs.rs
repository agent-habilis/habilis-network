//! Kani proof of the window of the requests to the members of the LAN.

use std::time::Duration;

use crate::gossip::lan::lan_grafts::{
    GRAFT_WINDOW, MAX_ASKS_PER_MEMBER, MAX_LAN_GRAFTS_PER_MINUTE, window_has_room,
};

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
