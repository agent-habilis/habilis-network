//! Kani proofs of the step of the last contact with a member of the LAN.

use std::time::Duration;

use crate::gossip::lan::lan_contact::{LanContact, Last, RETRY_FIRST, RETRY_STEADY, Sight};

/// Any contact, or none, with a stamp in seconds that is not after `now`.
fn any_contact(now: u16) -> Option<LanContact<u16>> {
    let at: u16 = kani::any();
    kani::assume(at <= now);
    let kind: u8 = kani::any();
    let last = match kind {
        0 => return None,
        1 => Last::NotAsked,
        2 => Last::Linked { at },
        _ => Last::Asked {
            at,
            again: kani::any(),
        },
    };
    Some(LanContact { last })
}

fn any_sight() -> Sight {
    let kind: u8 = kani::any();
    match kind {
        0 => Sight::Neighbor,
        1 => Sight::Room,
        _ => Sight::NoRoom,
    }
}

/// How often the member was asked again, and `None` for one that was never asked and was no neighbor.
fn count_of(contact: Option<LanContact<u16>>) -> Option<u32> {
    match contact?.last {
        Last::NotAsked => None,
        Last::Linked { .. } => Some(0),
        Last::Asked { again, .. } => Some(again),
    }
}

/// Every transition into `Asked`, and none other: a member is asked exactly when it is no neighbor, there is room, and
/// its wait is over. A member that was never asked waits for nothing. The request counts one more than the last.
#[kani::proof]
fn a_member_is_asked_exactly_when_it_has_no_link_and_room_and_no_wait() {
    let now: u16 = kani::any();
    let contact = any_contact(now);
    let sight = any_sight();

    let step = LanContact::step(contact, sight, now, |at| {
        Duration::from_secs(u64::from(now - at))
    });

    let count = count_of(contact);
    let waited = contact
        .and_then(LanContact::at)
        .map(|at| Duration::from_secs(u64::from(now - at)));
    let wait = if count == Some(0) {
        RETRY_FIRST
    } else {
        RETRY_STEADY
    };
    let is_due = waited.is_none_or(|waited| waited >= wait);
    assert_eq!(
        step.asks,
        sight == Sight::Room && is_due,
        "a request needs room, no link and a wait that is over"
    );
    if step.asks {
        let again = count.map_or(0, |count| count.saturating_add(1));
        assert_eq!(
            step.next.last,
            Last::Asked { at: now, again },
            "a request is kept with its time and its count"
        );
    }
    kani::cover!(
        step.asks && count.is_none(),
        "a member that was never asked"
    );
    kani::cover!(step.asks && count == Some(0), "the second request");
    kani::cover!(
        step.asks && contact.is_some_and(|contact| matches!(contact.last, Last::Linked { .. })),
        "a member that lost its link"
    );
    kani::cover!(step.asks && count == Some(7), "a later request");
    kani::cover!(
        sight == Sight::Room && !step.asks,
        "a wait that is not over"
    );
}

/// Every transition with no request: a neighbor is noted as one, and any other member keeps its contact. So the count
/// goes down only through a link, and a member that found no room stays one that was never asked.
#[kani::proof]
fn a_step_with_no_request_changes_a_contact_only_to_linked() {
    let now: u16 = kani::any();
    let contact = any_contact(now);
    let sight = any_sight();

    let step = LanContact::step(contact, sight, now, |at| {
        Duration::from_secs(u64::from(now - at))
    });

    if sight == Sight::Neighbor {
        assert_eq!(
            step.next.last,
            Last::Linked { at: now },
            "a neighbor is noted at the time of the look"
        );
    } else if !step.asks {
        let before = contact.map_or(Last::NotAsked, |contact| contact.last);
        assert_eq!(step.next.last, before, "nothing happened to the member");
    }
    if count_of(Some(step.next)) < count_of(contact) {
        assert!(
            matches!(step.next.last, Last::Linked { .. }),
            "a count that a request took back"
        );
    }
    kani::cover!(
        sight == Sight::NoRoom && contact.is_none(),
        "a new member that finds no room"
    );
    kani::cover!(
        sight == Sight::NoRoom && count_of(contact) == Some(3),
        "a member that was asked and finds no room"
    );
    kani::cover!(
        count_of(Some(step.next)) < count_of(contact),
        "a link that starts the count over"
    );
}
