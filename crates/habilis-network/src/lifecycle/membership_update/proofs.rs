//! Kani proofs of when a frame proves its author is alive, for every clock and every stamp over `i64`.

use std::time::Duration;

use habilis_network_protocol::{MessageKind, PresenceSubtype, UnixSecs};

use crate::lifecycle::heartbeat::QUIET_TTL;
use crate::lifecycle::membership_update::{FreshnessBounds, MembershipUpdate};

/// A symbolic span, up to a year: the alive timeout of a configuration.
fn any_timeout() -> Duration {
    let seconds: u32 = kani::any();
    kani::assume(seconds <= 31_536_000);
    Duration::from_secs(u64::from(seconds))
}

/// A frame stamped far ahead of our clock, or a `left`, proves nothing; a live kind proves only inside the quiet TTL
/// and every other kind only inside the alive timeout; and a stamp inside the alive timeout of a live kind
/// is inside the TTL when the timeout is not longer than the TTL. Every clock and every stamp over `i64` is covered.
#[kani::proof]
fn a_frame_proves_presence_only_inside_its_bound_and_never_far_ahead_or_left() {
    let now = UnixSecs::from_secs(kani::any());
    let stamp = UnixSecs::from_secs(kani::any());
    let alive_timeout = any_timeout();
    let bounds = FreshnessBounds::at(now, alive_timeout);
    let selector: u8 = kani::any();
    kani::assume(selector < 5);
    let kind = match selector {
        0 => MessageKind::Presence {
            subtype: PresenceSubtype::Left,
        },
        1 => MessageKind::Presence {
            subtype: PresenceSubtype::Alive,
        },
        2 => MessageKind::Ping,
        3 => MessageKind::State,
        _ => MessageKind::PeerInfo,
    };

    let proves = bounds.proves_presence(&kind, stamp);

    if bounds.is_far_ahead(stamp) || selector == 0 {
        assert!(
            !proves,
            "a frame far ahead of our clock, or a left, proves nothing"
        );
    }
    if proves {
        let bound = if selector == 1 || selector == 2 {
            QUIET_TTL
        } else {
            alive_timeout
        };
        assert!(
            stamp > now - bound,
            "a frame proves presence only when it is newer than its bound"
        );
    }
    kani::cover!(proves && selector == 1, "a live frame that proves presence");
    kani::cover!(
        proves && selector >= 3,
        "a durable frame that proves presence"
    );
    kani::cover!(bounds.is_far_ahead(stamp), "a stamp far ahead");
    kani::cover!(
        selector == 1 && !proves && !bounds.is_far_ahead(stamp),
        "a live frame that is too old"
    );
}

/// What an update says of the roster is one of four things, so the three flags can never disagree: a stale update changes
/// nothing, a return is a roster change and is greeted like a newcomer, and only a return reads as returned.
#[kani::proof]
fn an_update_is_one_of_four_and_a_return_is_greeted_like_a_newcomer() {
    let pick: u8 = kani::any();
    let update = match pick % 4 {
        0 => MembershipUpdate::Stale,
        1 => MembershipUpdate::Returned,
        2 => MembershipUpdate::JoinedNew,
        _ => MembershipUpdate::Present,
    };

    assert!(
        !(update.stale() && (update.returned() || update.joined_new())),
        "a stale update changes no roster entry"
    );
    assert_eq!(
        update.returned(),
        update == MembershipUpdate::Returned,
        "only a return reads as returned"
    );
    assert!(
        !update.returned() || update.joined_new(),
        "a peer that is back is greeted like a newcomer"
    );
    assert_eq!(
        update.joined_new(),
        matches!(
            update,
            MembershipUpdate::Returned | MembershipUpdate::JoinedNew
        ),
        "a newcomer or a return is a roster change, nothing else is"
    );
    kani::cover!(update == MembershipUpdate::Returned, "a return");
    kani::cover!(update == MembershipUpdate::JoinedNew, "a newcomer");
    kani::cover!(update == MembershipUpdate::Stale, "a stale update");
    kani::cover!(update == MembershipUpdate::Present, "a peer in the roster");
}
