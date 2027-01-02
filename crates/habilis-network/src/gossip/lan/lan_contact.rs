//! The last contact of this node with a member of the LAN.

use std::time::Duration;

use crate::util::clock::Instant;

/// How long a member that is still not a neighbor waits before it is asked a second time. A
/// request can be refused (a full view refuses a low-priority one) or lost, and the record of the
/// member does not change again, so without a second request the member stays outside.
pub(super) const RETRY_FIRST: Duration = Duration::from_mins(1);

/// How long such a member waits between the later requests.
pub(super) const RETRY_STEADY: Duration = Duration::from_mins(5);

/// The last contact of this node with a member at the address that the LAN shows. Only [`Self::step`] changes it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct LanContact<Stamp = Instant> {
    last: Last<Stamp>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Last<Stamp> {
    /// It was never asked: no sighting of it found room for a request.
    NotAsked,
    /// It was asked at `at`, for the time number `again` after the first request.
    Asked { at: Stamp, again: u32 },
    /// It was a neighbor at `at`.
    Linked { at: Stamp },
}

/// What this node sees when it looks at a member.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Sight {
    /// It is a neighbor.
    Neighbor,
    /// It is no neighbor, and the window has room for a request to it.
    Room,
    /// It is no neighbor, and the window has no room for a request to it.
    NoRoom,
}

/// The contact after a look at the member, and whether to ask it to be a neighbor now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ContactStep<Stamp = Instant> {
    /// The contact of the member after the step.
    pub(super) next: LanContact<Stamp>,
    /// Ask the member now.
    pub(super) asks: bool,
}

impl<Stamp: Copy> LanContact<Stamp> {
    /// The step for a look at a member at `now`. `contact` is its last contact at the address that it shows now, and
    /// `age` gives the time since a stamp.
    ///
    /// A neighbor is never asked, and a link that is lost starts the wait from the first one. A member that is no
    /// neighbor is asked when its wait is over and there is room; with no room its contact does not change, so it keeps
    /// its place before the members that were asked later.
    pub(super) fn step(
        contact: Option<Self>,
        sight: Sight,
        now: Stamp,
        age: impl FnOnce(Stamp) -> Duration,
    ) -> ContactStep<Stamp> {
        let last = contact.map_or(Last::NotAsked, |contact| contact.last);
        let (is_due, again) = match last {
            Last::NotAsked => (true, 0),
            Last::Linked { at } | Last::Asked { at, again: 0 } => (age(at) >= RETRY_FIRST, 1),
            Last::Asked { at, again } => (age(at) >= RETRY_STEADY, again.saturating_add(1)),
        };
        let (last, asks) = match sight {
            Sight::Neighbor => (Last::Linked { at: now }, false),
            Sight::Room if is_due => (Last::Asked { at: now, again }, true),
            Sight::Room | Sight::NoRoom => (last, false),
        };
        ContactStep {
            next: Self { last },
            asks,
        }
    }

    /// When the member was asked or linked last: `None`, the lowest value, for one that was never asked.
    pub(super) fn at(self) -> Option<Stamp> {
        match self.last {
            Last::NotAsked => None,
            Last::Asked { at, .. } | Last::Linked { at } => Some(at),
        }
    }

    /// Tests only: a member that was asked for the first time at `at`.
    #[cfg(test)]
    pub(super) fn asked_first(at: Stamp) -> Self {
        Self {
            last: Last::Asked { at, again: 0 },
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::{ContactStep, LanContact, Last, RETRY_FIRST, RETRY_STEADY, Sight};

    const NOW: u64 = 10_000;

    /// Each pair of a contact and a sight, by hand. The times are seconds, and the look is at [`NOW`].
    #[test]
    fn each_contact_steps_as_the_table_says() {
        let _guard = ::habilis_network_test_tracing::init();
        let first = NOW - RETRY_FIRST.as_secs();
        let steady = NOW - RETRY_STEADY.as_secs();
        let asked = |at: u64, again: u32| Last::Asked { at, again };
        let linked = |at: u64| Last::Linked { at };
        let (never, neighbor) = (Last::NotAsked, linked(NOW));
        // The contact, then the contact after the look and whether it asks: a neighbor, room, no room.
        let table = [
            (
                None,
                (neighbor, false),
                (asked(NOW, 0), true),
                (never, false),
            ),
            (
                Some(never),
                (neighbor, false),
                (asked(NOW, 0), true),
                (never, false),
            ),
            (
                Some(asked(first, 0)),
                (neighbor, false),
                (asked(NOW, 1), true),
                (asked(first, 0), false),
            ),
            (
                Some(asked(first + 1, 0)),
                (neighbor, false),
                (asked(first + 1, 0), false),
                (asked(first + 1, 0), false),
            ),
            (
                Some(asked(steady, 1)),
                (neighbor, false),
                (asked(NOW, 2), true),
                (asked(steady, 1), false),
            ),
            (
                Some(asked(steady + 1, 1)),
                (neighbor, false),
                (asked(steady + 1, 1), false),
                (asked(steady + 1, 1), false),
            ),
            (
                Some(asked(steady, u32::MAX)),
                (neighbor, false),
                (asked(NOW, u32::MAX), true),
                (asked(steady, u32::MAX), false),
            ),
            (
                Some(linked(first)),
                (neighbor, false),
                (asked(NOW, 1), true),
                (linked(first), false),
            ),
            (
                Some(linked(first + 1)),
                (neighbor, false),
                (linked(first + 1), false),
                (linked(first + 1), false),
            ),
        ];
        for (contact, at_a_link, with_room, with_no_room) in table {
            let sights = [
                (Sight::Neighbor, at_a_link),
                (Sight::Room, with_room),
                (Sight::NoRoom, with_no_room),
            ];
            for (sight, (next, asks)) in sights {
                let step =
                    LanContact::step(contact.map(|last| LanContact { last }), sight, NOW, |at| {
                        Duration::from_secs(NOW - at)
                    });
                let expected = ContactStep {
                    next: LanContact { last: next },
                    asks,
                };
                assert_eq!(step, expected, "{contact:?} at {sight:?}");
            }
        }
    }
}

#[cfg(kani)]
mod proofs;
