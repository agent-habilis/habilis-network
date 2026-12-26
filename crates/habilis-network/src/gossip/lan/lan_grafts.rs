use std::collections::{HashMap, VecDeque};
use std::time::Duration;

use iroh::{EndpointAddr, EndpointId};

use crate::util::clock::Instant;

/// How many members one node asks to be its neighbor in one minute. A LAN with many members
/// announces them all at once, and the overlay needs a few links, not one to each.
pub(super) const MAX_LAN_GRAFTS_PER_MINUTE: usize = 8;

pub(super) const GRAFT_WINDOW: Duration = Duration::from_mins(1);

/// How many requests of the window one member can take. A member whose record alternates between two
/// addresses is a changed record at each sighting and is asked at once each time, so without this cap
/// it takes every request of the window and no other member of the LAN is asked. The cap bounds one flapper, not
/// the window: four members that flap take all eight requests, and the window cap still holds.
pub(super) const MAX_ASKS_PER_MEMBER: usize = 2;

/// How long a member that is still not a neighbor waits before it is asked a second time. A
/// request can be refused (a full view refuses a low-priority one) or lost, and the record of the
/// member does not change again, so without a second request the member stays outside.
pub(super) const RETRY_FIRST: Duration = Duration::from_mins(1);

/// How long such a member waits between the later requests.
pub(super) const RETRY_STEADY: Duration = Duration::from_mins(5);

/// A member that was asked: the record it had, when it was asked last, and how often again.
#[derive(Debug, Clone)]
pub(super) struct Asked {
    address: EndpointAddr,
    pub(super) at: Instant,
    again: u32,
}

/// What this node knows of a member it asked for the record it announces now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Known {
    /// The time since it was asked last.
    pub(super) since: Duration,
    /// How many times it was asked again after the first request.
    pub(super) again: u32,
}

impl Known {
    /// How long to wait after the last request before the next one: `RETRY_FIRST` after the first
    /// request, `RETRY_STEADY` after each later one.
    fn wait(self) -> Duration {
        if self.again == 0 {
            RETRY_FIRST
        } else {
            RETRY_STEADY
        }
    }
}

/// What a sighting of a member asks of this node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum AskStep {
    /// The member is a neighbor now: a link lost later starts the wait from the first one.
    Reset,
    /// Nothing to ask: the member is linked, or its wait is not over.
    Wait,
    /// Ask the member to be a neighbor. `again` is the count that the record then holds.
    Ask {
        /// How many times it was asked again after the first request.
        again: u32,
    },
}

/// The step for a sighting. `known` is the record of the member for the announced address, if it was
/// asked for that address. A linked member is never asked, and the wait of a member that is not linked
/// never shrinks.
pub(super) fn ask_step(known: Option<Known>, linked: bool) -> AskStep {
    match known {
        Some(_) if linked => AskStep::Reset,
        Some(known) if known.since < known.wait() => AskStep::Wait,
        Some(known) => AskStep::Ask {
            again: known.again.saturating_add(1),
        },
        None if linked => AskStep::Wait,
        None => AskStep::Ask { again: 0 },
    }
}

/// Whether the window has room for one more request to `member`. `recent` holds the requests that were
/// made, each with its age and its member. The window holds at most [`MAX_LAN_GRAFTS_PER_MINUTE`]
/// requests, and at most [`MAX_ASKS_PER_MEMBER`] of one member. An entry as old as the window is gone.
pub(super) fn window_has_room<Member: Eq>(
    recent: impl IntoIterator<Item = (Duration, Member)>,
    member: &Member,
) -> bool {
    let mut all = 0usize;
    let mut own = 0usize;
    for (age, asked) in recent {
        if age < GRAFT_WINDOW {
            all += 1;
            if asked == *member {
                own += 1;
            }
        }
    }
    all < MAX_LAN_GRAFTS_PER_MINUTE && own < MAX_ASKS_PER_MEMBER
}

/// What this node already asked of the members it heard on the LAN.
#[derive(Debug, Default, Clone)]
pub(crate) struct LanGrafts {
    /// The record each member had when we asked it. The same record is asked again only after
    /// its wait, and only while the member is not a neighbor; a changed one is asked at once: the
    /// first request can fail on an address that was not complete yet.
    pub(super) asked: HashMap<EndpointId, Asked>,
    recent: VecDeque<(Instant, EndpointId)>,
}

impl LanGrafts {
    /// Whether to ask the member at `addr` to be a neighbor now. `linked` is whether it already is
    /// one. A `true` counts against the cap.
    pub(crate) fn plan(&mut self, address: &EndpointAddr, linked: bool, now: Instant) -> bool {
        let known = self
            .asked
            .get_mut(&address.id)
            .filter(|asked| asked.address == *address);
        let step = ask_step(
            known.as_deref().map(|asked| Known {
                since: now.saturating_duration_since(asked.at),
                again: asked.again,
            }),
            linked,
        );
        let again = match step {
            AskStep::Reset => {
                if let Some(asked) = known {
                    asked.at = now;
                    asked.again = 0;
                }
                return false;
            }
            AskStep::Wait => return false,
            AskStep::Ask { again } => again,
        };
        while self
            .recent
            .front()
            .is_some_and(|(at, _)| now.saturating_duration_since(*at) >= GRAFT_WINDOW)
        {
            self.recent.pop_front();
        }
        if !window_has_room(
            self.recent
                .iter()
                .map(|(at, member)| (now.saturating_duration_since(*at), *member)),
            &address.id,
        ) {
            return false;
        }
        self.recent.push_back((now, address.id));
        self.asked.insert(
            address.id,
            Asked {
                address: address.clone(),
                at: now,
                again,
            },
        );
        true
    }

    /// The records of the members that were asked, for the tick that asks again.
    pub(crate) fn asked_records(&self) -> Vec<EndpointAddr> {
        self.asked
            .values()
            .map(|asked| asked.address.clone())
            .collect()
    }

    /// The record of the member `id` when it was asked last.
    pub(crate) fn record_of(&self, id: &EndpointId) -> Option<&EndpointAddr> {
        self.asked.get(id).map(|asked| &asked.address)
    }

    /// The LAN says the member is gone: a later announcement is news again.
    pub(crate) fn forget(&mut self, id: &EndpointId) {
        self.asked.remove(id);
    }
}

#[cfg(kani)]
mod proofs;
